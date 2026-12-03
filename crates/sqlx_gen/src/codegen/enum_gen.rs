use std::collections::BTreeSet;

use heck::ToUpperCamelCase;
use proc_macro2::TokenStream;
use quote::{format_ident, quote};

use crate::cli::DatabaseKind;
use crate::codegen::{imports_for_derives, rust_type_name_for, should_derive_eq};
use crate::introspect::{EnumInfo, SchemaInfo};

/// Detect two SQL enum variants that collapse to the same Rust identifier after
/// `to_upper_camel_case` (e.g. `"foo bar"` and `"foo_bar"` both become `FooBar`).
/// Returns an error pointing at the offending pair so the user can rename one
/// side in the database before regenerating.
pub fn check_variant_collisions(enum_info: &EnumInfo) -> crate::error::Result<()> {
    use std::collections::BTreeMap;
    let mut seen: BTreeMap<String, &str> = BTreeMap::new();
    for v in &enum_info.variants {
        let pascal = v.to_upper_camel_case();
        if let Some(prev) = seen.get(pascal.as_str()).copied() {
            return Err(crate::error::Error::Config(format!(
                "Enum '{}.{}': SQL variants '{}' and '{}' both map to Rust identifier '{}'. \
                 Rename one of them in the database or use a custom mapping.",
                enum_info.schema_name, enum_info.name, prev, v, pascal
            )));
        }
        seen.insert(pascal, v.as_str());
    }
    Ok(())
}

pub fn generate_enum(
    enum_info: &EnumInfo,
    db_kind: DatabaseKind,
    extra_derives: &[String],
) -> (TokenStream, BTreeSet<String>) {
    // Backwards-compatible entry point — uses an empty SchemaInfo so the
    // enum keeps its bare PascalCase name (no schema prefix).
    generate_enum_with_schema(enum_info, db_kind, extra_derives, &SchemaInfo::default())
}

pub fn generate_enum_with_schema(
    enum_info: &EnumInfo,
    db_kind: DatabaseKind,
    extra_derives: &[String],
    schema_info: &SchemaInfo,
) -> (TokenStream, BTreeSet<String>) {
    let mut imports = BTreeSet::new();
    for imp in imports_for_derives(extra_derives) {
        imports.insert(imp);
    }

    let rust_name = rust_type_name_for(schema_info, &enum_info.schema_name, &enum_info.name);
    let enum_name = format_ident!("{}", rust_name);
    let doc = format!("Enum: {}.{}", enum_info.schema_name, enum_info.name);
    // For non-default schemas, remind the user that sqlx 0.8 can only resolve
    // unqualified type_name attributes — the connection must have the schema
    // in its search_path. Emitted as a /// doc-comment so it shows up both in
    // generated source and in rustdoc.
    let search_path_doc = if db_kind == DatabaseKind::Postgres
        && !crate::codegen::is_default_schema(&enum_info.schema_name)
    {
        let msg = format!(
            "Lives in PostgreSQL schema `{schema}`. The sqlx connection \
             must include `{schema}` in its search_path so PG resolves the \
             unqualified `type_name = \"{name}\"` to this enum. Example:\n\
             \n\
             ```ignore\n\
             sqlx::query(\"SET search_path TO public, {schema}\")\n\
             ```",
            schema = enum_info.schema_name,
            name = enum_info.name,
        );
        Some(msg)
    } else {
        None
    };

    imports.insert("use serde::{Serialize, Deserialize};".to_string());
    imports.insert("use sqlx_gen::SqlxGen;".to_string());
    let mut derive_tokens = vec![quote! { Debug }, quote! { Clone }, quote! { PartialEq }];
    // Unit variants only, so the enum itself is always `Eq`.
    if should_derive_eq(extra_derives, true) {
        derive_tokens.push(quote! { Eq });
    }
    derive_tokens.extend([
        quote! { Serialize },
        quote! { Deserialize },
        quote! { sqlx::Type },
        quote! { SqlxGen },
    ]);
    // Use the standard `#[derive(Default)] + #[default]` pattern (stable since
    // 1.62) when a default variant exists, instead of hand-rolling an impl.
    if enum_info.default_variant.is_some() {
        derive_tokens.push(quote! { Default });
    }
    for d in extra_derives {
        let ident = format_ident!("{}", d);
        derive_tokens.push(quote! { #ident });
    }
    let default_variant_pascal = enum_info
        .default_variant
        .as_ref()
        .map(|v| v.to_upper_camel_case());

    // For PG, add #[sqlx(type_name = "...")] — always unqualified.
    // sqlx 0.8's PgTypeInfo::with_name does NOT accept schema-qualified names; emitting
    // "schema.type" causes runtime decode failures. The user is expected to set
    // `search_path` on the connection so that PG resolves the unqualified type name.
    let type_attr = if db_kind == DatabaseKind::Postgres {
        let pg_name = &enum_info.name;
        quote! { #[sqlx(type_name = #pg_name)] }
    } else {
        quote! {}
    };

    let variants: Vec<TokenStream> = enum_info
        .variants
        .iter()
        .map(|v| {
            let variant_pascal = v.to_upper_camel_case();
            let variant_ident = format_ident!("{}", variant_pascal);

            let rename = if variant_pascal != *v {
                quote! { #[sqlx(rename = #v)] }
            } else {
                quote! {}
            };

            let default_attr = if default_variant_pascal.as_deref() == Some(variant_pascal.as_str())
            {
                quote! { #[default] }
            } else {
                quote! {}
            };

            quote! {
                #rename
                #default_attr
                #variant_ident,
            }
        })
        .collect();

    // Postgres arrays: `#[derive(sqlx::Type)]` with `#[sqlx(type_name = "x")]`
    // already auto-generates `impl PgHasArrayType` returning `_x` in sqlx 0.8+.
    // Emitting a second impl here triggers E0119 (conflicting implementations)
    // in the user's crate. Leave the derive in charge.
    let _ = db_kind;

    let schema_name_str = &enum_info.schema_name;
    let enum_name_str = &enum_info.name;
    let search_path_doc_tokens = match &search_path_doc {
        Some(m) => quote! { #[doc = #m] },
        None => quote! {},
    };

    let tokens = quote! {
        #[doc = #doc]
        #search_path_doc_tokens
        #[derive(#(#derive_tokens),*)]
        #[sqlx_gen(kind = "enum", schema = #schema_name_str, name = #enum_name_str)]
        #type_attr
        pub enum #enum_name {
            #(#variants)*
        }
    };

    (tokens, imports)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codegen::parse_and_format;

    fn make_enum(name: &str, variants: Vec<&str>) -> EnumInfo {
        EnumInfo {
            schema_name: "public".to_string(),
            name: name.to_string(),
            variants: variants.into_iter().map(|s| s.to_string()).collect(),
            default_variant: None,
        }
    }

    fn gen(info: &EnumInfo, db: DatabaseKind) -> String {
        let (tokens, _) = generate_enum(info, db, &[]);
        parse_and_format(&tokens).unwrap()
    }

    fn gen_with_derives(
        info: &EnumInfo,
        db: DatabaseKind,
        derives: &[String],
    ) -> (String, BTreeSet<String>) {
        let (tokens, imports) = generate_enum(info, db, derives);
        (parse_and_format(&tokens).unwrap(), imports)
    }

    // --- basic structure ---

    #[test]
    fn test_enum_variants() {
        let e = make_enum("status", vec!["active", "inactive"]);
        let code = gen(&e, DatabaseKind::Postgres);
        assert!(code.contains("Active"));
        assert!(code.contains("Inactive"));
    }

    #[test]
    fn test_enum_name_pascal_case() {
        let e = make_enum("user_status", vec!["a"]);
        let code = gen(&e, DatabaseKind::Postgres);
        assert!(code.contains("pub enum UserStatus"));
    }

    #[test]
    fn test_doc_comment() {
        let e = make_enum("status", vec!["a"]);
        let code = gen(&e, DatabaseKind::Postgres);
        assert!(code.contains("Enum: public.status"));
    }

    #[test]
    fn test_sqlx_gen_attr_has_schema_and_name() {
        let e = make_enum("status", vec!["a"]);
        let code = gen(&e, DatabaseKind::Postgres);
        assert!(code.contains("sqlx_gen(kind = \"enum\", schema = \"public\", name = \"status\")"));
    }

    #[test]
    fn test_sqlx_gen_attr_non_public_schema() {
        let e = EnumInfo {
            schema_name: "auth".to_string(),
            name: "role".to_string(),
            variants: vec!["admin".to_string(), "user".to_string()],
            default_variant: None,
        };
        let code = gen(&e, DatabaseKind::Postgres);
        assert!(code.contains("sqlx_gen(kind = \"enum\", schema = \"auth\", name = \"role\")"));
    }

    // --- sqlx attributes ---

    #[test]
    fn test_postgres_has_type_name() {
        let e = make_enum("user_status", vec!["a"]);
        let code = gen(&e, DatabaseKind::Postgres);
        assert!(code.contains("sqlx(type_name = \"user_status\")"));
    }

    #[test]
    fn test_check_variant_collisions_detects_after_camel_case() {
        let e = EnumInfo {
            schema_name: "public".into(),
            name: "weird".into(),
            variants: vec!["foo bar".into(), "foo_bar".into()],
            default_variant: None,
        };
        let result = check_variant_collisions(&e);
        assert!(result.is_err(), "must detect collision");
        let msg = result.unwrap_err().to_string();
        assert!(
            msg.contains("FooBar"),
            "error must mention conflicting Rust ident, got: {}",
            msg
        );
        assert!(msg.contains("foo bar") || msg.contains("foo_bar"));
    }

    #[test]
    fn test_check_variant_collisions_accepts_distinct_variants() {
        let e = make_enum("status", vec!["active", "inactive"]);
        assert!(check_variant_collisions(&e).is_ok());
    }

    #[test]
    fn test_check_variant_collisions_accepts_single_variant() {
        let e = make_enum("status", vec!["only"]);
        assert!(check_variant_collisions(&e).is_ok());
    }

    #[test]
    fn test_does_not_emit_manual_pg_has_array_type_impl() {
        // Regression for E0119 — `#[derive(sqlx::Type)]` already provides this
        // impl when `type_name` is set, so emitting our own conflicted.
        for db in [
            DatabaseKind::Postgres,
            DatabaseKind::Mysql,
            DatabaseKind::Sqlite,
        ] {
            let e = make_enum("status", vec!["a", "b"]);
            let code = gen(&e, db);
            assert!(
                !code.contains("PgHasArrayType"),
                "{:?}: must not emit a manual PgHasArrayType impl, got:\n{}",
                db,
                code
            );
        }
    }

    #[test]
    fn test_postgres_non_public_schema_type_name_is_unqualified() {
        // Regression: previously emitted "auth.role" which crashes sqlx 0.8 at runtime
        // (PgTypeInfo::with_name does not accept schema-qualified names).
        let e = EnumInfo {
            schema_name: "auth".to_string(),
            name: "role".to_string(),
            variants: vec!["admin".to_string(), "user".to_string()],
            default_variant: None,
        };
        let (tokens, _) = generate_enum(&e, DatabaseKind::Postgres, &[]);
        let code = parse_and_format(&tokens).unwrap();
        assert!(
            code.contains("sqlx(type_name = \"role\")"),
            "type_name must be unqualified for sqlx 0.8 compatibility, got:\n{}",
            code
        );
        assert!(
            !code.contains("\"auth.role\""),
            "type_name must NOT include schema; got:\n{}",
            code
        );
    }

    #[test]
    fn test_postgres_public_schema_not_qualified() {
        let e = make_enum("status", vec!["a"]);
        let code = gen(&e, DatabaseKind::Postgres);
        assert!(code.contains("sqlx(type_name = \"status\")"));
        // type_name should NOT be schema-qualified for public schema
        assert!(!code.contains("type_name = \"public.status\""));
    }

    #[test]
    fn test_mysql_inline_enum_emits_rename_for_lowercase_variants() {
        // Inline MySQL ENUM('active', 'inactive') → Rust variants are PascalCase
        // and need #[sqlx(rename)] so encode/decode hits the SQL text values.
        let e = make_enum("status", vec!["active", "inactive"]);
        let code = gen(&e, DatabaseKind::Mysql);
        assert!(
            code.contains("sqlx(rename = \"active\")"),
            "MySQL inline ENUM variant must carry rename for round-trip:\n{}",
            code
        );
        assert!(code.contains("sqlx(rename = \"inactive\")"));
        // type_name does NOT exist for MySQL — only PG-native enums need it.
        assert!(!code.contains("type_name"));
    }

    #[test]
    fn test_mysql_inline_enum_preserves_case_sensitive_variants() {
        let e = make_enum("priority", vec!["LOW", "HIGH"]);
        let code = gen(&e, DatabaseKind::Mysql);
        // PascalCase("LOW") = "Low" → rename required so SQL sees "LOW"
        assert!(code.contains("sqlx(rename = \"LOW\")"));
        assert!(code.contains("sqlx(rename = \"HIGH\")"));
    }

    #[test]
    fn test_mysql_no_type_name() {
        let e = make_enum("status", vec!["a"]);
        let code = gen(&e, DatabaseKind::Mysql);
        assert!(!code.contains("type_name"));
    }

    #[test]
    fn test_sqlite_no_type_name() {
        let e = make_enum("status", vec!["a"]);
        let code = gen(&e, DatabaseKind::Sqlite);
        assert!(!code.contains("type_name"));
    }

    // --- rename variants ---

    #[test]
    fn test_snake_case_variant_renamed() {
        let e = make_enum("status", vec!["in_progress"]);
        let code = gen(&e, DatabaseKind::Postgres);
        assert!(code.contains("InProgress"));
        assert!(code.contains("sqlx(rename = \"in_progress\")"));
    }

    #[test]
    fn test_lowercase_variant_renamed() {
        let e = make_enum("status", vec!["active"]);
        let code = gen(&e, DatabaseKind::Postgres);
        assert!(code.contains("Active"));
        assert!(code.contains("sqlx(rename = \"active\")"));
    }

    #[test]
    fn test_already_pascal_no_rename() {
        let e = make_enum("status", vec!["Active"]);
        let code = gen(&e, DatabaseKind::Postgres);
        assert!(code.contains("Active"));
        assert!(!code.contains("sqlx(rename"));
    }

    #[test]
    fn test_upper_case_variant_renamed() {
        let e = make_enum("status", vec!["UPPER_CASE"]);
        let code = gen(&e, DatabaseKind::Postgres);
        assert!(code.contains("UpperCase"));
        assert!(code.contains("sqlx(rename = \"UPPER_CASE\")"));
    }

    // --- derives ---

    /// How many times `Eq` (the word, not `PartialEq`) appears in `code`.
    fn eq_count(code: &str) -> usize {
        code.split(|c: char| !(c.is_alphanumeric() || c == '_'))
            .filter(|w| *w == "Eq")
            .count()
    }

    #[test]
    fn test_enum_derives_eq_once() {
        let e = make_enum("status", vec!["a"]);
        assert_eq!(eq_count(&gen(&e, DatabaseKind::Postgres)), 1);
        let (code, _) = gen_with_derives(&e, DatabaseKind::Postgres, &["Eq".to_string()]);
        assert_eq!(
            eq_count(&code),
            1,
            "-D Eq must not duplicate Eq, got:\n{}",
            code
        );
    }

    #[test]
    fn test_default_derives() {
        let e = make_enum("status", vec!["a"]);
        let code = gen(&e, DatabaseKind::Postgres);
        assert!(code.contains("Debug"));
        assert!(code.contains("Clone"));
        assert!(code.contains("PartialEq"));
        assert!(code.contains("sqlx::Type") || code.contains("sqlx :: Type"));
    }

    #[test]
    fn test_extra_derive_serialize() {
        let e = make_enum("status", vec!["a"]);
        let derives = vec!["Serialize".to_string()];
        let (code, _) = gen_with_derives(&e, DatabaseKind::Postgres, &derives);
        assert!(code.contains("Serialize"));
    }

    #[test]
    fn test_extra_derives_serde_imports() {
        let e = make_enum("status", vec!["a"]);
        let derives = vec!["Serialize".to_string(), "Deserialize".to_string()];
        let (_, imports) = gen_with_derives(&e, DatabaseKind::Postgres, &derives);
        assert!(imports.iter().any(|i| i.contains("serde")));
    }

    // --- imports ---

    #[test]
    fn test_no_extra_derives_has_serde_import() {
        let e = make_enum("status", vec!["a"]);
        let (_, imports) = gen_with_derives(&e, DatabaseKind::Postgres, &[]);
        assert!(imports.iter().any(|i| i.contains("serde")));
    }

    #[test]
    fn test_serde_import_present() {
        let e = make_enum("status", vec!["a"]);
        let derives = vec!["Serialize".to_string()];
        let (_, imports) = gen_with_derives(&e, DatabaseKind::Postgres, &derives);
        assert!(!imports.is_empty());
    }

    // --- edge cases ---

    #[test]
    fn test_single_variant() {
        let e = make_enum("status", vec!["only"]);
        let code = gen(&e, DatabaseKind::Postgres);
        assert!(code.contains("Only"));
    }

    #[test]
    fn test_many_variants() {
        let variants: Vec<&str> = vec!["a", "b", "c", "d", "e", "f", "g", "h", "i", "j"];
        let e = make_enum("status", variants);
        let code = gen(&e, DatabaseKind::Postgres);
        assert!(code.contains("A,"));
        assert!(code.contains("J,"));
    }

    #[test]
    fn test_variant_with_digits() {
        let e = make_enum("version", vec!["v2"]);
        let code = gen(&e, DatabaseKind::Postgres);
        assert!(code.contains("V2"));
    }

    #[test]
    fn test_enum_name_with_double_underscores() {
        let e = make_enum("my__enum", vec!["a"]);
        let code = gen(&e, DatabaseKind::Postgres);
        assert!(code.contains("pub enum MyEnum"));
    }

    // --- impl Default ---

    #[test]
    fn test_default_uses_derive_and_attribute() {
        let e = EnumInfo {
            schema_name: "public".to_string(),
            name: "task_status".to_string(),
            variants: vec![
                "idle".to_string(),
                "running".to_string(),
                "done".to_string(),
            ],
            default_variant: Some("idle".to_string()),
        };
        let code = gen(&e, DatabaseKind::Postgres);
        assert!(
            code.contains("Default"),
            "expected `Default` in derive list, got:\n{}",
            code
        );
        assert!(
            code.contains("#[default]"),
            "expected #[default] attribute on the variant, got:\n{}",
            code
        );
        // No hand-rolled impl Default block.
        assert!(!code.contains("impl Default for TaskStatus"));
    }

    #[test]
    fn test_no_default_derive_when_no_default_variant() {
        let e = make_enum("status", vec!["active", "inactive"]);
        let code = gen(&e, DatabaseKind::Postgres);
        assert!(!code.contains("impl Default"));
        assert!(!code.contains("#[default]"));
        // The derive line must NOT contain a free-standing Default token.
        let derive_line = code
            .lines()
            .find(|l| l.contains("#[derive"))
            .expect("derive line");
        assert!(
            !derive_line.contains(", Default"),
            "derive list should not include Default, got: {}",
            derive_line
        );
    }

    #[test]
    fn test_default_attribute_on_correct_variant_snake_case() {
        let e = EnumInfo {
            schema_name: "public".to_string(),
            name: "status".to_string(),
            variants: vec!["in_progress".to_string(), "done".to_string()],
            default_variant: Some("in_progress".to_string()),
        };
        let code = gen(&e, DatabaseKind::Postgres);
        // The `#[default]` attribute must sit directly above the `InProgress`
        // variant — not on `Done`.
        let in_progress_idx = code.find("InProgress").expect("InProgress");
        let default_attr_idx = code.find("#[default]").expect("#[default]");
        assert!(
            default_attr_idx < in_progress_idx,
            "#[default] must precede InProgress"
        );
        let between = &code[default_attr_idx..in_progress_idx];
        assert!(
            !between.contains("Done"),
            "#[default] landed on the wrong variant:\n{}",
            code
        );
    }

    // --- public vs named schema integration ---

    fn make_enum_in_schema(schema: &str, name: &str, variants: Vec<&str>) -> EnumInfo {
        EnumInfo {
            schema_name: schema.to_string(),
            name: name.to_string(),
            variants: variants.into_iter().map(|s| s.to_string()).collect(),
            default_variant: None,
        }
    }

    #[test]
    fn test_public_schema_full_output() {
        let e = make_enum_in_schema(
            "public",
            "order_status",
            vec!["pending", "shipped", "delivered"],
        );
        let code = gen(&e, DatabaseKind::Postgres);

        assert!(code.contains("Enum: public.order_status"));
        assert!(code.contains("pub enum OrderStatus"));
        assert!(code.contains("sqlx(type_name = \"order_status\")"));
        assert!(!code.contains("sqlx(type_name = \"public.order_status\")"));
        assert!(code
            .contains("sqlx_gen(kind = \"enum\", schema = \"public\", name = \"order_status\")"));
        assert!(code.contains("Pending"));
        assert!(code.contains("Shipped"));
        assert!(code.contains("Delivered"));
    }

    #[test]
    fn test_named_schema_full_output() {
        let e = make_enum_in_schema(
            "analysis",
            "toolcall_status",
            vec!["PENDING", "RUNNING", "DONE"],
        );
        let code = gen(&e, DatabaseKind::Postgres);

        assert!(code.contains("Enum: analysis.toolcall_status"));
        assert!(code.contains("pub enum ToolcallStatus"));
        assert!(code.contains("sqlx(type_name = \"toolcall_status\")"));
        assert!(!code.contains("\"analysis.toolcall_status\""));
        assert!(code.contains(
            "sqlx_gen(kind = \"enum\", schema = \"analysis\", name = \"toolcall_status\")"
        ));
        assert!(code.contains("Pending"));
        assert!(code.contains("Running"));
        assert!(code.contains("Done"));
    }

    #[test]
    fn test_named_schema_with_default_variant() {
        let e = EnumInfo {
            schema_name: "billing".to_string(),
            name: "payment_status".to_string(),
            variants: vec![
                "pending".to_string(),
                "paid".to_string(),
                "refunded".to_string(),
            ],
            default_variant: Some("pending".to_string()),
        };
        let code = gen(&e, DatabaseKind::Postgres);

        assert!(code.contains("sqlx(type_name = \"payment_status\")"));
        assert!(!code.contains("\"billing.payment_status\""));
        // Uses #[derive(Default)] + #[default] instead of a hand-rolled impl.
        assert!(code.contains("Default"));
        assert!(code.contains("#[default]"));
        assert!(!code.contains("impl Default for PaymentStatus"));
    }

    #[test]
    fn test_named_schema_variant_rename() {
        let e = make_enum_in_schema("audit", "log_level", vec!["info", "warn_high", "CRITICAL"]);
        let code = gen(&e, DatabaseKind::Postgres);

        assert!(code.contains("sqlx(type_name = \"log_level\")"));
        assert!(!code.contains("\"audit.log_level\""));
        assert!(code.contains("sqlx(rename = \"info\")"));
        assert!(code.contains("sqlx(rename = \"warn_high\")"));
        assert!(code.contains("WarnHigh"));
        assert!(code.contains("sqlx(rename = \"CRITICAL\")"));
        assert!(code.contains("Critical"));
    }

    #[test]
    fn test_named_schema_mysql_no_type_name() {
        let e = make_enum_in_schema("analytics", "event_type", vec!["click", "view"]);
        let code = gen(&e, DatabaseKind::Mysql);

        assert!(!code.contains("type_name"));
    }

    #[test]
    fn test_named_schema_sqlite_no_type_name() {
        let e = make_enum_in_schema("analytics", "event_type", vec!["click", "view"]);
        let code = gen(&e, DatabaseKind::Sqlite);

        assert!(!code.contains("type_name"));
    }
}
