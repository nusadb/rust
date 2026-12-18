//! Derive macros for [`nusadb`](https://docs.rs/nusadb) and the Bensin ORM.
//!
//! - `#[derive(FromRow)]`, re-exported as `nusadb::FromRow` (feature `derive`): read a result row
//!   into a struct.
//! - `#[derive(Model)]`, re-exported as `nusadb::bensin::Model` (feature `bensin`): map a struct
//!   to a table.
//!
//! Use them through `nusadb`; the generated code names `::nusadb`.

use proc_macro::TokenStream;
use proc_macro2::{Span, TokenStream as TokenStream2};
use quote::{format_ident, quote};
use syn::{
    parse_macro_input, spanned::Spanned, Data, DeriveInput, Error, Fields, GenericArgument, LitStr,
    PathArguments, Type,
};

/// Read a result row into a struct, by column name (by position for a tuple struct).
///
/// Container attribute:
/// - `#[nusadb(rename_all = "snake_case")]`: column names from field names by a rule:
///   `lowercase`, `UPPERCASE`, `snake_case`, `SCREAMING_SNAKE_CASE`, `camelCase`, `PascalCase`,
///   `kebab-case`.
///
/// Field attributes:
/// - `#[nusadb(rename = "col")]`: read the column `col`.
/// - `#[nusadb(default)]`: use `Default::default()` when the row has no such column.
/// - `#[nusadb(skip)]`: never read; always `Default::default()`.
/// - `#[nusadb(flatten)]`: read the field itself as a `FromRow` type from the same row.
///
/// ```ignore
/// #[derive(nusadb::FromRow)]
/// struct User {
///     id: i64,
///     #[nusadb(rename = "full_name")]
///     name: String,
///     email: Option<String>,
/// }
/// let users: Vec<User> = conn.query_as("SELECT id, full_name, email FROM users", &[])?;
/// ```
#[proc_macro_derive(FromRow, attributes(nusadb))]
pub fn derive_from_row(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    from_row(&input, &quote!(::nusadb), "nusadb")
        .unwrap_or_else(Error::into_compile_error)
        .into()
}

/// Map a struct to a table for the Bensin ORM. See `nusadb::bensin` for the attributes.
#[proc_macro_derive(Model, attributes(bensin))]
pub fn derive_model(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    model(&input)
        .unwrap_or_else(Error::into_compile_error)
        .into()
}

/// `nusadb::migrations!("migrations")`: the `<version>_<name>.sql` files of a directory (relative
/// to the crate's `Cargo.toml`), built into the program as a `nusadb::migrate::Migrator`. A badly
/// named file or a repeated version is a compile error; editing a file rebuilds the program.
#[proc_macro]
pub fn migrations(input: TokenStream) -> TokenStream {
    let dir = parse_macro_input!(input as LitStr);
    embed_migrations(&dir)
        .unwrap_or_else(Error::into_compile_error)
        .into()
}

fn embed_migrations(dir: &LitStr) -> syn::Result<TokenStream2> {
    let base = std::env::var("CARGO_MANIFEST_DIR")
        .map_err(|_| Error::new(dir.span(), "CARGO_MANIFEST_DIR is not set"))?;
    let path = std::path::Path::new(&base).join(dir.value());
    let entries = std::fs::read_dir(&path)
        .map_err(|e| Error::new(dir.span(), format!("cannot read {}: {e}", path.display())))?;
    let mut found: Vec<(i64, String, String)> = Vec::new();
    for entry in entries {
        let file = entry
            .map_err(|e| Error::new(dir.span(), e.to_string()))?
            .path();
        if file.extension().and_then(|e| e.to_str()) != Some("sql") {
            continue;
        }
        let name = file
            .file_name()
            .and_then(|f| f.to_str())
            .ok_or_else(|| Error::new(dir.span(), format!("{} is not UTF-8", file.display())))?
            .to_owned();
        let parsed = name
            .strip_suffix(".sql")
            .and_then(|stem| stem.split_once('_'))
            .and_then(|(v, n)| Some((v.parse::<i64>().ok()?, n.to_owned())))
            .filter(|(v, n)| *v > 0 && !n.is_empty());
        let Some((version, label)) = parsed else {
            return Err(Error::new(
                dir.span(),
                format!("migration file {name:?} is not named <version>_<name>.sql"),
            ));
        };
        let full = file
            .to_str()
            .ok_or_else(|| Error::new(dir.span(), format!("{} is not UTF-8", file.display())))?
            .to_owned();
        found.push((version, label, full));
    }
    found.sort_by_key(|m| m.0);
    for pair in found.windows(2) {
        if pair[0].0 == pair[1].0 {
            return Err(Error::new(
                dir.span(),
                format!("two migrations have version {}", pair[0].0),
            ));
        }
    }
    let items = found.iter().map(|(version, label, full)| {
        quote! {
            ::nusadb::migrate::Migration::new(#version, #label, ::core::include_str!(#full))
        }
    });
    Ok(quote! {
        ::nusadb::migrate::Migrator::from_checked(::std::vec![#(#items),*])
    })
}

// ---------------------------------------------------------------------------------------------
// Attributes
// ---------------------------------------------------------------------------------------------

#[derive(Default)]
struct FieldAttrs {
    rename: Option<String>,
    default: bool,
    skip: bool,
    flatten: bool,
    primary_key: bool,
    auto: bool,
    unique: bool,
    sql_type: Option<String>,
    references: Option<String>,
}

#[derive(Default)]
struct ContainerAttrs {
    rename_all: Option<String>,
    table: Option<String>,
}

const CASES: &[&str] = &[
    "lowercase",
    "UPPERCASE",
    "snake_case",
    "SCREAMING_SNAKE_CASE",
    "camelCase",
    "PascalCase",
    "kebab-case",
];

fn container_attrs(attrs: &[syn::Attribute], tool: &str) -> syn::Result<ContainerAttrs> {
    let mut out = ContainerAttrs::default();
    for attr in attrs.iter().filter(|a| a.path().is_ident(tool)) {
        attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("rename_all") {
                let lit: LitStr = meta.value()?.parse()?;
                if !CASES.contains(&lit.value().as_str()) {
                    return Err(Error::new(
                        lit.span(),
                        format!("unknown rename_all rule; use one of {}", CASES.join(", ")),
                    ));
                }
                out.rename_all = Some(lit.value());
            } else if tool == "bensin" && meta.path.is_ident("table") {
                let lit: LitStr = meta.value()?.parse()?;
                if lit.value().is_empty() {
                    return Err(Error::new(lit.span(), "the table name is empty"));
                }
                out.table = Some(lit.value());
            } else {
                return Err(meta.error(format!("unknown #[{tool}(...)] attribute on the type")));
            }
            Ok(())
        })?;
    }
    Ok(out)
}

fn field_attrs(attrs: &[syn::Attribute], tool: &str) -> syn::Result<FieldAttrs> {
    let mut out = FieldAttrs::default();
    let bensin = tool == "bensin";
    for attr in attrs.iter().filter(|a| a.path().is_ident(tool)) {
        attr.parse_nested_meta(|meta| {
            let p = &meta.path;
            if p.is_ident("rename") || (bensin && p.is_ident("column")) {
                let lit: LitStr = meta.value()?.parse()?;
                if lit.value().is_empty() {
                    return Err(Error::new(lit.span(), "the column name is empty"));
                }
                out.rename = Some(lit.value());
            } else if p.is_ident("default") {
                out.default = true;
            } else if p.is_ident("skip") {
                out.skip = true;
            } else if !bensin && p.is_ident("flatten") {
                out.flatten = true;
            } else if bensin && p.is_ident("primary_key") {
                out.primary_key = true;
            } else if bensin && p.is_ident("auto") {
                out.auto = true;
            } else if bensin && p.is_ident("unique") {
                out.unique = true;
            } else if bensin && p.is_ident("sql_type") {
                let lit: LitStr = meta.value()?.parse()?;
                out.sql_type = Some(lit.value());
            } else if bensin && p.is_ident("references") {
                let lit: LitStr = meta.value()?.parse()?;
                out.references = Some(lit.value());
            } else {
                return Err(meta.error(format!("unknown #[{tool}(...)] attribute on a field")));
            }
            Ok(())
        })?;
    }
    if out.skip && (out.rename.is_some() || out.flatten || out.primary_key || out.auto) {
        return Err(Error::new(
            Span::call_site(),
            "a skipped field takes no other attribute",
        ));
    }
    Ok(out)
}

/// Split a Rust field name into words (`user_id` -> `user`, `id`; `userId` -> `user`, `id`).
fn words(name: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut prev_lower = false;
    for c in name.trim_start_matches("r#").chars() {
        if c == '_' || c == '-' {
            if !cur.is_empty() {
                out.push(std::mem::take(&mut cur));
            }
            prev_lower = false;
        } else if c.is_uppercase() && prev_lower {
            out.push(std::mem::take(&mut cur));
            cur.extend(c.to_lowercase());
            prev_lower = false;
        } else {
            prev_lower = c.is_lowercase() || c.is_ascii_digit();
            cur.extend(c.to_lowercase());
        }
    }
    if !cur.is_empty() {
        out.push(cur);
    }
    out
}

fn capitalised(word: &str) -> String {
    let mut chars = word.chars();
    chars.next().map_or_else(String::new, |first| {
        first.to_uppercase().chain(chars).collect()
    })
}

fn apply_case(name: &str, rule: Option<&str>) -> String {
    let name = name.trim_start_matches("r#");
    let Some(rule) = rule else {
        return name.to_owned();
    };
    let w = words(name);
    match rule {
        "lowercase" => w.concat(),
        "UPPERCASE" => w.concat().to_uppercase(),
        "snake_case" => w.join("_"),
        "SCREAMING_SNAKE_CASE" => w.join("_").to_uppercase(),
        "kebab-case" => w.join("-"),
        "camelCase" => w
            .iter()
            .enumerate()
            .map(|(i, s)| if i == 0 { s.clone() } else { capitalised(s) })
            .collect(),
        _ => w.iter().map(|s| capitalised(s)).collect(),
    }
}

/// `Option<T>` -> `Some(T)`.
fn option_inner(ty: &Type) -> Option<&Type> {
    let Type::Path(p) = ty else { return None };
    let last = p.path.segments.last()?;
    if last.ident != "Option" {
        return None;
    }
    let PathArguments::AngleBracketed(args) = &last.arguments else {
        return None;
    };
    match args.args.first()? {
        GenericArgument::Type(t) => Some(t),
        _ => None,
    }
}

// ---------------------------------------------------------------------------------------------
// FromRow
// ---------------------------------------------------------------------------------------------

fn from_row(input: &DeriveInput, krate: &TokenStream2, tool: &str) -> syn::Result<TokenStream2> {
    let Data::Struct(data) = &input.data else {
        return Err(Error::new(
            input.span(),
            "FromRow is derived for structs only",
        ));
    };
    let cattrs = container_attrs(&input.attrs, tool)?;
    let name = &input.ident;
    let (impl_g, ty_g, where_g) = input.generics.split_for_impl();
    let body = match &data.fields {
        Fields::Named(fields) => {
            let mut inits = Vec::new();
            for f in &fields.named {
                let ident = f.ident.as_ref().expect("named field");
                let ty = &f.ty;
                let a = field_attrs(&f.attrs, tool)?;
                let col = a.rename.clone().unwrap_or_else(|| {
                    apply_case(&ident.to_string(), cattrs.rename_all.as_deref())
                });
                let value = if a.skip {
                    quote!(::core::default::Default::default())
                } else if a.flatten {
                    quote!(<#ty as #krate::FromRow>::from_row(row)?)
                } else if a.default {
                    quote! {
                        match row.index_of(#col) {
                            ::core::option::Option::Some(i) => row.get::<#ty>(i)?,
                            ::core::option::Option::None => ::core::default::Default::default(),
                        }
                    }
                } else {
                    quote!(row.get_by_name::<#ty>(#col)?)
                };
                inits.push(quote!(#ident: #value));
            }
            quote!(::core::result::Result::Ok(Self { #(#inits),* }))
        }
        Fields::Unnamed(fields) => {
            let mut inits = Vec::new();
            for (i, f) in fields.unnamed.iter().enumerate() {
                let ty = &f.ty;
                let a = field_attrs(&f.attrs, tool)?;
                if a.rename.is_some() || a.flatten {
                    return Err(Error::new(
                        f.span(),
                        "a tuple struct reads by position; rename and flatten do not apply",
                    ));
                }
                inits.push(if a.skip {
                    quote!(::core::default::Default::default())
                } else {
                    quote!(row.get::<#ty>(#i)?)
                });
            }
            quote!(::core::result::Result::Ok(Self( #(#inits),* )))
        }
        Fields::Unit => quote!(::core::result::Result::Ok(Self)),
    };
    Ok(quote! {
        impl #impl_g #krate::FromRow for #name #ty_g #where_g {
            fn from_row(row: &#krate::Row) -> #krate::Result<Self> {
                #body
            }
        }
    })
}

// ---------------------------------------------------------------------------------------------
// Model (Bensin)
// ---------------------------------------------------------------------------------------------

fn model(input: &DeriveInput) -> syn::Result<TokenStream2> {
    let Data::Struct(data) = &input.data else {
        return Err(Error::new(
            input.span(),
            "Model is derived for structs only",
        ));
    };
    let Fields::Named(fields) = &data.fields else {
        return Err(Error::new(
            input.span(),
            "Model needs a struct with named fields",
        ));
    };
    if !input.generics.params.is_empty() {
        return Err(Error::new(
            input.generics.span(),
            "Model is not derived for generic structs",
        ));
    }
    let cattrs = container_attrs(&input.attrs, "bensin")?;
    let name = &input.ident;
    let table = cattrs
        .table
        .clone()
        .unwrap_or_else(|| apply_case(&name.to_string(), Some("snake_case")));
    let b = quote!(::nusadb::bensin);
    let n = quote!(::nusadb);

    let mut key: Option<(syn::Ident, Type, String)> = None;
    let mut row_inits = Vec::new();
    let mut defs = Vec::new();
    let mut values = Vec::new();
    let mut consts = Vec::new();
    for f in &fields.named {
        let ident = f.ident.clone().expect("named field");
        let ty = f.ty.clone();
        let a = field_attrs(&f.attrs, "bensin")?;
        if a.skip {
            row_inits.push(quote!(#ident: ::core::default::Default::default()));
            continue;
        }
        let col = a
            .rename
            .clone()
            .unwrap_or_else(|| apply_case(&ident.to_string(), cattrs.rename_all.as_deref()));
        if a.primary_key {
            if key.is_some() {
                return Err(Error::new(
                    f.span(),
                    "Model supports one primary key column; a second one is marked",
                ));
            }
            if option_inner(&ty).is_some() {
                return Err(Error::new(f.span(), "a primary key cannot be an Option"));
            }
            key = Some((ident.clone(), ty.clone(), col.clone()));
        }
        row_inits.push(if a.default {
            quote! {
                #ident: match row.index_of(#col) {
                    ::core::option::Option::Some(i) => row.get::<#ty>(i)?,
                    ::core::option::Option::None => ::core::default::Default::default(),
                }
            }
        } else {
            quote!(#ident: row.get_by_name::<#ty>(#col)?)
        });
        let nullable = option_inner(&ty).is_some();
        let base = option_inner(&ty).unwrap_or(&ty).clone();
        let sql_type = match &a.sql_type {
            Some(s) => quote!(#s),
            None => quote!(<#base as #b::SqlType>::SQL_TYPE),
        };
        let (pk, auto, unique) = (a.primary_key, a.auto, a.unique);
        let references = match &a.references {
            Some(r) => quote!(::core::option::Option::Some(#r)),
            None => quote!(::core::option::Option::None),
        };
        defs.push(quote! {
            #b::ColumnDef {
                name: #col,
                sql_type: #sql_type,
                nullable: #nullable,
                primary_key: #pk,
                auto: #auto,
                unique: #unique,
                references: #references,
            }
        });
        values.push(quote! {
            (#col, #n::Value::from(::core::clone::Clone::clone(&self.#ident)))
        });
        let const_name = format_ident!(
            "{}",
            ident.to_string().trim_start_matches("r#").to_uppercase()
        );
        let doc = format!("The `{col}` column.");
        consts.push(quote! {
            #[doc = #doc]
            pub const #const_name: #b::Column<#name, #ty> = #b::Column::new(#col);
        });
    }
    let Some((key_ident, key_ty, key_col)) = key else {
        return Err(Error::new(
            input.span(),
            "Model needs one field marked #[bensin(primary_key)]",
        ));
    };
    Ok(quote! {
        impl #n::FromRow for #name {
            fn from_row(row: &#n::Row) -> #n::Result<Self> {
                ::core::result::Result::Ok(Self { #(#row_inits),* })
            }
        }

        impl #b::Model for #name {
            type Key = #key_ty;
            const TABLE: &'static str = #table;
            const PRIMARY_KEY: &'static str = #key_col;
            const COLUMNS: &'static [#b::ColumnDef] = &[#(#defs),*];

            fn key(&self) -> #n::Value {
                #n::Value::from(::core::clone::Clone::clone(&self.#key_ident))
            }

            fn values(&self) -> ::std::vec::Vec<(&'static str, #n::Value)> {
                ::std::vec![#(#values),*]
            }
        }

        #[allow(dead_code)]
        impl #name {
            #(#consts)*
        }
    })
}
