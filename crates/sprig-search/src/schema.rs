//! The Tantivy schema of an index generation (its fields and analyzers,
//! which highlights and query terms read), and keys.
//!
//! | Field | Tantivy | Use |
//! |---|---|---|
//! | `_key` | bytes, indexed, stored | The encoded key: deletes by term, hits |
//! | `f<n>` text kinds | text with positions, not stored | The field's analyzer |
//! | `f<n>` keyword | raw string, fast when filter, sort or facet | Exact match |
//! | `f<n>` number, date, bool | f64, date, bool, indexed, fast when needed | Ranges, sorts |
//! | `_dyn` | JSON object, text | `dynamic` mappings and `$**` |
//!
//! Text is never stored: rows are fetched from their tables for output and
//! highlights. A **key** is the row's primary key ([`Key`]): a table's
//! key columns, encoded so the gateway can write them back as SQL
//! literals, or a collection's `_id` bytes as stored.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};
use serde_json::Value as Json;
use sprig_common::{Result, SprigError};
use tantivy::schema::{
    BytesOptions, DateOptions, FacetOptions, Field, IndexRecordOption, JsonObjectOptions,
    NumericOptions, Schema, TextFieldIndexing, TextOptions,
};

use crate::analyze::{Analyzers, CustomAnalyzer};
use crate::def::{FieldDef, FieldKind, IndexDef, Model};

/// One part of a table's key, as read from a row.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum KeyPart {
    /// A signed integer.
    #[serde(rename = "i")]
    Int(i64),
    /// An unsigned integer.
    #[serde(rename = "u")]
    UInt(u64),
    /// A string.
    #[serde(rename = "s")]
    Str(String),
    /// Bytes.
    #[serde(rename = "b")]
    Bin(Vec<u8>),
    /// Anything else, as SQL text (decimals, dates).
    #[serde(rename = "t")]
    Text(String),
}

fn quote_str(s: &str) -> String {
    let mut o = String::with_capacity(s.len() + 2);
    o.push('\'');
    for c in s.chars() {
        match c {
            '\'' => o.push_str("''"),
            '\\' => o.push_str("\\\\"),
            '\0' => o.push_str("\\0"),
            c => o.push(c),
        }
    }
    o.push('\'');
    o
}

fn hex(b: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut s = String::with_capacity(b.len() * 2 + 3);
    s.push_str("X'");
    for x in b {
        let _ = write!(s, "{x:02X}");
    }
    s.push('\'');
    s
}

impl KeyPart {
    /// The part as a SQL literal.
    #[must_use]
    pub fn sql(&self) -> String {
        match self {
            Self::Int(i) => i.to_string(),
            Self::UInt(u) => u.to_string(),
            Self::Str(s) | Self::Text(s) => quote_str(s),
            Self::Bin(b) => hex(b),
        }
    }
}

/// A key: the bytes in `_key`.
#[derive(
    Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
pub struct Key(pub Vec<u8>);

impl Key {
    /// A table key from its parts.
    #[must_use]
    pub fn of_parts(parts: &[KeyPart]) -> Self {
        Self(serde_json::to_vec(parts).unwrap_or_default())
    }

    /// A table key's parts.
    ///
    /// # Errors
    /// Internal for bytes that aren't a table key.
    pub fn parts(&self) -> Result<Vec<KeyPart>> {
        serde_json::from_slice(&self.0)
            .map_err(|e| SprigError::internal(format!("search key is not a table key: {e}")))
    }

    /// The key as a SQL literal: a value, or a row `(a, b)`.
    ///
    /// # Errors
    /// As [`Key::parts`].
    pub fn sql(&self, model: Model) -> Result<String> {
        if model != Model::Table {
            return Ok(hex(&self.0));
        }
        let p = self.parts()?;
        Ok(if p.len() == 1 {
            p[0].sql()
        } else {
            format!(
                "({})",
                p.iter().map(KeyPart::sql).collect::<Vec<_>>().join(", ")
            )
        })
    }
}

/// A column or document value, as extraction reads it.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum Val {
    /// SQL `NULL` or JSON `null`.
    Null,
    /// A boolean.
    Bool(bool),
    /// An integer.
    Int(i64),
    /// An unsigned integer.
    UInt(u64),
    /// A float.
    Float(f64),
    /// Text (also decimals and dates as text).
    Str(String),
    /// Bytes.
    Bytes(Vec<u8>),
    /// A JSON value (JSON columns, documents).
    Json(Json),
}

/// A Tantivy schema of one generation, with its fields and analyzers.
#[derive(Debug, Clone)]
pub struct IndexSchema {
    /// The definition.
    pub def: IndexDef,
    /// The schema.
    pub schema: Schema,
    /// `_key`.
    pub key: Field,
    /// `_dyn` (dynamic indexes): every value by path.
    pub dynamic: Option<Field>,
    /// `_all` (dynamic indexes): every string, for queries naming no path.
    pub all: Option<Field>,
    /// Field number → Tantivy field.
    pub fields: HashMap<u16, Field>,
    /// The analyzers.
    pub analyzers: Analyzers,
}

fn text_options(registered: &str, fast: bool) -> TextOptions {
    let o = TextOptions::default().set_indexing_options(
        TextFieldIndexing::default()
            .set_tokenizer(registered)
            .set_index_option(IndexRecordOption::WithFreqsAndPositions),
    );
    if fast { o.set_fast("raw") } else { o }
}

impl IndexSchema {
    /// Builds the schema of `def`.
    ///
    /// # Errors
    /// 39828 for analyzers that aren't defined.
    pub fn build(def: &IndexDef, customs: &[CustomAnalyzer]) -> Result<Self> {
        let names = def.analyzer_names();
        let analyzers = Analyzers::resolve(names.iter().map(String::as_str), customs)?;
        let mut b = Schema::builder();
        let key = b.add_bytes_field("_key", BytesOptions::default().set_indexed().set_stored());
        let mut fields = HashMap::new();
        for f in &def.fields {
            let name = format!("f{}", f.field_no);
            let fast = f.fast();
            let field = match f.kind {
                FieldKind::Text | FieldKind::Autocomplete | FieldKind::Substring => {
                    let a = analyzers.get(f.index_analyzer(&def.default_analyzer))?;
                    b.add_text_field(&name, text_options(&a.registered, false))
                }
                FieldKind::Keyword => {
                    let o = TextOptions::default().set_indexing_options(
                        TextFieldIndexing::default()
                            .set_tokenizer("raw")
                            .set_index_option(IndexRecordOption::Basic),
                    );
                    b.add_text_field(&name, if fast { o.set_fast("raw") } else { o })
                }
                FieldKind::Number => {
                    let o = NumericOptions::default().set_indexed();
                    b.add_f64_field(&name, if fast { o.set_fast() } else { o })
                }
                FieldKind::Date => {
                    let o = DateOptions::default().set_indexed();
                    b.add_date_field(&name, if fast { o.set_fast() } else { o })
                }
                FieldKind::Bool => {
                    let o = NumericOptions::default().set_indexed();
                    b.add_bool_field(&name, if fast { o.set_fast() } else { o })
                }
                FieldKind::Facet => b.add_facet_field(&name, FacetOptions::default()),
            };
            fields.insert(f.field_no, field);
        }
        let dyn_tok = analyzers
            .get(&def.default_analyzer)
            .map_or_else(|_| "default".to_owned(), |a| a.registered.clone());
        let all = def
            .dynamic
            .then(|| b.add_text_field("_all", text_options(&dyn_tok, false)));
        let dynamic = def.dynamic.then(|| {
            let a = dyn_tok.clone();
            b.add_json_field(
                "_dyn",
                JsonObjectOptions::default().set_indexing_options(
                    TextFieldIndexing::default()
                        .set_tokenizer(&a)
                        .set_index_option(IndexRecordOption::WithFreqsAndPositions),
                ),
            )
        });
        Ok(Self {
            def: def.clone(),
            schema: b.build(),
            key,
            dynamic,
            all,
            fields,
            analyzers,
        })
    }

    /// The Tantivy field of `f`.
    ///
    /// # Errors
    /// Internal when the schema doesn't have it (a bug).
    pub fn field(&self, f: &FieldDef) -> Result<Field> {
        self.fields
            .get(&f.field_no)
            .copied()
            .ok_or_else(|| SprigError::internal(format!("no Tantivy field for '{}'", f.name)))
    }
}

/// A key part from text (a fetched row's key column), by the column's type.
#[must_use]
pub fn key_part_from_text(text: &[u8], ty: &str) -> KeyPart {
    let t = ty.to_ascii_lowercase();
    if t.contains("int") || t == "year" {
        let s = String::from_utf8_lossy(text);
        if let Ok(i) = s.parse::<i64>() {
            return KeyPart::Int(i);
        }
        if let Ok(u) = s.parse::<u64>() {
            return KeyPart::UInt(u);
        }
    }
    if t.contains("binary") || t.contains("blob") {
        return KeyPart::Bin(text.to_vec());
    }
    if t.contains("char") || t.contains("text") || t == "enum" || t == "set" {
        return KeyPart::Str(String::from_utf8_lossy(text).into_owned());
    }
    KeyPart::Text(String::from_utf8_lossy(text).into_owned())
}

/// A key-value namespace value as JSON: its JSON text, else a string.
#[must_use]
pub fn kv_value(b: &[u8]) -> Json {
    serde_json::from_slice(b)
        .unwrap_or_else(|_| Json::String(String::from_utf8_lossy(b).into_owned()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_render_as_sql() {
        let k = Key::of_parts(&[KeyPart::Int(7), KeyPart::Str("o'k".into())]);
        assert_eq!(k.sql(Model::Table).unwrap(), "(7, 'o''k')");
        assert_eq!(Key(vec![1, 255]).sql(Model::Collection).unwrap(), "X'01FF'");
    }
}
