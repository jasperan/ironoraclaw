//! [`Filter`] → Oracle SQL translation, ordered-projection value encoding, and
//! the whole-token full-text matcher shared by `Filter::Fts` and
//! `Filter::FtsRanked`.
//!
//! The indexed projection is stored as JSON text in a `CLOB` checked with
//! `IS JSON`; predicates read it through `JSON_VALUE` / `JSON_EXISTS`.
//! `IndexKey` is validated as `[A-Za-z_][A-Za-z0-9_]*`, so splicing a key into
//! a JSON path expression is safe — the same rule the PostgreSQL translator
//! relies on. Every *value* is a bind parameter.

use std::collections::HashSet;

use ironclaw_host_api::path::VirtualPath;

use super::sql::{Param, Vc};
use crate::db::escape_like_literal;
use crate::{FilesystemError, FilesystemOperation, Filter, IndexKey, IndexValue};

fn unsupported(path: &VirtualPath) -> FilesystemError {
    FilesystemError::Unsupported {
        path: path.clone(),
        operation: FilesystemOperation::Query,
    }
}

/// `JSON_VALUE` of one indexed key as text (Oracle renders numbers and
/// booleans as their JSON text, matching PostgreSQL's `indexed->>'key'`).
fn json_text(key: &IndexKey) -> String {
    format!(
        "JSON_VALUE(indexed, '$.{}' RETURNING VARCHAR2(4000) NULL ON ERROR)",
        key.as_str()
    )
}

/// `JSON_EXISTS` guard pinning the stored JSON type at `key`.
fn json_type_guard(key: &IndexKey, json_type: &str) -> String {
    format!(
        "JSON_EXISTS(indexed, '$.{}?(@.type() == \"{json_type}\")')",
        key.as_str()
    )
}

fn json_type_of(value: &IndexValue) -> &'static str {
    match value {
        IndexValue::Text(_) | IndexValue::Bytes(_) => "string",
        IndexValue::I64(_) => "number",
        IndexValue::Bool(_) => "boolean",
    }
}

fn push_param(params: &mut Vec<Param>, param: Param) -> usize {
    params.push(param);
    params.len()
}

fn text_of(path: &VirtualPath, value: &IndexValue) -> Result<String, FilesystemError> {
    match value {
        IndexValue::Text(text) => Ok(text.clone()),
        IndexValue::I64(number) => Ok(number.to_string()),
        IndexValue::Bool(flag) => Ok(flag.to_string()),
        IndexValue::Bytes(_) => Err(unsupported(path)),
    }
}

/// Translate `filter` into a WHERE fragment appended to `out`, binding values
/// as `:N` placeholders numbered from `params.len() + 1`.
pub(super) fn translate_filter(
    path: &VirtualPath,
    filter: &Filter,
    out: &mut String,
    params: &mut Vec<Param>,
) -> Result<(), FilesystemError> {
    match filter {
        Filter::All => out.push_str("1 = 1"),
        Filter::Eq { key, value } => {
            let text = text_of(path, value)?;
            if text.is_empty() {
                // Oracle stores '' as NULL, so an empty-string equality cannot
                // be expressed as `JSON_VALUE(..) = :n`; ask the JSON engine.
                out.push_str(&format!(
                    "JSON_EXISTS(indexed, '$?(@.{} == \"\")')",
                    key.as_str()
                ));
            } else {
                let n = push_param(params, Param::Text(Vc::new(text)));
                out.push_str(&format!("({} = :{n})", json_text(key)));
            }
        }
        Filter::PrefixOn { key, value } => {
            let IndexValue::Text(prefix) = value else {
                return Err(unsupported(path));
            };
            let n = push_param(
                params,
                Param::Text(Vc::new(format!("{}%", escape_like_literal(prefix)))),
            );
            out.push_str(&format!("({} LIKE :{n} ESCAPE '!')", json_text(key)));
        }
        Filter::Range { key, lo, hi } => {
            if std::mem::discriminant(lo) != std::mem::discriminant(hi) {
                return Err(unsupported(path));
            }
            let guard = json_type_guard(key, json_type_of(lo));
            match (lo, hi) {
                (IndexValue::I64(lo), IndexValue::I64(hi)) => {
                    let lo_n = push_param(params, Param::Int(*lo));
                    let hi_n = push_param(params, Param::Int(*hi));
                    out.push_str(&format!(
                        "({guard} AND JSON_VALUE(indexed, '$.{}' RETURNING NUMBER NULL ON ERROR) \
                         BETWEEN :{lo_n} AND :{hi_n})",
                        key.as_str()
                    ));
                }
                _ => {
                    let lo_n = push_param(params, Param::Text(Vc::new(text_of(path, lo)?)));
                    let hi_n = push_param(params, Param::Text(Vc::new(text_of(path, hi)?)));
                    out.push_str(&format!(
                        "({guard} AND {} BETWEEN :{lo_n} AND :{hi_n})",
                        json_text(key)
                    ));
                }
            }
        }
        Filter::Fts { key, query } => {
            fts_all_terms_predicate(key, &crate::index::plain_fts_terms(query), out, params);
        }
        // Ranking filters are evaluated by the top-level `query` path, never
        // as a nested WHERE predicate (same contract as every other backend).
        Filter::VectorNearest { .. } | Filter::FtsRanked { .. } => {
            return Err(unsupported(path));
        }
        Filter::And(children) => translate_compound(path, children, " AND ", "1 = 1", out, params)?,
        Filter::Or(children) => translate_compound(path, children, " OR ", "1 = 0", out, params)?,
    }
    Ok(())
}

fn translate_compound(
    path: &VirtualPath,
    children: &[Filter],
    joiner: &str,
    empty_identity: &str,
    out: &mut String,
    params: &mut Vec<Param>,
) -> Result<(), FilesystemError> {
    if children.is_empty() {
        out.push_str(empty_identity);
        return Ok(());
    }
    out.push('(');
    for (index, child) in children.iter().enumerate() {
        if index > 0 {
            out.push_str(joiner);
        }
        translate_filter(path, child, out, params)?;
    }
    out.push(')');
    Ok(())
}

/// Whole-token, case-insensitive regex for one FTS term. Terms come from
/// `plain_fts_terms`, which yields Unicode-alphanumeric strings only, so the
/// term can never carry regex metacharacters; it is still bound, not spliced.
fn fts_term_pattern(term: &str) -> String {
    format!("(^|[^[:alnum:]]){}($|[^[:alnum:]])", term.to_lowercase())
}

fn fts_term_predicate(key: &IndexKey, term: &str, params: &mut Vec<Param>) -> String {
    let n = push_param(params, Param::Text(Vc::new(fts_term_pattern(term))));
    format!(
        "REGEXP_LIKE(JSON_VALUE(indexed, '$.{}' RETURNING CLOB NULL ON ERROR), :{n}, 'i')",
        key.as_str()
    )
}

/// `Filter::Fts`: every content term must appear as a whole token. An empty
/// term set matches nothing, like the in-memory reference.
pub(super) fn fts_all_terms_predicate(
    key: &IndexKey,
    terms: &[String],
    out: &mut String,
    params: &mut Vec<Param>,
) {
    if terms.is_empty() {
        out.push_str("1 = 0");
        return;
    }
    let predicates: Vec<String> = terms
        .iter()
        .map(|term| fts_term_predicate(key, term, params))
        .collect();
    out.push('(');
    out.push_str(&predicates.join(" AND "));
    out.push(')');
}

/// `Filter::FtsRanked` candidate predicate: at least one term matches.
pub(super) fn fts_any_term_predicate(
    key: &IndexKey,
    terms: &[String],
    out: &mut String,
    params: &mut Vec<Param>,
) {
    let predicates: Vec<String> = terms
        .iter()
        .map(|term| fts_term_predicate(key, term, params))
        .collect();
    out.push('(');
    out.push_str(&predicates.join(" OR "));
    out.push(')');
}

/// Relevance score for `Filter::FtsRanked`: the number of DISTINCT query terms
/// present as whole tokens — the same coverage score as the in-memory
/// reference, so a record matching more terms always outranks one matching
/// fewer.
pub(super) fn fts_term_coverage(stored: &str, terms: &[String]) -> usize {
    let tokens: HashSet<String> = stored
        .to_lowercase()
        .split(|character: char| !character.is_alphanumeric())
        .filter(|token| !token.is_empty())
        .map(str::to_string)
        .collect();
    let distinct: HashSet<String> = terms.iter().map(|term| term.to_lowercase()).collect();
    distinct
        .iter()
        .filter(|term| tokens.contains(term.as_str()))
        .count()
}

/// Maximum encoded width of one ordered-projection key column.
pub(super) const ORDERED_VALUE_MAX_BYTES: usize = 2000;

/// Order-preserving text encoding of an [`IndexValue`] for the ordered
/// projection columns.
///
/// A one-character type tag follows `IndexValue`'s derived `Ord` (`Bool` <
/// `I64` < `Text` < `Bytes`), so mixed-type keys sort exactly like the
/// in-memory reference. Integers flip the sign bit and render as fixed-width
/// hex, so byte order equals numeric order. Text is stored verbatim after the
/// tag: under `NLS_COMP=BINARY` an AL32UTF8 `VARCHAR2` compares in UTF-8 byte
/// order, which is Unicode scalar order — Rust's `str` order. The tag also
/// guarantees the encoding is never the empty string Oracle would store as
/// NULL.
pub(super) fn encode_ordered_value(value: &IndexValue) -> String {
    match value {
        IndexValue::Bool(flag) => format!("0{}", u8::from(*flag)),
        IndexValue::I64(number) => format!("1{:016X}", (*number as u64) ^ (1_u64 << 63)),
        IndexValue::Text(text) => format!("2{text}"),
        IndexValue::Bytes(bytes) => {
            let mut encoded = String::with_capacity(1 + bytes.len() * 2);
            encoded.push('3');
            for byte in bytes {
                encoded.push_str(&format!("{byte:02X}"));
            }
            encoded
        }
    }
}

pub(super) fn checked_ordered_value(
    path: &VirtualPath,
    value: &IndexValue,
) -> Result<String, FilesystemError> {
    let encoded = encode_ordered_value(value);
    if encoded.len() > ORDERED_VALUE_MAX_BYTES {
        return Err(FilesystemError::Backend {
            path: path.clone(),
            operation: FilesystemOperation::WriteFile,
            reason: format!(
                "ordered index value exceeds the {ORDERED_VALUE_MAX_BYTES}-byte Oracle projection width"
            ),
        });
    }
    Ok(encoded)
}

/// Render an embedding as the JSON-array literal `TO_VECTOR` accepts.
pub(super) fn vector_literal(values: &[f32]) -> String {
    let mut literal = String::with_capacity(values.len() * 12 + 2);
    literal.push('[');
    for (index, value) in values.iter().enumerate() {
        if index > 0 {
            literal.push(',');
        }
        literal.push_str(&format!("{value:e}"));
    }
    literal.push(']');
    literal
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ordered_encoding_preserves_integer_order_across_sign() {
        let mut values = [i64::MIN, -10, -1, 0, 1, 9, 10, i64::MAX];
        let encoded: Vec<String> = values
            .iter()
            .map(|v| encode_ordered_value(&IndexValue::I64(*v)))
            .collect();
        let mut sorted = encoded.clone();
        sorted.sort();
        assert_eq!(encoded, sorted);
        values.reverse();
        assert_ne!(
            encode_ordered_value(&IndexValue::I64(values[0])),
            encoded[0]
        );
    }

    #[test]
    fn ordered_encoding_matches_index_value_ord_across_types() {
        let values = [
            IndexValue::Bool(false),
            IndexValue::Bool(true),
            IndexValue::I64(-5),
            IndexValue::I64(7),
            IndexValue::Text(String::new()),
            IndexValue::Text("a".into()),
            IndexValue::Text("b".into()),
            IndexValue::Text("é".into()),
            IndexValue::Bytes(vec![0, 255]),
        ];
        let mut by_ord = values.to_vec();
        by_ord.sort();
        let mut by_encoding = values.to_vec();
        by_encoding.sort_by_key(encode_ordered_value);
        assert_eq!(by_ord, by_encoding);
        assert!(values.iter().all(|v| !encode_ordered_value(v).is_empty()));
    }

    #[test]
    fn fts_coverage_counts_distinct_whole_tokens() {
        let terms = vec!["Rust".to_string(), "oracle".to_string(), "rust".to_string()];
        assert_eq!(fts_term_coverage("rusty Oracle, rust!", &terms), 2);
        assert_eq!(fts_term_coverage("trust", &terms), 0);
    }

    #[test]
    fn fts_pattern_is_whole_token_and_lowercased() {
        assert_eq!(
            fts_term_pattern("Oracle"),
            "(^|[^[:alnum:]])oracle($|[^[:alnum:]])"
        );
    }

    #[test]
    fn vector_literal_round_trips_through_scientific_notation() {
        let literal = vector_literal(&[1.0, -0.5, 3.25e-8]);
        let parsed: Vec<f32> = serde_json::from_str(&literal).unwrap();
        assert_eq!(parsed, vec![1.0, -0.5, 3.25e-8]);
    }
}
