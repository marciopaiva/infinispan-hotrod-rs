//! Remote query (Ickle) parameters and results, between PHP values and
//! `hotrod_protocol::QueryValue` (ADR 0013).

use ext_php_rs::binary::Binary;
use ext_php_rs::boxed::ZBox;
use ext_php_rs::prelude::*;
use ext_php_rs::types::{ZendHashTable, Zval};
use hotrod_protocol::{QueryResult, QueryRow, QueryValue};

use crate::errors::invalid;
use crate::table;

/// A query's named parameters, from a PHP array of name to scalar.
pub(crate) fn params(values: &ZendHashTable) -> PhpResult<Vec<(String, QueryValue)>> {
    values
        .iter()
        .map(|(name, value)| {
            let name = name.to_string();
            let converted = param(value).ok_or_else(|| {
                invalid(format!("query parameter `{name}` must be a scalar or null"))
            })?;
            Ok((name, converted))
        })
        .collect()
}

fn param(value: &Zval) -> Option<QueryValue> {
    if value.is_null() {
        Some(QueryValue::Null)
    } else if value.is_bool() {
        value.bool().map(QueryValue::Bool)
    } else if value.is_long() {
        value.long().map(QueryValue::Int64)
    } else if value.is_double() {
        value.double().map(QueryValue::Double)
    } else if value.is_string() {
        value.string().map(QueryValue::String)
    } else {
        None
    }
}

/// One projected column as a PHP value; bytes become a string.
pub(crate) fn column(row: &mut ZendHashTable, value: QueryValue) -> ext_php_rs::error::Result<()> {
    match value {
        QueryValue::String(text) => row.push(text),
        QueryValue::Int64(n) => row.push(n),
        QueryValue::Int32(n) => row.push(i64::from(n)),
        QueryValue::UInt64(n) => row.push(i64::try_from(n).unwrap_or(i64::MAX)),
        QueryValue::UInt32(n) => row.push(i64::from(n)),
        QueryValue::Double(n) => row.push(n),
        QueryValue::Float(n) => row.push(f64::from(n)),
        QueryValue::Bool(b) => row.push(b),
        QueryValue::Bytes(bytes) => row.push(Binary::from(bytes)),
        QueryValue::Null => row.push(()),
        // QueryValue is non-exhaustive: a future kind arrives as null
        // rather than failing the whole result.
        _ => row.push(()),
    }
}

/// An entity's own Protobuf bytes, for `google/protobuf` or any other
/// library to decode (ADR 0044). The server returns the stored value,
/// a `WrappedMessage`; a value stored another way stays as it is.
pub(crate) fn entity(stored: Vec<u8>) -> Vec<u8> {
    match hotrod_protocol::protostream::unwrap(&stored) {
        Ok(hotrod_protocol::protostream::Wrapped::Message { bytes, .. }) => bytes,
        _ => stored,
    }
}

/// `hit_count`, `hit_count_exact` and `rows`: each row is the entity's
/// Protobuf bytes, or a list of the projected columns.
pub(crate) fn result(result: QueryResult) -> PhpResult<ZBox<ZendHashTable>> {
    table(|out| {
        out.insert("hit_count", i64::from(result.hit_count))?;
        out.insert("hit_count_exact", result.hit_count_exact)?;
        let mut rows = ZendHashTable::new();
        for row in result.rows {
            match row {
                QueryRow::Entity(bytes) => rows.push(Binary::from(entity(bytes)))?,
                QueryRow::Columns(columns) => {
                    let mut list = ZendHashTable::new();
                    for value in columns {
                        column(&mut list, value)?;
                    }
                    rows.push(list)?;
                }
            }
        }
        out.insert("rows", rows)?;
        Ok(())
    })
}
