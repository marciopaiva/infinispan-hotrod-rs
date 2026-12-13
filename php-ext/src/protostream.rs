//! `Infinispan\ProtoStream`: the `WrappedMessage` format the Java client
//! and the others store keys and values in (ADR 0044), as static helpers
//! over `hotrod_protocol::protostream`. The extension stays a byte API:
//! the user encodes messages with the Protobuf library of their choice
//! and wraps them here.

use ext_php_rs::binary::Binary;
use ext_php_rs::boxed::ZBox;
use ext_php_rs::flags::ClassFlags;
use ext_php_rs::prelude::*;
use ext_php_rs::types::ZendHashTable;
use hotrod_protocol::protostream::{
    unwrap, wrap_message, wrap_message_with_id, wrap_scalar, MessageType, Wrapped,
};
use hotrod_protocol::QueryValue;

use crate::errors::invalid;
use crate::table;

#[php_class]
#[php(name = "Infinispan\\ProtoStream")]
#[php(flags = ClassFlags::Final)]
pub struct ProtoStream;

fn wrapped(value: QueryValue) -> Binary<u8> {
    Binary::from(wrap_scalar(&value))
}

#[php_impl]
impl ProtoStream {
    /// A string, as the Java client wraps a `String`.
    pub fn wrap_string(value: String) -> Binary<u8> {
        wrapped(QueryValue::String(value))
    }

    /// An integer as an `int32`, as the Java client wraps an `Integer`.
    /// A value outside the 32-bit range is an error, not truncated.
    pub fn wrap_int32(value: i64) -> PhpResult<Binary<u8>> {
        let value = i32::try_from(value)
            .map_err(|_| invalid(format!("{value} does not fit in an int32")))?;
        Ok(wrapped(QueryValue::Int32(value)))
    }

    /// An integer as an `int64`, as the Java client wraps a `Long`.
    pub fn wrap_int64(value: i64) -> Binary<u8> {
        wrapped(QueryValue::Int64(value))
    }

    pub fn wrap_bool(value: bool) -> Binary<u8> {
        wrapped(QueryValue::Bool(value))
    }

    /// A float as a `double`, as the Java client wraps a `Double`.
    pub fn wrap_double(value: f64) -> Binary<u8> {
        wrapped(QueryValue::Double(value))
    }

    /// A byte string as `bytes`, as the Java client wraps a `byte[]`.
    pub fn wrap_bytes(value: Binary<u8>) -> Binary<u8> {
        wrapped(QueryValue::Bytes(value.into()))
    }

    /// A message's own Protobuf bytes, named by its full Protobuf name
    /// (`package.Message`).
    pub fn wrap_message(type_name: String, message: Binary<u8>) -> Binary<u8> {
        let message: Vec<u8> = message.into();
        Binary::from(wrap_message(&type_name, &message))
    }

    /// A message's own Protobuf bytes, identified by the numeric id its
    /// schema gives the type, as the Java client writes such a type.
    pub fn wrap_message_with_id(type_id: i64, message: Binary<u8>) -> PhpResult<Binary<u8>> {
        let type_id = u32::try_from(type_id)
            .map_err(|_| invalid(format!("type id {type_id} is out of range")))?;
        let message: Vec<u8> = message.into();
        Ok(Binary::from(wrap_message_with_id(type_id, &message)))
    }

    /// What a wrapped key or value holds: `type` and `value` for a
    /// scalar, or `type` `message` with `type_name` or `type_id` and the
    /// message's own bytes in `message`.
    pub fn unwrap(wrapped: Binary<u8>) -> PhpResult<ZBox<ZendHashTable>> {
        let bytes: Vec<u8> = wrapped.into();
        let unwrapped = unwrap(&bytes).map_err(|err| invalid(err.to_string()))?;
        table(|out| match unwrapped {
            Wrapped::Message {
                message_type,
                bytes,
            } => {
                out.insert("type", "message")?;
                match message_type {
                    MessageType::Name(name) => {
                        out.insert("type_name", name)?;
                        out.insert("type_id", ())?;
                    }
                    MessageType::Id(id) => {
                        out.insert("type_name", ())?;
                        out.insert("type_id", i64::from(id))?;
                    }
                    // MessageType is non-exhaustive.
                    _ => {
                        out.insert("type_name", ())?;
                        out.insert("type_id", ())?;
                    }
                }
                out.insert("message", Binary::from(bytes))
            }
            Wrapped::Scalar(value) => scalar(out, value),
            // Wrapped is non-exhaustive.
            _ => out.insert("type", "unknown"),
        })
    }
}

fn scalar(out: &mut ZendHashTable, value: QueryValue) -> ext_php_rs::error::Result<()> {
    match value {
        QueryValue::String(v) => {
            out.insert("type", "string")?;
            out.insert("value", v)
        }
        QueryValue::Int32(v) => {
            out.insert("type", "int32")?;
            out.insert("value", i64::from(v))
        }
        QueryValue::Int64(v) => {
            out.insert("type", "int64")?;
            out.insert("value", v)
        }
        QueryValue::UInt32(v) => {
            out.insert("type", "uint32")?;
            out.insert("value", i64::from(v))
        }
        QueryValue::UInt64(v) => {
            out.insert("type", "uint64")?;
            // Above PHP_INT_MAX, a numeric string keeps every digit.
            match i64::try_from(v) {
                Ok(v) => out.insert("value", v),
                Err(_) => out.insert("value", v.to_string()),
            }
        }
        QueryValue::Bool(v) => {
            out.insert("type", "bool")?;
            out.insert("value", v)
        }
        QueryValue::Double(v) => {
            out.insert("type", "double")?;
            out.insert("value", v)
        }
        QueryValue::Float(v) => {
            out.insert("type", "float")?;
            out.insert("value", f64::from(v))
        }
        QueryValue::Bytes(v) => {
            out.insert("type", "bytes")?;
            out.insert("value", Binary::from(v))
        }
        QueryValue::Null => {
            out.insert("type", "null")?;
            out.insert("value", ())
        }
        _ => {
            out.insert("type", "unknown")?;
            out.insert("value", ())
        }
    }
}
