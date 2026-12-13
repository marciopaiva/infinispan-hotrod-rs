//! The ProtoStream encoding other Infinispan clients store keys and
//! values in (`docs/adr/0043-protostream-interop.md`).
//!
//! The Java client's default marshaller, and the Go, .NET, Node.js and
//! C++ clients' Protobuf support, store every key and value as a
//! `WrappedMessage` (`message-wrapping.proto` in infinispan/protostream):
//! a scalar in a field of its own, or a Protobuf message with its type
//! named in field 16, or identified by a numeric id in field 19. A cache
//! configured as `application/x-protostream` can only be queried when
//! every value in it is wrapped this way, and another client finds an
//! entry only when its key bytes are the ones that client would write.
//!
//! [`ProtoStreamMarshaller`] does this for a [`TypedCache`]: keys and
//! values of the types [`ProtoStream`] covers, each wrapped the way the
//! Java client wraps it. [`wrap_scalar`], [`wrap_message`] and
//! [`unwrap`] are the same encoding for callers working with bytes.
//!
//! This crate has no Protobuf library of its own. A message type
//! implements [`ProtoMessage`] with whatever library generated it; for
//! `prost`, [`proto_message!`](crate::proto_message) does it in one line.
//!
//! [`TypedCache`]: crate::TypedCache

use std::marker::PhantomData;

use crate::marshall::Marshaller;
use crate::protobuf_wire::{
    read_fixed32, read_fixed64, read_int32, read_int64, read_length_delimited, read_tag,
    read_varint, skip_field, write_fixed32, write_fixed64, write_int32, write_int64,
    write_length_delimited, write_tag, write_varint, WIRE_TYPE_FIXED32, WIRE_TYPE_FIXED64,
    WIRE_TYPE_LENGTH_DELIMITED, WIRE_TYPE_VARINT,
};
use crate::query::QueryValue;

pub(crate) const WRAPPED_DOUBLE: u32 = 1;
pub(crate) const WRAPPED_FLOAT: u32 = 2;
pub(crate) const WRAPPED_INT64: u32 = 3;
pub(crate) const WRAPPED_UINT64: u32 = 4;
pub(crate) const WRAPPED_INT32: u32 = 5;
pub(crate) const WRAPPED_BOOL: u32 = 8;
pub(crate) const WRAPPED_STRING: u32 = 9;
pub(crate) const WRAPPED_BYTES: u32 = 10;
pub(crate) const WRAPPED_UINT32: u32 = 11;
pub(crate) const WRAPPED_TYPE_NAME: u32 = 16;
pub(crate) const WRAPPED_MESSAGE: u32 = 17;
pub(crate) const WRAPPED_TYPE_ID: u32 = 19;
pub(crate) const WRAPPED_EMPTY: u32 = 26;

/// How a wrapped message names its type: by its full Protobuf name, or
/// by the numeric id a Java `@ProtoTypeId` gave it. The Java client
/// writes the id whenever the type has one.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum MessageType {
    Name(String),
    Id(u32),
}

impl std::fmt::Display for MessageType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            MessageType::Name(name) => write!(f, "`{name}`"),
            MessageType::Id(id) => write!(f, "type id {id}"),
        }
    }
}

/// What a `WrappedMessage` holds, as [`unwrap`] reads it.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Wrapped {
    /// A scalar, in the field its type uses. `QueryValue::Null` for
    /// `wrappedEmpty`.
    Scalar(QueryValue),
    /// A message: its type, and its own Protobuf bytes.
    Message {
        message_type: MessageType,
        bytes: Vec<u8>,
    },
}

/// Why bytes could not be read as ProtoStream, or not as the type asked
/// for. Never a wrong value: input that does not fit is reported, not
/// guessed at.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum ProtoStreamError {
    /// Not a well-formed `WrappedMessage`: truncated, a known field
    /// with the wrong wire type, a message with both or neither of a
    /// type name and a type id, or a scalar and a message together.
    #[error("malformed WrappedMessage: {0}")]
    Malformed(String),
    /// A well-formed `WrappedMessage` holding something other than the
    /// type asked for, such as an `int64` read as an `i32`, or another
    /// message type.
    #[error("expected {expected}, found {found}")]
    UnexpectedType { expected: String, found: String },
    /// The message's own bytes did not decode as its type.
    #[error("message {message_type} did not decode: {reason}")]
    Decode {
        message_type: String,
        reason: String,
    },
}

fn malformed(reason: impl Into<String>) -> ProtoStreamError {
    ProtoStreamError::Malformed(reason.into())
}

/// Writes `value` as a `WrappedMessage` into `buf`, in the field the
/// Java client uses for the same type.
pub(crate) fn write_scalar(buf: &mut Vec<u8>, value: &QueryValue) {
    match value {
        QueryValue::Double(v) => {
            write_tag(buf, WRAPPED_DOUBLE, WIRE_TYPE_FIXED64);
            write_fixed64(buf, v.to_bits());
        }
        QueryValue::Float(v) => {
            write_tag(buf, WRAPPED_FLOAT, WIRE_TYPE_FIXED32);
            write_fixed32(buf, v.to_bits());
        }
        QueryValue::Int64(v) => {
            write_tag(buf, WRAPPED_INT64, WIRE_TYPE_VARINT);
            write_int64(buf, *v);
        }
        QueryValue::UInt64(v) => {
            write_tag(buf, WRAPPED_UINT64, WIRE_TYPE_VARINT);
            write_varint(buf, *v);
        }
        QueryValue::Int32(v) => {
            write_tag(buf, WRAPPED_INT32, WIRE_TYPE_VARINT);
            write_int32(buf, *v);
        }
        QueryValue::UInt32(v) => {
            write_tag(buf, WRAPPED_UINT32, WIRE_TYPE_VARINT);
            write_varint(buf, u64::from(*v));
        }
        QueryValue::Bool(v) => {
            write_tag(buf, WRAPPED_BOOL, WIRE_TYPE_VARINT);
            write_varint(buf, u64::from(*v));
        }
        QueryValue::String(v) => {
            write_tag(buf, WRAPPED_STRING, WIRE_TYPE_LENGTH_DELIMITED);
            write_length_delimited(buf, v.as_bytes());
        }
        QueryValue::Bytes(v) => {
            write_tag(buf, WRAPPED_BYTES, WIRE_TYPE_LENGTH_DELIMITED);
            write_length_delimited(buf, v);
        }
        QueryValue::Null => {
            write_tag(buf, WRAPPED_EMPTY, WIRE_TYPE_VARINT);
            write_varint(buf, 1);
        }
    }
}

/// A scalar as a `WrappedMessage`, byte for byte what the Java client
/// writes for the same value: a `String` as `QueryValue::String`, an
/// `Integer` as `Int32`, a `Long` as `Int64`, a `byte[]` as `Bytes`.
pub fn wrap_scalar(value: &QueryValue) -> Vec<u8> {
    let mut buf = Vec::new();
    write_scalar(&mut buf, value);
    buf
}

/// A message as a `WrappedMessage`, named by its full Protobuf name
/// (`package.Message`), as the Java client writes a type with no
/// `@ProtoTypeId`.
pub fn wrap_message(type_name: &str, message: &[u8]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(type_name.len() + message.len() + 8);
    write_tag(&mut buf, WRAPPED_TYPE_NAME, WIRE_TYPE_LENGTH_DELIMITED);
    write_length_delimited(&mut buf, type_name.as_bytes());
    write_tag(&mut buf, WRAPPED_MESSAGE, WIRE_TYPE_LENGTH_DELIMITED);
    write_length_delimited(&mut buf, message);
    buf
}

/// A message as a `WrappedMessage`, identified by its numeric type id,
/// as the Java client writes a type with a `@ProtoTypeId`.
pub fn wrap_message_with_id(type_id: u32, message: &[u8]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(message.len() + 10);
    write_tag(&mut buf, WRAPPED_TYPE_ID, WIRE_TYPE_VARINT);
    write_varint(&mut buf, u64::from(type_id));
    write_tag(&mut buf, WRAPPED_MESSAGE, WIRE_TYPE_LENGTH_DELIMITED);
    write_length_delimited(&mut buf, message);
    buf
}

/// Reads one `WrappedMessage`. Fields may come in any order, and fields
/// this crate does not know are skipped, as Protobuf readers do; a
/// `WrappedMessage` with none of the fields it knows is malformed.
pub fn unwrap(bytes: &[u8]) -> Result<Wrapped, ProtoStreamError> {
    fn check_wire_type(field: u32, actual: u8, expected: u8) -> Result<(), ProtoStreamError> {
        if actual != expected {
            return Err(malformed(format!(
                "field {field} has wire type {actual}, expected {expected}"
            )));
        }
        Ok(())
    }
    // The primitives report a truncated buffer as this crate's `Error`;
    // here it is just malformed input.
    fn wire<T>(result: crate::error::Result<T>) -> Result<T, ProtoStreamError> {
        result.map_err(|err| match err {
            // Its reason alone: the query wording of its display does not
            // apply to a key or value.
            crate::error::Error::MalformedQueryResponse(reason) => malformed(reason),
            other => malformed(other.to_string()),
        })
    }
    fn utf8(bytes: Vec<u8>, what: &str) -> Result<String, ProtoStreamError> {
        String::from_utf8(bytes).map_err(|_| malformed(format!("{what} is not UTF-8")))
    }

    let mut pos = 0;
    let mut scalar: Option<QueryValue> = None;
    let mut type_id: Option<u32> = None;
    let mut type_name: Option<String> = None;
    let mut message: Option<Vec<u8>> = None;

    while let Some((field, wire_type)) = wire(read_tag(bytes, &mut pos))? {
        match field {
            WRAPPED_DOUBLE => {
                check_wire_type(field, wire_type, WIRE_TYPE_FIXED64)?;
                let bits = wire(read_fixed64(bytes, &mut pos))?;
                scalar = Some(QueryValue::Double(f64::from_bits(bits)));
            }
            WRAPPED_FLOAT => {
                check_wire_type(field, wire_type, WIRE_TYPE_FIXED32)?;
                let bits = wire(read_fixed32(bytes, &mut pos))?;
                scalar = Some(QueryValue::Float(f32::from_bits(bits)));
            }
            WRAPPED_INT64 => {
                check_wire_type(field, wire_type, WIRE_TYPE_VARINT)?;
                scalar = Some(QueryValue::Int64(wire(read_int64(bytes, &mut pos))?));
            }
            WRAPPED_UINT64 => {
                check_wire_type(field, wire_type, WIRE_TYPE_VARINT)?;
                scalar = Some(QueryValue::UInt64(wire(read_varint(bytes, &mut pos))?));
            }
            WRAPPED_INT32 => {
                check_wire_type(field, wire_type, WIRE_TYPE_VARINT)?;
                scalar = Some(QueryValue::Int32(wire(read_int32(bytes, &mut pos))?));
            }
            WRAPPED_BOOL => {
                check_wire_type(field, wire_type, WIRE_TYPE_VARINT)?;
                scalar = Some(QueryValue::Bool(wire(read_varint(bytes, &mut pos))? != 0));
            }
            WRAPPED_STRING => {
                check_wire_type(field, wire_type, WIRE_TYPE_LENGTH_DELIMITED)?;
                let raw = wire(read_length_delimited(bytes, &mut pos))?;
                scalar = Some(QueryValue::String(utf8(raw, "a wrapped string")?));
            }
            WRAPPED_BYTES => {
                check_wire_type(field, wire_type, WIRE_TYPE_LENGTH_DELIMITED)?;
                scalar = Some(QueryValue::Bytes(wire(read_length_delimited(
                    bytes, &mut pos,
                ))?));
            }
            WRAPPED_UINT32 => {
                check_wire_type(field, wire_type, WIRE_TYPE_VARINT)?;
                let value = wire(read_varint(bytes, &mut pos))?;
                let value = u32::try_from(value)
                    .map_err(|_| malformed(format!("uint32 value {value} is out of range")))?;
                scalar = Some(QueryValue::UInt32(value));
            }
            WRAPPED_TYPE_NAME => {
                check_wire_type(field, wire_type, WIRE_TYPE_LENGTH_DELIMITED)?;
                let raw = wire(read_length_delimited(bytes, &mut pos))?;
                type_name = Some(utf8(raw, "a type name")?);
            }
            WRAPPED_TYPE_ID => {
                check_wire_type(field, wire_type, WIRE_TYPE_VARINT)?;
                let value = wire(read_varint(bytes, &mut pos))?;
                type_id = Some(
                    u32::try_from(value)
                        .map_err(|_| malformed(format!("type id {value} is out of range")))?,
                );
            }
            WRAPPED_MESSAGE => {
                check_wire_type(field, wire_type, WIRE_TYPE_LENGTH_DELIMITED)?;
                message = Some(wire(read_length_delimited(bytes, &mut pos))?);
            }
            WRAPPED_EMPTY => {
                check_wire_type(field, wire_type, WIRE_TYPE_VARINT)?;
                wire(read_varint(bytes, &mut pos))?;
                scalar = Some(QueryValue::Null);
            }
            _ => wire(skip_field(bytes, &mut pos, wire_type))?,
        }
    }

    match (message, scalar) {
        (Some(_), Some(_)) => Err(malformed("it holds both a scalar and a message")),
        (Some(bytes), None) => {
            let message_type = match (type_name, type_id) {
                (Some(name), None) => MessageType::Name(name),
                (None, Some(id)) => MessageType::Id(id),
                (Some(_), Some(_)) => {
                    return Err(malformed("a message has both a type name and a type id"))
                }
                (None, None) => {
                    return Err(malformed("a message has neither a type name nor a type id"))
                }
            };
            Ok(Wrapped::Message {
                message_type,
                bytes,
            })
        }
        (None, Some(value)) => Ok(Wrapped::Scalar(value)),
        (None, None) => Err(malformed("it has no field this client knows")),
    }
}

/// A Protobuf message type, as [`ProtoStreamMarshaller`] stores it.
///
/// Implement it with the Protobuf library that generated the type; for
/// `prost` types, [`proto_message!`](crate::proto_message) writes it.
pub trait ProtoMessage: Sized {
    /// The message's full Protobuf name, `package.Message`, as declared
    /// in the schema registered with the server.
    const TYPE_NAME: &'static str;

    /// The numeric id, when the schema gives the type one (a Java
    /// `@ProtoTypeId`, a `@TypeId` comment in the `.proto`). The Java
    /// client writes the id instead of the name for such a type, and so
    /// does [`ProtoStreamMarshaller`], so the bytes match.
    const TYPE_ID: Option<u32> = None;

    /// Why [`decode`](Self::decode) failed.
    type Error: std::fmt::Display;

    /// The message's own Protobuf bytes.
    fn encode(&self) -> Vec<u8>;

    /// The message from its own Protobuf bytes.
    fn decode(bytes: &[u8]) -> Result<Self, Self::Error>;
}

/// A type [`ProtoStreamMarshaller`] can store: the scalars the Java
/// client stores (`String`, `i32` for `Integer`, `i64` for `Long`,
/// `bool`, `f64`, `f32`, `Vec<u8>` for `byte[]`) and every
/// [`ProtoMessage`].
///
/// Reading is strict: an `i32` reads only what was written as an `int32`,
/// never an `int64`, so a key written by one client as `Long` is not
/// silently read as another type.
pub trait ProtoStream: Sized {
    /// The value as a `WrappedMessage`.
    fn to_wrapped(&self) -> Vec<u8>;

    /// The value from a `WrappedMessage`.
    fn from_wrapped(bytes: &[u8]) -> Result<Self, ProtoStreamError>;
}

fn describe(wrapped: &Wrapped) -> String {
    match wrapped {
        Wrapped::Scalar(QueryValue::Double(_)) => "a double".to_string(),
        Wrapped::Scalar(QueryValue::Float(_)) => "a float".to_string(),
        Wrapped::Scalar(QueryValue::Int64(_)) => "an int64".to_string(),
        Wrapped::Scalar(QueryValue::UInt64(_)) => "a uint64".to_string(),
        Wrapped::Scalar(QueryValue::Int32(_)) => "an int32".to_string(),
        Wrapped::Scalar(QueryValue::UInt32(_)) => "a uint32".to_string(),
        Wrapped::Scalar(QueryValue::Bool(_)) => "a bool".to_string(),
        Wrapped::Scalar(QueryValue::String(_)) => "a string".to_string(),
        Wrapped::Scalar(QueryValue::Bytes(_)) => "bytes".to_string(),
        Wrapped::Scalar(QueryValue::Null) => "an empty value".to_string(),
        Wrapped::Message { message_type, .. } => format!("message {message_type}"),
    }
}

macro_rules! scalar_proto_stream {
    ($type:ty, $variant:ident, $expected:literal, |$value:ident| $to:expr) => {
        impl ProtoStream for $type {
            fn to_wrapped(&self) -> Vec<u8> {
                let $value = self;
                wrap_scalar(&QueryValue::$variant($to))
            }

            fn from_wrapped(bytes: &[u8]) -> Result<Self, ProtoStreamError> {
                match unwrap(bytes)? {
                    Wrapped::Scalar(QueryValue::$variant(value)) => Ok(value),
                    other => Err(ProtoStreamError::UnexpectedType {
                        expected: $expected.to_string(),
                        found: describe(&other),
                    }),
                }
            }
        }
    };
}

scalar_proto_stream!(String, String, "a string", |v| v.clone());
scalar_proto_stream!(i32, Int32, "an int32", |v| *v);
scalar_proto_stream!(i64, Int64, "an int64", |v| *v);
scalar_proto_stream!(bool, Bool, "a bool", |v| *v);
scalar_proto_stream!(f64, Double, "a double", |v| *v);
scalar_proto_stream!(f32, Float, "a float", |v| *v);
scalar_proto_stream!(Vec<u8>, Bytes, "bytes", |v| v.clone());

fn expected_message<T: ProtoMessage>() -> String {
    match T::TYPE_ID {
        Some(id) => format!("message `{}` (type id {id})", T::TYPE_NAME),
        None => format!("message `{}`", T::TYPE_NAME),
    }
}

fn decode_message<T: ProtoMessage>(bytes: &[u8]) -> Result<T, ProtoStreamError> {
    T::decode(bytes).map_err(|err| ProtoStreamError::Decode {
        message_type: T::TYPE_NAME.to_string(),
        reason: err.to_string(),
    })
}

impl<T: ProtoMessage> ProtoStream for T {
    fn to_wrapped(&self) -> Vec<u8> {
        match T::TYPE_ID {
            Some(id) => wrap_message_with_id(id, &self.encode()),
            None => wrap_message(T::TYPE_NAME, &self.encode()),
        }
    }

    fn from_wrapped(bytes: &[u8]) -> Result<Self, ProtoStreamError> {
        let wrapped = unwrap(bytes)?;
        let matches = match &wrapped {
            Wrapped::Message {
                message_type: MessageType::Name(name),
                ..
            } => name == T::TYPE_NAME,
            Wrapped::Message {
                message_type: MessageType::Id(id),
                ..
            } => T::TYPE_ID == Some(*id),
            Wrapped::Scalar(_) => false,
        };
        match wrapped {
            Wrapped::Message { bytes, .. } if matches => decode_message(&bytes),
            other => Err(ProtoStreamError::UnexpectedType {
                expected: expected_message::<T>(),
                found: describe(&other),
            }),
        }
    }
}

/// A [`Marshaller`] that stores keys or values the way the Java client's
/// ProtoStream marshaller does, so the same entries are readable,
/// writable and queryable from every Infinispan client.
///
/// ```no_run
/// # async fn example(client: &hotrod_protocol::HotRodClient) -> hotrod_protocol::Result<()> {
/// use hotrod_protocol::{Expiration, ProtoMessage, ProtoStreamMarshaller};
///
/// struct Product { name: String, price: i32 }
/// # impl ProtoMessage for Product {
/// #     const TYPE_NAME: &'static str = "shop.Product";
/// #     type Error = std::convert::Infallible;
/// #     fn encode(&self) -> Vec<u8> { unimplemented!() }
/// #     fn decode(_: &[u8]) -> Result<Self, Self::Error> { unimplemented!() }
/// # }
///
/// let products = client.cache("products").typed(
///     ProtoStreamMarshaller::<String>::new(),
///     ProtoStreamMarshaller::<Product>::new(),
/// );
/// products
///     .put(&"p1".to_string(), &Product { name: "pen".into(), price: 3 },
///          Expiration::Default, Expiration::Default)
///     .await?;
/// # Ok(())
/// # }
/// ```
///
/// Every value in a cache that is queried must be written this way: one
/// value written without the wrapper breaks every query on the cache.
pub struct ProtoStreamMarshaller<T>(PhantomData<fn() -> T>);

impl<T> ProtoStreamMarshaller<T> {
    pub fn new() -> Self {
        Self(PhantomData)
    }
}

impl<T> Default for ProtoStreamMarshaller<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> Clone for ProtoStreamMarshaller<T> {
    fn clone(&self) -> Self {
        Self::new()
    }
}

impl<T> std::fmt::Debug for ProtoStreamMarshaller<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ProtoStreamMarshaller<{}>", std::any::type_name::<T>())
    }
}

impl<T: ProtoStream> Marshaller for ProtoStreamMarshaller<T> {
    type Value = T;
    type Error = ProtoStreamError;

    fn marshall(&self, value: &T) -> Result<Vec<u8>, ProtoStreamError> {
        Ok(value.to_wrapped())
    }

    fn unmarshall(&self, bytes: &[u8]) -> Result<T, ProtoStreamError> {
        T::from_wrapped(bytes)
    }
}

/// Implements [`ProtoMessage`] for a `prost` message type, without this
/// crate depending on `prost`:
///
/// ```ignore
/// hotrod_protocol::proto_message!(Product, "shop.Product");
/// // a type with a numeric id in the schema:
/// hotrod_protocol::proto_message!(Tagged, "shop.Tagged", id = 100001);
/// ```
///
/// The calling crate must depend on `prost`.
#[macro_export]
macro_rules! proto_message {
    ($type:ty, $name:expr) => {
        $crate::proto_message!(@impl $type, $name, ::core::option::Option::None);
    };
    ($type:ty, $name:expr, id = $id:expr) => {
        $crate::proto_message!(@impl $type, $name, ::core::option::Option::Some($id));
    };
    (@impl $type:ty, $name:expr, $id:expr) => {
        impl $crate::ProtoMessage for $type {
            const TYPE_NAME: &'static str = $name;
            const TYPE_ID: ::core::option::Option<u32> = $id;
            type Error = ::prost::DecodeError;

            fn encode(&self) -> ::std::vec::Vec<u8> {
                ::prost::Message::encode_to_vec(self)
            }

            fn decode(bytes: &[u8]) -> ::core::result::Result<Self, Self::Error> {
                <$type as ::prost::Message>::decode(bytes)
            }
        }
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Bytes the Java ProtoStream library wrote for each value
    /// (`ProtobufUtil.toWrappedByteArray`, protostream 5.0.13, from
    /// `ci/interop/java`, `mvn exec:java -Dexec.args=vectors`). The
    /// encoding must match them byte for byte: a key is found only by
    /// its exact bytes.
    fn java(hex: &str) -> Vec<u8> {
        (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect()
    }

    fn scalar_vectors() -> Vec<(QueryValue, &'static str)> {
        vec![
            (QueryValue::String("k3".into()), "4a026b33"),
            (QueryValue::String(String::new()), "4a00"),
            (
                QueryValue::String("ação 東京".into()),
                "4a0d61c3a7c3a36f20e69db1e4baac",
            ),
            (QueryValue::Int32(0), "2800"),
            (QueryValue::Int32(1), "2801"),
            (QueryValue::Int32(-1), "28ffffffffffffffffff01"),
            (QueryValue::Int32(i32::MIN), "2880808080f8ffffffff01"),
            (QueryValue::Int32(i32::MAX), "28ffffffff07"),
            (QueryValue::Int64(0), "1800"),
            (QueryValue::Int64(-1), "18ffffffffffffffffff01"),
            (QueryValue::Int64(i64::MIN), "1880808080808080808001"),
            (QueryValue::Int64(i64::MAX), "18ffffffffffffffff7f"),
            (QueryValue::Int64(4_300_000_000), "188096b38210"),
            (QueryValue::Bool(true), "4001"),
            (QueryValue::Bool(false), "4000"),
            (QueryValue::Double(1.5), "09000000000000f83f"),
            (QueryValue::Double(-0.0), "090000000000000080"),
            (QueryValue::Float(2.5), "1500002040"),
            (QueryValue::Bytes(vec![]), "5200"),
            (QueryValue::Bytes(vec![1, 2, 255]), "52030102ff"),
        ]
    }

    #[test]
    fn scalars_are_wrapped_byte_for_byte_as_the_java_client_wraps_them() {
        for (value, hex) in scalar_vectors() {
            assert_eq!(wrap_scalar(&value), java(hex), "{value:?}");
        }
    }

    #[test]
    fn scalars_the_java_client_wrapped_unwrap_to_the_same_values() {
        for (value, hex) in scalar_vectors() {
            let unwrapped = unwrap(&java(hex)).unwrap();
            match (&unwrapped, &value) {
                // -0.0 == 0.0, so compare the bits.
                (Wrapped::Scalar(QueryValue::Double(a)), QueryValue::Double(b)) => {
                    assert_eq!(a.to_bits(), b.to_bits())
                }
                _ => assert_eq!(unwrapped, Wrapped::Scalar(value.clone())),
            }
        }
    }

    /// `interop.Product { name = "wrapped", price = 7 }`, no type id.
    const JAVA_PRODUCT: &str = "82010f696e7465726f702e50726f647563748a010b0a07777261707065641007";
    /// `interop.Product { name = "", price = 0 }`: Java writes both
    /// fields even at their defaults.
    const JAVA_EMPTY_PRODUCT: &str = "82010f696e7465726f702e50726f647563748a01040a001000";
    /// `interop.Tagged { label = "typed-id" }`, `@ProtoTypeId(100001)`.
    const JAVA_TAGGED: &str = "9801a18d068a010a0a0874797065642d6964";

    #[test]
    fn a_message_is_wrapped_with_its_name_as_java_wraps_a_type_without_an_id() {
        let inner = java("0a07777261707065641007");
        assert_eq!(wrap_message("interop.Product", &inner), java(JAVA_PRODUCT));
    }

    #[test]
    fn a_message_is_wrapped_with_its_id_as_java_wraps_a_type_with_one() {
        let inner = java("0a0874797065642d6964");
        assert_eq!(wrap_message_with_id(100001, &inner), java(JAVA_TAGGED));
    }

    #[test]
    fn messages_the_java_client_wrapped_unwrap_with_their_type() {
        assert_eq!(
            unwrap(&java(JAVA_PRODUCT)).unwrap(),
            Wrapped::Message {
                message_type: MessageType::Name("interop.Product".into()),
                bytes: java("0a07777261707065641007"),
            }
        );
        assert_eq!(
            unwrap(&java(JAVA_EMPTY_PRODUCT)).unwrap(),
            Wrapped::Message {
                message_type: MessageType::Name("interop.Product".into()),
                bytes: java("0a001000"),
            }
        );
        assert_eq!(
            unwrap(&java(JAVA_TAGGED)).unwrap(),
            Wrapped::Message {
                message_type: MessageType::Id(100001),
                bytes: java("0a0874797065642d6964"),
            }
        );
    }

    #[derive(Clone, PartialEq, ::prost::Message)]
    struct Product {
        #[prost(string, optional, tag = "1")]
        name: Option<String>,
        #[prost(int32, optional, tag = "2")]
        price: Option<i32>,
    }
    crate::proto_message!(Product, "interop.Product");

    #[derive(Clone, PartialEq, ::prost::Message)]
    struct Tagged {
        #[prost(string, optional, tag = "1")]
        label: Option<String>,
    }
    crate::proto_message!(Tagged, "interop.Tagged", id = 100001);

    fn product(name: &str, price: i32) -> Product {
        Product {
            name: Some(name.into()),
            price: Some(price),
        }
    }

    #[test]
    fn a_prost_message_reads_what_the_java_client_wrote() {
        let m = ProtoStreamMarshaller::<Product>::new();
        assert_eq!(
            m.unmarshall(&java(JAVA_PRODUCT)).unwrap(),
            product("wrapped", 7)
        );
        assert_eq!(
            m.unmarshall(&java(JAVA_EMPTY_PRODUCT)).unwrap(),
            product("", 0)
        );
        let t = ProtoStreamMarshaller::<Tagged>::new();
        assert_eq!(
            t.unmarshall(&java(JAVA_TAGGED)).unwrap(),
            Tagged {
                label: Some("typed-id".into())
            }
        );
    }

    #[test]
    fn a_prost_message_is_written_as_the_java_client_writes_it() {
        let m = ProtoStreamMarshaller::<Product>::new();
        assert_eq!(
            m.marshall(&product("wrapped", 7)).unwrap(),
            java(JAVA_PRODUCT)
        );
        let t = ProtoStreamMarshaller::<Tagged>::new();
        let tagged = Tagged {
            label: Some("typed-id".into()),
        };
        assert_eq!(t.marshall(&tagged).unwrap(), java(JAVA_TAGGED));
    }

    #[test]
    fn scalar_keys_round_trip_at_their_edges() {
        fn round_trip<T: ProtoStream + PartialEq + std::fmt::Debug>(value: T) {
            let m = ProtoStreamMarshaller::<T>::new();
            let bytes = m.marshall(&value).unwrap();
            assert_eq!(m.unmarshall(&bytes).unwrap(), value);
        }
        for s in ["", "k", "ação 東京 🦀", &"x".repeat(100_000)] {
            round_trip(s.to_string());
        }
        for n in [0, 1, -1, i32::MIN, i32::MAX] {
            round_trip(n);
        }
        for n in [0, 1, -1, i64::MIN, i64::MAX, 4_300_000_000] {
            round_trip(n);
        }
        round_trip(true);
        round_trip(false);
        for x in [0.0, -0.0, 1.5, f64::MIN, f64::MAX, f64::INFINITY] {
            round_trip(x);
        }
        round_trip(f64::MIN_POSITIVE);
        round_trip(2.5f32);
        round_trip(Vec::<u8>::new());
        round_trip(vec![0u8, 1, 255]);
    }

    #[test]
    fn reading_is_strict_about_the_type() {
        let long = wrap_scalar(&QueryValue::Int64(42));
        let err = ProtoStreamMarshaller::<i32>::new()
            .unmarshall(&long)
            .unwrap_err();
        assert_eq!(
            err,
            ProtoStreamError::UnexpectedType {
                expected: "an int32".into(),
                found: "an int64".into()
            }
        );
        assert!(ProtoStreamMarshaller::<String>::new()
            .unmarshall(&java(JAVA_PRODUCT))
            .is_err());
        // Another message type, by name and by id.
        assert!(matches!(
            ProtoStreamMarshaller::<Tagged>::new().unmarshall(&java(JAVA_PRODUCT)),
            Err(ProtoStreamError::UnexpectedType { .. })
        ));
        assert!(matches!(
            ProtoStreamMarshaller::<Product>::new().unmarshall(&java(JAVA_TAGGED)),
            Err(ProtoStreamError::UnexpectedType { .. })
        ));
        // A message read as a type it does not decode as.
        let garbage = wrap_message("interop.Product", &[0xff]);
        assert!(matches!(
            ProtoStreamMarshaller::<Product>::new().unmarshall(&garbage),
            Err(ProtoStreamError::Decode { .. })
        ));
    }

    #[test]
    fn a_type_with_an_id_also_reads_its_name() {
        let by_name = wrap_message("interop.Tagged", &java("0a0874797065642d6964"));
        assert_eq!(
            ProtoStreamMarshaller::<Tagged>::new()
                .unmarshall(&by_name)
                .unwrap(),
            Tagged {
                label: Some("typed-id".into())
            }
        );
    }

    #[test]
    fn malformed_input_is_an_error_never_a_value() {
        let cases: &[(&str, &[u8])] = &[
            ("empty", &[]),
            ("a tag with no value", &[0x28]),
            ("a truncated string", &[0x4a, 0x05, b'a']),
            ("a truncated varint", &[0x28, 0xff]),
            ("a string field as a varint", &[0x48, 0x01]),
            ("only an unknown field", &[0xf8, 0x01, 0x01]),
            ("not UTF-8", &[0x4a, 0x02, 0xc3, 0x28]),
            ("a message with no type", &[0x8a, 0x01, 0x00]),
            (
                "an out of range type id",
                &[0x98, 0x01, 0xff, 0xff, 0xff, 0xff, 0x7f, 0x8a, 0x01, 0x00],
            ),
            (
                "a scalar and a message",
                &[0x28, 0x01, 0x82, 0x01, 0x01, b'x', 0x8a, 0x01, 0x00],
            ),
            (
                "a name and an id",
                &[0x82, 0x01, 0x01, b'x', 0x98, 0x01, 0x01, 0x8a, 0x01, 0x00],
            ),
        ];
        for (what, bytes) in cases {
            assert!(
                matches!(unwrap(bytes), Err(ProtoStreamError::Malformed(_))),
                "{what}: {:?}",
                unwrap(bytes)
            );
        }
    }

    #[test]
    fn a_truncated_value_says_so() {
        // A tag for an int32 with no value after it.
        assert_eq!(
            unwrap(&[0x28]),
            Err(ProtoStreamError::Malformed("truncated varint".into()))
        );
    }

    #[test]
    fn every_prefix_of_valid_input_is_handled_without_a_panic() {
        let mut inputs: Vec<Vec<u8>> = scalar_vectors().into_iter().map(|(_, h)| java(h)).collect();
        inputs.extend([
            java(JAVA_PRODUCT),
            java(JAVA_EMPTY_PRODUCT),
            java(JAVA_TAGGED),
        ]);
        for input in inputs {
            for end in 0..input.len() {
                let _ = unwrap(&input[..end]);
            }
        }
    }

    #[test]
    fn unknown_fields_are_skipped() {
        // Field 25 (wrappedInstantNanos) sits outside the oneof.
        let mut bytes = java("4a026b33");
        bytes.extend([0xc8, 0x01, 0x05]);
        assert_eq!(
            unwrap(&bytes).unwrap(),
            Wrapped::Scalar(QueryValue::String("k3".into()))
        );
    }
}
