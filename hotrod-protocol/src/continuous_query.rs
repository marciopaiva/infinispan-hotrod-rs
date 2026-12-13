//! Continuous query (`docs/adr/0045-continuous-query.md`): an Ickle query
//! the server keeps registered, telling the client whenever an entry
//! starts to match it, changes while matching, or stops matching.
//!
//! Nothing here is new on the wire. It is a client listener
//! (`listener.rs`) whose filter and converter are the server's
//! `continuous-query-filter-converter-factory`, the same factory the Java
//! client uses. The factory's parameters are the query string, then each
//! named parameter as a name and a value, every one of them a
//! `WrappedMessage` scalar. With raw data on, every event arrives as
//! `CacheEvent::Custom`: a `WrappedMessage` holding a
//! `ContinuousQueryResult` (type id 4403, `query.proto` in
//! `infinispan-remote-query-client`), which this module decodes.

use std::sync::Arc;
use std::time::Duration;

use crate::error::{wrap_marshalling_error as wrap, Error, MarshallingSide, Result};
use crate::listener::{CacheEvent, CacheListener, ListenOptions, ServerFactory};
use crate::marshall::Marshaller;
use crate::protobuf_wire::{
    read_length_delimited, read_tag, read_varint, skip_field, WIRE_TYPE_LENGTH_DELIMITED,
    WIRE_TYPE_VARINT,
};
use crate::protostream::{self, MessageType, Wrapped};
use crate::query::{QueryRow, QueryValue};
use crate::remote_cache::RemoteCache;
use crate::typed_cache::TypedQueryRow;

const FACTORY_NAME: &str = "continuous-query-filter-converter-factory";

/// `ContinuousQueryResult`'s `@TypeId`, which is how both 15.0 and 16.3
/// send it. The full name is accepted as well, the other way a
/// `WrappedMessage` can name a type.
const RESULT_TYPE_ID: u32 = 4403;
const RESULT_TYPE_NAME: &str = "org.infinispan.query.remote.client.ContinuousQueryResult";

const RESULT_FIELD_TYPE: u32 = 1;
const RESULT_FIELD_KEY: u32 = 2;
const RESULT_FIELD_VALUE: u32 = 3;
const RESULT_FIELD_PROJECTION: u32 = 4;

/// What happened to an entry with respect to the query.
///
/// `#[non_exhaustive]` (`docs/adr/0027-api-stability-policy.md`): it
/// mirrors the server's own `ResultType` enum, which can grow.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ContinuousQueryEventKind {
    /// The entry matches the query and did not before: a new entry, an
    /// update that made it match, or, with `include_current_state`, an
    /// entry that already matched when the listener was registered.
    Joining,
    /// The entry matched before and still matches after an update.
    Updated,
    /// The entry no longer matches: an update that made it stop
    /// matching, a remove, or an expiration.
    Leaving,
}

/// One change to a continuous query's results.
///
/// `#[non_exhaustive]` so a field the server adds later can be added
/// here without breaking callers, who only ever read this.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct ContinuousQueryEvent {
    pub kind: ContinuousQueryEventKind,
    /// The key as the cache stores it, which the key's own marshaller
    /// reads (`ProtoStreamMarshaller` for a key another client wrote).
    pub key: Vec<u8>,
    /// The entry as the query sees it: `QueryRow::Entity` holds the
    /// value as stored, as a query result does; `QueryRow::Columns`
    /// holds a projection. On `Leaving` it is the entry's last value or
    /// projection. `None` only if the server sent neither, which the
    /// schema allows and neither 15.0 nor 16.3 does.
    pub row: Option<QueryRow>,
    /// The server is replaying an event it cannot confirm the client
    /// saw, as `CacheEvent`'s own `is_retried`.
    pub is_retried: bool,
}

/// A continuous query on one cache, built with
/// `RemoteCache::continuous_query`. The cache must be encoded as
/// `application/x-protostream` with the entity's schema registered, as
/// for any query.
pub struct ContinuousQuery<'a> {
    cache: &'a RemoteCache,
    query: String,
    named_parameters: Vec<(String, QueryValue)>,
    include_current_state: bool,
}

impl std::fmt::Debug for ContinuousQuery<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ContinuousQuery")
            .field("query", &self.query)
            // Names only, as `Query`'s own `Debug`: a value is caller
            // data with no place in a log line.
            .field(
                "named_parameters",
                &self
                    .named_parameters
                    .iter()
                    .map(|(name, _)| name)
                    .collect::<Vec<_>>(),
            )
            .field("include_current_state", &self.include_current_state)
            .finish_non_exhaustive()
    }
}

impl<'a> ContinuousQuery<'a> {
    pub(crate) fn new(cache: &'a RemoteCache, query: String) -> Self {
        Self {
            cache,
            query,
            named_parameters: Vec::new(),
            include_current_state: false,
        }
    }

    /// Binds `name` (as referenced in the query string, e.g. `:name`)
    /// to `value`, as `Query::param` does.
    pub fn param(mut self, name: impl Into<String>, value: QueryValue) -> Self {
        self.named_parameters.push((name.into(), value));
        self
    }

    /// Sends every entry that already matches as `Joining` before any
    /// change, so a listener registered again after a lost connection
    /// can rebuild its view. Off by default, as in the Java client.
    pub fn include_current_state(mut self, include: bool) -> Self {
        self.include_current_state = include;
        self
    }

    /// Registers the query on the server. The listener has its own
    /// connection and the same lifecycle as `RemoteCache::listen`'s: no
    /// automatic reconnection (`docs/adr/0006-client-listeners.md`).
    pub async fn listen(self) -> Result<ContinuousQueryListener> {
        let listener = self.cache.listen_with(&self.listen_options()).await?;
        Ok(ContinuousQueryListener { listener })
    }

    fn listen_options(&self) -> ListenOptions {
        let mut params = Vec::with_capacity(1 + 2 * self.named_parameters.len());
        params.push(protostream::wrap_scalar(&QueryValue::String(
            self.query.clone(),
        )));
        for (name, value) in &self.named_parameters {
            params.push(protostream::wrap_scalar(&QueryValue::String(name.clone())));
            params.push(protostream::wrap_scalar(value));
        }
        let factory = ServerFactory {
            name: FACTORY_NAME.to_string(),
            params,
        };
        ListenOptions {
            include_current_state: self.include_current_state,
            filter_factory: Some(factory.clone()),
            converter_factory: Some(factory),
            raw_data: true,
            ..ListenOptions::default()
        }
    }
}

/// A registered continuous query, from `ContinuousQuery::listen`.
pub struct ContinuousQueryListener {
    listener: CacheListener,
}

impl std::fmt::Debug for ContinuousQueryListener {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ContinuousQueryListener")
            .finish_non_exhaustive()
    }
}

impl ContinuousQueryListener {
    /// Waits for the next change, as `CacheListener::next`. An event
    /// that does not decode is an `Error::MalformedEvent` for that event
    /// alone: it was read in full, so the listener stays usable.
    pub async fn next(&mut self) -> Option<Result<ContinuousQueryEvent>> {
        self.listener
            .next()
            .await
            .map(|event| event.and_then(decode_event))
    }

    /// `next`, but gives up after `wait`, as `CacheListener::next_timeout`.
    pub async fn next_timeout(
        &mut self,
        wait: Duration,
    ) -> Option<Result<Option<ContinuousQueryEvent>>> {
        self.listener
            .next_timeout(wait)
            .await
            .map(|event| event.and_then(|event| event.map(decode_event).transpose()))
    }

    /// Unregisters the query, as `CacheListener::close`.
    pub async fn close(self) -> Result<()> {
        self.listener.close().await
    }
}

fn malformed(reason: impl Into<String>) -> Error {
    Error::MalformedEvent(format!("continuous query result: {}", reason.into()))
}

/// Reports an error from the Protobuf readers as a malformed event.
fn wire<T>(result: Result<T>) -> Result<T> {
    result.map_err(|err| match err {
        Error::MalformedQueryResponse(reason) => malformed(reason),
        other => malformed(other.to_string()),
    })
}

fn decode_event(event: CacheEvent) -> Result<ContinuousQueryEvent> {
    let CacheEvent::Custom { data, is_retried } = event else {
        return Err(malformed(
            "the listener received a plain cache event, not a converted one",
        ));
    };
    decode_result(&data, is_retried)
}

/// Decodes the payload of one `CacheEvent::Custom`.
pub(crate) fn decode_result(data: &[u8], is_retried: bool) -> Result<ContinuousQueryEvent> {
    let body = match protostream::unwrap(data) {
        Ok(Wrapped::Message {
            message_type: MessageType::Id(RESULT_TYPE_ID),
            bytes,
        }) => bytes,
        Ok(Wrapped::Message {
            message_type: MessageType::Name(name),
            bytes,
        }) if name == RESULT_TYPE_NAME => bytes,
        Ok(Wrapped::Message { message_type, .. }) => {
            return Err(malformed(format!("unexpected message type {message_type}")))
        }
        Ok(Wrapped::Scalar(_)) => return Err(malformed("a scalar instead of a message")),
        Err(err) => return Err(malformed(err.to_string())),
    };

    let mut pos = 0;
    let mut result_type = None;
    let mut key = None;
    let mut value = None;
    let mut projection = Vec::new();
    while let Some((field, wire_type)) = wire(read_tag(&body, &mut pos))? {
        match (field, wire_type) {
            (RESULT_FIELD_TYPE, WIRE_TYPE_VARINT) => {
                result_type = Some(wire(read_varint(&body, &mut pos))?)
            }
            (RESULT_FIELD_KEY, WIRE_TYPE_LENGTH_DELIMITED) => {
                key = Some(wire(read_length_delimited(&body, &mut pos))?)
            }
            (RESULT_FIELD_VALUE, WIRE_TYPE_LENGTH_DELIMITED) => {
                value = Some(wire(read_length_delimited(&body, &mut pos))?)
            }
            (RESULT_FIELD_PROJECTION, WIRE_TYPE_LENGTH_DELIMITED) => {
                let column = wire(read_length_delimited(&body, &mut pos))?;
                projection.push(decode_column(&column)?);
            }
            _ => wire(skip_field(&body, &mut pos, wire_type))?,
        }
    }

    let kind = match result_type {
        Some(1) => ContinuousQueryEventKind::Joining,
        Some(2) => ContinuousQueryEventKind::Updated,
        Some(3) => ContinuousQueryEventKind::Leaving,
        Some(other) => return Err(malformed(format!("unknown result type {other}"))),
        None => return Err(malformed("no result type")),
    };
    let key = key.ok_or_else(|| malformed("no key"))?;
    let row = if projection.is_empty() {
        value.map(QueryRow::Entity)
    } else {
        Some(QueryRow::Columns(projection))
    };
    Ok(ContinuousQueryEvent {
        kind,
        key,
        row,
        is_retried,
    })
}

/// One projected column, read as a query's projected column is: a
/// scalar as its value, a message as its whole `WrappedMessage` bytes.
fn decode_column(bytes: &[u8]) -> Result<QueryValue> {
    match protostream::unwrap(bytes) {
        Ok(Wrapped::Scalar(value)) => Ok(value),
        Ok(Wrapped::Message { .. }) => Ok(QueryValue::Bytes(bytes.to_vec())),
        Err(err) => Err(malformed(format!("projected column: {err}"))),
    }
}

/// `ContinuousQueryEvent` with its key and value read by a `TypedCache`'s
/// marshallers.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct TypedContinuousQueryEvent<K, V> {
    pub kind: ContinuousQueryEventKind,
    pub key: K,
    /// As `ContinuousQueryEvent::row`, with an entity already read by
    /// the value marshaller.
    pub row: Option<TypedQueryRow<V>>,
    pub is_retried: bool,
}

/// `ContinuousQuery`'s typed counterpart, built with
/// `TypedCache::continuous_query`.
pub struct TypedContinuousQuery<'a, MK: Marshaller, MV: Marshaller> {
    query: ContinuousQuery<'a>,
    key_marshaller: Arc<MK>,
    value_marshaller: Arc<MV>,
}

impl<MK: Marshaller, MV: Marshaller> std::fmt::Debug for TypedContinuousQuery<'_, MK, MV> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TypedContinuousQuery")
            .field("query", &self.query)
            .finish_non_exhaustive()
    }
}

impl<'a, MK: Marshaller, MV: Marshaller> TypedContinuousQuery<'a, MK, MV> {
    pub(crate) fn new(
        query: ContinuousQuery<'a>,
        key_marshaller: Arc<MK>,
        value_marshaller: Arc<MV>,
    ) -> Self {
        Self {
            query,
            key_marshaller,
            value_marshaller,
        }
    }

    /// Same as `ContinuousQuery::param`.
    pub fn param(mut self, name: impl Into<String>, value: QueryValue) -> Self {
        self.query = self.query.param(name, value);
        self
    }

    /// Same as `ContinuousQuery::include_current_state`.
    pub fn include_current_state(mut self, include: bool) -> Self {
        self.query = self.query.include_current_state(include);
        self
    }

    /// Same as `ContinuousQuery::listen`.
    pub async fn listen(self) -> Result<TypedContinuousQueryListener<MK, MV>> {
        Ok(TypedContinuousQueryListener {
            listener: self.query.listen().await?,
            key_marshaller: self.key_marshaller,
            value_marshaller: self.value_marshaller,
        })
    }
}

/// `ContinuousQueryListener`'s typed counterpart.
pub struct TypedContinuousQueryListener<MK: Marshaller, MV: Marshaller> {
    listener: ContinuousQueryListener,
    key_marshaller: Arc<MK>,
    value_marshaller: Arc<MV>,
}

impl<MK: Marshaller, MV: Marshaller> std::fmt::Debug for TypedContinuousQueryListener<MK, MV> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TypedContinuousQueryListener")
            .finish_non_exhaustive()
    }
}

impl<MK: Marshaller, MV: Marshaller> TypedContinuousQueryListener<MK, MV> {
    /// Same as `ContinuousQueryListener::next`. A key or value its
    /// marshaller cannot read is an `Error::Marshalling` for that event
    /// alone; the listener stays usable.
    pub async fn next(
        &mut self,
    ) -> Option<Result<TypedContinuousQueryEvent<MK::Value, MV::Value>>> {
        let event = self.listener.next().await?;
        Some(event.and_then(|event| self.typed(event)))
    }

    /// Same as `ContinuousQueryListener::next_timeout`.
    pub async fn next_timeout(
        &mut self,
        wait: Duration,
    ) -> Option<Result<Option<TypedContinuousQueryEvent<MK::Value, MV::Value>>>> {
        let event = self.listener.next_timeout(wait).await?;
        Some(event.and_then(|event| event.map(|event| self.typed(event)).transpose()))
    }

    /// Same as `ContinuousQueryListener::close`.
    pub async fn close(self) -> Result<()> {
        self.listener.close().await
    }

    fn typed(
        &self,
        event: ContinuousQueryEvent,
    ) -> Result<TypedContinuousQueryEvent<MK::Value, MV::Value>> {
        let key = self
            .key_marshaller
            .unmarshall(&event.key)
            .map_err(|err| wrap(MarshallingSide::Key, err))?;
        let row = match event.row {
            Some(QueryRow::Entity(bytes)) => Some(TypedQueryRow::Entity(
                self.value_marshaller
                    .unmarshall(&bytes)
                    .map_err(|err| wrap(MarshallingSide::Value, err))?,
            )),
            Some(QueryRow::Columns(columns)) => Some(TypedQueryRow::Columns(columns)),
            None => None,
        };
        Ok(TypedContinuousQueryEvent {
            kind: event.kind,
            key,
            row,
            is_retried: event.is_retried,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;
    use std::time::Duration;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    use super::*;
    use crate::client::tests::{read_request_opcode, response_header};
    use crate::client::HotRodClient;
    use crate::listener::tests::event_frame;
    use crate::protobuf_wire::{write_length_delimited, write_tag, write_varint};
    use crate::protostream::ProtoStreamMarshaller;
    use crate::remote_cache::tests::client_with_seeds_and_timeout;
    use crate::wire::{read_array, read_string};

    #[derive(Clone, PartialEq, ::prost::Message)]
    struct Product {
        #[prost(string, optional, tag = "1")]
        name: Option<String>,
        #[prost(int32, optional, tag = "2")]
        price: Option<i32>,
    }
    crate::proto_message!(Product, "interop.Product");

    fn hex(text: &str) -> Vec<u8> {
        (0..text.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
            .collect()
    }

    // Events Infinispan 16.3 sent (15.0 sent the same bytes) for
    // `FROM interop.Product WHERE price > :min` with `min` 10, on the
    // key "b", and for `SELECT name, price ...` with the same filter.
    const JOINING: &str = "9801b3228a0126080112034a01621a1d82010f696e7465726f702e50726f647563748a01080a04646561721014";
    const UPDATED: &str = "9801b3228a0128080212034a01621a1f82010f696e7465726f702e50726f647563748a010a0a06646561726572101e";
    const LEAVING: &str = "9801b3228a0128080312034a01621a1f82010f696e7465726f702e50726f647563748a010a0a06646561726572101e";
    const PROJECTED: &str = "9801b3228a0113080112034a016222064a046465617222022814";

    /// The stored value of a product, as the events above carry it.
    fn stored(name: &str, price: i32) -> Vec<u8> {
        use crate::protostream::ProtoStream;
        Product {
            name: Some(name.into()),
            price: Some(price),
        }
        .to_wrapped()
    }

    fn stored_key(key: &str) -> Vec<u8> {
        protostream::wrap_scalar(&QueryValue::String(key.into()))
    }

    /// A `ContinuousQueryResult` with the given fields, wrapped with its
    /// type id.
    fn result(fields: &[(u32, Field)]) -> Vec<u8> {
        let mut body = Vec::new();
        for (number, field) in fields {
            match field {
                Field::Varint(value) => {
                    write_tag(&mut body, *number, WIRE_TYPE_VARINT);
                    write_varint(&mut body, *value);
                }
                Field::Bytes(bytes) => {
                    write_tag(&mut body, *number, WIRE_TYPE_LENGTH_DELIMITED);
                    write_length_delimited(&mut body, bytes);
                }
            }
        }
        protostream::wrap_message_with_id(RESULT_TYPE_ID, &body)
    }

    enum Field {
        Varint(u64),
        Bytes(Vec<u8>),
    }

    fn malformed_reason(result: Result<ContinuousQueryEvent>) -> String {
        match result {
            Err(Error::MalformedEvent(reason)) => reason,
            other => panic!("expected a malformed event, got {other:?}"),
        }
    }

    #[test]
    fn decodes_what_the_server_sent() {
        for (bytes, kind, value) in [
            (
                JOINING,
                ContinuousQueryEventKind::Joining,
                stored("dear", 20),
            ),
            (
                UPDATED,
                ContinuousQueryEventKind::Updated,
                stored("dearer", 30),
            ),
            (
                LEAVING,
                ContinuousQueryEventKind::Leaving,
                stored("dearer", 30),
            ),
        ] {
            assert_eq!(
                decode_result(&hex(bytes), false).unwrap(),
                ContinuousQueryEvent {
                    kind,
                    key: stored_key("b"),
                    row: Some(QueryRow::Entity(value)),
                    is_retried: false,
                }
            );
        }
    }

    #[test]
    fn decodes_a_projection_as_columns() {
        assert_eq!(
            decode_result(&hex(PROJECTED), true).unwrap(),
            ContinuousQueryEvent {
                kind: ContinuousQueryEventKind::Joining,
                key: stored_key("b"),
                row: Some(QueryRow::Columns(vec![
                    QueryValue::String("dear".into()),
                    QueryValue::Int32(20),
                ])),
                is_retried: true,
            }
        );
    }

    #[test]
    fn a_projected_message_is_kept_whole_as_bytes() {
        let column = protostream::wrap_message("interop.Product", b"\x10\x01");
        let event = decode_result(
            &result(&[
                (RESULT_FIELD_TYPE, Field::Varint(1)),
                (RESULT_FIELD_KEY, Field::Bytes(stored_key("k"))),
                (RESULT_FIELD_PROJECTION, Field::Bytes(column.clone())),
            ]),
            false,
        )
        .unwrap();
        assert_eq!(
            event.row,
            Some(QueryRow::Columns(vec![QueryValue::Bytes(column)]))
        );
    }

    #[test]
    fn a_result_named_by_its_full_name_is_accepted() {
        let body = &hex(JOINING)[7..];
        let named = protostream::wrap_message(RESULT_TYPE_NAME, body);
        assert_eq!(
            decode_result(&named, false).unwrap(),
            decode_result(&hex(JOINING), false).unwrap()
        );
    }

    #[test]
    fn neither_value_nor_projection_leaves_the_row_empty() {
        let event = decode_result(
            &result(&[
                (RESULT_FIELD_TYPE, Field::Varint(3)),
                (RESULT_FIELD_KEY, Field::Bytes(stored_key("k"))),
            ]),
            false,
        )
        .unwrap();
        assert_eq!(event.kind, ContinuousQueryEventKind::Leaving);
        assert_eq!(event.row, None);
    }

    #[test]
    fn unknown_fields_are_skipped() {
        let event = decode_result(
            &result(&[
                (9, Field::Varint(7)),
                (RESULT_FIELD_TYPE, Field::Varint(2)),
                (10, Field::Bytes(b"later".to_vec())),
                (RESULT_FIELD_KEY, Field::Bytes(stored_key("k"))),
            ]),
            false,
        )
        .unwrap();
        assert_eq!(event.kind, ContinuousQueryEventKind::Updated);
    }

    #[test]
    fn rejects_what_is_not_a_continuous_query_result() {
        let key = || (RESULT_FIELD_KEY, Field::Bytes(stored_key("k")));
        let cases: Vec<(Vec<u8>, &str)> = vec![
            (
                protostream::wrap_scalar(&QueryValue::Int32(1)),
                "a scalar instead of a message",
            ),
            (
                protostream::wrap_message_with_id(4400, b""),
                "unexpected message type",
            ),
            (
                protostream::wrap_message("other.Result", b""),
                "unexpected message type",
            ),
            (result(&[key()]), "no result type"),
            (
                result(&[(RESULT_FIELD_TYPE, Field::Varint(0)), key()]),
                "unknown result type 0",
            ),
            (
                result(&[(RESULT_FIELD_TYPE, Field::Varint(4)), key()]),
                "unknown result type 4",
            ),
            (result(&[(RESULT_FIELD_TYPE, Field::Varint(1))]), "no key"),
            (b"\x28".to_vec(), "truncated varint"),
        ];
        for (bytes, expected) in cases {
            let reason = malformed_reason(decode_result(&bytes, false));
            assert!(reason.contains(expected), "{reason:?} for {bytes:?}");
        }
    }

    #[test]
    fn a_projected_column_that_does_not_unwrap_is_rejected() {
        let reason = malformed_reason(decode_result(
            &result(&[
                (RESULT_FIELD_TYPE, Field::Varint(1)),
                (RESULT_FIELD_KEY, Field::Bytes(stored_key("k"))),
                (RESULT_FIELD_PROJECTION, Field::Bytes(b"\x28".to_vec())),
            ]),
            false,
        ));
        assert!(reason.contains("projected column"), "{reason:?}");
    }

    #[test]
    fn a_plain_cache_event_is_rejected() {
        let reason = malformed_reason(decode_event(CacheEvent::Removed {
            key: b"k".to_vec(),
            is_retried: false,
        }));
        assert!(reason.contains("plain cache event"), "{reason:?}");
    }

    #[test]
    fn every_prefix_of_a_valid_event_is_handled_without_a_panic() {
        let bytes = hex(PROJECTED);
        for end in 0..bytes.len() {
            assert!(decode_result(&bytes[..end], false).is_err(), "prefix {end}");
        }
    }

    fn client(addr: SocketAddr) -> HotRodClient {
        client_with_seeds_and_timeout(vec![addr], addr, Duration::from_secs(5))
    }

    /// Reads one `AddClientListener` request and checks it is the
    /// registration of a continuous query with these parameters, then
    /// accepts it. Returns the listener id, for the event frames.
    async fn accept_registration(
        tcp: &TcpListener,
        include_current_state: bool,
        expected_params: Vec<Vec<u8>>,
    ) -> (Vec<u8>, TcpStream) {
        let (mut stream, _) = tcp.accept().await.unwrap();
        let (id, opcode) = read_request_opcode(&mut stream).await;
        assert_eq!(opcode, 0x25, "expected an AddClientListener request");
        let listener_id = read_array(&mut stream).await.unwrap();
        assert_eq!(stream.read_u8().await.unwrap(), include_current_state as u8);
        for role in ["filter", "converter"] {
            assert_eq!(
                read_string(&mut stream).await.unwrap(),
                FACTORY_NAME,
                "{role}"
            );
            let count = stream.read_u8().await.unwrap() as usize;
            let mut params = Vec::with_capacity(count);
            for _ in 0..count {
                params.push(read_array(&mut stream).await.unwrap());
            }
            assert_eq!(params, expected_params, "{role} parameters");
        }
        assert_eq!(stream.read_u8().await.unwrap(), 1, "raw data");
        let _interests = crate::varint::read_vint(&mut stream).await.unwrap();
        stream
            .write_all(&response_header(id, 0x26, 0x00))
            .await
            .unwrap();
        (listener_id, stream)
    }

    fn custom(listener_id: &[u8], data: &[u8]) -> Vec<u8> {
        event_frame(0, 0x60, listener_id, 2, false, data, None)
    }

    #[tokio::test]
    async fn listen_registers_the_query_and_decodes_its_events() {
        let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = tcp.local_addr().unwrap();
        let query = "FROM interop.Product WHERE price > :min";
        let expected_params = vec![
            stored_key(query),
            stored_key("min"),
            protostream::wrap_scalar(&QueryValue::Int32(10)),
        ];
        let server = tokio::spawn(async move {
            let (listener_id, mut stream) = accept_registration(&tcp, true, expected_params).await;
            stream
                .write_all(&custom(&listener_id, &hex(JOINING)))
                .await
                .unwrap();
            // A plain event, then a good one: the first is an error, and
            // the listener goes on to the second.
            stream
                .write_all(&event_frame(0, 0x62, &listener_id, 0, false, b"b", None))
                .await
                .unwrap();
            stream
                .write_all(&custom(&listener_id, &hex(LEAVING)))
                .await
                .unwrap();
            stream
        });

        let client = client(addr);
        let cache = client.cache("products");
        let mut events = cache
            .continuous_query(query)
            .param("min", QueryValue::Int32(10))
            .include_current_state(true)
            .listen()
            .await
            .expect("listen");

        let joining = events.next().await.unwrap().unwrap();
        assert_eq!(joining.kind, ContinuousQueryEventKind::Joining);
        assert_eq!(joining.row, Some(QueryRow::Entity(stored("dear", 20))));
        assert!(matches!(
            events.next().await,
            Some(Err(Error::MalformedEvent(_)))
        ));
        let leaving = events
            .next_timeout(Duration::from_secs(5))
            .await
            .unwrap()
            .unwrap()
            .expect("an event");
        assert_eq!(leaving.kind, ContinuousQueryEventKind::Leaving);

        let _stream = server.await.unwrap();
    }

    #[tokio::test]
    async fn the_typed_listener_reads_keys_and_values_with_the_marshallers() {
        let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = tcp.local_addr().unwrap();
        let query = "FROM interop.Product";
        let server = tokio::spawn(async move {
            let (listener_id, mut stream) =
                accept_registration(&tcp, false, vec![stored_key(query)]).await;
            for event in [JOINING, PROJECTED] {
                stream
                    .write_all(&custom(&listener_id, &hex(event)))
                    .await
                    .unwrap();
            }
            stream
        });

        let client = client(addr);
        let cache = client.cache("products").typed(
            ProtoStreamMarshaller::<String>::new(),
            ProtoStreamMarshaller::<Product>::new(),
        );
        let mut events = cache
            .continuous_query(query)
            .listen()
            .await
            .expect("listen");

        let joining = events.next().await.unwrap().unwrap();
        assert_eq!(joining.key, "b");
        assert_eq!(
            joining.row,
            Some(TypedQueryRow::Entity(Product {
                name: Some("dear".into()),
                price: Some(20),
            }))
        );
        let projected = events
            .next_timeout(Duration::from_secs(5))
            .await
            .unwrap()
            .unwrap()
            .expect("an event");
        assert_eq!(
            projected.row,
            Some(TypedQueryRow::Columns(vec![
                QueryValue::String("dear".into()),
                QueryValue::Int32(20),
            ]))
        );

        let _stream = server.await.unwrap();
    }
}
