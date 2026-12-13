//! `TypedCache`: a typed façade over `RemoteCache`, built entirely on
//! `Marshaller` (`marshall.rs`) and the existing byte-oriented
//! `RemoteCache` methods (`docs/adr/0012-serialization-abstraction.md`).
//!
//! Every method here marshalls its typed arguments, delegates to the
//! matching byte-oriented `RemoteCache` method, then unmarshalls the
//! result. Routing (including backup owners), the retry chain and its
//! circuit breaker (ADR 0011), statistics and tracing (ADR 0010) all
//! keep working unchanged: the marshalled key is exactly what
//! `hash::segment` has always routed on, so none of that logic needs
//! to know a typed caller exists.
//!
//! Streaming, server-side iteration, client listeners and near caching
//! have no typed equivalent in this phase: `TypedCache` `Deref`s to
//! the wrapped `RemoteCache` for all of them, the same way
//! `NearCachedCache` leaves most of `RemoteCache` untouched rather
//! than reimplementing it.

use crate::flags::Flags;
use std::collections::HashMap;
use std::hash::Hash;
use std::ops::Deref;
use std::sync::Arc;
use std::time::SystemTime;

use crate::connection::VersionedResult;
use crate::continuous_query::TypedContinuousQuery;
use crate::error::{wrap_marshalling_error as wrap, MarshallingSide, Result};
use crate::marshall::Marshaller;
use crate::query::{Query, QueryRow, QueryStream, QueryValue};
use crate::remote_cache::RemoteCache;
use crate::wire::Expiration;

/// `VersionedValue`'s typed equivalent: `get_with_version`'s metadata,
/// with `value: V` instead of `Vec<u8>`. A separate type rather than
/// a generic parameter added to `VersionedValue` itself, so the
/// existing public byte-oriented type never changes shape.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypedVersionedValue<V> {
    pub value: V,
    pub version: u64,
    pub created: Option<SystemTime>,
    pub lifespan: Expiration,
    pub last_used: Option<SystemTime>,
    pub max_idle: Expiration,
}

/// A typed handle to one named cache, obtained from
/// `RemoteCache::typed`. Cheap to clone, like `RemoteCache` itself:
/// `key_marshaller`/`value_marshaller` are `Arc`-shared rather than
/// requiring `MK`/`MV` themselves to be `Clone`, so a marshaller can
/// hold state that is not cheap (or not possible) to clone, such as a
/// compiled schema.
pub struct TypedCache<MK: Marshaller, MV: Marshaller> {
    cache: RemoteCache,
    key_marshaller: Arc<MK>,
    value_marshaller: Arc<MV>,
}

impl<MK: Marshaller, MV: Marshaller> std::fmt::Debug for TypedCache<MK, MV> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TypedCache")
            .field("cache", &self.cache)
            .finish_non_exhaustive()
    }
}

// Not `#[derive(Clone)]`: that adds a `Clone` bound on every generic
// parameter of the struct regardless of how it is actually stored, so
// a derived impl would require `MK: Clone`/`MV: Clone` even though the
// only `MK`/`MV`-typed fields are behind an `Arc`, contradicting this
// type's own doc comment above.
impl<MK: Marshaller, MV: Marshaller> Clone for TypedCache<MK, MV> {
    fn clone(&self) -> Self {
        Self {
            cache: self.cache.clone(),
            key_marshaller: self.key_marshaller.clone(),
            value_marshaller: self.value_marshaller.clone(),
        }
    }
}

impl<MK: Marshaller, MV: Marshaller> Deref for TypedCache<MK, MV> {
    type Target = RemoteCache;

    fn deref(&self) -> &RemoteCache {
        &self.cache
    }
}

impl<MK: Marshaller, MV: Marshaller> TypedCache<MK, MV> {
    pub(crate) fn new(cache: RemoteCache, key_marshaller: MK, value_marshaller: MV) -> Self {
        Self {
            cache,
            key_marshaller: Arc::new(key_marshaller),
            value_marshaller: Arc::new(value_marshaller),
        }
    }

    /// Shared by every method below instead of each repeating
    /// `self.key_marshaller.marshall(key).map_err(...)`: also the one
    /// place that attaches `MarshallingSide::Key` to a failure.
    fn marshall_key(&self, key: &MK::Value) -> Result<Vec<u8>> {
        self.key_marshaller
            .marshall(key)
            .map_err(|err| wrap(MarshallingSide::Key, err))
    }

    fn unmarshall_key(&self, bytes: &[u8]) -> Result<MK::Value> {
        self.key_marshaller
            .unmarshall(bytes)
            .map_err(|err| wrap(MarshallingSide::Key, err))
    }

    fn marshall_value(&self, value: &MV::Value) -> Result<Vec<u8>> {
        self.value_marshaller
            .marshall(value)
            .map_err(|err| wrap(MarshallingSide::Value, err))
    }

    fn unmarshall_value(&self, bytes: &[u8]) -> Result<MV::Value> {
        self.value_marshaller
            .unmarshall(bytes)
            .map_err(|err| wrap(MarshallingSide::Value, err))
    }

    pub async fn get(&self, key: &MK::Value) -> Result<Option<MV::Value>> {
        let key_bytes = self.marshall_key(key)?;
        match self.cache.get(&key_bytes).await? {
            Some(value_bytes) => Ok(Some(self.unmarshall_value(&value_bytes)?)),
            None => Ok(None),
        }
    }

    pub async fn put(
        &self,
        key: &MK::Value,
        value: &MV::Value,
        lifespan: Expiration,
        max_idle: Expiration,
    ) -> Result<()> {
        let key_bytes = self.marshall_key(key)?;
        let value_bytes = self.marshall_value(value)?;
        self.cache
            .put(&key_bytes, &value_bytes, lifespan, max_idle)
            .await
    }

    pub async fn put_if_absent(
        &self,
        key: &MK::Value,
        value: &MV::Value,
        lifespan: Expiration,
        max_idle: Expiration,
    ) -> Result<bool> {
        let key_bytes = self.marshall_key(key)?;
        let value_bytes = self.marshall_value(value)?;
        self.cache
            .put_if_absent(&key_bytes, &value_bytes, lifespan, max_idle)
            .await
    }

    pub async fn replace(
        &self,
        key: &MK::Value,
        value: &MV::Value,
        lifespan: Expiration,
        max_idle: Expiration,
    ) -> Result<bool> {
        let key_bytes = self.marshall_key(key)?;
        let value_bytes = self.marshall_value(value)?;
        self.cache
            .replace(&key_bytes, &value_bytes, lifespan, max_idle)
            .await
    }

    pub async fn remove(&self, key: &MK::Value) -> Result<bool> {
        let key_bytes = self.marshall_key(key)?;
        self.cache.remove(&key_bytes).await
    }

    /// `RemoteCache::with_flags`, keeping the marshallers: without it,
    /// `Deref` would hand back an untyped `RemoteCache`.
    pub fn with_flags(&self, flags: Flags) -> Self {
        Self {
            cache: self.cache.with_flags(flags),
            key_marshaller: self.key_marshaller.clone(),
            value_marshaller: self.value_marshaller.clone(),
        }
    }

    /// `RemoteCache::get_and_put`, typed.
    pub async fn get_and_put(
        &self,
        key: &MK::Value,
        value: &MV::Value,
        lifespan: Expiration,
        max_idle: Expiration,
    ) -> Result<Option<MV::Value>> {
        let key_bytes = self.marshall_key(key)?;
        let value_bytes = self.marshall_value(value)?;
        let previous = self
            .cache
            .get_and_put(&key_bytes, &value_bytes, lifespan, max_idle)
            .await?;
        self.unmarshall_previous(previous)
    }

    /// `RemoteCache::get_and_replace`, typed.
    pub async fn get_and_replace(
        &self,
        key: &MK::Value,
        value: &MV::Value,
        lifespan: Expiration,
        max_idle: Expiration,
    ) -> Result<Option<MV::Value>> {
        let key_bytes = self.marshall_key(key)?;
        let value_bytes = self.marshall_value(value)?;
        let previous = self
            .cache
            .get_and_replace(&key_bytes, &value_bytes, lifespan, max_idle)
            .await?;
        self.unmarshall_previous(previous)
    }

    /// `RemoteCache::get_and_remove`, typed.
    pub async fn get_and_remove(&self, key: &MK::Value) -> Result<Option<MV::Value>> {
        let key_bytes = self.marshall_key(key)?;
        let previous = self.cache.get_and_remove(&key_bytes).await?;
        self.unmarshall_previous(previous)
    }

    fn unmarshall_previous(&self, previous: Option<Vec<u8>>) -> Result<Option<MV::Value>> {
        previous
            .map(|bytes| self.unmarshall_value(&bytes))
            .transpose()
    }

    pub async fn get_with_version(
        &self,
        key: &MK::Value,
    ) -> Result<Option<TypedVersionedValue<MV::Value>>> {
        let key_bytes = self.marshall_key(key)?;
        match self.cache.get_with_version(&key_bytes).await? {
            Some(versioned) => Ok(Some(TypedVersionedValue {
                value: self.unmarshall_value(&versioned.value)?,
                version: versioned.version,
                created: versioned.created,
                lifespan: versioned.lifespan,
                last_used: versioned.last_used,
                max_idle: versioned.max_idle,
            })),
            None => Ok(None),
        }
    }

    pub async fn replace_if_unmodified(
        &self,
        key: &MK::Value,
        value: &MV::Value,
        version: u64,
        lifespan: Expiration,
        max_idle: Expiration,
    ) -> Result<VersionedResult> {
        let key_bytes = self.marshall_key(key)?;
        let value_bytes = self.marshall_value(value)?;
        self.cache
            .replace_if_unmodified(&key_bytes, &value_bytes, version, lifespan, max_idle)
            .await
    }

    pub async fn remove_if_unmodified(
        &self,
        key: &MK::Value,
        version: u64,
    ) -> Result<VersionedResult> {
        let key_bytes = self.marshall_key(key)?;
        self.cache.remove_if_unmodified(&key_bytes, version).await
    }

    pub async fn contains_key(&self, key: &MK::Value) -> Result<bool> {
        let key_bytes = self.marshall_key(key)?;
        self.cache.contains_key(&key_bytes).await
    }

    /// Fetches every key in `keys` that exists. See
    /// `RemoteCache::get_all`'s own docs for the routing trade-off this
    /// inherits unchanged (always the seed connection, never split by
    /// owner).
    pub async fn get_all<'k>(
        &self,
        keys: impl IntoIterator<Item = &'k MK::Value>,
    ) -> Result<HashMap<MK::Value, MV::Value>>
    where
        MK::Value: Eq + Hash + 'k,
    {
        let keys = keys.into_iter();
        let mut key_bytes_list = Vec::with_capacity(keys.size_hint().0);
        for key in keys {
            key_bytes_list.push(self.marshall_key(key)?);
        }
        let raw = self.cache.get_all(key_bytes_list).await?;
        let mut result = HashMap::with_capacity(raw.len());
        for (key_bytes, value_bytes) in raw {
            let key = self.unmarshall_key(&key_bytes)?;
            let value = self.unmarshall_value(&value_bytes)?;
            result.insert(key, value);
        }
        Ok(result)
    }

    /// Writes every key/value pair in `entries`. See
    /// `RemoteCache::put_all`'s own docs for the routing trade-off this
    /// inherits unchanged.
    pub async fn put_all(
        &self,
        entries: impl IntoIterator<Item = (MK::Value, MV::Value)>,
        lifespan: Expiration,
        max_idle: Expiration,
    ) -> Result<()> {
        let entries = entries.into_iter();
        let mut entry_bytes_list = Vec::with_capacity(entries.size_hint().0);
        for (key, value) in entries {
            let key_bytes = self.marshall_key(&key)?;
            let value_bytes = self.marshall_value(&value)?;
            entry_bytes_list.push((key_bytes, value_bytes));
        }
        self.cache
            .put_all(entry_bytes_list, lifespan, max_idle)
            .await
    }

    /// `RemoteCache::query`'s typed counterpart
    /// (`docs/adr/0023-typed-remote-query-and-multimap.md`): named
    /// parameters stay `QueryValue` (a query's own Ickle types have
    /// no relationship to this cache's key type, so there is nothing
    /// for `MK` to marshal here), but a whole-entity row
    /// (`QueryRow::Entity`) is unmarshalled through this cache's own
    /// value marshaller. A projected row (`QueryRow::Columns`) is
    /// already scalar-typed by the wire format and passes through
    /// unchanged.
    pub fn query(&self, query: impl Into<String>) -> TypedQuery<'_, MV> {
        TypedQuery {
            query: self.cache.query(query),
            value_marshaller: self.value_marshaller.clone(),
        }
    }

    /// `RemoteCache::continuous_query`'s typed counterpart: each event's
    /// key goes through this cache's key marshaller and a whole entity
    /// through its value marshaller; a projection passes through, as in
    /// `query`.
    pub fn continuous_query(&self, query: impl Into<String>) -> TypedContinuousQuery<'_, MK, MV> {
        TypedContinuousQuery::new(
            self.cache.continuous_query(query),
            self.key_marshaller.clone(),
            self.value_marshaller.clone(),
        )
    }
}

/// `QueryRow`'s typed counterpart: `Entity`'s bytes already decoded
/// through a `TypedQuery`'s own value marshaller; `Columns` carries
/// the exact same `QueryValue`s `QueryRow::Columns` would, since a
/// projection is already scalar-typed by the wire format, with
/// nothing for a `Marshaller` to do.
#[derive(Debug, Clone, PartialEq)]
pub enum TypedQueryRow<V> {
    Entity(V),
    Columns(Vec<QueryValue>),
}

/// `QueryResult`'s typed counterpart.
#[derive(Debug, Clone, PartialEq)]
pub struct TypedQueryResult<V> {
    pub rows: Vec<TypedQueryRow<V>>,
    pub hit_count: u32,
    pub hit_count_exact: bool,
}

/// A query against one `TypedCache`'s entries, built with
/// `TypedCache::query`. Only generic over `MV`: see `query`'s own doc
/// comment for why a query's named parameters have nothing to do
/// with this cache's key marshaller.
pub struct TypedQuery<'a, MV: Marshaller> {
    query: Query<'a>,
    value_marshaller: Arc<MV>,
}

impl<MV: Marshaller> std::fmt::Debug for TypedQuery<'_, MV> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TypedQuery")
            .field("query", &self.query)
            .finish_non_exhaustive()
    }
}

impl<'a, MV: Marshaller> TypedQuery<'a, MV> {
    /// Same as `Query::param`: named parameters are not marshalled,
    /// they are already `QueryValue`.
    pub fn param(mut self, name: impl Into<String>, value: QueryValue) -> Self {
        self.query = self.query.param(name, value);
        self
    }

    /// Same as `Query::start_offset`.
    pub fn start_offset(mut self, start_offset: i64) -> Self {
        self.query = self.query.start_offset(start_offset);
        self
    }

    /// Same as `Query::max_results`.
    pub fn max_results(mut self, max_results: i32) -> Self {
        self.query = self.query.max_results(max_results);
        self
    }

    /// Runs the query, unmarshalling every `QueryRow::Entity` through
    /// this query's own value marshaller; a `QueryRow::Columns`
    /// passes through as `TypedQueryRow::Columns` unchanged.
    pub async fn execute(self) -> Result<TypedQueryResult<MV::Value>> {
        let result = self.query.execute().await?;
        let mut rows = Vec::with_capacity(result.rows.len());
        for row in result.rows {
            rows.push(match row {
                QueryRow::Entity(bytes) => TypedQueryRow::Entity(
                    self.value_marshaller
                        .unmarshall(&bytes)
                        .map_err(|err| wrap(MarshallingSide::Value, err))?,
                ),
                QueryRow::Columns(columns) => TypedQueryRow::Columns(columns),
            });
        }
        Ok(TypedQueryResult {
            rows,
            hit_count: result.hit_count,
            hit_count_exact: result.hit_count_exact,
        })
    }

    /// Same as `Query::execute_statement`: no value involved, so this
    /// passes through unchanged rather than needing a typed result.
    pub async fn execute_statement(self) -> Result<u32> {
        self.query.execute_statement().await
    }

    /// Same as `Query::stream`, carrying this query's own value
    /// marshaller over to each page's rows.
    pub fn stream(self, page_size: u32) -> TypedQueryStream<'a, MV> {
        TypedQueryStream {
            stream: self.query.stream(page_size),
            value_marshaller: self.value_marshaller,
        }
    }
}

/// `Query::stream`'s typed counterpart, see `TypedQuery::stream`.
pub struct TypedQueryStream<'a, MV: Marshaller> {
    stream: QueryStream<'a>,
    value_marshaller: Arc<MV>,
}

impl<MV: Marshaller> std::fmt::Debug for TypedQueryStream<'_, MV> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TypedQueryStream")
            .field("stream", &self.stream)
            .finish_non_exhaustive()
    }
}

impl<'a, MV: Marshaller> TypedQueryStream<'a, MV> {
    /// Same per-row unmarshalling as `TypedQuery::execute`: a whole
    /// entity goes through this query's value marshaller, a projected
    /// column passes through unchanged.
    pub async fn next_row(&mut self) -> Result<Option<TypedQueryRow<MV::Value>>> {
        let row = match self.stream.next_row().await? {
            Some(row) => row,
            None => return Ok(None),
        };
        Ok(Some(match row {
            QueryRow::Entity(bytes) => TypedQueryRow::Entity(
                self.value_marshaller
                    .unmarshall(&bytes)
                    .map_err(|err| wrap(MarshallingSide::Value, err))?,
            ),
            QueryRow::Columns(columns) => TypedQueryRow::Columns(columns),
        }))
    }

    /// Same as `QueryStream::hit_count`.
    pub fn hit_count(&self) -> u32 {
        self.stream.hit_count()
    }

    /// Same as `QueryStream::hit_count_exact`.
    pub fn hit_count_exact(&self) -> bool {
        self.stream.hit_count_exact()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::Error;
    use std::collections::HashMap as StdHashMap;
    use std::sync::RwLock;
    use std::time::Duration;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use crate::client::tests::{read_request_opcode, response_header};
    use crate::client::ClusterTopology;
    use crate::marshall::{BytesMarshaller, Utf8Marshaller};
    use crate::remote_cache::tests::{client_with_seeds, set_topology};
    use crate::topology::TopologyServer;
    use crate::varint::{read_vint, write_vint};
    use crate::wire::{read_array, write_array};

    #[tokio::test]
    async fn get_and_put_round_trip_through_the_marshaller() {
        let seed_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let seed_addr = seed_listener.local_addr().unwrap();
        let seed_task = tokio::spawn(async move {
            let (mut stream, _) = seed_listener.accept().await.unwrap();

            let (id, opcode) = read_request_opcode(&mut stream).await;
            assert_eq!(opcode, 0x01, "expected a Put request");
            let key = read_array(&mut stream).await.unwrap();
            assert_eq!(key, "saudação".as_bytes());
            let _time_units = stream.read_u8().await.unwrap();
            let value = read_array(&mut stream).await.unwrap();
            assert_eq!(value, "olá, mundo".as_bytes());
            let resp = response_header(id, 0x02, 0x00);
            stream.write_all(&resp).await.unwrap();

            let (id, opcode) = read_request_opcode(&mut stream).await;
            assert_eq!(opcode, 0x03, "expected a Get request");
            let _key = read_array(&mut stream).await.unwrap();
            let mut resp = response_header(id, 0x04, 0x00);
            write_array(&mut resp, "olá, mundo".as_bytes());
            stream.write_all(&resp).await.unwrap();
        });

        let client = client_with_seeds(vec![seed_addr], seed_addr);
        let typed = client
            .cache("my-cache")
            .typed(Utf8Marshaller, Utf8Marshaller);

        typed
            .put(
                &"saudação".to_string(),
                &"olá, mundo".to_string(),
                Expiration::Default,
                Expiration::Default,
            )
            .await
            .expect("put should marshall key and value to UTF-8 bytes");

        let value = typed
            .get(&"saudação".to_string())
            .await
            .expect("get should unmarshall the response back into a String");

        assert_eq!(value, Some("olá, mundo".to_string()));

        seed_task.await.unwrap();
    }

    #[tokio::test]
    async fn get_all_and_put_all_round_trip_multiple_typed_entries() {
        let seed_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let seed_addr = seed_listener.local_addr().unwrap();
        let seed_task = tokio::spawn(async move {
            let (mut stream, _) = seed_listener.accept().await.unwrap();

            let (id, opcode) = read_request_opcode(&mut stream).await;
            assert_eq!(opcode, 0x2D, "expected a PutAll request");
            let _time_units = stream.read_u8().await.unwrap();
            let count = read_vint(&mut stream).await.unwrap();
            assert_eq!(count, 2);
            for _ in 0..count {
                read_array(&mut stream).await.unwrap();
                read_array(&mut stream).await.unwrap();
            }
            let resp = response_header(id, 0x2E, 0x00);
            stream.write_all(&resp).await.unwrap();

            let (id, opcode) = read_request_opcode(&mut stream).await;
            assert_eq!(opcode, 0x2F, "expected a GetAll request");
            let count = read_vint(&mut stream).await.unwrap();
            for _ in 0..count {
                read_array(&mut stream).await.unwrap();
            }
            let mut resp = response_header(id, 0x30, 0x00);
            write_vint(&mut resp, 2);
            write_array(&mut resp, b"one");
            write_array(&mut resp, b"1");
            write_array(&mut resp, b"two");
            write_array(&mut resp, b"2");
            stream.write_all(&resp).await.unwrap();
        });

        let client = client_with_seeds(vec![seed_addr], seed_addr);
        let typed = client
            .cache("my-cache")
            .typed(Utf8Marshaller, Utf8Marshaller);

        typed
            .put_all(
                vec![
                    ("one".to_string(), "1".to_string()),
                    ("two".to_string(), "2".to_string()),
                ],
                Expiration::Default,
                Expiration::Default,
            )
            .await
            .expect("put_all should marshall every key and value");

        let keys = ["one".to_string(), "two".to_string()];
        let result = typed
            .get_all(keys.iter())
            .await
            .expect("get_all should unmarshall every returned key and value");

        assert_eq!(result.get("one"), Some(&"1".to_string()));
        assert_eq!(result.get("two"), Some(&"2".to_string()));

        seed_task.await.unwrap();
    }

    #[tokio::test]
    async fn get_with_version_and_replace_if_unmodified_round_trip_typed_values() {
        let seed_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let seed_addr = seed_listener.local_addr().unwrap();
        let seed_task = tokio::spawn(async move {
            let (mut stream, _) = seed_listener.accept().await.unwrap();

            let (id, opcode) = read_request_opcode(&mut stream).await;
            assert_eq!(opcode, 0x1B, "expected a GetWithMetadata request");
            let _key = read_array(&mut stream).await.unwrap();
            let mut resp = response_header(id, 0x1C, 0x00);
            resp.push(0x03); // immortal lifespan and max idle, no timestamps follow
            resp.extend_from_slice(&7u64.to_be_bytes()); // version
            write_array(&mut resp, b"1");
            stream.write_all(&resp).await.unwrap();

            let (id, opcode) = read_request_opcode(&mut stream).await;
            assert_eq!(opcode, 0x09, "expected a ReplaceIfUnmodified request");
            let _key = read_array(&mut stream).await.unwrap();
            let _version = {
                let mut buf = [0u8; 8];
                stream.read_exact(&mut buf).await.unwrap();
                u64::from_be_bytes(buf)
            };
            let _time_units = stream.read_u8().await.unwrap();
            let _value = read_array(&mut stream).await.unwrap();
            let resp = response_header(id, 0x0A, 0x00);
            stream.write_all(&resp).await.unwrap();
        });

        let client = client_with_seeds(vec![seed_addr], seed_addr);
        let typed = client
            .cache("my-cache")
            .typed(Utf8Marshaller, Utf8Marshaller);

        let versioned = typed
            .get_with_version(&"counter".to_string())
            .await
            .expect("get_with_version should unmarshall the value")
            .expect("key exists");
        assert_eq!(versioned.value, "1".to_string());
        assert_eq!(versioned.version, 7);

        let outcome = typed
            .replace_if_unmodified(
                &"counter".to_string(),
                &"2".to_string(),
                versioned.version,
                Expiration::Default,
                Expiration::Default,
            )
            .await
            .expect("replace_if_unmodified should marshall key and value");
        assert_eq!(outcome, VersionedResult::Success);

        seed_task.await.unwrap();
    }

    #[derive(Debug)]
    struct AlwaysFails;

    impl std::fmt::Display for AlwaysFails {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "this marshaller always fails, on purpose")
        }
    }

    impl std::error::Error for AlwaysFails {}

    struct FailingMarshaller;

    impl Marshaller for FailingMarshaller {
        type Value = Vec<u8>;
        type Error = AlwaysFails;

        fn marshall(&self, _value: &Vec<u8>) -> std::result::Result<Vec<u8>, AlwaysFails> {
            Err(AlwaysFails)
        }

        fn unmarshall(&self, _bytes: &[u8]) -> std::result::Result<Vec<u8>, AlwaysFails> {
            Err(AlwaysFails)
        }
    }

    /// A marshalling failure never panics (`unreachable!` guards every
    /// `OperationResult` match in `RemoteCache`, so a bug here would be
    /// easy to trip accidentally): it surfaces as `Error::Marshalling`,
    /// and never even reaches the network, since marshalling the key
    /// happens before any connection is checked out.
    #[tokio::test]
    async fn a_failing_marshaller_surfaces_as_error_marshalling_without_touching_the_network() {
        // Never bound to anything: if this reached the network at all,
        // the test would hang instead of returning promptly.
        let unreachable: std::net::SocketAddr = "127.0.0.1:1".parse().unwrap();
        let client = client_with_seeds(vec![unreachable], unreachable);
        let typed = client
            .cache("my-cache")
            .typed(FailingMarshaller, BytesMarshaller);

        let result = typed.get(&vec![1, 2, 3]).await;

        assert!(matches!(
            result,
            Err(Error::Marshalling {
                side: crate::error::MarshallingSide::Key,
                ..
            })
        ));
    }

    /// Same as above, but the value marshaller is the one that fails:
    /// `Error::Marshalling`'s `side` correctly says `Value`, not `Key`.
    #[tokio::test]
    async fn a_failing_value_marshaller_reports_the_value_side() {
        let unreachable: std::net::SocketAddr = "127.0.0.1:1".parse().unwrap();
        let client = client_with_seeds(vec![unreachable], unreachable);
        let typed = client
            .cache("my-cache")
            .typed(BytesMarshaller, FailingMarshaller);

        let result = typed
            .put(
                &vec![1, 2, 3],
                &vec![4, 5, 6],
                Expiration::Default,
                Expiration::Default,
            )
            .await;

        assert!(matches!(
            result,
            Err(Error::Marshalling {
                side: crate::error::MarshallingSide::Value,
                ..
            })
        ));
    }

    /// A typed key routes to the same owner a byte key would, since
    /// `TypedCache` marshals and then delegates to the same
    /// `RemoteCache::get` every byte-oriented caller uses: the segment
    /// hash this client has always routed on never changes shape.
    #[tokio::test]
    async fn a_typed_key_routes_to_the_same_owner_as_its_marshalled_bytes() {
        let seed_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let seed_addr = seed_listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (_stream, _) = seed_listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_secs(5)).await;
        });

        let owner_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let owner_addr = owner_listener.local_addr().unwrap();
        let owner_task = tokio::spawn(async move {
            let (mut stream, _) = owner_listener.accept().await.unwrap();
            let (id, opcode) = read_request_opcode(&mut stream).await;
            assert_eq!(opcode, 0x03, "expected a Get request");
            let key = read_array(&mut stream).await.unwrap();
            assert_eq!(key, b"routed-key");
            let resp = response_header(id, 0x04, 0x02); // KEY_DOES_NOT_EXIST
            stream.write_all(&resp).await.unwrap();
        });

        let client = client_with_seeds(vec![seed_addr], seed_addr);
        set_topology(
            &client,
            "my-cache",
            ClusterTopology {
                topology_id: 9,
                servers: vec![TopologyServer {
                    host: owner_addr.ip().to_string(),
                    port: owner_addr.port(),
                }],
                hash_function_version: 3,
                segment_owners: vec![vec![0]],
                resolved_addrs: RwLock::new(StdHashMap::new()),
            },
        );

        let typed = client
            .cache("my-cache")
            .typed(BytesMarshaller, BytesMarshaller);

        let result = typed
            .get(&b"routed-key".to_vec())
            .await
            .expect("get should route to the owner the fake server above expects");

        assert_eq!(result, None);

        owner_task.await.unwrap();
    }

    /// `TypedCache::query` (`docs/adr/0023-typed-remote-query-and-multimap.md`):
    /// a whole-entity row (`QueryRow::Entity`) is unmarshalled through
    /// this cache's own value marshaller.
    #[tokio::test]
    async fn typed_query_execute_unmarshalls_whole_entities() {
        use crate::query::test_support::{query_response_bytes, stored_entity_bytes};

        let seed_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let seed_addr = seed_listener.local_addr().unwrap();
        let seed_task = tokio::spawn(async move {
            let (mut stream, _) = seed_listener.accept().await.unwrap();
            let (id, opcode) = read_request_opcode(&mut stream).await;
            assert_eq!(opcode, 0x1F, "expected a Query request");
            let _request_body = read_array(&mut stream).await.unwrap();

            let response = query_response_bytes(0, &[stored_entity_bytes(b"hello")], 1);
            let mut resp = response_header(id, 0x20, 0x00);
            write_array(&mut resp, &response);
            stream.write_all(&resp).await.unwrap();
        });

        let client = client_with_seeds(vec![seed_addr], seed_addr);
        let typed = client
            .cache("my-cache")
            .typed(BytesMarshaller, Utf8Marshaller);

        let result = typed
            .query("FROM org.example.Greeting")
            .execute()
            .await
            .expect("query should succeed");

        assert_eq!(
            result.rows,
            vec![TypedQueryRow::Entity("hello".to_string())]
        );
        assert_eq!(result.hit_count, 1);

        seed_task.await.unwrap();
    }

    /// A projected column (`QueryRow::Columns`) is already
    /// scalar-typed by the wire format: it passes through as
    /// `TypedQueryRow::Columns` unchanged, with no marshaller
    /// involved.
    #[tokio::test]
    async fn typed_query_execute_passes_projected_columns_through_unchanged() {
        use crate::query::test_support::{query_response_bytes, wrapped_scalar_bytes};

        let seed_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let seed_addr = seed_listener.local_addr().unwrap();
        let seed_task = tokio::spawn(async move {
            let (mut stream, _) = seed_listener.accept().await.unwrap();
            let (id, opcode) = read_request_opcode(&mut stream).await;
            assert_eq!(opcode, 0x1F, "expected a Query request");
            let _request_body = read_array(&mut stream).await.unwrap();

            let response = query_response_bytes(
                1,
                &[wrapped_scalar_bytes(&QueryValue::String(
                    "Alice".to_string(),
                ))],
                1,
            );
            let mut resp = response_header(id, 0x20, 0x00);
            write_array(&mut resp, &response);
            stream.write_all(&resp).await.unwrap();
        });

        let client = client_with_seeds(vec![seed_addr], seed_addr);
        let typed = client
            .cache("my-cache")
            .typed(BytesMarshaller, Utf8Marshaller);

        let result = typed
            .query("SELECT name FROM org.example.Greeting")
            .execute()
            .await
            .expect("query should succeed");

        assert_eq!(
            result.rows,
            vec![TypedQueryRow::Columns(vec![QueryValue::String(
                "Alice".to_string()
            )])]
        );

        seed_task.await.unwrap();
    }

    /// `TypedQuery::execute_statement` has no value to unmarshal, so
    /// it passes `Query::execute_statement`'s own `u32` through
    /// unchanged.
    #[tokio::test]
    async fn typed_query_execute_statement_passes_through_the_affected_count() {
        use crate::query::test_support::query_response_bytes;

        let seed_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let seed_addr = seed_listener.local_addr().unwrap();
        let seed_task = tokio::spawn(async move {
            let (mut stream, _) = seed_listener.accept().await.unwrap();
            let (id, opcode) = read_request_opcode(&mut stream).await;
            assert_eq!(opcode, 0x1F, "expected a Query request");
            let _request_body = read_array(&mut stream).await.unwrap();

            let response = query_response_bytes(0, &[], 3);
            let mut resp = response_header(id, 0x20, 0x00);
            write_array(&mut resp, &response);
            stream.write_all(&resp).await.unwrap();
        });

        let client = client_with_seeds(vec![seed_addr], seed_addr);
        let typed = client
            .cache("my-cache")
            .typed(BytesMarshaller, Utf8Marshaller);

        let affected = typed
            .query("DELETE FROM org.example.Greeting")
            .execute_statement()
            .await
            .expect("execute_statement should succeed");

        assert_eq!(affected, 3);

        seed_task.await.unwrap();
    }

    /// `TypedQuery::stream` (issue #109) unmarshals each page's whole
    /// entities through the value marshaller, across more than one
    /// page. `docs/adr/0024-remote-query-streaming.md`.
    #[tokio::test]
    async fn typed_query_stream_unmarshalls_whole_entities_across_pages() {
        use crate::query::test_support::{query_response_bytes, stored_entity_bytes};

        let seed_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let seed_addr = seed_listener.local_addr().unwrap();
        let seed_task = tokio::spawn(async move {
            let (mut stream, _) = seed_listener.accept().await.unwrap();

            // Page 1: one row, as many as requested, so one more
            // request is still needed to confirm exhaustion.
            let (id, opcode) = read_request_opcode(&mut stream).await;
            assert_eq!(opcode, 0x1F, "expected a Query request");
            let _request_body = read_array(&mut stream).await.unwrap();
            let response = query_response_bytes(0, &[stored_entity_bytes(b"hello")], 2);
            let mut resp = response_header(id, 0x20, 0x00);
            write_array(&mut resp, &response);
            stream.write_all(&resp).await.unwrap();

            // Page 2: the second entity, again exactly one row.
            let (id, opcode) = read_request_opcode(&mut stream).await;
            assert_eq!(opcode, 0x1F, "expected a Query request");
            let _request_body = read_array(&mut stream).await.unwrap();
            let response = query_response_bytes(0, &[stored_entity_bytes(b"world")], 2);
            let mut resp = response_header(id, 0x20, 0x00);
            write_array(&mut resp, &response);
            stream.write_all(&resp).await.unwrap();

            // Page 3: empty, confirming exhaustion.
            let (id, opcode) = read_request_opcode(&mut stream).await;
            assert_eq!(opcode, 0x1F, "expected a Query request");
            let _request_body = read_array(&mut stream).await.unwrap();
            let response = query_response_bytes(0, &[], 2);
            let mut resp = response_header(id, 0x20, 0x00);
            write_array(&mut resp, &response);
            stream.write_all(&resp).await.unwrap();
        });

        let client = client_with_seeds(vec![seed_addr], seed_addr);
        let typed = client
            .cache("my-cache")
            .typed(BytesMarshaller, Utf8Marshaller);

        let mut rows = typed.query("FROM org.example.Greeting").stream(1);

        let mut collected = Vec::new();
        while let Some(row) = rows.next_row().await.expect("next_row should succeed") {
            collected.push(row);
        }

        assert_eq!(
            collected,
            vec![
                TypedQueryRow::Entity("hello".to_string()),
                TypedQueryRow::Entity("world".to_string()),
            ]
        );
        assert_eq!(rows.hit_count(), 2);

        seed_task.await.unwrap();
    }

    /// A failing value marshaller on a whole-entity row surfaces as
    /// `Error::Marshalling`, the same guarantee `TypedCache`'s own
    /// `get`/`put` already have.
    #[tokio::test]
    async fn typed_query_execute_surfaces_a_failing_value_marshaller() {
        use crate::query::test_support::{query_response_bytes, stored_entity_bytes};

        let seed_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let seed_addr = seed_listener.local_addr().unwrap();
        let seed_task = tokio::spawn(async move {
            let (mut stream, _) = seed_listener.accept().await.unwrap();
            let (id, opcode) = read_request_opcode(&mut stream).await;
            assert_eq!(opcode, 0x1F, "expected a Query request");
            let _request_body = read_array(&mut stream).await.unwrap();

            let response = query_response_bytes(0, &[stored_entity_bytes(b"hello")], 1);
            let mut resp = response_header(id, 0x20, 0x00);
            write_array(&mut resp, &response);
            stream.write_all(&resp).await.unwrap();
        });

        let client = client_with_seeds(vec![seed_addr], seed_addr);
        let typed = client
            .cache("my-cache")
            .typed(BytesMarshaller, FailingMarshaller);

        let result = typed.query("FROM org.example.Greeting").execute().await;

        assert!(matches!(
            result,
            Err(Error::Marshalling {
                side: MarshallingSide::Value,
                ..
            })
        ));

        seed_task.await.unwrap();
    }
}
