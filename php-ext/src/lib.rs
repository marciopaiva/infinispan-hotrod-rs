//! The `infinispan` PHP extension: a synchronous PHP API over
//! `hotrod-protocol` (ADR 0031).
//!
//! PHP sees two classes, `Infinispan\Client` and `Infinispan\Cache`, and a
//! family of exceptions under `Infinispan\Exception`. Keys and values are
//! PHP strings, passed as bytes: the extension does no serialization, so
//! callers choose `serialize`, `igbinary` or JSON themselves.

#![cfg_attr(windows, feature(abi_vectorcall))]

mod admin;
mod counters;
mod errors;
mod iteration;
mod listeners;
mod multimap;
mod near_cache;
mod process;
mod protostream;
mod query;
mod settings;
mod streams;
mod transaction;

use ext_php_rs::binary::Binary;
use ext_php_rs::boxed::ZBox;
use ext_php_rs::prelude::*;
use ext_php_rs::types::{ArrayKey, Iterable, ZendCallable, ZendHashTable};
use std::time::{Duration, SystemTime};

use hotrod_protocol::{Expiration, VersionedResult, VersionedValue};

use crate::admin::Admin;
use crate::counters::{Counters, StrongCounter, WeakCounter};
use crate::errors::{
    invalid, AuthenticationException, ConnectionException, CounterNotFoundException,
    CounterOutOfBoundsException, InfinispanException, ServerException, TimeoutException,
};
use crate::iteration::CacheIterator;
use crate::listeners::{ContinuousQueryListener, CounterListener, Listener};
use crate::multimap::Multimap;
use crate::near_cache::NearCache;
use crate::protostream::ProtoStream;
use crate::settings::Settings;
use crate::transaction::Transaction;

/// A connection to an Infinispan cluster.
///
/// Within one PHP process, clients built from equal options share one
/// persistent connection pool, which outlives the request: a PHP-FPM
/// worker connects once and reuses the connection for every later
/// request.
#[php_class]
#[php(name = "Infinispan\\Client")]
pub struct Client {
    settings: Settings,
}

#[php_impl]
impl Client {
    /// Options, all optional:
    ///
    /// - `servers`: a `host:port` string or a list of them, default
    ///   `127.0.0.1:11222`. A host name may resolve to several addresses.
    /// - `username` and `password`, together, to authenticate.
    /// - `sasl_mechanism`: `SCRAM-SHA-512` (default), `SCRAM-SHA-256`,
    ///   `DIGEST-SHA-256`, `PLAIN` or `EXTERNAL`. Use `PLAIN` only with TLS.
    ///   `EXTERNAL` takes the user from the certificate in `tls`, so it
    ///   needs `cert_file` and `key_file` and no `username`.
    /// - `tls`: `true`, or an array with `server_name`, `ca_file`, and
    ///   `cert_file` with `key_file` for a client certificate. Without
    ///   `ca_file` the system trust store is used.
    /// - `timeout`: seconds, default 5, for connecting and each operation.
    /// - `max_retries`: how often a failed operation is retried on
    ///   another node.
    /// - `uri`: a `hotrod://` or `hotrods://` URI, as the other Infinispan
    ///   clients take, in place of the options it covers. An option may
    ///   add what the URI leaves out, but a setting given both ways
    ///   throws `ValueError`.
    ///
    /// The connection is opened here, so an unreachable server or wrong
    /// credentials fail at construction. An unknown or mistyped option
    /// throws `ValueError`.
    pub fn __construct(options: Option<&ZendHashTable>) -> PhpResult<Self> {
        let settings = match options {
            Some(options) => Settings::from_options(options)?,
            None => Settings::from_options(&ZendHashTable::new())?,
        };
        process::run(&settings, async |_| Ok(()))?;
        Ok(Self { settings })
    }

    /// A handle for one named cache. The name `""` is the server's
    /// default cache. No request is sent until an operation is called.
    pub fn cache(&self, name: String) -> Cache {
        Cache {
            settings: self.settings.clone(),
            name,
        }
    }

    /// Server administration: creating and removing caches and templates.
    pub fn admin(&self) -> Admin {
        Admin {
            settings: self.settings.clone(),
        }
    }

    /// The cluster's counters.
    pub fn counters(&self) -> Counters {
        Counters {
            settings: self.settings.clone(),
        }
    }

    /// A handle for one multimap cache, where each key holds a
    /// collection of values. With `duplicates`, the same value can be
    /// added to a key more than once; the cache must allow it too.
    #[php(defaults(duplicates = false))]
    pub fn multimap(&self, name: String, duplicates: bool) -> Multimap {
        Multimap {
            settings: self.settings.clone(),
            name,
            duplicates,
        }
    }

    /// A cache whose values this process keeps in memory, up to `size`
    /// entries, and drops when the server reports a change. Handles with
    /// the same options, name and size share one store per process, so a
    /// PHP-FPM worker keeps it across requests.
    #[php(defaults(size = 1000))]
    pub fn near_cache(&self, name: String, size: i64) -> PhpResult<NearCache> {
        let max_entries = usize::try_from(size)
            .ok()
            .filter(|size| *size > 0)
            .ok_or_else(|| invalid("`size` must be a positive number of entries"))?;
        Ok(NearCache {
            settings: self.settings.clone(),
            name,
            max_entries,
        })
    }

    /// Registers a Protobuf schema (`.proto` source) under `name`, so
    /// caches can store and query its messages. Registering again
    /// replaces it. The server stores a schema it cannot use as well,
    /// so this succeeds for one with a syntax error: check with
    /// `protoSchemaErrors` once every file is registered.
    pub fn register_proto_schema(&self, name: String, schema: String) -> PhpResult<()> {
        process::run(&self.settings, async move |client| {
            client.register_proto_schema(&name, &schema).await
        })
    }

    /// Every registered schema file the server could not use, from file
    /// name to reason: a syntax error, a type another file defines, or
    /// an import that is not registered. Empty when all are fine.
    pub fn proto_schema_errors(&self) -> PhpResult<ZBox<ZendHashTable>> {
        let errors = process::run(&self.settings, async |client| {
            client.proto_schema_errors().await
        })?;
        table(|out| {
            for error in errors {
                out.insert(error.file.as_str(), error.message)?;
            }
            Ok(())
        })
    }

    /// One entry per connection pool this process keeps for these
    /// options: `address`, `cache`, `idle`, `checked_out` and `max`.
    pub fn pool_statistics(&self) -> PhpResult<Vec<ZBox<ZendHashTable>>> {
        let pools = process::run(&self.settings, async |client| Ok(client.pool_statistics()))?;
        pools
            .into_iter()
            .map(|pool| {
                table(|row| {
                    row.insert("address", pool.address.to_string())?;
                    row.insert("cache", pool.cache_name)?;
                    row.insert("idle", count(pool.idle_connections))?;
                    row.insert("checked_out", count(pool.checked_out_connections))?;
                    row.insert("max", count(pool.max_connections))?;
                    Ok(())
                })
            })
            .collect()
    }
}

/// A new PHP array, filled by `fill`.
pub(crate) fn table(
    fill: impl FnOnce(&mut ZendHashTable) -> ext_php_rs::error::Result<()>,
) -> PhpResult<ZBox<ZendHashTable>> {
    let mut result = ZendHashTable::new();
    fill(&mut result).map_err(|err| invalid(format!("cannot build the result array: {err}")))?;
    Ok(result)
}

fn count(n: impl TryInto<i64>) -> i64 {
    n.try_into().unwrap_or(i64::MAX)
}

/// Seconds since the Unix epoch, as PHP's time() counts them.
fn unix_seconds(time: SystemTime) -> i64 {
    match time.duration_since(SystemTime::UNIX_EPOCH) {
        Ok(since) => count(since.as_secs()),
        Err(before) => -count(before.duration().as_secs()),
    }
}

/// An entry's own lifespan or max idle in seconds, or `null` when it has
/// none of its own and the cache's default applies.
fn own_seconds(expiration: Expiration) -> Option<i64> {
    match expiration {
        Expiration::Seconds(seconds) => Some(count(seconds)),
        Expiration::Default | Expiration::Immortal => None,
    }
}

fn millis(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1000.0
}

/// One named cache. Keys and values are PHP strings, passed as bytes.
#[php_class]
#[php(name = "Infinispan\\Cache")]
pub struct Cache {
    settings: Settings,
    name: String,
}

/// A PHP TTL as a Hot Rod lifespan: 0 keeps the cache's own default, and
/// a negative TTL is rejected.
fn lifespan(ttl: i64) -> PhpResult<Expiration> {
    match u64::try_from(ttl) {
        Ok(0) => Ok(Expiration::Default),
        Ok(seconds) => Ok(Expiration::Seconds(seconds)),
        Err(_) => Err(invalid("`ttl` must be 0 or a positive number of seconds")),
    }
}

/// Seconds left before a versioned entry expires, as a PHP TTL: 0 when it
/// has no expiry of its own. Measured from the creation time the server
/// reports, against this machine's clock, rounded up so that writing the
/// value back never shortens its life.
fn remaining_ttl(entry: &VersionedValue, now: SystemTime) -> i64 {
    let (Expiration::Seconds(seconds), Some(created)) = (entry.lifespan, entry.created) else {
        return 0;
    };
    let expires = created + Duration::from_secs(seconds);
    let left = expires.duration_since(now).unwrap_or(Duration::ZERO);
    let rounded = left.as_secs() + u64::from(left.subsec_nanos() > 0);
    i64::try_from(rounded.max(1)).unwrap_or(i64::MAX)
}

/// Hot Rod versions are Java longs, so a PHP int holds them exactly; the
/// cast only reinterprets the bits, both ways.
fn version_to_php(version: u64) -> i64 {
    version as i64
}

fn version_from_php(version: i64) -> u64 {
    version as u64
}

/// A PHP array key as the bytes PHP holds. ext-php-rs hands a key that
/// is not valid UTF-8 over as a `ZendString`, whose `Display` would
/// replace those bytes.
fn key_bytes(key: &ArrayKey<'_>) -> Vec<u8> {
    match key {
        ArrayKey::ZendString(key) => key.as_bytes().to_vec(),
        key => key.to_string().into_bytes(),
    }
}

/// Inserts `value` under the key `key` holds as bytes. A UTF-8 key goes
/// through `ArrayKey::from`, so a numeric one becomes an integer key, as
/// PHP makes it; any other key cannot be numeric and keeps its bytes.
fn insert_key(
    table: &mut ZendHashTable,
    key: &[u8],
    value: impl ext_php_rs::convert::IntoZval,
) -> ext_php_rs::error::Result<()> {
    match std::str::from_utf8(key) {
        Ok(key) => table.insert(ArrayKey::from(key.to_owned()), value),
        Err(_) => {
            let key = ext_php_rs::types::ZendStr::new(key, false);
            table.insert(ArrayKey::ZendString(&key), value)
        }
    }
}

/// The keys of a PHP list, as bytes.
fn keys(list: &ZendHashTable) -> PhpResult<Vec<Vec<u8>>> {
    list.values()
        .map(|value| {
            value
                .zend_str()
                .map(|key| key.as_bytes().to_vec())
                .ok_or_else(|| invalid("every key must be a string"))
        })
        .collect()
}

impl Cache {
    /// The `RemoteCache`, for an operation that keeps its connection
    /// across PHP calls.
    fn handle(&self) -> PhpResult<hotrod_protocol::RemoteCache> {
        let name = self.name.clone();
        process::run(&self.settings, async move |client| Ok(client.cache(name)))
    }

    fn run<T>(
        &self,
        op: impl AsyncFnOnce(hotrod_protocol::RemoteCache) -> hotrod_protocol::Result<T>,
    ) -> PhpResult<T> {
        let name = self.name.clone();
        process::run(&self.settings, async move |client| {
            op(client.cache(name)).await
        })
    }
}

#[php_impl]
impl Cache {
    /// The cache's name, as given to `Client::cache`.
    pub fn get_name(&self) -> String {
        self.name.clone()
    }

    /// The value stored under `key`, or `null` when there is none.
    pub fn get(&self, key: Binary<u8>) -> PhpResult<Option<Binary<u8>>> {
        let key: Vec<u8> = key.into();
        self.run(async move |cache| cache.get(&key).await)
            .map(|value| value.map(Binary::from))
    }

    /// Stores `value` under `key`, for `ttl` seconds, or with the cache's
    /// own default lifespan when `ttl` is 0.
    #[php(defaults(ttl = 0))]
    pub fn put(&self, key: Binary<u8>, value: Binary<u8>, ttl: i64) -> PhpResult<()> {
        let (key, value): (Vec<u8>, Vec<u8>) = (key.into(), value.into());
        let lifespan = lifespan(ttl)?;
        self.run(async move |cache| cache.put(&key, &value, lifespan, Expiration::Default).await)
    }

    /// Stores `value` only if `key` has no value yet. Returns whether it
    /// was stored, atomically on the server.
    #[php(defaults(ttl = 0))]
    pub fn put_if_absent(&self, key: Binary<u8>, value: Binary<u8>, ttl: i64) -> PhpResult<bool> {
        let (key, value): (Vec<u8>, Vec<u8>) = (key.into(), value.into());
        let lifespan = lifespan(ttl)?;
        self.run(async move |cache| {
            cache
                .put_if_absent(&key, &value, lifespan, Expiration::Default)
                .await
        })
    }

    /// Stores `value` only if `key` already has a value. Returns whether
    /// it was stored.
    #[php(defaults(ttl = 0))]
    pub fn replace(&self, key: Binary<u8>, value: Binary<u8>, ttl: i64) -> PhpResult<bool> {
        let (key, value): (Vec<u8>, Vec<u8>) = (key.into(), value.into());
        let lifespan = lifespan(ttl)?;
        self.run(async move |cache| {
            cache
                .replace(&key, &value, lifespan, Expiration::Default)
                .await
        })
    }

    /// Removes `key`. Returns whether it had a value.
    pub fn remove(&self, key: Binary<u8>) -> PhpResult<bool> {
        let key: Vec<u8> = key.into();
        self.run(async move |cache| cache.remove(&key).await)
    }

    pub fn contains_key(&self, key: Binary<u8>) -> PhpResult<bool> {
        let key: Vec<u8> = key.into();
        self.run(async move |cache| cache.contains_key(&key).await)
    }

    /// The value of `key` with its version, for a later
    /// `replaceWithVersion` or `removeWithVersion` that must fail if
    /// anyone wrote in between. Returns `null` when there is no value, or
    /// an array with `value`, `version`, and `ttl`: the seconds left
    /// before it expires, 0 when it has no expiry of its own. Passing
    /// `ttl` back to `replaceWithVersion` keeps the current expiry.
    pub fn get_with_version(&self, key: Binary<u8>) -> PhpResult<Option<ZBox<ZendHashTable>>> {
        let key: Vec<u8> = key.into();
        let Some(entry) = self.run(async move |cache| cache.get_with_version(&key).await)? else {
            return Ok(None);
        };
        let ttl = remaining_ttl(&entry, SystemTime::now());
        let mut result = ZendHashTable::new();
        let fill = || -> ext_php_rs::error::Result<()> {
            result.insert("value", Binary::from(entry.value))?;
            result.insert("version", version_to_php(entry.version))?;
            result.insert("ttl", ttl)?;
            Ok(())
        };
        fill().map_err(|err| invalid(format!("cannot build the result array: {err}")))?;
        Ok(Some(result))
    }

    /// Stores `value` only if `key` still has the version `version`, as
    /// returned by `getWithVersion`. Returns whether it was stored: false
    /// when someone else changed or removed the value in between.
    #[php(defaults(ttl = 0))]
    pub fn replace_with_version(
        &self,
        key: Binary<u8>,
        value: Binary<u8>,
        version: i64,
        ttl: i64,
    ) -> PhpResult<bool> {
        let (key, value): (Vec<u8>, Vec<u8>) = (key.into(), value.into());
        let lifespan = lifespan(ttl)?;
        let version = version_from_php(version);
        self.run(async move |cache| {
            cache
                .replace_if_unmodified(&key, &value, version, lifespan, Expiration::Default)
                .await
        })
        .map(|result| result == VersionedResult::Success)
    }

    /// Removes `key` only if it still has the version `version`. Returns
    /// whether it was removed.
    pub fn remove_with_version(&self, key: Binary<u8>, version: i64) -> PhpResult<bool> {
        let key: Vec<u8> = key.into();
        let version = version_from_php(version);
        self.run(async move |cache| cache.remove_if_unmodified(&key, version).await)
            .map(|result| result == VersionedResult::Success)
    }

    /// The value of `key` with everything the server keeps about it, or
    /// `null`: `value`, `version`, `created` and `last_used` (Unix
    /// seconds, or `null` when the server does not track them), and
    /// `lifespan` and `max_idle` (seconds, or `null` when the entry has
    /// none of its own).
    pub fn get_with_metadata(&self, key: Binary<u8>) -> PhpResult<Option<ZBox<ZendHashTable>>> {
        let key: Vec<u8> = key.into();
        let Some(entry) = self.run(async move |cache| cache.get_with_version(&key).await)? else {
            return Ok(None);
        };
        table(|result| {
            result.insert("value", Binary::from(entry.value))?;
            result.insert("version", version_to_php(entry.version))?;
            result.insert("created", entry.created.map(unix_seconds))?;
            result.insert("last_used", entry.last_used.map(unix_seconds))?;
            result.insert("lifespan", own_seconds(entry.lifespan))?;
            result.insert("max_idle", own_seconds(entry.max_idle))?;
            Ok(())
        })
        .map(Some)
    }

    /// How many entries the cache holds across the cluster.
    pub fn size(&self) -> PhpResult<i64> {
        self.run(async |cache| cache.size().await).map(i64::from)
    }

    /// Checks that the server answers for this cache. Throws when it
    /// does not, as any other operation would.
    pub fn ping(&self) -> PhpResult<()> {
        self.run(async |cache| cache.ping().await)
    }

    /// The server's statistics for this cache, as it names them, such as
    /// `currentNumberOfEntries`, `hits` and `stores`. Values are strings.
    pub fn stats(&self) -> PhpResult<ZBox<ZendHashTable>> {
        let mut stats: Vec<(String, String)> = self
            .run(async |cache| cache.stats().await)?
            .into_iter()
            .collect();
        stats.sort();
        table(|result| {
            for (name, value) in stats {
                result.insert(ArrayKey::from(name), value)?;
            }
            Ok(())
        })
    }

    /// What this process measured for this cache since it connected:
    /// `hits`, `misses`, `stores`, `removes`, the average time of each in
    /// milliseconds, and `seconds_since_reset`.
    pub fn client_statistics(&self) -> PhpResult<ZBox<ZendHashTable>> {
        let stats = self.run(async |cache| Ok(cache.statistics()))?;
        table(|result| {
            result.insert("hits", count(stats.remote_hits))?;
            result.insert("misses", count(stats.remote_misses))?;
            result.insert("stores", count(stats.remote_stores))?;
            result.insert("removes", count(stats.remote_removes))?;
            result.insert("average_read_ms", millis(stats.average_remote_read_time))?;
            result.insert("average_store_ms", millis(stats.average_remote_store_time))?;
            result.insert(
                "average_remove_ms",
                millis(stats.average_remote_remove_time),
            )?;
            result.insert("seconds_since_reset", stats.time_since_reset.as_secs_f64())?;
            Ok(())
        })
    }

    /// The values of several keys in one request, as an array from each
    /// requested key to its value, or to `null` when it has none. Keys
    /// may hold any bytes, as PHP array keys can.
    pub fn get_multiple(&self, keys: &ZendHashTable) -> PhpResult<ZBox<ZendHashTable>> {
        let keys = crate::keys(keys)?;
        let request = keys.clone();
        let found = self.run(async move |cache| cache.get_all(&request).await)?;

        let mut result = ZendHashTable::with_capacity(u32::try_from(keys.len()).unwrap_or(0));
        for key in &keys {
            // `get`, not `remove`: a key listed twice must find its value
            // both times.
            let inserted = match found.get(key) {
                Some(value) => insert_key(&mut result, key, Binary::from(value.clone())),
                None => insert_key(&mut result, key, ()),
            };
            inserted.map_err(|err| invalid(format!("cannot build the result array: {err}")))?;
        }
        Ok(result)
    }

    /// Stores every value of `values`, an array from key to value, in one
    /// request.
    #[php(defaults(ttl = 0))]
    pub fn put_multiple(&self, values: &ZendHashTable, ttl: i64) -> PhpResult<()> {
        let lifespan = lifespan(ttl)?;
        let entries: Vec<(Vec<u8>, Vec<u8>)> = values
            .iter()
            .map(|(key, value)| {
                let value = value
                    .zend_str()
                    .map(|value| value.as_bytes().to_vec())
                    .ok_or_else(|| invalid("every value must be a string"))?;
                Ok((key_bytes(&key), value))
            })
            .collect::<PhpResult<_>>()?;
        self.run(async move |cache| cache.put_all(entries, lifespan, Expiration::Default).await)
    }

    /// Removes every entry of the cache, for every client.
    pub fn clear(&self) -> PhpResult<()> {
        self.run(async move |cache| cache.clear().await)
    }

    /// Every entry of the cache, for `foreach`, as key and value
    /// strings. The server sends `batch` entries per round trip. Entries
    /// written meanwhile may or may not be seen.
    #[php(defaults(batch = 100))]
    pub fn iterate(&self, batch: i64) -> PhpResult<CacheIterator> {
        let batch = u32::try_from(batch)
            .ok()
            .filter(|batch| *batch > 0)
            .ok_or_else(|| invalid("`batch` must be a positive number"))?;
        Ok(CacheIterator {
            settings: self.settings.clone(),
            cache: self.name.clone(),
            batch,
            opened_in: process::Owner::here(),
            cursor: None,
            current: None,
        })
    }

    /// Listens for changes to the cache, on a connection of its own:
    /// `events` picks among `created`, `modified`, `removed` and
    /// `expired` (all by default), and `existing` also reports every
    /// entry already in the cache as `created`. Read the events with
    /// `Listener::next`. Meant for long-running workers.
    #[php(defaults(existing = false))]
    pub fn listen(&self, events: Option<Vec<String>>, existing: bool) -> PhpResult<Listener> {
        let interests = listeners::interests(events).map_err(invalid)?;
        let options = hotrod_protocol::ListenOptions {
            interests,
            include_current_state: existing,
            ..hotrod_protocol::ListenOptions::default()
        };
        let feed = self.run(async move |cache| cache.listen_with(&options).await)?;
        Ok(Listener {
            opened_in: process::Owner::here(),
            feed: Some(feed),
        })
    }

    /// Registers an Ickle query that the server keeps running, with
    /// `params` from name to scalar for its `:name` placeholders, and
    /// returns a listener for each entry that starts to match it, changes
    /// while matching, or stops matching. `existing` also reports every
    /// entry that already matches, first. Read the changes with
    /// `ContinuousQueryListener::next`. Meant for long-running workers.
    #[php(defaults(existing = false))]
    pub fn continuous_query(
        &self,
        ickle: String,
        params: Option<&ZendHashTable>,
        existing: bool,
    ) -> PhpResult<ContinuousQueryListener> {
        let params = params.map(query::params).transpose()?.unwrap_or_default();
        let feed = self.run(async move |cache| {
            let mut query = cache.continuous_query(ickle);
            for (name, value) in params {
                query = query.param(name, value);
            }
            query.include_current_state(existing).listen().await
        })?;
        Ok(ContinuousQueryListener {
            opened_in: process::Owner::here(),
            feed: Some(feed),
        })
    }

    /// Runs `body` with an `Infinispan\Transaction` and commits its
    /// writes when it returns. Returns false when the server rolled the
    /// transaction back because a value it read changed meanwhile, and
    /// none of its writes happened. When `body` throws, nothing is
    /// written. The cache must be transactional on the server.
    pub fn transaction(&self, body: ZendCallable) -> PhpResult<bool> {
        let cache = self.handle()?;
        transaction::run(cache, body)
    }

    /// Runs an Ickle query, with `params` from name to scalar for its
    /// `:name` placeholders. Returns `hit_count`, `hit_count_exact` and
    /// `rows`: each row is an entity's Protobuf bytes, or a list of the
    /// projected values for `SELECT a, b`.
    pub fn query(
        &self,
        ickle: String,
        params: Option<&ZendHashTable>,
        offset: Option<i64>,
        limit: Option<i64>,
    ) -> PhpResult<ZBox<ZendHashTable>> {
        let params = params.map(query::params).transpose()?.unwrap_or_default();
        let limit = limit
            .map(|limit| i32::try_from(limit).map_err(|_| invalid("`limit` is too large")))
            .transpose()?;
        let found = self.run(async move |cache| {
            let mut query = cache.query(ickle);
            for (name, value) in params {
                query = query.param(name, value);
            }
            if let Some(offset) = offset {
                query = query.start_offset(offset);
            }
            if let Some(limit) = limit {
                query = query.max_results(limit);
            }
            query.execute().await
        })?;
        query::result(found)
    }

    /// Runs an Ickle `DELETE` or `UPDATE` statement. Returns how many
    /// entries it changed.
    pub fn execute_statement(
        &self,
        ickle: String,
        params: Option<&ZendHashTable>,
    ) -> PhpResult<i64> {
        let params = params.map(query::params).transpose()?.unwrap_or_default();
        self.run(async move |cache| {
            let mut query = cache.query(ickle);
            for (name, value) in params {
                query = query.param(name, value);
            }
            query.execute_statement().await
        })
        .map(i64::from)
    }

    /// Hands the value under `key` to `callback` one chunk at a time, so
    /// it is never held whole. Returns whether the key exists. Needs
    /// Infinispan 15.1 or newer.
    #[php(defaults(batch = 65536))]
    pub fn get_stream(
        &self,
        key: Binary<u8>,
        callback: ZendCallable,
        batch: i64,
    ) -> PhpResult<bool> {
        let batch = u32::try_from(batch)
            .ok()
            .filter(|batch| *batch > 0)
            .ok_or_else(|| invalid("`batch` must be a positive number of bytes"))?;
        streams::get(self.handle()?, key.into(), callback, batch)
    }

    /// Stores the strings `chunks` yields, joined, as the value under
    /// `key`, sending them as they come. Nothing is stored unless every
    /// chunk arrives. Needs Infinispan 15.1 or newer.
    #[php(defaults(ttl = 0))]
    pub fn put_stream(&self, key: Binary<u8>, chunks: Iterable, ttl: i64) -> PhpResult<()> {
        let lifespan = lifespan(ttl)?;
        streams::put(self.handle()?, key.into(), chunks, lifespan)
    }

    /// Runs the server task `task` with `params`, from name to string,
    /// and returns its result as a string.
    pub fn execute(&self, task: String, params: Option<&ZendHashTable>) -> PhpResult<Binary<u8>> {
        let params: Vec<(String, Vec<u8>)> = match params {
            None => Vec::new(),
            Some(params) => params
                .iter()
                .map(|(name, value)| {
                    let value = value
                        .zend_str()
                        .map(|value| value.as_bytes().to_vec())
                        .ok_or_else(|| invalid("every task parameter must be a string"))?;
                    Ok((name.to_string(), value))
                })
                .collect::<PhpResult<_>>()?,
        };
        self.run(async move |cache| cache.execute(task, &params).await)
            .map(Binary::from)
    }
}

/// What the calling PHP thread holds: the process ID, a number for the
/// thread (always 1 on a non-thread-safe PHP), the process its runtime
/// was built in (`null` before the first call), how many persistent
/// clients it keeps and how many times it connected. Meant for
/// diagnostics, and for checking that a PHP-FPM worker or a FrankenPHP
/// thread connects once, not per request.
#[php_function]
pub fn infinispan_process_info() -> PhpResult<ZBox<ZendHashTable>> {
    let info = process::info()?;
    let mut result = ZendHashTable::new();
    let mut fill = || -> ext_php_rs::error::Result<()> {
        result.insert("pid", i64::from(info.pid))?;
        result.insert("thread", info.thread as i64)?;
        result.insert("runtime_pid", info.runtime_pid.map(i64::from))?;
        result.insert("clients", info.clients as i64)?;
        result.insert("connects", info.connects as i64)?;
        result.insert("max_clients", process::MAX_CLIENTS as i64)?;
        Ok(())
    };
    fill().map_err(|err| invalid(format!("cannot build the result array: {err}")))?;
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(lifespan: Expiration, created: Option<SystemTime>) -> VersionedValue {
        VersionedValue {
            value: Vec::new(),
            version: 1,
            created,
            lifespan,
            last_used: None,
            max_idle: Expiration::Default,
        }
    }

    #[test]
    fn remaining_ttl_rounds_up_and_never_reaches_zero() {
        let created = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000);
        let ttl = |now: u64, millis: u64| {
            let now =
                SystemTime::UNIX_EPOCH + Duration::from_secs(now) + Duration::from_millis(millis);
            remaining_ttl(&entry(Expiration::Seconds(60), Some(created)), now)
        };
        assert_eq!(ttl(1_000, 0), 60);
        assert_eq!(ttl(1_010, 500), 50);
        assert_eq!(ttl(1_059, 999), 1);
        assert_eq!(
            ttl(1_200, 0),
            1,
            "an entry past its expiry keeps the minimum"
        );
    }

    #[test]
    fn entries_without_their_own_expiry_report_zero() {
        let now = SystemTime::now();
        assert_eq!(
            remaining_ttl(&entry(Expiration::Default, Some(now)), now),
            0
        );
        assert_eq!(
            remaining_ttl(&entry(Expiration::Immortal, Some(now)), now),
            0
        );
        assert_eq!(remaining_ttl(&entry(Expiration::Seconds(5), None), now), 0);
    }

    #[test]
    fn versions_round_trip_through_a_php_int() {
        for version in [0, 1, i64::MAX as u64, u64::MAX] {
            assert_eq!(version_from_php(version_to_php(version)), version);
        }
    }
}

#[php_module]
pub fn get_module(module: ModuleBuilder) -> ModuleBuilder {
    module
        .globals(&process::GLOBALS)
        .class::<InfinispanException>()
        .class::<ConnectionException>()
        .class::<TimeoutException>()
        .class::<AuthenticationException>()
        .class::<ServerException>()
        .class::<CounterOutOfBoundsException>()
        .class::<CounterNotFoundException>()
        .class::<Client>()
        .class::<Cache>()
        .class::<Admin>()
        .class::<Counters>()
        .class::<StrongCounter>()
        .class::<WeakCounter>()
        .class::<Multimap>()
        .class::<Transaction>()
        .class::<CacheIterator>()
        .class::<Listener>()
        .class::<ContinuousQueryListener>()
        .class::<CounterListener>()
        .class::<NearCache>()
        .class::<ProtoStream>()
        .function(wrap_function!(infinispan_process_info))
}
