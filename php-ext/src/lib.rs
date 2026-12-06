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
mod process;
mod settings;

use ext_php_rs::binary::Binary;
use ext_php_rs::boxed::ZBox;
use ext_php_rs::prelude::*;
use ext_php_rs::types::{ArrayKey, ZendHashTable};
use std::time::{Duration, SystemTime};

use hotrod_protocol::{Expiration, VersionedResult, VersionedValue};

use crate::admin::Admin;
use crate::counters::{Counters, StrongCounter, WeakCounter};
use crate::errors::{
    invalid, AuthenticationException, ConnectionException, CounterNotFoundException,
    CounterOutOfBoundsException, InfinispanException, ServerException, TimeoutException,
};
use crate::settings::Settings;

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
    /// - `sasl_mechanism`: `SCRAM-SHA-512` (default), `DIGEST-SHA-256` or
    ///   `PLAIN`. Use `PLAIN` only with TLS.
    /// - `tls`: `true`, or an array with `server_name`, `ca_file`, and
    ///   `cert_file` with `key_file` for a client certificate. Without
    ///   `ca_file` the system trust store is used.
    /// - `timeout`: seconds, default 5, for connecting and each operation.
    /// - `max_retries`: how often a failed operation is retried on
    ///   another node.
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
    /// requested key to its value, or to `null` when it has none. The
    /// keys must be valid UTF-8, since they become PHP array keys.
    pub fn get_multiple(&self, keys: &ZendHashTable) -> PhpResult<ZBox<ZendHashTable>> {
        let keys = crate::keys(keys)?;
        let names: Vec<String> = keys
            .iter()
            .map(|key| {
                String::from_utf8(key.clone())
                    .map_err(|_| invalid("`getMultiple` keys must be valid UTF-8"))
            })
            .collect::<PhpResult<_>>()?;
        let request = keys.clone();
        let mut found = self.run(async move |cache| cache.get_all(&request).await)?;

        let mut result = ZendHashTable::with_capacity(u32::try_from(keys.len()).unwrap_or(0));
        for (key, name) in keys.iter().zip(names) {
            let inserted = match found.remove(key) {
                Some(value) => result.insert(ArrayKey::from(name), Binary::from(value)),
                None => result.insert(ArrayKey::from(name), ()),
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
                Ok((key.to_string().into_bytes(), value))
            })
            .collect::<PhpResult<_>>()?;
        self.run(async move |cache| cache.put_all(entries, lifespan, Expiration::Default).await)
    }

    /// Removes every entry of the cache, for every client.
    pub fn clear(&self) -> PhpResult<()> {
        self.run(async move |cache| cache.clear().await)
    }
}

/// What this process holds: its process ID, the process its runtime was
/// built in (`null` before the first call), how many persistent clients
/// it keeps and how many times it connected. Meant for diagnostics, and
/// for checking that a PHP-FPM worker connects once, not per request.
#[php_function]
pub fn infinispan_process_info() -> PhpResult<ZBox<ZendHashTable>> {
    let info = process::info();
    let mut result = ZendHashTable::new();
    let mut fill = || -> ext_php_rs::error::Result<()> {
        result.insert("pid", i64::from(info.pid))?;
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
        .function(wrap_function!(infinispan_process_info))
}
