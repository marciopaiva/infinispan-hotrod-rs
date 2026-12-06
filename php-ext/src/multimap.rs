//! `Infinispan\Multimap`: a cache where each key holds a collection of
//! values (ADR 0016).

use ext_php_rs::binary::Binary;
use ext_php_rs::boxed::ZBox;
use ext_php_rs::prelude::*;
use ext_php_rs::types::ZendHashTable;
use hotrod_protocol::{Expiration, MultimapCache};

use crate::process;
use crate::settings::Settings;
use crate::{lifespan, own_seconds, table, unix_seconds, version_to_php};

/// From `Client::multimap()`.
#[php_class]
#[php(name = "Infinispan\\Multimap")]
pub struct Multimap {
    pub(crate) settings: Settings,
    pub(crate) name: String,
    pub(crate) duplicates: bool,
}

impl Multimap {
    fn run<T>(
        &self,
        op: impl AsyncFnOnce(MultimapCache) -> hotrod_protocol::Result<T>,
    ) -> PhpResult<T> {
        let (name, duplicates) = (self.name.clone(), self.duplicates);
        process::run(&self.settings, async move |client| {
            op(client.multimap_cache(name, duplicates)).await
        })
    }
}

fn values(values: Vec<Vec<u8>>) -> Vec<Binary<u8>> {
    values.into_iter().map(Binary::from).collect()
}

#[php_impl]
impl Multimap {
    pub fn get_name(&self) -> String {
        self.name.clone()
    }

    /// Whether the same value can be stored more than once under a key,
    /// as given to `Client::multimap`.
    pub fn supports_duplicates(&self) -> bool {
        self.duplicates
    }

    /// The values under `key`, an empty list when there are none.
    pub fn get(&self, key: Binary<u8>) -> PhpResult<Vec<Binary<u8>>> {
        let key: Vec<u8> = key.into();
        self.run(async move |multimap| multimap.get(&key).await)
            .map(values)
    }

    /// The values under `key` with the entry's metadata, as
    /// `Cache::getWithMetadata` reports it but with `values` in place of
    /// `value`, or `null`.
    pub fn get_with_metadata(&self, key: Binary<u8>) -> PhpResult<Option<ZBox<ZendHashTable>>> {
        let key: Vec<u8> = key.into();
        let Some(entry) = self.run(async move |multimap| multimap.get_with_metadata(&key).await)?
        else {
            return Ok(None);
        };
        table(|result| {
            result.insert("values", values(entry.values))?;
            result.insert("version", version_to_php(entry.version))?;
            result.insert("created", entry.created.map(unix_seconds))?;
            result.insert("last_used", entry.last_used.map(unix_seconds))?;
            result.insert("lifespan", own_seconds(entry.lifespan))?;
            result.insert("max_idle", own_seconds(entry.max_idle))?;
            Ok(())
        })
        .map(Some)
    }

    /// Adds `value` to the values under `key`. The TTL applies to the
    /// key's whole collection.
    #[php(defaults(ttl = 0))]
    pub fn put(&self, key: Binary<u8>, value: Binary<u8>, ttl: i64) -> PhpResult<()> {
        let (key, value): (Vec<u8>, Vec<u8>) = (key.into(), value.into());
        let lifespan = lifespan(ttl)?;
        self.run(async move |multimap| {
            multimap
                .put(&key, &value, lifespan, Expiration::Default)
                .await
        })
    }

    /// Removes `key` and all its values. Returns whether it had any.
    pub fn remove(&self, key: Binary<u8>) -> PhpResult<bool> {
        let key: Vec<u8> = key.into();
        self.run(async move |multimap| multimap.remove_key(&key).await)
    }

    /// Removes one value from under `key`. Returns whether it was there.
    pub fn remove_value(&self, key: Binary<u8>, value: Binary<u8>) -> PhpResult<bool> {
        let (key, value): (Vec<u8>, Vec<u8>) = (key.into(), value.into());
        self.run(async move |multimap| multimap.remove_entry(&key, &value).await)
    }

    pub fn contains_key(&self, key: Binary<u8>) -> PhpResult<bool> {
        let key: Vec<u8> = key.into();
        self.run(async move |multimap| multimap.contains_key(&key).await)
    }

    /// Whether any key holds `value`.
    pub fn contains_value(&self, value: Binary<u8>) -> PhpResult<bool> {
        let value: Vec<u8> = value.into();
        self.run(async move |multimap| multimap.contains_value(&value).await)
    }

    /// Whether `key` holds `value`.
    pub fn contains_entry(&self, key: Binary<u8>, value: Binary<u8>) -> PhpResult<bool> {
        let (key, value): (Vec<u8>, Vec<u8>) = (key.into(), value.into());
        self.run(async move |multimap| multimap.contains_entry(&key, &value).await)
    }

    /// How many values the multimap holds, over every key.
    pub fn size(&self) -> PhpResult<i64> {
        self.run(async |multimap| multimap.size().await)
            .map(|size| i64::try_from(size).unwrap_or(i64::MAX))
    }
}
