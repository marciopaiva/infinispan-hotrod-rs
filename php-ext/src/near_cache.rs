//! `Infinispan\NearCache`: a cache's values kept in this process's
//! memory, invalidated by a listener (ADR 0033, decision 2).

use ext_php_rs::binary::Binary;
use ext_php_rs::boxed::ZBox;
use ext_php_rs::prelude::*;
use ext_php_rs::types::ZendHashTable;
use hotrod_protocol::{Expiration, NearCachedCache};

use crate::process;
use crate::settings::Settings;
use crate::{lifespan, table};

/// From `Client::nearCache()`. Every handle with the same options, name
/// and size shares one store per process, which outlives the request.
#[php_class]
#[php(name = "Infinispan\\NearCache")]
pub struct NearCache {
    pub(crate) settings: Settings,
    pub(crate) name: String,
    pub(crate) max_entries: usize,
}

impl NearCache {
    fn run<T>(
        &self,
        op: impl AsyncFnOnce(NearCachedCache) -> hotrod_protocol::Result<T>,
    ) -> PhpResult<T> {
        process::run_near(&self.settings, &self.name, self.max_entries, op)
    }
}

#[php_impl]
impl NearCache {
    /// The cache's name, as given to `Client::nearCache`, so code that
    /// receives a handle can tell which cache it reads.
    pub fn get_name(&self) -> String {
        self.name.clone()
    }

    /// The value under `key`, from memory when this process has it and
    /// no invalidation for it has arrived, otherwise from the server.
    pub fn get(&self, key: Binary<u8>) -> PhpResult<Option<Binary<u8>>> {
        let key: Vec<u8> = key.into();
        self.run(async move |near| near.get(&key).await)
            .map(|value| value.map(Binary::from))
    }

    /// Stores `value` on the server and drops this process's copy.
    #[php(defaults(ttl = 0))]
    pub fn put(&self, key: Binary<u8>, value: Binary<u8>, ttl: i64) -> PhpResult<()> {
        let (key, value): (Vec<u8>, Vec<u8>) = (key.into(), value.into());
        let lifespan = lifespan(ttl)?;
        self.run(async move |near| near.put(&key, &value, lifespan, Expiration::Default).await)
    }

    /// Removes `key` on the server and from this process's memory.
    pub fn remove(&self, key: Binary<u8>) -> PhpResult<bool> {
        let key: Vec<u8> = key.into();
        self.run(async move |near| near.remove(&key).await)
    }

    /// Clears the cache on the server and this process's memory. Other
    /// processes' near caches do not see a clear: the server sends no
    /// event for it.
    pub fn clear(&self) -> PhpResult<()> {
        self.run(async |near| near.clear().await)
    }

    /// `hits` (reads served from memory), `misses` and `invalidations`,
    /// for this process.
    pub fn statistics(&self) -> PhpResult<ZBox<ZendHashTable>> {
        let stats = self.run(async |near| Ok(near.near_cache_statistics()))?;
        table(|row| {
            row.insert("hits", crate::count(stats.hits))?;
            row.insert("misses", crate::count(stats.misses))?;
            row.insert("invalidations", crate::count(stats.invalidations))?;
            Ok(())
        })
    }
}
