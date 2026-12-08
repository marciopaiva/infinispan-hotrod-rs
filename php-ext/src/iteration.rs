//! `Infinispan\CacheIterator`: every entry of a cache, fetched from the
//! server one batch at a time, for `foreach`.

use ext_php_rs::binary::Binary;
use ext_php_rs::prelude::*;
use ext_php_rs::zend::ce;
use hotrod_protocol::{CacheIterator as Cursor, IterationOptions};

use crate::process;
use crate::settings::Settings;

/// From `Cache::iterate()`. Each `foreach` starts a new pass over the
/// cache; keys and values are strings. Entries written while it runs
/// may or may not be seen.
#[php_class]
#[php(name = "Infinispan\\CacheIterator")]
#[php(implements(ce = ce::iterator, stub = "\\Iterator"))]
pub struct CacheIterator {
    pub(crate) settings: Settings,
    pub(crate) cache: String,
    pub(crate) batch: u32,
    pub(crate) opened_in: process::Owner,
    pub(crate) cursor: Option<Cursor>,
    pub(crate) current: Option<(Vec<u8>, Vec<u8>)>,
}

impl Drop for CacheIterator {
    fn drop(&mut self) {
        if let Some(cursor) = self.cursor.take() {
            process::release(self.opened_in, cursor);
        }
    }
}

impl CacheIterator {
    fn advance(&mut self) -> PhpResult<()> {
        self.current = None;
        let Some(cursor) = self.cursor.as_mut() else {
            return Ok(());
        };
        match process::block_on(self.opened_in, cursor.next_entry())? {
            Some(entry) => self.current = Some((entry.key, entry.value)),
            None => self.cursor = None,
        }
        Ok(())
    }
}

#[php_impl]
impl CacheIterator {
    /// Starts a new pass from the first entry.
    pub fn rewind(&mut self) -> PhpResult<()> {
        if let Some(cursor) = self.cursor.take() {
            process::release(self.opened_in, cursor);
        }
        let (cache, batch) = (self.cache.clone(), self.batch);
        let cursor = process::run(&self.settings, async move |client| {
            client
                .cache(cache)
                .iter_with(IterationOptions {
                    batch_size: batch,
                    ..IterationOptions::default()
                })
                .await
        })?;
        self.opened_in = process::Owner::here();
        self.cursor = Some(cursor);
        self.advance()
    }

    pub fn valid(&self) -> bool {
        self.current.is_some()
    }

    pub fn current(&self) -> Option<Binary<u8>> {
        self.current
            .as_ref()
            .map(|(_, value)| Binary::from(value.clone()))
    }

    pub fn key(&self) -> Option<Binary<u8>> {
        self.current
            .as_ref()
            .map(|(key, _)| Binary::from(key.clone()))
    }

    pub fn next(&mut self) -> PhpResult<()> {
        self.advance()
    }
}
