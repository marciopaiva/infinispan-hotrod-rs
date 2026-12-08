//! `Cache::transaction()`: a one-phase, `NON_XA` transaction on one
//! transactional cache (ADR 0018), scoped to a PHP callable. Writes are
//! recorded locally and sent together when the callable returns, so
//! nothing reaches the server if it throws.

use ext_php_rs::binary::Binary;
use ext_php_rs::convert::IntoZval;
use ext_php_rs::prelude::*;
use ext_php_rs::types::{ZendCallable, Zval};
use hotrod_protocol::{Error, Expiration, RemoteCache};
use std::sync::{Arc, Mutex, MutexGuard};

use crate::errors::invalid;
use crate::process;

/// What the callable given to `Cache::transaction` receives. It is only
/// usable while that callable runs.
#[php_class]
#[php(name = "Infinispan\\Transaction")]
pub struct Transaction {
    opened_in: process::Owner,
    /// Shared with `run`, which takes it back when the callable returns,
    /// so a `$tx` kept past the callable finds it gone.
    inner: Arc<Mutex<Option<hotrod_protocol::Transaction>>>,
}

type Slot = Arc<Mutex<Option<hotrod_protocol::Transaction>>>;

fn lock(slot: &Slot) -> MutexGuard<'_, Option<hotrod_protocol::Transaction>> {
    slot.lock().unwrap_or_else(|p| p.into_inner())
}

fn over() -> PhpException {
    invalid("the transaction is over: use it only inside its callable")
}

#[php_impl]
impl Transaction {
    /// The value of `key` as this transaction sees it: its own write if
    /// it made one, otherwise the server's value, which the commit then
    /// checks has not changed.
    pub fn get(&self, key: Binary<u8>) -> PhpResult<Option<Binary<u8>>> {
        let key: Vec<u8> = key.into();
        let mut slot = lock(&self.inner);
        let tx = slot.as_mut().ok_or_else(over)?;
        process::block_on(self.opened_in, tx.get(&key)).map(|value| value.map(Binary::from))
    }

    /// Records a write of `value` under `key`, for `ttl` seconds or the
    /// cache's default when 0.
    #[php(defaults(ttl = 0))]
    pub fn put(&self, key: Binary<u8>, value: Binary<u8>, ttl: i64) -> PhpResult<()> {
        let (key, value): (Vec<u8>, Vec<u8>) = (key.into(), value.into());
        let lifespan = crate::lifespan(ttl)?;
        lock(&self.inner).as_mut().ok_or_else(over)?.put(
            &key,
            &value,
            lifespan,
            Expiration::Default,
        );
        Ok(())
    }

    /// Records the removal of `key`.
    pub fn remove(&self, key: Binary<u8>) -> PhpResult<()> {
        let key: Vec<u8> = key.into();
        lock(&self.inner).as_mut().ok_or_else(over)?.remove(&key);
        Ok(())
    }
}

/// Runs `body` with a new transaction and commits it when `body`
/// returns. Returns false when the server rolled it back because a value
/// it read changed meanwhile; none of the writes happened then. When
/// `body` throws, nothing is sent and the exception propagates.
pub(crate) fn run(cache: RemoteCache, body: ZendCallable) -> PhpResult<bool> {
    let slot: Slot = Arc::new(Mutex::new(Some(cache.begin_transaction())));
    let handle: Zval = Transaction {
        opened_in: process::Owner::here(),
        inner: Arc::clone(&slot),
    }
    .into_zval(false)
    .map_err(|err| invalid(format!("cannot start the transaction: {err}")))?;
    let called = body.try_call(vec![&handle]);
    let tx = lock(&slot).take();
    match called {
        // The exception is still pending in PHP and propagates once this
        // method returns; the writes are simply dropped.
        Err(_) => Ok(false),
        Ok(_) => {
            let tx = tx.ok_or_else(over)?;
            process::block_on(process::Owner::here(), async move {
                match tx.commit().await {
                    Ok(()) => Ok(true),
                    Err(Error::TransactionRolledBack) => Ok(false),
                    Err(other) => Err(other),
                }
            })
        }
    }
}
