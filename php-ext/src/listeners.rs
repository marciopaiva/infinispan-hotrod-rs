//! `Infinispan\Listener` and `Infinispan\CounterListener`: events the
//! server pushes, read with a blocking poll (ADR 0033, decision 1).

use std::time::Duration;

use ext_php_rs::binary::Binary;
use ext_php_rs::boxed::ZBox;
use ext_php_rs::prelude::*;
use ext_php_rs::types::ZendHashTable;
use hotrod_protocol::{
    CacheEvent, CacheEventInterests, CacheListener, CounterEvent, CounterListener as Feed,
    CounterState,
};

use crate::errors::{invalid, ConnectionException};
use crate::process;
use crate::table;

/// What one wait for an event ended with.
enum Step<E> {
    Event(E),
    Timeout,
    Closed,
}

/// `timeout` in seconds as a `Duration`; 0 only checks for an event that
/// already arrived.
fn wait(timeout: f64) -> PhpResult<Duration> {
    Duration::try_from_secs_f64(timeout)
        .map_err(|_| invalid("`timeout` must be 0 or a positive number of seconds"))
}

fn closed(message: &str) -> PhpException {
    PhpException::from_class::<ConnectionException>(message.to_owned())
}

/// Which cache events a listener asks for, from their PHP names.
pub(crate) fn interests(events: Option<Vec<String>>) -> Result<CacheEventInterests, String> {
    let Some(events) = events else {
        return Ok(CacheEventInterests::all());
    };
    if events.is_empty() {
        return Err("`events` must name at least one event".to_owned());
    }
    let mut wanted = CacheEventInterests {
        created: false,
        modified: false,
        removed: false,
        expired: false,
    };
    for event in &events {
        match event.as_str() {
            "created" => wanted.created = true,
            "modified" => wanted.modified = true,
            "removed" => wanted.removed = true,
            "expired" => wanted.expired = true,
            other => {
                return Err(format!(
                    "`{other}` is not one of created, modified, removed or expired"
                ))
            }
        }
    }
    Ok(wanted)
}

/// From `Cache::listen()`. Holds a connection of its own until `close`
/// or until the object is freed.
#[php_class]
#[php(name = "Infinispan\\Listener")]
pub struct Listener {
    pub(crate) opened_in: process::Owner,
    pub(crate) feed: Option<CacheListener>,
}

impl Drop for Listener {
    fn drop(&mut self) {
        if let Some(feed) = self.feed.take() {
            process::release(self.opened_in, feed);
        }
    }
}

fn cache_event(event: CacheEvent) -> PhpResult<ZBox<ZendHashTable>> {
    let (kind, key, version, retried) = match event {
        CacheEvent::Created {
            key,
            version,
            is_retried,
        } => ("created", key, Some(version), is_retried),
        CacheEvent::Modified {
            key,
            version,
            is_retried,
        } => ("modified", key, Some(version), is_retried),
        CacheEvent::Removed { key, is_retried } => ("removed", key, None, is_retried),
        CacheEvent::Expired { key, is_retried } => ("expired", key, None, is_retried),
        CacheEvent::Custom { data, is_retried } => ("custom", data, None, is_retried),
        // CacheEvent is non-exhaustive; a kind this version does not know
        // is reported without a key rather than dropped.
        _ => ("unknown", Vec::new(), None, false),
    };
    table(|row| {
        row.insert("type", kind)?;
        row.insert("key", Binary::from(key))?;
        row.insert("version", version.map(crate::version_to_php))?;
        row.insert("retried", retried)?;
        Ok(())
    })
}

#[php_impl]
impl Listener {
    /// Waits up to `timeout` seconds for the next event and returns it as
    /// `type`, `key`, `version` (null for `removed` and `expired`) and
    /// `retried`, or null when none came. Throws `ConnectionException`
    /// once the listener has ended; listen again then.
    #[php(defaults(timeout = 1.0))]
    pub fn next(&mut self, timeout: f64) -> PhpResult<Option<ZBox<ZendHashTable>>> {
        let wait = wait(timeout)?;
        let feed = self
            .feed
            .as_mut()
            .ok_or_else(|| closed("the listener is closed"))?;
        let step = process::block_on(self.opened_in, async move {
            // `next_timeout`, not a timeout around `next`: cancelling `next`
            // after a frame's first byte would poison the listener and
            // lose that event.
            match feed.next_timeout(wait).await {
                None => Ok(Step::Closed),
                Some(Ok(None)) => Ok(Step::Timeout),
                Some(Ok(Some(event))) => Ok(Step::Event(event)),
                Some(Err(err)) => Err(err),
            }
        });
        match step {
            Ok(Step::Event(event)) => cache_event(event).map(Some),
            Ok(Step::Timeout) => Ok(None),
            Ok(Step::Closed) => {
                self.feed = None;
                Err(closed("the server closed the listener's connection"))
            }
            Err(err) => {
                // In another process the feed is the parent's: keep it, and
                // let `Drop` leak it, rather than unregister its socket.
                if self.opened_in.is_here() {
                    self.feed = None;
                }
                Err(err)
            }
        }
    }

    /// Unregisters the listener on the server and closes its connection.
    pub fn close(&mut self) -> PhpResult<()> {
        match self.feed.take() {
            Some(feed) => process::block_on(self.opened_in, feed.close()),
            None => Ok(()),
        }
    }
}

/// From `StrongCounter::listen()` or `WeakCounter::listen()`.
#[php_class]
#[php(name = "Infinispan\\CounterListener")]
pub struct CounterListener {
    pub(crate) opened_in: process::Owner,
    pub(crate) feed: Option<Feed>,
}

impl Drop for CounterListener {
    fn drop(&mut self) {
        if let Some(feed) = self.feed.take() {
            process::release(self.opened_in, feed);
        }
    }
}

fn state(state: CounterState) -> &'static str {
    match state {
        CounterState::Valid => "valid",
        CounterState::LowerBoundReached => "lower_bound_reached",
        CounterState::UpperBoundReached => "upper_bound_reached",
    }
}

fn counter_event(event: CounterEvent) -> PhpResult<ZBox<ZendHashTable>> {
    table(|row| {
        row.insert("old_value", event.old_value)?;
        row.insert("new_value", event.new_value)?;
        row.insert("old_state", state(event.old_state))?;
        row.insert("new_state", state(event.new_state))?;
        Ok(())
    })
}

#[php_impl]
impl CounterListener {
    /// Waits up to `timeout` seconds for the counter's next change and
    /// returns `old_value`, `new_value`, `old_state` and `new_state`, or
    /// null when none came. Throws `ConnectionException` once the
    /// listener has ended.
    #[php(defaults(timeout = 1.0))]
    pub fn next(&mut self, timeout: f64) -> PhpResult<Option<ZBox<ZendHashTable>>> {
        let wait = wait(timeout)?;
        let feed = self
            .feed
            .as_mut()
            .ok_or_else(|| closed("the listener is closed"))?;
        let step = process::block_on(self.opened_in, async move {
            // `next_timeout`, not a timeout around `next`: cancelling `next`
            // after a frame's first byte would poison the listener and
            // lose that event.
            match feed.next_timeout(wait).await {
                None => Ok(Step::Closed),
                Some(Ok(None)) => Ok(Step::Timeout),
                Some(Ok(Some(event))) => Ok(Step::Event(event)),
                Some(Err(err)) => Err(err),
            }
        });
        match step {
            Ok(Step::Event(event)) => counter_event(event).map(Some),
            Ok(Step::Timeout) => Ok(None),
            Ok(Step::Closed) => {
                self.feed = None;
                Err(closed("the server closed the listener's connection"))
            }
            Err(err) => {
                // In another process the feed is the parent's: keep it, and
                // let `Drop` leak it, rather than unregister its socket.
                if self.opened_in.is_here() {
                    self.feed = None;
                }
                Err(err)
            }
        }
    }

    /// Unregisters the listener on the server and closes its connection.
    pub fn close(&mut self) -> PhpResult<()> {
        match self.feed.take() {
            Some(feed) => process::block_on(self.opened_in, feed.close()),
            None => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::interests;

    #[test]
    fn wait_accepts_zero_and_rejects_negative_and_huge_timeouts() {
        assert!(std::time::Duration::try_from_secs_f64(0.0).is_ok());
        assert!(std::time::Duration::try_from_secs_f64(-1.0).is_err());
        assert!(std::time::Duration::try_from_secs_f64(1e20).is_err());
        assert!(std::time::Duration::try_from_secs_f64(f64::NAN).is_err());
    }

    #[test]
    fn interests_default_to_every_event() {
        let all = interests(None).unwrap();
        assert!(all.created && all.modified && all.removed && all.expired);
    }

    #[test]
    fn interests_pick_the_named_events() {
        let some = interests(Some(vec!["removed".into(), "expired".into()])).unwrap();
        assert!(!some.created && !some.modified && some.removed && some.expired);
    }

    #[test]
    fn interests_reject_unknown_and_empty_lists() {
        assert!(interests(Some(vec!["changed".into()])).is_err());
        assert!(interests(Some(Vec::new())).is_err());
    }
}
