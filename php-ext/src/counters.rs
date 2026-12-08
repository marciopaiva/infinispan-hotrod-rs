//! `Infinispan\Counters`, `Infinispan\StrongCounter` and
//! `Infinispan\WeakCounter`: Infinispan's clustered counters.
//!
//! A strong counter is linearizable and returns the new value of each
//! update; it can be bounded. A weak counter spreads updates over several
//! entries for throughput, returns nothing from an update, and its value
//! is eventually consistent.

use std::collections::HashMap;

use ext_php_rs::boxed::ZBox;
use ext_php_rs::prelude::*;
use ext_php_rs::types::ZendHashTable;
use hotrod_protocol::{CounterConfiguration, CounterType, Storage};

use crate::errors::invalid;
use crate::listeners::CounterListener;
use crate::process;
use crate::settings::Settings;
use crate::table;

/// Defining, listing and removing counters, from `Client::counters()`.
#[php_class]
#[php(name = "Infinispan\\Counters")]
pub struct Counters {
    pub(crate) settings: Settings,
}

fn storage(persistent: bool) -> Storage {
    if persistent {
        Storage::Persistent
    } else {
        Storage::Volatile
    }
}

/// The strong counter type for optional bounds, or `None` when the
/// bounds are reversed. Plain Rust, unit tested without a PHP engine.
fn strong_type(lower: Option<i64>, upper: Option<i64>) -> Option<CounterType> {
    match (lower, upper) {
        (None, None) => Some(CounterType::UnboundedStrong),
        (lower, upper) => {
            let (lower_bound, upper_bound) = (lower.unwrap_or(i64::MIN), upper.unwrap_or(i64::MAX));
            (lower_bound <= upper_bound).then_some(CounterType::BoundedStrong {
                lower_bound,
                upper_bound,
            })
        }
    }
}

fn describe(config: &CounterConfiguration) -> HashMap<&'static str, Option<i64>> {
    let (kind, lower, upper, concurrency) = match config.counter_type {
        CounterType::UnboundedStrong => (0, None, None, None),
        CounterType::BoundedStrong {
            lower_bound,
            upper_bound,
        } => (0, Some(lower_bound), Some(upper_bound), None),
        CounterType::Weak { concurrency_level } => {
            (1, None, None, Some(i64::from(concurrency_level)))
        }
    };
    HashMap::from([
        ("weak", Some(kind)),
        ("initial", Some(config.initial_value)),
        ("lower", lower),
        ("upper", upper),
        ("concurrency_level", concurrency),
        (
            "persistent",
            Some(i64::from(config.storage == Storage::Persistent)),
        ),
    ])
}

impl Counters {
    fn run<T>(
        &self,
        op: impl AsyncFnOnce(hotrod_protocol::HotRodClient) -> hotrod_protocol::Result<T>,
    ) -> PhpResult<T> {
        process::run(&self.settings, op)
    }

    fn define(&self, name: String, config: CounterConfiguration) -> PhpResult<bool> {
        self.run(async move |client| client.counters().define(&name, config).await)
    }
}

#[php_impl]
impl Counters {
    /// Defines a strong counter. Without bounds it is unbounded; with
    /// one or both, an update that would cross a bound throws
    /// `CounterOutOfBoundsException`. A persistent counter survives a
    /// cluster restart. Returns false if a counter of that name exists,
    /// whatever its configuration.
    #[php(defaults(initial = 0, persistent = false))]
    pub fn define_strong(
        &self,
        name: String,
        initial: i64,
        lower: Option<i64>,
        upper: Option<i64>,
        persistent: bool,
    ) -> PhpResult<bool> {
        let config = CounterConfiguration {
            counter_type: strong_type(lower, upper)
                .ok_or_else(|| invalid("`lower` must not be greater than `upper`"))?,
            initial_value: initial,
            storage: storage(persistent),
        };
        self.define(name, config)
    }

    /// Defines a weak counter, spread over `concurrency` entries.
    /// Returns false if a counter of that name exists.
    #[php(defaults(initial = 0, concurrency = 16, persistent = false))]
    pub fn define_weak(
        &self,
        name: String,
        initial: i64,
        concurrency: i64,
        persistent: bool,
    ) -> PhpResult<bool> {
        let concurrency_level = u32::try_from(concurrency)
            .ok()
            .filter(|level| *level > 0)
            .ok_or_else(|| invalid("`concurrency` must be a positive int"))?;
        let config = CounterConfiguration {
            counter_type: CounterType::Weak { concurrency_level },
            initial_value: initial,
            storage: storage(persistent),
        };
        self.define(name, config)
    }

    pub fn is_defined(&self, name: String) -> PhpResult<bool> {
        self.run(async move |client| client.counters().is_defined(&name).await)
    }

    /// The names of every defined counter.
    pub fn names(&self) -> PhpResult<Vec<String>> {
        self.run(async |client| client.counters().names().await)
    }

    /// A counter's configuration, or `null` when it is not defined:
    /// `weak` (bool), `initial`, `lower` and `upper` (bounded strong
    /// counters only), `concurrency_level` (weak counters only) and
    /// `persistent` (bool).
    pub fn configuration(&self, name: String) -> PhpResult<Option<ZBox<ZendHashTable>>> {
        let Some(config) =
            self.run(async move |client| client.counters().get_configuration(&name).await)?
        else {
            return Ok(None);
        };
        let described = describe(&config);
        table(|result| {
            for key in ["weak", "persistent"] {
                result.insert(key, described[key] == Some(1))?;
            }
            for key in ["initial", "lower", "upper", "concurrency_level"] {
                result.insert(key, described[key])?;
            }
            Ok(())
        })
        .map(Some)
    }

    /// Removes a counter's value from the cluster. Its definition stays,
    /// so the next use starts again from the initial value.
    pub fn remove(&self, name: String) -> PhpResult<()> {
        self.run(async move |client| client.counters().strong_counter(name).remove().await)
    }

    /// A handle for a strong counter. No request is sent until an
    /// operation is called; one on an undefined counter throws
    /// `CounterNotFoundException`.
    pub fn strong(&self, name: String) -> StrongCounter {
        StrongCounter {
            settings: self.settings.clone(),
            name,
        }
    }

    /// A handle for a weak counter.
    pub fn weak(&self, name: String) -> WeakCounter {
        WeakCounter {
            settings: self.settings.clone(),
            name,
        }
    }
}

/// A strong counter: every update is atomic across the cluster and
/// returns the resulting value.
#[php_class]
#[php(name = "Infinispan\\StrongCounter")]
pub struct StrongCounter {
    settings: Settings,
    name: String,
}

impl StrongCounter {
    fn run<T>(
        &self,
        op: impl AsyncFnOnce(hotrod_protocol::StrongCounter) -> hotrod_protocol::Result<T>,
    ) -> PhpResult<T> {
        let name = self.name.clone();
        process::run(&self.settings, async move |client| {
            op(client.counters().strong_counter(name)).await
        })
    }
}

#[php_impl]
impl StrongCounter {
    /// Listens for this counter's changes, on a connection of its own.
    /// Read them with `CounterListener::next`.
    pub fn listen(&self) -> PhpResult<CounterListener> {
        let feed = self.run(async |counter| counter.listen().await)?;
        Ok(CounterListener {
            opened_in: process::Owner::here(),
            feed: Some(feed),
        })
    }

    pub fn get_name(&self) -> String {
        self.name.clone()
    }

    pub fn value(&self) -> PhpResult<i64> {
        self.run(async |counter| counter.get_value().await)
    }

    /// Adds `delta`, which may be negative, and returns the new value.
    pub fn add_and_get(&self, delta: i64) -> PhpResult<i64> {
        self.run(async move |counter| counter.add_and_get(delta).await)
    }

    pub fn increment_and_get(&self) -> PhpResult<i64> {
        self.run(async |counter| counter.increment_and_get().await)
    }

    pub fn decrement_and_get(&self) -> PhpResult<i64> {
        self.run(async |counter| counter.decrement_and_get().await)
    }

    /// Sets `update` if the value is `expect`. Returns whether it did.
    pub fn compare_and_set(&self, expect: i64, update: i64) -> PhpResult<bool> {
        self.run(async move |counter| counter.compare_and_set(expect, update).await)
    }

    /// Sets `update` if the value is `expect`. Returns the value before
    /// the call, which equals `expect` when it set.
    pub fn compare_and_swap(&self, expect: i64, update: i64) -> PhpResult<i64> {
        self.run(async move |counter| counter.compare_and_swap(expect, update).await)
    }

    /// Sets `value` and returns the previous value.
    pub fn get_and_set(&self, value: i64) -> PhpResult<i64> {
        self.run(async move |counter| counter.get_and_set(value).await)
    }

    /// Sets the counter back to its initial value.
    pub fn reset(&self) -> PhpResult<()> {
        self.run(async |counter| counter.reset().await)
    }

    pub fn remove(&self) -> PhpResult<()> {
        self.run(async |counter| counter.remove().await)
    }
}

/// A weak counter: updates are cheap and return nothing, and the value
/// read is eventually consistent.
#[php_class]
#[php(name = "Infinispan\\WeakCounter")]
pub struct WeakCounter {
    settings: Settings,
    name: String,
}

impl WeakCounter {
    fn run<T>(
        &self,
        op: impl AsyncFnOnce(hotrod_protocol::WeakCounter) -> hotrod_protocol::Result<T>,
    ) -> PhpResult<T> {
        let name = self.name.clone();
        process::run(&self.settings, async move |client| {
            op(client.counters().weak_counter(name)).await
        })
    }
}

#[php_impl]
impl WeakCounter {
    /// Listens for this counter's changes, on a connection of its own.
    /// Read them with `CounterListener::next`.
    pub fn listen(&self) -> PhpResult<CounterListener> {
        let feed = self.run(async |counter| counter.listen().await)?;
        Ok(CounterListener {
            opened_in: process::Owner::here(),
            feed: Some(feed),
        })
    }

    pub fn get_name(&self) -> String {
        self.name.clone()
    }

    pub fn value(&self) -> PhpResult<i64> {
        self.run(async |counter| counter.get_value().await)
    }

    /// Adds `delta`, which may be negative.
    pub fn add(&self, delta: i64) -> PhpResult<()> {
        self.run(async move |counter| counter.add(delta).await)
    }

    pub fn increment(&self) -> PhpResult<()> {
        self.run(async |counter| counter.increment().await)
    }

    pub fn decrement(&self) -> PhpResult<()> {
        self.run(async |counter| counter.decrement().await)
    }

    pub fn reset(&self) -> PhpResult<()> {
        self.run(async |counter| counter.reset().await)
    }

    pub fn remove(&self) -> PhpResult<()> {
        self.run(async |counter| counter.remove().await)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounds_pick_the_strong_counter_type() {
        assert_eq!(strong_type(None, None), Some(CounterType::UnboundedStrong));
        assert_eq!(
            strong_type(Some(0), None),
            Some(CounterType::BoundedStrong {
                lower_bound: 0,
                upper_bound: i64::MAX
            })
        );
        assert_eq!(
            strong_type(None, Some(10)),
            Some(CounterType::BoundedStrong {
                lower_bound: i64::MIN,
                upper_bound: 10
            })
        );
        assert!(strong_type(Some(5), Some(1)).is_none());
    }

    #[test]
    fn a_configuration_is_described_for_php() {
        let weak = describe(&CounterConfiguration {
            counter_type: CounterType::Weak {
                concurrency_level: 8,
            },
            initial_value: 3,
            storage: Storage::Persistent,
        });
        assert_eq!(weak["weak"], Some(1));
        assert_eq!(weak["concurrency_level"], Some(8));
        assert_eq!(weak["lower"], None);
        assert_eq!(weak["persistent"], Some(1));
        assert_eq!(weak["initial"], Some(3));
    }
}
