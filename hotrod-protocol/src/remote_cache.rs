//! `RemoteCache`: a handle to one named cache on a `HotRodClient`.
//!
//! See `client.rs`'s module docs and
//! `docs/adr/0005-connection-pooling-and-client-cache-split.md` for the
//! split this replaces `HotRodCluster` with. Every method here takes
//! `&self`: a `RemoteCache` is cheap to clone (it just clones the
//! `HotRodClient` handle it holds) and safe to share across tasks, since
//! all the state that matters (pools, topology, auth) lives behind
//! `HotRodClient`'s own locking, not behind a borrow this type would have
//! to serialize.

use crate::flags::Flags;
use std::collections::{HashMap, HashSet, VecDeque};
use std::io;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use crate::client::HotRodClient;
use crate::connection::{HotRodConnection, StreamStart, VersionedResult, VersionedValue};
use crate::counter::CounterConfiguration;
use crate::error::{Error, Result};
use crate::health::NodeHealth;
use crate::listener::ServerFactory;
use crate::marshall::Marshaller;
use crate::near_cache::{NearCacheOptions, NearCachedCache};
use crate::pool::PooledGuard;
use crate::query::QueryResult;
use crate::stats::ClientStatistics;
use crate::status::Status;
use crate::topology::TopologyServer;
use crate::transaction::{Modification, Xid};
use crate::typed_cache::TypedCache;
use crate::wire::Expiration;

// Domain submodules (`docs/adr/0026-split-connection-and-remote-cache-
// by-domain.md`): each adds its own `impl RemoteCache` block. Free to
// call `self.call`/`self.call_seed` and reach `Operation`/
// `OperationResult`, all private to this root module, since Rust's
// privacy rule makes a private item visible to every descendant of
// its defining module, with no visibility change needed anywhere.
mod bulk;
mod core_ops;
mod counters;
mod iteration;
mod listeners;
mod multimap;
mod query;
mod streaming;
mod tasks;
mod transactions;

/// One of `HotRodConnection`'s cache operations, with its arguments owned
/// so it can be replayed against a second connection on retry. `call`
/// dispatches on this instead of taking a generic closure: a closure
/// capturing owned data cannot satisfy the higher-ranked `for<'c> FnMut(&'c
/// mut HotRodConnection) -> _` bound that returning a future borrowed from
/// `&'c mut HotRodConnection` would need, since a closure body has a single
/// fixed lifetime, not one universally quantified per call.
pub(crate) enum Operation {
    Get(Vec<u8>),
    Put(Vec<u8>, Vec<u8>, Expiration, Expiration),
    PutIfAbsent(Vec<u8>, Vec<u8>, Expiration, Expiration),
    Replace(Vec<u8>, Vec<u8>, Expiration, Expiration),
    Remove(Vec<u8>),
    GetAndPut(Vec<u8>, Vec<u8>, Expiration, Expiration),
    GetAndReplace(Vec<u8>, Vec<u8>, Expiration, Expiration),
    GetAndRemove(Vec<u8>),
    GetWithVersion(Vec<u8>),
    ReplaceIfUnmodified(Vec<u8>, Vec<u8>, u64, Expiration, Expiration),
    RemoveIfUnmodified(Vec<u8>, u64),
    ContainsKey(Vec<u8>),
    Ping,
    Size,
    Clear,
    Stats,
    GetAll(Vec<Vec<u8>>),
    PutAll(Vec<(Vec<u8>, Vec<u8>)>, Expiration, Expiration),
    Query(Vec<u8>),
    Exec(String, Vec<(String, Vec<u8>)>),
    ExecCache(String, Vec<(String, Vec<u8>)>),
    CounterDefine(String, CounterConfiguration),
    CounterIsDefined(String),
    CounterGetConfiguration(String),
    CounterNames,
    CounterGet(String),
    CounterAddAndGet(String, i64),
    CounterCompareAndSwap(String, i64, i64),
    CounterGetAndSet(String, i64),
    CounterReset(String),
    CounterRemove(String),
    MultimapGet(Vec<u8>, bool),
    MultimapGetWithMetadata(Vec<u8>, bool),
    MultimapPut(Vec<u8>, Vec<u8>, Expiration, Expiration, bool),
    MultimapRemoveKey(Vec<u8>, bool),
    MultimapRemoveEntry(Vec<u8>, Vec<u8>, bool),
    MultimapSize(bool),
    MultimapContainsEntry(Vec<u8>, Vec<u8>, bool),
    MultimapContainsKey(Vec<u8>, bool),
    MultimapContainsValue(Vec<u8>, bool),
    PrepareTransaction(Xid, Vec<Modification>),
}

impl Operation {
    /// This operation's name for the tracing span `run_and_record`
    /// opens around every dispatch (`docs/adr/0010-client-statistics-and-tracing.md`,
    /// part 2): every variant gets one, unlike `record_stats`'s
    /// classification, which deliberately leaves some out to match
    /// the Java client's narrower instrumented set.
    fn label(&self) -> &'static str {
        match self {
            Operation::Get(_) => "get",
            Operation::Put(..) => "put",
            Operation::PutIfAbsent(..) => "put_if_absent",
            Operation::Replace(..) => "replace",
            Operation::Remove(_) => "remove",
            Operation::GetAndPut(..) => "get_and_put",
            Operation::GetAndReplace(..) => "get_and_replace",
            Operation::GetAndRemove(_) => "get_and_remove",
            Operation::GetWithVersion(_) => "get_with_version",
            Operation::ReplaceIfUnmodified(..) => "replace_if_unmodified",
            Operation::RemoveIfUnmodified(..) => "remove_if_unmodified",
            Operation::ContainsKey(_) => "contains_key",
            Operation::Ping => "ping",
            Operation::Size => "size",
            Operation::Clear => "clear",
            Operation::Stats => "stats",
            Operation::GetAll(_) => "get_all",
            Operation::PutAll(..) => "put_all",
            Operation::Query(_) => "query",
            Operation::Exec(..) => "exec",
            Operation::ExecCache(..) => "execute",
            Operation::CounterDefine(..) => "counter_define",
            Operation::CounterIsDefined(_) => "counter_is_defined",
            Operation::CounterGetConfiguration(_) => "counter_get_configuration",
            Operation::CounterNames => "counter_names",
            Operation::CounterGet(_) => "counter_get",
            Operation::CounterAddAndGet(..) => "counter_add_and_get",
            Operation::CounterCompareAndSwap(..) => "counter_compare_and_swap",
            Operation::CounterGetAndSet(..) => "counter_get_and_set",
            Operation::CounterReset(_) => "counter_reset",
            Operation::CounterRemove(_) => "counter_remove",
            Operation::MultimapGet(..) => "multimap_get",
            Operation::MultimapGetWithMetadata(..) => "multimap_get_with_metadata",
            Operation::MultimapPut(..) => "multimap_put",
            Operation::MultimapRemoveKey(..) => "multimap_remove_key",
            Operation::MultimapRemoveEntry(..) => "multimap_remove_entry",
            Operation::MultimapSize(_) => "multimap_size",
            Operation::MultimapContainsEntry(..) => "multimap_contains_entry",
            Operation::MultimapContainsKey(..) => "multimap_contains_key",
            Operation::MultimapContainsValue(..) => "multimap_contains_value",
            Operation::PrepareTransaction(..) => "prepare_transaction",
        }
    }

    /// Whether a handle's `Flags` go with this operation
    /// (`docs/adr/0038-request-flags.md`): the per-entry and bulk cache
    /// operations, `size` and `clear`. Counters, multimaps, queries,
    /// tasks and transactions never take them.
    fn takes_flags(&self) -> bool {
        matches!(
            self,
            Operation::Get(_)
                | Operation::Put(..)
                | Operation::PutIfAbsent(..)
                | Operation::Replace(..)
                | Operation::Remove(_)
                | Operation::GetAndPut(..)
                | Operation::GetAndReplace(..)
                | Operation::GetAndRemove(_)
                | Operation::GetWithVersion(_)
                | Operation::ReplaceIfUnmodified(..)
                | Operation::RemoveIfUnmodified(..)
                | Operation::ContainsKey(_)
                | Operation::Size
                | Operation::Clear
                | Operation::GetAll(_)
                | Operation::PutAll(..)
        )
    }
}

pub(crate) enum OperationResult {
    Get(Option<Vec<u8>>),
    Put,
    Bool(bool),
    GetWithVersion(Option<VersionedValue>),
    Versioned(VersionedResult),
    Ping,
    Size(u32),
    Clear,
    Stats(HashMap<String, String>),
    GetAll(HashMap<Vec<u8>, Vec<u8>>),
    PutAll,
    Query(QueryResult),
    Exec(Vec<u8>),
    ExecCache(Vec<u8>),
    CounterDefined(bool),
    CounterIsDefined(bool),
    CounterConfiguration(Option<CounterConfiguration>),
    CounterNames(Vec<String>),
    CounterValue(i64),
    CounterUnit,
    MultimapValues(Vec<Vec<u8>>),
    MultimapEntry(Option<crate::multimap::MultimapEntry>),
    MultimapPut,
    MultimapSize(u64),
    PrepareTransaction,
}

/// What one attempt of `RemoteCache::dispatch_with` runs.
pub(crate) enum Attempt<'a> {
    Op(&'a Operation),
    GetStreamStart {
        key: &'a [u8],
        batch_size: u32,
    },
    PutStreamStart {
        key: &'a [u8],
        lifespan: Expiration,
        max_idle: Expiration,
        version: i64,
    },
    IterationStart {
        segments: Option<&'a [u32]>,
        filter: Option<&'a ServerFactory>,
        batch_size: u32,
    },
}

/// What an `Attempt` yields, variant for variant.
pub(crate) enum Attempted {
    Op(OperationResult),
    GetStreamStart(Option<StreamStart>),
    PutStreamStart(i32),
    IterationStart(Vec<u8>),
}

async fn run_operation(conn: &mut HotRodConnection, op: &Operation) -> Result<OperationResult> {
    match op {
        Operation::Get(key) => Ok(OperationResult::Get(conn.get(key).await?)),
        Operation::Put(key, value, lifespan, max_idle) => {
            conn.put(key, value, *lifespan, *max_idle).await?;
            Ok(OperationResult::Put)
        }
        Operation::PutIfAbsent(key, value, lifespan, max_idle) => Ok(OperationResult::Bool(
            conn.put_if_absent(key, value, *lifespan, *max_idle).await?,
        )),
        Operation::Replace(key, value, lifespan, max_idle) => Ok(OperationResult::Bool(
            conn.replace(key, value, *lifespan, *max_idle).await?,
        )),
        Operation::Remove(key) => Ok(OperationResult::Bool(conn.remove(key).await?)),
        Operation::GetAndPut(key, value, lifespan, max_idle) => Ok(OperationResult::Get(
            conn.get_and_put(key, value, *lifespan, *max_idle).await?,
        )),
        Operation::GetAndReplace(key, value, lifespan, max_idle) => Ok(OperationResult::Get(
            conn.get_and_replace(key, value, *lifespan, *max_idle)
                .await?,
        )),
        Operation::GetAndRemove(key) => Ok(OperationResult::Get(conn.get_and_remove(key).await?)),
        Operation::GetWithVersion(key) => Ok(OperationResult::GetWithVersion(
            conn.get_with_version(key).await?,
        )),
        Operation::ReplaceIfUnmodified(key, value, version, lifespan, max_idle) => {
            Ok(OperationResult::Versioned(
                conn.replace_if_unmodified(key, value, *version, *lifespan, *max_idle)
                    .await?,
            ))
        }
        Operation::RemoveIfUnmodified(key, version) => Ok(OperationResult::Versioned(
            conn.remove_if_unmodified(key, *version).await?,
        )),
        Operation::ContainsKey(key) => Ok(OperationResult::Bool(conn.contains_key(key).await?)),
        Operation::Ping => {
            conn.ping().await?;
            Ok(OperationResult::Ping)
        }
        Operation::Size => Ok(OperationResult::Size(conn.size().await?)),
        Operation::Clear => {
            conn.clear().await?;
            Ok(OperationResult::Clear)
        }
        Operation::Stats => Ok(OperationResult::Stats(conn.stats().await?)),
        Operation::GetAll(keys) => Ok(OperationResult::GetAll(
            conn.get_all(keys.iter().map(|key| key.as_slice())).await?,
        )),
        Operation::PutAll(entries, lifespan, max_idle) => {
            conn.put_all(
                entries
                    .iter()
                    .map(|(key, value)| (key.as_slice(), value.as_slice())),
                *lifespan,
                *max_idle,
            )
            .await?;
            Ok(OperationResult::PutAll)
        }
        Operation::Query(request_bytes) => {
            Ok(OperationResult::Query(conn.query(request_bytes).await?))
        }
        Operation::Exec(task_name, params) => Ok(OperationResult::Exec(
            conn.execute_task(task_name, params).await?,
        )),
        Operation::ExecCache(task_name, params) => Ok(OperationResult::ExecCache(
            conn.execute_cache_task(task_name, params).await?,
        )),
        Operation::CounterDefine(name, config) => Ok(OperationResult::CounterDefined(
            conn.counter_define(name, config).await?,
        )),
        Operation::CounterIsDefined(name) => Ok(OperationResult::CounterIsDefined(
            conn.counter_is_defined(name).await?,
        )),
        Operation::CounterGetConfiguration(name) => Ok(OperationResult::CounterConfiguration(
            conn.counter_get_configuration(name).await?,
        )),
        Operation::CounterNames => Ok(OperationResult::CounterNames(conn.counter_names().await?)),
        Operation::CounterGet(name) => {
            Ok(OperationResult::CounterValue(conn.counter_get(name).await?))
        }
        Operation::CounterAddAndGet(name, delta) => Ok(OperationResult::CounterValue(
            conn.counter_add_and_get(name, *delta).await?,
        )),
        Operation::CounterCompareAndSwap(name, expect, update) => {
            Ok(OperationResult::CounterValue(
                conn.counter_compare_and_swap(name, *expect, *update)
                    .await?,
            ))
        }
        Operation::CounterGetAndSet(name, value) => Ok(OperationResult::CounterValue(
            conn.counter_get_and_set(name, *value).await?,
        )),
        Operation::CounterReset(name) => {
            conn.counter_reset(name).await?;
            Ok(OperationResult::CounterUnit)
        }
        Operation::CounterRemove(name) => {
            conn.counter_remove(name).await?;
            Ok(OperationResult::CounterUnit)
        }
        Operation::MultimapGet(key, supports_duplicates) => Ok(OperationResult::MultimapValues(
            conn.multimap_get(key, *supports_duplicates).await?,
        )),
        Operation::MultimapGetWithMetadata(key, supports_duplicates) => {
            Ok(OperationResult::MultimapEntry(
                conn.multimap_get_with_metadata(key, *supports_duplicates)
                    .await?,
            ))
        }
        Operation::MultimapPut(key, value, lifespan, max_idle, supports_duplicates) => {
            conn.multimap_put(key, value, *lifespan, *max_idle, *supports_duplicates)
                .await?;
            Ok(OperationResult::MultimapPut)
        }
        Operation::MultimapRemoveKey(key, supports_duplicates) => Ok(OperationResult::Bool(
            conn.multimap_remove_key(key, *supports_duplicates).await?,
        )),
        Operation::MultimapRemoveEntry(key, value, supports_duplicates) => {
            Ok(OperationResult::Bool(
                conn.multimap_remove_entry(key, value, *supports_duplicates)
                    .await?,
            ))
        }
        Operation::MultimapSize(supports_duplicates) => Ok(OperationResult::MultimapSize(
            conn.multimap_size(*supports_duplicates).await?,
        )),
        Operation::MultimapContainsEntry(key, value, supports_duplicates) => {
            Ok(OperationResult::Bool(
                conn.multimap_contains_entry(key, value, *supports_duplicates)
                    .await?,
            ))
        }
        Operation::MultimapContainsKey(key, supports_duplicates) => Ok(OperationResult::Bool(
            conn.multimap_contains_key(key, *supports_duplicates)
                .await?,
        )),
        Operation::MultimapContainsValue(value, supports_duplicates) => Ok(OperationResult::Bool(
            conn.multimap_contains_value(value, *supports_duplicates)
                .await?,
        )),
        Operation::PrepareTransaction(xid, modifications) => {
            conn.prepare_transaction_one_phase(xid, modifications)
                .await?;
            Ok(OperationResult::PrepareTransaction)
        }
    }
}

/// A handle to one named cache, obtained from `HotRodClient::cache`.
/// `Clone`-able like `HotRodClient`: cloning just clones the underlying
/// client handle and copies the cache name.
#[derive(Clone)]
pub struct RemoteCache {
    client: HotRodClient,
    cache_name: String,
    /// Sent with every operation `Operation::takes_flags` names
    /// (`docs/adr/0038-request-flags.md`).
    flags: Flags,
}

impl std::fmt::Debug for RemoteCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RemoteCache")
            .field("cache_name", &self.cache_name)
            .field("flags", &self.flags)
            .finish_non_exhaustive()
    }
}

impl RemoteCache {
    pub(crate) fn new(client: HotRodClient, cache_name: String) -> Self {
        Self {
            client,
            cache_name,
            flags: Flags::NONE,
        }
    }

    /// A handle to the same cache, over the same client and pool, that
    /// sends `flags` with each of its operations, retries included
    /// (`docs/adr/0038-request-flags.md`). The handle's flags are
    /// exactly `flags`, not added to this handle's: combine them with
    /// `cache.flags() | ...` to add. This handle keeps its own flags.
    ///
    /// The flags go with `get`, `put`, `put_if_absent`, `replace`,
    /// `remove`, the `get_and_*` and versioned operations,
    /// `contains_key`, `get_all`, `put_all`, `size` and `clear`. Streams,
    /// iteration, queries, tasks, listeners, multimaps, counters and
    /// transactions do not take them, and `near_cache` and
    /// `begin_transaction` on a flagged handle behave as on a plain one.
    pub fn with_flags(&self, flags: Flags) -> RemoteCache {
        RemoteCache {
            flags,
            ..self.clone()
        }
    }

    /// The flags this handle sends; `Flags::NONE` unless it came from
    /// `with_flags`.
    pub fn flags(&self) -> Flags {
        self.flags
    }

    /// Wraps this cache with a bounded, listener-invalidated local cache
    /// for `get` (phase 5 of ADR 0001, see
    /// `docs/adr/0007-near-caching.md`). Internally registers a listener
    /// the same way `listen_with` does, interested only in
    /// `Modified`/`Removed`/`Expired`.
    pub async fn near_cache(&self, options: NearCacheOptions) -> Result<NearCachedCache> {
        NearCachedCache::register(self.clone(), options).await
    }

    /// Wraps this cache with a typed façade
    /// (`docs/adr/0012-serialization-abstraction.md`): every operation
    /// marshalls its typed arguments through `key_marshaller`/
    /// `value_marshaller` and unmarshalls the result, delegating to
    /// this same byte-oriented `RemoteCache` underneath, so routing,
    /// retries and statistics all keep working unchanged. Synchronous
    /// and cheap, unlike `near_cache`: nothing here needs a network
    /// round trip to set up.
    pub fn typed<MK: Marshaller, MV: Marshaller>(
        &self,
        key_marshaller: MK,
        value_marshaller: MV,
    ) -> TypedCache<MK, MV> {
        TypedCache::new(self.clone(), key_marshaller, value_marshaller)
    }

    /// This cache's client-side statistics: counts and average time
    /// for the operations `docs/adr/0010-client-statistics-and-tracing.md`
    /// instruments, always collected, no configuration flag. Creates
    /// this cache name's counters on first access if nothing has
    /// called an instrumented operation on it yet, so this never
    /// needs an `Option`.
    pub fn statistics(&self) -> ClientStatistics {
        self.client.stats_for(&self.cache_name).snapshot()
    }

    /// Zeroes this cache's statistics and restarts the clock
    /// `time_since_reset` measures from.
    pub fn reset_statistics(&self) {
        self.client.stats_for(&self.cache_name).reset();
    }

    /// Routes `key` to its segment's owners and dispatches `op` through
    /// `dispatch`'s retry chain: primary owner first, then each backup
    /// owner, then the active seed, then every other configured seed
    /// (`docs/adr/0011-retry-policy-and-node-health.md`).
    async fn call(&self, key: &[u8], op: Operation) -> Result<OperationResult> {
        let candidates = self
            .client
            .owner_and_backup_addrs(&self.cache_name, key)
            .await?;
        self.dispatch(candidates, op, true).await
    }

    /// Dispatches `op` through `dispatch`'s retry chain starting from
    /// the active seed, for an operation with no key to route by.
    async fn call_seed(&self, op: Operation) -> Result<OperationResult> {
        self.dispatch(vec![(self.active_seed_addr(), None)], op, true)
            .await
    }

    /// Same as `call`, but for one operation of a `Transaction` pinned to
    /// the cluster active when it began
    /// (`docs/adr/0018-transactions-non-xa-one-phase.md`'s addendum):
    /// fails immediately, before any network attempt, if the active
    /// cluster has already moved on from `pinned_generation`, and never
    /// lets `dispatch` cross over to a different cluster mid-call either,
    /// even once every candidate within the pinned cluster is exhausted.
    async fn call_pinned(
        &self,
        key: &[u8],
        op: Operation,
        pinned_cluster: &str,
        pinned_generation: u64,
    ) -> Result<OperationResult> {
        self.check_pinned_cluster(pinned_cluster, pinned_generation)?;
        let candidates = self
            .client
            .owner_and_backup_addrs(&self.cache_name, key)
            .await?;
        self.dispatch(candidates, op, false).await
    }

    /// Same as `call_seed`, but pinned the same way `call_pinned` is.
    async fn call_seed_pinned(
        &self,
        op: Operation,
        pinned_cluster: &str,
        pinned_generation: u64,
    ) -> Result<OperationResult> {
        self.check_pinned_cluster(pinned_cluster, pinned_generation)?;
        self.dispatch(vec![(self.active_seed_addr(), None)], op, false)
            .await
    }

    /// `Error::TransactionClusterChanged` if the active cluster has
    /// moved on from `pinned_generation` since the pinning `Transaction`
    /// captured it; `Ok(())` otherwise. Checked before a pinned operation
    /// attempts anything over the network, so a stale pin never even
    /// opens a connection to the wrong cluster.
    fn check_pinned_cluster(&self, pinned_cluster: &str, pinned_generation: u64) -> Result<()> {
        let (current, generation) = self.active_cluster_name_and_generation();
        if generation != pinned_generation {
            return Err(Error::TransactionClusterChanged {
                pinned: pinned_cluster.to_string(),
                current,
            });
        }
        Ok(())
    }

    /// Shared retry chain for `call`/`call_seed`
    /// (`docs/adr/0011-retry-policy-and-node-health.md`). `candidates`
    /// is tried in order, skipping an address currently quarantined by
    /// `node_health` unless that would leave none at all to try (a
    /// client should never refuse to attempt anything just because
    /// every known node recently failed, since that might no longer be
    /// true). Once `candidates` is exhausted, falls back to
    /// `failover_seed`, which can be called more than once in the same
    /// chain as `active_seed_addr` keeps advancing through the
    /// configured seed list.
    ///
    /// Bounded by `max_retries` attempts beyond the first, the same
    /// default as the Java client. On `Error::Io`/`Error::Timeout`
    /// (the server never answered, as opposed to answering with an
    /// application error), marks the attempted address failed
    /// (`node_health.mark_failed`) and moves to the next candidate;
    /// this never distinguishes by operation type, matching the Java
    /// client's own `supportRetry()`, which does not either (see the
    /// ADR). A server answer of node suspected (`0x87`) or illegal
    /// lifecycle state (`0x88`) also moves to the next candidate, as
    /// the protocol asks, but leaves the address out of quarantine: the
    /// node answered, and the Java client does not quarantine it
    /// either. Any other error returns immediately. On success, clears
    /// the address's quarantine and returns.
    ///
    /// `tried` makes sure no address is attempted twice in one chain,
    /// including ones `failover_seed` returns: without it, a cluster
    /// with only two seeds both down could bounce back and forth
    /// between them instead of exhausting `max_retries` and stopping.
    /// When `failover_seed` itself cannot reach any other seed, or
    /// only offers one already in `tried`, the chain ends and returns
    /// the last real operation error, not `failover_seed`'s own
    /// connection error, which is about reachability, not about what
    /// the caller's operation actually hit.
    ///
    /// `cross_cluster_failover` gates the very last resort below
    /// (`try_failover_to_live_cluster`): `false` (used by `call_pinned`/
    /// `call_seed_pinned`) skips it entirely, so a pinned `Transaction`
    /// operation exhausts only the cluster it was pinned to and returns
    /// that cluster's own real error, never silently migrating to a
    /// different one. `call`/`call_seed` pass `true`, unchanged.
    async fn dispatch(
        &self,
        candidates: Vec<(SocketAddr, Option<TopologyServer>)>,
        op: Operation,
        cross_cluster_failover: bool,
    ) -> Result<OperationResult> {
        match self
            .dispatch_with(candidates, cross_cluster_failover, Attempt::Op(&op))
            .await?
        {
            (Attempted::Op(value), _guard) => Ok(value),
            _ => unreachable!("Attempt::Op always yields Attempted::Op"),
        }
    }

    /// The retry chain `dispatch` describes, running `attempt` on each
    /// attempt's connection and handing the connection back with the
    /// result. `dispatch` drops it, returning it to the pool; opening a
    /// stream keeps it, since the stream lives on that one connection
    /// (`docs/adr/0008-streaming.md`). An enum rather than a closure:
    /// an async closure borrowing the connection makes the futures of
    /// every operation lose their general `Send`, so they could no
    /// longer be spawned.
    pub(crate) async fn dispatch_with(
        &self,
        candidates: Vec<(SocketAddr, Option<TopologyServer>)>,
        cross_cluster_failover: bool,
        attempt: Attempt<'_>,
    ) -> Result<(Attempted, PooledGuard)> {
        let node_health = self.client.node_health();
        let mut queue = filter_quarantined(
            candidates,
            node_health,
            self.client.server_failure_timeout(),
        );
        let mut tried: HashSet<SocketAddr> = HashSet::new();
        // `saturating_add`, not `+`: `max_retries` is a public setter
        // taking a plain `usize`, so `usize::MAX` must not wrap this to
        // zero (which would refuse even the first attempt) or panic in
        // a debug build.
        let mut attempts_left = self.client.max_retries().saturating_add(1);
        let mut last_err: Option<Error> = None;

        loop {
            if attempts_left == 0 {
                return Err(last_err.unwrap_or_else(exhausted_candidates_error));
            }

            // At most one `failover_seed` dial per outer iteration:
            // once the pre-built `queue` runs out, exactly one more
            // candidate is sought there. A result already in `tried`
            // (every remaining configured seed down to the one this
            // chain already attempted) ends the chain the same as
            // `queue` and `failover_seed` both having nothing left,
            // rather than dialing again and risking never terminating
            // against a cluster that keeps failing back to the same
            // handful of seeds.
            let mut next = None;
            while let Some(candidate) = queue.pop_front() {
                if !tried.contains(&candidate.0) {
                    next = Some(candidate);
                    break;
                }
            }
            if next.is_none() {
                next = match self.client.failover_seed(&self.cache_name).await {
                    Ok(new_seed) if !tried.contains(&new_seed) => Some((new_seed, None)),
                    _ => None,
                };
            }
            // Every seed of the active cluster, including every one
            // `failover_seed` just tried, is now exhausted: before
            // giving up, see whether another configured cluster
            // responds (`docs/adr/0017-multi-cluster-failover.md`).
            // On success this has already switched the active
            // cluster, so `addr` belongs to it, not to whatever
            // `self.cache_name`'s pool was keyed against a moment
            // ago. Unlike `failover_seed` just above, this never
            // checks `tried`: that set only tracks addresses already
            // attempted within the cluster this chain started
            // against, and by this point the switch has already
            // happened regardless, so discarding a live result here
            // over a coincidental address collision between two
            // clusters would report failure despite the client now
            // genuinely being connected elsewhere (found by review
            // before merge).
            if next.is_none() && cross_cluster_failover {
                next = self
                    .client
                    .try_failover_to_live_cluster(&self.cache_name)
                    .await
                    .ok()
                    .map(|new_seed| (new_seed, None));
            }
            let Some((addr, origin)) = next else {
                return Err(last_err.unwrap_or_else(exhausted_candidates_error));
            };

            attempts_left -= 1;
            tried.insert(addr);

            let outcome = match self.client.checkout(addr, &self.cache_name, origin).await {
                Ok(mut guard) => match self.run_attempt(&mut guard, &attempt).await {
                    Ok(value) => {
                        self.client.record_topology_update(&mut guard);
                        Ok((value, guard))
                    }
                    Err(err) => Err(err),
                },
                Err(err) => Err(err),
            };

            match outcome {
                Ok(done) => {
                    node_health.clear(addr);
                    return Ok(done);
                }
                Err(err) => {
                    match &err {
                        Error::Io(_) | Error::Timeout(_) => node_health.mark_failed(addr),
                        Error::Server { status, .. } if Status(*status).asks_for_another_node() => {
                            // The node answered: try another, without quarantine.
                        }
                        _ => return Err(err),
                    }
                    last_err = Some(err);
                }
            }
        }
    }

    /// Runs one attempt of `dispatch_with` on `guard`.
    async fn run_attempt(
        &self,
        guard: &mut PooledGuard,
        attempt: &Attempt<'_>,
    ) -> Result<Attempted> {
        match *attempt {
            Attempt::Op(op) => self.run_and_record(guard, op).await.map(Attempted::Op),
            Attempt::GetStreamStart { key, batch_size } => guard
                .get_stream_start(key, batch_size)
                .await
                .map(Attempted::GetStreamStart),
            Attempt::PutStreamStart {
                key,
                lifespan,
                max_idle,
                version,
            } => guard
                .put_stream_start(key, lifespan, max_idle, version)
                .await
                .map(Attempted::PutStreamStart),
            Attempt::IterationStart {
                segments,
                filter,
                batch_size,
            } => guard
                .iteration_start(segments, filter, batch_size)
                .await
                .map(Attempted::IterationStart),
        }
    }

    /// Runs `op`, wrapped in one `tracing` span covering every
    /// dispatch (`docs/adr/0010-client-statistics-and-tracing.md`,
    /// part 2): `cache`/`op`/`duration_us` fields, a `WARN`-level
    /// event via `err` on failure, but never the key or value `op`/
    /// `conn` themselves carry, which is exactly why those two
    /// arguments are skipped rather than auto-captured. `WARN`, not
    /// the macro's own `ERROR` default: this span covers one attempt,
    /// and `dispatch` retries an `Error::Io`/`Error::Timeout` attempt
    /// against another node, up to `max_retries` times, before giving
    /// up (`docs/adr/0011-retry-policy-and-node-health.md`), so a
    /// transient failure that a retry then recovers from would
    /// otherwise emit the same severity an operation that truly failed
    /// does, indistinguishable to an observability pipeline that pages
    /// on `ERROR`. One retried logical call still opens more than one
    /// span this way, with no shared id linking them back together:
    /// see ADR 0010's Consequences section for why that is an accepted
    /// limitation, not something this phase fixes. Separately, only if
    /// `op` succeeds, records its timing into this cache's statistics
    /// (part 1): a failed attempt (timed out, I/O error, retried)
    /// measures nothing there, since what matters to the counters is
    /// the cost of an operation that actually worked; the span's own
    /// `duration_us` is recorded either way. `dispatch` is the one
    /// place every operation routes `op` through a connection, so this
    /// is also the one place that needs either kind of instrumentation,
    /// rather than each candidate attempt repeating it.
    #[tracing::instrument(
        name = "hotrod_operation",
        skip(self, conn, op),
        fields(cache = %self.cache_name, op = op.label(), duration_us = tracing::field::Empty),
        err(level = "warn")
    )]
    async fn run_and_record(
        &self,
        conn: &mut HotRodConnection,
        op: &Operation,
    ) -> Result<OperationResult> {
        let start = Instant::now();
        // Set and cleared around the one await, so the connection goes
        // back to the pool without this handle's flags. A cancelled
        // operation leaves the connection poisoned, and a poisoned one is
        // never reused.
        conn.set_request_flags(if op.takes_flags() {
            self.flags
        } else {
            Flags::NONE
        });
        let outcome = run_operation(conn, op).await;
        conn.set_request_flags(Flags::NONE);
        let elapsed = start.elapsed();
        tracing::Span::current().record("duration_us", elapsed.as_micros() as u64);
        let result = outcome?;
        self.record_stats(op, elapsed, &result);
        Ok(result)
    }

    /// Classifies `op`/`result` into this cache's read/store/remove
    /// counters, matching exactly the set the Java client's
    /// `StatsOperationsFactory` instruments: `contains_key`/`ping`/
    /// `size`/`clear`/`stats` fall through to the catch-all and record
    /// nothing, same as there.
    fn record_stats(&self, op: &Operation, elapsed: Duration, result: &OperationResult) {
        let stats = self.client.stats_for(&self.cache_name);
        match (op, result) {
            (Operation::Get(_), OperationResult::Get(value)) => {
                stats.record_read(elapsed, value.is_some());
            }
            (Operation::GetWithVersion(_), OperationResult::GetWithVersion(value)) => {
                stats.record_read(elapsed, value.is_some());
            }
            (Operation::GetAll(keys), OperationResult::GetAll(found)) => {
                // Counted per requested key, not per unique key found:
                // `found.len()` alone undercounts hits (and so
                // overcounts misses) whenever `keys` repeats a key
                // that was actually found, since a `HashMap` can only
                // ever report it once.
                let hits = keys.iter().filter(|key| found.contains_key(*key)).count() as u64;
                let misses = keys.len() as u64 - hits;
                stats.record_bulk_read(elapsed, hits, misses);
            }
            (
                Operation::Put(..)
                | Operation::PutIfAbsent(..)
                | Operation::Replace(..)
                | Operation::ReplaceIfUnmodified(..)
                | Operation::PutAll(..)
                | Operation::GetAndPut(..)
                | Operation::GetAndReplace(..),
                _,
            ) => stats.record_store(elapsed),
            (
                Operation::Remove(_)
                | Operation::RemoveIfUnmodified(..)
                | Operation::GetAndRemove(_),
                _,
            ) => {
                stats.record_remove(elapsed);
            }
            _ => {}
        }
    }

    fn active_seed_addr(&self) -> std::net::SocketAddr {
        self.client
            .inner()
            .active
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .active_seed_addr
    }

    /// `HotRodClient::active_cluster_name_and_generation`, exposed here so
    /// `Transaction::new` can pin itself without reaching into
    /// `RemoteCache`'s otherwise-private `client` field.
    pub(crate) fn active_cluster_name_and_generation(&self) -> (String, u64) {
        self.client.active_cluster_name_and_generation()
    }
}

/// Drops every candidate `node_health` currently quarantines, unless
/// that would leave none at all, in which case `candidates` is kept
/// as given: trying something is always better than refusing outright
/// just because every known node recently failed, which might no
/// longer be true by now. `quarantine: None` (quarantine disabled)
/// skips the filter entirely.
fn filter_quarantined(
    candidates: Vec<(SocketAddr, Option<TopologyServer>)>,
    node_health: &NodeHealth,
    quarantine: Option<Duration>,
) -> VecDeque<(SocketAddr, Option<TopologyServer>)> {
    let Some(quarantine) = quarantine else {
        return candidates.into();
    };
    let healthy: Vec<_> = candidates
        .iter()
        .filter(|(addr, _)| !node_health.is_quarantined(*addr, quarantine))
        .cloned()
        .collect();
    if healthy.is_empty() {
        candidates.into()
    } else {
        healthy.into()
    }
}

/// Built only for the case `dispatch`'s own doc comment calls out as
/// unreachable in practice (`call`/`call_seed` always seed `dispatch`
/// with at least the active seed as a candidate): kept as a real,
/// typed fallback rather than a `panic!`/`unreachable!`, since nothing
/// here actually guarantees a caller can never construct an empty
/// candidate list.
fn exhausted_candidates_error() -> Error {
    Error::Io(io::Error::new(
        io::ErrorKind::NotConnected,
        "no node available to dispatch this operation",
    ))
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::collections::HashMap as StdHashMap;
    use std::net::SocketAddr;
    use std::sync::{Arc, Mutex, RwLock};
    use std::time::Duration;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::sync::watch;

    use crate::client::tests::{
        read_request_opcode, response_header, response_header_with_topology, serve_plain_auth,
        unreachable_addr,
    };
    use crate::client::{
        ActiveCluster, AuthMethod, ClientInner, ClusterTopology, HotRodClient, DEFAULT_MAX_RETRIES,
        DEFAULT_SERVER_FAILURE_TIMEOUT, DEFAULT_SWITCH_BACK_CHECK_INTERVAL,
    };
    use crate::connection::DEFAULT_TOPOLOGY_ID;
    use crate::health::NodeHealth;
    use crate::query::test_support::wrapped_scalar_bytes;
    use crate::query::QueryValue;
    use crate::topology::TopologyServer;
    use crate::varint::{read_vint, read_vlong, write_vint};
    use crate::wire::{read_array, write_array};

    /// Builds a client with a fixed seed list and active seed, bypassing
    /// `connect`: several tests need `seed_addrs` to include an address
    /// never dialed during construction (a second seed to fail over to),
    /// which `connect` has no way to express since it always dials every
    /// seed up front. Shared with `near_cache.rs`'s own tests via
    /// `client_with_seeds_and_timeout`, rather than each rebuilding the
    /// same `ClientInner` literal.
    pub(crate) fn client_with_seeds_and_timeout(
        seed_addrs: Vec<SocketAddr>,
        active_seed_addr: SocketAddr,
        timeout: Duration,
    ) -> HotRodClient {
        HotRodClient::from_inner(ClientInner {
            clusters: RwLock::new(vec![(
                HotRodClient::DEFAULT_CLUSTER_NAME.to_string(),
                seed_addrs.clone(),
            )]),
            cluster_generation: watch::channel(0).0,
            switch_back_check_interval: RwLock::new(Some(DEFAULT_SWITCH_BACK_CHECK_INTERVAL)),
            cluster_overrides: RwLock::new(HashMap::new()),
            active: RwLock::new(ActiveCluster {
                name: HotRodClient::DEFAULT_CLUSTER_NAME.to_string(),
                seed_addrs,
                active_seed_addr,
                topologies: StdHashMap::new(),
            }),
            node_origin: RwLock::new(StdHashMap::new()),
            pools: RwLock::new(StdHashMap::new()),
            auth: RwLock::new(None),
            tls: None,
            intelligence: crate::topology::ClientIntelligence::default(),
            timeout: RwLock::new(timeout),
            cache_stats: RwLock::new(StdHashMap::new()),
            node_health: NodeHealth::default(),
            server_failure_timeout: RwLock::new(Some(DEFAULT_SERVER_FAILURE_TIMEOUT)),
            max_retries: RwLock::new(DEFAULT_MAX_RETRIES),
        })
    }

    /// Shared with `typed_cache.rs`'s own tests, same reason as
    /// `client_with_seeds_and_timeout`.
    pub(crate) fn client_with_seeds(
        seed_addrs: Vec<SocketAddr>,
        active_seed_addr: SocketAddr,
    ) -> HotRodClient {
        client_with_seeds_and_timeout(seed_addrs, active_seed_addr, Duration::from_millis(100))
    }

    /// Shared with `typed_cache.rs`'s own tests, same reason as
    /// `client_with_seeds_and_timeout`.
    pub(crate) fn set_topology(client: &HotRodClient, cache_name: &str, topology: ClusterTopology) {
        client
            .inner()
            .active
            .write()
            .unwrap()
            .topologies
            .insert(cache_name.to_string(), Arc::new(topology));
    }

    #[tokio::test]
    async fn timeout_evicts_pooled_connection_and_retries_against_seed() {
        let seed_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let seed_addr = seed_listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (_stream, _) = seed_listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_secs(5)).await;
        });

        let owner_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let owner_addr = owner_listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (_stream, _) = owner_listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_secs(5)).await;
        });

        let client = client_with_seeds(vec![seed_addr], seed_addr);
        // A single segment covering every key, owned by `owner_addr`, so
        // `get` below routes there instead of the seed.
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

        let result = client.cache("my-cache").get(b"key").await;

        assert!(matches!(result, Err(Error::Timeout(_))));
    }

    /// A single server that restarts closes every pooled connection,
    /// and there is no other node to retry on: the next operation must
    /// open a new connection instead of failing.
    #[tokio::test]
    async fn a_connection_the_server_closed_while_idle_is_replaced() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (restart, restarting) = tokio::sync::oneshot::channel::<()>();
        let (restarted, back) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            // The first connection answers one `get`, then goes away.
            let (mut stream, _) = listener.accept().await.unwrap();
            answer_get(&mut stream, b"before").await;
            restarting.await.unwrap();
            drop(stream);
            restarted.send(()).unwrap();

            // The second one answers two: it is reused, not replaced.
            let (mut stream, _) = listener.accept().await.unwrap();
            answer_get(&mut stream, b"after").await;
            answer_get(&mut stream, b"again").await;
        });

        let cache = client_with_seeds(vec![addr], addr).cache("my-cache");
        assert_eq!(cache.get(b"key").await.unwrap().unwrap(), b"before");

        restart.send(()).unwrap();
        back.await.unwrap();
        // The kernel may deliver the close a moment after `drop`.
        tokio::time::sleep(Duration::from_millis(100)).await;

        assert_eq!(cache.get(b"key").await.unwrap().unwrap(), b"after");
        assert_eq!(cache.get(b"key").await.unwrap().unwrap(), b"again");
        server.await.unwrap();
    }

    async fn answer_get(stream: &mut tokio::net::TcpStream, value: &[u8]) {
        let (id, opcode) = read_request_opcode(stream).await;
        assert_eq!(opcode, 0x03, "expected a Get request");
        read_array(stream).await.unwrap();
        let mut resp = response_header(id, 0x04, 0x00);
        write_array(&mut resp, value);
        stream.write_all(&resp).await.unwrap();
    }

    #[tokio::test]
    async fn seed_failure_fails_over_to_the_next_seed_address() {
        let seed_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let seed_addr = seed_listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (_stream, _) = seed_listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_secs(5)).await;
        });

        let other_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let other_addr = other_listener.local_addr().unwrap();
        let other_task = tokio::spawn(async move {
            let (mut stream, _) = other_listener.accept().await.unwrap();
            let (id, opcode) = read_request_opcode(&mut stream).await;
            assert_eq!(opcode, 0x03, "expected a Get request");
            let _key = read_array(&mut stream).await.unwrap();
            let resp = response_header(id, 0x04, 0x02); // KEY_DOES_NOT_EXIST
            stream.write_all(&resp).await.unwrap();
        });

        let client = client_with_seeds(vec![seed_addr, other_addr], seed_addr);

        let result = client
            .cache("my-cache")
            .get(b"key")
            .await
            .expect("get should fail over to the other seed");

        assert_eq!(result, None);
        assert_eq!(
            client.inner().active.read().unwrap().active_seed_addr,
            other_addr
        );

        other_task.await.unwrap();
    }

    /// Same shape as `seed_failure_fails_over_to_the_next_seed_address`,
    /// but the active seed refuses the TCP connection outright instead of
    /// accepting it and then going quiet: `checkout` itself fails
    /// (`Error::Io`) before `run_operation` ever runs. An earlier version
    /// propagated that failure with a bare `?` in `call`/`run_seed_op`,
    /// skipping failover entirely whenever a node could not even be
    /// connected to, the exact case failover exists for; this is the
    /// regression test the review that caught it asked for.
    #[tokio::test]
    async fn seed_failure_fails_over_when_the_seed_refuses_the_connection() {
        let dead_seed_addr = unreachable_addr().await;

        let other_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let other_addr = other_listener.local_addr().unwrap();
        let other_task = tokio::spawn(async move {
            let (mut stream, _) = other_listener.accept().await.unwrap();
            let (id, opcode) = read_request_opcode(&mut stream).await;
            assert_eq!(opcode, 0x17, "expected a Ping request");
            let mut resp = response_header(id, 0x18, 0x00);
            resp.push(0);
            resp.push(0);
            resp.push(41);
            write_vint(&mut resp, 0);
            stream.write_all(&resp).await.unwrap();
        });

        let client = client_with_seeds(vec![dead_seed_addr, other_addr], dead_seed_addr);

        client
            .cache("my-cache")
            .ping()
            .await
            .expect("ping should fail over when the seed refuses the connection outright");

        assert_eq!(
            client.inner().active.read().unwrap().active_seed_addr,
            other_addr
        );

        other_task.await.unwrap();
    }

    /// Every seed of the active cluster refuses the connection outright,
    /// but a configured alternate cluster has one live seed. The
    /// automatic failover in `HotRodClient::try_failover_to_live_cluster`
    /// (`docs/adr/0017-multi-cluster-failover.md`) must find it and let
    /// this `get` complete, without the caller doing anything beyond
    /// the call itself.
    #[tokio::test]
    async fn automatic_cluster_failover_completes_the_operation_on_a_live_alternate() {
        let dead_seed_addr = unreachable_addr().await;

        let dr_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dr_addr = dr_listener.local_addr().unwrap();
        let dr_task = tokio::spawn(async move {
            let (mut stream, _) = dr_listener.accept().await.unwrap();
            let (id, opcode) = read_request_opcode(&mut stream).await;
            assert_eq!(opcode, 0x03, "expected a Get request");
            let _key = read_array(&mut stream).await.unwrap();
            let resp = response_header(id, 0x04, 0x02); // KEY_DOES_NOT_EXIST
            stream.write_all(&resp).await.unwrap();
        });

        let client = client_with_seeds(vec![dead_seed_addr], dead_seed_addr);
        client
            .add_cluster("dr", vec![dr_addr])
            .expect("add_cluster should succeed");

        // `docs/adr/0019-multicluster-listener-and-pool-cleanup.md`:
        // the automatic-failover switch branch of `try_promote_seed`
        // must bump `cluster_generation` and drain the old cluster's
        // pools the same way the manual `switch_to_cluster` path
        // already does, not just move the active seed.
        let (_, generation_rx) = client.active_seed_addr_and_generation();

        let result = client
            .cache("my-cache")
            .get(b"key")
            .await
            .expect("get should fail over to the alternate cluster");

        assert_eq!(result, None);
        assert_eq!(client.active_cluster_name(), "dr");
        assert_eq!(
            client.inner().active.read().unwrap().active_seed_addr,
            dr_addr
        );
        assert!(
            generation_rx.has_changed().unwrap(),
            "automatic failover must bump cluster_generation"
        );
        assert!(
            !client
                .pool_statistics()
                .iter()
                .any(|pool| pool.address == dead_seed_addr),
            "the abandoned cluster's seed pool must be drained on automatic failover"
        );

        dr_task.await.unwrap();
    }

    /// `docs/adr/0020-multicluster-proactive-switch-back.md`: once an
    /// automatic failover abandons a cluster, a background monitor
    /// keeps retrying it at `switch_back_check_interval` until it
    /// responds again, then switches back on its own, with no further
    /// action from the caller.
    #[tokio::test]
    async fn automatic_failover_proactively_switches_back_once_the_original_cluster_recovers() {
        let original_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let original_addr = original_listener.local_addr().unwrap();

        let dr_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dr_addr = dr_listener.local_addr().unwrap();
        let dr_task = tokio::spawn(async move {
            let (mut stream, _) = dr_listener.accept().await.unwrap();
            let (id, opcode) = read_request_opcode(&mut stream).await;
            assert_eq!(opcode, 0x03, "expected a Get request");
            let _key = read_array(&mut stream).await.unwrap();
            let resp = response_header(id, 0x04, 0x02); // KEY_DOES_NOT_EXIST
            stream.write_all(&resp).await.unwrap();
        });

        let client = client_with_seeds(vec![original_addr], original_addr);
        client
            .add_cluster("dr", vec![dr_addr])
            .expect("add_cluster should succeed");
        // Deliberately longer than the time this test itself needs to
        // rebind `original_addr` below: `cargo test`'s own parallelism
        // means any other concurrently-running test could claim this
        // exact ephemeral port the instant it is free, so this must
        // never still be unbound by the time the monitor's own first
        // retry fires. A short interval (tried first, review before
        // merge caught it by stress-running the full suite) left a
        // real window where the monitor itself could race an unrelated
        // test's own `TcpListener::bind("127.0.0.1:0")` for this exact
        // port before this test ever got to rebind it. 300ms is ample
        // margin for that rebind (a local bind call, not a network
        // round trip) while still keeping this test fast.
        client.set_switch_back_check_interval(Some(Duration::from_millis(300)));

        // Freed as late as possible, right before the one dial that
        // needs it to fail: the same concurrency concern as above
        // applies for the brief window between this and the rebind.
        drop(original_listener);

        let result = client
            .cache("my-cache")
            .get(b"key")
            .await
            .expect("get should fail over to the dr cluster");
        assert_eq!(result, None);
        assert_eq!(client.active_cluster_name(), "dr");
        dr_task.await.unwrap();

        // The original address accepts connections again, well before
        // the monitor's own first retry (see the interval comment
        // above): it should notice on that first tick and switch back
        // on its own.
        let recovered_listener = TcpListener::bind(original_addr)
            .await
            .expect("rebind the original address now that it is back up");
        let recovered_task = tokio::spawn(async move {
            let (_stream, _) = recovered_listener.accept().await.unwrap();
            // try_promote_seed only needs the connection itself to
            // succeed (cache_name "", no auth configured): nothing
            // else to serve.
        });

        let mut switched_back = false;
        for _ in 0..400 {
            if client.active_cluster_name() == HotRodClient::DEFAULT_CLUSTER_NAME {
                switched_back = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(
            switched_back,
            "the switch-back monitor should have switched back to the recovered cluster"
        );

        recovered_task.await.unwrap();
    }

    #[tokio::test]
    async fn seed_failure_returns_the_original_error_when_no_other_seed_is_reachable() {
        let seed_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let seed_addr = seed_listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (_stream, _) = seed_listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_secs(5)).await;
        });

        let dead_addr = unreachable_addr().await;
        let client = client_with_seeds(vec![seed_addr, dead_addr], seed_addr);

        let result = client.cache("my-cache").get(b"key").await;

        assert!(
            matches!(result, Err(Error::Timeout(_))),
            "should surface the seed's own timeout, not failover_seed's connect error"
        );
        assert_eq!(
            client.inner().active.read().unwrap().active_seed_addr,
            seed_addr,
            "active seed stays unchanged when no other seed is reachable"
        );
    }

    /// `docs/adr/0011-retry-policy-and-node-health.md`: a keyed
    /// operation's retry chain tries the segment's backup owner before
    /// ever falling back to the seed.
    #[tokio::test]
    async fn retry_tries_the_backup_owner_before_falling_over_to_the_seed() {
        let primary_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let primary_addr = primary_listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (_stream, _) = primary_listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_secs(5)).await;
        });

        let backup_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backup_addr = backup_listener.local_addr().unwrap();
        let backup_task = tokio::spawn(async move {
            let (mut stream, _) = backup_listener.accept().await.unwrap();
            let (id, opcode) = read_request_opcode(&mut stream).await;
            assert_eq!(opcode, 0x03, "expected a Get request");
            let _key = read_array(&mut stream).await.unwrap();
            let mut resp = response_header(id, 0x04, 0x00);
            write_array(&mut resp, b"from backup");
            stream.write_all(&resp).await.unwrap();
        });

        // Never bound to anything: if the chain wrongly reached the seed
        // before trying the backup owner, this would fail fast with
        // `Error::Io` instead of the backup's response succeeding.
        let seed_addr = unreachable_addr().await;

        let client = client_with_seeds(vec![seed_addr], seed_addr);
        set_topology(
            &client,
            "my-cache",
            ClusterTopology {
                topology_id: 9,
                servers: vec![
                    TopologyServer {
                        host: primary_addr.ip().to_string(),
                        port: primary_addr.port(),
                    },
                    TopologyServer {
                        host: backup_addr.ip().to_string(),
                        port: backup_addr.port(),
                    },
                ],
                hash_function_version: 3,
                segment_owners: vec![vec![0, 1]],
                resolved_addrs: RwLock::new(StdHashMap::new()),
            },
        );

        let result = client
            .cache("my-cache")
            .get(b"key")
            .await
            .expect("get should fail over to the backup owner");

        assert_eq!(result, Some(b"from backup".to_vec()));

        backup_task.await.unwrap();
    }

    /// Two owners: the primary answers with `status`, the backup with a
    /// value. Returns the result of the `get` and whether the backup was
    /// asked at all.
    async fn get_after_primary_answers(status: u8) -> (Result<Option<Vec<u8>>>, bool, bool) {
        let primary_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let primary_addr = primary_listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = primary_listener.accept().await.unwrap();
            let (id, opcode) = read_request_opcode(&mut stream).await;
            assert_eq!(opcode, 0x03, "expected a Get request");
            let _key = read_array(&mut stream).await.unwrap();
            let mut resp = response_header(id, 0x04, status);
            write_array(&mut resp, b"the server is busy");
            stream.write_all(&resp).await.unwrap();
            // Keep the connection open, as a real server does.
            tokio::time::sleep(Duration::from_secs(5)).await;
        });

        let backup_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backup_addr = backup_listener.local_addr().unwrap();
        let backup_asked = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let asked = backup_asked.clone();
        tokio::spawn(async move {
            let (mut stream, _) = backup_listener.accept().await.unwrap();
            let (id, opcode) = read_request_opcode(&mut stream).await;
            assert_eq!(opcode, 0x03, "expected a Get request");
            asked.store(true, std::sync::atomic::Ordering::SeqCst);
            let _key = read_array(&mut stream).await.unwrap();
            let mut resp = response_header(id, 0x04, 0x00);
            write_array(&mut resp, b"from backup");
            stream.write_all(&resp).await.unwrap();
        });

        let seed_addr = unreachable_addr().await;
        let client = client_with_seeds(vec![seed_addr], seed_addr);
        set_topology(
            &client,
            "my-cache",
            ClusterTopology {
                topology_id: 9,
                servers: vec![
                    TopologyServer {
                        host: primary_addr.ip().to_string(),
                        port: primary_addr.port(),
                    },
                    TopologyServer {
                        host: backup_addr.ip().to_string(),
                        port: backup_addr.port(),
                    },
                ],
                hash_function_version: 3,
                segment_owners: vec![vec![0, 1]],
                resolved_addrs: RwLock::new(StdHashMap::new()),
            },
        );

        let result = client.cache("my-cache").get(b"key").await;
        let quarantined = client
            .node_health()
            .is_quarantined(primary_addr, DEFAULT_SERVER_FAILURE_TIMEOUT);
        (
            result,
            backup_asked.load(std::sync::atomic::Ordering::SeqCst),
            quarantined,
        )
    }

    #[tokio::test]
    async fn node_suspected_fails_over_to_the_backup_owner() {
        let (result, backup_asked, quarantined) = get_after_primary_answers(0x87).await;
        assert_eq!(result.unwrap(), Some(b"from backup".to_vec()));
        assert!(backup_asked);
        assert!(
            !quarantined,
            "the primary answered, so it is not quarantined"
        );
    }

    #[tokio::test]
    async fn illegal_lifecycle_state_fails_over_to_the_backup_owner() {
        let (result, backup_asked, quarantined) = get_after_primary_answers(0x88).await;
        assert_eq!(result.unwrap(), Some(b"from backup".to_vec()));
        assert!(backup_asked);
        assert!(
            !quarantined,
            "the primary answered, so it is not quarantined"
        );
    }

    #[tokio::test]
    async fn any_other_server_error_returns_without_a_retry() {
        let (result, backup_asked, quarantined) = get_after_primary_answers(0x85).await;
        assert!(
            matches!(result, Err(Error::Server { status: 0x85, .. })),
            "{result:?}"
        );
        assert!(!backup_asked);
        assert!(!quarantined);
    }

    /// Regression test for a review finding on this change:
    /// `owner_and_backup_addrs` initially never appended the active
    /// seed to a keyed operation's candidate list at all, so once
    /// every owner was exhausted, `dispatch` fell straight to
    /// `failover_seed`, which excludes the current active seed and so
    /// never actually tried it, unlike the pre-rewrite `run_seed_op`,
    /// which guaranteed the seed as a real second attempt.
    #[tokio::test]
    async fn retry_reaches_the_active_seed_after_primary_and_backup_owners_both_fail() {
        let primary_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let primary_addr = primary_listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (_stream, _) = primary_listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_secs(5)).await;
        });

        let backup_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backup_addr = backup_listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (_stream, _) = backup_listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_secs(5)).await;
        });

        let seed_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let seed_addr = seed_listener.local_addr().unwrap();
        let seed_task = tokio::spawn(async move {
            let (mut stream, _) = seed_listener.accept().await.unwrap();
            let (id, opcode) = read_request_opcode(&mut stream).await;
            assert_eq!(opcode, 0x03, "expected a Get request");
            let _key = read_array(&mut stream).await.unwrap();
            let mut resp = response_header(id, 0x04, 0x00);
            write_array(&mut resp, b"from seed");
            stream.write_all(&resp).await.unwrap();
        });

        let client = client_with_seeds(vec![seed_addr], seed_addr);
        set_topology(
            &client,
            "my-cache",
            ClusterTopology {
                topology_id: 9,
                servers: vec![
                    TopologyServer {
                        host: primary_addr.ip().to_string(),
                        port: primary_addr.port(),
                    },
                    TopologyServer {
                        host: backup_addr.ip().to_string(),
                        port: backup_addr.port(),
                    },
                ],
                hash_function_version: 3,
                segment_owners: vec![vec![0, 1]],
                resolved_addrs: RwLock::new(StdHashMap::new()),
            },
        );

        let result =
            client.cache("my-cache").get(b"key").await.expect(
                "get should fail over to the active seed once primary and backup both fail",
            );

        assert_eq!(result, Some(b"from seed".to_vec()));

        seed_task.await.unwrap();
    }

    /// Opening a stream goes through the same chain as any keyed
    /// operation: an owner that never answers, such as the internal
    /// address a server in a container announces, falls back to the
    /// seed instead of failing the stream.
    #[tokio::test]
    async fn put_stream_falls_back_to_the_seed_when_the_owner_does_not_answer() {
        let owner_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let owner_addr = owner_listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (_stream, _) = owner_listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_secs(5)).await;
        });

        let seed_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let seed_addr = seed_listener.local_addr().unwrap();
        let seed_task = tokio::spawn(async move {
            let (mut stream, _) = seed_listener.accept().await.unwrap();
            let (id, opcode) = read_request_opcode(&mut stream).await;
            assert_eq!(opcode, 0xEF, "expected a PutStreamStart request");
            let _key = read_array(&mut stream).await.unwrap();
            let _time_units = stream.read_u8().await.unwrap();
            let _version = stream.read_i64().await.unwrap();
            let mut resp = response_header(id, 0xEE, 0x00);
            resp.extend_from_slice(&5i32.to_be_bytes());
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

        let stream = client
            .cache("my-cache")
            .put_stream(b"key", Expiration::Default, Expiration::Default, 1024)
            .await
            .expect("put_stream should open on the seed once the owner times out");
        // Not finished: dropping it poisons the seed connection, which
        // this test does not reuse.
        drop(stream);

        seed_task.await.unwrap();
    }

    /// `docs/adr/0011-retry-policy-and-node-health.md`: `max_retries`
    /// bounds the chain even when more candidates are available.
    #[tokio::test]
    async fn retry_stops_after_max_retries_attempts_even_with_more_candidates_available() {
        let touched = Arc::new(Mutex::new(Vec::new()));
        let mut addrs = Vec::new();
        for i in 0..5u32 {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            addrs.push(listener.local_addr().unwrap());
            let touched = touched.clone();
            tokio::spawn(async move {
                if let Ok((_stream, _)) = listener.accept().await {
                    touched.lock().unwrap().push(i);
                    tokio::time::sleep(Duration::from_secs(5)).await;
                }
            });
        }

        let seed_addr = unreachable_addr().await;
        let client = client_with_seeds(vec![seed_addr], seed_addr);
        client.set_max_retries(1); // first attempt + one retry = 2 total

        set_topology(
            &client,
            "my-cache",
            ClusterTopology {
                topology_id: 9,
                servers: addrs
                    .iter()
                    .map(|addr| TopologyServer {
                        host: addr.ip().to_string(),
                        port: addr.port(),
                    })
                    .collect(),
                hash_function_version: 3,
                segment_owners: vec![(0..5u32).collect()],
                resolved_addrs: RwLock::new(StdHashMap::new()),
            },
        );

        let result = client.cache("my-cache").get(b"key").await;

        assert!(matches!(result, Err(Error::Timeout(_))));
        assert_eq!(
            *touched.lock().unwrap(),
            vec![0, 1],
            "only max_retries + 1 candidates should ever be attempted"
        );
    }

    /// Regression test for a review finding on this change:
    /// `attempts_left` used to be computed as `max_retries() + 1`,
    /// which overflows (panics in a debug build, wraps to 0 in
    /// release) when a caller sets `max_retries` to `usize::MAX`
    /// intending effectively unlimited retries; a wrap to 0 would
    /// refuse even the first attempt, the opposite of that intent.
    #[tokio::test]
    async fn max_retries_set_to_usize_max_does_not_overflow_or_refuse_the_first_attempt() {
        let seed_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let seed_addr = seed_listener.local_addr().unwrap();
        let seed_task = tokio::spawn(async move {
            let (mut stream, _) = seed_listener.accept().await.unwrap();
            let (id, opcode) = read_request_opcode(&mut stream).await;
            assert_eq!(opcode, 0x17, "expected a Ping request");
            let mut resp = response_header(id, 0x18, 0x00);
            resp.push(0);
            resp.push(0);
            resp.push(41);
            write_vint(&mut resp, 0);
            stream.write_all(&resp).await.unwrap();
        });

        let client = client_with_seeds(vec![seed_addr], seed_addr);
        client.set_max_retries(usize::MAX);

        client
            .cache("my-cache")
            .ping()
            .await
            .expect("usize::MAX retries must not overflow attempts_left to zero");

        seed_task.await.unwrap();
    }

    /// `docs/adr/0011-retry-policy-and-node-health.md`: a candidate
    /// `node_health` currently quarantines is skipped in favor of the
    /// next one, as long as skipping it still leaves something to try.
    #[tokio::test]
    async fn retry_skips_a_quarantined_candidate_in_favor_of_the_next_one() {
        let touched_quarantined = Arc::new(Mutex::new(false));
        let quarantined_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let quarantined_addr = quarantined_listener.local_addr().unwrap();
        let touched_quarantined_in_task = touched_quarantined.clone();
        tokio::spawn(async move {
            let (mut stream, _) = quarantined_listener.accept().await.unwrap();
            *touched_quarantined_in_task.lock().unwrap() = true;
            let (id, opcode) = read_request_opcode(&mut stream).await;
            assert_eq!(opcode, 0x03, "expected a Get request");
            let _key = read_array(&mut stream).await.unwrap();
            let mut resp = response_header(id, 0x04, 0x00);
            write_array(&mut resp, b"wrong");
            stream.write_all(&resp).await.unwrap();
        });

        let healthy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let healthy_addr = healthy_listener.local_addr().unwrap();
        let healthy_task = tokio::spawn(async move {
            let (mut stream, _) = healthy_listener.accept().await.unwrap();
            let (id, opcode) = read_request_opcode(&mut stream).await;
            assert_eq!(opcode, 0x03, "expected a Get request");
            let _key = read_array(&mut stream).await.unwrap();
            let mut resp = response_header(id, 0x04, 0x00);
            write_array(&mut resp, b"right");
            stream.write_all(&resp).await.unwrap();
        });

        let seed_addr = unreachable_addr().await;
        let client = client_with_seeds(vec![seed_addr], seed_addr);
        client.inner().node_health.mark_failed(quarantined_addr);

        set_topology(
            &client,
            "my-cache",
            ClusterTopology {
                topology_id: 9,
                servers: vec![
                    TopologyServer {
                        host: quarantined_addr.ip().to_string(),
                        port: quarantined_addr.port(),
                    },
                    TopologyServer {
                        host: healthy_addr.ip().to_string(),
                        port: healthy_addr.port(),
                    },
                ],
                hash_function_version: 3,
                segment_owners: vec![vec![0, 1]],
                resolved_addrs: RwLock::new(StdHashMap::new()),
            },
        );

        let result = client
            .cache("my-cache")
            .get(b"key")
            .await
            .expect("get should succeed via the non-quarantined backup");

        assert_eq!(result, Some(b"right".to_vec()));
        assert!(
            !*touched_quarantined.lock().unwrap(),
            "the quarantined primary owner must not be attempted while a healthy candidate is available"
        );

        healthy_task.await.unwrap();
    }

    /// `docs/adr/0011-retry-policy-and-node-health.md`: a topology
    /// update that actually changes the topology id lifts every
    /// quarantine, not just the ones for addresses it lists.
    #[tokio::test]
    async fn topology_update_clears_every_quarantine() {
        let owner_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let owner_addr = owner_listener.local_addr().unwrap();
        let owner_task = tokio::spawn(async move {
            let (mut stream, _) = owner_listener.accept().await.unwrap();
            let (id, opcode) = read_request_opcode(&mut stream).await;
            assert_eq!(opcode, 0x03, "expected a Get request");
            let _key = read_array(&mut stream).await.unwrap();
            let resp = response_header_with_topology(
                id,
                0x04,
                0x02, // KEY_DOES_NOT_EXIST
                &[(&owner_addr.ip().to_string(), owner_addr.port())],
            );
            stream.write_all(&resp).await.unwrap();
        });

        let client = client_with_seeds(vec![owner_addr], owner_addr);
        set_topology(
            &client,
            "my-cache",
            ClusterTopology {
                // Different from `response_header_with_topology`'s
                // hardcoded new id (9), so the update below is a real
                // topology id change.
                topology_id: 1,
                servers: vec![TopologyServer {
                    host: owner_addr.ip().to_string(),
                    port: owner_addr.port(),
                }],
                hash_function_version: 3,
                segment_owners: vec![vec![0]],
                resolved_addrs: RwLock::new(StdHashMap::new()),
            },
        );

        let quarantined = unreachable_addr().await;
        client.inner().node_health.mark_failed(quarantined);
        assert!(client
            .inner()
            .node_health
            .is_quarantined(quarantined, Duration::from_secs(30)));

        client
            .cache("my-cache")
            .get(b"key")
            .await
            .expect("get against the owner");

        assert!(
            !client
                .inner()
                .node_health
                .is_quarantined(quarantined, Duration::from_secs(30)),
            "a topology update that changes the topology id should clear every quarantine"
        );

        owner_task.await.unwrap();
    }

    #[tokio::test]
    async fn ensure_connection_replays_seed_auth_onto_a_newly_opened_pooled_connection() {
        // RFC 4616 PLAIN response for authzid "", authcid "user", password "pass".
        let expected_plain_response = b"\0user\0pass".to_vec();

        let owner_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let owner_addr = owner_listener.local_addr().unwrap();
        let expected_for_owner = expected_plain_response.clone();
        let owner_task = tokio::spawn(async move {
            let (mut stream, _) = owner_listener.accept().await.unwrap();
            serve_plain_auth(&mut stream, &expected_for_owner).await;

            let (id, opcode) = read_request_opcode(&mut stream).await;
            assert_eq!(opcode, 0x03, "expected a Get request");
            let _key = read_array(&mut stream).await.unwrap();
            let resp = response_header(id, 0x04, 0x02); // KEY_DOES_NOT_EXIST
            stream.write_all(&resp).await.unwrap();
        });

        let client = client_with_seeds(vec![owner_addr], owner_addr);
        *client.inner().auth.write().unwrap() = Some(AuthMethod::Plain {
            authzid: String::new(),
            authcid: "user".to_string(),
            password: "pass".to_string(),
        });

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

        let result = client
            .cache("my-cache")
            .get(b"key")
            .await
            .expect("get against owner");
        assert_eq!(result, None);

        owner_task.await.unwrap();
    }

    /// The server sends a topology per cache
    /// (`docs/adr/0040-topology-per-cache.md`): an update that came for
    /// one cache must not route, iterate or set the topology id of
    /// another. Before, one shared topology made `iter` on a local cache
    /// send the segments of a distributed one, and hang (#238).
    #[tokio::test]
    async fn a_topology_update_belongs_to_the_cache_it_came_for() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let seed_addr = listener.local_addr().unwrap();
        let (seen_tx, mut seen_rx) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let seen_tx = seen_tx.clone();
                tokio::spawn(async move {
                    // Each request is a Get: header, then the key.
                    while let Ok(magic) = stream.read_u8().await {
                        assert_eq!(magic, 0xA0);
                        let id = read_vlong(&mut stream).await.unwrap();
                        let _version = stream.read_u8().await.unwrap();
                        let opcode = stream.read_u8().await.unwrap();
                        assert_eq!(opcode, 0x03, "expected a Get request");
                        let cache = read_array(&mut stream).await.unwrap();
                        let _flags = read_vint(&mut stream).await.unwrap();
                        let _intelligence = stream.read_u8().await.unwrap();
                        let topology_id = read_vint(&mut stream).await.unwrap() as i32;
                        crate::wire::skip_media_type(&mut stream).await.unwrap();
                        crate::wire::skip_media_type(&mut stream).await.unwrap();
                        let _params = read_vint(&mut stream).await.unwrap();
                        let _key = read_array(&mut stream).await.unwrap();

                        let cache = String::from_utf8(cache).unwrap();
                        // Only `distributed` has a topology, as a local
                        // cache would not; it is sent until the client
                        // presents its id.
                        let resp = if cache == "distributed" && topology_id != 9 {
                            response_header_with_topology(
                                id,
                                0x04,
                                0x02,
                                &[(&seed_addr.ip().to_string(), seed_addr.port())],
                            )
                        } else {
                            response_header(id, 0x04, 0x02)
                        };
                        seen_tx.send((cache, topology_id)).unwrap();
                        stream.write_all(&resp).await.unwrap();
                    }
                });
            }
        });

        let client = client_with_seeds(vec![seed_addr], seed_addr);
        let distributed = client.cache("distributed");
        let local = client.cache("local");

        distributed.get(b"key").await.expect("first get");
        assert_eq!(
            seen_rx.recv().await.unwrap(),
            ("distributed".to_string(), DEFAULT_TOPOLOGY_ID)
        );
        local.get(b"key").await.expect("get on the other cache");
        assert_eq!(
            seen_rx.recv().await.unwrap(),
            ("local".to_string(), DEFAULT_TOPOLOGY_ID),
            "a new connection for another cache must not send the id of the first"
        );
        distributed.get(b"key").await.expect("second get");
        assert_eq!(
            seen_rx.recv().await.unwrap(),
            ("distributed".to_string(), 9)
        );

        {
            let active = client.inner().active.read().unwrap();
            assert_eq!(active.topologies["distributed"].topology_id, 9);
            assert!(!active.topologies.contains_key("local"));
        }
        assert_eq!(
            client.nodes_and_owned_segments("local").await.unwrap(),
            vec![(seed_addr, None, Vec::new())],
            "a cache without a topology is iterated without a segment filter"
        );
        assert_eq!(
            client
                .nodes_and_owned_segments("distributed")
                .await
                .unwrap(),
            vec![(
                seed_addr,
                Some(TopologyServer {
                    host: seed_addr.ip().to_string(),
                    port: seed_addr.port(),
                }),
                vec![0],
            )]
        );
        assert_eq!(
            client.owner_addr("local", b"key").await.unwrap(),
            (seed_addr, None)
        );
    }

    #[tokio::test]
    async fn record_topology_update_evicts_a_pool_to_a_node_no_longer_listed() {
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
            let _key = read_array(&mut stream).await.unwrap();

            // The new topology drops the owner itself, listing only the
            // seed: the node this connection was opened for has left the
            // cluster.
            let resp = response_header_with_topology(
                id,
                0x04,
                0x02, // KEY_DOES_NOT_EXIST
                &[(&seed_addr.ip().to_string(), seed_addr.port())],
            );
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

        let cache = client.cache("my-cache");
        let result = cache.get(b"key").await.expect("get against owner");
        assert_eq!(result, None);

        assert!(
            !client
                .inner()
                .pools
                .read()
                .unwrap()
                .contains_key(&(owner_addr, "my-cache".to_string())),
            "the owner's pool must be evicted once its node leaves the topology"
        );
        assert_eq!(
            client.inner().active.read().unwrap().topologies["my-cache"].servers,
            vec![TopologyServer {
                host: seed_addr.ip().to_string(),
                port: seed_addr.port(),
            }]
        );

        owner_task.await.unwrap();
    }

    /// `register_proto_schema`'s wire format was confirmed only
    /// "empirically" against a live server
    /// (`docs/adr/0013-remote-query.md`); this is its fake-server
    /// regression coverage: a predefined `application/x-protostream`
    /// media type (id 12) declared for both key and value, both
    /// `WrappedMessage`-wrapped as strings, not sent as raw bytes.
    #[tokio::test]
    async fn register_proto_schema_declares_protostream_and_wraps_key_and_value() {
        let seed_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let seed_addr = seed_listener.local_addr().unwrap();
        let seed_task = tokio::spawn(async move {
            let (mut stream, _) = seed_listener.accept().await.unwrap();

            assert_eq!(
                stream.read_u8().await.unwrap(),
                0xA0,
                "expected a request magic byte"
            );
            let id = read_vlong(&mut stream).await.unwrap();
            let _version = stream.read_u8().await.unwrap();
            let opcode = stream.read_u8().await.unwrap();
            assert_eq!(opcode, 0x01, "expected a Put request");
            let cache_name = read_array(&mut stream).await.unwrap();
            assert_eq!(cache_name, b"___protobuf_metadata");
            let _flags = read_vint(&mut stream).await.unwrap();
            let _intelligence = stream.read_u8().await.unwrap();
            let _topology_id = read_vint(&mut stream).await.unwrap();

            for _ in 0..2 {
                assert_eq!(
                    stream.read_u8().await.unwrap(),
                    1,
                    "expected a predefined media type, not \"none\""
                );
                assert_eq!(
                    read_vint(&mut stream).await.unwrap(),
                    12,
                    "expected application/x-protostream's predefined id"
                );
                assert_eq!(
                    read_vint(&mut stream).await.unwrap(),
                    0,
                    "expected no media type parameters"
                );
            }
            let _additional_params = read_vint(&mut stream).await.unwrap();

            let key = read_array(&mut stream).await.unwrap();
            let _time_units = stream.read_u8().await.unwrap();
            let value = read_array(&mut stream).await.unwrap();
            assert_eq!(
                key,
                wrapped_scalar_bytes(&QueryValue::String("my-schema.proto".to_string()))
            );
            assert_eq!(
                value,
                wrapped_scalar_bytes(&QueryValue::String("message Foo {}".to_string()))
            );

            let resp = response_header(id, 0x02, 0x00);
            stream.write_all(&resp).await.unwrap();
        });

        let client = client_with_seeds(vec![seed_addr], seed_addr);
        client
            .register_proto_schema("my-schema.proto", "message Foo {}")
            .await
            .expect("register_proto_schema should succeed");

        seed_task.await.unwrap();
    }

    /// Reads one `Get` on `___protobuf_metadata`, whose header declares
    /// `application/x-protostream` for key and value, and returns its
    /// message id and key.
    async fn read_metadata_get(stream: &mut tokio::net::TcpStream) -> (u64, Vec<u8>) {
        assert_eq!(stream.read_u8().await.unwrap(), 0xA0);
        let id = read_vlong(stream).await.unwrap();
        let _version = stream.read_u8().await.unwrap();
        assert_eq!(stream.read_u8().await.unwrap(), 0x03, "expected a Get");
        assert_eq!(read_array(stream).await.unwrap(), b"___protobuf_metadata");
        let _flags = read_vint(stream).await.unwrap();
        let _intelligence = stream.read_u8().await.unwrap();
        let _topology_id = read_vint(stream).await.unwrap();
        for _ in 0..2 {
            assert_eq!(stream.read_u8().await.unwrap(), 1);
            assert_eq!(read_vint(stream).await.unwrap(), 12);
            assert_eq!(read_vint(stream).await.unwrap(), 0);
        }
        let _additional_params = read_vint(stream).await.unwrap();
        (id, read_array(stream).await.unwrap())
    }

    /// Serves `Get`s on `___protobuf_metadata` from `entries`, a missing
    /// key answered as not found, until the client hangs up.
    fn serve_metadata(
        listener: TcpListener,
        entries: Vec<(&'static str, Vec<u8>)>,
    ) -> tokio::task::JoinHandle<Vec<String>> {
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut asked = Vec::new();
            loop {
                let mut probe = [0u8; 1];
                if stream.peek(&mut probe).await.unwrap_or(0) == 0 {
                    return asked;
                }
                let (id, key) = read_metadata_get(&mut stream).await;
                let key = match crate::protostream::unwrap(&key).unwrap() {
                    crate::protostream::Wrapped::Scalar(QueryValue::String(key)) => key,
                    other => panic!("unexpected key {other:?}"),
                };
                let resp = match entries.iter().find(|(name, _)| *name == key) {
                    Some((_, value)) => {
                        let mut resp = response_header(id, 0x04, 0x00);
                        write_array(&mut resp, value);
                        resp
                    }
                    None => response_header(id, 0x04, 0x02),
                };
                stream.write_all(&resp).await.unwrap();
                asked.push(key);
            }
        })
    }

    fn wrapped_string(value: &str) -> Vec<u8> {
        wrapped_scalar_bytes(&QueryValue::String(value.to_string()))
    }

    #[tokio::test]
    async fn proto_schema_errors_reads_each_listed_file_and_skips_a_fixed_one() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = serve_metadata(
            listener,
            vec![
                (".errors", wrapped_string("bad.proto\nfixed.proto\n")),
                (
                    "bad.proto.errors",
                    wrapped_string("Syntax error in bad.proto at 2:34: unexpected label: }"),
                ),
            ],
        );

        let client = client_with_seeds(vec![addr], addr);
        let errors = client.proto_schema_errors().await.expect("errors");
        assert_eq!(
            errors,
            vec![crate::client::ProtoSchemaError {
                file: "bad.proto".into(),
                message: "Syntax error in bad.proto at 2:34: unexpected label: }".into(),
            }]
        );
        assert_eq!(
            errors[0].to_string(),
            "bad.proto: Syntax error in bad.proto at 2:34: unexpected label: }"
        );
        drop(client);
        assert_eq!(
            server.await.unwrap(),
            vec![".errors", "bad.proto.errors", "fixed.proto.errors"]
        );
    }

    #[tokio::test]
    async fn proto_schema_errors_is_empty_when_nothing_is_listed() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = serve_metadata(listener, Vec::new());

        let client = client_with_seeds(vec![addr], addr);
        assert_eq!(client.proto_schema_errors().await.expect("errors"), vec![]);
        drop(client);
        assert_eq!(server.await.unwrap(), vec![".errors"]);
    }

    #[tokio::test]
    async fn proto_schema_errors_rejects_a_value_that_is_not_a_string() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let _server = serve_metadata(
            listener,
            vec![(".errors", wrapped_scalar_bytes(&QueryValue::Int32(1)))],
        );

        let client = client_with_seeds(vec![addr], addr);
        assert!(matches!(
            client.proto_schema_errors().await,
            Err(Error::MalformedAdminResponse(_))
        ));
    }

    /// Covers `docs/adr/0010-client-statistics-and-tracing.md`'s
    /// instrumented set end to end: a hit and a miss (`get`), a store
    /// (`put`), a remove (`remove`), and a bulk read with one hit and
    /// one miss (`get_all`), checked against `statistics()`'s final
    /// snapshot. No topology is set, so every call routes straight to
    /// the seed, the same simplification
    /// `contains_key_routes_to_the_computed_owner`'s sibling tests
    /// already rely on elsewhere in this file.
    #[tokio::test]
    async fn statistics_records_hits_misses_stores_and_removes() {
        let seed_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let seed_addr = seed_listener.local_addr().unwrap();
        let seed_task = tokio::spawn(async move {
            let (mut stream, _) = seed_listener.accept().await.unwrap();

            let (id, opcode) = read_request_opcode(&mut stream).await;
            assert_eq!(opcode, 0x03, "expected a Get request (hit)");
            let _key = read_array(&mut stream).await.unwrap();
            let mut resp = response_header(id, 0x04, 0x00);
            write_array(&mut resp, b"value");
            stream.write_all(&resp).await.unwrap();

            let (id, opcode) = read_request_opcode(&mut stream).await;
            assert_eq!(opcode, 0x03, "expected a Get request (miss)");
            let _key = read_array(&mut stream).await.unwrap();
            let resp = response_header(id, 0x04, 0x02); // KEY_DOES_NOT_EXIST
            stream.write_all(&resp).await.unwrap();

            let (id, opcode) = read_request_opcode(&mut stream).await;
            assert_eq!(opcode, 0x01, "expected a Put request");
            let _key = read_array(&mut stream).await.unwrap();
            let _time_units = stream.read_u8().await.unwrap();
            let _value = read_array(&mut stream).await.unwrap();
            let resp = response_header(id, 0x02, 0x00);
            stream.write_all(&resp).await.unwrap();

            let (id, opcode) = read_request_opcode(&mut stream).await;
            assert_eq!(opcode, 0x0B, "expected a Remove request");
            let _key = read_array(&mut stream).await.unwrap();
            let resp = response_header(id, 0x0C, 0x00);
            stream.write_all(&resp).await.unwrap();

            let (id, opcode) = read_request_opcode(&mut stream).await;
            assert_eq!(opcode, 0x2F, "expected a GetAll request");
            let count = read_vint(&mut stream).await.unwrap();
            for _ in 0..count {
                read_array(&mut stream).await.unwrap();
            }
            let mut resp = response_header(id, 0x30, 0x00);
            write_vint(&mut resp, 1); // one entry found
            write_array(&mut resp, b"found-key");
            write_array(&mut resp, b"found-value");
            stream.write_all(&resp).await.unwrap();
        });

        let client = client_with_seeds(vec![seed_addr], seed_addr);
        let cache = client.cache("my-cache");

        assert_eq!(
            cache.get(b"hit-key").await.expect("get"),
            Some(b"value".to_vec())
        );
        assert_eq!(cache.get(b"miss-key").await.expect("get"), None);
        cache
            .put(b"key", b"value", Expiration::Default, Expiration::Default)
            .await
            .expect("put");
        cache.remove(b"key").await.expect("remove");
        cache
            .get_all([b"found-key".as_slice(), b"missing-key".as_slice()])
            .await
            .expect("get_all");

        let stats = cache.statistics();
        assert_eq!(stats.remote_hits, 2, "one from get, one from get_all");
        assert_eq!(stats.remote_misses, 2, "one from get, one from get_all");
        assert_eq!(stats.remote_stores, 1);
        assert_eq!(stats.remote_removes, 1);

        seed_task.await.unwrap();
    }

    /// Regression test for a review finding: `get_all` must count hits
    /// and misses per *requested* key, not per unique key the server
    /// found. Requesting the same existing key twice must record two
    /// hits, not one hit and one miss, which `found.len()` alone would
    /// have given (a `HashMap` only ever reports a key once).
    #[tokio::test]
    async fn statistics_counts_get_all_hits_per_requested_key_not_per_unique_key_found() {
        let seed_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let seed_addr = seed_listener.local_addr().unwrap();
        let seed_task = tokio::spawn(async move {
            let (mut stream, _) = seed_listener.accept().await.unwrap();

            let (id, opcode) = read_request_opcode(&mut stream).await;
            assert_eq!(opcode, 0x2F, "expected a GetAll request");
            let count = read_vint(&mut stream).await.unwrap();
            assert_eq!(count, 2, "the duplicate key must still be sent twice");
            for _ in 0..count {
                read_array(&mut stream).await.unwrap();
            }
            let mut resp = response_header(id, 0x30, 0x00);
            write_vint(&mut resp, 1); // one unique entry found
            write_array(&mut resp, b"dup-key");
            write_array(&mut resp, b"value");
            stream.write_all(&resp).await.unwrap();
        });

        let client = client_with_seeds(vec![seed_addr], seed_addr);
        let cache = client.cache("my-cache");

        cache
            .get_all([b"dup-key".as_slice(), b"dup-key".as_slice()])
            .await
            .expect("get_all");

        let stats = cache.statistics();
        assert_eq!(
            stats.remote_hits, 2,
            "both requests for the found key must count"
        );
        assert_eq!(stats.remote_misses, 0);

        seed_task.await.unwrap();
    }

    /// `contains_key`/`ping`/`size`/`clear`/`stats` are explicitly not
    /// instrumented by the Java client either (see the ADR); confirms
    /// this client matches that exactly instead of silently
    /// instrumenting more than intended.
    #[tokio::test]
    async fn statistics_does_not_record_uninstrumented_operations() {
        let seed_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let seed_addr = seed_listener.local_addr().unwrap();
        let seed_task = tokio::spawn(async move {
            let (mut stream, _) = seed_listener.accept().await.unwrap();

            let (id, opcode) = read_request_opcode(&mut stream).await;
            assert_eq!(opcode, 0x0F, "expected a ContainsKey request");
            let _key = read_array(&mut stream).await.unwrap();
            let resp = response_header(id, 0x10, 0x02); // KEY_DOES_NOT_EXIST
            stream.write_all(&resp).await.unwrap();

            let (id, opcode) = read_request_opcode(&mut stream).await;
            assert_eq!(opcode, 0x17, "expected a Ping request");
            let mut resp = response_header(id, 0x18, 0x00);
            resp.push(0);
            resp.push(0);
            resp.push(41);
            write_vint(&mut resp, 0);
            stream.write_all(&resp).await.unwrap();

            let (id, opcode) = read_request_opcode(&mut stream).await;
            assert_eq!(opcode, 0x29, "expected a Size request");
            let mut resp = response_header(id, 0x2A, 0x00);
            write_vint(&mut resp, 0);
            stream.write_all(&resp).await.unwrap();

            let (id, opcode) = read_request_opcode(&mut stream).await;
            assert_eq!(opcode, 0x13, "expected a Clear request");
            let resp = response_header(id, 0x14, 0x00);
            stream.write_all(&resp).await.unwrap();

            let (id, opcode) = read_request_opcode(&mut stream).await;
            assert_eq!(opcode, 0x15, "expected a Stats request");
            let mut resp = response_header(id, 0x16, 0x00);
            write_vint(&mut resp, 0);
            stream.write_all(&resp).await.unwrap();
        });

        let client = client_with_seeds(vec![seed_addr], seed_addr);
        let cache = client.cache("my-cache");

        cache.contains_key(b"key").await.expect("contains_key");
        cache.ping().await.expect("ping");
        cache.size().await.expect("size");
        cache.clear().await.expect("clear");
        cache.stats().await.expect("stats");

        // Every counter must still be zero; `time_since_reset` is not
        // compared against `ClientStatistics::default()` here, since
        // it legitimately ticks up from this cache's first access
        // onward, reset or not.
        let stats = cache.statistics();
        assert_eq!(stats.remote_hits, 0);
        assert_eq!(stats.remote_misses, 0);
        assert_eq!(stats.average_remote_read_time, Duration::ZERO);
        assert_eq!(stats.remote_stores, 0);
        assert_eq!(stats.average_remote_store_time, Duration::ZERO);
        assert_eq!(stats.remote_removes, 0);
        assert_eq!(stats.average_remote_remove_time, Duration::ZERO);

        seed_task.await.unwrap();
    }

    /// A failed operation (a timeout here) must not be counted: it
    /// measures the cost of an operation that worked, not one that
    /// failed trying.
    #[tokio::test]
    async fn statistics_does_not_record_a_failed_operation() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (_stream, _) = listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_secs(5)).await;
        });

        let client = client_with_seeds_and_timeout(vec![addr], addr, Duration::from_millis(100));
        let cache = client.cache("my-cache");

        let result = cache.get(b"key").await;
        assert!(matches!(result, Err(Error::Timeout(_))));

        let stats = cache.statistics();
        assert_eq!(stats.remote_hits, 0);
        assert_eq!(stats.remote_misses, 0);
        assert_eq!(stats.average_remote_read_time, Duration::ZERO);
    }

    #[tokio::test]
    async fn reset_statistics_zeroes_counts() {
        let seed_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let seed_addr = seed_listener.local_addr().unwrap();
        let seed_task = tokio::spawn(async move {
            let (mut stream, _) = seed_listener.accept().await.unwrap();
            let (id, opcode) = read_request_opcode(&mut stream).await;
            assert_eq!(opcode, 0x03, "expected a Get request");
            let _key = read_array(&mut stream).await.unwrap();
            let resp = response_header(id, 0x04, 0x02);
            stream.write_all(&resp).await.unwrap();
        });

        let client = client_with_seeds(vec![seed_addr], seed_addr);
        let cache = client.cache("my-cache");
        cache.get(b"key").await.expect("get");
        assert_eq!(cache.statistics().remote_misses, 1);

        cache.reset_statistics();
        let stats = cache.statistics();
        assert_eq!(stats.remote_misses, 0);
        assert_eq!(stats.remote_hits, 0);
        assert!(
            stats.time_since_reset < Duration::from_secs(1),
            "reset_statistics should have restarted the clock just now"
        );

        seed_task.await.unwrap();
    }

    /// A minimal `tracing::Subscriber` that just records, for every
    /// span opened, its name and the names of the fields it declared
    /// (not their values: `Attributes` exposes those lazily through a
    /// visitor this test has no need to implement, since confirming
    /// which fields exist is already enough to prove `skip(..)` left
    /// `key`/`value`/`conn`/`op` itself out), and the name of every
    /// event recorded. No extra dependency: everything here comes
    /// from the `tracing` crate this PR already added, not a test-only
    /// mocking crate.
    #[derive(Default)]
    struct RecordingSubscriber {
        spans: Mutex<Vec<(&'static str, Vec<&'static str>)>>,
        events: Mutex<Vec<&'static str>>,
    }

    impl tracing::Subscriber for RecordingSubscriber {
        fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
            true
        }

        fn new_span(&self, attrs: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            let fields = attrs.metadata().fields().iter().map(|f| f.name()).collect();
            self.spans
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .push((attrs.metadata().name(), fields));
            tracing::span::Id::from_u64(1)
        }

        fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}

        fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}

        fn event(&self, event: &tracing::Event<'_>) {
            self.events
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .push(event.metadata().name());
        }

        fn enter(&self, _span: &tracing::span::Id) {}

        fn exit(&self, _span: &tracing::span::Id) {}
    }

    static GLOBAL_TRACING_DEFAULT_INIT: std::sync::Once = std::sync::Once::new();

    /// Installs a permanently-`enabled()` `RecordingSubscriber` (its
    /// own recorded spans/events are never read back; only its
    /// `enabled() -> true` matters here, so there is no need for a
    /// second, otherwise-identical subscriber type just for this) as
    /// tracing's *global* default, then rebuilds the interest cache,
    /// both exactly once for the whole test binary: every call after
    /// the first is a complete no-op, `Once` guarantees that.
    ///
    /// `tracing`'s per-callsite interest cache is global for the
    /// whole test binary, not scoped to a subscriber or a thread:
    /// without this, whichever test anywhere in this binary (tracing-
    /// aware or not, since dozens of other tests in this very module
    /// call `cache.get()`/`put()`/... with no subscriber installed at
    /// all) happens to be the first, on whatever thread, to touch the
    /// `hotrod_operation` callsite decides, for the rest of the
    /// process, whether that callsite is ever dispatched to any
    /// subscriber again at all, including a `set_default` override a
    /// later test installs on its own thread: once cached `never()`,
    /// a thread-local override does not get consulted at all, which
    /// is exactly the flake a version of this test without this fix
    /// hit under the test harness's default parallel execution. A
    /// global default that is always `enabled()` keeps that cached
    /// interest at `sometimes()` instead, so each later occurrence
    /// still asks `Dispatch::current()` fresh, which a `set_default`
    /// guard correctly overrides on its own thread regardless of what
    /// any other concurrent thread is doing. The rebuild only needs
    /// to run once, right after the install it is paired with inside
    /// the same `call_once` closure: by the time that closure returns
    /// to any caller, `Once`'s own happens-before guarantee means the
    /// global default is already visible process-wide, closing the
    /// one race window (a callsite lazily registered by an unrelated,
    /// concurrently-running test while this closure is still running)
    /// that rebuild exists to correct; nothing a later call to this
    /// function could still be racing against. Call this before
    /// installing a thread-local `set_default` override, in every
    /// test that asserts on captured spans/events.
    fn ensure_global_tracing_default() {
        GLOBAL_TRACING_DEFAULT_INIT.call_once(|| {
            // Already-set is fine (e.g. a future caller after some
            // other mechanism won the race to set a global default):
            // this function's whole point is achieved either way, an
            // always-enabled global default now exists.
            let _ = tracing::subscriber::set_global_default(RecordingSubscriber::default());
            tracing::callsite::rebuild_interest_cache();
        });
    }

    /// Covers `docs/adr/0010-client-statistics-and-tracing.md`'s part
    /// 2: a dispatched operation must open exactly one
    /// `hotrod_operation` span, with exactly the field set
    /// `cache`/`op`/`duration_us`, no more and no less. Checking the
    /// full set rather than a blocklist of forbidden names is what
    /// makes this a real proof that
    /// `#[tracing::instrument(skip(self, conn, op), ...)]` is doing
    /// its job: `self`/`conn`/`op` are this function's only other
    /// parameters, and `op` in particular carries the operation's raw
    /// key and value bytes directly, so either one being
    /// auto-captured instead of skipped would show up here as a
    /// fourth field, caught regardless of what that field happened to
    /// be named.
    #[tokio::test]
    async fn run_and_record_opens_a_span_naming_the_operation_without_key_or_value_fields() {
        let seed_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let seed_addr = seed_listener.local_addr().unwrap();
        let seed_task = tokio::spawn(async move {
            let (mut stream, _) = seed_listener.accept().await.unwrap();
            let (id, opcode) = read_request_opcode(&mut stream).await;
            assert_eq!(opcode, 0x03, "expected a Get request");
            let _key = read_array(&mut stream).await.unwrap();
            let mut resp = response_header(id, 0x04, 0x00);
            write_array(&mut resp, b"value");
            stream.write_all(&resp).await.unwrap();
        });

        ensure_global_tracing_default();
        let subscriber = Arc::new(RecordingSubscriber::default());
        let _default_guard = tracing::subscriber::set_default(subscriber.clone());

        let client = client_with_seeds(vec![seed_addr], seed_addr);
        let cache = client.cache("my-cache");
        cache.get(b"super-secret-key").await.expect("get");

        {
            let spans = subscriber.spans.lock().unwrap();
            assert_eq!(spans.len(), 1, "exactly one span per dispatched operation");
            let (name, fields) = &spans[0];
            assert_eq!(*name, "hotrod_operation");
            // The exact field set, not just a blocklist: `run_and_record`'s
            // only parameters are `self`, `conn` and `op`, so a field
            // literally named "key" or "value" could never appear
            // regardless of whether `skip(..)` is correct, and checking
            // for their absence alone would prove nothing. Asserting the
            // full set instead also catches `self`/`conn` ever being
            // auto-captured, which `skip(..)` is what actually prevents.
            let mut sorted_fields = fields.clone();
            sorted_fields.sort_unstable();
            assert_eq!(sorted_fields, ["cache", "duration_us", "op"]);
        }

        seed_task.await.unwrap();
    }

    /// Same span, but on a failed dispatch: `#[instrument(err(level =
    /// "warn"))]` must still emit an event (so a `tracing` subscriber
    /// sees the failure, at `WARN` rather than the macro's `ERROR`
    /// default), without this test needing to inspect the error's own
    /// content or the event's level.
    #[tokio::test]
    async fn run_and_record_emits_an_error_event_on_a_failed_operation() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (_stream, _) = listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_secs(5)).await;
        });

        ensure_global_tracing_default();
        let subscriber = Arc::new(RecordingSubscriber::default());
        let _default_guard = tracing::subscriber::set_default(subscriber.clone());

        let client = client_with_seeds_and_timeout(vec![addr], addr, Duration::from_millis(100));
        let cache = client.cache("my-cache");
        let result = cache.get(b"key").await;
        assert!(matches!(result, Err(Error::Timeout(_))));

        assert!(
            !subscriber.events.lock().unwrap().is_empty(),
            "a failed operation must still emit an error event"
        );
    }

    /// Reads one request like `read_request_opcode`, but returns its
    /// flags too, and consumes the body of a put, replace or remove.
    async fn read_flagged_request(stream: &mut tokio::net::TcpStream) -> (u64, u8, u32) {
        assert_eq!(stream.read_u8().await.unwrap(), 0xA0);
        let message_id = read_vlong(stream).await.unwrap();
        let _version = stream.read_u8().await.unwrap();
        let opcode = stream.read_u8().await.unwrap();
        let _cache_name = read_array(stream).await.unwrap();
        let flags = read_vint(stream).await.unwrap();
        let _intelligence = stream.read_u8().await.unwrap();
        let _topology_id = read_vint(stream).await.unwrap();
        crate::wire::skip_media_type(stream).await.unwrap();
        crate::wire::skip_media_type(stream).await.unwrap();
        let _additional_params = read_vint(stream).await.unwrap();
        let _key = read_array(stream).await.unwrap();
        if opcode != 0x0B {
            // Default lifespan and max idle: one byte, no durations.
            let _expiration = stream.read_u8().await.unwrap();
            let _value = read_array(stream).await.unwrap();
        }
        (message_id, opcode, flags)
    }

    #[tokio::test]
    async fn flags_go_with_a_handle_and_never_stay_on_the_pooled_connection() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let server_seen = seen.clone();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            for _ in 0..4 {
                let (id, opcode, flags) = read_flagged_request(&mut stream).await;
                server_seen.lock().unwrap().push((opcode, flags));
                let resp = match opcode {
                    // get_and_put: success with the previous value, an
                    // immortal entry, version 7.
                    0x01 if flags & 0x01 != 0 => {
                        let mut resp = response_header(id, 0x02, 0x03);
                        resp.push(0x03);
                        resp.extend_from_slice(&7u64.to_be_bytes());
                        write_array(&mut resp, b"old");
                        resp
                    }
                    0x01 => response_header(id, 0x02, 0x00),
                    // get_and_replace on an absent key.
                    0x07 => response_header(id, 0x08, 0x01),
                    // get_and_remove on an absent key.
                    0x0B => response_header(id, 0x0C, 0x02),
                    other => panic!("unexpected opcode {other:#x}"),
                };
                stream.write_all(&resp).await.unwrap();
            }
        });

        let cache = client_with_seeds(vec![addr], addr).cache("my-cache");
        let flagged = cache.with_flags(Flags::SKIP_LISTENER_NOTIFICATION | Flags::SKIP_CACHE_LOAD);
        assert_eq!(cache.flags(), Flags::NONE);

        let previous = flagged
            .get_and_put(b"k", b"new", Expiration::Default, Expiration::Default)
            .await
            .unwrap();
        assert_eq!(previous.as_deref(), Some(&b"old"[..]));
        cache
            .put(b"k", b"v", Expiration::Default, Expiration::Default)
            .await
            .unwrap();
        let replaced = flagged
            .get_and_replace(b"k", b"v", Expiration::Default, Expiration::Default)
            .await
            .unwrap();
        assert_eq!(replaced, None);
        assert_eq!(cache.get_and_remove(b"k").await.unwrap(), None);

        // FORCE_RETURN_VALUE is 0x01, SKIP_CACHE_LOAD 0x08 and
        // SKIP_LISTENER_NOTIFICATION 0x20.
        assert_eq!(
            *seen.lock().unwrap(),
            [(0x01, 0x29), (0x01, 0x00), (0x07, 0x29), (0x0B, 0x01)]
        );
    }
}
