# Roadmap proposal

This document is a proposal, not a decision. It is a candidate ordering
for the open issues, based on an external review of the current `main`
against the Hot Rod protocol spec and the official Java and Go clients.
Individual items still go through this project's Analyze/Propose/Resolve
workflow before any code is written; this file exists so
that step starts from a shared picture of the whole gap instead of one
issue at a time. It groups the open issues by theme rather than listing
them as one flat queue, but the ordering within and across themes is
still the thing that changes as work lands; the issue numbers and ADRs
linked throughout are the ground truth, not the prose around them.

## Where the project stands

`hotrod-protocol` is closer to a well-built protocol core than to a
complete client. It already has connection-level correctness that
matters for a binary protocol: typed errors instead of generic I/O
failures, allocation limits on every server-declared length
(`Error::DeclaredLengthTooLarge`, `MAX_BULK_ENTRIES`), bounded varint
decoding (`Error::MalformedVarint`), and connection poisoning so a
cancelled operation can never leave a later read misaligned with the
wire. `HotRodClient` adds real topology tracking and hash-aware
routing, not just a TCP client that happens to also parse Hot Rod
frames.

The gap is everything a production deployment expects around that core:
TLS was the first piece (`docs/adr/0004-tls-support.md`, #46). Connection
pooling and concurrent dispatch followed
(`docs/adr/0005-connection-pooling-and-client-cache-split.md`, #77), then
client listeners (`docs/adr/0006-client-listeners.md`, #4) and near
caching (`docs/adr/0007-near-caching.md`, #5), released together as
v0.5.0. Streaming (`docs/adr/0008-streaming.md`, #52), server-side
iteration (`docs/adr/0009-server-side-iteration.md`, #53) and client
statistics and tracing
(`docs/adr/0010-client-statistics-and-tracing.md`, #54) are done too.
Every theme below is now done as well: typed serialization and
remote query, remote administration, distributed counters, multimap
cache, multi-cluster failover and transactions. The PHP bridge is
done too: the `infinispan` extension (`php-ext/`, ADRs 0031 to 0033)
exposes all of it apart from server-side listener filters and
converters, and the framework integrations below build on it.

## The structural change that gated the rest (done, #77)

`HotRodCluster` used to take `&mut self` on every method, so one
instance serialized every operation, even ones that route to different
nodes. `HotRodClient`/`RemoteCache` (ADR 0005) replaced it: the client
holds a bounded pool of connections per `(node, cache)` pair and every
`RemoteCache` operation takes `&self`, so independent operations,
including ones against the same node, run concurrently. The shape that
shipped:

```
HotRodClient
    |
    +-- topology manager
    +-- connection pools (one per (node, cache) pair)
    +-- router (segment owner -> pool)
    +-- authentication, TLS config
    |
RemoteCache (one per named cache, borrowed from HotRodClient)
    |
    +-- get / put / remove / bulk / listen / near_cache / ...
```

`HotRodConnection` kept its role as the single, sequential connection
type; the pool holds several of them per node instead of `HotRodCluster`
holding exactly one per node. TLS, listeners, near caching, streaming
and multi-cluster failover all assume a client that can hold several
live connections and dispatch to them concurrently, so this needed to
land before those features, not alongside the last one that ran into it.

## Themes

Seven P0/P1 items gated everything else: pooling (#77), the
multi-node CI fixture (#78), client listeners (#4), near caching
(#5), streaming (#52), server-side iteration (#53) and client
statistics and tracing (#54). All seven are done, and so is every
other item each theme below marks `(done)`: fuzzing, retry policy and
node health tracking (#97), the serialization abstraction (#99),
remote query (#50), remote administration (#55), distributed
counters (#49), multimap cache (#48) and multi-cluster failover
(#56). All five themes below are now fully done.

### Large data access

Both items in this theme are done.

* ~~Streaming (#52, GetStream/PutStream)~~ (done). Values no longer
  have to be fully buffered in memory: `RemoteCache::get_stream`/
  `put_stream`/`put_stream_if_absent`/`replace_stream_with_version`
  read or write one in chunks, pinned to the one pooled connection
  that opened the stream, per `docs/adr/0008-streaming.md`.
* ~~Server-side iteration (#53, retrieveEntries/keySet/entrySet/
  values)~~ (done). `RemoteCache::iter`/`iter_with` walk a whole cache
  without the caller already knowing its keys, needed for export,
  migration and cache inspection tooling. On a cluster, opens one
  cursor per owning node, sequentially; see
  `docs/adr/0009-server-side-iteration.md` for why that trade was made
  over the Java client's concurrent fan-out.

### Reliability and observability

Every item in this theme is done.

* ~~Client statistics (#54, part 1 of 2)~~ (done). `RemoteCache::
  statistics`/`reset_statistics`, `NearCachedCache::
  near_cache_statistics`, `HotRodClient::pool_statistics`; see
  `docs/adr/0010-client-statistics-and-tracing.md`.
* ~~Tracing (#54, part 2 of 2)~~ (done). A `tracing` span per
  dispatched operation, at the same point the statistics above are
  recorded, per the same ADR. Deliberately not cross-process trace
  propagation to the server (what the Java client itself calls
  "telemetry"): that is a bigger, separate feature, left for its own
  proposal if it turns out to matter.
* ~~Retry policy, node health tracking and circuit breaking (#97)~~
  (done). `RemoteCache`'s retry chain now tries the primary owner,
  then each backup owner, then the active seed, then every other
  configured seed, bounded by a configurable `max_retries` (default
  3, matching the Java client); a new TTL-based `NodeHealth` circuit
  breaker (`HotRodClient::server_failure_timeout`) skips a node that
  failed recently instead of paying its full timeout again. See
  `docs/adr/0011-retry-policy-and-node-health.md`: pinned against the
  Java client's own source, it turned out the reference client does
  not special-case conditional operations under retry either, so this
  phase mirrors that instead of inventing a stricter policy.
* ~~Fuzzing the wire parsers~~ (done). `fuzz/` (`cargo-fuzz`, dev-only,
  never part of the normal build or CI) covers `read_vint`/
  `read_vlong`, `read_array`/`read_string`/`read_string_map`,
  `read_topology_update`, `read_response_header`, and the SCRAM/DIGEST
  challenge parsers; see `fuzz/README.md`.

### Typed data

Both items in this theme are done.

* ~~Serialization abstraction (#99)~~ (done). `Marshaller` (an
  associated-type trait, `marshall.rs`) plus `TypedCache`
  (`typed_cache.rs`), a typed façade that wraps the existing
  byte-oriented `RemoteCache` via `Deref`, the same pattern
  `NearCachedCache` already uses. Ships with two dependency-free
  marshallers (`BytesMarshaller`, `Utf8Marshaller`); see
  `docs/adr/0012-serialization-abstraction.md` for why a `serde_json`
  or Protobuf one is left for a separate proposal instead.
* ~~Remote query, Ickle/Protobuf (#50)~~ (done). `RemoteCache::query`
  runs an Ickle query with named parameters, offset/limit, returning
  whole entities or projected columns; `HotRodClient::register_proto_schema`
  registers a `.proto` schema with the server. The query operation's
  own envelope (`QueryRequest`/`QueryResponse`, a small fixed Protobuf
  schema Infinispan itself defines, not the caller's own data) is
  hand-encoded, no new dependency; a caller's own entity bytes inside
  a result stay opaque, decoded by their own `Marshaller`. See
  `docs/adr/0013-remote-query.md`, including a real, live-server-only
  gap the initial research missed: making a caller's own writes
  queryable needs their cache configured for protostream encoding
  server-side, not something this phase negotiates per request.
  `Query::execute_statement` (#108) runs DELETE/UPDATE Ickle
  statements, confirmed against the Java client's own source to be
  the same wire round trip as `execute`, with `hitCountAccuracy`
  forced to 1 and the affected-row count read back from `hit_count`.
  `TypedCache::query` (#111) unmarshals whole-entity rows through the
  cache's own value marshaller; a projected column passes through
  unchanged, since it is already scalar-typed by the wire format. See
  `docs/adr/0023-typed-remote-query-and-multimap.md`.
  `Query::stream`/`TypedQuery::stream` (#109) page through a large
  result set instead of buffering it all in one `QueryResult`: there
  is no server-side cursor for query results on this wire, confirmed
  against the Java client's own source, so this repeats the request
  with an advancing `start_offset` by hand, the same pagination the
  Java client leaves entirely to its own callers. See
  `docs/adr/0024-remote-query-streaming.md`.
  The protocol's JSON media-type variant (#110) is decided against:
  confirmed against the server's own source that it would need a
  second, parallel encoder and decoder for `QueryRequest`/
  `QueryResponse`, not a flag on the existing Protobuf path, and no
  caller needs it today. See the addendum in
  `docs/adr/0013-remote-query.md`.

### High availability

Every item in this theme is done.

* ~~Multi-cluster failover (#56)~~ (done). `HotRodClient::add_cluster`/
  `switch_to_cluster`/`active_cluster_name` configure and move
  between alternate clusters; every operation also fails over to a
  live alternate automatically once every seed of the active cluster
  becomes unreachable, reusing the retry chain from
  `docs/adr/0011-retry-policy-and-node-health.md`. Entirely
  client-side, no new opcodes. See
  `docs/adr/0017-multi-cluster-failover.md`.
* ~~Multi-cluster failover: listener/near cache termination and pool
  draining (#115)~~ (done). A switch now bumps a generation counter
  any registered `CacheListener` (raw, or inside a `NearCachedCache`)
  watches, terminating it instead of leaving it to silently trust an
  invalidation feed that no longer has anything to do with the
  cluster this client now routes against; the old cluster's own
  connection pools are drained the same way. See
  `docs/adr/0019-multicluster-listener-and-pool-cleanup.md`.
* ~~Multi-cluster failover: proactive switch-back (#117)~~ (done). A
  background monitor, started only after a real automatic failover
  (never after a manual `switch_to_cluster`), keeps retrying the
  abandoned cluster at `switch_back_check_interval` (60s by default,
  configurable, `None` disables it) until it responds again, then
  switches back on its own. See
  `docs/adr/0020-multicluster-proactive-switch-back.md`.
* ~~Multi-cluster failover: per-cluster authentication and TLS
  overrides (#114)~~ (done). `HotRodClient::authenticate_plain_for_cluster`
  and its `scram`/`digest`/`oauthbearer` siblings, plus
  `set_cluster_tls`, override a configured cluster's own credentials
  and TLS independently of this client's global defaults, which a
  cluster with no override still falls back to unchanged. Deliberately
  scoped to auth and TLS only, not `ClientIntelligence` (not
  configurable even globally in this crate, no stated use case). See
  `docs/adr/0021-multicluster-per-cluster-auth-and-tls.md`.

### Specialized data structures and administration

Every item in this theme is done. Each had its own dedicated Hot Rod
operations, independent of `RemoteCache` and of each other; small
individual surfaces.

* ~~Multimap cache (#48)~~ (done). `HotRodClient::multimap_cache(name,
  supports_duplicates)` returns a `MultimapCache` where each key maps
  to a collection of values instead of one. Not a special cache type
  server-side: an ordinary cache, reached through its own nine
  opcodes. See `docs/adr/0016-multimap-cache.md`.
  `MultimapCache::typed` (#111) wraps it the same way
  `RemoteCache::typed` does, mirroring `TypedCache`'s own shape. See
  `docs/adr/0023-typed-remote-query-and-multimap.md`.
* ~~Distributed counters (#49)~~ (done). `HotRodClient::counters()`
  defines, inspects and lists strong (atomic, optionally bounded) and
  weak (cheaper, non-atomic) counters. Every operation goes to the
  seed rather than hash-routed by counter name like the Java client
  does for strong counters, a deliberate simplification (correctness
  unaffected, a cluster deployment pays an extra hop the Java client
  would not). See `docs/adr/0015-distributed-counters.md`.
  `StrongCounter::listen`/`WeakCounter::listen` (#113) register a
  value-change listener on a dedicated connection, mirroring
  `RemoteCache::listen`'s own shape (ADR 0006). See
  `docs/adr/0022-distributed-counter-listeners.md`.
* ~~Remote administration (#55)~~ (done). `HotRodClient::administration()`
  creates, removes and lists caches
  (`create_cache`/`get_or_create_cache`/`remove_cache`/`cache_names`),
  with `AdminFlag::Volatile`/`AdminFlag::Update`. No dedicated
  administration opcodes: built on the same generic named-task
  mechanism (`EXEC_REQUEST`/`EXEC_RESPONSE`) the Java client itself
  uses for this. See `docs/adr/0014-remote-administration.md`.
  `reindex_cache`/`update_index_schema`/`update_configuration_attribute`/
  `assign_alias`/`create_template`/`remove_template` (#112) round out
  every confirmed-real `@@cache@...`/`@@template@...` task on the same
  primitive, with no new opcode.
* ~~Remote task execution (#51)~~ (done). `RemoteCache::execute`/
  `execute_near` invoke an arbitrary user-defined server-side task,
  the same `EXEC_REQUEST`/`EXEC_RESPONSE` mechanism remote
  administration already uses, confirmed against the Java client's
  own source to differ only in declaring the cache's real name
  instead of an empty one. Params and the result stay raw bytes; no
  `TypedCache::execute` in this phase, since neither maps cleanly onto
  `TypedCache`'s key/value marshallers. See
  `docs/adr/0025-remote-task-execution.md`.

### Transactions

Every item in this theme is done.

* ~~Transaction support (#47)~~ (done). `RemoteCache::begin_transaction`
  returns a `Transaction` (`get`/`put`/`remove`/`commit`/`rollback`):
  local, optimistic, one-phase commit against `NON_XA`-configured
  caches. Real XA (two-phase commit, recovery, an external
  coordinator) is deliberately out of scope for this phase; see
  `docs/adr/0018-transactions-non-xa-one-phase.md` for why one-phase
  commit loses nothing for the single-resource case this client can
  actually construct.

### Deferred

* **GSSAPI authentication (#9).** Already deferred: needs a system
  Kerberos library, which conflicts with this project's preference for
  no new system dependencies (the same reasoning ADR 0002 used to
  defer it originally).

This intentionally does not try to move on everything at once. Each
theme, and each item within one, lands after what it depends on, not
in parallel with it.

## Near cache: known gaps

The near cache (#5, `docs/adr/0007-near-caching.md`) is bounded and
LRU-evicted today (`NearCacheOptions::max_entries`), invalidated through
a listener with a documented fail-safe if that listener dies. What the
ADR explicitly left out, in order of how much it costs in practice:

* ~~No per-entry `lifespan`/`max_idle` tracking~~ (done). A cached
  entry now carries its own local deadline (the earlier of
  `created + lifespan` and `last_used + max_idle`, from
  `get_with_version`), and a lookup past it is treated as a miss
  rather than served until an `Expired` event removes it. Still
  one-directional: a local hit never refreshes `max_idle`
  server-side, by design; see the addendum in
  `docs/adr/0007-near-caching.md`.
* The race-closing generation counter is store-wide, not per key, so
  heavy concurrent writes to unrelated keys can push the local hit rate
  well below normal. A bounded per-key tombstone (reusing the same LRU
  eviction already in `LruStore`) would fix this without reopening the
  unbounded-growth problem a naive per-key scheme would have.
* No in-flight request coalescing: concurrent `get` misses on the same
  key each run their own independent fetch instead of sharing one.
* No bloom-filter support (the Java client's `addNearCacheListener`
  traffic optimization): without it, this client's listener receives
  invalidation for every key that changes in the whole remote cache,
  not just the ones it has cached, and filters client-side instead.
* ~~No hit/miss/invalidation statistics~~ (done, #54).
  `NearCachedCache::near_cache_statistics` reports hits, misses,
  invalidations and current local size.

None of these block the themes above; revisit if real usage shows one
of them actually costing something, rather than preemptively.

## PHP: not just a wrapper

The PHP bridge is where this project can be more than "one more Hot Rod
client." The recommendation was to design it around three integrations
that make it easy to adopt inside existing PHP frameworks, rather than
mirroring the Rust API method by method. All three are done, in three
Composer packages that sit on the extension:

* ~~A `Psr\SimpleCache\CacheInterface` (PSR-16) implementation~~
  (done), with a PSR-6 pool next to it, in
  [`marciopaiva/infinispan-psr`](https://github.com/marciopaiva/infinispan-psr),
  which needs no framework.
  [`marciopaiva/infinispan-laravel`](https://github.com/marciopaiva/infinispan-laravel)
  builds on it for its cache store.
* ~~A Symfony Cache adapter~~ (done), in
  [`marciopaiva/infinispan-symfony`](https://github.com/marciopaiva/infinispan-symfony),
  with a session handler, a lock store and a bundle that wires them.
* ~~A PHP session handler~~ (done), as the Laravel session driver and
  the Symfony session handler. Both map the session lifetime onto the
  entry's lifespan. `infinispan-psr` has a plain
  `session_set_save_handler` handler for applications without a
  framework.

The extension also brought the rest of the client to PHP: listeners as
a blocking poll and a near cache that drains its invalidations before
every read (ADR 0033), plus transactions, iteration, streaming, query,
counters and multimaps (ADR 0032). Prebuilt binaries install with PIE
on Linux, thread-safe ones included for FrankenPHP (ADR 0034), and on
macOS (ADR 0035). Windows is out of scope (ADR 0031).

Async Rust does not need to become async PHP: the extension can run
Tokio internally while exposing a synchronous PHP API, the same way any
other PHP extension hides its own I/O model. `getAsync`-style APIs are
explicitly out of scope for the first PHP milestone.

It came after every theme above on purpose: building it against
transport, event and serialization layers that were still moving would
have meant redoing it.

## Guiding principles

A few things this project has actually done repeatedly, worth stating
once instead of re-discovering per phase:

* **Cancellation is part of correctness, not an edge case.**
  `HotRodConnection` poisons itself before writing a request and clears
  the mark only once the response is read in full; `CacheListener` does
  the same around each event frame; `NearCachedCache::invalidate_after`
  invalidates from a guard's `Drop` specifically so a cancelled caller
  cannot skip it. Any new operation that holds state across an
  `.await` needs the same question asked of it: what does a future
  dropped mid-flight leave behind?
* **Protocol details come from the real client source, not memory.**
  Every phase so far (hash routing, SASL mechanisms, listener framing,
  streaming) pinned its wire format against the Java client's actual
  source on GitHub before writing a line of parsing code, which is
  also how streaming caught that its own response opcodes break the
  "request plus one" pattern every other operation follows. Iteration
  needs the same treatment before its own Propose step.
* **No new dependency without the Analyze/Propose step.** Demonstrated
  repeatedly: GSSAPI deferred partly over a system Kerberos dependency,
  `rustls` chosen over `native-tls` to avoid a C one, connection pooling
  and near caching's LRU both shipped with none at all.
* **Test against a real server, not only a fake one.** Unit tests
  against an in-process fake server catch wire-format regressions
  fast; they have also missed real bugs a live Infinispan server
  caught immediately (a nonexistent opcode, a wrong error-response
  path). Every phase ends with `#[ignore]`d live-server tests, wired
  into CI rather than left to run only by hand.

## Explicitly out of scope for now

* A `hotrod-wire` / `hotrod-client` / `hotrod-php` crate split. Worth
  reconsidering once typed data exists too; premature before that.
* Automatic PHP array to Protobuf/Java-object mapping. The PHP API
  should offer explicit `putBytes`/`putJson`/a configurable serializer,
  not implicit conversion.
* Putting the Rust-vs-Java benchmark numbers in the README as a
  performance claim. The current benchmark is single-connection,
  single-machine, sequential and already documented as informal; it
  does not measure concurrency, pooling, TLS, payload size or p99
  latency, which is what production-adjacent numbers would need.
