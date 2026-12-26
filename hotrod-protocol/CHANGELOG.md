# Changelog

All notable changes to `hotrod-protocol` are documented here. The format
follows [Keep a Changelog](https://keepachangelog.com/en/1.0.0/), and
versioning follows [Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.13.4] - 2026-12-26

### Fixed

- The first operation after a server restart no longer fails when there
  is no other node to retry on. The client now replaces a pooled
  connection the server has closed, before sending anything on it
  (ADR 0011).

## [0.13.3] - 2026-12-17

### Added

- SASL SCRAM-SHA-256: `ClientBuilder::scram_sha256`,
  `authenticate_scram_sha256` on `HotRodClient` and `HotRodConnection`,
  and `authenticate_scram_sha256_for_cluster`, for a server that does
  not offer SCRAM-SHA-512. The default stays SCRAM-SHA-512 (ADR 0047).
- SASL EXTERNAL, which authenticates with the TLS client certificate:
  `ClientBuilder::external`, `authenticate_external` on `HotRodClient`
  and `HotRodConnection`, and `authenticate_external_for_cluster`.
  Without a `client_identity` in the TLS settings, the client fails with
  `Error::InvalidTlsMaterial` before it connects.
- A `hotrod://` URI accepts both in `sasl_mechanism`.

### Fixed

- An operation that gets node suspected (`0x87`) or illegal lifecycle
  state (`0x88`) from a server, as during a rolling restart, is now
  retried on another node, as the protocol asks and the Java client
  does. It used to return `Error::Server` to the caller. The node is not
  quarantined, since it answered (ADR 0011).
- The documentation of `StrongCounter::add_and_get` and
  `Error::CounterOutOfBounds` said a rejected update leaves a bounded
  counter unchanged. The server moves the counter to the bound it would
  cross; only `compare_and_swap` and `get_and_set` leave it as it was.

## [0.13.2] - 2026-12-13

### Added

- `HotRodClient::proto_schema_errors` lists every registered schema
  file the server could not use, with its reason: a syntax error, a
  type another file defines, or an import that is not registered.
  `register_proto_schema` succeeds for such a file, since the server
  stores it anyway, and its types then fail later in ways that do not
  point back to the schema.

## [0.13.1] - 2026-12-13

### Added

- Continuous query: `RemoteCache::continuous_query` and
  `TypedCache::continuous_query` register an Ickle query that the
  server keeps running, and the listener they return reports each entry
  that starts to match it, changes while matching, or stops matching, as
  a `ContinuousQueryEvent` or `TypedContinuousQueryEvent` (ADR 0045).
  Named parameters, `include_current_state` and projections are
  supported. It is a client listener with the server's continuous query
  filter, the same one the Java client uses, so nothing changes on the
  wire.

### Fixed

- A varint cut short by the end of the input is reported as
  `Error::MalformedQueryResponse("truncated varint")`, like the other
  truncated fields, instead of `Error::MalformedVarint`, whose message
  speaks of a run of more than 10 bytes. `protostream::unwrap` gives
  the reason alone, without the query wording.

## [0.13.0] - 2026-12-13

### Added

- `ProtoStreamMarshaller` stores keys and values the way the Java, Go,
  .NET, Node.js and C++ clients do, each one in a `WrappedMessage`, so
  every client reads, writes and queries the same entries. Scalar keys
  and values match the Java client byte for byte; message types
  implement the new `ProtoMessage` trait, and `proto_message!`
  implements it for a `prost` type without this crate depending on
  `prost`. The `protostream` module has the same encoding for bytes:
  `wrap_scalar`, `wrap_message`, `wrap_message_with_id` and `unwrap`
  (ADR 0043).

### Fixed

- A query with no projection returns each entity as
  `QueryRow::Entity`, as documented, with the value as the cache stores
  it. A real server sends each entity inside `wrappedBytes`, so these
  rows came back as `QueryRow::Columns` with one `QueryValue::Bytes`,
  and a typed query did not decode them. The unit tests' fake server
  sent entities another way, which hid it.

## [0.12.0] - 2026-12-12

### Added

- `ClientIntelligence` and `ClientBuilder::client_intelligence`, with
  the URI key `client_intelligence`, as in the Java client. `Basic`
  keeps the client to the servers it was given, for a server whose
  announced address the client cannot reach, such as a server in a
  container under Docker Desktop, Podman without root or WSL. The
  default, `HashDistributionAware`, is unchanged (ADR 0042).

### Fixed

- `PutStream::finish` no longer sends an empty final chunk when the
  value is an exact multiple of the chunk size. The server rejected it
  ("Retained chunk requires a chunk length greater than 0"), so such a
  write failed. The guide's examples, run against a real server, found
  it.
- `get_stream` and `put_stream*` retry opening the stream like any
  keyed operation: the key's owner, then its backups, then the seeds.
  `iter` likewise opens a node's cursor on a seed when the node does
  not answer. Both used to fail instead, as with a server in a
  container that announces an address the host cannot reach, or a
  cluster node that went down. An open stream or cursor is still never
  retried (ADRs 0008 and 0009, addenda).

## [0.11.0] - 2026-12-12

### Changed

- TLS uses the `aws-lc-rs` crypto provider of `rustls` instead of
  `ring`, which `rustls` deprecated (ADR 0041). The client now offers
  the X25519MLKEM768 post-quantum hybrid key exchange first, and falls
  back to X25519 when the server does not take it; servers on JDK 27
  and later take it. Building the crate compiles AWS-LC, which needs a
  C compiler, as `ring` did. The public API does not change.

## [0.10.1] - 2026-12-12

### Fixed

- The client keeps a cluster topology per cache, as the server sends
  them (ADR 0040, #238). It kept one for the whole client, replaced by
  the last update whatever cache it came for, so a cache was routed and
  iterated with the topology of another. `iter` on a local cache after
  a counter operation timed out, and `iter` on a cache with more
  segments than the last one used missed entries without an error.

## [0.10.0] - 2026-12-10

### Added

- `ClientBuilder::from_uri` sets up a client from a `hotrod://` or
  `hotrods://` URI, the format the Java, Go and .NET clients share:
  several hosts, percent-encoded credentials, and query keys for the
  SASL mechanism, the timeout, the retries and the TLS files, with the
  Java and Go names as synonyms. An unknown key is an error, and no
  error quotes the password (ADR 0037, #225).
- `Error::InvalidUri`, for a URI `from_uri` cannot use.
- `get_and_put`, `get_and_replace` and `get_and_remove` on `RemoteCache`
  and `TypedCache` return the value a write replaced, the Java client's
  `FORCE_RETURN_VALUE` (ADR 0038, #223).
- `Flags` and `RemoteCache::with_flags` (and `TypedCache::with_flags`):
  a handle that sends `SKIP_CACHE_LOAD`, `SKIP_INDEXING` or
  `SKIP_LISTENER_NOTIFICATION` with each of its cache operations, as
  the Java client's `withFlags` does.

## [0.9.3] - 2026-12-10

### Changed

- The crate now lists keywords, categories, a homepage and a
  documentation link, so crates.io can file it under caching, database
  and network programming. The code is unchanged from 0.9.2.

## [0.9.2] - 2026-12-08

### Fixed

- `RemoteCache::listen_with` with `include_current_state` failed with
  `UnexpectedOpcode` on Infinispan 16, which sends the existing entries
  before it answers the registration. Those events are now kept and
  returned first by `next`. Each frame of the registration, rather than
  the whole of it, is bounded by the timeout, since a large cache's
  current state can take longer than one round trip (#195).
- `Query::execute_statement` with named parameters failed on Infinispan
  16 with "Query parameter ... was not set". The request wrote
  `hitCountAccuracy` ahead of the parameters, and the server lost them.
  `QueryRequest` fields now go out in ascending order, as the Java
  client writes them (#196).

## [0.9.1] - 2026-12-06

### Fixed

- `CacheListener::close` and `CounterListener::close` failed with
  `UnexpectedOpcode` when an event arrived ahead of the server's reply
  to the removal, which happens whenever events are still unread. They
  now read past such events to the reply.

## [0.9.0] - 2026-12-06

### Added

- `CacheListener::next_timeout` and `CounterListener::next_timeout`,
  which give up after a wait without poisoning the listener. Wrapping
  `next` in `tokio::time::timeout` can cancel it partway through a
  frame, which poisons the listener and loses the event; the new
  methods bound only the wait for a frame to start.
- `NearCachedCache::is_alive`, so a caller that keeps a near cache for
  a long time can see that its invalidation listener stopped and build
  a new one.

## [0.8.5] - 2026-12-06

### Fixed

- `CounterManager::define` returned `true` for a counter that was
  already defined. A real server answers `NOT_PUT_REMOVED_REPLACED` in
  that case, which the client read as "created now". It now returns
  `true` only when the server created the counter, and a live test
  defines the same counter twice.

## [0.8.4] - 2026-12-06

### Added

- `HotRodClient::builder()`, which sets up a client in one expression:
  servers as `host:port` names it resolves itself, TLS, timeout, retries
  and a SASL mechanism. `connect` returns only once the client is
  authenticated, so there is no window where it is connected but not
  yet authenticated. The step-by-step `connect` and `authenticate_*`
  API is unchanged (`docs/adr/0030-client-builder.md`).

### Changed

- Drop the `rustls-pemfile` dependency, unmaintained (RUSTSEC-2025-0134).
  PEM certificates and keys are now parsed with the `rustls-pki-types`
  API that `rustls` already re-exports, so no dependency is added in its
  place. Error messages for invalid TLS material are unchanged.
- Declare `rust-version = "1.88"`, the minimum the crate has needed since
  0.8.2 moved to `sha2` 0.11. CI now builds the library with that
  toolchain, and checks every change for public API breaks with
  `cargo-semver-checks` (`docs/adr/0029-msrv-and-semver-checks.md`).

### Documentation

- `assign_alias` on Infinispan 15.2.6 and newer fails only for an alias
  no cache has yet, because of a server regression introduced by the fix
  for upstream issue #15190. Moving an alias that a cache already
  declares works on every series, and a new live test covers it. ADR
  0028 is corrected: it had said the server code had not changed.

## [0.8.3] - 2026-12-06

### Added

- `Debug` for every public type that lacked it, `RemoteCache` and
  `HotRodClient` among them, so they fit in a caller's own
  `#[derive(Debug)]` struct. The output names the cache, counter or query
  and leaves out anything sensitive: `TlsConfig` prints no certificate or
  key bytes, and `Query` prints parameter names but not their values.

### Documentation

- Supported servers are Infinispan 15.0 and newer, now tested in CI
  against 15.0, 15.1, 15.2, 16.0 and 16.3. Streaming needs 15.1, and
  `Administration::assign_alias` works against 15.1 only, since 15.2 and
  newer reject the request the Java client itself sends
  (`docs/adr/0028-supported-server-versions.md`).

## [0.8.2] - 2026-12-05

### Changed

- Update `sha2` to 0.11, `hmac` to 0.13, `pbkdf2` to 0.13, `rand` to 0.9
  and `base64` to 0.23. An application that also depends on the newer
  majors, as Laravel for Rust does, no longer builds two copies of each.
  No public API change. SCRAM-SHA-512 and DIGEST-SHA-256 still match
  their recorded Elytron exchanges and pass against a real server.

## [0.8.1] - 2026-12-05

### Fixed

- Build cleanly against `rustls` 0.23.48, which deprecates
  `rustls::crypto::ring::default_provider`. The hostname-skipping
  verifier now reads its signature algorithms from the provider its
  own `ClientConfig` builder already resolved. No behavior change.

### Security

- Require `rustls` 0.23.46 or newer. Earlier 0.23.x releases are
  affected by RUSTSEC-2026-0346 (a `Debug` impl exposes TLS session
  secrets), RUSTSEC-2026-0347, RUSTSEC-2026-0348 and RUSTSEC-2026-0349
  (an unauthenticated ServerHello can downgrade later connections to
  classical key exchange). `rustls-webpki` is pulled in through
  `rustls`, whose own requirement still admits 0.103.15, affected by
  RUSTSEC-2026-0382; run `cargo update -p rustls-webpki` to get
  0.103.16 or newer.

## [0.8.0] - 2026-10-27

### Changed

- **Breaking:** `Error`, `QueryValue`, `CacheEvent` and `AdminFlag`
  are now `#[non_exhaustive]`
  (`docs/adr/0027-api-stability-policy.md`). An exhaustive `match` on
  any of them from outside this crate needs a wildcard arm from this
  release on. `Error` gains a new variant roughly once per feature;
  `QueryValue`'s own doc comment already names scalar kinds a later
  phase is expected to add; `CacheEvent` and `AdminFlag` each mirror
  a server-side Java enum this crate does not control. Marking them
  this way now means the next addition to any of them ships as a
  patch release instead of forcing another minor bump.
- Internal only, no behavior change: `connection.rs`/`remote_cache.rs`
  are being split into domain submodules
  (`docs/adr/0026-split-connection-and-remote-cache-by-domain.md`).
  Phase 1 (multimap) moves `HotRodConnection`'s and `RemoteCache`'s
  multimap methods into `connection/multimap.rs` and
  `remote_cache/multimap.rs`. Phase 2 (counters) does the same for
  every `counter_*` method, into `connection/counters.rs` and
  `remote_cache/counters.rs`. Phase 3 (streaming) does the same for
  `GetStream`/`PutStream`'s wire operations, into `connection/
  streaming.rs` and `remote_cache/streaming.rs`. Phase 4 (iteration)
  does the same for server-side iteration, into `connection/
  iteration.rs` and `remote_cache/iteration.rs`. Phase 5
  (transactions) does the same for `PREPARE_TX_2` and the cluster
  pinning it depends on, into `connection/transactions.rs` and
  `remote_cache/transactions.rs`. Phase 6 (bulk) does the same for
  `get_all`/`put_all`, into `connection/bulk.rs` and `remote_cache/
  bulk.rs`. Phase 7 (query and tasks) does the same for remote query
  (Ickle) and remote task execution, into `connection/query.rs`,
  `connection/tasks.rs`, `remote_cache/query.rs` and `remote_cache/
  tasks.rs`. Phase 8 (auth and listeners) does the same for SASL
  authentication and client/counter listener registration, into
  `connection/auth.rs`, `connection/listeners.rs` and `remote_cache/
  listeners.rs`. Phase 9 (core ops) does the same for the plain
  per-entry operations (get, put, remove, replace, the versioned
  variants, contains_key, ping, size, clear, stats), into
  `connection/core_ops.rs` and `remote_cache/core_ops.rs`, leaving
  only the struct definitions, connection lifecycle, framing core
  and dispatch/retry group at each file's root. This was the last
  phase: the split is complete.

### Fixed

- Near caching: `NearCachedCache::get` now fetches entry metadata
  (`get_with_version`) and evicts a locally cached entry once its own
  `lifespan`/`max_idle` deadline has passed, instead of serving it
  until an `Expired` invalidation event or LRU pressure happens to
  remove it. See the addendum in `docs/adr/0007-near-caching.md`.
- `Transaction` is now pinned to the cluster active when
  `begin_transaction` created it: `get` and `commit` fail with the
  new `Error::TransactionClusterChanged` if a multi-cluster failover
  switched the active cluster since, instead of silently sending the
  final `PREPARE_TX_2` (with versions read from the old cluster) to
  whichever cluster happens to be active by the time `commit` runs.
  See the addendum in
  `docs/adr/0018-transactions-non-xa-one-phase.md`.

### Tests

- `RemoteCache`: added fast fake-server tests for the multimap
  cache's `run_operation` dispatch, covering a key-routed operation
  (`multimap_get`) and the two operations that target the seed
  (`multimap_size`, `multimap_contains_value`). Every multimap
  operation's dispatch arm was previously only exercised by
  `connection.rs`'s wire-level tests (which bypass `run_operation`)
  and by the `#[ignore]`d live-server test.
- Added two `#[ignore]`d live-server tests confirming, against a real
  server, that dropping a `GetStream` mid-transfer or a
  `CacheIterator` mid-scan does not affect a later operation on the
  same cache, porting two existing fake-server scenarios. See the
  addenda in `docs/adr/0008-streaming.md` and
  `docs/adr/0009-server-side-iteration.md` for what this does and does
  not confirm.

## [0.7.0] - 2026-10-25

### Added

- Remote query (Ickle): `RemoteCache::query(query_string)` returns a
  `Query` builder (named parameters via `.param()`, `.start_offset()`,
  `.max_results()`, `.execute()`), yielding whole matching entities or
  projected columns depending on the query. `HotRodClient::
  register_proto_schema(name, content)` registers a `.proto` schema
  with the server. The query operation's own request/response
  envelope is real Protobuf, a small fixed schema Infinispan itself
  defines; hand-encoded, no new dependency (`protobuf_wire.rs`,
  reusing `varint.rs`'s own varint/zigzag encoding and `wire.rs`'s
  length-delimited framing). A caller's own entity bytes inside a
  result stay opaque, decoded by their own `Marshaller`. See
  `docs/adr/0013-remote-query.md` (#50).
- Remote administration: `HotRodClient::administration()` returns an
  `Administration` handle to create, remove and list caches
  (`create_cache`/`get_or_create_cache`/`remove_cache`/`cache_names`),
  with `AdminFlag::Volatile`/`AdminFlag::Update` via `.with_flags()`.
  Built on the generic named-task mechanism every Hot Rod
  administration operation already uses server-side
  (`EXEC_REQUEST`/`EXEC_RESPONSE`), no dedicated administration
  opcodes. See `docs/adr/0014-remote-administration.md` (#55).
- Distributed counters: `HotRodClient::counters()` returns a
  `CounterManager` to define, inspect and list counters, plus
  `strong_counter`/`weak_counter` handles.
  `StrongCounter` supports `get_value`/`add_and_get`/
  `increment_and_get`/`decrement_and_get`/`compare_and_swap`/
  `compare_and_set`/`get_and_set`/`reset`/`remove`; `WeakCounter`
  the same minus `compare_and_swap`/`get_and_set`, matching the Java
  client's own split. A bounded strong counter update that would
  cross its configured bound returns `Error::CounterOutOfBounds`
  instead of a value. See
  `docs/adr/0015-distributed-counters.md` (#49).
- Multimap cache: `HotRodClient::multimap_cache(name, supports_duplicates)`
  returns a `MultimapCache` where each key maps to a collection of
  values instead of one
  (`get`/`get_with_metadata`/`put`/`remove_key`/`remove_entry`/
  `size`/`contains_entry`/`contains_key`/`contains_value`). Not a
  special cache type server-side: an ordinary cache, reached through
  its own nine opcodes. See `docs/adr/0016-multimap-cache.md` (#48).
- Multi-cluster failover: `HotRodClient::add_cluster(name, seed_addrs)`
  configures an alternate cluster for disaster recovery;
  `switch_to_cluster(name)` moves to it (or back to the original,
  `HotRodClient::DEFAULT_CLUSTER_NAME`) immediately, without checking
  liveness; `active_cluster_name()` reports which one is active. Every
  operation also fails over to a live alternate cluster automatically
  once every seed of the active one becomes unreachable, reusing the
  retry chain from `docs/adr/0011-retry-policy-and-node-health.md`.
  Entirely client-side, no new opcodes. See
  `docs/adr/0017-multi-cluster-failover.md` (#56).
- Transactions: `RemoteCache::begin_transaction()` returns a
  `Transaction` (`get`/`put`/`remove`/`commit`/`rollback`): local,
  optimistic, one-phase commit against a cache configured
  transactional (`NON_XA`) server-side. `get`/`put`/`remove` never
  touch the network until `commit`, which sends every pending write
  in one `PREPARE_TX_2` request; a conflicting concurrent write
  rolls the whole transaction back (`Error::TransactionRolledBack`).
  Real XA (two-phase commit, recovery) is out of scope for this
  phase. See `docs/adr/0018-transactions-non-xa-one-phase.md` (#47).
- Multi-cluster failover: a background monitor now switches back to
  a cluster an automatic failover abandoned once it responds again,
  with no further action from the caller. Starts only after a real
  automatic failover, never after a manual `switch_to_cluster`.
  Enabled by default, every 60 seconds;
  `HotRodClient::switch_back_check_interval`/
  `set_switch_back_check_interval` reads or overrides the interval,
  `None` disabling it. See
  `docs/adr/0020-multicluster-proactive-switch-back.md` (#117).
- Remote query: `Query::execute_statement()` runs a DELETE or UPDATE
  Ickle statement, returning the number of affected entries. The same
  `QueryRequest`/`QueryResponse` wire round trip as `execute`, with
  `hitCountAccuracy` forced to 1 and the count read back from
  `hit_count`; confirmed against the Java client's own source to need
  no new opcode or message. See `docs/adr/0013-remote-query.md` (#108).
- Multi-cluster failover: `HotRodClient::authenticate_plain_for_cluster`/
  `authenticate_scram_for_cluster`/`authenticate_digest_for_cluster`/
  `authenticate_oauthbearer_for_cluster` and `set_cluster_tls` override
  a configured cluster's own credentials or TLS independently of this
  client's global defaults, which a cluster with no override still
  falls back to. Scoped to authentication and TLS only, not
  `ClientIntelligence`. See
  `docs/adr/0021-multicluster-per-cluster-auth-and-tls.md` (#114).
- Distributed counters: `StrongCounter::listen`/`WeakCounter::listen`
  register a value-change listener on a dedicated connection,
  mirroring `RemoteCache::listen`'s own shape (ADR 0006). No
  server-side filtering exists in this protocol, unlike cache
  listeners. See
  `docs/adr/0022-distributed-counter-listeners.md` (#113).
- `TypedCache::query` unmarshals a whole-entity query row through the
  cache's own value marshaller; a projected column passes through
  unchanged as `TypedQueryRow::Columns`, since it is already
  scalar-typed by the wire format. `MultimapCache::typed` wraps a
  multimap cache the same way `RemoteCache::typed` does, returning a
  `TypedMultimapCache`. See
  `docs/adr/0023-typed-remote-query-and-multimap.md` (#111).
- Remote administration: `Administration::reindex_cache`/
  `update_index_schema`/`update_configuration_attribute`/
  `assign_alias`/`create_template`/`remove_template` round out every
  confirmed-real `@@cache@...`/`@@template@...` task on the same
  `execute_task` primitive `create_cache`/`remove_cache`/`cache_names`
  already use; no new opcode. See
  `docs/adr/0014-remote-administration.md` (#112).
- Remote query: `Query::stream(page_size)`/`TypedQuery::stream(page_size)`
  return a `QueryStream`/`TypedQueryStream` that repeats the same
  request with an advancing `start_offset`, `page_size` rows at a
  time, instead of buffering the whole result set in one
  `QueryResult`. Confirmed against the Java client's own `RemoteQuery`
  that no server-side cursor exists for query results; `max_results`,
  if set on the builder, still caps the stream's total row count
  rather than meaning page size. No new opcode. See
  `docs/adr/0024-remote-query-streaming.md` (#109).
- `RemoteCache::execute`/`execute_near` run an arbitrary server-side
  named task, not just the built-in remote-administration ones, on
  the same `EXEC_REQUEST`/`EXEC_RESPONSE` mechanism, confirmed against
  the Java client's own source to differ only in declaring the real
  cache name rather than an empty one. `execute_near` routes to a
  key's owner; the key is never sent on the wire. Params and the
  result stay raw bytes; no new opcode. See
  `docs/adr/0025-remote-task-execution.md` (#51).

### Fixed

- Multi-cluster failover: a `switch_to_cluster` call (or automatic
  failover) now terminates every `CacheListener` (raw, or inside a
  `NearCachedCache`) registered against the cluster being left
  behind, instead of leaving it to silently keep receiving events
  from (or, for a near cache, trusting an invalidation feed from) a
  cluster that no longer has anything to do with the one this client
  now routes against. New error: `Error::ListenerClusterSwitched`.
  Also drains the old cluster's own connection pools, including its
  former active seed, which previously leaked for the rest of the
  client's lifetime. See
  `docs/adr/0019-multicluster-listener-and-pool-cleanup.md` (#115).

## [0.6.0] - 2026-10-10

### Added

- Serialization abstraction: a `Marshaller` trait (`marshall.rs`) and
  `TypedCache` (`typed_cache.rs`), a typed façade over `RemoteCache`
  obtained via `RemoteCache::typed(key_marshaller, value_marshaller)`.
  Covers `get`/`put`/`put_if_absent`/`replace`/`remove`/
  `get_with_version`/`replace_if_unmodified`/`remove_if_unmodified`/
  `contains_key`/`get_all`/`put_all` with typed arguments and return
  values; everything else (streaming, server-side iteration, client
  listeners, near caching) is reached unchanged through `Deref`, the
  same way `NearCachedCache` already works. Ships with two
  dependency-free marshallers, `BytesMarshaller` and `Utf8Marshaller`;
  a caller wanting JSON, Protobuf or anything else implements
  `Marshaller` themselves. See
  `docs/adr/0012-serialization-abstraction.md` (#99).
- Retry policy and node health tracking: `RemoteCache`'s retry chain
  tries the primary owner, then each backup owner, then the active
  seed, then every other configured seed, bounded by a configurable
  `HotRodClient::max_retries`/`set_max_retries` (default 3, matching
  the Java client), per
  `docs/adr/0011-retry-policy-and-node-health.md` (#97). A new
  TTL-based circuit breaker, configured through
  `HotRodClient::server_failure_timeout`/
  `set_server_failure_timeout` (default 30 seconds, `None` disables
  it), skips a node that failed recently instead of paying its full
  timeout again on every operation routed to it. Pinned against the
  Java client's own source: it does not special-case conditional
  operations (`put_if_absent`/`replace_if_unmodified`/
  `remove_if_unmodified`) under retry either, so neither does this.
- `fuzz/`: a `cargo-fuzz` dev tool (never part of the normal build,
  tests or CI) covering the wire parsers (`read_vint`/`read_vlong`,
  `read_array`/`read_string`/`read_string_map`,
  `read_topology_update`, `read_response_header`, the SCRAM/DIGEST
  challenge parsers), see `fuzz/README.md`. Adds a `fuzzing` Cargo
  feature, off by default and meant only for `fuzz/`'s own use: it
  exposes thin `pub` wrappers around a handful of otherwise
  `pub(crate)` parsers through a `#[doc(hidden)]` module, with no
  effect on the real public API when left off.
- Tracing: every dispatched operation opens a
  [`tracing`](https://docs.rs/tracing) span named `hotrod_operation`,
  at the same point statistics (below) are recorded, carrying the
  cache name and the operation's name and duration, with an error
  event on failure, never the key or value either carries, per
  `docs/adr/0010-client-statistics-and-tracing.md` (#54, part 2 of
  2). Deliberately not cross-process trace-context propagation to the
  server (what the Java client itself calls "telemetry"): that is a
  bigger, separate feature, left for its own proposal if it turns out
  to matter. No overhead without a `tracing` subscriber installed.
- Client statistics: `RemoteCache::statistics`/`reset_statistics`
  report hit/miss counts and average read/store/remove time, always
  collected with no configuration flag, per the same ADR (#54, part 1
  of 2). Instruments exactly the operations the Java client's
  `clientStatistics()` does (get, get_with_version, put,
  put_if_absent, replace, replace_if_unmodified, remove,
  remove_if_unmodified, put_all, get_all); contains_key/ping/size/
  clear/stats are not instrumented, matching the Java client there
  too. `NearCachedCache::near_cache_statistics`/
  `reset_near_cache_statistics` report a near cache's own
  hit/miss/invalidation counts and current local size, kept separate
  from the plain per-cache statistics above since a near cache is its
  own distinct wrapper (ADR 0007), unlike the Java client where near
  caching is intrinsic client configuration. `HotRodClient::
  pool_statistics` reports idle/checked-out connection counts per
  node; this one has no Java client equivalent.
- Server-side iteration: `RemoteCache::iter`/`iter_with` walk every
  entry in a cache through a server-side cursor instead of requiring
  the caller to already know every key, per
  `docs/adr/0009-server-side-iteration.md` (#53). On a cluster,
  `CacheIterator` opens one cursor per node that primary-owns at least
  one segment, in turn, so no segment is skipped; `IterationOptions`
  sets the batch size and an optional server-side filter/converter
  factory (`ServerFactory`, already used by client listeners, #4). No
  retry or failover if a node's cursor fails partway through, the same
  stance streaming (#52) already takes.
- Streaming: `RemoteCache::get_stream`/`put_stream`/
  `put_stream_if_absent`/`replace_stream_with_version` read or write a
  value in chunks instead of buffering it whole, per
  `docs/adr/0008-streaming.md` (#52). `GetStream::next_chunk` pulls
  chunks one at a time (`None` once exhausted) and also carries the
  same metadata `get_with_version` does (`version`, `created`,
  `lifespan`, `last_used`, `max_idle`); `PutStream::write_chunk`
  buffers and flushes at a caller-chosen chunk size, and nothing
  commits server-side until `finish` sends the last one. Each stream
  stays pinned to the one pooled connection that opened it for its
  whole lifetime (the server scopes it that way), with no automatic
  reconnection or failover if that connection fails midway. Dropping
  either type without an explicit `close`/`finish`/`abandon` poisons
  the connection first, so the pool never hands it to an unrelated
  caller while the server still thinks a stream is open on it.

## [0.5.0] - 2026-10-03

### Added

- Near caching: `RemoteCache::near_cache` wraps a cache with a bounded,
  listener-invalidated local cache for `get`, per
  `docs/adr/0007-near-caching.md` (#5). `NearCacheOptions` sets how many
  entries it keeps (`max_entries`, least-recently-used eviction). The
  returned `NearCachedCache` is cheap to clone and share across tasks,
  like `RemoteCache` itself: every clone shares the same local cache
  and background listener.
  `put`/`remove`/`clear` write through and invalidate the local entry
  immediately; everything else (`replace`, bulk operations, ...) is
  reached straight through to the wrapped `RemoteCache`, still kept
  correct by the same background listener, just on its ordinary
  asynchronous delay. If that listener's connection drops, the local
  cache is cleared and stops being used at all: every `get` goes to the
  network from then on rather than risk serving data no invalidation
  feed can ever correct again.
- Client listeners: `RemoteCache::listen`/`listen_with` register a
  listener on its own dedicated connection and return a `CacheListener`
  to pull `CacheEvent`s (`Created`/`Modified`/`Removed`/`Expired`/
  `Custom`) from with `next()`, per
  `docs/adr/0006-client-listeners.md` (#4). `ListenOptions` selects
  event types (`CacheEventInterests`), whether to replay the cache's
  current contents first, and an optional server-side filter or
  converter factory (`ServerFactory`) already deployed on the server;
  `hotrod-protocol` only transports the factory name and parameters, it
  never evaluates filter/converter logic itself. No automatic
  reconnection: a dropped connection ends the listener (`next` returns
  `None` or a terminal `Err`), and registering a new one is the
  caller's call to make.

### Changed

- `HotRodCluster` is replaced by `HotRodClient` and `RemoteCache`, per
  `docs/adr/0005-connection-pooling-and-client-cache-split.md` (#77).
  `HotRodCluster` kept at most one connection per node and serialized
  every operation through `&mut self`, even operations routed to
  different nodes. `HotRodClient` now pools several connections per
  node (per cache) and dispatches through `&self`, so independent
  operations run concurrently. A cache is no longer bound at connect
  time: `HotRodClient::connect(seeds)` returns a client shared across
  any number of named caches, and `client.cache("my-cache")` returns a
  `RemoteCache` handle carrying the operations `HotRodCluster` used to
  expose directly (`get`, `put`, `remove`, `ping`, `size`, ...). This is
  a breaking change with no deprecation path:
  `HotRodCluster::connect(seeds, "my-cache")` becomes
  `HotRodClient::connect(seeds).await?.cache("my-cache")`.
  `authenticate_plain`/`authenticate_scram`/`authenticate_digest`/
  `authenticate_oauthbearer` move from the cache type to `HotRodClient`,
  since credentials are replayed onto every pooled connection regardless
  of which cache a caller later opens.

## [0.4.0] - 2026-09-29

### Added

- `connect_tls`/`connect_tls_with_timeout` on `HotRodConnection` and
  `HotRodCluster`, alongside the existing plain-text constructors, per
  `docs/adr/0004-tls-support.md` (#46). The new `TlsConfig` carries the
  seed's expected `server_name`, an optional PEM `ca_certificate` (the
  OS trust store is used when absent) and an optional `client_identity`
  (PEM certificate and key) for mutual TLS. The seed connection gets full
  hostname and CA-chain verification; a node discovered later through a
  topology update is verified against the same CA chain only, since the
  topology update carries no hostname to check against, exactly as the
  ADR decided. `Error::TlsHandshake` and `Error::InvalidTlsMaterial`
  report the new failure modes instead of a generic `Error::Io`.
- `Error::BatchTooLarge` and the new `MAX_BULK_ENTRIES` constant (100,000).
  `HotRodConnection::get_all`/`put_all` now reject a batch over that size
  before writing anything, instead of building and sending a frame that
  could grow unbounded with the caller's input and that a real server was
  always going to reject once its own frame size limit kicked in.
  `HotRodCluster::get_all`/`put_all` inherit the same ceiling, since both
  delegate to the `HotRodConnection` methods.

### Fixed

- `read_vint`/`read_vlong` no longer loop forever on a continuation byte
  run that never terminates. Each now stops after the number of bytes
  the encoding can ever need (5 for a vInt, 10 for a vLong, the same
  bound the Java client enforces) and returns `Error::MalformedVarint`
  instead of shifting past the target type's width, which could panic
  with overflow checks on or silently produce a wrong value in release.
- `HotRodCluster` now fails over to the other seed addresses it was
  constructed with once the active one stops responding, instead of
  leaving `size`, `clear`, `ping`, `stats`, `get_all`, `put_all` and
  every keyed operation broken for the lifetime of the instance.
  `connect`/`connect_with_timeout` already failed over between seeds at
  bootstrap; nothing repeated that afterward until now.
- `HotRodCluster::authenticate_with` no longer panics once the seed
  connection has been evicted from the pool by an earlier
  `Error::Io`/`Error::Timeout` failure. It now reconnects the seed the
  same way `call`/`ensure_connection` already do, instead of indexing
  the pool directly and assuming the entry is still there.
- `HotRodCluster::authenticate_with` no longer replays the old
  credentials in `self.auth` onto a freshly reconnected seed before
  authenticating it with the new method. Reconnecting the evicted seed
  went through the same auto-authenticate path every other pooled
  connection uses, which applied the outdated method first: a call meant
  to refresh an expired token could fail on stale credentials before the
  new ones were ever tried, or leave the connection authenticated twice
  in a row with two different methods.
- The connection-poisoning rule the module docs on `HotRodConnection` and
  `HotRodCluster` already described is now enforced instead of merely
  documented. `HotRodConnection` marks itself poisoned before writing a
  request and clears the mark only once the response has been read in
  full; a future dropped before that point, for `Error::Timeout` or any
  other reason, leaves the mark set, and every later operation on that
  connection then fails fast with the new `Error::PoisonedConnection`
  instead of reading from a stream that may still have a partial frame
  in flight. `HotRodCluster::ensure_connection` checks a pooled
  connection's poisoned mark directly before handing it to the next
  operation, evicting and reconnecting it first if needed, rather than
  only reacting to whatever `Error::Io`/`Error::Timeout` an operation
  happens to return.

### Removed

- `remove_all` on `HotRodConnection` and `HotRodCluster`. It sent opcode
  `0x45`, which does not exist in the real Hot Rod protocol: there is no
  bulk remove operation defined at all, which is also why the official
  Java client has no public `removeAll(Set)`. A real server rejects the
  request with `HotRodUnknownOperationException: Unknown operation 69`;
  this had gone unnoticed since the unit tests for it ran only against a
  fake in-process server that echoes back whatever opcode it is given. A
  caller that needs the same effect can loop over `remove` for each key,
  the same workaround the Java client itself relies on.

### Documented

- `HotRodCluster::get_all`/`put_all` now explain in their doc comments why
  always routing to the seed connection, regardless of which node owns
  each key, is a network-efficiency trade-off and not a correctness gap:
  a distributed cache node forwards a request for a key it does not own to
  the real owner over internal cluster RPC. Splitting the batch
  client-side by owner was considered and rejected for this issue, as a
  bigger change than a hardening fix warrants.

### Tested

- Live-server coverage for `contains_key`, `ping`, `size`, `clear`, `stats`,
  `get_all` and `put_all`, on both `HotRodConnection` and `HotRodCluster`.
  Every operation added since v0.3.0 previously had only unit-test coverage
  against a fake in-process server that echoes back whatever opcode it is
  given, the same gap that let the wrong `remove_all` opcode above pass
  unnoticed until a real server rejected it. `tests/live_server.rs` now
  serializes its tests behind a shared lock, since `clear` wipes the whole
  cache and would otherwise race against another test's keys under cargo's
  default parallel test execution.
- Live-server coverage for `connect_tls` against a real Infinispan server
  with TLS enabled, covering a successful `put`/`get`/`remove` round trip
  and rejection of a server certificate signed by an untrusted CA. Unlike
  the `cluster_*` tests, this fixture needs its own server, started with
  the new `ci/infinispan-tls/setup.sh` and torn down with
  `ci/infinispan-tls/teardown.sh`; like `cluster_*` at the time, it
  stayed out of every CI workflow and was meant to be run by hand (wired
  in later by #83, the same way #78 did for `cluster_*`).

## [0.3.0] - 2026-09-29

Phase 3 of the roadmap, scoped down in
`docs/adr/0003-hash-aware-routing-scope.md`: cluster topology tracking
and hash-aware routing to the segment's primary owner, instead of
relying on server-side redirects.

### Added

- `HotRodCluster`: a new, additive entry point bound to one cache across
  a multi-node cluster. Exposes the same operations as
  `HotRodConnection` (`get`, `put`, `remove`, `put_if_absent`,
  `replace`, `replace_if_unmodified`, `remove_if_unmodified`,
  `get_with_version`), plus the matching `authenticate_*` methods,
  replayed automatically on every pooled connection it opens.
- Infinispan's own `MurmurHash3` variant and Hot Rod segment computation
  (`(hash & 0x7FFFFFFF) % num_segments`), cross-validated against real
  Java output. Only hash function version 3 (the current default) is
  implemented; an unrecognized version is reported as
  `Error::UnsupportedHashFunctionVersion` rather than silently guessed.
- Parsing of Hot Rod topology-aware responses (server list, hash
  function version, per-segment owners), received when a connection
  advertises `HASH_DISTRIBUTION_AWARE` client intelligence.
- A configurable timeout on `HotRodConnection` and `HotRodCluster`.
  `DEFAULT_TIMEOUT` (30 seconds) bounds the initial connect and the full
  write-then-read body of every operation and SASL round unless
  overridden with the new `connect_with_timeout` constructors. Timing
  out returns `Error::Timeout` instead of hanging forever; the
  connection may have a partial frame in flight afterward and must not
  be reused, the same hazard `Error::Io` already carries.
  `HotRodCluster` treats `Error::Timeout` the same as `Error::Io` in its
  pooled-connection retry logic. `DEFAULT_TIMEOUT` is now re-exported from
  the crate root, so a caller overriding the default can reference it
  (for example, `DEFAULT_TIMEOUT * 2`) instead of repeating the literal.
- `timeout`/`set_timeout` on `HotRodConnection` and `HotRodCluster`, so a
  caller can give a single slow operation more time, or a
  latency-sensitive one less, without reconnecting with a different
  fixed timeout. The override applies to every operation from the call
  onward, not just the next one, and on `HotRodCluster` reaches every
  already pooled connection immediately, not only ones opened later; a
  caller restoring the previous bound afterward uses the value
  `timeout()` returned beforehand.
- `contains_key`, `ping`, `size`, `clear` and `stats` on `HotRodConnection`
  and `HotRodCluster`. On `HotRodCluster`, `contains_key` routes by the
  key's segment owner like `get` and `put` already do; the other four
  have no key to route by and always go to the seed connection.
- `get_all` and `put_all` on `HotRodConnection` and `HotRodCluster`, each
  fetching or writing several keys in one request. No batch size limit is
  enforced: the caller is responsible for not handing over more entries
  than `wire::MAX_ARRAY_LEN` and the server can accept in one frame. On
  `HotRodCluster`, both always target the seed connection, the same
  routing already chosen for `size`/`clear`/`ping`/`stats`, rather than
  splitting the batch client-side by segment owner.
- `VersionedValue`, returned by `get_with_version`, now carries the entry's
  full metadata alongside the value and version: `created`, `lifespan`,
  `last_used` and `max_idle`. `lifespan` and `max_idle` reuse the existing
  `Expiration` type; `created` and `last_used` are `None` exactly when the
  corresponding side is immortal, since the server never sends a timestamp
  for a half of the entry that does not expire.

### Changed

- `HotRodConnection`'s request/response header handling now threads an
  explicit client intelligence and topology id through internally. Its
  public behavior is unchanged: it still advertises `BASIC` intelligence
  and topology id `-1`, exactly as before.
- `HotRodCluster::ensure_connection` now returns the pooled connection
  itself instead of just confirming it is there. `call` no longer looks
  it back up afterward through two `.expect("ensure_connection just
  inserted it")` calls: that invariant held only because nothing ran
  between the insert and the lookup, which was already fragile and would
  have needed re-proving against any future change to the pool. The
  connection's existence is now a fact the borrow checker enforces, not
  one a caller assumes.

### Fixed

- `HotRodCluster` no longer panics when a topology update references an
  owner index that is out of range for the server list it came with.
  `read_topology_update` now rejects such a payload with the new
  `Error::InvalidTopologyOwnerIndex` as soon as it is decoded, instead of
  letting it reach the indexing that used it.
- A declared array length (`wire::read_array`) or a declared server or
  segment count (`topology::read_topology_update`) is now rejected with
  the new `Error::DeclaredLengthTooLarge` before it is used to size an
  allocation. A corrupted or hostile value previously reached
  `Vec::with_capacity` or `vec![0u8; len]` directly; since Rust aborts the
  whole process on an allocation failure rather than raising a catchable
  panic, an oversized length could take down the embedding process, not
  just the call in progress.
- `HotRodCluster` no longer re-resolves a segment owner's hostname on
  every call. The resolved address is now cached per topology and only
  redone once a new topology update replaces it.
- `HotRodCluster` no longer keeps a pooled connection open forever once
  its node leaves the cluster. Each pooled connection now remembers the
  topology server it was opened for, and `record_topology_update` drops
  any connection whose server is missing from the latest update, without
  re-resolving any hostname to check. The seed connection is exempt: it
  is the permanent fallback every retry falls back to.
- `HotRodCluster::connect_with_timeout` now dials every seed address
  concurrently instead of one after another. With N seeds, an unreachable
  one used to add its own full `timeout` to the total before the next
  seed was even tried; now the whole call is bounded by `timeout`
  regardless of how many seeds are given. The first seed to connect wins
  and the rest are dropped mid-connect; if every seed fails, the reported
  error is the one from the seed listed first, not whichever attempt
  happened to finish last.

### Documented

- The module docs on `HotRodConnection` and `HotRodCluster` now state
  explicitly that dropping an operation's future before it resolves, for
  any reason, is the same hazard `Error::Timeout` already carries: the
  connection may have a partial frame in flight and must be reconnected,
  not reused. For `HotRodCluster` specifically, a pooled connection left
  in that state is not evicted, since `call` only does so on an
  `Error::Io` or `Error::Timeout` return value, which a dropped future
  never produces.
- `HotRodCluster`'s module and struct docs now state explicitly that
  every operation takes `&mut self`, so one instance serializes all its
  operations, even ones routed to different nodes. This is more
  restrictive than `HotRodConnection`'s own one-request-at-a-time model,
  and was previously undocumented. A caller that wants operations
  against different nodes to run concurrently needs one `HotRodCluster`
  instance per task, not one shared behind a lock.

### Tested

- `HotRodCluster::ensure_connection` replaying the seed's SASL PLAIN
  credentials onto a newly opened pooled connection, and `owner_addr`
  surfacing a typed error instead of hanging or panicking when a
  topology's owner host does not resolve. Both previously had coverage
  only through the live-server tests, which are `#[ignore]`d by default
  and need a real cluster.

## [0.2.0] - 2026-09-28

Phase 2 of the roadmap, scoped down in
`docs/adr/0002-phase-2-sasl-scope.md`: SCRAM-SHA-512, DIGEST-SHA-256
and OAUTHBEARER authentication. GSSAPI is deferred to its own issue since
it needs FFI to a system Kerberos library.

### Added

- `authenticate_scram`: SASL SCRAM-SHA-512 authentication (RFC 5802),
  including verification of the server's final signature.
- `authenticate_digest`: SASL DIGEST-SHA-256 authentication, Elytron's
  generalization of RFC 2831 DIGEST-MD5 to other hash algorithms. The
  digest-uri's server-name half is fixed to `infinispan`.
- `authenticate_oauthbearer`: SASL OAUTHBEARER authentication (RFC 7628)
  with a caller-supplied bearer token. Covered by unit tests only: live
  coverage needs a token-backed realm the CI fixture does not provide
  yet.
- `Error::MalformedChallenge`, `Error::ScramServerVerificationFailed` and
  `Error::DigestServerVerificationFailed` for the new mechanisms'
  failure modes.

### Changed

- `authenticate_plain` now runs on the same generic multi-round SASL
  driver as the new mechanisms, with no behavior change.

## [0.1.1] - 2026-09-28

### Fixed

- Included a `README.md` in the published crate package, referenced via
  `readme` in `Cargo.toml`. The 0.1.0 package had none, so crates.io
  showed no description for it.

## [0.1.0] - 2026-09-28

Phase 1 of the roadmap in `docs/adr/0001-mirror-java-client-scope.md`: a
single sequential connection to one cache, authenticated with SASL PLAIN,
supporting the core cache operations.

### Added

- Hot Rod protocol 4.1 request and response header framing.
- SASL PLAIN authentication.
- Core operations: `get`, `put`, `remove`, `put_if_absent`, `replace`,
  `replace_if_unmodified`, `remove_if_unmodified`, `get_with_version`.
- Typed errors for connection, protocol and server-reported failures.
