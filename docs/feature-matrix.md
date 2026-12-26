# Feature matrix

The table keeps apart three things that a single yes/no column tends
to blur: whether a feature has a public API at all (`hotrod-protocol`),
whether that API has been exercised against a real Infinispan server
rather than only the fake-server harness the rest of the unit tests
use, and whether the PHP extension exposes it.

| Feature | Java client | `hotrod-protocol` | Validated against a real server | PHP extension |
| --- | --- | --- | --- | --- |
| Core operations (get, put, remove, putIfAbsent, replace, versioned variants) | Yes | Yes | Yes | Yes |
| Bulk operations (getAll, putAll) | Yes | Yes | Yes | Yes (`getMultiple`, `putMultiple`) |
| containsKey, ping, size, clear, stats | Yes | Yes | Yes | Yes |
| Full entry metadata (creation, last used, lifespan, max idle) | Yes | Yes | No (fake-server tests only so far) | Yes (`getWithMetadata`) |
| Authentication: PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, DIGEST-SHA-256, EXTERNAL, OAUTHBEARER | Yes | Yes (ADR 0047 for SCRAM-SHA-256 and EXTERNAL) | Partial (all but OAUTHBEARER are; OAUTHBEARER has no OAuth provider in the CI fixture yet, so it is fake-server tested only) | Yes (`sasl_mechanism` and `oauth_token` options; the live tests use the two SCRAM mechanisms and EXTERNAL) |
| Authentication: GSSAPI | Yes | No ([#9](https://github.com/marciopaiva/infinispan-hotrod-rs/issues/9)) | n/a | No |
| TLS and mutual TLS | Yes | Yes | Yes | Yes (`tls` option) |
| Request flags (`withFlags`: skip cache load, indexing, listener notification) | Yes | Yes (`RemoteCache::with_flags`, ADR 0038; `PEEK` not yet) | Partial (`SKIP_LISTENER_NOTIFICATION` is; the CI cache has no store or index, so `SKIP_CACHE_LOAD` is only shown to be accepted and `SKIP_INDEXING` is fake-server tested only) | No |
| Previous value on write (`FORCE_RETURN_VALUE`) | Yes | Yes (`get_and_put`, `get_and_replace`, `get_and_remove`) | Yes | No |
| Setup from a `hotrod://` or `hotrods://` URI | Yes | Yes (`ClientBuilder::from_uri`, ADR 0037) | Yes | Yes (`uri` option) |
| Cluster topology tracking, hash-aware routing | Yes | Yes | Yes | Yes (the client's own routing) |
| Configurable retry policy, per-node circuit breaker | Yes | Yes | Yes (a node of a two-node cluster is stopped, and in another run killed, under a steady load of writes and reads, none of which fails; the ambiguous-execution-on-retry semantics in `docs/adr/0011-retry-policy-and-node-health.md` are documented, not failure-tested) | Yes (`max_retries` and `server_failure_timeout` options) |
| Client listeners (cache events) | Yes | Yes | Yes | Yes (`Cache::listen`, a blocking poll; no server-side filters or converters, see ADR 0033) |
| Near caching | Yes | Yes | Yes | Yes (`Client::nearCache`, drained before every read, see ADR 0033) |
| Transactions | Yes | Yes (`NON_XA`, one-phase commit only; real XA and recovery not yet implemented) | Yes | Yes (`Cache::transaction`, scoped to a callable) |
| Multimap cache | Yes | Yes | Yes | Yes |
| Counters | Yes | Yes (not hash-routed by counter name like the Java client; always goes to the seed; value-change listeners supported) | Yes | Yes (with listeners) |
| Typed values (`Marshaller` trait, `TypedCache`) | Yes | Yes (bytes, UTF-8 and ProtoStream built in; bring your own format otherwise; also covers remote query and multimap cache) | Yes | n/a (keys and values are PHP strings; the framework packages serialize) |
| ProtoStream entries shared with other clients (`ProtoStreamMarshaller`) | Yes | Yes (scalar keys and values as the Java client wraps them; messages through a `ProtoMessage` trait, `proto_message!` for `prost` types) | Yes (read, written and queried by the Java client on the oldest and newest servers, ADR 0043) | Yes (`Infinispan\ProtoStream` wraps and unwraps scalars and the messages your Protobuf library encodes; ADR 0044) |
| Remote query (Protobuf / Ickle) | Yes | Yes (entities/projections as bytes or scalars; `execute_statement` for DELETE/UPDATE; `stream` pages through large result sets instead of buffering) | Yes (entities, projections and REST against every supported server, ADR 0043) | Yes (`query`, `executeStatement`, `registerProtoSchema`; paged with offset and limit, no `stream`) |
| Continuous query (Ickle) | Yes | Yes (`continuous_query` on `RemoteCache` and `TypedCache`: joining, updated and leaving events, named parameters, current state, projections; ADR 0045) | Yes (single node and cluster, on every supported server) | Yes (`Cache::continuousQuery`, read with a blocking `next`, ADR 0046) |
| Remote task execution | Yes | Yes (`execute`/`execute_near`; params and result are raw bytes, no typed wrapper yet) | No (the CI server image has no script engine to deploy a task with, confirmed empirically and documented in `docs/adr/0025-remote-task-execution.md`) | Yes (`Cache::execute`) |
| Streaming for large values | Yes | Yes (needs Infinispan 15.1 or newer) | Yes | Yes (`getStream`, `putStream`) |
| Server-side iteration | Yes | Yes | Yes | Yes (`Cache::iterate`, an `\Iterator`) |
| Client statistics | Yes | Yes | Yes | Yes (`clientStatistics`, `poolStatistics`) |
| Tracing: local spans (via the `tracing` crate) | No | Yes | n/a (local-only, nothing server-side to validate against) | No |
| Tracing: trace-context propagation to the server | Yes | No ([#54](https://github.com/marciopaiva/infinispan-hotrod-rs/issues/54)) | n/a | No |
| Remote administration (create/remove/list caches, reindex, index schema, config attribute, alias, templates) | Yes | Yes (assigning a new alias fails on Infinispan 15.2.6 and newer, a server regression, see [ADR 0028](adr/0028-supported-server-versions.md)) | Yes | Partial (no config attribute update and no alias assignment) |
| Multi-cluster failover | Yes | Yes (plus proactive switch-back once an abandoned cluster recovers, and per-cluster auth/TLS overrides) | Partial (a manual switch between clusters is; automatic failover triggered by a live connection failure is covered by a fake-server unit test only, not yet by a live one) | Yes (`clusters` option, automatic failover only) |

"Validated" means there is a test under
`hotrod-protocol/tests/live_server.rs`, gated behind `#[ignore]` and
run in CI against a real server (`.github/workflows/ci.yml`), that
puts that specific feature through its paces. "Partial" means some
paths are covered that way and others are not, explained in the row's
own notes. No column is a claim of production readiness on its own: a
row's notes carry the limitations that still apply even where a feature
is implemented and validated.

The PHP column says whether the extension exposes a feature. Its own
live tests (`php-ext/tests/phpt`, plus a CLI fork test and a PHP-FPM
pool) run in CI on PHP 8.2 to 8.5, each against a single Infinispan
server of a different series from 15.0 to 16.3, and again on
thread-safe PHP in FrankenPHP, with concurrent requests on several PHP
threads. They cover the PHP API of each row, except what needs more than
one plain node (TLS, cluster routing, retries and multi-cluster failover) and the
index and template administration calls. Those paths run the Rust
client's own code, so the "Validated" column applies to them.

## Known limitations

- Supported servers are Infinispan 15.0 and newer. Streaming needs 15.1.
  On 15.2.6 and newer, a server regression makes `assign_alias` fail for
  an alias no cache has yet; moving an existing alias still works
  ([ADR 0028](adr/0028-supported-server-versions.md)).

- GSSAPI authentication is not implemented
  ([#9](https://github.com/marciopaiva/infinispan-hotrod-rs/issues/9)).
- Trace-context propagation to the server is not implemented
  ([#54](https://github.com/marciopaiva/infinispan-hotrod-rs/issues/54)):
  local `tracing` spans work today, the server never sees them.
- Transactions are `NON_XA`, one-phase commit only. Real XA and
  recovery are not implemented.
- Counters are not hash-routed by name the way the Java client routes
  them: every counter operation goes through the active seed.
- A handful of behaviors are implemented and unit-tested but not yet
  exercised against a real server: remote task execution and automatic
  multi-cluster failover.
  See the matching rows' notes in the table above.
- The PHP extension leaves out server-side listener filters and
  converters, two administration calls (configuration attribute update
  and alias assignment) and tracing. Its prebuilt binaries are for Linux
  and macOS; Windows is not supported.
