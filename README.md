# infinispan-hotrod-rs

A pure Rust client for the Hot Rod binary wire protocol used by
[Infinispan](https://infinispan.org) and Red Hat Data Grid, plus the
`infinispan` PHP extension built on it.

[![CI](https://github.com/marciopaiva/infinispan-hotrod-rs/actions/workflows/ci.yml/badge.svg)](https://github.com/marciopaiva/infinispan-hotrod-rs/actions/workflows/ci.yml)
[![crates.io](https://img.shields.io/crates/v/hotrod-protocol.svg)](https://crates.io/crates/hotrod-protocol)
[![docs.rs](https://docs.rs/hotrod-protocol/badge.svg)](https://docs.rs/hotrod-protocol)
[![Downloads](https://img.shields.io/crates/d/hotrod-protocol.svg)](https://crates.io/crates/hotrod-protocol)
[![License](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](#license)
[![Security audit](https://github.com/marciopaiva/infinispan-hotrod-rs/actions/workflows/audit.yml/badge.svg)](https://github.com/marciopaiva/infinispan-hotrod-rs/actions/workflows/audit.yml)
[![MSRV](https://img.shields.io/crates/msrv/hotrod-protocol.svg)](https://crates.io/crates/hotrod-protocol)
[![PHP extension](https://img.shields.io/github/v/release/marciopaiva/infinispan-php.svg?label=PHP%20extension)](https://github.com/marciopaiva/infinispan-php/releases)

[Supported servers](#supported-servers) | [Install](#install) | [Quick start](#quick-start) | [Status](#status) |
[Feature matrix](#feature-matrix) | [Known limitations](#known-limitations) |
[Layout](#layout) | [Documentation](#documentation) | [Why](#why) |
[License](#license)

## Status

`hotrod-protocol` implements nearly all of the official
Java client's feature set: the core cache API, cluster-aware routing,
TLS, client listeners, near caching, transactions, distributed
counters, multimap caches, remote query, remote task execution and
remote administration. What remains is small and named, not an open
category: GSSAPI authentication, trace-context propagation to the
server, and a short list of behaviors that are implemented and
unit-tested but not yet exercised against a real cluster (see
[Known limitations](#known-limitations) and the notes in the
[feature matrix](#feature-matrix)).

The public API is pre-1.0: a minor version bump may still break it.
See [the API stability policy](docs/adr/0027-api-stability-policy.md)
for exactly what that promise covers.

The PHP extension (`php-ext/`) is a pre-release. It covers the
features above apart from server-side listener filters and converters,
and installs with [PIE](https://github.com/php/pie) from prebuilt
binaries, for PHP-FPM and for thread-safe PHP such as FrankenPHP. The
[feature matrix](#feature-matrix) has a column for it, and
[`php-ext/README.md`](php-ext/README.md) has the details. The
Laravel and Symfony integrations are the Composer packages
[`marciopaiva/infinispan-laravel`](https://github.com/marciopaiva/infinispan-laravel)
and
[`marciopaiva/infinispan-symfony`](https://github.com/marciopaiva/infinispan-symfony).

## Supported servers

Infinispan 15.0 and newer. CI runs the live-server suite against 15.0,
15.1, 15.2, 16.0 and 16.3. Two features need more than the minimum:
streaming needs 15.1, and `assign_alias` can give a cache an alias no
other cache has only up to 15.2.5, because of a server regression;
moving an existing alias works on every series. 14.0 is not supported. See
[ADR 0028](docs/adr/0028-supported-server-versions.md) for the test
results behind this.

## Install

```toml
[dependencies]
hotrod-protocol = "0.13"
tokio = { version = "1", features = ["full"] }
```

`hotrod-protocol` needs an async runtime: every connect and operation
is async on [Tokio](https://tokio.rs). Built for Rust edition 2021, and
needs Rust 1.88 or newer. TLS,
when used, goes through [`rustls`](https://github.com/rustls/rustls),
never OpenSSL, so there is no system TLS library to install.

## Quick start

Against a single node:

```rust
use hotrod_protocol::{Expiration, HotRodConnection};

let mut conn = HotRodConnection::connect("127.0.0.1:11222", "my-cache").await?;
conn.authenticate_plain("", "user", "password").await?;

conn.put(b"key", b"value", Expiration::Default, Expiration::Default)
    .await?;
let value = conn.get(b"key").await?;
```

Against a cluster, `HotRodClient` tracks topology and routes each
request directly to the node that owns the key, instead of relying on
server-side redirects. `RemoteCache` is the handle for one named cache:
cheap to clone, safe to share across tasks.

```rust
use hotrod_protocol::{Expiration, HotRodClient};

let client = HotRodClient::builder()
    .servers(["cache-1.example.com:11222", "cache-2.example.com:11222"])
    .scram("user", "password")
    .connect()
    .await?;
let cache = client.cache("distributed");

cache
    .put(b"key", b"value", Expiration::Default, Expiration::Default)
    .await?;
let value = cache.get(b"key").await?;
```

The [Rust client guide](https://marciopaiva.github.io/infinispan-hotrod-rs/) covers the rest: TLS, client listeners,
near caching, typed values, remote query and transactions among them.

## Feature matrix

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
| Configurable retry policy, per-node circuit breaker | Yes | Yes | No (no live test injects a mid-operation node failure yet; the ambiguous-execution-on-retry semantics in `docs/adr/0011-retry-policy-and-node-health.md` are documented, not failure-tested against a real server) | Yes (`max_retries` and `server_failure_timeout` options) |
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
| Remote administration (create/remove/list caches, reindex, index schema, config attribute, alias, templates) | Yes | Yes (assigning a new alias fails on Infinispan 15.2.6 and newer, a server regression, see [ADR 0028](docs/adr/0028-supported-server-versions.md)) | Yes | Partial (no config attribute update and no alias assignment) |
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
  ([ADR 0028](docs/adr/0028-supported-server-versions.md)).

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
  exercised against a real server: remote task execution, the retry policy under a live
  mid-operation node failure, and automatic multi-cluster failover.
  See the matching rows' notes in the [feature matrix](#feature-matrix).
- The PHP extension leaves out server-side listener filters and
  converters, two administration calls (configuration attribute update
  and alias assignment) and tracing. Its prebuilt binaries are for Linux
  and macOS; Windows is not supported.

## Layout

* `hotrod-protocol/`: the protocol client itself. No PHP awareness, no
  dependency on the extension crate.
* `php-ext/`: a PHP extension built with
  [`ext-php-rs`](https://github.com/davidcole1340/ext-php-rs) that bridges
  `hotrod-protocol` into PHP.
* `documentation/`: the source of the [Rust client guide](https://marciopaiva.github.io/infinispan-hotrod-rs/)
  in AsciiDoc, laid out like the guides of the Infinispan Go and .NET
  clients (ADR 0039). `ci/build-docs.sh` builds it into HTML, and each
  release attaches it, with the API reference, as `docs.zip`.
* `docs/`: [Architecture Decision Records](docs/adr/) for how each
  phase was scoped, and a [roadmap](docs/roadmap.md) proposal for
  what is left.
* `ci/`: the scripts that start the real Infinispan servers CI and
  local live-server test runs use (plain, TLS, cluster, multi-cluster).
* `bench/`: a small Rust benchmark harness, dev-only, not published.
* `fuzz/`: fuzz targets for the wire-level parsers (`cargo fuzz`).

## Related repositories

The PHP and framework packages live in their own repositories, because
Packagist and crates.io take a package's versions from its repository's
tags. All of them sit on top of this one.

| Repository | What it is | Install |
| --- | --- | --- |
| [infinispan-php](https://github.com/marciopaiva/infinispan-php) | The PIE package for the extension in `php-ext/`, and the prebuilt binaries each release ships | `pie install marciopaiva/infinispan-php` |
| [infinispan-stubs](https://github.com/marciopaiva/infinispan-stubs) | Stubs of the extension's classes, for IDEs, PHPStan and Psalm | `composer require --dev marciopaiva/infinispan-stubs` |
| [infinispan-psr](https://github.com/marciopaiva/infinispan-psr) | PSR-16 and PSR-6 caches and a PHP session handler, for any framework or none | `composer require marciopaiva/infinispan-psr` |
| [infinispan-laravel](https://github.com/marciopaiva/infinispan-laravel) | Laravel cache store, atomic locks and session driver | `composer require marciopaiva/infinispan-laravel` |
| [infinispan-symfony](https://github.com/marciopaiva/infinispan-symfony) | Symfony cache adapter, session handler and lock store, with a bundle | `composer require marciopaiva/infinispan-symfony` |
| [laravel-rust-infinispan](https://github.com/marciopaiva/laravel-rust-infinispan) | Cache and session drivers for [Laravel for Rust](https://laravel.com/rust), on `hotrod-protocol` directly, with no PHP involved | `cargo add laravel-rust-infinispan` |

The PHP packages need the extension; `infinispan-stubs` only describes
it.

## Documentation

* [Rust client guide](https://marciopaiva.github.io/infinispan-hotrod-rs/): each feature with examples that are
  compiled in CI. The [API reference](https://docs.rs/hotrod-protocol)
  is on docs.rs.
* [PHP extension guide](https://marciopaiva.github.io/infinispan-php/):
  the same for the extension, with the framework packages.
* [Architecture Decision Records](docs/adr/): the record of what was
  decided and why, one per architectural choice.
* [Roadmap](docs/roadmap.md): a proposal for ordering the open issues,
  not a commitment.
* [Changelog](hotrod-protocol/CHANGELOG.md): release notes, per
  version.

## Why

No official Hot Rod client exists for Rust, and no PHP client exists for
the Hot Rod protocol either. The closest prior art is a REST-only Rust
client (`infinispan-rs`, archived) and a PHP wrapper around the official
C++ client (`php-hotrod`, unmaintained since its first commits). Neither
implements the binary protocol in a language-native way, and neither is
maintained.

## Questions and bug reports

Ask questions and share ideas in
[Discussions](https://github.com/marciopaiva/infinispan-hotrod-rs/discussions),
for the Rust client, the PHP extension and the framework packages
alike. Report bugs as [issues](https://github.com/marciopaiva/infinispan-hotrod-rs/issues/new/choose).

## License

Dual licensed under MIT or Apache-2.0, at your option. See `LICENSE-MIT`
and `LICENSE-APACHE`.
