# hotrod-protocol

[![crates.io](https://img.shields.io/crates/v/hotrod-protocol.svg)](https://crates.io/crates/hotrod-protocol)
[![docs.rs](https://docs.rs/hotrod-protocol/badge.svg)](https://docs.rs/hotrod-protocol)
[![CI](https://github.com/marciopaiva/infinispan-hotrod-rs/actions/workflows/ci.yml/badge.svg)](https://github.com/marciopaiva/infinispan-hotrod-rs/actions/workflows/ci.yml)
[![MSRV](https://img.shields.io/crates/msrv/hotrod-protocol.svg)](https://crates.io/crates/hotrod-protocol)
[![License](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](#license)

Pure Rust client for the Hot Rod binary wire protocol used by
[Infinispan](https://infinispan.org) and Red Hat Data Grid.

## Status

`hotrod-protocol` implements nearly all of the official Java client's
feature set: the core cache API, cluster-aware routing, TLS, client
listeners, near caching, transactions, distributed counters, multimap
caches, remote query, remote task execution and remote
administration. See the
[root README's feature matrix](https://github.com/marciopaiva/infinispan-hotrod-rs#feature-matrix)
for the full comparison against the Java client, including which
parts are validated against a real server and not just the
fake-server harness the rest of the unit tests use; the
[ADRs](https://github.com/marciopaiva/infinispan-hotrod-rs/tree/main/docs/adr)
for how each phase was scoped; and the
[changelog](https://github.com/marciopaiva/infinispan-hotrod-rs/blob/main/hotrod-protocol/CHANGELOG.md)
for release notes.

## Usage

The [Rust client guide](https://marciopaiva.github.io/infinispan-hotrod-rs/)
walks through each feature with examples that are compiled in CI, and
the [API reference](https://docs.rs/hotrod-protocol) documents every
type. Below is the shortest path to a working client.

```rust
use hotrod_protocol::{Expiration, HotRodConnection};

let mut conn = HotRodConnection::connect("127.0.0.1:11222", "").await?;
conn.authenticate_plain("", "user", "password").await?;
// Or: conn.authenticate_scram("user", "password").await?;
// Or: conn.authenticate_digest("user", "password").await?;

conn.put(b"key", b"value", Expiration::Default, Expiration::Default)
    .await?;
let value = conn.get(b"key").await?;
```

Against a distributed cache spread over a cluster, `HotRodClient`
tracks topology and routes each request directly to its owning node.
Unlike `HotRodConnection`, it is not bound to one cache: `cache` returns
a `RemoteCache` handle for a named cache, and both the client and its
cache handles are cheap to clone and share across tasks, since their
operations take `&self`:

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

The same setup fits in one `hotrod://` URI, the format the Java, Go and
.NET clients share; `hotrods://` connects over TLS. The doc comment on
`ClientBuilder::from_uri` lists the query keys it accepts:

```rust
use hotrod_protocol::ClientBuilder;

let client = ClientBuilder::from_uri(
    "hotrods://user:password@cache-1.example.com,cache-2.example.com?trust_ca=/etc/ca.pem",
)?
.connect()
.await?;
```

The guide covers the rest:

* [Security](https://marciopaiva.github.io/infinispan-hotrod-rs/#_security): SASL mechanisms and TLS, mutual TLS included.
* [Cache operations](https://marciopaiva.github.io/infinispan-hotrod-rs/#_cache_operations): expiration, conditional and
  versioned writes, previous values, request flags, bulk operations and
  streams of large values.
* [Typed caches](https://marciopaiva.github.io/infinispan-hotrod-rs/#_typed_caches), [near caching](https://marciopaiva.github.io/infinispan-hotrod-rs/#_near_caching)
  and [event listeners](https://marciopaiva.github.io/infinispan-hotrod-rs/#_event_listeners).
* [Queries](https://marciopaiva.github.io/infinispan-hotrod-rs/#_queries), [iteration](https://marciopaiva.github.io/infinispan-hotrod-rs/#_iteration) and
  [transactions](https://marciopaiva.github.io/infinispan-hotrod-rs/#_transactions).
* [Distributed counters](https://marciopaiva.github.io/infinispan-hotrod-rs/#_distributed_counters) and
  [multimap caches](https://marciopaiva.github.io/infinispan-hotrod-rs/#_multimap_caches).
* [Cache administration](https://marciopaiva.github.io/infinispan-hotrod-rs/#_cache_administration),
  [server tasks](https://marciopaiva.github.io/infinispan-hotrod-rs/#_server_tasks) and [monitoring](https://marciopaiva.github.io/infinispan-hotrod-rs/#_monitoring).

## License

Dual licensed under MIT or Apache-2.0, at your option. See the
repository's `LICENSE-MIT` and `LICENSE-APACHE`.
