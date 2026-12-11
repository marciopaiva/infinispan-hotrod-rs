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

The [Rust client guide](https://github.com/marciopaiva/infinispan-hotrod-rs/blob/main/documentation/titles/rust-client/rust-client.adoc)
walks through each feature with examples that are compiled in CI. The
sections below are a quick tour.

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

`get_and_put`, `get_and_replace` and `get_and_remove` return the value
a write replaced, as the Java client's `FORCE_RETURN_VALUE` flag does.
`with_flags` gives a handle that sends request flags with each of its
operations, such as skipping the cache store or the listeners:

```rust
use hotrod_protocol::Flags;

let previous = cache
    .get_and_put(b"key", b"new", Expiration::Default, Expiration::Default)
    .await?;
let quiet = cache.with_flags(Flags::SKIP_CACHE_LOAD | Flags::SKIP_LISTENER_NOTIFICATION);
quiet.remove(b"key").await?;
```

A `RemoteCache` can also register a client listener, delivered on its
own dedicated connection as `CacheEvent`s pulled one at a time. A
later `HotRodClient::switch_to_cluster` call (or automatic failover)
terminates it with `Error::ListenerClusterSwitched`, the same as a
dropped connection: register a new one against the now-active
cluster instead of expecting this one to follow:

```rust
let mut listener = cache.listen().await?;
while let Some(event) = listener.next().await {
    match event? {
        CacheEvent::Created { key, .. } => println!("created {key:?}"),
        CacheEvent::Removed { key, .. } => println!("removed {key:?}"),
        _ => {}
    }
}
```

`near_cache` wraps a `RemoteCache` with a bounded local cache for `get`,
invalidated through a listener running in the background. Everything
besides `get`/`put`/`remove`/`clear` is still reached straight through
to the underlying `RemoteCache`:

```rust
use hotrod_protocol::NearCacheOptions;

let near = cache.near_cache(NearCacheOptions::default()).await?;
near.put(b"key", b"value", Expiration::Default, Expiration::Default)
    .await?;
let value = near.get(b"key").await?; // served from the network once, cached after
let count = near.size().await?; // reached through to the underlying RemoteCache
```

`typed` wraps a `RemoteCache` with a typed façade: marshal/unmarshal
keys and values through a `Marshaller` instead of handling raw bytes
directly. `BytesMarshaller`/`Utf8Marshaller` ship built in; implement
`Marshaller` yourself for JSON, Protobuf or anything else:

```rust
use hotrod_protocol::Utf8Marshaller;

let typed = cache.typed(Utf8Marshaller, Utf8Marshaller);
typed
    .put(&"key".to_string(), &"value".to_string(), Expiration::Default, Expiration::Default)
    .await?;
let value = typed.get(&"key".to_string()).await?;
```

`get_stream`/`put_stream` read or write a value in chunks instead of
buffering it whole:

```rust
let mut put = cache
    .put_stream(b"key", Expiration::Default, Expiration::Default, 8192)
    .await?;
put.write_chunk(&data).await?; // call as many times as needed
put.finish().await?; // nothing is written until this commits it

let mut get = cache.get_stream(b"key", 8192).await?.expect("entry exists");
while let Some(chunk) = get.next_chunk().await? {
    process(chunk);
}
```

`iter`/`iter_with` walk every entry in the cache server-side, one batch
at a time, instead of requiring the caller to already know every key.
On a cluster, this opens one cursor per node in turn, covering every
segment:

```rust
let mut entries = cache.iter().await?;
while let Some(entry) = entries.next_entry().await? {
    process(entry.key, entry.value);
}
```

`statistics`/`reset_statistics` report hit/miss counts and average
read/store/remove time for a `RemoteCache`, always collected (no
configuration flag needed); `near_cache_statistics` reports the same
idea for a near cache's own hit/miss/invalidation counts and current
local size. `pool_statistics` reports idle and checked-out connection
counts per node, with no Java client equivalent:

```rust
let stats = cache.statistics();
println!("{} hits, {} misses", stats.remote_hits, stats.remote_misses);

for pool in client.pool_statistics() {
    println!("{}: {} idle, {} checked out", pool.address, pool.idle_connections, pool.checked_out_connections);
}
```

Every operation also opens a [`tracing`](https://docs.rs/tracing) span
named `hotrod_operation`, carrying the cache name and the operation's
name and duration (never the key or value), with an error event on
failure. Install any `tracing` subscriber to see them; without one,
this costs nothing:

```rust
tracing_subscriber::fmt::init(); // or any other subscriber
cache.get(b"key").await?; // now shows up as a span in whatever the subscriber does with it
```

`register_proto_schema` registers a `.proto` schema with the server;
`query` runs an Ickle query, with named parameters and paging, against
entries stored in that schema's format:

```rust
client
    .register_proto_schema("book.proto", "package demo;\nmessage Book {\n  optional string title = 1;\n}\n")
    .await?;

let result = cache
    .query("FROM demo.Book WHERE title = :title")
    .param("title", QueryValue::String("Dune".to_string()))
    .max_results(10)
    .execute()
    .await?;

for row in result.rows {
    if let QueryRow::Entity(bytes) = row {
        // decode `bytes` with whatever Marshaller matches the Book schema
    }
}

let removed = cache
    .query("DELETE FROM demo.Book WHERE title = :title")
    .param("title", QueryValue::String("Dune".to_string()))
    .execute_statement()
    .await?;
```

`stream` pages through a large result set instead of buffering it all
in one `QueryResult`: there is no server-side cursor for query
results on this wire, so this repeats the request with an advancing
offset, `page_size` rows at a time:

```rust
let mut rows = cache.query("FROM demo.Book").stream(100);
while let Some(row) = rows.next_row().await? {
    if let QueryRow::Entity(bytes) = row {
        // decode `bytes` with whatever Marshaller matches the Book schema
    }
}
```

`typed`'s own `query` unmarshals a whole-entity row through the
value marshaller instead of returning raw bytes; a projected column
still comes back as `QueryValue`, since it is already scalar-typed:

```rust
let typed = cache.typed(BytesMarshaller, Utf8Marshaller);
let result = typed.query("FROM demo.Book WHERE title = :title").execute().await?;
```

`administration` creates, removes and lists caches, no shell or REST
access to the server needed. `CacheConfig::Template` names an
existing template; `CacheConfig::Definition` passes a full
configuration document (XML, a bare fragment, JSON or YAML,
auto-detected server-side) instead, which does not depend on the
server having a given template predefined (confirmed against a real
server to not always be the case: see
`docs/adr/0014-remote-administration.md`'s "Corrected mid-flight"):

```rust
use hotrod_protocol::{AdminFlag, CacheConfig};

client
    .administration()
    .with_flags([AdminFlag::Volatile])
    .create_cache(
        "sessions",
        CacheConfig::Definition(
            "<distributed-cache><encoding media-type=\"application/octet-stream\"/></distributed-cache>".to_string(),
        ),
    )
    .await?;

let names = client.administration().cache_names().await?;
client.administration().remove_cache("sessions").await?;
```

`reindex_cache`/`update_index_schema`/`update_configuration_attribute`/
`assign_alias` and `create_template`/`remove_template` round out the
rest of the confirmed-real `@@cache@...`/`@@template@...` tasks on
the same `administration()` handle:

```rust
client.administration().reindex_cache("sessions").await?;
client
    .administration()
    .update_configuration_attribute("sessions", "clustering.remote-timeout", "30000")
    .await?;
client.administration().assign_alias("web-sessions", "sessions").await?;
```

`execute` runs an arbitrary server-side named task, not just the
built-in remote-administration ones: the same `EXEC_REQUEST`/
`EXEC_RESPONSE` mechanism, against this cache rather than at the
cache-manager level. Params and the result are raw bytes; the task's
own contract decides how to interpret them. `execute_near` takes an
extra routing key, sent to that key's owner but never put on the wire
itself:

```rust
let result = cache
    .execute("my-task", &[("greeting".to_string(), b"hello".to_vec())])
    .await?;

let result = cache
    .execute_near("my-task", &[], b"some-key")
    .await?;
```

`counters` defines and uses distributed counters. A `StrongCounter`
is atomic and, if bounded, rejects an update that would cross its
configured bound; a `WeakCounter` is cheaper but does not support
`compare_and_swap`/`get_and_set`:

```rust
use hotrod_protocol::{CounterConfiguration, CounterType, Storage};

let counters = client.counters();
counters
    .define(
        "requests-served",
        CounterConfiguration {
            counter_type: CounterType::UnboundedStrong,
            initial_value: 0,
            storage: Storage::Persistent,
        },
    )
    .await?;

let counter = counters.strong_counter("requests-served");
let total = counter.increment_and_get().await?;

let mut listener = counter.listen().await?;
while let Some(event) = listener.next().await {
    let event = event?;
    println!("{} -> {}", event.old_value, event.new_value);
}
```

`multimap_cache` is a cache where each key maps to a collection of
values instead of one. Not a special cache type server-side: the
named cache still has to exist, the same as any other:

```rust
let tags = client.multimap_cache("tags-by-user", true);
tags.put(b"user:42", b"admin", Expiration::Default, Expiration::Default).await?;
tags.put(b"user:42", b"beta-tester", Expiration::Default, Expiration::Default).await?;
let values = tags.get(b"user:42").await?; // every value stored under this key
```

`typed` wraps a `MultimapCache` the same way it wraps a
`RemoteCache`, returning `Vec<V>` instead of `Vec<Vec<u8>>`:

```rust
let typed_tags = tags.typed(Utf8Marshaller, Utf8Marshaller);
typed_tags.put(&"user:42".to_string(), &"admin".to_string(), Expiration::Default, Expiration::Default).await?;
let values = typed_tags.get(&"user:42".to_string()).await?;
```

`begin_transaction` starts a local, optimistic transaction against a
cache configured transactional (`NON_XA`) server-side.
`get`/`put`/`remove` stay local until `commit` sends every pending
write in one request; a conflicting concurrent write rolls the whole
transaction back instead of committing either side's change:

```rust
let mut tx = cache.begin_transaction();
tx.put(b"key", b"value", Expiration::Default, Expiration::Default);
let value = tx.get(b"key").await?; // read-your-own-writes within the transaction
tx.commit().await?; // or tx.rollback() to discard everything above
```

## License

Dual licensed under MIT or Apache-2.0, at your option. See the
repository's `LICENSE-MIT` and `LICENSE-APACHE`.
