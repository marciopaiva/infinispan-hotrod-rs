<div align="center">

<img src="https://raw.githubusercontent.com/marciopaiva/infinispan-hotrod-rs/main/docs/assets/logo.svg" width="96" alt="">

# hotrod-protocol

**A pure Rust client for [Infinispan](https://infinispan.org) and Red Hat Data Grid, over the Hot Rod binary protocol.**

[![CI](https://img.shields.io/github/actions/workflow/status/marciopaiva/infinispan-hotrod-rs/ci.yml?branch=main&style=flat-square&label=CI)](https://github.com/marciopaiva/infinispan-hotrod-rs/actions/workflows/ci.yml)
[![crates.io](https://img.shields.io/crates/v/hotrod-protocol?style=flat-square&label=crates.io&color=0ea5e9)](https://crates.io/crates/hotrod-protocol)
[![docs.rs](https://img.shields.io/docsrs/hotrod-protocol?style=flat-square)](https://docs.rs/hotrod-protocol)
[![License](https://img.shields.io/crates/l/hotrod-protocol?style=flat-square&color=0ea5e9)](#license)

[Guide](https://marciopaiva.github.io/infinispan-hotrod-rs/) · [API reference](https://docs.rs/hotrod-protocol) · [Feature matrix](https://github.com/marciopaiva/infinispan-hotrod-rs/blob/main/docs/feature-matrix.md) · [Changelog](https://github.com/marciopaiva/infinispan-hotrod-rs/blob/main/hotrod-protocol/CHANGELOG.md)

</div>

- **Async on Tokio**, with cheap clones you can share across tasks
- **Cluster aware**: sends each request to the node that owns the key, and fails over when a node goes away
- **TLS through rustls**: no OpenSSL to install
- **Close to the Java client**: near caching, listeners, queries, transactions, counters and more

It needs Rust 1.88 or newer and Infinispan 15.0 or newer. The API is pre-1.0: a minor version may still break it.

## Quick start

```shell
cargo add hotrod-protocol
cargo add tokio --features full
```

```rust
use hotrod_protocol::{Expiration, HotRodClient};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = HotRodClient::builder()
        .servers(["127.0.0.1:11222"])
        .scram("admin", "secret")
        .connect()
        .await?;
    let cache = client.cache("my-cache");

    cache
        .put(b"key", b"value", Expiration::Default, Expiration::Default)
        .await?;
    assert_eq!(cache.get(b"key").await?.as_deref(), Some(&b"value"[..]));

    Ok(())
}
```

One or two servers are enough: the client discovers the rest of the cluster. The same setup also fits in the URI the Java, Go and .NET clients share, with `hotrods://` for TLS:

```rust
use hotrod_protocol::ClientBuilder;

let client = ClientBuilder::from_uri(
    "hotrods://user:password@cache-1.example.com,cache-2.example.com?trust_ca=/etc/ca.pem",
)?
.connect()
.await?;
```

No server at hand? The [repository's quick start](https://github.com/marciopaiva/infinispan-hotrod-rs#quick-start) starts one in a container.

## Learn more

| Topic | In the guide |
|---|---|
| Connecting safely | [Authentication and TLS](https://marciopaiva.github.io/infinispan-hotrod-rs/#_security) |
| Reading and writing | [Cache operations](https://marciopaiva.github.io/infinispan-hotrod-rs/#_cache_operations), [typed caches](https://marciopaiva.github.io/infinispan-hotrod-rs/#_typed_caches), [iteration](https://marciopaiva.github.io/infinispan-hotrod-rs/#_iteration) |
| Reacting to changes | [Near caching](https://marciopaiva.github.io/infinispan-hotrod-rs/#_near_caching), [event listeners](https://marciopaiva.github.io/infinispan-hotrod-rs/#_event_listeners) |
| Searching | [Queries](https://marciopaiva.github.io/infinispan-hotrod-rs/#_queries) |
| Coordinating | [Transactions](https://marciopaiva.github.io/infinispan-hotrod-rs/#_transactions), [counters](https://marciopaiva.github.io/infinispan-hotrod-rs/#_distributed_counters), [multimaps](https://marciopaiva.github.io/infinispan-hotrod-rs/#_multimap_caches) |
| Operating | [Administration](https://marciopaiva.github.io/infinispan-hotrod-rs/#_cache_administration), [server tasks](https://marciopaiva.github.io/infinispan-hotrod-rs/#_server_tasks), [monitoring](https://marciopaiva.github.io/infinispan-hotrod-rs/#_monitoring) |

Using Laravel for Rust? [laravel-rust-infinispan](https://crates.io/crates/laravel-rust-infinispan) has ready-made cache and session drivers.

## License

[MIT](https://github.com/marciopaiva/infinispan-hotrod-rs/blob/main/LICENSE-MIT) or [Apache-2.0](https://github.com/marciopaiva/infinispan-hotrod-rs/blob/main/LICENSE-APACHE), at your option.
