<div align="center">

<img src="docs/assets/logo.svg" width="96" alt="">

# infinispan-hotrod-rs

**A pure Rust client for [Infinispan](https://infinispan.org) and Red Hat Data Grid, and the PHP extension built on it.**

[![CI](https://img.shields.io/github/actions/workflow/status/marciopaiva/infinispan-hotrod-rs/ci.yml?branch=main&style=flat-square&label=CI)](https://github.com/marciopaiva/infinispan-hotrod-rs/actions/workflows/ci.yml)
[![crates.io](https://img.shields.io/crates/v/hotrod-protocol?style=flat-square&label=crates.io&color=0ea5e9)](https://crates.io/crates/hotrod-protocol)
[![PHP extension](https://img.shields.io/github/v/release/marciopaiva/infinispan-php?style=flat-square&label=PHP%20extension&color=6366f1)](https://github.com/marciopaiva/infinispan-php/releases)
[![License](https://img.shields.io/crates/l/hotrod-protocol?style=flat-square&color=0ea5e9)](#license)

[Packages](#packages) · [Quick start](#quick-start) · [Features](#features) · [Rust guide](https://marciopaiva.github.io/infinispan-hotrod-rs/) · [PHP guide](https://marciopaiva.github.io/infinispan-php/)

</div>

- **Speaks Hot Rod**, Infinispan's binary protocol, natively: no JVM, C++ library or OpenSSL
- **Cluster aware**: sends each request to the node that owns the key, and fails over when a node goes away
- **Close to the Java client**: near caching, listeners, queries, transactions, counters and more
- **Tested on real servers**: CI runs against Infinispan 15.0, 15.1, 15.2, 16.0 and 16.3

> [!NOTE]
> Both the client and the extension are pre-1.0: a minor version may still break the API. See the [stability policy](docs/adr/0027-api-stability-policy.md).

## Packages

| You use | Package | Install |
|---|---|---|
| Rust | [hotrod-protocol](hotrod-protocol) | `cargo add hotrod-protocol` |
| Laravel for Rust | [laravel-rust-infinispan](https://github.com/marciopaiva/laravel-rust-infinispan) | `cargo add laravel-rust-infinispan` |
| PHP | [infinispan-php](https://github.com/marciopaiva/infinispan-php) | `pie install marciopaiva/infinispan-php` |
| Laravel | [infinispan-laravel](https://github.com/marciopaiva/infinispan-laravel) | `composer require marciopaiva/infinispan-laravel` |
| Symfony | [infinispan-symfony](https://github.com/marciopaiva/infinispan-symfony) | `composer require marciopaiva/infinispan-symfony` |
| Any PHP framework (PSR-6, PSR-16) | [infinispan-psr](https://github.com/marciopaiva/infinispan-psr) | `composer require marciopaiva/infinispan-psr` |
| An IDE, PHPStan or Psalm | [infinispan-stubs](https://github.com/marciopaiva/infinispan-stubs) | `composer require --dev marciopaiva/infinispan-stubs` |

The Laravel, Symfony and PSR packages need the PHP extension.

## Quick start

**1. Start a server** and create a cache. Skip this step if you already have them.

```shell
docker run -d --name infinispan -p 11222:11222 \
  -e USER=admin -e PASS=secret docker.io/infinispan/server:16.3

# Once the server is up
curl --digest -u admin:secret -H 'Content-Type: application/json' \
  -d '{"local-cache": {}}' http://127.0.0.1:11222/rest/v2/caches/my-cache
```

**2. Use it from Rust**, after `cargo add hotrod-protocol` and `cargo add tokio --features full`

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

**Or from PHP**, after `pie install marciopaiva/infinispan-php`

```php
$client = new Infinispan\Client([
    'servers' => ['127.0.0.1:11222'],
    'username' => 'admin',
    'password' => 'secret',
]);
$cache = $client->cache('my-cache');

$cache->put('key', 'value', 300); // TTL in seconds
echo $cache->get('key');
```

The [Rust guide](https://marciopaiva.github.io/infinispan-hotrod-rs/) and the [PHP guide](https://marciopaiva.github.io/infinispan-php/) cover everything else, with examples checked in CI.

## Features

| Feature | Rust | PHP |
|---|:---:|:---:|
| Core, bulk and versioned operations, expiration | ✅ | ✅ |
| Cluster routing, retries, multi-cluster failover | ✅ | ✅ |
| TLS and mutual TLS | ✅ | ✅ |
| SCRAM, DIGEST, PLAIN, EXTERNAL and OAuth authentication | ✅ | ✅ |
| Near caching and event listeners | ✅ | ✅ |
| Queries and continuous queries (Ickle, Protobuf) | ✅ | ✅ |
| Transactions (one-phase commit) | ✅ | ✅ |
| Counters, multimaps, iteration and streams | ✅ | ✅ |
| Cache administration and server tasks | ✅ | Partial |
| Typed values and request flags | ✅ | No |
| Local tracing spans | ✅ | No |
| Kerberos (GSSAPI) authentication | [No](https://github.com/marciopaiva/infinispan-hotrod-rs/issues/9) | No |

The [feature matrix](docs/feature-matrix.md) compares each one with the Java client, says what is tested against a real server, and lists the known limitations.

## Requirements

- **Server**: Infinispan 15.0 or newer. Streams need 15.1. See [supported servers](docs/adr/0028-supported-server-versions.md).
- **Rust**: 1.88 or newer, with [Tokio](https://tokio.rs)
- **PHP**: 8.2 or newer, on Linux or macOS

## Development

```shell
cargo test                                # Unit tests

ci/infinispan/setup.sh                    # Tests against a real server
cargo test --test live_server -- --ignored \
  --skip cluster_ --skip tls_ --skip multicluster_ --skip interop_
ci/infinispan/teardown.sh
```

| Folder | Contents |
|---|---|
| [`hotrod-protocol/`](hotrod-protocol) | The Rust client |
| [`php-ext/`](php-ext) | The PHP extension |
| [`documentation/`](documentation) | Source of the Rust guide |
| [`docs/`](docs) | [Design decisions](docs/adr), [roadmap](docs/roadmap.md) and feature matrix |
| [`ci/`](ci), [`bench/`](bench), [`fuzz/`](fuzz) | Test servers, benchmarks and fuzz targets |

Ask questions in the [Discussions](https://github.com/marciopaiva/infinispan-hotrod-rs/discussions), and report bugs as [issues](https://github.com/marciopaiva/infinispan-hotrod-rs/issues/new/choose).

## License

[MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your option.
