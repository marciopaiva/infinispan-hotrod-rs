# infinispan: a PHP extension for Infinispan

[![PHP extension](https://img.shields.io/github/v/release/marciopaiva/infinispan-php.svg?label=PHP%20extension)](https://github.com/marciopaiva/infinispan-php/releases)
[![PHP](https://img.shields.io/packagist/dependency-v/marciopaiva/infinispan-php/php.svg)](https://packagist.org/packages/marciopaiva/infinispan-php)
[![CI](https://github.com/marciopaiva/infinispan-hotrod-rs/actions/workflows/ci.yml/badge.svg)](https://github.com/marciopaiva/infinispan-hotrod-rs/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](../README.md#license)

A PHP extension that talks to [Infinispan](https://infinispan.org) and
Red Hat Data Grid over Hot Rod, their binary protocol. It is built in
Rust on [`hotrod-protocol`](../hotrod-protocol), the client in this
repository, with [`ext-php-rs`](https://github.com/davidcole1340/ext-php-rs).
The design is recorded in
[ADR 0031](../docs/adr/0031-php-extension-design.md).

**Status: pre-release.** It covers the Rust client's features,
apart from server-side listener filters and converters (ADRs 0032 and
0033). The API may still change before 1.0. Prebuilt binaries install
with PIE (see [Install with PIE](#install-with-pie)).

## What it does

- Connects directly to the cluster node that owns each key, and fails
  over when a node goes away, as `hotrod-protocol` does.
- Keeps connections open across requests: a PHP-FPM worker connects
  once and reuses the connection for every request it serves.
- Treats keys and values as bytes. It does no serialization; use
  `serialize`, `igbinary` or JSON as you prefer.

## Requirements

- PHP 8.2 or newer on Linux, non-thread-safe (the PHP-FPM default) or
  thread-safe (FrankenPHP), or on macOS 12 or newer, non-thread-safe.
  CI tests PHP 8.2 to 8.5, the thread-safe build in FrankenPHP, and
  the macOS builds without a server.
- Infinispan 15.0 or newer.
- To build: Rust 1.88 or newer, `clang`, and the PHP development
  headers (`php8.x-dev` on Debian and Ubuntu).

## Build and install

```sh
cargo build -p infinispan --release
sudo cp target/release/libinfinispan.so "$(php-config --extension-dir)/infinispan.so"
echo "extension=infinispan" | sudo tee /etc/php/8.3/mods-available/infinispan.ini
sudo phpenmod infinispan
php -m | grep infinispan
```

## Usage

```php
$client = new Infinispan\Client([
    'servers' => ['cache-1.example.com:11222', 'cache-2.example.com:11222'],
    'username' => 'app',
    'password' => 'secret',
]);
$cache = $client->cache('sessions');

$cache->put('user:42', serialize($user), 300); // TTL in seconds
$user = unserialize($cache->get('user:42') ?? 'N;');

$cache->putIfAbsent('lock:report', getmypid(), 30); // true if stored
$cache->getMultiple(['a', 'b']);                    // ['a' => ..., 'b' => null]
```

The [PHP extension guide](https://marciopaiva.github.io/infinispan-php/) covers the rest, with examples
checked in CI:

* [Client options](https://marciopaiva.github.io/infinispan-php/#_client_options), the
  [connection URI](https://marciopaiva.github.io/infinispan-php/#_connection_uri) and
  [security](https://marciopaiva.github.io/infinispan-php/#_security): SASL and TLS.
* [Cache operations](https://marciopaiva.github.io/infinispan-php/#_cache_operations): expiration, conditional
  and versioned writes, bulk operations and large values.
* [Near caching](https://marciopaiva.github.io/infinispan-php/#_near_caching), [event listeners](https://marciopaiva.github.io/infinispan-php/#_event_listeners),
  [queries](https://marciopaiva.github.io/infinispan-php/#_queries), [iteration](https://marciopaiva.github.io/infinispan-php/#_iteration) and
  [transactions](https://marciopaiva.github.io/infinispan-php/#_transactions).
* [Distributed counters](https://marciopaiva.github.io/infinispan-php/#_distributed_counters) and
  [multimap caches](https://marciopaiva.github.io/infinispan-php/#_multimap_caches).
* [Cache administration](https://marciopaiva.github.io/infinispan-php/#_cache_administration),
  [server tasks](https://marciopaiva.github.io/infinispan-php/#_server_tasks), [monitoring](https://marciopaiva.github.io/infinispan-php/#_monitoring) and
  [error handling](https://marciopaiva.github.io/infinispan-php/#_error_handling).
* [Frameworks](https://marciopaiva.github.io/infinispan-php/#_frameworks): Laravel, Symfony and PSR.

## Install with PIE

```sh
pie install marciopaiva/infinispan-php
```

PIE 1.6.0 or newer installs a prebuilt binary for PHP 8.2 to 8.5 on Linux
(x86_64 and arm64, glibc 2.28+ or musl, thread-safe or not) and on
macOS (Apple Silicon and Intel, with the Xcode Command Line Tools).
glibc 2.28 covers RHEL 8 and its rebuilds, Debian 11 and Ubuntu 20.04
and newer. The package and its release workflow live in
[marciopaiva/infinispan-php](https://github.com/marciopaiva/infinispan-php).

## Stubs for IDEs and static analysis

```sh
composer require --dev marciopaiva/infinispan-stubs
```

The package holds `infinispan.stub.php`, released with each version of
the extension under the same number. PhpStorm and Intelephense index it
from `vendor/`, PHPStan picks it up through `phpstan/extension-installer`,
and Psalm reads it from `<stubs>`. See
[marciopaiva/infinispan-stubs](https://github.com/marciopaiva/infinispan-stubs).

## Not in this version

Server-side listener filters and converters, which need Java code
deployed on the server. Two administration calls, updating a cache's
configuration attribute and assigning an alias. Tracing. The Laravel and Symfony integrations are separate
Composer packages: `marciopaiva/infinispan-laravel` and
`marciopaiva/infinispan-symfony`.

## Tests

```sh
cargo test -p infinispan
cargo build -p infinispan
cp "$(php-config --extension-dir)/build/run-tests.php" /tmp/
php /tmp/run-tests.php -d extension=$PWD/target/debug/libinfinispan.so php-ext/tests/phpt
```

The `1xx` tests need a server: start one with `ci/infinispan/setup.sh`
and set `INFINISPAN_LIVE=1`. CI also runs `tests/fork.php` and
`tests/fpm/run.sh`, a PHP-FPM pool that checks each worker connects
once.

`infinispan.stub.php` is written by hand, with array shapes for the
options and results. `tests/stub-signatures.php` prints every class and
function signature, from the loaded extension or from the stub, and CI
fails when the two differ:

```sh
php -d extension=$PWD/target/debug/libinfinispan.so php-ext/tests/stub-signatures.php > /tmp/ext.txt
php php-ext/tests/stub-signatures.php php-ext/infinispan.stub.php | diff - /tmp/ext.txt
```
