# ADR 0031: Design of the PHP extension

## Status

Accepted. The maintainer approved the recommendations below and the
spike that tested decision 1, whose results are at the end. Adding
`ext-php-rs` to `php-ext` is approved with it. Widening the PHP API
beyond decision 3 still goes back to the maintainer.

## Context

`php-ext` is still a stub with no `ext-php-rs` dependency. The roadmap
("PHP: not just a wrapper") already sets the direction: a synchronous
PHP API over Tokio, aimed at PSR-16, a Symfony cache adapter and a
session handler rather than at mirroring the Rust API. ADR 0012 adds
that values cross as bytes, with serialization chosen explicitly.

What is still open is how a Tokio-based client lives inside PHP's
process model, and how much of it PHP should see first. The Rust side
is ready for it: `hotrod-protocol` is published, tested against
Infinispan 15.0 to 16.3, and has a builder (ADR 0030) that takes
`host:port` names and authenticates in one step, which maps directly
onto a PHP constructor taking an options array.

PHP-FPM, the common deployment, runs a master process that loads
extensions (`MINIT`) and then forks workers. Each worker serves one
request at a time, for many requests. Threads do not survive `fork`,
and a Tokio runtime is threads plus state.

## Decisions to make

### 1. Where the Tokio runtime lives

**Recommended:** one runtime per process, created lazily on the first
Infinispan call, never in `MINIT`, so it is always created after the
FPM fork. It is a current-thread runtime, and every PHP method runs
its operation with `block_on`. The extension records the process ID
with the runtime; if a call sees a different one (a CLI script that
used `pcntl_fork`), it drops the inherited runtime and clients without
using them and builds new ones.

*Alternative:* a multi-thread runtime with one worker thread per
process. Background tasks (topology refresh, the multi-cluster
switch-back monitor, listeners) would keep running between requests.
That costs one extra thread per FPM worker, and only matters once
listeners are exposed, which this proposal leaves out of the first
release. With a current-thread runtime those tasks make progress only
while a PHP call is running, which is enough for request-scoped
operations.

### 2. Connection lifetime

**Recommended:** clients persist across requests within a worker,
keyed by the full configuration (servers, TLS, credentials, limits),
the way `phpredis` persistent connections do. The process must keep the
credentials anyway, to reconnect after a fork, so the key holds them;
it has no `Debug` and is never logged. Keying by a hash instead would
save nothing and risk two configurations sharing a client. A
worker opens connections lazily and uses one at a time, so the
cluster sees about one connection per worker per node, however large
the pool limit is. The number of distinct persistent clients per
worker is capped, with the least recently used dropped first.

*Alternative:* a client per request. It is simpler, but pays the TCP,
TLS and SASL handshakes on every request, which defeats the point of
a binary protocol for a cache.

### 3. What PHP sees in the first release

**Recommended**, deliberately small:

```php
$client = new Infinispan\Client([
    'servers' => ['cache-1:11222', 'cache-2:11222'],
    'username' => 'app',
    'password' => 'secret',
    'sasl_mechanism' => 'SCRAM-SHA-512',
    'tls' => ['server_name' => 'cache-1', 'ca_file' => '/etc/ssl/ca.pem'],
    'timeout' => 5.0,
]);
$cache = $client->cache('sessions');
$cache->put('key', 'value', ttl: 300);
$value = $cache->get('key'); // ?string
```

* `Infinispan\Cache`: `get`, `put`, `putIfAbsent`, `replace`, `remove`,
  `containsKey`, `getMultiple`, `putMultiple`, `clear`. Keys and values
  are PHP strings, passed as bytes. The extension does no
  serialization; callers pick `serialize`, `igbinary` or JSON.
* Exceptions: `Infinispan\Exception` as the base, with
  `ConnectionException`, `TimeoutException`, `AuthenticationException`
  and `ServerException`, mapped from `hotrod_protocol::Error`.
* Left out of the first release: listeners, remote query, streaming,
  transactions, counters, multimap, near cache and administration.
  Each can be added later without breaking the first API.

### 4. Framework integrations

**Recommended:** PSR-16, the Symfony adapter and the session handler
live in a separate Composer package written in PHP, on top of the
extension. They are thin, change with their frameworks' interfaces,
and are far easier to maintain and test in PHP than across the Zend
boundary. The extension stays a small, stable core.

*Alternative:* implement them inside the extension. This saves one
package, but every interface change in PSR or Symfony then needs a
native build and release.

### 5. Supported PHP builds

**Recommended:** PHP 8.2 and newer, non-thread-safe (NTS) builds, on
Linux x86_64 and aarch64 first. NTS is what PHP-FPM uses on every
major distribution. The code keeps its process-wide state behind
`OnceLock` and `Mutex` anyway, so thread-safe (ZTS) builds such as
FrankenPHP can be added later, as a CI target, without a redesign.
macOS follows when there is demand; Windows is out of scope.

macOS binaries came later, in ADR 0035.

### 6. Distribution

**Recommended:** PIE (PHP Installer for Extensions, the PHP
Foundation's successor to PECL), with prebuilt binaries attached to
each GitHub Release for every supported PHP version and platform.
Building from source then needs Rust, `clang` (for `bindgen`) and the
PHP development headers, documented for those who want it.

**How it was implemented** (decided on 2026-12-06):

* The extension has no `config.m4`, so PIE cannot build it from source.
  It ships only as pre-packaged binaries, which PIE 1.6.0 and newer
  install on Linux: `pie install` works, `pie build` does not.
* CI builds 16 binaries: PHP 8.2 to 8.5, on x86_64 and arm64, against
  glibc and musl. They are named
  `php_infinispan-{version}_php{X.Y}-{arch}-linux-{libc}-nts.zip`, with
  `infinispan.so` inside. The glibc builds use Debian 12 images, so they
  need glibc 2.36 or newer. ADR 0036 later lowered that floor to 2.28.
* Packagist takes a package's versions from its repository's tags, and
  this repository's tags belong to `hotrod-protocol`. So the PIE package
  lives in a separate repository, `marciopaiva/infinispan-php`, holding
  only its `composer.json`, README and release workflow. On a tag
  `vX.Y.Z` that workflow checks out this repository at the tag
  `php-ext-vX.Y.Z`, builds the binaries with
  `php-ext/ci/build-binary.sh`, and attaches them to its own release.
  The source stays here.

### 7. Dependencies

Adding to `php-ext` only, never to `hotrod-protocol`:

* `ext-php-rs` 0.17, MIT or Apache-2.0, actively maintained. It is
  pre-1.0 and has broken its API between minor releases before, so it
  is pinned to a minor version and upgraded deliberately.
* `tokio` with the `rt` feature, already in the tree through
  `hotrod-protocol`.

### 8. Testing

**Recommended:** Rust unit tests for the conversions and the error
mapping, plus `.phpt` tests run by `run-tests.php` in CI against the
same Infinispan fixture the live tests use. One CI job runs a small
PHP-FPM pool with several workers, to check the fork rule from
decision 1 for real.

## Consequences

If these recommendations are accepted:

* The first PHP release is a small, synchronous, bytes-in bytes-out
  cache client, useful on its own and as the base for the Composer
  package.
* `hotrod-protocol` changes only if the bridge finds a real gap, and
  then through its own Propose step.
* Each feature added to the PHP API later widens what PHP userland
  sees, so it goes back to the maintainer under the working agreement.

## Spike results

A spike on branch `spike/php-ext` (not merged) built decisions 1 to 3
in about 250 lines with `ext-php-rs` 0.17.1 and PHP 8.3 (NTS), using
`HotRodClient::builder` (ADR 0030). Its CI job ran against Infinispan
15.1:

* **The runtime survives PHP-FPM's model.** A pool of 4 static workers
  served 200 requests, each a binary-safe put, get and remove. Every
  worker built its runtime in its own process (none in the master), and
  each connected exactly once for its 50 requests. So persistent
  clients work as decision 2 intends.
* **The fork rule works.** A CLI script that connected and then called
  `pcntl_fork`: the child built a new runtime and client and used them;
  the parent kept working on its own, and saw the child's write.
* **Latency is low.** 1,000 sequential put and get pairs of 1 KiB took
  about 283 microseconds per pair in one process, including the
  `block_on` round trip.
* **Errors cross as typed exceptions**, and Rust panics are caught by
  `ext-php-rs` at every entry point.

It also found three things the real extension must handle:

* A wrong password arrives as `Error::Server` with status `0x85`, the
  generic server error, whose message names
  `java.lang.SecurityException`. The spike reported it as
  `ServerException`; the mapping must recognize that message and throw
  `AuthenticationException`.
* Once `php-ext` depends on `ext-php-rs`, `cargo clippy --all-targets`
  and `cargo test --workspace` need PHP development headers and `clang`.
  The CI `test` job must install them, or `php-ext` must leave the
  workspace's default members so that `hotrod-protocol` contributors
  are not forced to install PHP.
* `tokio::net::lookup_host` uses Tokio's blocking thread pool, so even
  a current-thread runtime owns threads. That is why a runtime inherited
  across a fork is leaked, never dropped: dropping it would wait on
  threads that do not exist in the child.

## Open questions

* The extension's PHP name (`infinispan` is the obvious choice) and the
  Composer package's name and repository.
* Whether the Composer package should also carry a Laravel (PHP) cache
  and session driver, alongside PSR-16 and Symfony.
* Whether a PHP release should track `hotrod-protocol` versions or
  have its own numbering.
