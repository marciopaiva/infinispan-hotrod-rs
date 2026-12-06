# infinispan: a PHP extension for Infinispan

A PHP extension that talks to [Infinispan](https://infinispan.org) and
Red Hat Data Grid over Hot Rod, their binary protocol. It is built in
Rust on [`hotrod-protocol`](../hotrod-protocol), the client in this
repository, with [`ext-php-rs`](https://github.com/davidcole1340/ext-php-rs).
The design is recorded in
[ADR 0031](../docs/adr/0031-php-extension-design.md).

**Status: 0.2, pre-release.** The API is small on purpose and may still
change. There are no prebuilt binaries yet.

## What it does

- Connects directly to the cluster node that owns each key, and fails
  over when a node goes away, as `hotrod-protocol` does.
- Keeps connections open across requests: a PHP-FPM worker connects
  once and reuses the connection for every request it serves.
- Treats keys and values as bytes. It does no serialization; use
  `serialize`, `igbinary` or JSON as you prefer.

## Requirements

- PHP 8.2 or newer, non-thread-safe build (the PHP-FPM default), on
  Linux. CI tests PHP 8.3.
- Infinispan 15.0 or newer.
- To build: Rust 1.88 or newer, `clang`, and the PHP development
  headers (`php8.3-dev` on Debian and Ubuntu).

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

### Options

| Option | Default | Meaning |
| --- | --- | --- |
| `servers` | `127.0.0.1:11222` | A `host:port` string or a list of them. A name may resolve to several addresses. |
| `username`, `password` | none | Given together, to authenticate. |
| `sasl_mechanism` | `SCRAM-SHA-512` | Or `DIGEST-SHA-256`, or `PLAIN` (only with TLS). |
| `tls` | off | `true`, or an array with `server_name`, `ca_file`, and `cert_file` with `key_file` for a client certificate. Without `ca_file`, the system trust store is used. |
| `timeout` | `5` | Seconds, for connecting and for each operation. |
| `max_retries` | `3` | How often a failed operation is retried on another node. |

An unknown or mistyped option throws `ValueError`.

### `Infinispan\Cache`

| Method | Returns |
| --- | --- |
| `get(string $key)` | `?string` |
| `put(string $key, string $value, int $ttl = 0)` | `void` |
| `putIfAbsent(string $key, string $value, int $ttl = 0)` | `bool`, whether it was stored |
| `replace(string $key, string $value, int $ttl = 0)` | `bool`, whether it was stored |
| `remove(string $key)` | `bool`, whether there was a value |
| `containsKey(string $key)` | `bool` |
| `getWithVersion(string $key)` | `?array`: `value`, `version`, and `ttl`, the seconds left before it expires (0 for none) |
| `replaceWithVersion(string $key, string $value, int $version, int $ttl = 0)` | `bool`, false if the value changed since that version |
| `removeWithVersion(string $key, int $version)` | `bool`, false if the value changed since that version |
| `getMultiple(array $keys)` | `array`, every requested key to its value or `null` |
| `putMultiple(array $values, int $ttl = 0)` | `void` |
| `clear()` | `void`, empties the whole cache |
| `getName()` | `string` |

A `$ttl` of 0 uses the cache's own default lifespan. The versioned
methods are for compare-and-swap: read with `getWithVersion`, then write
with `replaceWithVersion` and retry if it returns false. Passing the
`ttl` it returned keeps the value's current expiry, since every write
sets a new one. Keys given to
`getMultiple` and `putMultiple` must be valid UTF-8, since they are PHP
array keys.

### Exceptions

Every failure throws a subclass of `Infinispan\Exception`:
`ConnectionException`, `TimeoutException`, `AuthenticationException` or
`ServerException`. A bad argument throws `ValueError`.

`infinispan_process_info()` reports what the current process holds
(its runtime, persistent clients and connection count), for
diagnostics.

## Install with PIE

```sh
pie install marciopaiva/infinispan-php
```

PIE 1.6.0 or newer installs a prebuilt binary for PHP 8.2 to 8.5 on Linux
(x86_64 and arm64, glibc 2.36+ or musl). The package and its release
workflow live in
[marciopaiva/infinispan-php](https://github.com/marciopaiva/infinispan-php).

## Not in this version

Listeners, remote query, streaming, transactions, counters, multimap,
near caching and administration. A PSR-16, Symfony and Laravel
integration will come as a separate Composer package (ADR 0031,
decision 4).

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
