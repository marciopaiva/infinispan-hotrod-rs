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

### Options

| Option | Default | Meaning |
| --- | --- | --- |
| `servers` | `127.0.0.1:11222` | A `host:port` string or a list of them. A name may resolve to several addresses. |
| `username`, `password` | none | Given together, to authenticate. |
| `sasl_mechanism` | `SCRAM-SHA-512` | Or `DIGEST-SHA-256`, or `PLAIN` (only with TLS). |
| `tls` | off | `true`, or an array with `server_name`, `ca_file`, and `cert_file` with `key_file` for a client certificate. Without `ca_file`, the system trust store is used. |
| `timeout` | `5` | Seconds, for connecting and for each operation. |
| `max_retries` | `3` | How often a failed operation is retried on another node. |
| `oauth_token` | none | A token from an OAuth 2.0 provider, for SASL OAUTHBEARER, instead of `username` and `password`. |
| `clusters` | none | Alternate clusters to fail over to when every server of the current one fails: an array from a name to its servers, as in `servers`. |
| `server_failure_timeout` | client default | Seconds a failed server is skipped before it is tried again; `0` never skips one. |
| `uri` | none | A `hotrod://` or `hotrods://` URI, the format the other Infinispan clients take, in place of the options it covers. See below. |

An unknown or mistyped option throws `ValueError`.

#### Connecting with a URI

One string can hold the servers, the credentials and the TLS files, the
way the Java, Go and .NET clients take it (ADR 0037):

```php
$client = new Infinispan\Client([
    'uri' => 'hotrods://app:s%40cret@cache-1,cache-2:11322?trust_ca=/etc/ca.pem',
]);
```

`hotrods` connects over TLS, a port defaults to 11222, and the user name
and password are percent-encoded (`rawurlencode`). The query accepts
`sasl_mechanism`, `token`, `socket_timeout` (milliseconds), `max_retries`,
`sni_host`, `trust_ca`, `client_cert` and `client_key`, with the Java
names as synonyms; any other key throws `ValueError`.

Options can add what the URI leaves out, for example the password, so
it stays out of the URI, or a `timeout`. A setting given both ways
throws `ValueError`: `servers` and `tls` always clash with `uri`, and
the credential options clash when the URI has credentials.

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
| `getWithMetadata(string $key)` | `?array`: `value`, `version`, `created` and `last_used` (Unix seconds or `null`), `lifespan` and `max_idle` (seconds, or `null` when the entry has none of its own) |
| `size()` | `int`, entries across the cluster |
| `ping()` | `void`, throws when the server does not answer |
| `stats()` | `array<string, string>`, the server's statistics for the cache |
| `clientStatistics()` | `array`: `hits`, `misses`, `stores`, `removes`, their average times in milliseconds, and `seconds_since_reset`, as this process measured them |
| `getName()` | `string` |

A `$ttl` of 0 uses the cache's own default lifespan. The versioned
methods are for compare-and-swap: read with `getWithVersion`, then write
with `replaceWithVersion` and retry if it returns false. Passing the
`ttl` it returned keeps the value's current expiry, since every write
sets a new one. Keys may hold any bytes, in `getMultiple` and
`putMultiple` too.

### Administration

`$client->admin()` returns an `Infinispan\Admin`, for setting up caches
from code instead of the server's configuration:

```php
$admin = $client->admin();
$admin->getOrCreateCache('reports', configuration: '<distributed-cache/>');
$admin->cacheNames();               // list<string>
$admin->removeCache('reports');
```

| Method | Does |
| --- | --- |
| `cacheNames()` | lists the caches |
| `createCache(string $name, ?string $template = null, ?string $configuration = null, bool $volatile = false)` | creates a cache from a template name or an XML, JSON or YAML configuration (exactly one of the two); fails if it exists |
| `getOrCreateCache(...)` | the same, but does nothing if the cache exists |
| `removeCache(string $name)` | removes a cache and its data from the cluster |
| `reindex(string $name)`, `updateIndexSchema(string $name)` | for indexed caches |
| `createTemplate(string $name, string $configuration, bool $volatile = false)`, `removeTemplate(string $name)` | cache templates |

A volatile cache or template is not kept in the server's configuration,
so it is gone after a restart. The server needs the admin permission for
these calls.

### Counters

`$client->counters()` returns an `Infinispan\Counters`:

```php
$counters = $client->counters();
$counters->defineStrong('orders', initial: 0);          // false if it exists
$counters->defineStrong('seats', initial: 0, lower: 0, upper: 100);
$counters->defineWeak('page-views');

$orders = $counters->strong('orders');
$orders->incrementAndGet();                             // int, the new value
$orders->compareAndSet(5, 6);                           // bool

$views = $counters->weak('page-views');
$views->increment();                                    // no return value
$views->value();                                        // eventually consistent
```

A strong counter is linearizable and every update returns the new value:
`value`, `addAndGet`, `incrementAndGet`, `decrementAndGet`,
`compareAndSet`, `compareAndSwap`, `getAndSet`, `reset` and `remove`. A
bounded one throws `CounterOutOfBoundsException` instead of crossing a
bound. A weak counter is cheaper under contention, and its updates
return nothing: `value`, `add`, `increment`, `decrement`, `reset` and
`remove`. `Counters` also has `isDefined`, `names`, `configuration` and
`remove`. Removing a counter drops its value but keeps its definition,
so the next use starts from the initial value again. Using a counter
that was never defined throws `CounterNotFoundException`.

### Multimap

`$client->multimap('name')` returns an `Infinispan\Multimap`, for a
cache where each key holds a collection of values: `get` (a list),
`getWithMetadata`, `put` (adds one value), `remove` (the key and all its
values), `removeValue`, `containsKey`, `containsValue`, `containsEntry`
and `size`. `$client->multimap('name', duplicates: true)` keeps the same
value more than once under a key.

### Transactions

```php
$committed = $cache->transaction(function (Infinispan\Transaction $tx) {
    $stock = (int) $tx->get('stock');
    $tx->put('stock', (string) ($stock - 1));
    $tx->put('order:42', 'reserved');
});
```

The writes are sent together when the callable returns. `transaction`
returns false when the server rolled them back because a value the
callable read changed meanwhile; none of them happened, and the usual
answer is to run it again. When the callable throws, nothing is written
and the exception propagates. The cache must be transactional on the
server (`<transaction mode="NON_XA"/>`). `$tx` only works inside its
callable.

### Iteration

```php
foreach ($cache->iterate(batch: 500) as $key => $value) { ... }
```

Every entry of the cache, fetched one batch per round trip. Each
`foreach` starts a new pass. Entries written meanwhile may or may not be
seen.

### Remote query

```php
$client->registerProtoSchema('shop.proto', file_get_contents('shop.proto'));
$result = $cache->query('FROM shop.Product WHERE price < :max', ['max' => 10], limit: 20);
foreach ($result['rows'] as $bytes) { /* decode with google/protobuf */ }
$names = $cache->query('SELECT name, price FROM shop.Product')['rows'];   // lists of values
$deleted = $cache->executeStatement('DELETE FROM shop.Product WHERE price = 0');
```

Ickle queries need values stored as Protobuf, in a cache with the
`application/x-protostream` encoding. Whole entities come back as their
Protobuf bytes; projections come back as PHP values. `hit_count` is the
number of matches, of which `rows` holds the requested page.

### Large values and server tasks

```php
$cache->putStream('video', (function () use ($file) {
    while (!feof($file)) { yield fread($file, 65536); }
})());
$cache->getStream('video', function (string $chunk) use ($out) { fwrite($out, $chunk); });
```

`putStream` stores the chunks an iterable yields, as they come, and
stores nothing if the iterable throws. `getStream` hands the value to a
callback in chunks and returns whether the key exists. Both need
Infinispan 15.1 or newer.

`$cache->execute('task-name', ['param' => 'value'])` runs a task
deployed on the server and returns its result as a string.

### Listeners

```php
$listener = $cache->listen();                 // or events: ['removed'], existing: true
while ($running) {
    $event = $listener->next(timeout: 1.0);   // null when nothing came
    if ($event) { echo $event['type'], ' ', $event['key'], "\n"; }
}
$listener->close();

$changes = $client->counters()->strong('orders')->listen();
$change = $changes->next(timeout: 1.0);       // old_value, new_value, old_state, new_state
```

A listener has a connection of its own and is meant for long-running
workers: queue consumers, daemons, Octane or RoadRunner. `next` blocks
the process for up to `timeout` seconds; under Swoole that blocks the
whole worker, so keep it short there. An event has `type` (`created`,
`modified`, `removed` or `expired`), `key`, `version` (null for
`removed` and `expired`) and `retried`. Two more types can appear:
`custom`, which only a server-side converter produces, and `unknown`,
for an event kind newer than the extension. Ignore both unless you set
those up. `existing: true` first reports
every entry already in the cache as `created`. When the connection
fails, `next` throws `ConnectionException`; listen again then, knowing
the events in between are lost.

### Near cache

```php
$config = $client->nearCache('config', size: 1000);
$config->get('feature-flags');    // from this process's memory when it can
```

A near cache keeps up to `size` values in the memory of each PHP
process and drops one when the server reports that it changed. In
PHP-FPM a worker keeps it across requests, which suits values read by
every request and written rarely. Before each read it processes the
changes that already arrived, so an idle worker does not serve a value
changed long ago; a write still takes the network's delay to reach
other processes. It has `get`, `put`, `remove`, `clear` and
`statistics` (`hits`, `misses`, `invalidations`). Each near cache costs
a connection and memory per process. If that connection drops, the
near cache is rebuilt on its next call. A `clear` made through another
client is not seen.

### Exceptions

Every failure throws a subclass of `Infinispan\Exception`:
`ConnectionException`, `TimeoutException`, `AuthenticationException`,
`ServerException`, `CounterOutOfBoundsException` or
`CounterNotFoundException`. A bad argument throws `ValueError`.

`infinispan_process_info()` reports what the current PHP thread holds
(its runtime, persistent clients and connection count, and a `thread`
number that tells FrankenPHP's threads apart), and
`$client->poolStatistics()` lists its connection pools (`address`,
`cache`, `idle`, `checked_out`, `max`), for diagnostics.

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
configuration attribute and assigning an alias. Tracing. The Laravel and Symfony integrations are separate Composer
packages: `marciopaiva/infinispan-laravel` and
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
