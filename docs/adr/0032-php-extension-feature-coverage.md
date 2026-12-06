# ADR 0032: Bringing the PHP extension to the Rust client's feature set

## Status

Accepted. The maintainer asked for every feature to be in place before
the PHP packages are announced, and approved phases 1 and 2 as
recommended below, and announcing once both are released (decision 4).
Phase 3 needs its own ADR and a new approval. API details that change
during implementation are recorded in the extension's CHANGELOG.

## Context

`hotrod-protocol` covers nearly all of the Java client (README, feature
matrix). The `infinispan` PHP extension 0.2 exposes a small part of it:
`get`, `put`, the conditional and versioned writes, `getMultiple`,
`putMultiple`, `remove`, `containsKey` and `clear` (ADR 0031, decision
3). The Laravel and Symfony packages, both at 0.1, build only on that.

What shapes the rest is ADR 0031, decision 1: one current-thread Tokio
runtime per PHP process, which runs only while a PHP call is inside
`block_on`. Between calls, and between requests, nothing on the Rust
side runs. Features that do their work inside a call fit at once.
Features that need work to happen in the background, while PHP does
something else, do not. Listeners and near caching are that kind.

## The gap, by how well it fits

| Feature | In `hotrod-protocol` | Fit with PHP | Phase |
| --- | --- | --- | --- |
| `size`, `ping`, server `stats` | yes | direct | 1 |
| Entry metadata (created, last used, lifespan, max idle) | yes | direct | 1 |
| Client and pool statistics | yes | direct, through `infinispan_process_info()` | 1 |
| Administration: list, create, get-or-create and remove caches, templates, reindex | yes | direct | 1 |
| Counters: strong and weak, define, add, compare-and-set, reset, remove | yes | direct | 1 |
| Multimap | yes | direct | 2 |
| Transactions (`NON_XA`, one-phase) | yes | direct, scoped to one request | 2 |
| Server-side iteration | yes | direct, as a PHP `Generator` that fetches one batch per step | 2 |
| Remote query (Ickle) and Protobuf schema registration | yes | direct; entities cross as Protobuf bytes | 2 |
| Streaming large values | yes | a chunked API, since `ext-php-rs` has no stream wrappers | 2 |
| Remote task execution | yes | direct, bytes in and out | 2 |
| Client options: OAUTHBEARER, multi-cluster failover, server failure timeout | yes | direct | 2 |
| Listeners (cache and counter events) | yes | only for long-running CLI processes, as a blocking poll | 3 |
| Near caching | yes | unsafe as is: invalidations would wait for the next call | 3 |
| GSSAPI, trace propagation | no | waits for the Rust side (#9, #54) | none |

## Decisions to make

### 1. Phase 1: what frameworks need next

**Recommended:**

```php
$cache->size();                        // int
$cache->ping();                        // void, throws when unreachable
$cache->stats();                       // array<string, string>
$cache->getWithMetadata($key);         // ?array{value, version, created, last_used, lifespan, max_idle}

$admin = $client->admin();
$admin->cacheNames();                  // list<string>
$admin->createCache('reports', template: 'org.infinispan.DIST_SYNC');
$admin->createCache('reports', configuration: '<distributed-cache .../>');
$admin->getOrCreateCache('reports', template: ...);
$admin->removeCache('reports');
$admin->reindex('reports');

$counters = $client->counters();
$counters->defineStrong('hits', initial: 0, lower: null, upper: null);
$counters->defineWeak('views', initial: 0);
$counter = $counters->get('hits');     // Infinispan\Counter
$counter->addAndGet(1);                // int
$counter->compareAndSet(5, 6);         // bool
$counter->value(); $counter->reset(); $counters->remove('hits');
```

On top of that, the framework packages get commands that create their
caches on the server (`php artisan infinispan:caches`, `bin/console
infinispan:caches`), so users no longer edit the server's XML by hand.

### 2. Phase 2: the rest of the request-scoped API

**Recommended**, each one a small API of its own:

* `Infinispan\Multimap` (`get`, `put`, `remove`, `removeValue`,
  `containsKey`, `containsValue`, `size`), from `$client->multimap()`.
* Transactions: `$cache->transaction(fn (Infinispan\Transaction $tx) =>
  ...)` commits when the callable returns and rolls back when it
  throws. A transaction still open at the end of the request is rolled
  back.
* `$cache->iterate(batch: 100)`: key and value pairs for `foreach`,
  one server round trip per batch. `ext-php-rs` cannot build a
  `Generator`, so it returns an `Infinispan\CacheIterator` that
  implements `\Iterator`, which `foreach` and `iterator_to_array` use
  the same way.
* `$client->registerProtoSchema($name, $proto)` and
  `$cache->query($ickle, $params)`. Projections come back as PHP
  scalars and entities as Protobuf bytes, decoded with
  `google/protobuf` or anything else. `DELETE` and `UPDATE` go through
  `execute`.
* `$cache->getStream($key, callable $callback)` and
  `$cache->putStream($key, iterable $chunks)`.
* `$cache->execute($task, $params)`: bytes in and out.
* Options: `oauth_token`, `clusters` for failover, and
  `server_failure_timeout`.

### 3. Phase 3: listeners and near caching

**Recommended:** a separate ADR before any code. That is ADR 0033.

* Listeners make sense only in long-running CLI processes: queue
  workers, Octane, RoadRunner, Swoole. The likely shape is a blocking
  poll, `$events = $cache->listen(); $events->next(timeout: 1.0)`,
  with the risk that events pile up on the server while PHP does other
  work.
* A near cache would serve reads from the PHP process's memory, but
  the invalidations that keep it correct would only be read during the
  next Infinispan call. Until then a read could return a value that has
  been changed or removed on the server. A safe version must at least
  drain pending invalidations before every read. Whether that is worth
  having is the open question.

### 4. Announcing

**Recommended:** announce, and add the Symfony Flex recipe, once phases
1 and 2 are released and used by the framework packages. Phase 3 is not
a condition, since most PHP deployments are request-scoped and gain
nothing from it.

## Consequences

Each phase is a minor release of the extension (0.3 for phase 1, 0.4
for phase 2) and adds to the API without breaking it. Each new method
gets a live `.phpt` test against the CI server. The framework packages
follow with releases that use the new methods. The README feature
matrix gains a PHP column in place of the single "PHP extension" row.
