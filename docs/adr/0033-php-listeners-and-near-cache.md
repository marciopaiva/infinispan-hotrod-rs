# ADR 0033: Listeners and near caching in the PHP extension

## Status

Accepted. This is phase 3 of ADR 0032, which asked for its own ADR and
a new approval before any code. The maintainer approved decisions 1
and 2 as recommended, the near cache on the condition decision 2 sets,
and wants both before the PHP packages are announced.

## Context

The extension runs one current-thread Tokio runtime per PHP process,
and that runtime runs only while a PHP call is inside `block_on` (ADR
0031, decision 1). Between calls, and between requests in a PHP-FPM
worker, nothing on the Rust side runs. ADR 0032 left two features out
for that reason: listeners and near caching.

What `hotrod-protocol` offers for them:

* `RemoteCache::listen_with` returns a `CacheListener` on a connection
  of its own (ADR 0006). It is pull based: there is no background task,
  and `next()` reads the next event straight off the socket. Events the
  client has not read yet wait in the socket buffers and on the server.
  `next()` can be cancelled safely while it waits for the first byte of
  an event. Once that byte has arrived it reads the whole frame, and a
  cancellation in the middle leaves the listener unusable (it returns
  `PoisonedConnection` from then on). There is no reconnection.
* `StrongCounter::listen` and `WeakCounter::listen` return a
  `CounterListener` with the same shape (ADR 0022).
* `RemoteCache::near_cache` returns a `NearCachedCache`: a bounded local
  LRU in front of the remote cache, kept correct by a listener that
  runs in a task spawned with `tokio::spawn`. `get` serves from memory
  while that task is alive. If the task stops, `get` goes to the server.
  A `clear` made through another handle is not seen, because the
  protocol sends no event for it.

On the extension's runtime that spawned task only runs while some PHP
call is inside `block_on`. A `get` answered from memory never waits on
I/O, so it can return without the task getting a turn. In a PHP-FPM
worker that sat idle for ten minutes, the first read could return a
value that changed ten minutes ago. That is the problem ADR 0032 named.

## Decisions to make

### 1. Listeners: a blocking poll

**Recommended:**

```php
$listener = $cache->listen(events: ['created', 'modified', 'removed', 'expired'], existing: false);
while ($worker->running()) {
    $event = $listener->next(timeout: 1.0);   // array, or null on timeout
    if ($event !== null) { handle($event['type'], $event['key'], $event['version']); }
}
$listener->close();

$changes = $counters->strong('orders')->listen();
$change = $changes->next(timeout: 1.0);       // old_value, new_value, old_state, new_state
```

* `Cache::listen()` returns an `Infinispan\Listener`. Its `next()`
  waits up to `timeout` seconds and returns one event as an array
  (`type`, `key`, `version` and `retried`) or `null`. `version` is set
  for `created` and `modified` and is `null` for `removed` and
  `expired`, as on the wire. `close()`
  unregisters it on the server; dropping it closes the connection.
* `StrongCounter::listen()` and `WeakCounter::listen()` return an
  `Infinispan\CounterListener` with the same `next()` and `close()`.
* A listener is meant for long-running CLI processes: queue workers,
  daemons, Laravel Octane or RoadRunner workers. It works anywhere, but
  in a PHP-FPM request it only sees what happens while the request runs.
* `next()` blocks the whole process. Under Swoole or another coroutine
  runtime it blocks every coroutine of that worker, so the timeout
  should stay short there.
* After a fork, a listener opened in the parent throws
  `ConnectionException` in the child, like iterators and streams do.
* A connection failure or a cluster switch ends the listener: `next()`
  throws `ConnectionException` and the caller listens again. Events in
  the gap are lost, as with the Rust client. A timeout that fell while
  an event was arriving in pieces used to end it too. A review found
  that case, and the maintainer approved `next_timeout` in
  `hotrod-protocol` 0.9, which bounds only the wait for an event to
  start; the extension uses it from 0.5.1.
* Server-side filter and converter factories stay out. They need Java
  code deployed on the server, and can be added later without breaking
  anything.

Rejected:

* A callback loop, `$cache->listen(fn ($event) => ..., timeout: 60)`.
  It takes over the worker's loop, and a worker usually has other work
  to interleave with the events.
* No listeners at all. Cache invalidation across workers and counter
  watches are the use cases people ask for in long-running PHP.

### 2. Near caching: opt-in, drained before every read

**Recommended:**

```php
$products = $client->nearCache('products', size: 1000);
$products->get('sku-42');     // from memory when valid, else from the server
$products->put('sku-42', $value, ttl: 300);
$products->statistics();      // hits, misses, invalidations
```

* `Client::nearCache()` returns an `Infinispan\NearCache` with `get`,
  `put`, `remove`, `clear` and `statistics`. Other operations go
  through `Client::cache()`.
* The near cache lives with the persistent client in the process, so
  an FPM worker keeps it across requests. That is where it pays off:
  read-mostly data such as configuration, catalogs or feature flags,
  read by every request. Calling `nearCache()` again with the same name
  and size returns the same store.
* Before every read served from memory, the extension lets the runtime
  process the invalidations that have already arrived on the socket.
  Staleness then ends at the next read instead of the next unrelated
  call. What remains is the delay between a write on the server and its
  event reaching this process, which the Java client has too.
* This is the part to prove first. The implementation gives the
  invalidation task a turn inside `block_on` before the local lookup.
  A live test must show that a write from another client is seen by a
  near cache read right after it, both on a busy and on an idle
  process. If that cannot be made reliable from the extension alone,
  `hotrod-protocol` would need a way to drain pending invalidations,
  which would also come back for approval.
* Result: the extension yields to the runtime a few times before each
  near cache call, which polls the I/O driver and lets the invalidation
  task run. The live test (`php-ext/tests/phpt/113-live-near-cache.phpt`)
  changes and removes a value from a forked process while the parent
  makes no call, and the parent's next read sees the change. Run once
  with the yields removed, the same test failed: the parent kept
  serving the old value, even after a removal and two idle seconds. No
  `hotrod-protocol` change was needed.
* Each near cache costs one more connection per PHP process, and up to
  `size` values of memory per process. A pool of 50 FPM workers
  with two near caches opens 100 listener connections.
* If the invalidation connection drops, reads go to the server, so a
  dead feed costs speed, not correctness. From 0.5.1 the extension
  checks `NearCachedCache::is_alive` (`hotrod-protocol` 0.9) on every
  call and builds a new near cache in place of a dead one, so the loss
  of speed lasts until the next call rather than the worker's life.
* `clear` through another handle is not seen. The README says so.
* After a fork the child builds its own near cache, empty.

Rejected:

* The Rust near cache as it is, without draining. It can return a value
  that changed minutes ago, which is worse than no near cache.
* No near cache. APCu with a short TTL is the usual PHP alternative, but
  it can serve stale data for the whole TTL and needs its own key
  scheme. A near cache with invalidation is the reason to use
  Infinispan for read-mostly data.

### 3. Delivery

**Recommended:** listeners first, as extension 0.5.0, since they need
no new mechanism. The near cache follows in the same version only if
the live test in decision 2 passes. Otherwise it waits for the
`hotrod-protocol` change, and 0.5.0 ships with listeners alone. The
framework packages need no change for either.

## Consequences

Once 0.5.0 ships, the extension covers the Rust client's feature set
apart from server-side listener filters and converters. The README's
"Not in this version" section then lists only those. The announcement
(ADR 0032, decision 4) can follow.

The risks this accepts are the ones above: listeners that block the
process, events lost when a listener ends, and near caches that cost one
connection and some memory per process.
