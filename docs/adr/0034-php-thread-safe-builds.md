# ADR 0034: Thread-safe (ZTS) PHP builds

## Status

Accepted. The maintainer approved decisions 1 to 3 as recommended:
per-thread state in `ModuleGlobals`, one code path for NTS and ZTS, and
delivery in three steps (#186, part of the plan in #185).

## Context

PHP comes in two builds. Non-thread-safe (NTS) PHP runs one request at
a time per process; PHP-FPM, the CLI, RoadRunner and Swoole use it.
Thread-safe (ZTS) PHP runs several PHP threads in one process, each
with its own request. FrankenPHP uses ZTS, and it is the fastest growing
way to run Laravel Octane and Symfony in worker mode. The extension
ships NTS binaries only, and `infinispan-php` declares
`"support-zts": false`, so it does not load there at all.

ADR 0031, decision 5, expected ZTS to need no redesign, because the
process-wide state sits behind a `Mutex`. That holds for correctness.
It does not hold for concurrency:

* `process::run` and `process::block_on` keep the `PROCESS` lock for the
  whole `runtime.block_on(..)` call (`php-ext/src/process.rs`). With N
  PHP threads, every call in the process waits for the one in flight:
  the process does one network round trip at a time, whatever its
  thread count.
* `Listener::next(timeout: 1.0)` runs inside that lock, so one thread
  waiting for events stalls every other thread for up to the timeout.
* A near cache read, an iterator step and a stream chunk go through the
  same lock.

Three facts shape the options:

* `ext-php-rs` 0.17 builds against ZTS PHP (it sets `cfg(php_zts)`), and
  its `ModuleGlobals` give each PHP thread its own value under ZTS, with
  `ginit` and `gshutdown` hooks PHP calls when a thread starts and
  ends. Under NTS the same type is one value per process.
* A PHP object never moves between PHP threads: each thread runs its
  own requests, in worker mode too. An iterator, listener or
  transaction is used by the thread that created it.
* Every callback into PHP (`Cache::transaction`, `getStream`,
  `putStream`'s iterable) runs between `block_on` calls, never inside
  one. Nothing re-enters the state while it is borrowed.

## Decisions to make

### 1. Where the state lives

**Recommended: per PHP thread, in `ModuleGlobals`.**

The runtime, the client LRU and the near cache LRU move from the
`PROCESS` static into a `ModuleGlobals` value. Under ZTS each PHP
thread has its own, so threads never wait for each other. Under NTS
there is one per process, which is exactly what there is today. One
code path serves both builds.

* Each PHP thread behaves like one PHP-FPM worker: a current-thread
  runtime, its own connections, its own near caches. Everything ADR
  0031 and ADR 0033 decided keeps holding per thread, including the
  near cache drain before each read.
* The lock goes away. A thread holds its state for the length of its
  own call only, and no other thread uses it. Since no callback into
  PHP runs inside `block_on`, the state is never borrowed twice.
* An object records the process and the thread that opened it, in place
  of today's process ID. Used anywhere else it throws
  `ConnectionException`, as it does after a fork. On ZTS that cannot
  happen through normal PHP code, so the check is a guard, not a
  feature.
* `gshutdown` drops the thread's state when PHP ends the thread, which
  closes its connections. It must keep today's fork rule: state
  inherited from another process is leaked with `mem::forget`, never
  dropped, so a forked CLI child does not deregister the parent's
  sockets from the shared epoll instance.

The cost is connections. A FrankenPHP process with 16 PHP threads opens
up to 16 times what one FPM worker opens: in practice one connection
per server and cache per thread, since a thread runs one call at a
time. The same pool of 16 FPM workers opens the same number today, so
this is no worse than FPM, but it is not the saving a shared pool could
give. Near caches cost one listener connection and up to `size` entries
per thread.

Rejected:

* **One multi-thread runtime per process, shared clients.** PHP threads
  would hand futures to a shared runtime and wait for the result. That
  saves connections, and a near cache's invalidation task would run on
  its own, with no drain needed. But it is a second model next to NTS,
  which has to stay current-thread because of the fork rule (ADR 0031,
  decision 1). Listeners, iterators and streams would have to become
  `Send` and be driven from another thread, and every rule ADR 0033
  proved for the near cache would need proving again. Worth revisiting
  if the connection count turns out to matter in practice.
* **Keep the lock and ship ZTS anyway.** Correct, but a FrankenPHP
  process would do one Infinispan call at a time, and a listener would
  stall the whole process. That is worse than not supporting ZTS.

### 2. What `infinispan_process_info()` reports

**Recommended:** the calling thread's state, plus a `thread` key with
an ID for the thread. Today's keys keep their meaning under NTS. A
process-wide total would need the lock back, and the PHP-FPM test only
needs the per-worker count.

### 3. Delivery

**Recommended:** in this order, each its own pull request.

1. Move the state into `ModuleGlobals` with no change in behavior. The
   NTS CI jobs (#189), the fork test and the PHP-FPM pool test must pass
   unchanged.
2. A ZTS job in CI: the `.phpt` suite on a ZTS PHP, and a FrankenPHP
   test that sends concurrent requests to a worker script and shows
   they overlap rather than queue. That test is what proves this ADR.
3. ZTS binaries (#187) and the release side in `infinispan-php` (its
   #8), which sets `"support-zts": true`.

The extension's minor version goes up with step 1, since the state
moves for every user, even though nothing visible changes.

## Consequences

The extension runs on FrankenPHP, with the same behavior per PHP thread
as per FPM worker today. NTS keeps its current behavior through the
same code. The cost accepted is one set of connections and near caches
per PHP thread instead of per process.

## Findings from step 2

The ZTS job in CI (`php-ext/tests/zts/run.sh`) builds the extension
against the ZTS PHP 8.5 of the FrankenPHP image and runs it against
Infinispan 16.3.

* The `.phpt` suite passes unchanged on ZTS, with no test skipped, and
  so does the CLI fork test. No gap in `ext-php-rs` 0.17's ZTS support
  showed up.
* In FrankenPHP, worker and classic mode alike, every PHP thread
  connects once however many requests it serves.
* Four concurrent requests that each wait 2 s for a listener event end
  in about 2 s on four threads, not 8 s: they overlap.
* On SIGTERM FrankenPHP ends its threads and exits with status 0, with
  no crash or hang.
* With `max_threads` above `num_threads`, FrankenPHP adds threads under
  load and takes idle ones down after a few seconds. A thread taken
  down is parked with its PHP state, not ended, so `gshutdown` does not
  run and its connection stays open. When load returns, FrankenPHP
  brings the same thread back, and it reuses that connection. The open
  connections are therefore bounded by one set per thread up to
  `max_threads`, the cost decision 1 accepted, and they do not grow
  across scaling. The ZTS job checks this with two bursts and a
  downscale in between.

The open questions this ADR listed are answered by these findings.
