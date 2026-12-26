# Changelog

All notable changes to the `infinispan` PHP extension are documented
here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.0.0/), and versioning
follows [Semantic Versioning](https://semver.org/). Releases are
published as prebuilt binaries in
[marciopaiva/infinispan-php](https://github.com/marciopaiva/infinispan-php).

## [Unreleased]

## [0.10.2] - 2026-12-26

### Fixed

- The first operation of each PHP worker after a server restart no
  longer throws when there is no other node to retry on.

## [0.10.1] - 2026-12-17

### Added

- The `sasl_mechanism` option, and a URI in the `uri` option, accept
  `SCRAM-SHA-256` and `EXTERNAL` (ADR 0047). `EXTERNAL` authenticates
  with the TLS client certificate: it needs `tls.cert_file` and
  `tls.key_file`, and no `username`.

### Fixed

- An operation that gets node suspected or illegal lifecycle state from
  a server, as during a rolling restart, is now retried on another node
  instead of throwing.

## [0.10.0] - 2026-12-13

### Added

- `Cache::continuousQuery` registers an Ickle query that the server
  keeps running, and returns an `Infinispan\ContinuousQueryListener`
  whose `next` reports each entry that starts to match it (`joining`),
  changes while matching (`updated`) or stops matching (`leaving`),
  with its key and its Protobuf bytes or projected columns. Named
  parameters and `existing`, for the entries that already match, are
  supported (ADR 0046).
- `Client::protoSchemaErrors` lists each registered schema file the
  server could not use, with its reason. `registerProtoSchema`
  succeeds for such a file, since the server stores it anyway.

### Fixed

- `ProtoStream::unwrap` on input cut short in a varint says
  `truncated varint`, instead of speaking of a run of more than 10
  bytes.

## [0.9.0] - 2026-12-13

### Added

- `Infinispan\ProtoStream`, static helpers that wrap keys and values
  the way the Java client and the other clients store them, so a PHP
  application shares a cache with them: `wrapString`, `wrapInt32` (a
  Java `Integer`), `wrapInt64` (a `Long`), `wrapBool`, `wrapDouble`,
  `wrapBytes`, `wrapMessage`, `wrapMessageWithId` and `unwrap`.
  Messages are encoded with any Protobuf library, such as
  `google/protobuf`; the extension depends on none (ADR 0044).

### Changed

- A query with no projection returns in `rows` each entity's own
  Protobuf bytes, ready for `mergeFromString`, as the guide described.
  Each row used to be a list with one string holding the whole stored
  value (hotrod-protocol 0.13.0).

## [0.8.0] - 2026-12-12

### Added

- The option `intelligence`, `'basic'` or `'hash_distribution_aware'`,
  and the URI key `client_intelligence`. `'basic'` keeps the client to
  the servers it was given, for a server whose announced address PHP
  cannot reach, such as one in a container under Docker Desktop, Podman
  without root or WSL (ADR 0042).

### Fixed

- `Cache::putStream` no longer fails when the value is an exact
  multiple of 64 KiB, the extension's chunk size. `hotrod-protocol`
  sent an empty final chunk, which the server rejects.
- `Cache::putStream`, `Cache::getStream` and `Cache::iterate` fall back to
  another node when the node they start on does not answer, as every
  other operation does, instead of failing.

## [0.7.2] - 2026-12-12

### Changed

- TLS connections use the `aws-lc-rs` crypto provider instead of
  `ring` (ADR 0041 in this repository), and offer the X25519MLKEM768
  post-quantum hybrid key exchange to servers that take it. The
  binaries grow by about 2 MB. The PHP API does not change.

## [0.7.1] - 2026-12-12

### Fixed

- `Cache::iterate` reads every entry after operations on other caches
  or on counters (#238). The client kept one cluster topology for every
  cache, so after `Counters::defineStrong`, for example, iterating a
  local cache threw `TimeoutException`, and iterating a cache with more
  segments than the last one used missed entries.

## [0.7.0] - 2026-12-10

### Added

- A `uri` option: `new Infinispan\Client(['uri' => 'hotrod://...'])`
  sets up the client from a `hotrod://` or `hotrods://` URI, the format
  the Java, Go and .NET clients share. Other options can add what the
  URI leaves out; a setting given both ways throws `ValueError`
  (ADR 0037, #225).

## [0.6.3] - 2026-12-10

### Changed

- The Linux glibc binaries need glibc 2.28 or newer, down from 2.36, so
  they load on RHEL 8 and 9 and their rebuilds, Debian 11 and Ubuntu
  20.04. They are still built in the Debian 12 images; zig links them
  against glibc 2.28 (ADR 0036). CI loads them on Rocky Linux 8 and on
  Red Hat's UBI 8 and 9 PHP images.

## [0.6.2] - 2026-12-09

### Added

- Prebuilt binaries for macOS 12 or newer, on Apple Silicon and Intel,
  for PHP 8.2 to 8.5, non-thread-safe (ADR 0035, #188). The extension's
  code is unchanged; a build script passes the linker flag macOS needs.

## [0.6.1] - 2026-12-09

### Fixed

- `Cache::putMultiple` stored a key that is not valid UTF-8 under
  another key, with the invalid bytes replaced by U+FFFD, so `get` with
  the original key missed. It keeps the key's bytes now, and
  `getMultiple` takes such keys instead of throwing `ValueError` (#210).

## [0.6.0] - 2026-12-09

### Added

- Prebuilt binaries for thread-safe PHP, the build FrankenPHP uses, next
  to the non-thread-safe ones: PHP 8.2 to 8.5, x86_64 and arm64, glibc
  and musl, named `...-zts.zip` as PIE looks for them (#187). CI loads
  each one in the official `php:8.x-zts` image and in FrankenPHP's own.
- `infinispan_process_info()` returns a `thread` key: a number for the
  calling PHP thread, unique within the process. The other keys describe
  that thread's state, which on non-thread-safe PHP is the process's.

### Changed

- The runtime, the persistent clients and the near caches live in the
  module's globals instead of a process-wide lock: one set per process
  on non-thread-safe PHP, as before, and one per PHP thread on a
  thread-safe build (ADR 0034, #186).
  Iterators, listeners, streams and transactions record the process and
  the thread that opened them. When PHP shuts the module down, the
  connections are now closed, except in a process that inherited them
  through a fork, which still leaks them.

## [0.5.4] - 2026-12-08

### Fixed

- The exception classes could not be constructed from PHP: `new
  Infinispan\ConnectionException('down')` threw "You cannot instantiate
  this class from PHP". They now keep `\Exception::__construct`, so a
  test can throw them and a subclass can call `parent::__construct()`
  (#192).

## [0.5.3] - 2026-12-08

### Fixed

Both only on Infinispan 16, which CI now covers for the extension. The
fixes are in `hotrod-protocol` 0.9.2.

- `Cache::listen(existing: true)` threw an `Infinispan\Exception`
  (unexpected opcode) on a cache with entries: Infinispan 16 sends the
  existing entries before it confirms the listener.
- `Cache::executeStatement()` with parameters threw a `ServerException`
  saying the parameter was not set.

## [0.5.2] - 2026-12-06

### Fixed

- `Listener::close` and `CounterListener::close` threw an
  `Infinispan\Exception` (unexpected opcode) when an event was still
  unread. The fix is in `hotrod-protocol`'s listener close.

## [0.5.1] - 2026-12-06

### Fixed

- `Cache::getMultiple` returned `null` for a key listed more than once.
- A forked child that freed a listener or iterator it inherited could
  stop the parent's copy from receiving anything, since dropping it
  removed the shared socket from the epoll instance both processes use.
  The child now leaves it alone.
- `Listener::next` and `CounterListener::next` panicked on a timeout too
  large for a `Duration`; they throw `ValueError` now.
- The stub and README list the `custom` and `unknown` event types that
  `next` can return.
- A listener `next` whose timeout fell while an event was arriving in
  pieces ended the listener and lost the event. It now waits for that
  event to finish, using `hotrod-protocol`'s `next_timeout`.
- A near cache whose invalidation connection dropped served every read
  from the server until the worker was recycled. It is now rebuilt on
  the next call.

## [0.5.0] - 2026-12-06

### Added

- `Cache::listen()`, `StrongCounter::listen()` and
  `WeakCounter::listen()`, read with `next(timeout)` (ADR 0033).
- `Client::nearCache()`, a per-process near cache that processes
  pending invalidations before every read.

## [0.4.0] - 2026-12-06

### Added

- `Infinispan\Multimap`, from `Client::multimap()` (ADR 0032, phase 2).
- `Cache::transaction()`, which runs a callable with an
  `Infinispan\Transaction` and commits its writes when it returns.
- `Cache::iterate()`, an `Iterator` over every entry, one batch per round
  trip.
- `Client::registerProtoSchema()`, `Cache::query()` and
  `Cache::executeStatement()`, for Ickle queries.
- `Cache::getStream()` and `Cache::putStream()`, for values too large to
  hold whole.
- `Cache::execute()`, for server tasks.
- The options `oauth_token`, `clusters` and `server_failure_timeout`.

## [0.3.0] - 2026-12-06

### Added

- `Infinispan\Admin`, from `Client::admin()`: list, create, get-or-create
  and remove caches, reindex and update index schemas, and create and
  remove templates (ADR 0032, phase 1).
- `Infinispan\Counters`, `StrongCounter` and `WeakCounter`, from
  `Client::counters()`, with `CounterOutOfBoundsException` and
  `CounterNotFoundException`.
- `Cache::getWithMetadata`, `size`, `ping`, `stats` and
  `clientStatistics`, and `Client::poolStatistics`.

## [0.2.0] - 2026-12-06

### Added

- `Cache::getWithVersion`, `Cache::replaceWithVersion` and
  `Cache::removeWithVersion`, for compare-and-swap. `getWithVersion`
  also reports the seconds left before the value expires, so a
  read-modify-write can keep its expiry. These let a Laravel driver do
  atomic increments and release a lock only while it still owns it.

## [0.1.0] - 2026-12-06

### Added

- First release: `Infinispan\Client` and `Infinispan\Cache` with `get`,
  `put`, `putIfAbsent`, `replace`, `remove`, `containsKey`,
  `getMultiple`, `putMultiple` and `clear`, typed exceptions, and
  persistent connections per process (ADR 0031). Prebuilt binaries for
  PHP 8.2 to 8.5 on Linux x86_64 and arm64, glibc and musl.
