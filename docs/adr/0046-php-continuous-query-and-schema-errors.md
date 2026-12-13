# ADR 0046: Continuous query and schema errors in the PHP extension

## Status

Proposed on 2026-12-13, as the PHP half of ADR 0045 and of
`HotRodClient::proto_schema_errors` (#267). It widens what the
extension exposes to PHP, so it needs the maintainer's approval before
any code.

## Context

`hotrod-protocol` gained two things the extension does not expose yet:

* **Continuous query** (ADR 0045): `continuous_query` on a cache,
  whose listener reports each entry that starts to match an Ickle
  query (`Joining`), changes while matching (`Updated`) or stops
  matching (`Leaving`), with its key and its value or projected
  columns.
* **Schema errors** (#267): `proto_schema_errors` lists each
  registered schema file the server could not use, with its reason.
  `registerProtoSchema` succeeds for such a file, and its types then
  fail later in ways that do not point back to the schema.

What the extension already has, and this ADR follows:

* `Cache::listen` (ADR 0033) returns an `Infinispan\Listener` with a
  blocking `next(float $timeout = 1.0): ?array` and `close()`. The
  listener has a connection of its own, belongs to the process that
  opened it, and throws `ConnectionException` once it has ended.
* Keys and values are PHP strings holding the bytes. A cache shared
  with other clients holds `WrappedMessage`s, which the user writes
  with `Infinispan\ProtoStream` (ADR 0044): the key as
  `ProtoStream::wrapString('p1')`, for example.
* `Cache::query` returns each entity as its own Protobuf bytes,
  unwrapped, ready for `google/protobuf`'s `mergeFromString`, and a
  projection as a list of PHP values.

## Options

1. **Expose both, shaped like what exists** (recommended). A new
   `Cache::continuousQuery` returning a new
   `Infinispan\ContinuousQueryListener` with the same `next` and
   `close` as `Listener`, and `Client::protoSchemaErrors`.
2. **Reuse `Infinispan\Listener` for continuous queries**, adding
   `joining`, `updated` and `leaving` to its event types. One class
   fewer, but its events would carry fields that only some of them
   use, and its documented array shape would change for every caller.
3. **Leave the extension as it is** until a user asks. Continuous
   query was the one remaining gap with the Hot Rod clients'
   comparison page; the Rust client now closes it, and the PHP client
   would not.

## Decision

Option 1.

1. **`Cache::continuousQuery`.**

   ```php
   public function continuousQuery(
       string $ickle,
       ?array $params = null,
       bool $existing = false,
   ): ContinuousQueryListener {}
   ```

   `$params` maps names to scalars for the query's `:name`
   placeholders, as in `Cache::query`. `$existing` reports every entry
   that already matches as `joining` first, named as in
   `Cache::listen`. The cache must be encoded as
   `application/x-protostream` with its schema registered, as for any
   query.

2. **`Infinispan\ContinuousQueryListener`**, a final class:

   ```php
   /** @return ?array{type: 'joining'|'updated'|'leaving'|'unknown', key: string, value: ?string, columns: ?list<mixed>, retried: bool} */
   public function next(float $timeout = 1.0): ?array {}
   public function close(): void {}
   ```

   * `key` is the key as stored, the same bytes `put` was given: a
     `WrappedMessage`, which `ProtoStream::unwrap` reads.
   * `value` is the entity's own Protobuf bytes, unwrapped as
     `Cache::query` returns them, for a query with no projection; on
     `leaving` it is the entry's last value. Otherwise null.
   * `columns` is the list of projected values for `SELECT a, b ...`,
     converted as `Cache::query` converts them. Otherwise null.
   * `unknown` stands for a result type a later server adds, as
     `Listener` reports an event kind it does not know.

   `next` waits as `Listener::next` does, and returns null on a timeout.
   It throws `ConnectionException` once the listener has ended. An
   event that does not decode throws `Infinispan\Exception` for that
   event alone, and the listener goes on, as in Rust. The listener
   belongs to the process that opened it, as `Listener` does.

3. **`Client::protoSchemaErrors`.**

   ```php
   /** @return array<string, string> */
   public function protoSchemaErrors(): array {}
   ```

   It returns one entry per file the server could not use, from file
   name to reason, empty when every file is fine. `registerProtoSchema`
   does not change; its documentation points here.

4. **The stubs** (`php-ext/infinispan.stub.php`, and the
   infinispan-stubs package for IDEs and static analysis) gain the new
   class and the two methods.

5. **A minor release, extension 0.10.0**, since the API grows. Nothing
   existing changes, so the framework packages keep working with it.
   Each of them pins the extension's minor version, so each gets a
   patch release that also accepts 0.10.

## Testing

1. **`.phpt` tests** against a real server, as every live feature of
   the extension has:
   * joining, updated and leaving, with a remove, and a put that never
     matches sending nothing;
   * named parameters, `existing`, and a projection;
   * the key read back with `ProtoStream::unwrap`, and the value with
     the generated `google/protobuf` class the interop job already
     uses;
   * `protoSchemaErrors` with a syntax error, a duplicate type and a
     late import, empty once they are fixed or removed.
2. **The stub check** in CI, which compares the stub with the built
   extension.
3. **The fork test** (`php-ext/tests/fork.php`) gains a continuous
   query opened in the parent: the child must neither read it nor
   unregister it, the rule `Listener` already follows.
4. **The PHP guide** gains a continuous query section and the schema
   check, with examples its CI job runs.

## Consequences

* The PHP client covers the same features of the comparison page as
  the Rust client.
* One release of the extension, with matching releases of
  infinispan-stubs and of the three framework packages that accept it.
* `ContinuousQueryListener` repeats `Listener`'s blocking poll, with
  the same limits (ADR 0033): one listener blocks its PHP process
  while it waits, so it belongs in a long-running worker, not in a
  web request.
