# ADR 0044: ProtoStream in the PHP extension

## Status

Accepted on 2026-12-13, as the PHP half of ADR 0043 (#224).

## Context

ADR 0043 gave the Rust crate the ProtoStream format, so its entries are
read, written and queried by the Java client and the others. It left
PHP for a decision of its own, because PHP support widens what the
extension exposes to userland.

What a PHP user has today:

* `Cache::put` and `Cache::get` take and return byte strings. A PHP
  user can write an entry that Java reads only by encoding
  `WrappedMessage` by hand, and a key another client wrote is out of
  reach for the same reason.
* `Cache::query` with no projection returns the entities in `rows`. The
  guide says each row is the entity's Protobuf bytes, for
  `google/protobuf` to decode. That was never true against a real
  server: the rows came back as a list with one string, and the string
  held the whole `WrappedMessage`. hotrod-protocol 0.13.0 fixed the
  Rust side (`QueryRow::Entity` is the stored value), and the next
  extension release takes that fix, so each row becomes a string with
  the `WrappedMessage`, which `google/protobuf` cannot decode either.
* PHP has one integer type, 64 bits wide. A query parameter given as an
  `int` goes out as an `int64`. A key, though, must have the exact width
  the other client used: Java's `Integer` 42 and `Long` 42 are two keys.

The PHP Protobuf library is `google/protobuf`, as a pure PHP package or
a C extension with the same API. A generated message class has
`serializeToString()` and `mergeFromString()`; its full Protobuf name
comes from the descriptor pool. As in ADR 0043, none of the other
Infinispan clients parses `.proto` files at run time.

## Options

1. **Static helpers on a new final class, `Infinispan\ProtoStream`.**
   The user serializes with `google/protobuf`, or anything else, and
   wraps and unwraps with the extension. The extension stays a byte
   API and depends on no PHP package. Every call names its type, so a
   key's width is explicit.
2. **A ProtoStream mode on `Cache`**, such as
   `$client->cache('books', protostream: true)`, with values given as
   `google/protobuf` message objects. Shorter to use, but the extension
   would call into `google/protobuf` (its class names, its descriptor
   pool) from Rust, and break when that library changes. An `int` key
   would still need a width, so it does not remove the helpers.
3. **A pure PHP package** with the same helpers, outside the extension.
   No change to the extension, but a new public package to publish and
   keep in step, and it does not solve the query rows, which the
   extension builds.
4. **Nothing in the extension; document the format.** Leaves every user
   to encode varints and tags by hand, which is what #224 asked to end.
5. **Encode messages in the extension from a PHP array and the
   registered `.proto`**, such as
   `ProtoStream::encode('shop.Product', ['name' => 'pen', 'price' => 3])`.
   The user would need no Protobuf library and no code generator. It
   needs a new runtime dependency in Rust to read `.proto` files at run
   time (`prost-reflect` or `protox`), and a mapping from PHP's loose
   types to each field's exact type. No other Infinispan client does
   it. It can come later, on top of option 1, if users ask.

## Decision

Option 1, with the query rows decoded by the extension.

1. **`Infinispan\ProtoStream`**, a final class with static methods
   only, each a thin call into `hotrod_protocol::protostream`:

   ```php
   final class ProtoStream
   {
       public static function wrapString(string $value): string {}
       public static function wrapInt32(int $value): string {}  // Java Integer
       public static function wrapInt64(int $value): string {}  // Java Long
       public static function wrapBool(bool $value): string {}
       public static function wrapDouble(float $value): string {}
       public static function wrapBytes(string $value): string {}  // Java byte[]
       public static function wrapMessage(string $type_name, string $message): string {}
       public static function wrapMessageWithId(int $type_id, string $message): string {}
       public static function unwrap(string $wrapped): array {}
   }
   ```

   `wrapInt32` throws `ValueError` for a value outside the 32-bit
   range, rather than truncate it. `unwrap` returns
   `['type' => 'string', 'value' => ...]` for a scalar, with `type` one
   of `string`, `int32`, `int64`, `uint32`, `uint64`, `bool`, `double`,
   `float`, `bytes` or `null`, and
   `['type' => 'message', 'type_name' => ..., 'type_id' => ..., 'message' => ...]`
   for a message, with one of `type_name` and `type_id` null. Bytes that
   are not a `WrappedMessage` throw `ValueError` with the reason; it
   never guesses.
2. **Query rows are the entity's own Protobuf bytes**, as the guide
   already promises. For a query with no projection, the extension
   unwraps each entity and puts the inner message bytes in `rows`, so
   `$message->mergeFromString($row)` works. A row that is not a wrapped
   message (a cache whose values were written another way) stays the
   stored bytes. The projected columns do not change.
3. **No change to `put`, `get` or the other cache methods.** They stay
   byte APIs; the user wraps the key and the value. As in Rust, the
   guide says that every value in a cache that is queried must be
   wrapped, and why.
4. **The framework packages do not change.** infinispan-psr,
   infinispan-laravel and infinispan-symfony serialize PHP values for
   their own caches, which no other client reads. A user who shares a
   cache with Java uses the extension directly.
5. **A minor release, extension 0.9.0**, whose changelog says that
   `rows` changes for queries with no projection: from a list with one
   string per entity to the entity's bytes.

## Testing

As in ADR 0043, the tests check against the other clients, not against
the extension's own reading of the format.

1. **The same byte vectors from Java** that the Rust unit tests hold, in
   a `.phpt` that needs no server: every `wrap*` method gives Java's
   bytes, and `unwrap` gives the values back.
2. **Edges and bad input**, in the same `.phpt`: the limits of each
   width, `wrapInt32` out of range, empty and non-ASCII strings, and
   truncated or contradictory bytes, each a `ValueError`.
3. **The Java client**, in the `interop-test` job: after the Rust steps,
   the extension reads what Java wrote and finds it by query, then
   writes entries that Java reads and queries. The entities are encoded
   with `google/protobuf` from Composer, so the test also checks that
   the rows decode with it.
4. **A live `.phpt`**, in every php-ext job: put and get wrapped
   entries, a query with rows and a projection, on every supported PHP
   version and on the ZTS build.
5. **The stubs** gain the class, and `stub-signatures.php` checks them
   against the extension, as for every class.
6. **The guide** in infinispan-php gets a chapter like the Rust one, with
   an example that runs in its CI against a real server.

## Consequences

* The extension exposes one new class with nine static methods. No new
  dependency in the extension; `google/protobuf` is the user's choice.
* A PHP user writes entries that every other client reads and queries,
  and reads theirs, with one call per key and per value.
* `rows` changes shape for queries with no projection, in a minor
  release with a changelog note. The new shape is the one the guide
  always described.
* Options 2 and 5 can still come later, on top of these helpers, if
  users ask for them.
