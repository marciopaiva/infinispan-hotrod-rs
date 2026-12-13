# ADR 0043: ProtoStream encoding for interoperable caches

## Status

Accepted on 2026-12-13 (#224), with the testing below required before
any release.

## Context

Issue #224 asks for Protobuf integration, so that entries the Rust and
PHP clients write can be read and queried by the other Infinispan
clients, and the other way round.

The Java client's default marshaller is ProtoStream (ADR 0012). It stores
every key and every value as a `WrappedMessage`
(`message-wrapping.proto` in infinispan/protostream). A scalar goes in a
field of its own: a string in 9, an `int` in 5, a `long` in 3, a
`boolean` in 8, a `byte[]` in 10, among others. A message goes in field
17, with its type named in field 16 (the full Protobuf name) or field 19
(a numeric id from a `@TypeId` annotation). The query envelope, the
named parameters and the projected columns already use the same wrapper,
and `query.rs` already encodes and decodes it by hand (ADR 0013).

What this crate does today, checked against Infinispan 16.3:

* A hand-encoded entity, wrapped as above and written with the ordinary
  `put` into a cache configured as `application/x-protostream`, is found
  by a query, and its projected columns come back correctly. The
  protocol needs nothing new.
* One value written without the wrapper breaks every query on that
  cache, not just its own entry: "ISPN028528: Error parsing content.
  Data not stored as protobuf?". `put` cannot know, and does not check.
* A key written as raw bytes is not the key another client writes. The
  REST API, asked for the text key `k3`, returns
  `{"_type":"shop.Product","name":"wrapped","price":7}` when the Rust
  client wrapped the key as a string, and 404 when it wrote the bytes
  `k3` unwrapped. A Java client is in the same position as REST.
* The README says query is only validated with zero matching rows, and
  the PHP guide's query example never writes an entity: neither client
  gives the user a way to write one short of encoding `WrappedMessage`
  by hand.

The other clients all do the same three things, each on the Protobuf
library of its language:

| Client | Protobuf library | Wrapper helpers | Marshaller | Schemas |
| --- | --- | --- | --- | --- |
| Go (`infinispan/go-client`) | `google.golang.org/protobuf` | `WrapMessage`, `WrapString`, `WrapInt32`, `UnwrapMessage`, ... (hand-written) | `ProtoStreamMarshaller`: keys are strings, int32, int64 or messages; values are messages, named by their descriptor | `Client.Schemas()` |
| .NET (`infinispan/dotnet-client`) | `Google.Protobuf` | `WrappedMessageHelper` | `ProtobufMarshaller<T>`, `ProtostreamStringMarshaller` for keys | `CacheAdmin.Schemas()` |
| Node.js (`infinispan/js-client`) | `protobufjs` | generated from `message-wrapping.proto` | type ids registered by the user | `admin.registerSchema` |
| C++ (`infinispan/cpp-client`) | `libprotobuf` | generated | `ProtoStreamMarshaller<T, TypeId>` | through a cache |

None of them parses `.proto` files at run time. The user's own messages
come from that language's Protobuf code generator; the client wraps
them, names them and registers their schema.

The Rust Protobuf crates, as of 2026-12-13:

* `prost` 0.14 is the most used by far, but its README says its
  maintainer adds no new features, and `prost-build` needs `protoc`
  installed (or the pure-Rust `protox`).
* rust-protobuf (`protobuf` 3.x) is not developed further.
* Google's own crate (`google-protobuf`, 0.38 release candidate) is a
  beta over a C library.
* `prost-reflect` decodes messages from a `.proto` at run time, with no
  code generator.

## Options

1. **The wrapper and a marshaller, with no Protobuf dependency.** The
   crate makes public the `WrappedMessage` encoding it already has, adds
   a small `ProtoMessage` trait (a type name, `encode`, `decode`) and a
   `ProtoStreamMarshaller` for `TypedCache` that wraps keys as scalars
   and values as named messages. A `prost` user implements the trait in
   a few lines, by hand or with a declarative macro the crate provides;
   so does anyone using another library.
2. **Option 1 plus an optional `prost` feature**, off by default, that
   implements `ProtoMessage` for every `prost::Message + prost::Name`. It
   saves the few lines, at the cost of tying a public trait to a crate
   whose maintainer has stopped adding features.
3. **A required Protobuf library**, as the Go and .NET clients do. It
   would choose for every user, add a dependency to everyone who never
   uses Protobuf, and, with `prost-build`, a `protoc` on their machines.
4. **JSON in, ProtoStream stored.** The server transcodes
   `application/json` with a `"_type"` field into ProtoStream, so a
   client could write `serde_json` values. It needs per-request media
   types this crate does not have (ADR 0013 added them for two cases
   only), it costs server time on every call, and its numbers and field
   names must match the schema's canonical JSON by hand. It does not
   replace the binary path the other clients use.
5. **Run-time schemas with `prost-reflect`**: no code generator, but a
   heavy dependency, and no other Infinispan client works that way.

## Decision

Option 1. The protocol is already done, the encoding is already in the
crate, and every Rust Protobuf library can serve a three-method trait.
Option 2 can follow later, behind its own decision, if users ask for it.

1. **A public `protostream` module** with the `WrappedMessage` encoding
   `query.rs` already has: `wrap_message(type_name, bytes)`,
   `wrap_message_with_id(type_id, bytes)`, scalar wrappers for the
   types `QueryValue` covers, and `unwrap`, which returns a scalar or a
   message with its type name or id. Reading accepts field 19 as well
   as 16, since the Java client writes 19 for a type with a `@TypeId`.
2. **`ProtoMessage`**, a trait with the message's full Protobuf name,
   `encode` and `decode`, and a declarative macro that implements it
   for a `prost` type without the crate depending on `prost`.
3. **`ProtoStreamMarshaller<T>`**, a `Marshaller` for `TypedCache`.
   Keys and values can be `String`, `i32`, `i64`, `bool`, `f64`, `f32`,
   `Vec<u8>` or a `ProtoMessage`, each wrapped the way the Java client
   wraps it, so the same key finds the same entry from any client. A
   message type with a type id is written with the id, as Java writes
   it, and read by id or by name. Reading is strict: an `int64` read as
   an `i32`, or another message type, is a `ProtoStreamError` (an
   `Error::Marshalling` through `TypedCache`), never a wrong decode.
4. **Query rows.** The live tests showed that a real server (15.0 to
   16.3) returns each whole entity as the stored value inside
   `wrappedBytes`, not as a message at the top level, and that the Java
   client decodes it with the cache's marshaller. Those rows used to come
   back as `QueryRow::Columns` with one `QueryValue::Bytes`, against the
   documented contract; a fake server in the unit tests that sent
   entities the other way hid it. `QueryRow::Entity` now carries the
   stored value whenever the query has no projection, so `TypedQuery`
   decodes it with the value marshaller as it is, and no separate path
   for query entities is needed. (Amended during implementation; the
   accepted text had `TypedQuery` decode the inner message bytes.)
5. **Schemas** stay `HotRodClient::register_proto_schema`; nothing
   changes there.
6. **No guard on the untyped `put`.** It stays a byte API. The guide
   says that a ProtoStream cache must only be written through the
   marshaller, and why: one unwrapped value breaks every query on the
   cache.
7. **PHP comes after Rust, as a decision of its own.** The likely shape
   is static helpers on a new `Infinispan\ProtoStream` class
   (`wrapMessage`, `wrapString`, `unwrap`), so a PHP user serializes with
   `google/protobuf` and wraps with the extension. It widens what the
   extension exposes to PHP, so it needs its own approval.

## Testing

The point of this work is that other clients read what this one writes,
so the tests check against them, not against this crate's own reading
of the format.

1. **Byte vectors from Java.** The unit tests compare the encoding of
   every scalar and of a named message with bytes the Java ProtoStream
   library produced, kept as constants with the Java code that made
   them. Decoding the same bytes must give the values back.
2. **Round trips and malformed input.** Every scalar at its edges
   (empty, zero, negative, the minimum and maximum, non-ASCII text),
   and a fuzz target for `unwrap` in `fuzz/`: no panic, and an error,
   never a wrong value, for truncated or contradictory input.
3. **The Java client itself**, in a new `interop` CI job: a small Maven
   project under `ci/interop/` with the official Java client and its
   ProtoStream marshaller. Java writes entries with `String`, `Integer`
   and `Long` keys, and messages with and without a `@TypeId`; the Rust
   side reads them through `ProtoStreamMarshaller` and finds them by
   query. Then the other way round: Rust writes and Java reads and
   queries. Live tests for this job start with `interop_`.
4. **The REST API**, in the single-node job: entries written through
   `ProtoStreamMarshaller` read back as JSON with their `_type`, and
   entries written as JSON through REST read back through the
   marshaller.
5. **A cluster**, in the `cluster_` job: wrapped keys hash to their
   owners like any key, so writes, reads and queries are checked on a
   distributed cache across nodes.
6. **Every supported server**: the live tests run on Infinispan 15.0 to
   16.3, as every live test does, and the `interop` job on the oldest
   and newest of them.
7. **Before a release**, the guide's new example runs in CI like the
   others (`guide-examples`).

## Consequences

* New public API, all additive: the `protostream` module,
  `ProtoMessage`, its macro and `ProtoStreamMarshaller`. A minor
  release.
* No new dependency, and no `protoc` for anyone.
* A `prost` user writes one macro line per message type, or implements
  three methods.
* A live test writes entities through `ProtoStreamMarshaller`, queries
  them with results, and reads them back through the REST API as JSON,
  which shows that the server understands them as every other client
  does. The README's "Partial" for query becomes "Yes".
* The guides get a section on interoperable caches: the server
  configuration, the schema, the marshaller, and the warning about
  unwrapped values.
