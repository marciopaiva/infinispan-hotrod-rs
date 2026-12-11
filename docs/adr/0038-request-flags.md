# ADR 0038: Request flags and previous values

## Status

Accepted on 2026-12-10 (#223).

## Context

Every Hot Rod request header carries a flags field, a vInt bit set. This
client has always sent it as zero (`header.rs`). Issue #223 asks for the
flags, both per operation and on a decorated cache that applies one set
of flags to everything it does, as the Java client's
`RemoteCache.withFlags(Flag...)` does.

The Java client's `Flag` enum has seven values:

| Flag | Bit | What the server does |
| --- | --- | --- |
| `FORCE_RETURN_VALUE` | `0x0001` | A write answers with the previous value |
| `DEFAULT_LIFESPAN` | `0x0002` | Use the cache's default lifespan |
| `DEFAULT_MAXIDLE` | `0x0004` | Use the cache's default max idle |
| `SKIP_CACHE_LOAD` | `0x0008` | Do not read the entry from a cache store |
| `SKIP_INDEXING` | `0x0010` | Do not update the indexes for this write |
| `SKIP_LISTENER_NOTIFICATION` | `0x0020` | Do not notify client listeners |
| `PEEK` | `0x0040` | Read without touching the last access time (16.3 and later) |

`FORCE_RETURN_VALUE` is the one most asked for, and the one that does
not fit a flag in Rust. In Java, `withFlags(FORCE_RETURN_VALUE).put(...)`
returns the previous value through the same `V put(K, V)` signature,
which returns `null` without the flag. Here `put` returns `Result<()>`,
and a flag set at run time cannot change a return type.

The server answers such a write with status `0x03` (success with
previous) or `0x04` (not executed, with previous). From protocol 4.0
the previous value comes in the same layout as a `GetWithMetadata`
response, value and metadata (`Codec40.returnPossiblePrevValue`), which
`HotRodConnection::read_versioned_value` already reads.

## Decision

1. **A `Flags` type for the flags that only change what the server
   does.** `Flags` is a small bit set with associated constants:
   `Flags::SKIP_CACHE_LOAD`, `Flags::SKIP_INDEXING` and
   `Flags::SKIP_LISTENER_NOTIFICATION`, combined with `|`. It is written
   by hand; it is three constants and does not justify the `bitflags`
   dependency.

2. **`RemoteCache::with_flags(Flags) -> RemoteCache`.** It returns a
   handle to the same cache, over the same client and pool, whose every
   operation sends those flags, retries included. A `RemoteCache` is
   already cheap to clone, so the handle is too. `TypedCache` gets the
   same method. The flags are per handle, never global: a cache with
   flags and one without can be used side by side.

3. **`FORCE_RETURN_VALUE` becomes methods, not a flag.** Three methods
   follow the JCache names, which Java's newer API uses too:

   * `get_and_put(key, value, lifespan, max_idle) -> Result<Option<Vec<u8>>>`
   * `get_and_replace(key, value, lifespan, max_idle) -> Result<Option<Vec<u8>>>`
     (`None`, and nothing stored, when the key is absent)
   * `get_and_remove(key) -> Result<Option<Vec<u8>>>`

   They set the flag themselves and return the previous value. The
   metadata that comes with it is read and dropped; a caller who needs
   the version has `get_with_version` and the `_if_unmodified` methods.
   When the key had no value, the server still answers `0x03`, with
   empty metadata and an empty value (`Encoder4x.valueResponse`), so an
   empty previous value is `None`. A stored empty value reads as `None`
   too, as in the Java client, whose unmarshaller turns empty bytes into
   `null`.
   `TypedCache` gets the same three, returning `Option<V>`. They respect
   the handle's other flags.

4. **`DEFAULT_LIFESPAN` and `DEFAULT_MAXIDLE` are not exposed.**
   `Expiration::Default` already asks for the cache's default through
   the expiration encoding.

5. **`PEEK` waits.** It exists only from Infinispan 16.3, this client
   supports 15.0 and later (ADR 0028), and CI runs 15.1. An older server
   would most likely ignore the bit and touch the entry anyway, so the
   flag would fail without a word. It can come as a `peek` method once
   CI runs a server that has it.

6. **The flags travel with the operation.** `HotRodConnection` gets the
   flags for each request from the operation that runs on it, so a
   connection returned to the pool never carries a handle's flags into
   another caller's request.

7. **The PHP extension does not change in this step.** `withFlags` and
   `getAndPut` in PHP widen what the extension exposes, which needs its
   own decision.

## Consequences

* The changes add to the public API and break nothing (ADR 0027), so
  they ship in a minor release.
* The flags go with the per-entry operations, the `get_and_*` and
  versioned ones, `get_all`, `put_all`, `size` and `clear`. Streams,
  transactions, the near cache, multimaps, counters, queries, tasks,
  listeners and iteration do not take flags. A flagged handle's `near_cache` and
  `begin_transaction` behave as the unflagged cache's.
* `SKIP_LISTENER_NOTIFICATION` also hides a write from near caches,
  which learn of changes through a listener. The doc comment on
  `Flags::SKIP_LISTENER_NOTIFICATION` says so.
* Tests: unit tests against the fake server check the flag bits in the
  header and the decoding of `0x03` and `0x04`; live tests check
  `get_and_put`, `get_and_replace` and `get_and_remove` against a real
  server, and that a listener sees no event for a write with
  `SKIP_LISTENER_NOTIFICATION`.
* The README feature matrix gets a row for flags and one for previous
  values.
