# ADR 0028: Supported Infinispan server versions

## Status

Accepted

## Context

This client sends Hot Rod protocol version 4.1 on every request
(`docs/adr/0001-mirror-java-client-scope.md`), and until now its live
tests ran against one server, Infinispan 15.1. Nothing said which other
servers it works with, which is the first question a deployment asks.

To answer it, the single-node live suite (28 tests) ran unchanged against
every series published as an `infinispan/server` image:

| Server | Passed | What failed |
| --- | --- | --- |
| 14.0 | 22 | streaming, counter `get_and_set`, remote query, `assign_alias` |
| 15.0 | 25 | streaming, `assign_alias` |
| 15.1 | 28 | nothing |
| 15.2 | 27 | `assign_alias` |
| 16.0 | 27 | `assign_alias` |
| 16.3 | 27 | `assign_alias` |

Every failure falls into one of three groups:

* **The server predates the operation.** 15.0 and 14.0 answer the
  streaming opcodes with "Unknown operation", and 14.0 does the same for
  the counter `get_and_set` opcode. The `@@cache@assignAlias` task does
  not exist before 15.1.
* **The server predates a message shape.** 14.0 fails remote query with a
  `NullPointerException` while reading the `QueryRequest` envelope: it
  expects a field the 15.x envelope this client sends does not carry.
* **The server changed behavior.** From 15.2 on, `assign_alias` fails
  with ISPN000436 ("Cache ... has been requested, but no matching cache
  configuration exists"). The request this client sends matches the Java
  client's own `RemoteCacheManagerAdminImpl.assignAlias` byte for byte,
  and neither the server's `CacheAssignAliasTask` nor
  `DefaultCacheManagerAdmin.assignAlias` changed between 15.1.0.Final and
  15.2.0.Final, so the change is elsewhere in the server and not
  something this client can fix. Upstream issue #15190 (alias
  reassignment and the CONFIG cache), fixed shortly before 15.2, is a
  plausible cause that has not been confirmed.

## Decision

**Supported servers are Infinispan 15.0 and newer.** CI runs the
single-node live suite against 15.0, 15.1, 15.2, 16.0 and 16.3. The
cluster, TLS and multi-cluster jobs stay on 15.1: they test this client's
own routing, transport and failover, which the server series does not
change.

Two features need more than the minimum, and are documented that way
rather than treated as failures:

* Streaming (`get_stream`, `put_stream` and their variants) needs 15.1.
* `Administration::assign_alias` works against 15.1 only. It is kept, not
  removed, since it is correct against the server it was written for and
  the newer behavior may be a server bug.

Live tests read `INFINISPAN_VERSION`, the variable `ci/infinispan/setup.sh`
already takes, and skip a feature the server under test lacks, printing
why. A skipped feature is a documented limitation; a failing test is
still a bug.

**14.0 is not supported.** Remote query, one of the core features, fails
there because of the envelope shape, and the series predates the
operations two other features need. Supporting it would mean a second
query envelope and per-server opcode checks for a release from 2022.

## Consequences

* The README states the supported range and the two exceptions above.
* A new server series is added to the CI matrix when its image is
  published. One that fails a test outside the exceptions above gets its
  own Propose step, not a silent skip.
* Nothing here changes the protocol version this client sends. Choosing a
  different one would need its own Propose step under this project's
  working agreement.
* Whether `assign_alias` on 15.2 and newer is a server bug is still open.
  If upstream confirms it and ships a fix, the version gate in the live
  test should follow.
