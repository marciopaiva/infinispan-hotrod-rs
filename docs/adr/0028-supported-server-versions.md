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
* **The server changed behavior.** On the 15.2, 16.0 and 16.3 images,
  `assign_alias` fails with ISPN000436 ("Cache ... has been requested,
  but no matching cache configuration exists"). The request this client
  sends matches the Java client's own
  `RemoteCacheManagerAdminImpl.assignAlias`. The cause is a server
  regression: the fix for upstream issue #15190 (commit 4479105466, first
  released in 15.2.6.Final) made `DefaultCacheManagerAdmin.assignAlias`
  look up the cache that holds the alias with
  `cacheManager.getCache(aliasName)`, and treat a null result as "no
  previous alias". That method never returns null for an unknown name;
  it throws ISPN000436. So assigning an alias that no cache has yet
  fails, while moving an alias some cache already declares still works,
  which is the only case the server's own `HotRodAdmin#testAlias`
  covers. An earlier draft of this ADR said the server code had not
  changed; it had compared 15.1.0.Final with 15.2.0.Final, which both
  predate the change, while the `15.2` image is the newest 15.2 patch.

## Decision

**Supported servers are Infinispan 15.0 and newer.** CI runs the
single-node live suite against 15.0, 15.1, 15.2, 16.0 and 16.3. The
cluster, TLS and multi-cluster jobs stay on 15.1: they test this client's
own routing, transport and failover, which the server series does not
change.

Two features need more than the minimum, and are documented that way
rather than treated as failures:

* Streaming (`get_stream`, `put_stream` and their variants) needs 15.1.
* `Administration::assign_alias` can move an alias some cache already
  declares on every series since 15.1, but can assign a new alias only
  up to 15.2.5. The method is kept as it is: the failure is a server bug,
  and the client should not guess around it.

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
* Once upstream ships a fix for the regression, the version gate on
  assigning a new alias in the live tests should follow it.
