# ADR 0040: One topology per cache

## Status

Accepted on 2026-12-12 (#238).

## Context

A Hot Rod server sends topology updates per cache. Each cache has its
own topology id, segment count, hash function version and segment
owners, and the id a request header carries is compared with the
topology of the cache the request names.

`HotRodClient` keeps one topology for the whole client:
`ActiveCluster::topology`, an `Option<Arc<ClusterTopology>>` that
`record_topology_update` replaces with whatever update arrived last,
whatever cache it came for. Everything that reads it assumes it belongs
to the cache being used:

* `owner_addr` and `owners` hash a key with its segment count and hash
  function, to route a request and to pick retry candidates
  (ADRs 0003 and 0011).
* `nodes_and_owned_segments` splits its segments by primary owner, so
  that `iter` opens one server-side cursor per node with a segment
  filter (ADR 0009).
* `current_topology_id` is the id a new connection sends.
* `record_topology_update` clears every node's quarantine when the id
  changes (ADR 0011), and evicts the pools of addresses the new
  topology no longer lists (ADR 0019).

Issue #238 shows the result. A counter operation goes through the
internal `org.infinispan.COUNTER` cache; its topology replaces the
stored one, and `iter` on a local cache then sends a segment filter the
cache cannot satisfy, so the server never answers. Other effects follow
from the code:

* A cache with more segments than the last topology seen is iterated
  only up to that segment count, silently.
* Requests are routed by another cache's owners: one extra hop, not a
  wrong result.
* A client that alternates between two caches flips the stored
  topology on each update, and each flip lifts the quarantine of every
  node.

The Java client keeps a `ConcurrentMap<String, CacheInfo>` in
`TopologyInfo`, one entry per cache name, each with its own topology id,
segment count, consistent hash and servers. Its set of known servers is
the union of the servers of every cache.

## Decision

1. **A topology per cache name.** `ActiveCluster::topology` becomes
   `topologies: HashMap<String, Arc<ClusterTopology>>`, keyed by the
   cache name the request carried, the empty name included. It stays
   inside `ActiveCluster`, behind the same lock as the active seed, so a
   cluster switch still replaces the seed and clears every topology in
   one write.

2. **Readers take the cache name.** `owner_addr`, `owners`,
   `nodes_and_owned_segments` and `current_topology_id` take the cache
   name and read that cache's entry. A cache with no entry yet behaves as
   the client does today before any topology arrives: it routes to the
   active seed, iterates without a segment filter, and sends the default
   topology id.

3. **Updates are stored under the cache that received them.**
   `record_topology_update` takes the cache name of the connection it
   reads, which every caller already has: connections are pooled per
   address and cache.

4. **Quarantine is lifted when a cache's own topology changes.** The
   quarantine of every node is cleared when an update replaces an
   existing entry with a different id, which happens when membership
   changes. The first topology of a cache does not clear it: learning
   about one more cache says nothing about the nodes.

5. **A pool is evicted when no topology lists its server.** An address
   is stale only if its origin server is missing from every stored
   topology, as with the Java client's union of servers. A cache that
   lives on a subset of the nodes then no longer evicts the pools other
   caches use on the rest. The active seed is still never evicted.

6. **No public API change.** Every type and function involved is
   `pub(crate)`. The PHP extension gets the fix through the crate,
   without changes of its own.

## Consequences

* The client holds one topology per cache it has used, typically a few.
  A topology is a server list and a segment table, small next to the
  connection pools that are already kept per cache.
* Tests:
  * a unit test against the in-process fake server, which answers two
    caches with different topologies and checks that routing and
    segment filters follow the cache;
  * a live test in the single-node job that defines a counter and then
    iterates the `default` cache, which is local;
  * a live test in the cluster job, iterating a cache with a different
    segment count from `distributed` after using `distributed`, which
    needs a second cache in `ci/infinispan-cluster/infinispan.xml`.
* The fix goes into the next patch release of `hotrod-protocol` and the
  next release of the extension.
