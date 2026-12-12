# ADR 0042: Choosing the client intelligence

## Status

Proposed on 2026-12-12.

## Context

Every request header carries a client intelligence byte. With 3,
`HASH_DISTRIBUTION_AWARE`, the server sends the cluster topology and the
owners of each segment, and `HotRodClient` routes each key to its
primary owner (ADR 0003). With 1, `BASIC`, the server sends neither, and
the client talks only to the servers it was given. `HotRodClient` always
sends 3; listeners, near caches and `HotRodConnection` send 1. The
choice is internal: `ClientIntelligence` is `pub(crate)`.

A server announces the address it binds to. Inside a container that is
the container's own address, which the host cannot reach with Docker
Desktop on macOS or Windows, with Podman rootless or under WSL: the
setups most developers start from, and the one the guides start a
server with. The client then routes to an address that never answers.
Measured against the guides' setup: the first routed operation waits
out the timeout, the client quarantines the address and falls back to
the seed (ADR 0011), and once the quarantine ends the next operation
waits again. With the defaults, an operation stalls for 30 seconds about
once a minute. Streams and iteration failed outright until #247.

The Java, Go and .NET clients let the user pick the intelligence:

* Java: `ConfigurationBuilder.clientIntelligence(ClientIntelligence)`,
  an enum of `BASIC`, `TOPOLOGY_AWARE` and `HASH_DISTRIBUTION_AWARE`,
  and the property `infinispan.client.hotrod.client_intelligence`, so a
  URI accepts `client_intelligence=BASIC`.
* Go: the option `WithClientIntelligence(level)`.
* .NET: `ClientIntelligence` in its configuration.

The Infinispan documentation ("Client Intelligence", in the Hot Rod
Java client guide) says to enable `BASIC` when the client should use
its own configured servers rather than the internal cluster topology
the server sends. Java also allows a different intelligence for each
configured cluster.

## Decision

1. **A public `ClientIntelligence` enum** with `Basic` and
   `HashDistributionAware`, `#[non_exhaustive]` as ADR 0027 asks of a
   new public enum. `TopologyAware` is left out: this client has no use
   for a server list without segment owners, and the enum can grow it
   later without a break. One setting covers every configured
   cluster; Java's per-cluster setting can come later if asked for.

2. **`ClientBuilder::client_intelligence`**, defaulting to
   `HashDistributionAware`, so nothing changes for anyone who does not
   call it. It is set at build time only, not changed on a live client,
   since a running client's pooled connections and topologies would
   have to be thrown away.

3. **The URI key `client_intelligence`**, as in Java, taking `BASIC` or
   `HASH_DISTRIBUTION_AWARE` in any case. `TOPOLOGY_AWARE` is an error
   that says it is not supported.

4. **With `Basic`, nothing else is special.** The server sends no
   topology, and the client already handles a cache with no topology
   known: every operation goes to the active seed, fails over through
   the configured seeds, iteration reads the whole cache from one node.
   No routing code changes.

5. **The extension gets the option `intelligence`**, taking `'basic'`
   or `'hash_distribution_aware'`, and passes a URI's
   `client_intelligence` through. It is part of what tells persistent
   clients apart, as the servers are.

6. **The guides recommend `Basic` for a local server in a container**,
   in "Starting a Server" and in the client intelligence chapter, and
   explain the stall it avoids.

7. **Released as a minor version** of `hotrod-protocol` and of the
   extension: new public API, nothing broken.

## Consequences

* A user of Docker Desktop, Podman rootless or WSL gets a fast local
  setup with one setting, as in the other clients.
* With `Basic` against a real cluster, every request goes to a seed and
  the server forwards it to the owner: one more network hop, the price
  the other clients document too.
* The topology code stays as it is; `Basic` only stops feeding it.
