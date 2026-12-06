# ADR 0030: A builder for `HotRodClient`

## Status

Accepted

## Context

Setting up a `HotRodClient` takes several steps: one of four `connect`
functions (plain or TLS, with or without a timeout), then `set_*` calls
for the limits, then an `authenticate_*` call. Two problems follow.

* Between `connect` and `authenticate_*`, the caller holds a client that
  is connected but not authenticated. Nothing stops code from using it
  in that state, and the first operation then fails with a security
  error that has nothing to do with the operation.
* `connect` takes `SocketAddr` values, so every caller resolves host
  names itself. The Laravel driver package does exactly that with
  `tokio::net::lookup_host`, and a PHP bridge would have to do it again.

The four `connect` variants also grow combinatorially with each new
option.

## Decision

Add `HotRodClient::builder()`, returning a `ClientBuilder`:

```rust
let client = HotRodClient::builder()
    .servers(["cache-1:11222", "cache-2:11222"])
    .tls(tls)
    .timeout(Duration::from_secs(5))
    .max_retries(3)
    .scram("app", "secret")
    .connect()
    .await?;
```

* Servers are `host:port` strings. `connect` resolves each with
  `tokio::net::lookup_host`, and every address a name resolves to becomes
  a seed, in order and without duplicates.
* `connect` returns only after the client has connected, applied its
  limits and, when a mechanism was chosen, finished the SASL exchange.
* The builder calls the same code the step-by-step path uses
  (`connect_with`, `set_max_retries`, `authenticate_with`). It changes
  nothing in the protocol, in SASL or in how credentials are stored and
  replayed.
* `plain` and `oauthbearer` send no authorization identity. Callers who
  need one keep using `authenticate_plain` or `authenticate_oauthbearer`
  after connecting.
* The builder's `Debug` prints the mechanism name, never the username,
  password or token.
* Errors reuse `Error::Io`: `InvalidInput` when no server was given, and
  the resolver's error, naming the server, when a name does not resolve.
  No error variant is added.

The step-by-step API stays as it is. Under ADR 0027 this change is
purely additive, so it ships in a patch release.

## Consequences

* New settings go on the builder first. Whether to deprecate the four
  `connect` variants is left to a later release, after the builder has
  been used for a while.
* Per-cluster settings (`add_cluster`, `set_cluster_tls`,
  `authenticate_*_for_cluster`) are not on the builder yet. They are set
  after `connect`, as before.
* Callers that resolve names themselves, like the Laravel driver, can
  drop that code once they require a release with the builder.
