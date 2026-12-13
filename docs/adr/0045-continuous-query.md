# ADR 0045: Continuous query

## Status

Accepted on 2026-12-13.

## Context

A continuous query keeps an Ickle query registered on the server, which
then tells the client whenever an entry starts to match it, changes
while matching, or stops matching. Every Infinispan client on the
project's comparison page has it except C++ and Python. It is the one
feature in that table this crate lacks.

The Java client (15.2, `ContinuousQueryImpl`) builds it from a plain
client listener; nothing in the protocol is specific to it:

* The filter and the converter are both the server's
  `continuous-query-filter-converter-factory`, which every server
  distribution deploys.
* The factory parameters are the query string, then each named
  parameter as a name and a value. The Java client marshals each one
  with its cache marshaller, so with ProtoStream each is a
  `WrappedMessage` scalar.
* `useRawData` is set, so every event reaches the client as the
  converter's output: a `WrappedMessage` holding a
  `ContinuousQueryResult` (type id 4403, `query.proto` in
  `infinispan-remote-query-client`):

  ```proto
  message ContinuousQueryResult {
     enum ResultType { UNUSED = 0; JOINING = 1; UPDATED = 2; LEAVING = 3; }
     optional ResultType resultType = 1;
     optional bytes key = 2;
     optional bytes value = 3;
     repeated org.infinispan.protostream.WrappedMessage projection = 4;
  }
  ```

  `key` and `value` are the entry as stored: a `WrappedMessage` each.
  A query with a projection sends `projection` instead of `value`.

This crate already has every piece: `ListenOptions` with a filter and
converter `ServerFactory` and `raw_data` (ADR 0006), `CacheEvent::Custom`
for the converter's bytes, and `protostream::wrap_scalar` and `unwrap`
(ADR 0043). A throwaway test built a continuous query out of them alone
and ran it against Infinispan 15.0 and 16.3, on a cache encoded as
`application/x-protostream` with the schema registered:

* A put that never matches sends nothing. A matching put sends
  JOINING, a second matching put sends UPDATED, and a put or a remove
  that stops the match sends LEAVING.
* LEAVING carries the entry's last value, or its last projection. The
  Java client passes only the key to its listener.
* With `include_current_state` set, every entry that already matches
  arrives first as JOINING. The Java client never sets it for a remote
  continuous query.
* `SELECT name, price ...` sends the projected columns, as scalars,
  in place of the value.
* Both versions sent the same bytes.

So the gap is not the protocol. A user could do all of this today, but
only by knowing a factory name, the parameter layout and type 4403,
none of which is documented for users of this crate.

## Options

1. **Documentation only.** A guide section with the recipe above. No
   new API, but every user repeats the encoding and decoding, and the
   recipe leaks the Java client's internals into application code.
2. **A small API over the listener.** A builder on `RemoteCache` and
   `TypedCache` that registers the listener and decodes each event.
   Additive, and it inherits the listener's behaviour unchanged.
3. **A callback interface like Java's `ContinuousQueryListener`.**
   `resultJoining`, `resultUpdated` and `resultLeaving` methods called
   by the client. It does not fit an async Rust API, where the caller
   already pulls events from `CacheListener::next`.

## Decision

Option 2.

```rust
let mut events = cache
    .continuous_query("FROM shop.Product WHERE price > :min")
    .param("min", QueryValue::Int32(10))
    .include_current_state(true)
    .listen()
    .await?;

while let Some(event) = events.next().await {
    let event = event?;
    match event.kind {
        ContinuousQueryEventKind::Joining => { /* event.key, event.row */ }
        ContinuousQueryEventKind::Updated => { /* ... */ }
        ContinuousQueryEventKind::Leaving => { /* ... */ }
        _ => {}
    }
}
```

1. **Builder.** `RemoteCache::continuous_query(query)` returns a
   `ContinuousQuery` with `param` (the same `QueryValue` as `Query`),
   `include_current_state` (off by default, as in the Java client), and
   `listen`, which registers the listener through `listen_with` with
   the factory, the wrapped parameters and `raw_data` set.
2. **Events.** `listen` returns a `ContinuousQueryListener` with `next`,
   `next_timeout` and `close`, the same shape as `CacheListener`. Each
   event is a `ContinuousQueryEvent` with:
   * `kind`: `ContinuousQueryEventKind::{Joining, Updated, Leaving}`,
     `#[non_exhaustive]` like `CacheEvent`;
   * `key`: the key as stored, which the key's marshaller reads;
   * `row`: an `Option<QueryRow>`. `QueryRow::Entity` holds the value
     as stored, as a query result does since 0.13.0;
     `QueryRow::Columns` holds a projection. It is an `Option` because
     `value` is optional in the schema and the Java client never reads
     it on LEAVING. Both tested servers send it every time.
   * `is_retried`, passed through from the listener event.
3. **Typed.** `TypedCache::continuous_query` gives the same builder,
   and its events carry the key and a `TypedQueryRow<V>` already read
   by the cache's marshallers. `ProtoStreamMarshaller` is the one that
   reads them, as with typed queries.
4. **Errors.** A listener event that is not `CacheEvent::Custom`, or
   whose payload is not a type 4403 message, or a result type other
   than 1 to 3, is an `Error::MalformedEvent`, the error a listener
   already gives for an event it cannot read. It is reported, not
   skipped, since it means the server answered something else than a
   continuous query. The event was read in full, so the listener stays
   usable. (Amended during implementation: the first version said
   `Error::MalformedQueryResponse`.)
5. **Lifecycle.** Inherited from `CacheListener` (ADR 0006): its own
   connection, no automatic reconnection, and `next` returns `None`
   when the connection closes. Re-registering is up to the caller,
   with `include_current_state` to catch up on what changed meanwhile.
6. **Nothing in the protocol changes.** No new opcode, no new
   dependency: the decoding of `ContinuousQueryResult` uses
   `protobuf_wire`, as the query envelope does.

The PHP extension is out of scope. Exposing this to PHP widens the
extension's API, so it needs its own decision; `Cache::listen`
(ADR 0033) shows the shape it would likely take.

## Testing

1. **Unit tests** against the fake server: the registration carries
   the factory, the wrapped parameters and `raw_data`; each result
   type decodes, with a value, with a projection and with neither;
   every malformed case in decision 4 is an error. The
   `ContinuousQueryResult` bytes come from the 16.3 server, captured by
   the test that motivated this record.
2. **A fuzz target** for the event decoder: no panic on any input.
3. **Live tests** in the single-node job: joining, updated and leaving,
   with a remove as well as a put; a put that never matches sends
   nothing; the current state with `include_current_state`; a
   projection; named parameters; the typed API with
   `ProtoStreamMarshaller`.
4. **A cluster test** in the `cluster_` job: writes routed to every
   node reach the one listener.
5. **Every supported server**, as every live test runs on 15.0 to 16.3.

## Consequences

* The README's feature matrix gains a continuous query row, and the
  last gap with the comparison page closes for the Rust client.
* The public API grows by one builder, one listener and one event type
  on each of `RemoteCache` and `TypedCache`, all additive, which ADR
  0027 allows in a patch release.
* The feature depends on a factory name and a message type the Java
  client uses but the server does not document. Both are the same on
  15.0 and 16.3, and the live tests on every supported version will
  show a change before a release does.
* The guide's query chapter gains a section, with an example that runs
  in the guide's CI job.
