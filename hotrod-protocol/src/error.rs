//! Error type for the Hot Rod client.
//!
//! Wire-level and server-reported failures are kept distinct: `Server`
//! carries the status byte and message the server sent back, everything
//! else is a client-side or transport failure.

use std::io;
use std::time::Duration;

/// Errors that can occur while talking to a Hot Rod server.
///
/// `#[non_exhaustive]` (`docs/adr/0027-api-stability-policy.md`): a
/// new variant lands here roughly once per feature, and every one so
/// far has been additive, never a replacement for an existing case.
/// Marking it this way lets that keep being a non-breaking change
/// instead of forcing a minor version bump each time a caller's
/// exhaustive `match` would otherwise stop compiling.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    #[error("io error: {0}")]
    Io(#[from] io::Error),

    #[error("invalid response magic byte: expected 0xA1, got {0:#04x}")]
    InvalidMagic(u8),

    #[error("response message id {actual} does not match request message id {expected}")]
    MessageIdMismatch { expected: u64, actual: u64 },

    #[error("expected response opcode {expected:#04x}, got {actual:#04x}")]
    UnexpectedOpcode { expected: u8, actual: u8 },

    #[error("server returned an unrecognized status byte: {0:#04x}")]
    UnknownStatus(u8),

    #[error("server sent an unrecognized media type definition byte: {0:#04x}")]
    UnknownMediaTypeDefinition(u8),

    #[error("server error (status {status:#04x}): {message}")]
    Server { status: u8, message: String },

    #[error("string received from server is not valid UTF-8: {0}")]
    InvalidUtf8(#[from] std::string::FromUtf8Error),

    #[error("SASL mechanism {0} is not offered by the server")]
    UnsupportedSaslMechanism(String),

    #[error("malformed SASL challenge: {0}")]
    MalformedChallenge(String),

    #[error("malformed cache event: {0}")]
    MalformedEvent(String),

    #[error("malformed server-side iteration response: {0}")]
    MalformedIterationResponse(String),

    #[error("malformed query request or response: {0}")]
    MalformedQueryResponse(String),

    /// A remote administration task (`docs/adr/0014-remote-administration.md`)
    /// returned a response this client could not parse as the JSON it
    /// expected. The server-side task itself ran fine, there is no
    /// protocol-level error here; this is `execute_task`'s success byte
    /// array failing to parse once decoded.
    #[error("malformed remote administration response: {0}")]
    MalformedAdminResponse(String),

    /// A counter configuration's flags byte
    /// (`docs/adr/0015-distributed-counters.md`) used the reserved
    /// `0x03` combination for its type bits, or this client does not
    /// recognize some other bit pattern the server sent back from
    /// `get_configuration`.
    #[error("malformed counter configuration: {0}")]
    MalformedCounterConfiguration(String),

    /// `add_and_get`/`compare_and_swap`/`get_and_set` on a bounded
    /// strong counter would have taken it past its configured lower
    /// or upper bound. A failed `add_and_get` leaves the counter at that
    /// bound; the other two leave it as it was. The status this is
    /// inferred from (`NOT_EXECUTED_WITH_PREVIOUS`) carries no body, so
    /// there is no "the value would have been" to report.
    /// See `docs/adr/0015-distributed-counters.md`.
    #[error(
        "counter update was rejected: it would have moved the counter past its configured bound"
    )]
    CounterOutOfBounds,

    /// A counter operation that assumes a counter already exists
    /// (`get_value`/`add_and_get`/`compare_and_swap`/`get_and_set`/
    /// `reset`/`remove`) targeted a name that was never defined. On
    /// the wire this is the same silent, message-less status
    /// (`KEY_DOES_NOT_EXIST`) a normal cache uses for a missing key,
    /// confirmed against the server's own `missingCounterResponse`;
    /// the Java client itself is inconsistent about whether this is
    /// an exception or a silent empty result (throws for three of
    /// these operations, returns `null` silently for a fourth,
    /// `get_configuration`), so this crate makes its own, consistent
    /// choice instead of replicating that split. `get_configuration`
    /// does not use this: it returns `Ok(None)`, the same shape every
    /// other "might not exist" read in this crate already uses.
    #[error("counter {0:?} is not defined")]
    CounterNotFound(String),

    /// `HotRodClient::switch_to_cluster` was given a name that is
    /// neither `HotRodClient::DEFAULT_CLUSTER_NAME` nor one already
    /// configured through `add_cluster`. See
    /// `docs/adr/0017-multi-cluster-failover.md`.
    #[error("no cluster named {0:?} is configured")]
    UnknownCluster(String),

    /// `HotRodClient::add_cluster` was called with no seed addresses,
    /// or with a name already in use (`HotRodClient::DEFAULT_CLUSTER_NAME`
    /// or an earlier `add_cluster` call). See
    /// `docs/adr/0017-multi-cluster-failover.md`.
    #[error("invalid cluster configuration: {0}")]
    InvalidClusterConfig(String),

    /// `ClientBuilder::from_uri` was given a malformed `hotrod://` or
    /// `hotrods://` URI, or one whose settings contradict each other.
    /// The message never quotes the password or the token. See
    /// `docs/adr/0037-hotrod-uri.md`.
    #[error("invalid Hot Rod URI: {0}")]
    InvalidUri(String),

    /// `Transaction::commit` was rolled back: either a key was
    /// modified since this transaction read it (write-skew), or the
    /// server could not even start preparing because another
    /// in-flight prepare for the same transaction id conflicted with
    /// this one. The wire does not distinguish the two; none of the
    /// transaction's writes were applied either way. Retrying the
    /// whole transaction from scratch is the usual response. See
    /// `docs/adr/0018-transactions-non-xa-one-phase.md`.
    #[error("transaction was rolled back")]
    TransactionRolledBack,

    /// `Transaction::commit`'s prepare succeeded, but the server
    /// then failed to persist it, or returned an XA result code this
    /// crate does not recognize. Left in a state this phase cannot
    /// resolve: no two-phase recovery is implemented (see that ADR's
    /// own "Consequences" section).
    #[error("transaction commit failed after a successful prepare")]
    TransactionCommitFailed,

    /// A `Transaction` operation (`get` or `commit`) was about to run
    /// against a different cluster than the one active when
    /// `RemoteCache::begin_transaction` created it. A transaction stays
    /// pinned to that cluster for its whole lifetime: the versions
    /// `commit` validates against are only meaningful if every read and
    /// the final write happened against the same cluster. See the
    /// addendum in `docs/adr/0018-transactions-non-xa-one-phase.md`.
    #[error("the active cluster changed from {pinned:?} to {current:?} since this transaction began; the transaction cannot continue")]
    TransactionClusterChanged { pinned: String, current: String },

    /// `IterationNext` returned `INVALID_ITERATION`: the server no longer
    /// knows this cursor, most likely because it sat idle past the
    /// server's five-minute reaper. No retry is attempted; see
    /// `docs/adr/0009-server-side-iteration.md`.
    #[error("server-side iteration cursor is no longer known to the server")]
    InvalidIteration,

    /// `CacheListener::next` stopped reading from its connection
    /// because `HotRodClient::switch_to_cluster` (or automatic
    /// failover) switched this client away from the cluster this
    /// listener was registered against. The connection itself was
    /// never touched and may still be perfectly healthy; a listener
    /// never migrates across a cluster switch, the same "no
    /// reconnection" decision already made for a dropped connection
    /// (`docs/adr/0006-client-listeners.md`). Register a new listener
    /// against the now-active cluster instead. See
    /// `docs/adr/0019-multicluster-listener-and-pool-cleanup.md`.
    #[error(
        "listener's cluster was switched away from; register a new listener against the current cluster instead"
    )]
    ListenerClusterSwitched,

    #[error("SCRAM server verification failed: the server's final signature did not match")]
    ScramServerVerificationFailed,

    #[error("DIGEST-SHA-256 server verification failed: the server's rspauth did not match")]
    DigestServerVerificationFailed,

    // The server only sends a topology update when the client advertises
    // TOPOLOGY_AWARE or HASH_DISTRIBUTION_AWARE intelligence. This client
    // always advertises BASIC (phase 1 has no topology support, see ADR
    // 0001 and issue #3), so receiving one here means the server disagrees
    // about that, and continuing to read would desync the stream.
    #[error(
        "received an unexpected topology update: topology-aware routing is not implemented yet"
    )]
    UnsupportedTopologyUpdate,

    #[error("server's topology update uses hash function version {0}, which this client does not implement")]
    UnsupportedHashFunctionVersion(u8),

    #[error(
        "topology update references owner index {index}, but only {num_servers} servers were listed"
    )]
    InvalidTopologyOwnerIndex { index: u32, num_servers: usize },

    // A corrupted or hostile length prefix could otherwise ask for an
    // allocation large enough to abort the process (Rust's allocator calls
    // `handle_alloc_error` on failure, which is not a catchable panic),
    // which would take down the whole embedding process, not just this
    // call. Rejecting the declared length before allocating turns that into
    // an ordinary typed error.
    #[error("server declared {declared} {what}, which exceeds this client's limit of {max}")]
    DeclaredLengthTooLarge {
        what: &'static str,
        declared: u32,
        max: u32,
    },

    // Unlike `DeclaredLengthTooLarge`, this is not about an untrusted length
    // the server sent, but about a caller's own `get_all`/`put_all` batch.
    // Checking it before building the request avoids constructing and
    // sending an oversized frame that the server was always going to
    // reject anyway.
    #[error("{what} has {len} entries, which exceeds this client's limit of {max}")]
    BatchTooLarge {
        what: &'static str,
        len: usize,
        max: usize,
    },

    // A corrupted or hostile stream could otherwise send an unbounded run
    // of continuation bytes (the 0x80 bit set on every byte), shifting
    // `result` past the target type's width: a panic with overflow checks
    // on, or a silently wrong, masked value in release. The encoding never
    // needs more than 5 bytes for a vInt or 10 for a vLong, the same bound
    // the Java client enforces.
    #[error("malformed varint: continuation bit still set after {max_bytes} bytes")]
    MalformedVarint { max_bytes: u8 },

    /// Fires when a connect, or an operation's full write-then-read cycle,
    /// does not finish within the configured timeout. The connection this
    /// happened on may have an unwritten or unread partial protocol frame
    /// left on the wire and must not be reused: treat it the same as an
    /// `Io` error and reconnect.
    ///
    /// This is one way a connection ends up with a partial frame in
    /// flight, not the only one: see the module docs on `HotRodConnection`
    /// and `HotRodClient` for the general rule, which also covers a
    /// caller dropping the operation's future before it resolves for a
    /// reason of its own.
    #[error("operation timed out after {0:?}")]
    Timeout(Duration),

    /// A prior operation on this connection ended without its response
    /// being read in full (`Error::Timeout`, or the operation's future
    /// dropped before resolving for a reason of its own), so the stream may
    /// have a partial frame in flight. `HotRodConnection` now enforces the
    /// rule the two errors above only documented: it refuses every further
    /// operation once this happens, instead of leaving a caller free to
    /// reuse a connection that is silently desynced. Reconnect instead.
    #[error("connection is poisoned by a prior operation that did not complete: reconnect instead of reusing it")]
    PoisonedConnection,

    #[error("TLS handshake failed: {0}")]
    TlsHandshake(String),

    #[error("invalid TLS certificate or key material: {0}")]
    InvalidTlsMaterial(String),

    /// A `Marshaller::marshall`/`unmarshall` call failed on `side`,
    /// wrapped from whatever error type that marshaller uses
    /// (`docs/adr/0012-serialization-abstraction.md`). `TypedCache`,
    /// `TypedQuery` and `TypedMultimapCache` are the only things that
    /// produce this; nothing byte-oriented ever does. No `#[from]`:
    /// `wrap_marshalling_error` is the only place this is ever
    /// constructed, deliberately, so an unrelated future `Box<dyn
    /// Error + Send + Sync>` elsewhere in the crate can never silently
    /// convert into this variant through a bare `?`.
    #[error("failed to marshall or unmarshall a {side}: {source}")]
    Marshalling {
        side: MarshallingSide,
        source: Box<dyn std::error::Error + Send + Sync>,
    },
}

/// Which side of a `TypedCache` operation a `Error::Marshalling`
/// failure happened on: the key or the value. A caller with
/// differently-fallible key and value marshallers can match on this
/// without resorting to string-matching the inner error's message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MarshallingSide {
    Key,
    Value,
}

impl std::fmt::Display for MarshallingSide {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            MarshallingSide::Key => "key",
            MarshallingSide::Value => "value",
        })
    }
}

/// Wraps any marshaller error into `Error::Marshalling`, tagged with
/// which side (`key` or `value`) it happened on. Shared by every
/// typed wrapper (`TypedCache`, `TypedQuery`, `TypedMultimapCache`),
/// moved here from `typed_cache.rs` once more than one needed it: see
/// `Error::Marshalling`'s own doc comment for why nothing else is
/// allowed to construct that variant.
pub(crate) fn wrap_marshalling_error<E: std::error::Error + Send + Sync + 'static>(
    side: MarshallingSide,
    err: E,
) -> Error {
    Error::Marshalling {
        side,
        source: Box::new(err),
    }
}

/// Result alias for `hotrod_protocol::Error`.
pub type Result<T> = std::result::Result<T, Error>;
