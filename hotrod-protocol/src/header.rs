//! Request and response header framing for Hot Rod protocol 4.1.
//!
//! Field order and encoding are taken from `Codec30.writeHeader` (the
//! shared base, unchanged by 3.1/4.0/4.1) plus `Codec40.writeHeader`, which
//! appends the additional-parameters map introduced in protocol 4.0. Phase 1
//! never sends additional parameters, so that map is always empty.

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::error::{Error, Result};
use crate::status::Status;
use crate::topology::{read_topology_update, ClientIntelligence, TopologyUpdate};
use crate::varint::{read_vlong, write_vint, write_vlong};
use crate::wire::{
    read_string, write_array, write_no_media_type_pair, write_protostream_media_type_pair,
};

const REQUEST_MAGIC: u8 = 0xA0;
pub(crate) const RESPONSE_MAGIC: u8 = 0xA1;

/// Hot Rod protocol version 4.1, the version targeted by ADR 0001.
const PROTOCOL_VERSION: u8 = 41;

/// Which key/value media type pair a request declares
/// (`docs/adr/0013-remote-query.md`): almost every operation is
/// `None` (opaque bytes both ways, unchanged from before this
/// existed). `Protostream` (both key and value declared
/// `application/x-protostream`) is for the two operations confirmed
/// empirically to need it: the query envelope itself, and
/// `HotRodClient::register_proto_schema`'s key/value written to
/// `___protobuf_metadata`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RequestMediaType {
    None,
    Protostream,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OpCode {
    Put = 0x01,
    Get = 0x03,
    PutIfAbsent = 0x05,
    Replace = 0x07,
    ReplaceIfUnmodified = 0x09,
    Remove = 0x0B,
    RemoveIfUnmodified = 0x0D,
    ContainsKey = 0x0F,
    Clear = 0x13,
    Stats = 0x15,
    Ping = 0x17,
    GetWithMetadata = 0x1B,
    // Remote query (Ickle), confirmed against HotRodConstants.java on
    // both the client and server side (see
    // docs/adr/0013-remote-query.md). Normal "response = request + 1"
    // convention.
    Query = 0x1F,
    AuthMechList = 0x21,
    Auth = 0x23,
    AddClientListener = 0x25,
    RemoveClientListener = 0x27,
    Size = 0x29,
    // Executes a named task (used for remote administration, e.g.
    // "@@cache@create"; see docs/adr/0014-remote-administration.md).
    // Confirmed against HotRodConstants.java on both sides. Normal
    // "response = request + 1" convention.
    Exec = 0x2B,
    PutAll = 0x2D,
    GetAll = 0x2F,
    // Distributed counters (see docs/adr/0015-distributed-counters.md),
    // confirmed against HotRodConstants.java on both the client and
    // server side. Every one of these targets the fixed cache
    // "org.infinispan.COUNTER", never a user's own cache.
    CounterCreate = 0x4B,
    CounterGetConfiguration = 0x4D,
    // The one counter opcode that is not "request + 1": 0x50 is
    // ERROR_RESPONSE, the real, actively-used opcode the server
    // sends back for any failed operation's response, documented
    // and tested further down in this file (see
    // read_response_header's own handling of it, confirmed against
    // a live server). It is not itself a counter opcode, but its
    // value happens to sit between this request and its response,
    // pushing the response to +2 instead of +1. See
    // expected_response_opcode.
    CounterIsDefined = 0x4F,
    CounterAddAndGet = 0x52,
    CounterReset = 0x54,
    CounterGet = 0x56,
    CounterCompareAndSwap = 0x58,
    // Counter listeners (docs/adr/0022-distributed-counter-listeners.md),
    // confirmed against HotRodConstants.java on both sides. Plain
    // "response = request + 1" pairs, unlike CounterIsDefined above:
    // nothing sits between either of these and its own response.
    // The pushed event opcode itself, COUNTER_EVENT (0x66), has no
    // request and is deliberately not in this enum, the same
    // treatment listener.rs already gives the cache event opcodes
    // (EVENT_CREATED etc.): see counter_listener.rs.
    CounterAddListener = 0x5A,
    CounterRemoveListener = 0x5C,
    CounterRemove = 0x5E,
    CounterGetNames = 0x64,
    CounterGetAndSet = 0x7F,
    // Multimap cache (protocol 2.7+, see
    // docs/adr/0016-multimap-cache.md), confirmed against
    // MultimapHotRodConstants.java (client) and HotRodConstants.java
    // (server). Not a special cache type: an ordinary cache, reached
    // through these opcodes instead of the main cache API's. All
    // nine follow the normal "response = request + 1" convention,
    // unlike the counter opcodes above.
    MultimapGet = 0x67,
    MultimapGetWithMetadata = 0x69,
    MultimapPut = 0x6B,
    MultimapRemoveKey = 0x6D,
    MultimapRemoveEntry = 0x6F,
    MultimapSize = 0x71,
    MultimapContainsEntry = 0x73,
    MultimapContainsKey = 0x75,
    MultimapContainsValue = 0x77,
    // Transactions (see docs/adr/0018-transactions-non-xa-one-phase.md),
    // confirmed against HotRodConstants.java on both sides. Only the
    // one-phase prepare path is implemented this phase: a plain
    // "request + 1" response, like every opcode above except the
    // streaming group below. `COMMIT_REQUEST`/`ROLLBACK_REQUEST`
    // (0x3D/0x3F), `FORGET_TX_REQUEST` (0x79) and
    // `FETCH_TX_RECOVERY_REQUEST` (0x7B) are confirmed real but
    // deliberately out of scope: see that ADR's own "Consequences"
    // section.
    PrepareTx = 0x7D,
    // Streaming (protocol 4.1, Infinispan 15.1+): not the discontinued
    // GET_STREAM/PUT_STREAM pair from Hot Rod 2.6 (0x37/0x39), which this
    // crate never implements. These six, confirmed against
    // HotRodConstants.java on both the client and server side, are the
    // only ones the current Java client actually sends.
    GetStreamStart = 0xE9,
    GetStreamNext = 0xE7,
    GetStreamEnd = 0xE5,
    PutStreamStart = 0xEF,
    PutStreamNext = 0xED,
    PutStreamEnd = 0xEB,
    // Server-side iteration (Hot Rod 2.3, Infinispan 8.0): a completely
    // separate protocol from streaming above, confirmed against
    // HotRodConstants.java. These follow the normal "request + 1"
    // response convention, unlike the streaming opcodes.
    IterationStart = 0x31,
    IterationNext = 0x33,
    IterationEnd = 0x35,
}

impl OpCode {
    /// Every response opcode observed in the Java client is the request
    /// opcode plus one, except the six streaming opcodes above, where
    /// it is minus one (`0xE9` -> `0xE8`, not `0xEA`): confirmed against
    /// `HotRodConstants.java`, not assumed from the otherwise universal
    /// pattern.
    fn expected_response_opcode(self) -> u8 {
        match self {
            OpCode::GetStreamStart
            | OpCode::GetStreamNext
            | OpCode::GetStreamEnd
            | OpCode::PutStreamStart
            | OpCode::PutStreamNext
            | OpCode::PutStreamEnd => self as u8 - 1,
            // See this opcode's own doc comment: 0x50, between this
            // request and its response, is ERROR_RESPONSE's own
            // value, confirmed against HotRodConstants.java.
            OpCode::CounterIsDefined => self as u8 + 2,
            _ => self as u8 + 1,
        }
    }
}

pub(crate) fn write_request_header(
    buf: &mut Vec<u8>,
    message_id: u64,
    cache_name: &[u8],
    opcode: OpCode,
    intelligence: ClientIntelligence,
    topology_id: i32,
    media_type: RequestMediaType,
) {
    write_request_header_with_flags(
        buf,
        message_id,
        cache_name,
        opcode,
        intelligence,
        topology_id,
        media_type,
        0,
    );
}

/// `write_request_header` with the request flags set
/// (`docs/adr/0038-request-flags.md`): only the cache operations send
/// any, so the listener requests keep the shorter call.
#[allow(clippy::too_many_arguments)] // the header's fields, as in `write_and_read_header`
pub(crate) fn write_request_header_with_flags(
    buf: &mut Vec<u8>,
    message_id: u64,
    cache_name: &[u8],
    opcode: OpCode,
    intelligence: ClientIntelligence,
    topology_id: i32,
    media_type: RequestMediaType,
    flags: u32,
) {
    buf.push(REQUEST_MAGIC);
    write_vlong(buf, message_id);
    buf.push(PROTOCOL_VERSION);
    buf.push(opcode as u8);
    write_array(buf, cache_name);
    write_vint(buf, flags);
    buf.push(intelligence.as_byte());
    write_vint(buf, topology_id as u32);
    match media_type {
        RequestMediaType::None => write_no_media_type_pair(buf),
        RequestMediaType::Protostream => write_protostream_media_type_pair(buf),
    }
    write_vint(buf, 0); // additional params (protocol 4.0+): none
}

#[derive(Debug)]
pub(crate) struct ResponseHeader {
    pub status: Status,
    pub topology_update: Option<TopologyUpdate>,
}

/// Reads and validates a response header against the request that
/// triggered it, and turns a server-reported error status into `Err`
/// before returning: every error status's body is just a message string
/// (Codec30.checkForErrorsInResponseStatus), so it is safe to consume here
/// regardless of which operation sent the request.
pub(crate) async fn read_response_header<R: AsyncRead + Unpin>(
    reader: &mut R,
    request_message_id: u64,
    request_opcode: OpCode,
    intelligence: ClientIntelligence,
) -> Result<ResponseHeader> {
    let magic = reader.read_u8().await?;
    if magic != RESPONSE_MAGIC {
        return Err(Error::InvalidMagic(magic));
    }

    let message_id = read_vlong(reader).await?;
    let opcode = reader.read_u8().await?;
    finish_response_header(
        reader,
        request_message_id,
        message_id,
        opcode,
        request_opcode,
        intelligence,
    )
    .await
}

/// The rest of `read_response_header`, for a caller that already read
/// the magic byte, message id and opcode: a listener's `close`, which
/// has to tell the reply apart from an event the server pushed just
/// before it.
pub(crate) async fn finish_response_header<R: AsyncRead + Unpin>(
    reader: &mut R,
    request_message_id: u64,
    message_id: u64,
    opcode: u8,
    request_opcode: OpCode,
    intelligence: ClientIntelligence,
) -> Result<ResponseHeader> {
    if message_id != request_message_id {
        return Err(Error::MessageIdMismatch {
            expected: request_message_id,
            actual: message_id,
        });
    }

    let status = Status(reader.read_u8().await?);

    let topology_marker = reader.read_u8().await?;
    let topology_update = if topology_marker == 0 {
        None
    } else {
        match intelligence {
            // A compliant server never sends a topology update to a BASIC
            // client, so seeing one here means the server disagrees about
            // the intelligence just advertised, and the stream cannot be
            // trusted to stay in sync from this point on.
            ClientIntelligence::Basic => return Err(Error::UnsupportedTopologyUpdate),
            ClientIntelligence::HashDistributionAware => Some(read_topology_update(reader).await?),
        }
    };

    // The server reports a failure through the generic ERROR_RESPONSE opcode
    // (0x50) rather than the operation's own response opcode, so the error
    // status must be checked before the opcode is validated (Codec30's
    // checkForErrorsInResponseStatus runs ahead of HeaderDecoder's opcode
    // comparison for exactly this reason).
    if status.is_error() {
        let message = read_string(reader).await?;
        return Err(Error::Server {
            status: status.0,
            message,
        });
    }

    let expected_opcode = request_opcode.expected_response_opcode();
    if opcode != expected_opcode {
        return Err(Error::UnexpectedOpcode {
            expected: expected_opcode,
            actual: opcode,
        });
    }
    if !status.is_known() {
        return Err(Error::UnknownStatus(status.0));
    }

    Ok(ResponseHeader {
        status,
        topology_update,
    })
}

/// Writes one request and reads its response header: what
/// `HotRodConnection::write_and_read_header` needs, generic over the
/// transport. A listener's `close` uses `write_request` and
/// `finish_response_header` instead, since events can arrive ahead of
/// its reply. Does not
/// track topology id or a pending topology update the way
/// `HotRodConnection` does on top of this: a caller that cares about
/// those (only `HotRodConnection` does) reads them off the returned
/// `ResponseHeader` itself and updates its own state.
#[allow(clippy::too_many_arguments)] // every argument is a distinct, already-documented field of the request header itself; bundling them into a struct here would not make any call site clearer
pub(crate) async fn write_and_read_header<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    message_id: u64,
    cache_name: &[u8],
    opcode: OpCode,
    intelligence: ClientIntelligence,
    topology_id: i32,
    body: &[u8],
    media_type: RequestMediaType,
    flags: u32,
) -> Result<ResponseHeader> {
    let mut request = Vec::with_capacity(32 + body.len());
    write_request_header_with_flags(
        &mut request,
        message_id,
        cache_name,
        opcode,
        intelligence,
        topology_id,
        media_type,
        flags,
    );
    request.extend_from_slice(body);

    stream.write_all(&request).await?;
    stream.flush().await?;

    read_response_header(stream, message_id, opcode, intelligence).await
}

/// Writes one request without reading its reply, for a caller that reads
/// the reply itself: a listener's `close`, which may find events ahead
/// of it.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn write_request<S: AsyncWrite + Unpin>(
    stream: &mut S,
    message_id: u64,
    cache_name: &[u8],
    opcode: OpCode,
    intelligence: ClientIntelligence,
    topology_id: i32,
    body: &[u8],
    media_type: RequestMediaType,
) -> Result<()> {
    let mut request = Vec::with_capacity(32 + body.len());
    write_request_header(
        &mut request,
        message_id,
        cache_name,
        opcode,
        intelligence,
        topology_id,
        media_type,
    );
    request.extend_from_slice(body);
    stream.write_all(&request).await?;
    stream.flush().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn header_carries_the_request_flags_after_the_cache_name() {
        let mut buf = Vec::new();
        write_request_header_with_flags(
            &mut buf,
            1,
            b"c",
            OpCode::Put,
            ClientIntelligence::Basic,
            -1,
            RequestMediaType::None,
            0x0021,
        );
        // magic, message id, version, opcode, cache name (length 1, "c"),
        // then the flags as a vInt.
        assert_eq!(buf[6], 0x21);
        let mut plain = Vec::new();
        write_request_header(
            &mut plain,
            1,
            b"c",
            OpCode::Put,
            ClientIntelligence::Basic,
            -1,
            RequestMediaType::None,
        );
        assert_eq!(plain[6], 0x00);
        assert_eq!(plain.len(), buf.len());
    }

    #[test]
    #[allow(clippy::vec_init_then_push)]
    fn header_field_order_matches_codec30() {
        let mut buf = Vec::new();
        write_request_header(
            &mut buf,
            7,
            b"my-cache",
            OpCode::Get,
            ClientIntelligence::Basic,
            -1,
            RequestMediaType::None,
        );

        let mut expected = Vec::new();
        expected.push(0xA0); // magic
        expected.push(7); // message id (vLong, single byte)
        expected.push(41); // version
        expected.push(0x03); // opcode
        expected.push(8); // cache name length
        expected.extend_from_slice(b"my-cache");
        expected.push(0); // flags
        expected.push(1); // client intelligence: BASIC
        expected.extend_from_slice(&[0xFF, 0xFF, 0xFF, 0xFF, 0x0F]); // topology id -1
        expected.push(0); // key media type
        expected.push(0); // value media type
        expected.push(0); // additional params count

        assert_eq!(buf, expected);
    }

    #[tokio::test]
    async fn reads_success_header() {
        let mut resp = vec![0xA1]; // magic
        resp.push(7); // message id
        resp.push(0x04); // GET_RESPONSE
        resp.push(0x00); // status: success
        resp.push(0x00); // no topology change

        let header = read_response_header(
            &mut resp.as_slice(),
            7,
            OpCode::Get,
            ClientIntelligence::Basic,
        )
        .await
        .expect("read_response_header");
        assert!(header.status.is_success());
        assert!(header.topology_update.is_none());
    }

    /// `CounterIsDefined`'s response opcode is `request + 2` (0x51),
    /// not the otherwise universal `request + 1` (0x50, reserved):
    /// confirmed against `HotRodConstants.java`, see this opcode's own
    /// doc comment.
    #[tokio::test]
    async fn counter_is_defined_expects_a_response_opcode_two_past_the_request() {
        let mut resp = vec![0xA1]; // magic
        resp.push(7); // message id
        resp.push(0x51); // CounterIsDefined response, request (0x4F) + 2
        resp.push(0x00); // status: success
        resp.push(0x00); // no topology change

        let header = read_response_header(
            &mut resp.as_slice(),
            7,
            OpCode::CounterIsDefined,
            ClientIntelligence::Basic,
        )
        .await
        .expect("read_response_header should accept the +2 opcode");
        assert!(header.status.is_success());
    }

    #[tokio::test]
    async fn basic_client_rejects_topology_update() {
        let resp = vec![0xA1, 7, 0x04, 0x00, 0x01]; // topology marker set

        let err = read_response_header(
            &mut resp.as_slice(),
            7,
            OpCode::Get,
            ClientIntelligence::Basic,
        )
        .await
        .expect_err("expected UnsupportedTopologyUpdate");
        assert!(matches!(err, Error::UnsupportedTopologyUpdate));
    }

    #[tokio::test]
    async fn hash_distribution_aware_client_parses_topology_update() {
        let mut resp = vec![0xA1, 7, 0x04, 0x00, 0x01]; // topology marker set
        write_vint(&mut resp, 9); // topology id
        write_vint(&mut resp, 1); // num servers
        write_array(&mut resp, b"node1");
        resp.extend_from_slice(&7000u16.to_be_bytes());
        resp.push(3); // hash function version
        write_vint(&mut resp, 0); // num segments

        let header = read_response_header(
            &mut resp.as_slice(),
            7,
            OpCode::Get,
            ClientIntelligence::HashDistributionAware,
        )
        .await
        .expect("read_response_header");
        assert!(header.status.is_success());
        let update = header.topology_update.expect("topology update");
        assert_eq!(update.topology_id, 9);
        assert_eq!(update.servers.len(), 1);
        assert_eq!(update.servers[0].host, "node1");
        assert_eq!(update.servers[0].port, 7000);
        assert_eq!(update.hash_function_version, 3);
        assert!(update.segment_owners.is_empty());
    }

    #[tokio::test]
    async fn maps_server_error_status_to_err() {
        let mut resp = vec![0xA1, 7, 0x04, 0x85, 0x00];
        write_array(&mut resp, b"boom");

        let err = read_response_header(
            &mut resp.as_slice(),
            7,
            OpCode::Get,
            ClientIntelligence::Basic,
        )
        .await
        .expect_err("expected a Server error");
        match err {
            Error::Server { status, message } => {
                assert_eq!(status, 0x85);
                assert_eq!(message, "boom");
            }
            other => panic!("unexpected error variant: {other:?}"),
        }
    }

    /// The server reports failures through the generic ERROR_RESPONSE opcode
    /// (0x50), not the operation's own response opcode. Found by testing
    /// against a live server: an earlier version of this function checked
    /// the opcode before the status, so this case surfaced as a confusing
    /// `UnexpectedOpcode` instead of the actual server error.
    #[tokio::test]
    async fn maps_generic_error_response_opcode_to_server_error() {
        let mut resp = vec![0xA1, 7, 0x50, 0x84, 0x00];
        write_array(&mut resp, b"parse error");

        let err = read_response_header(
            &mut resp.as_slice(),
            7,
            OpCode::Put,
            ClientIntelligence::Basic,
        )
        .await
        .expect_err("expected a Server error");
        match err {
            Error::Server { status, message } => {
                assert_eq!(status, 0x84);
                assert_eq!(message, "parse error");
            }
            other => panic!("unexpected error variant: {other:?}"),
        }
    }
}
