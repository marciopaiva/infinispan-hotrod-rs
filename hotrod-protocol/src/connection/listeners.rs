//! Registering client and counter listeners: the handoff into
//! `listener.rs`/`counter_listener.rs`'s own event-stream handling.
//!
//! Split out of `connection.rs` (`docs/adr/0026-split-connection-and-
//! remote-cache-by-domain.md`): see `connection/multimap.rs`'s module
//! docs for the mechanism that lets this `impl HotRodConnection`
//! block reach every private field/method it needs with no
//! visibility change. No dedicated tests here: `listener.rs`'s and
//! `counter_listener.rs`'s own tests, plus the live-server listener
//! tests, already cover this registration end to end.

use std::collections::VecDeque;

use tokio::io::AsyncReadExt;

use crate::error::{Error, Result};
use crate::header::{
    finish_response_header, write_request, OpCode, RequestMediaType, RESPONSE_MAGIC,
};
use crate::listener::{is_event_opcode, read_event_after_opcode, CacheEvent};
use crate::varint::read_vlong;

use super::{with_timeout, HotRodConnection};

impl HotRodConnection {
    /// Registers a client listener, `body` already encoded by
    /// `listener.rs` (listener id, include-current-state flag,
    /// filter/converter factory names and parameters, raw-data flag,
    /// event interests). Confirms the server accepted it; the connection
    /// is expected to be handed to `listener.rs` via `into_transport`
    /// right after, not reused for further operations here.
    ///
    /// Returns the events for `listener_id` that arrived ahead of the
    /// server's reply. With `include_current_state`, Infinispan 16 sends
    /// the cache's current entries before it answers the registration,
    /// where 15 answers first; both orders are accepted. Each frame,
    /// not the whole registration, is bounded by the timeout, since a
    /// large cache's current state can take longer than one round trip.
    pub(crate) async fn add_client_listener(
        &mut self,
        body: &[u8],
        listener_id: &[u8],
    ) -> Result<VecDeque<CacheEvent>> {
        self.begin_operation()?;
        let result = self.add_client_listener_inner(body, listener_id).await;
        self.end_operation(result.is_ok());
        result
    }

    async fn add_client_listener_inner(
        &mut self,
        body: &[u8],
        listener_id: &[u8],
    ) -> Result<VecDeque<CacheEvent>> {
        let timeout = self.timeout;
        let message_id = self.next_message_id;
        self.next_message_id += 1;
        let cache_name = self.cache_name.clone();
        let (intelligence, topology_id) = (self.intelligence, self.topology_id);
        with_timeout(
            timeout,
            write_request(
                &mut self.stream,
                message_id,
                &cache_name,
                OpCode::AddClientListener,
                intelligence,
                topology_id,
                body,
                RequestMediaType::None,
            ),
        )
        .await?;

        let mut early = VecDeque::new();
        loop {
            let stream = &mut self.stream;
            let frame = with_timeout(timeout, async {
                let magic = stream.read_u8().await?;
                if magic != RESPONSE_MAGIC {
                    return Err(Error::InvalidMagic(magic));
                }
                let id = read_vlong(stream).await?;
                let opcode = stream.read_u8().await?;
                if is_event_opcode(opcode) {
                    let event = read_event_after_opcode(stream, opcode, listener_id).await?;
                    return Ok(Err(event));
                }
                let header = finish_response_header(
                    stream,
                    message_id,
                    id,
                    opcode,
                    OpCode::AddClientListener,
                    intelligence,
                )
                .await?;
                Ok(Ok(header))
            })
            .await?;
            match frame {
                Err(event) => early.push_back(event),
                Ok(mut header) => {
                    if let Some(update) = &header.topology_update {
                        self.topology_id = update.topology_id as i32;
                    }
                    self.pending_topology_update = std::mem::take(&mut header.topology_update);
                    return Ok(early);
                }
            }
        }
    }

    /// Registers a counter listener, `body` already encoded by
    /// `counter_listener.rs` (counter name, then listener id; no
    /// factories or interests, unlike `add_client_listener`'s fuller
    /// body: the counter listener protocol has no server-side
    /// filtering concept at all). Same handoff as `add_client_listener`:
    /// the connection is expected to go to `counter_listener.rs` via
    /// `into_transport` right after, not reused here.
    pub(crate) async fn counter_add_listener(&mut self, body: &[u8]) -> Result<()> {
        self.begin_operation()?;
        let timeout = self.timeout;
        let result = with_timeout(timeout, async {
            let cache_name = self.cache_name.clone();
            self.write_and_read_header(&cache_name, OpCode::CounterAddListener, body)
                .await?;
            Ok(())
        })
        .await;
        self.end_operation(result.is_ok());
        result
    }
}
