pub mod stats;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::ops::Range;
use std::sync::{Arc, atomic::Ordering};

use librqbit_core::hash_id::Id20;
use librqbit_core::lengths::{ChunkInfo, ValidPieceIndex};
use peer_binary_protocol::{Message, Request};

use tokio::sync::{
    Notify,
    mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel},
};
use tokio_util::sync::CancellationToken;
use tracing::debug;

use crate::peer_connection::WriterRequest;
use crate::stream_connect::ConnectionKind;
use crate::type_aliases::BF;

use super::PeerStates;

pub(crate) type InflightRequest = ChunkInfo;
pub(crate) type PeerRx = UnboundedReceiver<WriterRequest>;
pub(crate) type PeerTx = UnboundedSender<WriterRequest>;

#[derive(Debug)]
pub(crate) struct Peer {
    pub addr: SocketAddr,
    state: PeerState,
    pub stats: stats::atomic::PeerStats,
    pub outgoing_address: Option<SocketAddr>,
    /// Ends the task dialling this peer, if one is dialling it.
    ///
    /// A peer we ask to disconnect hears the ask through its writer channel, and a peer
    /// that has not finished its handshake is not reading that channel yet: it is inside
    /// connect(), or waiting for the other end's handshake, for up to two more timeouts.
    /// That is far too long for a lowered cap to wait for the slot back, so the cap ends
    /// the task instead. Replaced by the next dial; a stale one left by a dial that has
    /// already finished is harmless, since only a `Connecting` entry is ever cancelled.
    pub(crate) dial_cancel: Option<CancellationToken>,
}

impl Peer {
    pub fn new_live_for_incoming_connection(
        addr: SocketAddr,
        peer_id: Id20,
        tx: PeerTx,
        counters: &PeerStates,
        connection_kind: ConnectionKind,
    ) -> Self {
        let state = PeerState::Live(LivePeerState::new(peer_id, tx, true, connection_kind));
        for counter in [&counters.session_stats, &counters.stats] {
            counter.inc(&state);
        }
        Self {
            addr,
            state,
            stats: Default::default(),
            outgoing_address: None,
            dial_cancel: None,
        }
    }

    /// A peer sitting in `state` already, with fresh counters. For tests that exercise a
    /// decision about a peer without a torrent, a table or a connection behind it -- the
    /// real transitions all go through [`Self::set_state`], which needs the counters the
    /// table keeps.
    #[cfg(test)]
    pub(crate) fn new_in_state_for_test(addr: SocketAddr, state: PeerState) -> Self {
        Self {
            addr,
            state,
            stats: Default::default(),
            outgoing_address: Some(addr),
            dial_cancel: None,
        }
    }

    pub fn new_with_outgoing_address(addr: SocketAddr) -> Self {
        Self {
            addr,
            outgoing_address: Some(addr),
            stats: Default::default(),
            state: Default::default(),
            dial_cancel: None,
        }
    }

    pub(crate) fn reconnect_not_needed_peer(
        &mut self,
        counters: &PeerStates,
    ) -> Option<SocketAddr> {
        if let PeerState::NotNeeded = self.get_state() {
            match self.outgoing_address {
                None => None,
                Some(socket_addr) if self.addr == socket_addr => {
                    self.set_state(PeerState::Queued, counters);
                    Some(socket_addr)
                }
                Some(socket_addr) => {
                    debug!(
                        peer = %self.addr,
                        outgoing_addr = %socket_addr,
                        "peer will by retried on different address",
                    );
                    Some(socket_addr)
                }
            }
        } else {
            None
        }
    }
}

#[derive(Debug, Default)]
pub(crate) enum PeerState {
    #[default]
    // Will be tried to be connected as soon as possible.
    Queued,
    Connecting(PeerTx),
    Live(LivePeerState),
    // There was an error, and it's waiting for exponential backoff.
    Dead,
    // We don't need to do anything with the peer any longer.
    // The peer has the full torrent, and we have the full torrent, so no need
    // to keep talking to it.
    NotNeeded,
}

impl std::fmt::Display for PeerState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.name())
    }
}

impl PeerState {
    pub fn name(&self) -> &'static str {
        match self {
            PeerState::Queued => "queued",
            PeerState::Connecting(_) => "connecting",
            PeerState::Live(_) => "live",
            PeerState::Dead => "dead",
            PeerState::NotNeeded => "not needed",
        }
    }

    pub fn take_live_no_counters(self) -> Option<LivePeerState> {
        match self {
            PeerState::Live(l) => Some(l),
            _ => None,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum IncomingConnectionResult {
    #[error("peer already active")]
    AlreadyActive,
}

impl Peer {
    pub fn get_state(&self) -> &PeerState {
        &self.state
    }

    pub fn take_state(&mut self, counters: &PeerStates) -> PeerState {
        self.set_state(Default::default(), counters)
    }

    pub fn destroy(self, counters: &PeerStates) {
        for counter in [&counters.session_stats, &counters.stats] {
            counter.dec(&self.state);
        }
        if let (Some(addr), PeerState::Live(..)) = (self.outgoing_address, &self.state) {
            counters.live_outgoing_peers.write().remove(&addr);
        }
    }

    pub fn set_state(&mut self, new: PeerState, counters: &PeerStates) -> PeerState {
        for counter in [&counters.session_stats, &counters.stats] {
            counter.incdec(&self.state, &new);
        }
        if let Some(addr) = self.outgoing_address {
            if matches!(&self.state, PeerState::Live(..)) {
                counters.live_outgoing_peers.write().remove(&addr);
            }
            if matches!(&new, PeerState::Live(..))
                && self
                    .stats
                    .counters
                    .outgoing_connections
                    .load(Ordering::Relaxed)
                    > 0
            {
                counters.live_outgoing_peers.write().insert(addr);
            }
        }

        std::mem::replace(&mut self.state, new)
    }

    pub fn get_live(&self) -> Option<&LivePeerState> {
        match &self.state {
            PeerState::Live(l) => Some(l),
            _ => None,
        }
    }

    pub fn get_live_mut(&mut self) -> Option<&mut LivePeerState> {
        match &mut self.state {
            PeerState::Live(l) => Some(l),
            _ => None,
        }
    }

    pub fn idle_to_connecting(
        &mut self,
        counters: &PeerStates,
        dial_cancel: CancellationToken,
    ) -> Option<(PeerRx, PeerTx)> {
        match &self.state {
            PeerState::Queued | PeerState::NotNeeded => {
                let (tx, rx) = unbounded_channel();
                let tx_2 = tx.clone();
                self.dial_cancel = Some(dial_cancel);
                self.set_state(PeerState::Connecting(tx), counters);
                Some((rx, tx_2))
            }
            _ => None,
        }
    }

    pub fn incoming_connection(
        &mut self,
        peer_id: Id20,
        tx: PeerTx,
        counters: &PeerStates,
        connection_kind: ConnectionKind,
    ) -> Result<(), IncomingConnectionResult> {
        if matches!(&self.state, PeerState::Connecting(..) | PeerState::Live(..)) {
            return Err(IncomingConnectionResult::AlreadyActive);
        }
        match self.take_state(counters) {
            PeerState::Queued | PeerState::Dead | PeerState::NotNeeded => {
                self.set_state(
                    PeerState::Live(LivePeerState::new(peer_id, tx, true, connection_kind)),
                    counters,
                );
            }
            PeerState::Connecting(..) | PeerState::Live(..) => unreachable!(),
        }
        Ok(())
    }

    pub fn connecting_to_live(
        &mut self,
        peer_id: Id20,
        counters: &PeerStates,
        conn_kind: ConnectionKind,
    ) -> Option<&mut LivePeerState> {
        if let PeerState::Connecting(_) = &self.state {
            let tx = match self.take_state(counters) {
                PeerState::Connecting(tx) => tx,
                _ => unreachable!(),
            };
            self.set_state(
                PeerState::Live(LivePeerState::new(peer_id, tx, false, conn_kind)),
                counters,
            );
            self.get_live_mut()
        } else {
            None
        }
    }

    pub fn set_not_needed(&mut self, counters: &PeerStates) -> PeerState {
        self.set_state(PeerState::NotNeeded, counters)
    }
}

/// How many requests to keep out with a peer, from how long they take.
///
/// The queue is kept at about half a second of what the peer delivers: enough
/// for it never to run dry, and no more, because everything queued is what a
/// seek waits behind and what a faster peer fetches over again. A fixed 128
/// requests are 2 MiB, seven seconds of a 300 KB/s peer and not enough of a
/// 50 MB/s one.
///
/// The measure is the latency of a chunk over the lowest one seen, which is
/// the round trip: below [`Self::GROW`] of queueing the window grows by one
/// per chunk (so it doubles per round trip at the start), above
/// [`Self::SHRINK`] it gives one back.
#[derive(Debug)]
pub(crate) struct RequestPacer {
    window: usize,
    round_trip: Option<std::time::Duration>,
    /// What the peer takes per chunk with more of them queued: a running average of
    /// the time between two arrivals.
    chunk_time: Option<std::time::Duration>,
    /// The last arrival, if requests were still out after it.
    busy_since: Option<std::time::Instant>,
}

impl RequestPacer {
    const INITIAL: usize = 16;
    const MIN: usize = 4;
    const MAX: usize = 2048;
    const GROW: std::time::Duration = std::time::Duration::from_millis(400);
    const SHRINK: std::time::Duration = std::time::Duration::from_millis(700);

    fn new() -> Self {
        Self {
            window: Self::INITIAL,
            round_trip: None,
            chunk_time: None,
            busy_since: None,
        }
    }

    /// How long a peer asked now takes to deliver `chunks` of them: the round trip, and
    /// then one after another.
    fn time_for(&self, chunks: u32) -> Option<std::time::Duration> {
        Some(self.round_trip? + self.chunk_time? * chunks)
    }

    /// A chunk took `latency` to arrive while `inflight` requests were out, itself included.
    fn on_chunk(&mut self, now: std::time::Instant, latency: std::time::Duration, inflight: usize) {
        if let Some(since) = self.busy_since {
            let took = now.saturating_duration_since(since);
            self.chunk_time = Some(match self.chunk_time {
                Some(average) => (average * 15 + took) / 16,
                None => took,
            });
        }
        self.busy_since = (inflight > 1).then_some(now);
        // Drifts up by a thousandth a chunk, so that a path that became longer is not
        // taken for a queue for ever. Not by what our own requests ahead of this one
        // account for: the window is kept full, so that queue is always there, and
        // counted in it would have the window grow after itself.
        let own_queue =
            self.chunk_time.unwrap_or_default() * u32::try_from(inflight).unwrap_or(u32::MAX);
        let round_trip = match self.round_trip {
            Some(known) if latency > known + own_queue => known + known / 1024,
            Some(known) => latency.min(known),
            None => latency,
        };
        self.round_trip = Some(round_trip);
        let queueing = latency.saturating_sub(round_trip);
        if queueing < Self::GROW {
            // Only a window that was in the way.
            if inflight + 1 >= self.window {
                self.window = (self.window + 1).min(Self::MAX);
            }
        } else if queueing > Self::SHRINK {
            self.window = self.window.saturating_sub(1).max(Self::MIN);
        }
    }
}

#[derive(Debug)]
pub(crate) struct LivePeerState {
    pacer: RequestPacer,

    #[allow(dead_code)]
    peer_id: Id20,

    pub client_name: Option<String>,

    pub peer_interested: bool,

    // This is used to track the pieces the peer has.
    pub bitfield: BF,

    // Whether the bitfield above covers the whole torrent, i.e. the peer is a seeder.
    // Cached so that the aggregate seeder counter can be maintained on transitions
    // instead of scanning every peer's bitfield on each stats call. Kept in sync
    // with the bitfield by PeerStates::update_seeder_flag.
    pub seeder: bool,

    // When the peer sends us data this is used to track if we asked for it.
    // Each request remembers when it was sent, so that its arrival can be
    // priced (`last_latency`).
    inflight_requests: HashMap<InflightRequest, std::time::Instant>,

    /// How long the most recently arrived chunk took, from the request
    /// going out to the bytes landing. The peer's side of the one
    /// comparison the piece tracker makes before letting it take over
    /// another peer's work (`AcquireRequest::last_latency`, `CLAIMS.md`).
    last_latency: Option<std::time::Duration>,

    // Bounded tolerance for chunks that arrive after we cancel requests.
    // This is intentionally approximate: we track a count instead of storing every
    // canceled chunk, so a peer is not disconnected for racing our cancel messages.
    late_cancelled_request_tolerance: u32,

    request_slots_changed: Arc<Notify>,

    // The main channel to send requests to peer.
    pub tx: PeerTx,

    pub connection_kind: ConnectionKind,
}

impl LivePeerState {
    pub fn new(
        peer_id: Id20,
        tx: PeerTx,
        initial_interested: bool,
        connection_kind: ConnectionKind,
    ) -> Self {
        LivePeerState {
            pacer: RequestPacer::new(),
            peer_id,
            client_name: None,
            peer_interested: initial_interested,
            bitfield: BF::default(),
            seeder: false,
            inflight_requests: Default::default(),
            last_latency: None,
            late_cancelled_request_tolerance: 0,
            request_slots_changed: Default::default(),
            tx,
            connection_kind,
        }
    }

    pub fn has_full_torrent(&self, total_pieces: usize) -> bool {
        self.bitfield.get(0..total_pieces).is_some_and(|s| s.all())
    }

    pub fn request_slots_changed(&self) -> Arc<Notify> {
        self.request_slots_changed.clone()
    }

    pub fn requested_inflight_count(&self) -> usize {
        self.inflight_requests.len()
    }

    /// See [`RequestPacer`].
    pub fn paced_window(&self) -> usize {
        self.pacer.window
    }

    /// How long this peer takes for that many chunks, once it has shown it.
    pub fn time_for(&self, chunks: u32) -> Option<std::time::Duration> {
        self.pacer.time_for(chunks)
    }

    pub fn chunk_time(&self) -> Option<std::time::Duration> {
        self.pacer.chunk_time
    }

    pub fn add_inflight_request(&mut self, chunk: ChunkInfo) -> bool {
        self.inflight_requests
            .insert(chunk, std::time::Instant::now())
            .is_none()
    }

    pub fn remove_inflight_request(&mut self, chunk: &ChunkInfo) -> RemoveInflightRequestResult {
        if let Some(sent_at) = self.inflight_requests.remove(chunk) {
            let now = std::time::Instant::now();
            let latency = now.saturating_duration_since(sent_at);
            self.last_latency = Some(latency);
            self.pacer
                .on_chunk(now, latency, self.inflight_requests.len() + 1);
            self.request_slots_changed.notify_waiters();
            return RemoveInflightRequestResult::Expected;
        }

        if self.late_cancelled_request_tolerance > 0 {
            // This may be any unexpected chunk, not necessarily the exact canceled
            // one, but the tolerance is bounded by cancels we sent.
            self.late_cancelled_request_tolerance -= 1;
            RemoveInflightRequestResult::LateCanceled
        } else {
            RemoveInflightRequestResult::Unexpected
        }
    }

    /// Take back a request we marked in flight and never sent. Unlike
    /// [`Self::remove_inflight_request`] it spends none of the late-cancel tolerance when
    /// the request is already gone: a choke's handback may have forgotten it first, and
    /// that is not a chunk arriving.
    pub fn withdraw_unsent_request(&mut self, chunk: &ChunkInfo) {
        if self.inflight_requests.remove(chunk).is_some() {
            self.request_slots_changed.notify_waiters();
        }
    }

    pub fn cancel_inflight_requests_for_piece(&mut self, piece: ValidPieceIndex) {
        self.cancel_inflight_requests_where(|req| req.piece_index == piece);
    }

    /// Cancel what we have out with this peer for `chunks` of `piece`: a claim it was
    /// retired from with its requests still on the wire (`PieceTracker::take_retired_claims`).
    /// Each is tolerated if it arrives anyway, like any late cancelled chunk.
    pub fn cancel_inflight_requests_in(&mut self, piece: ValidPieceIndex, chunks: &Range<u32>) {
        self.cancel_inflight_requests_where(|req| {
            req.piece_index == piece && chunks.contains(&req.chunk_index)
        });
    }

    /// Send a Cancel for every request in flight that `cancel` picks, forget it, and
    /// tolerate it if it arrives anyway, like any late cancelled chunk.
    fn cancel_inflight_requests_where(&mut self, cancel: impl Fn(&ChunkInfo) -> bool) {
        let tx = &self.tx;
        let late_cancelled_request_tolerance = &mut self.late_cancelled_request_tolerance;
        let before = self.inflight_requests.len();
        self.inflight_requests.retain(|req, _| {
            if cancel(req) {
                let _ = tx.send(WriterRequest::Message(Message::Cancel(Request {
                    index: req.piece_index.get(),
                    begin: req.offset,
                    length: req.size,
                })));
                *late_cancelled_request_tolerance += 1;
                false
            } else {
                true
            }
        });
        if self.inflight_requests.len() != before {
            // The gap until the next chunk is a round trip now, not the peer's speed.
            if self.inflight_requests.is_empty() {
                self.pacer.busy_since = None;
            }
            self.request_slots_changed.notify_waiters();
        }
    }

    /// The peer choked us, which discards every request we have outstanding with it
    /// (BEP-3). Forget them, and say how many there were. No Cancel goes out - there is
    /// nothing left on the peer's side to cancel - but a chunk it had already put on the
    /// wire may still arrive, so each one is tolerated the way a late cancelled one is.
    pub fn forget_inflight_requests_on_choke(&mut self) -> usize {
        let dropped = self.inflight_requests.len();
        if dropped > 0 {
            self.inflight_requests.clear();
            self.pacer.busy_since = None;
            self.late_cancelled_request_tolerance = self
                .late_cancelled_request_tolerance
                .saturating_add(u32::try_from(dropped).unwrap_or(u32::MAX));
            self.request_slots_changed.notify_waiters();
        }
        dropped
    }

    pub fn inflight_requests(&self) -> impl Iterator<Item = &InflightRequest> {
        self.inflight_requests.keys()
    }

    pub fn inflight_requests_debug(&self) -> Vec<&InflightRequest> {
        self.inflight_requests.keys().collect()
    }

    /// How long the most recently arrived chunk took, or `None` before the
    /// first arrives.
    pub fn last_latency(&self) -> Option<std::time::Duration> {
        self.last_latency
    }
}

pub(crate) enum RemoveInflightRequestResult {
    Expected,
    LateCanceled,
    Unexpected,
}

#[cfg(test)]
mod pacer_tests {
    use super::RequestPacer;
    use std::time::{Duration, Instant};

    /// A peer that sends a chunk every `chunk_ms`, `round_trip_ms` away, with the window
    /// always full. Returns the window it settles on.
    fn settle(pacer: &mut RequestPacer, now: &mut Instant, chunk_ms: u64, round_trip_ms: u64) {
        for _ in 0..4000 {
            *now += Duration::from_millis(chunk_ms);
            let window = pacer.window;
            let queue = Duration::from_millis(chunk_ms * window as u64);
            pacer.on_chunk(
                *now,
                queue.max(Duration::from_millis(round_trip_ms)),
                window,
            );
        }
    }

    /// The window is what a peer delivers in about half a second, be it fast or slow.
    #[test]
    fn the_window_follows_the_speed_of_the_peer() {
        let (mut pacer, mut now) = (RequestPacer::new(), Instant::now());
        settle(&mut pacer, &mut now, 2, 40);
        assert!((150..400).contains(&pacer.window), "{}", pacer.window);
        // 20 times slower: what is asked of it must not take it ten seconds.
        settle(&mut pacer, &mut now, 40, 40);
        assert!((4..40).contains(&pacer.window), "{}", pacer.window);
        // A claim is the round trip and its chunks one after another.
        let claim = pacer.time_for(16).unwrap();
        assert!(claim > Duration::from_millis(600), "{claim:?}");
    }
}
