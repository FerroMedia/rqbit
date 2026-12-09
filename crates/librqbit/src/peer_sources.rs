//! Where a torrent's peers come from, and how its trackers answer: for UIs.
//! Kept per info hash by the session ([`crate::Session::torrent_discovery`]),
//! from the first peer search until the torrent is deleted.

use std::{
    collections::HashSet,
    net::SocketAddr,
    sync::atomic::{AtomicU32, Ordering},
};

use parking_lot::Mutex;
use serde::Serialize;
use tracker_comms::{TrackerStatus, TrackerStatusMap};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PeerSource {
    Tracker,
    Dht,
    Pex,
    Lsd,
    Incoming,
}

/// Distinct addresses each source named. A peer named by several counts in each.
#[derive(Clone, Copy, Debug, Default, Serialize)]
pub struct PeerSourceCounts {
    pub tracker: u32,
    pub dht: u32,
    pub pex: u32,
    pub lsd: u32,
    pub incoming: u32,
    /// Incoming connections that came encrypted (MSE).
    pub incoming_encrypted: u32,
    /// Outgoing connections that went through only encrypted (MSE).
    pub outgoing_encrypted: u32,
}

/// Addresses kept per source, at most; past it a source only counts on.
const MAX_REMEMBERED: usize = 20_000;

#[derive(Default)]
struct Seen {
    sets: [HashSet<SocketAddr>; 5],
    counts: [u32; 5],
}

#[derive(Default)]
pub struct TorrentDiscovery {
    seen: Mutex<Seen>,
    incoming_encrypted: AtomicU32,
    outgoing_encrypted: AtomicU32,
    pub(crate) trackers: TrackerStatusMap,
}

impl TorrentDiscovery {
    pub(crate) fn note(&self, source: PeerSource, addr: SocketAddr) {
        let i = source as usize;
        let mut g = self.seen.lock();
        if g.sets[i].len() >= MAX_REMEMBERED {
            g.counts[i] = g.counts[i].saturating_add(1);
            return;
        }
        if g.sets[i].insert(addr) {
            g.counts[i] = g.counts[i].saturating_add(1);
        }
    }

    pub(crate) fn note_encrypted(&self, incoming: bool) {
        let c = if incoming {
            &self.incoming_encrypted
        } else {
            &self.outgoing_encrypted
        };
        c.fetch_add(1, Ordering::Relaxed);
    }

    pub fn counts(&self) -> PeerSourceCounts {
        let g = self.seen.lock();
        PeerSourceCounts {
            tracker: g.counts[PeerSource::Tracker as usize],
            dht: g.counts[PeerSource::Dht as usize],
            pex: g.counts[PeerSource::Pex as usize],
            lsd: g.counts[PeerSource::Lsd as usize],
            incoming: g.counts[PeerSource::Incoming as usize],
            incoming_encrypted: self.incoming_encrypted.load(Ordering::Relaxed),
            outgoing_encrypted: self.outgoing_encrypted.load(Ordering::Relaxed),
        }
    }

    /// Each tracker's last answer, by URL.
    pub fn trackers(&self) -> Vec<(String, TrackerStatus)> {
        self.trackers
            .lock()
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    }
}
