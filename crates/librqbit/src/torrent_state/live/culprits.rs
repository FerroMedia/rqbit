//! Who sends wrong bytes.
//!
//! The hash is over a whole piece, and a piece a stream waits on is filled by every peer
//! that has it, so a failed check names nobody. Left at that, the same peer spoils the
//! piece again, and the next one. What gives it away is comparing: a piece is fetched
//! again by a different hand of peers, and where two copies of a chunk differ, one of
//! their two senders lied. An honest peer only ever differs from liars; the liar differs
//! from whoever its chunks happened to go to next.
//!
//! Nothing is recorded, and no time spent, until the first check of the torrent fails.

use std::{
    collections::{HashMap, HashSet},
    net::SocketAddr,
    sync::atomic::{AtomicBool, Ordering},
};

use parking_lot::Mutex;

type Digest = [u8; 20];

/// Who delivered each chunk of a piece, and what.
type Copy = HashMap<u32, (SocketAddr, Digest)>;

#[derive(Default)]
struct Inner {
    /// Pieces being fetched.
    current: HashMap<u32, Copy>,
    /// The last copy of a piece that failed.
    failed: HashMap<u32, Copy>,
    /// Whose chunks differed from whose.
    differs: HashMap<SocketAddr, HashSet<SocketAddr>>,
    /// Pieces that failed with one peer having written all of them.
    alone: HashMap<SocketAddr, u32>,
    banned: HashSet<SocketAddr>,
}

#[derive(Default)]
pub(super) struct Culprits {
    looking: AtomicBool,
    inner: Mutex<Inner>,
}

impl Culprits {
    /// Whether [`Self::on_chunk`] is wanted: hashing the chunk for it is not free.
    pub fn looking(&self) -> bool {
        self.looking.load(Ordering::Relaxed)
    }

    pub fn is_banned(&self, peer: SocketAddr) -> bool {
        self.looking() && self.inner.lock().banned.contains(&peer)
    }

    pub fn on_chunk(&self, piece: u32, chunk: u32, peer: SocketAddr, digest: Digest) {
        let mut g = self.inner.lock();
        // Pieces given up half way never get to a check. Losing the record of the others
        // costs one more comparison.
        if g.current.len() > 256 && !g.current.contains_key(&piece) {
            g.current.clear();
        }
        g.current
            .entry(piece)
            .or_default()
            .insert(chunk, (peer, digest));
    }

    /// The piece failed its check, `writers` having written it. Returns who is now known
    /// to be lying: nothing is to be asked of them any more.
    pub fn on_failed(&self, piece: u32, writers: &[SocketAddr]) -> Vec<SocketAddr> {
        self.looking.store(true, Ordering::Relaxed);
        let mut g = self.inner.lock();
        let mut found = Vec::new();
        // Once may be a chunk of a stale write or a bad byte of memory.
        if let [peer] = writers {
            let times = g.alone.entry(*peer).or_default();
            *times += 1;
            if *times >= 2 {
                found.push(*peer);
            }
        }
        let current = g.current.remove(&piece).unwrap_or_default();
        if let Some(before) = g.failed.get(&piece).cloned() {
            for (chunk, (peer, digest)) in &current {
                match before.get(chunk) {
                    Some((other, was)) if was != digest && other != peer => {
                        g.differs.entry(*peer).or_default().insert(*other);
                        g.differs.entry(*other).or_default().insert(*peer);
                    }
                    _ => {}
                }
            }
        }
        g.failed.insert(piece, current);
        while let Some(peer) = g.most_at_odds() {
            found.push(peer);
            g.acquit_victims_of(peer);
        }
        g.ban(found)
    }

    /// The piece is right, so whatever differs from it in the copy that failed was wrong.
    pub fn on_passed(&self, piece: u32) -> Vec<SocketAddr> {
        if !self.looking() {
            return Vec::new();
        }
        let mut g = self.inner.lock();
        let current = g.current.remove(&piece).unwrap_or_default();
        let Some(before) = g.failed.remove(&piece) else {
            return Vec::new();
        };
        let found: Vec<SocketAddr> = before
            .iter()
            .filter(|(chunk, (_, was))| current.get(chunk).is_some_and(|(_, digest)| digest != was))
            .map(|(_, (peer, _))| *peer)
            .collect();
        for peer in &found {
            g.acquit_victims_of(*peer);
        }
        g.ban(found)
    }
}

impl Inner {
    /// The peer that differs from more others than anybody else does, two at least.
    fn most_at_odds(&self) -> Option<SocketAddr> {
        let mut counts: Vec<(usize, SocketAddr)> = self
            .differs
            .iter()
            .map(|(peer, others)| (others.len(), *peer))
            .collect();
        counts.sort_unstable_by(|a, b| b.cmp(a));
        let (most, peer) = *counts.first()?;
        let next = counts.get(1).map_or(0, |c| c.0);
        (most >= 2 && most > next).then_some(peer)
    }

    /// Differing from a liar says nothing against anybody.
    fn acquit_victims_of(&mut self, liar: SocketAddr) {
        self.differs.remove(&liar);
        self.differs.retain(|_, others| {
            others.remove(&liar);
            !others.is_empty()
        });
    }

    fn ban(&mut self, found: Vec<SocketAddr>) -> Vec<SocketAddr> {
        found
            .into_iter()
            .filter(|peer| self.banned.insert(*peer))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn peer(n: u8) -> SocketAddr {
        SocketAddr::from(([10, 0, 0, n], 1))
    }

    /// Peers 1..=4 fill the 8 chunks of a piece, starting the deal at `first`; peer 3 lies
    /// in the `nth` chunk it sends.
    fn fill(c: &Culprits, piece: u32, first: u32, nth: u32) {
        let mut sent = 0;
        for chunk in 0..8 {
            let who = ((first + chunk) % 4 + 1) as u8;
            let mut digest = [chunk as u8; 20];
            if who == 3 {
                if sent == nth {
                    digest[0] = 0xff;
                }
                sent += 1;
            }
            c.on_chunk(piece, chunk, peer(who), digest);
        }
    }

    const ALL: [u8; 4] = [1, 2, 3, 4];

    #[test]
    fn two_spoiled_copies_give_the_liar_away() {
        let c = Culprits::default();
        let all = ALL.map(peer);
        assert!(!c.looking());
        // Not recorded: nobody was looking yet.
        assert!(c.on_failed(0, &all).is_empty());
        assert!(c.looking());
        fill(&c, 0, 0, 0);
        assert!(c.on_failed(0, &all).is_empty(), "one copy says nothing");
        fill(&c, 0, 1, 1);
        assert_eq!(c.on_failed(0, &all), [peer(3)]);
        assert!(c.is_banned(peer(3)));
        for honest in [1, 2, 4] {
            assert!(!c.is_banned(peer(honest)));
        }
    }

    #[test]
    fn a_copy_that_passes_gives_the_liar_away() {
        let c = Culprits::default();
        c.on_failed(5, &ALL.map(peer));
        fill(&c, 5, 0, 0);
        c.on_failed(5, &ALL.map(peer));
        fill(&c, 5, 1, 99);
        assert_eq!(c.on_passed(5), [peer(3)]);
        assert!(c.on_passed(5).is_empty());
    }

    /// With nobody to share the blame a second piece is enough, and one is not.
    #[test]
    fn a_peer_that_spoils_pieces_alone_is_banned_at_the_second() {
        let c = Culprits::default();
        assert!(c.on_failed(1, &[peer(2)]).is_empty());
        assert_eq!(c.on_failed(2, &[peer(2)]), [peer(2)]);
    }
}
