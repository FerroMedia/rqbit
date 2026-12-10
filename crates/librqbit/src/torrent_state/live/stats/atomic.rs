use std::sync::atomic::AtomicU64;

#[derive(Default, Debug)]
pub struct AtomicStats {
    pub have_bytes: AtomicU64,
    pub downloaded_and_checked_bytes: AtomicU64,
    pub downloaded_and_checked_pieces: AtomicU64,
    pub uploaded_bytes: AtomicU64,
    pub fetched_bytes: AtomicU64,
    /// Every byte read from / written to peer sockets (handshakes, requests, ...).
    pub wire_read_bytes: AtomicU64,
    pub wire_written_bytes: AtomicU64,
    pub total_piece_download_ms: AtomicU64,
    /// Chunks received from peers, and of those the ones that gained nothing: a
    /// duplicate, a late answer to a cancelled request, a chunk for a piece we have.
    pub chunks_read: AtomicU64,
    pub chunks_wasted: AtomicU64,
    /// Pieces that failed the hash check.
    pub pieces_dirtied_bad: AtomicU64,
}

impl AtomicStats {
    pub fn on_chunk_wasted(&self) {
        self.chunks_wasted
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::AtomicStats;
    use std::sync::atomic::Ordering::Relaxed;

    #[test]
    fn wasted_chunks_are_counted_apart_from_chunks_read() {
        let s = AtomicStats::default();
        s.chunks_read.fetch_add(3, Relaxed);
        s.on_chunk_wasted();
        assert_eq!(
            (s.chunks_read.load(Relaxed), s.chunks_wasted.load(Relaxed)),
            (3, 1)
        );
    }
}
