//! Streams: readers of one file of a torrent, and what they want next.
//!
//! Every open stream has a position and a lookahead, and the pieces from the
//! one to the other are what the torrent fetches first
//! ([`TorrentStreams::iter_next_pieces`], read by the piece picker). A
//! stream is one of two classes, chosen when it opens
//! ([`FileStreamOptions::background`]):
//!
//! - **Read** (the default): somebody is reading it, or about to. The first
//!   pieces of its lookahead are pieces a read blocks on, and the picker
//!   gives them everything it has: split between peers, joined by any peer
//!   faster than the one holding a share, asked for before every chunk sent
//!   elsewhere (`CLAIMS.md`).
//! - **Background**: a stream nobody is reading yet -- opened at a guess at
//!   where a read will start, so that the first pieces there are on their
//!   way before it does. Its pieces are fetched whole, one peer each, never
//!   split, copied or stolen for, and never offered before a read stream's
//!   head. Past the read streams' head they take turns with the read
//!   streams' deeper pieces.
//!
//! A background stream turns into nothing else: the embedder drops it, and
//! the stream the read arrives on is a read stream.

use std::{
    collections::VecDeque,
    io::SeekFrom,
    ops::Range,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    task::{Poll, Waker},
    time::Instant,
};

use anyhow::Context;
use dashmap::DashMap;

use librqbit_core::{
    constants::CHUNK_SIZE,
    lengths::{CurrentPiece, Lengths, ValidPieceIndex},
};
use parking_lot::Mutex;
use tokio::{
    io::{AsyncRead, AsyncSeek},
    sync::OwnedSemaphorePermit,
};
use tracing::{debug, trace};

use crate::{
    ManagedTorrent, file_info::FileInfo, piece_tracker::ReadAndBackground, storage::TorrentStorage,
};

use super::{ManagedTorrentHandle, TorrentMetadata};

type StreamId = usize;

/// Default number of bytes prioritized ahead of a streaming reader.
pub const DEFAULT_STREAM_LOOKAHEAD_BYTES: u64 = 32 * 1024 * 1024;

/// Options controlling how a single file stream prioritizes pieces.
#[derive(Debug, Clone, Copy)]
pub struct FileStreamOptions {
    /// How many bytes to prioritize ahead of the current reader position.
    pub lookahead_bytes: u64,
    /// A stream nobody is reading yet (default `false`): its lookahead is
    /// fetched, but whole and behind every read stream's head; see the
    /// module doc.
    pub background: bool,
    /// Read a chunk as soon as it arrives instead of when its whole piece has
    /// been checked (default `false`). A seek into a 32 MiB piece then waits
    /// for 16 KiB and not for all of it, and the piece is fetched from where
    /// the reader stands. What it costs is that the bytes may turn out wrong:
    /// after the first piece of the torrent that fails its check, its streams
    /// read checked pieces only ([`TorrentStreams::distrust`]).
    pub responsive: bool,
}

impl Default for FileStreamOptions {
    fn default() -> Self {
        Self {
            lookahead_bytes: DEFAULT_STREAM_LOOKAHEAD_BYTES,
            background: false,
            responsive: false,
        }
    }
}

struct StreamState {
    file_id: usize,
    file_len: u64,
    file_abs_offset: u64,
    position: u64,
    lookahead_bytes: u64,
    /// See [`FileStreamOptions::background`].
    background: bool,
    /// See [`FileStreamOptions::responsive`].
    responsive: bool,
    waker: Option<Waker>,
}

impl StreamState {
    fn current_piece(&self, lengths: &Lengths) -> Option<CurrentPiece> {
        lengths.compute_current_piece(self.position, self.file_abs_offset)
    }

    // The pieces from the reader's position up to its lookahead, i.e. what it is about
    // to want next.
    fn queue_range(&self, lengths: &Lengths) -> std::ops::Range<u32> {
        let start = self.file_abs_offset + self.position;
        let end = start
            .saturating_add(self.lookahead_bytes)
            .min(self.file_abs_offset + self.file_len);
        let dpl = lengths.default_piece_length();
        let start_id = (start / dpl as u64).try_into().unwrap();
        let end_id = end.div_ceil(dpl as u64).try_into().unwrap();
        start_id..end_id
    }

    fn queue<'a>(&self, lengths: &'a Lengths) -> impl Iterator<Item = ValidPieceIndex> + use<'a> {
        self.queue_range(lengths)
            .filter_map(|i| lengths.validate_piece_index(i))
    }
}

impl StreamState {
    /// Whether it reads chunks of unchecked pieces, as long as the torrent is trusted.
    fn in_chunks(&self) -> bool {
        self.responsive && !self.background
    }

    /// From its position to the end of its lookahead, in bytes of the torrent; at least
    /// `least` of them.
    fn wanted_bytes(&self, least: u64) -> Range<u64> {
        let end = self
            .position
            .saturating_add(self.lookahead_bytes.max(least))
            .min(self.file_len);
        self.file_abs_offset + self.position..self.file_abs_offset + end
    }

    /// The same, out to the bounds of the pieces it reaches into.
    fn wanted_pieces(&self, lengths: &Lengths) -> Range<u64> {
        let bytes = self.wanted_bytes(1);
        let piece = lengths.default_piece_length() as u64;
        bytes.start / piece * piece..bytes.end.div_ceil(piece) * piece
    }
}

/// The most one read takes. What a read copies is not under any lock, so the storage
/// behind it must not be let go meanwhile, and this is how far past the position that is.
const MAX_READ: u64 = 1024 * 1024;

/// See [`TorrentStreams::held_ranges`].
#[derive(Default)]
pub(crate) struct HeldRanges {
    /// Not to be touched at all.
    pub bytes: Vec<Range<u64>>,
    /// Of streams that read checked pieces only: no part of these may go either, for one
    /// missing chunk takes the whole piece from them.
    pub pieces: Vec<Range<u64>>,
}

/// A responsive stream parked on a chunk that has not arrived.
struct ChunkWaiter {
    stream_id: StreamId,
    piece: ValidPieceIndex,
    chunk: u32,
    waker: Waker,
}

pub(crate) struct TorrentStreams {
    next_stream_id: AtomicUsize,
    streams: DashMap<StreamId, StreamState>,
    /// Apart from `streams`: it is looked at for every chunk that arrives.
    chunk_waiters: Mutex<Vec<ChunkWaiter>>,
    chunk_waiters_count: AtomicUsize,
    distrusted: AtomicBool,
}

impl Default for TorrentStreams {
    fn default() -> Self {
        Self {
            next_stream_id: AtomicUsize::new(0),
            // A torrent has a handful of streams, and every ask of every peer
            // walks them: each shard is a lock to take, and the default is four
            // per core.
            streams: DashMap::with_shard_amount(2),
            chunk_waiters: Default::default(),
            chunk_waiters_count: AtomicUsize::new(0),
            distrusted: AtomicBool::new(false),
        }
    }
}

impl TorrentStreams {
    fn next_id(&self) -> usize {
        self.next_stream_id.fetch_add(1, Ordering::Relaxed)
    }

    /// Whether no stream is open, which is a lookahead with nothing in it.
    pub(crate) fn is_empty(&self) -> bool {
        self.streams.is_empty()
    }

    fn register_waker(&self, stream_id: StreamId, waker: Waker) {
        if let Some(mut s) = self.streams.get_mut(&stream_id) {
            let vm = s.value_mut();
            vm.waker = Some(waker);
        }
    }

    /// A piece of this torrent failed its check: somebody in the swarm sends
    /// wrong bytes, and from now on no stream reads them unchecked.
    pub(crate) fn distrust(&self) {
        self.distrusted.store(true, Ordering::Relaxed);
    }

    /// Whether streams may still read chunks of unchecked pieces; see [`Self::distrust`].
    pub(crate) fn trusted(&self) -> bool {
        !self.distrusted.load(Ordering::Relaxed)
    }

    fn register_chunk_waiter(&self, waiter: ChunkWaiter) {
        let mut g = self.chunk_waiters.lock();
        g.retain(|w| w.stream_id != waiter.stream_id);
        g.push(waiter);
        self.chunk_waiters_count.store(g.len(), Ordering::Release);
    }

    /// Wake the responsive streams parked on this chunk. Called after it is
    /// marked as arrived under the state lock, which is the lock a stream
    /// registers under, so neither can miss the other.
    pub(crate) fn wake_streams_on_chunk(&self, piece: ValidPieceIndex, chunk: u32) {
        if self.chunk_waiters_count.load(Ordering::Acquire) == 0 {
            return;
        }
        let mut g = self.chunk_waiters.lock();
        g.retain(|w| {
            let hit = w.piece == piece && w.chunk == chunk;
            if hit {
                w.waker.wake_by_ref();
            }
            !hit
        });
        self.chunk_waiters_count.store(g.len(), Ordering::Release);
    }

    /// What the streams want fetched, for [`crate::piece_tracker::AskHints::ranges`].
    pub(crate) fn ask_ranges(&self, lengths: &Lengths) -> Option<Vec<Range<u64>>> {
        if !self.trusted() {
            return None;
        }
        let mut in_chunks = false;
        let ranges = self
            .streams
            .iter()
            .map(|s| {
                if s.in_chunks() {
                    in_chunks = true;
                    s.wanted_bytes(0)
                } else {
                    s.wanted_pieces(lengths)
                }
            })
            .collect();
        in_chunks.then_some(ranges)
    }

    /// What must not be taken from under the streams: every lookahead, and what a read
    /// in progress may be copying whatever the lookahead.
    pub(crate) fn held_ranges(&self, lengths: &Lengths) -> HeldRanges {
        let trusted = self.trusted();
        let mut held = HeldRanges::default();
        for s in &self.streams {
            held.bytes.push(s.wanted_bytes(MAX_READ));
            if !(trusted && s.in_chunks()) {
                held.pieces.push(s.wanted_pieces(lengths));
            }
        }
        held
    }

    /// What the open streams want next, by class: the 1st, 2nd etc piece of
    /// each read stream in turn, and the same of each background stream.
    /// How the picker walks the two is
    /// [`crate::piece_tracker::PriorityPieces`]'s.
    pub(crate) fn iter_next_pieces<'a>(
        &'a self,
        lengths: &'a Lengths,
    ) -> ReadAndBackground<
        impl Iterator<Item = ValidPieceIndex> + 'a,
        impl Iterator<Item = ValidPieceIndex> + 'a,
    > {
        struct Interleave<I> {
            all: VecDeque<I>,
        }

        impl<I: Iterator<Item = ValidPieceIndex>> Iterator for Interleave<I> {
            type Item = ValidPieceIndex;

            fn next(&mut self) -> Option<Self::Item> {
                while let Some(mut it) = self.all.pop_front() {
                    if let Some(piece) = it.next() {
                        self.all.push_back(it);
                        return Some(piece);
                    }
                }
                None
            }
        }

        let mut all: Vec<_> = self
            .streams
            .iter()
            .map(|s| (s.background, s.queue(lengths)))
            .collect();

        // Shuffle to decrease determinism and make queueing fairer.
        use rand::seq::SliceRandom;
        all.shuffle(&mut rand::rng());

        let (background, read): (VecDeque<_>, VecDeque<_>) =
            all.into_iter().partition(|(background, _)| *background);
        ReadAndBackground {
            read: Interleave {
                all: read.into_iter().map(|(_, queue)| queue).collect(),
            },
            background: Interleave {
                all: background.into_iter().map(|(_, queue)| queue).collect(),
            },
        }
    }

    pub(crate) fn wake_streams_on_piece_completed(
        &self,
        piece_id: ValidPieceIndex,
        lengths: &Lengths,
    ) {
        for mut w in self.streams.iter_mut() {
            if w.value().current_piece(lengths).map(|p| p.id) == Some(piece_id)
                && let Some(waker) = w.value_mut().waker.take()
            {
                debug!(
                    stream_id = *w.key(),
                    piece_id = piece_id.get(),
                    "waking stream"
                );
                waker.wake();
            }
        }
    }

    fn drop_stream(&self, stream_id: StreamId) -> Option<StreamState> {
        debug!(stream_id, "dropping stream");
        {
            let mut g = self.chunk_waiters.lock();
            g.retain(|w| w.stream_id != stream_id);
            self.chunk_waiters_count.store(g.len(), Ordering::Release);
        }
        self.streams.remove(&stream_id).map(|s| s.1)
    }

    pub(crate) fn streamed_file_ids(&self) -> impl Iterator<Item = usize> + '_ {
        self.streams.iter().map(|s| s.value().file_id)
    }

    // The pieces every live reader is about to want, one range per stream. Dropping one of
    // those would just make it be re-requested at once, and stall the reader in the
    // meantime. Collected once rather than asked per piece: iterating a DashMap takes a
    // lock and an Arc per shard, empty shards included, and a caller that checks a whole
    // torrent's worth of pieces under the state write lock must not pay that per piece.
    pub(crate) fn wanted_ranges(&self, lengths: &Lengths) -> Vec<std::ops::Range<u32>> {
        self.streams
            .iter()
            .map(|s| s.value().queue_range(lengths))
            .collect()
    }
}

pub struct FileStream {
    torrent: ManagedTorrentHandle,
    metadata: Arc<TorrentMetadata>,
    streams: Arc<TorrentStreams>,
    stream_id: usize,
    file_id: usize,
    position: u64,
    responsive: bool,
    /// `TorrentStorage::is_in_memory`: a read is a copy and needs no thread of its own.
    in_memory: bool,

    // file params
    file_len: u64,
    file_torrent_abs_offset: u64,

    _blocking_permit: OwnedSemaphorePermit,
}

macro_rules! map_io_err {
    ($e:expr) => {
        $e.map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e))
    };
}

macro_rules! poll_try_io {
    ($e:expr) => {{
        let e = map_io_err!($e);
        match e {
            Ok(r) => r,
            Err(e) => {
                debug!("stream error {e:#}");
                return Poll::Ready(Err(e));
            }
        }
    }};
}

impl AsyncRead for FileStream {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        tbuf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        self.poll_read_once(cx, tbuf, true)
    }
}

impl FileStream {
    /// `retry`: a failed read is checked once more against the have-set before it is an
    /// error. A storage that reclaims pieces (`piece_reclaim`) can release a piece between
    /// the have-check above and the read below; the bytes are then gone but the piece is
    /// simply not there any more, and a stream waits for a piece that is not there. Only a
    /// read that fails while the piece is still present is an I/O error.
    fn poll_read_once(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        tbuf: &mut tokio::io::ReadBuf<'_>,
        retry: bool,
    ) -> Poll<std::io::Result<()>> {
        // if the file is over, return 0
        if self.position == self.file_len {
            debug!(
                stream_id = self.stream_id,
                file_id = self.file_id,
                "stream completed, EOF"
            );
            return Poll::Ready(Ok(()));
        }

        let current = poll_try_io!(
            self.metadata
                .lengths()
                .compute_current_piece(self.position, self.file_torrent_abs_offset)
                .context("invalid position")
        );

        // if the piece is not there, register to wake when it is
        // check if we have the piece for real
        // `ready`: how much from the position may be read. All of a piece that has been
        // checked; of one that has not, what a responsive stream finds arrived.
        let ready = poll_try_io!(self.torrent.with_chunk_tracker(|ct| {
            if ct.get_have_pieces().as_slice()[current.id.get() as usize] {
                return u32::MAX;
            }
            let responsive = self.responsive && self.streams.trusted();
            if responsive {
                let limit = u32::try_from(tbuf.remaining()).unwrap_or(u32::MAX);
                let arrived = ct.arrived_run(current.id, current.piece_offset, limit);
                if arrived > 0 {
                    return arrived;
                }
            }
            self.streams
                .register_waker(self.stream_id, cx.waker().clone());
            if responsive {
                self.streams.register_chunk_waiter(ChunkWaiter {
                    stream_id: self.stream_id,
                    piece: current.id,
                    chunk: current.piece_offset / CHUNK_SIZE,
                    waker: cx.waker().clone(),
                });
            }
            0
        }));
        if ready == 0 {
            debug!(stream_id = self.stream_id, file_id = self.file_id, piece_id = %current.id, "poll pending, not have");
            // Nothing else asks for the peers a parked read may need. A finished torrent
            // sends away the peers that have all of it
            // (TorrentStateLive::on_piece_completed), and a stream already open then is
            // the one thing that can want a piece again, by seeking into a dropped range.
            // And a peer still connected that found nothing to ask for waits for the
            // lookahead to change (`new_pieces_notify`) or for one of its own events,
            // behind a thirty-second backstop, while a dropped piece comes in through the
            // stream's priority window and is never queued, which announces nothing. So a
            // read that has to wait brings the first back and wakes the second. Only a
            // read about to park gets this far, and for a finished file it does nothing;
            // otherwise each idle requester wakes, looks once, and sleeps again.
            self.torrent
                .maybe_reconnect_needed_peers_for_file(self.file_id);
            return Poll::Pending;
        }

        // actually stream the piece
        let buf = tbuf.initialize_unfilled();
        let file_remaining = self.file_len - self.position;
        let bytes_to_read: usize = poll_try_io!(
            (buf.len() as u64)
                .min(MAX_READ)
                .min(current.piece_remaining as u64)
                .min(file_remaining)
                .min(ready as u64)
                .try_into()
        );

        let buf = &mut buf[..bytes_to_read];

        let start = Instant::now();
        let mut read = || {
            self.torrent.with_storage_and_file(
                self.file_id,
                |files, _fi| {
                    files.pread_exact(self.file_id, self.position, buf)?;
                    Ok::<_, anyhow::Error>(())
                },
                &self.metadata,
            )
        };
        let read_result = poll_try_io!(if self.in_memory {
            read()
        } else {
            self.torrent.shared.spawner.block_in_place(read)
        });
        if let Err(e) = read_result {
            if retry {
                debug!(
                    stream_id = self.stream_id,
                    piece_id = %current.id,
                    "read failed, checking whether the piece was released: {e:#}"
                );
                return self.poll_read_once(cx, tbuf, false);
            }
            debug!("stream error {e:#}");
            return Poll::Ready(Err(std::io::Error::other(e)));
        }

        trace!(
            buflen = buf.len(),
            stream_id = self.stream_id,
            file_id = self.file_id,
            read_time = ?start.elapsed(),
            "will write bytes"
        );

        self.as_mut().advance(bytes_to_read as u64);
        tbuf.advance(bytes_to_read);

        Poll::Ready(Ok(()))
    }
}

impl AsyncSeek for FileStream {
    fn start_seek(
        mut self: std::pin::Pin<&mut Self>,
        position: std::io::SeekFrom,
    ) -> std::io::Result<()> {
        let end_i64 = map_io_err!(TryInto::<i64>::try_into(self.file_len))?;
        let new_pos: i64 = match position {
            SeekFrom::Start(s) => map_io_err!(s.try_into())?,
            SeekFrom::End(e) => map_io_err!(TryInto::<i64>::try_into(self.file_len))? + e,
            SeekFrom::Current(o) => map_io_err!(TryInto::<i64>::try_into(self.position))? + o,
        };

        if new_pos < 0 || new_pos > end_i64 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                anyhow::anyhow!("invalid seek"),
            ));
        }

        self.as_mut().set_position(map_io_err!(new_pos.try_into())?);
        debug!(stream_id = self.stream_id, position = self.position, "seek");
        Ok(())
    }

    fn poll_complete(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> Poll<std::io::Result<u64>> {
        Poll::Ready(Ok(self.position))
    }
}

impl Drop for FileStream {
    fn drop(&mut self) {
        self.streams.drop_stream(self.stream_id);
    }
}

impl ManagedTorrent {
    pub(crate) fn with_storage_and_file<F, R>(
        &self,
        file_id: usize,
        f: F,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<R>
    where
        F: FnOnce(&dyn TorrentStorage, &FileInfo) -> R,
    {
        self.with_state(|s| {
            let files = match s {
                crate::ManagedTorrentState::Paused(p) => &*p.files,
                crate::ManagedTorrentState::Live(l) => &*l.files,
                s => anyhow::bail!("with_storage_and_file: invalid state: {}", s.name()),
            };
            let fi = metadata.file_infos.get(file_id).context("invalid file")?;
            Ok(f(files, fi))
        })
    }

    fn maybe_reconnect_needed_peers_for_file(&self, file_id: usize) -> bool {
        // If we have the full file, don't bother.
        if self.is_file_finished(file_id) {
            return false;
        }
        self.with_state(|state| {
            if let crate::ManagedTorrentState::Live(l) = &state {
                l.reconnect_all_not_needed_peers();
                // And the peers still connected, which nothing else wakes for a dropped
                // piece: see the parked read in `poll_read`.
                l.wake_idle_requesters();
            }
        });
        true
    }

    fn is_file_finished(&self, file_id: usize) -> bool {
        let metadata = self.metadata.load();
        let metadata = match metadata.as_ref() {
            Some(r) => r,
            None => return false,
        };
        // TODO: would be nice to remove locking
        self.with_chunk_tracker(|ct| ct.is_file_finished(&metadata.file_infos[file_id]))
            .unwrap_or(false)
    }

    pub async fn stream(self: Arc<Self>, file_id: usize) -> anyhow::Result<FileStream> {
        // Streams need live or paused state, so wait out the initial check
        // of existing data instead of failing while it runs.
        self.wait_until_initialized().await?;
        self.stream_with_options(file_id, FileStreamOptions::default())
            .await
    }

    /// [`Self::stream`] with options, and without its wait for the initial
    /// check: a torrent that is still initializing is an error here, at once.
    /// An embedder that keeps torrents paused until it starts them itself
    /// waits for the check its own way, and a wait here would hang on a
    /// torrent nobody has started.
    pub async fn stream_with_options(
        self: Arc<Self>,
        file_id: usize,
        options: FileStreamOptions,
    ) -> anyhow::Result<FileStream> {
        anyhow::ensure!(
            options.lookahead_bytes > 0,
            "stream lookahead must be positive"
        );
        let metadata = self
            .metadata
            .load_full()
            .context("torrent metadata is not resolved")?;
        let (fd_len, fd_offset, in_memory) = self.with_storage_and_file(
            file_id,
            |fd, fi| (fi.len, fi.offset_in_torrent, fd.is_in_memory()),
            &metadata,
        )?;
        // The set on the shared part, which outlives every state; see
        // `ManagedTorrentShared::streams`. The state was checked just above:
        // a stream opens on a paused or live torrent only.
        let streams = self.shared().streams.clone();
        let blocking_permit = self.shared().spawner.semaphore().acquire_owned().await?;
        let s = FileStream {
            stream_id: streams.next_id(),
            streams: streams.clone(),
            file_id,
            position: 0,
            responsive: options.responsive,
            in_memory,

            file_len: fd_len,
            file_torrent_abs_offset: fd_offset,
            _blocking_permit: blocking_permit,
            torrent: self,
            metadata,
        };
        s.torrent.maybe_reconnect_needed_peers_for_file(file_id);
        streams.streams.insert(
            s.stream_id,
            StreamState {
                file_id,
                position: 0,
                lookahead_bytes: options.lookahead_bytes,
                background: options.background,
                responsive: options.responsive,
                waker: None,
                file_len: fd_len,
                file_abs_offset: fd_offset,
            },
        );

        debug!(
            stream_id = s.stream_id,
            file_id,
            background = options.background,
            "started stream"
        );

        Ok(s)
    }
}

impl FileStream {
    pub fn position(&self) -> u64 {
        self.position
    }

    /// Change what this stream prioritizes ahead of its position, and whether it
    /// is a background stream (see [`FileStreamOptions`]), without reopening it:
    /// an embedder with several readers of one torrent moves the main lookahead
    /// from one to another as they come and go. Zero is taken as one byte, the
    /// piece under the position.
    pub fn set_lookahead(&self, lookahead_bytes: u64, background: bool) {
        if let Some(mut s) = self.streams.streams.get_mut(&self.stream_id) {
            let v = s.value_mut();
            v.lookahead_bytes = lookahead_bytes.max(1);
            v.background = background;
        }
        // Peers that had nothing left to ask for wait to be told that there is.
        self.torrent.with_state(|state| {
            if let crate::ManagedTorrentState::Live(l) = &state {
                l.wake_idle_requesters();
            }
        });
    }

    fn advance(&mut self, diff: u64) {
        self.set_position(self.position + diff)
    }

    fn set_position(&mut self, new_pos: u64) {
        self.position = new_pos;
        self.streams
            .streams
            .get_mut(&self.stream_id)
            .unwrap()
            .value_mut()
            .position = new_pos;
    }

    pub fn len(&self) -> u64 {
        self.file_len
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn queued_piece_ids(lookahead_bytes: u64, lengths: &Lengths) -> Vec<u32> {
        let state = StreamState {
            file_id: 0,
            file_len: lengths.total_length(),
            file_abs_offset: 0,
            position: 0,
            lookahead_bytes,
            background: false,
            responsive: false,
            waker: None,
        };
        state.queue(lengths).map(|p| p.get()).collect()
    }

    #[test]
    fn wanted_ranges_is_one_range_per_stream() {
        // 10 pieces of 1024 bytes each.
        let lengths = Lengths::new(10 * 1024, 1024).unwrap();
        let streams = TorrentStreams::default();
        assert!(streams.wanted_ranges(&lengths).is_empty());

        let state = |position: u64, lookahead_bytes: u64| StreamState {
            file_id: 0,
            file_len: lengths.total_length(),
            file_abs_offset: 0,
            position,
            lookahead_bytes,
            background: false,
            responsive: false,
            waker: None,
        };
        // A reader at the start with two pieces of lookahead, and one in the middle of
        // piece 6 whose lookahead reaches into piece 8.
        streams
            .streams
            .insert(streams.next_id(), state(0, 2 * 1024));
        streams
            .streams
            .insert(streams.next_id(), state(6 * 1024 + 512, 2 * 1024));

        let mut ranges = streams.wanted_ranges(&lengths);
        ranges.sort_by_key(|r| r.start);
        assert_eq!(ranges, vec![0..2, 6..9]);

        // The same answer per piece.
        let wanted = |id: u32| ranges.iter().any(|r| r.contains(&id));
        assert_eq!(
            (0..10).filter(|id| wanted(*id)).collect::<Vec<_>>(),
            vec![0, 1, 6, 7, 8]
        );
    }

    /// The request loop skips the head ask on `is_empty` (a plain download
    /// has no lookahead to ask about), so it must be true exactly while no
    /// stream is registered -- and the lookahead empty with it.
    #[test]
    fn is_empty_tracks_the_open_streams() {
        let lengths = Lengths::new(10 * 1024, 1024).unwrap();
        let streams = TorrentStreams::default();
        assert!(streams.is_empty());
        assert_eq!(streams.iter_next_pieces(&lengths).read.count(), 0);

        let id = streams.next_id();
        streams.streams.insert(
            id,
            StreamState {
                file_id: 0,
                file_len: lengths.total_length(),
                file_abs_offset: 0,
                position: 0,
                lookahead_bytes: 2 * 1024,
                background: false,
                responsive: false,
                waker: None,
            },
        );
        assert!(!streams.is_empty());
        assert_eq!(streams.iter_next_pieces(&lengths).read.count(), 2);

        streams.drop_stream(id);
        assert!(streams.is_empty());
        assert_eq!(streams.iter_next_pieces(&lengths).read.count(), 0);
    }

    #[test]
    fn stream_queue_uses_the_configured_lookahead() {
        // 10 pieces of 1024 bytes each.
        let lengths = Lengths::new(10 * 1024, 1024).unwrap();

        // One piece worth of lookahead only queues the current piece.
        assert_eq!(queued_piece_ids(1024, &lengths), vec![0]);

        // Four pieces worth of lookahead queues four pieces.
        assert_eq!(queued_piece_ids(4 * 1024, &lengths), vec![0, 1, 2, 3]);

        // A lookahead past the end of the file is clamped to the file length.
        assert_eq!(
            queued_piece_ids(u64::MAX, &lengths),
            (0..10).collect::<Vec<_>>()
        );
    }

    /// **A background stream's pieces come out as background, and a read
    /// stream's as read**, each class interleaved among its own streams.
    /// What the classes share is everything a stream wants for the pieces
    /// it covers: both keep their pieces from being dropped
    /// (`wanted_ranges`), keep the file's peers (`streamed_file_ids`), and
    /// are woken when the piece they are on completes.
    #[test]
    fn iter_next_pieces_keeps_the_classes_apart() {
        let lengths = Lengths::new(10 * 1024, 1024).unwrap();
        let streams = TorrentStreams::default();
        let state = |position: u64, background: bool| StreamState {
            file_id: 0,
            file_len: lengths.total_length(),
            file_abs_offset: 0,
            position,
            lookahead_bytes: 2 * 1024,
            background,
            responsive: false,
            waker: None,
        };
        streams.streams.insert(streams.next_id(), state(0, false));
        streams
            .streams
            .insert(streams.next_id(), state(5 * 1024, true));

        let ids =
            |it: &mut dyn Iterator<Item = ValidPieceIndex>| it.map(|p| p.get()).collect::<Vec<_>>();
        let mut next = streams.iter_next_pieces(&lengths);
        assert_eq!(ids(&mut next.read), vec![0, 1]);
        assert_eq!(ids(&mut next.background), vec![5, 6]);

        let mut ranges = streams.wanted_ranges(&lengths);
        ranges.sort_by_key(|r| r.start);
        assert_eq!(ranges, vec![0..2, 5..7]);
        assert_eq!(streams.streamed_file_ids().count(), 2);
    }

    /// What a responsive stream wants is counted in bytes, what another wants in whole
    /// pieces, and after a piece that failed its check so does every stream.
    #[test]
    fn responsive_streams_want_bytes_until_the_torrent_is_distrusted() {
        let lengths = Lengths::new(10 * 1024, 1024).unwrap();
        let streams = TorrentStreams::default();
        let state = |position: u64, responsive: bool| StreamState {
            file_id: 0,
            file_len: lengths.total_length(),
            file_abs_offset: 0,
            position,
            lookahead_bytes: 1024,
            background: false,
            responsive,
            waker: None,
        };
        streams
            .streams
            .insert(streams.next_id(), state(5000, false));
        assert_eq!(streams.ask_ranges(&lengths), None);
        streams.streams.insert(streams.next_id(), state(100, true));
        let mut ranges = streams.ask_ranges(&lengths).unwrap();
        ranges.sort_by_key(|r| r.start);
        assert_eq!(ranges, [100..1124, 4096..6144]);
        assert_eq!(streams.held_ranges(&lengths).pieces, [4096..6144]);

        streams.distrust();
        assert_eq!(streams.ask_ranges(&lengths), None);
        assert_eq!(streams.held_ranges(&lengths).pieces.len(), 2);
    }
}
