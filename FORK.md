# FerroMedia/rqbit: the engine of TorrCrab

A fork of [`zond/rqbit`](https://github.com/zond/rqbit) (which is a fork of [`ikatson/rqbit`](https://github.com/ikatson/rqbit)),
kept for [TorrCrab](https://github.com/FerroMedia/TorrCrab), a BitTorrent streaming server in Rust. TorrCrab implements the
TorrServer HTTP API; this repository is only the BitTorrent engine under it and knows nothing about that API.
Licence: Apache-2.0, as upstream. Rationale for every patch and its status: TorrCrab `docs/findings.md`;
the decision to fork from `zond/rqbit`: TorrCrab `docs/adr/0022-fork-rerooted-on-zond.md`.

## Branches

| Branch | What it is |
| --- | --- |
| `main` | Mirror of `zond/main`. Fast-forward only; nothing of ours is committed here. |
| `develop` | The default and product branch: `zond/main` plus the patches below. TorrCrab pins a commit of this branch by `rev`, never the branch. |

Changes to the fork go in as pull requests into `develop`; TorrCrab then bumps its pinned `rev`.

## Patches on top of `zond/main`

Every patch is option-gated and off by default, so behaviour without the option is that of `zond/main`.

### Streaming engine (from [`cash94/rqbit`](https://github.com/cash94/rqbit), branch `monoserver`)

| Patch | Option | Commit |
| --- | --- | --- |
| Fetch only what open streams ask for, never the ordinary queue (for a RAM cache with `piece_reclaim`) | `AddTorrentOptions::stream_only` | `3562af17` |
| Move the main lookahead of a stream without reopening it; `FileStream` is exported | `FileStream::set_lookahead` | `4cfae661` |
| MSE encryption (incoming and outgoing), where each peer address came from, last tracker answer, seeder flag per peer, quiet idle peers kept | `Session::torrent_discovery`, `PeerStats` | `5acc193d` |
| Cap connected peers apart from the dial limit | `ManagedTorrent::set_live_limit` | `8aec6df9` |

### TorrCrab patches

| Patch | Option | Files | TorrCrab finding |
| --- | --- | --- | --- |
| Turn off peer exchange: do not advertise `ut_pex`, do not send PEX, ignore received PEX | `SessionOptions::disable_pex` | `session.rs`, `torrent_state/{mod,live/mod}.rs`, `peer_binary_protocol/src/extended/mod.rs` (omit `ut_pex` when absent) | F25 |
| Encryption required: outgoing dials are MSE from the first try (no plaintext attempt), plaintext incoming is refused | `ConnectionOptions::require_encryption` | `stream_connect.rs`, `session.rs` | F25 |
| HTTP client proxy chosen apart from the peer proxy (peers-only, trackers-only, both) | `ConnectionOptions::http_proxy` (`HttpProxy::{FollowPeerProxy, Direct, Url}`) | `stream_connect.rs`, `session.rs`, `lib.rs` | F9 |
| Per-torrent wire byte counters (everything read from and written to peer sockets, handshakes and requests included) | `StatsSnapshot::{wire_read_bytes, wire_written_bytes}` (`PeerConnectionHandler::on_wire_read/on_wire_written`, `ReadBuf::consumed_counter`) | `peer_connection.rs`, `read_buf.rs`, `torrent_state/live/` | F10 |
| Real chunk counters: chunks received, chunks wasted (duplicate, late after cancel, piece already complete or stolen), pieces that failed the hash | `StatsSnapshot::{chunks_read, chunks_wasted, pieces_dirtied_bad}` (`AtomicStats::on_chunk_wasted`) | `torrent_state/live/{mod.rs,stats/}` | F10 |
| Retracker "replace" modes: ignore the trackers of the magnet / `.torrent`, announce only to `AddTorrentOptions::trackers` | `AddTorrentOptions::replace_trackers` | `session.rs` | F8 |
| Responsive reads: a stream may serve the run of chunks that arrived, before the piece is complete and verified; a chunk arrival wakes the parked reader | `FileStreamOptions::responsive` (`ChunkTracker::arrived_bytes_from`, `TorrentStreams::wake_streams_on_chunk`) | `chunk_tracker.rs`, `torrent_state/{streaming.rs,live/mod.rs}` | F5 |
| Port of `cash94/rqbit` `ac18ab2f` (replaces our responsive reads): chunk reads before the piece check with `distrust` after the first failed hash, `forget_chunks`, `release_unwanted`, paced per-peer requests, `set_split_pieces`, `culprits`, `TorrentStorage::is_in_memory` | `FileStreamOptions::responsive`, `PeerConnectionOptions::paced_requests` | `piece_tracker.rs`, `chunk_tracker.rs`, `torrent_state/{mod,streaming,live}`, `storage/mod.rs`, `CLAIMS.md` | F-T230 |
| Fixes, no option: a base32 info hash that decodes to fewer bytes than the id (padded `=` string) is an error, not a panic in `copy_from_slice` | `Id::from_str` | `librqbit_core/src/hash_id.rs` | found in the Go engine comparison (`docs/engine-compare/our-analysis.md`) |
| Fixes, no option: a stream read that fails is checked once against the have-set; a piece dropped between the have-check and the read (`piece_reclaim` and a concurrent seek) is waited for, not returned as an I/O error | `FileStream::poll_read` | `torrent_state/streaming.rs`, test `e2e_piece_reclaim_a_piece_lost_under_a_read_is_waited_for` | same |

Not patches (already in the base): `disable-upload` cargo feature with `SessionOptions::disable_upload`; local blocklist
file via `blocklist_url = "file:///path"`.

## Keeping up with upstream

1. `git fetch` `zond/rqbit` (and `ikatson/rqbit` when comparing); fast-forward `main` to `zond/main`.
2. Merge `main` into `develop` on a branch (`sync/<date>`), resolve conflicts keeping the semantics of the patches above, run
   `cargo fmt --all -- --check`, `cargo clippy --all-targets` and `cargo test --workspace`.
3. Keep this list current in the same pull request as a patch.
