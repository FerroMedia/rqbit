# FerroMedia/rqbit, branch `torrserver`

Base: `monoserver` @ `8aec6df`. This branch carries only the patches TorrCrab needs. Each one is option-gated and
off by default, so behaviour without the option is the base branch's. Rationale and status live in
`FerroMedia/TorrCrab` `docs/findings.md`.

| Patch | Option | Files | TorrCrab finding |
| --- | --- | --- | --- |
| Turn off peer exchange: do not advertise `ut_pex`, do not send PEX, ignore received PEX | `SessionOptions::disable_pex` | `session.rs`, `torrent_state/{mod,live/mod}.rs`, `peer_binary_protocol/src/extended/mod.rs` (omit `ut_pex` when absent) | F25 |
| Encryption required: outgoing dials are MSE from the first try (no plaintext attempt), plaintext incoming is refused | `ConnectionOptions::require_encryption` | `stream_connect.rs`, `session.rs` | F25 |
| HTTP client proxy chosen apart from the peer proxy (peers-only, trackers-only, both) | `ConnectionOptions::http_proxy` (`HttpProxy::{FollowPeerProxy, Direct, Url}`) | `stream_connect.rs`, `session.rs`, `lib.rs` | F9 |

Not patches (already in the base): `disable-upload` cargo feature with `SessionOptions::disable_upload`; local blocklist
file via `blocklist_url = "file:///path"`.

Sync rule: rebase this branch on `monoserver` when TorrCrab bumps its engine rev; keep the patch list above current.
