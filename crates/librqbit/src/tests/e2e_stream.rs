use std::{net::Ipv4Addr, time::Duration};

use anyhow::Context;
use tempfile::TempDir;
use tokio::{io::AsyncReadExt, time::timeout};
use tracing::info;

use crate::{
    AddTorrent, CreateTorrentOptions, Session, create_torrent,
    spawn_utils::BlockingSpawner,
    tests::test_util::{TestPeerMetadata, setup_test_logging},
};

use super::test_util::create_default_random_dir_with_torrents;

async fn e2e_stream() -> anyhow::Result<()> {
    setup_test_logging();
    let files = create_default_random_dir_with_torrents(1, 8192, Some("test_e2e_stream"));
    let torrent = create_torrent(
        files.path(),
        CreateTorrentOptions {
            name: None,
            piece_length: Some(1024),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await?;

    let orig_content = std::fs::read(files.path().join("0.data")).unwrap();
    let server_session = Session::new_with_opts(
        files.path().into(),
        crate::SessionOptions {
            dht: None,
            peer_id: Some(TestPeerMetadata::good().as_peer_id()),
            persistence: None,
            listen: Some(crate::listen::ListenerOptions {
                listen_addr: (Ipv4Addr::LOCALHOST, 16001).into(),
                ..Default::default()
            }),
            ..Default::default()
        },
    )
    .await
    .context("error creating server session")?;

    info!("created server session");

    timeout(
        Duration::from_secs(5),
        server_session
            .add_torrent(
                AddTorrent::from_bytes(torrent.as_bytes()?),
                Some(crate::AddTorrentOptions {
                    paused: false,
                    output_folder: Some(files.path().to_str().unwrap().to_owned()),
                    overwrite: true,
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .unwrap()
            .wait_until_completed(),
    )
    .await?
    .context("error adding torrent")?;

    info!("server torrent was completed");

    let peer = server_session
        .listen_addr()
        .context("expected listen_addr to be set")?;

    let client_dir = TempDir::with_prefix("test_e2e_stream_client")?;

    let client_session = Session::new_with_opts(
        client_dir.path().into(),
        crate::SessionOptions {
            dht: None,
            persistence: None,
            peer_id: Some(TestPeerMetadata::good().as_peer_id()),
            ..Default::default()
        },
    )
    .await?;

    info!("created client session");

    let client_handle = client_session
        .add_torrent(
            AddTorrent::from_bytes(torrent.as_bytes()?),
            Some(crate::AddTorrentOptions {
                paused: false,
                initial_peers: Some(vec![peer]),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .unwrap();

    client_handle.wait_until_initialized().await?;

    info!("client torrent initialized, starting stream");

    let mut stream = client_handle.stream(0).await?;
    let mut buf = Vec::<u8>::with_capacity(8192);
    stream.read_to_end(&mut buf).await?;

    if buf != orig_content {
        panic!("contents differ")
    }

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_e2e_stream() -> anyhow::Result<()> {
    timeout(Duration::from_secs(10), e2e_stream()).await?
}

/// A stream open across an error and the restart after it is still one the
/// torrent knows about; see `ManagedTorrentShared::streams`.
#[tokio::test(flavor = "multi_thread")]
async fn a_stream_open_across_an_error_and_restart_is_still_seen() -> anyhow::Result<()> {
    setup_test_logging();
    let files = create_default_random_dir_with_torrents(1, 8192, Some("stream_across_error"));
    let torrent = create_torrent(
        files.path(),
        CreateTorrentOptions {
            piece_length: Some(1024),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await?;
    // Somewhere else, so the stream has something to wait for.
    let dir = TempDir::with_prefix("stream_across_error_client")?;
    let session = Session::new_with_opts(
        dir.path().into(),
        crate::SessionOptions {
            dht: None,
            persistence: None,
            ..Default::default()
        },
    )
    .await?;
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(torrent.as_bytes()?.to_vec()),
            Some(crate::AddTorrentOptions {
                overwrite: true,
                output_folder: Some(dir.path().to_str().unwrap().to_owned()),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("expected a handle")?;
    timeout(Duration::from_secs(30), handle.wait_until_initialized()).await??;
    let _stream = handle.clone().stream(0).await?;

    handle.stop_with_error(anyhow::anyhow!("simulated fatal error"));
    session.unpause(&handle).await?;
    timeout(Duration::from_secs(30), handle.wait_until_initialized()).await??;
    let live = handle
        .live()
        .context("expected the restarted torrent live")?;
    let metadata = handle.metadata.load_full().context("expected metadata")?;
    anyhow::ensure!(
        !live
            .shared
            .streams
            .wanted_ranges(metadata.lengths())
            .is_empty(),
        "the restarted torrent does not see the stream that is still open"
    );
    Ok(())
}

/// A stream opened with `background: true` is one: what it wants is the
/// background class of the lookahead, and nothing of it is read -- and the
/// plain stream opened beside it is read.
#[tokio::test(flavor = "multi_thread")]
async fn a_stream_opened_in_the_background_is_one() -> anyhow::Result<()> {
    setup_test_logging();
    let files = create_default_random_dir_with_torrents(1, 8192, Some("stream_background"));
    let torrent = create_torrent(
        files.path(),
        CreateTorrentOptions {
            piece_length: Some(1024),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await?;
    // Somewhere else, so the streams have something to want.
    let dir = TempDir::with_prefix("stream_background_client")?;
    let session = Session::new_with_opts(
        dir.path().into(),
        crate::SessionOptions {
            dht: None,
            persistence: None,
            ..Default::default()
        },
    )
    .await?;
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(torrent.as_bytes()?.to_vec()),
            Some(crate::AddTorrentOptions {
                overwrite: true,
                output_folder: Some(dir.path().to_str().unwrap().to_owned()),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("expected a handle")?;
    timeout(Duration::from_secs(30), handle.wait_until_initialized()).await??;
    let metadata = handle.metadata.load_full().context("expected metadata")?;
    let lookahead = |handle: &crate::torrent_state::ManagedTorrentHandle| {
        let mut next = handle.shared().streams.iter_next_pieces(metadata.lengths());
        let read: Vec<u32> = next.read.by_ref().map(|p| p.get()).collect();
        let background: Vec<u32> = next.background.by_ref().map(|p| p.get()).collect();
        (read, background)
    };

    let _guess = handle
        .clone()
        .stream_with_options(
            0,
            crate::FileStreamOptions {
                lookahead_bytes: 2048,
                background: true,
                ..Default::default()
            },
        )
        .await?;
    assert_eq!(lookahead(&handle), (vec![], vec![0, 1]));

    let _read = handle
        .clone()
        .stream_with_options(
            0,
            crate::FileStreamOptions {
                lookahead_bytes: 1024,
                ..Default::default()
            },
        )
        .await?;
    assert_eq!(lookahead(&handle), (vec![0], vec![0, 1]));
    Ok(())
}

/// A responsive stream gets the bytes of a chunk as soon as it has arrived, before its piece is
/// complete or verified; a plain one waits. A piece thrown away (what a failed hash does) is
/// not served again, and its chunks arriving once more wake the reader.
#[tokio::test(flavor = "multi_thread")]
async fn a_responsive_stream_reads_a_chunk_before_its_piece_is_verified() -> anyhow::Result<()> {
    use std::io::SeekFrom;

    use librqbit_core::constants::CHUNK_SIZE;
    use peer_binary_protocol::Piece;
    use tokio::io::AsyncSeekExt;

    setup_test_logging();
    let piece_len = 4 * CHUNK_SIZE as usize;
    let files = create_default_random_dir_with_torrents(1, 2 * piece_len, Some("stream_resp"));
    let content = std::fs::read(files.path().join("0.data"))?;
    let torrent = create_torrent(
        files.path(),
        CreateTorrentOptions {
            piece_length: Some(piece_len as u32),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await?;
    let dir = TempDir::with_prefix("stream_resp_client")?;
    let session = Session::new_with_opts(
        dir.path().into(),
        crate::SessionOptions {
            dht: None,
            persistence: None,
            ..Default::default()
        },
    )
    .await?;
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(torrent.as_bytes()?.to_vec()),
            Some(crate::AddTorrentOptions {
                overwrite: true,
                output_folder: Some(dir.path().to_str().unwrap().to_owned()),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("expected a handle")?;
    timeout(Duration::from_secs(30), handle.wait_until_initialized()).await??;
    let metadata = handle.metadata.load_full().context("expected metadata")?;
    let live = handle.live().context("expected a live torrent")?;
    let piece0 = metadata.lengths().validate_piece_index(0).unwrap();
    let chunk = CHUNK_SIZE as usize;

    let open = |responsive| {
        handle.clone().stream_with_options(
            0,
            crate::FileStreamOptions {
                responsive,
                ..Default::default()
            },
        )
    };
    let mut plain = open(false).await?;
    let mut resp = open(true).await?;
    let mut buf = vec![0u8; 2 * chunk];
    let pends = |r: Result<_, tokio::time::error::Elapsed>| r.is_err();

    assert!(pends(
        timeout(Duration::from_millis(200), resp.read(&mut buf)).await
    ));

    // Chunk 0 arrives: written, marked, then the wake the peer path does.
    let arrive = |n: usize| -> anyhow::Result<()> {
        handle.with_storage_and_file(
            0,
            |files, _| {
                files.pwrite_all(0, (n * chunk) as u64, &content[n * chunk..(n + 1) * chunk])
            },
            &metadata,
        )??;
        live.lock_write("test")
            .get_pieces_mut()?
            .mark_chunk_downloaded(&Piece::from_data(
                0,
                (n * chunk) as u32,
                &content[n * chunk..(n + 1) * chunk],
            ));
        handle
            .shared()
            .streams
            .wake_streams_on_chunk(piece0, metadata.lengths());
        Ok(())
    };
    let reader = tokio::spawn(async move {
        let n = resp.read(&mut buf).await?;
        anyhow::Ok((resp, buf, n))
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    arrive(0)?;
    let (mut resp, buf, n) = timeout(Duration::from_secs(5), reader).await???;
    assert_eq!(n, chunk, "one chunk, not the whole piece");
    assert_eq!(&buf[..n], &content[..chunk]);

    // The plain stream still waits for the verified piece; so does the next, missing chunk.
    let mut b2 = vec![0u8; chunk];
    assert!(pends(
        timeout(Duration::from_millis(200), plain.read(&mut b2)).await
    ));
    assert!(pends(
        timeout(Duration::from_millis(200), resp.read(&mut b2)).await
    ));

    // The piece is thrown away, as a failed hash does: nothing of it is served.
    live.lock_write("test")
        .get_pieces_mut()?
        .mark_piece_hash_failed(piece0);
    resp.seek(SeekFrom::Start(0)).await?;
    assert!(pends(
        timeout(Duration::from_millis(200), resp.read(&mut b2)).await
    ));
    // It arrives again and the same reader gets it, with no reopen.
    let reader = tokio::spawn(async move {
        let n = resp.read(&mut b2).await?;
        anyhow::Ok((b2, n))
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    arrive(0)?;
    let (b2, n) = timeout(Duration::from_secs(5), reader).await???;
    assert_eq!(&b2[..n], &content[..n]);
    assert!(n > 0);
    Ok(())
}
