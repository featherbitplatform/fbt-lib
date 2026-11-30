//! Per-file in-order download, switchable at runtime
//! (`TorrentHandle::set_file_in_order`): one file's pieces are picked in
//! index order, ahead of the torrent's other pieces, which keep
//! downloading rarest first.

mod support;

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use fbt_core::{BLOCK_SIZE, BlockRef, InfoHashV1, InfoHashes};
use fbt_metainfo::Magnet;
use fbt_session::storage::{MemStorage, Storage};
use fbt_session::{AddTorrent, Session, SessionError, Settings, TorrentState};
use fbt_wire::Message;
use support::*;

const T: Duration = Duration::from_secs(30);
const MIB: usize = 1024 * 1024;
/// Piece length: 64 KiB, so each 1 MiB file is 16 pieces.
const PL: usize = 64 * 1024;
/// Three files of 1 MiB each: 48 pieces total.
/// File 0: pieces 0 to 15, file 1: pieces 16 to 31, file 2: pieces 32 to 47.
const FILES: [(&str, usize); 3] = [("a", MIB), ("b", MIB), ("c", MIB)];
/// Total pieces.
const NPIECES: u32 = 48;
/// File 1's first piece.
const F1_FIRST: u32 = 16;
/// Number of pieces in file 1.
const F1_N: u32 = 16;

fn settings() -> Settings {
    let mut s = test_settings();
    s.rechoke_interval = Duration::from_secs(1);
    s
}

fn torrent() -> (fbt_metainfo::Metainfo, Vec<u8>) {
    make_torrent(&FILES, PL as u32)
}

/// A session with `m` over `storage`, waited until `state`.
async fn session_with(
    st: Settings,
    m: &fbt_metainfo::Metainfo,
    storage: Arc<dyn Storage>,
    state: TorrentState,
) -> (Session, fbt_session::TorrentHandle) {
    let s = Session::new(st).await.unwrap();
    let mut p = AddTorrent::new(m.clone(), PathBuf::from("unused"));
    p.storage = Some(storage);
    let h = s.add_torrent(p).await.unwrap();
    assert!(wait_state(&h, |x| *x == state, T).await, "{state:?}");
    (s, h)
}

async fn seeder(
    m: &fbt_metainfo::Metainfo,
    payload: &[u8],
) -> (Session, fbt_session::TorrentHandle) {
    let storage = Arc::new(MemStorage::from_bytes(payload.to_vec()));
    session_with(settings(), m, storage, TorrentState::Seeding).await
}

/// An empty leech over memory.
async fn leech(m: &fbt_metainfo::Metainfo) -> (Session, fbt_session::TorrentHandle) {
    let storage = Arc::new(MemStorage::new(m.total_len()));
    session_with(settings(), m, storage, TorrentState::Downloading).await
}

/// The pieces in the order of their first request in `log`, each once.
fn first_requested(log: &Mutex<Vec<BlockRef>>) -> Vec<u32> {
    let mut seen = BTreeSet::new();
    log.lock()
        .unwrap()
        .iter()
        .map(|b| b.piece)
        .filter(|&p| seen.insert(p))
        .collect()
}

/// In-order mode is a picking order: the picker hands out the in-order
/// file's pieces lowest index first, ahead of every other piece of the same
/// priority. It says nothing about the order in which pieces *complete*: a
/// peer may answer requests in any order (ours reads pieces concurrently on
/// the disk pool) and each complete piece is hashed in its own
/// `spawn_blocking` job, so with a real seed under load piece 17 can pass
/// its check before piece 16, and one piece can finish ten places late.
/// So the test watches the requests, at a scripted seed that has every
/// piece and answers in order.
///
/// The requests on the wire follow the picker only while no whole piece
/// can be handed back: a peer connection returns the requests past its
/// current pipeline depth to the torrent, and blocks handed out after them
/// may go out first. With at most one piece's blocks outstanding
/// (`max_outstanding_requests` = 4 blocks of 16 KiB), a block of a later
/// piece is handed out only once every block of the earlier one was sent
/// or is free to be picked again (and a free block of an earlier piece is
/// picked first), so the order in which pieces are first requested is the
/// picker's: file 1's 16 pieces in index order, then the others. Without
/// in-order mode they would come in rarest-first (here random) order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn file_in_order_requests_its_pieces_in_order() {
    let (m, payload) = torrent();
    let mut st = settings();
    st.max_outstanding_requests = PL / BLOCK_SIZE as usize;
    let storage = Arc::new(MemStorage::new(m.total_len()));
    let (leech, lh) = session_with(st, &m, storage, TorrentState::Downloading).await;
    let r = lh.set_file_in_order(1, true).await;
    assert!(r.is_ok(), "{r:?}");

    let mut seed = ScriptedPeer::connect(leech.local_addr(), m.info_hashes.wire_hash()).await;
    let bytes = (NPIECES as usize).div_ceil(8);
    seed.send(Message::Bitfield(Bytes::from(vec![0xff; bytes])))
        .await;
    seed.send(Message::Unchoke).await;
    let requests = Arc::new(Mutex::new(Vec::new()));
    let log = Arc::clone(&requests);
    let serve = tokio::spawn(async move { seed.serve_recording(&payload, PL as u32, log).await });

    assert!(
        wait_state(&lh, |s| *s == TorrentState::Seeding, T).await,
        "the leech finished"
    );
    let haves = lh.pieces().await.unwrap();
    assert_eq!(haves.count_ones(), NPIECES);

    let order = first_requested(&requests);
    assert_eq!(
        order.len(),
        NPIECES as usize,
        "every piece requested: {order:?}"
    );
    let expected: Vec<u32> = (F1_FIRST..F1_FIRST + F1_N).collect();
    assert_eq!(
        order[..F1_N as usize],
        expected[..],
        "file 1's pieces are requested first, in index order: {order:?}"
    );
    serve.abort();
    leech.shutdown().await;
}

#[tokio::test]
async fn file_in_order_rejects_bad_index() {
    let (m, payload) = torrent();
    let (seed, _sh) = seeder(&m, &payload).await;
    let (_leech, lh) = leech(&m).await;
    let r = lh.set_file_in_order(3, true).await;
    assert!(
        matches!(
            r,
            Err(SessionError::InvalidFileIndex { index: 3, files: 3 })
        ),
        "{r:?}"
    );
    // A valid file is accepted: the torrent keeps downloading to the end.
    assert!(lh.set_file_in_order(1, true).await.is_ok());
    lh.add_peer(seed.local_addr()).await.unwrap();
    assert!(
        wait_state(&lh, |s| *s == TorrentState::Seeding, T).await,
        "the leech finished and is seeding"
    );
    let have = lh.pieces().await.unwrap();
    assert_eq!(have.count_ones(), NPIECES);
    let _ = seed;
}

#[tokio::test]
async fn file_in_order_needs_metadata() {
    let session = Session::new(settings()).await.unwrap();
    let mg = Magnet::from_info_hashes(InfoHashes::from_v1(InfoHashV1([5; 20])));
    let mut p = AddTorrent::magnet(mg.clone(), PathBuf::from("unused"));
    p.paused = true;
    let h = session.add_torrent(p).await.unwrap();
    let r = h.set_file_in_order(0, true).await;
    assert!(matches!(r, Err(SessionError::NoMetadata)), "{r:?}");
    let r = h.set_file_in_order(0, false).await;
    assert!(matches!(r, Err(SessionError::NoMetadata)), "{r:?}");
    assert!(h.metainfo().is_none());
    session.shutdown().await;
}

/// An empty file has no pieces: turning it on is harmless.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn file_in_order_empty_file_is_harmless() {
    let files: [(&str, usize); 3] = [("a", MIB), ("empty", 0), ("b", MIB)];
    let (m, payload) = make_torrent(&files, PL as u32);
    let (seed, _sh) = seeder(&m, &payload).await;
    let storage = Arc::new(MemStorage::new(m.total_len()));
    let (_leech, lh) = session_with(settings(), &m, storage, TorrentState::Downloading).await;
    // The empty file (index 1) has no pieces at all.
    assert!(lh.set_file_in_order(1, true).await.is_ok());
    assert!(lh.set_file_in_order(1, false).await.is_ok());
    // File 0 is accepted: the picker marks its pieces.
    assert!(lh.set_file_in_order(0, true).await.is_ok());
    lh.add_peer(seed.local_addr()).await.unwrap();
    assert!(
        wait_state(&lh, |s| *s == TorrentState::Seeding, T).await,
        "still downloads"
    );
    let have = lh.pieces().await.unwrap();
    assert_eq!(have.count_ones(), 32);
    let _ = seed;
}
