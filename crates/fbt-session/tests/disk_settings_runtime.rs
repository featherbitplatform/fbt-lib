//! Disk settings at runtime: the cache size, the allocation mode and the
//! recheck on completion, changed with `Session::set_disk_settings` and
//! read back with `Session::disk_settings`.

mod support;

use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use fbt_metainfo::Metainfo;
#[cfg(unix)]
use fbt_session::Priority;
use fbt_session::storage::{MemStorage, Storage};
use fbt_session::{
    AddTorrent, AllocationMode, DiskSettings, Event, EventMask, EventStream, Session, Settings,
    TorrentHandle, TorrentState,
};
use support::*;

const MIB: u64 = 1024 * 1024;

fn settings() -> Settings {
    let mut s = dial_tcp(test_settings());
    s.rechoke_interval = Duration::from_secs(1);
    s
}

/// Settings that keep every verified piece dirty: a big cache and an
/// expiry no test outlives.
fn hold_settings() -> Settings {
    let mut s = settings();
    s.cache_size = 256 * MIB;
    s.cache_expiry = Duration::from_secs(600);
    s
}

/// A session with `m` over `storage`, waited until `state`.
async fn session_with(
    st: Settings,
    m: &Metainfo,
    storage: Arc<dyn Storage>,
    sequential: bool,
    state: TorrentState,
) -> (Session, TorrentHandle) {
    let s = Session::new(st).await.unwrap();
    let mut p = AddTorrent::new(m.clone(), PathBuf::from("unused"));
    p.storage = Some(storage);
    p.sequential = sequential;
    let h = s.add_torrent(p).await.unwrap();
    assert!(wait_state(&h, |x| *x == state, T).await);
    (s, h)
}

/// A seeder holding only the first `have` pieces of `payload` (the rest
/// zeroed), so whoever downloads from it never finishes.
async fn partial_seeder(m: &Metainfo, payload: &[u8], piece_len: usize, have: usize) -> Session {
    let mut data = payload.to_vec();
    data[have * piece_len..].fill(0);
    let storage = Arc::new(MemStorage::from_bytes(data));
    let (s, _h) = session_with(settings(), m, storage, false, TorrentState::Downloading).await;
    s
}

/// The next `PieceFinished` in `ev`.
async fn piece_finished(ev: &mut EventStream) -> u32 {
    match next_matching(ev, |e| matches!(e, Event::PieceFinished { .. }), T).await {
        Some(Event::PieceFinished { piece, .. }) => piece,
        other => panic!("no PieceFinished: {other:?}"),
    }
}

/// Memory storage whose `allocate` fails while `fail` is set.
#[derive(Debug)]
struct FailingAllocStorage {
    inner: MemStorage,
    fail: Arc<AtomicBool>,
}

impl FailingAllocStorage {
    fn new(len: u64, fail: Arc<AtomicBool>) -> Self {
        FailingAllocStorage {
            inner: MemStorage::new(len),
            fail,
        }
    }
}

impl Storage for FailingAllocStorage {
    fn read(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        self.inner.read(offset, buf)
    }
    fn write(&self, offset: u64, data: &[u8]) -> io::Result<()> {
        self.inner.write(offset, data)
    }
    fn flush(&self) -> io::Result<()> {
        Ok(())
    }
    fn delete_files(&self) -> io::Result<()> {
        self.inner.delete_files()
    }
    fn allocate(&self, wanted: &[bool], _cancel: &std::sync::atomic::AtomicBool) -> io::Result<()> {
        let _ = wanted;
        if self.fail.load(Ordering::SeqCst) {
            return Err(io::Error::other("disk full"));
        }
        Ok(())
    }
}

/// Memory storage whose first `allocate` fails and whose later ones
/// succeed; counts the calls.
#[derive(Debug)]
struct CountingAllocStorage {
    inner: MemStorage,
    calls: AtomicUsize,
    fail_first: AtomicBool,
}

impl CountingAllocStorage {
    fn new(len: u64) -> Self {
        CountingAllocStorage {
            inner: MemStorage::new(len),
            calls: AtomicUsize::new(0),
            fail_first: AtomicBool::new(true),
        }
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

impl Storage for CountingAllocStorage {
    fn read(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        self.inner.read(offset, buf)
    }
    fn write(&self, offset: u64, data: &[u8]) -> io::Result<()> {
        self.inner.write(offset, data)
    }
    fn flush(&self) -> io::Result<()> {
        Ok(())
    }
    fn delete_files(&self) -> io::Result<()> {
        self.inner.delete_files()
    }
    fn allocate(&self, wanted: &[bool], _cancel: &std::sync::atomic::AtomicBool) -> io::Result<()> {
        let _ = wanted;
        self.calls.fetch_add(1, Ordering::SeqCst);
        if self.fail_first.swap(false, Ordering::SeqCst) {
            return Err(io::Error::other("disk full"));
        }
        Ok(())
    }
}

/// Memory storage whose first `allocate` blocks until the cancel flag is
/// set, then returns Ok; counts the calls.
#[derive(Debug)]
struct CancelAllocStorage {
    inner: MemStorage,
    calls: AtomicUsize,
    blocked: AtomicBool,
}

impl CancelAllocStorage {
    fn new(len: u64) -> Self {
        CancelAllocStorage {
            inner: MemStorage::new(len),
            calls: AtomicUsize::new(0),
            blocked: AtomicBool::new(false),
        }
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

impl Storage for CancelAllocStorage {
    fn read(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        self.inner.read(offset, buf)
    }
    fn write(&self, offset: u64, data: &[u8]) -> io::Result<()> {
        self.inner.write(offset, data)
    }
    fn flush(&self) -> io::Result<()> {
        Ok(())
    }
    fn delete_files(&self) -> io::Result<()> {
        self.inner.delete_files()
    }
    fn allocate(&self, wanted: &[bool], cancel: &std::sync::atomic::AtomicBool) -> io::Result<()> {
        let _ = wanted;
        self.calls.fetch_add(1, Ordering::SeqCst);
        // The first call blocks until the cancel flag is set: a recheck
        // cancels it.
        if !self.blocked.swap(true, Ordering::SeqCst) {
            let end = std::time::Instant::now() + Duration::from_secs(30);
            while !cancel.load(Ordering::SeqCst) {
                if std::time::Instant::now() >= end {
                    return Err(io::Error::other("cancel flag never set"));
                }
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        Ok(())
    }
}

/// Memory storage that blocks every read until the test releases it: it
/// occupies the session's only check slot.
#[cfg(unix)]
#[derive(Debug)]
struct BlockingReadStorage {
    inner: MemStorage,
    release: Arc<AtomicBool>,
}

#[cfg(unix)]
impl BlockingReadStorage {
    fn new(len: u64) -> Self {
        BlockingReadStorage {
            inner: MemStorage::new(len),
            release: Arc::new(AtomicBool::new(false)),
        }
    }

    fn release(&self) {
        self.release.store(true, Ordering::SeqCst);
    }
}

#[cfg(unix)]
impl Storage for BlockingReadStorage {
    fn read(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        let end = std::time::Instant::now() + Duration::from_secs(30);
        while !self.release.load(Ordering::SeqCst) {
            if std::time::Instant::now() >= end {
                return Err(io::Error::other("read never released"));
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        self.inner.read(offset, buf)
    }
    fn write(&self, offset: u64, data: &[u8]) -> io::Result<()> {
        self.inner.write(offset, data)
    }
    fn flush(&self) -> io::Result<()> {
        Ok(())
    }
    fn delete_files(&self) -> io::Result<()> {
        self.inner.delete_files()
    }
}

/// Memory storage that flips the bytes of piece 0 on the first read after
/// being armed: the initial check passes, the completion recheck finds a
/// bad piece.
#[derive(Debug)]
struct CorruptOnceStorage {
    inner: MemStorage,
    bad: std::ops::Range<u64>,
    armed: AtomicBool,
    used: AtomicBool,
}

impl CorruptOnceStorage {
    fn new(len: u64, piece_len: u32) -> Self {
        CorruptOnceStorage {
            inner: MemStorage::new(len),
            bad: 0..u64::from(piece_len),
            armed: AtomicBool::new(false),
            used: AtomicBool::new(false),
        }
    }

    fn arm(&self) {
        self.armed.store(true, Ordering::SeqCst);
    }
}

impl Storage for CorruptOnceStorage {
    fn read(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        self.inner.read(offset, buf)?;
        if self.armed.load(Ordering::SeqCst) && !self.used.swap(true, Ordering::SeqCst) {
            for (i, b) in buf.iter_mut().enumerate() {
                if self.bad.contains(&(offset + i as u64)) {
                    *b ^= 0xff;
                }
            }
        }
        Ok(())
    }
    fn write(&self, offset: u64, data: &[u8]) -> io::Result<()> {
        self.inner.write(offset, data)
    }
    fn flush(&self) -> io::Result<()> {
        Ok(())
    }
    fn delete_files(&self) -> io::Result<()> {
        self.inner.delete_files()
    }
}

/// Shrinking the cache to 0 writes every dirty piece before the setter
/// returns, and the download still completes with the right data.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shrinking_the_cache_at_runtime_flushes_it() {
    let piece_len = 65_536usize;
    let (m, payload) = make_torrent(&[("a", 8 * piece_len)], piece_len as u32);
    let seed = partial_seeder(&m, &payload, piece_len, 2).await;
    let storage = Arc::new(MemStorage::new(payload.len() as u64));
    let (a, ah) = session_with(
        hold_settings(),
        &m,
        storage.clone(),
        false,
        TorrentState::Downloading,
    )
    .await;
    let mut ev = a.subscribe(EventMask::PIECE);
    ah.add_peer(seed.local_addr()).await.unwrap();
    piece_finished(&mut ev).await;
    piece_finished(&mut ev).await;
    assert!(
        a.cache_stats().dirty > 0,
        "the two pieces are dirty: {:?}",
        a.cache_stats()
    );

    a.set_disk_settings(DiskSettings::new(0, AllocationMode::Sparse, false))
        .await
        .unwrap();
    let stats = a.cache_stats();
    assert_eq!(
        (stats.dirty, stats.clean, stats.limit),
        (0, 0, 0),
        "nothing held after the shrink: {stats:?}"
    );

    // The download still completes, with the right data.
    let full = session_with(
        settings(),
        &m,
        Arc::new(MemStorage::from_bytes(payload.clone())),
        false,
        TorrentState::Seeding,
    )
    .await;
    let mut ev = a.subscribe(EventMask::STATUS);
    ah.add_peer(full.0.local_addr()).await.unwrap();
    next_matching(&mut ev, |e| matches!(e, Event::TorrentFinished { .. }), T)
        .await
        .expect("TorrentFinished");
    let mut buf = vec![0u8; payload.len()];
    storage.read(0, &mut buf).unwrap();
    assert_eq!(buf, payload);
    a.shutdown().await;
    seed.shutdown().await;
    full.0.shutdown().await;
}

/// `Full` reserves the whole file on disk when the torrent is added;
/// `Sparse` does not.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn full_allocation_reserves_the_file_at_add() {
    use std::os::unix::fs::MetadataExt;

    let piece_len = 16_384usize;
    let size = 4 * MIB;
    let (m, _payload) = make_torrent(&[("a", size as usize)], piece_len as u32);
    let mut s = test_settings();
    s.allocation = AllocationMode::Full;
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(s).await.unwrap();
    let h = session
        .add_torrent(AddTorrent::new(m.clone(), dir.path().to_path_buf()))
        .await
        .unwrap();
    // The check is done: the file is allocated (and sized) by then.
    assert!(
        wait_state(&h, |s| *s == TorrentState::Downloading, T).await,
        "never Downloading"
    );
    let path = dir.path().join("torrent/a");
    let meta = std::fs::metadata(&path).expect("the file exists");
    assert_eq!(meta.len(), size);
    assert!(
        meta.blocks() * 512 >= size,
        "blocks {} for {} bytes",
        meta.blocks(),
        size
    );
    session.shutdown().await;

    // Sparse control: the same torrent, one piece, then the file is
    // created (sparse) and its blocks stay under the size.
    let (m, payload) = make_torrent(&[("a", size as usize)], piece_len as u32);
    let seed = partial_seeder(&m, &payload, piece_len, 1).await;
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(test_settings()).await.unwrap();
    let h = session
        .add_torrent(AddTorrent::new(m.clone(), dir.path().to_path_buf()))
        .await
        .unwrap();
    assert!(
        wait_state(&h, |s| *s == TorrentState::Downloading, T).await,
        "never Downloading"
    );
    let mut ev = session.subscribe(EventMask::PIECE);
    h.add_peer(seed.local_addr()).await.unwrap();
    piece_finished(&mut ev).await;
    h.pause().await.unwrap();
    let path = dir.path().join("torrent/a");
    let meta = std::fs::metadata(&path).expect("the file exists after a write");
    assert_eq!(meta.len(), size);
    assert!(
        meta.blocks() * 512 < size,
        "blocks {} for {} bytes",
        meta.blocks(),
        size
    );
    session.shutdown().await;
    seed.shutdown().await;
}

/// The allocation mode is read when the torrent is added: a torrent added
/// before the change keeps the mode of its add time, one added after gets
/// the new one. A's first check runs after the switch (another torrent
/// holds the only check slot), which is what makes the mode read
/// observable: a check that read the mode at check time would allocate.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn allocation_applies_to_torrents_added_after_the_change() {
    use std::os::unix::fs::MetadataExt;

    let piece_len = 16_384usize;
    let size = 4 * MIB;
    let mut s = test_settings();
    s.max_active_checks = 1;
    let session = Session::new(s).await.unwrap();

    // A blocker torrent occupies the only check slot: its storage blocks
    // every read until the test releases it.
    let (m_blocker, _pb) = make_torrent(&[("a", size as usize)], piece_len as u32);
    let blocker_storage = Arc::new(BlockingReadStorage::new(size));
    let blocker_dir = tempfile::tempdir().unwrap();
    let mut p_blocker = AddTorrent::new(m_blocker, blocker_dir.path().to_path_buf());
    p_blocker.storage = Some(blocker_storage.clone());
    let h_blocker = session.add_torrent(p_blocker).await.unwrap();
    assert!(
        wait_state(
            &h_blocker,
            |s| matches!(s, TorrentState::CheckingFiles { .. }),
            T
        )
        .await,
        "never checking"
    );

    // A is added under Sparse: its first check waits in the queue for the
    // check slot.
    let (m_a, _pa) = make_torrent(&[("a", size as usize)], piece_len as u32);
    let dir_a = tempfile::tempdir().unwrap();
    let h_a = session
        .add_torrent(AddTorrent::new(m_a, dir_a.path().to_path_buf()))
        .await
        .unwrap();
    assert!(
        wait_state(&h_a, |s| *s == TorrentState::QueuedForChecking, T).await,
        "never QueuedForChecking"
    );

    session
        .set_disk_settings(DiskSettings::new(64 * MIB, AllocationMode::Full, false))
        .await
        .unwrap();
    // The slot is released: A's first check runs now, with the session in
    // `Full` mode.
    blocker_storage.release();
    assert!(
        wait_state(&h_a, |s| *s == TorrentState::Downloading, T).await,
        "never Downloading"
    );
    let path_a = dir_a.path().join("torrent/a");
    if path_a.exists() {
        let meta = std::fs::metadata(&path_a).unwrap();
        assert!(
            meta.blocks() * 512 < size,
            "a Sparse torrent's file is not allocated: blocks {}",
            meta.blocks()
        );
    }

    // B is added under Full: allocated.
    let (m_b, _pb) = make_torrent(&[("a", size as usize)], piece_len as u32);
    let dir_b = tempfile::tempdir().unwrap();
    let h_b = session
        .add_torrent(AddTorrent::new(m_b, dir_b.path().to_path_buf()))
        .await
        .unwrap();
    assert!(
        wait_state(&h_b, |s| *s == TorrentState::Downloading, T).await,
        "never Downloading"
    );
    let meta = std::fs::metadata(dir_b.path().join("torrent/a")).expect("the file exists");
    assert_eq!(meta.len(), size);
    assert!(
        meta.blocks() * 512 >= size,
        "blocks {} for {} bytes",
        meta.blocks(),
        size
    );

    // Back to Sparse: a torrent added after the switch is not allocated.
    session
        .set_disk_settings(DiskSettings::new(64 * MIB, AllocationMode::Sparse, false))
        .await
        .unwrap();
    let (m_c, _pc) = make_torrent(&[("c", size as usize)], piece_len as u32);
    let dir_c = tempfile::tempdir().unwrap();
    let h_c = session
        .add_torrent(AddTorrent::new(m_c, dir_c.path().to_path_buf()))
        .await
        .unwrap();
    assert!(
        wait_state(&h_c, |s| *s == TorrentState::Downloading, T).await,
        "never Downloading"
    );
    let path_c = dir_c.path().join("torrent/c");
    if path_c.exists() {
        let meta = std::fs::metadata(&path_c).unwrap();
        assert!(
            meta.blocks() * 512 < size,
            "a Sparse torrent's file is not allocated: blocks {}",
            meta.blocks()
        );
    }

    session.shutdown().await;
}

/// Allocation happens only on the first check: a file skipped at add and
/// made wanted later is not allocated by a later check.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn allocation_happens_only_on_the_first_check() {
    use std::os::unix::fs::MetadataExt;

    let piece_len = 16_384usize;
    let size = 4 * MIB;
    let (m, _payload) = make_torrent(
        &[("a", size as usize), ("b", size as usize)],
        piece_len as u32,
    );
    let mut s = test_settings();
    s.allocation = AllocationMode::Full;
    let session = Session::new(s).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut p = AddTorrent::new(m, dir.path().to_path_buf());
    p.file_priorities = vec![Priority::Normal, Priority::Skip];
    let h = session.add_torrent(p).await.unwrap();
    assert!(
        wait_state(&h, |s| *s == TorrentState::Downloading, T).await,
        "never Downloading"
    );
    let file_a = dir.path().join("torrent/a");
    let file_b = dir.path().join("torrent/b");
    let meta = std::fs::metadata(&file_a).unwrap();
    assert_eq!(meta.len(), size, "the wanted file is allocated at add");
    assert!(
        meta.blocks() * 512 >= size,
        "the wanted file is allocated at add: blocks {}",
        meta.blocks()
    );
    assert!(!file_b.exists(), "the skipped file is not allocated at add");

    h.set_file_priorities(vec![Priority::Normal, Priority::Normal])
        .await
        .unwrap();
    h.force_recheck().await.unwrap();
    assert!(
        wait_state(&h, |s| *s == TorrentState::Downloading, T).await,
        "never Downloading after the recheck"
    );
    assert!(
        !file_b.exists(),
        "a file made wanted later is not allocated by the recheck"
    );
    session.shutdown().await;
}

/// A failing allocation puts the torrent in its error state with the OS
/// message.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn full_allocation_that_fails_puts_the_torrent_in_error() {
    let piece_len = 16_384usize;
    let (m, payload) = make_torrent(&[("a", 100_000)], piece_len as u32);
    let storage = Arc::new(FailingAllocStorage::new(
        payload.len() as u64,
        Arc::new(AtomicBool::new(true)),
    ));
    let mut s = test_settings();
    s.allocation = AllocationMode::Full;
    let session = Session::new(s).await.unwrap();
    let mut p = AddTorrent::new(m, PathBuf::from("unused"));
    p.storage = Some(storage);
    let h = session.add_torrent(p).await.unwrap();
    assert!(
        wait_state(&h, |s| *s == TorrentState::Error, T).await,
        "never Error"
    );
    let error = h.status().error.unwrap_or_default();
    assert!(
        error.contains("disk full"),
        "the error names the OS message: {error}"
    );
    session.shutdown().await;
}

/// An allocation that failed is retried on resume: the first `allocate`
/// fails, the torrent goes to its error state, `resume()` re-checks and
/// the second `allocate` succeeds, so the torrent leaves the error state.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_allocation_that_failed_is_retried_on_resume() {
    let piece_len = 16_384usize;
    let (m, payload) = make_torrent(&[("a", 4 * piece_len)], piece_len as u32);
    let storage = Arc::new(CountingAllocStorage::new(payload.len() as u64));
    let mut s = test_settings();
    s.allocation = AllocationMode::Full;
    let session = Session::new(s).await.unwrap();
    let mut p = AddTorrent::new(m, PathBuf::from("unused"));
    p.storage = Some(storage.clone());
    let h = session.add_torrent(p).await.unwrap();
    assert!(
        wait_state(&h, |s| *s == TorrentState::Error, T).await,
        "never Error"
    );
    assert_eq!(storage.calls(), 1, "the first allocation was attempted");
    h.resume().await.unwrap();
    assert!(
        wait_state(&h, |s| *s == TorrentState::Downloading, T).await,
        "never Downloading after the resume"
    );
    assert!(
        storage.calls() >= 2,
        "allocate was retried on resume: {} calls",
        storage.calls()
    );
    session.shutdown().await;
}

/// An allocation cancelled by a recheck runs again: the first `allocate`
/// blocks until the cancel flag is set, `force_recheck` cancels it, and
/// the next check allocates again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_allocation_cancelled_by_a_recheck_runs_again() {
    let piece_len = 16_384usize;
    let (m, payload) = make_torrent(&[("a", 4 * piece_len)], piece_len as u32);
    let storage = Arc::new(CancelAllocStorage::new(payload.len() as u64));
    let mut s = test_settings();
    s.allocation = AllocationMode::Full;
    let session = Session::new(s).await.unwrap();
    let mut p = AddTorrent::new(m, PathBuf::from("unused"));
    p.storage = Some(storage.clone());
    let h = session.add_torrent(p).await.unwrap();
    // The first check allocates and blocks inside `allocate`.
    let end = tokio::time::Instant::now() + T;
    while storage.calls() < 1 {
        assert!(tokio::time::Instant::now() < end, "never allocated");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    h.force_recheck().await.unwrap();
    assert!(
        wait_state(&h, |s| *s == TorrentState::Downloading, T).await,
        "never Downloading after the recheck"
    );
    assert!(
        storage.calls() >= 2,
        "allocate was called again by the next check: {} calls",
        storage.calls()
    );
    session.shutdown().await;
}

/// With the switch on, a download checks its data before it becomes a
/// seed: `CheckingFiles` after the last piece and before `Seeding`, and
/// `TorrentFinished` exactly once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn recheck_on_completion_checks_before_finishing() {
    let piece_len = 16_384usize;
    let pieces = 4;
    let (m, payload) = make_torrent(&[("a", pieces * piece_len)], piece_len as u32);
    let seed = session_with(
        settings(),
        &m,
        Arc::new(MemStorage::from_bytes(payload.clone())),
        false,
        TorrentState::Seeding,
    )
    .await;
    let mut s = settings();
    s.recheck_on_completion = true;
    let storage: Arc<dyn Storage> = Arc::new(MemStorage::new(payload.len() as u64));
    let (l, lh) = session_with(s, &m, storage, false, TorrentState::Downloading).await;
    let mut ev = l.subscribe(EventMask::STATUS | EventMask::PIECE);
    lh.add_peer(seed.0.local_addr()).await.unwrap();

    let mut events = Vec::new();
    loop {
        let ev = tokio::time::timeout(T, ev.recv())
            .await
            .expect("timed out waiting for events")
            .expect("the event stream ended");
        let is_finished = matches!(ev, Event::TorrentFinished { .. });
        events.push(ev);
        if is_finished {
            break;
        }
    }
    // Keep collecting for half a second: a second TorrentFinished (or any
    // late event) would still be counted here.
    let window_end = tokio::time::Instant::now() + Duration::from_millis(500);
    loop {
        let remaining = window_end.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            break;
        }
        match tokio::time::timeout(remaining, ev.recv()).await {
            Ok(Some(ev)) => events.push(ev),
            Ok(None) => break,
            Err(_) => break,
        }
    }

    let last_piece = events
        .iter()
        .rposition(|e| matches!(e, Event::PieceFinished { .. }))
        .expect("a piece finished");
    let after = &events[last_piece + 1..];
    let checking = after.iter().position(|e| {
        matches!(
            e,
            Event::StateChanged {
                state: TorrentState::CheckingFiles { .. },
                ..
            }
        )
    });
    assert!(
        checking.is_some(),
        "CheckingFiles after the last piece: {events:?}"
    );
    let seeding = after[checking.unwrap()..].iter().position(|e| {
        matches!(
            e,
            Event::StateChanged {
                state: TorrentState::Seeding,
                ..
            }
        )
    });
    assert!(seeding.is_some(), "Seeding after CheckingFiles: {events:?}");
    let finished = events
        .iter()
        .filter(|e| matches!(e, Event::TorrentFinished { .. }))
        .count();
    assert_eq!(finished, 1, "TorrentFinished exactly once: {events:?}");

    l.shutdown().await;
    seed.0.shutdown().await;
}

/// A recheck that finds a bad piece downloads it again and the torrent
/// still finishes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn recheck_that_finds_a_bad_piece_downloads_it_again() {
    let piece_len = 16_384usize;
    let pieces = 4;
    let (m, payload) = make_torrent(&[("a", pieces * piece_len)], piece_len as u32);
    let storage = Arc::new(CorruptOnceStorage::new(
        payload.len() as u64,
        piece_len as u32,
    ));
    let seed = session_with(
        settings(),
        &m,
        Arc::new(MemStorage::from_bytes(payload.clone())),
        false,
        TorrentState::Seeding,
    )
    .await;
    let mut s = settings();
    s.recheck_on_completion = true;
    let (l, lh) = session_with(s, &m, storage.clone(), false, TorrentState::Downloading).await;
    let mut ev = l.subscribe(EventMask::PIECE | EventMask::STATUS);
    storage.arm();
    lh.add_peer(seed.0.local_addr()).await.unwrap();

    let mut events = Vec::new();
    loop {
        let ev = tokio::time::timeout(T, ev.recv())
            .await
            .expect("timed out waiting for events")
            .expect("the event stream ended");
        let is_finished = matches!(ev, Event::TorrentFinished { .. });
        events.push(ev);
        if is_finished {
            break;
        }
    }
    let piece_events = events
        .iter()
        .filter(|e| matches!(e, Event::PieceFinished { .. }))
        .count();
    assert_eq!(
        piece_events,
        pieces + 1,
        "the bad piece is downloaded again: {piece_events} PieceFinished events"
    );
    let checking = events
        .iter()
        .filter(|e| {
            matches!(
                e,
                Event::StateChanged {
                    state: TorrentState::CheckingFiles { .. },
                    ..
                }
            )
        })
        .count();
    assert_eq!(
        checking, 2,
        "the second completion is checked again: {events:?}"
    );

    l.shutdown().await;
    seed.0.shutdown().await;
}

/// `disk_settings` reads back the value in effect.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn disk_settings_reads_back_what_was_set() {
    let session = Session::new(test_settings()).await.unwrap();
    assert_eq!(session.disk_settings(), DiskSettings::default());
    let d = DiskSettings::new(1 << 20, AllocationMode::Full, true);
    session.set_disk_settings(d).await.unwrap();
    assert_eq!(session.disk_settings(), d);
    let d = DiskSettings::new(0, AllocationMode::Sparse, false);
    session.set_disk_settings(d).await.unwrap();
    assert_eq!(session.disk_settings(), d);
    session.shutdown().await;
}
