//! Seeding limits at runtime: a running session's ratio and time limits
//! change with `Session::set_seed_limits`, read back with
//! `Session::seed_limits`.

mod support;

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use fbt_metainfo::Metainfo;
use fbt_session::storage::MemStorage;
use fbt_session::{AddTorrent, Event, EventMask, SeedLimits, Session, TorrentHandle, TorrentState};
use support::*;

/// A small torrent of random data.
fn torrent() -> (Metainfo, Vec<u8>) {
    make_torrent(&[("a", 100_000)], 16_384)
}

/// Adds `m` with its payload in memory (a seed).
async fn add_seed(s: &Session, m: &Metainfo, payload: &[u8]) -> TorrentHandle {
    let mut p = AddTorrent::new(m.clone(), PathBuf::from("unused"));
    p.storage = Some(Arc::new(MemStorage::from_bytes(payload.to_vec())));
    s.add_torrent(p).await.unwrap()
}

/// Adds `m` on empty memory storage (a download nobody serves).
async fn add_download(s: &Session, m: &Metainfo, len: usize) -> TorrentHandle {
    let mut p = AddTorrent::new(m.clone(), PathBuf::from("unused"));
    p.storage = Some(Arc::new(MemStorage::new(len as u64)));
    s.add_torrent(p).await.unwrap()
}

/// The ratio limit set at runtime stops a seeding torrent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_ratio_limit_set_at_runtime_stops_a_seeding_torrent() {
    let seeder = Session::new(test_settings()).await.unwrap();
    let mut ev = seeder.subscribe(EventMask::STATUS);
    let (m, payload) = torrent();
    let seed = add_seed(&seeder, &m, &payload).await;
    assert!(wait_state(&seed, |s| *s == TorrentState::Seeding, T).await);
    let leecher = Session::new(test_settings()).await.unwrap();
    let leech = add_download(&leecher, &m, payload.len()).await;
    leech.add_peer(seeder.local_addr()).await.unwrap();
    // Let the seeder upload.
    assert!(wait_until(|| seed.status().total_uploaded > 0, T).await);
    seeder
        .set_seed_limits(SeedLimits::new(Some(0.0), None))
        .unwrap();
    let ih = seed.info_hashes();
    next_matching(
        &mut ev,
        |e| matches!(e, Event::SeedLimitReached { torrent } if *torrent == ih),
        Duration::from_secs(15),
    )
    .await
    .expect("SeedLimitReached");
    assert!(wait_state(&seed, |s| *s == TorrentState::Paused, T).await);
    assert!(matches!(seed.status().state, TorrentState::Paused));
    leecher.shutdown().await;
    seeder.shutdown().await;
}

/// Clearing the limits at runtime stops the check: the first session, whose
/// limits were cleared, never fires; a second session with a time limit of
/// 0 s set at runtime still fires.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn clearing_the_limits_at_runtime_stops_the_check() {
    let mut st = test_settings();
    st.set_seed_limits(SeedLimits::new(Some(0.5), None));
    let seeder = Session::new(st).await.unwrap();
    let mut ev = seeder.subscribe(EventMask::STATUS);
    let (m, payload) = torrent();
    let seed = add_seed(&seeder, &m, &payload).await;
    assert!(wait_state(&seed, |s| *s == TorrentState::Seeding, T).await);
    let leecher = Session::new(test_settings()).await.unwrap();
    let mut ev2 = leecher.subscribe(EventMask::STATUS);
    let leech = add_download(&leecher, &m, payload.len()).await;
    // Clear the limits at runtime, before the leecher is given the seeder
    // as a peer, so the clear cannot race the upload.
    seeder.set_seed_limits(SeedLimits::new(None, None)).unwrap();
    leech.add_peer(seeder.local_addr()).await.unwrap();
    // A time limit of 0 s on the second session: the event must still arrive.
    assert!(wait_state(&leech, |s| *s == TorrentState::Seeding, T).await);
    leecher
        .set_seed_limits(SeedLimits::new(None, Some(Duration::ZERO)))
        .unwrap();
    let ih2 = leech.info_hashes();
    next_matching(
        &mut ev2,
        |e| matches!(e, Event::SeedLimitReached { torrent } if *torrent == ih2),
        T,
    )
    .await
    .expect("SeedLimitReached on the second session");
    // The first session has uploaded the whole torrent: its ratio would be
    // 1.0, past the 0.5 limit that is no longer in effect.
    assert!(wait_until(|| seed.status().total_uploaded >= payload.len() as u64, T).await);
    // On the first, nothing fires for a long time.
    let ih = seed.info_hashes();
    let fired = next_matching(
        &mut ev,
        |e| matches!(e, Event::SeedLimitReached { torrent } if *torrent == ih),
        Duration::from_secs(12),
    )
    .await;
    assert!(fired.is_none(), "cleared limits fired: {fired:?}");
    leecher.shutdown().await;
    seeder.shutdown().await;
}

/// A runtime seed limit that is not finite or is negative is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_invalid_runtime_seed_limit_is_refused() {
    let s = Session::new(test_settings()).await.unwrap();
    let old = s.seed_limits();
    for bad in [Some(f64::NAN), Some(-1.0), Some(f64::INFINITY)] {
        let limits = SeedLimits::new(bad, None);
        let err = s.set_seed_limits(limits).unwrap_err();
        assert!(
            matches!(err, fbt_session::SessionError::InvalidSettings(_)),
            "{err:?}"
        );
        // The same message, through the public API: a session built from
        // settings with the same ratio fails to start.
        let mut settings = test_settings();
        settings.set_seed_limits(limits);
        let err2 = Session::new(settings).await.unwrap_err();
        let fbt_session::SessionError::InvalidSettings(ref text) = err else {
            panic!("not InvalidSettings: {err:?}")
        };
        let fbt_session::SessionError::InvalidSettings(ref msg) = err2 else {
            panic!("expected InvalidSettings, got {err2:?}")
        };
        assert_eq!(text, msg, "setter and Session::new disagree on {bad:?}");
        assert_eq!(s.seed_limits(), old, "old value changed on {bad:?}");
    }
    s.shutdown().await;
}

/// Polls `h.status_ticks()` until it reaches `want`; false if that takes
/// longer than `budget`.
async fn ticks_reach(h: &TorrentHandle, want: u64, budget: Duration) -> bool {
    let end = tokio::time::Instant::now() + budget;
    loop {
        if h.status_ticks().await >= want {
            return true;
        }
        if tokio::time::Instant::now() >= end {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// A torrent a limit stopped stays stopped when the limits are cleared.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_torrent_a_limit_stopped_stays_stopped_when_the_limit_is_cleared() {
    let seeder = Session::new(test_settings()).await.unwrap();
    let mut ev = seeder.subscribe(EventMask::STATUS);
    let (m, payload) = torrent();
    let seed = add_seed(&seeder, &m, &payload).await;
    assert!(wait_state(&seed, |s| *s == TorrentState::Seeding, T).await);
    let leecher = Session::new(test_settings()).await.unwrap();
    let leech = add_download(&leecher, &m, payload.len()).await;
    leech.add_peer(seeder.local_addr()).await.unwrap();
    // Let the seeder upload.
    assert!(wait_until(|| seed.status().total_uploaded > 0, T).await);
    seeder
        .set_seed_limits(SeedLimits::new(Some(0.0), None))
        .unwrap();
    let ih = seed.info_hashes();
    next_matching(
        &mut ev,
        |e| matches!(e, Event::SeedLimitReached { torrent } if *torrent == ih),
        Duration::from_secs(15),
    )
    .await
    .expect("SeedLimitReached");
    // Clear the limits and wait a few status ticks.
    let ticks = seed.status_ticks().await;
    seeder.set_seed_limits(SeedLimits::new(None, None)).unwrap();
    assert!(
        ticks_reach(&seed, ticks + 3, T).await,
        "no status ticks after the clear"
    );
    let st = seed.status();
    assert!(matches!(st.state, TorrentState::Paused), "{st:?}");
    assert!(!st.auto_managed, "{st:?}");
    leecher.shutdown().await;
    seeder.shutdown().await;
}

/// `seed_limits` reads back what was set, on `Settings` and on a session.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn seed_limits_reads_back_what_was_set() {
    let mut settings = test_settings();
    settings.set_seed_limits(SeedLimits::new(Some(1.5), Some(Duration::from_secs(10))));
    assert_eq!(
        settings.seed_limits(),
        SeedLimits::new(Some(1.5), Some(Duration::from_secs(10)))
    );
    let s = Session::new(settings).await.unwrap();
    assert_eq!(
        s.seed_limits(),
        SeedLimits::new(Some(1.5), Some(Duration::from_secs(10)))
    );
    let limits = SeedLimits::new(Some(2.5), Some(Duration::from_secs(20)));
    s.set_seed_limits(limits).unwrap();
    assert_eq!(s.seed_limits(), limits);
    s.shutdown().await;
}
