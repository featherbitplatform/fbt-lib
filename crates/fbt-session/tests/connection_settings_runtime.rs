//! Connection limits, encryption and PEX at runtime: a running session's
//! `max_peers_global`, `max_peers_per_torrent`, `encryption` and
//! `pex_enabled` change with `Session::set_connection_settings`, read back
//! with `Session::connection_settings`.

mod support;

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use fbt_metainfo::Metainfo;
use fbt_session::storage::MemStorage;
use fbt_session::{
    AddTorrent, ConnectionSettings, DisconnectReason, EncryptionPolicy, Event, EventMask,
    EventStream, Session, Settings, TorrentHandle, TorrentState,
};
use support::*;

const T: Duration = Duration::from_secs(30);
/// The PEX interval the tests shorten the setting to: the "off" window
/// waits 2 of these.
const PEX_INTERVAL: Duration = Duration::from_millis(500);

fn settings() -> Settings {
    let mut s = test_settings();
    s.rechoke_interval = Duration::from_secs(1);
    s.peer_retry_delay = Duration::from_millis(200);
    s.pex_interval = PEX_INTERVAL;
    s
}

/// A small torrent of random data under `name` (a unique name: a unique
/// info hash).
fn torrent(name: &str) -> (Metainfo, Vec<u8>) {
    make_torrent(&[(name, 100_000)], 16_384)
}

/// A session seeding `m` from slow memory (the leechers stay unfinished for
/// seconds), waited until it seeds.
async fn seed_session(s: Settings, m: &Metainfo, payload: &[u8]) -> (Session, TorrentHandle) {
    seed_session_with(s, m, payload, Duration::from_millis(700)).await
}

async fn seed_session_with(
    s: Settings,
    m: &Metainfo,
    payload: &[u8],
    delay: Duration,
) -> (Session, TorrentHandle) {
    let session = Session::new(s).await.unwrap();
    let mut p = AddTorrent::new(m.clone(), PathBuf::from("unused"));
    p.storage = Some(Arc::new(SlowStorage::new(payload.to_vec(), delay)));
    let h = session.add_torrent(p).await.unwrap();
    assert!(wait_state(&h, |s| *s == TorrentState::Seeding, T).await);
    (session, h)
}

/// A session leeching `m` into memory storage.
async fn leech_session(
    s: Settings,
    m: &Metainfo,
    payload: &[u8],
) -> (Session, TorrentHandle, EventStream, tempfile::TempDir) {
    let session = Session::new(s).await.unwrap();
    let ev = session.subscribe(EventMask::PEER | EventMask::STATUS);
    let dir = tempfile::tempdir().unwrap();
    let mut p = AddTorrent::new(m.clone(), dir.path().to_path_buf());
    p.storage = Some(Arc::new(MemStorage::new(payload.len() as u64)));
    let h = session.add_torrent(p).await.unwrap();
    (session, h, ev, dir)
}

/// Lowering the global limit closes the excess peers, reported with
/// `SettingsChanged`; a torrent that is already within the limit is left
/// alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lowering_the_global_limit_closes_the_extra_peers() {
    let (m, payload) = torrent("a");
    let (seeder, seed) = seed_session(settings(), &m, &payload).await;
    let mut ev = seeder.subscribe(EventMask::PEER);
    let mut leechers = Vec::new();
    for _ in 0..4 {
        let (s, h, _, _d) = leech_session(settings(), &m, &payload).await;
        h.add_peer(seeder.local_addr()).await.unwrap();
        leechers.push(s);
    }
    assert!(
        wait_until(|| seed.status().num_peers == 4, T).await,
        "the seeder never had 4 peers"
    );
    seeder
        .set_connection_settings(ConnectionSettings::new(
            2,
            50,
            EncryptionPolicy::Preferred,
            true,
        ))
        .await
        .unwrap();
    let mut closed = 0;
    let end = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < end && closed < 2 {
        let remaining = end.saturating_duration_since(tokio::time::Instant::now());
        match next_matching(
            &mut ev,
            |e| matches!(e, Event::PeerDisconnected { .. }),
            remaining,
        )
        .await
        {
            Some(Event::PeerDisconnected {
                reason: DisconnectReason::SettingsChanged,
                ..
            }) => closed += 1,
            Some(_) => {}
            None => break,
        }
    }
    assert_eq!(closed, 2, "expected two peers closed for the limit change");
    assert!(
        wait_until(|| seed.status().num_peers == 2, Duration::from_secs(5)).await,
        "the seeder never settled at 2 peers"
    );
    for s in leechers {
        s.shutdown().await;
    }
    seeder.shutdown().await;
}

/// Raising the global limit admits a peer refused before the change.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn raising_the_limit_admits_new_peers() {
    let mut st = settings();
    st.max_peers_global = 1;
    // A slow retry schedule: the second leecher's retries are spaced far
    // enough that the limit is raised before the attempts are used up.
    st.peer_retry_delay = Duration::from_secs(2);
    let (m, payload) = torrent("a");
    let (seeder, seed) = seed_session(st.clone(), &m, &payload).await;
    let (a, ha, _, _da) = leech_session(st.clone(), &m, &payload).await;
    ha.add_peer(seeder.local_addr()).await.unwrap();
    assert!(
        wait_until(|| seed.status().num_peers == 1, T).await,
        "the first leecher never connected"
    );
    let (b, hb, mut evb, _db) = leech_session(st.clone(), &m, &payload).await;
    // The second leecher is refused: the global limit is 1.
    hb.add_peer(seeder.local_addr()).await.unwrap();
    assert!(
        next_matching(&mut evb, |e| matches!(e, Event::PeerDisconnected { .. }), T)
            .await
            .is_some(),
        "the second leecher was never refused"
    );
    assert!(
        wait_until(|| hb.status().num_peers == 0, Duration::from_secs(5)).await,
        "the second leecher connected before the limit was raised"
    );
    seeder
        .set_connection_settings(ConnectionSettings::new(
            2,
            50,
            EncryptionPolicy::Preferred,
            true,
        ))
        .await
        .unwrap();
    assert!(
        wait_until(|| hb.status().num_peers == 1, Duration::from_secs(5)).await,
        "the second leecher never connected after the limit was raised"
    );
    assert!(
        wait_until(|| seed.status().num_peers == 2, Duration::from_secs(5)).await,
        "the seeder never had 2 peers"
    );
    a.shutdown().await;
    b.shutdown().await;
    seeder.shutdown().await;
}

/// Forcing encryption closes the plaintext peers, reported with
/// `SettingsChanged`; the peer does not come back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn forcing_encryption_closes_plain_text_peers() {
    let mut st = settings();
    st.encryption = EncryptionPolicy::Disabled;
    let (m, payload) = torrent("a");
    let (seeder, seed) = seed_session(st.clone(), &m, &payload).await;
    let (leecher, leech, _, _d) = leech_session(st, &m, &payload).await;
    let mut ev = seeder.subscribe(EventMask::PEER);
    leech.add_peer(seeder.local_addr()).await.unwrap();
    assert!(
        wait_until(|| seed.status().num_peers == 1, T).await,
        "the leecher never connected"
    );
    seeder
        .set_connection_settings(ConnectionSettings::new(
            200,
            50,
            EncryptionPolicy::Forced,
            true,
        ))
        .await
        .unwrap();
    let e = next_matching(
        &mut ev,
        |e| {
            matches!(
                e,
                Event::PeerDisconnected {
                    reason: DisconnectReason::SettingsChanged,
                    ..
                }
            )
        },
        Duration::from_secs(5),
    )
    .await
    .expect("no PeerDisconnected with SettingsChanged");
    let _ = e;
    assert!(
        wait_until(|| seed.status().num_peers == 0, Duration::from_secs(5)).await,
        "the peer is still connected after the forced change"
    );
    let again = next_matching(
        &mut ev,
        |e| matches!(e, Event::PeerConnected { .. }),
        Duration::from_secs(5),
    )
    .await;
    assert!(again.is_none(), "the peer came back: {again:?}");
    leecher.shutdown().await;
    seeder.shutdown().await;
}

/// Turning PEX off stops the exchange: with A's PEX off for 2 PEX intervals
/// (the interval shortened through the `pex_interval` test knob), B never
/// connects to C; turning it on resumes the exchange.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn turning_pex_off_stops_peer_exchange() {
    // A big enough torrent that the leechers stay unfinished for the whole
    // test: once finished they would part from the seed (BEP 21).
    let (m, payload) = make_torrent(&[("a", 400_000)], 16_384);

    // Positive control: with PEX on, B learns about C through A and connects.
    let (a0, _ha0) = seed_session_with(settings(), &m, &payload, Duration::from_millis(200)).await;
    let (b0, hb0, _, _db0) = leech_session(settings(), &m, &payload).await;
    hb0.add_peer(a0.local_addr()).await.unwrap();
    let (c0, hc0, _, _dc0) = leech_session(settings(), &m, &payload).await;
    hc0.add_peer(a0.local_addr()).await.unwrap();
    assert!(
        wait_until(|| hb0.status().num_peers == 2, T).await,
        "positive control: B never learned about C with PEX on"
    );
    b0.shutdown().await;
    c0.shutdown().await;
    a0.shutdown().await;

    // Main flow: A built with PEX on; B connects; PEX is turned off at
    // runtime; C connects; two PEX intervals pass with B still on 1 peer;
    // PEX is turned on; B learns about C. A's connections made while PEX is
    // off keep their handshake, so the exchange must come from the
    // connection that predates the switch, not from C's.
    let (a, _ha) = seed_session_with(settings(), &m, &payload, Duration::from_millis(200)).await;
    let (b, hb, _, _db) = leech_session(settings(), &m, &payload).await;
    hb.add_peer(a.local_addr()).await.unwrap();
    assert!(
        wait_until(|| hb.status().num_peers == 1, T).await,
        "B never connected to A"
    );
    // Turn PEX off at runtime.
    a.set_connection_settings(ConnectionSettings::new(
        200,
        50,
        EncryptionPolicy::Preferred,
        false,
    ))
    .await
    .unwrap();
    let (c, hc, _, _dc) = leech_session(settings(), &m, &payload).await;
    hc.add_peer(a.local_addr()).await.unwrap();
    assert!(
        wait_until(|| hc.status().num_peers == 1, T).await,
        "C never connected to A"
    );
    // Two PEX intervals (the interval shortened through the `pex_interval`
    // knob): B must not learn about C while A's PEX is off.
    tokio::time::sleep(PEX_INTERVAL * 2).await;
    assert!(
        hb.status().num_peers == 1,
        "B learned about C while PEX was off"
    );
    // Turn PEX on at runtime.
    a.set_connection_settings(ConnectionSettings::new(
        200,
        50,
        EncryptionPolicy::Preferred,
        true,
    ))
    .await
    .unwrap();
    assert!(
        wait_until(|| hb.status().num_peers == 2, T).await,
        "B never learned about C after PEX was turned on"
    );
    b.shutdown().await;
    c.shutdown().await;
    a.shutdown().await;
}

/// 50 alternating `add_torrent` and `set_connection_settings` calls from two
/// tasks finish without error inside 20 s (a torrent added while a change is
/// in progress sees the new value). Thirty-two worker threads, not four: a
/// change that holds the connection lock across an await blocks every actor
/// thread on it (25 torrents, one actor each), and the main task needs a
/// free thread to drive the 20 s timeout — otherwise the bound cannot fire
/// and the test hangs instead of failing.
#[tokio::test(flavor = "multi_thread", worker_threads = 32)]
async fn connection_settings_changed_while_torrents_are_added() {
    let session = Session::new(settings()).await.unwrap();
    let task_a = async {
        for i in 0..25 {
            if i % 2 == 0 {
                let name = format!("a{i}");
                let (m, payload) = torrent(&name);
                let mut p = AddTorrent::new(m, PathBuf::from("unused"));
                p.storage = Some(Arc::new(MemStorage::new(payload.len() as u64)));
                session.add_torrent(p).await.unwrap();
            } else {
                let c = ConnectionSettings::new(
                    2 + (i % 3),
                    50,
                    EncryptionPolicy::Preferred,
                    i % 4 == 0,
                );
                session.set_connection_settings(c).await.unwrap();
            }
        }
    };
    let task_b = async {
        for i in 0..25 {
            if i % 2 == 0 {
                let c = ConnectionSettings::new(
                    3 + (i % 2),
                    50,
                    EncryptionPolicy::Preferred,
                    i % 4 == 1,
                );
                session.set_connection_settings(c).await.unwrap();
            } else {
                let name = format!("b{i}");
                let (m, payload) = torrent(&name);
                let mut p = AddTorrent::new(m, PathBuf::from("unused"));
                p.storage = Some(Arc::new(MemStorage::new(payload.len() as u64)));
                session.add_torrent(p).await.unwrap();
            }
        }
    };
    let r = tokio::time::timeout(Duration::from_secs(20), async {
        let (a, b) = tokio::join!(task_a, task_b);
        let _ = (a, b);
    })
    .await;
    assert!(r.is_ok(), "the two tasks did not finish within 20 s");
    session.shutdown().await;
}

/// `connection_settings` reads back what was set, on `Settings` and on a session.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn connection_settings_reads_back_what_was_set() {
    let mut settings = settings();
    let c = ConnectionSettings::new(3, 4, EncryptionPolicy::Forced, false);
    settings.set_connection(c);
    assert_eq!(settings.connection(), c);
    let s = Session::new(settings).await.unwrap();
    assert_eq!(s.connection_settings(), c);
    let c = ConnectionSettings::new(5, 6, EncryptionPolicy::Disabled, true);
    s.set_connection_settings(c).await.unwrap();
    assert_eq!(s.connection_settings(), c);
    s.shutdown().await;
}

/// A runtime connection setting that is not workable is refused; the old
/// value stays in effect.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_invalid_connection_setting_is_refused() {
    let s = Session::new(settings()).await.unwrap();
    let old = s.connection_settings();
    let bad = ConnectionSettings::new(0, 10, EncryptionPolicy::Preferred, true);
    let err = s.set_connection_settings(bad).await.unwrap_err();
    assert!(
        matches!(err, fbt_session::SessionError::InvalidSettings(_)),
        "{err:?}"
    );
    assert_eq!(s.connection_settings(), old, "old value changed on refusal");
    s.shutdown().await;
}
