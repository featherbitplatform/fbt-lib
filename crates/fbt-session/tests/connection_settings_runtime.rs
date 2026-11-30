//! Connection limits, encryption and PEX at runtime: a running session's
//! `max_peers_global`, `max_peers_per_torrent`, `encryption` and
//! `pex_enabled` change with `Session::set_connection_settings`, read back
//! with `Session::connection_settings`.

mod support;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use fbt_metainfo::Metainfo;
use fbt_session::storage::MemStorage;
use fbt_session::{
    AddTorrent, ConnectionSettings, DisconnectReason, EncryptionPolicy, Event, EventMask,
    EventStream, PeerSource, Session, Settings, TorrentHandle, TorrentState,
};
use support::*;

/// The PEX interval the tests shorten the setting to: the "off" window
/// waits 4 of these.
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

/// Turning PEX off stops the exchange: with A's PEX off for 4 PEX intervals
/// (the interval shortened through the `pex_interval` test knob), B never
/// connects to C and gets no PEX-found event; turning it on resumes the
/// exchange.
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
    // runtime; C connects; four PEX intervals pass with B still on 1 peer
    // and no PEX-found event; PEX is turned on; B learns about C. A's
    // connections made while PEX is off keep no `ut_pex` in their
    // handshake, so the exchange must come from the connection that
    // predates the switch, not from C's.
    let (a, _ha) = seed_session_with(settings(), &m, &payload, Duration::from_millis(200)).await;
    let (b, hb, _, _db) = leech_session(settings(), &m, &payload).await;
    hb.add_peer(a.local_addr()).await.unwrap();
    assert!(
        wait_until(|| hb.status().num_peers == 1, T).await,
        "B never connected to A"
    );
    a.set_connection_settings(ConnectionSettings::new(
        200,
        50,
        EncryptionPolicy::Preferred,
        false,
    ))
    .await
    .unwrap();
    // Subscribed once PEX is off: every PEX-found event B gets from here
    // on would come from a message A sent while PEX is off.
    let mut evb = b.subscribe(EventMask::PEER);
    let (c, hc, _, _dc) = leech_session(settings(), &m, &payload).await;
    hc.add_peer(a.local_addr()).await.unwrap();
    assert!(
        wait_until(|| hc.status().num_peers == 1, T).await,
        "C never connected to A"
    );
    // Four PEX intervals (the interval shortened through the `pex_interval`
    // knob): B must not learn about C while A's PEX is off.
    let found = pex_counts_within(&mut evb, PEX_INTERVAL * 4).await;
    assert!(
        found.is_empty(),
        "B got PEX-found events while PEX was off: {found:?}"
    );
    assert_eq!(
        hb.status().num_peers,
        1,
        "B learned about C while PEX was off"
    );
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

/// Every `PeersFound { source: Pex }` count arriving within `d`.
async fn pex_counts_within(ev: &mut EventStream, d: Duration) -> Vec<usize> {
    let mut out = Vec::new();
    let end = tokio::time::Instant::now() + d;
    while let Ok(Some(e)) = tokio::time::timeout_at(end, ev.recv()).await {
        if let Event::PeersFound {
            source: PeerSource::Pex,
            count,
            ..
        } = e
        {
            out.push(count);
        }
    }
    out
}

/// 50 alternating `add_torrent` and `set_connection_settings` calls from
/// two tasks finish without error inside 20 s, and a torrent added while
/// the setters run sees the new value: after the last setter returns with
/// `max_peers_per_torrent = 1`, two leechers dial it and the second is
/// refused. The scenario runs on a `std::thread` with its own runtime and
/// reports through a channel, so the test thread's `recv_timeout` fires
/// even if the scenario blocks every thread of its runtime.
#[test]
fn connection_settings_changed_while_torrents_are_added() {
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            rt.block_on(added_while_changing())
        }));
        let _ = tx.send(result);
    });
    match rx.recv_timeout(Duration::from_secs(20)) {
        Ok(Ok(Ok(()))) => {}
        Ok(Ok(Err(e))) => panic!("the scenario failed: {e}"),
        Ok(Err(_)) => panic!("the scenario panicked"),
        Err(_) => panic!("the scenario did not finish within 20 s"),
    }
}

async fn added_while_changing() -> Result<(), String> {
    let session = Session::new(settings()).await.map_err(|e| e.to_string())?;
    // T: added while the setters run. Its reads are fast for the check and
    // slow once it seeds (5 s each, longer than the whole window below, as
    // reads run in parallel), so the first leecher stays unfinished (a
    // finished one would part from the seed and free the slot).
    let (tm, tpayload) = make_torrent(&[("t", 400_000)], 16_384);
    let slow = Arc::new(AtomicBool::new(false));
    let task_a = async {
        for i in 0..25usize {
            if i % 2 == 0 {
                add_empty(&session, &format!("a{i}")).await?;
            } else {
                let c = ConnectionSettings::new(
                    2 + (i % 3),
                    50,
                    EncryptionPolicy::Preferred,
                    i % 4 == 1,
                );
                session
                    .set_connection_settings(c)
                    .await
                    .map_err(|e| e.to_string())?;
            }
        }
        Ok::<(), String>(())
    };
    let task_b = async {
        let mut t = None;
        for i in 0..25usize {
            if i % 2 == 0 {
                let c = ConnectionSettings::new(
                    3 + (i % 2),
                    50,
                    EncryptionPolicy::Preferred,
                    i % 4 == 0,
                );
                session
                    .set_connection_settings(c)
                    .await
                    .map_err(|e| e.to_string())?;
            } else if i == 5 {
                let mut p = AddTorrent::new(tm.clone(), PathBuf::from("unused"));
                p.storage = Some(Arc::new(ToggleStorage::new(
                    tpayload.clone(),
                    Duration::from_secs(5),
                    Arc::clone(&slow),
                )));
                t = Some(session.add_torrent(p).await.map_err(|e| e.to_string())?);
            } else {
                add_empty(&session, &format!("b{i}")).await?;
            }
        }
        t.ok_or_else(|| "T was never added".to_owned())
    };
    let (a, t) = tokio::join!(task_a, task_b);
    a?;
    let t = t?;
    session
        .set_connection_settings(ConnectionSettings::new(
            200,
            1,
            EncryptionPolicy::Preferred,
            true,
        ))
        .await
        .map_err(|e| e.to_string())?;
    if !wait_state(&t, |s| *s == TorrentState::Seeding, Duration::from_secs(10)).await {
        return Err("T never seeded".to_owned());
    }
    slow.store(true, Ordering::SeqCst);
    let (l1, h1, _, _d1) = leech_session(settings(), &tm, &tpayload).await;
    let (l2, h2, _, _d2) = leech_session(settings(), &tm, &tpayload).await;
    h1.add_peer(session.local_addr())
        .await
        .map_err(|e| e.to_string())?;
    if !wait_until(|| t.status().num_peers == 1, Duration::from_secs(5)).await {
        return Err("the first leecher never connected to T".to_owned());
    }
    h2.add_peer(session.local_addr())
        .await
        .map_err(|e| e.to_string())?;
    // 2 s after the second dial (the first attempt and its retries at the
    // 200 ms `peer_retry_delay`), T never had two peers.
    if wait_until(|| t.status().num_peers >= 2, Duration::from_secs(2)).await {
        return Err("T admitted a second peer over max_peers_per_torrent = 1".to_owned());
    }
    if h1.status().num_peers != 1 {
        return Err("the first leecher lost T during the window".to_owned());
    }
    l1.shutdown().await;
    l2.shutdown().await;
    session.shutdown().await;
    Ok(())
}

/// Adds an empty torrent named `name` (a unique info hash) from memory.
async fn add_empty(session: &Session, name: &str) -> Result<(), String> {
    let (m, payload) = torrent(name);
    let mut p = AddTorrent::new(m, PathBuf::from("unused"));
    p.storage = Some(Arc::new(MemStorage::new(payload.len() as u64)));
    session.add_torrent(p).await.map_err(|e| e.to_string())?;
    Ok(())
}

/// Waits up to `d` for `n` `PeerDisconnected` events with
/// `SettingsChanged`; returns their addresses (fewer on a timeout).
async fn settings_changed_closes(ev: &mut EventStream, n: usize, d: Duration) -> Vec<SocketAddr> {
    let mut out = Vec::new();
    let end = tokio::time::Instant::now() + d;
    while out.len() < n {
        let remaining = end.saturating_duration_since(tokio::time::Instant::now());
        match next_matching(
            ev,
            |e| {
                matches!(
                    e,
                    Event::PeerDisconnected {
                        reason: DisconnectReason::SettingsChanged,
                        ..
                    }
                )
            },
            remaining,
        )
        .await
        {
            Some(Event::PeerDisconnected { addr, .. }) => out.push(addr),
            _ => break,
        }
    }
    out
}

/// Reads `ev` until `n` `PeerDisconnected` events with `SettingsChanged`
/// arrived or `d` passed: the addresses closed, and the addresses of every
/// `PeerConnected` seen on the way.
async fn closes_and_connects(
    ev: &mut EventStream,
    n: usize,
    d: Duration,
) -> (Vec<SocketAddr>, Vec<SocketAddr>) {
    let mut closed = Vec::new();
    let mut connected = Vec::new();
    let end = tokio::time::Instant::now() + d;
    while closed.len() < n {
        match tokio::time::timeout_at(end, ev.recv()).await {
            Ok(Some(Event::PeerDisconnected {
                addr,
                reason: DisconnectReason::SettingsChanged,
                ..
            })) => closed.push(addr),
            Ok(Some(Event::PeerConnected { addr, .. })) => connected.push(addr),
            Ok(Some(_)) => {}
            _ => break,
        }
    }
    (closed, connected)
}

/// Lowering the per-torrent limit closes the extra peers of a torrent,
/// reported with `SettingsChanged`, though the global limit has room.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lowering_the_per_torrent_limit_closes_the_extra_peers() {
    let (m, payload) = torrent("a");
    let (seeder, seed) = seed_session(settings(), &m, &payload).await;
    let mut ev = seeder.subscribe(EventMask::PEER);
    let mut leechers = Vec::new();
    for _ in 0..3 {
        let (s, h, _, d) = leech_session(settings(), &m, &payload).await;
        h.add_peer(seeder.local_addr()).await.unwrap();
        leechers.push((s, d));
    }
    assert!(
        wait_until(|| seed.status().num_peers == 3, T).await,
        "the seeder never had 3 peers"
    );
    seeder
        .set_connection_settings(ConnectionSettings::new(
            200,
            1,
            EncryptionPolicy::Preferred,
            true,
        ))
        .await
        .unwrap();
    let closed = settings_changed_closes(&mut ev, 2, Duration::from_secs(5)).await;
    assert_eq!(closed.len(), 2, "expected two peers closed: {closed:?}");
    assert!(
        wait_until(|| seed.status().num_peers == 1, Duration::from_secs(5)).await,
        "the seeder never settled at 1 peer"
    );
    for (s, _d) in leechers {
        s.shutdown().await;
    }
    seeder.shutdown().await;
}

/// A downloading torrent connected to one seed and to two peers that are
/// not seeds: after its limit drops to 1 the seed is the peer that stays,
/// although it connected last (most recent would go first among equals).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lowered_limit_closes_non_seeds_before_the_only_seed() {
    // PEX off everywhere: the downloader's peers are exactly the three it
    // dials.
    let mut st = settings();
    st.pex_enabled = false;
    let (m, payload) = make_torrent(&[("a", 400_000)], 16_384);
    let (seeder, _seed) = seed_session(st.clone(), &m, &payload).await;
    let (n1, _hn1, _, _dn1) = leech_session(st.clone(), &m, &payload).await;
    let (n2, _hn2, _, _dn2) = leech_session(st.clone(), &m, &payload).await;
    let (l, hl, mut ev, _dl) = leech_session(st.clone(), &m, &payload).await;
    hl.add_peer(n1.local_addr()).await.unwrap();
    hl.add_peer(n2.local_addr()).await.unwrap();
    assert!(
        wait_until(|| hl.status().num_peers == 2, T).await,
        "the downloader never connected to the two non-seeds"
    );
    hl.add_peer(seeder.local_addr()).await.unwrap();
    assert!(
        wait_until(
            || {
                let s = hl.status();
                s.num_peers == 3 && s.num_seeds == 1
            },
            T
        )
        .await,
        "the downloader never saw the seed among its 3 peers"
    );
    assert_eq!(hl.status().state, TorrentState::Downloading);
    l.set_connection_settings(ConnectionSettings::new(
        200,
        1,
        EncryptionPolicy::Preferred,
        false,
    ))
    .await
    .unwrap();
    let closed = settings_changed_closes(&mut ev, 2, Duration::from_secs(5)).await;
    assert_eq!(closed.len(), 2, "expected two peers closed: {closed:?}");
    assert!(
        !closed.contains(&seeder.local_addr()),
        "the only seed was closed: {closed:?}"
    );
    assert!(
        wait_until(
            || {
                let s = hl.status();
                s.num_peers == 1 && s.num_seeds == 1
            },
            Duration::from_secs(5)
        )
        .await,
        "the seed is not the peer that stayed"
    );
    l.shutdown().await;
    n1.shutdown().await;
    n2.shutdown().await;
    seeder.shutdown().await;
}

/// Disabling encryption closes the encrypted peers, reported with
/// `SettingsChanged`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn disabling_encryption_closes_encrypted_peers() {
    let mut st = settings();
    st.encryption = EncryptionPolicy::Forced;
    let (m, payload) = torrent("a");
    let (seeder, seed) = seed_session(st.clone(), &m, &payload).await;
    let (leecher, leech, _, _d) = leech_session(st, &m, &payload).await;
    let mut ev = seeder.subscribe(EventMask::PEER);
    leech.add_peer(seeder.local_addr()).await.unwrap();
    let connected = next_matching(&mut ev, |e| matches!(e, Event::PeerConnected { .. }), T).await;
    assert!(
        matches!(
            connected,
            Some(Event::PeerConnected {
                encrypted: true,
                ..
            })
        ),
        "the leecher never connected encrypted: {connected:?}"
    );
    seeder
        .set_connection_settings(ConnectionSettings::new(
            200,
            50,
            EncryptionPolicy::Disabled,
            true,
        ))
        .await
        .unwrap();
    let closed = settings_changed_closes(&mut ev, 1, Duration::from_secs(5)).await;
    assert_eq!(closed.len(), 1, "the encrypted peer was not closed");
    assert!(
        wait_until(|| seed.status().num_peers == 0, Duration::from_secs(5)).await,
        "the encrypted peer is still connected"
    );
    leecher.shutdown().await;
    seeder.shutdown().await;
}

/// A change under the `Preferred` policy closes nobody: a plain-text peer
/// and an encrypted peer both stay, with no `PeerDisconnected` over 2 s.
/// (The seeder runs `Preferred` already, as it must to hold both kinds of
/// peer; the change raises a limit, so the command does reach the torrent,
/// which then applies the policy in effect, `Preferred`.)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn preferred_encryption_closes_nobody() {
    let (m, payload) = torrent("a");
    let (seeder, seed) = seed_session(settings(), &m, &payload).await;
    let mut ev = seeder.subscribe(EventMask::PEER);
    let mut plain = settings();
    plain.encryption = EncryptionPolicy::Disabled;
    let mut forced = settings();
    forced.encryption = EncryptionPolicy::Forced;
    let (p, hp, _, _dp) = leech_session(plain, &m, &payload).await;
    let (f, hf, _, _df) = leech_session(forced, &m, &payload).await;
    hp.add_peer(seeder.local_addr()).await.unwrap();
    hf.add_peer(seeder.local_addr()).await.unwrap();
    let mut kinds = Vec::new();
    while kinds.len() < 2 {
        match next_matching(&mut ev, |e| matches!(e, Event::PeerConnected { .. }), T).await {
            Some(Event::PeerConnected { encrypted, .. }) => kinds.push(encrypted),
            other => panic!("the two leechers never connected: {other:?}"),
        }
    }
    kinds.sort_unstable();
    assert_eq!(kinds, vec![false, true], "one plain and one encrypted peer");
    seeder
        .set_connection_settings(ConnectionSettings::new(
            300,
            60,
            EncryptionPolicy::Preferred,
            true,
        ))
        .await
        .unwrap();
    let closed = next_matching(
        &mut ev,
        |e| matches!(e, Event::PeerDisconnected { .. }),
        Duration::from_secs(2),
    )
    .await;
    assert!(closed.is_none(), "a peer was closed: {closed:?}");
    assert_eq!(seed.status().num_peers, 2);
    p.shutdown().await;
    f.shutdown().await;
    seeder.shutdown().await;
}

/// A scripted remote on TCP that answers a plain-text dial's handshake
/// only once released, so the dial stays in its handshake for as long as
/// the test wants. `ready` fires once the dialler's handshake is read;
/// `closed` once the dialler closes the connection after the answer.
struct HeldPeer {
    addr: SocketAddr,
    ready: tokio::sync::oneshot::Receiver<()>,
    release: tokio::sync::oneshot::Sender<()>,
    closed: tokio::sync::oneshot::Receiver<()>,
}

async fn held_peer(id: u8) -> HeldPeer {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (ready_tx, ready) = tokio::sync::oneshot::channel();
    let (release, release_rx) = tokio::sync::oneshot::channel::<()>();
    let (closed_tx, closed) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let Ok((mut stream, _)) = listener.accept().await else {
            return;
        };
        let Ok(theirs) = fbt_wire::read_handshake(&mut stream).await else {
            return;
        };
        let _ = ready_tx.send(());
        if release_rx.await.is_err() {
            return;
        }
        let ours = fbt_wire::Handshake {
            reserved: fbt_wire::Reserved::default(),
            info_hash: theirs.info_hash,
            peer_id: fbt_core::PeerId([id; 20]),
        };
        if fbt_wire::write_handshake(&mut stream, &ours).await.is_err() {
            let _ = closed_tx.send(());
            return;
        }
        // Reads until the dialler closes.
        let mut buf = [0u8; 4096];
        loop {
            match tokio::io::AsyncReadExt::read(&mut stream, &mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(_) => {}
            }
        }
        let _ = closed_tx.send(());
    });
    HeldPeer {
        addr,
        ready,
        release,
        closed,
    }
}

/// A downloader dialling over TCP in plain text, connected to a seed.
async fn downloader_with_seed(
    m: &Metainfo,
    payload: &[u8],
) -> (
    Session,
    Session,
    TorrentHandle,
    EventStream,
    tempfile::TempDir,
) {
    let mut st = dial_tcp(settings());
    st.encryption = EncryptionPolicy::Disabled;
    st.pex_enabled = false;
    let (seeder, _seed) = seed_session(st.clone(), m, payload).await;
    let (l, hl, ev, dl) = leech_session(st, m, payload).await;
    hl.add_peer(seeder.local_addr()).await.unwrap();
    assert!(
        wait_until(|| hl.status().num_peers == 1, T).await,
        "the downloader never connected to the seed"
    );
    (seeder, l, hl, ev, dl)
}

/// Three dials still in their handshake when the global limit drops to 1
/// are closed first (the connected seed stays), and when the remotes
/// answer afterwards none of them becomes a peer: the torrent stays at one
/// peer over a 2 s window, and each remote sees its connection closed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lowered_limit_holds_against_dials_in_flight() {
    let (m, payload) = make_torrent(&[("a", 400_000)], 16_384);
    let (seeder, l, hl, mut ev, _dl) = downloader_with_seed(&m, &payload).await;
    let mut held = Vec::new();
    for id in 1..=3 {
        let h = held_peer(id).await;
        hl.add_peer(h.addr).await.unwrap();
        held.push(h);
    }
    let mut releases = Vec::new();
    let mut closes = Vec::new();
    let mut addrs = Vec::new();
    for h in held {
        tokio::time::timeout(T, h.ready)
            .await
            .expect("the dial never reached its handshake")
            .unwrap();
        releases.push(h.release);
        closes.push(h.closed);
        addrs.push(h.addr);
    }
    l.set_connection_settings(ConnectionSettings::new(
        1,
        50,
        EncryptionPolicy::Disabled,
        false,
    ))
    .await
    .unwrap();
    // The handshakes complete only now, after the setter returned.
    for r in releases {
        let _ = r.send(());
    }
    assert!(
        !wait_until(|| hl.status().num_peers > 1, Duration::from_secs(2)).await,
        "a dial in flight became a peer over the lowered limit"
    );
    assert_eq!(hl.status().num_peers, 1, "the seed did not stay");
    let (mut closed, connected) = closes_and_connects(&mut ev, 3, Duration::from_secs(5)).await;
    closed.sort_unstable();
    addrs.sort_unstable();
    assert_eq!(closed, addrs, "the three dials were not the ones closed");
    // Refused before their handshake ended: never reported as connected.
    let refused_connected: Vec<_> = connected.iter().filter(|a| addrs.contains(a)).collect();
    assert!(
        refused_connected.is_empty(),
        "a refused dial was reported connected: {refused_connected:?}"
    );
    for c in closes {
        tokio::time::timeout(Duration::from_secs(5), c)
            .await
            .expect("a remote's connection was never closed")
            .unwrap();
    }
    l.shutdown().await;
    seeder.shutdown().await;
}

/// A plain-text dial still in its handshake when the policy moves to
/// `Forced` is closed when the handshake ends, reported with
/// `SettingsChanged`, and never becomes a peer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_handshake_in_flight_follows_the_new_encryption_policy() {
    let mut st = dial_tcp(settings());
    st.encryption = EncryptionPolicy::Disabled;
    let (m, payload) = torrent("a");
    let (l, hl, mut ev, _dl) = leech_session(st, &m, &payload).await;
    let h = held_peer(1).await;
    hl.add_peer(h.addr).await.unwrap();
    tokio::time::timeout(T, h.ready)
        .await
        .expect("the dial never reached its handshake")
        .unwrap();
    l.set_connection_settings(ConnectionSettings::new(
        200,
        50,
        EncryptionPolicy::Forced,
        true,
    ))
    .await
    .unwrap();
    let _ = h.release.send(());
    let closed = settings_changed_closes(&mut ev, 1, Duration::from_secs(5)).await;
    assert_eq!(closed, vec![h.addr], "the plain-text dial was not closed");
    assert_eq!(hl.status().num_peers, 0);
    tokio::time::timeout(Duration::from_secs(5), h.closed)
        .await
        .expect("the remote's connection was never closed")
        .unwrap();
    l.shutdown().await;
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
    // A setter on a shutting-down session is refused, as
    // `set_network_settings` is.
    let err = s.set_connection_settings(c).await.unwrap_err();
    assert!(
        matches!(err, fbt_session::SessionError::Shutdown),
        "{err:?}"
    );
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
