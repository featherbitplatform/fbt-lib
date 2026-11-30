//! Listen addresses at runtime: a running session's `listen_addrs` changes
//! through `Session::set_network_settings`. The new addresses are bound
//! first and strictly, so a change that cannot bind leaves everything as it
//! was; a change that binds moves the listeners, the UDP side and the
//! announced port, and keeps connected TCP peers. Everything listens on
//! loopback; a port "in use" is one the test holds itself.

mod support;

#[path = "../../fbt-net/tests/support/fake_socks5.rs"]
mod fake_socks5;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use fake_socks5::{FakeSocks5, Script};
use fbt_metainfo::Metainfo;
use fbt_session::storage::{MemStorage, Storage};
use fbt_session::{
    AddTorrent, DisconnectReason, Event, EventMask, EventStream, ProxyConfig, ProxyKind,
    ProxyState, RateLimit, Session, SessionError, Settings, TorrentHandle, TorrentState,
};
use support::*;
use tokio::net::{TcpListener, TcpStream, UdpSocket};

/// How long a test watches for an event that must not come.
const QUIET: Duration = Duration::from_secs(1);

/// How long a test waits for the disconnect or announce a change causes
/// (well under [`T`], so a missing one fails fast).
const SOON: Duration = Duration::from_secs(10);

fn settings() -> Settings {
    let mut s = test_settings();
    s.rechoke_interval = Duration::from_secs(1);
    s.peer_retry_delay = Duration::from_millis(200);
    s
}

/// `st` with a byte-per-second limit applied to loopback peers: the
/// download cannot finish while the test watches, so no BEP 21 upload-only
/// disconnect is mistaken for one the change caused.
fn slow(mut st: Settings) -> Settings {
    st.rate_limit = RateLimit::new(1, 1);
    st.rate_limit_local_peers = true;
    st
}

/// `st` over TCP alone, both ways.
fn tcp_only(mut st: Settings) -> Settings {
    st.enable_incoming_utp = false;
    st.enable_outgoing_utp = false;
    st
}

fn loopback(port: u16) -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], port))
}

fn proxy(kind: ProxyKind, addr: SocketAddr) -> ProxyConfig {
    let mut p = ProxyConfig::default();
    p.kind = kind;
    p.host = addr.ip().to_string();
    p.port = addr.port();
    p
}

fn torrent() -> (Metainfo, Vec<u8>) {
    make_torrent(&[("a", 200_000), ("b", 12_345)], 16_384)
}

/// A loopback port taken for TCP and UDP both, by the test: the sockets
/// hold it until they are dropped. The OS picks the TCP port; a UDP bind
/// that fails on it (another socket has that UDP port) tries another.
async fn take_port() -> (SocketAddr, TcpListener, UdpSocket) {
    for _ in 0..50 {
        let tcp = TcpListener::bind(loopback(0)).await.unwrap();
        let addr = tcp.local_addr().unwrap();
        if let Ok(udp) = UdpSocket::bind(addr).await {
            return (addr, tcp, udp);
        }
    }
    panic!("no loopback port free for TCP and UDP both");
}

/// A session started on an explicit loopback port (so that a later change
/// to `127.0.0.1:0` is a change of the configured value). The port is one
/// the test took and let go of just before; should another program grab it
/// in between, the session reports it and another port is tried.
async fn session_on_own_port(st: Settings) -> Session {
    session_on_own_port_and(st, &[]).await
}

/// [`session_on_own_port`] whose listen list goes on with `failing`,
/// addresses that cannot bind on this host: they must all show up in
/// `listen_errors`, and nothing else may.
async fn session_on_own_port_and(mut st: Settings, failing: &[SocketAddr]) -> Session {
    for _ in 0..20 {
        let (addr, tcp, udp) = take_port().await;
        drop((tcp, udp));
        st.listen_addrs = std::iter::once(addr)
            .chain(failing.iter().copied())
            .collect();
        let Ok(s) = Session::new(st.clone()).await else {
            continue;
        };
        let errors: Vec<SocketAddr> = s.listen_errors().iter().map(|e| e.addr).collect();
        if errors == failing && s.local_addrs() == vec![addr] {
            return s;
        }
        s.shutdown().await;
    }
    panic!("could not start a session on a port of its own");
}

/// A seeding session of `m`, started on its own explicit port.
async fn seeder(st: Settings, m: &Metainfo, payload: &[u8]) -> (Session, TorrentHandle) {
    let s = session_on_own_port(st).await;
    let mut p = AddTorrent::new(m.clone(), PathBuf::from("unused"));
    p.storage = Some(Arc::new(MemStorage::from_bytes(payload.to_vec())));
    let h = s.add_torrent(p).await.unwrap();
    assert!(wait_state(&h, |s| *s == TorrentState::Seeding, T).await);
    (s, h)
}

struct Leecher {
    session: Session,
    handle: TorrentHandle,
    events: EventStream,
    storage: Arc<MemStorage>,
}

async fn leecher(st: Settings, m: &Metainfo, len: usize) -> Leecher {
    let session = Session::new(st).await.unwrap();
    let events = session.subscribe(EventMask::ALL);
    let storage = Arc::new(MemStorage::new(len as u64));
    let mut p = AddTorrent::new(m.clone(), PathBuf::from("unused"));
    p.storage = Some(storage.clone());
    let handle = session.add_torrent(p).await.unwrap();
    Leecher {
        session,
        handle,
        events,
        storage,
    }
}

impl Leecher {
    async fn finish(&self, payload: &[u8]) {
        assert!(
            wait_state(&self.handle, |s| *s == TorrentState::Seeding, T).await,
            "download did not finish"
        );
        let mut got = vec![0u8; payload.len()];
        self.storage.read(0, &mut got).unwrap();
        assert!(got == payload, "data differs");
    }
}

fn is_connected(e: &Event) -> bool {
    matches!(e, Event::PeerConnected { .. })
}

fn is_disconnected(e: &Event) -> bool {
    matches!(e, Event::PeerDisconnected { .. })
}

/// `net` with `listen_addrs` replaced.
fn with_listen(s: &Session, addrs: Vec<SocketAddr>) -> fbt_session::NetworkSettings {
    let mut net = s.network_settings();
    net.listen_addrs = addrs;
    net
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_listen_port_changes_at_runtime_and_peers_connect_on_the_new_one() {
    let (m, payload) = torrent();
    let (seed, _) = seeder(settings(), &m, &payload).await;
    let old = seed.local_addr();

    // From the seeder's own explicit port to another `127.0.0.1:0`.
    let net = with_listen(&seed, vec![loopback(0)]);
    seed.set_network_settings(net).await.unwrap();
    let new = seed.local_addr();
    assert_ne!(new, old, "the listen address did not change");
    assert_eq!(new.ip(), old.ip());
    assert_ne!(new.port(), 0);
    assert_eq!(
        seed.network_settings().listen_addrs,
        vec![loopback(0)],
        "network_settings() does not report the addresses asked for"
    );
    assert!(
        seed.listen_errors().is_empty(),
        "{:?}",
        seed.listen_errors()
    );

    // Session B connects to the new address (uTP first, as by default, so
    // the new UDP socket carries it) and downloads.
    let l = leecher(settings(), &m, payload.len()).await;
    l.handle.add_peer(new).await.unwrap();
    l.finish(&payload).await;

    // The old listener is gone.
    assert!(
        TcpStream::connect(old).await.is_err(),
        "the old address still accepts"
    );
    l.session.shutdown().await;
    seed.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_port_in_use_is_refused_and_the_old_one_keeps_listening() {
    let (m, payload) = torrent();
    let st = slow(settings());
    let (seed, _) = seeder(st.clone(), &m, &payload).await;
    let mut seed_events = seed.subscribe(EventMask::ALL);
    let mut l = leecher(st, &m, payload.len()).await;
    l.handle.add_peer(seed.local_addr()).await.unwrap();
    assert!(
        next_matching(&mut l.events, is_connected, T)
            .await
            .is_some(),
        "the connection never happened"
    );
    assert!(
        next_matching(&mut seed_events, is_connected, T)
            .await
            .is_some(),
        "the seeder never saw the connection"
    );

    let before = seed.network_settings();
    let addrs = seed.local_addrs();
    let generation = seed.net_generation();
    let state = seed.proxy_state();
    // A port the test holds, TCP and UDP both.
    let (held, _tcp, _udp) = take_port().await;

    // The taken port alone, then after an address that binds: the change
    // is refused as a whole either way, the second one too although its
    // first address alone would have bound.
    for asked in [vec![held], vec![loopback(0), held]] {
        let err = seed
            .set_network_settings(with_listen(&seed, asked.clone()))
            .await
            .expect_err("a change to a port in use succeeded");
        assert!(matches!(err, SessionError::Bind(_)), "{asked:?}: {err:?}");

        // Nothing changed: the sockets, the stored settings, the stack, the
        // proxy state.
        assert_eq!(seed.local_addrs(), addrs, "the sockets changed");
        assert_eq!(seed.network_settings(), before, "the settings changed");
        assert_eq!(seed.net_generation(), generation, "the stack was rebuilt");
        assert_eq!(seed.proxy_state(), state, "the proxy state changed");
    }

    // No peer was closed, on either side.
    assert!(
        next_matching(&mut seed_events, is_disconnected, QUIET)
            .await
            .is_none(),
        "the seeder closed a peer for a refused change"
    );
    assert!(
        next_matching(&mut l.events, is_disconnected, QUIET)
            .await
            .is_none(),
        "the leecher lost its peer to a refused change"
    );
    assert_eq!(l.handle.status().num_peers, 1, "the connected peer is gone");

    // The old address still accepts.
    assert!(
        TcpStream::connect(addrs[0]).await.is_ok(),
        "the old address no longer accepts"
    );
    l.session.shutdown().await;
    seed.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn connected_peers_survive_a_port_change() {
    // TCP only, on both sessions: every rebuild replaces the UDP socket, so
    // a uTP connection cannot survive a port change (that half is
    // `utp_peers_are_closed_with_network_changed_on_a_port_change`). This
    // one shows that a TCP connection does, on the side that moves its
    // listener: the accepted stream is its own socket.
    let (m, payload) = torrent();
    let st = slow(tcp_only(settings()));
    let (seed, sh) = seeder(st.clone(), &m, &payload).await;
    let mut seed_events = seed.subscribe(EventMask::ALL);
    let mut l = leecher(st, &m, payload.len()).await;
    l.handle.add_peer(seed.local_addr()).await.unwrap();
    assert!(
        next_matching(&mut l.events, is_connected, T)
            .await
            .is_some(),
        "the connection never happened"
    );
    assert!(
        next_matching(&mut seed_events, is_connected, T)
            .await
            .is_some(),
        "the seeder never saw the connection"
    );

    let old = seed.local_addr();
    seed.set_network_settings(with_listen(&seed, vec![loopback(0)]))
        .await
        .unwrap();
    assert_ne!(seed.local_addr(), old, "the port did not change");

    assert!(
        next_matching(&mut seed_events, is_disconnected, QUIET)
            .await
            .is_none(),
        "the seeder closed its peer on a port change"
    );
    assert!(
        next_matching(&mut l.events, is_disconnected, QUIET)
            .await
            .is_none(),
        "the leecher lost its peer on a port change"
    );
    assert_eq!(l.handle.status().num_peers, 1, "the leecher's peer is gone");
    assert_eq!(sh.status().num_peers, 1, "the seeder's peer is gone");
    l.session.shutdown().await;
    seed.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn utp_peers_are_closed_with_network_changed_on_a_port_change() {
    let (m, payload) = torrent();
    let (seed, _) = seeder(slow(settings()), &m, &payload).await;
    let mut seed_events = seed.subscribe(EventMask::ALL);
    // The leecher dials over uTP alone, so the connection is a uTP one.
    let mut st = slow(settings());
    st.enable_outgoing_tcp = false;
    let mut l = leecher(st, &m, payload.len()).await;
    l.handle.add_peer(seed.local_addr()).await.unwrap();
    assert!(
        next_matching(&mut l.events, is_connected, T)
            .await
            .is_some(),
        "the connection never happened"
    );
    assert!(
        next_matching(&mut seed_events, is_connected, T)
            .await
            .is_some(),
        "the seeder never saw the connection"
    );

    seed.set_network_settings(with_listen(&seed, vec![loopback(0)]))
        .await
        .unwrap();

    // The seeder's uTP socket was replaced: the connection is closed and
    // reported as the change, not as an I/O error.
    match next_matching(&mut seed_events, is_disconnected, SOON).await {
        Some(Event::PeerDisconnected { reason, .. }) => {
            assert_eq!(reason, DisconnectReason::NetworkChanged);
        }
        other => panic!("the uTP peer was not closed: {other:?}"),
    }
    l.session.shutdown().await;
    seed.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unchanged_listen_addrs_do_not_rebind() {
    // `127.0.0.1:0`: the OS picks the port, and the configured value, not
    // the port bound, decides whether the list changed.
    let s = Session::new(settings()).await.unwrap();
    let addrs = s.local_addrs();
    let generation = s.net_generation();
    let net = s.network_settings();
    assert_eq!(net.listen_addrs, vec![loopback(0)]);

    s.set_network_settings(net.clone()).await.unwrap();
    s.set_network_settings(net.clone()).await.unwrap();
    assert_eq!(s.local_addrs(), addrs, "the same settings rebound");
    assert_eq!(s.net_generation(), generation, "the same settings rebuilt");

    // A change of something else rebuilds the stack, on the same ports.
    let mut other = net;
    other.enable_incoming_utp = !other.enable_incoming_utp;
    s.set_network_settings(other.clone()).await.unwrap();
    assert!(s.net_generation() > generation, "the stack was not rebuilt");
    assert_eq!(
        s.local_addrs(),
        addrs,
        "a change that kept the listen addresses moved the port"
    );
    assert_eq!(s.network_settings(), other);
    s.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_changed_listen_port_is_announced_to_the_tracker() {
    let tracker = FakeTracker::http(Reply::Peers).await;
    let (mut m, payload) = make_torrent(&[("a", 300_000)], 32_768);
    m.trackers = vec![vec![tracker.url.clone()]];
    let (s, _) = seeder(settings(), &m, &payload).await;
    let old = s.local_addr().port();
    assert!(
        wait_until(|| tracker.announces().iter().any(|a| a.port == old), T).await,
        "the first announce never reached the tracker"
    );

    s.set_network_settings(with_listen(&s, vec![loopback(0)]))
        .await
        .unwrap();
    let new = s.local_addr().port();
    assert_ne!(new, old, "the port did not change");
    assert!(
        wait_until(|| tracker.announces().iter().any(|a| a.port == new), SOON).await,
        "no announce carries the new port: {:?}",
        tracker.announces()
    );
    s.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_empty_listen_list_is_refused_at_runtime() {
    let s = Session::new(settings()).await.unwrap();
    let before = s.network_settings();
    let addrs = s.local_addrs();
    let generation = s.net_generation();

    let a = addrs[0];
    for (asked, needle) in [
        (Vec::new(), "listen_addrs must not be empty"),
        (vec![a, a], "twice"),
    ] {
        match s.set_network_settings(with_listen(&s, asked)).await {
            Err(SessionError::InvalidSettings(msg)) => {
                assert!(msg.contains(needle), "{msg}");
            }
            other => panic!("expected InvalidSettings, got {other:?}"),
        }
        assert_eq!(s.network_settings(), before, "the settings changed");
        assert_eq!(s.local_addrs(), addrs, "the sockets changed");
        assert_eq!(s.net_generation(), generation, "the stack was rebuilt");
    }
    s.shutdown().await;
}

/// Takes `addr` the moment it is free: binds it in a loop (failing while the
/// session holds it) and returns the listener, so the port stays taken
/// until the value is dropped. `got` fires once the port is held.
async fn hold_port(addr: SocketAddr, got: tokio::sync::oneshot::Sender<()>) -> TcpListener {
    loop {
        if let Ok(listener) = TcpListener::bind(addr).await {
            let _ = got.send(());
            return listener;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// A change that fails after the old stack is gone leaves the closed stack
/// and the previous settings; the health task then rebuilds the stored
/// settings, and those are the listen addresses last set at runtime, not
/// the ones the session started with.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_change_is_retried_on_the_listen_addrs_last_set() {
    let old = FakeSocks5::start(Script::Ok).await;
    // The new proxy answers only once the test opens its gate: the change
    // then waits past the release of the listen port and before the rebind.
    let (new, gate) = FakeSocks5::start_gated(Script::Ok).await;
    let mut st = dial_tcp(settings());
    st.proxy = proxy(ProxyKind::Socks5, old.addr());
    // Started on `127.0.0.1:0`.
    let s = Session::new(st).await.unwrap();
    assert_eq!(s.proxy_state(), ProxyState::Reachable);

    // Moved to an explicit port of the test's (let go of just before; the
    // change is refused, with nothing changed, if another program took it).
    let mut moved = None;
    for _ in 0..20 {
        let (addr, tcp, udp) = take_port().await;
        drop((tcp, udp));
        match s.set_network_settings(with_listen(&s, vec![addr])).await {
            Ok(()) => {
                moved = Some(addr);
                break;
            }
            Err(SessionError::Bind(_)) => continue,
            Err(e) => panic!("{e:?}"),
        }
    }
    let addr = moved.expect("no port to move to");
    assert_eq!(s.local_addr(), addr);

    // A proxy change whose rebind fails: the port is taken in between.
    let (got_tx, got_rx) = tokio::sync::oneshot::channel();
    let holder = tokio::spawn(hold_port(addr, got_tx));
    let mut net = s.network_settings();
    net.proxy = proxy(ProxyKind::Socks5, new.addr());
    let switching = s.clone();
    let change = tokio::spawn(async move { switching.set_network_settings(net).await });
    assert!(
        wait_until(|| gate.waiting() >= 1, T).await,
        "the change never probed the new proxy"
    );
    got_rx.await.expect("the holder never took the port");
    gate.release();
    let err = change
        .await
        .expect("the change task panicked")
        .expect_err("the change succeeded with the listen port taken");
    assert!(matches!(err, SessionError::Bind(_)), "{err:?}");
    assert!(s.local_addrs().is_empty(), "{:?}", s.local_addrs());

    // The port free again, the health task rebuilds the stored settings: on
    // the port set at runtime.
    drop(holder.await.expect("the holder panicked"));
    assert!(
        wait_until(|| !s.local_addrs().is_empty(), SOON).await,
        "the session did not recover: {:?}",
        s.proxy_state()
    );
    assert_eq!(
        s.local_addrs(),
        vec![addr],
        "the retry did not bind the listen addresses last set"
    );
    assert_eq!(s.network_settings().listen_addrs, vec![addr]);
    s.shutdown().await;
}

/// A loopback port whose UDP side the test holds while its TCP side is
/// free (checked by binding and closing it, then handed over).
async fn take_udp_only() -> (SocketAddr, UdpSocket) {
    for _ in 0..50 {
        let udp = UdpSocket::bind(loopback(0)).await.unwrap();
        let addr = udp.local_addr().unwrap();
        if TcpListener::bind(addr).await.is_ok() {
            return (addr, udp);
        }
    }
    panic!("no loopback port with its TCP side free");
}

/// The UDP twin is part of "in full": a session that uses UDP refuses a
/// port whose TCP side binds but whose UDP side another socket holds,
/// rather than listening on TCP alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_port_whose_udp_side_is_in_use_is_refused() {
    let s = session_on_own_port(settings()).await;
    let before = s.network_settings();
    let addrs = s.local_addrs();
    let generation = s.net_generation();
    let (held, _udp) = take_udp_only().await;

    let err = s
        .set_network_settings(with_listen(&s, vec![held]))
        .await
        .expect_err("a change to a port whose UDP side is in use succeeded");
    assert!(matches!(err, SessionError::Bind(_)), "{err:?}");
    assert_eq!(s.local_addrs(), addrs, "the sockets changed");
    assert_eq!(s.network_settings(), before, "the settings changed");
    assert_eq!(s.net_generation(), generation, "the stack was rebuilt");
    assert!(s.listen_errors().is_empty(), "{:?}", s.listen_errors());
    assert!(
        TcpStream::connect(addrs[0]).await.is_ok(),
        "the old address no longer accepts"
    );
    s.shutdown().await;
}

/// An address that cannot bind on this host: TEST-NET-1 (RFC 5737) is
/// never assigned to an interface, so binding it fails with "address not
/// available" on every platform (bind only: nothing is ever sent to it).
fn unbindable(port: u16) -> SocketAddr {
    SocketAddr::from(([192, 0, 2, 1], port))
}

/// An address that failed at the start (say `[::]` on a host without
/// IPv6) does not pin the session to its port: an address whose IP is in
/// `listen_errors` is bound as at the start, its failure reported again,
/// while the healthy one moves. Only a list where nothing binds at all is
/// refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_address_failing_since_the_start_does_not_block_a_port_change() {
    // A host that binds addresses it does not have (Linux with
    // `net.ipv4.ip_nonlocal_bind=1`, say) has no such address to offer.
    if std::net::TcpListener::bind(unbindable(0)).is_ok() {
        eprintln!("skipped: this host binds {}", unbindable(0).ip());
        return;
    }
    let s = session_on_own_port_and(settings(), &[unbindable(0)]).await;
    let old = s.local_addr();
    let before = s.network_settings();
    let generation = s.net_generation();

    // Nothing would bind: refused, nothing changed.
    let err = s
        .set_network_settings(with_listen(&s, vec![unbindable(7)]))
        .await
        .expect_err("a list where nothing binds was applied");
    assert!(matches!(err, SessionError::Bind(_)), "{err:?}");
    assert_eq!(s.local_addrs(), vec![old], "the sockets changed");
    assert_eq!(s.network_settings(), before, "the settings changed");
    assert_eq!(s.net_generation(), generation, "the stack was rebuilt");

    // Both ports change: the healthy address moves, the failing one is
    // reported again.
    let asked = vec![loopback(0), unbindable(7)];
    s.set_network_settings(with_listen(&s, asked.clone()))
        .await
        .expect("the failing address blocked the port change");
    let now = s.local_addrs();
    assert_eq!(now.len(), 1, "{now:?}");
    assert_eq!(now[0].ip(), old.ip());
    assert_ne!(now[0], old, "the healthy address did not move");
    let errors = s.listen_errors();
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert_eq!(errors[0].addr, unbindable(7));
    assert!(!errors[0].udp_only, "{errors:?}");
    assert_eq!(s.network_settings().listen_addrs, asked);
    s.shutdown().await;
}

/// A session on its own loopback port whose UDP side the test holds, so it
/// starts with a UDP-only listen error. Returns the session and the held
/// UDP socket.
async fn session_with_udp_held() -> (Session, UdpSocket) {
    for _ in 0..20 {
        let (addr, tcp, udp) = take_port().await;
        drop(tcp);
        let mut st = settings();
        st.listen_addrs = vec![addr];
        let Ok(s) = Session::new(st).await else {
            continue;
        };
        let errors = s.listen_errors();
        if s.local_addrs() == vec![addr]
            && errors.len() == 1
            && errors[0].addr == addr
            && errors[0].udp_only
        {
            return (s, udp);
        }
        s.shutdown().await;
    }
    panic!("could not start a session with its UDP port held");
}

/// Asks `s` for `asked` and expects the change refused with `Bind` and
/// nothing changed.
async fn expect_refused(s: &Session, asked: Vec<SocketAddr>) {
    let before = s.network_settings();
    let addrs = s.local_addrs();
    let errors = s.listen_errors();
    let generation = s.net_generation();
    let err = s
        .set_network_settings(with_listen(s, asked.clone()))
        .await
        .expect_err("a change to a port in use was applied");
    assert!(matches!(err, SessionError::Bind(_)), "{asked:?}: {err:?}");
    assert_eq!(s.local_addrs(), addrs, "the sockets changed");
    assert_eq!(s.listen_errors(), errors, "the listen errors changed");
    assert_eq!(s.network_settings(), before, "the settings changed");
    assert_eq!(s.net_generation(), generation, "the stack was rebuilt");
}

/// A UDP-only listen error is a problem with that port, not with the host:
/// it does not make its IP tolerated, so a new port in use there is refused
/// like anywhere else (here after an address that binds, which a tolerated
/// IP would have let through, leaving that port unlistened).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_udp_only_listen_error_does_not_excuse_a_port_in_use() {
    let (s, _udp) = session_with_udp_held().await;
    let taken = TcpListener::bind(loopback(0)).await.unwrap();
    expect_refused(&s, vec![loopback(0), taken.local_addr().unwrap()]).await;
    s.shutdown().await;
}

/// Where an IP did fail at the start because a port was in use, a new port
/// in use there is still refused: only a host that lacks the address is
/// tolerated.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_port_in_use_is_refused_on_an_ip_that_failed_before() {
    let (held, _held_tcp, _held_udp) = take_port().await;
    let s = session_on_own_port_and(settings(), &[held]).await;
    let taken = TcpListener::bind(loopback(0)).await.unwrap();
    expect_refused(&s, vec![loopback(0), taken.local_addr().unwrap()]).await;
    s.shutdown().await;
}
