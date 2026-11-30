//! Outgoing connections bound to local addresses (`NetworkSettings::bind`):
//! every connection leaves from the bound address of its family, a family
//! without one is not dialled, an address that is gone (a VPN that is down)
//! connects nothing at all, and a change of the value at runtime closes the
//! connections made from the old one.
//!
//! "Nothing" is read from the `fbt-core` outbound audit, which records every
//! TCP connect and UDP datagram at the point it reaches the OS. The capture
//! is process-wide and exclusive, so every test here takes it first, before
//! any socket or session exists: the tests run one at a time and the records
//! of one test never mix with another's. Everything else is on loopback; an
//! address that is gone is TEST-NET-1 (`192.0.2.1`), which no interface has.

mod support;

#[path = "../../fbt-net/tests/support/fake_socks5.rs"]
mod fake_socks5;

use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fake_socks5::{FakeSocks5, Script};
use fbt_core::audit::{self, Outbound};
use fbt_metainfo::Metainfo;
use fbt_session::storage::{MemStorage, Storage};
use fbt_session::{
    AddTorrent, DisconnectReason, Event, EventMask, EventStream, ProxyConfig, ProxyKind, RateLimit,
    Session, SessionError, Settings, TorrentHandle, TorrentState,
};
use support::*;
use tokio::net::TcpListener;

/// How long a test watches for something that must not happen, after the
/// attempts it waited for were reported.
const QUIET: Duration = Duration::from_secs(1);

/// How long a test waits for the failures a bound session reports (well
/// under [`T`], so a missing one fails fast).
const SOON: Duration = Duration::from_secs(15);

/// The torrent's one file.
const LEN: usize = 200_000;

/// An address no interface has: TEST-NET-1 (RFC 5737). Binding it fails
/// with "address not available"; nothing is ever sent to it.
fn gone() -> IpAddr {
    "192.0.2.1".parse().unwrap()
}

/// Whether this host refuses to bind [`gone`]: a host that binds addresses
/// it does not have (Linux with `net.ipv4.ip_nonlocal_bind=1`, say) cannot
/// show what a vanished interface does.
fn gone_is_unbindable() -> bool {
    if std::net::TcpListener::bind(SocketAddr::new(gone(), 0)).is_ok() {
        eprintln!("skipped: this host binds {}", gone());
        return false;
    }
    true
}

fn loopback() -> IpAddr {
    "127.0.0.1".parse().unwrap()
}

/// Test settings with short tracker and connect timeouts and a fast redial,
/// so every attempt a session makes is reported within the test's patience.
fn settings() -> Settings {
    let mut s = test_settings();
    s.tracker.http_timeout = Duration::from_millis(500);
    s.tracker.udp_base_timeout = Duration::from_millis(200);
    s.tracker.udp_max_retries = 0;
    s.connect_timeout = Duration::from_millis(500);
    s.peer_retry_delay = Duration::from_millis(200);
    s
}

/// `settings()` bound to `bind`, listening on `listen`.
fn bound(bind: Vec<IpAddr>, listen: Vec<SocketAddr>) -> Settings {
    let mut s = settings();
    s.bind = Some(bind);
    s.listen_addrs = listen;
    s
}

fn socks5(addr: SocketAddr) -> ProxyConfig {
    let mut p = ProxyConfig::default();
    p.kind = ProxyKind::Socks5;
    p.host = addr.ip().to_string();
    p.port = addr.port();
    p
}

/// A listener that accepts and holds every connection, counting them and
/// recording where each came from. Returns its address, the count and the
/// sources.
async fn counting_listener(
    on: SocketAddr,
) -> (SocketAddr, Arc<AtomicUsize>, Arc<Mutex<Vec<SocketAddr>>>) {
    let listener = TcpListener::bind(on).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accepted = Arc::new(AtomicUsize::new(0));
    let sources = Arc::new(Mutex::new(Vec::new()));
    let (count, from) = (Arc::clone(&accepted), Arc::clone(&sources));
    tokio::spawn(async move {
        let mut holding = Vec::new();
        while let Ok((stream, peer)) = listener.accept().await {
            count.fetch_add(1, Ordering::SeqCst);
            from.lock().unwrap().push(peer);
            holding.push(stream);
        }
    });
    (addr, accepted, sources)
}

/// The socket operations in `cap` (connects and datagrams; a name handed to
/// the resolver is not one, and the resolver is not bound).
fn socket_ops(cap: &[Outbound]) -> Vec<Outbound> {
    cap.iter()
        .filter(|o| !matches!(o, Outbound::Lookup(_)))
        .cloned()
        .collect()
}

/// `ops` without those addressed to one of `own` (a session's own listen
/// addresses, which only another session of the test could have sent to).
fn not_to(ops: &[Outbound], own: &[SocketAddr]) -> Vec<Outbound> {
    ops.iter()
        .filter(|o| match o {
            Outbound::TcpConnect(a) | Outbound::UdpSend(a) => !own.contains(a),
            _ => true,
        })
        .cloned()
        .collect()
}

struct Leecher {
    session: Session,
    handle: TorrentHandle,
    events: EventStream,
    storage: Arc<MemStorage>,
}

async fn leecher(st: Settings, m: &Metainfo) -> Leecher {
    let session = Session::new(st).await.unwrap();
    let events = session.subscribe(EventMask::ALL);
    let storage = Arc::new(MemStorage::new(LEN as u64));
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

/// A seeding session of `m` on `127.0.0.1:0`.
async fn seeder(st: Settings, m: &Metainfo, payload: &[u8]) -> (Session, TorrentHandle) {
    let s = Session::new(st).await.unwrap();
    let mut p = AddTorrent::new(m.clone(), PathBuf::from("unused"));
    p.storage = Some(Arc::new(MemStorage::from_bytes(payload.to_vec())));
    let h = s.add_torrent(p).await.unwrap();
    assert!(wait_state(&h, |s| *s == TorrentState::Seeding, T).await);
    (s, h)
}

/// Waits until every one of `pending` has been reported, failed or not: the
/// HTTP and UDP trackers with `TrackerError` (or `TrackerReply`), the web
/// seed with `WebSeedError`, the peer with a `PeerDisconnected` for a dial
/// that never got established (or `PeerConnected`). A success is waited for
/// too, so a session that reaches a destination it must not is caught by the
/// assertions that follow rather than by a timeout here. Returns what is
/// still missing. `trackers` are the tracker URLs among `pending`.
async fn wait_reported(
    events: &mut EventStream,
    mut pending: Vec<String>,
    trackers: &[String],
) -> Vec<String> {
    let deadline = tokio::time::Instant::now() + SOON;
    while !pending.is_empty() {
        let left = deadline.saturating_duration_since(tokio::time::Instant::now());
        let Ok(Some(ev)) = tokio::time::timeout(left, events.recv()).await else {
            break;
        };
        let what = match ev {
            // A tracker that answers ends the walk over the tiers: the ones
            // after it are not asked, so none is waited for any longer.
            Event::TrackerReply { .. } => {
                pending.retain(|p| !trackers.contains(p));
                continue;
            }
            Event::TrackerError { url, .. } => url,
            Event::WebSeedError { url, .. } => url,
            Event::PeerDisconnected { addr, .. } | Event::PeerConnected { addr, .. } => {
                addr.to_string()
            }
            _ => continue,
        };
        pending.retain(|p| *p != what);
    }
    pending
}

/// A session bound to `bind` (an address that is gone, or none at all),
/// listening on nothing, with `proxy` set or not, is given a peer, an HTTP
/// tracker, a UDP tracker and a web seed, all on loopback. Every attempt is
/// reported failed, no destination accepted or received anything, and the
/// audit recorded no socket operation of any kind: not to the peer, the
/// trackers or the web seed, and not to the proxy.
async fn connects_nothing(bind: Vec<IpAddr>, with_proxy: bool) {
    let cap = audit::capture();
    let (seed_addr, seed_accepted, _) = counting_listener(SocketAddr::new(loopback(), 0)).await;
    let (web_addr, web_accepted, _) = counting_listener(SocketAddr::new(loopback(), 0)).await;
    let http = FakeTracker::http(Reply::Peers).await;
    let udp = FakeTracker::udp(Reply::Peers).await;
    let web_seed = format!("http://{web_addr}/file");
    let proxy = if with_proxy {
        Some(FakeSocks5::start(Script::RecordOnly).await)
    } else {
        None
    };

    let (mut m, _payload) = make_torrent(&[("a", LEN)], 16_384);
    // UDP first: a tier that answers ends the walk, and the UDP tracker fails
    // whatever the TCP dial does, so the HTTP tracker is always reached for.
    m.trackers = vec![vec![udp.url.clone()], vec![http.url.clone()]];
    m.web_seeds = vec![web_seed.clone()];
    let mut st = bound(bind.clone(), Vec::new());
    if let Some(p) = &proxy {
        st.proxy = socks5(p.addr());
    }
    let mut l = leecher(st, &m).await;
    l.handle.add_peer(seed_addr).await.unwrap();

    let missing = wait_reported(
        &mut l.events,
        vec![
            http.url.clone(),
            udp.url.clone(),
            web_seed.clone(),
            seed_addr.to_string(),
        ],
        &[http.url.clone(), udp.url.clone()],
    )
    .await;
    assert!(missing.is_empty(), "never reported: {missing:?}");
    // Redials and retries keep running meanwhile.
    tokio::time::sleep(QUIET).await;

    assert_eq!(
        seed_accepted.load(Ordering::SeqCst),
        0,
        "the peer was reached"
    );
    assert_eq!(
        web_accepted.load(Ordering::SeqCst),
        0,
        "the web seed was reached"
    );
    assert!(http.announces().is_empty(), "the HTTP tracker was reached");
    assert!(udp.announces().is_empty(), "the UDP tracker was reached");
    if let Some(p) = &proxy {
        assert!(
            p.connects().is_empty(),
            "the proxy was asked: {:?}",
            p.connects()
        );
    }
    let ops = socket_ops(&cap.take());
    assert!(
        ops.is_empty(),
        "bind {bind:?} (proxy: {with_proxy}): socket operations left the host: {ops:?}"
    );
    l.session.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bind_address_that_is_gone_connects_nothing() {
    if !gone_is_unbindable() {
        return;
    }
    connects_nothing(vec![gone()], false).await;
    connects_nothing(vec![gone()], true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_empty_bind_list_connects_nothing() {
    connects_nothing(Vec::new(), false).await;
    connects_nothing(Vec::new(), true).await;
}

/// Bound to loopback and listening there, a session downloads as usual: its
/// connections (the peer, the HTTP tracker) leave from the bound address.
/// TCP only, both ways, so the download is carried by a bound TCP dial (uTP
/// would leave from the listen socket whatever the dial does).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bound_to_loopback_the_torrent_downloads() {
    let _cap = audit::capture();
    let (mut m, payload) = make_torrent(&[("a", LEN)], 16_384);
    let http = FakeTracker::http(Reply::Peers).await;
    m.trackers = vec![vec![http.url.clone()]];
    let (seed, _) = seeder(settings(), &m, &payload).await;

    let mut st = dial_tcp(bound(
        vec![loopback()],
        vec![SocketAddr::new(loopback(), 0)],
    ));
    st.enable_incoming_utp = false;
    let l = leecher(st, &m).await;
    l.handle.add_peer(seed.local_addr()).await.unwrap();
    assert!(
        wait_state(&l.handle, |s| *s == TorrentState::Seeding, SOON).await,
        "download did not finish"
    );
    let mut got = vec![0u8; payload.len()];
    l.storage.read(0, &mut got).unwrap();
    assert!(got == payload, "data differs");
    let port = l.session.local_addr().port();
    assert!(
        http.announces().iter().any(|a| a.port == port),
        "the bound session never announced"
    );
    l.session.shutdown().await;
    seed.shutdown().await;
}

/// Bound to an IPv4 address only, a session given an IPv6 peer does not dial
/// it at all: no connect, no uTP datagram, nothing accepted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_family_without_a_bind_address_is_not_dialled() {
    let cap = audit::capture();
    if std::net::TcpListener::bind("[::1]:0").is_err() {
        eprintln!("skipped: this host has no IPv6 loopback");
        return;
    }
    let (peer, accepted, _) = counting_listener("[::1]:0".parse().unwrap()).await;
    let (m, _payload) = make_torrent(&[("a", LEN)], 16_384);
    let mut l = leecher(
        bound(vec![loopback()], vec![SocketAddr::new(loopback(), 0)]),
        &m,
    )
    .await;
    l.handle.add_peer(peer).await.unwrap();

    let missing = wait_reported(&mut l.events, vec![peer.to_string()], &[]).await;
    assert!(missing.is_empty(), "the IPv6 peer was never reported");
    tokio::time::sleep(QUIET).await;
    assert_eq!(
        accepted.load(Ordering::SeqCst),
        0,
        "the IPv6 peer was reached"
    );
    let to_peer: Vec<Outbound> = socket_ops(&cap.take())
        .into_iter()
        .filter(|o| matches!(o, Outbound::TcpConnect(a) | Outbound::UdpSend(a) if a.is_ipv6()))
        .collect();
    assert!(
        to_peer.is_empty(),
        "IPv6 operations left the host: {to_peer:?}"
    );
    l.session.shutdown().await;
}

/// While bound, a wildcard listen address is refused, at the start and at
/// runtime, with the same message; a running session is left as it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_wildcard_listen_address_is_refused_while_bound() {
    let _cap = audit::capture();
    let wildcard = SocketAddr::from(([0, 0, 0, 0], 0));
    let at_start = match Session::new(bound(vec![loopback()], vec![wildcard])).await {
        Err(SessionError::InvalidSettings(msg)) => msg,
        Err(e) => panic!("expected InvalidSettings, got {e:?}"),
        Ok(_) => panic!("a wildcard listen address was accepted while bound"),
    };

    let s = Session::new(bound(
        vec![loopback()],
        vec![SocketAddr::new(loopback(), 0)],
    ))
    .await
    .unwrap();
    let before = s.network_settings();
    let generation = s.net_generation();
    let mut net = s.network_settings();
    net.listen_addrs = vec![wildcard];
    let at_runtime = match s.set_network_settings(net).await {
        Err(SessionError::InvalidSettings(msg)) => msg,
        other => panic!("expected InvalidSettings, got {other:?}"),
    };
    assert_eq!(at_start, at_runtime, "the two checks differ");
    assert_eq!(s.network_settings(), before, "the settings changed");
    assert_eq!(s.net_generation(), generation, "the stack was rebuilt");

    // An unbound session that turns `bind` on keeps its wildcard nowhere
    // either.
    let u = Session::new(settings()).await.unwrap();
    let mut net = u.network_settings();
    net.bind = Some(vec![loopback()]);
    net.listen_addrs = vec![wildcard];
    assert!(
        matches!(
            u.set_network_settings(net).await,
            Err(SessionError::InvalidSettings(_))
        ),
        "turning bind on kept a wildcard listen address"
    );
    s.shutdown().await;
    u.shutdown().await;
}

/// A session connected unbound is bound at runtime to an address that is
/// gone: its peer is closed with `NetworkChanged` (the socket is on the old
/// address), it is not dialled again, and nothing at all leaves the host from
/// the change on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn binding_set_at_runtime_closes_the_old_connections() {
    let cap = audit::capture();
    if !gone_is_unbindable() {
        return;
    }
    let (m, payload) = make_torrent(&[("a", LEN)], 16_384);
    let (seed, _) = seeder(settings(), &m, &payload).await;
    let peer = seed.local_addr();
    // TCP only, and rate limited so the download cannot finish (and close
    // the connection on its own) while the test watches.
    let mut st = dial_tcp(settings());
    st.enable_incoming_utp = false;
    st.rate_limit = RateLimit::new(1, 1);
    st.rate_limit_local_peers = true;
    let mut l = leecher(st, &m).await;
    l.handle.add_peer(peer).await.unwrap();
    let connected = next_matching(
        &mut l.events,
        |e| matches!(e, Event::PeerConnected { addr, .. } if *addr == peer),
        T,
    )
    .await;
    assert!(connected.is_some(), "the unbound session never connected");

    // The seeder lives in this process too, and the capture is process-wide:
    // the only records the leecher cannot have made are those addressed to
    // its own listen addresses (the seeder answering it), so those are left
    // out and everything else must be empty.
    let own = l.session.local_addrs();
    let mut net = l.session.network_settings();
    net.bind = Some(vec![gone()]);
    net.listen_addrs = Vec::new();
    // From here on nothing may leave.
    let _ = cap.take();
    l.session.set_network_settings(net).await.unwrap();
    let closed = next_matching(
        &mut l.events,
        |e| matches!(e, Event::PeerDisconnected { addr, .. } if *addr == peer),
        SOON,
    )
    .await;
    match closed {
        Some(Event::PeerDisconnected { reason, .. }) => {
            assert_eq!(reason, DisconnectReason::NetworkChanged);
        }
        other => panic!("the connected peer was not closed: {other:?}"),
    }
    // A redial is due every `peer_retry_delay` (200 ms): none may connect,
    // and none may leave the host.
    let again = next_matching(
        &mut l.events,
        |e| matches!(e, Event::PeerConnected { addr, .. } if *addr == peer),
        Duration::from_secs(2),
    )
    .await;
    assert!(again.is_none(), "the peer reconnected: {again:?}");
    let ops = not_to(&socket_ops(&cap.take()), &own);
    assert!(
        ops.is_empty(),
        "socket operations after the change: {ops:?}"
    );
    l.session.shutdown().await;
    seed.shutdown().await;
}

/// A bound value fails closed. A session connected unbound is moved to a
/// SOCKS5 proxy bound to `[::1]` whose relay is IPv4: the change passes
/// validation (no listen address) and its proxy dial and association work
/// from `[::1]`, but the relay's UDP socket has no IPv4 bind address, so the
/// build fails after the closed stack is in place. The change returns the
/// error, yet the bound value is stored, and the health task's retries
/// apply that value: from the change on, the only thing that leaves is the
/// proxy dial from `[::1]`, never the old unbound peer connection.
///
/// What is waited on: a health retry, seen as a new connect to the proxy
/// after the failed change (the retry base is 50 ms in the test settings),
/// then one more second of redials.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bound_change_that_fails_to_build_stays_bound() {
    let cap = audit::capture();
    if std::net::TcpListener::bind("[::1]:0").is_err() {
        eprintln!("skipped: this host has no IPv6 loopback");
        return;
    }
    let (m, payload) = make_torrent(&[("a", LEN)], 16_384);
    let (seed, _) = seeder(settings(), &m, &payload).await;
    let peer = seed.local_addr();
    let mut st = dial_tcp(settings());
    st.enable_incoming_utp = false;
    st.rate_limit = RateLimit::new(1, 1);
    st.rate_limit_local_peers = true;
    let mut l = leecher(st, &m).await;
    l.handle.add_peer(peer).await.unwrap();
    let connected = next_matching(
        &mut l.events,
        |e| matches!(e, Event::PeerConnected { addr, .. } if *addr == peer),
        T,
    )
    .await;
    assert!(connected.is_some(), "the unbound session never connected");

    let fake = FakeSocks5::start_on("[::1]:0".parse().unwrap(), Script::RecordOnlyRelayV4).await;
    let own = l.session.local_addrs();
    let mut net = l.session.network_settings();
    net.bind = Some(vec!["::1".parse().unwrap()]);
    net.listen_addrs = Vec::new();
    net.proxy = socks5(fake.addr());
    // The unbound connection made so far is not the change's.
    let _ = cap.take();
    l.session
        .set_network_settings(net.clone())
        .await
        .expect_err("the build with an IPv4 relay and no IPv4 bind address succeeded");
    // Whether the value was stored is checked last: what matters first is
    // that nothing left unbound.

    // From the change on (its own proxy dial and association included):
    // wait for a health retry, then watch on.
    // The change's own operations (its proxy dial) are in `during`; a retry
    // is a proxy dial recorded after the change returned.
    let during = socket_ops(&cap.take());
    let mut ops: Vec<Outbound> = Vec::new();
    let retried = wait_until(
        || {
            ops.extend(socket_ops(&cap.take()));
            ops.contains(&Outbound::TcpConnect(fake.addr()))
        },
        SOON,
    )
    .await;
    tokio::time::sleep(QUIET).await;
    ops.extend(socket_ops(&cap.take()));
    ops.extend(during);
    let stray: Vec<Outbound> = not_to(&ops, &own)
        .into_iter()
        .filter(|o| *o != Outbound::TcpConnect(fake.addr()))
        .collect();
    assert!(
        stray.is_empty(),
        "operations other than the bound proxy dial after the failed change: {stray:?}"
    );
    assert!(retried, "the health task never retried the bound value");
    assert_eq!(
        l.session.network_settings(),
        net,
        "the failed bound value was not stored"
    );
    l.session.shutdown().await;
    seed.shutdown().await;
}

/// On Linux every `127.0.0.0/8` address is local: a session bound to
/// `127.0.0.2` reaches a peer listening on `127.0.0.1` from `127.0.0.2`.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn connections_leave_from_the_bound_address() {
    let _cap = audit::capture();
    let second: IpAddr = "127.0.0.2".parse().unwrap();
    let (peer, accepted, sources) = counting_listener(SocketAddr::new(loopback(), 0)).await;
    let (m, _payload) = make_torrent(&[("a", LEN)], 16_384);
    let l = leecher(
        dial_tcp(bound(vec![second], vec![SocketAddr::new(second, 0)])),
        &m,
    )
    .await;
    l.handle.add_peer(peer).await.unwrap();
    assert!(
        wait_until(|| accepted.load(Ordering::SeqCst) > 0, SOON).await,
        "the peer was never reached"
    );
    let from = sources.lock().unwrap().clone();
    assert!(
        from.iter().all(|a| a.ip() == second),
        "a connection left from elsewhere: {from:?}"
    );
    l.session.shutdown().await;
}

/// A proxy stand-in that accepts and never answers (a SOCKS5 greeting waits
/// for ever), counting the connections it accepted and the ones the client
/// closed (a read that returns 0 or fails). Returns its address and the two
/// counts.
async fn stalling_proxy(on: SocketAddr) -> (SocketAddr, Arc<AtomicUsize>, Arc<AtomicUsize>) {
    let listener = TcpListener::bind(on).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accepted = Arc::new(AtomicUsize::new(0));
    let closed = Arc::new(AtomicUsize::new(0));
    let (a, c) = (Arc::clone(&accepted), Arc::clone(&closed));
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            a.fetch_add(1, Ordering::SeqCst);
            let c = Arc::clone(&c);
            tokio::spawn(async move {
                use tokio::io::AsyncReadExt;
                let mut buf = [0u8; 512];
                loop {
                    match stream.read(&mut buf).await {
                        Ok(0) | Err(_) => break,
                        Ok(_) => {}
                    }
                }
                c.fetch_add(1, Ordering::SeqCst);
            });
        }
    });
    (addr, accepted, closed)
}

/// A health probe in flight belongs to the value stored when it began: a
/// change to a bound value stops it. An unbound session's SOCKS5 proxy is
/// down, so its health task keeps probing; the proxy then comes up and
/// stalls the probe's handshake (the dial is unbound and would wait out the
/// 20 s `connect_timeout`). The session is then bound to loopback with no
/// proxy: the stalled probe's connection must be closed within 2 s, and no
/// further operation to the proxy may follow.
///
/// What is waited on: the stand-in having accepted the probe's connection
/// (deadline 10 s), then its count of closed connections (deadline 2 s).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_change_stops_a_health_probe_in_flight() {
    let cap = audit::capture();
    // A loopback port nothing listens on yet: the proxy is down at the start.
    let port_holder = std::net::TcpListener::bind(SocketAddr::new(loopback(), 0)).unwrap();
    let proxy_addr = port_holder.local_addr().unwrap();
    drop(port_holder);
    let mut st = settings();
    st.connect_timeout = Duration::from_secs(20);
    st.proxy = socks5(proxy_addr);
    let s = Session::new(st).await.unwrap();

    let (_, accepted, closed) = stalling_proxy(proxy_addr).await;
    assert!(
        wait_until(|| accepted.load(Ordering::SeqCst) > 0, SOON).await,
        "the health task never probed the proxy"
    );
    let before = closed.load(Ordering::SeqCst);

    let mut net = s.network_settings();
    net.bind = Some(vec![loopback()]);
    net.listen_addrs = vec![SocketAddr::new(loopback(), 0)];
    net.proxy = ProxyConfig::default();
    let _ = cap.take();
    tokio::time::timeout(SOON, s.set_network_settings(net))
        .await
        .expect("the change waited on the probe")
        .unwrap();
    assert!(
        wait_until(
            || closed.load(Ordering::SeqCst) > before,
            Duration::from_secs(2)
        )
        .await,
        "the probe in flight kept its connection to the proxy open"
    );
    tokio::time::sleep(QUIET).await;
    let to_proxy: Vec<Outbound> = socket_ops(&cap.take())
        .into_iter()
        .filter(|o| matches!(o, Outbound::TcpConnect(a) | Outbound::UdpSend(a) if *a == proxy_addr))
        .collect();
    assert!(
        to_proxy.is_empty(),
        "the proxy was dialled after the change: {to_proxy:?}"
    );
    s.shutdown().await;
}

/// A change that sets `bind` does not return while a connection of the old
/// addresses is still open, even one whose task is stuck writing to a remote
/// that never reads (it cannot see its close command). The remote requests
/// far more than the socket buffers hold and stops reading; the seeder is
/// then bound to nothing. When `set_network_settings` returns, no peer task
/// holds a connection any more, the remote reads the connection's end within
/// 2 s, and nothing is dialled to it afterwards.
///
/// What is waited on: the remote's unchoke (deadline 30 s), then 2 s for the
/// seeder's writes to fill the buffers; the change itself waits up to 2 s
/// for the stuck task.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn setting_bind_waits_for_the_old_connections_to_close() {
    use fbt_core::BlockRef;
    use fbt_wire::Message;
    use futures_util::StreamExt;
    let cap = audit::capture();
    // 40 MiB, all of it requested at once: far beyond what loopback socket
    // buffers hold, so the seeder's write blocks.
    let piece_len = 1 << 20;
    let (m, payload) = make_torrent(&[("big", 40 << 20)], piece_len);
    let mut st = dial_tcp(settings());
    st.enable_incoming_utp = false;
    st.max_incoming_requests = 4096;
    let (seed, _) = seeder(st, &m, &payload).await;
    let mut remote = ScriptedPeer::connect_fast(seed.local_addr(), m.info_hashes.wire_hash()).await;
    let remote_addr = remote.framed.get_ref().local_addr().unwrap();
    remote.send(Message::HaveNone).await;
    remote.send(Message::Interested).await;
    remote
        .next_matching(|m| *m == Message::Unchoke)
        .await
        .expect("never unchoked");
    for piece in 0..40u32 {
        for offset in (0..piece_len).step_by(16_384) {
            remote
                .send(Message::Request(BlockRef {
                    piece,
                    offset,
                    len: 16_384,
                }))
                .await;
        }
    }
    // The remote reads nothing from here on; let the seeder fill the buffers.
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(
        seed.open_peer_tasks() > 0,
        "the remote's connection is gone"
    );

    let mut net = seed.network_settings();
    net.bind = Some(Vec::new());
    net.listen_addrs = Vec::new();
    let _ = cap.take();
    tokio::time::timeout(SOON, seed.set_network_settings(net))
        .await
        .expect("the change did not return")
        .unwrap();
    assert_eq!(
        seed.open_peer_tasks(),
        0,
        "a connection of the old addresses was still open when the change returned"
    );
    // Draining shows the end of the stream (the data the seeder had already
    // handed to the system comes first).
    let ended = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            match remote.framed.next().await {
                None | Some(Err(_)) => return,
                Some(Ok(_)) => {}
            }
        }
    })
    .await;
    assert!(ended.is_ok(), "the remote never saw the connection end");
    let to_remote: Vec<Outbound> = socket_ops(&cap.take())
        .into_iter()
        .filter(
            |o| matches!(o, Outbound::TcpConnect(a) | Outbound::UdpSend(a) if *a == remote_addr),
        )
        .collect();
    assert!(
        to_remote.is_empty(),
        "the remote was dialled after the change: {to_remote:?}"
    );
    seed.shutdown().await;
}
