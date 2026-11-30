//! Binding the listen addresses: one TCP peer listener per address and, on
//! the same port, one UDP socket shared by uTP, the DHT and UDP trackers.

use std::collections::{HashMap, HashSet, VecDeque};
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use fbt_core::udp::{DatagramHandler, DatagramSender};
use fbt_dht::{Dht, DhtConfig, DhtState, ExternalIpVotes};
use fbt_net::demux::{PacketKind, SharedUdpSocket};
use fbt_net::lsd::{LSD_HASHES_PER_MESSAGE, Lsd, LsdConfig, LsdPeer};
use fbt_net::{MapEvent, MapProtocol, PortMapConfig, PortMapper};
use fbt_utp::{UtpConfig, UtpSocket};
use tokio::net::TcpListener;
use tokio::sync::{broadcast, mpsc, watch};
use tokio::task::JoinHandle;
use tracing::warn;

use crate::error::SessionError;
use crate::event::{Event, ExternalIpSource};
use crate::netstack::NetStack;
use crate::settings::{NetworkSettings, Settings};

/// Tries per port-0 address to find a port free for both TCP and UDP. The
/// attempts between the first and the last pick their own ports (see
/// [`random_dynamic_port`]).
const BIND_ATTEMPTS: usize = 16;

/// Backlog of each TCP listener (tokio's default for `TcpListener::bind`).
const LISTEN_BACKLOG: i32 = 1024;

/// Most destinations NAT emulation remembers per uTP socket; the oldest is
/// forgotten beyond it.
const MAX_RECENT_SENDS: usize = 1024;

/// How long an emulated NAT mapping stays open after a send.
const NAT_MAPPING_LIFETIME: Duration = Duration::from_secs(30);

/// A listen address that could not be bound (fully, or only its UDP side).
/// See [`Session::listen_errors`](crate::Session::listen_errors).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ListenError {
    /// The address as given in [`Settings::listen_addrs`].
    pub addr: SocketAddr,
    /// TCP bound and only the UDP socket failed: the address accepts peer
    /// connections, but the DHT and UDP trackers do not use it.
    pub udp_only: bool,
    /// The OS error.
    pub message: String,
}

/// One bound listen address.
#[derive(Debug)]
pub(crate) struct Endpoint {
    /// The bound address (the real port when the setting asked for 0).
    pub addr: SocketAddr,
    /// `None` with `enable_incoming_tcp` off: the TCP socket only picked
    /// the port and was closed again, so TCP dials to it are refused at
    /// once. (A socket left bound but not listening would not do: macOS
    /// drops SYNs to one, so a dialler waits out its connect timeout.)
    pub tcp: Option<TcpListener>,
    /// `None` when only the UDP side failed to bind.
    pub udp: Option<SharedUdpSocket>,
}

/// Binds every address of `addrs`, in order: [`Settings::listen_addrs`] at
/// the session's start, the addresses the previous stack had bound on a
/// runtime change that keeps them (so the listen ports stay), or the new
/// [`NetworkSettings::listen_addrs`] of a change of them. `bound[i]` is what
/// [`prebind`] did with `addrs[i]` before the previous stack was shut down:
/// an endpoint it bound is kept as it is, a failure it tolerated is
/// reported as it is (the address is not tried again), and
/// [`Prebound::Later`] (as a missing entry) is bound here. An address whose TCP bind
/// fails is skipped; one whose UDP bind fails keeps TCP only. Both are
/// reported as [`ListenError`]s. Without `udp` (a SOCKS5 relay carries all
/// UDP) only TCP is bound. The endpoints come back in `addrs` order. Fails
/// with the first error when nothing binds, unless `addrs` is empty: only a
/// session bound to local addresses ([`Settings::bind`]) may have no listen
/// address, and it then gets a stack with no listener, which is not an
/// error.
pub(crate) fn bind_all(
    settings: &Settings,
    net: &NetworkSettings,
    addrs: &[SocketAddr],
    bound: Vec<Prebound>,
    udp: bool,
) -> Result<(Vec<Endpoint>, Vec<ListenError>), SessionError> {
    let mut endpoints = Vec::new();
    let mut errors = Vec::new();
    let mut first: Option<io::Error> = None;
    let mut bound = bound.into_iter();
    for &addr in addrs {
        match bound.next() {
            Some(Prebound::Bound(ep, err)) => {
                errors.extend(err);
                endpoints.push(ep);
                continue;
            }
            Some(Prebound::Failed(err, e)) => {
                first.get_or_insert(e);
                errors.push(err);
                continue;
            }
            Some(Prebound::Later) | None => {}
        }
        match bind_listen(settings, net, addr, udp) {
            Ok((ep, udp_err)) => {
                if let Some(e) = udp_err {
                    warn!(%addr, error = %e, "cannot bind the UDP socket; TCP only on this address");
                    errors.push(ListenError {
                        addr,
                        udp_only: true,
                        message: e.to_string(),
                    });
                }
                endpoints.push(ep);
            }
            Err(e) => {
                warn!(%addr, error = %e, "cannot bind the listen address; skipping it");
                errors.push(ListenError {
                    addr,
                    udp_only: false,
                    message: e.to_string(),
                });
                first.get_or_insert(e);
            }
        }
    }
    if endpoints.is_empty() && !addrs.is_empty() {
        let e = first.unwrap_or_else(|| io::Error::other("no listen address"));
        return Err(SessionError::Bind(e));
    }
    Ok((endpoints, errors))
}

/// What [`prebind`] did with one address of a runtime change of the listen
/// addresses.
#[derive(Debug)]
pub(crate) enum Prebound {
    /// Not bound yet: the running stack holds its port (see [`held_by`]), so
    /// [`bind_all`] binds it once that stack is shut down.
    Later,
    /// Bound; with the error of its UDP side when only that failed (a
    /// tolerated address).
    Bound(Endpoint, Option<ListenError>),
    /// Tolerated and not bound: reported in the new stack's
    /// [`ListenError`]s, as at the start; with the OS error, its kind kept
    /// and the address named.
    Failed(ListenError, io::Error),
}

/// Binds the new addresses of a runtime change of the listen addresses,
/// before anything of the running stack is touched, each as [`bind_all`]
/// binds it (TCP, and UDP on the same port when `udp`). Returns one
/// [`Prebound`] per address of `addrs`, in order:
///
/// - an address whose port the running stack holds (`held`, see
///   [`held_by`]) is left for later;
/// - an address whose IP could not be bound at all on the running stack
///   (`degraded`: the IPs of its [`ListenError`]s that are not
///   [`udp_only`](ListenError::udp_only), an address family or interface
///   this host does not have, say `[::]` without IPv6) is bound
///   tolerantly: a failure, of the whole address or of its UDP side, is
///   recorded as it is at the start and does not fail the call, unless it
///   is a problem with the port rather than the host
///   ([`AddrInUse`](io::ErrorKind::AddrInUse) or
///   [`PermissionDenied`](io::ErrorKind::PermissionDenied)), which is
///   refused as for any other address;
/// - every other address is bound strictly: the first one that cannot be
///   bound in full, its TCP or (where UDP is wanted) its UDP side, fails the
///   whole call with [`SessionError::Bind`] (the variant
///   [`Session::new`](crate::Session::new) gives for a failed bind), naming
///   the address and keeping the OS error's kind.
///
/// The call also fails with [`SessionError::Bind`] when nothing would be
/// listening: no address bound and none left for later. An empty `addrs`
/// (a session bound to local addresses that listens on nothing, see
/// [`Settings::bind`]) binds nothing and is not an error. On every failure
/// the endpoints bound so far are dropped, which closes their sockets.
pub(crate) fn prebind(
    settings: &Settings,
    net: &NetworkSettings,
    addrs: &[SocketAddr],
    held: &[SocketAddr],
    degraded: &[IpAddr],
    udp: bool,
) -> Result<Vec<Prebound>, SessionError> {
    let mut out = Vec::with_capacity(addrs.len());
    for &addr in addrs {
        if held_by(held, addr) {
            out.push(Prebound::Later);
            continue;
        }
        let (bound, failed) = match bind_listen(settings, net, addr, udp) {
            Ok((ep, None)) => {
                out.push(Prebound::Bound(ep, None));
                continue;
            }
            Ok((ep, Some(e))) => (Some(ep), e),
            Err(e) => (None, e),
        };
        // A host without the address (a family or interface it does not
        // have) is tolerated where it failed before; a port another socket
        // holds or the OS refuses us is not, wherever it is.
        let port_problem = matches!(
            failed.kind(),
            io::ErrorKind::AddrInUse | io::ErrorKind::PermissionDenied
        );
        if degraded.contains(&addr.ip()) && !port_problem {
            let message = failed.to_string();
            out.push(match bound {
                Some(ep) => {
                    warn!(%addr, error = %failed, "cannot bind the UDP socket; TCP only on this address");
                    let err = ListenError {
                        addr,
                        udp_only: true,
                        message,
                    };
                    Prebound::Bound(ep, Some(err))
                }
                None => {
                    warn!(%addr, error = %failed, "cannot bind the listen address; skipping it");
                    let err = ListenError {
                        addr,
                        udp_only: false,
                        message,
                    };
                    Prebound::Failed(err, naming(addr, &failed))
                }
            });
            continue;
        }
        // Dropping a TCP-only endpoint closes its listener.
        drop(bound);
        warn!(%addr, error = %failed, "cannot bind the new listen address; the change is refused");
        return Err(SessionError::Bind(naming(addr, &failed)));
    }
    if !out.is_empty() && out.iter().all(|p| matches!(p, Prebound::Failed(..))) {
        let e = out
            .iter()
            .find_map(|p| match p {
                Prebound::Failed(_, e) => Some(io::Error::new(e.kind(), e.to_string())),
                _ => None,
            })
            .unwrap_or_else(|| io::Error::other("no listen address"));
        return Err(SessionError::Bind(e));
    }
    Ok(out)
}

/// `e` with the address it failed on in front of its message, its kind
/// kept: the error a refused listen change returns.
fn naming(addr: SocketAddr, e: &io::Error) -> io::Error {
    io::Error::new(e.kind(), format!("{addr}: {e}"))
}

/// Whether the running stack's bound addresses `held` hold the port that
/// binding `addr` needs: an explicit port of the same family, on the same
/// IP or where either side is the unspecified address (a wildcard listener
/// and a specific one on the same port collide). A port of 0 never
/// collides: the OS picks a free one.
pub(crate) fn held_by(held: &[SocketAddr], addr: SocketAddr) -> bool {
    addr.port() != 0
        && held.iter().any(|h| {
            h.port() == addr.port()
                && h.is_ipv4() == addr.is_ipv4()
                && (h.ip() == addr.ip() || h.ip().is_unspecified() || addr.ip().is_unspecified())
        })
}

/// Binds one listen address: TCP (listening unless incoming TCP is off or
/// NAT emulation refuses it) and, with `udp`, UDP on the same port. Returns
/// the endpoint with the UDP error when only that side failed.
fn bind_listen(
    settings: &Settings,
    net: &NetworkSettings,
    addr: SocketAddr,
    udp: bool,
) -> io::Result<(Endpoint, Option<io::Error>)> {
    // NAT emulation refuses incoming TCP as `enable_incoming_tcp` off does.
    let listen = net.enable_incoming_tcp && !settings.nat_emulation;
    if udp {
        bind_one(addr, listen)
    } else {
        bind_tcp_only(addr, listen)
    }
}

/// Binds TCP on `addr`, then UDP on the TCP's port. With port 0 a UDP
/// failure retries both, up to [`BIND_ATTEMPTS`] times: the attempts between
/// the first and the last bind TCP on a random port from the dynamic range
/// (see [`random_dynamic_port`]), and the last asks the OS for one on `addr`
/// again, as the first did. With an explicit port there is no retry: the
/// endpoint keeps TCP only and the UDP error comes back. Without `listen`
/// the TCP socket is closed once UDP is bound (or failed).
fn bind_one(addr: SocketAddr, listen: bool) -> io::Result<(Endpoint, Option<io::Error>)> {
    bind_one_with(
        addr,
        listen,
        &mut SharedUdpSocket::bind,
        &mut random_dynamic_port,
    )
}

/// A port for a bind retry: uniformly random in the IANA dynamic range.
/// Retries pick their own ports: asking the OS for port 0 again can keep
/// landing on ports the UDP side cannot use, on Windows ports reserved for
/// UDP or ports another UDP socket already holds.
fn random_dynamic_port() -> u16 {
    rand::random_range(49_152..=65_535)
}

/// The attempt loop of [`bind_one`], with the UDP bind and the retry ports
/// as parameters. Attempt 1 binds TCP on `addr`; while `addr` has port 0
/// each later attempt before the last binds it on `next_port()`, set on
/// `addr` itself so a link-local address keeps its scope id. A TCP bind
/// that fails on such a picked port counts as a used attempt, not an error
/// for the caller. The last attempt binds TCP on `addr` (port 0) again, so
/// the exhausted case still has a listener to hand back.
fn bind_one_with(
    addr: SocketAddr,
    listen: bool,
    bind_udp: &mut dyn FnMut(SocketAddr) -> io::Result<SharedUdpSocket>,
    next_port: &mut dyn FnMut() -> u16,
) -> io::Result<(Endpoint, Option<io::Error>)> {
    let mut attempt = 1;
    loop {
        let picked = addr.port() == 0 && attempt > 1 && attempt < BIND_ATTEMPTS;
        // Off Windows bind_tcp sets SO_REUSEADDR, so on BSD/macOS a picked-port
        // bind can succeed beside another process's listener on the other address
        // form of the same port; a specific listen address then takes the
        // connections to that address from a wildcard listener. Reached only after
        // a UDP bind failed, which is rare outside Windows.
        let target = if picked {
            let mut target = addr;
            target.set_port(next_port());
            target
        } else {
            addr
        };
        let tcp = match bind_tcp(target, listen) {
            Ok(tcp) => tcp,
            Err(_) if picked => {
                attempt += 1;
                continue;
            }
            Err(e) => return Err(e),
        };
        let local = tcp.local_addr()?;
        let tcp = listen.then_some(tcp);
        match bind_udp(local) {
            Ok(udp) => {
                let ep = Endpoint {
                    addr: local,
                    tcp,
                    udp: Some(udp),
                };
                return Ok((ep, None));
            }
            Err(_) if addr.port() == 0 && attempt < BIND_ATTEMPTS => attempt += 1,
            Err(e) => {
                let ep = Endpoint {
                    addr: local,
                    tcp,
                    udp: None,
                };
                return Ok((ep, Some(e)));
            }
        }
    }
}

/// Binds TCP on `addr` alone: the endpoint has no UDP socket.
fn bind_tcp_only(addr: SocketAddr, listen: bool) -> io::Result<(Endpoint, Option<io::Error>)> {
    let tcp = bind_tcp(addr, listen)?;
    let ep = Endpoint {
        addr: tcp.local_addr()?,
        tcp: listen.then_some(tcp),
        udp: None,
    };
    Ok((ep, None))
}

/// A TCP listener on `addr`; IPv6 binds IPv6-only, so `[::]:p` does not
/// collide with `0.0.0.0:p` on dual-stack hosts. Without `listen` the
/// socket is only bound (to pick a port). Must run inside a tokio runtime.
fn bind_tcp(addr: SocketAddr, listen: bool) -> io::Result<TcpListener> {
    use socket2::{Domain, Protocol, Socket, Type};
    let domain = if addr.is_ipv6() {
        Domain::IPV6
    } else {
        Domain::IPV4
    };
    let s = Socket::new(domain, Type::STREAM, Some(Protocol::TCP))?;
    if addr.is_ipv6() {
        s.set_only_v6(true)?;
    }
    // As std and tokio do on Unix: a restarted session can rebind its port
    // while old connections linger in TIME_WAIT. (On Windows the option
    // would let another socket steal the port, so it stays off.)
    #[cfg(not(windows))]
    s.set_reuse_address(true)?;
    s.set_nonblocking(true)?;
    s.bind(&addr.into())?;
    if listen {
        s.listen(LISTEN_BACKLOG)?;
    }
    TcpListener::from_std(s.into())
}

/// Capacity of the channel LSD hands found peers over.
const LSD_FOUND_QUEUE: usize = 256;

/// How often the session sends the announces the torrents asked for,
/// batching them across torrents.
const LSD_FLUSH: Duration = Duration::from_millis(250);

/// Messages the receiving side lets through per source in a burst
/// (`fbt-net`'s inbound limiter), then one a second. The session paces its
/// sends to match, or the hashes beyond the burst would be dropped every
/// cycle.
const LSD_SEND_BURST: u64 = 5;
/// Cost of one message in the pacing bucket, in milliseconds of refill (one
/// message a second).
const LSD_MSG_COST_MS: u64 = 1000;

#[derive(Debug)]
struct LsdState {
    /// When each wire hash was last queued for announcing.
    last: HashMap<[u8; 20], Instant>,
    /// Hashes waiting to be sent, oldest first; `queued` is their set.
    pending: VecDeque<[u8; 20]>,
    queued: HashSet<[u8; 20]>,
    /// Pacing bucket in milliseconds of credit (a message costs
    /// [`LSD_MSG_COST_MS`]), and when it was last refilled.
    credit_ms: u64,
    refilled: Option<Instant>,
}

impl Default for LsdState {
    fn default() -> Self {
        LsdState {
            last: HashMap::new(),
            pending: VecDeque::new(),
            queued: HashSet::new(),
            credit_ms: LSD_SEND_BURST * LSD_MSG_COST_MS,
            refilled: None,
        }
    }
}

/// The session's local service discovery: the [`Lsd`] instance (none when
/// disabled or when no group could be joined) and the per-hash announce
/// bookkeeping that keeps every torrent to one announce per interval,
/// however often it pauses and resumes.
#[derive(Debug, Default)]
pub(crate) struct LsdHub {
    lsd: Option<Lsd>,
    interval: Duration,
    state: Mutex<LsdState>,
}

impl LsdHub {
    /// No LSD.
    pub(crate) fn disabled() -> Self {
        LsdHub::default()
    }

    /// (tests) Whether LSD runs on this hub.
    #[cfg(test)]
    pub(crate) fn is_running(&self) -> bool {
        self.lsd.is_some()
    }

    /// Starts LSD when `enable` says so (the effective value of
    /// [`NetworkSettings::enable_lsd`]); the found peers arrive on the
    /// returned receiver. Must run inside a tokio runtime. A failure is
    /// logged and leaves LSD off.
    pub(crate) fn start(
        settings: &Settings,
        enable: bool,
    ) -> (Self, Option<mpsc::Receiver<LsdPeer>>) {
        if !enable {
            return (LsdHub::disabled(), None);
        }
        let (tx, rx) = mpsc::channel(LSD_FOUND_QUEUE);
        let mut cfg = LsdConfig::default();
        let started = match settings.lsd_bind {
            Some(bind) => Lsd::spawn_unicast(cfg, bind, settings.lsd_groups.clone(), tx),
            None => {
                cfg.group_v4 = settings
                    .lsd_groups
                    .iter()
                    .copied()
                    .find(SocketAddr::is_ipv4);
                cfg.group_v6 = settings
                    .lsd_groups
                    .iter()
                    .copied()
                    .find(SocketAddr::is_ipv6);
                Lsd::spawn(cfg, tx)
            }
        };
        match started {
            Ok(lsd) => (
                LsdHub {
                    lsd: Some(lsd),
                    interval: settings.lsd_announce_interval,
                    state: Mutex::default(),
                },
                Some(rx),
            ),
            Err(e) => {
                warn!(error = %e, "cannot start local service discovery; running without it");
                (LsdHub::disabled(), None)
            }
        }
    }

    /// A public torrent is running: queues the announce of each of its
    /// `wire_hashes` (both hashes of a hybrid, in order, so they share a
    /// message) unless it was queued within the interval.
    pub(crate) fn want(&self, wire_hashes: &[[u8; 20]], now: Instant) {
        if self.lsd.is_none() {
            return;
        }
        let mut st = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        for &wire_hash in wire_hashes {
            if st
                .last
                .get(&wire_hash)
                .is_some_and(|t| now.saturating_duration_since(*t) < self.interval)
            {
                continue;
            }
            st.last.insert(wire_hash, now);
            if st.queued.insert(wire_hash) {
                st.pending.push_back(wire_hash);
            }
        }
    }

    /// The hashes to send now: as many as the pacing allows (at most
    /// [`LSD_SEND_BURST`] messages' worth, then about one message a second),
    /// oldest first; the rest stay pending.
    fn take_batch(&self, now: Instant) -> Vec<[u8; 20]> {
        let mut st = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let interval = self.interval;
        st.last
            .retain(|_, t| now.saturating_duration_since(*t) < interval);
        let cap = LSD_SEND_BURST * LSD_MSG_COST_MS;
        if let Some(prev) = st.refilled {
            let ms =
                u64::try_from(now.saturating_duration_since(prev).as_millis()).unwrap_or(u64::MAX);
            st.credit_ms = st.credit_ms.saturating_add(ms).min(cap);
        }
        st.refilled = Some(now);
        let messages = usize::try_from(st.credit_ms / LSD_MSG_COST_MS).unwrap_or(0);
        let n = st
            .pending
            .len()
            .min(messages.saturating_mul(LSD_HASHES_PER_MESSAGE));
        if n == 0 {
            return Vec::new();
        }
        let used = u64::try_from(n.div_ceil(LSD_HASHES_PER_MESSAGE)).unwrap_or(u64::MAX);
        st.credit_ms = st
            .credit_ms
            .saturating_sub(used.saturating_mul(LSD_MSG_COST_MS));
        let batch: Vec<[u8; 20]> = st.pending.drain(..n).collect();
        for h in &batch {
            st.queued.remove(h);
        }
        batch
    }

    /// Announces the queued hashes that the pacing allows, with our listen
    /// `port`.
    pub(crate) fn flush(&self, port: u16, now: Instant) {
        let Some(lsd) = &self.lsd else {
            return;
        };
        let hashes = self.take_batch(now);
        if !hashes.is_empty() {
            lsd.announce(port, &hashes);
        }
    }

    pub(crate) async fn shutdown(&self) {
        if let Some(lsd) = &self.lsd {
            lsd.shutdown().await;
        }
    }
}

/// The task that sends the queued announces every [`LSD_FLUSH`] and routes
/// found peers to the torrent with their wire hash. Ends with the session,
/// with its stack, or when `stop` says so.
pub(crate) fn spawn_lsd_task(
    mut found: mpsc::Receiver<LsdPeer>,
    session: std::sync::Weak<crate::session::SessionInner>,
    stack: std::sync::Weak<NetStack>,
    mut stop: watch::Receiver<bool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(LSD_FLUSH);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = stop.changed() => return,
                peer = found.recv() => {
                    let Some(peer) = peer else { return };
                    // One batch per torrent for everything already waiting.
                    let mut by_hash: HashMap<[u8; 20], Vec<SocketAddr>> = HashMap::new();
                    by_hash.entry(peer.info_hash).or_default().push(peer.addr);
                    for _ in 0..LSD_FOUND_QUEUE {
                        let Ok(p) = found.try_recv() else { break };
                        let addrs = by_hash.entry(p.info_hash).or_default();
                        if !addrs.contains(&p.addr) {
                            addrs.push(p.addr);
                        }
                    }
                    let Some(inner) = session.upgrade() else { return };
                    for (hash, addrs) in by_hash {
                        let handle = {
                            let reg = inner.registry();
                            reg.by_wire
                                .get(&hash)
                                .and_then(|ih| reg.torrents.get(ih))
                                .map(|e| e.handle.clone())
                        };
                        if let Some(h) = handle {
                            h.offer_found_peers(crate::event::PeerSource::Lsd, addrs);
                        }
                    }
                }
                _ = tick.tick() => {
                    let Some(stack) = stack.upgrade() else { return };
                    stack.lsd.flush(stack.listen_port, Instant::now());
                }
            }
        }
    })
}

/// Capacity of the channel the port mapper reports on.
const MAP_EVENT_QUEUE: usize = 64;

/// The session's external address as the router and peers report it (the
/// DHT keeps its own votes).
#[derive(Debug)]
pub(crate) struct ExternalIp {
    events: broadcast::Sender<Event>,
    state: Mutex<ExternalState>,
}

#[derive(Debug, Default)]
struct ExternalState {
    /// The router's answer (UPnP, PCP or NAT-PMP).
    mapped: Option<IpAddr>,
    /// Peers' `yourip` (BEP 10), one vote per peer IP.
    votes: ExternalIpVotes,
}

impl ExternalIp {
    pub(crate) fn new(events: broadcast::Sender<Event>) -> Self {
        ExternalIp {
            events,
            state: Mutex::new(ExternalState::default()),
        }
    }

    fn state(&self) -> std::sync::MutexGuard<'_, ExternalState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// What the router reported last.
    pub(crate) fn mapped(&self) -> Option<IpAddr> {
        self.state().mapped
    }

    /// What a majority of peers reported, once three agree.
    pub(crate) fn peers_estimate(&self) -> Option<IpAddr> {
        self.state().votes.current()
    }

    /// The router reported `ip`.
    pub(crate) fn set_mapped(&self, ip: IpAddr) {
        let changed = self.state().mapped.replace(ip) != Some(ip);
        if changed {
            self.emit(ip, ExternalIpSource::PortMapping);
        }
    }

    /// The peer at `reporter` says we are `ip` (its `yourip`). Only a peer
    /// of the same address family can see that address.
    pub(crate) fn peer_vote(&self, reporter: IpAddr, ip: IpAddr) {
        if reporter.to_canonical().is_ipv4() != ip.to_canonical().is_ipv4() {
            return;
        }
        let new = self.state().votes.vote(reporter, ip);
        if let Some(ip) = new {
            self.emit(ip, ExternalIpSource::Peers);
        }
    }

    fn emit(&self, ip: IpAddr, source: ExternalIpSource) {
        let _ = self.events.send(Event::ExternalIpChanged { ip, source });
    }
}

/// Starts port mapping as the settings say, for the IPv4 listen addresses
/// in `local_addrs` (TCP and UDP share each port). Loopback addresses are
/// mapped only when [`Settings::nat_gateway`] is a loopback address (the
/// tests' fake gateway). `None` with UPnP and NAT-PMP both off.
pub(crate) fn start_port_mapping(
    settings: &Settings,
    net: &NetworkSettings,
    local_addrs: &[SocketAddr],
) -> Option<(PortMapper, mpsc::Receiver<MapEvent>)> {
    if !(net.enable_upnp || net.enable_natpmp) {
        return None;
    }
    let mut cfg = PortMapConfig::default();
    cfg.upnp = net.enable_upnp;
    cfg.natpmp = net.enable_natpmp;
    cfg.gateway = settings.nat_gateway;
    cfg.ssdp = settings.upnp_ssdp_addr;
    cfg.natpmp_port = settings.natpmp_port;
    cfg.retry_base = settings.nat_retry_base;
    cfg.retry_max = cfg.retry_max.max(cfg.retry_base);
    let loopback_gateway = settings.nat_gateway.is_some_and(|g| g.is_loopback());
    let (tx, rx) = mpsc::channel(MAP_EVENT_QUEUE);
    let mapper = PortMapper::spawn(cfg, tx);
    let mut ports = HashSet::new();
    for a in local_addrs {
        let IpAddr::V4(ip) = a.ip() else { continue };
        if ip.is_loopback() && !loopback_gateway {
            continue;
        }
        if ports.insert(a.port()) {
            mapper.map(MapProtocol::Tcp, a.port());
            mapper.map(MapProtocol::Udp, a.port());
        }
    }
    Some((mapper, rx))
}

/// Turns the port mapper's reports into session events and external
/// address updates. Ends with the mapper or the session.
pub(crate) fn spawn_nat_task(
    mut rx: mpsc::Receiver<MapEvent>,
    shared: std::sync::Weak<crate::session::Shared>,
    mut stop: watch::Receiver<bool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            let ev = tokio::select! {
                _ = stop.changed() => return,
                ev = rx.recv() => match ev {
                    Some(ev) => ev,
                    None => return,
                },
            };
            let Some(shared) = shared.upgrade() else {
                return;
            };
            match ev {
                MapEvent::Mapped {
                    protocol,
                    method,
                    external,
                    ..
                } => shared.emit(Event::PortMapped {
                    protocol,
                    method,
                    external,
                }),
                MapEvent::Failed {
                    protocol,
                    method,
                    message,
                } => shared.emit(Event::PortMappingFailed {
                    protocol,
                    method,
                    message,
                }),
                MapEvent::ExternalIp { ip, .. } => shared.external_ip.set_mapped(IpAddr::V4(ip)),
                _ => {}
            }
        }
    })
}

/// Decides which sources' uTP SYNs a socket answers.
pub(crate) type AcceptFilter = Arc<dyn Fn(SocketAddr) -> bool + Send + Sync>;

/// NAT emulation's mappings: when each address last got a uTP datagram
/// from one socket. At most [`MAX_RECENT_SENDS`] addresses.
#[derive(Debug, Default)]
pub(crate) struct RecentSends {
    inner: Mutex<RecentInner>,
}

#[derive(Debug, Default)]
struct RecentInner {
    last: HashMap<SocketAddr, Instant>,
    /// Addresses with the send time they were queued at, oldest first. A
    /// refreshed address keeps its old slot; eviction re-queues it at its
    /// newer time instead of forgetting it.
    order: VecDeque<(SocketAddr, Instant)>,
}

impl RecentSends {
    /// A datagram went to `to` at `now`.
    fn record(&self, to: SocketAddr, now: Instant) {
        let to = canonical(to);
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if g.last.insert(to, now).is_some() {
            return;
        }
        g.order.push_back((to, now));
        while g.last.len() > MAX_RECENT_SENDS {
            let Some((a, queued)) = g.order.pop_front() else {
                break;
            };
            match g.last.get(&a).copied() {
                Some(t) if t != queued => g.order.push_back((a, t)),
                _ => {
                    g.last.remove(&a);
                }
            }
        }
    }

    /// The emulated NAT lets a SYN from `from` in at `now`.
    fn allows(&self, from: SocketAddr, now: Instant) -> bool {
        let g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        g.last
            .get(&canonical(from))
            .is_some_and(|t| now.saturating_duration_since(*t) < NAT_MAPPING_LIFETIME)
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .last
            .len()
    }
}

/// `::ffff:a.b.c.d` and `a.b.c.d` are one endpoint.
fn canonical(a: SocketAddr) -> SocketAddr {
    SocketAddr::new(a.ip().to_canonical(), a.port())
}

/// A uTP socket's sender that records every destination for NAT emulation.
#[derive(Debug)]
struct RecordingSender {
    inner: Arc<dyn DatagramSender>,
    recent: Arc<RecentSends>,
}

impl DatagramSender for RecordingSender {
    fn local_addr(&self) -> SocketAddr {
        self.inner.local_addr()
    }

    fn send_to(&self, data: &[u8], to: SocketAddr) -> io::Result<usize> {
        self.recent.record(to, Instant::now());
        // audit: the wrapped sender records where the datagram reaches (the demux for a shared socket)
        self.inner.send_to(data, to)
    }
}

/// The accept filter of one uTP socket: `None` (everyone) with
/// `enable_incoming_utp` and no NAT emulation. Otherwise one closure: with
/// incoming uTP off it rejects every SYN, so it is never acked and the
/// dialler's connect times out (and falls back to TCP) instead of reaching
/// a socket nobody accepts on; with NAT emulation (`recent`) it accepts only
/// sources the socket sent to within [`NAT_MAPPING_LIFETIME`].
pub(crate) fn utp_accept_filter(
    incoming: bool,
    recent: Option<Arc<RecentSends>>,
) -> Option<AcceptFilter> {
    if incoming && recent.is_none() {
        return None;
    }
    Some(Arc::new(move |from: SocketAddr| {
        incoming
            && recent
                .as_ref()
                .is_none_or(|r| r.allows(from, Instant::now()))
    }))
}

/// One uTP socket per shared UDP socket, in the same order, registered as
/// its uTP handler and given the session's accept filter (with NAT
/// emulation, each socket its own mappings, fed by its sends). Must run
/// inside a tokio runtime.
pub(crate) fn utp_sockets(
    settings: &Settings,
    incoming: bool,
    udp: &[SharedUdpSocket],
) -> Vec<UtpSocket> {
    let mut cfg = UtpConfig::default();
    cfg.connect_timeout = settings.utp_connect_timeout;
    udp.iter()
        .map(|u| {
            let recent = settings
                .nat_emulation
                .then(|| Arc::new(RecentSends::default()));
            let sender: Arc<dyn DatagramSender> = match &recent {
                Some(r) => Arc::new(RecordingSender {
                    inner: u.sender(),
                    recent: Arc::clone(r),
                }),
                None => u.sender(),
            };
            let socket = UtpSocket::new(sender, cfg.clone());
            socket.set_accept_filter(utp_accept_filter(incoming, recent));
            u.set_handler(PacketKind::Utp, socket.handler());
            socket
        })
        .collect()
}

/// The uTP socket to dial `peer` from: the first one of the peer's address
/// family (an IPv4-mapped IPv6 peer counts as IPv4), as for the DHT and
/// UDP trackers; `None` without one.
pub(crate) fn utp_for<'a>(sockets: &'a [UtpSocket], peer: &SocketAddr) -> Option<&'a UtpSocket> {
    let v4 = peer.ip().to_canonical().is_ipv4();
    sockets.iter().find(|s| s.local_addr().is_ipv4() == v4)
}

/// A UDP socket on a free port for each address family that has a listener
/// but no shared UDP socket (its port was taken), on the IP of the family's
/// first listener, so the DHT and UDP trackers still run over that family.
/// One that cannot be bound is logged and left out.
pub(crate) fn fallback_udp(endpoints: &[Endpoint]) -> Vec<SharedUdpSocket> {
    let mut out = Vec::new();
    for v4 in [true, false] {
        let mut family = endpoints.iter().filter(|e| e.addr.is_ipv4() == v4);
        let Some(first) = family.clone().next() else {
            continue;
        };
        if family.any(|e| e.udp.is_some()) {
            continue;
        }
        let addr = SocketAddr::new(first.addr.ip(), 0);
        match SharedUdpSocket::bind(addr) {
            Ok(u) => {
                warn!(
                    listener = %first.addr,
                    udp = %u.local_addr(),
                    "UDP port taken; the DHT and UDP trackers use a free port"
                );
                out.push(u);
            }
            Err(e) => warn!(%addr, error = %e, "cannot bind a UDP socket for this family"),
        }
    }
    out
}

/// Starts a DHT on the shared UDP sockets, the first one of each address
/// family, and registers it as their DHT handler (so replies leave from the
/// address a query reached), restoring the state in `state` when given. The
/// bootstrap entries that are host names are resolved locally only without a
/// proxy; under one they are skipped, so no bootstrap lookup leaves the host
/// (an IP-literal entry still works, relayed). A DHT that cannot start at all
/// (no socket, say) is logged and left out.
pub(crate) async fn start_dht(
    settings: &Settings,
    udp: &[SharedUdpSocket],
    state: Option<&[u8]>,
) -> Option<Dht> {
    let state = state.and_then(|b| match DhtState::from_bytes(b) {
        Ok(s) => Some(s),
        Err(e) => {
            warn!(error = %e, "ignoring the saved DHT state; starting fresh");
            None
        }
    });
    let mut c = DhtConfig::default();
    c.bootstrap = settings.dht_bootstrap_nodes.clone();
    // A DHT matches every reply to the address it queried, and a query sent
    // to a name has no such address: under any proxy the bootstrap entries
    // that are names are skipped (an IP literal is still used, relayed), so
    // no bootstrap name is ever resolved on the host's own address (M3).
    c.resolve_bootstrap_names = settings.proxy.kind == fbt_net::proxy::ProxyKind::None;
    c.read_only = settings.dht_read_only;
    c.state = state;
    c.query_timeout = settings.dht_query_timeout;
    c.query_rate_per_ip = settings.dht_query_rate_per_ip;
    // At most one socket per family: the first one wins.
    let mut sockets: Vec<&SharedUdpSocket> = Vec::new();
    for u in udp {
        if !sockets
            .iter()
            .any(|s| s.local_addr().is_ipv4() == u.local_addr().is_ipv4())
        {
            sockets.push(u);
        }
    }
    let senders = sockets.iter().map(|s| s.sender()).collect();
    let r = Dht::spawn_on(c, senders).await.map(|(dht, input)| {
        let input: Arc<dyn DatagramHandler> = Arc::new(input);
        for s in &sockets {
            s.set_handler(PacketKind::Dht, Arc::clone(&input));
        }
        dht
    });
    match r {
        Ok(d) => Some(d),
        Err(e) => {
            warn!(error = %e, "cannot start the DHT; running without it");
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sa(s: &str) -> SocketAddr {
        s.parse().expect("address")
    }

    fn addr(i: u32) -> SocketAddr {
        SocketAddr::from((std::net::Ipv4Addr::from(0x0a00_0000 + i), 6881))
    }

    #[test]
    fn nat_emulation_lets_in_recent_destinations_only() {
        let r = RecentSends::default();
        let t0 = Instant::now();
        r.record(sa("10.0.0.1:6881"), t0);
        assert!(r.allows(sa("10.0.0.1:6881"), t0));
        // The same endpoint written as IPv4-mapped IPv6.
        assert!(r.allows(sa("[::ffff:10.0.0.1]:6881"), t0));
        // Endpoint-dependent: another port of the same host stays out.
        assert!(!r.allows(sa("10.0.0.1:6882"), t0));
        assert!(!r.allows(sa("10.0.0.1:6881"), t0 + NAT_MAPPING_LIFETIME));
    }

    #[test]
    fn recent_sends_are_bounded_and_keep_refreshed_ones() {
        let r = RecentSends::default();
        let t0 = Instant::now();
        for i in 0..MAX_RECENT_SENDS as u32 {
            r.record(addr(i), t0);
        }
        // The oldest is refreshed: the next overflow forgets addr(1).
        let t1 = t0 + Duration::from_secs(1);
        r.record(addr(0), t1);
        r.record(addr(5000), t1);
        assert_eq!(r.len(), MAX_RECENT_SENDS);
        assert!(r.allows(addr(0), t1));
        assert!(!r.allows(addr(1), t1));
        assert!(r.allows(addr(5000), t1));
        for i in 0..(3 * MAX_RECENT_SENDS as u32) {
            r.record(addr(10_000 + i), t1);
        }
        assert_eq!(r.len(), MAX_RECENT_SENDS);
        let g = r.inner.lock().expect("lock");
        assert_eq!(g.order.len(), g.last.len());
    }

    #[test]
    fn accept_filter_composes_both_rules() {
        assert!(utp_accept_filter(true, None).is_none());
        let recent = Arc::new(RecentSends::default());
        recent.record(sa("10.0.0.1:1"), Instant::now());
        let f = utp_accept_filter(true, Some(Arc::clone(&recent))).expect("filter");
        assert!(f(sa("10.0.0.1:1")) && !f(sa("10.0.0.2:1")));
        let f = utp_accept_filter(false, Some(recent)).expect("filter");
        assert!(!f(sa("10.0.0.1:1")), "incoming uTP off wins");
        let f = utp_accept_filter(false, None).expect("filter");
        assert!(!f(sa("10.0.0.1:1")));
    }

    fn hub(interval: Duration) -> LsdHub {
        let (tx, _rx) = mpsc::channel(1);
        let (lsd, _handler) = Lsd::spawn_on(LsdConfig::default(), Vec::new(), tx);
        LsdHub {
            lsd: Some(lsd),
            interval,
            state: Mutex::default(),
        }
    }

    fn h(i: u32) -> [u8; 20] {
        let mut x = [0u8; 20];
        x[..4].copy_from_slice(&i.to_be_bytes());
        x
    }

    #[test]
    fn lsd_sends_are_paced_to_the_receivers_burst() {
        let hub = hub(Duration::from_secs(300));
        let t0 = Instant::now();
        for i in 0..200 {
            hub.want(&[h(i)], t0);
        }
        // A burst of 5 messages (80 hashes), then nothing until credit refills.
        assert_eq!(hub.take_batch(t0).len(), 5 * LSD_HASHES_PER_MESSAGE);
        assert!(hub.take_batch(t0 + Duration::from_millis(250)).is_empty());
        let one = hub.take_batch(t0 + Duration::from_secs(1));
        assert_eq!(one.len(), LSD_HASHES_PER_MESSAGE);
        assert_eq!(one.first(), Some(&h(80)), "oldest first");
        // Credit is capped at the burst however long we wait; everything
        // arrives eventually, each hash once.
        let mut seen = 96;
        let mut now = t0 + Duration::from_secs(100);
        while seen < 200 {
            let b = hub.take_batch(now);
            assert!(b.len() <= 5 * LSD_HASHES_PER_MESSAGE);
            assert!(!b.is_empty());
            seen += b.len();
            now += Duration::from_secs(100);
        }
        assert_eq!(seen, 200);
        assert!(hub.take_batch(now).is_empty());
    }

    #[test]
    fn every_hash_of_a_torrent_goes_out_together_in_order() {
        let hub = hub(Duration::from_secs(300));
        let t0 = Instant::now();
        hub.want(&[h(1), h(2)], t0);
        assert_eq!(hub.take_batch(t0), vec![h(1), h(2)]);
        hub.want(&[h(1), h(2)], t0 + Duration::from_secs(1));
        assert!(hub.take_batch(t0 + Duration::from_secs(1)).is_empty());
    }

    #[test]
    fn a_torrent_is_announced_again_after_the_interval_only() {
        let interval = Duration::from_secs(300);
        let hub = hub(interval);
        let t0 = Instant::now();
        hub.want(&[h(1)], t0);
        assert_eq!(hub.take_batch(t0), vec![h(1)]);
        let mid = t0 + interval / 2;
        hub.want(&[h(1)], mid);
        assert!(hub.take_batch(mid).is_empty(), "within the interval");
        let later = t0 + interval + Duration::from_secs(1);
        hub.want(&[h(1)], later);
        assert_eq!(hub.take_batch(later), vec![h(1)], "after the interval");
        hub.want(&[h(1)], later + Duration::from_secs(1));
        assert!(hub.take_batch(later + Duration::from_secs(1)).is_empty());
    }

    /// A loopback port free for both protocols, as the bind tests need: it
    /// comes from the UDP allocator (ports from there sit in no UDP-excluded
    /// block, the Windows case this fix is for) and a TCP bind on it proves
    /// TCP can use it too. A failing TCP bind drops the UDP socket and tries
    /// again, up to 20 times; both probes are dropped before the port is
    /// returned.
    fn free_loopback_port() -> u16 {
        for _ in 0..20 {
            let udp = std::net::UdpSocket::bind("127.0.0.1:0").expect("a probe UDP socket");
            let local = udp.local_addr().expect("the probe UDP address");
            let tcp_free = std::net::TcpListener::bind(local).is_ok();
            drop(udp);
            if tcp_free {
                return local.port();
            }
        }
        panic!("no port free for both TCP and UDP in 20 tries");
    }

    #[tokio::test]
    async fn a_refused_udp_port_is_retried_on_a_port_this_code_picks() {
        let port = free_loopback_port();
        // The first UDP bind is refused whatever port it is offered: attempt
        // 1 asks the OS for port 0, and were the OS to hand out this very
        // port, attempt 1 would succeed and the retry would never run.
        let mut udp_calls = 0;
        let (ep, udp_err) = bind_one_with(
            sa("127.0.0.1:0"),
            true,
            &mut |local: SocketAddr| {
                udp_calls += 1;
                if udp_calls > 1 && local.port() == port {
                    SharedUdpSocket::bind(local)
                } else {
                    Err(io::Error::from(io::ErrorKind::PermissionDenied))
                }
            },
            &mut || port,
        )
        .expect("a bind whose UDP failure is retried");
        assert_eq!(
            ep.addr.port(),
            port,
            "a refused UDP port was not retried on a picked port"
        );
        assert!(
            udp_err.is_none(),
            "a retry that binds both protocols reports no UDP error"
        );
        let udp = ep.udp.expect("the retry binds UDP beside TCP");
        assert_eq!(
            udp.local_addr().port(),
            port,
            "the UDP socket keeps the port the retry picked"
        );
        udp.close();
    }

    #[tokio::test]
    async fn a_busy_picked_port_counts_as_an_attempt() {
        let busy = free_loopback_port();
        let holder = std::net::TcpListener::bind(sa(&format!("127.0.0.1:{busy}")))
            .expect("a listener holding the busy port");
        let picked = free_loopback_port();
        // As in the retry test, the first UDP bind is refused whatever port
        // it is offered, so the test never depends on what port 0 returns.
        let mut udp_calls = 0;
        let mut calls = 0;
        let bound = bind_one_with(
            sa("127.0.0.1:0"),
            true,
            &mut |local: SocketAddr| {
                udp_calls += 1;
                if udp_calls > 1 && local.port() == picked {
                    SharedUdpSocket::bind(local)
                } else {
                    Err(io::Error::from(io::ErrorKind::PermissionDenied))
                }
            },
            &mut || {
                calls += 1;
                if calls == 1 { busy } else { picked }
            },
        );
        // Matched by hand, not with expect: when a busy picked port turns
        // into an error for the caller, that is what must fail, with this
        // message, and not a line above it.
        let (ep, udp_err) = match bound {
            Ok(ok) => ok,
            Err(e) => panic!("a busy picked port was returned as an error: {e}"),
        };
        assert_eq!(
            ep.addr.port(),
            picked,
            "the attempt after the busy port did not land on the free one"
        );
        assert!(
            udp_err.is_none(),
            "a bind that survives a busy picked port reports no UDP error"
        );
        let udp = ep.udp.expect("the attempt on the free port binds UDP too");
        assert_eq!(
            udp.local_addr().port(),
            picked,
            "the UDP socket keeps the port of the attempt that succeeded"
        );
        assert_eq!(
            calls, 2,
            "the busy picked port was not counted as an attempt"
        );
        udp.close();
        drop(holder);
    }

    #[tokio::test]
    async fn an_explicit_port_is_not_retried() {
        let port = free_loopback_port();
        let addr = sa(&format!("127.0.0.1:{port}"));
        let mut refusals = 0;
        let (ep, udp_err) = bind_one_with(
            addr,
            true,
            &mut |_: SocketAddr| {
                refusals += 1;
                Err(io::Error::from(io::ErrorKind::PermissionDenied))
            },
            &mut || -> u16 { panic!("an explicit port retried on a picked port") },
        )
        .expect("a bind on an explicit port");
        assert!(ep.tcp.is_some(), "the explicit port keeps its listener");
        assert_eq!(
            ep.addr, addr,
            "an explicit bind keeps the port it was given"
        );
        let e = udp_err.expect("the refused UDP bind comes back to the caller");
        assert_eq!(
            e.kind(),
            io::ErrorKind::PermissionDenied,
            "the caller gets the UDP bind's own error"
        );
        assert!(
            ep.udp.is_none(),
            "an explicit port whose UDP bind failed keeps no UDP socket"
        );
        assert_eq!(refusals, 1, "an explicit port gets exactly one UDP bind");
    }

    #[test]
    fn random_dynamic_ports_stay_in_range() {
        let mut seen = HashSet::new();
        for _ in 0..10_000 {
            let port = random_dynamic_port();
            assert!(
                (49_152..=65_535).contains(&port),
                "{port} is outside the dynamic range"
            );
            seen.insert(port);
        }
        assert!(
            seen.len() >= 100,
            "10 000 draws gave only {} distinct ports",
            seen.len()
        );
    }
}
