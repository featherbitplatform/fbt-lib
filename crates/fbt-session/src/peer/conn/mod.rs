//! The per-peer connection task.
//!
//! One task per connection runs a single `select!` loop over the framed
//! socket, the command channel from the torrent and one timer (idle,
//! keepalive and request deadlines). Everything read from the socket is
//! hostile: protocol violations end the connection with
//! [`DisconnectReason::Protocol`], never a panic.
//!
//! M1 never sends `AllowedFast` (we do not generate our own allowed-fast set
//! yet), so requests from a remote we choke are always dropped or rejected.
//!
//! The BEP 10 extension layer lives in [`super::ext`]; this file only routes
//! extended messages. Without metadata (`PeerCtx::layout` is `None`) the
//! connection runs in no-metadata mode: the remote's piece announcements
//! are buffered unvalidated (bounded) and replayed on
//! [`PeerCommand::MetadataReady`].

mod inbound;
mod outbound;
mod state;
#[cfg(test)]
mod tests;

use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use fbt_core::{BLOCK_SIZE, Bitfield, BlockRef, PeerId, PieceLayout};
use fbt_net::proxy::{ProxyConfig, ProxyKind, ProxyTarget, connect_tcp_from};
use fbt_utp::{UtpError, UtpSocket};
use fbt_wire::{
    CryptoMethods, Handshake, HandshakeError, MseStream, Reserved, WireError, initiate,
    read_handshake, write_handshake,
};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::{mpsc, watch};
use tokio::time::{Instant, timeout, timeout_at};

use super::ext::ExtConfig;
use super::messages::{DisconnectReason, PeerCommand, PeerEvent};
use super::transport::{PeerTransport, Transport};
use crate::bandwidth::{Bandwidth, BucketPair};
use crate::net::ExternalIp;
use crate::picker::PeerKey;
use crate::proxy_health::ProxyHealth;
use crate::settings::Settings;
use state::Conn;

/// Bytes of a BitTorrent handshake.
const HANDSHAKE_LEN: u64 = 68;

/// Command queue room beyond `max_incoming_requests`: every queued remote
/// request may be answered by one command, plus control commands and the
/// answers to the torrent's 64 pending `hash request`s at most
/// (`MAX_PENDING_HASH_REQUESTS`).
const COMMAND_HEADROOM: usize = 128;

/// Capacity of a peer task's command channel. A full queue closes the peer
/// as stalled, so it must hold an answer for every request we accept.
pub(crate) fn command_queue(settings: &Settings) -> usize {
    settings
        .max_incoming_requests
        .saturating_add(COMMAND_HEADROOM)
}
/// Most allowed-fast pieces kept per connection; further `AllowedFast`
/// messages are ignored (BEP 6 sets are around ten pieces).
pub(crate) const MAX_ALLOWED_FAST: usize = 64;
/// Most `Have`s buffered before the metadata arrives; further ones are
/// ignored.
pub(crate) const MAX_PENDING_HAVES: usize = 4096;
/// Frame length limit before the metadata is known. It also bounds the one
/// bitfield buffered in no-metadata mode.
const NO_METADATA_MAX_FRAME: u32 = 1 << 20;

/// The codec's frame length limit: a block or the whole bitfield, at least
/// 1 MiB; [`NO_METADATA_MAX_FRAME`] without metadata.
fn max_frame(num_pieces: Option<u32>) -> u32 {
    num_pieces.map_or(NO_METADATA_MAX_FRAME, |n| {
        (BLOCK_SIZE + 13)
            .max(n.div_ceil(8).saturating_add(1))
            .max(1 << 20)
    })
}

/// What the session knows of its peer tasks' lifetimes: how many still hold
/// a connection (or a dial) open, and a signal that ends every task of an
/// older network stack at once. Cheap to clone; one per session.
#[derive(Debug, Clone)]
pub(crate) struct PeerLife {
    /// Peer tasks whose connection or dial is still open.
    pub open: Arc<watch::Sender<usize>>,
    /// Tasks stamped with a network generation below this value drop their
    /// connection now, whatever they are doing (a write the remote never
    /// reads included), and report [`DisconnectReason::NetworkChanged`].
    kill: Arc<watch::Sender<u64>>,
}

impl PeerLife {
    pub(crate) fn new() -> PeerLife {
        PeerLife {
            open: Arc::new(watch::channel(0).0),
            kill: Arc::new(watch::channel(0).0),
        }
    }

    /// Ends every peer task of a network generation below `generation` at
    /// once (see [`kill`](Self::kill)).
    pub(crate) fn kill_below(&self, generation: u64) {
        self.kill.send_if_modified(|k| {
            let raise = *k < generation;
            if raise {
                *k = generation;
            }
            raise
        });
    }

    /// Spawns a peer task running `task` for a connection of network
    /// generation `generation`: counted in [`open`](Self::open) while it
    /// runs, and dropped (its connection with it) when
    /// [`kill_below`](Self::kill_below) passes its generation, after which
    /// it reports [`DisconnectReason::NetworkChanged`] through `ctx` as any
    /// ended task does. The count goes down once the connection is dropped,
    /// before that report.
    fn spawn<F>(&self, ctx: PeerCtx, generation: u64, task: F)
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        let open = Arc::clone(&self.open);
        open.send_modify(|n| *n = n.saturating_add(1));
        let mut kill = self.kill.subscribe();
        tokio::spawn(async move {
            let killed = {
                let _open = OpenGuard(open);
                tokio::select! {
                    biased;
                    k = kill.wait_for(|k| *k > generation) => k.is_ok(),
                    () = task => false,
                }
                // `task` (and its connection) is dropped here, then the guard.
            };
            if killed {
                report(&ctx, DisconnectReason::NetworkChanged, Vec::new(), None).await;
            }
        });
    }
}

/// Counts one open peer task down when dropped.
struct OpenGuard(Arc<watch::Sender<usize>>);

impl Drop for OpenGuard {
    fn drop(&mut self) {
        self.0.send_modify(|n| *n = n.saturating_sub(1));
    }
}

/// Everything a peer task needs from its torrent.
#[derive(Debug, Clone)]
pub(crate) struct PeerCtx {
    pub key: PeerKey,
    /// The hash this connection runs under (v1, or the truncated v2).
    pub info_hash: [u8; 20],
    /// The torrent's truncated v2 hash, when it has one.
    pub v2_hash: Option<[u8; 20]>,
    pub our_id: PeerId,
    /// `None` while the metadata is pending.
    pub layout: Option<PieceLayout>,
    pub have: Bitfield,
    pub ext: ExtConfig,
    pub settings: Arc<Settings>,
    pub events: mpsc::Sender<PeerEvent>,
    /// The connection is RC4-encrypted (MSE), as `MseStream::is_encrypted`
    /// reports it after the handshake; copied into `PeerEvent::Connected`.
    pub encrypted: bool,
    /// The transport the connection runs over; copied into
    /// `PeerEvent::Connected`.
    pub transport: Transport,
    /// The session's rate limits.
    pub bandwidth: Arc<Bandwidth>,
    /// The torrent's own rate limit buckets.
    pub torrent_rate: BucketPair,
    /// The session's external address votes; the peer's `yourip` goes in.
    pub external_ip: Arc<ExternalIp>,
    /// The network stack generation this dial or accept read; a change to a
    /// newer one under a dial or handshake ends the connection with
    /// [`DisconnectReason::NetworkChanged`].
    pub net_generation: u64,
    /// Fires on every stack change, carrying the new generation: a dial and
    /// a handshake wait on it so they do not finish on a stack that no
    /// longer exists.
    pub net_changed: watch::Receiver<u64>,
    /// The proxy [`net_generation`](Self::net_generation)'s stack dials
    /// peers through (or none); `proxy_peers` and `kind` decide whether a
    /// TCP dial goes through it.
    pub proxy: ProxyConfig,
    /// The local addresses [`net_generation`](Self::net_generation)'s stack
    /// dials from ([`NetworkSettings::bind`](crate::NetworkSettings::bind)):
    /// every TCP dial, to the peer or to the proxy, leaves from the address
    /// of its family, and a family without one is not dialled.
    pub bind: Option<Vec<IpAddr>>,
    /// The session's peer task lifetimes (see [`PeerLife`]).
    pub life: PeerLife,
    /// The session's proxy health: a proxied dial reports what it saw, so a
    /// proxy that is down or refuses login is noticed from a peer dial too.
    pub health: Arc<ProxyHealth>,
}

/// A peer connection's stream: MSE (RC4 or plaintext after the MSE
/// handshake) or a plain BitTorrent connection, over TCP or uTP.
pub(crate) type PeerStream = MseStream<PeerTransport>;

/// Connects to `addr` over `transport` and runs the peer task; returns its
/// command channel. `mse` is the MSE `crypto_provide` to open with, `None`
/// for a plain BitTorrent handshake; `utp` is the socket to dial uTP from
/// (required for [`Transport::Utp`]).
///
/// A failed or timed-out connect is reported as `Disconnected` with
/// [`DisconnectReason::Io`] and `connect_failed: Some(transport)`; a failed
/// MSE handshake (timeouts included) with [`DisconnectReason::Encryption`].
/// The MSE and BitTorrent handshakes share one `handshake_timeout`, which
/// starts once the connect succeeded.
pub(crate) fn spawn_outgoing(
    addr: SocketAddr,
    mut ctx: PeerCtx,
    mse: Option<CryptoMethods>,
    transport: Transport,
    utp: Option<UtpSocket>,
) -> mpsc::Sender<PeerCommand> {
    let (tx, rx) = mpsc::channel(command_queue(&ctx.settings));
    let life = ctx.life.clone();
    let (report_ctx, generation) = (ctx.clone(), ctx.net_generation);
    life.spawn(report_ctx, generation, async move {
        // The stack this dial read: a change to a newer one before the
        // transport opens (or during a handshake) drops the stream and
        // reports `NetworkChanged`, so a connection is never finished on a
        // stack the session no longer has.
        let generation = ctx.net_generation;
        let mut net_changed = ctx.net_changed.clone();
        let dial = connect(addr, transport, utp, &ctx);
        let stream = match until_unchanged(&mut net_changed, generation, dial).await {
            Some(Ok(stream)) => stream,
            Some(Err((reason, failed))) => {
                let failed = failed.then_some(transport);
                return report(&ctx, reason, Vec::new(), failed).await;
            }
            None => {
                return report(&ctx, DisconnectReason::NetworkChanged, Vec::new(), None).await;
            }
        };
        // The dial finished in the same step the change fired: the stream
        // is still on the old stack.
        if *net_changed.borrow() != generation {
            drop(stream);
            return report(&ctx, DisconnectReason::NetworkChanged, Vec::new(), None).await;
        }
        ctx.transport = transport;
        let deadline = after(Instant::now(), ctx.settings.handshake_timeout);
        let stream: PeerStream = match mse {
            None => MseStream::plaintext(stream, Vec::new()),
            Some(provide) => {
                let attempt = timeout_at(deadline, initiate(stream, &ctx.info_hash, provide, b""));
                match until_unchanged(&mut net_changed, generation, attempt).await {
                    Some(Ok(Ok(s))) => s,
                    Some(Ok(Err(e))) => {
                        let reason = DisconnectReason::Encryption(e.to_string());
                        return report(&ctx, reason, Vec::new(), None).await;
                    }
                    Some(Err(_)) => {
                        let reason = DisconnectReason::Encryption("MSE handshake timed out".into());
                        return report(&ctx, reason, Vec::new(), None).await;
                    }
                    None => {
                        return report(&ctx, DisconnectReason::NetworkChanged, Vec::new(), None)
                            .await;
                    }
                }
            }
        };
        ctx.encrypted = stream.is_encrypted();
        run_peer_until(stream, None, addr, ctx, rx, deadline).await;
    });
    tx
}

/// Waits for `fut`, giving up when the session's stack generation moves
/// away from `generation` (a change under this dial or handshake):
/// `Some(v)` when `fut` finished first, `None` on a change. The sender
/// dropped instead (the session gone with it) is not a change: `fut` is
/// then left to end on its own, by its own timeout.
async fn until_unchanged<T>(
    net_changed: &mut watch::Receiver<u64>,
    generation: u64,
    fut: impl std::future::Future<Output = T>,
) -> Option<T> {
    let mut fut = std::pin::pin!(fut);
    // Biased, with the change read first: a dial spawned just before a change
    // can be polled first, and without this the change branch and the dial
    // would be polled in random order, so a ready dial could open on the
    // replaced stack (M1). The branch yields a plain `bool`, so the watch's
    // guard is dropped inside the `select!` and never crosses the await below
    // (the peer task's future must stay `Send`).
    let session_gone = tokio::select! {
        biased;
        changed = net_changed.wait_for(|g| *g != generation) => changed.is_err(),
        v = &mut fut => return Some(v),
    };
    if session_gone { Some(fut.await) } else { None }
}

/// Whether a peer TCP dial goes through `proxy` ([`ProxyConfig::proxy_peers`]
/// and a kind other than [`ProxyKind::None`]).
fn proxied(proxy: &ProxyConfig) -> bool {
    proxy.kind != ProxyKind::None && proxy.proxy_peers
}

/// Opens the transport to `addr`. TCP waits up to `connect_timeout` (through
/// the proxy when [`PeerCtx::proxy`] covers peers); uTP up
/// to the socket's connect timeout (`utp_connect_timeout`). Fails with
/// [`DisconnectReason::Io`] and whether it was a connect failure that the
/// other transport may get past: every TCP error and timeout, a uTP
/// `ConnectTimeout`, `Reset` or `TooManyConnections` (a full uTP table
/// says nothing about TCP). The other local uTP errors (no socket for the
/// address family, the socket closed) are not.
async fn connect(
    addr: SocketAddr,
    transport: Transport,
    utp: Option<UtpSocket>,
    ctx: &PeerCtx,
) -> Result<PeerTransport, (DisconnectReason, bool)> {
    let settings = &ctx.settings;
    let io = |msg: String| DisconnectReason::Io(msg);
    // The dial belongs to the stack it read: a dial spawned just before a
    // change can be polled after it (the future is created when the dial is
    // spawned, not when it is polled), so the generation is read here, right
    // before anything is dialled, and the dial is refused on a replaced stack
    // (M1). The select in `until_unchanged` is biased to prefer the change,
    // but this is what stops the dial itself.
    if *ctx.net_changed.borrow() != ctx.net_generation {
        return Err((DisconnectReason::NetworkChanged, false));
    }
    match transport {
        Transport::Tcp if proxied(&ctx.proxy) => {
            // The proxy dial, negotiation and reply share the timeout.
            match connect_tcp_from(
                &ctx.proxy,
                ProxyTarget::Addr(addr),
                settings.connect_timeout,
                ctx.bind.as_deref(),
            )
            .await
            {
                Ok(s) => {
                    // A dial that got through says the proxy is up: probe
                    // now rather than wait out the backoff. The report is
                    // stamped with the stack this dial read, so a success on
                    // a replaced stack is dropped (I1-sub).
                    ctx.health.dial_succeeded(ctx.net_generation);
                    Ok(PeerTransport::Tcp(s))
                }
                Err(e) => {
                    // A failure about the proxy moves its state (never a
                    // dial for the target); the dial path never blocks on it.
                    // The report carries this dial's generation.
                    ctx.health.dial_failed(ctx.net_generation, &e);
                    Err((io(e.to_string()), true))
                }
            }
        }
        Transport::Tcp => {
            // The one direct TCP dial the session makes for a peer, from the
            // stack's bind address of its family: the helper records it where
            // it leaves the host (the proxied arm records the proxy's address
            // instead), and records nothing for a family it does not dial.
            let dial = fbt_net::tcp::connect(addr, ctx.bind.as_deref());
            match timeout(settings.connect_timeout, dial).await {
                Ok(Ok(s)) => Ok(PeerTransport::Tcp(s)),
                Ok(Err(e)) => Err((io(e.to_string()), true)),
                Err(_) => Err((io("connect timed out".to_owned()), true)),
            }
        }
        Transport::Utp => {
            let Some(socket) = utp else {
                return Err((
                    io("no uTP socket for this address family".to_owned()),
                    false,
                ));
            };
            // The socket times the connect out itself; this outer bound,
            // a second later, only guards against one that never resolves.
            let bound = settings
                .utp_connect_timeout
                .saturating_add(Duration::from_secs(1));
            // An IPv4-mapped peer is dialled from the IPv4 socket.
            let to = SocketAddr::new(addr.ip().to_canonical(), addr.port());
            // audit: the uTP socket's sender records outbound in OwnedSender::send_to (or the demux)
            match timeout(bound, socket.connect(to)).await {
                Ok(Ok(s)) => Ok(PeerTransport::Utp(s)),
                Ok(Err(e)) => {
                    let failed = matches!(
                        e,
                        UtpError::ConnectTimeout | UtpError::Reset | UtpError::TooManyConnections
                    );
                    Err((io(e.to_string()), failed))
                }
                Err(_) => Err((io(UtpError::ConnectTimeout.to_string()), true)),
            }
        }
    }
}

/// Runs the peer task on an accepted stream whose handshake the listener
/// already read (after the MSE handshake, if any); returns its command
/// channel. `ctx.encrypted` and `ctx.transport` must already describe
/// `stream`.
pub(crate) fn spawn_incoming(
    stream: PeerStream,
    remote: Handshake,
    addr: SocketAddr,
    ctx: PeerCtx,
) -> mpsc::Sender<PeerCommand> {
    let (tx, rx) = mpsc::channel(command_queue(&ctx.settings));
    let life = ctx.life.clone();
    let (report_ctx, generation) = (ctx.clone(), ctx.net_generation);
    life.spawn(
        report_ctx,
        generation,
        run_peer(stream, Some(remote), addr, ctx, rx),
    );
    tx
}

/// Runs one connection to completion. `remote` is the already-read handshake
/// of an incoming connection, or `None` for an outgoing one. Always ends with
/// exactly one `Disconnected` event.
/// The handshake must finish within `handshake_timeout`.
pub(crate) async fn run_peer<S: AsyncRead + AsyncWrite + Unpin>(
    stream: S,
    remote: Option<Handshake>,
    addr: SocketAddr,
    ctx: PeerCtx,
    cmds: mpsc::Receiver<PeerCommand>,
) {
    let deadline = after(Instant::now(), ctx.settings.handshake_timeout);
    run_peer_until(stream, remote, addr, ctx, cmds, deadline).await;
}

/// [`run_peer`] with the handshake due by `deadline`.
async fn run_peer_until<S: AsyncRead + AsyncWrite + Unpin>(
    mut stream: S,
    remote: Option<Handshake>,
    addr: SocketAddr,
    ctx: PeerCtx,
    mut cmds: mpsc::Receiver<PeerCommand>,
    deadline: Instant,
) {
    // An outgoing dial (`remote` is `None`) records the stack generation it
    // read: a change under the handshake ends it with `NetworkChanged`,
    // like the dial. An incoming connection is stamped at accept and the
    // torrent closes it (see `swarm::on_network_changed`).
    let handshake_result = if remote.is_none() {
        let generation = ctx.net_generation;
        let mut net_changed = ctx.net_changed.clone();
        match until_unchanged(
            &mut net_changed,
            generation,
            handshake(&mut stream, remote, &ctx, deadline),
        )
        .await
        {
            Some(r) => r,
            None => Err(DisconnectReason::NetworkChanged),
        }
    } else {
        handshake(&mut stream, remote, &ctx, deadline).await
    };
    let (reason, outstanding) = match handshake_result {
        Err(reason) => (reason, Vec::new()),
        Ok(mut theirs) => {
            // As libtorrent does (`bt_peer_connection.cpp`), a connection
            // under the truncated v2 hash speaks v2 whatever its reserved
            // bit: libtorrent sets the bit only to offer a v1-hash
            // connection the upgrade.
            if ctx.v2_hash == Some(ctx.info_hash) {
                theirs.reserved.set_v2();
            }
            // Counted for mixed mode while connected (dropped with this
            // scope).
            let throttles = ctx
                .bandwidth
                .peer(ctx.transport, addr.ip(), &ctx.torrent_rate);
            // The handshakes are charged, never delayed.
            throttles.down.charge(HANDSHAKE_LEN);
            throttles.up.charge(HANDSHAKE_LEN);
            let mut conn = Conn::new(stream, &theirs, addr.ip(), &ctx, &throttles);
            let connected = PeerEvent::Connected {
                key: ctx.key,
                peer_id: theirs.peer_id,
                reserved: theirs.reserved,
                addr,
                encrypted: ctx.encrypted,
                transport: ctx.transport,
            };
            let reason = match conn.emit(connected).await {
                Err(reason) => reason,
                Ok(()) => conn.serve(&mut cmds, &ctx.have).await,
            };
            (reason, conn.outstanding.into_keys().collect())
        }
    };
    report(&ctx, reason, outstanding, None).await;
}

async fn report(
    ctx: &PeerCtx,
    reason: DisconnectReason,
    outstanding: Vec<BlockRef>,
    connect_failed: Option<Transport>,
) {
    let ev = PeerEvent::Disconnected {
        key: ctx.key,
        reason,
        outstanding,
        connect_failed,
    };
    // The torrent may already be gone; nothing is left to tell then.
    let _ = ctx.events.send(ev).await;
}

/// Exchanges handshakes by `deadline` and checks the remote's.
async fn handshake<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    remote: Option<Handshake>,
    ctx: &PeerCtx,
    deadline: Instant,
) -> Result<Handshake, DisconnectReason> {
    let mut reserved = Reserved::default();
    reserved.set_fast();
    reserved.set_extended();
    // BEP 52, only for a torrent with a v2 hash: libtorrent drops an
    // incoming plaintext handshake with the bit for a v1-only torrent.
    if ctx.v2_hash.is_some() {
        reserved.set_v2();
    }
    if ctx.ext.dht_port.is_some() {
        reserved.set_dht();
    }
    let ours = Handshake {
        reserved,
        info_hash: ctx.info_hash,
        peer_id: ctx.our_id,
    };
    let io = |e: std::io::Error| DisconnectReason::Io(e.to_string());
    let exchange = async {
        match remote {
            Some(theirs) => {
                check_handshake(&theirs, ctx)?;
                write_handshake(stream, &ours).await.map_err(io)?;
                Ok(theirs)
            }
            None => {
                write_handshake(stream, &ours).await.map_err(io)?;
                let theirs = read_handshake(stream).await.map_err(|e| match e {
                    HandshakeError::Io(e) => io(e),
                    e => DisconnectReason::Protocol(e.to_string()),
                })?;
                check_handshake(&theirs, ctx)?;
                Ok(theirs)
            }
        }
    };
    timeout_at(deadline, exchange)
        .await
        .map_err(|_| DisconnectReason::HandshakeTimeout)?
}

fn check_handshake(theirs: &Handshake, ctx: &PeerCtx) -> Result<(), DisconnectReason> {
    if theirs.info_hash != ctx.info_hash {
        return Err(DisconnectReason::InfoHashMismatch);
    }
    if theirs.peer_id == ctx.our_id {
        return Err(DisconnectReason::SelfConnection);
    }
    Ok(())
}

fn wire_reason(e: WireError) -> DisconnectReason {
    match e {
        WireError::Io(e) => DisconnectReason::Io(e.to_string()),
        e => DisconnectReason::Protocol(e.to_string()),
    }
}

fn protocol(msg: &str) -> DisconnectReason {
    DisconnectReason::Protocol(msg.to_owned())
}

/// `t + d`, saturating far in the future instead of overflowing.
pub(crate) fn after(t: Instant, d: Duration) -> Instant {
    t.checked_add(d)
        .or_else(|| t.checked_add(Duration::from_secs(86_400 * 365)))
        .unwrap_or(t)
}

type Flow = Result<(), DisconnectReason>;

/// The bytes `m` takes on the wire (its frame, length prefix included):
/// what the rate limits count.
pub(crate) fn wire_len(m: &fbt_wire::Message) -> u64 {
    use fbt_wire::Message as M;
    let payload = match m {
        M::KeepAlive => return 4,
        M::Choke | M::Unchoke | M::Interested | M::NotInterested | M::HaveAll | M::HaveNone => 0,
        M::Have(_) | M::SuggestPiece(_) | M::AllowedFast(_) => 4,
        M::Port(_) => 2,
        M::Request(_) | M::Cancel(_) | M::RejectRequest(_) => 12,
        M::Bitfield(b) => b.len(),
        M::Piece { data, .. } => data.len().saturating_add(8),
        M::Extended { payload, .. } => payload.len().saturating_add(1),
        M::HashRequest(_) | M::HashReject(_) => 48,
        M::Hashes { hashes, .. } => hashes.len().saturating_add(48),
        M::Unknown { payload, .. } => payload.len(),
    };
    (payload as u64).saturating_add(5)
}
