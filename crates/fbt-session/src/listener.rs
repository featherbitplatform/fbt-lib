//! Accepts incoming peer connections, over TCP and uTP, and routes them to
//! torrents by the info hash in their handshake. The first 20 bytes tell a plaintext
//! handshake from MSE; MSE connections are answered as responder and
//! matched to a torrent by `HASH('req2', SKEY)`.

use std::collections::{HashMap, VecDeque};
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Duration;

use fbt_utp::UtpSocket;
use fbt_wire::{
    CryptoMethods, Handshake, MseStream, is_plaintext_handshake_prefix, read_handshake, respond,
    write_handshake,
};
use tokio::io::AsyncReadExt;
use tokio::net::TcpListener;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use tokio::task::JoinHandle;
use tokio::time::{Instant, timeout_at};
use tracing::debug;

use crate::peer::conn::{PeerStream, after};
use crate::peer::transport::PeerTransport;
use crate::session::{SessionInner, Shared};
use crate::settings::EncryptionPolicy;

/// Pause after a failed `accept` (for example out of file descriptors).
const ACCEPT_BACKOFF: Duration = Duration::from_millis(100);

/// Handshakes in progress per source IP, over every accept loop and both
/// transports; further connections from that IP are dropped unread.
const MAX_PENDING_PER_IP: usize = 8;

/// How often an IP whose connections the session refuses (IP filter or
/// ban) is reported with [`Event::PeerBlocked`](crate::Event::PeerBlocked);
/// its other refusals in between are only logged, so a blocked host that
/// reconnects in a loop cannot flood the event channel.
const BLOCKED_REPORT_INTERVAL: Duration = Duration::from_secs(60);

/// Refused IPs [`BlockedReports`] remembers; when full, the oldest is
/// forgotten (and may be reported again).
const MAX_BLOCKED_REPORTS: usize = 1024;

/// When each recently refused IP was last reported.
#[derive(Debug, Default)]
struct BlockedReports {
    last: HashMap<IpAddr, Instant>,
    /// `last` in report order, oldest first.
    order: VecDeque<IpAddr>,
}

impl BlockedReports {
    /// Whether a refusal of `ip` at `now` is reported: the first one, and
    /// then once per [`BLOCKED_REPORT_INTERVAL`].
    fn should_report(&mut self, ip: IpAddr, now: Instant) -> bool {
        // `::ffff:a.b.c.d` and `a.b.c.d` are one source.
        let ip = ip.to_canonical();
        if let Some(at) = self.last.get(&ip) {
            if now.saturating_duration_since(*at) < BLOCKED_REPORT_INTERVAL {
                return false;
            }
            self.order.retain(|a| *a != ip);
            self.last.remove(&ip);
        }
        while self.order.len() >= MAX_BLOCKED_REPORTS {
            let Some(old) = self.order.pop_front() else {
                break;
            };
            self.last.remove(&old);
        }
        self.last.insert(ip, now);
        self.order.push_back(ip);
        true
    }
}

/// Accept-side state shared by every accept loop of the session, so the
/// limits hold across all listen addresses and both transports together.
#[derive(Debug)]
pub(crate) struct ListenerState {
    /// Connections still sending their handshake, on every accept loop
    /// together (`max_peers_global` permits); more are dropped at once. Go
    /// through [`ListenerState::admit`], which also counts per source IP.
    pub pending: Arc<Semaphore>,
    /// Handshakes in progress per source IP (at most [`MAX_PENDING_PER_IP`]
    /// each). One entry per pending handshake at most, so the map is
    /// bounded by `pending`'s permits.
    per_ip: Mutex<HashMap<IpAddr, usize>>,
    /// Throttles the reports of refused connections.
    blocked_reports: Mutex<BlockedReports>,
    /// The permits the semaphore holds in total (available plus the ones
    /// in flight) and the permits that could not be forgotten when the
    /// limit was lowered (held by in-flight handshakes): one lock for the
    /// whole adjustment, so a raise and a lower never interleave.
    pending_limit: Mutex<PendingLimit>,
}

/// The pending-handshake semaphore's bookkeeping: `installed` is the number
/// of permits the semaphore holds in total (available plus the ones in
/// flight), `debt` the permits that could not be forgotten when the limit
/// was lowered (held by in-flight handshakes; forgotten as they come back).
#[derive(Debug)]
struct PendingLimit {
    installed: usize,
    debt: usize,
}

impl ListenerState {
    pub(crate) fn new(max_peers_global: usize) -> ListenerState {
        let permits = max_peers_global.clamp(1, Semaphore::MAX_PERMITS);
        ListenerState {
            pending: Arc::new(Semaphore::new(permits)),
            per_ip: Mutex::new(HashMap::new()),
            blocked_reports: Mutex::new(BlockedReports::default()),
            pending_limit: Mutex::new(PendingLimit {
                installed: permits,
                debt: 0,
            }),
        }
    }

    /// Makes the pending-handshake semaphore follow the global limit:
    /// permits are added when it rises, and forgotten when it falls (the
    /// ones held by in-flight handshakes are forgotten as they come back).
    /// Never blocks. Invariant: `installed - debt` is the limit, so a
    /// change back to `installed` (a raise while permits are still owed)
    /// clears the debt.
    pub(crate) fn set_pending_limit(&self, limit: usize) {
        let permits = limit.clamp(1, Semaphore::MAX_PERMITS);
        let mut limit = self
            .pending_limit
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if permits > limit.installed {
            self.pending.add_permits(permits - limit.installed);
            limit.installed = permits;
            limit.debt = 0;
        } else {
            // Equal to `installed` forgets nothing and sets the debt to 0.
            let reduced = self.pending.forget_permits(limit.installed - permits);
            limit.debt = (limit.installed - permits) - reduced;
            limit.installed -= reduced;
        }
    }

    /// Returns a pending-handshake permit: forgotten while permits are owed
    /// to a lowered limit, released otherwise. The bookkeeping is read and
    /// the permit is spent under the same lock, so no accept can take a
    /// permit between the two.
    fn give_back(&self, permit: OwnedSemaphorePermit) {
        let mut limit = self
            .pending_limit
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if limit.debt > 0 {
            limit.debt -= 1;
            limit.installed = limit.installed.saturating_sub(1);
            permit.forget();
        } else {
            drop(permit);
        }
    }

    /// Whether a refused connection from `ip` is reported now (see
    /// [`BLOCKED_REPORT_INTERVAL`]).
    fn report_blocked(&self, ip: IpAddr, now: Instant) -> bool {
        self.blocked_reports
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .should_report(ip, now)
    }

    /// Admits a connection from `addr` into the pending-handshake phase:
    /// `None` when the session-wide permits or the source IP's share are
    /// used up. The returned guard gives both back when dropped, on every
    /// exit path of the handshake.
    fn admit(self: &Arc<Self>, addr: SocketAddr) -> Option<PendingHandshake> {
        let permit = Arc::clone(&self.pending).try_acquire_owned().ok()?;
        // `::ffff:a.b.c.d` and `a.b.c.d` are one source.
        let ip = addr.ip().to_canonical();
        {
            let mut map = self.per_ip.lock().unwrap_or_else(PoisonError::into_inner);
            let n = map.entry(ip).or_insert(0);
            if *n >= MAX_PENDING_PER_IP {
                self.give_back(permit);
                return None;
            }
            *n += 1;
        }
        Some(PendingHandshake {
            state: Arc::clone(self),
            ip,
            _permit: Some(permit),
        })
    }
}

/// A connection in its handshake phase: holds a session-wide permit and
/// one of its source IP's slots until dropped.
struct PendingHandshake {
    state: Arc<ListenerState>,
    ip: IpAddr,
    _permit: Option<OwnedSemaphorePermit>,
}

impl Drop for PendingHandshake {
    fn drop(&mut self) {
        let mut map = self
            .state
            .per_ip
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(n) = map.get_mut(&self.ip) {
            *n = n.saturating_sub(1);
            if *n == 0 {
                map.remove(&self.ip);
            }
        }
        drop(map);
        // A permit owed to a lowered limit is forgotten, so the total
        // stays at the new limit; otherwise it is released.
        if let Some(permit) = self._permit.take() {
            self.state.give_back(permit);
        }
    }
}

/// The session refuses connections from `addr` (IP filter or ban): the
/// caller drops the connection before [`ListenerState::admit`]. Reported
/// with no torrent, since nothing was read, at most once per IP per
/// [`BLOCKED_REPORT_INTERVAL`].
fn refused(shared: &Shared, state: &ListenerState, addr: SocketAddr) -> bool {
    let Some(reason) = shared.blocked(addr) else {
        return false;
    };
    if state.report_blocked(addr.ip(), Instant::now()) {
        shared.emit_blocked(None, addr, reason);
    } else {
        debug!(%addr, ?reason, "refused connection from a blocked peer");
    }
    true
}

/// Runs one TCP accept loop until the session goes away, its stack shuts
/// down or the task is aborted. `stop` fires when the stack this listener
/// belongs to is replaced or shut down: the loop returns and drops the
/// listener, releasing the port the next stack binds again. Each accepted
/// connection is stamped with `generation`, the stack it arrived on; its
/// routing task ends with the same `stop`.
pub(crate) fn spawn(
    listener: TcpListener,
    state: Arc<ListenerState>,
    session: Weak<SessionInner>,
    shared: Arc<Shared>,
    generation: u64,
    mut stop: watch::Receiver<bool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            let (stream, addr) = match tokio::select! {
                _ = stop.changed() => return,
                r = listener.accept() => r,
            } {
                Ok(c) => c,
                Err(e) => {
                    debug!(error = %e, "accept failed");
                    tokio::time::sleep(ACCEPT_BACKOFF).await;
                    continue;
                }
            };
            if session.strong_count() == 0 || shared.is_shutdown() {
                return;
            }
            if refused(&shared, &state, addr) {
                continue;
            }
            let Some(permit) = state.admit(addr) else {
                debug!(%addr, "too many pending handshakes; dropping connection");
                continue;
            };
            let session = session.clone();
            let shared = Arc::clone(&shared);
            // The routing task belongs to the stack too: it is dropped when
            // the stack is replaced, so a handshake never outlives it.
            let mut stop = stop.clone();
            tokio::spawn(async move {
                tokio::select! {
                    // The stop first: no last poll of the handshake after it.
                    biased;
                    _ = stop.changed() => {
                        debug!(%addr, "incoming connection dropped with its stack");
                    }
                    () = route(PeerTransport::Tcp(stream), addr, generation, &session, &shared) => {}
                }
                drop(permit);
            });
        }
    })
}

/// Runs one uTP accept loop on `socket` until the socket shuts down, the
/// session goes away or the task is aborted. Accepted streams take a
/// pending-handshake permit from the same `state` as TCP ones. `stop` fires
/// when the stack this socket belongs to is replaced or shut down; each
/// accepted stream is stamped with `generation` as the TCP loop stamps its
/// own.
pub(crate) fn spawn_utp(
    socket: UtpSocket,
    state: Arc<ListenerState>,
    session: Weak<SessionInner>,
    shared: Arc<Shared>,
    generation: u64,
    mut stop: watch::Receiver<bool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            // The only error is the socket shutting down.
            let accepted = tokio::select! {
                _ = stop.changed() => return,
                r = socket.accept() => r,
            };
            let Ok((stream, addr)) = accepted else {
                return;
            };
            if session.strong_count() == 0 || shared.is_shutdown() {
                return;
            }
            if refused(&shared, &state, addr) {
                continue;
            }
            let Some(permit) = state.admit(addr) else {
                debug!(%addr, "too many pending handshakes; dropping uTP connection");
                continue;
            };
            let session = session.clone();
            let shared = Arc::clone(&shared);
            let mut stop = stop.clone();
            tokio::spawn(async move {
                tokio::select! {
                    // The stop first: no last poll of the handshake after it.
                    biased;
                    _ = stop.changed() => {
                        debug!(%addr, "incoming connection dropped with its stack");
                    }
                    () = route(PeerTransport::Utp(stream), addr, generation, &session, &shared) => {}
                }
                drop(permit);
            });
        }
    })
}

/// Why an incoming connection never reached a torrent (logged at debug).
type Refusal = std::borrow::Cow<'static, str>;

/// Classifies, decrypts and routes one accepted connection. Everything up
/// to handing it to the torrent (MSE included) shares one
/// `handshake_timeout` deadline, so a stalled peer gives its pending slot
/// back in time. `generation` is the stack the connection was accepted on:
/// the torrent drops a connection that reaches it after the stack is gone.
async fn route(
    stream: PeerTransport,
    addr: SocketAddr,
    generation: u64,
    session: &Weak<SessionInner>,
    shared: &Shared,
) {
    let deadline = after(Instant::now(), shared.settings.handshake_timeout);
    let (mut stream, hs) = match timeout_at(deadline, accept(stream, session, shared)).await {
        Ok(Ok(c)) => c,
        Ok(Err(why)) => {
            debug!(%addr, %why, "incoming connection refused");
            return;
        }
        Err(_) => {
            debug!(%addr, "incoming handshake timed out");
            return;
        }
    };
    if hs.peer_id == shared.peer_id {
        // Our own handshake goes back, so the outgoing side sees its own id
        // and reports `SelfConnection` (never retried) instead of an I/O
        // error; this side is dropped without reaching the torrent.
        debug!(%addr, "dropping incoming connection from ourselves");
        let _ = timeout_at(deadline, write_handshake(&mut stream, &hs)).await;
        return;
    }
    let Some(session) = session.upgrade() else {
        return;
    };
    let handle = {
        let reg = session.registry();
        reg.by_wire
            .get(&hs.info_hash)
            .and_then(|ih| reg.torrents.get(ih))
            .map(|e| e.handle.clone())
    };
    match handle {
        Some(h) => {
            if !h.offer_incoming(stream, hs, addr, generation) {
                debug!(%addr, "torrent busy; dropping incoming connection");
            }
        }
        None => debug!(%addr, "incoming connection for an unknown torrent"),
    }
}

/// Tells plaintext from MSE by the first 20 bytes, applies the encryption
/// policy, runs the MSE responder if needed and reads the BitTorrent
/// handshake. Over MSE the handshake must name the torrent of the `SKEY`.
async fn accept(
    mut stream: PeerTransport,
    session: &Weak<SessionInner>,
    shared: &Shared,
) -> Result<(PeerStream, Handshake), Refusal> {
    let policy = shared.connection_settings().encryption;
    let mut first = [0u8; 20];
    // A short read is a closed peer, not a classification.
    stream
        .read_exact(&mut first)
        .await
        .map_err(|e| Refusal::Owned(format!("closed before its first bytes: {e}")))?;
    let (mut stream, skey) = if is_plaintext_handshake_prefix(&first) {
        if policy == EncryptionPolicy::Forced {
            return Err("plaintext handshake under the forced encryption policy".into());
        }
        (MseStream::plaintext(stream, first.to_vec()), None)
    } else {
        let allowed = match policy {
            EncryptionPolicy::Disabled => {
                return Err("MSE handshake under the disabled encryption policy".into());
            }
            EncryptionPolicy::Forced => CryptoMethods::RC4,
            EncryptionPolicy::Preferred => CryptoMethods::RC4 | CryptoMethods::PLAINTEXT,
        };
        // One map lookup per handshake, keyed by HASH('req2', SKEY).
        let lookup = |req2: &[u8; 20]| {
            session
                .upgrade()
                .and_then(|s| s.registry().by_req2.get(req2).copied())
        };
        let (stream, skey) = respond(stream, first.to_vec(), &lookup, allowed)
            .await
            .map_err(|e| Refusal::Owned(format!("MSE handshake failed: {e}")))?;
        (stream, Some(skey))
    };
    let hs = read_handshake(&mut stream)
        .await
        .map_err(|e| Refusal::Owned(format!("bad handshake: {e}")))?;
    if skey.is_some_and(|k| k != hs.info_hash) {
        return Err("handshake names another torrent than the MSE SKEY".into());
    }
    Ok((stream, hs))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sa(s: &str) -> SocketAddr {
        s.parse().expect("address")
    }

    /// Admits `n` handshakes, each from its own IP (the per-IP cap stays
    /// out of the way).
    fn admit_n(state: &Arc<ListenerState>, n: usize) -> Vec<PendingHandshake> {
        (0..n)
            .map(|i| {
                state
                    .admit(sa(&format!("10.1.{}.{}:1000", i / 250, i % 250 + 1)))
                    .expect("admitted")
            })
            .collect()
    }

    #[test]
    fn pending_limit_lowered_then_raised_back_owes_nothing() {
        let state = Arc::new(ListenerState::new(4));
        let held = admit_n(&state, 4);
        state.set_pending_limit(1);
        state.set_pending_limit(4);
        drop(held);
        assert_eq!(state.pending.available_permits(), 4);
    }

    #[test]
    fn pending_limit_lowered_forgets_permits_as_they_come_back() {
        let state = Arc::new(ListenerState::new(4));
        let held = admit_n(&state, 4);
        state.set_pending_limit(1);
        assert_eq!(state.pending.available_permits(), 0);
        drop(held);
        assert_eq!(state.pending.available_permits(), 1);
    }

    #[test]
    fn pending_limit_lowered_twice_ends_at_the_last_limit() {
        let state = Arc::new(ListenerState::new(8));
        let held = admit_n(&state, 8);
        state.set_pending_limit(4);
        state.set_pending_limit(2);
        drop(held);
        assert_eq!(state.pending.available_permits(), 2);
        // Lowered again with nothing in flight: forgotten at once.
        state.set_pending_limit(1);
        assert_eq!(state.pending.available_permits(), 1);
    }

    #[test]
    fn pending_limit_raised_while_a_debt_is_partly_paid() {
        let state = Arc::new(ListenerState::new(4));
        let mut held = admit_n(&state, 4);
        state.set_pending_limit(1);
        // Two come back and are forgotten: one permit still owed.
        held.truncate(2);
        assert_eq!(state.pending.available_permits(), 0);
        state.set_pending_limit(3);
        assert_eq!(state.pending.available_permits(), 1);
        drop(held);
        assert_eq!(state.pending.available_permits(), 3);
    }

    #[test]
    fn admit_caps_per_ip_and_gives_slots_back() {
        let state = Arc::new(ListenerState::new(100));
        let held: Vec<_> = (0..MAX_PENDING_PER_IP)
            .map(|i| {
                state
                    .admit(sa(&format!("10.0.0.1:{}", 1000 + i)))
                    .expect("admitted")
            })
            .collect();
        assert!(state.admit(sa("10.0.0.1:2000")).is_none());
        // The same source written as an IPv4-mapped address counts too.
        assert!(state.admit(sa("[::ffff:10.0.0.1]:2000")).is_none());
        // Another IP is unaffected.
        assert!(state.admit(sa("10.0.0.2:1000")).is_some());
        drop(held);
        assert!(state.admit(sa("10.0.0.1:2000")).is_some());
        // Nothing is left behind once everything is dropped.
        assert!(state.per_ip.lock().expect("lock").is_empty());
    }

    /// Repeated refusals of one IP, from any port and in either form, are
    /// reported once per interval; other IPs have their own; the table
    /// stays bounded.
    #[tokio::test(start_paused = true)]
    async fn refusals_of_one_ip_are_reported_once_per_interval() {
        let state = ListenerState::new(100);
        let now = Instant::now();
        assert!(state.report_blocked(sa("10.0.0.1:1000").ip(), now));
        for port in 1001..1100 {
            assert!(!state.report_blocked(sa(&format!("10.0.0.1:{port}")).ip(), now));
        }
        assert!(!state.report_blocked(sa("[::ffff:10.0.0.1]:1").ip(), now));
        assert!(state.report_blocked(sa("10.0.0.2:1").ip(), now));
        let later = now + BLOCKED_REPORT_INTERVAL - Duration::from_millis(1);
        assert!(!state.report_blocked(sa("10.0.0.1:1").ip(), later));
        let due = now + BLOCKED_REPORT_INTERVAL;
        assert!(state.report_blocked(sa("10.0.0.1:1").ip(), due));
        assert!(!state.report_blocked(sa("10.0.0.1:1").ip(), due));
        // Bounded: many IPs push the oldest out.
        for i in 0..2 * MAX_BLOCKED_REPORTS as u32 {
            let ip = std::net::Ipv4Addr::from(0x0b00_0000 + i);
            assert!(state.report_blocked(IpAddr::V4(ip), due));
        }
        let r = state.blocked_reports.lock().expect("lock");
        assert_eq!(r.last.len(), MAX_BLOCKED_REPORTS);
        assert_eq!(r.order.len(), MAX_BLOCKED_REPORTS);
    }

    #[test]
    fn session_wide_permits_still_apply() {
        let state = Arc::new(ListenerState::new(2));
        let _a = state.admit(sa("10.0.0.1:1")).expect("first");
        let _b = state.admit(sa("10.0.0.2:1")).expect("second");
        assert!(state.admit(sa("10.0.0.3:1")).is_none());
        // A refused connection leaves no per-IP entry.
        assert_eq!(state.per_ip.lock().expect("lock").len(), 2);
    }
}
