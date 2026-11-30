//! The swarm side of a torrent: which addresses to connect to, connecting
//! and accepting within the limits, sending to peers and closing them.

use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use fbt_core::{Bitfield, InfoHashes, PeerId};
use fbt_wire::{CryptoMethods, HolepunchMsg};
use tokio::sync::mpsc::error::TrySendError;
use tokio::time::Instant;
use tracing::debug;

use super::actor::{Actor, Phase};
use super::peer::Peer;
use super::pex::PexPeer;
use super::retries::AfterFailure;
use crate::bans::BlockReason;
use crate::event::{Event, PeerSource};
use crate::netstack::NetStack;
use crate::peer::DisconnectReason;
use crate::peer::conn::{PeerCtx, PeerStream, spawn_incoming, spawn_outgoing};
use crate::peer::ext::ExtConfig;
use crate::peer::messages::PeerCommand;
use crate::peer::transport::Transport;
use crate::picker::PeerKey;
use crate::session::{HolepunchCounters, dht_port_for, release, try_reserve};
use crate::settings::EncryptionPolicy;
use crate::status::TorrentState;
use fbt_wire::UT_PEX;

/// Which of two connections to the same peer id survives: when they differ
/// in direction, the one initiated by the side with the lower peer id
/// (bytewise); in the same direction, the older one. Both ends compute the
/// same answer, so a simultaneous dial leaves exactly one connection.
/// Returns whether the new connection is kept (and the old one closed).
pub(super) fn keep_new_connection(
    our_id: &PeerId,
    their_id: &PeerId,
    new_outgoing: bool,
    old_outgoing: bool,
) -> bool {
    if new_outgoing == old_outgoing || our_id == their_id {
        return false;
    }
    // Keep the connection we initiated exactly when our id is the lower.
    new_outgoing == (our_id.0 < their_id.0)
}

/// What became of a connection whose handshake finished.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ConnectOutcome {
    /// It stays; the first connection to this peer.
    New,
    /// It stays and an older connection to the same peer id was closed in
    /// its favour: the peer was already reported connected.
    Replaced,
    /// It was closed as a duplicate of an older connection.
    Dropped,
}

/// Whether `policy` refuses a connection that is (or is not) `encrypted`:
/// `Forced` refuses plain text, `Disabled` refuses encryption, `Preferred`
/// refuses nothing.
pub(super) fn refused_by(policy: EncryptionPolicy, encrypted: bool) -> bool {
    match policy {
        EncryptionPolicy::Forced => !encrypted,
        EncryptionPolicy::Disabled => encrypted,
        EncryptionPolicy::Preferred => false,
    }
}

/// What a bad-metadata ban applies to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum BanTarget {
    /// An address never dialled again.
    Addr(SocketAddr),
    /// An incoming peer with no known listen address: its IP is refused
    /// for the rest of the metadata fetch.
    Ip(IpAddr),
}

impl Actor {
    // ----- connections ----------------------------------------------------------

    /// The context of a new peer task. Without metadata the task runs in
    /// no-metadata mode (no layout, an empty `have`). `stack` is the caller's
    /// single read of the network stack: the generation, the proxy and the
    /// addresses of the announcer all describe the same one, and the peer
    /// task notices a later change through `net_changed`.
    pub(super) fn ctx(&self, stack: &NetStack, key: PeerKey, addr: &SocketAddr) -> PeerCtx {
        let l = self.loaded.as_ref();
        let have = l.map_or_else(
            || Bitfield::new(0),
            |l| {
                l.picker.as_ref().map_or_else(
                    || Bitfield::new(l.layout.num_pieces()),
                    |p| p.have().clone(),
                )
            },
        );
        PeerCtx {
            key,
            info_hash: self.ih.wire_hash(),
            // The key's v2 hash, else the one the metadata revealed.
            v2_hash: self
                .ih
                .v2
                .or_else(|| self.known_meta().and_then(|m| m.info_hashes.v2))
                .map(|v2| InfoHashes::from_v2(v2).wire_hash()),
            our_id: self.shared.peer_id,
            layout: l.map(|l| l.layout),
            have,
            ext: self.ext_config(stack, addr),
            settings: Arc::clone(&self.shared.settings),
            events: self.peer_tx.clone(),
            encrypted: false,
            transport: Transport::Tcp,
            bandwidth: Arc::clone(&self.shared.bandwidth),
            torrent_rate: self.rate.clone(),
            external_ip: Arc::clone(&self.shared.external_ip),
            net_generation: stack.generation,
            net_changed: self.shared.net_changed(),
            proxy: stack.net.proxy.clone(),
            bind: stack.net.bind.clone(),
            life: self.shared.peer_life.clone(),
            health: Arc::clone(&self.shared.proxy_health),
        }
    }

    /// What a connection to `addr` advertises. A torrent without metadata
    /// may be private; until it is known, PEX is advertised (the magnet
    /// exception) when `pex_enabled`. `stack` is the caller's single read of
    /// the network stack, so what is advertised matches the generation the
    /// connection is stamped with.
    pub(super) fn ext_config(&self, stack: &NetStack, addr: &SocketAddr) -> ExtConfig {
        // Known metadata, a v2-only torrent's waiting for layers included.
        let meta = self.known_meta();
        ExtConfig {
            listen_port: stack.listen_port_for(addr),
            metadata_size: meta.and_then(|m| u32::try_from(m.raw_info().len()).ok()),
            pex: self.shared.connection_settings().pex_enabled
                && !meta.is_some_and(|m| m.info.private),
            // No DHT bit or `Port` for a private torrent (a magnet's
            // privacy is unknown until its metadata: it advertises both).
            dht_port: dht_port_for(&stack.dht_addrs, addr).filter(|_| !self.is_private()),
            reqq: u32::try_from(self.shared.settings.max_incoming_requests).unwrap_or(u32::MAX),
            upload_only: self.upload_only_sent,
            holepunch: stack.net.enable_outgoing_utp
                && stack.net.enable_incoming_utp
                && !stack.utp.is_empty()
                && self.holepunch_enabled(),
        }
    }

    /// BEP 55 holepunch runs: enabled, uTP on in both directions with a
    /// socket to use, and the torrent not (known to be) private.
    pub(super) fn holepunch_active(&self) -> bool {
        let stack = self.shared.net();
        stack.net.enable_outgoing_utp
            && stack.net.enable_incoming_utp
            && !stack.utp.is_empty()
            && self.holepunch_enabled()
    }

    /// The settings side of [`holepunch_active`](Self::holepunch_active),
    /// which does not depend on the network stack.
    fn holepunch_enabled(&self) -> bool {
        self.shared.settings.enable_holepunch && !self.is_private()
    }

    pub(super) fn new_key(&mut self) -> PeerKey {
        self.next_key = self.next_key.wrapping_add(1);
        PeerKey(self.next_key)
    }

    pub(super) fn requeue_known(&mut self) {
        if !self.connectable() {
            return;
        }
        let known: Vec<(SocketAddr, PeerSource)> = self
            .known
            .iter()
            .filter_map(|a| self.known.get(a).map(|k| (*a, k.source)))
            .collect();
        for (addr, source) in known {
            self.queue_addr(addr, source);
        }
    }

    /// Where `addr` was learnt from, for redialling it: its known source.
    /// Every dialled address is known first except a relay's BEP 55
    /// introduction, so an address not known is a holepunch one.
    pub(super) fn known_source(&self, addr: &SocketAddr) -> PeerSource {
        self.known
            .get(addr)
            .map_or(PeerSource::Holepunch, |k| k.source)
    }

    /// Queues `addr`, learnt from `source`, for connecting unless it is ourselves, waiting for a
    /// retry, already connected, already queued, or blocked by the session
    /// (silently: where it came from reported that).
    pub(super) fn queue_addr(&mut self, addr: SocketAddr, source: PeerSource) {
        if self.retries.is_never(&addr)
            || self.retries.is_pending(&addr)
            || self.shared.blocked(addr).is_some()
        {
            return;
        }
        // Finished: a seed has nothing to trade (BEP 21).
        if self.upload_only_sent && self.seed_addrs.contains(&addr) {
            return;
        }
        if !self.addr_busy(&addr) && !self.candidates.iter().any(|(a, _)| *a == addr) {
            self.candidates.push_back((addr, source));
        }
    }

    /// A live connection (connecting or connected) to `addr` exists.
    fn addr_busy(&self, addr: &SocketAddr) -> bool {
        self.peers
            .values()
            .any(|p| p.addr == *addr && p.tx.is_some())
    }

    /// Remembers `addr` for connecting; when the table is full, the oldest
    /// address that is neither connected nor waiting for a retry is
    /// forgotten (and unqueued). `source` is where it was learnt from (an
    /// address known already keeps its first source). Returns whether it is
    /// known now.
    pub(super) fn remember(&mut self, addr: SocketAddr, source: PeerSource) -> bool {
        let peers = &self.peers;
        let retries = &self.retries;
        let (known, evicted) = self.known.remember(addr, source, |a| {
            retries.is_pending(a) || peers.values().any(|p| p.addr == *a && p.tx.is_some())
        });
        if let Some(old) = evicted {
            self.candidates.retain(|(a, _)| *a != old);
        }
        known
    }

    /// Queues the addresses whose retry time has come.
    pub(super) fn queue_retries(&mut self) {
        if !self.connectable() {
            return;
        }
        for addr in self.retries.due(Instant::now()) {
            let source = self.known_source(&addr);
            self.queue_addr(addr, source);
        }
    }

    /// Takes a peer slot, a global one and a half-open one for an outgoing
    /// connection; false (nothing taken) when a limit is reached.
    fn reserve_dial(&self) -> bool {
        let s = self.shared.connection_settings();
        if self.peers.len() >= s.max_peers_per_torrent {
            return false;
        }
        if !try_reserve(&self.shared.global_peers, s.max_peers_global) {
            return false;
        }
        if !try_reserve(&self.shared.half_open, self.shared.settings.max_half_open) {
            release(&self.shared.global_peers);
            return false;
        }
        true
    }

    /// Gives back what [`reserve_dial`](Self::reserve_dial) took.
    fn unreserve_dial(&self) {
        release(&self.shared.half_open);
        release(&self.shared.global_peers);
    }

    /// Dials `addr` over `transport` in slots already reserved, on `stack`
    /// (the caller's single read of the network stack). `None`, giving the
    /// slots the caller reserved back, when the stack does not allow
    /// `transport` outgoing (a closed stack allows nothing): no caller may
    /// dial a transport this stack turned off, and nothing must go through a
    /// stack the session no longer has.
    fn spawn_dial(
        &mut self,
        stack: &NetStack,
        addr: SocketAddr,
        transport: Transport,
        source: PeerSource,
    ) -> Option<PeerKey> {
        if !self.transport_usable_in(stack, &addr, transport) {
            self.unreserve_dial();
            return None;
        }
        let utp = match transport {
            Transport::Utp => stack.utp_for(&addr),
            Transport::Tcp => None,
        };
        let key = self.new_key();
        let ctx = self.ctx(stack, key, &addr);
        let net_generation = ctx.net_generation;
        let have = ctx.have.clone();
        let num_pieces = ctx.have.len();
        let tx = spawn_outgoing(addr, ctx, self.mse_provide(&addr), transport, utp);
        let mut peer = Peer::new(addr, tx, self.generation, num_pieces, transport, source);
        // Stacks start at generation 1: `on_disconnected` reads a uTP
        // peer's generation to tell a replaced stack's connection.
        debug_assert_ne!(net_generation, 0, "a dial stamped with no stack");
        peer.net_generation = net_generation;
        peer.outgoing = true;
        peer.connecting = true;
        peer.have_sent = Some(have);
        self.peers.insert(key, peer);
        Some(key)
    }

    /// Starts outgoing connections while every limit allows.
    pub(super) fn try_connect(&mut self) {
        while self.connectable() && !self.candidates.is_empty() {
            // One read of the stack per dial, and nothing at all on a closed
            // one: the candidate stays queued for the stack a change builds.
            let stack = self.shared.net();
            if stack.closed {
                break;
            }
            if !self.reserve_dial() {
                break;
            }
            let Some((addr, source)) = self.candidates.pop_front() else {
                self.unreserve_dial();
                break;
            };
            // The filter may have changed since it was queued. Through a
            // proxy too it is the peer's own address that counts.
            if self.refuse_blocked(addr) {
                self.retries.clear_transport_failed(&addr);
                self.unreserve_dial();
                continue;
            }
            // It may have connected (or connected to us) since it was
            // queued; an IP that sent bad metadata waits for the metadata.
            if self.addr_busy(&addr) || self.metadata_ip_banned(&addr) {
                // A fallback queued for it is not dialled now: forget it.
                self.retries.clear_transport_failed(&addr);
                self.unreserve_dial();
                continue;
            }
            // Its IP is at the per-IP limit: not dialled now, and not a
            // failure (it stays known for when the IP has room).
            if self.over_ip_limit(&[], &addr) {
                debug!(%addr, "IP at its connection limit; not dialling");
                self.retries.clear_transport_failed(&addr);
                self.unreserve_dial();
                continue;
            }
            // A pending fallback goes first, but only if this stack still
            // allows it: a change can turn a transport off (an HTTP proxy
            // carrying peers turns outgoing uTP off) while the fallback
            // waits, and a stale one must not dial around it. Otherwise the
            // transport the settings and what we know of the address prefer.
            let transport = match self.retries.fallback_transport(&addr) {
                Some(t) if self.transport_usable_in(&stack, &addr, t) => Some(t),
                Some(_) => {
                    // Not usable on this stack: forget it and take what the
                    // stack prefers, which refuses a direct dial of its own.
                    self.retries.clear_transport_failed(&addr);
                    self.first_transport_in(&stack, &addr)
                }
                None => self.first_transport_in(&stack, &addr),
            };
            let Some(transport) = transport else {
                debug!(%addr, "no enabled transport can reach this address");
                self.unreserve_dial();
                continue;
            };
            self.spawn_dial(&stack, addr, transport, source);
        }
    }

    /// A relay told us to connect to `addr` (BEP 55 `Connect`): dialled
    /// over uTP at once, ahead of the queue and any retry wait, unless it
    /// is connected or being dialled already, a seed we turned away while
    /// finished, or a limit is reached. Only this one attempt: see
    /// [`Peer::holepunch`]. Returns whether it dialled.
    pub(super) fn dial_holepunch(&mut self, addr: SocketAddr) -> bool {
        // One read of the stack, and nothing on a closed one.
        let stack = self.shared.net();
        if !self.connectable()
            || self.retries.is_never(&addr)
            || (self.upload_only_sent && self.seed_addrs.contains(&addr))
            || self.addr_busy(&addr)
            || self.metadata_ip_banned(&addr)
            || !self.transport_usable_in(&stack, &addr, Transport::Utp)
        {
            return false;
        }
        if self.refuse_blocked(addr) {
            return false;
        }
        if !self.reserve_dial() {
            debug!(%addr, "no connection slot for a holepunch dial");
            return false;
        }
        debug!(%addr, "holepunch: dialling over uTP");
        // `spawn_dial` gives the slots back itself when it refuses.
        let Some(key) = self.spawn_dial(&stack, addr, Transport::Utp, PeerSource::Holepunch) else {
            return false;
        };
        if let Some(p) = self.peers.get_mut(&key) {
            p.holepunch = true;
        }
        true
    }

    /// An outgoing connection to `addr` failed at connect over every
    /// transport we may use: if PEX listed it with the `HOLEPUNCH` flag and
    /// that source is still connected and speaks `ut_holepunch`, it is
    /// asked for a rendezvous (once per address).
    fn request_rendezvous(&mut self, addr: SocketAddr) {
        if !self.holepunch_active() {
            return;
        }
        let Some(k) = self.known.get(&addr) else {
            return;
        };
        if !k.holepunch || k.rendezvous_sent {
            return;
        }
        let Some(relay) = k.pex_source else {
            return;
        };
        if !self
            .peers
            .get(&relay)
            .is_some_and(|p| p.live() && p.supports_holepunch())
        {
            return;
        }
        if !self.hp_pending.insert(addr, relay, Instant::now()) {
            debug!(%addr, "too many rendezvous requests pending; not asking");
            return;
        }
        if let Some(k) = self.known.get_mut(&addr) {
            k.rendezvous_sent = true;
        }
        debug!(%addr, relay = relay.0, "connect failed; asking for a rendezvous");
        if self.send(
            relay,
            PeerCommand::SendHolepunch(HolepunchMsg::Rendezvous(addr)),
        ) {
            HolepunchCounters::bump(&self.shared.holepunch.rendezvous_sent);
        }
    }

    /// The transport to dial `addr` over first: uTP when outgoing uTP is
    /// on, a UDP socket of the address's family exists and the address is
    /// not TCP-only (or a PEX `UTP` flag came for it since); otherwise TCP
    /// when outgoing TCP is on. `None` when neither can reach it. `stack` is
    /// the caller's read of the network stack.
    pub(super) fn first_transport_in(
        &self,
        stack: &NetStack,
        addr: &SocketAddr,
    ) -> Option<Transport> {
        let tcp_only =
            self.retries.is_tcp_only(addr) && !self.known.get(addr).is_some_and(|k| k.utp);
        if self.transport_usable_in(stack, addr, Transport::Utp) && !tcp_only {
            Some(Transport::Utp)
        } else if self.transport_usable_in(stack, addr, Transport::Tcp) {
            Some(Transport::Tcp)
        } else {
            None
        }
    }

    /// `t` is enabled for outgoing connections and, for uTP, a socket of
    /// `addr`'s family exists. The stack's applied switches decide (the
    /// stored ones may differ, e.g. outgoing uTP off under an HTTP proxy).
    /// The closed stack of a change in flight can reach nothing.
    fn transport_usable_in(&self, stack: &NetStack, addr: &SocketAddr, t: Transport) -> bool {
        if stack.closed {
            return false;
        }
        match t {
            Transport::Tcp => self.shared.settings.enable_outgoing_tcp,
            Transport::Utp => stack.net.enable_outgoing_utp && stack.utp_for(addr).is_some(),
        }
    }

    /// [`transport_usable_in`](Self::transport_usable_in) reading the stack
    /// itself.
    fn transport_usable(&self, addr: &SocketAddr, t: Transport) -> bool {
        let stack = self.shared.net();
        self.transport_usable_in(&stack, addr, t)
    }

    /// `addr`'s IP sent bad metadata and the metadata is still pending.
    fn metadata_ip_banned(&self, addr: &SocketAddr) -> bool {
        matches!(self.phase, Phase::Metadata) && self.retries.is_metadata_banned(&addr.ip())
    }

    /// The MSE `crypto_provide` for dialling `addr`, `None` for a plain
    /// BitTorrent handshake.
    fn mse_provide(&self, addr: &SocketAddr) -> Option<CryptoMethods> {
        match self.shared.connection_settings().encryption {
            EncryptionPolicy::Forced => Some(CryptoMethods::RC4),
            EncryptionPolicy::Preferred if !self.retries.is_plaintext_only(addr) => {
                Some(CryptoMethods::RC4 | CryptoMethods::PLAINTEXT)
            }
            EncryptionPolicy::Preferred | EncryptionPolicy::Disabled => None,
        }
    }

    pub(super) fn on_incoming(
        &mut self,
        stream: PeerStream,
        hs: fbt_wire::Handshake,
        addr: SocketAddr,
        generation: u64,
    ) {
        // One read of the stack; a connection accepted on one the session
        // has since replaced (a change in flight) is dropped, not resumed on
        // the new stack.
        let stack = self.shared.net();
        if generation < stack.generation {
            debug!(%addr, "incoming connection accepted on a replaced stack; dropping");
            return;
        }
        let s = self.shared.connection_settings();
        // While announced: through the check after a magnet's metadata too,
        // which keeps the peers it has (they catch up when it ends).
        if !self.running() || self.peers.len() >= s.max_peers_per_torrent {
            debug!(%addr, "torrent inactive or full; dropping incoming connection");
            return;
        }
        if self.metadata_ip_banned(&addr) {
            debug!(%addr, "IP sent bad metadata; dropping incoming connection");
            return;
        }
        if self.refuse_blocked(addr) {
            return;
        }
        if self.over_ip_limit(&[], &addr) {
            self.emit_blocked(addr, BlockReason::PerIpLimit);
            return;
        }
        if !try_reserve(&self.shared.global_peers, s.max_peers_global) {
            debug!(%addr, "global peer limit reached; dropping incoming connection");
            return;
        }
        let key = self.new_key();
        let mut ctx = self.ctx(&stack, key, &addr);
        // The hash the peer named (v1 or truncated v2: the listener found
        // this torrent by it) is the one we answer with.
        ctx.info_hash = hs.info_hash;
        ctx.encrypted = stream.is_encrypted();
        ctx.transport = stream.get_ref().kind();
        let transport = ctx.transport;
        // The accept-time generation, not this read's: the connection
        // belongs to the stack it arrived on.
        ctx.net_generation = generation;
        let have = ctx.have.clone();
        let num_pieces = ctx.have.len();
        let tx = spawn_incoming(stream, hs, addr, ctx);
        let mut peer = Peer::new(
            addr,
            tx,
            self.generation,
            num_pieces,
            transport,
            PeerSource::Incoming,
        );
        // Stacks start at generation 1: `on_disconnected` reads a uTP
        // peer's generation to tell a replaced stack's connection.
        debug_assert_ne!(generation, 0, "a connection stamped with no stack");
        peer.net_generation = generation;
        peer.have_sent = Some(have);
        self.peers.insert(key, peer);
    }

    /// Sends a command without waiting. A full queue closes the peer as
    /// stalled. Returns whether the command was queued.
    pub(super) fn send(&mut self, key: PeerKey, cmd: PeerCommand) -> bool {
        let Some(tx) = self.peers.get(&key).and_then(|p| p.tx.as_ref()) else {
            return false;
        };
        match tx.try_send(cmd) {
            Ok(()) => true,
            Err(TrySendError::Full(_)) => {
                debug!(key = key.0, "peer command queue full; closing stalled peer");
                self.close_peer(key);
                false
            }
            Err(TrySendError::Closed(_)) => {
                self.on_peer_set_changed();
                if let Some(p) = self.peers.get_mut(&key) {
                    p.tx = None;
                }
                false
            }
        }
    }

    /// Sends an optional command only while the peer's queue has room to
    /// spare (a whole file of `DontHave`s must not fill it: a full queue
    /// closes the peer as stalled). Returns false when it was left out.
    pub(super) fn send_lossy(&mut self, key: PeerKey, cmd: PeerCommand) -> bool {
        let room = self
            .peers
            .get(&key)
            .and_then(|p| p.tx.as_ref())
            .is_some_and(|tx| tx.capacity() > 32);
        room && self.send(key, cmd)
    }

    /// Closes a peer: it stays until its `Disconnected` event, but its
    /// requests return to the picker now.
    pub(super) fn close_peer(&mut self, key: PeerKey) {
        self.on_peer_set_changed();
        let Some(p) = self.peers.get_mut(&key) else {
            return;
        };
        if let Some(tx) = p.tx.take() {
            // If the queue is full, dropping the sender ends the task too.
            let _ = tx.try_send(PeerCommand::Close);
        }
        p.demand = 0;
        p.requested.clear();
        if p.generation == self.generation
            && let Some(picker) = self.loaded.as_mut().and_then(|l| l.picker.as_mut())
        {
            picker.release_peer(key);
            self.drop_forfeited();
        }
    }

    /// Reports a refused peer of this torrent ([`Event::PeerBlocked`]).
    pub(super) fn emit_blocked(&self, addr: SocketAddr, reason: BlockReason) {
        debug!(%addr, ?reason, "peer blocked");
        self.emit(Event::PeerBlocked {
            torrent: Some(self.ih),
            addr,
            reason,
        });
    }

    /// Whether the session blocks `addr` (IP filter or ban); a blocked
    /// address is reported.
    pub(super) fn refuse_blocked(&self, addr: SocketAddr) -> bool {
        match self.shared.blocked(addr) {
            Some(reason) => {
                self.emit_blocked(addr, reason);
                true
            }
            None => false,
        }
    }

    /// Whether `addr`'s IP already has `max_peers_per_ip` connected peers
    /// in this torrent, not counting those in `ignore` (IPv4-mapped
    /// addresses count as IPv4; loopback is exempt under
    /// `per_ip_exempt_loopback`).
    fn over_ip_limit(&self, ignore: &[PeerKey], addr: &SocketAddr) -> bool {
        let s = &self.shared.settings;
        let ip = addr.ip().to_canonical();
        if s.per_ip_exempt_loopback && ip.is_loopback() {
            return false;
        }
        let same_ip = self
            .peers
            .iter()
            .filter(|(k, p)| {
                !ignore.contains(k)
                    && p.connected
                    && p.tx.is_some()
                    && p.addr.ip().to_canonical() == ip
            })
            .count();
        same_ip >= s.max_peers_per_ip
    }

    /// The session's IP filter changed: closes every live peer it (or a
    /// ban) now blocks, and unqueues blocked addresses.
    pub(super) fn on_filter_changed(&mut self) {
        self.close_blocked();
    }

    /// Closes every live peer the IP filter or a ban blocks, each reported
    /// ([`Event::PeerBlocked`]), and unqueues blocked addresses. Returns
    /// how many peers were closed.
    pub(super) fn close_blocked(&mut self) -> usize {
        let blocked: Vec<(PeerKey, SocketAddr, BlockReason)> = self
            .peers
            .iter()
            .filter(|(_, p)| p.tx.is_some())
            .filter_map(|(k, p)| self.shared.blocked(p.addr).map(|r| (*k, p.addr, r)))
            .collect();
        let closed = blocked.len();
        for (key, addr, reason) in blocked {
            if let Some(p) = self.peers.get_mut(&key) {
                p.close_reason = Some(DisconnectReason::Blocked(reason));
            }
            self.emit_blocked(addr, reason);
            self.close_peer(key);
        }
        let shared = &self.shared;
        self.candidates
            .retain(|(a, _)| shared.blocked(*a).is_none());
        closed
    }

    /// Closes every peer and cancels every web seed request.
    pub(super) fn close_all(&mut self) {
        self.cancel_web_seeds();
        let keys: Vec<PeerKey> = self.peers.keys().copied().collect();
        for key in keys {
            self.close_peer(key);
        }
        self.candidates.clear();
    }

    /// The session's network stack changed: closes the connections of
    /// generations below `generation` with
    /// [`DisconnectReason::NetworkChanged`]. With `close_tcp` (the proxy
    /// changed) that is every connection; otherwise only the ones still
    /// being established, whose dial or handshake the new stack must not
    /// finish, plus every uTP connection: every rebuild replaces the UDP
    /// socket it runs over, so it cannot outlive the change (see
    /// [`on_disconnected`](Self::on_disconnected) for the one whose socket
    /// went first). Web seed requests of older generations are cancelled
    /// too (a newer one re-fetches what they held). The actors of the closed
    /// peers report their end; their addresses stay dialable on the new
    /// stack.
    pub(super) fn on_network_changed(&mut self, generation: u64, close_tcp: bool) {
        let keys: Vec<PeerKey> = self
            .peers
            .iter()
            .filter(|(_, p)| p.tx.is_some())
            .filter(|(_, p)| p.net_generation < generation)
            .filter(|(_, p)| close_tcp || !p.connected || p.transport == Transport::Utp)
            .map(|(k, _)| *k)
            .collect();
        for key in keys {
            if let Some(p) = self.peers.get_mut(&key) {
                p.close_reason = Some(DisconnectReason::NetworkChanged);
            }
            self.close_peer(key);
        }
        if close_tcp {
            self.cancel_web_seeds();
            self.candidates.clear();
        }
    }

    /// The session's connection settings changed: closes the peers the
    /// policy in effect now refuses (a plaintext peer under `Forced`, an
    /// encrypted one under `Disabled`; `Preferred` closes nobody), then the
    /// peers beyond the per-torrent and global limits, reported with
    /// [`DisconnectReason::SettingsChanged`]. The actor acts on the value
    /// in effect when the command is handled, not on a copy from when the
    /// change was sent: a concurrent change may have applied since. `keep`
    /// is the number of peers the session allows this torrent to keep
    /// under the global limit. PEX needs no close: the runtime value is
    /// read on the next tick, so sending stops at once and resumes at the
    /// next PEX interval.
    pub(super) fn on_connection_settings_changed(&mut self, keep: usize) {
        let current = self.shared.connection_settings();
        // The encryption policy in effect: every connected peer whose
        // connection it refuses is closed. A connection still in its
        // handshake is judged when the handshake ends (`on_connected`):
        // whether it is encrypted is not known before.
        let keys: Vec<PeerKey> = self
            .peers
            .iter()
            .filter(|(_, p)| p.connected && p.tx.is_some())
            .filter(|(_, p)| refused_by(current.encryption, p.encrypted))
            .map(|(k, _)| *k)
            .collect();
        for key in keys {
            if let Some(p) = self.peers.get_mut(&key) {
                p.close_reason = Some(DisconnectReason::SettingsChanged);
            }
            self.close_peer(key);
        }
        if self.pex_active() {
            // PEX runs: every peer that advertised `ut_pex` gets its PEX
            // state back, and the next tick sends the message.
            for p in self.peers.values_mut() {
                if p.pex.is_none() && p.ext.as_deref().is_some_and(|e| e.id_of(UT_PEX).is_some()) {
                    p.pex = Some(PexPeer::default());
                }
            }
        }
        let target = current.max_peers_per_torrent.min(keep);
        // Every live entry counts, connecting peers included: a dial in
        // flight is a peer the limit must hold, and closing it cancels the
        // dial. A peer already closing (no sender) is on its way out and
        // neither counts nor is picked.
        let total = self.live_peers();
        let excess = total.saturating_sub(target);
        if excess > 0 {
            for key in self.excess_peers(excess) {
                if let Some(p) = self.peers.get_mut(&key) {
                    p.close_reason = Some(DisconnectReason::SettingsChanged);
                }
                self.close_peer(key);
            }
        }
    }

    /// The peers that hold a slot and are not closing: connected ones and
    /// connections still in their handshake (a dial in flight, an accepted
    /// connection not caught up yet). What the session splits the global
    /// limit by.
    pub(super) fn live_peers(&self) -> usize {
        self.peers.values().filter(|p| p.tx.is_some()).count()
    }

    /// The keys of the `n` peers to close, best first: a connecting peer
    /// before any connected peer, then (while the torrent is still
    /// downloading) a peer that is not a seed before a seed (the seed goes
    /// last, so the only seed of a downloading torrent is never closed while
    /// a non-seed could be closed); among equals, the one connected most
    /// recently.
    fn excess_peers(&self, n: usize) -> Vec<PeerKey> {
        let downloading = matches!(
            self.state(),
            TorrentState::Downloading
                | TorrentState::CheckingFiles { .. }
                | TorrentState::DownloadingMetadata
                | TorrentState::QueuedForChecking
        );
        let mut peers: Vec<(PeerKey, bool, bool, Option<Instant>)> = self
            .peers
            .iter()
            .filter(|(_, p)| p.tx.is_some())
            .map(|(k, p)| (*k, p.connected, p.is_seed(), p.connected_at))
            .collect();
        peers.sort_by(|a, b| {
            // A connecting peer is closed first, whatever it is.
            a.1.cmp(&b.1)
                .then_with(|| {
                    let a_seed = downloading && a.2;
                    let b_seed = downloading && b.2;
                    a_seed.cmp(&b_seed)
                })
                .then_with(|| {
                    // Among equals, the one connected most recently first; a
                    // peer that never connected is the most recent of all.
                    match (a.3, b.3) {
                        (None, None) => std::cmp::Ordering::Equal,
                        (None, Some(_)) => std::cmp::Ordering::Less,
                        (Some(_), None) => std::cmp::Ordering::Greater,
                        (Some(a_at), Some(b_at)) => b_at.cmp(&a_at),
                    }
                })
        });
        peers.into_iter().take(n).map(|(k, ..)| k).collect()
    }

    /// A new stack is installed: queues every known address again, so a peer
    /// that was closed for the change (or dropped from the candidates) is
    /// dialled through it, and re-announces at once.
    pub(super) fn on_network_ready(&mut self, generation: u64) {
        debug!(generation, "new network stack; re-announcing");
        self.requeue_known();
        self.signal(|s| {
            s.reannounces = s.reannounces.wrapping_add(1);
            true
        });
        self.restart_dht_announcer();
    }

    /// Bookkeeping for a finished handshake: slots, retries and the
    /// duplicate peer-id guard. Says whether the connection stays (the
    /// caller then catches it up on our pieces) and whether it took over
    /// from an older connection to the same peer.
    pub(super) fn on_connected(
        &mut self,
        key: PeerKey,
        peer_id: PeerId,
        addr: SocketAddr,
        encrypted: bool,
        transport: Transport,
    ) -> ConnectOutcome {
        // Closed while it was still in its handshake (as an excess peer of
        // a lowered limit, a pause, ...): the peer task only sees the close
        // once the handshake ends. It never was connected: no
        // `PeerConnected`, no success for the retries, and its end is
        // reported like an attempt that never connected with the reason it
        // was closed for.
        if self.peers.get(&key).is_some_and(|p| p.tx.is_none()) {
            debug!(%addr, "handshake ended after the connection was closed; dropping");
            return ConnectOutcome::Dropped;
        }
        let duplicate = self
            .peers
            .iter()
            .find(|(k, o)| {
                **k != key && o.connected && o.tx.is_some() && o.peer_id == Some(peer_id)
            })
            .map(|(k, o)| (*k, o.outgoing));
        self.on_peer_set_changed();
        // The per-IP limit, not counting an older connection with the same
        // peer id: the tie-break keeps one of the two, so a duplicate from
        // the same IP nets to zero, while one claiming the peer id of a
        // peer at another IP counts like any other. Refused, it never was
        // connected: its end is reported as a failed attempt.
        let ignore: Vec<PeerKey> = std::iter::once(key)
            .chain(duplicate.map(|(k, _)| k))
            .collect();
        if self.over_ip_limit(&ignore, &addr) {
            let Some(p) = self.peers.get_mut(&key) else {
                return ConnectOutcome::Dropped;
            };
            p.close_reason = Some(DisconnectReason::Blocked(BlockReason::PerIpLimit));
            self.emit_blocked(addr, BlockReason::PerIpLimit);
            self.close_peer(key);
            return ConnectOutcome::Dropped;
        }
        // The policy in effect when the handshake ends, not the one it
        // started under: a connection begun before a change of
        // `encryption` that the new policy refuses is closed. Refused, it
        // never was connected: its end is reported as a failed attempt.
        if refused_by(self.shared.connection_settings().encryption, encrypted) {
            let Some(p) = self.peers.get_mut(&key) else {
                return ConnectOutcome::Dropped;
            };
            debug!(%addr, encrypted, "encryption policy changed during the handshake; closing");
            p.close_reason = Some(DisconnectReason::SettingsChanged);
            self.close_peer(key);
            return ConnectOutcome::Dropped;
        }
        let Some(p) = self.peers.get_mut(&key) else {
            return ConnectOutcome::Dropped;
        };
        if p.connecting {
            p.connecting = false;
            release(&self.shared.half_open);
        }
        p.connected = true;
        p.connected_at = Some(Instant::now());
        p.peer_id = Some(peer_id);
        p.encrypted = encrypted;
        p.transport = transport;
        if p.outgoing && self.retries.connected(&p.addr, transport) {
            // TCP-only now; an older PEX `UTP` flag no longer counts.
            if let Some(k) = self.known.get_mut(&p.addr) {
                k.utp = false;
            }
        }
        let Some((old, old_outgoing)) = duplicate else {
            return ConnectOutcome::New;
        };
        // Already connected to this peer: both dialled each other (a
        // simultaneous dial, or both ends of a holepunch), or it
        // reconnected. Both ends agree on which connection stays.
        let keep_new =
            keep_new_connection(&self.shared.peer_id, &peer_id, p.outgoing, old_outgoing);
        debug!(%addr, keep_new, "duplicate peer id; closing one connection");
        let (loser, outcome) = if keep_new {
            (old, ConnectOutcome::Replaced)
        } else {
            (key, ConnectOutcome::Dropped)
        };
        if let Some(l) = self.peers.get_mut(&loser) {
            l.close_reason = Some(DisconnectReason::Duplicate);
        }
        if keep_new {
            // The peer stays connected through the new connection, which
            // reports its end from now on.
            let reported = self.peers.get_mut(&old).and_then(|o| o.reported.take());
            if let Some(n) = self.peers.get_mut(&key) {
                n.reported = reported;
            }
        }
        self.close_peer(loser);
        outcome
    }

    /// Bookkeeping for a closed connection: slots, retries and the known
    /// addresses. `connect_failed` names the transport an outgoing connect
    /// failed over. Returns the peer and the reason to report, or `None`
    /// for an unknown key.
    pub(super) fn on_disconnected(
        &mut self,
        key: PeerKey,
        reason: DisconnectReason,
        connect_failed: Option<Transport>,
    ) -> Option<(Peer, DisconnectReason)> {
        let mut p = self.peers.remove(&key)?;
        self.on_peer_set_changed();
        // A uTP connection of a stack that has been replaced since (the
        // session installs the next stack's generation before it shuts the
        // old one's UDP socket down) ended because of the change: its socket
        // went away, usually before `on_network_changed` reached it, and the
        // actor reports an I/O error. It is reported as the change, like the
        // connections the change closes itself.
        // Every uTP peer is stamped where it is created (`spawn_dial`, the
        // accept path), with a stack generation, which starts at 1.
        debug_assert!(
            p.transport != Transport::Utp || p.net_generation != 0 || cfg!(test),
            "a uTP peer with no network generation"
        );
        let replaced = p.transport == Transport::Utp
            && p.net_generation < self.shared.net().generation
            && reason != DisconnectReason::Shutdown;
        let reason = match p.close_reason.take() {
            Some(ours) if reason == DisconnectReason::Shutdown => ours,
            _ if replaced => DisconnectReason::NetworkChanged,
            _ => reason,
        };
        if p.connecting {
            release(&self.shared.half_open);
        }
        release(&self.shared.global_peers);
        if reason == DisconnectReason::NetworkChanged || reason == DisconnectReason::SettingsChanged
        {
            // Not a failure: the address stays dialable. The connection was
            // closed by the session, not by the peer, so no attempt is
            // counted and the address is never forgotten here.
            if p.outgoing && !p.connected {
                self.retries.clear_transport_failed(&p.addr);
            }
        } else if matches!(reason, DisconnectReason::Blocked(_)) {
            // We refused it: no fallback, retry or rendezvous. An address
            // the filter or a ban blocks is not queued again while it is;
            // one refused for the per-IP limit may be, once there is room.
            if p.outgoing && !p.connected {
                self.retries.clear_transport_failed(&p.addr);
            }
        } else if p.holepunch && p.outgoing && !p.connected {
            // A relay's introduction that did not work out. The address
            // came from a remote: no fallback, no rendezvous, and retries
            // only for an address we knew before (never from a `Connect`
            // alone).
            if reason != DisconnectReason::Shutdown
                && self.known.get(&p.addr).is_some()
                && self.retries.failed(p.addr, Instant::now()) == AfterFailure::GiveUp
            {
                self.known.remove(&p.addr);
                self.candidates.retain(|(a, _)| *a != p.addr);
            }
        } else if reason == DisconnectReason::SelfConnection {
            self.retries.never(p.addr);
            self.known.remove(&p.addr);
            self.candidates.retain(|(a, _)| *a != p.addr);
        } else if p.outgoing
            && !p.connected
            && matches!(reason, DisconnectReason::Encryption(_))
            && self.shared.connection_settings().encryption == EncryptionPolicy::Preferred
            && self.retries.encryption_failed(p.addr)
        {
            // The first failed MSE handshake to this address: dial it again
            // at once, in plaintext, without counting an attempt.
            debug!(addr = %p.addr, "MSE handshake failed; retrying in plaintext");
            self.queue_addr(p.addr, p.source);
        } else if let Some(t) = connect_failed.filter(|_| p.outgoing && !p.connected)
            && self.transport_usable(&p.addr, t.other())
            && self.retries.transport_failed(p.addr, t)
        {
            // The first connect failure on this transport: dial the other
            // one at once, without counting an attempt.
            debug!(addr = %p.addr, failed = ?t, "connect failed; retrying over the other transport");
            self.queue_addr(p.addr, p.source);
        } else if p.outgoing && !p.connected && reason == DisconnectReason::Shutdown {
            // We closed the attempt: a fallback it was does not carry over.
            self.retries.clear_transport_failed(&p.addr);
        } else if p.outgoing && !p.connected {
            // Failed at connect with no other transport left to try: a
            // relay may still introduce us (before a give-up forgets it).
            if connect_failed.is_some() {
                self.request_rendezvous(p.addr);
            }
            // The connection or handshake failed (we did not close it).
            if self.retries.failed(p.addr, Instant::now()) == AfterFailure::GiveUp {
                // Forgotten: `requeue_known` must not dial it again.
                self.known.remove(&p.addr);
                self.candidates.retain(|(a, _)| *a != p.addr);
            }
        } else if p.outgoing
            && p.connected
            && matches!(
                reason,
                DisconnectReason::IdleTimeout | DisconnectReason::Io(_) | DisconnectReason::Closed
            )
            && (p.from_rate.total() > 0 || p.to_rate.total() > 0)
            // A seed or upload-only peer that leaves while we are finished
            // has nothing to trade: `note_seed_gone` keeps it for the
            // moment we stop being finished, which redials it at once (a
            // pending backoff would hold that redial back for minutes).
            && !(self.upload_only_sent && (p.upload_only || p.is_seed()))
        {
            // A peer that traded data and then went away (it closed, its
            // transport timed out, or it went idle) is dialled again after a
            // twelfth of `peer_retry_delay`, and later each time it drops
            // again (`Retries::dropped`).
            // Otherwise only a tracker or PEX naming it again would, and a
            // lone seed lost mid-download stalls it for an announce
            // interval. One that never traded data is left alone, so a peer
            // that accepts and hangs up cannot keep us dialling it.
            debug!(addr = %p.addr, "productive peer dropped; redialling soon");
            let now = Instant::now();
            let connected_for = p
                .connected_at
                .map_or(Duration::ZERO, |at| now.saturating_duration_since(at));
            self.retries.dropped(p.addr, now, connected_for);
        }
        match &reason {
            DisconnectReason::Protocol(msg) => {
                debug!(addr = %p.addr, %msg, "peer broke the protocol");
            }
            r => debug!(addr = %p.addr, reason = ?r, "peer disconnected"),
        }
        Some((p, reason))
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use tokio::sync::mpsc;

    #[test]
    fn tie_break_keeps_lower_id_initiator() {
        let lo = PeerId([1; 20]);
        let hi = PeerId([2; 20]);
        // we are lo: keep our outgoing, drop their incoming duplicate
        assert!(keep_new_connection(&lo, &hi, true, false));
        assert!(!keep_new_connection(&lo, &hi, false, true));
        // we are hi: keep their (incoming) connection
        assert!(keep_new_connection(&hi, &lo, false, true));
        assert!(!keep_new_connection(&hi, &lo, true, false));
        // same direction: older wins
        assert!(!keep_new_connection(&lo, &hi, true, true));
    }

    pub(in crate::torrent) fn addr(i: u32) -> SocketAddr {
        SocketAddr::from((std::net::Ipv4Addr::from(0x0a00_0000 + i), 6881))
    }

    /// The session state of a test actor, with a cache budget of
    /// `cache_size`.
    fn shared(cache_size: u64) -> Arc<crate::session::Shared> {
        use crate::netstack::NetStack;
        use crate::session::Shared;
        use crate::settings::Settings;

        let settings = Settings {
            dht_enabled: false,
            dht_bootstrap_nodes: Vec::new(),
            ..Settings::default()
        };
        let stack = Arc::new(NetStack::offline(&settings, 6881, Some(6881), None));
        Shared::test(settings, stack, cache_size)
    }

    /// An actor for `meta` on `storage`, as spawned (checking).
    fn new_actor(
        meta: fbt_metainfo::Metainfo,
        storage: Option<Arc<dyn crate::storage::Storage>>,
        cache_size: u64,
    ) -> Actor {
        use std::path::PathBuf;
        use std::sync::{OnceLock, Weak};

        use tokio::sync::watch;

        use crate::session::AddTorrent;
        use crate::status::TorrentStatus;

        let mut add = AddTorrent::new(meta, PathBuf::from("unused"));
        add.storage = storage.clone();
        let ih = add.source.info_hashes();
        let (status_tx, _) = watch::channel(TorrentStatus::initial(ih, "a".into(), true));
        let (_cmd_tx, cmd_rx) = mpsc::channel(1);
        Actor::new(
            add,
            storage,
            Arc::new(OnceLock::new()),
            shared(cache_size),
            Weak::new(),
            cmd_rx,
            status_tx,
        )
    }

    /// An actor for a one-piece torrent, with nothing connected.
    pub(in crate::torrent) fn actor() -> Actor {
        use fbt_metainfo::Metainfo;

        let mut bytes =
            b"d4:infod6:lengthi16384e4:name1:a12:piece lengthi16384e6:pieces20:".to_vec();
        bytes.extend_from_slice(&[0u8; 20]);
        bytes.extend_from_slice(b"ee");
        let meta = Metainfo::from_bytes(&bytes).expect("metainfo");
        new_actor(meta, None, 0)
    }

    /// A ready actor (not paused) for a torrent of files of `files` bytes
    /// in pieces of `piece_len`, over zeroed memory storage, with no piece
    /// yet, a picker, and a cache budget of `cache_size`. Nothing is
    /// connected; peers are added as `pex.rs`'s `actor_with_peers` does.
    pub(in crate::torrent) fn actor_with(files: &[u64], piece_len: u32, cache_size: u64) -> Actor {
        use fbt_metainfo::Metainfo;

        let total: u64 = files.iter().sum();
        let pieces = total.div_ceil(u64::from(piece_len)) as usize;
        let mut b = b"d4:infod5:filesl".to_vec();
        for (i, len) in files.iter().enumerate() {
            let name = format!("f{i}");
            b.extend_from_slice(
                format!("d6:lengthi{len}e4:pathl{}:{name}ee", name.len()).as_bytes(),
            );
        }
        b.extend_from_slice(
            format!(
                "e4:name1:t12:piece lengthi{piece_len}e6:pieces{}:",
                pieces * 20
            )
            .as_bytes(),
        );
        b.extend(std::iter::repeat_n(0u8, pieces * 20));
        b.extend_from_slice(b"ee");
        let meta = Metainfo::from_bytes(&b).expect("metainfo");
        actor_over(meta, cache_size)
    }

    /// An actor over an arbitrary metainfo — a hybrid or a v2-only torrent,
    /// say — on in-memory storage of the right length, ready with an empty
    /// picker. [`actor_with`] is this over a hand-built v1 torrent.
    pub(in crate::torrent) fn actor_over(meta: fbt_metainfo::Metainfo, cache_size: u64) -> Actor {
        use fbt_core::Bitfield;

        use crate::picker::PiecePicker;
        use crate::storage::MemStorage;
        use crate::torrent::actor::Phase;

        let total: u64 = meta.info.files.iter().map(|f| f.len).sum();
        let storage: Arc<dyn crate::storage::Storage> = Arc::new(MemStorage::new(total));
        let mut a = new_actor(meta, Some(storage), cache_size);
        let l = a.loaded.as_mut().expect("loaded");
        let mut picker = PiecePicker::new(l.layout, &Bitfield::new(l.layout.num_pieces()));
        picker.set_piece_priorities(&l.piece_prio);
        l.picker = Some(picker);
        a.phase = Phase::Ready;
        a.paused = false;
        a
    }

    /// A dial whose stack snapshot is the closed stack of a change in
    /// flight must not connect: the closed stack knows no proxy, so a
    /// connection made on it goes direct. The queued address is kept for
    /// the new stack.
    #[tokio::test]
    async fn no_dial_on_the_closed_stack() {
        let mut a = actor_with(&[16_384], 16_384, 0);
        a.shared
            .set_net(Arc::new(crate::netstack::NetStack::closed(2)));
        // A dial handed the closed stack's snapshot.
        let stack = a.shared.net();
        assert!(
            a.spawn_dial(
                &stack,
                addr(1),
                Transport::Tcp,
                crate::event::PeerSource::Tracker
            )
            .is_none(),
            "a dial was started on the closed stack"
        );
        assert!(a.peers.is_empty(), "a dial was started on the closed stack");
        // A queued address stays queued for the new stack.
        a.on_found_peers(crate::event::PeerSource::Tracker, vec![addr(2)]);
        assert!(a.peers.is_empty(), "a dial was started on the closed stack");
        assert_eq!(
            a.candidates.len(),
            1,
            "the address was dropped instead of kept for the new stack"
        );
    }

    /// A uTP fallback queued while outgoing uTP was on must not be dialled
    /// over uTP on a stack that forbids it: `utp_sockets` builds a uTP socket
    /// on every shared UDP socket whatever the switches say, so a direct
    /// stack with outgoing uTP off still has one to hand out. Nothing may be
    /// dialled over a transport the stack does not allow, whatever queued the
    /// fallback. (A proxy that does not relay UDP binds no UDP socket at all,
    /// so the leak it used to pin cannot happen through one any more; the
    /// switch is the shape left that still has a socket to hand out.)
    #[tokio::test]
    async fn no_utp_fallback_on_a_stack_that_forbids_outgoing_utp() {
        use crate::settings::NetworkSettings;

        let mut a = actor_with(&[16_384], 16_384, 0);
        // A direct stack, outgoing uTP off, over loopback listeners and no
        // DHT, LSD, UPnP or NAT-PMP: it binds the shared UDP sockets and so
        // builds a uTP socket, while `enable_outgoing_utp` is off.
        let settings = crate::settings::Settings {
            listen_addrs: vec![SocketAddr::from((std::net::Ipv4Addr::LOCALHOST, 0))],
            dht_enabled: false,
            dht_bootstrap_nodes: Vec::new(),
            enable_lsd: false,
            enable_upnp: false,
            enable_natpmp: false,
            ..crate::settings::Settings::default()
        };
        let net = NetworkSettings {
            enable_outgoing_utp: false,
            ..settings.network()
        };
        let stack = NetStack::build(&settings, &net, &settings.listen_addrs, None, 2, None)
            .await
            .expect("the stack");
        // The leak's shape: outgoing uTP off, but a uTP socket to hand out.
        let target = SocketAddr::from((std::net::Ipv4Addr::LOCALHOST, 9));
        assert!(
            !stack.net.enable_outgoing_utp,
            "the fixture must forbid outgoing uTP"
        );
        assert!(
            stack.utp_for(&target).is_some(),
            "the fixture needs a uTP socket: that is what the leak hands out"
        );
        a.shared.set_net(Arc::new(stack));

        // What a direct stack did before the change: a TCP connect failed,
        // so the address waits for a uTP fallback.
        assert!(
            a.retries.transport_failed(target, Transport::Tcp),
            "the uTP fallback was not queued"
        );
        a.on_found_peers(PeerSource::Tracker, vec![target]);
        a.try_connect();
        assert!(
            a.peers.values().all(|p| p.transport != Transport::Utp),
            "a uTP dial was started on a stack that forbids outgoing uTP"
        );
    }

    /// A TCP connection that got through after a failed uTP connect clears
    /// the address's PEX `UTP` flag every time, also when it was TCP-only
    /// already, so the flag never leaves it uTP-first for good.
    #[tokio::test]
    async fn tcp_success_after_utp_failure_clears_the_pex_utp_flag() {
        let mut a = actor();
        let peer_addr = addr(1);
        assert!(a.remember(peer_addr, crate::event::PeerSource::Tracker));
        for round in 0..2 {
            // A PEX `UTP` flag came in (again).
            a.known.get_mut(&peer_addr).expect("known").utp = true;
            assert!(a.retries.transport_failed(peer_addr, Transport::Utp));
            let key = a.new_key();
            let (tx, _rx) = mpsc::channel(4);
            let mut p = Peer::new(
                peer_addr,
                tx,
                a.generation,
                1,
                Transport::Tcp,
                crate::event::PeerSource::Tracker,
            );
            p.outgoing = true;
            a.peers.insert(key, p);
            assert_eq!(
                a.on_connected(
                    key,
                    PeerId([round + 1; 20]),
                    peer_addr,
                    false,
                    Transport::Tcp
                ),
                ConnectOutcome::New
            );
            assert!(a.retries.is_tcp_only(&peer_addr), "round {round}");
            assert!(
                !a.known.get(&peer_addr).expect("known").utp,
                "round {round}"
            );
            a.peers.remove(&key);
        }
    }

    /// A failed holepunch dial to an address we never knew (it came only
    /// in a relay's `Connect`) leaves nothing behind: no fallback, no retry,
    /// nothing queued. One to a known address is an ordinary failure, still
    /// without a fallback.
    #[tokio::test]
    async fn failed_holepunch_dial_never_feeds_retries() {
        let mut a = actor();
        let stranger = addr(1);
        let known = addr(2);
        assert!(a.remember(known, crate::event::PeerSource::Tracker));
        for target in [stranger, known] {
            let key = a.new_key();
            let (tx, _rx) = mpsc::channel(4);
            let mut p = Peer::new(
                target,
                tx,
                a.generation,
                1,
                Transport::Utp,
                crate::event::PeerSource::Tracker,
            );
            // Dialled on the stack installed now, as `spawn_dial` stamps it.
            p.net_generation = a.shared.net().generation;
            p.outgoing = true;
            p.holepunch = true;
            a.peers.insert(key, p);
            a.on_disconnected(
                key,
                DisconnectReason::Io("connect timed out".into()),
                Some(Transport::Utp),
            );
        }
        assert!(!a.retries.is_pending(&stranger));
        assert_eq!(a.retries.fallback_transport(&stranger), None);
        assert!(a.known.get(&stranger).is_none());
        assert!(a.candidates.is_empty(), "nothing queued");
        assert!(a.retries.is_pending(&known), "a known address retries");
        assert_eq!(a.retries.fallback_transport(&known), None, "no fallback");
    }

    /// A productive seed that closes us while we are upload-only gets no
    /// drop backoff (it is kept for the redial when we stop being
    /// finished); while we are not, it does.
    #[tokio::test]
    async fn seed_closing_an_upload_only_torrent_gets_no_drop_backoff() {
        for upload_only in [true, false] {
            let mut a = actor();
            a.upload_only_sent = upload_only;
            let seed_addr = addr(1);
            assert!(a.remember(seed_addr, crate::event::PeerSource::Tracker));
            let key = a.new_key();
            let (tx, _rx) = mpsc::channel(4);
            let mut p = Peer::new(
                seed_addr,
                tx,
                a.generation,
                1,
                Transport::Tcp,
                crate::event::PeerSource::Tracker,
            );
            p.outgoing = true;
            p.connected = true;
            p.seed = true;
            p.from_rate.record(16_384);
            a.peers.insert(key, p);
            a.on_disconnected(key, DisconnectReason::Closed, None);
            assert_eq!(
                a.retries.is_pending(&seed_addr),
                !upload_only,
                "upload-only sent: {upload_only}"
            );
        }
    }

    /// `PeerDisconnected` stays paired with `PeerConnected`: an attempt
    /// that never got through (a holepunch dial losing the race) says
    /// nothing while another connection to that address is the reported
    /// one; that one reports its own end, and a failed attempt to an
    /// address nobody reported still reports its failure.
    #[tokio::test]
    async fn failed_attempt_to_a_reported_address_stays_silent() {
        use crate::event::Event;
        use crate::peer::messages::PeerEvent;
        use crate::torrent::actor::EMITTED;

        let disconnects = || -> Vec<(SocketAddr, DisconnectReason)> {
            EMITTED
                .take()
                .into_iter()
                .filter_map(|(e, _)| match e {
                    Event::PeerDisconnected { addr, reason, .. } => Some((addr, reason)),
                    _ => None,
                })
                .collect()
        };
        let gone = |key: PeerKey, reason: DisconnectReason, failed: Option<Transport>| {
            PeerEvent::Disconnected {
                key,
                reason,
                outstanding: Vec::new(),
                connect_failed: failed,
            }
        };
        let timeout = DisconnectReason::Io("uTP connect timed out".into());
        let mut a = actor();
        let c = addr(1);
        let (tx, _rx1) = mpsc::channel(4);
        let live = a.new_key();
        let mut p = Peer::new(
            c,
            tx,
            a.generation,
            1,
            Transport::Utp,
            crate::event::PeerSource::Tracker,
        );
        p.net_generation = a.shared.net().generation;
        p.connected = true;
        p.reported = Some(c);
        a.peers.insert(live, p);
        let (tx, _rx2) = mpsc::channel(4);
        let attempt = a.new_key();
        let mut p = Peer::new(
            c,
            tx,
            a.generation,
            1,
            Transport::Utp,
            crate::event::PeerSource::Tracker,
        );
        p.net_generation = a.shared.net().generation;
        p.outgoing = true;
        p.holepunch = true;
        a.peers.insert(attempt, p);
        EMITTED.take();

        a.on_peer_event(gone(attempt, timeout.clone(), Some(Transport::Utp)));
        assert_eq!(disconnects(), vec![], "the losing attempt is silent");
        a.on_peer_event(gone(live, DisconnectReason::Closed, None));
        assert_eq!(disconnects(), vec![(c, DisconnectReason::Closed)]);

        // Nobody reported for the address: the failure is reported.
        let (tx, _rx3) = mpsc::channel(4);
        let lone = a.new_key();
        let mut p = Peer::new(
            c,
            tx,
            a.generation,
            1,
            Transport::Utp,
            crate::event::PeerSource::Tracker,
        );
        p.net_generation = a.shared.net().generation;
        p.outgoing = true;
        a.peers.insert(lone, p);
        a.on_peer_event(gone(lone, timeout.clone(), Some(Transport::Utp)));
        assert_eq!(disconnects(), vec![(c, timeout)]);
    }
}
