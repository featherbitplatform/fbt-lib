//! Session settings.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::time::Duration;

use fbt_net::lsd::{LSD_V4, LSD_V6};
use fbt_net::natpmp::NATPMP_PORT;
use fbt_net::proxy::{ProxyConfig, ProxyKind};
use fbt_net::upnp::SSDP_V4;
use fbt_tracker::TrackerConfig;

use crate::bandwidth::{MixedMode, PeerClassLimits, RateLimit};
use crate::choker::{ChokingAlgorithm, SeedChokingAlgorithm};
use crate::queue::QueueSettings;
use crate::stream::ReadAhead;

/// Largest accepted [`Settings::event_queue`]; the queue is allocated up
/// front.
pub const MAX_EVENT_QUEUE: usize = 1 << 20;
/// Largest accepted [`Settings::max_incoming_requests`]; each peer's command
/// queue is sized from it.
pub const MAX_INCOMING_REQUESTS: usize = 1 << 16;
/// Largest accepted [`Settings::max_metadata_size`].
pub const MAX_METADATA_SIZE: usize = 64 * 1024 * 1024;
/// Largest accepted [`Settings::disk_threads`].
pub const MAX_DISK_THREADS: usize = 64;
/// Largest accepted [`Settings::max_active_checks`].
const MAX_ACTIVE_CHECKS: usize = 64;
/// Smallest accepted [`Settings::max_metadata_size`]: one metadata piece.
const MIN_METADATA_SIZE: usize = 16_384;
/// The public DHT routers [`Settings::default`] bootstraps from. Nothing
/// else in the library names a public node: `fbt_dht::DhtConfig` bootstraps
/// from nothing by default.
pub const DEFAULT_DHT_BOOTSTRAP: [&str; 3] = [
    "router.bittorrent.com:6881",
    "dht.transmissionbt.com:6881",
    "router.utorrent.com:6881",
];

/// Whether peer connections use MSE/PE (message stream encryption).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[non_exhaustive]
pub enum EncryptionPolicy {
    /// Encrypted (RC4) connections only, in both directions.
    Forced,
    /// Outgoing connections try MSE (offering RC4 or plaintext) and fall
    /// back to a plain BitTorrent handshake once per address when the MSE
    /// handshake fails; incoming connections may be either.
    #[default]
    Preferred,
    /// Plain BitTorrent handshakes only; incoming MSE connections are
    /// refused.
    Disabled,
}

/// How a torrent's files are given their length on disk when the torrent is
/// added.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[non_exhaustive]
pub enum AllocationMode {
    /// Files are created when first written, extended with a hole where the
    /// filesystem supports one (the default). On Windows the files are
    /// allocated anyway, since the filesystem is not asked to mark them
    /// sparse.
    #[default]
    Sparse,
    /// Every wanted file is given its full length on disk on the
    /// torrent's first check: blocks are reserved up front (Linux and
    /// Android `fallocate`, Windows file extension, everywhere else a
    /// zero fill in 1 MiB blocks over the range that did not exist yet),
    /// so a full disk fails here with the OS message rather than
    /// mid-download. Skipped files are not allocated, and a file that
    /// becomes wanted later is not allocated (only the files wanted when
    /// the torrent is added).
    ///
    /// A filesystem without `fallocate` support (some network and FUSE
    /// mounts) puts the torrent in its error state on Linux and Android.
    /// A cancelled first check gives up the fill instead of erroring.
    /// A torrent resumed from trusted resume data runs no check, so no
    /// allocation happens: an allocation interrupted by a shutdown is
    /// not resumed in the next session.
    Full,
}

/// The connection limits, the encryption policy and the PEX switch of a
/// session: [`Settings::max_peers_global`],
/// [`Settings::max_peers_per_torrent`], [`Settings::encryption`] and
/// [`Settings::pex_enabled`], changed at runtime with
/// [`Session::set_connection_settings`](crate::Session::set_connection_settings).
///
/// A session built with [`Settings::connection`] runs with these values; a
/// later change replaces them on the running session. The two limits are
/// refused when zero, the same as the rest of [`Settings`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(default))]
#[non_exhaustive]
pub struct ConnectionSettings {
    /// Connected peers across all torrents.
    pub max_peers_global: usize,
    /// Connected peers per torrent.
    pub max_peers_per_torrent: usize,
    /// MSE/PE policy for outgoing and incoming connections.
    pub encryption: EncryptionPolicy,
    /// Exchange peers with connected peers (BEP 11 `ut_pex`). Private
    /// torrents never do, whatever this says.
    pub pex_enabled: bool,
}

impl ConnectionSettings {
    /// A pair of limits, an encryption policy and a PEX switch.
    pub fn new(
        max_peers_global: usize,
        max_peers_per_torrent: usize,
        encryption: EncryptionPolicy,
        pex_enabled: bool,
    ) -> Self {
        ConnectionSettings {
            max_peers_global,
            max_peers_per_torrent,
            encryption,
            pex_enabled,
        }
    }

    /// Checks the limits are not zero; the error names the field.
    pub(crate) fn validate(&self) -> Result<(), String> {
        if self.max_peers_global == 0 {
            return Err("max_peers_global must be greater than zero".to_owned());
        }
        if self.max_peers_per_torrent == 0 {
            return Err("max_peers_per_torrent must be greater than zero".to_owned());
        }
        Ok(())
    }
}

impl Default for ConnectionSettings {
    /// The values [`Settings::default`] has for the four fields.
    fn default() -> Self {
        Settings::default().connection()
    }
}

/// The disk settings of a session: the write-back cache size, the file
/// allocation mode and the recheck on completion:
/// [`Settings::cache_size`], [`Settings::allocation`] and
/// [`Settings::recheck_on_completion`], changed at runtime with
/// [`Session::set_disk_settings`](crate::Session::set_disk_settings).
///
/// A session built with [`Settings::disk`] runs with these values; a later
/// change replaces them on the running session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(default))]
#[non_exhaustive]
pub struct DiskSettings {
    /// The session-wide bound on the write-back cache, in bytes (0:
    /// write-through). Changed at runtime; a smaller size flushes the dirty
    /// pieces before the setter returns.
    pub cache_size: u64,
    /// How a torrent's files are given their length on disk when the
    /// torrent is added (see [`AllocationMode`]).
    pub allocation: AllocationMode,
    /// Check the data of a torrent before it becomes a seed: a torrent
    /// paused at the last flush finishes without the check, and a storage
    /// that keeps returning bad data makes the torrent download and check
    /// again without end.
    pub recheck_on_completion: bool,
}

impl DiskSettings {
    /// A cache size, an allocation mode and the recheck switch.
    pub fn new(cache_size: u64, allocation: AllocationMode, recheck_on_completion: bool) -> Self {
        DiskSettings {
            cache_size,
            allocation,
            recheck_on_completion,
        }
    }
}

impl Default for DiskSettings {
    /// The values [`Settings::default`] has for the three fields.
    fn default() -> Self {
        Settings::default().disk()
    }
}

/// The seeding limits of a session: the share ratio and the total seeding
/// time an auto-managed seed is allowed ([`Settings::seed_ratio_limit`],
/// [`Settings::seed_time_limit`], changed at runtime with
/// [`Session::set_seed_limits`](crate::Session::set_seed_limits)).
///
/// An auto-managed seed that reaches the ratio pauses, leaves the queue's
/// control (so resuming it seeds on) and emits
/// [`Event::SeedLimitReached`](crate::Event::SeedLimitReached); the same for
/// the seeding time.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(default))]
#[non_exhaustive]
pub struct SeedLimits {
    /// The share ratio: `total_uploaded / max(total_downloaded,
    /// total_wanted)`, so a torrent added complete counts its whole size as
    /// downloaded. `None` is no limit. Finite and not negative.
    pub ratio: Option<f64>,
    /// The total seeding time ([`TorrentStatus::seeding_time`](crate::TorrentStatus::seeding_time)).
    /// `None` is no limit.
    pub time: Option<Duration>,
}

impl SeedLimits {
    /// A pair of limits: `ratio` and `time`.
    pub fn new(ratio: Option<f64>, time: Option<Duration>) -> Self {
        SeedLimits { ratio, time }
    }

    /// Checks the ratio is finite and not negative; the error names the
    /// field.
    pub(crate) fn validate(&self) -> Result<(), String> {
        if self.ratio.is_some_and(|r| !r.is_finite() || r < 0.0) {
            return Err("seed_ratio_limit must be finite and not negative".to_owned());
        }
        Ok(())
    }
}

/// Tunables for a session and its torrents.
///
/// Build with [`Settings::default`] and assign the fields to change.
/// [`Session::new`](crate::Session::new) refuses values that cannot work
/// (zero intervals and timeouts that drive timers, queues of zero or beyond
/// [`MAX_EVENT_QUEUE`] / [`MAX_INCOMING_REQUESTS`], a metadata cap outside
/// 16 KiB..=[`MAX_METADATA_SIZE`], a DHT bootstrap entry that is not
/// `host:port`, an empty (without `bind`) or duplicated `listen_addrs`, a
/// `listen_addrs` entry outside `bind`, every transport switched off,
/// `disk_threads` or `max_active_checks` outside 1..=64, a zero
/// `max_peers_per_ip`, a zero `read_ahead.time` or `read_ahead.bitrate`, a
/// zero `queue.interval`, a negative or non-finite `seed_ratio_limit`) with
/// [`SessionError::InvalidSettings`](crate::SessionError::InvalidSettings).
#[derive(Debug, Clone)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(default))]
#[non_exhaustive]
pub struct Settings {
    /// Addresses the session listens on (non-empty, no duplicates). Each
    /// gets a TCP peer listener and, on the same port, a UDP socket shared
    /// by the DHT and UDP tracker announces. The first address of each
    /// family carries that family's DHT and UDP tracker traffic, so put the
    /// routable address first. An IPv6 address binds
    /// IPv6-only, so `0.0.0.0:p` and `[::]:p` can share a port. An address
    /// that cannot be bound is skipped and reported by
    /// [`Session::listen_errors`](crate::Session::listen_errors). Changed at
    /// runtime through [`NetworkSettings::listen_addrs`] with
    /// [`Session::set_network_settings`](crate::Session::set_network_settings),
    /// which refuses a new list unless every address of it binds.
    pub listen_addrs: Vec<SocketAddr>,
    /// Local addresses the session's outgoing connections and datagrams
    /// leave from (default `None`: the OS picks, as before). Meant to keep a
    /// session's traffic on the addresses of one interface, a VPN's say.
    ///
    /// This binds source addresses, not an interface: which interface a
    /// packet with that source leaves by is the system's routing decision (on
    /// a host with the weak host model, routes alone decide it). Route the
    /// addresses to the interface they belong to.
    ///
    /// With `Some(addrs)`:
    ///
    /// - Every outgoing TCP connection (peers, HTTP and HTTPS trackers, web
    ///   seeds, and the connection to a proxy) is made from a socket bound to
    ///   the first address of `addrs` of the destination's family. A
    ///   destination whose family has no address in `addrs` is not dialled at
    ///   all, and an address that cannot be bound (an interface that is gone)
    ///   fails the connection: there is never a retry from an unbound socket.
    /// - Every `listen_addrs` entry must use an address of `addrs`; a
    ///   wildcard (`0.0.0.0`, `[::]`) is refused, and so are, in `addrs` and
    ///   in `listen_addrs`, an unspecified address, an IPv4-mapped IPv6
    ///   address (`::ffff:a.b.c.d`, the IPv4 address under another name, and
    ///   the IPv4 wildcard for `::ffff:0.0.0.0`) and a link-local IPv6 address
    ///   (`fe80::/10`, which needs a scope id an `IpAddr` cannot carry), and
    ///   multicast and broadcast addresses. uTP, the DHT and UDP trackers
    ///   send from the listen sockets, so they leave from those addresses
    ///   too; a UDP tracker of a family without a listen socket is sent from
    ///   a socket bound to that family's address in `addrs` (none without
    ///   one), and a SOCKS5 relay's UDP socket is bound to its family's
    ///   address (the network change fails without one). `listen_addrs` may be empty: the
    ///   session then dials out but does not listen.
    /// - LSD, UPnP and NAT-PMP are off ([`NetworkSettings::effective`]):
    ///   they talk to the local network from the default interface.
    /// - `Some(vec![])` dials nothing and listens on nothing.
    /// - A destination given as an IPv4-mapped IPv6 address
    ///   (`[::ffff:a.b.c.d]`) counts as IPv6: it is dialled from the IPv6
    ///   address of `addrs`, and not at all without one.
    ///
    /// Not covered: host names are looked up with the system resolver, which
    /// is not bound to these addresses (resolve through a proxy with
    /// [`ProxyConfig::proxy_hostnames`] to keep names off the host's own
    /// resolver).
    ///
    /// Changed at runtime through [`NetworkSettings::bind`] with
    /// [`Session::set_network_settings`](crate::Session::set_network_settings),
    /// which closes every existing connection with
    /// [`DisconnectReason::NetworkChanged`](crate::DisconnectReason::NetworkChanged)
    /// when the value changes. A change to a value with `bind: Some` that
    /// fails while building the new network stack is stored anyway (the
    /// exception to "a failed change changes nothing"): the session stays
    /// without network and retries the bound value, and never goes back to
    /// an unbound one on its own.
    ///
    /// The guarantee, exactly: once a call that sets or changes `bind` has
    /// returned, the session opens no connection and hands no more data to
    /// a socket bound elsewhere. Data already handed to the operating system
    /// before the call (a socket's send buffer) may still be transmitted
    /// while that socket closes, from its old address, and its closing
    /// packets follow (idle pooled HTTP connections among them). Before it
    /// returns, any change of `bind` closes the connections of the old
    /// addresses and awaits their tasks (2 s at most, after which those
    /// still open are dropped); a change from unbound to bound also shuts
    /// the old stack down, which removes its UPnP and NAT-PMP port mappings
    /// and sends its LSD goodbye from the default interface, bounded at 2 s;
    /// a session that was already bound never runs these.
    pub bind: Option<Vec<IpAddr>>,
    /// Connected peers per torrent. Changed at runtime with
    /// [`Session::set_connection_settings`](crate::Session::set_connection_settings).
    pub max_peers_per_torrent: usize,
    /// Connected peers across all torrents. Changed at runtime with
    /// [`Session::set_connection_settings`](crate::Session::set_connection_settings).
    pub max_peers_global: usize,
    /// Connections a torrent accepts from one IP address (non-zero; an
    /// IPv4-mapped address counts as its IPv4 address). Further ones are
    /// closed with [`BlockReason::PerIpLimit`](crate::BlockReason::PerIpLimit).
    /// 1 by default, as libtorrent's `allow_multiple_connections_per_ip`
    /// off.
    pub max_peers_per_ip: usize,
    /// Loopback peers are exempt from `max_peers_per_ip`, so clients on the
    /// same host (and test suites) can connect to each other.
    #[doc(hidden)]
    #[cfg_attr(feature = "serde", serde(skip))]
    pub per_ip_exempt_loopback: bool,
    /// Bans name one endpoint (address and port) instead of the whole IP,
    /// so loopback tests can ban one of several peers on `127.0.0.1`. An
    /// incoming peer's endpoint is its source port, so a banned incoming
    /// peer gets back in by reconnecting from another port: endpoint bans
    /// hold only against peers we dial.
    #[doc(hidden)]
    #[cfg_attr(feature = "serde", serde(skip))]
    pub ban_endpoints: bool,
    /// Outgoing connections still connecting or handshaking.
    pub max_half_open: usize,
    /// Upload slots per torrent (regular plus optimistic). With
    /// [`ChokingAlgorithm::RateBased`] it bounds only the slots given
    /// between rechokes; the rechoke opens regular slots by rate.
    pub unchoke_slots: usize,
    /// How regular upload slots are opened while downloading.
    pub choking_algorithm: ChokingAlgorithm,
    /// How regular upload slots are given while seeding.
    pub seed_choking_algorithm: SeedChokingAlgorithm,
    /// Optimistic upload slots per torrent, part of
    /// [`unchoke_slots`](Self::unchoke_slots) (as with libtorrent, which
    /// reserves them out of its upload slots); 0 means
    /// `max(1, unchoke_slots / 5)`, but always leaving one regular slot (so
    /// a single upload slot has no optimistic one).
    pub optimistic_unchoke_slots: usize,
    /// How often the optimistic slots move to other peers (30 s). At least
    /// [`rechoke_interval`](Self::rechoke_interval): they rotate every
    /// `optimistic_unchoke_interval / rechoke_interval` rechokes.
    pub optimistic_unchoke_interval: Duration,
    /// With [`SeedChokingAlgorithm::RoundRobin`], a peer keeps its seeding
    /// slot until it has received this many pieces' worth of bytes (20) or
    /// three rechokes have passed.
    pub seeding_piece_quota: u32,
    /// A peer that sends none of the blocks we requested for this long
    /// (60 s) is snubbed: one request in flight at a time, and only
    /// optimistic upload slots, until a block arrives. Non-zero. The timer
    /// pauses while a download limit holds its reads.
    pub snub_timeout: Duration,
    /// Each peer gets enough requests in flight to keep it busy this long
    /// at its current rate (3 s): `rate * request_queue_time / 16 KiB`,
    /// at least 2 and at most
    /// [`max_outstanding_requests`](Self::max_outstanding_requests), and
    /// no more than the `reqq` the peer advertised.
    pub request_queue_time: Duration,
    /// Most block requests in flight to one peer (500, libtorrent's
    /// `max_out_request_queue`). The cache budget still bounds how many
    /// pieces are in progress.
    pub max_outstanding_requests: usize,
    /// Requests from one peer queued before further ones are dropped
    /// (1 to [`MAX_INCOMING_REQUESTS`]). Under an upload limit, the blocks
    /// answering them wait in the connection as copies outside
    /// [`cache_size`](Self::cache_size): up to this many 16 KiB blocks per
    /// connection (about 4 MiB with the default 250). Copies, because a
    /// queued block sharing its cached piece would keep the whole piece
    /// alive, which costs more.
    pub max_incoming_requests: usize,
    /// TCP connect timeout.
    pub connect_timeout: Duration,
    /// Time allowed for the handshake exchange, the MSE handshake included.
    pub handshake_timeout: Duration,
    /// MSE/PE policy for outgoing and incoming connections. Changed at
    /// runtime with
    /// [`Session::set_connection_settings`](crate::Session::set_connection_settings).
    pub encryption: EncryptionPolicy,
    /// A peer that sends nothing for this long is disconnected (non-zero).
    pub peer_idle_timeout: Duration,
    /// A keepalive goes out after this much send silence (non-zero).
    pub keepalive_interval: Duration,
    /// A request unanswered for this long is cancelled and re-picked
    /// (non-zero).
    pub request_timeout: Duration,
    /// Wait before a failed outgoing connection is tried again; the first
    /// retry after a success (or ever) waits a twelfth of it. Internal
    /// tunable (tests shorten it); not part of the stable API.
    #[doc(hidden)]
    pub peer_retry_delay: Duration,
    /// Time between choker runs (non-zero).
    pub rechoke_interval: Duration,
    /// Time between status updates (non-zero).
    pub status_interval: Duration,
    /// Time between status updates of a torrent that has nothing to do:
    /// seeding or paused, with no peers, open readers, deadline pieces,
    /// web seeds in use, jobs running or piece layers to merge or re-read
    /// (5 s). A v2-only torrent whose layer fetch is still out counts as
    /// idle once its peers are gone: the fetch has no source until one
    /// arrives, and that event ends the idleness at once. While a torrent
    /// is idle its status snapshot (rates, active and seeding time) and its
    /// seed-limit checks refresh only at this period. Any command, peer
    /// event or job result switches back to
    /// [`status_interval`](Self::status_interval) at once. Non-zero.
    pub idle_status_interval: Duration,
    /// Capacity of the event queues (1 to [`MAX_EVENT_QUEUE`]).
    pub event_queue: usize,
    /// Peers asked from each tracker announce.
    pub num_want: u32,
    /// Tracker client settings.
    pub tracker: TrackerConfig,
    /// First wait after every tracker failed; doubles with each further
    /// failed round, up to 30 minutes. Internal tunable (tests shorten it);
    /// not part of the stable API. Non-zero.
    #[doc(hidden)]
    pub tracker_retry_base: Duration,
    /// While a magnet's metadata is pending and its peer slots are full, a
    /// peer connected this long without offering `ut_metadata` is closed
    /// to make room. Internal tunable (tests shorten it); not part of the
    /// stable API.
    #[doc(hidden)]
    pub metadata_peer_grace: Duration,
    /// A web seed whose URL resolves to loopback counts as a public origin, so its
    /// redirects are guarded as a public seed's are (see
    /// [`TrackerClient::fetch_range`](fbt_tracker::TrackerClient::fetch_range)).
    /// Internal tunable: tests cannot reach a public address, so this marks their
    /// loopback seed public to exercise the guard. Not part of the stable API.
    #[doc(hidden)]
    #[cfg_attr(feature = "serde", serde(skip))]
    pub web_seed_treat_loopback_as_public: bool,
    /// Largest info dictionary a magnet torrent fetches from peers (BEP 9),
    /// in bytes; peers advertising more are disconnected. 16 KiB to
    /// [`MAX_METADATA_SIZE`].
    pub max_metadata_size: usize,
    /// Run a session-wide Mainline DHT node (BEP 5) on the listen
    /// addresses' shared UDP sockets, on the first one of each address
    /// family (on a free port of that IP when no UDP socket could be bound).
    /// Private torrents never use it.
    pub dht_enabled: bool,
    /// Nodes the DHT bootstraps from, as `host:port`; by default the public
    /// routers in [`DEFAULT_DHT_BOOTSTRAP`].
    pub dht_bootstrap_nodes: Vec<String>,
    /// BEP 43 read-only node: query others, answer nobody.
    pub dht_read_only: bool,
    /// A DHT state saved earlier with
    /// [`Session::dht_state`](crate::Session::dht_state), for a fast
    /// rejoin. One that does not parse is ignored with a warning. The
    /// library never reads or writes files: storing it is the caller's job.
    pub dht_state: Option<Vec<u8>>,
    /// Time between DHT announces of a running torrent (non-zero). A
    /// magnet still fetching its metadata announces every 60 s instead.
    pub dht_announce_interval: Duration,
    /// How long a DHT query waits for its answer. Internal tunable (tests
    /// shorten it); not part of the stable API.
    #[doc(hidden)]
    pub dht_query_timeout: Duration,
    /// Inbound DHT queries per second and source IP. Internal tunable
    /// (tests raise it); not part of the stable API.
    #[doc(hidden)]
    pub dht_query_rate_per_ip: u32,
    /// Exchange peers with connected peers (BEP 11 `ut_pex`). Private
    /// torrents never do, whatever this says. Changed at runtime with
    /// [`Session::set_connection_settings`](crate::Session::set_connection_settings).
    pub pex_enabled: bool,
    /// Time between PEX messages to one peer (non-zero); a peer's own
    /// messages are accepted at most once per three quarters of it.
    /// Internal tunable (tests shorten it); not part of the stable API.
    #[doc(hidden)]
    pub pex_interval: Duration,
    /// Dial peers over TCP: after a failed uTP connect, or first when uTP
    /// cannot be used for the peer. At least one of the four transport
    /// switches must be on.
    pub enable_outgoing_tcp: bool,
    /// Accept peer connections on the TCP listeners. Off, no TCP listener
    /// runs: each listen address's TCP socket only picks the port (the UDP
    /// socket binds the same number, which announces and extension
    /// handshakes advertise) and is closed, so TCP dials to it are refused
    /// at once and a dialler falls back to uTP without waiting. The TCP
    /// port is then not held: another program may take it. (A socket left
    /// bound but not listening would hold it, but macOS drops SYNs to one,
    /// so diallers would wait out their connect timeout instead.)
    pub enable_incoming_tcp: bool,
    /// Dial peers over uTP (BEP 29) first, from the shared UDP socket of
    /// the peer's address family; a failed uTP connect is retried once at
    /// once over TCP (when `enable_outgoing_tcp`), and a peer reached that
    /// way is dialled over TCP first from then on.
    pub enable_outgoing_utp: bool,
    /// Accept uTP connections on the shared UDP sockets. Off, their SYNs
    /// are never answered, so a dialler's uTP connect times out (and falls
    /// back to TCP).
    pub enable_incoming_utp: bool,
    /// How long an outgoing uTP connect waits for the remote's answer
    /// before it fails (and falls back to TCP). 3 s, libtorrent's
    /// `utp_connect_timeout`: a peer that does not speak uTP costs that much
    /// before its TCP dial. Internal tunable (tests shorten it); not part of
    /// the stable API. Non-zero.
    #[doc(hidden)]
    pub utp_connect_timeout: Duration,
    /// BEP 55 holepunch over uTP: we advertise `ut_holepunch`, relay
    /// rendezvous requests between peers we are connected to, and when a
    /// connection to an address learned through PEX fails, ask the peer we
    /// learned it from to introduce us. Takes effect only with both
    /// `enable_outgoing_utp` and `enable_incoming_utp`, and never for
    /// private torrents.
    pub enable_holepunch: bool,
    /// BEP 14 local service discovery: announce each public torrent on the
    /// LAN's multicast groups (at most every 5 minutes) and connect to the
    /// peers that announce the same torrent. Private torrents never use it.
    /// Caveat (BEP 27): a magnet whose metadata has not arrived yet is
    /// announced, because whether it is private is unknown until then. On a
    /// multi-homed host only one interface is used (IPv4 the OS default,
    /// IPv6 interface 0).
    pub enable_lsd: bool,
    /// The multicast groups LSD announces to. Internal tunable (tests point
    /// it at unicast loopback); not part of the stable API.
    #[doc(hidden)]
    pub lsd_groups: Vec<SocketAddr>,
    /// Time between LSD announces of one torrent (a torrent is never
    /// announced more often). Internal tunable; not part of the stable API.
    #[doc(hidden)]
    pub lsd_announce_interval: Duration,
    /// Binds LSD to this plain UDP socket instead of joining the real
    /// multicast groups, for tests. Internal tunable; not part of the
    /// stable API.
    #[doc(hidden)]
    pub lsd_bind: Option<SocketAddr>,
    /// Map the listen port (TCP and UDP) on the router with UPnP IGD, and
    /// renew the mapping while the session runs. Shutdown removes it.
    pub enable_upnp: bool,
    /// Map the listen port with PCP, falling back to NAT-PMP, likewise.
    pub enable_natpmp: bool,
    /// The PCP/NAT-PMP gateway; `None` finds the default IPv4 gateway (from
    /// `/proc/net/route` on Linux, the `route` command elsewhere). Listen
    /// addresses on loopback are mapped only when this is a loopback
    /// address.
    pub nat_gateway: Option<Ipv4Addr>,
    /// Where UPnP's SSDP searches go. Internal tunable (tests point it at a
    /// loopback fake); not part of the stable API.
    #[doc(hidden)]
    pub upnp_ssdp_addr: SocketAddr,
    /// The gateway's PCP/NAT-PMP port. Internal tunable; not part of the
    /// stable API.
    #[doc(hidden)]
    pub natpmp_port: u16,
    /// First retry delay after a failed port mapping, doubling up to 30
    /// minutes. Internal tunable; not part of the stable API. Non-zero.
    #[doc(hidden)]
    pub nat_retry_base: Duration,
    /// Emulates an endpoint-dependent NAT in front of the session, for
    /// tests: incoming TCP is refused, and a uTP SYN is accepted only from
    /// an address the session sent a uTP datagram to in the last 30 s.
    /// Internal tunable; not part of the stable API.
    #[doc(hidden)]
    pub nat_emulation: bool,
    /// Storage jobs (piece reads, writes and flushes) running at once
    /// across the session, each on a blocking thread (1 to
    /// [`MAX_DISK_THREADS`]). Piece checks do not count against it: they
    /// add at most [`max_active_checks`](Self::max_active_checks) threads
    /// on top.
    pub disk_threads: usize,
    /// Torrents hash-checking their data at once across the session (1 to
    /// 64; libtorrent's `active_checking`). The others wait as
    /// [`TorrentState::QueuedForChecking`](crate::TorrentState::QueuedForChecking).
    pub max_active_checks: usize,
    /// Bytes of piece data the session keeps in memory across all its
    /// torrents (64 MiB): verified pieces not yet written (*dirty*, served
    /// to peers at once and written later in coalesced runs), written
    /// pieces kept to serve peers (*clean*, least recently used go first)
    /// and the buffers of pieces being downloaded (*partial*). Dirty pieces
    /// are written once they pass half of this, once they are older than
    /// [`cache_expiry`](Self::cache_expiry), and always when a torrent
    /// finishes, pauses, is removed, rechecks or the session shuts down.
    ///
    /// The one exception to the bound is a progress floor: each
    /// downloading torrent may hold up to 4 pieces beyond it (counted from
    /// the buffer until the piece is written, and written at once), so it
    /// never stalls behind other torrents' cached data. Memory stays within
    /// `cache_size + 4 * piece_length` per downloading torrent. The floor
    /// grants a buffer only while the session's dirty bytes (writes in
    /// flight included) are within `cache_size`: above that no new partial
    /// buffer is created for any torrent until a write lands, so a slow
    /// disk cannot grow memory without bound.
    ///
    /// 0 means write-through: every verified piece is written at once and
    /// there is no read cache. A download then runs on the floor alone (4
    /// pieces in progress per torrent, and none while a write is in
    /// flight), so its speed is bounded by the disk's write latency; keep
    /// it for testing or memory-starved hosts.
    ///
    /// Changed at runtime with
    /// [`Session::set_disk_settings`](crate::Session::set_disk_settings): a
    /// smaller size writes every dirty piece before the setter returns, a
    /// larger or equal size leaves them alone. [`disk`](Self::disk) reads
    /// the current value.
    pub cache_size: u64,
    /// How a torrent's files are given their length on disk when the
    /// torrent is added ([`AllocationMode`], the default [`Sparse`](AllocationMode::Sparse)).
    /// Changed at runtime with
    /// [`Session::set_disk_settings`](crate::Session::set_disk_settings);
    /// the change applies to torrents added after it, and [`disk`](Self::disk)
    /// reads all three disk fields.
    pub allocation: AllocationMode,
    /// Whether a finished download re-checks its data before it becomes a
    /// seed ([`TorrentState::CheckingFiles`](crate::TorrentState::CheckingFiles)):
    /// pieces that fail are downloaded again and the torrent finishes after
    /// the check passes, `Event::TorrentFinished` still firing exactly once.
    /// The check closes the torrent's peers, as a recheck does. A torrent
    /// added already complete is not rechecked. A torrent that is paused
    /// when its last piece is flushed finishes without the check. A
    /// storage that keeps returning bad data makes the torrent download
    /// and check again without end. Changed at runtime with
    /// [`Session::set_disk_settings`](crate::Session::set_disk_settings).
    pub recheck_on_completion: bool,
    /// How long a verified piece may stay unwritten (30 s). Non-zero.
    pub cache_expiry: Duration,
    /// The session-wide limit, in bytes per second each way (0:
    /// unlimited). It applies to peers on the local network only with
    /// [`rate_limit_local_peers`](Self::rate_limit_local_peers). Changed
    /// at runtime with [`Session::set_rate_limit`](crate::Session::set_rate_limit).
    pub rate_limit: RateLimit,
    /// Limits per peer class: TCP, uTP and local-network peers. They apply
    /// to local peers too. Changed at runtime with
    /// [`Session::set_peer_class_limits`](crate::Session::set_peer_class_limits).
    pub peer_class_limits: PeerClassLimits,
    /// Apply the global and per-torrent limits to peers on the local
    /// network (loopback, RFC 1918, link-local, CGNAT, IPv6 unique-local)
    /// as well (off: they are exempt, as with libtorrent's
    /// `ignore_limits_on_local_network`). Their class limits apply anyway.
    pub rate_limit_local_peers: bool,
    /// How a global limit is shared between TCP and uTP peers.
    pub mixed_mode: MixedMode,
    /// How far ahead of a file reader its torrent fetches (16 MiB, or 10 s
    /// at the stream's bitrate when that is more). Its `time` and a known
    /// `bitrate` must be non-zero.
    pub read_ahead: ReadAhead,
    /// The proxy peer connections, web seeds and trackers go through (none
    /// by default). See [`ProxyConfig`] for what each kind can carry:
    ///
    /// - SOCKS5 with `proxy_peers` or `proxy_trackers` relays all UDP
    ///   (outgoing uTP, the DHT, UDP trackers) through one UDP ASSOCIATE.
    ///   The session then binds TCP listeners only, plus one relayed UDP
    ///   socket on a free port; the DHT runs over the relay's address
    ///   family only (IPv4 in practice). If the association cannot be made
    ///   the session still starts, without any UDP socket at all, and
    ///   reports it through [`Session::proxy_state`](crate::Session::proxy_state)
    ///   (`Unreachable` or `UdpNotRelayed`); the DHT, uTP and UDP trackers
    ///   do not run until it can.
    /// - An HTTP proxy with `proxy_peers` dials peers over TCP only
    ///   (`enable_outgoing_utp` is treated as off). An HTTP proxy cannot
    ///   carry UDP at all, so the DHT, uTP and UDP trackers do not run while
    ///   one is set, whatever [`dht_enabled`](Self::dht_enabled) says. With
    ///   `enable_outgoing_tcp` off as well, the session cannot dial peers at
    ///   all; [`Session::new`](crate::Session::new) logs a warning.
    /// - The proxy's own host name is the one lookup a proxied session
    ///   makes locally: UDP tracker host names go to the proxy by name
    ///   under SOCKS5, an IP-literal tracker goes as an address, and a DHT
    ///   bootstrap entry that is a name is never resolved here either (the
    ///   DHT is built with `resolve_bootstrap_names` false under any proxy,
    ///   so it bootstraps from IP literals, a saved state and the nodes it
    ///   reaches).
    /// - LSD, UPnP and NAT-PMP stay direct on the local network whatever the
    ///   proxy is: they are never proxied, and
    ///   [`NetworkSettings::effective`] only forces them off with
    ///   [`proxy_only`](ProxyConfig::proxy_only).
    ///
    /// Listening is unchanged: incoming connections never use the proxy (and
    /// an HTTP proxy, or a SOCKS5 one that does not relay UDP, turns incoming
    /// TCP and uTP off through the network switches, see
    /// [`NetworkSettings`]).
    ///
    /// [`proxy_only`](ProxyConfig::proxy_only) is the single switch that
    /// keeps everything on the proxy: the session then runs the settings
    /// [`NetworkSettings::effective`] derives from it (every bypass off, the
    /// three proxy switches on) and warns about nothing. Without it,
    /// [`Session::new`](crate::Session::new) logs a warning for each enabled
    /// feature that still sends from the host's own address: LSD, UPnP and
    /// NAT-PMP under any proxy. Turn those off, or set `proxy_only`, for a
    /// session whose traffic should all go through the proxy. (The DHT, uTP
    /// and UDP trackers are not listed: they need UDP, so a proxy that does
    /// not relay UDP leaves them off rather than direct.)
    ///
    /// Serialising the settings (the `serde` feature) writes the proxy
    /// password in clear text.
    pub proxy: ProxyConfig,
    /// How long the session's proxy health task waits before re-probing an
    /// unreachable or login-refused proxy, doubling each attempt up to
    /// `proxy_retry_max` (1 s). A test knob.
    #[doc(hidden)]
    #[cfg_attr(feature = "serde", serde(skip))]
    pub proxy_retry_base: Duration,
    /// The longest wait between proxy re-probes (60 s). A test knob.
    #[doc(hidden)]
    #[cfg_attr(feature = "serde", serde(skip))]
    pub proxy_retry_max: Duration,
    /// How many auto-managed torrents run at once; the rest wait as
    /// [`TorrentState::Queued`](crate::TorrentState::Queued). Changed at
    /// runtime with
    /// [`Session::set_queue_settings`](crate::Session::set_queue_settings).
    pub queue: QueueSettings,
    /// An auto-managed seed whose share ratio reaches this pauses, stops
    /// being auto-managed and emits
    /// [`Event::SeedLimitReached`](crate::Event::SeedLimitReached) (`None`,
    /// the default: no limit). The ratio is `total_uploaded / max(
    /// total_downloaded, total_wanted)`, so a torrent added complete counts
    /// its whole size as downloaded. Finite and not negative. Changed at
    /// runtime with
    /// [`Session::set_seed_limits`](crate::Session::set_seed_limits).
    pub seed_ratio_limit: Option<f64>,
    /// An auto-managed seed that has seeded this long in all
    /// ([`TorrentStatus::seeding_time`](crate::TorrentStatus::seeding_time))
    /// stops likewise (`None`, the default: no limit). Changed at runtime
    /// with
    /// [`Session::set_seed_limits`](crate::Session::set_seed_limits).
    pub seed_time_limit: Option<Duration>,
    /// Answer peers' BEP 52 `hash request`s (the default, `true`). With it
    /// off this session refuses every incoming one with `hash reject`, even
    /// where it holds the hashes: a test knob for a peer that cannot serve
    /// layers. It says nothing about requests this torrent *sends*.
    #[doc(hidden)]
    #[cfg_attr(feature = "serde", serde(skip))]
    pub serve_hashes: bool,
}

impl Settings {
    /// Checks the values `Session::new` cannot work with; the error names
    /// the field.
    pub(crate) fn validate(&self) -> Result<(), String> {
        let non_zero = [
            ("peer_idle_timeout", self.peer_idle_timeout),
            ("keepalive_interval", self.keepalive_interval),
            ("request_timeout", self.request_timeout),
            ("rechoke_interval", self.rechoke_interval),
            ("status_interval", self.status_interval),
            ("idle_status_interval", self.idle_status_interval),
            ("tracker_retry_base", self.tracker_retry_base),
            ("dht_announce_interval", self.dht_announce_interval),
            ("dht_query_timeout", self.dht_query_timeout),
            ("pex_interval", self.pex_interval),
            ("utp_connect_timeout", self.utp_connect_timeout),
            ("cache_expiry", self.cache_expiry),
            ("snub_timeout", self.snub_timeout),
            ("nat_retry_base", self.nat_retry_base),
            ("proxy_retry_base", self.proxy_retry_base),
            ("proxy_retry_max", self.proxy_retry_max),
        ];
        for (name, d) in non_zero {
            if d.is_zero() {
                return Err(format!("{name} must be greater than zero"));
            }
        }
        if self.proxy_retry_base > self.proxy_retry_max {
            return Err("proxy_retry_base must not exceed proxy_retry_max".to_owned());
        }
        if self.optimistic_unchoke_interval < self.rechoke_interval {
            return Err("optimistic_unchoke_interval must be at least rechoke_interval".to_owned());
        }
        // The transports are validated as the session would run them: a
        // proxy-only session has every incoming transport off whatever the
        // fields say, so only `enable_outgoing_tcp` can carry its peers (see
        // [`NetworkSettings::effective`]; `enable_outgoing_tcp` is a flat
        // setting, so it is read from `self`).
        let effective = self.network().effective();
        if effective.proxy.kind != ProxyKind::None
            && effective.proxy.proxy_only
            && !self.enable_outgoing_tcp
        {
            return Err("a proxy-only session needs enable_outgoing_tcp".to_owned());
        }
        if !(self.enable_outgoing_tcp
            || effective.enable_incoming_tcp
            || effective.enable_outgoing_utp
            || effective.enable_incoming_utp)
        {
            return Err(
                "enable_outgoing_tcp, enable_incoming_tcp, enable_outgoing_utp and \
                 enable_incoming_utp must not all be off"
                    .to_owned(),
            );
        }
        if !(1..=MAX_EVENT_QUEUE).contains(&self.event_queue) {
            return Err(format!(
                "event_queue must be between 1 and {MAX_EVENT_QUEUE}, got {}",
                self.event_queue
            ));
        }
        if !(1..=MAX_INCOMING_REQUESTS).contains(&self.max_incoming_requests) {
            return Err(format!(
                "max_incoming_requests must be between 1 and {MAX_INCOMING_REQUESTS}, got {}",
                self.max_incoming_requests
            ));
        }
        if !(MIN_METADATA_SIZE..=MAX_METADATA_SIZE).contains(&self.max_metadata_size) {
            return Err(format!(
                "max_metadata_size must be between {MIN_METADATA_SIZE} and {MAX_METADATA_SIZE}, got {}",
                self.max_metadata_size
            ));
        }
        if !(1..=MAX_DISK_THREADS).contains(&self.disk_threads) {
            return Err(format!(
                "disk_threads must be between 1 and {MAX_DISK_THREADS}, got {}",
                self.disk_threads
            ));
        }
        if !(1..=MAX_ACTIVE_CHECKS).contains(&self.max_active_checks) {
            return Err(format!(
                "max_active_checks must be between 1 and {MAX_ACTIVE_CHECKS}, got {}",
                self.max_active_checks
            ));
        }
        check_listen_addrs(&self.listen_addrs, self.bind.as_deref())?;
        if self.max_peers_per_ip == 0 {
            return Err("max_peers_per_ip must be greater than zero".to_owned());
        }
        if self.dht_query_rate_per_ip == 0 {
            return Err("dht_query_rate_per_ip must be greater than zero".to_owned());
        }
        if let Some(bad) = self.dht_bootstrap_nodes.iter().find(|e| !is_host_port(e)) {
            return Err(format!(
                "dht_bootstrap_nodes entries must be host:port, got {bad:?}"
            ));
        }
        self.seed_limits().validate()?;
        self.connection().validate()?;
        self.queue.validate()?;
        self.proxy.validate().map_err(|e| format!("proxy: {e}"))?;
        self.read_ahead.validate()
    }

    /// The seeding limits as a [`SeedLimits`]:
    /// [`seed_ratio_limit`](Self::seed_ratio_limit) and
    /// [`seed_time_limit`](Self::seed_time_limit).
    pub fn seed_limits(&self) -> SeedLimits {
        SeedLimits::new(self.seed_ratio_limit, self.seed_time_limit)
    }

    /// Assigns the fields [`seed_limits`](Self::seed_limits) reads;
    /// everything else is left as it is.
    pub fn set_seed_limits(&mut self, limits: SeedLimits) {
        self.seed_ratio_limit = limits.ratio;
        self.seed_time_limit = limits.time;
    }

    /// The connection limits, the encryption policy and the PEX switch as a
    /// [`ConnectionSettings`]:
    /// [`max_peers_global`](Self::max_peers_global),
    /// [`max_peers_per_torrent`](Self::max_peers_per_torrent),
    /// [`encryption`](Self::encryption) and
    /// [`pex_enabled`](Self::pex_enabled). The inverse of
    /// [`set_connection`](Self::set_connection); what
    /// [`Session::connection_settings`](crate::Session::connection_settings)
    /// reports.
    pub fn connection(&self) -> ConnectionSettings {
        ConnectionSettings::new(
            self.max_peers_global,
            self.max_peers_per_torrent,
            self.encryption,
            self.pex_enabled,
        )
    }

    /// Assigns the fields [`connection`](Self::connection) reads; everything
    /// else is left as it is.
    pub fn set_connection(&mut self, c: ConnectionSettings) {
        self.max_peers_global = c.max_peers_global;
        self.max_peers_per_torrent = c.max_peers_per_torrent;
        self.encryption = c.encryption;
        self.pex_enabled = c.pex_enabled;
    }

    /// The disk settings as a [`DiskSettings`]:
    /// [`cache_size`](Self::cache_size), [`allocation`](Self::allocation)
    /// and [`recheck_on_completion`](Self::recheck_on_completion). The
    /// inverse of [`set_disk`](Self::set_disk); what
    /// [`Session::disk_settings`](crate::Session::disk_settings) reports.
    pub fn disk(&self) -> DiskSettings {
        DiskSettings::new(self.cache_size, self.allocation, self.recheck_on_completion)
    }

    /// Assigns the fields [`disk`](Self::disk) reads; everything else is
    /// left as it is.
    pub fn set_disk(&mut self, d: DiskSettings) {
        self.cache_size = d.cache_size;
        self.allocation = d.allocation;
        self.recheck_on_completion = d.recheck_on_completion;
    }

    /// The runtime network settings this session starts with: the proxy, the
    /// proxy-related switches (`dht_enabled`, `enable_lsd`, `enable_upnp`,
    /// `enable_natpmp`, `enable_incoming_tcp`, `enable_incoming_utp`,
    /// `enable_outgoing_utp`) and `listen_addrs`. The inverse of
    /// [`set_network`](Self::set_network); what
    /// [`Session::network_settings`](crate::Session::network_settings)
    /// reports. The session runs [`NetworkSettings::effective`] of it, which
    /// applies the proxy's own rules (an HTTP proxy carrying peers turns
    /// outgoing uTP off; `proxy_only` turns every bypass off).
    pub fn network(&self) -> NetworkSettings {
        NetworkSettings {
            proxy: self.proxy.clone(),
            dht_enabled: self.dht_enabled,
            enable_lsd: self.enable_lsd,
            enable_upnp: self.enable_upnp,
            enable_natpmp: self.enable_natpmp,
            enable_incoming_tcp: self.enable_incoming_tcp,
            enable_incoming_utp: self.enable_incoming_utp,
            enable_outgoing_utp: self.enable_outgoing_utp,
            listen_addrs: self.listen_addrs.clone(),
            bind: self.bind.clone(),
        }
    }

    /// Assigns the fields [`network`](Self::network) reads; everything else
    /// is left as it is.
    pub fn set_network(&mut self, net: NetworkSettings) {
        self.proxy = net.proxy;
        self.dht_enabled = net.dht_enabled;
        self.enable_lsd = net.enable_lsd;
        self.enable_upnp = net.enable_upnp;
        self.enable_natpmp = net.enable_natpmp;
        self.enable_incoming_tcp = net.enable_incoming_tcp;
        self.enable_incoming_utp = net.enable_incoming_utp;
        self.enable_outgoing_utp = net.enable_outgoing_utp;
        self.listen_addrs = net.listen_addrs;
        self.bind = net.bind;
    }

    /// The network settings' [`proxy_bypasses`](NetworkSettings::proxy_bypasses),
    /// read on [`effective`](NetworkSettings::effective): the features that
    /// still send from the host's own address once the proxy's own rules are
    /// applied, so a proxy-only session lists nothing.
    /// [`Session::new`](crate::Session::new) logs a warning for each.
    pub(crate) fn proxy_bypasses(&self) -> Vec<&'static str> {
        self.network().effective().proxy_bypasses()
    }
}

/// `host:port` with a non-empty host and a `u16` port, no whitespace; a
/// host containing `:` (IPv6) must be bracketed: `[::1]:6881`.
fn is_host_port(entry: &str) -> bool {
    if entry.chars().any(char::is_whitespace) {
        return false;
    }
    let Some((host, port)) = entry.rsplit_once(':') else {
        return false;
    };
    let digits = !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit());
    if !digits || port.parse::<u16>().is_err() || host.is_empty() {
        return false;
    }
    match host.strip_prefix('[').and_then(|h| h.strip_suffix(']')) {
        Some(inner) => !inner.is_empty() && !inner.contains(['[', ']']),
        None => !host.contains([':', '[', ']']),
    }
}

impl Default for Settings {
    fn default() -> Self {
        Settings {
            listen_addrs: vec![
                SocketAddr::from((Ipv4Addr::UNSPECIFIED, 6881)),
                SocketAddr::from((Ipv6Addr::UNSPECIFIED, 6881)),
            ],
            bind: None,
            max_peers_per_torrent: 50,
            max_peers_global: 200,
            max_peers_per_ip: 1,
            per_ip_exempt_loopback: true,
            ban_endpoints: false,
            max_half_open: 10,
            unchoke_slots: 4,
            choking_algorithm: ChokingAlgorithm::default(),
            seed_choking_algorithm: SeedChokingAlgorithm::default(),
            optimistic_unchoke_slots: 0,
            optimistic_unchoke_interval: Duration::from_secs(30),
            seeding_piece_quota: 20,
            snub_timeout: Duration::from_secs(60),
            request_queue_time: Duration::from_secs(3),
            max_outstanding_requests: 500,
            max_incoming_requests: 250,
            connect_timeout: Duration::from_secs(10),
            handshake_timeout: Duration::from_secs(10),
            encryption: EncryptionPolicy::default(),
            peer_idle_timeout: Duration::from_secs(120),
            keepalive_interval: Duration::from_secs(60),
            request_timeout: Duration::from_secs(60),
            peer_retry_delay: Duration::from_secs(60),
            rechoke_interval: Duration::from_secs(10),
            status_interval: Duration::from_millis(500),
            idle_status_interval: Duration::from_secs(5),
            event_queue: 4096,
            num_want: 50,
            tracker: TrackerConfig::default(),
            tracker_retry_base: Duration::from_secs(60),
            metadata_peer_grace: Duration::from_secs(30),
            web_seed_treat_loopback_as_public: false,
            max_metadata_size: 16 * 1024 * 1024,
            dht_enabled: true,
            dht_bootstrap_nodes: DEFAULT_DHT_BOOTSTRAP.map(str::to_owned).to_vec(),
            dht_read_only: false,
            dht_state: None,
            dht_announce_interval: Duration::from_secs(15 * 60),
            dht_query_timeout: Duration::from_secs(3),
            dht_query_rate_per_ip: 5,
            pex_enabled: true,
            pex_interval: Duration::from_secs(60),
            enable_outgoing_tcp: true,
            enable_incoming_tcp: true,
            enable_outgoing_utp: true,
            enable_incoming_utp: true,
            utp_connect_timeout: Duration::from_secs(3),
            enable_holepunch: true,
            enable_lsd: true,
            lsd_groups: vec![LSD_V4, LSD_V6],
            lsd_announce_interval: Duration::from_secs(5 * 60),
            lsd_bind: None,
            enable_upnp: true,
            enable_natpmp: true,
            nat_gateway: None,
            upnp_ssdp_addr: SSDP_V4,
            natpmp_port: NATPMP_PORT,
            nat_retry_base: Duration::from_secs(60),
            nat_emulation: false,
            disk_threads: 8,
            max_active_checks: 1,
            cache_size: 64 * 1024 * 1024,
            allocation: AllocationMode::default(),
            recheck_on_completion: false,
            cache_expiry: Duration::from_secs(30),
            rate_limit: RateLimit::default(),
            peer_class_limits: PeerClassLimits::default(),
            rate_limit_local_peers: false,
            mixed_mode: MixedMode::default(),
            read_ahead: ReadAhead::default(),
            proxy: ProxyConfig::default(),
            proxy_retry_base: Duration::from_secs(1),
            proxy_retry_max: Duration::from_secs(60),
            queue: QueueSettings::default(),
            seed_ratio_limit: None,
            seed_time_limit: None,
            serve_hashes: true,
        }
    }
}

/// The network settings a session can change while it runs: the
/// [`Settings::proxy`] and exactly the switches that decide whether traffic
/// goes through it ([`Settings::dht_enabled`], [`Settings::enable_lsd`],
/// [`Settings::enable_upnp`], [`Settings::enable_natpmp`],
/// [`Settings::enable_incoming_tcp`], [`Settings::enable_incoming_utp`],
/// [`Settings::enable_outgoing_utp`]), the listen addresses
/// ([`Settings::listen_addrs`]) and the local addresses outgoing connections
/// leave from ([`Settings::bind`]).
///
/// A value is stored exactly as set and run through
/// [`effective`](Self::effective), which applies the proxy's own rules (an
/// HTTP proxy carrying peers turns outgoing uTP off; `proxy_only` turns every
/// bypass off), so
/// [`Session::network_settings`](crate::Session::network_settings) reports
/// what was set while the session binds, listens and announces as the
/// effective value says.
///
/// [`Session::set_network_settings`](crate::Session::set_network_settings)
/// applies a value at once, rebuilding the session's network stack: the
/// listeners and UDP sockets are rebound on the same ports, or, with a
/// different [`listen_addrs`](Self::listen_addrs), on the new addresses,
/// bound before the old ones close; with a different
/// [`proxy`](Self::proxy) every peer connection, web seed request and tracker
/// request of the old stack is closed with
/// [`DisconnectReason::NetworkChanged`](crate::DisconnectReason::NetworkChanged).
/// [`Settings::network`] and [`Settings::set_network`] convert to and from
/// the flat [`Settings`] fields.
///
/// A value is applied whole. Since `listen_addrs` is part of it,
/// [`Default`] (and a serialised value without `listen_addrs`, which
/// deserialises to the default addresses) moves the listeners to
/// [`Settings::default`]'s addresses: build a change from
/// [`Session::network_settings`](crate::Session::network_settings) and
/// change what you need.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(default))]
#[non_exhaustive]
pub struct NetworkSettings {
    /// The proxy, as [`Settings::proxy`].
    pub proxy: ProxyConfig,
    /// Run a DHT node, as [`Settings::dht_enabled`].
    pub dht_enabled: bool,
    /// Local service discovery, as [`Settings::enable_lsd`].
    pub enable_lsd: bool,
    /// UPnP port mapping, as [`Settings::enable_upnp`].
    pub enable_upnp: bool,
    /// NAT-PMP/PCP port mapping, as [`Settings::enable_natpmp`].
    pub enable_natpmp: bool,
    /// Accept incoming TCP connections, as
    /// [`Settings::enable_incoming_tcp`].
    pub enable_incoming_tcp: bool,
    /// Accept incoming uTP connections, as
    /// [`Settings::enable_incoming_utp`].
    pub enable_incoming_utp: bool,
    /// Dial peers over uTP, as [`Settings::enable_outgoing_utp`].
    pub enable_outgoing_utp: bool,
    /// The addresses to listen on, as [`Settings::listen_addrs`] (not empty,
    /// no address twice). A port of 0 picks a free port; the value is kept
    /// as asked for, so a port of 0 stays 0 here and an unchanged list is
    /// not rebound ([`Session::local_addrs`](crate::Session::local_addrs)
    /// has the ports bound). A new list is bound in full before the change
    /// applies, or the change fails with
    /// [`SessionError::Bind`](crate::SessionError::Bind) and nothing
    /// changes, except for addresses already failing and addresses the
    /// running session holds; see
    /// [`Session::set_network_settings`](crate::Session::set_network_settings).
    pub listen_addrs: Vec<SocketAddr>,
    /// The local addresses outgoing connections and datagrams leave from, as
    /// [`Settings::bind`] (default `None`: the OS picks); source addresses,
    /// not an interface binding (routing stays the system's). With `Some`,
    /// every `listen_addrs` entry must use one of them (a wildcard is
    /// refused; unspecified, IPv4-mapped, link-local IPv6, multicast and
    /// broadcast addresses are refused in both lists) and `listen_addrs` may
    /// be empty; `Some(vec![])` dials and listens on nothing. An IPv4-mapped IPv6
    /// destination counts as IPv6 and is not dialled without an IPv6 address
    /// here. Host names are still looked up with the system resolver, which
    /// is not bound. A change closes every existing connection with
    /// [`DisconnectReason::NetworkChanged`](crate::DisconnectReason::NetworkChanged)
    /// (their sockets are bound to the old addresses), and redials use the
    /// new value. A serialised value without it deserialises to `None`.
    ///
    /// A change to a value with `bind: Some` that passes validation but
    /// fails while the new stack is built is the one failed change that is
    /// stored: see
    /// [`Session::set_network_settings`](crate::Session::set_network_settings).
    ///
    /// Once a call that sets or changes `bind` has returned, the session
    /// opens no connection and hands no more data to a socket bound
    /// elsewhere; data already handed to the operating system before the
    /// call (a socket's send buffer) may still be transmitted while that
    /// socket closes, and its closing packets follow. Before it returns, any
    /// change of `bind` closes the connections of the old addresses and
    /// awaits their tasks (2 s at most, after which those still open are
    /// dropped); a change from unbound to bound also shuts the old stack
    /// down, which removes its UPnP and NAT-PMP port mappings and sends its
    /// LSD goodbye from the default interface, bounded at 2 s; a session
    /// that was already bound never runs these.
    pub bind: Option<Vec<IpAddr>>,
}

impl NetworkSettings {
    /// The settings the session actually runs on: `self` with the proxy's own
    /// rules applied.
    ///
    /// With a proxy and [`proxy_only`](ProxyConfig::proxy_only) every bypass
    /// is off, whatever the switches say: `enable_incoming_tcp`,
    /// `enable_incoming_utp`, `enable_lsd`, `enable_upnp` and `enable_natpmp`
    /// become false, `proxy_peers`, `proxy_trackers` and `proxy_hostnames`
    /// true, and with an HTTP proxy (which cannot carry UDP at all)
    /// `dht_enabled` and `enable_outgoing_utp` too. A SOCKS5 proxy relays all
    /// UDP, so there the DHT and outgoing uTP stay as set (relayed) and only
    /// the never-proxied local-network features and the incoming transports
    /// go.
    ///
    /// With [`bind`](Self::bind) set, `enable_lsd`, `enable_upnp` and
    /// `enable_natpmp` become false whatever the proxy is: they talk to the
    /// local network from the default interface, which a bound session never
    /// uses.
    ///
    /// Otherwise `self` is returned unchanged, except the 0.12.0 rule: an
    /// HTTP proxy with `proxy_peers` turns `enable_outgoing_utp` off (an HTTP
    /// proxy carries peer connections over TCP only). What the proxy cannot
    /// carry and needs UDP for, the DHT, uTP and UDP trackers, does not run
    /// at all under a proxy that relays no UDP: the session binds no UDP
    /// socket for it, so those switches only ever *add* the UDP socket a
    /// relayed proxy provides, they never make anything go direct. Only LSD,
    /// UPnP and NAT-PMP still send from the host's own address, whatever the
    /// proxy is (see [`proxy_bypasses`](Self::proxy_bypasses)).
    ///
    /// [`proxy_only`](ProxyConfig::proxy_only) with
    /// [`ProxyKind::None`] is ignored: there is no proxy to send through. The
    /// stored value is untouched (a switch comes back as it was set once the
    /// proxy is removed); the session builds its stack and validates from
    /// this, while
    /// [`Session::network_settings`](crate::Session::network_settings) still
    /// reports what was set.
    pub fn effective(&self) -> NetworkSettings {
        let mut e = self.clone();
        if e.bind.is_some() {
            // Bound to local addresses: the local-network features use the
            // default interface, so they do not run.
            e.enable_lsd = false;
            e.enable_upnp = false;
            e.enable_natpmp = false;
        }
        if e.proxy.kind == ProxyKind::None {
            return e;
        }
        if e.proxy.proxy_only {
            e.enable_incoming_tcp = false;
            e.enable_incoming_utp = false;
            e.enable_lsd = false;
            e.enable_upnp = false;
            e.enable_natpmp = false;
            e.proxy.proxy_peers = true;
            e.proxy.proxy_trackers = true;
            e.proxy.proxy_hostnames = true;
            if e.proxy.kind == ProxyKind::Http {
                // An HTTP proxy cannot carry UDP at all.
                e.dht_enabled = false;
                e.enable_outgoing_utp = false;
            }
        } else if e.proxy.kind == ProxyKind::Http && e.proxy.proxy_peers {
            e.enable_outgoing_utp = false;
        }
        e
    }

    /// The enabled features that send from the host's own address whatever
    /// [`proxy`](Self::proxy) says; empty without a proxy. Meant to be read
    /// on [`effective`](Self::effective), where a proxy-only session lists
    /// nothing.
    ///
    /// Only LSD, UPnP and NAT-PMP, which are never proxied. The DHT, uTP and
    /// UDP trackers are *not* listed: they need UDP, and a proxy that carries
    /// no UDP leaves the session with no UDP socket at all (see
    /// [`effective`](Self::effective)), so they are off, not sent from the
    /// host's own address.
    pub fn proxy_bypasses(&self) -> Vec<&'static str> {
        let mut out = Vec::new();
        if self.proxy.kind == ProxyKind::None {
            return out;
        }
        for (on, name) in [
            (self.enable_lsd, "LSD"),
            (self.enable_upnp, "UPnP"),
            (self.enable_natpmp, "NAT-PMP"),
        ] {
            if on {
                out.push(name);
            }
        }
        out
    }
}

/// The rules for `listen_addrs` and `bind`, the same at the start
/// ([`Settings::validate`]) and on a runtime change (which validates the
/// [`Settings`] the change would leave, [`NetworkSettings::listen_addrs`] and
/// [`NetworkSettings::bind`] written back): no address twice; without `bind`
/// not empty; with `bind` no unspecified, IPv4-mapped or link-local IPv6
/// address in it (see `fbt_net::tcp::bind_addr_problem`), and every listen
/// address one of its addresses (a wildcard or IPv4-mapped one refused),
/// empty allowed.
fn check_listen_addrs(addrs: &[SocketAddr], bind: Option<&[IpAddr]>) -> Result<(), String> {
    match bind {
        None if addrs.is_empty() => {
            return Err("listen_addrs must not be empty".to_owned());
        }
        None => {}
        Some(bind) => {
            for ip in bind {
                if let Some(why) = fbt_net::tcp::bind_addr_problem(*ip) {
                    return Err(format!("bind must not hold {why} ({ip})"));
                }
            }
            for a in addrs {
                if a.ip().is_unspecified() {
                    return Err(format!(
                        "listen_addrs has the wildcard address {a}, refused while bind is set"
                    ));
                }
                if let Some(why) = fbt_net::tcp::bind_addr_problem(a.ip()) {
                    return Err(format!(
                        "listen_addrs has {a}, {why}, refused while bind is set"
                    ));
                }
                if !bind.contains(&a.ip()) {
                    return Err(format!(
                        "listen_addrs has {a}, whose address is not in bind"
                    ));
                }
            }
        }
    }
    if let Some(dup) = addrs
        .iter()
        .enumerate()
        .find_map(|(i, a)| addrs.iter().take(i).any(|b| b == a).then_some(a))
    {
        return Err(format!("listen_addrs has {dup} twice"));
    }
    Ok(())
}

impl Default for NetworkSettings {
    fn default() -> Self {
        Settings::default().network()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn network_round_trips_through_settings() {
        let mut s = Settings {
            dht_enabled: false,
            enable_lsd: false,
            enable_upnp: false,
            enable_natpmp: false,
            enable_incoming_tcp: false,
            enable_incoming_utp: false,
            enable_outgoing_utp: false,
            ..Settings::default()
        };
        s.proxy.kind = ProxyKind::Socks5;
        s.proxy.host = "proxy.example".to_owned();
        let net = s.network();
        let mut back = Settings::default();
        back.set_network(net.clone());
        assert_eq!(back.network(), net);
        assert_eq!(back.proxy.kind, ProxyKind::Socks5);
        // `Default` equals the default settings' network.
        assert_eq!(NetworkSettings::default(), Settings::default().network());
    }

    /// Only the never-proxied local-network features are bypasses: the DHT, uTP and UDP
    /// trackers need UDP, and a proxy that relays no UDP leaves the session with no UDP
    /// socket at all, so they are off rather than direct (I3). Whatever the proxy kind or
    /// the UDP switches say, the list is the same.
    #[test]
    fn features_bypassing_the_proxy_are_listed() {
        let mut s = Settings::default();
        assert!(s.proxy_bypasses().is_empty(), "no proxy");
        s.proxy.kind = ProxyKind::Http;
        s.proxy.host = "proxy.example".to_owned();
        assert_eq!(s.proxy_bypasses(), ["LSD", "UPnP", "NAT-PMP"]);
        // Whatever the UDP switches say: the DHT and uTP never bypass.
        s.proxy.proxy_peers = false;
        s.enable_outgoing_utp = true;
        s.enable_incoming_utp = true;
        s.dht_enabled = true;
        assert_eq!(s.proxy_bypasses(), ["LSD", "UPnP", "NAT-PMP"]);
        // SOCKS5 relays every UDP packet: the local-network features stay.
        s.proxy.kind = ProxyKind::Socks5;
        assert_eq!(s.proxy_bypasses(), ["LSD", "UPnP", "NAT-PMP"]);
        s.enable_lsd = false;
        s.enable_upnp = false;
        s.enable_natpmp = false;
        assert!(s.proxy_bypasses().is_empty());
        // SOCKS5 carrying neither peers nor trackers relays no UDP: still only those.
        s.proxy.proxy_trackers = false;
        s.enable_lsd = true;
        assert_eq!(s.proxy_bypasses(), ["LSD"]);
    }

    /// A bound session runs no LSD, UPnP or NAT-PMP, with or without a
    /// proxy: they would talk from the default interface.
    #[test]
    fn bind_turns_the_local_network_features_off() {
        let mut net = Settings::default().network();
        net.enable_lsd = true;
        net.enable_upnp = true;
        net.enable_natpmp = true;
        net.bind = Some(vec![IpAddr::from([127, 0, 0, 1])]);
        let e = net.effective();
        assert!(!e.enable_lsd && !e.enable_upnp && !e.enable_natpmp, "{e:?}");
        assert_eq!(e.bind, net.bind);
        net.bind = None;
        let e = net.effective();
        assert!(e.enable_lsd && e.enable_upnp && e.enable_natpmp, "{e:?}");
    }

    /// The listen rules with and without `bind`.
    #[test]
    fn listen_addrs_must_use_a_bind_address() {
        let lo = IpAddr::from([127, 0, 0, 1]);
        let at = |ip: IpAddr| SocketAddr::new(ip, 0);
        assert!(check_listen_addrs(&[], None).is_err());
        assert!(check_listen_addrs(&[], Some(&[])).is_ok());
        assert!(check_listen_addrs(&[], Some(&[lo])).is_ok());
        assert!(check_listen_addrs(&[at(lo)], Some(&[lo])).is_ok());
        assert!(check_listen_addrs(&[at(lo)], Some(&[])).is_err());
        let other = IpAddr::from([127, 0, 0, 2]);
        assert!(check_listen_addrs(&[at(other)], Some(&[lo])).is_err());
        let any = IpAddr::from([0, 0, 0, 0]);
        assert!(check_listen_addrs(&[at(any)], Some(&[lo])).is_err());
        assert!(check_listen_addrs(&[at(any)], Some(&[lo, any])).is_err());
        assert!(check_listen_addrs(&[at(lo), at(lo)], Some(&[lo])).is_err());
        // IPv4-mapped (the IPv4 wildcard among them) and link-local IPv6
        // addresses are refused in `bind` and, while bound, as listen
        // addresses.
        for bad in [
            "::ffff:0.0.0.0",
            "::ffff:127.0.0.1",
            "fe80::1",
            "::",
            "239.192.152.143",
            "255.255.255.255",
            "ff02::1",
        ] {
            let ip: IpAddr = bad.parse().unwrap();
            let e = check_listen_addrs(&[], Some(&[lo, ip])).unwrap_err();
            assert!(e.starts_with("bind must not hold"), "{bad}: {e}");
            assert!(check_listen_addrs(&[at(ip)], Some(&[lo])).is_err(), "{bad}");
        }
        // Without `bind`, listen addresses are not judged this way.
        let mapped: IpAddr = "::ffff:127.0.0.1".parse().unwrap();
        assert!(check_listen_addrs(&[at(mapped)], None).is_ok());
    }

    /// A proxy-only value turns every bypass off, on the effective settings
    /// the session runs: the incoming transports and the local-network
    /// features, with the three proxy switches on; a SOCKS5 proxy relays
    /// UDP, so the DHT and outgoing uTP stay as set (relayed), while an HTTP
    /// proxy carries neither and turns them off too. A proxy-only value with
    /// no proxy is ignored.
    #[test]
    fn proxy_only_turns_every_bypass_off() {
        // Everything on, so every switch `effective()` turns off is visible.
        let mut s = Settings::default();
        s.proxy.kind = ProxyKind::Socks5;
        s.proxy.host = "proxy.example".to_owned();
        s.proxy.proxy_only = true;
        // The switches the caller asked for do not matter; force them off to
        // show `proxy_only` turns them back on (the three proxy switches).
        s.proxy.proxy_peers = false;
        s.proxy.proxy_trackers = false;
        s.proxy.proxy_hostnames = false;
        let net = s.network();
        let e = net.effective();
        assert!(
            !e.enable_incoming_tcp
                && !e.enable_incoming_utp
                && !e.enable_lsd
                && !e.enable_upnp
                && !e.enable_natpmp,
            "{e:?}"
        );
        assert!(
            e.proxy.proxy_peers && e.proxy.proxy_trackers && e.proxy.proxy_hostnames,
            "the proxy's own switches must be on: {e:?}"
        );
        // A SOCKS5 proxy relays all UDP: the DHT and outgoing uTP stay as set.
        assert!(e.dht_enabled && e.enable_outgoing_utp, "{e:?}");
        assert!(
            e.proxy_bypasses().is_empty(),
            "a proxy-only session bypasses nothing: {:?}",
            e.proxy_bypasses()
        );
        assert!(
            s.proxy_bypasses().is_empty(),
            "and the warning list is read on it: {:?}",
            s.proxy_bypasses()
        );

        // An HTTP proxy cannot carry UDP: no DHT, no outgoing uTP.
        s.proxy.kind = ProxyKind::Http;
        let e = s.network().effective();
        assert!(!e.dht_enabled && !e.enable_outgoing_utp, "{e:?}");
        assert!(e.proxy_bypasses().is_empty(), "{e:?}");

        // A proxy-only value with no proxy is ignored: the value is returned
        // unchanged, and validation does not demand an outgoing transport.
        s.proxy.kind = ProxyKind::None;
        let net = s.network();
        assert_eq!(net.effective(), net);
        assert!(net.effective().enable_lsd, "no proxy to bypass");

        // A proxy-only session with `enable_outgoing_tcp` off cannot dial at
        // all, and says so.
        let mut s = Settings::default();
        s.proxy.kind = ProxyKind::Http;
        s.proxy.host = "proxy.example".to_owned();
        s.proxy.proxy_only = true;
        s.enable_outgoing_tcp = false;
        assert_eq!(
            s.validate().unwrap_err(),
            "a proxy-only session needs enable_outgoing_tcp"
        );
        s.enable_outgoing_tcp = true;
        assert!(s.validate().is_ok());
    }

    #[test]
    fn zero_read_ahead_time_is_invalid() {
        let mut s = Settings::default();
        assert_eq!(s.read_ahead, ReadAhead::default());
        assert!(s.validate().is_ok());
        s.read_ahead = ReadAhead::new(16 << 20, Duration::ZERO, None);
        assert_eq!(
            s.validate().unwrap_err(),
            "read_ahead.time must be greater than zero"
        );
        s.read_ahead = ReadAhead::new(16 << 20, Duration::from_secs(10), Some(0));
        assert_eq!(
            s.validate().unwrap_err(),
            "read_ahead.bitrate must be greater than zero"
        );
        s.read_ahead = ReadAhead::new(16 << 20, Duration::from_secs(10), Some(1));
        assert!(s.validate().is_ok());
    }

    /// The idle tick exists and is validated like every other timer.
    #[test]
    fn idle_status_interval_defaults_and_validates() {
        let mut s = Settings::default();
        assert_eq!(s.idle_status_interval, Duration::from_secs(5));
        assert!(s.validate().is_ok());
        s.idle_status_interval = Duration::ZERO;
        assert_eq!(
            s.validate().unwrap_err(),
            "idle_status_interval must be greater than zero"
        );
    }

    #[test]
    fn queue_and_seed_limits_are_validated() {
        let mut s = Settings::default();
        assert_eq!(s.queue, QueueSettings::default());
        assert_eq!(s.queue.active_downloads, Some(3));
        assert_eq!(s.queue.active_seeds, Some(5));
        assert_eq!(s.queue.active_limit, Some(500));
        assert_eq!((s.seed_ratio_limit, s.seed_time_limit), (None, None));
        s.queue.interval = Duration::ZERO;
        assert_eq!(
            s.validate().unwrap_err(),
            "queue.interval must be greater than zero"
        );
        s.queue = QueueSettings::default();
        for bad in [-0.1, f64::NAN, f64::INFINITY] {
            s.seed_ratio_limit = Some(bad);
            assert!(s.validate().is_err(), "{bad}");
        }
        s.seed_ratio_limit = Some(0.0);
        assert!(s.validate().is_ok());
    }
}
