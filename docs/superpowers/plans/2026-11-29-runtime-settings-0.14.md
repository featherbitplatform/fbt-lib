# Runtime Settings (v0.14.0) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking. The implementer step runs through the `local-implementer` skill; Claude reviews every task.

**Goal:** A running `Session` can change its seeding limits, connection limits, encryption policy, PEX switch, listen addresses, local bind addresses and disk settings without a restart, and gains full pre-allocation and recheck on completion.

**Architecture:** Every value this plan makes changeable moves out of the immutable `Shared.settings: Arc<Settings>` into state the session can replace, the way `Shared.queue: Mutex<QueueSettings>` (`crates/fbt-session/src/session.rs:239`) already works for the queue. Listen and bind addresses join `NetworkSettings`, so the existing `Session::set_network_settings` rebuild carries them. Each group gets one value type, one setter and one getter on `Session`, and a matching pair on `Settings` so a caller builds the same value for `Session::new` and for a later change.

**Tech Stack:** Rust 2024, tokio, the workspace as it is. No new dependency except where a task names one.

**Spec:** featherbittorrent `docs/superpowers/specs/2026-11-25-settings-and-proxy-design.md`, section 8 (rounds 2 to 4) and section 9 ("Round 3's toggles reuse it"). The owner approved the engine work these rounds need on 2026-11-29. The app side is featherbittorrent `docs/superpowers/plans/2026-11-29-settings-rounds-2-4.md`.

## Global Constraints

- Everything in this repo's `CLAUDE.md` holds (lints, `#![forbid(unsafe_code)]`, Conventional Commits with the crate as scope, no attribution trailers or session links).
- Additive only: no public item is removed or renamed, no default changes. A `Settings` built as before behaves as before. New public structs are `#[non_exhaustive]` and come with a `new(...)` constructor, because a caller in another crate cannot write a literal.
- After a task moves a field to runtime state, no code path reads that field from `shared.settings` again. Each task's last step greps for it.
- Tests never contact the internet: DHT, LSD, UPnP, NAT-PMP off, listeners on `127.0.0.1:0`.
- A setter given the value already in effect does nothing (no rebuild, no disconnect).
- `CHANGELOG.md`: each task adds its line under `## [Unreleased]`.

## Order

One lane, in order: L1, L2, L3, L4, L5, L6. L3 and L4 touch the same network rebuild, so L4 starts from L3's merge.

## Review Focus

1. **A setter racing a torrent that is being added or removed.** Expected: the new torrent sees the new value; nothing panics or deadlocks. Test: L2 `connection_settings_changed_while_torrents_are_added`.
2. **Listen port already taken by another program.** Expected: the setter returns an error and the session keeps listening on the old port. Test: L3 `a_port_in_use_is_refused_and_the_old_one_keeps_listening`.
3. **A bind address that does not exist on this machine** (a VPN that is down). Expected: nothing connects, nothing falls back to the default route. Test: L4 `a_bind_address_that_is_gone_connects_nothing`.
4. **Lowering a connection limit below the number of peers connected now.** Expected: peers over the limit are closed within one tick; the torrent keeps working. Test: L2 `lowering_the_global_limit_closes_the_extra_peers`.
5. **Full allocation on a disk without the space.** Expected: the torrent goes to its error state with the disk's message, as a failed write does today; no partial panic. Test: L5 `full_allocation_that_fails_puts_the_torrent_in_error` (a `Storage` double that refuses).

---

### Task L1: Seeding limits at runtime

**Files:**
- Modify: `crates/fbt-session/src/settings.rs`, `crates/fbt-session/src/session.rs`, `crates/fbt-session/src/torrent/actor.rs` (`check_seed_limits`, about line 1058), `crates/fbt/src/lib.rs` (re-export)
- Test: `crates/fbt-session/tests/seed_limits_runtime.rs`

**Interfaces:**
- Produces:
```rust
#[non_exhaustive] #[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct SeedLimits { pub ratio: Option<f64>, pub time: Option<Duration> }
impl SeedLimits { pub fn new(ratio: Option<f64>, time: Option<Duration>) -> Self }
impl Settings { pub fn seed_limits(&self) -> SeedLimits; pub fn set_seed_limits(&mut self, limits: SeedLimits); }
impl Session {
    pub fn set_seed_limits(&self, limits: SeedLimits) -> Result<(), SessionError>; // InvalidSettings: ratio not finite or < 0
    pub fn seed_limits(&self) -> SeedLimits;
}
```
- Behaviour: the new limits are used from the next status tick. A torrent the old limit already stopped stays stopped. What happens when a limit is reached is unchanged (pause, auto-managed off, `Event::SeedLimitReached`).

- [ ] **Step 1: Write the failing tests** in `seed_limits_runtime.rs`, each on two loopback sessions (a seeder and a leecher, as `tests/seed_limits.rs` or the nearest existing seeding test sets up):
  - `a_ratio_limit_set_at_runtime_stops_a_seeding_torrent`: start with no limit, let the seeder upload, `set_seed_limits(SeedLimits::new(Some(0.0), None))`, expect `Event::SeedLimitReached` for that torrent within 15 s and `status().paused`.
  - `clearing_the_limits_at_runtime_stops_the_check`: start with `Settings::set_seed_limits(SeedLimits::new(Some(1000.0), None))`, clear it at runtime, set a time limit of 0 s on a second session to prove the event still arrives there; on the first, no `SeedLimitReached` for 12 s.
  - `an_invalid_runtime_seed_limit_is_refused`: `Some(f64::NAN)` and `Some(-1.0)` give `SessionError::InvalidSettings`; `seed_limits()` still returns the old value.
  - `seed_limits_reads_back_what_was_set`.
- [ ] **Step 2: Run** `cargo test -p fbt-session --test seed_limits_runtime`. Expected: does not compile (`SeedLimits` missing).
- [ ] **Step 3: Implement.** Hold the limits in `Shared` like `queue`; `Session::new` fills them from `settings.seed_limits()`; `check_seed_limits` reads the runtime value.
- [ ] **Step 4: Run** the test file, then `cargo test -p fbt-session`. Expected: PASS.
- [ ] **Step 5: Grep** `rg 'settings\.seed_(ratio|time)_limit' crates/fbt-session/src` and confirm the only hits are in `settings.rs` and `Session::new`.
- [ ] **Step 6: Commit** `feat(session): seeding limits can change on a running session`.

### Task L2: Connection limits, encryption and PEX at runtime

**Files:**
- Modify: `crates/fbt-session/src/settings.rs`, `session.rs`, the peer admission and dial code that reads `max_peers_global`, `max_peers_per_torrent`, `encryption`, `pex_enabled`; `crates/fbt/src/lib.rs`
- Test: `crates/fbt-session/tests/connection_settings_runtime.rs`

**Interfaces:**
- Produces:
```rust
#[non_exhaustive] #[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ConnectionSettings { pub max_peers_global: usize, pub max_peers_per_torrent: usize,
    pub encryption: EncryptionPolicy, pub pex_enabled: bool }
impl ConnectionSettings { pub fn new(max_peers_global: usize, max_peers_per_torrent: usize,
    encryption: EncryptionPolicy, pex_enabled: bool) -> Self }
impl Settings { pub fn connection(&self) -> ConnectionSettings; pub fn set_connection(&mut self, c: ConnectionSettings); }
impl Session {
    pub async fn set_connection_settings(&self, c: ConnectionSettings) -> Result<(), SessionError>;
    pub fn connection_settings(&self) -> ConnectionSettings;
}
#[non_exhaustive] enum DisconnectReason { ..., SettingsChanged }   // new variant
```
- Behaviour:
  - Validation as `Settings` validates the same fields today (`InvalidSettings`).
  - Limits: new connections are admitted against the new numbers at once. Peers over a lowered limit are closed with `DisconnectReason::SettingsChanged` before the setter returns; which peers is the builder's choice, but never the only seed of a downloading torrent while a non-seed could be closed instead.
  - Encryption: used for every handshake started after the setter returns. Moving to `Forced` closes peers connected in plain text; moving to `Disabled` closes encrypted peers. Moving to `Preferred` closes nobody.
  - PEX off: no PEX message is sent and received ones are ignored, on existing connections too. PEX on: sending resumes on the next PEX interval.

- [ ] **Step 1: Write the failing tests:**
  - `lowering_the_global_limit_closes_the_extra_peers`: one seeder session with a torrent, four leecher sessions connected; set `max_peers_global` 2; expect two `PeerDisconnected` with `SettingsChanged` and `status().num_peers == 2` within 5 s.
  - `raising_the_limit_admits_new_peers`: start at 1, a second leecher is refused; raise to 2; it connects.
  - `forcing_encryption_closes_plain_text_peers`: two connected sessions, both on `Disabled`; one side changes to `Forced`; the peer is closed with `SettingsChanged` and does not come back.
  - `turning_pex_off_stops_peer_exchange`: three sessions A, B, C; A knows B and C, B and C do not know each other; with A's PEX off for 2 PEX intervals (shorten the interval through the existing test knob), B never connects to C; turn it on, B connects to C.
  - `connection_settings_changed_while_torrents_are_added`: 50 alternating `add_torrent` and `set_connection_settings` calls from two tasks finish without error inside 20 s.
  - `connection_settings_reads_back_what_was_set`, `an_invalid_connection_setting_is_refused` (`max_peers_global` 0).
- [ ] **Step 2: Run** `cargo test -p fbt-session --test connection_settings_runtime`. Expected: does not compile.
- [ ] **Step 3: Implement**, state in `Shared` like `queue`.
- [ ] **Step 4: Run** the test file and `cargo test -p fbt-session`. Expected: PASS.
- [ ] **Step 5: Grep** `rg 'settings\.(max_peers_global|max_peers_per_torrent|encryption|pex_enabled)' crates/fbt-session/src`; only `settings.rs` and `Session::new` remain.
- [ ] **Step 6: Commit** `feat(session): connection limits, encryption and PEX can change on a running session`.

### Task L3: Listen addresses at runtime

**Files:**
- Modify: `crates/fbt-session/src/settings.rs` (`NetworkSettings`, `Settings::network`, `Settings::set_network`), `session.rs` (`set_network_settings`, about line 1168, and the rebuild it runs), `net.rs`
- Test: `crates/fbt-session/tests/listen_runtime.rs`

**Interfaces:**
- Produces: `NetworkSettings` gains `pub listen_addrs: Vec<SocketAddr>`. `Settings::network()` fills it from `Settings::listen_addrs`; `set_network` writes it back. `Session::network_settings()` returns the addresses asked for; `local_addrs()` returns the ones bound.
- Behaviour: when `listen_addrs` differs from the value in effect, `set_network_settings` binds the new sockets first. If any bind fails it returns `Err` (the same `SessionError` variant `Session::new` gives for a failed bind) and the session keeps running on the old sockets, unchanged. On success the old sockets close, port mappings (UPnP, NAT-PMP) move to the new port, and every torrent re-announces with it. Connected peers stay connected. A port of 0 picks a free port, as at start.

- [ ] **Step 1: Write the failing tests:**
  - `the_listen_port_changes_at_runtime_and_peers_connect_on_the_new_one`: session A listens on `127.0.0.1:0`; change to another `127.0.0.1:0`; `local_addrs()` differs; session B connects to the new address and downloads; a connect to the old address is refused.
  - `a_port_in_use_is_refused_and_the_old_one_keeps_listening`: bind a `TcpListener` and a `UdpSocket` on a loopback port in the test, ask the session for that port; expect `Err`; `local_addrs()` unchanged; a peer still connects on the old address.
  - `connected_peers_survive_a_port_change`: no `PeerDisconnected` during the change.
  - `unchanged_listen_addrs_do_not_rebind`: same `NetworkSettings` twice; `local_addrs()` identical (same OS-chosen port).
- [ ] **Step 2: Run** `cargo test -p fbt-session --test listen_runtime`. Expected: does not compile.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** the test file, `cargo test -p fbt-session`, and the existing proxy runtime tests by name. Expected: PASS.
- [ ] **Step 5: Commit** `feat(session): the listen addresses can change on a running session`.

### Task L4: Bind to local addresses

**Files:**
- Modify: `crates/fbt-session/src/settings.rs`, `session.rs`; `crates/fbt-net/src/proxy/mod.rs` and `proxy/dial.rs` (the `TcpStream::connect` calls, about lines 298 and 72); the HTTP tracker and web-seed connectors in `crates/fbt-tracker` and `fbt-session`
- Test: `crates/fbt-session/tests/bind_runtime.rs`

**Interfaces:**
- Produces: `NetworkSettings` and `Settings` gain `pub bind: Option<Vec<IpAddr>>`.
  - `None` (default): today's behaviour.
  - `Some(addrs)`: every outgoing TCP connection (peers, HTTP and HTTPS trackers, web seeds, and the connection to a proxy) is made from a socket bound to the address in `addrs` of the destination's family. A family with no address in `addrs` is not dialled at all. Every `listen_addrs` entry must use an address in `addrs` (`InvalidSettings` otherwise; a wildcard address is refused), so uTP, the DHT and UDP trackers, which send from the listen sockets, leave from those addresses too. `listen_addrs` may be empty when `bind` is `Some`.
  - `Some(vec![])`: nothing is dialled and nothing listens.
  - With `Some`, `NetworkSettings::effective()` reports LSD, UPnP and NAT-PMP off, as it does for `proxy_only`: they use the default interface.
  - Name resolution uses the system resolver and is not bound; the doc comment says so.
- Mechanism: `tokio::net::TcpSocket::new_v4/new_v6`, `bind(SocketAddr::new(addr, 0))`, `connect(dest)`. A failed `bind` is a failed connection; there is no retry without it.

- [ ] **Step 1: Write the failing tests:**
  - `a_bind_address_that_is_gone_connects_nothing`: seeder on loopback counting accepted connections; leecher with `bind: Some(vec!["192.0.2.1".parse()?])` and `listen_addrs` empty, given the seeder as a peer and an HTTP tracker on loopback that counts requests; after 10 s both counters are 0, and `fbt_core::audit::capture` (the outbound audit hook `tests/no_bypass.rs` uses) recorded no outbound socket operation to the seeder or the tracker.
  - `an_empty_bind_list_connects_nothing`: the same with `Some(vec![])`.
  - `bound_to_loopback_the_torrent_downloads`: `bind: Some(vec![127.0.0.1])`, `listen_addrs` `127.0.0.1:0`; the download completes.
  - `a_family_without_a_bind_address_is_not_dialled`: bind has only an IPv4 address; a peer given as `[::1]:port` (a listener the test owns) gets no connection.
  - `a_wildcard_listen_address_is_refused_while_bound`: `InvalidSettings` from `Session::new` and from `set_network_settings`.
  - `binding_set_at_runtime_closes_the_old_connections`: start unbound and connected, set `Some(vec![192.0.2.1])`; the peer is closed with `NetworkChanged` and does not reconnect.
  - `#[cfg(target_os = "linux")] connections_leave_from_the_bound_address`: bind `127.0.0.2`; the seeder sees the peer's source address `127.0.0.2`.
- [ ] **Step 2: Run** `cargo test -p fbt-session --test bind_runtime`. Expected: does not compile.
- [ ] **Step 3: Implement.** One helper in `fbt-net` that every TCP dial goes through; the trackers' HTTP connector uses it too.
- [ ] **Step 4: Grep** `rg 'TcpStream::connect' crates --glob '!**/tests/**'`: no hit outside that helper.
- [ ] **Step 5: Run** the test file, `cargo test --workspace` and `bash dev/check-outbound.sh`. Expected: PASS.
- [ ] **Step 6: Commit** `feat(session): outgoing connections can be bound to local addresses`.

### Task L5: Disk settings: cache size at runtime, full allocation, recheck on completion

**Files:**
- Modify: `crates/fbt-session/src/settings.rs`, `session.rs`, the disk cache, `storage/fs.rs` (file creation, about lines 214 and 538), `torrent/actor.rs` (completion)
- Test: `crates/fbt-session/tests/disk_settings_runtime.rs`

**Interfaces:**
- Produces:
```rust
#[non_exhaustive] #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum AllocationMode { #[default] Sparse, Full }
#[non_exhaustive] #[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DiskSettings { pub cache_size: u64, pub allocation: AllocationMode, pub recheck_on_completion: bool }
impl DiskSettings { pub fn new(cache_size: u64, allocation: AllocationMode, recheck_on_completion: bool) -> Self }
impl Settings { pub fn disk(&self) -> DiskSettings; pub fn set_disk(&mut self, d: DiskSettings); }
// Settings gains the fields `allocation: AllocationMode` (default Sparse) and `recheck_on_completion: bool` (default false).
impl Session {
    pub async fn set_disk_settings(&self, d: DiskSettings) -> Result<(), SessionError>;
    pub fn disk_settings(&self) -> DiskSettings;
}
```
- Behaviour:
  - `cache_size`: a smaller cache flushes down to the new size before the setter returns; 0 is write-through, as today.
  - `allocation`: used for torrents added after the change. `Full`: each wanted file is given its full length on disk when the torrent's storage is created. Mechanism: Linux and Android `rustix::fs::fallocate` with empty flags; Windows `File::set_len` on a file not marked sparse; elsewhere write zeros in 1 MiB blocks off the async threads. A failure puts the torrent in its error state with the OS message. Skipped files are not allocated.
  - `recheck_on_completion`: when the last wanted piece of a download passes its hash, the torrent runs a full check (state `Checking`) before it becomes a seed; `Event::TorrentFinished` fires once, after the check passes. Pieces that fail are downloaded again. A torrent added already complete is not rechecked by this.

- [ ] **Step 1: Write the failing tests:**
  - `shrinking_the_cache_at_runtime_flushes_it`: fill the cache during a download, set `cache_size` 0, `cache_stats()` shows nothing held after the setter returns, and the download still completes with the right data.
  - `#[cfg(unix)] full_allocation_reserves_the_file_at_add`: add a 4 MiB torrent with `Full`; before any piece arrives `metadata.blocks() * 512 >= 4 MiB` and `len() == 4 MiB`. With `Sparse` (the control) `blocks() * 512 < 4 MiB`.
  - `allocation_applies_to_torrents_added_after_the_change`.
  - `full_allocation_that_fails_puts_the_torrent_in_error`: a `Storage` double, or a read-only directory, whose allocation fails.
  - `recheck_on_completion_checks_before_finishing`: collect events of a download with the switch on; `Checking` state is seen after the last piece and before `TorrentFinished`; `TorrentFinished` arrives exactly once.
  - `recheck_that_finds_a_bad_piece_downloads_it_again`: a `Storage` double that corrupts one piece on the first read-back; the torrent still finishes, with one more piece downloaded than the torrent has.
  - `disk_settings_reads_back_what_was_set`.
- [ ] **Step 2: Run** `cargo test -p fbt-session --test disk_settings_runtime`. Expected: does not compile.
- [ ] **Step 3: Implement.** `rustix` joins `[workspace.dependencies]` only if it is not already there; `cargo deny --all-features check` and `bash dev/check-pure-rust.sh` must still pass.
- [ ] **Step 4: Run** the test file and `cargo test --workspace`. Expected: PASS.
- [ ] **Step 5: Grep** `rg 'settings\.cache_size' crates/fbt-session/src`; only `settings.rs` and `Session::new` remain.
- [ ] **Step 6: Commit** `feat(session): disk cache size at runtime, full allocation and recheck on completion`.

### Task L6: Docs for 0.14.0

**Files:**
- Modify: `CHANGELOG.md`, `README.md` and the guide under `docs/` that lists what can change at runtime; `crates/fbt-api` only where a `match` on a type this plan extended stops compiling

- [ ] **Step 1:** In the runtime-settings docs, add one table: setting, setter, what happens to live connections (taken from each task's Behaviour block). Check every Unreleased changelog line of L1 to L5 says what a caller can now do.
- [ ] **Step 2: Run** `cargo fmt --all --check`, `cargo clippy --workspace --all-targets --all-features -- -D warnings`, `cargo test --workspace`, `RUSTDOCFLAGS=-Dwarnings cargo doc --workspace --no-deps`, `cargo deny --all-features check`, `bash dev/check-pure-rust.sh`, `bash dev/check-outbound.sh`. Expected: all pass.
- [ ] **Step 3: Commit** `docs: what can change on a running session`.

The release (branch `release/0.14.0` with the version bump, tag `v0.14.0`, merge back) is the controller's, following the repo's Gitflow.
