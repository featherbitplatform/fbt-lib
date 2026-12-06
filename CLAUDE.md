# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

**fbt-lib**: a from-scratch, pure-Rust BitTorrent library with the feature breadth of libtorrent and an idiomatic async API. It is the engine for featherbittorrent (`../featherbittorrent`). Cargo workspace under `crates/`: `fbt-bencode`, `fbt-core`, `fbt-metainfo`, `fbt-wire`, `fbt-tracker`, `fbt-dht`, `fbt-utp`, `fbt-net`, `fbt-session`, `fbt` (public facade), `fbt-api` (HTTP/JSON API, the only crate with a server stack) and `fbt-example`.

Binding design: `docs/superpowers/specs/2026-11-10-fbt-lib-design.md`. Read it before any feature work; it records which decisions are the owner's and which are the builder's calls. Plans live next to it under `docs/superpowers/plans/`.

## Rules specific to this repo

- **From scratch.** Every BitTorrent component (bencode, metainfo, wire protocol, trackers, DHT, uTP, ...) is written here. No BitTorrent crates (librqbit, `mainline`, uTP crates, bencode crates such as `serde_bencode` or `bendy`). General-purpose crates (tokio, tracing, thiserror, sha1, ...) are fine.
- **No unsafe.** `#![forbid(unsafe_code)]` at the top of every crate; the workspace lint forbids it too.
- **Remote input never panics, hangs or allocates without bound.** Peers, trackers and `.torrent` bytes are hostile. `unwrap`, `expect`, indexing and `panic!` on remote-derived values are rejected; clippy denies them in non-test code of `fbt-bencode`, `fbt-metainfo`, `fbt-wire`, `fbt-tracker`, `fbt-dht`, `fbt-utp` and `fbt-net`.
- **`pure-rust` feature.** `cargo tree -e normal,build --no-default-features --features pure-rust -p fbt` (normal and build edges) must contain neither `ring` nor `cc` (nor `cmake`, `aws-lc*` or `*-sys` crates; `windows-sys` and `linux-raw-sys` are bindings only); the default build may need a C toolchain only for `ring`.
- **Naming other clients is allowed.** libtorrent, qBittorrent, Transmission and opentracker may be named in code, docs and commits.
- **Logging and errors:** `tracing` for logs (the library never installs a subscriber), `thiserror` for errors. Public enums and config structs of `fbt-session` and `fbt` are `#[non_exhaustive]`; config structs implement `Default`.
- **Dependencies** are declared once in the root `[workspace.dependencies]`; crates inherit them, never pin their own versions. All crates are `publish = false` for now.
- **Tests never contact the public internet, the public DHT, a real router or a real proxy.** `test_settings()` disables the DHT, LSD, UPnP and NAT-PMP; tests that need a DHT run their own nodes on loopback, NAT tests use the fakes in `crates/fbt-net/tests/support/`, proxy tests use the SOCKS5 and HTTP proxy fakes there (`fake_socks5.rs`, `fake_http_proxy.rs`), and web seed tests use the in-repo HTTP server `crates/fbt-session/tests/support/web_seed.rs`. A test that proves nothing goes direct reads the `fbt-core` outbound audit hook (`fbt_core::audit::capture`, which records the destination of every outbound socket op and every host name handed to the resolver, so a proxied dial is the proxy), `crates/fbt-session/tests/no_bypass.rs` being the one for a proxy-only session; `dev/check-outbound.sh` fails any source-level socket op that does not report to the hook. `Settings::default()` bootstraps from the public routers and turns LSD, UPnP and NAT-PMP on, so never build a session from it in a test.
- **Idle torrents tick slowly.** A torrent that is seeding or paused with nothing going on (no peers, open readers, deadline pieces, web seeds in use, running jobs or piece layers to merge or re-read — a layer fetch whose torrent has no peers does not count, it has no source to ask) publishes its status snapshot and runs its seed-limit checks every `Settings::idle_status_interval` (5 s) instead of every `status_interval`; a command, peer event or job result switches back at once. `test_settings()` pins the two to 50 ms so existing tests keep the fast cadence — only `crates/fbt-session/tests/idle.rs` asks for the slow tick, and a test that waits on an idle torrent's status through any other helper should not assume 5 s snapshots.
- **Cross-platform.** Builds and tests must pass on macOS, Linux and Windows.

## Conventions

- **Gitflow:** `main` holds tagged releases (`vX.Y.Z`) only; `develop` is the integration branch; work on `feature/<name>` off `develop`; `release/X.Y.Z` and `hotfix/<name>` as in the other featherbit repos.
- **Conventional Commits** with the crate as scope (`feat(bencode): ...`, `ci: ...`, `chore: ...`).
- **No attribution of any kind:** no `Co-Authored-By` trailer, no `Claude-Session` line or session link in commits, no "Generated with" footer or session link in PR bodies.
- **Semantic versioning.** The workspace version is bumped on the `release/X.Y.Z` branch of each release (it is `0.1.0` since that release).
- **Changelog:** `CHANGELOG.md` at the root (Keep a Changelog); user-visible changes go under `## [Unreleased]`.
- **CI gates:** `cargo fmt --check`, `cargo clippy --workspace --all-targets --all-features -- -D warnings`, `cargo test --workspace`, an MSRV check, `cargo doc` with warnings denied, plus the security scans in `.github/workflows/security.yml` (semgrep, cargo-deny, grype, gitleaks over the full history; also weekly on `main`). Their configs live at the repo root (`.semgrepignore`, `.gitleaks.toml`, `.grype.yaml`, `deny.toml`); every ignore carries a one-line reason.

## Commands

Run `source "$HOME/.cargo/env"` first if cargo is not on PATH.

```
# Full gate, as CI runs it (fmt is Linux-only in CI; deny is cargo-deny-action)
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace
cargo deny --all-features check
bash dev/check-pure-rust.sh   # pure-rust build has no ring, cc or other C-building crate

# Test coverage: runs the suite once with cargo-llvm-cov and writes an HTML report (target/coverage/html/)
# and a shields.io badge JSON (target/coverage/badge.json). Needs `cargo install cargo-llvm-cov --locked` and
# `rustup component add llvm-tools-preview`; CI publishes the report and the badge on GitHub Pages from main
bash dev/coverage.sh target/coverage

# Outbound audit gate: every outbound socket op in the engine crates reports to the fbt-core
# audit hook; CHECK_OUTBOUND_SKIP (comma-separated) skips crates not audited yet (none now)
bash dev/check-outbound.sh

# Reproduce and deflake an intermittent test (Unix only). Builds one test target through cargo's JSON,
# runs <test-name> <runs> times 4 at a time (STRESS_PARALLEL), kills a repetition past STRESS_TIMEOUT
# seconds along with everything it forked, prints `stress: N/N passed` and keeps every log in
# target/stress/. A filter that matches no test is a failure, not a pass.
bash dev/stress.sh fbt-session swarm rechoke_chokes_peer_that_lost_its_slot 100

# Release plumbing: tag check + changelog extraction (tested with fake refs)
bash dev/test-release-version.sh
bash dev/release-version.sh --notes   # the current version's CHANGELOG section

# Local security scans via Docker (semgrep, deny, grype, gitleaks, sbom)
bash dev/sast.sh              # everything
bash dev/sast.sh semgrep      # one tool

# Loopback throughput, streaming (front to back, then seeks) and idle-torrent benchmark; appends a row to docs/benchmarks.md
bash dev/bench.sh

# Live interop vs qBittorrent-nox and Transmission via opentracker, plus magnet via DHT, forced
# encryption, PEX, uTP with qBittorrent, streaming with seeks from qBittorrent, LSD between two
# fbt-example containers, resume without recheck, a web seed (nginx), a SOCKS5 proxy (Dante),
# v2 and hybrid torrents (creation hashes, hash requests, `btmh` magnets), and the HTTP API (`api`), on isolated
# networks with our own dht-node (Docker; see dev/interop/README.md)
bash dev/interop/run.sh

# Fuzzing (nightly + `cargo install cargo-fuzz --locked`); targets: bencode metainfo wire_codec
# handshake http_announce udp_announce path krpc extension mse magnet utp_packet utp_conn lsd ssdp
# upnp_xml natpmp resume socks5 http_connect scrape web_seed_head hash_proof http_range. Seeds live in fuzz/seeds/<target>/.
mkdir -p fuzz/corpus/<target>
cargo +nightly fuzz run <target> fuzz/corpus/<target> fuzz/seeds/<target> -- -max_total_time=60
```
