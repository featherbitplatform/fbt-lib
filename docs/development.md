# Development

Building, testing, benchmarking, interoperating and security-scanning the library.

## Build and test

```
cargo build --workspace
cargo test --workspace
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo fmt --all --check
cargo deny --all-features check

# Test coverage: runs the suite once with cargo-llvm-cov and writes an HTML report (target/coverage/html/)
# and a shields.io badge JSON (target/coverage/badge.json). Needs `cargo install cargo-llvm-cov --locked` and
# `rustup component add llvm-tools-preview`; CI publishes the report and the badge on GitHub Pages from main
bash dev/coverage.sh target/coverage
```

`bash dev/stress.sh <package> <test-binary-or---lib> <test-name> <runs>` runs one test over and over (4 at a time, each repetition killed together with everything it forked once it outlives `STRESS_TIMEOUT`) to reproduce an intermittent failure or prove one away; Unix only.

## Benchmarks

`bash dev/bench.sh` runs a loopback throughput and idle-torrent benchmark and appends a row to [benchmarks.md](benchmarks.md), which also records the targets and the method. It is not gated in CI.

## Interop and fuzzing

Live interop against qBittorrent-nox and Transmission through opentracker, plus magnet via DHT, forced encryption, PEX, uTP with qBittorrent, streaming with seeks from qBittorrent, LSD between two fbt containers, resume without recheck against qBittorrent, a web seed served by nginx, a download through a SOCKS5 proxy (Dante), and `fbt-example download --api` driven with curl (list, byte ranges, 401, 416, events) on isolated networks with their own DHT node (no public node and no router is contacted), needs Docker (details in [../dev/interop/README.md](../dev/interop/README.md)):

```
bash dev/interop/run.sh
```

Fuzzing needs nightly and `cargo install cargo-fuzz --locked`. Targets: `bencode`, `metainfo`, `wire_codec`, `handshake`, `http_announce`, `udp_announce`, `path`, `krpc`, `extension`, `mse`, `magnet`, `utp_packet`, `utp_conn`, `lsd`, `ssdp`, `upnp_xml`, `natpmp`, `resume`, `socks5`, `http_connect`, `scrape`, `web_seed_head`, `hash_proof`, `http_range`; seeds live in `fuzz/seeds/<target>/`.

```
mkdir -p fuzz/corpus/<target>
cargo +nightly fuzz run <target> fuzz/corpus/<target> fuzz/seeds/<target> -- -max_total_time=60
```

## Security scans

`bash dev/sast.sh` runs semgrep, cargo-deny, grype, gitleaks and a CycloneDX SBOM via Docker (one tool: `bash dev/sast.sh semgrep`). The same scans run in CI, and weekly on `main`. Tagged releases publish a CycloneDX SBOM with the GitHub release.
