# fbt-lib

[![Coverage](https://img.shields.io/endpoint?url=https%3A%2F%2Ffeatherbitplatform.github.io%2Ffbt-lib%2Fcoverage%2Fbadge.json)](https://featherbitplatform.github.io/fbt-lib/coverage/html/)

A BitTorrent library written from scratch in pure Rust, with an async API on tokio. It aims for the feature breadth of libtorrent and is the engine of [featherbittorrent](https://github.com/featherbitplatform/featherbittorrent). It has no UI of its own and runs on macOS, Linux and Windows.

**Status:** pre-release. The API still changes between minor versions, and nothing is published to crates.io yet. See the [changelog](CHANGELOG.md) for what each version brought.

## What it does

- **Torrents:** BitTorrent v1, v2 and hybrid (BEP 52), magnet links, and creating `.torrent` files.
- **Finding peers:** HTTP(S) and UDP trackers, the Mainline DHT, peer exchange and local service discovery.
- **Transport:** TCP and uTP on one port, IPv4 and IPv6, MSE/PE encryption, UPnP and NAT-PMP/PCP port mapping, holepunch.
- **Streaming:** a seekable reader over a file that is still downloading; the pieces it needs next are fetched first.
- **Running a client:** rate limits, queueing, seed limits, resume data, moving and renaming storage, IP filter and smart ban, web seeds, SOCKS5 and HTTP proxies. Most settings change on a running session. The library writes no state files: resume data and session state are bytes that your program stores.
- **HTTP API:** `fbt-api` serves torrent control, events and byte-range file streaming over HTTP/JSON, with an OpenAPI document.
- **Safety:** no `unsafe`. Input from peers, trackers, proxies, web seeds and `.torrent` files is treated as hostile and bounded, and remote strings are made safe to display.

The complete list, with the BEP numbers, is in [Features](docs/features.md).

## Getting started

Add the facade crate as a git dependency, pinned to a release tag:

```toml
[dependencies]
fbt = { git = "https://github.com/featherbitplatform/fbt-lib", tag = "v0.15.2" }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

Download a torrent and wait for it to finish:

```rust
use fbt::{AddTorrent, Event, EventMask, Metainfo, Session, Settings, TorrentState};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let bytes = std::fs::read("example.torrent")?;
    let metainfo = Metainfo::from_bytes(&bytes)?;

    let session = Session::new(Settings::default()).await?;
    let mut events = session.subscribe(EventMask::STATUS);
    let torrent = session
        .add_torrent(AddTorrent::new(metainfo, "downloads".into()))
        .await?;

    // Already complete data goes straight to Seeding without
    // TorrentFinished; a storage error ends in Error.
    while let Some(event) = events.recv().await {
        match event {
            Event::TorrentFinished { .. }
            | Event::StateChanged {
                state: TorrentState::Seeding | TorrentState::Error,
                ..
            } => break,
            _ => {}
        }
    }
    println!("{:.1}% done", torrent.status().progress * 100.0);
    session.shutdown().await;
    Ok(())
}
```

Good to know before you run it: `Settings::default()` turns on the DHT (bootstrapped from public routers), local service discovery, UPnP and NAT-PMP, so it is not quiet on your network. [Networking](docs/networking.md) lists the switch for each.

## Documentation

| Guide | What is in it |
|---|---|
| [Features](docs/features.md) | Everything the library implements, with the BEP numbers |
| [Using fbt](docs/usage.md) | Magnet links, streaming, rate limits and the cache, resume data, queueing, feature flags |
| [Runtime settings](docs/runtime-settings.md) | What can change on a running session, and what each change does to live connections |
| [Networking](docs/networking.md) | Proxies, IP filter and bans, web seeds, LAN traffic, DHT and encryption defaults |
| [fbt-example](docs/example-cli.md) | The small command-line downloader, seeder and streamer built on the library |
| [Known limitations](docs/known-limitations.md) | What misses its target or behaves in a way you might not expect |
| [Development](docs/development.md) | Build, test, coverage, benchmarks, interop tests, fuzzing, security scans |
| [Design](docs/superpowers/specs/2026-11-10-fbt-lib-design.md) | The binding design document |

## Crates

`fbt` is the one to depend on: it re-exports the public API of the session, metainfo, tracker, bencode and core crates. `fbt-api` is a separate crate you add when you want the HTTP API.

| Crate | Role |
|---|---|
| `fbt` | Public facade |
| `fbt-api` | HTTP/JSON API over a session |
| `fbt-session` | The engine: peers, pieces, storage |
| `fbt-dht`, `fbt-tracker` | Mainline DHT node; HTTP and UDP tracker clients |
| `fbt-utp`, `fbt-net`, `fbt-wire` | uTP, the shared UDP socket with port mapping and proxy clients, the peer wire protocol |
| `fbt-metainfo`, `fbt-bencode`, `fbt-core` | `.torrent` files and magnets, bencode, shared types |
| `fbt-example` | Example command-line program |

## Known limitations, in short

- uTP is slower and costs more CPU than its targets (about 579 Mbit/s on loopback against a target of 1000); TCP is unaffected.
- An idle torrent refreshes its rates and seed-limit checks every 5 seconds, not twice a second.
- `bind` sets source addresses only: it does not bind an interface or name resolution.

The full list is in [Known limitations](docs/known-limitations.md).

## Build and test

```
cargo build --workspace
cargo test --workspace
```

The rest of the gate, and everything else for contributors, is in [Development](docs/development.md).

## License

Apache-2.0, see [LICENSE](LICENSE) and [NOTICE](NOTICE).
