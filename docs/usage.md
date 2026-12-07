# Using fbt

The everyday API: adding torrents and magnet links, streaming while downloading, rate limits and the cache, resume data, queueing and seed limits, and the crate's feature flags.

## Download a torrent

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

## Magnet links

```rust
use fbt::{AddTorrent, Event, EventMask, Magnet, Session, Settings};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let magnet = Magnet::parse(
        "magnet:?xt=urn:btih:c12fe1c06bba254a9dc9f519b335aa7c1367a88a&dn=example",
    )?;
    let session = Session::new(Settings::default()).await?;
    let mut events = session.subscribe(EventMask::STATUS);
    let torrent = session
        .add_torrent(AddTorrent::magnet(magnet, "downloads".into()))
        .await?;
    while let Some(event) = events.recv().await {
        if let Event::MetadataReceived { .. } = event {
            break;
        }
    }
    println!("got metadata for {}", torrent.status().name);
    session.shutdown().await;
    Ok(())
}
```

## Streaming while downloading

```rust
use std::io::SeekFrom;
use fbt::{AddTorrent, Metainfo, Session, Settings};
use tokio::io::{AsyncReadExt, AsyncSeekExt};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let metainfo = Metainfo::from_bytes(&std::fs::read("example.torrent")?)?;
    let session = Session::new(Settings::default()).await?;
    let torrent = session
        .add_torrent(AddTorrent::new(metainfo, "downloads".into()))
        .await?;

    // A reader on file 0 of the torrent, which is still downloading.
    let mut file = torrent.open_file(0).await?;
    file.seek(SeekFrom::Start(1 << 20)).await?;
    tokio::io::copy(&mut file.take(1 << 20), &mut tokio::io::sink()).await?;
    session.shutdown().await;
    Ok(())
}
```

`TorrentHandle::open_file` returns a `FileReader`. A read of a piece that is not there yet waits, and returns only bytes that passed their piece's hash check. The reader's position sets deadlines on the pieces of its read-ahead window (`ReadAhead`: at least 16 MiB, or 10 s at the stream's bitrate when that is more; `Settings::read_ahead`, `TorrentHandle::open_file_with` and `FileReader::set_read_ahead` change it), and those pieces are fetched first from the fastest peers, whatever the file's priority. Seeking replaces the deadlines. A read fails only with a `StreamError` (torrent removed, session shut down, or torrent in error); there is no read timeout, so wrap reads in `tokio::time::timeout`.

## Rate limits and the cache

```rust
use fbt::{RateLimit, Session, Settings};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut settings = Settings::default();
    settings.rate_limit = RateLimit::new(2_000_000, 500_000);
    settings.cache_size = 128 * 1024 * 1024;
    let session = Session::new(settings).await?;
    // Limits can change while running; 0 means unlimited.
    session.set_rate_limit(RateLimit::new(0, 0));
    session.shutdown().await;
    Ok(())
}
```

`RateLimit::new(download, upload)` takes bytes per second. `Settings::cache_size` bounds the memory spent on dirty, clean and partial-piece bytes together; only verified bytes are served or written. Both change at runtime (see [What can change on a running session](runtime-settings.md)).

## Resume data and session state

```rust
use fbt::{AddTorrent, Metainfo, Session, SessionState, Settings};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let metainfo = Metainfo::from_bytes(&std::fs::read("example.torrent")?)?;
    let session = Session::new(Settings::default()).await?;
    let torrent = session
        .add_torrent(AddTorrent::new(metainfo, "downloads".into()))
        .await?;

    // One torrent: pause first, so nothing is written after the save.
    torrent.pause().await?;
    std::fs::write("example.resume", torrent.save_resume_data().await?)?;
    session.shutdown().await;

    // Next run: the saved pieces are trusted if the files are unchanged.
    let session = Session::new(Settings::default()).await?;
    let mut params = AddTorrent::from_resume(&std::fs::read("example.resume")?)?;
    params.paused = false; // it was saved paused
    let torrent = session.add_torrent(params).await?;
    println!("{} added", torrent.status().name);

    // The whole session: every torrent and the DHT state at shutdown.
    let (state, failed) = session.shutdown_and_save().await;
    for (info_hash, error) in failed {
        eprintln!("{info_hash} not saved: {error}");
    }
    std::fs::write("session.state", state.to_bytes())?;

    // Next run: one call restores them all.
    let state = SessionState::from_bytes(&std::fs::read("session.state")?)?;
    let (session, failed) = Session::restore(Settings::default(), &state).await?;
    for (index, error) in failed {
        eprintln!("torrent {index} not restored: {error}");
    }
    session.shutdown().await;
    Ok(())
}
```

The library writes no state files: resume data and the session state are bytes for the client to store. A resume file is trusted, and its pieces taken without a check, when every file holding a saved piece (and the part file, when it holds one) has the length and modification time, in whole seconds, it had at the save; otherwise the add runs a full check. `TorrentStatus::resume_trusted` says which happened. A file written after the save no longer matches, so save after `pause` or through `Session::shutdown_and_save`. Resume data is hostile input: bad data fails with a `ResumeError` naming the field.

## Queueing and seed limits

Torrents are auto-managed by default: in queue order, at most 3 downloads and 5 seeds run at once (500 in all), and the others wait as `TorrentState::Queued`. `Settings::queue` (`QueueSettings`) and `Session::set_queue_settings` change the limits; `TorrentHandle::set_queue_position` and `set_auto_managed` change one torrent. A torrent the user paused is never started by the queue. Seed limits (`Settings::seed_ratio_limit`, `seed_time_limit`) are off by default; reaching one pauses the torrent and emits `Event::SeedLimitReached`. They change at runtime with `Session::set_seed_limits` (see [What can change on a running session](runtime-settings.md)).

## Feature flags

Set on the `fbt` crate.

| Feature | Default | What it does |
|---|---|---|
| `tls` | yes | HTTPS trackers over rustls with the `ring` provider (needs a C toolchain to build) |
| `pure-rust` | no | HTTPS trackers over rustls with the pure-Rust RustCrypto provider: no C or assembly. Depend on `fbt` with `default-features = false, features = ["pure-rust"]`. The provider is a pre-release crate (`rustls-rustcrypto`), so expect churn |
| `serde` | no | `Serialize` and `Deserialize` for the public config structs and enums (`Settings`, `QueueSettings`, `ProxyConfig`, `TrackerConfig`, `RateLimit`, ...) and `IpFilter` (a list of `{ start, end, blocked }` rules); structs use `#[serde(default)]`, so a saved config missing newer fields still loads |

`bash dev/check-pure-rust.sh` verifies that the `pure-rust` build pulls in neither `ring` nor `cc` (nor any other C-building crate), through normal and build dependencies.
