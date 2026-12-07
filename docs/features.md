# Features

What the library implements, from the wire protocol and the DHT to the HTTP/JSON API.

- BitTorrent v1, v2 and hybrid torrents (BEP 52): Merkle-tree verification, hash requests and serving, piece layers fetched from peers while the download runs (`TorrentStatus::layers_missing` counts what is still out), hybrids announced under both info hashes, `btmh` magnets; creating v1, v2 and hybrid `.torrent` files (`CreateTorrent`)
- HTTP(S) and UDP trackers, verified storage, piece picking and a tokio session with an event stream
- Mainline DHT (BEP 5, BEP 42 node ids) in its own crate, `fbt-dht`
- Magnet links with metadata exchange from peers (BEP 9, BEP 10)
- MSE/PE message stream encryption: forced, preferred (the default) or disabled
- Peer exchange (BEP 11), off for private torrents
- uTP (BEP 29) with LEDBAT, tried first for outgoing connections with TCP as the fallback, on the same port number as TCP and shared with the DHT and UDP trackers; IPv4 and IPv6 listening
- Local service discovery (BEP 14), UPnP and NAT-PMP/PCP port mapping, and BEP 55 holepunch over uTP
- Global, per-torrent and per-peer-class rate limits; rate-based and seeding choker variants; BEP 21 upload-only and BEP 54 `lt_donthave`
- Bounded write-back cache that coalesces writes, and a queue for file checks
- Streaming while downloading: a seekable `FileReader` (tokio `AsyncRead` and `AsyncSeek`) whose position sets deadlines on a read-ahead window, fetched first from the fastest peers; seeks replace the window, and several readers can share a torrent
- Resume data and session state as bytes (the library writes no state files), trusted on restart without a recheck when the files are unchanged
- Queueing of auto-managed torrents (3 downloads and 5 seeds at once by default) and optional seed ratio and seed time limits
- Moving a torrent's storage and renaming its files; skipped files are never created (a part file holds their pieces' shared bytes); colliding paths are renamed
- SOCKS5 and HTTP `CONNECT` proxies for peers, web seeds, trackers and, through SOCKS5, the DHT and uTP
- IP filter, one connection per IP per torrent, and smart ban of peers that send bad blocks
- HTTP and HTTPS web seeds (BEP 19): a seed whose own address is public may not be redirected into the local network
- DHT scrape (BEP 33), `sample_infohashes` (BEP 51) and immutable and mutable items (BEP 44); tracker scrape
- `serde` for the public config structs (the `serde` feature)
- `fbt-api`: an HTTP/JSON API over a session (axum): torrent control, session settings, server-sent events, byte-range file streaming and an OpenAPI document, with bearer-token auth and allowed roots; mount its router or run `ApiServer`, which ends a connection whose client stopped reading (`ApiConfig::stream_idle_timeout`)
- Pure Rust, no `unsafe`; hostile peer, tracker, proxy, web seed, resume and `.torrent` input is bounded, and every remote string that reaches a user — names, tracker and web-seed messages, peer client names — is display-safe (`display_safe`, which drops control and format characters and caps the length)
