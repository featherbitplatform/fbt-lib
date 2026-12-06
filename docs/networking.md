# Networking

How the session reaches the network: proxies, IP filtering and bans, web seeds, the traffic it puts on your LAN, and the DHT and encryption defaults.

## Proxies

`Settings::proxy` (`ProxyConfig`) sends peer connections, web seeds and trackers through a SOCKS5 or HTTP `CONNECT` proxy; `proxy_peers`, `proxy_trackers` and `proxy_hostnames` (all on) choose what goes through it, and listening is unchanged unless `proxy_only` is set. `ProxyConfig::proxy_only` keeps everything on the proxy: the three proxy switches are treated as on, incoming TCP and uTP, LSD, UPnP and NAT-PMP are off, and under an HTTP proxy the DHT and outgoing uTP too. The proxy, the network switches, the listen addresses and the bind addresses change at runtime with `Session::set_network_settings` (read back with `Session::network_settings`). The change rebuilds the network stack; with the listen addresses unchanged it binds the same ports. If the proxy changed, every connection of the old stack is closed with `DisconnectReason::NetworkChanged` (see [What can change on a running session](runtime-settings.md)). A session starts and keeps running whatever the proxy's health: `Session::proxy_state` (announced as `Event::ProxyStateChanged`) is `NotSet`, `Reachable`, `UdpNotRelayed`, `Unreachable` or `LoginRefused`, and an unreachable or login-refused proxy is re-probed with a backoff. The caveats:

- SOCKS5 proxies all UDP or none: with `proxy_peers` or `proxy_trackers`, outgoing uTP, the DHT and UDP trackers all go through one UDP ASSOCIATE. The session then listens on TCP only, the DHT runs over the relay's address family only (IPv4 in practice), and incoming uTP arrives only as the relay forwards it. With `proxy_peers` and `proxy_trackers` both off, the proxy carries none of it, and the session binds no UDP socket at all.
- A proxy that relays no UDP leaves the session with no UDP socket at all: an HTTP proxy, a SOCKS5 one with both `proxy_peers` and `proxy_trackers` off, or one that refuses UDP ASSOCIATE. A proxy that is unreachable or refuses the login does the same while it is down (the session keeps running either way). While the session has no UDP socket the DHT, uTP and UDP trackers do not run (whatever `dht_enabled` says), and UDP tracker announces fail. An HTTP proxy with `proxy_peers` also dials peers over TCP only.
- Many HTTP proxies refuse `CONNECT` to port 80, so plain-HTTP trackers may fail through them.
- The proxy's own host name is the one lookup a proxied session makes locally: UDP tracker host names go to a SOCKS5 relay by name (RFC 1928), and a DHT bootstrap host name is never resolved here (the DHT is built with `resolve_bootstrap_names` false under any proxy, so it bootstraps from IP literals, a saved state and the nodes it reaches). LSD, UPnP and NAT-PMP stay direct on the local network whatever the proxy is; `proxy_only` is the switch that turns them off.

## IP filter, bans and web seeds

`Session::set_ip_filter` installs an `IpFilter` (block and allow ranges, the last rule wins) for peers from every source, never for trackers, DHT nodes or the proxy. A torrent accepts one connection per IP address by default (`Settings::max_peers_per_ip`; loopback is exempt). Smart ban bans, for the rest of the session, the peer whose blocks made a piece fail its hash check, and never an honest co-contributor; bans live apart from the filter (`Session::banned_peers`). Blocked peers are reported as `Event::PeerBlocked`.

Web seeds (BEP 19) come from a torrent's `url-list`, a magnet's `ws` or `TorrentHandle::add_web_seed`, and are fetched with ranged HTTP(S) requests under the download limits and through the proxy. A failing seed backs off from 30 s to 30 minutes; a 4xx answer other than 408 and 429, or corrupt data, retires it (`Event::WebSeedError`). A seed whose own address is public may not be redirected into the local network (loopback, RFC 1918, IPv6 unique-local and link-local, CGNAT): the target is judged on the addresses its connection dials, not on the `Location` text, and a refusal retires the seed. A torrent whose `url-list` already names a private address is a LAN seed and keeps working, its redirects included — what is guarded is where a public seed sends us, not where a seed lives. Through a proxy that resolves names (`proxy_hostnames`) a host name is left to the proxy, which decides where it goes; only a target spelled as an address is judged.

## What goes on your LAN

`Settings::default()` is not quiet on the local network. Each feature has its own switch:

| Traffic | Setting |
|---|---|
| Local service discovery (BEP 14): announces of public torrents to a multicast group, at most every 5 minutes per torrent | `enable_lsd` |
| UPnP: SSDP `M-SEARCH` datagrams to 239.255.255.250:1900 (two search targets, three rounds per discovery), then HTTP and SOAP to the router that answered | `enable_upnp` |
| NAT-PMP and PCP datagrams to the default gateway only | `enable_natpmp` |

All three are on by default; set them to `false` to stay off the LAN. Private torrents are never announced by LSD.

## DHT and encryption defaults

`Settings::default()` turns the DHT on and bootstraps from the public routers in `DEFAULT_DHT_BOOTSTRAP` (`router.bittorrent.com`, `dht.transmissionbt.com`, `router.utorrent.com`). Override them with `dht_bootstrap_nodes` (`host:port` entries), or turn the DHT off with `dht_enabled = false`. The library keeps no state of its own: a client saves `Session::dht_state()` (an opaque blob) on shutdown and passes it back as `Settings::dht_state` next run for a fast start. Private torrents never use the DHT or PEX (`pex_enabled` switches PEX off for the rest).

`Settings::encryption` defaults to `EncryptionPolicy::Preferred`: outgoing connections open with an MSE handshake and may fall back to plain text. `Forced` refuses plain text, `Disabled` never encrypts.
