# fbt-example

`fbt-example` is a small command-line downloader and seeder built on the same API. The CLI prints tracker replies and errors.

## download

`fbt-example download <torrent-or-magnet> --out DIR` takes a `.torrent` file or a `magnet:` link.

- `--encryption forced|preferred|disabled`
- `--dht-bootstrap HOST:PORT`
- `--no-dht` and `--no-pex`
- `--transport tcp|utp|both`
- `--listen ADDR`
- `--download-limit` and `--upload-limit`
- `--cache-mb`
- `--lsd` and `--nat` (both off in the CLI)
- `--resume PATH` (loads the resume data when the file exists, and writes it on exit after pausing; it prints `resume: trusted (<n> pieces)` or `resume: checking`)
- `--stop-at PERCENT` (pause, save, shut down and exit once that much is done)
- `--web-seed URL` (repeatable)
- `--proxy socks5://[user:pass@]host:port` or `http://[user:pass@]host:port`
- `--api ADDR --api-token TOKEN` to serve the HTTP API (`fbt-api`) next to the transfer

## seed

`fbt-example seed <torrent> --data DIR` seeds a torrent whose data is already on disk.

- `--data DIR` (the directory holding the torrent's files)
- `--port N` (TCP port to listen on; default 6881, 0 picks a free one)
- `--seed-for SECS` (stop after this many seconds; default: until Ctrl-C)
- `--proxy socks5://[user:pass@]host:port` or `http://[user:pass@]host:port`
- `--api ADDR --api-token TOKEN` to serve the HTTP API (`fbt-api`) next to the transfer

## stream

`fbt-example stream <torrent> --file N --out DIR` streams file `N` to stdout or a file while it downloads, fetching only what is read plus the read-ahead window.

- `--seek`
- `--length`
- `--bitrate`
- `--peer`
- `--proxy socks5://[user:pass@]host:port` or `http://[user:pass@]host:port`

## dht-node

`fbt-example dht-node` runs a bare DHT node.
