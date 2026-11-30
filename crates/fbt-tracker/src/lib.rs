//! fbt-tracker: Tracker clients (HTTP and UDP).

#![forbid(unsafe_code)]
#![cfg_attr(
    not(test),
    deny(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::indexing_slicing,
        clippy::panic
    )
)]

mod connector;
mod http;
mod scrape;
mod tls;
mod types;
mod udp;
mod urlencode;

use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;

use fbt_core::udp::{DatagramHandler, DatagramSender};
use fbt_net::proxy::ProxyConfig;

pub use http::RedirectPolicy;
#[doc(hidden)]
pub use http::{RangePace, parse_content_range, parse_http_announce};
#[doc(hidden)]
pub use scrape::{parse_http_scrape, parse_udp_scrape};
pub use types::{
    AnnounceEvent, AnnounceRequest, AnnounceResponse, MAX_SCRAPE_HASHES, ScrapeInfo, TrackerConfig,
    TrackerError,
};
#[doc(hidden)]
pub use udp::parse_udp_announce;
pub use urlencode::url_encode_bytes;

/// A tracker client; cheap to clone.
#[derive(Debug, Clone)]
pub struct TrackerClient {
    inner: Arc<Inner>,
}

#[derive(Debug)]
struct Inner {
    http: http::HttpClient,
    udp: udp::UdpClient,
}

impl TrackerClient {
    /// Builds a client from `cfg`.
    pub fn new(cfg: TrackerConfig) -> Result<TrackerClient, TrackerError> {
        Ok(TrackerClient {
            inner: Arc::new(Inner {
                http: http::HttpClient::new(&cfg, None)?,
                udp: udp::UdpClient::new(&cfg),
            }),
        })
    }

    /// Like [`TrackerClient::new`], but UDP announces go out through the
    /// session's shared sockets `udp` (one per address family), so trackers
    /// see the listen port. Feed their replies to
    /// [`TrackerClient::udp_handler`]. A family without a shared socket binds
    /// its own.
    ///
    /// With a `proxy` (other than [`ProxyKind::None`](fbt_net::proxy::ProxyKind::None)):
    ///
    /// - HTTP(S) announces tunnel through it when `proxy_trackers` is set,
    ///   and fail with [`TrackerError::Proxy`] when the proxy does.
    /// - SOCKS5 (with `proxy_peers` or `proxy_trackers`): `udp` holds the one
    ///   relayed socket, and every UDP announce, of either family, goes
    ///   through it; no other socket is bound. A tracker URL whose host is
    ///   not an IP literal is sent to the relay by name (the SOCKS5 UDP
    ///   request header carries it) and is never looked up here; the reply is
    ///   matched by its transaction id whatever source the relay reports for
    ///   it. IP literals still go to the relay as addresses, and the
    ///   connection-id cache is keyed by the tracker as written.
    /// - HTTP with `proxy_trackers`: UDP announces fail with
    ///   [`TrackerError::ProxyUnsupported`].
    pub fn new_with(
        cfg: TrackerConfig,
        udp: Vec<Arc<dyn DatagramSender>>,
        proxy: Option<ProxyConfig>,
    ) -> Result<TrackerClient, TrackerError> {
        Ok(TrackerClient {
            inner: Arc::new(Inner {
                http: http::HttpClient::new(&cfg, proxy.as_ref())?,
                udp: udp::UdpClient::with_sockets(&cfg, udp, proxy.as_ref()),
            }),
        })
    }

    /// The handler for tracker replies arriving on the shared sockets.
    pub fn udp_handler(&self) -> Arc<dyn DatagramHandler> {
        self.inner.udp.handler()
    }

    /// Refuses every later HTTP lookup and dial on this client, including one a pooled
    /// connection still holds from before: the session calls it when it replaces the stack this
    /// client belongs to, because hyper-util finishes a losing connect in a task the session's
    /// own handles cannot abort (N3). A refused request fails with an IO error rather than
    /// reaching the network. New UDP requests are not refused: their sockets belong to the
    /// stack being torn down.
    ///
    /// A request already in flight on this client (an announce, a scrape or a web seed fetch,
    /// HTTP or UDP) stops too, its sockets dropped, and fails with an IO error of kind
    /// `NotConnected`: nothing of a replaced stack keeps sending once it is closed.
    pub fn close(&self) {
        self.inner.http.close();
    }

    /// Runs `fut` until it ends or [`close`](Self::close) is called, whichever is first.
    async fn unless_closed<T>(
        &self,
        fut: impl std::future::Future<Output = Result<T, TrackerError>>,
    ) -> Result<T, TrackerError> {
        match self.inner.http.closed().or_closed(fut).await {
            Some(r) => r,
            None => Err(TrackerError::Io(std::io::Error::new(
                std::io::ErrorKind::NotConnected,
                "the stack this request belongs to was replaced",
            ))),
        }
    }

    /// Whether [`close`](Self::close) was called on this client (or on a clone of it): every
    /// later HTTP lookup and dial is refused, so a caller that looks a host name up itself
    /// before fetching (fbt-session, judging a web seed's own origin) can refuse its own lookup
    /// on a replaced stack instead of resolving on one that is gone.
    pub fn is_closed(&self) -> bool {
        self.inner.http.is_closed()
    }

    /// Announces to `url`, dispatching on its scheme (`http`, `https`, `udp`).
    pub async fn announce(
        &self,
        url: &str,
        req: &AnnounceRequest,
    ) -> Result<AnnounceResponse, TrackerError> {
        let scheme = url
            .split_once("://")
            .map(|(s, _)| s.to_ascii_lowercase())
            .ok_or_else(|| TrackerError::InvalidUrl("missing scheme".to_owned()))?;
        self.unless_closed(async {
            match scheme.as_str() {
                "http" | "https" => self.inner.http.announce(url, req).await,
                "udp" => self.inner.udp.announce(url, req).await,
                other => Err(TrackerError::UnsupportedScheme(other.to_owned())),
            }
        })
        .await
    }

    /// Fetches the bytes `range` of `url` (a BEP 19 web seed's file) with
    /// a `Range: bytes=a-b` header, over the web seed client: through the
    /// proxy when it sets `proxy_peers`, with keep-alive and TLS as for
    /// announces, following at most 3 redirects (never from `https` to
    /// `http`) as `policy` allows. With `policy.allow_internal` false a
    /// redirect to an internal address is [`TrackerError::InternalRedirect`]
    /// and nothing is sent to it — judged on the addresses the connection
    /// dials, not on the text of the `Location` header (a host name whose
    /// answer changes between lookups is caught), and a lookup that fails or
    /// times out ends the request rather than allowing the target. The URL
    /// this is called with is never judged, only where it redirects to. A
    /// proxy that resolves names ([`ProxyConfig::proxy_hostnames`](fbt_net::proxy::ProxyConfig::proxy_hostnames))
    /// leaves names to the proxy, which decides where they go: there only a
    /// target spelled as an address is judged.
    ///
    /// The answer must be `206` with a `Content-Range` naming exactly the
    /// range, or `200` only when the range starts at 0 and the
    /// `Content-Length` is its length (the whole file); a range the server
    /// ignored is [`TrackerError::InvalidResponse`], a non-success status
    /// [`TrackerError::HttpStatus`]. At most `range.end - range.start`
    /// bytes of the body are kept, whatever `max_response_bytes` says: the
    /// first byte past them fails the request with
    /// [`TrackerError::ResponseTooLarge`] (the transport may have read a
    /// buffer's worth more off the socket, which is dropped), and a
    /// shorter body is [`TrackerError::InvalidResponse`]. `http_timeout`
    /// bounds each wait (for the response head, then for each piece of the
    /// body), not the whole transfer, so a slow but live server is not
    /// cut; past 30 s a body averaging less than 4 KiB/s fails with
    /// [`TrackerError::TooSlow`]. An empty
    /// range returns no bytes without a request.
    pub async fn fetch_range(
        &self,
        url: &str,
        range: Range<u64>,
        policy: RedirectPolicy,
    ) -> Result<Bytes, TrackerError> {
        self.unless_closed(self.inner.http.fetch_range(url, range, None, policy))
            .await
    }

    /// [`fetch_range`](Self::fetch_range) with the body paced by `pace`
    /// (a download rate limit): each read waits for it and is charged to
    /// it, and that waiting does not count against the minimum rate.
    #[doc(hidden)]
    pub async fn fetch_range_paced(
        &self,
        url: &str,
        range: Range<u64>,
        pace: &dyn RangePace,
        policy: RedirectPolicy,
    ) -> Result<Bytes, TrackerError> {
        self.unless_closed(self.inner.http.fetch_range(url, range, Some(pace), policy))
            .await
    }

    /// Scrapes `url` for `hashes` (BEP 48 over HTTP, BEP 15 action 2 over
    /// UDP), through the same transport, proxy included, as
    /// [`announce`](Self::announce).
    ///
    /// An HTTP URL is scraped when the last segment of its path starts
    /// with `announce` (replaced by `scrape`, the query kept), else this is
    /// [`TrackerError::ScrapeUnsupported`]. More than [`MAX_SCRAPE_HASHES`]
    /// hashes is [`TrackerError::TooManyHashes`], before any request. A UDP
    /// scrape shares the announces' connection ids. Hashes the tracker left
    /// out of its reply are left out of the result; no hashes, no request.
    pub async fn scrape(
        &self,
        url: &str,
        hashes: &[[u8; 20]],
    ) -> Result<Vec<ScrapeInfo>, TrackerError> {
        if hashes.len() > MAX_SCRAPE_HASHES {
            return Err(TrackerError::TooManyHashes);
        }
        let scheme = url
            .split_once("://")
            .map(|(s, _)| s.to_ascii_lowercase())
            .ok_or_else(|| TrackerError::InvalidUrl("missing scheme".to_owned()))?;
        self.unless_closed(async {
            match scheme.as_str() {
                "http" | "https" => {
                    let scrape = scrape::scrape_url(url)?;
                    if hashes.is_empty() {
                        return Ok(Vec::new());
                    }
                    self.inner.http.scrape(&scrape, hashes).await
                }
                "udp" if hashes.is_empty() => Ok(Vec::new()),
                "udp" => self.inner.udp.scrape(url, hashes).await,
                other => Err(TrackerError::UnsupportedScheme(other.to_owned())),
            }
        })
        .await
    }
}

#[cfg(test)]
mod tests;
