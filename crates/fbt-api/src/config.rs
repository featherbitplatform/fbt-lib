//! [`ApiConfig`], [`Auth`] and their validation.

use std::fmt;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use axum::http::{HeaderName, HeaderValue};

use crate::ApiError;
use crate::auth::Authenticator;
use crate::paths::Root;

/// The largest request body: a `.torrent` or resume upload (32 MiB). The
/// default of [`ApiConfig::max_body_bytes`].
pub const MAX_BODY_BYTES: usize = 32 << 20;

/// How the API authenticates its clients.
#[derive(Clone)]
#[non_exhaustive]
pub enum Auth {
    /// Every request but `GET /api/v1/openapi.json` and CORS preflights
    /// needs `Authorization: Bearer <token>`. The streaming and event URLs
    /// also take `?token=<token>`, since browser media elements and
    /// `EventSource` cannot send headers. The token must not be empty.
    Token(String),
    /// No authentication. Allowed only with a loopback
    /// [`bind`](ApiConfig::bind); requests whose `Host` is not
    /// `localhost`, `127.0.0.1` or `[::1]`, whose `Origin` is not in
    /// [`cors_origins`](ApiConfig::cors_origins), or whose peer address (as
    /// axum's `ConnectInfo`, which [`ApiServer`](crate::ApiServer) attaches
    /// to every request) is not loopback, get `403` (the guard against CSRF
    /// and DNS rebinding). A router mounted without that extension keeps the
    /// Host and Origin guard alone.
    Disabled,
    /// A pluggable authenticator: every request — `openapi.json` included,
    /// CORS preflights still answered by the CORS layer first — goes to
    /// [`authorize`](crate::Authenticator::authorize), which sees the method,
    /// matched path, headers, query token and peer address and allows it or
    /// answers with an [`AuthRejection`](crate::AuthRejection): `401`, `403`
    /// or `429`. A panicking authenticator gets its request a `500`; the
    /// server keeps serving. Allowed with any [`bind`](ApiConfig::bind): the
    /// authenticator decides what a valid client is. The check is synchronous
    /// on purpose — session tokens in memory; anything slower belongs in a
    /// login route of your own.
    Custom(Arc<dyn Authenticator>),
}

impl fmt::Debug for Auth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            // The token is a secret: never in logs.
            Auth::Token(_) => f.write_str("Token(<redacted>)"),
            Auth::Disabled => f.write_str("Disabled"),
            // Nothing of the authenticator's is ours to redact: its own
            // `Debug` decides what it shows.
            Auth::Custom(authenticator) => write!(f, "Custom({authenticator:?})"),
        }
    }
}

/// The API's configuration. Build it with [`ApiConfig::new`] and change
/// the public fields; [`router`](crate::router) and
/// [`ApiServer::start`](crate::ApiServer::start) validate it.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ApiConfig {
    /// The address [`ApiServer`](crate::ApiServer) listens on (and the one a
    /// client mounting [`router`](crate::router) promises to serve it on).
    /// Default `127.0.0.1:8090`.
    pub bind: SocketAddr,
    /// Authentication. Default `Auth::Token("")`, which validation refuses:
    /// a token must be set.
    pub auth: Auth,
    /// Origins allowed cross-origin requests (CORS), such as
    /// `http://localhost:5173`. Empty (the default) turns CORS off.
    pub cors_origins: Vec<String>,
    /// Response header names a cross-origin page may read in addition to
    /// the ones this crate always exposes (`Content-Range`, `Accept-Ranges`,
    /// `Content-Length`, `Content-Disposition`, `Retry-After`), for headers
    /// that routes merged through
    /// [`ApiServer::start_with`](crate::ApiServer::start_with) send. Has no
    /// effect while [`cors_origins`](Self::cors_origins) is empty; each
    /// entry must be a valid header name and `*` is refused. Default empty.
    pub cors_expose_headers: Vec<String>,
    /// When set, the directories every path a request names (save paths,
    /// move targets, creation sources) must be inside. Each must exist.
    /// A path must be absolute, free of `..` and written below a root (as
    /// given here, or in its canonical form); symlinks in it are resolved
    /// and must stay inside. The check is lexical before it touches the
    /// filesystem, so a path must be spelled like the root: a different
    /// letter case on case-insensitive filesystems (macOS, Windows) is
    /// refused with `403`. Default `None`: any path.
    pub allowed_roots: Option<Vec<PathBuf>>,
    /// The largest request body; larger ones get `413`. Default
    /// [`MAX_BODY_BYTES`].
    pub max_body_bytes: usize,
    /// File streams served at once; more get `503`. Default 32. A stalled
    /// client keeps its slot only until [`ApiServer`](crate::ApiServer) ends
    /// the connection — see [`stream_idle_timeout`].
    ///
    /// [`stream_idle_timeout`]: ApiConfig::stream_idle_timeout
    pub max_streams: usize,
    /// Event streams served at once; more get `503`. Default 16. A stalled
    /// client keeps its slot only until [`ApiServer`](crate::ApiServer) ends
    /// the connection — see [`stream_idle_timeout`].
    ///
    /// [`stream_idle_timeout`]: ApiConfig::stream_idle_timeout
    pub max_event_streams: usize,
    /// Connections [`ApiServer`](crate::ApiServer) serves at once,
    /// authenticated or not. It accepts no more until one closes: further
    /// clients wait in the listener's backlog instead of taking file
    /// descriptors from the session. Default 256; 0 counts as 1. A client
    /// mounting [`router`](crate::router) applies its own limit. Validation
    /// requires it to exceed [`max_streams`](Self::max_streams) plus
    /// [`max_event_streams`](Self::max_event_streams): every stream holder
    /// must leave room for a client that holds its connection without
    /// taking a stream, or the refusal an over-cap client gets could never
    /// be served.
    pub max_connections: usize,
    /// Stall timeout of connections [`ApiServer`](crate::ApiServer) serves:
    /// while a connection still owes bytes to the client and the kernel has
    /// accepted none for this long, the client has stopped reading and the
    /// whole connection is ended — the body it was serving goes with it,
    /// freeing its [`max_streams`](Self::max_streams) or
    /// [`max_event_streams`](Self::max_event_streams) permit and its reader,
    /// and the client sees a short read. Progress means write progress: a
    /// client that keeps draining bytes, however slowly, is never cut off;
    /// an idle keep-alive connection owes nothing and stays open; and a body
    /// merely waiting for pieces to write (a starved download) has nothing
    /// pending and is left alone too. A stalled SSE stream is caught the
    /// same way as a stalled file: only when bytes it cannot deliver pile
    /// up. [`Duration::ZERO`] turns the guard off. Routers mounted outside
    /// `ApiServer` get no stall protection at all — whoever serves them owns
    /// its writers, and only hang-ups free the caps. Default 10 minutes.
    pub stream_idle_timeout: Duration,
    /// How long a request body may take to arrive before its connection is
    /// ended. The clock starts when a handler begins reading the body, not
    /// when the request arrives. Each byte received pushes the deadline out
    /// by 1/[`body_min_rate`](Self::body_min_rate) seconds, so a client
    /// that keeps the average rate up, however it chunks, is never cut off.
    /// A client that sends headers and then dribbles the body (or never
    /// sends it) would otherwise hold its
    /// [`max_connections`](Self::max_connections) slot forever: the stall
    /// guard ([`stream_idle_timeout`](Self::stream_idle_timeout)) watches
    /// writes, and such a connection owes none.
    /// [`Duration::ZERO`] turns the guard off. Routers mounted outside
    /// [`ApiServer`](crate::ApiServer) get none of it: whoever serves them
    /// owns the request bodies. Default 20 seconds.
    pub body_read_timeout: Duration,
    /// The minimum average rate, in bytes per second, a request body must
    /// arrive at while [`body_read_timeout`](Self::body_read_timeout) is on:
    /// each byte received pushes the deadline out by `1 / body_min_rate`
    /// seconds. `0` means no extension: the body must then arrive whole
    /// within [`body_read_timeout`](Self::body_read_timeout). Routers
    /// mounted outside [`ApiServer`](crate::ApiServer) get none of it.
    /// Default 500.
    pub body_min_rate: u32,
}

impl Default for ApiConfig {
    fn default() -> Self {
        ApiConfig {
            bind: SocketAddr::from(([127, 0, 0, 1], 8090)),
            auth: Auth::Token(String::new()),
            cors_origins: Vec::new(),
            cors_expose_headers: Vec::new(),
            allowed_roots: None,
            max_body_bytes: MAX_BODY_BYTES,
            max_streams: 32,
            max_event_streams: 16,
            max_connections: 256,
            stream_idle_timeout: Duration::from_secs(600),
            body_read_timeout: Duration::from_secs(20),
            body_min_rate: 500,
        }
    }
}

impl ApiConfig {
    /// The defaults with bearer token `token`.
    pub fn new(token: impl Into<String>) -> Self {
        ApiConfig {
            auth: Auth::Token(token.into()),
            ..ApiConfig::default()
        }
    }

    /// Checks the config and computes what the router needs from it.
    pub(crate) fn validate(&self) -> Result<Validated, ApiError> {
        match &self.auth {
            Auth::Token(token) if token.is_empty() => return Err(ApiError::EmptyToken),
            Auth::Disabled if !is_loopback(self.bind.ip()) => {
                return Err(ApiError::InsecureBind);
            }
            // A non-empty token, a loopback `Disabled`, and `Custom` with any
            // bind — the authenticator decides what a valid client is.
            _ => {}
        }
        if self.max_connections <= self.max_streams.saturating_add(self.max_event_streams) {
            return Err(ApiError::InvalidLimits(
                self.max_connections,
                self.max_streams,
                self.max_event_streams,
            ));
        }
        let origins = self
            .cors_origins
            .iter()
            .map(|o| HeaderValue::from_str(o).map_err(|_| ApiError::InvalidOrigin))
            .collect::<Result<Vec<_>, _>>()?;
        // Checked whatever `cors_origins` holds: an entry that is not a
        // header name is a config error even while CORS is off.
        let expose = self
            .cors_expose_headers
            .iter()
            .map(|name| {
                // `HeaderName::from_bytes` takes `*` as a name; the
                // wildcard is refused here.
                if name == "*" {
                    return Err(ApiError::InvalidExposeHeader);
                }
                HeaderName::from_bytes(name.as_bytes()).map_err(|_| ApiError::InvalidExposeHeader)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let roots = match &self.allowed_roots {
            None => None,
            Some(roots) => Some(
                roots
                    .iter()
                    .map(|r| {
                        let canonical = r
                            .canonicalize()
                            .map_err(|_| ApiError::InvalidRoot(r.clone()))?;
                        Ok(Root {
                            given: r.clone(),
                            canonical,
                        })
                    })
                    .collect::<Result<Arc<[Root]>, ApiError>>()?,
            ),
        };
        Ok(Validated {
            origins,
            expose,
            roots,
        })
    }
}

/// What [`ApiConfig::validate`] computed.
pub(crate) struct Validated {
    /// [`ApiConfig::cors_origins`] as header values.
    pub(crate) origins: Vec<HeaderValue>,
    /// [`ApiConfig::cors_expose_headers`] as header names.
    pub(crate) expose: Vec<HeaderName>,
    /// [`ApiConfig::allowed_roots`], as given and canonicalised.
    pub(crate) roots: Option<Arc<[Root]>>,
}

/// A loopback address, IPv4-mapped IPv6 (`::ffff:127.0.0.0/104`) included.
pub(crate) fn is_loopback(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => v4.is_loopback(),
        IpAddr::V6(v6) => {
            v6.is_loopback() || v6.to_ipv4_mapped().is_some_and(|v4| v4.is_loopback())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auth_debug_hides_the_token() {
        let config = ApiConfig::new("s3cret");
        let shown = format!("{config:?}");
        assert!(!shown.contains("s3cret"), "{shown}");
        assert!(shown.contains("Token(<redacted>)"), "{shown}");
    }

    /// `Auth::Custom`'s `Debug` is the authenticator's own output wrapped in
    /// `Custom(..)`: fbt-api redacts nothing it does not own.
    #[test]
    fn custom_debug_redacts_nothing_it_does_not_own() {
        struct Show;

        impl fmt::Debug for Show {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("my-authenticator")
            }
        }

        impl crate::auth::Authenticator for Show {
            fn authorize(
                &self,
                _request: &crate::auth::AuthRequest<'_>,
            ) -> Result<(), crate::auth::AuthRejection> {
                Ok(())
            }
        }

        let auth = Auth::Custom(Arc::new(Show));
        assert_eq!(format!("{auth:?}"), "Custom(my-authenticator)");
    }

    #[test]
    fn loopback_addresses() {
        for ip in [
            "127.0.0.1",
            "127.1.2.3",
            "::1",
            "::ffff:127.0.0.1",
            "::ffff:127.255.0.1",
        ] {
            assert!(is_loopback(ip.parse().unwrap()), "{ip}");
        }
        for ip in [
            "0.0.0.0",
            "::",
            "10.0.0.1",
            "::ffff:10.0.0.1",
            "::127.0.0.1",
        ] {
            assert!(!is_loopback(ip.parse().unwrap()), "{ip}");
        }
    }
}
