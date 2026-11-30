//! fbt-net: the shared UDP socket, local service discovery, port mapping
//! (UPnP IGD, PCP and NAT-PMP), proxy clients (SOCKS5, HTTP CONNECT), the IP
//! filter, address classification and the one outgoing TCP dial
//! ([`tcp::connect`]), which can bind to local addresses.
//!
//! Everything here receives bytes from untrusted hosts: no panics, no
//! unbounded allocation.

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

pub mod addr;
pub mod demux;
pub mod gateway;
pub mod ipfilter;
pub mod lsd;
pub mod natpmp;
pub mod portmap;
pub mod proxy;
pub mod tcp;
pub mod upnp;

pub use natpmp::{MapMethod, MapProtocol};
pub use portmap::{MapEvent, PortMapConfig, PortMapper};
