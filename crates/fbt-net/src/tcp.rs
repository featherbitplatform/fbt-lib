//! The one way the engine opens an outgoing TCP connection: peers, HTTP and
//! HTTPS trackers, web seeds, the dial to a proxy and the UPnP control
//! requests all go through [`connect`].
//!
//! It can bind the socket to a local address first, which is how a session
//! keeps its traffic on one interface (a VPN, say): with a list of local
//! addresses, the connection leaves from the one of the destination's family,
//! a destination whose family has none is not dialled at all (no socket is
//! created), and a local address that cannot be bound fails the connection
//! with no retry from an unbound socket.

use std::io;
use std::net::{IpAddr, SocketAddr};

use fbt_core::audit;
use tokio::net::{TcpSocket, TcpStream};

/// The local address a connection to `dest` leaves from, as `bind` says:
/// `Ok(None)` without a list (the OS picks), the first address of `bind` of
/// `dest`'s family with one, and an
/// [`AddrNotAvailable`](io::ErrorKind::AddrNotAvailable) error when the list
/// has no address of that family (the destination is then not dialled).
pub fn local_for(dest: SocketAddr, bind: Option<&[IpAddr]>) -> io::Result<Option<IpAddr>> {
    let Some(addrs) = bind else {
        return Ok(None);
    };
    match addrs.iter().find(|a| a.is_ipv4() == dest.is_ipv4()) {
        Some(ip) => Ok(Some(*ip)),
        None => Err(io::Error::new(
            io::ErrorKind::AddrNotAvailable,
            if dest.is_ipv4() {
                "no IPv4 address to bind outgoing connections to"
            } else {
                "no IPv6 address to bind outgoing connections to"
            },
        )),
    }
}

/// Opens a TCP connection to `dest`, from a socket bound to the address
/// [`local_for`] picks out of `bind` (port 0) when `bind` is `Some`.
///
/// With `bind` set, a destination whose family has no address in it fails
/// before any socket exists, and a failed bind fails the connection: there is
/// no retry from an unbound socket. The connect is reported to the outbound
/// audit (`fbt_core::audit`) once the socket is ready, right before it is
/// made; a dial refused before that (no address of the family, a bind that
/// failed) sends nothing and records nothing.
///
/// The caller bounds the call with its own timeout.
pub async fn connect(dest: SocketAddr, bind: Option<&[IpAddr]>) -> io::Result<TcpStream> {
    let Some(local) = local_for(dest, bind)? else {
        // Unbound: the OS picks the source address, as it always has.
        audit::record(audit::Outbound::TcpConnect(dest));
        return TcpStream::connect(dest).await;
    };
    let socket = if dest.is_ipv4() {
        TcpSocket::new_v4()?
    } else {
        TcpSocket::new_v6()?
    };
    // A bind that fails is a failed connection: never a retry unbound.
    socket.bind(SocketAddr::new(local, 0))?;
    audit::record(audit::Outbound::TcpConnect(dest));
    socket.connect(dest).await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn v4(s: &str) -> SocketAddr {
        s.parse().unwrap()
    }

    #[test]
    fn local_for_picks_the_family_or_refuses() {
        let bind: Vec<IpAddr> = vec!["::1".parse().unwrap(), "127.0.0.1".parse().unwrap()];
        assert_eq!(local_for(v4("10.0.0.1:1"), None).unwrap(), None);
        assert_eq!(
            local_for(v4("10.0.0.1:1"), Some(&bind)).unwrap(),
            Some("127.0.0.1".parse().unwrap())
        );
        assert_eq!(
            local_for(v4("[2001:db8::1]:1"), Some(&bind)).unwrap(),
            Some("::1".parse().unwrap())
        );
        let only_v4: Vec<IpAddr> = vec!["127.0.0.1".parse().unwrap()];
        let e = local_for(v4("[2001:db8::1]:1"), Some(&only_v4)).unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::AddrNotAvailable);
        let e = local_for(v4("10.0.0.1:1"), Some(&[])).unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::AddrNotAvailable);
    }

    /// A refused family records nothing: no socket, no connect.
    #[tokio::test]
    async fn a_family_without_an_address_records_nothing() {
        let cap = audit::capture();
        let e = connect(v4("127.0.0.1:9"), Some(&[])).await.unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::AddrNotAvailable);
        assert!(cap.take().is_empty());
    }

    /// A bound connection leaves from the bound address.
    #[tokio::test]
    async fn a_bound_connection_leaves_from_the_address() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dest = listener.local_addr().unwrap();
        let bind: Vec<IpAddr> = vec!["127.0.0.1".parse().unwrap()];
        let s = connect(dest, Some(&bind)).await.unwrap();
        assert_eq!(s.local_addr().unwrap().ip(), bind[0]);
    }
}
