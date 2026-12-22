//! The UDP sockets of the network nodes, as the C++ nodenative opens them

use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket};

use socket2::{Domain, Protocol, Socket, Type};

/// A socket that sends to `destination`, a multicast group or one address: connected to it, so that a send names no
/// address. For a group: `ttl` hops, through `interface` (an IPv4 address), and the host's own subscribers receive it.
pub(crate) fn udp_sender(
    destination: SocketAddr,
    interface: Option<Ipv4Addr>,
    ttl: u8,
    send_buffer: Option<usize>,
) -> io::Result<UdpSocket> {
    let socket = Socket::new(Domain::for_address(destination), Type::DGRAM, Some(Protocol::UDP))?;
    if let Some(size) = send_buffer {
        // macOS: also the largest datagram, 9216 bytes by default
        socket.set_send_buffer_size(size).map_err(at("SO_SNDBUF"))?;
    }
    match destination.ip() {
        IpAddr::V4(group) if group.is_multicast() => {
            socket.set_multicast_ttl_v4(u32::from(ttl)).map_err(at("multicast options"))?;
            socket.set_multicast_loop_v4(true).map_err(at("multicast options"))?;
            if let Some(interface) = interface {
                socket
                    .set_multicast_if_v4(&interface)
                    .map_err(at(&format!("multicast interface {interface}")))?;
            }
        }
        IpAddr::V6(group) if group.is_multicast() => {
            socket.set_multicast_hops_v6(u32::from(ttl)).map_err(at("multicast options"))?;
            socket.set_multicast_loop_v6(true).map_err(at("multicast options"))?;
        }
        _ => {}
    }
    socket.connect(&destination.into()).map_err(at("connect"))?;
    socket.set_nonblocking(true)?;
    Ok(socket.into())
}

/// A socket that receives on `address`: one of the host's, or a multicast group, which it joins through `interface`
/// (any by default). Several sockets of the host may join the same group and port.
pub(crate) fn udp_receiver(
    address: SocketAddr,
    interface: Option<Ipv4Addr>,
    receive_buffer: Option<usize>,
) -> io::Result<UdpSocket> {
    let socket = Socket::new(Domain::for_address(address), Type::DGRAM, Some(Protocol::UDP))?;
    let multicast = address.ip().is_multicast();
    socket.set_reuse_address(true)?;
    if multicast {
        socket.set_reuse_port(true)?; // several receivers of a group on a host
    }
    if let Some(size) = receive_buffer {
        socket.set_recv_buffer_size(size).map_err(at("SO_RCVBUF"))?;
    }
    let mut local = address;
    if multicast {
        // The port on any address: the group's datagrams come to it
        local.set_ip(match address {
            SocketAddr::V4(_) => IpAddr::V4(Ipv4Addr::UNSPECIFIED),
            SocketAddr::V6(_) => IpAddr::V6(Ipv6Addr::UNSPECIFIED),
        });
    }
    socket.bind(&local.into()).map_err(at("bind"))?;
    match address.ip() {
        IpAddr::V4(group) if multicast => {
            let interface = interface.unwrap_or(Ipv4Addr::UNSPECIFIED);
            socket.join_multicast_v4(&group, &interface).map_err(at("join the group"))?;
        }
        IpAddr::V6(group) if multicast => {
            socket.join_multicast_v6(&group, 0).map_err(at("join the group"))?
        }
        _ => {}
    }
    socket.set_nonblocking(true)?;
    Ok(socket.into())
}

/// An error that says what failed: `join the group: No such device`
fn at(what: &str) -> impl FnOnce(io::Error) -> io::Error + '_ {
    move |e| io::Error::new(e.kind(), format!("{what}: {e}"))
}
