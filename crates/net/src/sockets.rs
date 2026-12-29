//! The sockets of the network nodes, as the C++ nodenative opens them

use std::io::{self, ErrorKind, Write};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener, UdpSocket};

use socket2::{Domain, Protocol, Socket, Type};

/// The errors of the system that the nodes tell apart: `errno`, or the code of Windows Sockets
#[cfg(unix)]
pub(crate) mod error {
    /// A connection that goes on without waiting
    pub(crate) const IN_PROGRESS: i32 = libc::EINPROGRESS;
    /// No room in the buffers of the system: the datagram is lost
    pub(crate) const NO_BUFFERS: i32 = libc::ENOBUFS;
    /// A datagram larger than the socket sends
    pub(crate) const TOO_LARGE: i32 = libc::EMSGSIZE;
}

/// The errors of the system that the nodes tell apart: `errno`, or the code of Windows Sockets
#[cfg(windows)]
pub(crate) mod error {
    use windows_sys::Win32::Networking::WinSock;

    /// A connection that goes on without waiting
    pub(crate) const IN_PROGRESS: i32 = WinSock::WSAEINPROGRESS;
    /// No room in the buffers of the system: the datagram is lost
    pub(crate) const NO_BUFFERS: i32 = WinSock::WSAENOBUFS;
    /// A datagram larger than the socket sends
    pub(crate) const TOO_LARGE: i32 = WinSock::WSAEMSGSIZE;
}

/// A UDP socket of the family of `address`. On Windows, a datagram that a closed port refused (ICMP) would fail the
/// next receive with `WSAECONNRESET`: turned off, as the C++ nodenative and quinn do. Elsewhere such an error reaches
/// only a connected socket.
fn udp_socket(address: SocketAddr) -> io::Result<Socket> {
    let socket = Socket::new(Domain::for_address(address), Type::DGRAM, Some(Protocol::UDP))?;
    #[cfg(windows)]
    no_reset_reports(&socket).map_err(at("SIO_UDP_CONNRESET"))?;
    Ok(socket)
}

/// Turns off the reports of an ICMP "port unreachable" to the receives of `socket` (`SIO_UDP_CONNRESET`)
#[cfg(windows)]
fn no_reset_reports(socket: &Socket) -> io::Result<()> {
    use std::os::windows::io::AsRawSocket;

    use windows_sys::Win32::Networking::WinSock::{SIO_UDP_CONNRESET, SOCKET_ERROR, WSAIoctl};

    let report: u32 = 0; // a BOOL: FALSE
    let mut returned = 0;
    // SAFETY: `socket` stays open through the call; the input is the 4 bytes of `report`, which outlive it; no output
    // buffer, no overlapped I/O
    let status = unsafe {
        WSAIoctl(
            socket.as_raw_socket() as usize,
            SIO_UDP_CONNRESET,
            (&raw const report).cast(),
            4,
            std::ptr::null_mut(),
            0,
            &mut returned,
            std::ptr::null_mut(),
            None,
        )
    };
    if status == SOCKET_ERROR {
        return Err(io::Error::last_os_error()); // WSAGetLastError is GetLastError
    }
    Ok(())
}

/// A socket that sends to `destination`, a multicast group or one address: connected to it, so that a send names no
/// address. For a group: `ttl` hops, through `interface` (an IPv4 address), and the host's own subscribers receive it.
pub(crate) fn udp_sender(
    destination: SocketAddr,
    interface: Option<Ipv4Addr>,
    ttl: u8,
    send_buffer: Option<usize>,
) -> io::Result<UdpSocket> {
    let socket = udp_socket(destination)?;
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

/// The socket of a QUIC endpoint, bound to `address`: a publisher's, or any of the family of the publisher's for a
/// subscriber. Not shared with another socket of the host: the packets of a connection come to one socket.
pub(crate) fn quic_socket(
    address: SocketAddr,
    send_buffer: Option<usize>,
    receive_buffer: Option<usize>,
) -> io::Result<UdpSocket> {
    let socket = udp_socket(address)?;
    if let Some(size) = send_buffer {
        socket.set_send_buffer_size(size).map_err(at("SO_SNDBUF"))?;
    }
    if let Some(size) = receive_buffer {
        socket.set_recv_buffer_size(size).map_err(at("SO_RCVBUF"))?;
    }
    socket.bind(&address.into()).map_err(at("bind"))?;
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
    let socket = udp_socket(address)?;
    let multicast = address.ip().is_multicast();
    // Several receivers of a group on a host. Not for an address of the host: Linux and Windows would let a second
    // subscriber take its port, and only one would get the datagrams.
    if multicast {
        socket.set_reuse_address(true)?;
        #[cfg(unix)]
        socket.set_reuse_port(true)?;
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

/// A TCP socket that listens on `address`, and doesn't wait. `send_buffer` (SO_SNDBUF) is set before `listen()`: the
/// connections it accepts inherit it.
pub(crate) fn tcp_listen(address: SocketAddr, send_buffer: Option<usize>) -> io::Result<TcpListener> {
    let socket = Socket::new(Domain::for_address(address), Type::STREAM, Some(Protocol::TCP))?;
    // As std: a port that a connection of the last run still holds (TIME_WAIT) can be taken again
    #[cfg(unix)]
    socket.set_reuse_address(true)?;
    if let Some(size) = send_buffer {
        socket.set_send_buffer_size(size).map_err(at("SO_SNDBUF"))?;
    }
    socket.bind(&address.into())?;
    socket.listen(128)?;
    socket.set_nonblocking(true)?;
    Ok(socket.into())
}

/// A TCP connection to `address`, which starts without waiting: [`connected`] says when it is made. `receive_buffer`
/// (SO_RCVBUF) is set before `connect()`: the window scale that the connection agrees on depends on it. With the size
/// of the receive buffer that the system gave, read before `connect()`: macOS rounds it as TCP connects, which may be
/// done at once on loopback.
pub(crate) fn tcp_connect(address: SocketAddr, receive_buffer: Option<usize>) -> io::Result<(Socket, usize)> {
    let socket = Socket::new(Domain::for_address(address), Type::STREAM, Some(Protocol::TCP))?;
    socket.set_nonblocking(true)?;
    socket.set_tcp_nodelay(true)?;
    if let Some(size) = receive_buffer {
        socket.set_recv_buffer_size(size).map_err(at("SO_RCVBUF"))?;
    }
    let size = socket.recv_buffer_size().map_err(at("SO_RCVBUF"))?;
    match socket.connect(&address.into()) {
        Ok(()) => Ok((socket, size)),
        Err(e) if e.kind() == ErrorKind::WouldBlock || e.raw_os_error() == Some(error::IN_PROGRESS) => {
            Ok((socket, size))
        }
        Err(e) => Err(e),
    }
}

/// Whether the connection that [`tcp_connect`] started is made; its error once it failed. A connect that fails
/// between the two calls: macOS says `EINVAL` for the peer, and `SO_ERROR` why.
#[cfg(not(windows))]
pub(crate) fn connected(socket: &Socket) -> io::Result<bool> {
    if let Some(e) = socket.take_error()? {
        return Err(e);
    }
    match socket.peer_addr() {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == ErrorKind::NotConnected => Ok(false),
        Err(e) => Err(socket.take_error()?.unwrap_or(e)),
    }
}

/// Whether the connection that [`tcp_connect`] started is made; its error once it failed. Windows took a connect that
/// went on for one made, and the first read or write then failed with `WSAENOTCONN`: the socket is polled first,
/// without waiting, as socket2's `connect_timeout()` does. Writable: made. An error or a hang-up: failed, and
/// `SO_ERROR` says why.
#[cfg(windows)]
pub(crate) fn connected(socket: &Socket) -> io::Result<bool> {
    use std::os::windows::io::AsRawSocket;

    use windows_sys::Win32::Networking::WinSock::{
        POLLERR, POLLHUP, POLLWRNORM, SOCKET_ERROR, WSAPOLLFD, WSAPoll,
    };

    let mut poll = WSAPOLLFD { fd: socket.as_raw_socket() as usize, events: POLLWRNORM, revents: 0 };
    // SAFETY: one WSAPOLLFD, which outlives the call; `socket` stays open through it; a timeout of 0: no wait
    match unsafe { WSAPoll(&mut poll, 1, 0) } {
        SOCKET_ERROR => Err(io::Error::last_os_error()), // WSAGetLastError is GetLastError
        0 => Ok(false),
        _ if poll.revents & (POLLERR | POLLHUP) != 0 => Err(socket
            .take_error()?
            .unwrap_or_else(|| io::Error::other("the connection failed, without a reason"))),
        _ => Ok(true),
    }
}

/// Writes `out` from `sent` on, as much as a socket that doesn't wait takes, and moves `sent`. Returns the bytes
/// written.
pub(crate) fn write_some(mut socket: impl Write, out: &[u8], sent: &mut usize) -> io::Result<usize> {
    let mut written = 0;
    while *sent < out.len() {
        match socket.write(&out[*sent..]) {
            Ok(0) => return Err(ErrorKind::WriteZero.into()),
            Ok(count) => {
                *sent += count;
                written += count;
            }
            Err(e) if e.kind() == ErrorKind::WouldBlock => break,
            Err(e) if e.kind() == ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(written)
}

/// An error that says what failed: `join the group: No such device`
fn at(what: &str) -> impl FnOnce(io::Error) -> io::Error + '_ {
    move |e| io::Error::new(e.kind(), format!("{what}: {e}"))
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use super::*;

    /// A packet to a port where nobody listens brings back an ICMP error. The next packet that comes is received:
    /// Windows gives the error to the next receive instead (`WSAECONNRESET`), unless the socket says not to.
    #[test]
    fn a_quic_socket_receives_after_an_icmp_error() {
        let socket = quic_socket("127.0.0.1:0".parse().unwrap(), None, None).unwrap();
        let nobody = UdpSocket::bind("127.0.0.1:0").unwrap().local_addr().unwrap(); // closed at once
        socket.send_to(b"lost", nobody).unwrap();
        std::thread::sleep(Duration::from_millis(50)); // the ICMP error comes back
        let peer = UdpSocket::bind("127.0.0.1:0").unwrap();
        peer.send_to(b"next", socket.local_addr().unwrap()).unwrap();
        let mut packet = [0; 16];
        let deadline = Instant::now() + Duration::from_secs(5);
        let size = loop {
            match socket.recv_from(&mut packet) {
                Ok((size, _)) => break size,
                Err(e) if e.kind() == ErrorKind::WouldBlock && Instant::now() < deadline => {
                    std::thread::yield_now()
                }
                Err(e) => panic!("{e}"),
            }
        };
        assert_eq!(&packet[..size], b"next");
    }

    /// The size of a buffer is what was asked, or up to twice that: Linux doubles it, up to twice `net.core.wmem_max`
    /// or `rmem_max` (425984 bytes by default), and macOS rounds the buffers of a connection up to a multiple of its
    /// segment size (16332 bytes on the loopback)
    fn about(size: usize, asked: usize) -> bool {
        (asked..=2 * asked).contains(&size)
    }

    /// Above the defaults of a socket (16 KiB to send on Linux, 128 KiB on macOS, 64 KiB on Windows), and from where
    /// macOS keeps the receive buffer of a connection on the loopback: below, it raises it, to 473628 bytes for 200000
    const ASKED: usize = 250_000;

    #[test]
    fn the_connections_of_a_listener_get_its_send_buffer() {
        let listener = tcp_listen("127.0.0.1:0".parse().unwrap(), Some(ASKED)).unwrap();
        let _peer = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        let accepted = loop {
            match listener.accept() {
                Ok((accepted, _)) => break accepted,
                Err(e) if e.kind() == ErrorKind::WouldBlock && Instant::now() < deadline => {
                    std::thread::yield_now()
                }
                Err(e) => panic!("{e}"),
            }
        };
        let size = socket2::SockRef::from(&accepted).send_buffer_size().unwrap();
        assert!(about(size, ASKED), "{size} bytes");
    }

    #[test]
    fn a_connection_gets_its_receive_buffer() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let (_socket, size) = tcp_connect(listener.local_addr().unwrap(), Some(ASKED)).unwrap();
        assert!(about(size, ASKED), "{size} bytes");
    }

    /// A refused connect fails with why, also when the refusal comes between the two checks of `connected()`, where
    /// macOS says `EINVAL`. Many connects, each checked again and again, as a thread steps its subscriber while awake.
    #[cfg(unix)]
    #[test]
    fn a_refused_connect_says_why() {
        let address = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap(); // closed at once
        for _ in 0..200 {
            let why = match tcp_connect(address, None) {
                Ok((socket, _)) => {
                    let deadline = Instant::now() + Duration::from_secs(5);
                    loop {
                        match connected(&socket) {
                            Ok(false) => assert!(Instant::now() < deadline, "no answer to the connect"),
                            Ok(true) => panic!("connected to {address}"),
                            Err(e) => break e,
                        }
                    }
                }
                Err(e) => e, // at once
            };
            assert_eq!(why.kind(), ErrorKind::ConnectionRefused, "{why}");
        }
    }
}
