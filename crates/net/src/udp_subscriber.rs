//! `UdpSubscriber`: receives the datagrams of `UdpPublisher`s, on a multicast group or an address of the host, and
//! publishes their messages

use std::cell::{Cell, RefCell};
use std::fmt;
use std::io::ErrorKind;
use std::net::{Ipv4Addr, SocketAddr, UdpSocket};

use nodenative_engine::{Node, NodeContext, NodeResult};
use serde::Deserialize;
use serde::de::IgnoredAny;
use tracing::{info, warn};

use crate::decode::{Decoder, Source};
use crate::params::{address, bytes, interface, params, refuse_later, require_thread};
use crate::sockets::udp_receiver;
use crate::wire;

/// Datagrams read in one step, before the other work of the thread
const DATAGRAMS_PER_STEP: usize = 64;
/// The largest UDP datagram, in words: aligned to 8, as the records in it
const BUFFER_WORDS: usize = 65536 / 8;

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Params {
    #[serde(rename = "address")]
    _address: IgnoredAny,
    #[serde(rename = "messages")]
    _messages: IgnoredAny,
    #[serde(rename = "symbols", default)]
    _symbols: Option<IgnoredAny>,
    #[serde(rename = "latency", default)]
    _latency: Option<IgnoredAny>,
    #[serde(rename = "interface", default)]
    _interface: Option<IgnoredAny>,
    #[serde(rename = "receiveBuffer", default)]
    _receive_buffer: Option<IgnoredAny>,
}

/// Receives on `address`, a multicast group it joins or an address of the host, and publishes the messages of the
/// names of `messages` that the datagrams hold, on its thread. See `doc/network.md`.
///
/// It checks what a `TcpSubscriber` checks, for each publisher that sends to it: a publisher is the address its
/// datagrams come from. A message whose Name or Symbol didn't come yet is dropped: they come again with the next
/// announcement of the publisher. `gaps()` counts the messages lost; a datagram that doesn't hold whole and valid
/// frames is counted by `invalid_datagrams()`.
///
/// With `latency`, it measures the stage `publish`: from the read of a datagram to the publish of each message in it,
/// its subscribers on the thread included.
pub struct UdpSubscriber {
    name: String,
    address: SocketAddr,
    interface: Option<Ipv4Addr>,
    receive_buffer: Option<usize>,
    decoder: Decoder,
    receiving: RefCell<Option<Receiving>>,
    port: Cell<u16>,
    invalid_datagrams: Cell<u64>,
}

struct Receiving {
    socket: UdpSocket,
    buffer: Vec<u64>,
    /// By address of a publisher
    sources: Vec<(SocketAddr, Source)>,
    /// The index in `sources` of the last datagram's: a publisher sends many in a row
    last: usize,
}

impl Node for UdpSubscriber {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let info = ctx.info().clone();
        require_thread(&info, "publishes from a thread of its own")?;
        let params = params(&info);
        refuse_later(&params, &["recover", "snapshot", "quic", "reconnect"])?;
        let address = address(&params, "address")?;
        let Params { .. } = params.to()?;
        let interface = interface(&params)?;
        let receive_buffer = bytes(&params, "receiveBuffer", i32::MAX as usize)?;
        let decoder = Decoder::new(ctx, &params, "udp subscriber")?;
        ctx.poll(Self::step);
        Ok(Self {
            name: info.name.clone(),
            address,
            interface,
            receive_buffer,
            decoder,
            receiving: RefCell::new(None),
            port: Cell::new(0),
            invalid_datagrams: Cell::new(0),
        })
    }

    fn pre_start_publish(&self) -> NodeResult {
        self.decoder.start();
        let socket = udp_receiver(self.address, self.interface, self.receive_buffer)
            .map_err(|e| format!("can't receive on {}: {e}", self.address))?;
        self.port.set(socket.local_addr()?.port());
        *self.receiving.borrow_mut() =
            Some(Receiving { socket, buffer: vec![0; BUFFER_WORDS], sources: Vec::new(), last: 0 });
        info!("{self}");
        Ok(())
    }

    fn pre_stop_publish(&self) -> NodeResult {
        self.receiving.borrow_mut().take();
        Ok(())
    }
}

impl UdpSubscriber {
    /// The port it receives on, once started: the one of `address`, or the one the system chose for port 0
    pub fn port(&self) -> u16 {
        self.port.get()
    }

    /// Messages published
    pub fn received(&self) -> u64 {
        self.decoder.received.get()
    }

    /// Messages not published: an unknown name, one whose Name or Symbol didn't come yet, a record that is wrong or
    /// too large, a sequence already seen
    pub fn dropped(&self) -> u64 {
        self.decoder.dropped.get()
    }

    /// Messages lost: holes in the sequence of a publisher
    pub fn gaps(&self) -> u64 {
        self.decoder.gaps.get()
    }

    /// Datagrams that didn't hold whole and valid frames
    pub fn invalid_datagrams(&self) -> u64 {
        self.invalid_datagrams.get()
    }

    /// One turn of its thread: publishes the messages of the datagrams that are there, at most a few
    fn step(&self) -> bool {
        let mut receiving = self.receiving.borrow_mut();
        let Some(Receiving { socket, buffer, sources, last }) = receiving.as_mut() else { return false };
        let bytes: &mut [u8] = bytemuck::cast_slice_mut(buffer);
        let mut read = 0;
        while read < DATAGRAMS_PER_STEP {
            let (size, from) = match socket.recv_from(bytes) {
                Ok(received) => received,
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) => {
                    warn!("udp subscriber {}: can't receive: {e}", self.name);
                    break;
                }
            };
            read += 1;
            self.decoder.read_now();
            if sources.get(*last).is_none_or(|(address, _)| *address != from) {
                *last = match sources.iter().position(|(address, _)| *address == from) {
                    Some(at) => at,
                    None => {
                        sources.push((from, Source::default()));
                        sources.len() - 1
                    }
                };
            }
            if !self.handle(&mut sources[*last].1, &bytes[..size]) {
                self.invalid_datagrams.set(self.invalid_datagrams.get() + 1);
            }
        }
        read != 0
    }

    /// Handles the frames of a datagram. Returns whether they were whole and valid.
    fn handle(&self, source: &mut Source, datagram: &[u8]) -> bool {
        let mut offset = 0;
        loop {
            match wire::read_frame(datagram, &mut offset) {
                Ok(Some(frame)) => {
                    if self.decoder.handle(source, frame).is_err() {
                        return false;
                    }
                }
                Ok(None) => return offset == datagram.len(),
                Err(_) => return false,
            }
        }
    }
}

/// `udp subscriber in (239.1.1.1:9001, interface 10.0.0.5): messages Books, Quotes; symbols main`
impl fmt::Display for UdpSubscriber {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "udp subscriber {} ({}", self.name, self.address)?;
        if let Some(interface) = self.interface {
            write!(f, ", interface {interface}")?;
        }
        write!(f, ", port {}): {}", self.port(), self.decoder)
    }
}

impl fmt::Debug for UdpSubscriber {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "UdpSubscriber({})", self.name)
    }
}
