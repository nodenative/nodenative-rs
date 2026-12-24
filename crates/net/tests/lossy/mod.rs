//! A network that loses the packets of a QUIC publisher, between it and one subscriber: what the tests of QUIC and
//! those with the C++ engine share

use std::net::{SocketAddr, UdpSocket};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use std::time::Duration;

/// Forwards the packets between a subscriber and the publisher; those of the publisher are lost while [`Lossy::lose`]
/// says so. Stops when dropped.
pub struct Lossy {
    port: u16,
    lose: Arc<AtomicBool>,
    done: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl Lossy {
    /// To the publisher on port `to` of 127.0.0.1, from the first subscriber that sends to [`Lossy::port`]
    pub fn new(to: u16) -> Self {
        let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        socket.set_read_timeout(Some(Duration::from_millis(1))).unwrap();
        let port = socket.local_addr().unwrap().port();
        let (lose, done) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicBool::new(false)));
        let (losing, stop) = (lose.clone(), done.clone());
        let thread = std::thread::spawn(move || {
            let publisher = SocketAddr::from(([127, 0, 0, 1], to));
            let mut client = None;
            let mut packet = vec![0; 65536];
            while !stop.load(Ordering::Acquire) {
                let Ok((size, from)) = socket.recv_from(&mut packet) else { continue };
                if from != publisher {
                    client = Some(from);
                    socket.send_to(&packet[..size], publisher).unwrap();
                } else if let Some(client) = client
                    && !losing.load(Ordering::Acquire)
                {
                    socket.send_to(&packet[..size], client).unwrap();
                }
            }
        });
        Self { port, lose, done, thread: Some(thread) }
    }

    /// The port the subscriber connects to
    pub fn port(&self) -> u16 {
        self.port
    }

    /// Loses the packets of the publisher from now on, or not
    pub fn lose(&self, lose: bool) {
        self.lose.store(lose, Ordering::Release);
    }
}

impl Drop for Lossy {
    fn drop(&mut self) {
        self.done.store(true, Ordering::Release);
        if let Some(thread) = self.thread.take() {
            let forwarded = thread.join();
            if !std::thread::panicking() {
                forwarded.expect("the lossy network failed");
            }
        }
    }
}
