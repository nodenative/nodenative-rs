//! [`Link`]: a connection to q on the thread of a node, which it never blocks once the engine runs. As `kdb::Link`
//! of the C++ version (`KdbLink`).

use std::io::{self, ErrorKind, IoSlice, Read, Write};
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use nodenative_engine::{Interest, Watched, Watcher};
use polling::{Event, Events, Poller};
use socket2::{Domain, Protocol, Socket, Type as SocketType};

use crate::ipc::{HEADER_SIZE, MessageType, Object, Type, read_header, read_message, uncompress};

/// The input is read in pieces of at least this
const MIN_READ: usize = 64 * 1024;
/// The capability that the login asks for: messages of up to 2 GiB, compressed, with timestamps and GUIDs (kdb+ 3.0)
const CAPABILITY: u8 = 3;
/// The most parts that one call of the system sends
const WINDOW: usize = 64;
/// With rare reads, how often a thread that doesn't sleep reads the socket, as `EngineThread::onReadable()` in C++
const READ_EVERY: Duration = Duration::from_millis(1);

/// Why a connection to q failed before the start, or what q answered: `kdb+ 127.0.0.1:5010: no answer to the login
/// after 1000 ms`
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("kdb+ {address}: {why}")]
pub struct LinkError {
    /// Of q
    pub address: SocketAddr,
    /// What failed, or q's error after a `'`
    pub why: String,
}

/// Where a [`Link`] is
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LinkState {
    /// No connection: at first, and after [`Link::close`]
    Closed,
    /// [`Link::connect`] started, and [`Link::step`] goes on
    Connecting,
    /// Connected: the login goes to q, and its answer comes
    LoggingIn,
    /// Logged in
    Ready,
    /// The connection failed and is closed: [`Link::error`] says why. If q closed it, the messages that came whole
    /// before still come from [`Link::next_message`].
    Failed,
}

/// The socket of a connection
#[derive(Debug)]
enum Conn {
    /// Before the engine runs: the link waits on it itself
    Plain(Socket),
    /// The thread of the node watches it
    Watched(Watched<Socket>),
}

impl Conn {
    #[inline]
    fn socket(&self) -> &Socket {
        match self {
            Conn::Plain(socket) => socket,
            Conn::Watched(watched) => watched,
        }
    }
}

/// Where the message that [`Link::next_message`] gives is
#[derive(Clone, Copy)]
enum Got {
    /// In the input, from `start` to `end`
    Input { start: usize, end: usize },
    /// In `uncompressed`: it came compressed
    Uncompressed,
}

/// A connection to q on the thread of a node, which it never blocks once the engine runs. It logs in with q's
/// handshake, sends the messages of [`output`] in their order, then the parts of [`send_parts`], and frames what q
/// sends ([`next_message`]).
///
/// Before the start, [`connect_now`] and [`query_now`] wait, for the checks of a node; then [`go_on`] or [`connect`]
/// make the thread watch its socket, and the node calls [`step`] in a poller: the socket wakes the thread when it
/// sleeps. Not `Send`: it stays on its thread.
///
/// [`output`]: Self::output
/// [`send_parts`]: Self::send_parts
/// [`next_message`]: Self::next_message
/// [`connect_now`]: Self::connect_now
/// [`query_now`]: Self::query_now
/// [`go_on`]: Self::go_on
/// [`connect`]: Self::connect
/// [`step`]: Self::step
pub struct Link {
    conn: Option<Conn>,
    watcher: Option<Watcher>,
    address: SocketAddr,
    /// SO_SNDBUF and SO_RCVBUF of the next connections
    buffers: (Option<usize>, Option<usize>),
    /// "user:password\3\0"
    login: Vec<u8>,
    max_message: usize,
    rare_reads: bool,
    /// The next step reads the socket, rare reads or not
    read_now: bool,
    /// With rare reads: when a step reads the socket, unless the poller said it is ready
    next_read: Instant,
    /// Watched for writes
    writable: bool,
    state: LinkState,
    error: String,
    /// Of [`connect`](Self::connect)
    deadline: Option<Instant>,
    capability: u8,
    login_sent: usize,
    /// Whole messages, from the first one not sent whole
    out: Vec<u8>,
    sent: usize,
    /// [`send_parts`](Self::send_parts) sent some of its bytes only
    parts_wait: bool,
    /// What came, from `in_start` to `in_end`
    input: Vec<u8>,
    /// The next message
    in_start: usize,
    in_end: usize,
    /// The last message given, when it came compressed
    uncompressed: Vec<u8>,
    /// q closed the connection: the messages of the input before its end are still given
    ended: bool,
}

impl Link {
    /// A closed link to q at `address`. `login`: "user:password", "user", or empty. `max_message`: the largest message
    /// that q may send, uncompressed; a larger one fails the connection. `rare_reads`: q sends little once logged in
    /// (answers, the end of the connection), and a step reads the socket only when the poller said it is readable,
    /// and every millisecond on a thread that doesn't sleep.
    ///
    /// Errors: a NUL in `login`, which ends it for q.
    pub fn new(
        address: SocketAddr,
        login: &str,
        max_message: usize,
        rare_reads: bool,
    ) -> Result<Self, LinkError> {
        if let Some(at) = login.bytes().position(|byte| byte == 0) {
            return Err(LinkError { address, why: format!("the login has a NUL at {at}") });
        }
        let mut login = login.as_bytes().to_vec();
        login.extend([CAPABILITY, 0]);
        Ok(Self {
            conn: None,
            watcher: None,
            address,
            buffers: (None, None),
            login,
            max_message,
            rare_reads,
            read_now: true,
            next_read: Instant::now(),
            writable: false,
            state: LinkState::Closed,
            error: String::new(),
            deadline: None,
            capability: 0,
            login_sent: 0,
            out: Vec::new(),
            sent: 0,
            parts_wait: false,
            input: Vec::new(),
            in_start: 0,
            in_end: 0,
            uncompressed: Vec::new(),
            ended: false,
        })
    }

    /// Of q
    pub fn address(&self) -> SocketAddr {
        self.address
    }

    /// The system's buffers of the next connections: `send` (SO_SNDBUF) and `receive` (SO_RCVBUF), `None` for the
    /// default
    pub fn set_buffers(&mut self, send: Option<usize>, receive: Option<usize>) {
        self.buffers = (send, receive);
    }

    /// Connects and logs in, waiting `timeout` at most: for the checks before the start, on the node's thread
    pub fn connect_now(&mut self, timeout: Duration) -> Result<(), LinkError> {
        self.close();
        let deadline = Instant::now() + timeout;
        let socket = match self.open() {
            Ok(socket) => socket,
            Err(e) => return Err(self.fail_now(format!("connect: {e}"))),
        };
        match wait_ready(&socket, true, deadline).and_then(|ready| Ok(ready && connected(&socket)?)) {
            Ok(true) => {}
            Ok(false) => return Err(self.fail_now(format!("no connection after {} ms", timeout.as_millis()))),
            Err(e) => return Err(self.fail_now(e.to_string())),
        }
        self.conn = Some(Conn::Plain(socket));
        self.start_login();
        while self.state == LinkState::LoggingIn {
            let writing = self.login_sent < self.login.len();
            if !self.wait_now(writing, deadline)? {
                let why = format!("no answer to the login after {} ms", timeout.as_millis());
                return Err(self.fail_now(why));
            }
            self.step();
        }
        if self.state != LinkState::Ready {
            return Err(self.fail_now(self.error.clone()));
        }
        Ok(())
    }

    /// On a connection of [`connect_now`](Self::connect_now): sends a sync message (with its header) and waits
    /// `timeout` at most for its response, which it returns. q's error is an error whose `why` starts with `'`, and the
    /// link stays connected; after another error it is closed.
    pub fn query_now(&mut self, message: &[u8], timeout: Duration) -> Result<Object<'_>, LinkError> {
        let deadline = Instant::now() + timeout;
        if self.state != LinkState::Ready {
            let why =
                if self.state == LinkState::Failed { self.error.clone() } else { "not connected".into() };
            return Err(self.fail_now(why));
        }
        self.out.extend_from_slice(message);
        let got = loop {
            if let Some(got) = self.next_response() {
                break got;
            }
            if self.state != LinkState::Ready {
                return Err(self.fail_now(self.error.clone()));
            }
            if !self.wait_now(!self.flushed(), deadline)? {
                return Err(self.fail_now(format!("no response after {} ms", timeout.as_millis())));
            }
            self.read_now = true;
            self.step();
        };
        // Checked first: an object returned borrows the link, which an error closes
        let checked = read_message(self.bytes(got)).map(|object| {
            (object.ty() == Type::Error).then(|| String::from_utf8_lossy(object.text()).into_owned())
        });
        match checked {
            Err(e) => Err(self.fail_now(e.to_string())),
            Ok(Some(text)) => Err(LinkError { address: self.address, why: format!("'{text}") }),
            Ok(None) => read_message(self.bytes(got))
                .map_err(|e| LinkError { address: self.address, why: e.to_string() }),
        }
    }

    /// After the checks: the thread of `watcher`, the node's, watches the socket of [`connect_now`](Self::connect_now).
    /// Nothing without a connection. Failed if the thread can't watch it.
    pub fn go_on(&mut self, watcher: &Watcher) {
        self.watcher = Some(watcher.clone());
        self.watch(self.writing());
    }

    /// Starts connecting without waiting, the socket watched by the thread of `watcher`, the node's: [`step`] goes on,
    /// and fails the connection if it isn't [`Ready`](LinkState::Ready) after `timeout`. [`due`] says when that is.
    ///
    /// [`step`]: Self::step
    /// [`due`]: Self::due
    pub fn connect(&mut self, watcher: &Watcher, timeout: Duration) {
        self.close();
        self.watcher = Some(watcher.clone());
        self.deadline = Some(Instant::now() + timeout);
        match self.open() {
            Ok(socket) => {
                self.conn = Some(Conn::Plain(socket));
                self.state = LinkState::Connecting;
                self.watch(true);
            }
            Err(e) => self.fail(format!("connect: {e}")),
        }
    }

    /// When [`step`](Self::step) has work without its socket: the end of the time of a [`connect`](Self::connect). A
    /// node that sleeps wakes then (`poll_due`).
    pub fn due(&self) -> Option<Instant> {
        self.deadline.filter(|_| matches!(self.state, LinkState::Connecting | LinkState::LoggingIn))
    }

    /// In a poller of the node: advances the connection and the login, sends [`output`](Self::output), reads what q
    /// sent. True if it did something. Then the state may be [`Failed`](LinkState::Failed), and
    /// [`error`](Self::error) says why.
    pub fn step(&mut self) -> bool {
        match self.state {
            LinkState::Closed | LinkState::Failed => false,
            LinkState::Connecting => self.step_connecting(),
            LinkState::LoggingIn => self.step_login(),
            LinkState::Ready => self.step_ready(),
        }
    }

    fn step_connecting(&mut self) -> bool {
        let made = match &self.conn {
            Some(conn) => connected(conn.socket()),
            None => return false,
        };
        match made {
            Ok(true) => {
                self.start_login();
                self.step_login()
            }
            Ok(false) if self.deadline.is_some_and(|deadline| Instant::now() >= deadline) => {
                self.fail("no connection in time".into());
                true
            }
            Ok(false) => false,
            Err(e) => {
                self.fail(e.to_string());
                true
            }
        }
    }

    fn step_login(&mut self) -> bool {
        let mut did = self.send_login();
        if self.state == LinkState::LoggingIn {
            did |= self.receive();
        }
        if self.state != LinkState::LoggingIn {
            return did;
        }
        if self.in_end > self.in_start {
            self.capability = self.input[self.in_start]; // the answer: one byte
            self.in_start += 1;
            self.state = LinkState::Ready;
            self.step_ready();
            return true;
        }
        if self.deadline.is_some_and(|deadline| Instant::now() >= deadline) {
            self.fail("no answer to the login in time".into());
            return true;
        }
        let writing = self.login_sent < self.login.len();
        if self.watched() && self.writable != writing {
            self.watch(writing);
        }
        did
    }

    fn step_ready(&mut self) -> bool {
        let mut did = self.flush();
        if self.state == LinkState::Ready && self.read_due() {
            did |= self.receive();
        }
        if self.state == LinkState::Ready && self.watched() && self.writable != self.writing() {
            self.watch(self.writing());
        }
        did
    }

    /// The socket may have something: always without rare reads; else when asked, when the poller said so, or every
    /// millisecond
    #[inline]
    fn read_due(&mut self) -> bool {
        if !self.rare_reads || std::mem::take(&mut self.read_now) {
            return true;
        }
        if matches!(&self.conn, Some(Conn::Watched(watched)) if watched.ready()) {
            return true;
        }
        let now = Instant::now();
        if now < self.next_read {
            return false;
        }
        self.next_read = now + READ_EVERY;
        true
    }

    /// The messages to send, whole, at its end (a [`Writer`](crate::ipc::Writer)): [`step`](Self::step) sends them in
    /// their order
    #[inline]
    pub fn output(&mut self) -> &mut Vec<u8> {
        &mut self.out
    }

    /// All of [`output`](Self::output) is sent
    #[inline]
    pub fn flushed(&self) -> bool {
        self.sent == self.out.len()
    }

    /// Once [`output`](Self::output) is sent, in [`Ready`](LinkState::Ready): sends the bytes of `parts` from `from`
    /// (`total`: the bytes of all the parts) as far as the socket takes them now, and returns how many it sent. While
    /// some wait, the thread watches the socket for writes: call it again then. An error fails the connection.
    pub fn send_parts(&mut self, parts: &[IoSlice<'_>], from: usize, total: usize) -> usize {
        if self.state != LinkState::Ready || !self.flushed() {
            return 0;
        }
        let Some(conn) = &self.conn else { return 0 };
        let socket = conn.socket();
        let mut at = from;
        // The part of `at`, and its bytes sent
        let (mut first, mut skip) = (0, from);
        let mut failed = None;
        while at < total {
            while first < parts.len() && skip >= parts[first].len() {
                skip -= parts[first].len();
                first += 1;
            }
            if first == parts.len() {
                break;
            }
            let end = parts.len().min(first + WINDOW);
            let sent = if skip == 0 {
                socket.send_vectored(&parts[first..end])
            } else {
                let mut window = [IoSlice::new(&[]); WINDOW];
                window[..end - first].copy_from_slice(&parts[first..end]);
                window[0] = IoSlice::new(&parts[first][skip..]);
                socket.send_vectored(&window[..end - first])
            };
            match sent {
                Ok(0) => break,
                Ok(sent) => {
                    at += sent;
                    skip += sent;
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(e) => {
                    failed = Some(e.to_string());
                    break;
                }
            }
        }
        if let Some(why) = failed {
            self.fail(why);
        }
        self.parts_wait = self.state == LinkState::Ready && at < total;
        if self.watched() && self.writable != self.writing() {
            self.watch(self.writing());
        }
        at - from
    }

    /// The next message that q sent, uncompressed, its header included; none if none came whole. A message that isn't
    /// q's, or larger than the most taken, fails the connection. Once q closed the connection, the messages that came
    /// whole before its end.
    pub fn next_message(&mut self) -> Option<&[u8]> {
        let got = self.take_message()?;
        Some(self.bytes(got))
    }

    /// Fails the connection: [`Failed`](LinkState::Failed), with why. Its socket is closed: the thread no longer wakes
    /// for it.
    pub fn fail(&mut self, why: String) {
        self.conn = None;
        self.writable = false;
        self.ended = false;
        self.state = LinkState::Failed;
        self.error = why;
    }

    /// Unwatches its socket and closes it, without [`output`](Self::output): [`Closed`](LinkState::Closed)
    pub fn close(&mut self) {
        self.conn = None; // unwatched, then closed
        self.state = LinkState::Closed;
        self.writable = false;
        self.read_now = true;
        self.deadline = None;
        self.login_sent = 0;
        self.out.clear();
        self.sent = 0;
        self.parts_wait = false;
        self.in_start = 0;
        self.in_end = 0;
        self.ended = false;
    }

    /// Where it is
    #[inline]
    pub fn state(&self) -> LinkState {
        self.state
    }

    /// Why it failed
    pub fn error(&self) -> &str {
        &self.error
    }

    /// The capability that q gave at the login: 3 since kdb+ 3.0
    pub fn capability(&self) -> u8 {
        self.capability
    }

    /// A socket that connects to q without waiting
    fn open(&self) -> io::Result<Socket> {
        let socket = Socket::new(Domain::for_address(self.address), SocketType::STREAM, Some(Protocol::TCP))?;
        socket.set_nonblocking(true)?;
        socket.set_tcp_nodelay(true)?;
        // Before connect(): the window scale depends on them
        if let Some(size) = self.buffers.0 {
            socket.set_send_buffer_size(size)?;
        }
        if let Some(size) = self.buffers.1 {
            socket.set_recv_buffer_size(size)?;
        }
        match socket.connect(&self.address.into()) {
            Err(e) if e.kind() != ErrorKind::WouldBlock && !in_progress(&e) => Err(e),
            _ => Ok(socket),
        }
    }

    fn start_login(&mut self) {
        self.state = LinkState::LoggingIn;
        self.login_sent = 0;
    }

    /// Sends what the login has. On an error: Failed.
    fn send_login(&mut self) -> bool {
        let Some(conn) = &self.conn else { return false };
        match write_some(conn.socket(), &self.login, &mut self.login_sent) {
            Ok(written) => written > 0,
            Err(e) => {
                self.fail(e.to_string());
                true
            }
        }
    }

    /// Sends what [`output`](Self::output) has. On an error: Failed.
    fn flush(&mut self) -> bool {
        if self.flushed() {
            return false;
        }
        let Some(conn) = &self.conn else { return false };
        match write_some(conn.socket(), &self.out, &mut self.sent) {
            Ok(written) => {
                if self.flushed() {
                    self.out.clear(); // its memory stays, for the next messages
                    self.sent = 0;
                }
                written > 0
            }
            Err(e) => {
                self.fail(e.to_string());
                true
            }
        }
    }

    /// Reads what the socket has into the input: true if it read something. On the end of the stream or an error:
    /// Failed.
    fn receive(&mut self) -> bool {
        let mut did = false;
        let (why, ended) = loop {
            if self.input.len() - self.in_end < MIN_READ {
                if self.in_start != 0 {
                    // What was read goes first
                    self.input.copy_within(self.in_start..self.in_end, 0);
                    self.in_end -= self.in_start;
                    self.in_start = 0;
                }
                if self.input.len() - self.in_end < MIN_READ {
                    self.input.resize((self.input.len() * 2).max(self.in_end + MIN_READ), 0);
                }
            }
            let Some(conn) = &self.conn else { return did };
            let mut socket = conn.socket();
            match Read::read(&mut socket, &mut self.input[self.in_end..]) {
                Ok(0) if self.state == LinkState::LoggingIn => {
                    break (
                        "q closed the connection at the login: a wrong user or password?".to_owned(),
                        false,
                    );
                }
                Ok(0) => break ("q closed the connection".to_owned(), true),
                Ok(got) => {
                    self.in_end += got;
                    did = true;
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => return did,
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(e) => break (e.to_string(), false),
            }
        };
        self.fail(why);
        self.ended = ended;
        true
    }

    /// Frames the next message of the input, and expands it if it came compressed
    fn take_message(&mut self) -> Option<Got> {
        if self.state != LinkState::Ready && !self.ended {
            return None;
        }
        let available = self.in_end - self.in_start;
        if available < HEADER_SIZE {
            if available == 0 {
                self.in_start = 0;
                self.in_end = 0;
            }
            return None;
        }
        let header = match read_header(&self.input[self.in_start..self.in_end]) {
            Ok(header) => header,
            Err(e) => {
                self.fail(e.to_string());
                return None;
            }
        };
        let size = header.size as usize;
        if size > self.max_message {
            // Compressed, it is smaller than what it gives
            self.fail(format!("a message of {size} bytes, above the most taken ({})", self.max_message));
            return None;
        }
        if available < size {
            if self.input.len() - self.in_start < size {
                // Room for all of it: receive() reads into the rest
                self.input.copy_within(self.in_start..self.in_end, 0);
                self.in_start = 0;
                self.in_end = available;
                self.input.resize(self.input.len().max(size + MIN_READ), 0);
            }
            return None;
        }
        let start = self.in_start;
        self.in_start += size;
        if !header.compressed {
            return Some(Got::Input { start, end: start + size });
        }
        if let Err(e) = uncompress(&self.input[start..start + size], &mut self.uncompressed, self.max_message)
        {
            self.fail(e.to_string());
            return None;
        }
        Some(Got::Uncompressed)
    }

    /// The next response: q's own messages before it are for no one
    fn next_response(&mut self) -> Option<Got> {
        while let Some(got) = self.take_message() {
            if read_header(self.bytes(got)).is_ok_and(|header| header.ty == MessageType::Response) {
                return Some(got);
            }
        }
        None
    }

    fn bytes(&self, got: Got) -> &[u8] {
        match got {
            Got::Input { start, end } => &self.input[start..end],
            Got::Uncompressed => &self.uncompressed,
        }
    }

    /// Writes wait: the output, or the parts of [`send_parts`](Self::send_parts)
    #[inline]
    fn writing(&self) -> bool {
        !self.flushed() || self.parts_wait
    }

    #[inline]
    fn watched(&self) -> bool {
        matches!(self.conn, Some(Conn::Watched(_)))
    }

    /// The thread watches the socket, for writes too if `writable`. Failed if it can't.
    fn watch(&mut self, writable: bool) {
        let interest = if writable { Interest::ReadWrite } else { Interest::Read };
        let watched = match (self.conn.take(), &self.watcher) {
            (None, _) => return,
            (Some(Conn::Watched(watched)), _) => watched.set_interest(interest).map(|()| watched),
            (Some(Conn::Plain(socket)), Some(watcher)) => watcher.watch(socket, interest),
            (Some(plain), None) => {
                self.conn = Some(plain);
                return;
            }
        };
        match watched {
            Ok(watched) => {
                self.conn = Some(Conn::Watched(watched));
                self.writable = writable;
            }
            Err(e) => self.fail(format!("can't watch its socket: {e}")),
        }
    }

    /// Waits until the socket is readable, or writable too if `writable`: false at `deadline`
    fn wait_now(&mut self, writable: bool, deadline: Instant) -> Result<bool, LinkError> {
        let Some(conn) = &self.conn else { return Ok(false) };
        wait_ready(conn.socket(), writable, deadline).map_err(|e| self.fail_now(format!("a poller: {e}")))
    }

    /// Closes the link, with why: the error of a call that waits
    fn fail_now(&mut self, why: String) -> LinkError {
        self.close();
        LinkError { address: self.address, why }
    }
}

impl Drop for Link {
    fn drop(&mut self) {
        self.close();
    }
}

impl std::fmt::Debug for Link {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Link").field("address", &self.address).field("state", &self.state).finish()
    }
}

/// Whether the connection that [`Link::open`] started is made; its error once it failed. A connect that fails
/// between the two calls: macOS says `EINVAL` for the peer, and `SO_ERROR` why.
#[cfg(not(windows))]
fn connected(socket: &Socket) -> io::Result<bool> {
    if let Some(e) = socket.take_error()? {
        return Err(e);
    }
    match socket.peer_addr() {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == ErrorKind::NotConnected => Ok(false),
        Err(e) => Err(socket.take_error()?.unwrap_or(e)),
    }
}

/// Whether the connection that [`Link::open`] started is made; its error once it failed. Windows took a connect that
/// went on for one made, and the login then failed with `WSAENOTCONN`: the socket is polled first, without waiting,
/// as socket2's `connect_timeout()` does. Writable: made. An error or a hang-up: failed, and `SO_ERROR` says why.
#[cfg(windows)]
fn connected(socket: &Socket) -> io::Result<bool> {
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

/// A connect that goes on: `EINPROGRESS` on Unix. Windows says `WSAEWOULDBLOCK`.
#[cfg(unix)]
fn in_progress(e: &io::Error) -> bool {
    e.raw_os_error() == Some(libc::EINPROGRESS)
}

/// A connect that goes on: `EINPROGRESS` on Unix. Windows says `WSAEWOULDBLOCK`.
#[cfg(windows)]
fn in_progress(_: &io::Error) -> bool {
    false
}

/// Writes `out` from `sent` on, as much as the socket takes now, and moves `sent`. Returns the bytes written.
fn write_some(mut socket: &Socket, out: &[u8], sent: &mut usize) -> io::Result<usize> {
    let mut written = 0;
    while *sent < out.len() {
        match socket.write(&out[*sent..]) {
            Ok(0) => break,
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

/// Waits until `socket` is readable, or writable if `writable`: false at `deadline`. A poller of its own: before the
/// start, the thread has none to give.
fn wait_ready(socket: &Socket, writable: bool, deadline: Instant) -> io::Result<bool> {
    let poller = Poller::new()?;
    let event = if writable { Event::writable(0) } else { Event::readable(0) };
    // SAFETY: the socket outlives its place in the poller: deleted below, before the function returns
    unsafe { poller.add(socket, event)? };
    let mut events = Events::new();
    let ready = loop {
        let left = deadline.saturating_duration_since(Instant::now());
        match poller.wait(&mut events, Some(left)) {
            Ok(_) if !events.is_empty() => break Ok(true),
            // Woken early: by a signal, or not at all
            Ok(_) if !left.is_zero() => {}
            Ok(_) => break Ok(false),
            Err(e) if e.kind() == ErrorKind::Interrupted => {}
            Err(e) => break Err(e),
        }
    };
    poller.delete(socket)?;
    ready
}

#[cfg(test)]
mod tests {
    use super::*;

    /// With rare reads, a step reads the socket at first and after a close, else once a millisecond at most; without,
    /// always
    #[test]
    fn rare_reads_once_a_millisecond() {
        let address = "127.0.0.1:1".parse().unwrap();
        let mut link = Link::new(address, "", 1, true).unwrap();
        let started = Instant::now();
        let reads = (0..10_000).filter(|_| link.read_due()).count();
        let most = 3 + started.elapsed().as_millis() as usize;
        assert!((2..=most).contains(&reads), "{reads} reads in {:?}", started.elapsed());
        link.close();
        assert!(link.read_due());
        let mut link = Link::new(address, "", 1, false).unwrap();
        assert!((0..100).all(|_| link.read_due()));
    }

    /// A refused connect fails with why, also when the refusal comes between the two checks of `connected()`, where
    /// macOS says `EINVAL`. Many connects, each checked again and again, as a thread steps its link while awake.
    #[cfg(unix)]
    #[test]
    fn a_refused_connect_says_why() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        let link = Link::new(address, "", 1, false).unwrap();
        for _ in 0..200 {
            let why = match link.open() {
                Ok(socket) => {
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
