//! Link: a connection to q that waits before the start and never blocks its thread after. A q of the test's own on
//! 127.0.0.1 answers it, on a thread.

use std::cell::{Cell, RefCell};
use std::io::{IoSlice, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError, mpsc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use nodenative_config::parse_yaml;
use nodenative_engine::{Engine, Node, NodeContext, NodeResult, Registry, Watcher};
use nodenative_kdb::ipc::{MessageType, Type, Writer, compress, read_message};
use nodenative_kdb::link::{Link, LinkError, LinkState};

/// Long enough for a connection that Windows refuses: it tries again for about 2 s
const LONG: Duration = Duration::from_secs(5);
/// The largest message that the links take
const MAX: usize = 1 << 20;

/// A message of type `ty`, with the object that `write` writes
fn written(ty: MessageType, write: impl FnOnce(&mut Writer<'_>)) -> Vec<u8> {
    let mut out = Vec::new();
    let mut writer = Writer::new(&mut out);
    writer.begin(ty);
    write(&mut writer);
    writer.end().unwrap();
    drop(writer);
    out
}

/// A message of a char vector
fn chars(ty: MessageType, text: &str) -> Vec<u8> {
    written(ty, |writer| writer.chars(text).unwrap())
}

/// The text of a message of chars
fn text_of(message: &[u8]) -> String {
    String::from_utf8_lossy(read_message(message).unwrap().text()).into_owned()
}

/// A q on a port of 127.0.0.1, on a thread: it takes one connection, and `serve` does what it does with it
fn q(serve: impl FnOnce(TcpStream) + Send + 'static) -> (SocketAddr, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let thread = thread::spawn(move || serve(listener.accept().unwrap().0));
    (address, thread)
}

/// Reads the login up to its NUL: the login, with its capability
fn read_login(stream: &mut TcpStream) -> Vec<u8> {
    let mut login = Vec::new();
    let mut byte = [0];
    loop {
        stream.read_exact(&mut byte).unwrap();
        if byte[0] == 0 {
            return login;
        }
        login.push(byte[0]);
    }
}

/// Reads the login and answers `capability`: the login, with its capability
fn log_in(stream: &mut TcpStream, capability: u8) -> Vec<u8> {
    let login = read_login(stream);
    stream.write_all(&[capability]).unwrap();
    login
}

/// Reads a message whole
fn receive(stream: &mut TcpStream) -> Vec<u8> {
    let mut message = vec![0; 8];
    stream.read_exact(&mut message).unwrap();
    let size = u32::from_le_bytes(message[4..8].try_into().unwrap()) as usize;
    message.resize(size, 0);
    stream.read_exact(&mut message[8..]).unwrap();
    message
}

/// What comes until the link closes the connection
fn rest(stream: &mut TcpStream) -> Vec<u8> {
    let mut rest = Vec::new();
    let _ = stream.read_to_end(&mut rest);
    rest
}

/// The address of a listener that is closed: connections to it are refused
fn closed() -> SocketAddr {
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap()
}

/// A listener whose queue of connections is full: the SYN of a connect is dropped, and the connect waits. Unix only:
/// Windows refuses the connection.
#[cfg(not(windows))]
fn full() -> (socket2::Socket, Vec<TcpStream>, SocketAddr) {
    use socket2::{Domain, Socket, Type};
    let listener = Socket::new(Domain::IPV4, Type::STREAM, None).unwrap();
    listener.bind(&"127.0.0.1:0".parse::<SocketAddr>().unwrap().into()).unwrap();
    listener.listen(1).unwrap();
    let address = listener.local_addr().unwrap().as_socket().unwrap();
    let mut queued = Vec::new();
    while let Ok(stream) = TcpStream::connect_timeout(&address, Duration::from_millis(200)) {
        queued.push(stream);
        assert!(queued.len() < 16, "the queue of the listener is never full");
    }
    (listener, queued, address)
}

/// A compressed message of q: it compresses
fn compressed(message: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    assert!(compress(message, &mut out));
    out
}

#[test]
fn connect_now_logs_in() {
    let (address, q1) = q(|mut stream| {
        assert_eq!(log_in(&mut stream, 3), b"user:password\x03");
        assert_eq!(rest(&mut stream), b"");
    });
    let mut link = Link::new(address, "user:password", MAX, false).unwrap();
    assert_eq!((link.state(), link.address()), (LinkState::Closed, address));
    link.connect_now(LONG).unwrap();
    assert_eq!((link.state(), link.capability(), link.error()), (LinkState::Ready, 3, ""));
    assert_eq!(format!("{link:?}"), format!("Link {{ address: {address}, state: Ready }}"));
    link.close();
    assert_eq!(link.state(), LinkState::Closed);
    q1.join().unwrap();

    // Without a login: the capability only. An older q answers another one.
    let (address, q2) = q(|mut stream| {
        assert_eq!(log_in(&mut stream, 1), b"\x03");
        assert_eq!(rest(&mut stream), b"");
    });
    let mut link = Link::new(address, "", MAX, false).unwrap();
    link.connect_now(LONG).unwrap();
    assert_eq!(link.capability(), 1);
    drop(link);
    q2.join().unwrap();
}

#[test]
fn connect_now_fails() {
    let address = closed();
    let mut link = Link::new(address, "", MAX, false).unwrap();
    let error = link.connect_now(LONG).unwrap_err();
    assert!(error.why.contains("refused"), "{error}");
    assert_eq!((error.address, link.state()), (address, LinkState::Closed));

    // q closes the connection at a wrong login
    let (address, q1) = q(|mut stream| assert_eq!(read_login(&mut stream), b"user:wrong\x03"));
    let error = Link::new(address, "user:wrong", MAX, false).unwrap().connect_now(LONG).unwrap_err();
    let why = "q closed the connection at the login: a wrong user or password?";
    assert_eq!(error, LinkError { address, why: why.into() });
    q1.join().unwrap();

    // q doesn't answer
    let (stop, stopped) = mpsc::channel::<()>();
    let (address, q2) = q(move |mut stream| {
        read_login(&mut stream);
        let _ = stopped.recv();
    });
    let mut link = Link::new(address, "", MAX, false).unwrap();
    let started = Instant::now();
    let error = link.connect_now(Duration::from_millis(100)).unwrap_err();
    assert_eq!(error.to_string(), format!("kdb+ {address}: no answer to the login after 100 ms"));
    assert!(started.elapsed() >= Duration::from_millis(100), "{:?}", started.elapsed());
    assert_eq!(link.state(), LinkState::Closed);
    stop.send(()).unwrap();
    q2.join().unwrap();

    let error = Link::new(address, "user\0", MAX, false).unwrap_err();
    assert_eq!(error, LinkError { address, why: "the login has a NUL at 4".into() });
}

#[cfg(not(windows))]
#[test]
fn connect_now_waits_for_the_connection() {
    let (_listener, _queued, address) = full();
    let mut link = Link::new(address, "", MAX, false).unwrap();
    let started = Instant::now();
    let error = link.connect_now(Duration::from_millis(200)).unwrap_err();
    assert_eq!(error.why, "no connection after 200 ms");
    assert!(started.elapsed() >= Duration::from_millis(200), "{:?}", started.elapsed());
    assert_eq!(link.state(), LinkState::Closed);
}

/// A link closed and connected again starts afresh: the output and the input of the last connection are gone
#[test]
fn close_forgets_the_last_connection() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let q = thread::spawn(move || {
        let mut stream = listener.accept().unwrap().0;
        log_in(&mut stream, 3);
        receive(&mut stream);
        let answer = written(MessageType::Response, |writer| writer.atom(Type::Long, 1i64));
        stream.write_all(&[answer, chars(MessageType::Async, "stale")].concat()).unwrap();
        assert_eq!(rest(&mut stream), b"");
        let mut stream = listener.accept().unwrap().0;
        log_in(&mut stream, 3);
        assert_eq!(rest(&mut stream), b"");
    });
    let mut link = Link::new(address, "", MAX, false).unwrap();
    link.connect_now(LONG).unwrap();
    link.query_now(&chars(MessageType::Sync, "x"), LONG).unwrap();
    link.output().extend_from_slice(b"never sent");
    link.close();
    link.connect_now(LONG).unwrap();
    assert_eq!((link.capability(), link.next_message()), (3, None));
    drop(link);
    q.join().unwrap();
}

#[test]
fn query_now_waits_for_the_response() {
    let meta = chars(MessageType::Sync, "meta `t");
    let query = meta.clone();
    let (address, q1) = q(move |mut stream| {
        log_in(&mut stream, 3);
        // q's own message first, which the query skips
        assert_eq!(receive(&mut stream), query);
        stream.write_all(&chars(MessageType::Async, "for no one")).unwrap();
        stream.write_all(&written(MessageType::Response, |writer| writer.atom(Type::Long, 42i64))).unwrap();
        receive(&mut stream);
        stream.write_all(&written(MessageType::Response, |writer| writer.error("type"))).unwrap();
        // Compressed, in pieces
        receive(&mut stream);
        for piece in compressed(&chars(MessageType::Response, &"abc".repeat(1000))).chunks(7) {
            stream.write_all(piece).unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        // Not a message of q
        receive(&mut stream);
        stream.write_all(&[1, 2, 0, 0, 10, 0, 0, 0, 90, 0]).unwrap();
        assert_eq!(rest(&mut stream), b"");
    });
    let mut link = Link::new(address, "", MAX, false).unwrap();
    assert_eq!(link.query_now(&meta, LONG).unwrap_err(), LinkError { address, why: "not connected".into() });
    link.connect_now(LONG).unwrap();
    let answer = link.query_now(&meta, LONG).unwrap();
    assert_eq!((answer.ty(), answer.is_atom(), answer.at::<i64>(0)), (Type::Long, true, 42));
    // q's error: the link stays
    let error = link.query_now(&meta, LONG).unwrap_err();
    assert_eq!(error.to_string(), format!("kdb+ {address}: 'type"));
    assert_eq!(link.state(), LinkState::Ready);
    let answer = link.query_now(&meta, LONG).unwrap();
    assert_eq!(answer.text(), "abc".repeat(1000).as_bytes());
    let error = link.query_now(&meta, LONG).unwrap_err();
    assert_eq!(error.why, "q IPC: an object of type 90");
    assert_eq!(link.state(), LinkState::Closed);
    q1.join().unwrap();

    // No response
    let (stop, stopped) = mpsc::channel::<()>();
    let (address, q2) = q(move |mut stream| {
        log_in(&mut stream, 3);
        receive(&mut stream);
        let _ = stopped.recv();
    });
    let mut link = Link::new(address, "", MAX, false).unwrap();
    link.connect_now(LONG).unwrap();
    let started = Instant::now();
    let error = link.query_now(&meta, Duration::from_millis(100)).unwrap_err();
    assert_eq!(error.why, "no response after 100 ms");
    assert!(started.elapsed() >= Duration::from_millis(100), "{:?}", started.elapsed());
    assert_eq!(link.state(), LinkState::Closed);
    stop.send(()).unwrap();
    q2.join().unwrap();

    // q ends the connection
    let (address, q3) = q(move |mut stream| {
        log_in(&mut stream, 3);
        receive(&mut stream);
    });
    let mut link = Link::new(address, "", MAX, false).unwrap();
    link.connect_now(LONG).unwrap();
    assert_eq!(link.query_now(&meta, LONG).unwrap_err().why, "q closed the connection");
    assert_eq!(link.state(), LinkState::Closed);
    q3.join().unwrap();
}

// A node that steps a link on a thread of the engine

static ADDRESS: Mutex<Option<SocketAddr>> = Mutex::new(None);
static RARE_READS: AtomicBool = AtomicBool::new(false);
/// The node never says that it did something: the thread sleeps after each poll
static QUIET: AtomicBool = AtomicBool::new(false);
/// What the node saw: the states of its link (not LoggingIn, which may be too short to see), the texts of the
/// messages (their size from 20 chars), and "parts sent"
static GOT: Mutex<Vec<String>> = Mutex::new(Vec::new());
static POLLS: AtomicU64 = AtomicU64::new(0);
/// The tests with a node run one after the other: they share the statics
static SERIAL: Mutex<()> = Mutex::new(());

fn got(what: String) {
    GOT.lock().unwrap_or_else(PoisonError::into_inner).push(what);
}

/// Steps its link in its poller, sends its parts, and takes the messages that come
struct LinkNode {
    watcher: Watcher,
    link: RefCell<Link>,
    /// The state that it saw last
    state: Cell<LinkState>,
    /// Parts to send, and how many of their bytes went
    parts: RefCell<Option<(Vec<Vec<u8>>, usize)>>,
}

impl Node for LinkNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let address = ADDRESS.lock().unwrap().expect("an address");
        let mut link = Link::new(address, "", MAX, RARE_READS.load(Ordering::Relaxed))?;
        // Small, so that the parts fill the socket
        link.set_buffers(Some(64 << 10), None);
        ctx.poll_due(Self::poll, |node| node.link.borrow().due());
        Ok(Self {
            watcher: ctx.watcher(),
            link: RefCell::new(link),
            state: Cell::new(LinkState::Closed),
            parts: RefCell::new(None),
        })
    }
}

impl LinkNode {
    fn poll(&self) -> bool {
        POLLS.fetch_add(1, Ordering::Relaxed);
        let mut link = self.link.borrow_mut();
        let mut did = link.step();
        self.saw(&link);
        let mut parts = self.parts.borrow_mut();
        if let Some((pieces, done)) = parts.as_mut() {
            let slices: Vec<IoSlice<'_>> = pieces.iter().map(|piece| IoSlice::new(piece)).collect();
            let total = pieces.iter().map(Vec::len).sum();
            let sent = link.send_parts(&slices, *done, total);
            *done += sent;
            did |= sent != 0;
            if *done == total {
                *parts = None;
                got("parts sent".into());
            }
        }
        while let Some(message) = link.next_message() {
            let text = read_message(message).unwrap().text();
            got(if text.len() < 20 {
                String::from_utf8_lossy(text).into()
            } else {
                format!("{} chars", text.len())
            });
            did = true;
        }
        self.saw(&link);
        did && !QUIET.load(Ordering::Relaxed)
    }

    /// Notes a new state of the link
    fn saw(&self, link: &Link) {
        if link.state() != self.state.get() {
            self.state.set(link.state());
            match link.state() {
                LinkState::Failed => got(format!("Failed: {}", link.error())),
                LinkState::LoggingIn => {}
                state => got(format!("{state:?}")),
            }
        }
    }

    /// Connects, and sends `messages` and `parts` once logged in
    fn connect(&self, timeout: Duration, messages: &[Vec<u8>], parts: Option<Vec<Vec<u8>>>) {
        let mut link = self.link.borrow_mut();
        link.connect(&self.watcher, timeout);
        self.send(&mut link, messages, parts);
        self.saw(&link);
    }

    fn send(&self, link: &mut Link, messages: &[Vec<u8>], parts: Option<Vec<Vec<u8>>>) {
        for message in messages {
            link.output().extend_from_slice(message);
        }
        *self.parts.borrow_mut() = parts.map(|parts| (parts, 0));
    }
}

/// A link node on a thread that sleeps 10 s at a time (`wait`: sleep), or spins: when it sleeps, only the socket and
/// the times of the link wake it in time
fn start(address: SocketAddr, rare_reads: bool, wait: &str) -> Engine {
    GOT.lock().unwrap_or_else(PoisonError::into_inner).clear();
    *ADDRESS.lock().unwrap() = Some(address);
    RARE_READS.store(rare_reads, Ordering::Relaxed);
    QUIET.store(false, Ordering::Relaxed);
    let mut registry = Registry::new();
    registry.add_node::<LinkNode>("Link").unwrap();
    let mut engine = Engine::new(registry);
    let config = format!(
        "threads: [{{ name: kdb, interval: 10s, wait: {wait} }}]\nnodes: [{{ type: Link, name: link, thread: kdb }}]"
    );
    engine.configure(&parse_yaml(&config, "link.yaml").unwrap()).unwrap();
    engine.start().unwrap();
    engine
}

fn on_node<R: Send + 'static>(engine: &mut Engine, f: impl FnOnce(&LinkNode) -> R + Send + 'static) -> R {
    engine.with_node::<LinkNode, R>("link", f).unwrap()
}

/// Waits until the node got `expected` after what it had, 5 s at most: less than the interval of the thread
fn expect(expected: &[impl AsRef<str>]) {
    let expected: Vec<&str> = expected.iter().map(AsRef::as_ref).collect();
    let deadline = Instant::now() + LONG;
    loop {
        let mut got = GOT.lock().unwrap_or_else(PoisonError::into_inner);
        if got.len() >= expected.len() {
            let taken: Vec<String> = got.drain(..expected.len()).collect();
            assert_eq!(taken, expected);
            return;
        }
        assert!(Instant::now() < deadline, "expected {expected:?}, got {got:?}");
        drop(got);
        thread::sleep(Duration::from_millis(1));
    }
}

/// Waits for one thing that the node got, and returns it
fn expect_one() -> String {
    let deadline = Instant::now() + LONG;
    loop {
        let mut got = GOT.lock().unwrap_or_else(PoisonError::into_inner);
        if !got.is_empty() {
            return got.remove(0);
        }
        drop(got);
        assert!(Instant::now() < deadline, "expected something");
        thread::sleep(Duration::from_millis(1));
    }
}

/// The thread doesn't poll for 300 ms: it sleeps
fn sleeps() {
    thread::sleep(Duration::from_millis(50));
    let polls = POLLS.load(Ordering::Relaxed);
    thread::sleep(Duration::from_millis(300));
    assert!(POLLS.load(Ordering::Relaxed) <= polls + 1, "the thread sleeps");
}

/// 128 parts of 64 KiB, 8 MiB: more than one call of the system sends, and than the buffers of the sockets take, which
/// q doesn't read at first
fn parts(first: u8) -> Vec<Vec<u8>> {
    (0..128u8).map(|i| vec![first.wrapping_add(i); 64 << 10]).collect()
}

/// Reads `parts` once they start to come, 100 ms later: meanwhile they fill the sockets
fn receive_parts(stream: &mut TcpStream, parts: &[Vec<u8>]) {
    stream.peek(&mut [0]).unwrap();
    thread::sleep(Duration::from_millis(100));
    for part in parts {
        let mut got = vec![0; part.len()];
        stream.read_exact(&mut got).unwrap();
        assert!(got == *part, "part {}", part[0]);
    }
}

fn sends_and_receives(wait: &str, rare_reads: bool, quiet: bool) {
    let _serial = SERIAL.lock().unwrap_or_else(PoisonError::into_inner);
    let async_chars = |text: &str| chars(MessageType::Async, text);
    let (first, second) = (parts(1), parts(7));
    let (ends, end) = mpsc::channel::<()>();
    let (expected_first, expected_second) = (first.clone(), second.clone());
    let (address, q) = q(move |mut stream| {
        // The login, then the output in its order, then the parts
        log_in(&mut stream, 3);
        assert_eq!(text_of(&receive(&mut stream)), "one");
        assert_eq!(text_of(&receive(&mut stream)), "two");
        receive_parts(&mut stream, &expected_first);
        stream.write_all(&async_chars("parts ok")).unwrap();
        // Three at once, one in pieces, one compressed, one larger than a read
        stream.write_all(&[async_chars("a"), async_chars("b"), async_chars("c")].concat()).unwrap();
        for piece in async_chars("pieces").chunks(3) {
            stream.write_all(piece).unwrap();
            thread::sleep(Duration::from_millis(5));
        }
        stream.write_all(&compressed(&async_chars(&"xyz".repeat(10_000)))).unwrap();
        stream.write_all(&async_chars(&"l".repeat(300_000))).unwrap();
        // An output larger than the buffers, then parts again
        stream.peek(&mut [0]).unwrap();
        thread::sleep(Duration::from_millis(100));
        assert_eq!(text_of(&receive(&mut stream)).len(), 3_000_000);
        receive_parts(&mut stream, &expected_second);
        stream.write_all(&async_chars("done")).unwrap();
        // A last message, and the end
        let _ = end.recv();
        stream.write_all(&async_chars("last")).unwrap();
    });
    let mut engine = start(address, rare_reads, wait);
    QUIET.store(quiet, Ordering::Relaxed);
    let messages = [async_chars("one"), async_chars("two")];
    on_node(&mut engine, move |node| node.connect(LONG, &messages, Some(first)));
    expect(&["Connecting", "Ready", "parts sent", "parts ok"]);
    assert_eq!(on_node(&mut engine, |node| node.link.borrow().due()), None);
    expect(&["a", "b", "c", "pieces", "30000 chars", "300000 chars"]);
    let large = async_chars(&"o".repeat(3_000_000));
    on_node(&mut engine, move |node| node.send(&mut node.link.borrow_mut(), &[large], Some(second)));
    expect(&["parts sent", "done"]);
    // The last message and the end come in one read, while the thread is busy: the message still comes
    on_node(&mut engine, move |_| {
        ends.send(()).unwrap();
        thread::sleep(Duration::from_millis(200));
    });
    expect(&["Failed: q closed the connection", "last"]);
    if wait == "sleep" {
        sleeps(); // the socket is closed: it no longer wakes the thread
    }
    q.join().unwrap();
    engine.stop().unwrap();
}

#[test]
fn sends_and_receives_on_a_thread_that_sleeps() {
    sends_and_receives("sleep", false, false);
}

#[test]
fn sends_and_receives_on_a_thread_that_spins() {
    sends_and_receives("spin", false, false);
}

/// q sends little: its socket wakes a thread that sleeps, and a thread that spins reads it every millisecond
#[test]
fn rare_reads_on_a_thread_that_sleeps() {
    sends_and_receives("sleep", true, false);
}

#[test]
fn rare_reads_on_a_thread_that_spins() {
    sends_and_receives("spin", true, false);
}

/// What the link waits for wakes the thread: the socket for reads, and for writes while its output or parts wait. A
/// node needn't say that it did something, nor step its link after `send_parts`.
#[test]
fn a_node_that_never_says_it_did_something() {
    sends_and_receives("sleep", true, true);
}

/// After the checks of `connect_now`, the link goes on without blocking
#[test]
fn go_on_after_connect_now() {
    let _serial = SERIAL.lock().unwrap_or_else(PoisonError::into_inner);
    let (address, q) = q(move |mut stream| {
        log_in(&mut stream, 3);
        receive(&mut stream);
        stream.write_all(&written(MessageType::Response, |writer| writer.atom(Type::Long, 42i64))).unwrap();
        assert_eq!(text_of(&receive(&mut stream)), "out");
        // Once the thread sleeps: only the socket wakes it
        thread::sleep(Duration::from_millis(100));
        stream.write_all(&chars(MessageType::Async, "after")).unwrap();
        assert_eq!(rest(&mut stream), b"");
    });
    let mut engine = start(address, true, "sleep");
    let answer = on_node(&mut engine, |node| {
        // Without a connection, nothing to watch
        let mut closed = Link::new(closed(), "", MAX, false).unwrap();
        closed.go_on(&node.watcher);
        assert_eq!(closed.state(), LinkState::Closed);
        let mut link = node.link.borrow_mut();
        link.connect_now(LONG).unwrap();
        let answer = link.query_now(&chars(MessageType::Sync, "x"), LONG).unwrap().at::<i64>(0);
        link.output().extend_from_slice(&chars(MessageType::Async, "out"));
        link.go_on(&node.watcher);
        answer
    });
    assert_eq!(answer, 42);
    expect(&["Ready", "after"]);
    sleeps();
    on_node(&mut engine, |node| node.link.borrow_mut().close());
    q.join().unwrap();
    engine.stop().unwrap();
}

/// A connection that fails: why, on a thread that sleeps
fn fails(serve: impl FnOnce(TcpStream) + Send + 'static, timeout: Duration, expected: &[impl AsRef<str>]) {
    let (address, q) = q(serve);
    let mut engine = start(address, false, "sleep");
    on_node(&mut engine, move |node| node.connect(timeout, &[], None));
    expect(expected);
    q.join().unwrap();
    engine.stop().unwrap();
}

#[test]
fn connections_that_fail() {
    let _serial = SERIAL.lock().unwrap_or_else(PoisonError::into_inner);
    let after_login = |bytes: Vec<u8>| {
        move |mut stream: TcpStream| {
            log_in(&mut stream, 3);
            stream.write_all(&bytes).unwrap();
            assert_eq!(rest(&mut stream), b"");
        }
    };
    let failed = |why: &str| ["Connecting".into(), "Ready".into(), format!("Failed: {why}")];
    let big_endian = [0, 1, 0, 0, 0, 0, 0, 10, 0, 0];
    fails(after_login(big_endian.into()), LONG, &failed("q IPC: a message in big endian"));
    let mut large = chars(MessageType::Async, "x");
    large[4..8].copy_from_slice(&(MAX as u32 + 1).to_le_bytes());
    let why = format!("a message of {} bytes, above the most taken ({MAX})", MAX + 1);
    fails(after_login(large), LONG, &failed(&why));
    // Compressed, smaller than the most; expanded, larger
    let expands = compressed(&chars(MessageType::Async, &"x".repeat(MAX)));
    let why = format!(
        "q IPC: a compressed message that expands to {} bytes, more than {MAX} or less than 10",
        MAX + 14
    );
    fails(after_login(expands), LONG, &failed(&why));

    let wrong = |mut stream: TcpStream| drop(read_login(&mut stream));
    let why = "Failed: q closed the connection at the login: a wrong user or password?";
    fails(wrong, LONG, &["Connecting", why]);

    // No answer to the login: the thread sleeps until the end of the time, and the parts wait for the answer
    let (stop, stopped) = mpsc::channel::<()>();
    let (address, q) = q(move |mut stream| {
        read_login(&mut stream);
        stream.set_read_timeout(Some(Duration::from_millis(300))).unwrap();
        let read = stream.read(&mut [0; 16]);
        assert!(read.is_err(), "{read:?} before the answer to the login");
        let _ = stopped.recv();
    });
    let mut engine = start(address, false, "sleep");
    let started = Instant::now();
    on_node(&mut engine, |node| node.connect(Duration::from_secs(1), &[], Some(parts(1))));
    expect(&["Connecting"]);
    let due = on_node(&mut engine, |node| node.link.borrow().due()).expect("a due time");
    // At the end of the time from the connect, between `started` and now
    let second = Duration::from_secs(1);
    assert!(due >= started + second && due <= Instant::now() + second, "{:?}", due - started);
    thread::sleep(Duration::from_millis(100));
    assert_eq!(on_node(&mut engine, |node| node.link.borrow().state()), LinkState::LoggingIn);
    sleeps();
    expect(&["Failed: no answer to the login in time"]);
    assert!(started.elapsed() >= Duration::from_secs(1), "{:?}", started.elapsed());
    stop.send(()).unwrap();
    q.join().unwrap();
    engine.stop().unwrap();

    // Refused: at once on some systems, else after a step
    let mut engine = start(closed(), false, "sleep");
    on_node(&mut engine, |node| node.connect(LONG, &[], None));
    let mut failed = expect_one();
    if failed == "Connecting" {
        failed = expect_one();
    }
    assert!(failed.starts_with("Failed: ") && failed.contains("refused"), "{failed}");
    engine.stop().unwrap();
}

/// A connect that doesn't end: the thread sleeps until the end of the time
#[cfg(not(windows))]
#[test]
fn no_connection_in_time() {
    let _serial = SERIAL.lock().unwrap_or_else(PoisonError::into_inner);
    let (_listener, _queued, address) = full();
    let mut engine = start(address, false, "sleep");
    let started = Instant::now();
    on_node(&mut engine, |node| node.connect(Duration::from_secs(1), &[], None));
    expect(&["Connecting"]);
    sleeps();
    expect(&["Failed: no connection in time"]);
    assert!(started.elapsed() >= Duration::from_secs(1), "{:?}", started.elapsed());
    engine.stop().unwrap();
}
