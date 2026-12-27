//! Sockets that wake a sleeping thread, wakers of other threads, and the interval of the pollers

use std::cell::RefCell;
use std::net::UdpSocket;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use nodenative::config::parse_yaml;
use nodenative::{Engine, Interest, Node, NodeContext, NodeResult, Registry, ThreadWaker, Watched, Watcher};

/// What the pollers got. Not through `with_node`: a command wakes the thread. Release: the thread is awake then.
static RECEIVED: AtomicU64 = AtomicU64::new(0);
/// Work that another thread gives the node: up to this
static ASKED: AtomicU64 = AtomicU64::new(0);
/// The port of the socket of the node, and its waker
static PORT: Mutex<Option<u16>> = Mutex::new(None);
static WAKER: Mutex<Option<ThreadWaker>> = Mutex::new(None);
/// The tests run one after the other: they share the statics
static SERIAL: Mutex<()> = Mutex::new(());

/// Watches a UDP socket and counts its datagrams; counts the work that ASKED gives it, which its waker announces
struct ReaderNode {
    watcher: Watcher,
    socket: RefCell<Watched<UdpSocket>>,
    done: RefCell<u64>,
    /// A socket that it watched, then took back
    spare: RefCell<Option<UdpSocket>>,
}

impl Node for ReaderNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let socket = UdpSocket::bind("127.0.0.1:0")?;
        socket.set_nonblocking(true)?;
        *PORT.lock().unwrap() = Some(socket.local_addr()?.port());
        *WAKER.lock().unwrap() = Some(ctx.waker());
        let watcher = ctx.watcher();
        let socket = watcher.watch(socket, Interest::Read)?;
        ctx.poll(Self::poll);
        Ok(Self { watcher, socket: RefCell::new(socket), done: RefCell::new(0), spare: RefCell::new(None) })
    }
}

impl ReaderNode {
    fn poll(&self) -> bool {
        let mut any = false;
        let mut buffer = [0; 16];
        while self.socket.borrow().recv(&mut buffer).is_ok() {
            RECEIVED.fetch_add(1, Ordering::Release);
            any = true;
        }
        let asked = ASKED.load(Ordering::Acquire);
        let mut done = self.done.borrow_mut();
        if *done < asked {
            RECEIVED.fetch_add(asked - *done, Ordering::Release);
            *done = asked;
            any = true;
        }
        any
    }
}

fn configured(config: &str) -> Result<Engine, String> {
    let mut registry = Registry::new();
    registry.add_node::<ReaderNode>("Reader").unwrap();
    let mut engine = Engine::new(registry);
    engine.configure(&parse_yaml(config, "watch.yaml").unwrap()).map_err(|e| e.to_string())?;
    Ok(engine)
}

/// A reader on the thread `io`, whose `interval` is in `config`
fn engine(config: &str) -> Engine {
    RECEIVED.store(0, Ordering::Relaxed);
    ASKED.store(0, Ordering::Relaxed);
    let mut engine = configured(config).unwrap();
    engine.start().unwrap();
    engine
}

/// The thread sleeps 10 s at a time: only the socket or the waker wakes it in time
const SLOW: &str = "
threads: [{ name: io, interval: 10s }]
nodes: [{ type: Reader, name: reader, thread: io }]
";

/// Waits until `done`, 5 s at most: less than the interval of the thread
fn until(what: &str, done: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !done() {
        assert!(Instant::now() < deadline, "{what}");
        thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn a_watched_socket_wakes_the_thread() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut engine = engine(SLOW);
    let sender = UdpSocket::bind("127.0.0.1:0").unwrap();
    let port = PORT.lock().unwrap().expect("the node bound it");
    for sent in 1..=3 {
        until("the thread sleeps", || engine.sleeps("io").unwrap().asleep);
        sender.send_to(b"tick", ("127.0.0.1", port)).unwrap();
        until("the datagram wakes the thread", || RECEIVED.load(Ordering::Acquire) == sent);
    }
    assert_eq!(engine.sleeps("io").unwrap().woken, 0, "the socket woke it, not a publisher");
    engine.stop().unwrap();
}

/// A command of the engine wakes a thread that sleeps in its poller, as the latency monitor does: it doesn't wait for
/// the interval
#[test]
fn a_command_wakes_a_thread_that_watches() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut engine = engine(SLOW);
    for _ in 0..3 {
        until("the thread sleeps", || engine.sleeps("io").unwrap().asleep);
        let start = Instant::now();
        engine.with_node("reader", |_: &ReaderNode| ()).unwrap();
        assert!(start.elapsed() < Duration::from_secs(5), "the command woke it: {:?}", start.elapsed());
    }
    engine.stop().unwrap();
}

#[test]
fn a_waker_wakes_the_thread_from_another_thread() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut engine = engine(SLOW);
    let waker = WAKER.lock().unwrap().clone().expect("the node made it");
    let asking = thread::spawn(move || {
        for asked in 1..=3 {
            thread::sleep(Duration::from_millis(20)); // the thread sleeps after 1 ms
            ASKED.store(asked, Ordering::Release);
            waker.wake();
            until("the waker wakes the thread", || RECEIVED.load(Ordering::Acquire) == asked);
        }
    });
    asking.join().unwrap();
    assert!(engine.sleeps("io").unwrap().woken > 0);
    engine.stop().unwrap();
}

/// What the socket is watched for, as the node changes it: a UDP socket can always send, so watched for `Write` it
/// wakes the thread at once each time
#[test]
fn the_interest_of_a_watched_socket() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut engine = engine(SLOW);
    let interest = |engine: &mut Engine, interest| {
        let set = move |node: &ReaderNode| node.socket.borrow().set_interest(interest).unwrap();
        engine.with_node("reader", set).unwrap();
    };
    let sleeps_in = |engine: &Engine, time| {
        let before = engine.sleeps("io").unwrap().slept;
        thread::sleep(time);
        engine.sleeps("io").unwrap().slept - before
    };
    interest(&mut engine, Interest::ReadWrite);
    assert!(sleeps_in(&engine, Duration::from_millis(100)) > 50, "woken at once each time");
    interest(&mut engine, Interest::Read);
    thread::sleep(Duration::from_millis(10)); // it sleeps after 1 ms
    assert!(sleeps_in(&engine, Duration::from_millis(100)) < 5, "asleep");
    engine.stop().unwrap();
}

/// The watcher deletes the socket from the poller when it gives it back: it can be watched again
#[test]
fn a_socket_given_back_can_be_watched_again() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut engine = engine(SLOW);
    // epoll refuses a socket that it has already: Linux checks the delete
    let again = |node: &ReaderNode| {
        let watched = node.watcher.watch(UdpSocket::bind("127.0.0.1:0").unwrap(), Interest::Read).unwrap();
        let socket = watched.into_inner();
        node.watcher.watch(socket, Interest::Read).map(drop).map_err(|e| e.to_string())
    };
    assert_eq!(engine.with_node("reader", again).unwrap(), Ok(()));
    engine.stop().unwrap();
}

/// A datagram that nobody reads keeps a watched socket ready: once given back, it doesn't wake the thread anymore
#[test]
fn a_socket_given_back_wakes_the_thread_no_more() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut engine = engine(SLOW);
    let take_back = |node: &ReaderNode| {
        let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        let port = socket.local_addr().unwrap().port();
        *node.spare.borrow_mut() = Some(node.watcher.watch(socket, Interest::Read).unwrap().into_inner());
        port
    };
    let port = engine.with_node("reader", take_back).unwrap();
    until("the thread sleeps", || engine.sleeps("io").unwrap().asleep);
    let before = engine.sleeps("io").unwrap().slept;
    UdpSocket::bind("127.0.0.1:0").unwrap().send_to(b"tick", ("127.0.0.1", port)).unwrap();
    thread::sleep(Duration::from_millis(100));
    let slept = engine.sleeps("io").unwrap().slept - before;
    assert!(slept < 3, "woken {slept} times by a socket it doesn't watch");
    engine.stop().unwrap();
}

#[test]
fn the_interval_of_a_thread_whose_nodes_poll() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let engine = engine(
        "
threads: [{ name: io, interval: 20ms }]
nodes: [{ type: Reader, name: reader, thread: io }]
",
    );
    thread::sleep(Duration::from_millis(10)); // it sleeps after 1 ms
    let before = engine.sleeps("io").unwrap().slept;
    thread::sleep(Duration::from_millis(300));
    let slept = engine.sleeps("io").unwrap().slept - before;
    // 15 sleeps of 20 ms; 6000 of 50 µs, the default
    assert!((3..=30).contains(&slept), "{slept} sleeps in 300 ms");
}

#[test]
fn an_interval_of_zero() {
    let config = "
threads: [{ name: io, interval: 0s }]
nodes: [{ type: Reader, name: reader, thread: io }]
";
    let column = config.lines().nth(1).unwrap().find("0s").unwrap() + 1;
    let Err(error) = configured(config) else { panic!("refused") };
    assert_eq!(error, format!("watch.yaml:2:{column}: interval: more than 0"));
}
