//! Link: a connection of libpq that waits before the start and never blocks its thread after, with a server of its
//! own (tests/server). Only with the feature `libpq`.
#![cfg(feature = "libpq")]

mod server;

use std::cell::{Cell, RefCell};
use std::ffi::{CStr, CString};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use nodenative_config::parse_yaml;
use nodenative_engine::{Engine, Node, NodeContext, NodeResult, Registry, Watcher};
use nodenative_postgres::{Link, LinkError, LinkState, PgResult, Put, ResultStatus};
use server::server;

/// The values of a result as texts, "NULL" for a null
fn texts(result: &PgResult) -> Vec<Vec<String>> {
    (0..result.rows())
        .map(|row| {
            (0..result.columns())
                .map(|column| {
                    result.value(row, column).map_or("NULL".into(), |v| String::from_utf8_lossy(v).into())
                })
                .collect()
        })
        .collect()
}

/// The log of the program, of every thread: the nodes log on theirs
#[derive(Clone, Default)]
struct Buffer(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Buffer {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

static LOG: OnceLock<Buffer> = OnceLock::new();

/// What the program logged so far, without times and colors. The log starts at the first call.
fn logged() -> String {
    let buffer = LOG.get_or_init(|| {
        let buffer = Buffer::default();
        let writer = buffer.clone();
        tracing_subscriber::fmt().with_ansi(false).without_time().with_writer(move || writer.clone()).init();
        buffer
    });
    String::from_utf8_lossy(&buffer.0.lock().unwrap()).into_owned()
}

/// The port of a listener that is closed: connections to it are refused
fn closed_port() -> u16 {
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

fn error(text: &str) -> LinkError {
    LinkError(text.into())
}

#[test]
fn connect_now_and_exec_now() {
    let Some(server) = server() else { return };
    let mut link = Link::new("pg test", &server.conninfo, "nodenative test", false).unwrap();
    assert_eq!(link.state(), LinkState::Closed);
    link.connect_now().unwrap();
    assert_eq!(link.state(), LinkState::Ready);
    let result = link
        .exec_now(
            "SELECT 1::int8 AS one, NULL AS nothing, 'é' AS text, '2026-12-28 10:00+01'::timestamptz::text, \
             '1 day 2 hours'::interval::text, current_setting('TimeZone'), current_setting('application_name'), \
             current_setting('client_encoding')",
        )
        .unwrap();
    assert_eq!(result.status(), ResultStatus::TuplesOk);
    assert_eq!((result.rows(), result.columns()), (1, 8));
    assert_eq!((result.column_name(0), result.column_type(0)), ("one".into(), 20));
    assert_eq!((result.column_name(2), result.column_type(2)), ("text".into(), 25));
    let expected = ["1", "NULL", "é", "2026-12-28 09:00:00+00", "P1DT2H", "UTC", "nodenative test", "UTF8"];
    assert_eq!(texts(&result), [expected]);

    let created = link.exec_now("CREATE TABLE IF NOT EXISTS exec_now (a int)").unwrap();
    assert_eq!((created.status(), created.rows(), created.columns()), (ResultStatus::CommandOk, 0, 0));
    assert_eq!(format!("{created:?}"), "PgResult { status: CommandOk, rows: 0 }");
    assert_eq!(format!("{link:?}"), "Link { name: \"pg test\", state: Ready }");
}

/// The conninfo may change the defaults (application_name, connect_timeout), not the session that the nodes need
#[test]
fn the_conninfo_changes_the_defaults_only() {
    let Some(server) = server() else { return };
    let conninfo = format!(
        "{} application_name=other connect_timeout=3 options='-c TimeZone=Europe/Paris' client_encoding=LATIN1",
        server.conninfo
    );
    let mut link = Link::new("pg test", &conninfo, "nodenative test", false).unwrap();
    link.connect_now().unwrap();
    let result = link
        .exec_now(
            "SELECT current_setting('application_name'), current_setting('TimeZone'), \
             current_setting('client_encoding'), current_setting('IntervalStyle')",
        )
        .unwrap();
    assert_eq!(texts(&result), [["other", "UTC", "UTF8", "iso_8601"]]);
}

#[test]
fn notices_go_to_the_log() {
    let Some(server) = server() else { return };
    let mut link = Link::new("pg test", &server.conninfo, "nodenative test", false).unwrap();
    link.connect_now().unwrap();
    logged();
    link.exec_now("DO $$ BEGIN RAISE NOTICE 'two%lines', E'\\n'; END $$").unwrap();
    let logs = logged();
    assert!(logs.contains("pg test: postgresql: NOTICE:  two lines\n"), "{logs}");
}

#[test]
fn errors_now() {
    let Some(server) = server() else { return };
    let new =
        |conninfo: &str, application: &str| Link::new("pg test", conninfo, application, false).unwrap_err();
    assert_eq!(new("host=a\0", "test"), error("the conninfo has a NUL at 6"));
    assert_eq!(new("host=a", "te\0st"), error("the application name has a NUL at 2"));
    assert_eq!(new("\0", "").to_string(), "postgresql: the conninfo has a NUL at 0");

    let mut link = Link::new("pg test", &server.conninfo, "nodenative test", false).unwrap();
    assert_eq!(link.exec_now("SELECT 1").unwrap_err(), error("not connected"));
    link.connect_now().unwrap();
    let syntax = link.exec_now("SELEKT 1").unwrap_err().to_string();
    assert!(syntax.starts_with("postgresql: ERROR:  syntax error at or near \"SELEKT\" LINE 1"), "{syntax}");
    assert!(!syntax.contains('\n'), "{syntax}");
    assert_eq!(link.exec_now("SELECT 1/0").unwrap_err(), error("ERROR:  division by zero"));
    assert_eq!(link.exec_now("SELECT 1\0").unwrap_err(), error("the SQL has a NUL at 8"));
    assert_eq!(link.exec_now("").unwrap_err(), error("a result EmptyQuery, not CommandOk or TuplesOk"));
    assert_eq!(texts(&link.exec_now("SELECT 2").unwrap()), [["2"]], "the link goes on after an error");

    let refused = format!("host=127.0.0.1 port={} user=nn", closed_port());
    let mut link = Link::new("pg test", &refused, "nodenative test", false).unwrap();
    let why = link.connect_now().unwrap_err().to_string();
    assert!(why.starts_with("postgresql: ") && why.contains("Connection refused"), "{why}");
    assert!(!why.contains('\n'), "{why}");
    assert_eq!(link.state(), LinkState::Closed);
    let mut link = Link::new("pg test", "host='a", "nodenative test", false).unwrap();
    let why = link.connect_now().unwrap_err();
    assert_eq!(why, error("unterminated quoted string in connection info string"));
}

/// A link of logical replication runs the commands of the replication protocol
#[test]
fn replication_commands() {
    let Some(server) = server() else { return };
    let mut link = Link::new("pg test", &server.conninfo, "nodenative test", true).unwrap();
    link.connect_now().unwrap();
    let system = link.exec_now("IDENTIFY_SYSTEM").unwrap();
    assert_eq!((system.rows(), system.columns(), system.column_name(0)), (1, 4, "systemid".into()));
    let mut plain = Link::new("pg test", &server.conninfo, "nodenative test", false).unwrap();
    plain.connect_now().unwrap();
    let why = plain.exec_now("IDENTIFY_SYSTEM").unwrap_err().to_string();
    assert!(why.starts_with("postgresql: ERROR:  syntax error"), "{why}");
}

// A link on the thread of a node

/// What the poller of the node saw: its states and results, for the test's thread. Not through `with_node`: a
/// command wakes the thread.
static GOT: Mutex<Vec<String>> = Mutex::new(Vec::new());
/// The calls of the poller
static POLLS: AtomicU64 = AtomicU64::new(0);
/// The link of the next node
static CONNINFO: Mutex<String> = Mutex::new(String::new());
static REPLICATION: AtomicBool = AtomicBool::new(false);
/// The tests with a node run one after the other: they share the statics
static SERIAL: Mutex<()> = Mutex::new(());

fn got(what: String) {
    GOT.lock().unwrap_or_else(PoisonError::into_inner).push(what);
}

/// Steps its link in its poller, and takes the results of the queries it sent
struct LinkNode {
    watcher: Watcher,
    link: RefCell<Link>,
    /// The state that the poller saw last
    state: Cell<LinkState>,
    /// Queries whose results aren't over
    pending: Cell<usize>,
    /// In a COPY: libpq gives its result again until it ends
    copying: Cell<bool>,
}

impl Node for LinkNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let conninfo = CONNINFO.lock().unwrap().clone();
        let link = Link::new("pg test", &conninfo, "nodenative link", REPLICATION.load(Ordering::Relaxed))?;
        ctx.poll_due(Self::poll, |node| node.link.borrow().due());
        Ok(Self {
            watcher: ctx.watcher(),
            link: RefCell::new(link),
            state: Cell::new(LinkState::Closed),
            pending: Cell::new(0),
            copying: Cell::new(false),
        })
    }
}

impl LinkNode {
    fn poll(&self) -> bool {
        POLLS.fetch_add(1, Ordering::Relaxed);
        let mut link = self.link.borrow_mut();
        let did = link.step();
        if link.state() != self.state.get() {
            self.state.set(link.state());
            got(match link.state() {
                LinkState::Failed => format!("Failed: {}", link.error()),
                state => format!("{state:?}"),
            });
        }
        while self.pending.get() > 0 && !self.copying.get() && link.result_ready() {
            let Some(result) = link.next_result() else {
                self.pending.set(self.pending.get() - 1);
                got("done".into());
                continue;
            };
            got(match result.status() {
                ResultStatus::TuplesOk => {
                    texts(&result).iter().map(|row| row.join("|")).collect::<Vec<_>>().join(";")
                }
                ResultStatus::Failed => format!("Failed: {}", result.error_message()),
                status => format!("{status:?}"),
            });
            self.copying.set(matches!(result.status(), ResultStatus::CopyIn | ResultStatus::CopyBoth));
        }
        did
    }

    fn connect(&self) {
        self.link.borrow_mut().connect(&self.watcher);
    }

    fn send(&self, sql: &CStr) -> bool {
        self.pending.set(self.pending.get() + 1);
        self.link.borrow_mut().send(sql)
    }

    /// The data of a COPY, and its end
    fn copy(&self, lines: &[&[u8]]) -> Vec<Put> {
        let mut link = self.link.borrow_mut();
        let mut puts: Vec<Put> = lines.iter().map(|line| link.put_copy_data(line)).collect();
        puts.push(link.put_copy_end());
        self.copying.set(false);
        puts
    }

    /// The state and the error of the link
    fn state(&self) -> (LinkState, String) {
        let link = self.link.borrow();
        (link.state(), link.error().to_owned())
    }
}

/// A link node on a thread that sleeps 10 s at a time (`wait`: sleep), or spins: when it sleeps, only the socket
/// wakes it in time
fn start(conninfo: &str, replication: bool, wait: &str) -> Engine {
    GOT.lock().unwrap_or_else(PoisonError::into_inner).clear();
    *CONNINFO.lock().unwrap() = conninfo.into();
    REPLICATION.store(replication, Ordering::Relaxed);
    let mut registry = Registry::new();
    registry.add_node::<LinkNode>("Link").unwrap();
    let mut engine = Engine::new(registry);
    let config = format!(
        "threads: [{{ name: pg, interval: 10s, wait: {wait} }}]\nnodes: [{{ type: Link, name: link, thread: pg }}]"
    );
    engine.configure(&parse_yaml(&config, "link.yaml").unwrap()).unwrap();
    engine.start().unwrap();
    engine
}

fn on_node<R: Send + 'static>(engine: &mut Engine, f: impl FnOnce(&LinkNode) -> R + Send + 'static) -> R {
    engine.with_node::<LinkNode, R>("link", f).unwrap()
}

/// Waits until the poller got `expected` after what it had, 5 s at most: less than the interval of the thread
fn expect(expected: &[&str]) {
    let deadline = Instant::now() + Duration::from_secs(5);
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

/// Waits for one thing that starts with `prefix`, and returns it
fn expect_one(prefix: &str) -> String {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let mut got = GOT.lock().unwrap_or_else(PoisonError::into_inner);
        if !got.is_empty() {
            let first = got.remove(0);
            assert!(first.starts_with(prefix), "expected {prefix}..., got {first}");
            return first;
        }
        drop(got);
        assert!(Instant::now() < deadline, "expected {prefix}...");
        thread::sleep(Duration::from_millis(1));
    }
}

fn queries(wait: &str) {
    let Some(server) = server() else { return };
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    // A connect_timeout that ends while the link is ready: the thread doesn't wake for it
    let mut engine = start(&format!("{} connect_timeout=1", server.conninfo), false, wait);
    let connected = Instant::now();
    on_node(&mut engine, LinkNode::connect);
    expect(&["Connecting", "Ready"]);
    // The thread doesn't wait for the result, which comes while it sleeps
    assert!(on_node(&mut engine, |node| node.send(c"SELECT pg_sleep(0.5), 42")));
    let asked = Instant::now();
    on_node(&mut engine, |_| ());
    assert!(asked.elapsed() < Duration::from_millis(300), "the thread waited {:?}", asked.elapsed());
    expect(&["|42", "done"]);
    assert!(on_node(&mut engine, |node| node.send(c"SELECT 1; SELECT 'a', NULL")));
    expect(&["1", "a|NULL", "done"]);
    assert!(on_node(&mut engine, |node| node.send(c"")));
    expect(&["EmptyQuery", "done"]);
    assert!(on_node(&mut engine, |node| node.send(c"SELECT 1/0")));
    expect(&["Failed: ERROR:  division by zero", "done"]);
    assert!(on_node(&mut engine, |node| node.send(c"SELECT 3")));
    expect(&["3", "done"]);
    // More than the socket takes at once: the rest goes when it has room
    let long = CString::new(format!("SELECT length('{}')", "x".repeat(10 << 20))).unwrap();
    assert!(on_node(&mut engine, move |node| node.send(&long)));
    expect(&["10485760", "done"]);
    logged();
    assert!(on_node(&mut engine, |node| node.send(c"DO $$ BEGIN RAISE NOTICE 'from the node'; END $$")));
    expect(&["CommandOk", "done"]);
    let logs = logged();
    assert!(logs.contains("pg test: postgresql: NOTICE:  from the node\n"), "{logs}");
    assert_eq!(on_node(&mut engine, |node| node.state()), (LinkState::Ready, String::new()));
    if wait == "sleep" {
        thread::sleep(Duration::from_millis(1100).saturating_sub(connected.elapsed()));
        let polls = POLLS.load(Ordering::Relaxed);
        thread::sleep(Duration::from_millis(300));
        assert!(POLLS.load(Ordering::Relaxed) <= polls + 1, "the thread sleeps");
    }
    // libpq refuses a query while one runs: the link fails
    let refused = on_node(&mut engine, |node| (node.send(c"SELECT pg_sleep(0.1)"), node.send(c"SELECT 1")));
    assert_eq!(refused, (true, false));
    let (state, why) = on_node(&mut engine, |node| node.state());
    assert_eq!((state, why.as_str()), (LinkState::Failed, "another command is already in progress"));
    expect(&["Failed: another command is already in progress"]);
    engine.stop().unwrap();
}

#[test]
fn queries_on_a_thread_that_sleeps() {
    queries("sleep");
}

#[test]
fn queries_on_a_thread_that_spins() {
    queries("spin");
}

#[test]
fn copy_in() {
    let Some(server) = server() else { return };
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    server.sql("DROP TABLE IF EXISTS copied; CREATE TABLE copied (a int, b text)");
    let mut engine = start(&server.conninfo, false, "sleep");
    on_node(&mut engine, LinkNode::connect);
    expect(&["Connecting", "Ready"]);
    assert!(on_node(&mut engine, |node| node.send(c"COPY copied FROM STDIN")));
    expect(&["CopyIn"]);
    let puts = on_node(&mut engine, |node| node.copy(&[b"1\tone\n", b"2\t\\N\n"]));
    assert_eq!(puts, [Put::Queued; 3]);
    expect(&["CommandOk", "done"]);
    let rows = server.sql("SELECT a, b FROM copied ORDER BY a");
    assert_eq!(rows, [[Some("1".into()), Some("one".into())], [Some("2".into()), None]]);

    assert!(on_node(&mut engine, |node| node.send(c"COPY copied FROM STDIN")));
    expect(&["CopyIn"]);
    assert_eq!(on_node(&mut engine, |node| node.copy(&[b"x\ty\n"])), [Put::Queued; 2]);
    let failed = expect_one("Failed: ");
    assert!(failed.starts_with("Failed: ERROR:  invalid input syntax for type integer: \"x\""), "{failed}");
    expect(&["done"]);

    // Out of a COPY, libpq refuses the data, and the link fails
    let put = on_node(&mut engine, |node| node.link.borrow_mut().put_copy_data(b"3\tthree\n"));
    assert_eq!(put, Put::Error);
    // libpq adds its messages to those of the last query
    let (state, why) = on_node(&mut engine, |node| node.state());
    assert_eq!(state, LinkState::Failed);
    assert!(
        why.starts_with("ERROR:  invalid input syntax") && why.ends_with(" no COPY in progress"),
        "{why}"
    );
    expect(&[&format!("Failed: {why}")]);
    engine.stop().unwrap();
}

/// A COPY waits for a lock, and the server stops reading: libpq keeps the data, and the link never blocks the
/// thread. Once the lock is free, the link sends the data as the socket has room.
fn copy_without_blocking(go_on: bool) {
    const ROWS: usize = 100_000;
    let Some(server) = server() else { return };
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    server.sql("DROP TABLE IF EXISTS locked; CREATE TABLE locked (a int PRIMARY KEY, b text)");
    let mut engine = start(&server.conninfo, false, "sleep");
    if go_on {
        on_node(&mut engine, |node| {
            let mut link = node.link.borrow_mut();
            link.connect_now().unwrap();
            link.go_on(&node.watcher);
        });
        expect(&["Ready"]);
    } else {
        on_node(&mut engine, LinkNode::connect);
        expect(&["Connecting", "Ready"]);
    }
    let mut other = Link::new("pg test", &server.conninfo, "nodenative other", false).unwrap();
    other.connect_now().unwrap();
    other.exec_now("BEGIN").unwrap();
    other.exec_now("INSERT INTO locked VALUES (1)").unwrap();
    assert!(on_node(&mut engine, |node| node.send(c"COPY locked FROM STDIN")));
    expect(&["CopyIn"]);
    // A link that blocks would wait for the lock for good: the other transaction ends after 3 s then
    let (done, waited) = mpsc::channel::<()>();
    let watchdog = thread::spawn(move || {
        if waited.recv_timeout(Duration::from_secs(3)).is_err() {
            server.terminate("nodenative other");
        }
    });
    let started = Instant::now();
    let puts = on_node(&mut engine, |node| {
        let rows: String = (1..=ROWS).map(|n| format!("{n}\t{}\n", "x".repeat(100))).collect();
        node.copy(&rows.as_bytes().chunks(1 << 16).collect::<Vec<_>>())
    });
    assert!(started.elapsed() < Duration::from_secs(1), "the puts waited {:?}", started.elapsed());
    assert!(puts.iter().all(|&put| put == Put::Queued), "{puts:?}");
    other.exec_now("ROLLBACK").unwrap();
    done.send(()).unwrap();
    watchdog.join().unwrap();
    expect(&["CommandOk", "done"]);
    assert_eq!(server.sql("SELECT count(*) FROM locked"), [[Some(ROWS.to_string())]]);
    engine.stop().unwrap();
}

#[test]
fn copy_without_blocking_after_connect() {
    copy_without_blocking(false);
}

#[test]
fn copy_without_blocking_after_go_on() {
    copy_without_blocking(true);
}

/// A proxy to the server whose queue of connections is full until `delay`: the SYN of a client waits (dropped, then
/// sent again after about 1 s), and its connect ends later. Its port.
fn slow_proxy(server: u16, delay: Duration) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    // SAFETY: a socket that listens, given a queue of one connection (0 is the default of the system on macOS)
    assert_eq!(unsafe { libc::listen(std::os::fd::AsRawFd::as_raw_fd(&listener), 1) }, 0);
    let mut queued = Vec::new();
    while let Ok(stream) = TcpStream::connect_timeout(&address, Duration::from_millis(200)) {
        queued.push(stream);
        assert!(queued.len() < 16, "the queue of the proxy is never full");
    }
    thread::spawn(move || {
        thread::sleep(delay);
        drop(queued);
        for client in listener.incoming() {
            let Ok(client) = client else { return };
            let Ok(server) = TcpStream::connect(("127.0.0.1", server)) else { return };
            for (mut from, mut to) in
                [(client.try_clone().unwrap(), server.try_clone().unwrap()), (server, client)]
            {
                thread::spawn(move || {
                    let _ = std::io::copy(&mut from, &mut to);
                    let _ = to.shutdown(std::net::Shutdown::Both);
                });
            }
        }
    });
    address.port()
}

/// A connect that the server accepts late: the link waits until its socket is connected, then goes on
#[test]
fn a_slow_connect() {
    let Some(server) = server() else { return };
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let port: u16 =
        server.conninfo.split("port=").nth(1).unwrap().split(' ').next().unwrap().parse().unwrap();
    let proxy = slow_proxy(port, Duration::from_millis(600));
    let conninfo = server.conninfo.replace(&format!("port={port}"), &format!("port={proxy}"));
    let mut engine = start(&conninfo, false, "sleep");
    let started = Instant::now();
    on_node(&mut engine, LinkNode::connect);
    expect(&["Connecting"]);
    thread::sleep(Duration::from_millis(450));
    let got = GOT.lock().unwrap_or_else(PoisonError::into_inner).clone();
    assert!(got.is_empty(), "{got:?}");
    expect(&["Ready"]);
    let waited = started.elapsed();
    assert!(waited > Duration::from_millis(600), "{waited:?}");
    assert!(on_node(&mut engine, |node| node.send(c"SELECT 5")));
    expect(&["5", "done"]);
    engine.stop().unwrap();
}

/// The server ends the connection: the link fails, stops watching its socket (else the thread would wake again and
/// again), and connects again
#[test]
fn a_link_that_the_server_ends() {
    let Some(server) = server() else { return };
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut engine = start(&server.conninfo, false, "sleep");
    on_node(&mut engine, LinkNode::connect);
    expect(&["Connecting", "Ready"]);
    server.terminate("nodenative link");
    let failed = expect_one("Failed: ");
    assert!(failed.len() > "Failed: ".len(), "{failed}");
    thread::sleep(Duration::from_millis(50));
    let polls = POLLS.load(Ordering::Relaxed);
    thread::sleep(Duration::from_millis(300));
    assert_eq!(POLLS.load(Ordering::Relaxed), polls, "the thread sleeps");
    on_node(&mut engine, LinkNode::connect);
    expect(&["Connecting", "Ready"]);
    assert!(on_node(&mut engine, |node| node.send(c"SELECT 4")));
    expect(&["4", "done"]);
    engine.stop().unwrap();
}

#[test]
fn connections_that_fail() {
    let Some(server) = server() else { return };
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    // A server that closes each connection at once: the socket wakes the thread
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let closer = thread::spawn(move || drop(listener.accept()));
    let mut engine = start(&format!("host=127.0.0.1 port={port} user=nn"), false, "sleep");
    on_node(&mut engine, LinkNode::connect);
    expect(&["Connecting"]);
    let failed = expect_one("Failed: ");
    assert!(failed.contains("server closed the connection unexpectedly"), "{failed}");
    closer.join().unwrap();
    engine.stop().unwrap();

    // A server that never answers: the thread sleeps while the link waits to read, and wakes at connect_timeout,
    // which libpq doesn't check without blocking
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let (stop, stopped) = std::sync::mpsc::channel::<()>();
    let silent = thread::spawn(move || {
        let _streams = [(); 3].map(|()| listener.accept().unwrap());
        let _ = stopped.recv();
    });
    for (timeout, due) in [("", Some(10)), (" connect_timeout=0", None)] {
        let mut engine = start(&format!("host=127.0.0.1 port={port} user=nn{timeout}"), false, "sleep");
        on_node(&mut engine, LinkNode::connect);
        expect(&["Connecting"]);
        let left = on_node(&mut engine, |node| node.link.borrow().due().map(|due| due - Instant::now()));
        assert_eq!(left.map(|left| left.as_secs_f64().round() as u64), due, "{timeout}");
        engine.stop().unwrap();
    }
    let started = Instant::now();
    let mut engine = start(&format!("host=127.0.0.1 port={port} user=nn connect_timeout=1"), false, "sleep");
    on_node(&mut engine, LinkNode::connect);
    expect(&["Connecting"]);
    thread::sleep(Duration::from_millis(100));
    let polls = POLLS.load(Ordering::Relaxed);
    thread::sleep(Duration::from_millis(300));
    assert!(POLLS.load(Ordering::Relaxed) <= polls + 1, "the thread sleeps");
    expect(&["Failed: timeout expired: no connection after 1 s (connect_timeout)"]);
    let waited = started.elapsed();
    assert!(waited >= Duration::from_secs(1) && waited < Duration::from_secs(3), "{waited:?}");
    stop.send(()).unwrap();
    silent.join().unwrap();
    engine.stop().unwrap();

    // Refused: at once on some systems, else after a step
    let mut engine = start(&format!("host=127.0.0.1 port={} user=nn", closed_port()), false, "sleep");
    on_node(&mut engine, LinkNode::connect);
    let mut failed = expect_one("");
    if failed == "Connecting" {
        failed = expect_one("Failed: ");
    }
    assert!(failed.starts_with("Failed: ") && failed.contains("Connection refused"), "{failed}");
    engine.stop().unwrap();

    // A conninfo that doesn't parse: at once
    let mut engine = start("host='a", false, "sleep");
    let state = on_node(&mut engine, |node| {
        node.connect();
        node.state()
    });
    let why = "unterminated quoted string in connection info string";
    assert_eq!(state, (LinkState::Failed, why.into()));
    expect(&[&format!("Failed: {why}")]);
    engine.stop().unwrap();

    // Without a connection: nothing to do, and what needs one fails
    let mut engine = start(&server.conninfo, false, "sleep");
    let closed = on_node(&mut engine, |node| {
        let mut link = node.link.borrow_mut();
        let idle = (link.step(), link.result_ready(), link.next_result().is_none());
        let mut failed = Vec::new();
        let mut state = |link: &mut Link| {
            failed.push((link.state(), link.error().to_owned()));
            link.close();
        };
        link.go_on(&node.watcher);
        state(&mut link);
        assert!(!link.send(c"SELECT 1"));
        state(&mut link);
        assert_eq!(link.put_copy_data(b"1\n"), Put::Error);
        state(&mut link);
        assert_eq!(link.put_copy_end(), Put::Error);
        state(&mut link);
        (idle, failed)
    });
    assert_eq!(closed.0, (false, true, true));
    assert_eq!(closed.1, vec![(LinkState::Failed, "not connected".to_owned()); 4]);
    engine.stop().unwrap();
}

/// After the checks of `connect_now`, the link goes on without blocking: a stream of logical replication starts
#[test]
fn replication_goes_on() {
    let Some(server) = server() else { return };
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut engine = start(&server.conninfo, true, "sleep");
    let slot = on_node(&mut engine, |node| {
        let mut link = node.link.borrow_mut();
        link.connect_now().unwrap();
        let slot = link.exec_now("CREATE_REPLICATION_SLOT nn_link TEMPORARY LOGICAL pgoutput").unwrap();
        link.go_on(&node.watcher);
        texts(&slot)[0][0].clone()
    });
    assert_eq!(slot, "nn_link");
    expect(&["Ready"]);
    let sql = c"START_REPLICATION SLOT nn_link LOGICAL 0/0 (proto_version '1', publication_names 'none')";
    assert!(on_node(&mut engine, |node| node.send(sql)));
    expect(&["CopyBoth"]);
    engine.stop().unwrap();
}
