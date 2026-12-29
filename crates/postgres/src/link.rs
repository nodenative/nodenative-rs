//! [`Link`]: a connection of libpq on the thread of a node, which it never blocks once the engine runs. As `pg::Link`
//! of the C++ version (`PgLink`).

use std::borrow::Cow;
use std::ffi::{CStr, CString, c_char, c_int, c_void};
use std::os::fd::{AsRawFd, BorrowedFd, OwnedFd};
use std::ptr::{self, NonNull};
use std::time::{Duration, Instant};

use nodenative_engine::{Interest, Watched, Watcher};
use tracing::info;

use crate::libpq::{
    CONNECTION_BAD, CONNECTION_OK, PGRES_POLLING_FAILED, PGRES_POLLING_OK, PGRES_POLLING_WRITING, PGconn,
    PGresult, PQclear, PQconnectPoll, PQconnectStartParams, PQconnectdbParams, PQconninfo, PQconninfoFree,
    PQconsumeInput, PQerrorMessage, PQexec, PQfinish, PQflush, PQfname, PQftype, PQgetResult, PQgetisnull,
    PQgetlength, PQgetvalue, PQisBusy, PQnfields, PQntuples, PQputCopyData, PQputCopyEnd,
    PQresultErrorMessage, PQresultStatus, PQsendQuery, PQsetNoticeProcessor, PQsetnonblocking, PQsocket,
    PQstatus,
};

/// The options of every session, which the conninfo can't change: times in UTC and ISO 8601, as the nodes read and
/// write them
const SESSION_OPTIONS: &CStr = c"-c DateStyle=ISO -c TimeZone=UTC -c IntervalStyle=iso_8601";
/// libpq had no memory for a connection
const NO_CONNECTION: &str = "libpq can't allocate a connection";
/// A call that needs a connection, on a link that has none
const NOT_CONNECTED: &str = "not connected";

/// An error of libpq or of the server, on one line
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("postgresql: {0}")]
pub struct LinkError(pub String);

/// Where a [`Link`] is
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LinkState {
    /// No connection: at first, and after [`Link::close`]
    Closed,
    /// [`Link::connect`] started, and [`Link::step`] goes on
    Connecting,
    /// Connected
    Ready,
    /// The connection failed: [`Link::error`] says why
    Failed,
}

/// What [`Link::put_copy_data`] and [`Link::put_copy_end`] did
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Put {
    /// libpq has it, and [`Link::step`] sends it
    Queued,
    /// libpq's buffer is full: again after a [`Link::step`]
    Later,
    /// libpq refused it: the link failed
    Error,
}

impl Put {
    /// Of what `PQputCopyData` or `PQputCopyEnd` returned
    fn of(result: c_int) -> Self {
        match result {
            1 => Self::Queued,
            0 => Self::Later,
            _ => Self::Error,
        }
    }
}

/// What a [`PgResult`] is
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResultStatus {
    /// The query was empty
    EmptyQuery,
    /// A command without rows ran
    CommandOk,
    /// A query ran, and the result has its rows
    TuplesOk,
    /// A `COPY ... FROM STDIN` waits for its data: [`Link::put_copy_data`], then [`Link::put_copy_end`]
    CopyIn,
    /// A `START_REPLICATION` streams
    CopyBoth,
    /// The query failed: [`PgResult::error_message`] says why
    Failed,
    /// Another status of `libpq-fe.h`, of a mode that the link doesn't use
    Other(c_int),
}

impl ResultStatus {
    /// Of an `ExecStatusType`
    fn of(status: c_int) -> Self {
        match status {
            0 => Self::EmptyQuery,
            1 => Self::CommandOk,
            2 => Self::TuplesOk,
            4 => Self::CopyIn,
            5 | 7 => Self::Failed,
            8 => Self::CopyBoth,
            other => Self::Other(other),
        }
    }
}

/// A connection to PostgreSQL through libpq, on the thread of a node. Before the start, [`connect_now`] and
/// [`exec_now`] wait, for the checks of a node; then [`go_on`] or [`connect`] make it non-blocking, and the node calls
/// [`step`] in a poller: its socket wakes the thread when it sleeps. Not `Send`: it stays on its thread.
///
/// The session has times in UTC and ISO 8601 (`DateStyle=ISO`, `TimeZone=UTC`, `IntervalStyle=iso_8601`) and texts in
/// UTF-8, whatever the conninfo says. The notices of the server go to the log, after the name of the link.
///
/// [`connect_now`]: Self::connect_now
/// [`exec_now`]: Self::exec_now
/// [`go_on`]: Self::go_on
/// [`connect`]: Self::connect
/// [`step`]: Self::step
pub struct Link {
    /// A copy of libpq's socket: dropped before libpq may close it
    watched: Option<Watched<OwnedFd>>,
    conn: Option<Conn>,
    /// The name in the log of the notices, boxed: libpq keeps its address
    notices: Box<Notices>,
    conninfo: CString,
    application_name: CString,
    replication: bool,
    watcher: Option<Watcher>,
    state: LinkState,
    error: String,
    /// Watched for writes
    writable: bool,
    /// libpq holds output
    flush_pending: bool,
    /// What `PQconnectPoll` waits for
    polling: c_int,
    /// When a connect fails, of its `connect_timeout`: libpq checks it only when it waits
    deadline: Option<Instant>,
}

/// A connection of libpq, finished when it drops. Its methods call libpq on it.
struct Conn(NonNull<PGconn>);

impl Conn {
    fn ptr(&self) -> *mut PGconn {
        self.0.as_ptr()
    }

    /// `PQstatus`
    fn status(&self) -> c_int {
        // SAFETY: a connection
        unsafe { PQstatus(self.ptr()) }
    }

    /// libpq's message, on one line
    fn error(&self) -> String {
        // SAFETY: a connection, and its message: a C string that lives until the next call on it
        let message = one_line(unsafe { CStr::from_ptr(PQerrorMessage(self.ptr())) });
        if message.is_empty() { "the connection failed".into() } else { message }
    }

    /// `PQsocket`: negative without one
    fn socket(&self) -> c_int {
        // SAFETY: a connection
        unsafe { PQsocket(self.ptr()) }
    }

    /// `PQsetnonblocking`: false if libpq refused
    fn set_nonblocking(&self) -> bool {
        // SAFETY: a connection
        unsafe { PQsetnonblocking(self.ptr(), 1) == 0 }
    }

    /// `PQconnectPoll`
    fn connect_poll(&self) -> c_int {
        // SAFETY: a connection
        unsafe { PQconnectPoll(self.ptr()) }
    }

    /// `PQflush`: 0 if all is sent, 1 if some is left, -1 on an error
    fn flush(&self) -> c_int {
        // SAFETY: a connection
        unsafe { PQflush(self.ptr()) }
    }

    /// `PQconsumeInput`: false on an error
    fn consume_input(&self) -> bool {
        // SAFETY: a connection
        unsafe { PQconsumeInput(self.ptr()) != 0 }
    }

    /// `PQexec`
    fn exec(&self, sql: &CStr) -> Option<PgResult> {
        // SAFETY: a connection, and a C string
        PgResult::new(unsafe { PQexec(self.ptr(), sql.as_ptr()) })
    }

    /// `PQsendQuery`: false if libpq refused
    fn send_query(&self, sql: &CStr) -> bool {
        // SAFETY: a connection, and a C string
        unsafe { PQsendQuery(self.ptr(), sql.as_ptr()) != 0 }
    }

    /// `PQputCopyData`
    fn put_copy_data(&self, data: &[u8], length: c_int) -> c_int {
        debug_assert_eq!(usize::try_from(length).ok(), Some(data.len()));
        // SAFETY: a connection, and `length` bytes at `data`
        unsafe { PQputCopyData(self.ptr(), data.as_ptr().cast::<c_char>(), length) }
    }

    /// `PQputCopyEnd`, without an error message
    fn put_copy_end(&self) -> c_int {
        // SAFETY: a connection, and no message
        unsafe { PQputCopyEnd(self.ptr(), ptr::null()) }
    }

    /// `PQisBusy`
    fn is_busy(&self) -> bool {
        // SAFETY: a connection
        unsafe { PQisBusy(self.ptr()) != 0 }
    }

    /// Its `connect_timeout`: none for 0 or less. Exact: libpq before 17 makes 1 s 2 s when it waits.
    fn connect_timeout(&self) -> Option<Duration> {
        // SAFETY: a connection; its options, an array that ends with a null keyword, freed once below
        let options = unsafe { PQconninfo(self.ptr()) };
        let mut seconds = None;
        let mut option = options;
        // SAFETY: options of the array, up to the one with a null keyword, whose texts are C strings or null
        while !option.is_null() && unsafe { !(*option).keyword.is_null() } {
            // SAFETY: the same
            let (keyword, value) = unsafe { (CStr::from_ptr((*option).keyword), (*option).val) };
            if keyword == c"connect_timeout" && !value.is_null() {
                // SAFETY: a C string of the option
                seconds =
                    unsafe { CStr::from_ptr(value) }.to_str().ok().and_then(|text| text.trim().parse().ok());
            }
            // SAFETY: the next option of the array, at most the last one, with a null keyword
            option = unsafe { option.add(1) };
        }
        // SAFETY: the options of PQconninfo
        unsafe { PQconninfoFree(options) };
        seconds.filter(|&seconds| seconds > 0).map(Duration::from_secs)
    }

    /// `PQgetResult`
    fn get_result(&self) -> Option<PgResult> {
        // SAFETY: a connection
        PgResult::new(unsafe { PQgetResult(self.ptr()) })
    }
}

impl Drop for Conn {
    fn drop(&mut self) {
        // SAFETY: a connection of libpq, finished once
        unsafe { PQfinish(self.0.as_ptr()) }
    }
}

/// What the notices of a connection are logged with
struct Notices {
    name: String,
}

impl Link {
    /// A closed link. `name`: of its notices in the log. `conninfo`: a connection string or URI of libpq, whose
    /// `connect_timeout` is 10 s unless it says otherwise. `application_name`: unless the conninfo has one.
    /// `replication`: a connection of logical replication (`replication=database`).
    ///
    /// Errors: a NUL in `conninfo` or `application_name`.
    pub fn new(
        name: &str,
        conninfo: &str,
        application_name: &str,
        replication: bool,
    ) -> Result<Self, LinkError> {
        let c_string = |what: &str, text: &str| {
            CString::new(text).map_err(|e| LinkError(format!("{what} has a NUL at {}", e.nul_position())))
        };
        Ok(Self {
            watched: None,
            conn: None,
            notices: Box::new(Notices { name: name.to_owned() }),
            conninfo: c_string("the conninfo", conninfo)?,
            application_name: c_string("the application name", application_name)?,
            replication,
            watcher: None,
            state: LinkState::Closed,
            error: String::new(),
            writable: false,
            flush_pending: false,
            polling: PGRES_POLLING_WRITING,
            deadline: None,
        })
    }

    /// Connects and waits, for the checks before the start
    pub fn connect_now(&mut self) -> Result<(), LinkError> {
        self.close();
        let conn = self.start(true).ok_or_else(|| LinkError(NO_CONNECTION.into()))?;
        if conn.status() != CONNECTION_OK {
            return Err(LinkError(conn.error()));
        }
        self.set_notices(&conn);
        self.conn = Some(conn);
        self.state = LinkState::Ready;
        Ok(())
    }

    /// Runs SQL and waits, on a connection of [`connect_now`](Self::connect_now): its result if it ran (`CommandOk`
    /// or `TuplesOk`), else the server's message
    pub fn exec_now(&mut self, sql: &str) -> Result<PgResult, LinkError> {
        let conn = self.conn.as_ref().ok_or_else(|| LinkError(NOT_CONNECTED.into()))?;
        let sql =
            CString::new(sql).map_err(|e| LinkError(format!("the SQL has a NUL at {}", e.nul_position())))?;
        let result = conn.exec(&sql).ok_or_else(|| LinkError(conn.error()))?;
        match result.status() {
            ResultStatus::CommandOk | ResultStatus::TuplesOk => Ok(result),
            ResultStatus::Failed => Err(LinkError(result.error_message())),
            other => Err(LinkError(format!("a result {other:?}, not CommandOk or TuplesOk"))),
        }
    }

    /// After the checks: the connection goes on without blocking, its socket watched by `watcher`, of the node's
    /// thread. Failed if libpq refuses.
    pub fn go_on(&mut self, watcher: &Watcher) {
        self.watcher = Some(watcher.clone());
        let Some(conn) = &self.conn else { return self.fail(NOT_CONNECTED.into()) };
        if !conn.set_nonblocking() {
            let why = conn.error();
            return self.fail(why);
        }
        self.watch(false);
    }

    /// Starts connecting without waiting, its socket watched by `watcher`, of the node's thread: [`step`](Self::step)
    /// goes on. Failed if libpq can't start, such as with a conninfo that doesn't parse.
    pub fn connect(&mut self, watcher: &Watcher) {
        self.close();
        self.watcher = Some(watcher.clone());
        let Some(conn) = self.start(false) else { return self.fail(NO_CONNECTION.into()) };
        if conn.status() == CONNECTION_BAD {
            return self.fail(conn.error());
        }
        self.set_notices(&conn);
        self.deadline = conn.connect_timeout().map(|timeout| Instant::now() + timeout);
        self.conn = Some(conn);
        self.state = LinkState::Connecting;
        // libpq's protocol: wait until the socket is writable, then call PQconnectPoll
        self.polling = PGRES_POLLING_WRITING;
        self.watch(true);
    }

    /// In a poller of the node: advances the connection, sends what libpq holds and reads what came. True if it did
    /// something. The state may be [`Failed`](LinkState::Failed) then, and [`error`](Self::error) says why.
    pub fn step(&mut self) -> bool {
        match self.state {
            LinkState::Closed | LinkState::Failed => false,
            LinkState::Connecting => self.step_connecting(),
            LinkState::Ready => self.step_ready(),
        }
    }

    /// When [`step`](Self::step) has work without its socket: the `connect_timeout` of a connect. A node that sleeps
    /// wakes then (`poll_due`).
    pub fn due(&self) -> Option<Instant> {
        self.deadline.filter(|_| self.state == LinkState::Connecting)
    }

    fn step_connecting(&mut self) -> bool {
        if let Some(deadline) = self.deadline
            && Instant::now() >= deadline
        {
            let timeout = self.conn.as_ref().and_then(Conn::connect_timeout).unwrap_or_default();
            self.fail(format!(
                "timeout expired: no connection after {} s (connect_timeout)",
                timeout.as_secs()
            ));
            return true;
        }
        // Only when the socket is ready for what libpq waits for: called before a connect ends, libpq takes the
        // socket as connected, its first message stays in its buffer, and both sides wait to read
        if let Some(watched) = &self.watched {
            let events = if self.polling == PGRES_POLLING_WRITING { libc::POLLOUT } else { libc::POLLIN };
            let mut ready = libc::pollfd { fd: watched.as_raw_fd(), events, revents: 0 };
            // SAFETY: one pollfd, of a socket that the link owns, and no wait
            if unsafe { libc::poll(&mut ready, 1, 0) } == 0 {
                return false;
            }
        }
        // libpq may close the socket and open another one (the next address of the host, a retry without
        // encryption): its copy goes first
        self.watched = None;
        let Some(conn) = &self.conn else { return false };
        self.polling = conn.connect_poll();
        if self.polling == PGRES_POLLING_FAILED {
            let why = conn.error();
            self.fail(why);
            return true;
        }
        if self.polling == PGRES_POLLING_OK {
            if !conn.set_nonblocking() {
                let why = conn.error();
                self.fail(why);
                return true;
            }
            self.state = LinkState::Ready;
            self.watch(false);
            return true;
        }
        self.watch(self.polling == PGRES_POLLING_WRITING);
        false
    }

    fn step_ready(&mut self) -> bool {
        let Some(conn) = &self.conn else { return false };
        let mut did = false;
        if self.flush_pending {
            let flushed = conn.flush();
            if flushed < 0 {
                let why = conn.error();
                self.fail(why);
                return true;
            }
            did = flushed == 0;
            self.flush_pending = flushed == 1;
        }
        if !conn.consume_input() {
            let why = conn.error();
            self.fail(why);
            return true;
        }
        if self.flush_pending != self.writable {
            self.watch(self.flush_pending);
        }
        did
    }

    /// Sends a query without waiting: its results come in [`next_result`](Self::next_result). False, and Failed, if
    /// libpq refuses it. A C string: built once, before the start.
    pub fn send(&mut self, sql: &CStr) -> bool {
        let Some(conn) = &self.conn else {
            self.fail(NOT_CONNECTED.into());
            return false;
        };
        if !conn.send_query(sql) {
            let why = conn.error();
            self.fail(why);
            return false;
        }
        self.flush_pending = true;
        true
    }

    /// Queues data of a `COPY ... FROM STDIN` without waiting, which libpq copies
    pub fn put_copy_data(&mut self, data: &[u8]) -> Put {
        let length = match copy_length(data.len()) {
            Ok(length) => length,
            Err(why) => {
                self.fail(why);
                return Put::Error;
            }
        };
        let put = self.conn.as_ref().map_or(Put::Error, |conn| Put::of(conn.put_copy_data(data, length)));
        self.put(put)
    }

    /// Ends the data of a `COPY ... FROM STDIN`: its result comes next
    pub fn put_copy_end(&mut self) -> Put {
        let put = self.conn.as_ref().map_or(Put::Error, |conn| Put::of(conn.put_copy_end()));
        self.put(put)
    }

    fn put(&mut self, put: Put) -> Put {
        match put {
            Put::Error => self.fail(self.conn.as_ref().map_or_else(|| NOT_CONNECTED.into(), Conn::error)),
            // step() sends it, or what made the buffer full
            Put::Queued | Put::Later => self.flush_pending = true,
        }
        put
    }

    /// A result is ready: [`next_result`](Self::next_result) doesn't wait
    pub fn result_ready(&self) -> bool {
        self.conn.as_ref().is_none_or(|conn| !conn.is_busy())
    }

    /// The next result of the query, once [`result_ready`](Self::result_ready): none when its results are over, or
    /// without a connection
    pub fn next_result(&mut self) -> Option<PgResult> {
        self.conn.as_ref().and_then(Conn::get_result)
    }

    /// Fails the link: [`Failed`](LinkState::Failed), with why. Its socket is no longer watched: libpq may have
    /// closed it.
    pub fn fail(&mut self, why: String) {
        self.watched = None;
        self.state = LinkState::Failed;
        self.error = why;
    }

    /// Stops watching its socket and closes the connection: [`Closed`](LinkState::Closed)
    pub fn close(&mut self) {
        self.watched = None;
        self.conn = None;
        self.state = LinkState::Closed;
        self.writable = false;
        self.flush_pending = false;
    }

    /// Where it is
    pub fn state(&self) -> LinkState {
        self.state
    }

    /// Why it failed
    pub fn error(&self) -> &str {
        &self.error
    }

    /// Connects without waiting, or with: libpq's arrays of keywords. Those before `dbname` are defaults that the
    /// conninfo may change; those after it, the nodes need.
    fn start(&self, wait: bool) -> Option<Conn> {
        let mut keywords = [
            c"connect_timeout".as_ptr(),
            c"application_name".as_ptr(),
            c"dbname".as_ptr(),
            c"options".as_ptr(),
            c"client_encoding".as_ptr(),
            ptr::null(),
            ptr::null(),
        ];
        let mut values = [
            c"10".as_ptr(),
            self.application_name.as_ptr(),
            self.conninfo.as_ptr(),
            SESSION_OPTIONS.as_ptr(),
            c"UTF8".as_ptr(),
            ptr::null(),
            ptr::null(),
        ];
        if self.replication {
            keywords[5] = c"replication".as_ptr();
            values[5] = c"database".as_ptr();
        }
        let (keywords, values) = (keywords.as_ptr(), values.as_ptr());
        // SAFETY: two arrays of C strings that end with a null, which libpq copies
        let conn = unsafe {
            if wait {
                PQconnectdbParams(keywords, values, 1)
            } else {
                PQconnectStartParams(keywords, values, 1)
            }
        };
        NonNull::new(conn).map(Conn)
    }

    fn set_notices(&self, conn: &Conn) {
        let notices = ptr::from_ref::<Notices>(&self.notices).cast_mut().cast::<c_void>();
        // SAFETY: a connection, and the boxed Notices of the link, which finishes the connection before it drops them
        unsafe { PQsetNoticeProcessor(conn.ptr(), Some(log_notice), notices) };
    }

    /// Watches the socket of the connection, for writes too if `writable`
    fn watch(&mut self, writable: bool) {
        self.writable = writable;
        let interest = if writable { Interest::ReadWrite } else { Interest::Read };
        let watched = match &self.watched {
            Some(watched) => watched.set_interest(interest),
            None => {
                let (Some(conn), Some(watcher)) = (&self.conn, &self.watcher) else { return };
                let socket = conn.socket();
                if socket < 0 {
                    return;
                }
                // SAFETY: libpq's socket, open now: PQsocket returned it. The copy is the link's, which drops it
                // before libpq may close the socket, so that the poller never has a socket that was closed.
                let copy = unsafe { BorrowedFd::borrow_raw(socket) }.try_clone_to_owned();
                copy.and_then(|copy| watcher.watch(copy, interest))
                    .map(|watched| self.watched = Some(watched))
            }
        };
        if let Err(e) = watched {
            self.fail(format!("can't watch its socket: {e}"));
        }
    }
}

impl Drop for Link {
    fn drop(&mut self) {
        self.close(); // before the notices drop
    }
}

impl std::fmt::Debug for Link {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Link").field("name", &self.notices.name).field("state", &self.state).finish()
    }
}

/// A result of libpq, cleared when it drops
pub struct PgResult(NonNull<PGresult>);

impl PgResult {
    fn new(result: *mut PGresult) -> Option<Self> {
        NonNull::new(result).map(Self)
    }

    /// What it is
    pub fn status(&self) -> ResultStatus {
        // SAFETY: a result
        ResultStatus::of(unsafe { PQresultStatus(self.0.as_ptr()) })
    }

    /// The server's message of a result that failed, on one line: empty for one that didn't
    pub fn error_message(&self) -> String {
        // SAFETY: a result, and its message: a C string that lives as long
        one_line(unsafe { CStr::from_ptr(PQresultErrorMessage(self.0.as_ptr())) })
    }

    /// Its rows
    pub fn rows(&self) -> usize {
        // SAFETY: a result
        unsafe { PQntuples(self.0.as_ptr()) }.try_into().unwrap_or(0)
    }

    /// Its columns
    pub fn columns(&self) -> usize {
        // SAFETY: a result
        unsafe { PQnfields(self.0.as_ptr()) }.try_into().unwrap_or(0)
    }

    /// The name of a column. Panics: a column out of the result.
    pub fn column_name(&self, column: usize) -> Cow<'_, str> {
        let column = self.column(column);
        // SAFETY: a column of the result, whose name lives as long
        unsafe { CStr::from_ptr(PQfname(self.0.as_ptr(), column)) }.to_string_lossy()
    }

    /// The type of a column: its oid in `pg_type`. Panics: a column out of the result.
    pub fn column_type(&self, column: usize) -> u32 {
        // SAFETY: a column of the result
        unsafe { PQftype(self.0.as_ptr(), self.column(column)) }
    }

    /// A value as text, none for a null. Panics: a cell out of the result.
    pub fn value(&self, row: usize, column: usize) -> Option<&[u8]> {
        assert!(row < self.rows(), "row {row} of {}", self.rows());
        let (result, column) = (self.0.as_ptr(), self.column(column));
        let row = c_int::try_from(row).expect("less than PQntuples");
        // SAFETY: a cell of the result
        if unsafe { PQgetisnull(result, row, column) } != 0 {
            return None;
        }
        // SAFETY: a cell of the result, whose value lives as long, `PQgetlength` bytes
        let (value, length) = unsafe { (PQgetvalue(result, row, column), PQgetlength(result, row, column)) };
        let length = usize::try_from(length).unwrap_or(0);
        // SAFETY: `length` bytes at `value`, which live as long as the result
        Some(unsafe { std::slice::from_raw_parts(value.cast::<u8>(), length) })
    }

    fn column(&self, column: usize) -> c_int {
        assert!(column < self.columns(), "column {column} of {}", self.columns());
        c_int::try_from(column).expect("less than PQnfields")
    }
}

impl Drop for PgResult {
    fn drop(&mut self) {
        // SAFETY: a result, cleared once
        unsafe { PQclear(self.0.as_ptr()) }
    }
}

impl std::fmt::Debug for PgResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PgResult").field("status", &self.status()).field("rows", &self.rows()).finish()
    }
}

/// The length of COPY data for libpq, which takes an `int`
fn copy_length(length: usize) -> Result<c_int, String> {
    c_int::try_from(length).map_err(|_| format!("COPY data of {length} bytes: more than libpq takes at once"))
}

/// A message of libpq or of the server, which ends with a newline and may have more lines (DETAIL, HINT), on one line
fn one_line(message: &CStr) -> String {
    message.to_string_lossy().trim_end_matches(['\n', ' ']).replace('\n', " ")
}

/// libpq's notice processor: logs a notice of the server
unsafe extern "C" fn log_notice(notices: *mut c_void, message: *const c_char) {
    // SAFETY: the Notices of the link, which finishes the connection before it drops them, and a C string of libpq
    let (notices, message) = unsafe { (&*notices.cast_const().cast::<Notices>(), CStr::from_ptr(message)) };
    info!("{}: postgresql: {}", notices.name, one_line(message));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn statuses_of_libpq() {
        let statuses = (0..=12).map(ResultStatus::of).collect::<Vec<_>>();
        use ResultStatus::*;
        let expected = [
            EmptyQuery,
            CommandOk,
            TuplesOk,
            Other(3), // COPY_OUT
            CopyIn,
            Failed, // BAD_RESPONSE
            Other(6),
            Failed, // FATAL_ERROR
            CopyBoth,
            Other(9),
            Other(10),
            Other(11),
            Other(12),
        ];
        assert_eq!(statuses, expected);
    }

    #[test]
    fn puts_of_libpq() {
        assert_eq!([1, 0, -1].map(Put::of), [Put::Queued, Put::Later, Put::Error]);
    }

    #[test]
    fn copy_lengths() {
        assert_eq!(copy_length(0), Ok(0));
        assert_eq!(copy_length(c_int::MAX as usize), Ok(c_int::MAX));
        let error = copy_length(c_int::MAX as usize + 1).unwrap_err();
        assert_eq!(error, "COPY data of 2147483648 bytes: more than libpq takes at once");
    }

    #[test]
    fn messages_on_one_line() {
        assert_eq!(one_line(c""), "");
        assert_eq!(one_line(c"ERROR:  bad\nDETAIL:  why\n \n"), "ERROR:  bad DETAIL:  why");
    }
}
