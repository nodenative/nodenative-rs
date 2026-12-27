//! The threads of an engine. See `doc/threads.md`.

use std::cell::RefCell;
use std::io;
use std::num::NonZeroUsize;
use std::ops::{Deref, DerefMut};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering, fence};
use std::sync::mpsc::{Receiver, Sender, TryRecvError, channel, sync_channel};
use std::thread::{self, JoinHandle, Thread};
use std::time::{Duration, Instant};

use crossbeam_utils::{Backoff, CachePadded};
use polling::{AsRawSource, AsSource, Event, Events, PollMode, Poller};
use serde::Deserialize;
use tracing::warn;

use crate::cpu;
use crate::error::EngineError;
use crate::local::{Local, Shared};

/// What a thread does while it has nothing to do
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Wait {
    /// Looks again at once: the lowest latency. Needs a core that nothing else uses.
    Spin,
    /// Looks again, and after a while lets other threads run between two looks. Always uses a core.
    Yield,
    /// The same, and after a millisecond without work sleeps until a message comes: its publisher wakes the thread,
    /// as do the sockets that its nodes watch, and their timers. Nodes that poll without saying when they have work
    /// are called every `interval` meanwhile (50 µs by default). Uses little of a core.
    #[default]
    Sleep,
}

/// How often a thread slept, and how often a publisher woke it, from [`Engine::sleeps`](crate::Engine::sleeps)
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Sleeps {
    /// Times the thread slept, since it started
    pub slept: u64,
    /// Times a publisher woke it
    pub woken: u64,
    /// It sleeps now
    pub asleep: bool,
    /// The sockets in its poller, which its nodes watch: none on a thread that spins or yields
    pub watched: usize,
}

/// A thread that sleeps, and the publishers that wake it. The thread says that it sleeps, then looks for work once
/// more; a publisher puts its message in, then looks whether the thread sleeps. A fence on each side, between the write
/// and the read, makes either the thread see the message or the publisher see the thread sleep: no message waits for
/// a thread that sleeps. As `EngineThread::wake()` in C++.
///
/// While its nodes watch sockets or poll, the thread sleeps in its poller: the sockets wake it too, and it keeps the
/// times of the pollers more closely than a parked thread (on macOS a sleep of 50 µs took 67 µs there, 80 parked).
/// Otherwise it parks: a publisher wakes it a microsecond sooner. Without a poller (the system refused it, which it
/// logged), it parks, and its nodes can't watch sockets.
pub(crate) struct Sleeper {
    /// How it sleeps: `AWAKE`, `PARKED` or `POLLING`. Publishers read it after each message: on a line of its own.
    sleeping: CachePadded<AtomicU8>,
    /// Or why there is none
    poller: Result<Poller, String>,
    /// The sockets in the poller
    watched: AtomicUsize,
    thread: Thread,
    slept: AtomicU64,
    woken: AtomicU64,
}

impl Sleeper {
    const AWAKE: u8 = 0;
    /// Waits for `unpark()`
    const PARKED: u8 = 1;
    /// Waits for its poller: `notify()` or a socket
    const POLLING: u8 = 2;

    /// For the calling thread, named `name` in the log
    pub(crate) fn current(name: &str) -> Self {
        let poller = Poller::new().map_err(|e| {
            warn!("thread {name} can't wait for sockets, it parks: a poller: {e}");
            e.to_string()
        });
        Self {
            sleeping: CachePadded::new(AtomicU8::new(Self::AWAKE)),
            poller,
            watched: AtomicUsize::new(0),
            thread: thread::current(),
            slept: AtomicU64::new(0),
            woken: AtomicU64::new(0),
        }
    }

    /// On its thread: sleeps until a publisher wakes it, a watched socket is ready, or the timeout that `look` gives,
    /// unless `look` finds work: then returns true. `polls`: the nodes poll. `events` is the room for the events of the
    /// sockets.
    pub(crate) fn sleep(
        &self,
        polls: bool,
        events: &mut Events,
        readiness: &Readiness,
        look: impl FnOnce() -> Look,
    ) -> bool {
        debug_assert_eq!(thread::current().id(), self.thread.id());
        // Only this thread watches sockets: they don't change until it wakes
        let poller = self.poller.as_ref().ok().filter(|_| polls || self.watched.load(Ordering::Relaxed) > 0);
        self.sleeping.store(if poller.is_some() { Self::POLLING } else { Self::PARKED }, Ordering::Relaxed);
        fence(Ordering::SeqCst); // pairs with the one of wake()
        let look = look();
        let worked = matches!(look, Look::Work);
        if let Look::Sleep(timeout) = look {
            // Only this thread writes it
            self.slept.store(self.slept.load(Ordering::Relaxed) + 1, Ordering::Relaxed);
            match poller {
                Some(poller) => {
                    // An error: interrupted, or the poller is broken; the thread looks for work, and sleeps again
                    let _ = poller.wait(events, timeout);
                    readiness.mark(events);
                }
                None => match timeout {
                    Some(timeout) => thread::park_timeout(timeout),
                    None => thread::park(),
                },
            }
        }
        self.sleeping.store(Self::AWAKE, Ordering::Relaxed);
        worked
    }

    /// After a fence that follows the message: wakes the thread if it sleeps. Once per sleep: the publisher that finds
    /// it sleeping marks it awake. A wake that comes before the thread sleeps is kept: it doesn't sleep then.
    #[inline]
    fn wake(&self) {
        if self.sleeping.load(Ordering::Relaxed) == Self::AWAKE {
            return;
        }
        match self.sleeping.swap(Self::AWAKE, Ordering::Relaxed) {
            Self::AWAKE => {} // another publisher woke it
            Self::PARKED => {
                self.woken.fetch_add(1, Ordering::Relaxed);
                self.thread.unpark();
            }
            _ => {
                self.woken.fetch_add(1, Ordering::Relaxed);
                self.notify();
            }
        }
    }

    /// Wakes the thread, whether it sleeps or not: for work that it finds in its turn, not in a ring (a command, the
    /// latency monitor). Both ways: it may start to sleep either way meanwhile, and its next sleep returns at once if
    /// it doesn't sleep now.
    pub(crate) fn rouse(&self) {
        self.thread.unpark();
        self.notify();
    }

    fn notify(&self) {
        if let Ok(poller) = &self.poller {
            // An error: the poller is broken, and the thread sleeps its timeout at most
            drop(poller.notify());
        }
    }

    pub(crate) fn sleeps(&self) -> Sleeps {
        Sleeps {
            slept: self.slept.load(Ordering::Relaxed),
            woken: self.woken.load(Ordering::Relaxed),
            asleep: self.sleeping.load(Ordering::Relaxed) != Self::AWAKE,
            watched: self.watched.load(Ordering::Relaxed),
        }
    }
}

/// Wakes a thread of the engine from any thread, e.g. a task of another runtime that gave a node work: the pollers of
/// the thread run soon. From [`NodeContext::waker`](crate::NodeContext::waker). Costs a fence and a load while the
/// thread is awake, and a call to the system when it sleeps, as `EngineThread::wake()` in C++.
#[derive(Clone)]
pub struct ThreadWaker(Arc<Sleeper>);

impl ThreadWaker {
    pub(crate) fn new(sleeper: Arc<Sleeper>) -> Self {
        Self(sleeper)
    }

    /// After the work is there for the thread to find
    #[inline]
    pub fn wake(&self) {
        fence(Ordering::SeqCst); // pairs with the one of Sleeper::sleep()
        self.0.wake();
    }
}

impl std::fmt::Debug for ThreadWaker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ThreadWaker({:?})", self.0.thread.name())
    }
}

/// What a watched socket wakes the thread for
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Interest {
    /// Data or a connection to accept, or the peer closed
    Read,
    /// Room to send: watch it only while there is something to send, a connected socket has room most of the time
    Write,
    /// Both
    ReadWrite,
}

impl Interest {
    /// For the socket of `key` in the [`Readiness`] of the thread
    fn event(self, key: usize) -> Event {
        match self {
            Interest::Read => Event::readable(key),
            Interest::Write => Event::writable(key),
            Interest::ReadWrite => Event::all(key),
        }
    }
}

/// The watched sockets of a thread, by their key in its poller: whether the poller reported each since the node last
/// asked ([`Watched::ready`]). On the thread: its sleeps mark them.
#[derive(Default)]
pub(crate) struct Readiness(RefCell<Vec<Option<bool>>>);

impl Readiness {
    /// The key of a new socket
    fn add(&self) -> usize {
        let mut sockets = self.0.borrow_mut();
        match sockets.iter().position(Option::is_none) {
            Some(key) => {
                sockets[key] = Some(false);
                key
            }
            None => {
                sockets.push(Some(false));
                sockets.len() - 1
            }
        }
    }

    fn remove(&self, key: usize) {
        self.0.borrow_mut()[key] = None;
    }

    /// After a wait of the poller: marks the sockets of `events`, and empties it
    fn mark(&self, events: &mut Events) {
        let mut sockets = self.0.borrow_mut();
        for event in events.iter() {
            if let Some(Some(ready)) = sockets.get_mut(event.key) {
                *ready = true;
            }
        }
        events.clear();
    }

    fn take(&self, key: usize) -> bool {
        self.0.borrow_mut()[key].replace(false) == Some(true)
    }
}

/// Watches sockets for the pollers of a thread: a sleeping thread wakes when one is ready. From
/// [`NodeContext::watcher`](crate::NodeContext::watcher), on the thread of the node. As `EngineThread::watch()` in C++.
#[derive(Clone)]
pub struct Watcher {
    sleeper: Arc<Sleeper>,
    /// Of the thread whose pollers it wakes: the watcher stays on it
    readiness: Rc<Readiness>,
    /// The thread's `wait` is `sleep`: only then are the sockets put in its poller
    sleeps: bool,
}

impl Watcher {
    pub(crate) fn new(sleeper: Arc<Sleeper>, readiness: Rc<Readiness>, sleeps: bool) -> Self {
        Self { sleeper, readiness, sleeps }
    }

    /// Wakes the thread when `socket` is ready for `interest`, as long as the result lives: it owns the socket, and
    /// stops watching it when it is dropped, before it closes it. The socket is non-blocking: the pollers read it.
    ///
    /// On a thread that spins or yields, the socket is not put in the poller: the thread never waits there, and the
    /// system would mark the socket in it each time data comes, about 0.2 µs on macOS. Its `ready()` is then false.
    ///
    /// Errors: the system refused it, or the thread sleeps and has no poller (its log says why).
    pub fn watch<S: AsSource>(&self, socket: S, interest: Interest) -> io::Result<Watched<S>> {
        if !self.sleeps {
            let (sleeper, readiness) = (self.sleeper.clone(), self.readiness.clone());
            return Ok(Watched { socket: Some(socket), sleeper, readiness, key: None });
        }
        let poller = self.poller()?;
        let key = self.readiness.add();
        // SAFETY: the Watched owns the socket, and deletes it from the poller before it drops it (Drop, into_inner)
        if let Err(e) = unsafe { poller.add_with_mode(raw(&socket), interest.event(key), PollMode::Level) } {
            self.readiness.remove(key);
            return Err(e);
        }
        self.sleeper.watched.fetch_add(1, Ordering::Relaxed); // the thread sleeps in the poller from now on
        Ok(Watched {
            socket: Some(socket),
            sleeper: self.sleeper.clone(),
            readiness: self.readiness.clone(),
            key: Some(key),
        })
    }

    fn poller(&self) -> io::Result<&Poller> {
        self.sleeper.poller.as_ref().map_err(|e| io::Error::other(format!("the thread has no poller: {e}")))
    }
}

impl std::fmt::Debug for Watcher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Watcher({:?})", self.sleeper.thread.name())
    }
}

/// A socket that wakes its thread when it is ready, from [`Watcher::watch`]: it derefs to the socket. It stays on the
/// thread.
pub struct Watched<S: AsSource> {
    /// `None` once taken by `into_inner`
    socket: Option<S>,
    sleeper: Arc<Sleeper>,
    readiness: Rc<Readiness>,
    /// In the poller and `readiness`; `None` on a thread that doesn't sleep, whose poller doesn't have it
    key: Option<usize>,
}

impl<S: AsSource> Watched<S> {
    /// Wakes the thread for `interest` from now on. Nothing on a thread that doesn't sleep.
    pub fn set_interest(&self, interest: Interest) -> io::Result<()> {
        let Some(key) = self.key else { return Ok(()) };
        let poller = self.sleeper.poller.as_ref().expect("watched: the thread has a poller");
        poller.modify_with_mode(self.socket(), interest.event(key), PollMode::Level)
    }

    /// Whether the poller reported the socket ready since the last call: a node does now what it would do at its next
    /// check, such as accepting a connection. Only when the thread slept: an awake thread doesn't ask the poller, so a
    /// node still checks its sockets now and then. The poller reports a socket again while it stays ready.
    pub fn ready(&self) -> bool {
        self.key.is_some_and(|key| self.readiness.take(key))
    }

    /// Stops watching the socket, and returns it
    pub fn into_inner(mut self) -> S {
        self.unwatch();
        self.socket.take().expect("until into_inner")
    }

    fn socket(&self) -> &S {
        self.socket.as_ref().expect("until into_inner")
    }

    fn unwatch(&self) {
        if let (Some(socket), Some(key), Ok(poller)) = (&self.socket, self.key, &self.sleeper.poller) {
            if let Err(e) = poller.delete(socket) {
                warn!("a watched socket: {e}");
            }
            self.sleeper.watched.fetch_sub(1, Ordering::Relaxed);
            self.readiness.remove(key);
        }
    }
}

impl<S: AsSource> Deref for Watched<S> {
    type Target = S;

    fn deref(&self) -> &S {
        self.socket()
    }
}

impl<S: AsSource> DerefMut for Watched<S> {
    fn deref_mut(&mut self) -> &mut S {
        self.socket.as_mut().expect("until into_inner")
    }
}

impl<S: AsSource> Drop for Watched<S> {
    fn drop(&mut self) {
        self.unwatch(); // before the socket closes
    }
}

impl<S: AsSource + std::fmt::Debug> std::fmt::Debug for Watched<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Watched").field(&self.socket).finish()
    }
}

/// The handle of a socket for the poller
#[cfg(unix)]
fn raw(socket: &impl AsSource) -> impl AsRawSource {
    use std::os::fd::AsRawFd;
    socket.as_fd().as_raw_fd()
}

#[cfg(windows)]
fn raw(socket: &impl AsSource) -> impl AsRawSource {
    use std::os::windows::io::AsRawSocket;
    socket.as_socket().as_raw_socket()
}

/// The room for the events of the sockets of a thread: it wakes, then its pollers find what is ready
pub(crate) fn events() -> Events {
    Events::with_capacity(NonZeroUsize::new(16).expect("not 0"))
}

/// The threads that read a ring and sleep when they have nothing to do: its publishers wake them after each message
#[derive(Clone, Default)]
pub(crate) struct Readers(Box<[Arc<Sleeper>]>);

impl Readers {
    pub(crate) fn new(sleepers: impl IntoIterator<Item = Arc<Sleeper>>) -> Self {
        Self(sleepers.into_iter().collect())
    }

    /// After a message: nothing if no reader sleeps when idle, else a fence and a load for each, and a wake of those
    /// that sleep
    #[inline]
    pub(crate) fn wake(&self) {
        if self.0.is_empty() {
            return;
        }
        fence(Ordering::SeqCst); // pairs with the one of Sleeper::sleep()
        for reader in &self.0 {
            reader.wake();
        }
    }
}

/// What a thread found when it looked once more, before it sleeps
pub(crate) enum Look {
    /// Work: it doesn't sleep
    Work,
    /// Nothing: it sleeps until it is woken, and this long at most
    Sleep(Option<Duration>),
}

/// Counts the turns without anything to do
pub(crate) struct Idle {
    wait: Wait,
    backoff: Backoff,
    /// With `Sleep`: the first turn without work, `None` while there is work
    since: Option<Instant>,
}

impl Idle {
    /// How long a thread sleeps at most when its nodes poll, by default: `interval` of the config
    pub(crate) const INTERVAL: Duration = Duration::from_micros(50);
    /// How long a thread whose `wait` is `Sleep` looks for work before it sleeps. In time, not in turns: on a busy
    /// machine, a turn that yields may take a slice of the scheduler.
    pub(crate) const AWAKE: Duration = Duration::from_millis(1);

    pub(crate) fn new(wait: Wait) -> Self {
        Self { wait, backoff: Backoff::new(), since: None }
    }

    #[inline(always)]
    pub(crate) fn reset(&mut self) {
        self.since = None;
        self.backoff.reset();
    }

    /// Waits a little after a turn without work. Returns true when the thread should sleep instead.
    #[inline]
    pub(crate) fn wait(&mut self) -> bool {
        match self.wait {
            Wait::Spin => std::hint::spin_loop(),
            Wait::Yield => self.backoff.snooze(),
            Wait::Sleep => {
                let now = Instant::now();
                if now - *self.since.get_or_insert(now) >= Self::AWAKE {
                    return true;
                }
                self.backoff.snooze();
            }
        }
        false
    }
}

type Command = Box<dyn FnOnce(&mut Local) + Send>;

/// A thread of an engine, for the engine's own thread. Dropping it ends the thread, and drops its nodes there.
pub(crate) struct Worker {
    pub name: String,
    pub wait: Wait,
    pub sleeper: Arc<Sleeper>,
    /// `None` when it is dropped
    commands: Option<Sender<Command>>,
    /// There is a command: the thread looks at this in each turn, which costs less than looking into the channel
    ready: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl Worker {
    /// Starts the thread, pinned to `cpu` if there is one
    /// `interval`: how long it sleeps at most when its nodes poll
    pub(crate) fn spawn(
        name: &str,
        shared: Arc<Shared>,
        wait: Wait,
        cpu: Option<usize>,
        interval: Duration,
    ) -> Result<Self, EngineError> {
        let (commands, receiver) = channel();
        let ready = Arc::new(AtomicBool::new(false));
        let known = ready.clone();
        let thread = name.to_owned();
        let (sleepers, sleeper) = sync_channel(1);
        let handle = thread::Builder::new()
            .name(name.into())
            .spawn(move || {
                let sleeper = Arc::new(Sleeper::current(&thread));
                let _ = sleepers.send(sleeper.clone());
                if let Some(cpu) = cpu {
                    cpu::pin_or_warn(&thread, cpu);
                }
                run(Local::new(shared, sleeper, wait == Wait::Sleep), &receiver, &known, wait, interval)
            })
            .map_err(|source| EngineError::Thread { thread: name.into(), source })?;
        let sleeper = sleeper.recv().expect("the thread sends it first");
        Ok(Self { name: name.into(), wait, sleeper, commands: Some(commands), ready, handle: Some(handle) })
    }

    /// Runs a function on the thread, between two turns. Nothing comes back if the thread panicked.
    pub(crate) fn send<R: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Local) -> R + Send + 'static,
    ) -> Receiver<R> {
        let (reply, receiver) = channel();
        let command: Command = Box::new(move |local| {
            let _ = reply.send(f(local));
        });
        // Fails if the thread ended: then the reply is dropped too
        let _ = self.commands.as_ref().expect("until the drop").send(command);
        self.wake();
        receiver
    }

    fn wake(&self) {
        self.ready.store(true, Ordering::Release);
        self.sleeper.rouse();
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.commands = None;
        self.wake();
        if let Some(handle) = self.handle.take() {
            let _ = handle.join(); // a panic is in Shared::panicked
        }
    }
}

/// Tells the engine when the thread panics
struct Alarm(Arc<Shared>);

impl Drop for Alarm {
    fn drop(&mut self) {
        if thread::panicking() {
            let _ = self.0.panicked.set(thread::current().name().unwrap_or_default().into());
        }
    }
}

fn run(local: Local, commands: &Receiver<Command>, ready: &AtomicBool, wait: Wait, interval: Duration) {
    let _alarm = Alarm(local.shared.clone());
    // Moved after the alarm, so dropped before it: its subscribers leave the rings, so nobody waits for this thread
    let mut local = local;
    let sleeper = local.sleeper.clone();
    let readiness = local.readiness.clone();
    let mut events = events();
    let mut idle = Idle::new(wait);
    loop {
        if !local.busy() {
            match commands.recv() {
                Ok(command) => command(&mut local),
                Err(_) => return,
            }
        } else if ready.load(Ordering::Relaxed) && ready.swap(false, Ordering::Acquire) {
            loop {
                match commands.try_recv() {
                    Ok(command) => command(&mut local),
                    Err(TryRecvError::Empty) => break,
                    Err(TryRecvError::Disconnected) => return,
                }
            }
        } else if local.turn()
            || (idle.wait() && sleeper.sleep(local.polls(), &mut events, &readiness, || local.look(interval)))
        {
            idle.reset();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::net::UdpSocket;

    use super::*;

    /// How the thread sleeps next, whose nodes poll or not: `look` runs after it says so, and finds work, so that it
    /// doesn't sleep
    fn mode_polling(sleeper: &Sleeper, polls: bool) -> u8 {
        let mut mode = None;
        sleeper.sleep(polls, &mut events(), &Readiness::default(), || {
            mode = Some(sleeper.sleeping.load(Ordering::Relaxed));
            Look::Work
        });
        mode.expect("it looked")
    }

    fn mode(sleeper: &Sleeper) -> u8 {
        mode_polling(sleeper, false)
    }

    /// In the poller while it watches sockets, parked otherwise: a publisher wakes a parked thread sooner
    #[test]
    fn a_thread_sleeps_in_its_poller_while_it_watches() {
        let sleeper = Arc::new(Sleeper::current("test"));
        assert_eq!(mode(&sleeper), Sleeper::PARKED);
        let watcher = Watcher::new(sleeper.clone(), Rc::default(), true);
        let socket = || UdpSocket::bind("127.0.0.1:0").unwrap();
        let (first, second) =
            (watcher.watch(socket(), Interest::Read).unwrap(), watcher.watch(socket(), Interest::Read));
        assert_eq!(mode(&sleeper), Sleeper::POLLING);
        let _socket = first.into_inner(); // its Drop doesn't count it again
        assert_eq!(mode(&sleeper), Sleeper::POLLING, "one is watched");
        drop(second);
        assert_eq!(mode(&sleeper), Sleeper::PARKED);
        assert_eq!(sleeper.sleeping.load(Ordering::Relaxed), Sleeper::AWAKE);
    }

    /// In the poller while its nodes poll: it keeps their interval more closely
    #[test]
    fn a_thread_whose_nodes_poll_sleeps_in_its_poller() {
        let sleeper = Sleeper::current("test");
        assert_eq!(mode_polling(&sleeper, true), Sleeper::POLLING);
        assert_eq!(mode_polling(&sleeper, false), Sleeper::PARKED);
    }
}
