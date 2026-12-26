//! The threads of an engine. See `doc/threads.md`.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering, fence};
use std::sync::mpsc::{Receiver, Sender, TryRecvError, channel, sync_channel};
use std::thread::{self, JoinHandle, Thread};
use std::time::{Duration, Instant};

use crossbeam_utils::{Backoff, CachePadded};
use serde::Deserialize;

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
    /// The same, and after a millisecond without work sleeps until a message comes: its publisher wakes the thread.
    /// Nodes that poll are called every 50 microseconds meanwhile. Uses little of a core.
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
}

/// A thread that sleeps, and the publishers that wake it. The thread says that it sleeps, then looks for work once
/// more; a publisher puts its message in, then looks whether the thread sleeps. A fence on each side, between the write
/// and the read, makes either the thread see the message or the publisher see the thread sleep: no message waits for
/// a thread that sleeps. As `EngineThread::wake()` in C++.
pub(crate) struct Sleeper {
    /// Publishers read it after each message: on a line of its own
    sleeping: CachePadded<AtomicBool>,
    thread: Thread,
    slept: AtomicU64,
    woken: AtomicU64,
}

impl Sleeper {
    /// For the calling thread
    pub(crate) fn current() -> Self {
        Self {
            sleeping: CachePadded::new(AtomicBool::new(false)),
            thread: thread::current(),
            slept: AtomicU64::new(0),
            woken: AtomicU64::new(0),
        }
    }

    /// On its thread: sleeps until a publisher wakes it, or the timeout, unless `look` finds work: then returns true
    pub(crate) fn sleep(&self, timeout: Option<Duration>, look: impl FnOnce() -> bool) -> bool {
        debug_assert_eq!(thread::current().id(), self.thread.id());
        self.sleeping.store(true, Ordering::Relaxed);
        fence(Ordering::SeqCst); // pairs with the one of wake()
        let worked = look();
        if !worked {
            // Only this thread writes it
            self.slept.store(self.slept.load(Ordering::Relaxed) + 1, Ordering::Relaxed);
            match timeout {
                Some(timeout) => thread::park_timeout(timeout),
                None => thread::park(),
            }
        }
        self.sleeping.store(false, Ordering::Relaxed);
        worked
    }

    /// After a fence that follows the message: wakes the thread if it sleeps. Once per sleep: the publisher that finds
    /// it sleeping marks it awake. A wake that comes before the thread parks is kept: it doesn't park then.
    #[inline]
    fn wake(&self) {
        if self.sleeping.load(Ordering::Relaxed) && self.sleeping.swap(false, Ordering::Relaxed) {
            self.woken.fetch_add(1, Ordering::Relaxed);
            self.thread.unpark();
        }
    }

    /// Wakes the thread for work that it finds in its turn, not in a ring: the latency monitor asks
    pub(crate) fn unpark(&self) {
        self.thread.unpark();
    }

    pub(crate) fn sleeps(&self) -> Sleeps {
        Sleeps {
            slept: self.slept.load(Ordering::Relaxed),
            woken: self.woken.load(Ordering::Relaxed),
            asleep: self.sleeping.load(Ordering::Relaxed),
        }
    }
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

/// Counts the turns without anything to do
pub(crate) struct Idle {
    wait: Wait,
    backoff: Backoff,
    /// With `Sleep`: the first turn without work, `None` while there is work
    since: Option<Instant>,
}

impl Idle {
    /// How long a thread sleeps when its nodes poll: nothing wakes it for a socket
    pub(crate) const SLEEP: Duration = Duration::from_micros(50);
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
    pub(crate) fn spawn(
        name: &str,
        shared: Arc<Shared>,
        wait: Wait,
        cpu: Option<usize>,
    ) -> Result<Self, EngineError> {
        let (commands, receiver) = channel();
        let ready = Arc::new(AtomicBool::new(false));
        let known = ready.clone();
        let thread = name.to_owned();
        let (sleepers, sleeper) = sync_channel(1);
        let handle = thread::Builder::new()
            .name(name.into())
            .spawn(move || {
                let sleeper = Arc::new(Sleeper::current());
                let _ = sleepers.send(sleeper.clone());
                if let Some(cpu) = cpu {
                    cpu::pin_or_warn(&thread, cpu);
                }
                run(Local::new(shared, sleeper), &receiver, &known, wait)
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
        if let Some(handle) = &self.handle {
            handle.thread().unpark();
        }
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

fn run(local: Local, commands: &Receiver<Command>, ready: &AtomicBool, wait: Wait) {
    let _alarm = Alarm(local.shared.clone());
    // Moved after the alarm, so dropped before it: its subscribers leave the rings, so nobody waits for this thread
    let mut local = local;
    let sleeper = local.sleeper.clone();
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
        } else if local.turn() || (idle.wait() && sleeper.sleep(local.sleep_timeout(), || local.turn())) {
            idle.reset();
        }
    }
}
