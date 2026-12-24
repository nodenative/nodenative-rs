use std::fmt;
use std::marker::PhantomData;
use std::mem::ManuallyDrop;
use std::ops::{Deref, DerefMut};
use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crossbeam_utils::{Backoff, CachePadded};

use crate::memory::{CACHE_LINE, Memory};

/// The position of a subscriber that was dropped: nobody waits for it
const GONE: u64 = u64::MAX;
/// The size of a frame that its publisher claimed and didn't commit: subscribers skip it
const ABANDONED: u32 = u32::MAX;

/// Before the bytes of each slot
#[repr(C)]
struct Header {
    /// The sequence of the frame in the slot + 1, 0 before the first
    published: AtomicU64,
    size: u32,
    kind: u32,
}
const HEADER: usize = size_of::<Header>();

/// A wrong [`Builder`]
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum DisruptorError {
    #[error("{0} slots: from 2 to 2^31")]
    Slots(usize),
    #[error("frames of {0} bytes: from 1 byte to 1 GiB")]
    FrameSize(usize),
    #[error("{slots} slots of {frame_size} bytes are too large")]
    TooLarge { slots: usize, frame_size: usize },
    #[error("no publisher")]
    NoPublisher,
    #[error("no subscriber")]
    NoSubscriber,
}

/// Why a publisher got no slot
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ClaimError {
    /// The slowest subscriber has yet to read the oldest frame
    #[error("the ring is full")]
    Full,
    #[error("every subscriber is gone")]
    NoSubscriber,
    #[error("the frame is larger than a slot")]
    TooLarge,
}

/// Who uses a ring, and its sizes: everything is known before the ring exists, so that it needs no check later
#[derive(Clone, Debug)]
pub struct Builder {
    slots: usize,
    frame_size: usize,
    publishers: Vec<String>,
    subscribers: Vec<String>,
}

impl Builder {
    /// Adds a publisher; its name is for logs
    #[must_use]
    pub fn publisher(mut self, name: impl Into<String>) -> Self {
        self.publishers.push(name.into());
        self
    }

    #[must_use]
    pub fn subscriber(mut self, name: impl Into<String>) -> Self {
        self.subscribers.push(name.into());
        self
    }

    /// Allocates the ring. Gives the handles in the order they were added: send each to its thread.
    pub fn build(self) -> Result<(Disruptor, Vec<Publisher>, Vec<Subscriber>), DisruptorError> {
        let Self { slots, frame_size, publishers, subscribers } = self;
        if !(2..=1 << 31).contains(&slots) {
            return Err(DisruptorError::Slots(slots));
        }
        if !(1..=1 << 30).contains(&frame_size) {
            return Err(DisruptorError::FrameSize(frame_size));
        }
        if publishers.is_empty() {
            return Err(DisruptorError::NoPublisher);
        }
        if subscribers.is_empty() {
            return Err(DisruptorError::NoSubscriber);
        }
        let too_large = DisruptorError::TooLarge { slots, frame_size };
        let slots = slots.next_power_of_two();
        let shared = publishers.len() > 1;
        // Several publishers write slots next to each other at the same time: a cache line each
        let stride = (HEADER + frame_size).next_multiple_of(if shared { CACHE_LINE } else { 8 });
        let memory = slots.checked_mul(stride).and_then(Memory::zeroed).ok_or(too_large)?;
        let ring = Arc::new(Ring {
            memory,
            slots: slots as u64,
            stride,
            frame_size,
            shared,
            publishers,
            read: subscribers.iter().map(|_| CachePadded::new(AtomicU64::new(0))).collect(),
            subscribers,
            cursor: CachePadded::new(AtomicU64::new(0)),
        });
        let publisher = |_| Publisher { ring: ring.clone(), next: 0, limit: slots as u64 };
        let subscriber = |index| Subscriber { ring: ring.clone(), index, next: 0 };
        let publishers = (0..ring.publishers.len()).map(publisher).collect();
        let subscribers = (0..ring.subscribers.len()).map(subscriber).collect();
        Ok((Disruptor { ring }, publishers, subscribers))
    }
}

struct Ring {
    // Never change
    memory: Memory,
    slots: u64,
    /// Bytes from a slot to the next
    stride: usize,
    frame_size: usize,
    /// Several publishers take slots with a compare-and-swap on `cursor`
    shared: bool,
    publishers: Vec<String>,
    subscribers: Vec<String>,
    /// For each subscriber the sequence it reads next, or `GONE`: each has a cache line, only it writes there
    read: Box<[CachePadded<AtomicU64>]>,
    /// With several publishers: the next sequence to claim
    cursor: CachePadded<AtomicU64>,
}

impl Ring {
    #[inline(always)]
    fn slot(&self, sequence: u64) -> NonNull<Header> {
        let index = (sequence & (self.slots - 1)) as usize;
        // SAFETY: the memory has `slots` times `stride` bytes
        unsafe { self.memory.ptr().add(index * self.stride).cast() }
    }

    /// The oldest sequence that a subscriber has yet to read, `GONE` without subscriber.
    ///
    /// Acquire: what the subscribers read before happens before what the caller writes after.
    #[inline(never)]
    fn oldest_unread(&self) -> u64 {
        self.read.iter().map(|read| read.load(Ordering::Acquire)).min().unwrap_or(GONE)
    }
}

/// A ring of slots from any number of publishers to any number of subscribers, after the
/// [LMAX Disruptor](https://lmax-exchange.github.io/disruptor/): every subscriber receives every frame, in the order
/// of the ring, at its own pace. When the ring is full, publishers wait for the slowest subscriber. Nothing is locked.
///
/// ```
/// use nodenative_channel::Disruptor;
///
/// let (_, mut publishers, mut subscribers) =
///     Disruptor::builder(1024, 64).publisher("feed").subscriber("strategy").build()?;
/// let (mut feed, mut strategy) = (publishers.remove(0), subscribers.remove(0));
/// std::thread::scope(|scope| {
///     scope.spawn(move || {
///         let mut claim = feed.claim(1, 5).unwrap(); // a frame of kind 1, 5 bytes
///         claim.copy_from_slice(b"hello");
///         claim.commit();
///     });
///     scope.spawn(move || {
///         while strategy.poll(16, |frame| assert_eq!((frame.kind, frame.bytes), (1, &b"hello"[..]))) == 0 {
///             std::hint::spin_loop();
///         }
///     });
/// });
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
///
/// # How
/// A publisher claims the next slot, writes the frame, and publishes it with the sequence of the frame in the slot's
/// header. A subscriber reads slots until it finds one without the sequence it expects, then stores how far it got,
/// once for each poll. Publishers read the positions of the subscribers only when the last minimum says that the ring
/// is full. One publisher counts its slots itself; several take them with a compare-and-swap, then don't wait for each
/// other.
///
/// This handle is for logs and tests: who uses the ring, and which subscriber is the slowest.
#[derive(Clone)]
pub struct Disruptor {
    ring: Arc<Ring>,
}

impl Disruptor {
    /// `slots` is rounded up to a power of 2, `frame_size` is the largest frame in bytes
    pub fn builder(slots: usize, frame_size: usize) -> Builder {
        Builder { slots, frame_size, publishers: Vec::new(), subscribers: Vec::new() }
    }

    pub fn slots(&self) -> usize {
        self.ring.slots as usize
    }

    pub fn frame_size(&self) -> usize {
        self.ring.frame_size
    }

    pub fn publishers(&self) -> &[String] {
        &self.ring.publishers
    }

    /// Also those that are gone
    pub fn subscribers(&self) -> &[String] {
        &self.ring.subscribers
    }

    /// The subscriber that read the least: the one a full ring waits for. `None` when all are gone.
    pub fn slowest_subscriber(&self) -> Option<&str> {
        let read = self.ring.read.iter().map(|read| read.load(Ordering::Relaxed));
        let (read, name) = read.zip(&self.ring.subscribers).min_by_key(|(read, _)| *read)?;
        (read != GONE).then_some(name)
    }
}

impl fmt::Debug for Disruptor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Disruptor")
            .field("slots", &self.slots())
            .field("frame_size", &self.frame_size())
            .field("publishers", &self.publishers())
            .field("subscribers", &self.subscribers())
            .finish()
    }
}

/// Writes frames into a ring, on one thread at a time: it can be sent to a thread, but not shared or cloned
///
/// Has cache lines of its own: it is written for each frame, and the handles of other threads may be next to it, e.g. in
/// the `Vec` of [`Builder::build`].
#[repr(align(128))]
pub struct Publisher {
    ring: Arc<Ring>,
    /// The only publisher: the next sequence
    next: u64,
    /// Sequences below fit in the ring, as far as this publisher knows
    limit: u64,
}

impl Publisher {
    /// Whether the slot of `sequence` is free: every subscriber read the frame that is in it.
    ///
    /// That also orders the writes of two publishers to one slot: the second one only writes after a subscriber,
    /// which saw the frame of the first one published, said it is done with it. Without subscriber nothing would, so
    /// nothing is published then.
    #[inline(always)]
    fn check_room(ring: &Ring, limit: &mut u64, sequence: u64) -> Result<(), ClaimError> {
        if sequence < *limit {
            return Ok(());
        }
        let oldest = ring.oldest_unread();
        if oldest == GONE {
            return Err(ClaimError::NoSubscriber);
        }
        *limit = oldest + ring.slots;
        if sequence < *limit { Ok(()) } else { Err(ClaimError::Full) }
    }

    /// Whether [`claim`](Self::claim) would wait now
    #[inline]
    pub fn is_full(&mut self) -> bool {
        let ring = &*self.ring;
        let next = if ring.shared { ring.cursor.load(Ordering::Relaxed) } else { self.next };
        Self::check_room(ring, &mut self.limit, next) == Err(ClaimError::Full)
    }

    /// Takes the next sequence, if its slot is free
    #[inline(always)]
    fn take(&mut self, size: usize) -> Result<u64, ClaimError> {
        let ring = &*self.ring;
        if size > ring.frame_size {
            return Err(ClaimError::TooLarge);
        }
        if !ring.shared {
            Self::check_room(ring, &mut self.limit, self.next)?;
            return Ok(self.next);
        }
        let mut sequence = ring.cursor.load(Ordering::Relaxed);
        loop {
            // Too old if another publisher took it meanwhile: then the exchange fails
            Self::check_room(ring, &mut self.limit, sequence)?;
            let next = sequence + 1;
            match ring.cursor.compare_exchange_weak(sequence, next, Ordering::Relaxed, Ordering::Relaxed) {
                Ok(_) => return Ok(sequence),
                Err(current) => sequence = current,
            }
        }
    }

    /// The slot of a sequence that `take()` just returned
    #[inline(always)]
    fn open(&mut self, sequence: u64, kind: u32, size: usize) -> Claim<'_> {
        let slot = self.ring.slot(sequence);
        // SAFETY: no subscriber reads the slot until it is published, and no other publisher has this sequence:
        // check_room() says why the slot is free
        unsafe {
            (&raw mut (*slot.as_ptr()).size).write(size as u32);
            (&raw mut (*slot.as_ptr()).kind).write(kind);
        }
        Claim {
            slot,
            size,
            sequence,
            next: (!self.ring.shared).then_some(&mut self.next),
            _bytes: PhantomData,
        }
    }

    /// A slot for a frame of `size` bytes, to write and [`commit`](Claim::commit). Doesn't wait. The bytes are
    /// aligned to 8, and have what was there before. `kind` is for the subscribers.
    #[inline]
    pub fn try_claim(&mut self, kind: u32, size: usize) -> Result<Claim<'_>, ClaimError> {
        let sequence = self.take(size)?;
        Ok(self.open(sequence, kind, size))
    }

    /// The same, but spins while the ring is full, and yields the CPU after a while. Never returns
    /// [`Full`](ClaimError::Full).
    #[inline]
    pub fn claim(&mut self, kind: u32, size: usize) -> Result<Claim<'_>, ClaimError> {
        let sequence = match self.take(size) {
            Err(ClaimError::Full) => self.wait(size)?,
            taken => taken?,
        };
        Ok(self.open(sequence, kind, size))
    }

    #[cold]
    #[inline(never)]
    fn wait(&mut self, size: usize) -> Result<u64, ClaimError> {
        let backoff = Backoff::new();
        loop {
            backoff.snooze();
            match self.take(size) {
                Err(ClaimError::Full) => {}
                taken => return taken,
            }
        }
    }
}

impl fmt::Debug for Publisher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Publisher").field("publishers", &self.ring.publishers).finish_non_exhaustive()
    }
}

/// A slot that a publisher writes: its bytes, until [`commit`](Self::commit) publishes them. Dropped without it,
/// nothing is published.
#[must_use = "a frame is published by commit()"]
pub struct Claim<'a> {
    /// Not a `&mut [u8]`: that one would promise until the end of `commit()` that nobody else accesses the bytes, but
    /// subscribers read them as soon as the frame is published
    slot: NonNull<Header>,
    size: usize,
    sequence: u64,
    /// Of the only publisher
    next: Option<&'a mut u64>,
    _bytes: PhantomData<&'a mut [u8]>,
}

impl Claim<'_> {
    #[inline(always)]
    fn publish(&mut self) {
        if let Some(next) = &mut self.next {
            **next = self.sequence + 1;
        }
        // SAFETY: the slot is in the memory of the ring, which the publisher of this claim keeps. Release: who sees
        // the sequence sees the frame.
        unsafe { (*self.slot.as_ptr()).published.store(self.sequence + 1, Ordering::Release) };
    }

    /// Publishes the frame
    #[inline(always)]
    pub fn commit(self) {
        ManuallyDrop::new(self).publish();
    }
}

impl Drop for Claim<'_> {
    fn drop(&mut self) {
        // The only publisher claims the same slot again. With several, the ones after are taken already: subscribers
        // would wait here forever.
        if self.next.is_none() {
            // SAFETY: as in open(), the slot isn't published yet
            unsafe { (&raw mut (*self.slot.as_ptr()).size).write(ABANDONED) };
            self.publish();
        }
    }
}

impl Deref for Claim<'_> {
    type Target = [u8];
    #[inline(always)]
    fn deref(&self) -> &[u8] {
        // SAFETY: only this claim accesses the slot until it is published, which ends it. Publisher::take() checked
        // that `size` bytes are in the slot, and they are initialized: Memory::zeroed().
        unsafe { std::slice::from_raw_parts(self.slot.add(1).cast().as_ptr(), self.size) }
    }
}

impl DerefMut for Claim<'_> {
    #[inline(always)]
    fn deref_mut(&mut self) -> &mut [u8] {
        // SAFETY: as in deref()
        unsafe { std::slice::from_raw_parts_mut(self.slot.add(1).cast().as_ptr(), self.size) }
    }
}

impl fmt::Debug for Claim<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Claim({}, {} bytes)", self.sequence, self.size)
    }
}

/// What a publisher wrote. Valid until the handler returns.
#[derive(Clone, Copy, Debug)]
pub struct Frame<'a> {
    pub kind: u32,
    /// Aligned to 8
    pub bytes: &'a [u8],
}

/// Reads the frames of a ring, on one thread at a time. Dropping it removes it: publishers don't wait for it anymore.
/// Has cache lines of its own, as a [`Publisher`].
#[repr(align(128))]
pub struct Subscriber {
    ring: Arc<Ring>,
    index: usize,
    next: u64,
}

impl Subscriber {
    /// Calls `handler` for up to `limit` frames that are there (`usize::MAX`: all of them), in order, and returns how
    /// many it took. Doesn't wait.
    ///
    /// Publishers can use the slots again when this returns. If the handler panics, the frame counts as read.
    #[inline]
    pub fn poll(&mut self, limit: usize, mut handler: impl FnMut(Frame<'_>)) -> usize {
        /// Tells the publishers how far the subscriber got, also when the handler panics
        struct Progress<'a> {
            read: &'a AtomicU64,
            from: u64,
            next: &'a mut u64,
        }
        impl Drop for Progress<'_> {
            #[inline(always)]
            fn drop(&mut self) {
                if *self.next != self.from {
                    // Release: pairs with oldest_unread()
                    self.read.store(*self.next, Ordering::Release);
                }
            }
        }
        let ring = &*self.ring;
        let from = self.next;
        let progress = Progress { read: &ring.read[self.index], from, next: &mut self.next };
        // usize::MAX: as many as there are
        let end = from.saturating_add(limit as u64);
        while *progress.next < end {
            let sequence = *progress.next;
            let slot = ring.slot(sequence);
            // SAFETY: the slot is in the memory of the ring; `published` is atomic
            if unsafe { (*slot.as_ptr()).published.load(Ordering::Acquire) } != sequence + 1 {
                break;
            }
            // SAFETY: published, so no publisher writes the slot until `progress` stores that it was read
            let (size, kind) = unsafe { ((*slot.as_ptr()).size, (*slot.as_ptr()).kind) };
            *progress.next = sequence + 1;
            if size != ABANDONED {
                // SAFETY: as above; the publisher wrote `size` bytes after the header, all initialized
                let bytes = unsafe { std::slice::from_raw_parts(slot.add(1).cast().as_ptr(), size as usize) };
                handler(Frame { kind, bytes });
            }
        }
        (*progress.next - from) as usize
    }

    /// Of the ring: the most frames that one `poll()` can find
    pub fn slots(&self) -> usize {
        self.ring.slots as usize
    }

    /// Whether `poll()` would find nothing
    pub fn is_empty(&self) -> bool {
        // SAFETY: as in poll()
        unsafe { (*self.ring.slot(self.next).as_ptr()).published.load(Ordering::Acquire) != self.next + 1 }
    }
}

impl Drop for Subscriber {
    fn drop(&mut self) {
        self.ring.read[self.index].store(GONE, Ordering::Release);
    }
}

impl fmt::Debug for Subscriber {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Subscriber({})", self.ring.subscribers[self.index])
    }
}
