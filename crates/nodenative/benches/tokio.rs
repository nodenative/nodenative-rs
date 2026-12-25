//! The dispatcher and the ring of nodenative against tokio, the async runtime, for the same work: an order of 24 bytes to
//! handlers that add its price. In nanoseconds for one message. See `bench/README.md`.
//!
//! - On one thread: `Dispatcher::publish()` calls its subscribers; tokio sends to tasks through channels, and a task
//!   runs when the runtime polls it.
//! - Between two threads: the ring of slots, whose reader spins; tokio channels between tasks, whose threads sleep when
//!   they have nothing to do, and wake each other up.

use std::cell::Cell;
use std::hint::{black_box, spin_loop};
use std::rc::Rc;
use std::thread;
use std::time::Instant;

use nodenative::channel::{Disruptor, Publisher as RingPublisher, Subscriber};
use nodenative::{Dispatcher, NoSymbol, SymbolId, message};
use tokio::runtime::{Builder, Runtime};
use tokio::sync::{broadcast, mpsc};

#[message("trading.Order", version = 1)]
#[derive(Debug, Default)]
struct OrderMsg {
    order_id: u64,
    price: i64,
    qty: u32,
    _pad0: u32,
}

fn order(i: u64) -> OrderMsg {
    black_box(OrderMsg { order_id: i, price: i as i64, qty: 1, _pad0: 0 })
}

/// Messages of one sample on one thread
const MESSAGES: u64 = 100_000;
/// Round trips of one sample between two threads
const TRIPS: u64 = 20_000;
/// Messages of one sample of the throughput between two threads
const STREAM: u64 = 1_000_000;
/// Slots of a ring, and capacity of a bounded tokio channel
const CAPACITY: usize = 1024;

/// Prints the time of one message: the fastest sample, the median and the 99th percentile. `CASE=...` runs only the
/// cases that contain the text.
fn measure(name: &str, samples: usize, mut sample: impl FnMut() -> f64) {
    if std::env::var("CASE").is_ok_and(|case| !name.contains(&case)) {
        return;
    }
    sample(); // warm up
    let mut times: Vec<f64> = (0..samples).map(|_| sample()).collect();
    times.sort_by(f64::total_cmp);
    println!("{name}\t{:.2}\t{:.2}\t{:.2}", times[0], times[samples / 2], times[samples * 99 / 100]);
}

fn per(start: Instant, count: u64) -> f64 {
    start.elapsed().as_nanos() as f64 / count as f64
}

fn current_thread() -> Runtime {
    Builder::new_current_thread().build().unwrap()
}

// One thread

fn dispatcher(subscribers: usize) {
    let orders = Dispatcher::of::<OrderMsg>("Orders", &[]).unwrap();
    let sum = Rc::new(Cell::new(0_i64));
    for _ in 0..subscribers {
        let sum = sum.clone();
        orders
            .subscribe::<_, NoSymbol>(None, move |_, order: &OrderMsg| {
                sum.set(sum.get().wrapping_add(order.price))
            })
            .unwrap();
    }
    let publisher = orders.publisher::<OrderMsg, NoSymbol>(None).unwrap();
    orders.start().unwrap();
    measure(&format!("one thread: dispatcher, {subscribers} subscribers"), 101, || {
        let start = Instant::now();
        for i in 0..MESSAGES {
            publisher.publish(SymbolId(0), &order(i)).unwrap();
        }
        per(start, MESSAGES)
    });
    black_box(sum.get());
}

/// How a sender lets the tasks take its messages
#[derive(Clone, Copy)]
enum Pace {
    /// `yield_now()` after each message: the tasks that got it run before the next, as with the dispatcher
    Yield,
    /// Channels of 1 message: a send waits until the task took the one before
    Channel1,
    /// Channels of 1024 messages: the sender goes on until one is full
    Bulk,
}

/// A task for each subscriber, with its channel
fn tokio_mpsc(subscribers: usize, pace: Pace) {
    let runtime = current_thread();
    let (how, capacity) = match pace {
        Pace::Yield => ("1 by 1 with yield_now", CAPACITY),
        Pace::Channel1 => ("channels of 1", 1),
        Pace::Bulk => ("in bulk", CAPACITY),
    };
    measure(&format!("one thread: tokio mpsc, {subscribers} tasks, {how}"), 41, || {
        runtime.block_on(async {
            let mut senders = Vec::new();
            let mut tasks = Vec::new();
            for _ in 0..subscribers {
                let (sender, mut receiver) = mpsc::channel::<OrderMsg>(capacity);
                senders.push(sender);
                tasks.push(tokio::spawn(async move {
                    let mut sum = 0_i64;
                    while let Some(order) = receiver.recv().await {
                        sum = sum.wrapping_add(order.price);
                    }
                    sum
                }));
            }
            let start = Instant::now();
            for i in 0..MESSAGES {
                for sender in &senders {
                    sender.send(order(i)).await.unwrap();
                }
                if let Pace::Yield = pace {
                    tokio::task::yield_now().await; // the tasks that got it run first
                }
            }
            drop(senders);
            for task in tasks {
                black_box(task.await.unwrap());
            }
            per(start, MESSAGES)
        })
    });
}

/// One broadcast channel, a task for each subscriber
fn tokio_broadcast(subscribers: usize) {
    let runtime = current_thread();
    measure(&format!("one thread: tokio broadcast, {subscribers} tasks, 1 by 1 with yield_now"), 41, || {
        runtime.block_on(async {
            let (sender, _) = broadcast::channel::<OrderMsg>(CAPACITY);
            let tasks: Vec<_> = (0..subscribers)
                .map(|_| {
                    let mut receiver = sender.subscribe();
                    tokio::spawn(async move {
                        let mut sum = 0_i64;
                        while let Ok(order) = receiver.recv().await {
                            sum = sum.wrapping_add(order.price);
                        }
                        sum
                    })
                })
                .collect();
            let start = Instant::now();
            for i in 0..MESSAGES {
                sender.send(order(i)).unwrap();
                tokio::task::yield_now().await;
            }
            drop(sender);
            for task in tasks {
                black_box(task.await.unwrap());
            }
            per(start, MESSAGES)
        })
    });
}

// Two threads

fn ring() -> (RingPublisher, Subscriber) {
    let (_, mut publishers, mut subscribers) =
        Disruptor::builder(CAPACITY, size_of::<OrderMsg>()).publisher("p").subscriber("s").build().unwrap();
    (publishers.remove(0), subscribers.remove(0))
}

fn ring_send(publisher: &mut RingPublisher, order: &OrderMsg) {
    let mut claim = publisher.claim(1, size_of::<OrderMsg>()).unwrap();
    claim.copy_from_slice(bytemuck::bytes_of(order));
    claim.commit();
}

fn ring_receive(subscriber: &mut Subscriber, sum: &mut i64) -> usize {
    subscriber.poll(CAPACITY, |frame| {
        let order: OrderMsg = bytemuck::pod_read_unaligned(frame.bytes);
        *sum = sum.wrapping_add(order.price);
    })
}

/// An order to the other thread, which sends it back
fn ring_round_trip() {
    measure("round trip: ring, spinning", 21, || {
        let ((mut there, mut arrives), (mut back, mut returns)) = (ring(), ring());
        thread::scope(|scope| {
            scope.spawn(move || {
                let mut sum = 0;
                for i in 0..TRIPS {
                    while ring_receive(&mut arrives, &mut sum) == 0 {
                        spin_loop();
                    }
                    ring_send(&mut back, &order(i));
                }
            });
            let (start, mut sum) = (Instant::now(), 0);
            for i in 0..TRIPS {
                ring_send(&mut there, &order(i));
                while ring_receive(&mut returns, &mut sum) == 0 {
                    spin_loop();
                }
            }
            per(start, TRIPS)
        })
    });
}

fn ring_stream() {
    measure("1 to 1: ring, spinning", 21, || {
        let (mut publisher, mut subscriber) = ring();
        thread::scope(|scope| {
            scope.spawn(move || {
                for i in 0..STREAM {
                    ring_send(&mut publisher, &order(i));
                }
            });
            let (start, mut left, mut sum) = (Instant::now(), STREAM as usize, 0);
            while left > 0 {
                match ring_receive(&mut subscriber, &mut sum) {
                    0 => spin_loop(),
                    taken => left -= taken,
                }
            }
            black_box(sum);
            per(start, STREAM)
        })
    });
}

/// Two tasks on the runtime of 2 threads: tokio puts them where it wants, also on one thread
fn tokio_round_trip_multi_thread() {
    let runtime = Builder::new_multi_thread().worker_threads(2).build().unwrap();
    measure("round trip: tokio mpsc, runtime of 2 threads", 21, || {
        runtime.block_on(async {
            let (there, mut arrives) = mpsc::channel::<OrderMsg>(1);
            let (back, mut returns) = mpsc::channel::<OrderMsg>(1);
            let other = tokio::spawn(async move {
                while let Some(order) = arrives.recv().await {
                    back.send(order).await.unwrap();
                }
            });
            let start = Instant::now();
            for i in 0..TRIPS {
                there.send(order(i)).await.unwrap();
                black_box(returns.recv().await.unwrap());
            }
            let time = per(start, TRIPS);
            drop(there);
            other.await.unwrap();
            time
        })
    });
}

/// A runtime of 1 thread on each side: each message crosses, and wakes up the other thread if it sleeps
fn tokio_round_trip_two_runtimes() {
    measure("round trip: tokio mpsc, 2 runtimes of 1 thread", 21, || {
        let (there, mut arrives) = mpsc::channel::<OrderMsg>(1);
        let (back, mut returns) = mpsc::channel::<OrderMsg>(1);
        thread::scope(|scope| {
            scope.spawn(move || {
                current_thread().block_on(async move {
                    while let Some(order) = arrives.recv().await {
                        back.send(order).await.unwrap();
                    }
                })
            });
            current_thread().block_on(async move {
                let start = Instant::now();
                for i in 0..TRIPS {
                    there.send(order(i)).await.unwrap();
                    black_box(returns.recv().await.unwrap());
                }
                per(start, TRIPS)
            })
        })
    });
}

fn tokio_stream_two_runtimes() {
    measure("1 to 1: tokio mpsc, 2 runtimes of 1 thread", 21, || {
        let (sender, mut receiver) = mpsc::channel::<OrderMsg>(CAPACITY);
        thread::scope(|scope| {
            scope.spawn(move || {
                current_thread().block_on(async move {
                    for i in 0..STREAM {
                        sender.send(order(i)).await.unwrap();
                    }
                })
            });
            current_thread().block_on(async move {
                let (start, mut sum) = (Instant::now(), 0_i64);
                while let Some(order) = receiver.recv().await {
                    sum = sum.wrapping_add(order.price);
                }
                black_box(sum);
                per(start, STREAM)
            })
        })
    });
}

fn main() {
    for subscribers in [1, 4] {
        dispatcher(subscribers);
        tokio_mpsc(subscribers, Pace::Yield);
        tokio_mpsc(subscribers, Pace::Channel1);
        tokio_mpsc(subscribers, Pace::Bulk);
        tokio_broadcast(subscribers);
    }
    ring_round_trip();
    tokio_round_trip_multi_thread();
    tokio_round_trip_two_runtimes();
    ring_stream();
    tokio_stream_two_runtimes();
}
