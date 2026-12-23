use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;

use nodenative_channel::{Claim, ClaimError, Disruptor, DisruptorError, Publisher, Subscriber};

/// Miri runs each instruction in software
const FRAMES: u64 = if cfg!(miri) { 200 } else { 200_000 };

fn ring(slots: usize, publishers: usize, subscribers: usize) -> (Disruptor, Vec<Publisher>, Vec<Subscriber>) {
    let builder = Disruptor::builder(slots, 32);
    let builder = (0..publishers).fold(builder, |b, i| b.publisher(format!("p{i}")));
    (0..subscribers).fold(builder, |b, i| b.subscriber(format!("s{i}"))).build().unwrap()
}

/// A frame of 8 to 32 bytes, all with the value
fn write(mut claim: Claim<'_>, value: u64) {
    for word in claim.as_chunks_mut::<8>().0 {
        word.copy_from_slice(&value.to_ne_bytes());
    }
    claim.commit();
}

fn size(value: u64) -> usize {
    8 * (1 + value as usize % 4)
}

fn publish(publisher: &mut Publisher, kind: u32, value: u64) {
    write(publisher.claim(kind, size(value)).unwrap(), value);
}

/// The kinds and values of the frames that are there
fn poll(subscriber: &mut Subscriber, limit: usize) -> Vec<(u32, u64)> {
    let mut frames = Vec::new();
    subscriber.poll(limit, |frame| {
        let words: Vec<_> =
            frame.bytes.as_chunks::<8>().0.iter().map(|word| u64::from_ne_bytes(*word)).collect();
        assert_eq!(words.len(), size(words[0]) / 8, "the size of the frame");
        assert!(words.iter().all(|word| *word == words[0]), "torn: {words:?}");
        assert_eq!(frame.bytes.as_ptr() as usize % 8, 0);
        frames.push((frame.kind, words[0]));
    });
    frames
}

#[test]
fn every_subscriber_gets_every_frame() {
    for publishers in [1, 2] {
        let (ring, mut p, mut s) = ring(5, publishers, 2);
        assert_eq!(ring.slots(), 8, "a power of 2");
        assert!(s[0].is_empty());
        let last = p.len() - 1;
        publish(&mut p[0], 1, 10);
        publish(&mut p[last], 2, 11);
        publish(&mut p[0], 1, 12);
        assert!(!s[0].is_empty());
        assert_eq!(poll(&mut s[0], 2), [(1, 10), (2, 11)]);
        assert_eq!(ring.slowest_subscriber(), Some("s1"));
        assert_eq!(poll(&mut s[0], 100), [(1, 12)]);
        assert_eq!(poll(&mut s[0], 100), []);
        assert_eq!(poll(&mut s[1], 100), [(1, 10), (2, 11), (1, 12)]);
    }
}

/// `usize::MAX`: as many as there are. The end of a poll is its start plus the limit, which went past `u64::MAX` once
/// the subscriber had read a frame: a panic in a debug build, no frame ever again in a release.
#[test]
fn a_limit_of_usize_max_takes_every_frame() {
    let (_ring, mut p, mut s) = ring(8, 1, 1);
    for round in 0..3 {
        publish(&mut p[0], 1, round);
        publish(&mut p[0], 2, round + 1);
        assert_eq!(poll(&mut s[0], usize::MAX), [(1, round), (2, round + 1)], "round {round}");
    }
}

#[test]
fn a_full_ring_waits_for_the_slowest() {
    for publishers in [1, 2] {
        let (_, mut p, mut s) = ring(4, publishers, 2);
        for value in 0..4 {
            publish(&mut p[0], 0, value);
        }
        for publisher in &mut p {
            assert_eq!(publisher.try_claim(0, 8).unwrap_err(), ClaimError::Full);
        }
        poll(&mut s[0], 4);
        assert_eq!(p[0].try_claim(0, 8).unwrap_err(), ClaimError::Full, "s1 read nothing");
        poll(&mut s[1], 1);
        publish(&mut p[0], 0, 4);
        assert_eq!(p[0].try_claim(0, 8).unwrap_err(), ClaimError::Full);
        // Nobody waits for a subscriber that is gone
        s.pop();
        publish(&mut p[0], 0, 5);
        assert_eq!(poll(&mut s[0], 100), [(0, 4), (0, 5)]);
    }
}

#[test]
fn without_subscriber_nothing_is_published() {
    for publishers in [1, 2] {
        let (ring, mut p, s) = ring(2, publishers, 2);
        drop(s);
        assert_eq!(ring.slowest_subscriber(), None);
        let claims = (0..10).filter(|_| match p[0].claim(0, 8) {
            Ok(claim) => {
                claim.commit();
                true
            }
            Err(e) => {
                assert_eq!(e, ClaimError::NoSubscriber);
                false
            }
        });
        assert!(claims.count() <= 2, "at most until the publisher looks at the subscribers");
    }
}

#[test]
fn an_abandoned_claim_is_skipped() {
    for publishers in [1, 2] {
        let (_, mut p, mut s) = ring(4, publishers, 1);
        for value in 0..10 {
            publish(&mut p[0], 0, value);
            drop(p[0].try_claim(9, 32).unwrap());
            assert_eq!(poll(&mut s[0], 4), [(0, value)]);
        }
    }
}

#[test]
fn a_panic_in_a_handler_keeps_the_position() {
    let (_, mut p, mut s) = ring(4, 1, 1);
    for value in 0..3 {
        publish(&mut p[0], 0, value);
    }
    let result = catch_unwind(AssertUnwindSafe(|| {
        s[0].poll(4, |frame| assert_eq!(frame.bytes[0], 0));
    }));
    assert!(result.is_err());
    assert_eq!(poll(&mut s[0], 4), [(0, 2)], "0 is read, 1 panicked");
}

#[test]
fn errors() {
    let build =
        |slots, size| Disruptor::builder(slots, size).publisher("p").subscriber("s").build().map(drop);
    assert_eq!(build(1, 8), Err(DisruptorError::Slots(1)));
    assert_eq!(build(2, 0), Err(DisruptorError::FrameSize(0)));
    assert_eq!(Disruptor::builder(2, 8).publisher("p").build().map(drop), Err(DisruptorError::NoSubscriber));
    assert_eq!(Disruptor::builder(2, 8).subscriber("s").build().map(drop), Err(DisruptorError::NoPublisher));
    let (_, mut p, _s) = ring(2, 1, 1);
    assert_eq!(p[0].claim(0, 33).unwrap_err(), ClaimError::TooLarge);
}

/// Each subscriber sees the frames of each publisher in order, none missing, and all subscribers the same order
fn threads(slots: usize, publishers: usize, subscribers: usize) {
    let (_, p, s) = ring(slots, publishers, subscribers);
    let hashes: Vec<u64> = thread::scope(|scope| {
        for (kind, mut publisher) in p.into_iter().enumerate() {
            scope.spawn(move || {
                for value in 0..FRAMES {
                    publish(&mut publisher, kind as u32, value);
                }
            });
        }
        let readers: Vec<_> = s
            .into_iter()
            .map(|mut subscriber| {
                scope.spawn(move || {
                    let mut next = vec![0; publishers];
                    let mut order = 0_u64;
                    while next.iter().any(|next| *next < FRAMES) {
                        let frames = poll(&mut subscriber, 7);
                        if frames.is_empty() {
                            thread::yield_now();
                        }
                        for (kind, value) in frames {
                            assert_eq!(value, next[kind as usize], "of publisher {kind}");
                            next[kind as usize] += 1;
                            order = order.wrapping_mul(31).wrapping_add(u64::from(kind));
                        }
                    }
                    order
                })
            })
            .collect();
        readers.into_iter().map(|reader| reader.join().unwrap()).collect()
    });
    assert!(hashes.iter().all(|hash| *hash == hashes[0]), "one order for all");
}

#[test]
fn one_to_one() {
    threads(8, 1, 1);
}
#[test]
fn one_to_three() {
    threads(8, 1, 3);
}
#[test]
fn three_to_one() {
    threads(4, 3, 1);
}
#[test]
fn three_to_two() {
    threads(4, 3, 2);
}

/// Subscribers leave while the publishers write: nobody waits for them, and nothing races
#[test]
fn subscribers_leave_at_any_time() {
    let (_, p, s) = ring(4, 2, 2);
    let taken = AtomicU64::new(0);
    thread::scope(|scope| {
        for mut publisher in p {
            scope.spawn(move || {
                for value in 0..FRAMES {
                    match publisher.claim(0, size(value)) {
                        Ok(claim) => write(claim, value),
                        Err(e) => return assert_eq!(e, ClaimError::NoSubscriber),
                    }
                }
            });
        }
        for (i, mut subscriber) in s.into_iter().enumerate() {
            let taken = &taken;
            scope.spawn(move || {
                for _ in 0..50 * (i + 1) {
                    taken.fetch_add(poll(&mut subscriber, 3).len() as u64, Ordering::Relaxed);
                    thread::yield_now();
                }
            });
        }
    });
}
