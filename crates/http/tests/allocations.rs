//! What a request allocates in the layer of nodenative: bodies of bytes nothing, routes the future of the handler

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use bytes::Bytes;
use http_body_util::BodyExt;
use hyper::body::Body as _;
use nodenative::http::{Body, Outcome, Request, Routes, StatusCode, body, empty};

/// The allocator of the system, which counts the allocations of each thread: the tests run in parallel
struct Counting;

thread_local! {
    static ALLOCATIONS: Cell<usize> = const { Cell::new(0) };
}

// SAFETY: every call goes to the allocator of the system, with the same arguments
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATIONS.with(|count| count.set(count.get() + 1));
        // SAFETY: the caller's contract, passed on
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: the caller's contract, passed on: `ptr` comes from `System`
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        ALLOCATIONS.with(|count| count.set(count.get() + 1));
        // SAFETY: the caller's contract, passed on: `ptr` comes from `System`
        unsafe { System.realloc(ptr, layout, size) }
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

/// The allocations of `f` on this thread, and its result
fn allocations<T>(f: impl FnOnce() -> T) -> (usize, T) {
    let before = ALLOCATIONS.with(Cell::get);
    let result = f();
    (ALLOCATIONS.with(Cell::get) - before, result)
}

fn request(path: &str) -> Request {
    Request::new(http::Request::get(path).body(Bytes::new()).unwrap())
}

/// Polls `handle` once: the routes of these tests answer at once
fn handle(routes: &Routes, request: Request) -> Outcome {
    let mut future = pin!(routes.handle(request));
    match future.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(outcome) => outcome.unwrap(),
        Poll::Pending => panic!("a route waited"),
    }
}

fn text(body: Body) -> String {
    let bytes = futures_executor(body.collect()).unwrap().to_bytes();
    String::from_utf8(bytes.to_vec()).unwrap()
}

/// Runs a future that doesn't wait
fn futures_executor<F: Future>(future: F) -> F::Output {
    match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(output) => output,
        Poll::Pending => panic!("waited"),
    }
}

#[test]
fn bodies_of_bytes_dont_allocate() {
    let file = Bytes::from(vec![b'x'; 1024]);
    // The first clone of bytes from a Vec allocates their count, once: as StaticFile does for each file
    drop(file.clone());
    let (count, responses) = allocations(|| {
        let bodies =
            [body(file.clone()), body(Bytes::from_static(b"text")), Body::from(Bytes::new()), Body::empty()];
        (bodies, empty(StatusCode::NOT_FOUND))
    });
    assert_eq!(count, 0);
    let ([file_body, static_body, no_bytes, nothing], response) = responses;
    assert_eq!(file_body.size_hint().exact(), Some(1024));
    assert!(!file_body.is_end_stream());
    assert_eq!(text(file_body), "x".repeat(1024));
    assert_eq!(text(static_body), "text");
    for empty_body in [no_bytes, nothing, response.into_body()] {
        assert!(empty_body.is_end_stream());
        assert_eq!(empty_body.size_hint().exact(), Some(0));
        assert_eq!(text(empty_body), "");
    }
}

#[test]
fn a_body_sends_its_bytes_once() {
    let mut body = body("once");
    let mut context = Context::from_waker(Waker::noop());
    let Poll::Ready(Some(Ok(frame))) = std::pin::Pin::new(&mut body).poll_frame(&mut context) else {
        panic!("no frame")
    };
    assert_eq!(frame.into_data().unwrap(), "once");
    assert!(body.is_end_stream());
    assert_eq!(body.size_hint().exact(), Some(0));
    assert!(matches!(std::pin::Pin::new(&mut body).poll_frame(&mut context), Poll::Ready(None)));
}

#[test]
fn boxed_bodies() {
    // Another body: its frames, its size and its errors
    let full = Body::boxed(http_body_util::Full::new(Bytes::from_static(b"full")));
    assert_eq!(full.size_hint().exact(), Some(4));
    assert!(!full.is_end_stream());
    assert!(Body::boxed(http_body_util::Empty::<Bytes>::new()).is_end_stream());
    assert_eq!(text(full), "full");
    let stream = futures_util::stream::iter([
        Ok(hyper::body::Frame::data(Bytes::from_static(b"a"))),
        Ok(hyper::body::Frame::data(Bytes::from_static(b"b"))),
        Err(std::io::Error::other("cut")),
    ]);
    let body = Body::boxed(http_body_util::StreamBody::new(stream));
    assert!(!body.is_end_stream());
    let error = futures_executor(body.collect()).unwrap_err();
    assert_eq!(error.to_string(), "cut");
}

#[test]
fn routes_allocate_the_future_of_their_handler() {
    let mut routes = Routes::default();
    routes.any("/files/", |_: Request| async { empty(StatusCode::OK) }).unwrap();
    routes.get("/n/{n}", |_: Request| async { empty(StatusCode::CREATED) }).unwrap();
    for index in 0..14 {
        routes.get(&format!("/other/{index}"), |_: Request| async { empty(StatusCode::OK) }).unwrap();
    }
    assert_eq!(routes.len(), 16);
    // No values to keep, and the matches on the stack: the box of the future only
    let incoming = request("/files/a");
    let (count, outcome) = allocations(|| handle(&routes, incoming));
    assert!(matches!(outcome, Outcome::Respond(response) if response.status() == StatusCode::OK));
    assert_eq!(count, 1);
    // A parameter: its value too
    let incoming = request("/n/5");
    let (count, outcome) = allocations(|| handle(&routes, incoming));
    assert!(matches!(outcome, Outcome::Respond(response) if response.status() == StatusCode::CREATED));
    assert!(count > 1, "{count}");
    // No route: nothing
    let incoming = request("/x");
    let (count, outcome) = allocations(|| handle(&routes, incoming));
    assert!(matches!(outcome, Outcome::Next(_)));
    assert_eq!(count, 0);
}
