//! Serves the nodes of a config, until it is killed: `serve config.yaml [allocations.txt]`. With the second argument,
//! it writes there, every 100 ms, how many allocations the process has made: `bench/http_cpu.sh` reads it to count
//! the allocations of a request.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use nodenative::config::parse_yaml;
use nodenative::{Engine, Registry};

/// The allocator of the system, which counts the allocations
struct Counting;

static ALLOCATIONS: AtomicU64 = AtomicU64::new(0);

// SAFETY: every call goes to the allocator of the system, with the same arguments
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        // SAFETY: the caller's contract, passed on
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: the caller's contract, passed on: `ptr` comes from `System`
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        // SAFETY: the caller's contract, passed on: `ptr` comes from `System`
        unsafe { System.realloc(ptr, layout, size) }
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut arguments = std::env::args().skip(1);
    let config = arguments.next().ok_or("usage: serve config.yaml [allocations.txt]")?;
    let allocations = arguments.next();
    let mut registry = Registry::new();
    nodenative::http::add_nodes(&mut registry)?;
    let mut engine = Engine::new(registry);
    engine.configure(&parse_yaml(&std::fs::read_to_string(&config)?, &config)?)?;
    engine.start()?;
    loop {
        std::thread::sleep(Duration::from_millis(100));
        if let Some(file) = &allocations {
            std::fs::write(file, ALLOCATIONS.load(Ordering::Relaxed).to_string())?;
        }
    }
}
