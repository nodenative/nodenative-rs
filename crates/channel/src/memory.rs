use std::alloc::{Layout, alloc_zeroed, dealloc, handle_alloc_error};
use std::ptr::NonNull;

use crossbeam_utils::CachePadded;

/// The alignment that keeps two threads from writing one cache line: 64 bytes, or 128 where the CPU fetches lines in
/// pairs (x86-64) or has larger ones (Apple's arm64)
pub(crate) const CACHE_LINE: usize = align_of::<CachePadded<u8>>();

/// Zeroed bytes, aligned to a cache line, which several threads access through pointers
#[derive(Debug)]
pub(crate) struct Memory {
    ptr: NonNull<u8>,
    layout: Layout,
}

impl Memory {
    /// `None` if a program can't have so much memory
    pub(crate) fn zeroed(size: usize) -> Option<Self> {
        let layout = Layout::from_size_align(size.max(1), CACHE_LINE).ok()?;
        // SAFETY: the size is not 0
        let ptr = NonNull::new(unsafe { alloc_zeroed(layout) }).unwrap_or_else(|| handle_alloc_error(layout));
        // The kernel gives a page when it is first written: do that now, not when the first frames are published
        for page in (0..size).step_by(4096) {
            // SAFETY: inside the allocation, which nobody else has yet
            unsafe { ptr.add(page).write_volatile(0) };
        }
        Some(Self { ptr, layout })
    }

    #[inline(always)]
    pub(crate) fn ptr(&self) -> NonNull<u8> {
        self.ptr
    }
}

impl Drop for Memory {
    fn drop(&mut self) {
        // SAFETY: allocated with this layout
        unsafe { dealloc(self.ptr.as_ptr(), self.layout) };
    }
}

// SAFETY: only an address and a layout. Who accesses the bytes, and when, is up to the owner of the Memory.
unsafe impl Send for Memory {}
// SAFETY: as above
unsafe impl Sync for Memory {}
