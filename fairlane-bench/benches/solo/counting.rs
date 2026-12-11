//! A counting global allocator for `solo`'s single-thread allocation readings.
//!
//! `EVENTS` and `BYTES` are thread-local and updated through `try_with`, so an allocation made
//! while thread-local storage is being set up or torn down is skipped rather than re-entering it.
//! Every workload in `solo` runs on one thread, so thread-local counters see the whole measured
//! window.
//!
//! `EVENTS` counts requests (`alloc`, `alloc_zeroed` and `realloc`), and `BYTES` sums the byte
//! sizes those requests ask for (`layout.size()` on `alloc` and `alloc_zeroed`, `new_size` on
//! `realloc`). `dealloc` forwards straight to the system allocator without touching thread-local
//! storage.

use std::{
  alloc::{GlobalAlloc, Layout, System},
  cell::Cell,
};

thread_local! {
  /// Allocation requests made on this thread.
  static EVENTS: Cell<u64> = const { Cell::new(0) };
  /// Bytes asked for across those requests on this thread.
  static BYTES: Cell<u64> = const { Cell::new(0) };
}

pub struct Counting;

#[inline]
fn record(bytes: usize) {
  let _ = EVENTS.try_with(|count| count.set(count.get() + 1));
  let _ = BYTES.try_with(|sum| sum.set(sum.get() + bytes as u64));
}

// SAFETY: every method forwards the caller's arguments unchanged to `std::alloc::System`.
unsafe impl GlobalAlloc for Counting {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    record(layout.size());
    // SAFETY: the caller upholds `GlobalAlloc::alloc`'s layout preconditions.
    unsafe { System.alloc(layout) }
  }

  unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
    record(layout.size());
    // SAFETY: the caller upholds `GlobalAlloc::alloc_zeroed`'s layout preconditions.
    unsafe { System.alloc_zeroed(layout) }
  }

  unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
    record(new_size);
    // SAFETY: the caller upholds `GlobalAlloc::realloc`'s pointer and layout preconditions.
    unsafe { System.realloc(ptr, layout, new_size) }
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    // SAFETY: the caller upholds `GlobalAlloc::dealloc`'s pointer and layout preconditions.
    unsafe { System.dealloc(ptr, layout) }
  }
}

/// Runs `body` and returns `(events, bytes)` asked for on this thread inside it.
pub fn measure(body: impl FnOnce()) -> (u64, u64) {
  let before_events = EVENTS.with(Cell::get);
  let before_bytes = BYTES.with(Cell::get);
  body();
  let events = EVENTS.with(Cell::get) - before_events;
  let bytes = BYTES.with(Cell::get) - before_bytes;
  (events, bytes)
}

/// Touches the thread-local counters once before any measured window opens.
pub fn touch() {
  let _ = measure(|| {});
}
