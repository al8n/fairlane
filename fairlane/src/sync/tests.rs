//! Laws of the crate's lock, in the build that runs them: `parking_lot`'s with its feature, std's
//! without it.

use core::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::thread;

use super::{HintBackoff, Mutex, lock, try_lock};

/// A held lock reads as held through `try_lock`, and as free once it is let go.
#[test]
fn a_held_lock_reads_as_held_and_a_lock_let_go_as_free() {
  let mutex = Mutex::new(7_u32);
  let held = lock(&mutex);
  assert!(try_lock(&mutex).is_none(), "a held lock read as free");
  drop(held);
  assert_eq!(
    try_lock(&mutex).as_deref(),
    Some(&7),
    "a lock let go read as held"
  );
}

/// `lock` waits for a holder on another thread, and then holds the lock. This thread holds it
/// while a second thread asks for it; once this thread lets it go, the second takes it, and writes
/// under it.
#[test]
fn lock_waits_for_a_holder_on_another_thread_and_then_holds_it() {
  let mutex = Mutex::new(0_u32);
  let asking = AtomicBool::new(false);
  let held = lock(&mutex);
  thread::scope(|scope| {
    let waiter = scope.spawn(|| {
      asking.store(true, SeqCst);
      *lock(&mutex) += 1;
    });
    while !asking.load(SeqCst) {
      thread::yield_now();
    }
    assert_eq!(*held, 0, "the waiter wrote under a lock this thread held");
    drop(held);
    waiter.join().unwrap();
  });
  assert_eq!(
    *lock(&mutex),
    1,
    "the waiter took the lock once it was let go"
  );
}

/// Without the feature, a lock that a panicking thread poisoned is locked, and tried, through the
/// poison: every critical section of the crate leaves its state whole before it can panic, so the
/// state behind the lock is sound. `parking_lot`'s lock has no poison.
#[cfg(not(feature = "parking_lot"))]
#[test]
fn a_poisoned_lock_is_locked_and_tried_through_its_poison() {
  use core::panic::AssertUnwindSafe;
  use std::panic::catch_unwind;

  /// A holder's panic, from a call that answers nothing.
  fn holder_panics() {
    panic!("a holder of the lock panics");
  }

  let mutex = Mutex::new(3_u32);
  let unwound = catch_unwind(AssertUnwindSafe(|| {
    let _held = lock(&mutex);
    holder_panics();
  }));
  assert!(unwound.is_err(), "the holder panicked");
  assert!(mutex.is_poisoned(), "the panic poisoned the lock");
  assert_eq!(*lock(&mutex), 3, "`lock` did not read through the poison");
  assert_eq!(
    try_lock(&mutex).as_deref(),
    Some(&3),
    "`try_lock` did not read through the poison"
  );
}

/// `HintBackoff` doubles its spin count up to four hints and holds there.
#[test]
fn hint_backoff_doubles_to_four_and_holds() {
  let mut backoff = HintBackoff::new();
  for expected in [1, 2, 4, 4, 4] {
    assert_eq!(backoff.hints, expected);
    backoff.wait();
  }
}
