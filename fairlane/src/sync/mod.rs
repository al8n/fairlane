//! The atomics, cells and locks the crate's concurrent code uses: std's, or loom's under
//! `cfg(loom)`, and the locks `parking_lot`'s where its feature is on. Everything that loom must see
//! goes through here.
//!
//! **The lock is chosen once, here,** and no call site names its type or its error: each takes it
//! through `lock`, and a test door through `try_lock`.
//!
//! - Under `cfg(loom)`, loom's.
//! - With the `parking_lot` feature, `parking_lot`'s, on every target but `wasm32-unknown-unknown`.
//! - Else std's, tried under a backoff before it is taken.
//!
//! **On `wasm32-unknown-unknown` the lock is std's, whatever the feature reads.** `parking_lot`
//! cannot park a thread there without its own `nightly` feature, and a contended lock would abort
//! the process. std's lock parks there through the wasm atomic wait, where std is built with
//! atomics; and without atomics that target runs one thread. The crate's manifest keeps
//! `parking_lot` out of that target's build, by the same condition.
//!
//! **No behaviour differs between the locks.** Every critical section of the crate leaves its state
//! whole before it can panic, so the state behind a lock that a panic poisoned is sound: std's
//! poison is read through, and `parking_lot`'s lock has none.

#[cfg(not(loom))]
pub(crate) use std::sync::{
  Arc, Weak,
  atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
};

#[cfg(loom)]
pub(crate) use loom::sync::{
  Arc,
  atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
};

#[cfg(loom)]
pub(crate) use weak::Weak;

/// A [`Weak`] of `arc`.
#[cfg(not(loom))]
#[inline]
pub(crate) fn downgrade<T: ?Sized>(arc: &Arc<T>) -> Weak<T> {
  Arc::downgrade(arc)
}

#[cfg(loom)]
pub(crate) use weak::downgrade;

/// An `Arc` of a slice, holding the items of `items` in their order.
#[cfg(not(loom))]
#[inline]
pub(crate) fn arc_slice<T>(items: Vec<T>) -> Arc<[T]> {
  Arc::from(items)
}

/// An `Arc` of a slice, holding the items of `items` in their order. loom's `Arc` takes an unsized
/// value only through `from_std`, from a std `Arc` that nothing else holds.
#[cfg(loom)]
#[inline]
pub(crate) fn arc_slice<T>(items: Vec<T>) -> Arc<[T]> {
  Arc::from_std(std::sync::Arc::from(items))
}

/// loom's `Arc` has no `Weak`. This stand-in, for that build alone, holds a strong `Arc` and
/// always upgrades.
///
/// - **A weak sender's** loses nothing a model checks: std's `upgrade` fails only once every handle
///   is gone, the last sender among them. By then the sender count, which loom models, reads zero,
///   and the upgrade answers `None` all the same.
/// - **A broadcast handle's** keeps alive the list it last saw. So a model explores a stale list
///   against a change, and the pointer that a swap takes out can be the last holder of a list: its
///   drop can then drop a subscriber's sender, close that channel, and run its wakers.
#[cfg(loom)]
mod weak {
  use loom::sync::Arc;

  pub(crate) struct Weak<T: ?Sized>(Arc<T>);

  impl<T: ?Sized> Weak<T> {
    #[inline]
    pub(crate) fn upgrade(&self) -> Option<Arc<T>> {
      Some(self.0.clone())
    }
  }

  impl<T: ?Sized> Clone for Weak<T> {
    #[inline]
    fn clone(&self) -> Self {
      Self(self.0.clone())
    }
  }

  /// A [`Weak`] of `arc`.
  #[inline]
  pub(crate) fn downgrade<T: ?Sized>(arc: &Arc<T>) -> Weak<T> {
    Weak(arc.clone())
  }
}

// The one choice of the lock: the first arm whose condition holds. It names the target that never
// takes `parking_lot`'s lock once, for both arms; the law after it names that target again, to
// check the choice.
cfg_select! {
  loom => {
    pub(crate) use loom::sync::{Mutex, MutexGuard};

    /// Locks `mutex`, reading through a poison, as std's lock is read.
    #[inline]
    pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
      mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Locks `mutex` where it is free, reading through a poison: `None` only where it is held.
    #[cfg(test)]
    pub(crate) fn try_lock<T>(mutex: &Mutex<T>) -> Option<MutexGuard<'_, T>> {
      match mutex.try_lock() {
        Ok(guard) => Some(guard),
        Err(std::sync::TryLockError::Poisoned(poisoned)) => Some(poisoned.into_inner()),
        Err(std::sync::TryLockError::WouldBlock) => None,
      }
    }
  }
  all(feature = "parking_lot", not(all(target_family = "wasm", target_os = "unknown"))) => {
    pub(crate) use parking_lot::{Mutex, MutexGuard};

    /// Locks `mutex`. `parking_lot`'s lock spins a little before it parks, and has no poison.
    #[inline]
    pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
      mutex.lock()
    }

    /// Locks `mutex` where it is free: `None` only where it is held.
    #[cfg(test)]
    #[inline]
    pub(crate) fn try_lock<T>(mutex: &Mutex<T>) -> Option<MutexGuard<'_, T>> {
      mutex.try_lock()
    }
  }
  _ => {
    pub(crate) use std::sync::{Mutex, MutexGuard};

    /// Locks `mutex`: tried under a backoff until the backoff is completed, and only then taken.
    /// A poison is read through, at both.
    ///
    /// std's contended path enters the kernel, with two system calls on macOS, where a `try_lock`
    /// never does. No critical section of the crate runs user code or waits for anyone, so a
    /// holder is often gone within the backoff.
    #[inline]
    pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
      let backoff = crossbeam_utils::Backoff::new();
      while !backoff.is_completed() {
        if let Some(guard) = try_lock(mutex) {
          return guard;
        }
        backoff.snooze();
      }
      mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Locks `mutex` where it is free, reading through a poison: `None` only where it is held.
    #[inline]
    pub(crate) fn try_lock<T>(mutex: &Mutex<T>) -> Option<MutexGuard<'_, T>> {
      match mutex.try_lock() {
        Ok(guard) => Some(guard),
        Err(std::sync::TryLockError::Poisoned(poisoned)) => Some(poisoned.into_inner()),
        Err(std::sync::TryLockError::WouldBlock) => None,
      }
    }
  }
}

// On `wasm32-unknown-unknown` the lock is std's whatever the feature reads. This compiles only
// where the choice above names std's `Mutex` on that target, and the cross build of the target
// checks it.
#[cfg(all(target_family = "wasm", target_os = "unknown", not(loom)))]
const _: fn(Mutex<()>) -> std::sync::Mutex<()> = core::convert::identity;

/// The store-buffering pairs of a wait, and nothing else. There are three such pairs.
///
/// - **A receive that waits.** A receive going to sleep publishes its place in the lane's count of
///   places queued (a store, under the arrivals line's lock) and then reads the lane's tail. A
///   commit moves the tail (a read-modify-write) and then reads that count. A chain (a receive that
///   took items and left some) reads the count at the same point as a commit, after it took an
///   item that a commit published, so it observes every receive that the commit observed; and so
///   does a notice passed on by a receive that leaves.
/// - **A reserve that waits,** in two pairs. A reserve joining its lane's line counts its place (a
///   read-modify-write of `in_line`) and then reads the lane's grant word and its `received`. A
///   receive moves `received` (a read-modify-write of the head, or a store of `taken`) and then
///   reads `in_line`. A unit given back with no item moves the grant word (a read-modify-write)
///   and then, where that step read neither `WAITING` nor `SEALED`, reads `in_line`.
///
/// In each pair no wakeup is lost if one side's read observes the other side's write; and in a
/// reserve's two, no reserve begins to wait beside a unit that no call in progress still owes it.
///
/// - **In production** this rests on `SeqCst` accesses on both sides: every modification of a
///   count, a store or a read-modify-write, of a tail, of a head, of `taken` and of a grant word is
///   `SeqCst`, and both reads are `SeqCst` loads. Rust's atomics follow C++20's model, whose
///   [atomics.order] puts every `SeqCst` operation in one total order `S` consistent with each
///   thread's program order, and lets a `SeqCst` load of an object whose modifications are all
///   `SeqCst` read only the last of them before it in `S`. Of the two reads, the later in `S`
///   follows the other side's write in `S`, and so reads it.
/// - **Under loom** this function is `fence(SeqCst)` at exactly each pair's two points: on each
///   side, after that side's write and before its read. loom 0.7 models `SeqCst` accesses as
///   `AcqRel` (its README, "Unsupported features"), under which both reads may miss, a false
///   alarm; it does model `SeqCst` fences. C++20 [atomics.fences] gives the same guarantee
///   from the fences: for a write A sequenced before a `SeqCst` fence X, and a `SeqCst` fence Y
///   sequenced before a read B of the same object, where X precedes Y in `S`, B observes A or a
///   later write. Whichever of the two fences comes first in `S`, the other side's read observes
///   this side's write.
///
/// Outside loom it compiles to nothing. No other ordering argument in the crate rests on it.
#[inline(always)]
pub(crate) fn pair_fence() {
  #[cfg(loom)]
  loom::sync::atomic::fence(Ordering::SeqCst);
}

pub(crate) use cell::UnsafeCell;

pub(crate) mod seq;

#[cfg(not(loom))]
mod cell {
  /// `core::cell::UnsafeCell` with loom's access API, so one body of code runs under both.
  #[repr(transparent)]
  pub(crate) struct UnsafeCell<T>(core::cell::UnsafeCell<T>);

  impl<T> UnsafeCell<T> {
    #[inline]
    pub(crate) const fn new(value: T) -> Self {
      Self(core::cell::UnsafeCell::new(value))
    }

    /// Calls `f` with a pointer for reading.
    #[inline]
    pub(crate) fn with<R>(&self, f: impl FnOnce(*const T) -> R) -> R {
      f(self.0.get())
    }

    /// Calls `f` with a pointer for writing.
    #[inline]
    pub(crate) fn with_mut<R>(&self, f: impl FnOnce(*mut T) -> R) -> R {
      f(self.0.get())
    }
  }
}

#[cfg(loom)]
mod cell {
  pub(crate) use loom::cell::UnsafeCell;
}

/// Waits out another thread's last few instructions: a backoff, or a yield to loom's scheduler.
///
/// Each wait takes a witness: the exact state the caller's decision to wait read. Outside loom it
/// is unused. Under loom, a wait whose witness equals the previous wait's is a repeat of identical
/// reads leading to the identical decision, equivalent to one wait, and `loom::skip_branch()`
/// stops exploring it: loom's DPOR would otherwise run two spinners in turn without end, as a
/// switch between threads that yield is no preemption. Any change in the witness keeps the
/// branch, so a wait on another cell (another pop took `head` meanwhile) is still explored.
pub(crate) struct Spin {
  #[cfg(not(loom))]
  backoff: crossbeam_utils::Backoff,
  /// Under loom, the waits so far: a diagnostic for a spin that loom runs without end.
  #[cfg(loom)]
  waits: core::cell::Cell<u32>,
  /// Under loom, the previous wait's witness.
  #[cfg(loom)]
  last: core::cell::Cell<Option<[u64; 3]>>,
}

/// Under loom, the waits after which a spin is reported. Every spin of the crate waits for
/// another thread's last few instructions, which loom schedules after one yield; a spin past this
/// is a schedule loom runs without end, as two spinners run in turn, not a slow thread.
#[cfg(loom)]
const LOOM_SPIN_LIMIT: u32 = 64;

impl Spin {
  #[inline]
  pub(crate) fn new() -> Self {
    Self {
      #[cfg(not(loom))]
      backoff: crossbeam_utils::Backoff::new(),
      #[cfg(loom)]
      waits: core::cell::Cell::new(0),
      #[cfg(loom)]
      last: core::cell::Cell::new(None),
    }
  }

  /// One wait, after a decision that read `witness`.
  #[inline]
  pub(crate) fn wait(&self, witness: [u64; 3]) {
    #[cfg(not(loom))]
    {
      let _ = witness;
      self.backoff.snooze();
    }
    #[cfg(loom)]
    {
      let waits = self.waits.get() + 1;
      self.waits.set(waits);
      assert!(
        waits <= LOOM_SPIN_LIMIT,
        "a spin outlived {LOOM_SPIN_LIMIT} waits under loom"
      );
      if self.last.replace(Some(witness)) == Some(witness) {
        loom::skip_branch();
      }
      loom::thread::yield_now();
    }
  }
}

/// Maximum number of spin hints a single [`HintBackoff::wait`] runs.
#[cfg(not(loom))]
const MAX_HINTS: u8 = 4;

/// A short, capped spin-only backoff after a lost compare-and-swap.
///
/// Outside loom it runs `1, 2, 4, 4, …` spin hints per wait and never yields the thread. Under
/// loom it is empty: a lost compare-and-swap means another thread already made progress, so the
/// caller's loop cannot run without end.
pub(crate) struct HintBackoff {
  #[cfg(not(loom))]
  hints: u8,
}

impl HintBackoff {
  #[inline]
  pub(crate) const fn new() -> Self {
    Self {
      #[cfg(not(loom))]
      hints: 1,
    }
  }

  /// One spin-only wait.
  #[inline]
  pub(crate) fn wait(&mut self) {
    #[cfg(not(loom))]
    {
      for _ in 0..self.hints {
        core::hint::spin_loop();
      }
      self.hints = (self.hints << 1).min(MAX_HINTS);
    }
  }
}

#[cfg(all(test, not(loom)))]
mod tests;
