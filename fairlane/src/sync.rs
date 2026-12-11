//! The atomics and cells the crate's concurrent code uses: std's, or loom's under `cfg(loom)`.
//! Everything that loom must see goes through here.

#[cfg(not(loom))]
pub(crate) use std::sync::{
  Arc, Mutex, MutexGuard, Weak,
  atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
};

#[cfg(loom)]
pub(crate) use loom::sync::{
  Arc, Mutex, MutexGuard,
  atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
};

#[cfg(loom)]
pub(crate) use weak::Weak;

/// A [`Weak`] of `arc`.
#[cfg(not(loom))]
#[inline]
pub(crate) fn downgrade<T>(arc: &Arc<T>) -> Weak<T> {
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
/// always upgrades, and nothing a model checks is lost by it. std's `upgrade` fails only once the
/// shared state is dropped, so only once every handle is gone, the last sender among them: by then
/// the sender count, fairlane's own atomic, which loom models, reads zero, and the upgrade that
/// follows answers `None` all the same.
#[cfg(loom)]
mod weak {
  use loom::sync::Arc;

  pub(crate) struct Weak<T>(Arc<T>);

  impl<T> Weak<T> {
    #[inline]
    pub(crate) fn upgrade(&self) -> Option<Arc<T>> {
      Some(self.0.clone())
    }
  }

  impl<T> Clone for Weak<T> {
    #[inline]
    fn clone(&self) -> Self {
      Self(self.0.clone())
    }
  }

  /// A [`Weak`] of `arc`.
  #[inline]
  pub(crate) fn downgrade<T>(arc: &Arc<T>) -> Weak<T> {
    Weak(arc.clone())
  }
}

/// Locks `mutex`, reading through a poison: every critical section of the crate leaves its state
/// whole before it can panic, so the state behind a poisoned lock is sound.
#[inline]
pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
  mutex
    .lock()
    .unwrap_or_else(std::sync::PoisonError::into_inner)
}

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
