//! Running wakers, which are user code, so that one that panics stops nothing else.
//!
//! A waker's `wake`, `clone` and `drop` may each panic. The crate never runs one under its locks,
//! and makes the state changes a waker stands for before it runs the waker. [`Wakes`] then runs
//! each waker's wake or drop under a catch of its own, so that a panic in one leaves no other waker
//! unrun. The first panic is raised again once every waker has run, or disposed of where the
//! thread is already unwinding: a second panic there would abort the process. Every later panic is
//! dropped at once, as it is caught.

use core::{any::Any, panic::AssertUnwindSafe, task::Waker};
use std::{
  panic::{catch_unwind, resume_unwind},
  thread,
};

use crate::counters::{self, Event};

/// Wakers being run: woken or dropped, each under its own catch. It keeps the first panic, to be
/// raised by [`finish`](Self::finish), and drops every later one at once.
///
/// Dropped without [`finish`](Self::finish), on an unwind for instance, it disposes of the panic
/// it holds.
///
/// A call that lets no waker go makes none. One is made only where a waker is held for certain,
/// where a close runs, or once a test has found a waker held.
#[must_use = "`finish` raises a waker's panic again"]
pub(crate) struct Wakes {
  /// The first panic held.
  panic: Option<Box<dyn Any + Send>>,
}

impl Wakes {
  /// A holder of no panic yet. It counts itself under the counters' switch, and in the unit laws
  /// on the thread that makes it ([`made`]).
  #[inline]
  pub(crate) fn new() -> Self {
    counters::hit(Event::WakesMade);
    #[cfg(all(test, not(loom)))]
    let _ = MADE.try_with(|made| made.set(made.get() + 1));
    Self { panic: None }
  }

  /// Wakes `waker`, where there is one.
  #[inline]
  pub(crate) fn wake(&mut self, waker: Option<Waker>) {
    if let Some(waker) = waker {
      self.run(move || waker.wake());
    }
  }

  /// Drops `waker`, where there is one.
  #[inline]
  pub(crate) fn discard(&mut self, waker: Option<Waker>) {
    if let Some(waker) = waker {
      self.run(move || drop(waker));
    }
  }

  fn run(&mut self, f: impl FnOnce()) {
    if let Err(panic) = catch_unwind(AssertUnwindSafe(f)) {
      self.hold(panic);
    }
  }

  /// Keeps `panic` where it is the first, to be raised by [`finish`](Self::finish); disposes of
  /// it at once otherwise.
  fn hold(&mut self, panic: Box<dyn Any + Send>) {
    match self.panic {
      None => self.panic = Some(panic),
      Some(_) => dispose(panic),
    }
  }

  /// Raises the first panic again, unless the thread is already unwinding: one test of the panic
  /// held, and the rest out of line.
  #[inline]
  pub(crate) fn finish(mut self) {
    if let Some(panic) = self.panic.take() {
      raise(panic);
    }
  }
}

impl Drop for Wakes {
  /// One test of the panic held, and its disposal out of line.
  #[inline]
  fn drop(&mut self) {
    if let Some(panic) = self.panic.take() {
      dispose(panic);
    }
  }
}

/// What [`Wakes::finish`] does with the first panic it held: raises it again, or disposes of it
/// where the thread is already unwinding, since a second panic there would abort the process.
#[cold]
fn raise(panic: Box<dyn Any + Send>) {
  if thread::panicking() {
    dispose(panic);
  } else {
    resume_unwind(panic);
  }
}

#[cfg(all(test, not(loom)))]
std::thread_local! {
  /// The `Wakes` made on this thread. A `const` count with no destructor, so it is reached for the
  /// thread's whole life, inside a thread-local's destructor too.
  static MADE: core::cell::Cell<usize> = const { core::cell::Cell::new(0) };
}

/// The `Wakes` made on this thread so far: how a law tells that a door which let no waker go made
/// none.
#[cfg(all(test, not(loom)))]
pub(crate) fn made() -> usize {
  MADE.try_with(core::cell::Cell::get).unwrap_or(0)
}

/// Drops a caught panic's payload, and each payload its drop panics with in turn, each under a
/// catch of its own, until one drop ends without a panic.
///
/// A payload whose drop panics hands over a payload of its own, which may own something only its
/// drop gives back: another channel's permit, for instance. So none is forgotten, however long
/// the chain. A chain that never ends is a destructor that never returns, like a loop in a `Drop`:
/// the user's code, and its to end.
#[cold]
pub(crate) fn dispose(payload: Box<dyn Any + Send>) {
  let mut payload = payload;
  while let Err(again) = catch_unwind(AssertUnwindSafe(move || drop(payload))) {
    payload = again;
  }
}

/// Wakes `waker`, as [`Wakes`] does.
#[inline]
pub(crate) fn wake(waker: Option<Waker>) {
  if waker.is_some() {
    let mut wakes = Wakes::new();
    wakes.wake(waker);
    wakes.finish();
  }
}

/// How many wakers [`Staged`] keeps without allocating: a call that grants room to no more than
/// this many reserves allocates nothing.
const STAGED_INLINE: usize = 8;

/// The wakers of the reserves a call grants room to, kept until the call has made every change of
/// its own state, and woken then: by [`wake`](Self::wake), or, where it is dropped first, as on an
/// unwind, by its drop. A fan-out's send keeps those of its give-backs in one.
///
/// Only a waker that exists is kept: a unit given back to nobody keeps nothing, so a call that
/// grants room to nobody allocates nothing. The first wakers are inline; the rest go into a `Vec`,
/// as std grows it.
pub(crate) struct Staged {
  inline: [Option<Waker>; STAGED_INLINE],
  more: Vec<Waker>,
  /// Inline places filled.
  filled: usize,
}

impl Staged {
  #[inline]
  pub(crate) const fn new() -> Self {
    Self {
      inline: [const { None }; STAGED_INLINE],
      more: Vec::new(),
      filled: 0,
    }
  }

  /// Keeps the waker of the reserve a unit was granted to, where there is one, to be woken with
  /// the rest.
  pub(crate) fn keep(&mut self, waker: Option<Waker>) {
    let Some(waker) = waker else {
      return;
    };
    match self.inline.get_mut(self.filled) {
      Some(slot) => {
        *slot = Some(waker);
        self.filled += 1;
      }
      None => self.more.push(waker),
    }
  }

  /// Wakes every waker kept through the caller's `wakes`, each under its own catch, and raises
  /// nothing: a waker's panic is `wakes`'s to hold, and is raised where its holder finishes it. So
  /// a caller with more to let go after its wakers raises their panic at its very end. It is empty
  /// again after.
  pub(crate) fn wake_into(&mut self, wakes: &mut Wakes) {
    for slot in &mut self.inline[..self.filled] {
      wakes.wake(slot.take());
    }
    self.filled = 0;
    for waker in self.more.drain(..) {
      wakes.wake(Some(waker));
    }
  }

  /// Whether it keeps no waker.
  #[inline]
  pub(crate) fn is_empty(&self) -> bool {
    self.filled == 0 && self.more.is_empty()
  }

  /// Wakes every waker kept, each under its own catch, and raises the first panic again once all
  /// have run, unless the thread is already unwinding. It is empty again after.
  pub(crate) fn wake(&mut self) {
    let mut wakes = Wakes::new();
    self.wake_into(&mut wakes);
    wakes.finish();
  }
}

impl Drop for Staged {
  /// A waker kept is a grant's: it is woken, never dropped unwoken. One that keeps none returns at
  /// once, and makes no `Wakes`.
  fn drop(&mut self) {
    if self.is_empty() {
      return;
    }
    self.wake();
  }
}

/// Wakers a reserve no longer needs, kept until the reserve owns its verdict.
///
/// A reserve's poll can end with a waker it cloned and did not store, or one its refresh replaced.
/// Their drops are user code, so they are run only after the caller holds its `Permit`: a panic in
/// one then unwinds through the permit, which gives its room back, and no granted unit is lost.
pub(crate) struct Spare {
  wakers: [Option<Waker>; 2],
}

impl Spare {
  #[inline]
  pub(crate) const fn new() -> Self {
    Self {
      wakers: [None, None],
    }
  }

  /// Keeps `waker` to be dropped with the rest. A reserve's poll keeps at most two: the clone it
  /// made, and the waker that clone replaced.
  #[inline]
  pub(crate) fn keep(&mut self, waker: Option<Waker>) {
    let Some(waker) = waker else {
      return;
    };
    match self.wakers.iter_mut().find(|slot| slot.is_none()) {
      Some(slot) => *slot = Some(waker),
      None => {
        debug_assert!(false, "a reserve's poll keeps at most two wakers");
        let mut wakes = Wakes::new();
        wakes.discard(Some(waker));
        wakes.finish();
      }
    }
  }
}

impl Drop for Spare {
  /// Where it keeps no waker, it lets none go, and returns at once with no `Wakes`.
  #[inline]
  fn drop(&mut self) {
    if self.wakers.iter().all(Option::is_none) {
      return;
    }
    let mut wakes = Wakes::new();
    for waker in &mut self.wakers {
      wakes.discard(waker.take());
    }
    wakes.finish();
  }
}

#[cfg(test)]
mod tests;
