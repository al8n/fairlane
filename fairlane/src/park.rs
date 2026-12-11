//! The one driver of the blocking doors: the awaited door's future, polled on this thread, which
//! parks between polls. There is no second implementation of any wait.

use core::time::Duration;
use std::time::Instant;

#[cfg(not(loom))]
pub(crate) use self::std_driver::{park_on, park_on_until};

/// When a blocking wait gives up.
pub(crate) trait Deadline {
  /// The time left, or `None` once the deadline has passed.
  fn left(&self) -> Option<Duration>;
}

#[cfg(not(loom))]
impl Deadline for Instant {
  #[inline]
  fn left(&self) -> Option<Duration> {
    self
      .checked_duration_since(Instant::now())
      .filter(|left| !left.is_zero())
  }
}

/// Under loom an `Instant` never passes: no real clock decides a model's schedule.
#[cfg(loom)]
impl Deadline for Instant {
  #[inline]
  fn left(&self) -> Option<Duration> {
    Some(Duration::MAX)
  }
}

#[cfg(not(loom))]
mod std_driver {
  use core::{
    future::Future,
    pin::{Pin, pin},
    task::{Context, Poll, Waker},
  };
  use std::{sync::Arc, task::Wake, thread};

  use super::Deadline;
  use crate::counters::{self, Event};

  /// The blocking calls' waker. On some targets (Windows 7's keyed events, the pthread parker) an
  /// unpark waits for the parked thread to reach its wait. That thread holds no channel lock on
  /// its way there, since every queue guard is let go before the poll returns `Pending`, so an
  /// unpark can delay the wakes after it, never stop them.
  struct Unparker(thread::Thread);

  impl Wake for Unparker {
    fn wake(self: Arc<Self>) {
      counters::hit(Event::UnparkerWake);
      self.0.unpark();
    }

    fn wake_by_ref(self: &Arc<Self>) {
      counters::hit(Event::UnparkerWake);
      self.0.unpark();
    }
  }

  /// Polls `future` to its end on this thread, parking whenever it is pending.
  pub(crate) fn park_on<F: Future>(future: F) -> F::Output {
    let mut future = pin!(future);
    let waker = Waker::from(Arc::new(Unparker(thread::current())));
    let mut cx = Context::from_waker(&waker);
    loop {
      if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
        return output;
      }
      counters::hit(Event::ThreadPark);
      thread::park();
    }
  }

  /// Polls `future` on this thread until it ends or `deadline` passes: `None` for the deadline.
  ///
  /// The wait is looked at before the deadline: each poll comes first, so what came before it is
  /// taken, a grant, an item or a close, and the deadline is looked at only after a poll that found
  /// nothing. An unpark before the park makes it return at once, so no wake is lost between the
  /// two. The future stays the caller's, so that it can take an item back before it drops it.
  pub(crate) fn park_on_until<F: Future + Unpin>(
    future: &mut F,
    deadline: &impl Deadline,
  ) -> Option<F::Output> {
    let waker = Waker::from(Arc::new(Unparker(thread::current())));
    let mut cx = Context::from_waker(&waker);
    loop {
      if let Poll::Ready(output) = Pin::new(&mut *future).poll(&mut cx) {
        return Some(output);
      }
      let left = deadline.left()?;
      counters::hit(Event::ThreadPark);
      thread::park_timeout(left);
    }
  }
}

/// Under loom, loom's own driver. loom 0.7's `thread::unpark` ends a wait on a loom `Mutex` while
/// the mutex is still held (`rt/thread.rs`, `set_unparked`), where std's `unpark` leaves a mutex
/// wait alone: a waker run by another thread while this thread waits for one of the crate's locks
/// would end that wait. `block_on`'s waker is a loom `Notify`, which ends only a wait on itself.
#[cfg(loom)]
pub(crate) fn park_on<F: core::future::Future>(future: F) -> F::Output {
  loom::future::block_on(future)
}

/// Under loom there is no time: loom 0.7 has no `park_timeout`, and an `Instant` never passes
/// there. The wait runs to its end, as [`park_on`] runs it, and never answers `None`.
#[cfg(loom)]
pub(crate) fn park_on_until<F: core::future::Future + Unpin>(
  future: &mut F,
  _deadline: &impl Deadline,
) -> Option<F::Output> {
  Some(park_on(future))
}
