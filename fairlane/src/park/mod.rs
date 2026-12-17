//! The one driver of the blocking doors: the awaited door's future, polled on this thread, which
//! parks between polls. There is no second implementation of any wait.
//!
//! - **A frame is one wait.** It takes a parker from its thread's pool for its whole life, or makes
//!   one where the pool is empty or the thread's storage is gone, and makes the future's waker from
//!   it. Its drop puts the parker back, or drops it where the pool is full or gone.
//! - **Each frame has a flag of its own.** Frames nest on one thread: an item's `Drop` may use a
//!   blocking door of another channel inside a poll that a frame drives. The thread has one park
//!   token, which any frame's wake may leave and any frame's park may spend. The flag is what a
//!   frame's own wake leaves for that frame alone: an inner frame whose park spent the token that
//!   the outer frame's wake left parks again on its own flag, and the outer frame finds its flag
//!   set once the inner one returns.
//! - **A wait always polls before it parks,** and parks only while its flag reads no wake: a frame
//!   spends no wake but its own.
//! - **No wake is lost.** A wait swaps its flag, then parks; a wake stores the flag, then unparks.
//!   A wake before the swap is taken by the swap. One after it leaves the thread's token, which the
//!   unpark hands to the park, and the park returns.
//! - **A stale wake costs one poll.** A clone of a frame's waker can outlive the frame: one that a
//!   reserve left in a place for the closer that closed it, or one that a future kept. Woken late,
//!   it sets the flag of a parker that is back in its pool, and the frame that takes that parker
//!   next polls once more than it needed to.

use core::time::Duration;
use std::time::Instant;

#[cfg(all(test, not(loom)))]
pub(crate) use self::std_driver::{kept, made};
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
    cell::RefCell,
    future::Future,
    pin::{Pin, pin},
    task::{Context, Poll, Waker},
  };
  use std::{
    sync::{
      Arc,
      atomic::{AtomicBool, Ordering},
    },
    task::Wake,
    thread,
    time::Instant,
  };

  use super::Deadline;
  use crate::counters::{self, Event};

  /// A frame's waker: the thread it unparks, and the frame's own flag.
  ///
  /// On some targets (Windows 7's keyed events, the pthread parker) an unpark waits for the parked
  /// thread to reach its wait. That thread holds no channel lock on its way there, since every
  /// queue guard is let go before the poll returns `Pending`, so an unpark can delay the wakes
  /// after it, never stop them.
  struct Parker {
    thread: thread::Thread,
    /// The frame's own wake: stored by a wake before it unparks, and taken by the wait's swap
    /// before it parks.
    woken: AtomicBool,
  }

  impl Parker {
    /// A parker for this thread: the one allocation of the pool, counted.
    fn new() -> Arc<Self> {
      counters::hit(Event::ParkerAlloc);
      #[cfg(test)]
      let _ = MADE.try_with(|made| made.set(made.get() + 1));
      Arc::new(Self {
        thread: thread::current(),
        woken: AtomicBool::new(false),
      })
    }
  }

  impl Wake for Parker {
    fn wake(self: Arc<Self>) {
      self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
      counters::hit(Event::UnparkerWake);
      // `SeqCst`, as the wait's swap: the flag first, then the unpark. A swap after this store
      // takes the wake; a swap before it was followed by a park, which this unpark ends, and the
      // swap after that park takes it.
      self.woken.store(true, Ordering::SeqCst);
      self.thread.unpark();
    }
  }

  /// The parkers a thread keeps at most: the rest are dropped. Frames nest no deeper than the
  /// blocking doors that items' `Drop`s run inside a poll.
  const KEPT: usize = 4;

  std::thread_local! {
    /// This thread's parkers.
    static POOL: RefCell<[Option<Arc<Parker>>; KEPT]> =
      const { RefCell::new([const { None }; KEPT]) };
  }

  #[cfg(test)]
  std::thread_local! {
    /// The parkers made on this thread. A `const` count with no destructor.
    static MADE: core::cell::Cell<usize> = const { core::cell::Cell::new(0) };
  }

  /// One wait of the driver, which holds a parker of its own for its whole life. No code of the
  /// caller's runs inside a pool's borrow, and a parker's drop runs none.
  struct Frame {
    /// `None` only inside the frame's drop.
    parker: Option<Arc<Parker>>,
  }

  impl Frame {
    /// A frame with a parker out of this thread's pool, or a fresh one where the pool is empty or
    /// the thread's storage is gone, as inside a thread-local's destructor. The parker is taken
    /// out of the pool, so a frame that begins inside this one takes another.
    fn new() -> Self {
      let pooled = POOL
        .try_with(|pool| {
          let mut pool = pool.try_borrow_mut().ok()?;
          pool.iter_mut().rev().find_map(Option::take)
        })
        .ok()
        .flatten();
      Self {
        parker: Some(pooled.unwrap_or_else(Parker::new)),
      }
    }

    #[inline]
    fn parker(&self) -> &Arc<Parker> {
      self
        .parker
        .as_ref()
        .expect("a frame holds its parker until its drop")
    }
  }

  impl Drop for Frame {
    /// The parker goes back to its thread's pool, on an unwind too; where the pool is full, or the
    /// thread's storage is gone, it is dropped. Its flag stays as it reads: a wake that a stale
    /// clone stores later costs the next frame one poll.
    fn drop(&mut self) {
      let Some(parker) = self.parker.take() else {
        return;
      };
      let _ = POOL.try_with(move |pool| {
        if let Ok(mut pool) = pool.try_borrow_mut()
          && let Some(slot) = pool.iter_mut().find(|slot| slot.is_none())
        {
          *slot = Some(parker);
        }
      });
    }
  }

  /// Polls `future` to its end on this thread, parking whenever it is pending.
  pub(crate) fn park_on<F: Future>(future: F) -> F::Output {
    let mut future = pin!(future);
    match drive(future.as_mut(), None::<&Instant>) {
      Some(output) => output,
      None => unreachable!("a wait with no deadline answers only with its future's answer"),
    }
  }

  /// Polls `future` on this thread until it ends or `deadline` passes: `None` for the deadline.
  ///
  /// The wait is looked at before the deadline: each poll comes first, so what came before it is
  /// taken, a grant, an item or a close, and `None` is answered only after a poll that found
  /// nothing. The future stays the caller's, so that it can take an item back before it drops it.
  pub(crate) fn park_on_until<F: Future + Unpin>(
    future: &mut F,
    deadline: &impl Deadline,
  ) -> Option<F::Output> {
    drive(Pin::new(future), Some(deadline))
  }

  /// The one wait, plain or timed: `future` polled on this thread, which parks between polls, until
  /// it answers or `deadline` passes, for which it answers `None`.
  ///
  /// - **A poll, then the deadline, then the park.** The deadline is looked at only after a poll
  ///   that found nothing.
  /// - **The frame parks only while its own flag reads no wake.** The swap takes the wake, so a
  ///   park that ends with the flag still clear, on a token another frame's wake left or on
  ///   nothing, is followed by another park, and no poll.
  /// - **A timed park looks at the deadline when it returns.** Where time is left, it parks again
  ///   for what is left. Where the deadline has passed, the wait stops, and the future is polled
  ///   once more, so that what came before that poll still wins: a grant, an item or a close. The
  ///   look after that poll answers `None`.
  fn drive<F: Future, D: Deadline>(
    mut future: Pin<&mut F>,
    deadline: Option<&D>,
  ) -> Option<F::Output> {
    let frame = Frame::new();
    let parker = frame.parker();
    let waker = Waker::from(Arc::clone(parker));
    let mut cx = Context::from_waker(&waker);
    loop {
      if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
        return Some(output);
      }
      let mut timed = match deadline {
        Some(deadline) => Some((deadline, deadline.left()?)),
        None => None,
      };
      // `SeqCst`, as the wake's store. A wake stored before this swap is taken by it, and the
      // future is polled again with no park; one stored after it unparks the park below.
      while !parker.woken.swap(false, Ordering::SeqCst) {
        counters::hit(Event::ThreadPark);
        let Some((deadline, left)) = timed else {
          thread::park();
          continue;
        };
        thread::park_timeout(left);
        match deadline.left() {
          Some(now) => timed = Some((deadline, now)),
          None => break,
        }
      }
    }
  }

  /// The parkers made on this thread so far.
  #[cfg(test)]
  pub(crate) fn made() -> usize {
    MADE.try_with(core::cell::Cell::get).unwrap_or(0)
  }

  /// The parkers this thread's pool keeps now.
  #[cfg(test)]
  pub(crate) fn kept() -> usize {
    POOL
      .try_with(|pool| pool.borrow().iter().filter(|slot| slot.is_some()).count())
      .unwrap_or(0)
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

#[cfg(all(test, not(loom)))]
mod tests;
