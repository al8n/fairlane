//! Laws of the blocking driver, on real threads: each frame's own flag, the pool of parkers, and a
//! wait inside a thread-local's destructor.
//!
//! A law whose defect would leave a wait parked for ever drives that wait on a thread of its own,
//! which it does not join: it waits for the answer under a bound, and asserts after. A wait left
//! parked ends with the process.

use core::{
  future::{Future, pending, ready},
  pin::Pin,
  sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
  task::{Context, Poll, Waker},
  time::Duration,
};
use std::{
  sync::{Arc, mpsc},
  thread,
  time::Instant,
};

use super::{kept, made, park_on, park_on_until, parks};

/// How long a law waits for a wait's answer, and how long its watchdog waits before it wakes a
/// frame a second time.
const WATCHDOG: Duration = Duration::from_secs(5);

/// A future that answers how many times it was polled, once its flag is set. Its first poll hands
/// a clone of its waker on. Each poll reads the flag first, then counts itself, and only then
/// hands its waker on: so its first poll answers `Pending`, and a count that another thread reads
/// counts polls that have read the flag already.
struct Flagged {
  flag: Arc<AtomicBool>,
  polls: Arc<AtomicUsize>,
  /// Where the first poll hands its waker; `None` after.
  wakers: Option<mpsc::Sender<Waker>>,
}

impl Flagged {
  /// A future over `flag`, which hands its waker to `wakers`, and the count of its polls.
  fn new(flag: &Arc<AtomicBool>, wakers: mpsc::Sender<Waker>) -> (Self, Arc<AtomicUsize>) {
    let polls = Arc::new(AtomicUsize::new(0));
    let flagged = Self {
      flag: flag.clone(),
      polls: polls.clone(),
      wakers: Some(wakers),
    };
    (flagged, polls)
  }
}

impl Future for Flagged {
  type Output = usize;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<usize> {
    let set = self.flag.load(SeqCst);
    let polls = self.polls.fetch_add(1, SeqCst) + 1;
    if let Some(wakers) = self.wakers.take() {
      let _ = wakers.send(cx.waker().clone());
    }
    if set {
      Poll::Ready(polls)
    } else {
      Poll::Pending
    }
  }
}

/// A future whose first poll hands its waker on, then drives `inner` to its end with `park_on`, a
/// frame inside its poll, and answers `Pending` whatever its flag reads by then. Polled again, it
/// answers once its flag is set.
struct Outer {
  flag: Arc<AtomicBool>,
  wakers: Option<mpsc::Sender<Waker>>,
  inner: Option<Flagged>,
}

impl Future for Outer {
  type Output = ();

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    if let Some(wakers) = self.wakers.take() {
      let _ = wakers.send(cx.waker().clone());
      if let Some(inner) = self.inner.take() {
        park_on(inner);
      }
      return Poll::Pending;
    }
    if self.flag.load(SeqCst) {
      Poll::Ready(())
    } else {
      Poll::Pending
    }
  }
}

/// A future whose first poll drives `depth − 1` more of its kind, nested, each with `park_on`,
/// then wakes its own waker and answers `Pending`. It answers `depth` at its second poll. Of depth
/// 1, it nests nothing.
struct Nested {
  depth: usize,
  polled: bool,
}

impl Nested {
  fn new(depth: usize) -> Self {
    Self {
      depth,
      polled: false,
    }
  }
}

impl Future for Nested {
  type Output = usize;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<usize> {
    if self.polled {
      return Poll::Ready(self.depth);
    }
    self.polled = true;
    if self.depth > 1 {
      park_on(Nested::new(self.depth - 1));
    }
    cx.waker().wake_by_ref();
    Poll::Pending
  }
}

/// A future that keeps a clone of its waker past its wait, and answers at once.
struct Keeps<'a>(&'a mut Option<Waker>);

impl Future for Keeps<'_> {
  type Output = ();

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    *self.0 = Some(cx.waker().clone());
    Poll::Ready(())
  }
}

/// A wake ends the wait it was made for. A future answers only once its own flag is set: another
/// thread sets that flag and wakes the future's waker, and `park_on` returns the answer. The wait
/// runs on a thread of its own, and this thread waits for the answer under a bound of 5 seconds:
/// a wait that the wake does not end stays parked, and the law fails by its assertion.
#[cfg_attr(miri, ignore = "real threads and a timeout")]
#[test]
fn a_wake_ends_the_wait_it_was_made_for() {
  let flag = Arc::new(AtomicBool::new(false));
  let (wakers, handed) = mpsc::channel();
  let (flagged, _) = Flagged::new(&flag, wakers);
  let (answers, answer) = mpsc::channel();
  thread::spawn(move || {
    let _ = answers.send(park_on(flagged));
  });
  let waker = handed
    .recv_timeout(WATCHDOG)
    .expect("the wait polled its future");
  flag.store(true, SeqCst);
  waker.wake();
  assert!(
    answer.recv_timeout(WATCHDOG).is_ok(),
    "a wake did not end the wait it was made for"
  );
}

/// A frame inside another's poll leaves the outer frame's wake to the outer frame. The outer
/// future's first poll hands its waker on, then drives the inner future with `park_on`, whose own
/// first poll hands the inner waker on. A helper sets the outer flag and wakes the outer waker
/// first, and lets that wake settle: where the two frames shared a flag, the inner one would take
/// the wake, and poll its future again. Then it sets the inner flag and wakes the inner waker. The
/// inner frame returns, the outer poll answers `Pending`, and the outer frame polls again with no
/// further wake. A watchdog wakes the outer waker a second time only after 5 seconds, and the law
/// asserts that it did not have to.
///
/// The frames run on a thread of their own, whose pool holds a parker before the outer frame
/// begins, and this thread waits for their answer under a bound.
#[cfg_attr(miri, ignore = "real threads and a timeout")]
#[test]
fn a_frame_inside_a_poll_leaves_the_outer_frames_wake() {
  /// How long the outer wake is given to settle.
  const SETTLE: Duration = Duration::from_millis(200);

  let outer_flag = Arc::new(AtomicBool::new(false));
  let inner_flag = Arc::new(AtomicBool::new(false));
  let (wakers, handed) = mpsc::channel();
  let (inner, inner_polls) = Flagged::new(&inner_flag, wakers.clone());
  let outer = Outer {
    flag: outer_flag.clone(),
    wakers: Some(wakers),
    inner: Some(inner),
  };
  let (answers, answer) = mpsc::channel();
  thread::spawn(move || {
    // A wait first, so that the pool holds a parker when the outer frame begins.
    park_on(ready(()));
    park_on(outer);
    let _ = answers.send(());
  });
  let (done, finished) = mpsc::channel::<()>();
  let helper = thread::spawn(move || {
    let outer_waker = handed
      .recv_timeout(WATCHDOG)
      .expect("the outer future handed its waker on");
    let inner_waker = handed
      .recv_timeout(WATCHDOG)
      .expect("the inner future handed its waker on");
    outer_flag.store(true, SeqCst);
    outer_waker.wake_by_ref();
    let settled = Instant::now() + SETTLE;
    while inner_polls.load(SeqCst) < 2 && Instant::now() < settled {
      thread::sleep(Duration::from_millis(1));
    }
    inner_flag.store(true, SeqCst);
    inner_waker.wake();
    let woke = finished.recv_timeout(WATCHDOG).is_err();
    if woke {
      outer_waker.wake();
    }
    woke
  });
  let answered = answer.recv_timeout(4 * WATCHDOG).is_ok();
  let _ = done.send(());
  let watchdog_woke = helper.join().unwrap();
  assert!(answered, "the frames did not answer");
  assert!(
    !watchdog_woke,
    "the outer frame waited for its watchdog: a frame inside its poll spent its wake"
  );
}

/// A parker goes back to its thread's pool: two waits in a row on one thread make one parker. On a
/// thread of its own, whose pool begins empty, read there and handed back through the join.
#[test]
fn a_parker_goes_back_to_its_threads_pool() {
  let (first, second, made) = thread::spawn(|| {
    let first = park_on(Nested::new(1));
    let second = park_on(Nested::new(1));
    (first, second, made())
  })
  .join()
  .unwrap();
  assert_eq!((first, second), (1, 1));
  assert_eq!(made, 1, "a second wait made a parker of its own");
}

/// The pool keeps four parkers, and drops the rest. Five frames nest on one thread, each future
/// waking itself: five parkers are made, and afterwards the thread's pool holds four.
#[test]
fn the_pool_keeps_four_parkers_and_drops_the_rest() {
  let (answer, made, kept) = thread::spawn(|| {
    let answer = park_on(Nested::new(5));
    (answer, made(), kept())
  })
  .join()
  .unwrap();
  assert_eq!(answer, 5);
  assert_eq!(made, 5, "each nested frame made a parker of its own");
  assert_eq!(kept, 4, "the pool keeps four parkers, and drops the fifth");
}

/// A timed wait parks until its deadline instead of spinning. Over one wait of 50 ms on a future
/// that never completes, `park_on_until` answers `None` no sooner than its deadline, and parks at
/// least once and only a handful of times (allowing spurious wakeups).
#[cfg_attr(miri, ignore = "real time")]
#[test]
fn a_timed_wait_parks_until_its_deadline() {
  let timeout = Duration::from_millis(50);
  let (answer, elapsed, parked) = thread::spawn(move || {
    let mut never = pending::<()>();
    let began = Instant::now();
    let deadline = began + timeout;
    let answer = park_on_until(&mut never, &deadline);
    (answer, began.elapsed(), parks())
  })
  .join()
  .unwrap();
  assert_eq!(answer, None, "a pending future times out at its deadline");
  assert!(
    elapsed >= timeout,
    "the timed wait answered before its deadline: {elapsed:?}"
  );
  assert!(
    (1..=16).contains(&parked),
    "a timed wait of {timeout:?} parked {parked} times (expected 1..=16)"
  );
}

/// A stale wake costs at most one extra poll, and never stalls the next wait. A first wait keeps a
/// clone of its waker past its frame; the clone, woken once that frame has ended, sets the flag of
/// the parker back in the thread's pool. The thread's next wait takes that parker and returns its
/// future's answer, which this thread gives: 2 polls if the flag is set before the stale wake's
/// extra poll, or 3 if it is set after, bounded by `WATCHDOG`.
#[cfg_attr(miri, ignore = "real threads and a timeout")]
#[test]
fn a_stale_wake_costs_at_most_one_extra_poll() {
  let flag = Arc::new(AtomicBool::new(false));
  let (wakers, handed) = mpsc::channel();
  let (flagged, _) = Flagged::new(&flag, wakers);
  let (answers, answer) = mpsc::channel();
  thread::spawn(move || {
    let mut stale = None;
    park_on(Keeps(&mut stale));
    stale.take().expect("the first wait kept its waker").wake();
    let polls = park_on(flagged);
    let _ = answers.send((polls, made()));
  });
  let waker = handed
    .recv_timeout(WATCHDOG)
    .expect("the future handed its waker on");
  flag.store(true, SeqCst);
  waker.wake();
  let (polls, made) = answer
    .recv_timeout(WATCHDOG)
    .expect("a stale wake left the next wait parked");
  assert_eq!(
    made, 1,
    "the second wait did not take the parker its stale wake had flagged"
  );
  assert!(
    (2..=3).contains(&polls),
    "a stale wake cost more than one extra poll (expected 2..=3 polls, got {polls})"
  );
}

/// A blocking door inside a thread-local's destructor uses no pool. A thread's thread-local holds a
/// receiver whose drop receives one item, blocking; the thread then makes one wait, so that its
/// pool's storage is taken after the thread-local's, and is destroyed before it on the usual
/// platforms. The receive inside the destructor waits with a parker of its own, and this thread
/// sends once it waits. The thread ends cleanly, and the receive took the item.
#[test]
fn a_blocking_door_inside_a_thread_locals_destructor_uses_no_pool() {
  use core::{cell::RefCell, num::NonZeroUsize};

  use crate::{Receiver, Single, bounded};

  /// A receiver to receive one item with, blocking, at its drop, and where to tell what it took.
  struct ReceivesAtItsDrop(Option<(Receiver<u32>, mpsc::Sender<Option<u32>>)>);

  impl Drop for ReceivesAtItsDrop {
    fn drop(&mut self) {
      if let Some((rx, told)) = self.0.take() {
        let _ = told.send(rx.recv_blocking().ok().map(|received| received.into_item()));
      }
    }
  }

  std::thread_local! {
    static AT_EXIT: RefCell<ReceivesAtItsDrop> =
      const { RefCell::new(ReceivesAtItsDrop(None)) };
  }

  let (tx, rx) = bounded::<u32>(NonZeroUsize::MIN).unwrap();
  let (told, took) = mpsc::channel();
  let ending = thread::spawn(move || {
    AT_EXIT.with(|at_exit| at_exit.borrow_mut().0 = Some((rx, told)));
    park_on(ready(()));
  });
  while tx.snapshot().receivers_waiting(Single) == 0 {
    thread::yield_now();
  }
  tx.send_blocking(Single, 7).unwrap();
  ending.join().unwrap();
  assert_eq!(
    took.recv(),
    Ok(Some(7)),
    "the receive inside the destructor did not take the item"
  );
}
