//! Lane vocabularies, wakers and scripted limits shared by the unit tests.

use core::{
  cell::{Cell, RefCell},
  future::Future,
  pin::Pin,
  task::{Context, Poll},
  time::Duration,
};

use crate::{lane::Lane, park::Deadline};

/// Three lanes, none express by declaration.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) enum Three {
  A,
  B,
  C,
}

impl Three {
  pub(crate) const ALL: [Self; 3] = [Self::A, Self::B, Self::C];
}

impl Lane for Three {
  type N = typenum::U3;

  fn index(self) -> usize {
    self as usize
  }

  fn from_index(index: usize) -> Option<Self> {
    Self::ALL.get(index).copied()
  }

  fn as_str(self) -> &'static str {
    match self {
      Self::A => "a",
      Self::B => "b",
      Self::C => "c",
    }
  }
}

/// A vocabulary of `N` lanes, numbered: four, the most a channel holds, and one more than that.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Wide<const N: usize>(pub(crate) u16);

macro_rules! wide {
  ($n:literal, $size:ty) => {
    impl Lane for Wide<$n> {
      type N = $size;

      fn index(self) -> usize {
        self.0.into()
      }

      fn from_index(index: usize) -> Option<Self> {
        u16::try_from(index).ok().filter(|_| index < $n).map(Self)
      }

      fn as_str(self) -> &'static str {
        "wide"
      }
    }
  };
}

wide!(4, typenum::U4);
wide!(256, typenum::U256);
wide!(257, typenum::U257);

/// SplitMix64: a seeded, replayable source of test choices. A failing seed is printed and run
/// again by itself.
pub(crate) struct Rng(u64);

impl Rng {
  pub(crate) fn new(seed: u64) -> Self {
    Self(seed)
  }

  pub(crate) fn next(&mut self) -> u64 {
    self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut z = self.0;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
  }

  /// A number in `0..n`; `n` must not be 0.
  pub(crate) fn below(&mut self, n: usize) -> usize {
    (self.next() % n as u64) as usize
  }

  /// True one time in `n`.
  pub(crate) fn one_in(&mut self, n: usize) -> bool {
    self.below(n) == 0
  }
}

/// A waker that counts its wakes: a test polls a future only once its waker was woken, as an
/// executor would.
pub(crate) struct Probe(std::sync::atomic::AtomicUsize);

impl std::task::Wake for Probe {
  fn wake(self: std::sync::Arc<Self>) {
    self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
  }

  fn wake_by_ref(self: &std::sync::Arc<Self>) {
    self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
  }
}

impl Probe {
  /// A fresh probe and its waker.
  pub(crate) fn new() -> (std::sync::Arc<Self>, std::task::Waker) {
    let probe = std::sync::Arc::new(Self(std::sync::atomic::AtomicUsize::new(0)));
    let waker = std::task::Waker::from(probe.clone());
    (probe, waker)
  }

  /// Whether the waker was woken since the last call.
  pub(crate) fn take(&self) -> bool {
    self.0.swap(0, std::sync::atomic::Ordering::SeqCst) > 0
  }
}

/// Every law's hook on a broadcast, and on this thread, disarmed when this is dropped: at the law's
/// end, on its passing path and on an unwind alike. A law that arms a hook holds one from before
/// it arms the first, so that no hook outlives the law, nor a handle of the broadcast that a hook
/// holds, which would keep the broadcast alive from inside its own state, and leak it.
#[cfg(not(loom))]
pub(crate) struct Disarm<'a, T, L: Lane, Y: crate::Policy<L>>(
  pub(crate) &'a crate::Broadcast<T, L, Y>,
);

#[cfg(not(loom))]
impl<T, L: Lane, Y: crate::Policy<L>> Drop for Disarm<'_, T, L, Y> {
  fn drop(&mut self) {
    self.0.disarm();
    crate::reserves::disarm_relock();
    crate::channel::disarm_snooze();
  }
}

/// Polls `future` once with `waker`.
pub(crate) fn poll_with<F: core::future::Future + Unpin>(
  future: &mut F,
  waker: &std::task::Waker,
) -> core::task::Poll<F::Output> {
  core::pin::Pin::new(future).poll(&mut core::task::Context::from_waker(waker))
}

/// Runs `send` on a thread of its own beside a plain hold of the lock of `broadcast`'s fan-out,
/// held on this thread: the hold is taken, the thread starts, and this thread waits for it under a
/// bound of five seconds. Then the hold ends, and the thread is joined. Answers whether `send` had
/// finished while the lock was held, beside what `send` answered: the caller asserts only after
/// this returns. So a send that waits for the lock ends once the lock is let go, and a law fails by
/// its own assertion, never by a hang.
#[cfg(not(loom))]
pub(crate) fn beside_a_held_lock<T, L: Lane, Y: crate::Policy<L>, R: Send>(
  broadcast: &crate::Broadcast<T, L, Y>,
  send: impl FnOnce() -> R + Send,
) -> (bool, R) {
  std::thread::scope(|scope| {
    let (done, finished) = std::sync::mpsc::channel();
    let (worker, beside) = broadcast.hold_by_hand(|| {
      let worker = scope.spawn(move || {
        let answer = send();
        // Nobody may wait for it any more: the bound has passed.
        let _ = done.send(());
        answer
      });
      let beside = finished.recv_timeout(Duration::from_secs(5)).is_ok();
      (worker, beside)
    });
    let answer = worker.join().unwrap();
    (beside, answer)
  })
}

/// What a script counts, read by the test while the script is out with a door.
#[derive(Default)]
pub(crate) struct Tally {
  /// The looks at the script.
  pub(crate) looks: Cell<usize>,
  /// The drops of the script.
  pub(crate) drops: Cell<usize>,
}

/// The look at which a script runs the test's closure, and the closure.
type Step<'a> = (usize, Box<dyn FnOnce() + 'a>);

/// A limit, and a deadline, that does what the test wrote, look by look: at the look its step names
/// it runs the test's closure, and from the look `fires` on it has come. It wakes nobody, and never
/// sleeps: as a deadline it leaves no time to park.
pub(crate) struct Scripted<'a> {
  tally: &'a Tally,
  fires: usize,
  step: RefCell<Option<Step<'a>>>,
}

impl<'a> Scripted<'a> {
  /// A limit that has come at look `fires`, and does nothing else.
  pub(crate) fn at(tally: &'a Tally, fires: usize) -> Self {
    Self {
      tally,
      fires,
      step: RefCell::new(None),
    }
  }

  /// A limit that never comes.
  pub(crate) fn never(tally: &'a Tally) -> Self {
    Self::at(tally, usize::MAX)
  }

  /// A limit that has come at look `fires`, and runs `step` at look `at`, before it answers.
  pub(crate) fn with(tally: &'a Tally, fires: usize, at: usize, step: impl FnOnce() + 'a) -> Self {
    let step: Box<dyn FnOnce() + 'a> = Box::new(step);
    Self {
      tally,
      fires,
      step: RefCell::new(Some((at, step))),
    }
  }

  /// One look: counted, the closure run where it is due, and whether the limit has come.
  fn look(&self) -> bool {
    let looks = self.tally.looks.get() + 1;
    self.tally.looks.set(looks);
    let due = {
      let mut step = self.step.borrow_mut();
      if step.as_ref().is_some_and(|(at, _)| *at == looks) {
        step.take()
      } else {
        None
      }
    };
    if let Some((_, step)) = due {
      step();
    }
    looks >= self.fires
  }
}

impl Future for Scripted<'_> {
  type Output = ();

  fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
    if self.look() {
      Poll::Ready(())
    } else {
      Poll::Pending
    }
  }
}

impl Deadline for Scripted<'_> {
  fn left(&self) -> Option<Duration> {
    if self.look() {
      None
    } else {
      Some(Duration::ZERO)
    }
  }
}

impl Drop for Scripted<'_> {
  fn drop(&mut self) {
    self.tally.drops.set(self.tally.drops.get() + 1);
  }
}

pub(crate) use faulty::Faults;

/// A waker whose `clone`, `wake` and `drop` panic while a switch is on: the user code a waker is,
/// at its worst. `std::task::Wake` gives no hook on `clone`, so the waker is built on a raw vtable.
#[allow(unsafe_code)]
mod faulty {
  use std::{
    sync::{
      Arc, Mutex,
      atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    },
    task::{RawWaker, RawWakerVTable, Waker},
  };

  /// The switches and the count of wakes behind one faulty waker and all its clones.
  #[derive(Default)]
  pub(crate) struct Faults {
    pub(crate) clone_panics: AtomicBool,
    pub(crate) wake_panics: AtomicBool,
    pub(crate) drop_panics: AtomicBool,
    pub(crate) wakes: AtomicUsize,
    /// Run once, by the next clone: user code that does what it likes inside a waker's `clone`.
    #[allow(clippy::type_complexity)]
    pub(crate) on_clone: Mutex<Option<Box<dyn FnOnce() + Send>>>,
  }

  impl Faults {
    /// A waker over these switches.
    pub(crate) fn waker(self: &Arc<Self>) -> Waker {
      let data = Arc::into_raw(self.clone());
      // SAFETY: every function of `VTABLE` takes `data` as an `Arc<Faults>` made by
      // `Arc::into_raw`, each waker holding one strong count: a clone adds one, and a wake or a
      // drop releases its own.
      unsafe { Waker::from_raw(raw(data)) }
    }
  }

  const VTABLE: RawWakerVTable = RawWakerVTable::new(clone, wake, wake_by_ref, drop);

  fn raw(data: *const Faults) -> RawWaker {
    RawWaker::new(data.cast(), &VTABLE)
  }

  unsafe fn clone(data: *const ()) -> RawWaker {
    let faults = data.cast::<Faults>();
    // SAFETY: `data` is a live `Arc<Faults>` of this vtable, borrowed.
    if unsafe { (*faults).clone_panics.load(SeqCst) } {
      panic!("a waker's clone panics");
    }
    // SAFETY: as above.
    let hook = unsafe { (*faults).on_clone.lock().unwrap().take() };
    if let Some(hook) = hook {
      hook();
    }
    // SAFETY: as above; the new waker owns the count added here.
    unsafe { Arc::increment_strong_count(faults) };
    raw(faults)
  }

  unsafe fn wake(data: *const ()) {
    // SAFETY: this waker's own count, released here.
    let faults = unsafe { Arc::from_raw(data.cast::<Faults>()) };
    faults.wakes.fetch_add(1, SeqCst);
    let panics = faults.wake_panics.load(SeqCst);
    core::mem::drop(faults);
    if panics {
      panic!("a waker's wake panics");
    }
  }

  unsafe fn wake_by_ref(data: *const ()) {
    // SAFETY: a live `Arc<Faults>` of this vtable, borrowed.
    let faults = unsafe { &*data.cast::<Faults>() };
    faults.wakes.fetch_add(1, SeqCst);
    if faults.wake_panics.load(SeqCst) {
      panic!("a waker's wake panics");
    }
  }

  unsafe fn drop(data: *const ()) {
    // SAFETY: this waker's own count, released here.
    let faults = unsafe { Arc::from_raw(data.cast::<Faults>()) };
    let panics = faults.drop_panics.load(SeqCst);
    core::mem::drop(faults);
    if panics {
      panic!("a waker's drop panics");
    }
  }
}
