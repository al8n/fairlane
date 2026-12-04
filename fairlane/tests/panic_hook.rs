//! No panic of fairlane's runs while it holds a lock of its own.
//!
//! A panic hook runs before the unwind lets any guard go. So a hook that waits on a thread that
//! takes a lock of fairlane's would wait for ever behind a lock the panicking call still holds: a
//! channel's choice lock, or a broadcast's.
//!
//! The binary has no test harness: the hook is process-wide, and no other test's panic may reach
//! it. Its `main` runs each case, prints libtest's line for it, `test <case> ... ok` or
//! `test <case> ... FAILED`, and exits with a failure where one failed. An argument that is no
//! flag is a name: only the cases whose names hold it are run.

use std::{
  num::NonZeroUsize,
  panic::{self, AssertUnwindSafe},
  pin::Pin,
  sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering::SeqCst},
    mpsc,
  },
  task::{Context, Wake, Waker},
  thread,
  time::Duration,
};

use fairlane::{Broadcast, Lane, LaneOptions, LaneView, Options, Policy, channel, channel_with};

/// Whether the lanes' `index` answers have drifted.
static DRIFTED: AtomicBool = AtomicBool::new(false);

/// Two lanes whose `index` drifts out of range once `DRIFTED` is set, which breaks `Lane`'s
/// contract: the channel may answer wrongly, but raises no panic of its own under its locks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Drifting {
  A,
  B,
}

impl Lane for Drifting {
  type N = typenum::U2;

  fn index(self) -> usize {
    self as usize + if DRIFTED.load(SeqCst) { 2 } else { 0 }
  }

  fn from_index(index: usize) -> Option<Self> {
    [Self::A, Self::B].get(index).copied()
  }

  fn as_str(self) -> &'static str {
    match self {
      Self::A => "a",
      Self::B => "b",
    }
  }
}

/// A receive of two lanes, under the default policy, with lanes whose indices have drifted: the
/// policy is asked under the choice lock. Should any panic of fairlane's run there, the hook's own
/// receive, made on another thread, would wait on that lock.
fn a_panic_hook_never_waits_on_the_choice_lock() {
  let options = Options::<Drifting>::from_fn(|_| LaneOptions::new(NonZeroUsize::MIN));
  let (tx, rx) = channel::<u32, Drifting>(options).unwrap();
  tx.try_send(Drifting::A, 1).unwrap();
  tx.try_send(Drifting::B, 2).unwrap();
  let hook_rx = Mutex::new(Some(rx.clone()));
  let seen: &'static Mutex<Option<bool>> = Box::leak(Box::new(Mutex::new(None)));
  panic::set_hook(Box::new(move |_| {
    let Some(rx) = hook_rx.lock().unwrap().take() else {
      return;
    };
    let (done, finished) = mpsc::channel();
    thread::spawn(move || {
      let _ = rx.try_recv();
      let _ = done.send(());
    });
    let returned = finished.recv_timeout(Duration::from_secs(2)).is_ok();
    *seen.lock().unwrap() = Some(returned);
  }));
  DRIFTED.store(true, SeqCst);
  let received = panic::catch_unwind(AssertUnwindSafe(|| rx.try_recv()));
  DRIFTED.store(false, SeqCst);
  drop(panic::take_hook());
  match *seen.lock().unwrap() {
    None => assert!(
      matches!(received, Ok(Ok(Some(_)))),
      "no panic, and an item is received"
    ),
    Some(false) => {
      panic!("a panic of fairlane's ran under the choice lock: the hook's receive waited")
    }
    Some(true) => panic!("a panic of fairlane's ran, though no lock was held"),
  }
}

/// Whether an item's `clone` panics.
static CLONE_PANICS: AtomicBool = AtomicBool::new(false);

/// Whether a policy's `stamp` panics.
static STAMP_PANICS: AtomicBool = AtomicBool::new(false);

/// An item whose `clone` panics while `CLONE_PANICS` is set.
struct Item;

impl Clone for Item {
  fn clone(&self) -> Self {
    if CLONE_PANICS.load(SeqCst) {
      panic!("an item's clone panics");
    }
    Self
  }
}

/// A policy that keeps stamps, and whose `stamp` panics while `STAMP_PANICS` is set.
struct Stamps;

impl Policy<Drifting> for Stamps {
  type Stamp = u64;

  fn stamp(&self) -> u64 {
    if STAMP_PANICS.load(SeqCst) {
      panic!("a stamp that panics");
    }
    0
  }

  fn owed(&self, _: &LaneView<Drifting, u64>) -> Option<Drifting> {
    None
  }
}

/// A waker whose `wake` panics.
struct Bomb;

impl Wake for Bomb {
  fn wake(self: Arc<Self>) {
    panic!("a waker that panics");
  }
}

/// F-18 (b): no panic runs under a broadcast's lock, of fairlane's own or of the caller's code.
///
/// At each panic on this thread, the hook asks another thread to `unsubscribe` an id that left
/// before the hook was set, and reads whether that call came back within its time limit. The
/// call takes the broadcast's lock and changes nothing, so it comes back at once unless the
/// panicking call still holds that lock.
///
/// Four panics are provoked: an item's `clone` and a policy's `stamp`, each in a commit's
/// prepare; a receiver's waker, woken once a commit has landed; and the waker of a send that
/// waits, woken by an `unsubscribe`. The hook reads four panics, and its call came back at each.
/// A `subscribe` of a channel that is a subscriber already is made under the hook too: it is
/// refused by name, and raises no panic for the hook to read.
///
/// The lanes keep their indices here: nothing sets `DRIFTED`.
fn a_panic_hook_never_waits_on_a_broadcasts_lock() {
  const LANE: Drifting = Drifting::B;
  let subscriber = || {
    let options = Options::from_fn(|_| LaneOptions::new(NonZeroUsize::MIN));
    channel_with::<Item, Drifting, Stamps>(options, Stamps).unwrap()
  };
  let broadcast = Broadcast::<Item, Drifting, Stamps>::new();
  let (tx_a, rx_a) = subscriber();
  let (tx_b, _rx_b) = subscriber();
  broadcast.subscribe(tx_a.clone()).unwrap();
  let b = broadcast.subscribe(tx_b.clone()).unwrap();
  let (tx_gone, _rx_gone) = subscriber();
  let gone = broadcast.subscribe(tx_gone).unwrap();
  assert!(broadcast.unsubscribe(gone));

  let readings = Arc::new(Mutex::new(Vec::new()));
  let (asked, read, this) = (broadcast.clone(), readings.clone(), thread::current().id());
  panic::set_hook(Box::new(move |_| {
    if thread::current().id() != this {
      return;
    }
    let (done, finished) = mpsc::channel();
    let asked = asked.clone();
    thread::spawn(move || {
      asked.unsubscribe(gone);
      let _ = done.send(());
    });
    let returned = finished.recv_timeout(Duration::from_secs(2)).is_ok();
    read.lock().unwrap().push(returned);
  }));

  // An item's `clone`, in a commit's prepare.
  let permit = broadcast.try_reserve(LANE).unwrap();
  CLONE_PANICS.store(true, SeqCst);
  let cloned = panic::catch_unwind(AssertUnwindSafe(move || permit.send(Item)));
  CLONE_PANICS.store(false, SeqCst);

  // A policy's `stamp`, in a commit's prepare.
  let permit = broadcast.try_reserve(LANE).unwrap();
  STAMP_PANICS.store(true, SeqCst);
  let stamped = panic::catch_unwind(AssertUnwindSafe(move || permit.send(Item)));
  STAMP_PANICS.store(false, SeqCst);

  // A receiver's waker, woken once a commit has landed.
  let bomb = Waker::from(Arc::new(Bomb));
  let mut receive = rx_a.recv();
  let received = Pin::new(&mut receive).poll(&mut Context::from_waker(&bomb));
  let permit = broadcast.try_reserve(LANE).unwrap();
  let landed = panic::catch_unwind(AssertUnwindSafe(move || permit.send(Item)));

  // The waker of a send that waits, woken by an `unsubscribe`: every subscriber's lane is full
  // now, so the send waits at the first of them.
  let mut reserve = broadcast.reserve(LANE);
  let reserved = Pin::new(&mut reserve).poll(&mut Context::from_waker(&bomb));
  let left = panic::catch_unwind(AssertUnwindSafe(|| broadcast.unsubscribe(b)));

  // A refusal by name, which raises nothing.
  let again = panic::catch_unwind(AssertUnwindSafe(|| broadcast.subscribe(tx_a.clone())));

  drop(panic::take_hook());
  let readings = readings.lock().unwrap().clone();
  assert!(
    readings.iter().all(|returned| *returned),
    "a panic ran under a broadcast's lock: the hook's `unsubscribe` waited ({readings:?})"
  );
  assert_eq!(
    readings.len(),
    4,
    "the hook read each of the four panics, and no other"
  );
  assert!(
    cloned.is_err() && stamped.is_err() && landed.is_err() && left.is_err(),
    "each of the four calls unwound"
  );
  assert!(
    received.is_pending() && reserved.is_pending(),
    "the receive and the send each waited, with the waker that panics"
  );
  assert!(
    matches!(again, Ok(Err(_))),
    "a channel that is a subscriber already is refused by name"
  );
}

/// A case of this binary: its name, as libtest would print it, and the case.
type Case = (&'static str, fn());

const CASES: [Case; 2] = [
  (
    "a_panic_hook_never_waits_on_the_choice_lock",
    a_panic_hook_never_waits_on_the_choice_lock,
  ),
  (
    "a_panic_hook_never_waits_on_a_broadcasts_lock",
    a_panic_hook_never_waits_on_a_broadcasts_lock,
  ),
];

fn main() {
  let wanted: Vec<String> = std::env::args()
    .skip(1)
    .filter(|argument| !argument.starts_with('-'))
    .collect();
  let mut ran = 0;
  let mut failed = 0;
  for (name, case) in CASES {
    let named = wanted.is_empty() || wanted.iter().any(|want| name.contains(want.as_str()));
    if !named {
      continue;
    }
    ran += 1;
    let verdict = panic::catch_unwind(case);
    // A case that failed may have left its hook in place.
    drop(panic::take_hook());
    if verdict.is_ok() {
      println!("test {name} ... ok");
    } else {
      failed += 1;
      println!("test {name} ... FAILED");
    }
  }
  if ran == 0 {
    eprintln!("panic_hook: no case has such a name");
    std::process::exit(1);
  }
  if failed > 0 {
    eprintln!("panic_hook: {failed} of {ran} cases failed");
    std::process::exit(1);
  }
  println!("panic_hook: no panic ran under a lock of fairlane's");
}
