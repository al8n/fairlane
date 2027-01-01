//! Allocation at construction and in a batch.
//!
//! - **At construction,** a table or a ring the constructor cannot allocate is refused as
//!   `Malformed::Capacity`, without aborting. During a call fairlane allocates as std does.
//! - **A batch with nobody waiting** makes no allocator request: no waker is kept for a unit given
//!   back to nobody.
//! - **A broadcast's send through a warm handle** makes no allocator request: its slots beyond the
//!   inline ones, and the wakers it keeps in them, are in the handle's buffer.
//!
//! A global allocator counts every request, and refuses the one it is armed for. The binary has no
//! test harness, so no other thread allocates meanwhile, and the requests are counted exactly.

use std::{
  alloc::{GlobalAlloc, Layout, System},
  future::Future,
  io::Write as _,
  num::NonZeroUsize,
  panic,
  pin::Pin,
  sync::atomic::{AtomicUsize, Ordering::SeqCst},
  task::{Context, Poll, Waker},
};

use fairlane::{
  Broadcast, Elapsed, Lane, LaneOptions, Malformed, Options, Received, Receiver, Single, Strict,
  channel_with,
};

/// The requests seen since the allocator was last armed.
static SEEN: AtomicUsize = AtomicUsize::new(0);
/// The request to refuse, counted from 0; `usize::MAX` refuses none.
static REFUSE: AtomicUsize = AtomicUsize::new(usize::MAX);

/// The system allocator, refusing the request it is armed for.
struct Refusing;

impl Refusing {
  fn refuses(&self) -> bool {
    SEEN.fetch_add(1, SeqCst) == REFUSE.load(SeqCst)
  }
}

// SAFETY: every request is the system allocator's, or refused with a null pointer, which the
// trait allows.
unsafe impl GlobalAlloc for Refusing {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    if self.refuses() {
      return core::ptr::null_mut();
    }
    // SAFETY: the caller's contract, passed on.
    unsafe { System.alloc(layout) }
  }

  unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
    if self.refuses() {
      return core::ptr::null_mut();
    }
    // SAFETY: the caller's contract, passed on.
    unsafe { System.alloc_zeroed(layout) }
  }

  unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
    if self.refuses() {
      return core::ptr::null_mut();
    }
    // SAFETY: the caller's contract, passed on.
    unsafe { System.realloc(ptr, layout, new_size) }
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    // SAFETY: the caller's contract, passed on.
    unsafe { System.dealloc(ptr, layout) }
  }
}

#[global_allocator]
static ALLOCATOR: Refusing = Refusing;

/// Runs `f` with request `nth` from now refused, or none for `usize::MAX`, and answers what it
/// returned and how many requests it made.
fn refusing<R>(nth: usize, f: impl FnOnce() -> R) -> (R, usize) {
  SEEN.store(0, SeqCst);
  REFUSE.store(nth, SeqCst);
  let out = f();
  REFUSE.store(usize::MAX, SeqCst);
  (out, SEEN.load(SeqCst))
}

/// Three lanes, written by hand: the binary builds with no feature.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Three {
  A,
  B,
  C,
}

impl Lane for Three {
  type N = typenum::U3;

  fn index(self) -> usize {
    self as usize
  }

  fn from_index(index: usize) -> Option<Self> {
    [Self::A, Self::B, Self::C].get(index).copied()
  }

  fn as_str(self) -> &'static str {
    match self {
      Self::A => "a",
      Self::B => "b",
      Self::C => "c",
    }
  }
}

/// Each table the constructor allocates, refused, answers `Malformed::Capacity` by its lane.
///
/// With `Strict`, whose stamp is `()`, no ring has stamps. The constructor's own requests come
/// first, in order: the lane states, each lane's ring, the names, and, for several lanes, the
/// lookahead and the choice lock. Whatever follows is std's or the channel's `Arc`, and is not
/// refused here. A channel of one lane allocates neither lookahead nor choice lock.
fn construction_refuses_each_table_by_lane() {
  let three = Options::<Three>::from_fn(|_| LaneOptions::new(NonZeroUsize::MIN));
  // The lane states, the rings of A, B and C, the names, the lookahead and the choice lock.
  let expected = [0, 0, 1, 2, 0, 0, 0];
  for (nth, lane) in expected.into_iter().enumerate() {
    let options = three.clone();
    let (built, _) = refusing(nth, move || {
      channel_with::<u8, Three, Strict>(options, Strict).err()
    });
    assert_eq!(
      built,
      Some(Malformed::Capacity(lane)),
      "three lanes, request {nth}"
    );
  }
  let (built, requests) = refusing(usize::MAX, move || {
    channel_with::<u8, Three, Strict>(three, Strict).is_ok()
  });
  assert!(built, "unrefused, the channel is built");
  assert!(
    requests > expected.len(),
    "the `Arc` comes after the tables"
  );

  let one = Options::<Single>::from_fn(|_| LaneOptions::new(NonZeroUsize::MIN));
  // The lane states and the ring. The names of a zero-sized lane need no memory, and one lane has
  // no lookahead or choice lock.
  for nth in 0..2 {
    let options = one.clone();
    let (built, _) = refusing(nth, move || {
      channel_with::<u8, Single, Strict>(options, Strict).err()
    });
    assert_eq!(
      built,
      Some(Malformed::Capacity(0)),
      "one lane, request {nth}"
    );
  }
  // On Linux std's `Mutex` allocates nothing on first use; elsewhere, as on macOS where it boxes a
  // pthread lock, warming the locks at construction adds allocator requests.
  let (built, requests) = refusing(usize::MAX, move || {
    channel_with::<u8, Single, Strict>(one, Strict).is_ok()
  });
  assert!(built, "unrefused, the one-lane channel is built");
  #[cfg(target_os = "linux")]
  assert_eq!(
    requests, 3,
    "one lane allocates only the lane state, its ring and the `Arc`"
  );
  #[cfg(not(target_os = "linux"))]
  assert!(
    requests >= 3,
    "one lane allocates at least the lane state, its ring and the `Arc`"
  );
  let (built, requests) = refusing(usize::MAX, || {
    fairlane::bounded::<u8>(NonZeroUsize::MIN).is_ok()
  });
  assert!(built, "unrefused, `bounded` builds the channel");
  #[cfg(target_os = "linux")]
  assert_eq!(
    requests, 3,
    "`bounded` allocates only the lane state, its ring and the `Arc`"
  );
  #[cfg(not(target_os = "linux"))]
  assert!(
    requests >= 3,
    "`bounded` allocates at least the lane state, its ring and the `Arc`"
  );
}

/// Each table the constructor allocates under a policy that keeps stamps, including every ring's
/// stamps buffer, is refused as `Malformed::Capacity` by its lane.
fn construction_with_stamps_refuses_each_table_by_lane() {
  let three = Options::<Three>::from_fn(|_| LaneOptions::new(NonZeroUsize::MIN));
  // The lane states, then each lane's ring cells and stamps (A, B, C), the names, the lookahead
  // and the choice lock.
  let expected = [0, 0, 0, 1, 1, 2, 2, 0, 0, 0];
  for (nth, lane) in expected.into_iter().enumerate() {
    let options = three.clone();
    let policy = Elapsed::<Three>::default();
    let (built, _) = refusing(nth, move || {
      channel_with::<u8, Three, Elapsed<Three>>(options, policy).err()
    });
    assert_eq!(
      built,
      Some(Malformed::Capacity(lane)),
      "three stamped lanes, request {nth}"
    );
  }
  let policy = Elapsed::<Three>::default();
  let (built, requests) = refusing(usize::MAX, move || {
    channel_with::<u8, Three, Elapsed<Three>>(three, policy).is_ok()
  });
  assert!(built, "unrefused, the stamped channel is built");
  assert!(
    requests > expected.len(),
    "the `Arc` comes after the tables"
  );
}

/// A batch of 32 into a destination that has the room already, with nobody waiting on either side,
/// makes no allocator request: on one lane, and on two lanes or more, where the policy is asked for
/// each item. The channels, the items and the destinations are made before the count starts.
fn a_batch_with_nobody_waiting_makes_no_allocator_request() {
  let size = NonZeroUsize::new(32).unwrap();

  let one = Options::<Single>::from_fn(|_| LaneOptions::new(size));
  let (tx, rx) = channel_with::<u64, Single, Strict>(one, Strict).unwrap();
  for item in 0..32 {
    tx.try_send(Single, item).unwrap();
  }
  let mut into: Vec<Received<u64, Single>> = Vec::with_capacity(32);
  let (taken, requests) = refusing(usize::MAX, || rx.try_recv_many(&mut into, 32));
  assert_eq!(taken, Ok(32));
  assert_eq!(requests, 0, "one lane: no allocator request");

  let three = Options::<Three>::from_fn(|_| LaneOptions::new(size));
  let (tx, rx) = channel_with::<u64, Three, Strict>(three, Strict).unwrap();
  for item in 0..16 {
    tx.try_send(Three::B, item).unwrap();
    tx.try_send(Three::C, item).unwrap();
  }
  let mut into: Vec<Received<u64, Three>> = Vec::with_capacity(32);
  let (taken, requests) = refusing(usize::MAX, || rx.try_recv_many(&mut into, 32));
  assert_eq!(taken, Ok(32));
  assert_eq!(requests, 0, "two lanes and more: no allocator request");
}

fn fan_out(subscribers: usize) -> (Broadcast<u64>, Vec<Receiver<u64>>) {
  let broadcast = Broadcast::<u64>::new();
  let receivers = (0..subscribers)
    .map(|_| {
      let (tx, rx) = fairlane::bounded::<u64>(NonZeroUsize::new(4).unwrap()).unwrap();
      broadcast.subscribe(tx).unwrap();
      rx
    })
    .collect();
  (broadcast, receivers)
}

/// Once one send has warmed the handle, a send to eight subscribers makes no allocator request.
fn a_broadcast_send_to_eight_makes_no_allocator_request() {
  let (broadcast, receivers) = fan_out(8);
  broadcast.try_send(Single, 0).unwrap();
  for rx in &receivers {
    assert!(rx.try_recv().unwrap().is_some());
  }
  let (sent, requests) = refusing(usize::MAX, || broadcast.try_send(Single, 1).is_ok());
  assert!(sent, "every subscriber has room");
  assert_eq!(requests, 0, "eight subscribers: no allocator request");
}

/// Once one round has warmed the handle and each receive's line, a send to sixteen subscribers, a
/// receive asleep in each, makes no allocator request. Only the second round's send is counted.
fn a_broadcast_send_that_wakes_sixteen_makes_no_allocator_request() {
  let (broadcast, receivers) = fan_out(16);
  let mut cx = Context::from_waker(Waker::noop());
  for round in 0..2 {
    let mut receives: Vec<_> = receivers.iter().map(Receiver::recv).collect();
    for receive in &mut receives {
      assert!(Pin::new(receive).poll(&mut cx).is_pending());
    }
    let (sent, requests) = refusing(usize::MAX, || broadcast.try_send(Single, round).is_ok());
    assert!(sent, "every subscriber has room");
    if round == 1 {
      assert_eq!(
        requests, 0,
        "sixteen subscribers, each with a receive asleep: no allocator request"
      );
    }
    for receive in &mut receives {
      assert!(matches!(
        Pin::new(receive).poll(&mut cx),
        Poll::Ready(Ok(_))
      ));
    }
  }
}

/// A case of this binary: its name, as libtest would print it, and the case.
type Case = (&'static str, fn());

const CASES: [Case; 5] = [
  (
    "construction_refuses_each_table_by_lane",
    construction_refuses_each_table_by_lane,
  ),
  (
    "construction_with_stamps_refuses_each_table_by_lane",
    construction_with_stamps_refuses_each_table_by_lane,
  ),
  (
    "a_batch_with_nobody_waiting_makes_no_allocator_request",
    a_batch_with_nobody_waiting_makes_no_allocator_request,
  ),
  (
    "a_broadcast_send_to_eight_makes_no_allocator_request",
    a_broadcast_send_to_eight_makes_no_allocator_request,
  ),
  (
    "a_broadcast_send_that_wakes_sixteen_makes_no_allocator_request",
    a_broadcast_send_that_wakes_sixteen_makes_no_allocator_request,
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
    print!("test {name} ... ");
    let _ = std::io::stdout().flush();
    let verdict = panic::catch_unwind(case);
    REFUSE.store(usize::MAX, SeqCst);
    if verdict.is_ok() {
      println!("ok");
    } else {
      failed += 1;
      println!("FAILED");
    }
  }
  if ran == 0 {
    eprintln!("alloc_refusal: no case has such a name");
    std::process::exit(1);
  }
  if failed > 0 {
    eprintln!("alloc_refusal: {failed} of {ran} cases failed");
    std::process::exit(1);
  }
  println!(
    "alloc_refusal: every construction refusal answered, and a batch and a broadcast's send \
     allocated nothing"
  );
}
