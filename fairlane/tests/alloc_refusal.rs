//! Allocation at construction and in a batch.
//!
//! - **At construction,** a table or a ring the constructor cannot allocate is refused as
//!   `Malformed::Capacity`, without aborting. During a call fairlane allocates as std does.
//! - **A batch with nobody waiting** makes no allocator request: no waker is kept for a unit given
//!   back to nobody.
//! - **A broadcast's send through a warm handle** makes no allocator request: to eight subscribers,
//!   whose slots beyond the inline ones are the handle's, kept from its last send; and to sixteen,
//!   with a receive asleep in each, whose wakers the send keeps in those slots.
//!
//! A global allocator counts every request, and refuses the one it is armed for. The binary has no
//! test harness, so no other thread allocates meanwhile, and the requests are counted exactly.

use std::{
  alloc::{GlobalAlloc, Layout, System},
  future::Future,
  num::NonZeroUsize,
  pin::Pin,
  sync::atomic::{AtomicUsize, Ordering::SeqCst},
  task::{Context, Poll, Waker},
};

use fairlane::{
  Broadcast, Lane, LaneOptions, Malformed, Options, Received, Receiver, Single, Strict,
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
/// lookahead. Whatever follows is std's or the channel's `Arc`, and is not refused here.
fn construction_refuses_each_table_by_lane() {
  let three = Options::<Three>::from_fn(|_| LaneOptions::new(NonZeroUsize::MIN));
  // The lane states, the rings of A, B and C, the names and the lookahead.
  let expected = [0, 0, 1, 2, 0, 0];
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
  // no lookahead.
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

/// A broadcast of `subscribers` channels of capacity 4, and their receivers.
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

/// A send through a handle to eight subscribers makes no allocator request, once one send has
/// warmed the handle: the slots of the three subscribers beyond those a commit keeps inline are
/// the handle's, kept from that send. The subscribers are made, and the first send taken out of
/// each, before the count starts.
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

/// A send through a handle to sixteen subscribers, a receive asleep in each, makes no allocator
/// request, once one round has warmed the handle and each receive's line: the send keeps the
/// sixteen wakers it takes out in its slots, and wakes each. Each round puts a receive to sleep in
/// every subscriber, sends, and takes the item; only the second round's send is counted.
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

fn main() {
  construction_refuses_each_table_by_lane();
  a_batch_with_nobody_waiting_makes_no_allocator_request();
  a_broadcast_send_to_eight_makes_no_allocator_request();
  a_broadcast_send_that_wakes_sixteen_makes_no_allocator_request();
  println!(
    "alloc_refusal: every construction refusal answered, and a batch and a broadcast's send \
     allocated nothing"
  );
}
