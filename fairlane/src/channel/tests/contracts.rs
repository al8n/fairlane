//! Laws for callers' code that breaks its contract: a hand-written `Lane` whose answers change, and
//! the like. The channel may answer wrongly for such a caller, but it never writes to a lane it
//! holds no room in, and loses no item and no room.
//!
//! Beside them, the laws of the two values a sink holds, an owned wait and a unit: each leaves its
//! line or gives its room back as a dropped reserve or permit does, once.
//!
//! And the law of a commit that is refused: its unit goes back once, and where it closes its lane,
//! the lane's waiters are woken. Beside it, the laws of the forms that answer their wakers and run
//! none: the lane's leave, and the push with its settle.

use core::{
  panic::AssertUnwindSafe,
  sync::atomic::{AtomicBool, AtomicUsize, Ordering},
  task::Context,
};
use std::panic::catch_unwind;

use super::*;
use crate::{
  LaneView, Policy, Strict,
  grants::granted,
  lane::Lane,
  permit::Unit,
  reserves::Wait,
  sender::OwnedWait,
  testing::{Faults, Three},
  wake::{Spare, Wakes},
};

/// A lane whose `index` answers from a switch: it passes the round trip at construction and
/// changes its answer later.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fickle {
  A,
  B,
}

static FLIPPED: AtomicBool = AtomicBool::new(false);

impl Lane for Fickle {
  type N = typenum::U2;

  fn index(self) -> usize {
    let index = self as usize;
    if FLIPPED.load(Ordering::SeqCst) {
      1 - index
    } else {
      index
    }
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

/// A permit commits to, and refunds, the lane its room was reserved in, whatever its `Lane` says
/// at the commit.
#[test]
fn a_permit_keeps_the_lane_it_reserved() {
  let options = Options::from_fn(|_| LaneOptions::new(cap(1)));
  let (tx, rx) = channel_with::<u32, Fickle, Strict>(options, Strict).unwrap();

  let sent = tx.try_reserve(Fickle::A).unwrap();
  let dropped = tx.try_reserve(Fickle::B).unwrap();
  FLIPPED.store(true, Ordering::SeqCst);
  sent.send(7).unwrap();
  drop(dropped);
  FLIPPED.store(false, Ordering::SeqCst);

  let snapshot = tx.snapshot();
  assert_eq!(
    (snapshot.queued(Fickle::A), snapshot.queued(Fickle::B)),
    (1, 0),
    "the item is in the lane the permit reserved"
  );
  assert_eq!(
    (snapshot.remaining(Fickle::A), snapshot.remaining(Fickle::B)),
    (0, 1),
    "the dropped permit's room went back to its own lane"
  );
  let received = rx.try_recv().unwrap().unwrap();
  assert_eq!(
    (received.lane(), received.ordinal(), received.into_item()),
    (Fickle::A, 0, 7)
  );
}

/// A stamp policy whose `stamp` panics while armed, and counts its calls.
#[derive(Default)]
struct Stamping {
  armed: AtomicBool,
  stamps: AtomicUsize,
}

impl Policy<Three> for Stamping {
  type Stamp = u64;

  fn stamp(&self) -> u64 {
    self.stamps.fetch_add(1, Ordering::SeqCst);
    if self.armed.load(Ordering::SeqCst) {
      panic!("a stamp that panics");
    }
    0
  }

  fn owed(&self, _: &LaneView<Three, u64>) -> Option<Three> {
    None
  }
}

fn stamped() -> (Sender<u32, Three, Stamping>, Receiver<u32, Three, Stamping>) {
  let options = Options::from_fn(|_| LaneOptions::new(cap(1)));
  channel_with(options, Stamping::default()).unwrap()
}

/// A `stamp` that panics during a permit's send gives the permit's room back: nothing was
/// committed, and the lane's one unit is free again.
#[test]
fn a_stamp_that_panics_gives_the_room_back() {
  let (tx, _rx) = stamped();
  let permit = tx.try_reserve(Three::B).unwrap();
  tx.policy().armed.store(true, Ordering::SeqCst);
  let sent = catch_unwind(AssertUnwindSafe(move || permit.send(1)));
  tx.policy().armed.store(false, Ordering::SeqCst);
  assert!(sent.is_err(), "the stamp panicked");
  let snapshot = tx.snapshot();
  assert_eq!(
    (snapshot.queued(Three::B), snapshot.remaining(Three::B)),
    (0, 1)
  );
  assert!(tx.try_reserve(Three::B).is_ok());
}

/// A permit sent after the channel closed hands its item back without calling `stamp`.
#[test]
fn a_send_after_the_close_calls_no_stamp() {
  let (tx, _rx) = stamped();
  let permit = tx.try_reserve(Three::B).unwrap();
  assert!(tx.close());
  tx.policy().armed.store(true, Ordering::SeqCst);
  assert_eq!(permit.send(5), Err(SendError(5)));
  assert_eq!(tx.policy().stamps.load(Ordering::SeqCst), 0);
}

/// A lane whose `==` panics.
#[derive(Debug, Clone, Copy)]
enum Touchy {
  A,
  B,
}

impl PartialEq for Touchy {
  fn eq(&self, _: &Self) -> bool {
    panic!("a lane's `==` panics")
  }
}

impl Eq for Touchy {}

impl Lane for Touchy {
  type N = typenum::U2;

  fn index(self) -> usize {
    self as usize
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

/// With two lanes in view, a receive's choice and its passed-over counts compare no lanes: a lane
/// whose `==` panics costs no item and no room.
#[test]
fn a_receive_never_compares_lanes() {
  let options = Options::from_fn(|_| LaneOptions::new(cap(2)));
  let (tx, rx) = channel_with::<u32, Touchy, Strict>(options, Strict).unwrap();
  tx.try_send(Touchy::B, 1).unwrap();
  tx.try_send(Touchy::A, 2).unwrap();
  let mut batch = Vec::new();
  assert_eq!(rx.try_recv_many(&mut batch, 2), Ok(2));
  let items: Vec<u32> = batch.iter().map(|received| *received.item()).collect();
  assert_eq!(items, [2, 1]);
  let snapshot = tx.snapshot();
  assert_eq!(
    (snapshot.remaining(Touchy::A), snapshot.remaining(Touchy::B)),
    (2, 2)
  );
}

/// On a channel of one lane, the reserve granted an item's room is woken only once the item is in
/// the caller's batch: a waker that panics there costs no item, and the grant stands.
#[test]
fn a_waker_that_panics_costs_a_batch_no_item() {
  let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
  tx.try_send(Single, 7).unwrap();
  let faults = StdArc::new(Faults::default());
  let faulty = faults.waker();
  let mut waiting = tx.reserve(Single);
  assert!(poll_with(&mut waiting, &faulty).is_pending());

  faults.wake_panics.store(true, SeqCst);
  let mut batch = Vec::new();
  let unwound = catch_unwind(AssertUnwindSafe(|| rx.try_recv_many(&mut batch, 1)));
  faults.wake_panics.store(false, SeqCst);
  assert!(unwound.is_err(), "the granted reserve's waker panicked");
  let items: Vec<u32> = batch.iter().map(|received| *received.item()).collect();
  assert_eq!(items, [7], "the item is the caller's");
  assert!(
    matches!(poll_with(&mut waiting, &faulty), Poll::Ready(Ok(_))),
    "the grant stands"
  );
}

/// A single receive of a channel of one lane, whose granted reserve's waker panics, unwinds with
/// that panic and costs no room. Capacity 1, one item queued, and a reserve in line: `try_recv`
/// takes the item, its pass grants the reserve, and the reserve's waker panics. Afterwards the
/// reserve, polled, holds its unit, and the lane's three counts add up.
#[test]
fn a_waker_that_panics_costs_a_single_receive_no_room() {
  let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
  tx.try_send(Single, 7).unwrap();
  let faults = StdArc::new(Faults::default());
  let faulty = faults.waker();
  let mut waiting = tx.reserve(Single);
  assert!(poll_with(&mut waiting, &faulty).is_pending());

  faults.wake_panics.store(true, SeqCst);
  let unwound = catch_unwind(AssertUnwindSafe(|| rx.try_recv()));
  faults.wake_panics.store(false, SeqCst);
  assert!(unwound.is_err(), "the granted reserve's waker panicked");
  let Poll::Ready(Ok(permit)) = poll_with(&mut waiting, &faulty) else {
    panic!("the grant stands: the reserve holds its unit");
  };
  three_counts(tx.shared(), &tx.snapshot(), "with the reserve's permit out");
  drop(permit);
  three_counts(tx.shared(), &tx.snapshot(), "with the permit given back");
}

/// A door that lets no waker go makes no `Wakes`. On one thread, a channel of one lane with room
/// and with items: an awaited send polled to its answer and dropped; an awaited receive polled to
/// its answer and dropped; a reserve polled to its permit, and the permit's send; `try_send` and
/// `try_recv`; and a stream's `poll_next`, behind its feature. None of them makes a `Wakes` on
/// this thread.
#[cfg(not(loom))]
#[test]
fn a_door_that_lets_no_waker_go_makes_no_wakes() {
  let (tx, rx) = bounded::<u32>(cap(4)).unwrap();
  let (_, waker) = Probe::new();
  let made = crate::wake::made();
  {
    let mut sending = tx.send(Single, 1);
    assert!(matches!(
      poll_with(&mut sending, &waker),
      Poll::Ready(Ok(()))
    ));
  }
  {
    let mut receiving = rx.recv();
    assert!(matches!(
      poll_with(&mut receiving, &waker),
      Poll::Ready(Ok(_))
    ));
  }
  {
    let mut reserving = tx.reserve(Single);
    let Poll::Ready(Ok(permit)) = poll_with(&mut reserving, &waker) else {
      panic!("the lane has room");
    };
    permit.send(2).unwrap();
  }
  tx.try_send(Single, 3).unwrap();
  assert!(rx.try_recv().unwrap().is_some());
  #[cfg(feature = "futures-core")]
  {
    use futures_core::Stream;

    // A clone's stream: its drop leaves the channel open, and runs no close.
    let mut stream = rx.clone().into_stream();
    assert!(matches!(
      core::pin::Pin::new(&mut stream).poll_next(&mut Context::from_waker(&waker)),
      Poll::Ready(Some(_))
    ));
  }
  assert_eq!(
    crate::wake::made(),
    made,
    "a door that let no waker go made a `Wakes`"
  );
}

/// What a re-entrant policy does inside `owed`.
#[derive(Debug, Clone, Copy)]
enum Call {
  Nothing,
  Receive,
  WaitForRoom,
  PollQueued,
}

/// A policy that calls back into its own channel from `owed`, through handles it is given.
struct Reentrant {
  call: std::sync::Mutex<Call>,
  rx: std::sync::Mutex<Option<Receiver<u32, Three, Reentrant>>>,
  tx: std::sync::Mutex<Option<Sender<u32, Three, Reentrant>>>,
  /// A reserve already in a line, for `PollQueued`.
  queued: std::sync::Mutex<Option<crate::ReserveOwned<u32, Three, Reentrant>>>,
}

impl Policy<Three> for Reentrant {
  type Stamp = ();

  fn stamp(&self) {}

  fn owed(&self, _: &LaneView<Three, ()>) -> Option<Three> {
    let call = *self.call.lock().unwrap();
    match call {
      Call::Nothing => {}
      Call::Receive => {
        let rx = self.rx.lock().unwrap().clone().unwrap();
        let _ = rx.try_recv();
      }
      Call::WaitForRoom => {
        let tx = self.tx.lock().unwrap().clone().unwrap();
        let _ = tx.send_blocking(Three::C, 9);
      }
      Call::PollQueued => {
        let mut reserve = self.queued.lock().unwrap().take().unwrap();
        let _ = poll_with(&mut reserve, core::task::Waker::noop());
        *self.queued.lock().unwrap() = Some(reserve);
      }
    }
    None
  }
}

/// A channel whose policy holds its own handles, with lanes B and C full: two lanes in view, so
/// every receive asks the policy.
fn reentrant(
  call: Call,
) -> (
  Sender<u32, Three, Reentrant>,
  Receiver<u32, Three, Reentrant>,
) {
  let options = Options::from_fn(|_| LaneOptions::new(cap(1)));
  let policy = Reentrant {
    call: std::sync::Mutex::new(Call::Nothing),
    rx: std::sync::Mutex::new(None),
    tx: std::sync::Mutex::new(None),
    queued: std::sync::Mutex::new(None),
  };
  let (tx, rx) = channel_with(options, policy).unwrap();
  *rx.policy().rx.lock().unwrap() = Some(rx.clone());
  *tx.policy().tx.lock().unwrap() = Some(tx.clone());
  tx.try_send(Three::B, 1).unwrap();
  tx.try_send(Three::C, 2).unwrap();
  *tx.policy().call.lock().unwrap() = call;
  (tx, rx)
}

/// The policy's own handles go, so that the channel is not kept alive by itself.
fn release(tx: &Sender<u32, Three, Reentrant>) {
  tx.policy().rx.lock().unwrap().take();
  tx.policy().tx.lock().unwrap().take();
  tx.policy().queued.lock().unwrap().take();
}

fn message(payload: Box<dyn core::any::Any + Send>) -> String {
  payload
    .downcast::<String>()
    .map(|message| *message)
    .unwrap_or_default()
}

/// A policy that receives from its own channel inside a choice is refused by name. The receive
/// unwinds with nothing lost, and the same thread receives again afterwards: the marker went with
/// the unwind.
#[test]
fn a_policy_that_receives_from_its_channel_is_refused() {
  let (tx, rx) = reentrant(Call::Receive);
  let refused = catch_unwind(AssertUnwindSafe(|| rx.try_recv())).unwrap_err();
  assert!(message(refused).contains("received on the channel it serves"));
  *tx.policy().call.lock().unwrap() = Call::Nothing;
  let snapshot = tx.snapshot();
  assert_eq!(
    (snapshot.queued(Three::B), snapshot.queued(Three::C)),
    (1, 1)
  );
  assert_eq!(rx.try_recv().unwrap().unwrap().lane(), Three::B);
  release(&tx);
}

/// A policy that waits for room in its own channel, inside a choice, is refused by name instead of
/// parking for ever, and the receive unwinds with no room lost.
#[test]
fn a_policy_that_waits_for_room_in_its_channel_is_refused() {
  let (tx, rx) = reentrant(Call::WaitForRoom);
  let refused = catch_unwind(AssertUnwindSafe(|| rx.try_recv())).unwrap_err();
  assert!(message(refused).contains("waited for room on the channel it serves"));
  *tx.policy().call.lock().unwrap() = Call::Nothing;
  let snapshot = tx.snapshot();
  assert_eq!(
    (
      snapshot.queued(Three::C),
      snapshot.remaining(Three::C),
      snapshot.senders_waiting(Three::C)
    ),
    (1, 0, 0)
  );
  assert_eq!(rx.try_recv().unwrap().unwrap().lane(), Three::B);
  release(&tx);
}

/// A policy that polls, inside a choice, a reserve already in its own channel's line is refused by
/// name before the reserve waits again, as a reserve that would join the line is.
#[test]
fn a_policy_that_drives_a_queued_reserve_is_refused() {
  let (tx, rx) = reentrant(Call::Nothing);
  let mut queued = tx.reserve_owned(Three::C);
  assert!(
    poll_with(&mut queued, core::task::Waker::noop()).is_pending(),
    "lane C is full"
  );
  *tx.policy().queued.lock().unwrap() = Some(queued);
  *tx.policy().call.lock().unwrap() = Call::PollQueued;
  let refused = catch_unwind(AssertUnwindSafe(|| rx.try_recv())).unwrap_err();
  assert!(message(refused).contains("waited for room on the channel it serves"));
  *tx.policy().call.lock().unwrap() = Call::Nothing;
  assert_eq!(tx.snapshot().queued(Three::C), 1);
  assert_eq!(rx.try_recv().unwrap().unwrap().lane(), Three::B);
  release(&tx);
}

/// A `stamp` that panics while a sender waits for the permit's room gives the room back, and grants
/// it to that sender, before the item is dropped: a destructor that joins the sender ends.
#[test]
fn a_stamp_that_panics_refunds_before_the_item_drops() {
  type Handle = StdArc<std::sync::Mutex<Option<std::thread::JoinHandle<()>>>>;

  /// Joins the thread in its slot when it is dropped.
  struct Joiner(Handle);

  impl Drop for Joiner {
    fn drop(&mut self) {
      if let Some(handle) = self.0.lock().unwrap().take() {
        handle.join().unwrap();
      }
    }
  }

  let options = Options::from_fn(|_| LaneOptions::new(cap(1)));
  let (tx, _rx) = channel_with::<Joiner, Three, Stamping>(options, Stamping::default()).unwrap();
  let permit = tx.try_reserve(Three::B).unwrap();
  let producer = {
    let tx = tx.clone();
    std::thread::spawn(move || drop(tx.reserve_blocking(Three::B).unwrap()))
  };
  while tx.snapshot().senders_waiting(Three::B) == 0 {
    std::thread::yield_now();
  }
  let slot: Handle = StdArc::default();
  *slot.lock().unwrap() = Some(producer);
  let item = Joiner(slot.clone());
  tx.policy().armed.store(true, Ordering::SeqCst);
  let sent = catch_unwind(AssertUnwindSafe(move || permit.send(item)));
  tx.policy().armed.store(false, Ordering::SeqCst);
  assert!(sent.is_err(), "the stamp panicked");
  assert!(slot.lock().unwrap().is_none(), "the item joined the sender");
  assert_eq!(tx.snapshot().senders_waiting(Three::B), 0);
}

/// A policy whose `owed` panics while armed.
#[derive(Default)]
struct Moody {
  armed: AtomicBool,
}

impl Policy<Three> for Moody {
  type Stamp = ();

  fn stamp(&self) {}

  fn owed(&self, _: &LaneView<Three, ()>) -> Option<Three> {
    if self.armed.load(Ordering::SeqCst) {
      panic!("a policy that panics");
    }
    None
  }
}

/// A woken receive whose take unwinds strands no other receiver: the notice it held passes to the
/// next receive in line that holds none. Two commits notify the first and second receives, one
/// notice each; the first's take unwinds, and its notice wakes the third. The second and third
/// then take the two items, and the receive that unwound joins the lines again.
#[test]
fn a_receive_whose_take_unwinds_passes_its_notifications_on() {
  let options = Options::from_fn(|_| LaneOptions::new(cap(1)));
  let (tx, rx) = channel_with::<u32, Three, Moody>(options, Moody::default()).unwrap();
  let (first_probe, first_waker) = Probe::new();
  let (second_probe, second_waker) = Probe::new();
  let (third_probe, third_waker) = Probe::new();
  let mut first = rx.recv();
  let mut second = rx.recv();
  let mut third = rx.recv();
  assert!(poll_with(&mut first, &first_waker).is_pending());
  assert!(poll_with(&mut second, &second_waker).is_pending());
  assert!(poll_with(&mut third, &third_waker).is_pending());
  tx.try_send(Three::B, 1).unwrap();
  tx.try_send(Three::C, 2).unwrap();
  assert!(
    first_probe.take() && second_probe.take(),
    "one notice per commit, to distinct receives"
  );
  assert!(!third_probe.take());

  rx.policy().armed.store(true, Ordering::SeqCst);
  let unwound = catch_unwind(AssertUnwindSafe(|| poll_with(&mut first, &first_waker)));
  rx.policy().armed.store(false, Ordering::SeqCst);
  assert!(unwound.is_err(), "the policy panicked inside the take");
  assert!(
    third_probe.take(),
    "the notice the first receive held passed to the third"
  );
  assert!(matches!(
    poll_with(&mut second, &second_waker),
    Poll::Ready(Ok(_))
  ));
  assert!(matches!(
    poll_with(&mut third, &third_waker),
    Poll::Ready(Ok(_))
  ));
  assert!(
    poll_with(&mut first, &first_waker).is_pending(),
    "the receive that unwound joins the lines again"
  );
}

/// A waker whose drop panics while its switch is on, and never while its thread unwinds, where a
/// second panic would abort the process. It is a `std::task::Wake`, so the drop that panics is its
/// last clone's.
struct DropPanics(StdArc<AtomicBool>);

#[allow(
  clippy::manual_noop_waker,
  reason = "the waker is made for its drop, and is never woken"
)]
impl std::task::Wake for DropPanics {
  fn wake(self: StdArc<Self>) {}
}

impl Drop for DropPanics {
  fn drop(&mut self) {
    if self.0.load(Ordering::SeqCst) && !std::thread::panicking() {
      panic!("a waker's drop panics");
    }
  }
}

/// A receive polled again with a new waker, where the drop of the waker it replaced panics,
/// leaves its line as that panic unwinds out of the poll, as every unwind of a receive does. Two
/// receives wait on one lane, the first with a waker whose drop panics, which only its place
/// holds. The first is polled again with another waker, and the caller catches the panic and
/// keeps the future. A commit then wakes the second: the first holds no place to take the notice.
#[test]
fn a_receive_whose_replaced_waker_panics_leaves_its_line() {
  let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
  let switch = StdArc::new(AtomicBool::new(false));
  let mut first = rx.recv();
  let panicky = std::task::Waker::from(StdArc::new(DropPanics(switch.clone())));
  assert!(poll_with(&mut first, &panicky).is_pending());
  drop(panicky);
  let (second_probe, second_waker) = Probe::new();
  let mut second = rx.recv();
  assert!(poll_with(&mut second, &second_waker).is_pending());

  let (_, other) = Probe::new();
  switch.store(true, Ordering::SeqCst);
  let unwound = catch_unwind(AssertUnwindSafe(|| poll_with(&mut first, &other)));
  switch.store(false, Ordering::SeqCst);
  assert!(
    unwound.is_err(),
    "the replaced waker's drop unwound out of the poll"
  );
  tx.try_send(Single, 1).unwrap();
  assert!(
    second_probe.take(),
    "the receive that unwound kept its place, and took the notice that the second was owed"
  );
  assert!(matches!(
    poll_with(&mut second, &second_waker),
    Poll::Ready(Ok(_))
  ));
  assert!(
    poll_with(&mut first, &other).is_pending(),
    "the receive that unwound joins the line again"
  );
}

/// A lane's raw room: its capacity less the units out, `granted − received`, read from the grant
/// word and the lane's `received`, with no other reading beside them. A count driven below zero
/// reads as no room.
fn raw<T, L: Lane, Y: Policy<L>>(shared: &Shared<T, L, Y>, index: usize) -> usize {
  let state = shared.lane_at(index);
  let held = granted(state.grants.load()).saturating_sub(state.received());
  state
    .fixed
    .capacity
    .saturating_sub(usize::try_from(held).unwrap_or(usize::MAX))
}

/// [`Unit::try_take`] with a fresh handle on `tx`'s channel; refused, its reason without the
/// handle.
fn take<T, L: Lane, Y: Policy<L>>(
  tx: &Sender<T, L, Y>,
  index: usize,
  lane: L,
) -> Result<Unit<T, L, Y>, TryReserveError> {
  Unit::try_take(tx.shared_arc().clone(), index, lane).map_err(|(refused, _)| refused)
}

/// An owned wait leaves as a dropped reserve does, and counts as no sender. (a) Queued, then
/// dropped, it is counted as waiting no more. (b) Granted, then dropped unpolled, it passes the
/// grant to the reserve behind it, whose waker is woken. (c) Granted, its lane closed, then
/// dropped, the lane's room is whole. (d) While it lives, the sender count is what it was. (e)
/// Polled again after it answered, it answers `Pending`, and its drop gives nothing back.
#[test]
fn an_owned_wait_leaves_as_a_dropped_reserve_does() {
  let (_, waker) = Probe::new();
  let mut cx = Context::from_waker(&waker);
  {
    let (tx, _rx) = bounded::<u32>(cap(1)).unwrap();
    tx.try_send(Single, 0).unwrap();
    let mut wait = OwnedWait::new(tx.shared_arc().clone(), 0, Single);
    assert!(wait.poll(&mut cx).is_pending(), "the wait joins its line");
    assert_eq!(tx.snapshot().senders_waiting(Single), 1);
    assert_eq!(tx.sender_count(), 1, "the wait counts as no sender");
    drop(wait);
    assert_eq!(
      tx.snapshot().senders_waiting(Single),
      0,
      "the dropped wait left its line"
    );
  }
  {
    let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
    tx.try_send(Single, 0).unwrap();
    let mut wait = OwnedWait::new(tx.shared_arc().clone(), 0, Single);
    assert!(wait.poll(&mut cx).is_pending(), "the wait joins its line");
    let (behind_probe, behind_waker) = Probe::new();
    let mut behind = tx.reserve(Single);
    assert!(
      poll_with(&mut behind, &behind_waker).is_pending(),
      "a reserve joins behind the wait"
    );
    assert!(
      rx.try_recv().unwrap().is_some(),
      "a receive grants the wait"
    );
    drop(wait);
    assert!(
      behind_probe.take(),
      "the grant passed on to the reserve behind"
    );
    assert!(matches!(
      poll_with(&mut behind, &behind_waker),
      Poll::Ready(Ok(_))
    ));
  }
  {
    let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
    tx.try_send(Single, 0).unwrap();
    let mut wait = OwnedWait::new(tx.shared_arc().clone(), 0, Single);
    assert!(wait.poll(&mut cx).is_pending(), "the wait joins its line");
    assert!(
      rx.try_recv().unwrap().is_some(),
      "a receive grants the wait"
    );
    assert!(tx.close());
    drop(wait);
    assert_eq!(tx.snapshot().senders_waiting(Single), 0);
    assert_eq!(
      tx.snapshot().remaining(Single),
      1,
      "the close settled the grant, once"
    );
  }
  {
    let (tx, _rx) = bounded::<u32>(cap(1)).unwrap();
    let mut wait = OwnedWait::new(tx.shared_arc().clone(), 0, Single);
    let Poll::Ready(Ok(unit)) = wait.poll(&mut cx) else {
      panic!("room is free");
    };
    assert!(
      wait.poll(&mut cx).is_pending(),
      "a wait that answered answers `Pending`"
    );
    drop(wait);
    assert_eq!(
      raw(tx.shared(), 0),
      0,
      "the answered wait's drop gave nothing back: the unit holds the room"
    );
    drop(unit);
    assert_eq!(raw(tx.shared(), 0), 1);
  }
}

/// A unit goes back exactly once, or becomes an item's room. (a) Dropped with nobody in line,
/// the lane's raw room reads its capacity again; dropped with a reserve in line, that reserve is
/// granted, and woken. (b) Sent, the item is queued, and the raw room stays where the take left
/// it. (c) Sent with a `stamp` that panics, or after a close, the raw room reads the capacity, not
/// one more. (d) `try_take` on a full lane, and behind a waiting reserve, answers `Full`, takes
/// nothing and joins no line. (e) With the last sender gone while a unit is out, the channel is
/// closed, and the unit's drop gives the room back to nobody in line.
#[test]
fn a_unit_goes_back_exactly_once_or_becomes_an_items_room() {
  {
    let (tx, _rx) = bounded::<u32>(cap(1)).unwrap();
    let unit = take(&tx, 0, Single).unwrap();
    assert_eq!(raw(tx.shared(), 0), 0);
    drop(unit);
    assert_eq!(raw(tx.shared(), 0), 1, "the unit went back");
    let unit = take(&tx, 0, Single).unwrap();
    let (probe, waker) = Probe::new();
    let mut waiting = tx.reserve(Single);
    assert!(poll_with(&mut waiting, &waker).is_pending());
    drop(unit);
    assert!(probe.take(), "the reserve in line was granted");
    assert!(matches!(
      poll_with(&mut waiting, &waker),
      Poll::Ready(Ok(_))
    ));
  }
  {
    let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
    let unit = take(&tx, 0, Single).unwrap();
    assert_eq!(raw(tx.shared(), 0), 1);
    assert_eq!(unit.send(7).0, Ok(()));
    assert_eq!(
      raw(tx.shared(), 0),
      1,
      "the item holds the room the take left"
    );
    assert_eq!(
      rx.try_recv().unwrap().map(|received| received.into_item()),
      Some(7)
    );
  }
  {
    let (tx, _rx) = stamped();
    let lane = Three::B.index();
    let unit = take(&tx, lane, Three::B).unwrap();
    tx.policy().armed.store(true, Ordering::SeqCst);
    let sent = catch_unwind(AssertUnwindSafe(move || unit.send(1)));
    tx.policy().armed.store(false, Ordering::SeqCst);
    assert!(sent.is_err(), "the stamp panicked");
    assert_eq!(raw(tx.shared(), lane), 1, "the room went back once");
    let unit = take(&tx, lane, Three::B).unwrap();
    assert!(tx.close());
    assert_eq!(unit.send(2).0, Err(SendError(2)));
    assert_eq!(raw(tx.shared(), lane), 1, "the room went back once");
  }
  {
    let (tx, _rx) = bounded::<u32>(cap(1)).unwrap();
    tx.try_send(Single, 0).unwrap();
    assert!(matches!(take(&tx, 0, Single), Err(TryReserveError::Full)));
    assert_eq!(
      tx.snapshot().senders_waiting(Single),
      0,
      "the take joined no line"
    );
  }
  {
    let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
    tx.try_send(Single, 0).unwrap();
    let (_, waker) = Probe::new();
    let mut waiting = tx.reserve(Single);
    assert!(poll_with(&mut waiting, &waker).is_pending());
    assert!(
      rx.try_recv().unwrap().is_some(),
      "a receive grants the reserve in line"
    );
    assert!(matches!(take(&tx, 0, Single), Err(TryReserveError::Full)));
    assert_eq!(
      raw(tx.shared(), 0),
      0,
      "the take took nothing: the unit is the reserve's"
    );
    assert_eq!(
      tx.snapshot().senders_waiting(Single),
      1,
      "the take joined no line"
    );
  }
  {
    let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
    let unit = take(&tx, 0, Single).unwrap();
    drop(tx);
    assert!(
      rx.is_closed(),
      "the unit counts as no sender: the last sender's drop closed the channel"
    );
    drop(unit);
    assert_eq!(raw(rx.shared(), 0), 1, "the unit went back");
  }
}

/// A refused commit gives its unit back once. (a) A permit sent after the channel closed hands
/// its item back, and the lane's raw room reads its capacity, not one more. (b) A lane whose
/// positions are spent, with both its units out in two permits, a reserve in its line and a
/// receive in its line. The first send finds the positions spent, and closes the lane: it hands
/// its item back, its unit goes back once, and the reserve and the receive are woken, to read
/// `Closed` and `Ended`. The second send finds the lane closed by the first: it hands its item
/// back, and its unit goes back once.
#[test]
fn a_refused_commit_gives_its_unit_back_once() {
  use crate::ring::LAST;

  {
    let (tx, _rx) = bounded::<u32>(cap(1)).unwrap();
    let permit = tx.try_reserve(Single).unwrap();
    assert!(tx.close());
    assert_eq!(permit.send(7), Err(SendError(7)));
    assert_eq!(raw(tx.shared(), 0), 1, "the unit went back once");
  }
  {
    let (tx, rx) = bounded_from::<u32>(cap(2), LAST + 1).unwrap();
    let first = tx.try_reserve(Single).unwrap();
    let second = tx.try_reserve(Single).unwrap();
    let (reserve_probe, reserve_waker) = Probe::new();
    let mut reserve = tx.reserve(Single);
    assert!(
      poll_with(&mut reserve, &reserve_waker).is_pending(),
      "the reserve joins its line"
    );
    let (receive_probe, receive_waker) = Probe::new();
    let mut receive = rx.recv();
    assert!(
      poll_with(&mut receive, &receive_waker).is_pending(),
      "the receive joins its line"
    );

    assert_eq!(first.send(1), Err(SendError(1)));
    assert_eq!(raw(tx.shared(), 0), 1, "the first unit went back once");
    assert!(
      reserve_probe.take(),
      "the send that closed the lane woke the reserve in its line"
    );
    assert!(
      receive_probe.take(),
      "the send that closed the lane woke the receive in its line"
    );
    assert!(matches!(
      poll_with(&mut reserve, &reserve_waker),
      Poll::Ready(Err(Closed(_)))
    ));
    assert!(matches!(
      poll_with(&mut receive, &receive_waker),
      Poll::Ready(Err(Ended(_)))
    ));

    assert_eq!(second.send(2), Err(SendError(2)));
    assert_eq!(raw(tx.shared(), 0), 2, "the second unit went back once");
  }
}

/// The lane's leave answers its wakers, and runs none. (a) A wait in line, whose waker's
/// `drop` panics. The leave returns, and the wait is counted as waiting no more; the waker it
/// answers is the wait's own, still alive, and its drop panics in the caller's hands. (b) Two
/// waits in line, and a receive that grants the first. The first's leave passes the grant on: it
/// answers the second's waker, and does not wake it. Run by the caller, the waker is woken, and
/// the second is granted.
#[test]
fn the_lanes_leave_answers_its_wakers_and_runs_none() {
  {
    let (tx, _rx) = bounded::<u32>(cap(1)).unwrap();
    let _permit = tx.try_reserve(Single).unwrap();
    let state = tx.shared().lane_at(0);
    let faults = StdArc::new(Faults::default());
    let faulty = faults.waker();
    let mut wait = Wait::Start;
    let mut spare = Spare::new();
    assert!(
      state
        .poll_reserve(&mut wait, &faulty, &mut spare, tx.shared().address())
        .is_pending(),
      "the wait joins its line"
    );
    drop(spare);
    assert_eq!(tx.snapshot().senders_waiting(Single), 1);

    faults.drop_panics.store(true, SeqCst);
    let left = catch_unwind(AssertUnwindSafe(|| state.leave_reserve(&mut wait)));
    faults.drop_panics.store(false, SeqCst);
    let Ok(left) = left else {
      panic!("the lane's leave ran a waker: its drop unwound out of the leave");
    };
    assert_eq!(
      tx.snapshot().senders_waiting(Single),
      0,
      "the wait left its line"
    );
    assert!(left.granted.is_none(), "it held no grant to pass on");
    let Some(stored) = left.stored else {
      panic!("the leave answers the waker its place held");
    };
    stored.wake_by_ref();
    assert_eq!(
      faults.wakes.load(SeqCst),
      1,
      "the waker is the wait's own, still alive"
    );
    faults.drop_panics.store(true, SeqCst);
    let dropped = catch_unwind(AssertUnwindSafe(move || drop(stored)));
    faults.drop_panics.store(false, SeqCst);
    assert!(dropped.is_err(), "its drop panics in the caller's hands");
  }
  {
    let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
    tx.try_send(Single, 0).unwrap();
    let state = tx.shared().lane_at(0);
    let (_, first_waker) = Probe::new();
    let mut first = Wait::Start;
    let mut spare = Spare::new();
    assert!(
      state
        .poll_reserve(&mut first, &first_waker, &mut spare, tx.shared().address())
        .is_pending(),
      "the first wait joins its line"
    );
    drop(spare);
    let (second_probe, second_waker) = Probe::new();
    let mut second = tx.reserve(Single);
    assert!(
      poll_with(&mut second, &second_waker).is_pending(),
      "a reserve joins behind it"
    );
    assert!(
      rx.try_recv().unwrap().is_some(),
      "a receive grants the first wait"
    );

    let left = state.leave_reserve(&mut first);
    assert!(
      left.stored.is_none(),
      "the grant took the first wait's waker out"
    );
    assert!(
      left.granted.is_some(),
      "the leave answers the waker of the reserve its grant passed to"
    );
    assert!(!second_probe.take(), "and does not wake it");
    let mut wakes = Wakes::new();
    left.run(&mut wakes);
    wakes.finish();
    assert!(
      second_probe.take(),
      "run by the caller, the waker is the second reserve's"
    );
    assert!(
      matches!(poll_with(&mut second, &second_waker), Poll::Ready(Ok(_))),
      "the grant is the second reserve's"
    );
  }
}

/// A push and its settle answer their wakers, and run none. (a) A receive in line, a unit
/// taken, and a `land`. The item is committed and the lane is not shut; the settle answers the
/// receive's waker, which is woken only once the caller wakes it. (b) The shut lane of
/// `a_refused_commit_gives_its_unit_back_once`, through `land`. The item comes back, the unit goes
/// back once, and nobody in the lane's lines is woken.
/// The settle answers what the lane it shut left owed, by the call that sealed its room and closed
/// the channel's last lane; `dispatch_lane` then wakes the reserve and the receive.
#[test]
fn a_push_and_its_settle_answer_their_wakers_and_run_none() {
  use crate::ring::LAST;

  {
    let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
    let shared = tx.shared();
    let (probe, waker) = Probe::new();
    let mut receive = rx.recv();
    assert!(
      poll_with(&mut receive, &waker).is_pending(),
      "the receive joins its line"
    );
    shared.lane_at(0).try_reserve().unwrap();

    let (verdict, settled) = shared.land(0, 7, shared.stamp(0));
    assert_eq!(verdict, Ok(()));
    assert!(!probe.take(), "the land wakes nobody: its caller does");
    assert!(settled.shut.is_none(), "the lane is open");
    let Some(notified) = settled.waker else {
      panic!("the settle answers the waker of the receive it notified");
    };
    notified.wake();
    assert!(probe.take(), "the waker is the receive's");
    assert!(
      matches!(poll_with(&mut receive, &waker), Poll::Ready(Ok(_))),
      "the receive takes the item"
    );
    assert_eq!(raw(shared, 0), 2, "the item's room came back with it");
  }
  {
    let (tx, rx) = bounded_from::<u32>(cap(2), LAST + 1).unwrap();
    let shared = tx.shared();
    let state = shared.lane_at(0);
    state.try_reserve().unwrap();
    state.try_reserve().unwrap();
    let (reserve_probe, reserve_waker) = Probe::new();
    let mut reserve = tx.reserve(Single);
    assert!(
      poll_with(&mut reserve, &reserve_waker).is_pending(),
      "the reserve joins its line"
    );
    let (receive_probe, receive_waker) = Probe::new();
    let mut receive = rx.recv();
    assert!(
      poll_with(&mut receive, &receive_waker).is_pending(),
      "the receive joins its line"
    );

    let (verdict, settled) = shared.land(0, 1, shared.stamp(0));
    assert_eq!(verdict, Err(1), "the item comes back");
    assert_eq!(raw(shared, 0), 1, "the unit went back once");
    assert!(
      !reserve_probe.take(),
      "the land wakes no reserve of the lane it shut: its caller does"
    );
    assert!(
      !receive_probe.take(),
      "the land wakes no receive of the lane it shut: its caller does"
    );
    assert!(
      settled.waker.is_none(),
      "a unit given back to a sealed room grants nobody"
    );
    let Some(shut) = settled.shut else {
      panic!("the settle answers what the lane it shut left owed");
    };
    assert!(shut.sealed, "this call sealed the lane's room");
    assert!(shut.last, "and the lane was the channel's last one open");
    let mut wakes = Wakes::new();
    shared.dispatch_lane(shut, &mut wakes);
    wakes.finish();
    assert!(
      reserve_probe.take(),
      "the dispatch woke the reserve in the lane's line"
    );
    assert!(
      receive_probe.take(),
      "the dispatch woke the receive in the lane's line"
    );
    assert!(matches!(
      poll_with(&mut reserve, &reserve_waker),
      Poll::Ready(Err(Closed(_)))
    ));
    assert!(matches!(
      poll_with(&mut receive, &receive_waker),
      Poll::Ready(Err(Ended(_)))
    ));
  }
}

/// A shut lane's sealing reaches its caller. Both units are out on a lane whose positions
/// are spent. The first `land` shuts the lane and seals its room, and this thread then stands as
/// that closer, paused inside the reserve line's lock before it has delivered. The second unit's
/// `land`, and the dispatch of what it answers, run on another thread. That call found the room
/// sealed: it owes the line's reserves nothing, and takes no lock of the line. On real threads,
/// under a timeout.
#[cfg_attr(miri, ignore = "real threads and a timeout")]
#[test]
fn a_land_on_a_lane_another_call_sealed_takes_no_lock_of_its_line() {
  use std::{
    thread,
    time::{Duration, Instant},
  };

  use crate::ring::LAST;

  let (tx, _rx) = bounded_from::<u32>(cap(2), LAST + 1).unwrap();
  let shared = tx.shared();
  let state = shared.lane_at(0);
  state.try_reserve().unwrap();
  state.try_reserve().unwrap();
  let (verdict, settled) = shared.land(0, 1, shared.stamp(0));
  assert_eq!(verdict, Err(1), "the first item comes back");
  let Some(first) = settled.shut else {
    panic!("the first land shut the lane");
  };
  let (verdict, waited) = thread::scope(|scope| {
    // This thread is the closer that sealed: it has not let the line's lock go.
    let held = state.reserves.hold();
    let running = scope.spawn(|| {
      let (verdict, settled) = shared.land(0, 2, shared.stamp(0));
      let mut wakes = Wakes::new();
      wakes.wake(settled.waker);
      if let Some(shut) = settled.shut {
        shared.dispatch_lane(shut, &mut wakes);
      }
      wakes.finish();
      verdict
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    while !running.is_finished() && Instant::now() < deadline {
      thread::sleep(Duration::from_millis(1));
    }
    let waited = !running.is_finished();
    // Let go, so that a land that did wait can end, and the scope can join it.
    drop(held);
    (running.join().unwrap(), waited)
  });
  assert!(
    !waited,
    "a land on a lane that another call sealed waited for its reserve line's lock"
  );
  assert_eq!(verdict, Err(2), "the second item comes back");
  assert_eq!(raw(shared, 0), 2, "both units went back, once each");
  let mut wakes = Wakes::new();
  shared.dispatch_lane(first, &mut wakes);
  wakes.finish();
}
