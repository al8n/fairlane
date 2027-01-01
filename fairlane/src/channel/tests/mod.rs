use core::{num::NonZeroUsize, task::Poll};
use std::sync::{
  Arc as StdArc,
  atomic::{AtomicUsize, Ordering::SeqCst},
};

use super::*;
use crate::{
  Closed, Ended, Quota, RecvManyError, SendError, TryReserveError, TrySendError,
  receiver::Granted,
  testing::{Probe, poll_with},
};

fn cap(n: usize) -> NonZeroUsize {
  NonZeroUsize::new(n).unwrap()
}

/// The law of the three counts, for every lane, read from the lane itself: `received ≤ committed ≤
/// granted ≤ received + capacity`. And, the lane being still, its snapshot's queued, reserved and
/// remaining add up to its capacity.
fn three_counts<T, L: Lane, Y: Policy<L>>(
  shared: &Shared<T, L, Y>,
  snapshot: &Snapshot<L>,
  at: &str,
) {
  for index in 0..lane_count::<L>() {
    let state = shared.lane_at(index);
    let received = state.received();
    let committed = state.ring.committed();
    let granted = state.granted();
    let capacity = state.fixed.capacity as u64;
    assert!(
      received <= committed && committed <= granted && granted <= received + capacity,
      "lane {index}: received {received}, committed {committed}, granted {granted}, capacity \
       {capacity}, {at}"
    );
    let lane = lane_at::<L>(index);
    assert_eq!(
      snapshot.queued(lane) + snapshot.reserved(lane) + snapshot.remaining(lane),
      state.fixed.capacity,
      "lane {index}: queued, reserved and remaining, {at}"
    );
  }
}

#[test]
fn one_lane_moves_items_in_order_with_their_ordinals() {
  let (tx, rx) = bounded::<u32>(cap(4)).unwrap();
  for item in 0..4 {
    tx.try_send(Single, item).unwrap();
  }
  assert_eq!(tx.try_send(Single, 9), Err(TrySendError::Full(9)));
  for expected in 0..4 {
    let received = rx.try_recv().unwrap().unwrap();
    assert_eq!(received.lane(), Single);
    assert_eq!(received.ordinal(), u64::from(expected));
    assert_eq!(*received.item(), expected);
  }
  assert!(rx.try_recv().unwrap().is_none());
  tx.send_blocking(Single, 5).unwrap();
  assert_eq!(rx.recv_blocking().unwrap().ordinal(), 4);
}

#[test]
fn try_send_is_full_while_a_reserve_waits() {
  let (tx, _rx) = bounded::<u32>(cap(1)).unwrap();
  let permit = tx.try_reserve(Single).unwrap();
  let (_, waker) = Probe::new();
  let mut waiting = tx.reserve(Single);
  assert!(poll_with(&mut waiting, &waker).is_pending());
  drop(permit);
  assert_eq!(tx.try_send(Single, 1), Err(TrySendError::Full(1)));
}

#[test]
fn try_recv_many_takes_up_to_the_limit() {
  let (tx, rx) = bounded::<u32>(cap(8)).unwrap();
  for item in 0..6 {
    tx.try_send(Single, item).unwrap();
  }
  let mut batch = Vec::new();
  assert_eq!(rx.try_recv_many(&mut batch, 4), Ok(4));
  assert_eq!(
    rx.try_recv_many(&mut batch, Quota::up_to(8).limit_with(Single, 1)),
    Ok(1)
  );
  assert_eq!(rx.try_recv_many(&mut batch, 8), Ok(1));
  assert_eq!(rx.try_recv_many(&mut batch, 8), Ok(0));
  let items: Vec<u32> = batch
    .into_iter()
    .map(|received| received.into_item())
    .collect();
  assert_eq!(items, [0, 1, 2, 3, 4, 5]);
}

#[test]
fn an_empty_quota_is_refused_by_name() {
  let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
  tx.try_send(Single, 1).unwrap();
  let mut batch = Vec::new();
  for quota in [
    Quota::up_to(0),
    Quota::up_to(4).limit_with(Single, 0),
    Quota::up_to(4).lanes(..Single),
  ] {
    assert_eq!(
      rx.try_recv_many(&mut batch, &quota),
      Err(RecvManyError::EmptyQuota)
    );
    assert_eq!(
      rx.recv_many_blocking(&mut batch, &quota),
      Err(RecvManyError::EmptyQuota)
    );
    let (_, waker) = Probe::new();
    let mut future = rx.recv_many(&mut batch, &quota);
    assert_eq!(
      poll_with(&mut future, &waker),
      Poll::Ready(Err(RecvManyError::EmptyQuota))
    );
  }
  assert!(batch.is_empty());
  assert_eq!(tx.snapshot().queued(Single), 1);
}

#[test]
fn a_close_ends_the_receive_after_what_is_queued() {
  let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
  tx.try_send(Single, 1).unwrap();
  assert!(!tx.is_closed());
  assert!(rx.close());
  assert!(!tx.close());
  assert!(tx.is_closed() && rx.is_closed());
  assert_eq!(tx.try_send(Single, 2), Err(TrySendError::Closed(2)));
  assert_eq!(tx.try_reserve(Single).unwrap_err(), TryReserveError::Closed);
  assert_eq!(tx.send_blocking(Single, 3), Err(SendError(3)));
  assert!(matches!(tx.reserve_blocking(Single), Err(Closed(_))));
  assert_eq!(rx.try_recv().unwrap().unwrap().into_item(), 1);
  assert!(matches!(rx.try_recv(), Err(Ended(_))));
  assert!(matches!(rx.recv_blocking(), Err(Ended(_))));
  let mut batch = Vec::new();
  assert_eq!(rx.try_recv_many(&mut batch, 4), Err(RecvManyError::Ended));
  assert_eq!(
    rx.recv_many_blocking(&mut batch, 4),
    Err(RecvManyError::Ended)
  );
}

#[test]
fn the_last_sender_closes_and_the_queue_drains() {
  let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
  let other = tx.clone();
  tx.try_send(Single, 1).unwrap();
  drop(tx);
  assert!(!other.is_closed());
  drop(other);
  assert!(rx.is_closed());
  assert_eq!(rx.recv_blocking().unwrap().into_item(), 1);
  assert!(matches!(rx.recv_blocking(), Err(Ended(_))));
}

#[test]
fn an_owned_permit_keeps_the_channel_open() {
  let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
  let (_, waker) = Probe::new();
  let mut reserve = tx.reserve_owned(Single);
  let Poll::Ready(Ok(permit)) = poll_with(&mut reserve, &waker) else {
    panic!("room is free");
  };
  drop(reserve);
  drop(tx);
  assert!(!rx.is_closed(), "the owned permit holds a sender");
  assert_eq!(permit.lane(), Single);
  permit.send(7).unwrap();
  assert!(rx.is_closed(), "its sender went with the send");
  assert_eq!(rx.recv_blocking().unwrap().into_item(), 7);
}

#[test]
fn a_dropped_owned_permit_gives_its_room_back() {
  let (tx, _rx) = bounded::<u32>(cap(1)).unwrap();
  let (_, waker) = Probe::new();
  let mut reserve = tx.reserve_owned(Single);
  let Poll::Ready(Ok(permit)) = poll_with(&mut reserve, &waker) else {
    panic!("room is free");
  };
  assert_eq!(tx.snapshot().remaining(Single), 0);
  drop(permit);
  assert_eq!(tx.snapshot().remaining(Single), 1);
}

#[test]
fn when_closed_resolves_at_the_close() {
  let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
  let (probe, waker) = Probe::new();
  let mut closed = tx.closed();
  assert!(poll_with(&mut closed, &waker).is_pending());
  drop(rx);
  assert!(probe.take());
  assert_eq!(poll_with(&mut closed, &waker), Poll::Ready(()));
}

/// Counts its drops; panics in its drop where told.
struct Counted(StdArc<AtomicUsize>, bool);

impl Drop for Counted {
  fn drop(&mut self) {
    self.0.fetch_add(1, SeqCst);
    if self.1 {
      panic!("a destructor that panics");
    }
  }
}

#[test]
fn the_last_receiver_disconnects() {
  let drops = StdArc::new(AtomicUsize::new(0));
  let (tx, rx) = bounded::<Counted>(cap(2)).unwrap();
  tx.try_send(Single, Counted(drops.clone(), false)).unwrap();
  let permit = tx.try_reserve(Single).unwrap();
  drop(rx);
  assert_eq!(drops.load(SeqCst), 1, "the queued item is let go");
  let SendError(item) = permit.send(Counted(drops.clone(), false)).unwrap_err();
  drop(item);
  assert_eq!(drops.load(SeqCst), 2);
  assert!(matches!(tx.reserve_blocking(Single), Err(Closed(_))));
  let snapshot = tx.snapshot();
  assert_eq!(
    (snapshot.remaining(Single), snapshot.queued(Single)),
    (2, 0)
  );
  assert_eq!(snapshot.received(Single), 1);
}

/// The last receiver drops the queued items as a `Vec` does: where a destructor panics, the panic
/// unwinds out of the drop, and the rest are still dropped, and their room given back.
#[test]
fn disconnect_drops_every_item_as_a_vec_does() {
  let drops = StdArc::new(AtomicUsize::new(0));
  let (tx, rx) = bounded::<Counted>(cap(4)).unwrap();
  for panics in [false, true, false, false] {
    tx.try_send(Single, Counted(drops.clone(), panics)).unwrap();
  }
  let hook = std::panic::take_hook();
  std::panic::set_hook(Box::new(|_| {}));
  let dropped = std::panic::catch_unwind(core::panic::AssertUnwindSafe(move || drop(rx)));
  std::panic::set_hook(hook);
  assert!(
    dropped.is_err(),
    "the destructor's panic unwinds out of the drop"
  );
  assert_eq!(drops.load(SeqCst), 4, "every item is dropped");
  let snapshot = tx.snapshot();
  assert_eq!(
    (snapshot.queued(Single), snapshot.remaining(Single)),
    (0, 4),
    "and its room given back"
  );
}

/// Both drains of the last receiver's drop, the lookahead's and the rings', go on while a
/// destructor's panic unwinds: the lookahead's item panics, and the ring's is dropped still.
#[test]
fn disconnect_drains_both_drains_though_a_destructor_panics() {
  use crate::testing::Three;

  let drops = StdArc::new(AtomicUsize::new(0));
  let options = Options::from_fn(|_| LaneOptions::new(cap(2)));
  let (tx, rx) = channel::<Counted, Three>(options).unwrap();
  tx.try_send(Three::B, Counted(drops.clone(), false))
    .unwrap();
  tx.try_send(Three::C, Counted(drops.clone(), true)).unwrap();
  tx.try_send(Three::C, Counted(drops.clone(), false))
    .unwrap();
  let taken = rx.try_recv().unwrap().unwrap();
  assert_eq!(
    taken.lane(),
    Three::B,
    "and C's oldest item is in the lookahead"
  );
  drop(taken);
  drops.store(0, SeqCst);
  let hook = std::panic::take_hook();
  std::panic::set_hook(Box::new(|_| {}));
  let dropped = std::panic::catch_unwind(core::panic::AssertUnwindSafe(move || drop(rx)));
  std::panic::set_hook(hook);
  assert!(
    dropped.is_err(),
    "the lookahead item's panic unwinds out of the drop"
  );
  assert_eq!(drops.load(SeqCst), 2, "both items left were dropped");
  assert_eq!(tx.snapshot().received(Three::C), 2);
}

/// A collector with room for a set number of items: a batch's `Vec` that cannot grow.
struct Cramped<L: Lane> {
  items: Vec<crate::Received<u32, L>>,
  room: usize,
}

impl<L: Lane> crate::receiver::Collector<u32, L> for Cramped<L> {
  fn room_for(&mut self, wanted: usize) -> usize {
    wanted.min(self.room.saturating_sub(self.items.len()))
  }

  fn put(&mut self, received: crate::Received<u32, L>) {
    self.items.push(received);
  }
}

/// A batch whose collector has no room left stops before it takes another item: every item it took
/// is the collector's, the rest stay queued, and every room it took is given back, to a waiting
/// reserve first.
#[test]
fn a_batch_stops_where_its_collector_has_no_room() {
  use crate::{receiver::Took, testing::Three};

  let (tx, _rx) = bounded::<u32>(cap(2)).unwrap();
  tx.try_send(Single, 1).unwrap();
  tx.try_send(Single, 2).unwrap();
  let (probe, waker) = Probe::new();
  let mut waiting = tx.reserve(Single);
  assert!(poll_with(&mut waiting, &waker).is_pending());
  let mut collector = Cramped {
    items: Vec::new(),
    room: 1,
  };
  assert!(matches!(
    tx.shared().take(
      &Quota::up_to(8),
      &mut collector,
      &mut Granted::new(tx.shared()),
      &mut false
    ),
    Took::Items(held) if held.get() == 1
  ));
  assert_eq!(collector.items.len(), 1);
  assert_eq!(
    tx.snapshot().queued(Single),
    1,
    "the second item stays queued"
  );
  assert!(
    probe.take(),
    "the taken item's room went to the waiting reserve"
  );

  let options = Options::from_fn(|_| LaneOptions::new(cap(4)));
  let (tx, _rx) = channel::<u32, Three>(options).unwrap();
  for item in 0..3 {
    tx.try_send(Three::B, item).unwrap();
  }
  let mut collector = Cramped {
    items: Vec::new(),
    room: 2,
  };
  assert!(matches!(
    tx.shared().take(
      &Quota::up_to(8),
      &mut collector,
      &mut Granted::new(tx.shared()),
      &mut false
    ),
    Took::Items(held) if held.get() == 2
  ));
  let snapshot = tx.snapshot();
  assert_eq!(
    (snapshot.queued(Three::B), snapshot.remaining(Three::B)),
    (1, 3)
  );
}

/// The last receiver's drop wakes the reserves its close resolves before it drops any item: an
/// item whose destructor joins a producer parked on the channel lets that producer return.
#[test]
fn a_disconnect_wakes_its_waiters_before_dropping_items() {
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

  let slot: Handle = StdArc::default();
  let (tx, rx) = bounded::<Joiner>(cap(1)).unwrap();
  tx.try_send(Single, Joiner(slot.clone())).unwrap();
  let producer = {
    let tx = tx.clone();
    std::thread::spawn(move || {
      assert!(matches!(tx.reserve_blocking(Single), Err(Closed(_))));
    })
  };
  while tx.snapshot().senders_waiting(Single) == 0 {
    std::thread::yield_now();
  }
  *slot.lock().unwrap() = Some(producer);
  drop(rx);
  assert!(
    slot.lock().unwrap().is_none(),
    "the item joined the producer"
  );
}

type OtherPermit = crate::OwnedPermit<u32, Single, DefaultPolicy<Single>>;

/// A panic payload that panics, at its drop, with the next link of a chain, and the last link with
/// the permit it carries.
struct HandsOver(usize, Option<OtherPermit>);

impl Drop for HandsOver {
  fn drop(&mut self) {
    let permit = self.1.take();
    match self.0 {
      0 => std::panic::panic_any(permit),
      links => std::panic::panic_any(HandsOver(links - 1, permit)),
    }
  }
}

/// An item whose drop panics with the first link of a long chain of `HandsOver` payloads.
struct Passes(Option<OtherPermit>);

impl Drop for Passes {
  fn drop(&mut self) {
    std::panic::panic_any(HandsOver(16, self.0.take()));
  }
}

/// A drained item's panic unwinds out of the teardown to its caller, whose disposal of a payload
/// whose drop panics with a payload of its own, and so on along a long chain, goes link by link to
/// the end: the last payload, another channel's permit, is dropped, and its room is given back.
#[test]
fn a_disposal_drops_the_payload_its_payload_hands_on() {
  let (other, other_rx) = bounded::<u32>(cap(1)).unwrap();
  let mut reserve = other.reserve_owned(Single);
  let Poll::Ready(Ok(permit)) = poll_with(&mut reserve, core::task::Waker::noop()) else {
    panic!("the other channel has room");
  };
  let (tx, rx) = bounded::<Passes>(cap(1)).unwrap();
  tx.try_send(Single, Passes(Some(permit))).unwrap();
  assert_eq!(other.snapshot().remaining(Single), 0);
  // The destructor's panic, the chain's first link, unwinds out of the teardown.
  let dropped = std::panic::catch_unwind(core::panic::AssertUnwindSafe(move || drop(rx)));
  crate::wake::dispose(dropped.expect_err("the destructor's panic unwinds to the caller"));
  assert_eq!(
    other.snapshot().remaining(Single),
    1,
    "the permit's room is back"
  );
  drop(other_rx);
}

/// A batch that grants the room of every item it takes to a waiting reserve wakes every one of
/// them: the first through the waker its pass took out, the rest through the wakes left owed in
/// the line.
#[test]
fn a_batch_wakes_every_reserve_it_grants() {
  use crate::testing::Three;

  const ITEMS: usize = 12;

  let (tx, rx) = bounded::<u32>(cap(ITEMS)).unwrap();
  for item in 0..ITEMS {
    tx.try_send(Single, item as u32).unwrap();
  }
  let mut waiting: Vec<_> = (0..ITEMS)
    .map(|_| {
      let (probe, waker) = Probe::new();
      let mut reserve = tx.reserve(Single);
      assert!(poll_with(&mut reserve, &waker).is_pending());
      (probe, waker, reserve)
    })
    .collect();
  let mut batch = Vec::new();
  assert_eq!(rx.try_recv_many(&mut batch, ITEMS), Ok(ITEMS));
  for (probe, waker, reserve) in &mut waiting {
    assert!(probe.take(), "every granted reserve is woken");
    assert!(matches!(poll_with(reserve, waker), Poll::Ready(Ok(_))));
  }

  let options = Options::from_fn(|_| LaneOptions::new(cap(ITEMS / 2)));
  let (tx, rx) = channel::<u32, Three>(options).unwrap();
  for item in 0..ITEMS / 2 {
    tx.try_send(Three::B, item as u32).unwrap();
    tx.try_send(Three::C, item as u32).unwrap();
  }
  let mut waiting: Vec<_> = [Three::B, Three::C]
    .into_iter()
    .flat_map(|lane| (0..ITEMS / 2).map(move |_| lane))
    .map(|lane| {
      let (probe, waker) = Probe::new();
      let mut reserve = tx.reserve(lane);
      assert!(poll_with(&mut reserve, &waker).is_pending());
      (probe, waker, reserve)
    })
    .collect();
  let mut batch = Vec::new();
  assert_eq!(rx.try_recv_many(&mut batch, ITEMS), Ok(ITEMS));
  for (probe, waker, reserve) in &mut waiting {
    assert!(probe.take(), "every granted reserve is woken");
    assert!(matches!(poll_with(reserve, waker), Poll::Ready(Ok(_))));
  }
}

/// A collector that can make no room at all: it panics when asked, as a `Vec` at its limit does.
struct NoRoom;

impl<L: Lane> crate::receiver::Collector<u32, L> for NoRoom {
  fn room_for(&mut self, _: usize) -> usize {
    panic!("no room");
  }

  fn put(&mut self, _: crate::Received<u32, L>) {
    unreachable!("no room was made");
  }
}

/// A receive of an empty or ended lane asks its collector for no room: it answers empty, or ended.
#[test]
fn an_empty_lane_asks_its_collector_for_no_room() {
  use crate::{receiver::Took, testing::Three};

  let (tx, _rx) = bounded::<u32>(cap(1)).unwrap();
  assert!(matches!(
    tx.shared().take(
      &Quota::up_to(4),
      &mut NoRoom,
      &mut Granted::new(tx.shared()),
      &mut false
    ),
    Took::Nothing
  ));
  tx.close();
  assert!(matches!(
    tx.shared().take(
      &Quota::up_to(4),
      &mut NoRoom,
      &mut Granted::new(tx.shared()),
      &mut false
    ),
    Took::Ended
  ));

  let (tx, _rx) = channel::<u32, Three>(Options::from_fn(|_| LaneOptions::new(cap(1)))).unwrap();
  assert!(matches!(
    tx.shared().take(
      &Quota::up_to(4),
      &mut NoRoom,
      &mut Granted::new(tx.shared()),
      &mut false
    ),
    Took::Nothing
  ));
}

#[test]
fn snapshot_reads_each_lane() {
  let (tx, rx) = bounded::<u32>(cap(4)).unwrap();
  tx.try_send(Single, 1).unwrap();
  tx.try_send(Single, 2).unwrap();
  let permit = tx.try_reserve(Single).unwrap();
  let snapshot = rx.snapshot();
  assert_eq!(snapshot.queued(Single), 2);
  assert_eq!(snapshot.reserved(Single), 1);
  assert_eq!(snapshot.remaining(Single), 1);
  assert_eq!(snapshot.committed(Single), 2);
  assert_eq!(snapshot.received(Single), 0);
  assert_eq!(snapshot.senders_waiting(Single), 0);
  assert_eq!(snapshot.receivers_waiting(Single), 0);
  assert!(!snapshot.is_closed());
  drop(permit);
  rx.try_recv().unwrap();
  assert_eq!(rx.snapshot().received(Single), 1);
}

#[test]
fn a_waiting_receive_counts_on_its_lane_until_it_leaves() {
  let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
  let (probe, waker) = Probe::new();
  let mut recv = rx.recv();
  assert!(poll_with(&mut recv, &waker).is_pending());
  assert_eq!(rx.snapshot().receivers_waiting(Single), 1);
  tx.try_send(Single, 3).unwrap();
  assert!(probe.take());
  let Poll::Ready(Ok(received)) = poll_with(&mut recv, &waker) else {
    panic!("the item is there");
  };
  assert_eq!(received.into_item(), 3);
  assert_eq!(rx.snapshot().receivers_waiting(Single), 0);
  let mut recv = rx.recv();
  assert!(poll_with(&mut recv, &waker).is_pending());
  drop(recv);
  assert_eq!(rx.snapshot().receivers_waiting(Single), 0);
}

#[test]
fn a_capacity_that_cannot_be_held_is_refused() {
  assert_eq!(
    bounded::<u8>(NonZeroUsize::MAX).unwrap_err(),
    Malformed::Capacity(0)
  );
  assert_eq!(
    bounded::<[u8; 1 << 20]>(cap(usize::MAX >> 4)).unwrap_err(),
    Malformed::Capacity(0)
  );
}

/// The shared state holds no item and no lane state inline, whatever the lane count: a channel of
/// large items, or of many lanes, is built without moving them through the stack.
#[test]
fn shared_state_holds_no_item_inline() {
  type Large = [u8; 1 << 16];
  assert!(size_of::<Shared<Large, Single, DefaultPolicy<Single>>>() < size_of::<Large>());
  assert!(
    size_of::<Shared<Large, crate::testing::Three, DefaultPolicy<crate::testing::Three>>>()
      < size_of::<Large>()
  );
  assert!(
    size_of::<Shared<u8, crate::testing::Three, crate::Strict>>() < size_of::<LaneState<u8, ()>>(),
    "three lanes' states would not fit in less than one"
  );
}

mod answered;
mod close;
mod contracts;
mod differential;
#[cfg(feature = "test-util")]
mod differential_lanes;
mod handles;
mod lanes;
mod limit;
mod linearizability;
mod room;
mod routed;
mod stress;

/// Each commit notifies the next receiver in line, even while an earlier notice is outstanding: a
/// notified receive whose task is busy elsewhere holds back no other receiver.
#[test]
fn each_commit_notifies_the_next_receiver_while_one_is_outstanding() {
  let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
  let (first_probe, first_waker) = Probe::new();
  let (second_probe, second_waker) = Probe::new();
  let mut first = rx.recv();
  let mut second = rx.recv();
  assert!(poll_with(&mut first, &first_waker).is_pending());
  assert!(poll_with(&mut second, &second_waker).is_pending());
  tx.try_send(Single, 1).unwrap();
  assert!(
    first_probe.take(),
    "the first commit notifies the oldest receiver"
  );
  assert!(!second_probe.take());
  // The first receive's task is busy elsewhere, and does not poll it yet.
  tx.try_send(Single, 2).unwrap();
  assert!(
    second_probe.take(),
    "the second commit notifies the next receiver"
  );
  assert!(matches!(
    poll_with(&mut second, &second_waker),
    Poll::Ready(Ok(_))
  ));
  assert!(matches!(
    poll_with(&mut first, &first_waker),
    Poll::Ready(Ok(_))
  ));
}

/// A notified receive that is cancelled passes its notice on to the next receiver in line, even
/// while another notice is outstanding.
#[test]
fn a_cancelled_notified_receive_passes_its_notice_on_while_another_is_outstanding() {
  let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
  let probes: Vec<_> = (0..3).map(|_| Probe::new()).collect();
  let mut receives: Vec<_> = (0..3).map(|_| rx.recv()).collect();
  for (receive, (_, waker)) in receives.iter_mut().zip(&probes) {
    assert!(poll_with(receive, waker).is_pending());
  }
  tx.try_send(Single, 1).unwrap();
  tx.try_send(Single, 2).unwrap();
  assert!(
    probes[0].0.take() && probes[1].0.take(),
    "one notice per commit"
  );
  assert!(!probes[2].0.take());
  drop(receives.remove(0));
  assert!(
    probes[2].0.take(),
    "the cancelled notice passes to the third receiver"
  );
  for (receive, (_, waker)) in receives.iter_mut().zip(&probes[1..]) {
    assert!(matches!(poll_with(receive, waker), Poll::Ready(Ok(_))));
  }
}

/// The address and the length of `value`'s bytes.
fn span_of<T>(value: &T) -> (usize, usize) {
  (core::ptr::from_ref(value).addr(), size_of::<T>())
}

/// Checks that each group's bytes begin on a cache line and cover whole lines, and that no two
/// groups share a line.
fn assert_groups_share_no_line(groups: &[(&str, (usize, usize))]) {
  let line = align_of::<CachePadded<u8>>();
  // The lines that a group's bytes touch, first and last.
  let lines = |(start, len): (usize, usize)| (start / line, (start + len - 1) / line);
  for &(name, (start, len)) in groups {
    let (first, last) = lines((start, len));
    assert!(
      first * line == start && (last + 1) * line == start + len,
      "{name} does not sit on cache lines of its own: {len} bytes at {start}, lines of {line}"
    );
  }
  for (index, (name, span)) in groups.iter().enumerate() {
    let (first, last) = lines(*span);
    for (other, other_span) in &groups[index + 1..] {
      let (other_first, other_last) = lines(*other_span);
      assert!(
        last < other_first || other_last < first,
        "{name} and {other} share a cache line"
      );
    }
  }
}

/// Each group of a lane's state that moves together sits on cache lines of its own: the room's,
/// `taken`, the reserve line and its counts, the arrivals line and its count, and the fixed
/// fields. Each group's bytes begin on a line and cover whole lines, and no two groups share one.
/// The ring's own lines are the ring's, and are not read here.
#[test]
fn the_lanes_groups_share_no_line() {
  let (tx, _rx) = bounded::<u32>(cap(4)).unwrap();
  let state = tx.shared().lane_at(0);
  let [reserve_line, reserve_counts] = state.reserves.spans();
  let [arrivals_line, arrivals_count] = state.arrivals.spans();
  assert_groups_share_no_line(&[
    ("the room", span_of(&state.grants)),
    ("`taken`", span_of(&state.taken)),
    ("the reserve line", reserve_line),
    ("the reserve line's counts", reserve_counts),
    ("the arrivals line", arrivals_line),
    ("the arrivals line's count", arrivals_count),
    ("the fixed fields", span_of(&state.fixed)),
  ]);
}

/// Each group of `Shared` that moves together sits on cache lines of its own: the fixed fields
/// that sends read, the choice lock (for two lanes or more), the handle counts and close flags,
/// and the closers line. `Shared` is aligned to a cache line, so the `Arc`'s own counts sit on a
/// line ahead of it too.
#[test]
fn the_shared_groups_share_no_line() {
  use crate::testing::Three;

  let line = align_of::<CachePadded<u8>>();
  assert!(
    align_of::<Shared<u32, Single, DefaultPolicy<Single>>>() >= line,
    "one-lane `Shared` is aligned to a cache line so `Arc` counts sit ahead of it"
  );
  assert!(
    align_of::<Shared<u32, Three, DefaultPolicy<Three>>>() >= line,
    "multi-lane `Shared` is aligned to a cache line so `Arc` counts sit ahead of it"
  );

  let (tx, _rx) = bounded::<u32>(cap(4)).unwrap();
  let shared = tx.shared();
  assert!(shared.fixed.choice.is_none(), "one lane has no choice lock");
  assert_groups_share_no_line(&[
    ("the fixed fields", span_of(&shared.fixed)),
    ("the handles", span_of(&shared.handles)),
    ("the closers line", span_of(&shared.closers)),
  ]);

  let options = Options::from_fn(|_| LaneOptions::new(cap(4)));
  let (tx, _rx) = channel::<u32, Three>(options).unwrap();
  let shared = tx.shared();
  let [choice] = shared
    .fixed
    .choice
    .as_deref()
    .expect("several lanes hold a choice lock");
  assert_groups_share_no_line(&[
    ("the fixed fields", span_of(&shared.fixed)),
    ("the choice lock", span_of(choice)),
    ("the handles", span_of(&shared.handles)),
    ("the closers line", span_of(&shared.closers)),
  ]);
}

/// Runs `commit` on another thread while the arrivals line of `tx`'s lane is held, and answers
/// whether it returned while the lock was still held, within a watchdog of 5 seconds. The lock is
/// let go before the answer, so that a commit that did wait for it ends, and the law that asks
/// fails by its own assertion.
fn commits_beside_the_held_line(tx: &Sender<u32>, commit: impl FnOnce() + Send + 'static) -> bool {
  use std::time::{Duration, Instant};

  let held = tx.shared().lane_at(0).arrivals.hold();
  let committing = std::thread::spawn(commit);
  let deadline = Instant::now() + Duration::from_secs(5);
  while !committing.is_finished() && Instant::now() < deadline {
    std::thread::sleep(Duration::from_millis(1));
  }
  let returned = committing.is_finished();
  drop(held);
  committing.join().unwrap();
  returned
}

/// A commit beside a receive that holds its notice takes no lock: the notice took the receive's
/// place out of the count of places queued. Capacity 2: a receive joins its line, and a first
/// commit notifies it. A second commit, made while the line's lock is held, returns at once.
#[cfg_attr(miri, ignore = "real threads and a timeout")]
#[test]
fn a_commit_beside_a_receive_that_holds_its_notice_takes_no_lock() {
  let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
  let (probe, waker) = Probe::new();
  let mut recv = rx.recv();
  assert!(poll_with(&mut recv, &waker).is_pending());
  tx.try_send(Single, 1).unwrap();
  assert!(probe.take(), "the first commit notified the receive");
  let other = tx.clone();
  assert!(
    commits_beside_the_held_line(&tx, move || other.try_send(Single, 2).unwrap()),
    "a commit beside a receive that holds its notice waited for the line's lock"
  );
}

/// A commit after a waiting receive left its line takes no lock: the leave stored the count of
/// places queued again. A receive joins its line and is dropped; then a commit, made while the
/// line's lock is held, returns at once.
#[cfg_attr(miri, ignore = "real threads and a timeout")]
#[test]
fn a_commit_after_a_waiting_receive_left_takes_no_lock() {
  let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
  let (_, waker) = Probe::new();
  let mut recv = rx.recv();
  assert!(poll_with(&mut recv, &waker).is_pending());
  drop(recv);
  let other = tx.clone();
  assert!(
    commits_beside_the_held_line(&tx, move || other.try_send(Single, 1).unwrap()),
    "a commit after a waiting receive left waited for the line's lock"
  );
}

/// A notified receive that finds nothing waits in line again: a later poll reads its place, leaves,
/// and joins again. Capacity 2: R is polled and joins; a commit notifies R; the test's own
/// `try_recv` takes that item. R, polled again under the same waker, is `Pending`; a second commit
/// wakes R's waker again, and R, polled, takes its item.
#[test]
fn a_notified_receive_that_finds_nothing_waits_in_line_again() {
  let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
  let (probe, waker) = Probe::new();
  let mut recv = rx.recv();
  assert!(poll_with(&mut recv, &waker).is_pending());
  tx.try_send(Single, 1).unwrap();
  assert!(probe.take(), "the commit notified R");
  assert_eq!(
    rx.try_recv().unwrap().map(|received| received.into_item()),
    Some(1)
  );
  assert!(
    poll_with(&mut recv, &waker).is_pending(),
    "R finds nothing, and waits"
  );
  tx.try_send(Single, 2).unwrap();
  assert!(
    probe.take(),
    "a notified receive that found nothing is not in line again: the second commit woke nobody"
  );
  assert!(matches!(
    poll_with(&mut recv, &waker),
    Poll::Ready(Ok(received)) if *received.item() == 2
  ));
}

/// A receive polled again under another waker is woken by it: a later poll puts the new waker in
/// its place. R is polled under a first waker and joins; polled again under a second, it is
/// `Pending`; a commit wakes the second, and not the first.
#[test]
fn a_receive_polled_again_under_another_waker_is_woken_by_it() {
  let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
  let (first_probe, first_waker) = Probe::new();
  let (second_probe, second_waker) = Probe::new();
  let mut recv = rx.recv();
  assert!(poll_with(&mut recv, &first_waker).is_pending());
  assert!(poll_with(&mut recv, &second_waker).is_pending());
  tx.try_send(Single, 1).unwrap();
  assert!(
    second_probe.take(),
    "the commit did not wake the waker of the receive's last poll"
  );
  assert!(
    !first_probe.take(),
    "the commit woke a waker that the receive's last poll replaced"
  );
  assert!(matches!(
    poll_with(&mut recv, &second_waker),
    Poll::Ready(Ok(_))
  ));
}

/// A receive of one lane sleeps with no identity: its place's state is its notice. On a thread of
/// its own, a receive sleeps and leaves on `bounded`, and under a quota of one lane of three: no
/// identity is allocated on that thread.
#[cfg(not(loom))]
#[test]
fn a_receive_of_one_lane_sleeps_with_no_identity() {
  use crate::{arrivals::pool, testing::Three};

  let allocated = std::thread::spawn(|| {
    let (_one_tx, one_rx) = bounded::<u32>(cap(1)).unwrap();
    let (_, waker) = Probe::new();
    let mut recv = one_rx.recv();
    assert!(poll_with(&mut recv, &waker).is_pending());
    drop(recv);

    let options = Options::from_fn(|_| LaneOptions::new(cap(1)));
    let (_three_tx, three_rx) = channel::<u32, Three>(options).unwrap();
    let mut batch = Vec::new();
    let mut recv = three_rx.recv_many(&mut batch, Quota::up_to(1).lanes(Three::B..=Three::B));
    assert!(poll_with(&mut recv, &waker).is_pending());
    drop(recv);
    pool::allocated()
  })
  .join()
  .unwrap();
  assert_eq!(allocated, 0, "a receive of one lane took an identity");
}
