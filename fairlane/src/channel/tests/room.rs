//! Laws of a lane's room: `granted − received`, the grant word on the sending side and the
//! received count on the receiving side, and the reserve line between them.
//!
//! Beside them, the laws of a batch that unwinds after its first item: it wakes what its return
//! would, in the same order, the chain before the reserves its passes granted, and no more.

use core::{
  panic::AssertUnwindSafe,
  sync::atomic::{AtomicBool, Ordering},
};
use std::panic::catch_unwind;

use super::*;
use crate::{LaneView, Policy, Received, testing::Three};

/// Capacity 1: one take is granted, and a second reads `Full` while the first permit is out; and
/// again with an item queued in the permit's place.
#[test]
fn a_lane_of_one_never_holds_two_units() {
  let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
  let permit = tx.try_reserve(Single).unwrap();
  assert!(
    matches!(tx.try_reserve(Single), Err(TryReserveError::Full)),
    "a lane of capacity 1 held two units: a permit, and a second one"
  );
  drop(permit);
  tx.try_send(Single, 1).unwrap();
  assert!(
    matches!(tx.try_reserve(Single), Err(TryReserveError::Full)),
    "a lane of capacity 1 held two units: an item, and a permit"
  );
  drop(rx);
}

/// A lane filled to its capacity, then emptied by receives: its take's cache of the limit still
/// reads full, and the take looks past it, at the truth.
#[test]
fn a_take_looks_past_a_cache_that_reads_full() {
  let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
  tx.try_send(Single, 1).unwrap();
  tx.try_send(Single, 2).unwrap();
  assert!(
    matches!(tx.try_reserve(Single), Err(TryReserveError::Full)),
    "the lane is full"
  );
  assert!(rx.try_recv().unwrap().is_some());
  assert!(rx.try_recv().unwrap().is_some());
  assert!(
    tx.try_reserve(Single).is_ok(),
    "a take answered `Full` from a cache that read full, of a lane emptied since"
  );
}

/// A blocking door whose cache of the limit reads full watches the pop that frees a share of the
/// lane past the units out: the grant word's `granted`, less the capacity, plus the share, less
/// one. The share is an eighth of the capacity, and one where that is less. For capacities 1, 8,
/// 64 and 1024: on a full lane, where the cache's limit is the word's count; and once a receive's
/// pass has granted a reserve in line, which adds a unit to the word and leaves the cache behind.
#[test]
fn the_edge_watches_the_pop_that_frees_a_share() {
  for (capacity, share) in [(1_u64, 1_u64), (8, 1), (64, 8), (1024, 128)] {
    let (tx, rx) = bounded::<u64>(cap(capacity as usize)).unwrap();
    for item in 0..capacity {
      tx.try_send(Single, item).unwrap();
    }
    let state = tx.shared().lane_at(0);
    assert_eq!(
      state.edge(),
      Some(share - 1),
      "capacity {capacity}: a full lane's door watched another pop than the one that frees a \
       share"
    );
    let (probe, waker) = Probe::new();
    let mut waiting = tx.reserve(Single);
    assert!(
      poll_with(&mut waiting, &waker).is_pending(),
      "capacity {capacity}: the lane is full"
    );
    assert_eq!(
      rx.try_recv().unwrap().map(|received| received.into_item()),
      Some(0)
    );
    assert!(
      probe.take(),
      "capacity {capacity}: the receive's pass granted the reserve"
    );
    assert_eq!(
      state.edge(),
      Some(share),
      "capacity {capacity}: a door watched the pop that frees a share past its cache's limit, \
       which a grant had left behind the word"
    );
  }
}

/// Capacity 1 with one item queued. A and B reserve; a receive grants A; A's future is dropped
/// before it collects, and its grant passes on to B, the last in line; B collects and sends; a
/// receive takes that item. The pass on emptied the line, so `WAITING` is clear: a take succeeds.
#[test]
fn waiting_is_cleared_where_a_passed_on_grant_empties_the_line() {
  let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
  tx.try_send(Single, 0).unwrap();
  let (_, a_waker) = Probe::new();
  let (b_probe, b_waker) = Probe::new();
  let mut a = tx.reserve(Single);
  let mut b = tx.reserve(Single);
  assert!(poll_with(&mut a, &a_waker).is_pending());
  assert!(poll_with(&mut b, &b_waker).is_pending());
  assert!(rx.try_recv().unwrap().is_some(), "a receive grants A");
  drop(a);
  assert!(b_probe.take(), "A's grant passed on to B");
  let Poll::Ready(Ok(permit)) = poll_with(&mut b, &b_waker) else {
    panic!("B holds the unit");
  };
  permit.send(1).unwrap();
  assert!(rx.try_recv().unwrap().is_some());
  assert!(
    tx.try_reserve(Single).is_ok(),
    "`WAITING` stood after a grant passed on emptied the line"
  );
}

/// Capacity 1 with one item queued. A reserves; a receive grants A, the last in line; A collects
/// and sends; a receive takes that item. The pass's last grant emptied the line, so `WAITING` is
/// clear: a take succeeds.
#[test]
fn waiting_is_cleared_where_a_pass_grants_the_last_in_line() {
  let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
  tx.try_send(Single, 0).unwrap();
  let (probe, waker) = Probe::new();
  let mut a = tx.reserve(Single);
  assert!(poll_with(&mut a, &waker).is_pending());
  assert!(rx.try_recv().unwrap().is_some());
  assert!(probe.take(), "the receive's pass granted A");
  let Poll::Ready(Ok(permit)) = poll_with(&mut a, &waker) else {
    panic!("A holds the unit");
  };
  permit.send(1).unwrap();
  assert!(rx.try_recv().unwrap().is_some());
  assert!(
    tx.try_reserve(Single).is_ok(),
    "`WAITING` stood after a pass granted the last in line"
  );
}

/// Capacity 2 with two items queued, and one reserve in line. A batch takes both, and returns: its
/// pass granted the reserve one unit, and that grant, of the last place queued, cleared `WAITING`.
/// The other unit is free: a take succeeds, and the reserve, polled, holds its unit beside the
/// take's permit.
#[test]
fn a_unit_beyond_the_line_is_free_once_its_batch_returns() {
  let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
  tx.try_send(Single, 1).unwrap();
  tx.try_send(Single, 2).unwrap();
  let (probe, waker) = Probe::new();
  let mut waiting = tx.reserve(Single);
  assert!(
    poll_with(&mut waiting, &waker).is_pending(),
    "the lane is full"
  );
  let mut batch = Vec::new();
  assert_eq!(rx.try_recv_many(&mut batch, 2), Ok(2));
  assert!(probe.take(), "the batch's pass granted the reserve");
  let free = tx.try_reserve(Single);
  assert!(
    free.is_ok(),
    "`WAITING` stood after the batch returned, beside the unit its pass did not grant"
  );
  assert!(
    matches!(poll_with(&mut waiting, &waker), Poll::Ready(Ok(_))),
    "the reserve holds its unit"
  );
}

/// Capacity 1 with one item queued, and one reserve in line. A receive takes the item, and its
/// pass grants the reserve. Before the reserve collects, a take reads `Full`: the unit that came
/// back is the reserve's, and the grant word says so.
#[test]
fn a_grant_is_a_take() {
  let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
  tx.try_send(Single, 0).unwrap();
  let (probe, waker) = Probe::new();
  let mut waiting = tx.reserve(Single);
  assert!(poll_with(&mut waiting, &waker).is_pending());
  assert!(rx.try_recv().unwrap().is_some());
  assert!(probe.take(), "the receive's pass granted the reserve");
  assert!(
    matches!(tx.try_reserve(Single), Err(TryReserveError::Full)),
    "a grant added no unit: the unit granted read free"
  );
  assert!(matches!(
    poll_with(&mut waiting, &waker),
    Poll::Ready(Ok(_))
  ));
}

/// A single receive of a channel of one lane runs the pass that its item's room owes. Capacity 1,
/// one item queued, and a reserve in line: `try_recv` takes the item, and the reserve is woken and
/// holds its unit. Then the same through `recv`, polled once by hand.
#[test]
fn a_single_receive_of_one_lane_wakes_the_reserve_it_grants() {
  let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
  tx.try_send(Single, 1).unwrap();
  let (probe, waker) = Probe::new();
  let mut first = tx.reserve(Single);
  assert!(
    poll_with(&mut first, &waker).is_pending(),
    "the lane is full"
  );
  assert!(rx.try_recv().unwrap().is_some());
  assert!(
    probe.take(),
    "a single receive ran no pass: the reserve sleeps beside its item's room"
  );
  let Poll::Ready(Ok(permit)) = poll_with(&mut first, &waker) else {
    panic!("the reserve holds its unit");
  };
  permit.send(2).unwrap();

  let mut second = tx.reserve(Single);
  assert!(
    poll_with(&mut second, &waker).is_pending(),
    "the lane is full"
  );
  let (_, receiving) = Probe::new();
  assert!(matches!(
    poll_with(&mut rx.recv(), &receiving),
    Poll::Ready(Ok(_))
  ));
  assert!(
    probe.take(),
    "a single receive ran no pass: the reserve sleeps beside its item's room"
  );
  assert!(
    matches!(poll_with(&mut second, &waker), Poll::Ready(Ok(_))),
    "the reserve holds its unit"
  );
}

/// The default policy, three lanes of capacity 1, an item in B and in C. A receive takes B's, and
/// C's oldest item is popped ahead to read its stamp: it is not taken, and it keeps its room. A
/// take of C reads `Full`, and C reads one item queued and no room.
#[test]
fn an_item_looked_ahead_keeps_its_room() {
  let options = Options::from_fn(|_| LaneOptions::new(cap(1)));
  let (tx, rx) = channel::<u32, Three>(options).unwrap();
  tx.try_send(Three::B, 1).unwrap();
  tx.try_send(Three::C, 2).unwrap();
  assert_eq!(
    rx.try_recv().unwrap().map(|received| received.lane()),
    Some(Three::B),
    "and C's item is in the lookahead"
  );
  assert!(
    matches!(tx.try_reserve(Three::C), Err(TryReserveError::Full)),
    "an item looked ahead gave its room back"
  );
  let snapshot = tx.snapshot();
  assert_eq!(
    (snapshot.queued(Three::C), snapshot.remaining(Three::C)),
    (1, 0)
  );
}

/// A policy whose `owed` panics while armed.
#[derive(Default)]
struct Panicky {
  armed: AtomicBool,
}

impl Policy<Three> for Panicky {
  type Stamp = ();

  fn stamp(&self) {}

  fn owed(&self, _: &LaneView<Three, ()>) -> Option<Three> {
    if self.armed.load(Ordering::SeqCst) {
      panic!("a policy that panics");
    }
    None
  }
}

/// Lane A express and full, with a reserve in its line; an item in B and in C; a policy that
/// panics when it is asked. A batch of three takes A's item, and the policy panics at its second
/// choice. The batch holds A's item, and the pass that A's room owed ran on the unwind: the reserve
/// was woken, and holds its unit.
#[test]
fn a_receive_that_unwinds_runs_its_passes() {
  let options = Options::from_fn(|lane| match lane {
    Three::A => LaneOptions::new(cap(1)).with_express(true),
    Three::B | Three::C => LaneOptions::new(cap(1)),
  });
  let (tx, rx) = channel_with::<u32, Three, Panicky>(options, Panicky::default()).unwrap();
  tx.try_send(Three::A, 0).unwrap();
  tx.try_send(Three::B, 1).unwrap();
  tx.try_send(Three::C, 2).unwrap();
  let (probe, waker) = Probe::new();
  let mut waiting = tx.reserve(Three::A);
  assert!(poll_with(&mut waiting, &waker).is_pending(), "A is full");

  rx.policy().armed.store(true, Ordering::SeqCst);
  let mut batch = Vec::new();
  let unwound = catch_unwind(AssertUnwindSafe(|| rx.try_recv_many(&mut batch, 3)));
  rx.policy().armed.store(false, Ordering::SeqCst);
  assert!(unwound.is_err(), "the policy panicked at the second choice");
  let lanes: Vec<Three> = batch.iter().map(Received::lane).collect();
  assert_eq!(lanes, [Three::A], "the batch holds A's item");
  assert!(
    probe.take(),
    "a receive that unwound ran no pass: the reserve sleeps beside A's room"
  );
  assert!(
    matches!(poll_with(&mut waiting, &waker), Poll::Ready(Ok(_))),
    "the reserve holds its unit"
  );
}

/// A reserve's waker that reads, at its first wake, whether a receive's waker has run before it.
/// The read is made inside the wake, where the chain must have run already. A panic there would be
/// caught, and disposed of on the receive's unwind, so the waker keeps what it read, for the law to
/// assert.
struct ChainedFirst {
  /// The probe of the receive that the chain wakes.
  receive: StdArc<Probe>,
  /// Set at the first wake.
  woken: AtomicBool,
  /// What the first wake read: whether the receive's waker had run.
  chained: AtomicBool,
}

impl std::task::Wake for ChainedFirst {
  fn wake(self: StdArc<Self>) {
    self.wake_by_ref();
  }

  fn wake_by_ref(self: &StdArc<Self>) {
    if !self.woken.swap(true, Ordering::SeqCst) {
      self.chained.store(self.receive.take(), Ordering::SeqCst);
    }
  }
}

/// Lane A express and full, with a reserve in its line; two receives of lane B alone, the older
/// notified by B's commit and the younger asleep; an item in C; a policy that panics when it is
/// asked. `batch` takes A's item, by express, and the policy panics at its second choice, between
/// B and C. From its first item the batch owes the chain, and its guard runs it on the unwind: the
/// chain wakes the younger receive of B, for B's item, before the reserve that A's pass granted is
/// woken. So the reserve's waker reads that receive woken, and the reserve holds its unit.
fn unwind_a_partial_batch<R>(batch: impl FnOnce(&Receiver<u32, Three, Panicky>) -> R) {
  let options = Options::from_fn(|lane| match lane {
    Three::A => LaneOptions::new(cap(1)).with_express(true),
    Three::B | Three::C => LaneOptions::new(cap(1)),
  });
  let (tx, rx) = channel_with::<u32, Three, Panicky>(options, Panicky::default()).unwrap();
  let only_b = || Quota::up_to(1).lanes(Three::B..=Three::B);
  let (older_probe, older_waker) = Probe::new();
  let (younger_probe, younger_waker) = Probe::new();
  let (mut older_batch, mut younger_batch) = (Vec::new(), Vec::new());
  let mut older = rx.recv_many(&mut older_batch, only_b());
  let mut younger = rx.recv_many(&mut younger_batch, only_b());
  assert!(poll_with(&mut older, &older_waker).is_pending());
  assert!(poll_with(&mut younger, &younger_waker).is_pending());
  tx.try_send(Three::B, 1).unwrap();
  assert!(
    older_probe.take(),
    "B's commit notified the older receive of B"
  );
  tx.try_send(Three::A, 0).unwrap();
  tx.try_send(Three::C, 2).unwrap();
  assert!(!younger_probe.take(), "the younger receive of B sleeps");
  let watch = StdArc::new(ChainedFirst {
    receive: younger_probe,
    woken: AtomicBool::new(false),
    chained: AtomicBool::new(false),
  });
  let watching = std::task::Waker::from(watch.clone());
  let mut reserve = tx.reserve(Three::A);
  assert!(poll_with(&mut reserve, &watching).is_pending(), "A is full");

  rx.policy().armed.store(true, Ordering::SeqCst);
  let unwound = catch_unwind(AssertUnwindSafe(|| batch(&rx)));
  rx.policy().armed.store(false, Ordering::SeqCst);
  assert!(unwound.is_err(), "the policy panicked at the second choice");
  assert!(
    watch.woken.load(Ordering::SeqCst),
    "A's pass granted the reserve, and woke it"
  );
  assert!(
    watch.chained.load(Ordering::SeqCst),
    "the reserve's waker ran before the chain woke the younger receive of B"
  );
  assert!(
    matches!(poll_with(&mut reserve, &watching), Poll::Ready(Ok(_))),
    "the reserve holds its unit"
  );
}

/// [`unwind_a_partial_batch`], by `try_recv_many`: its guard chains before the `Granted` wakes.
#[test]
fn a_partial_batch_that_unwinds_chains_before_its_grants_wake() {
  let mut batch = Vec::new();
  unwind_a_partial_batch(|rx| rx.try_recv_many(&mut batch, 3));
  let lanes: Vec<Three> = batch.iter().map(Received::lane).collect();
  assert_eq!(lanes, [Three::A], "the batch holds A's item");
}

/// [`unwind_a_partial_batch`], by an awaited batch at its first poll, which unwinds where it has
/// spent no notification: its guard chains, for the item its take took, before the `Granted` wakes.
#[test]
fn an_awaited_partial_batch_that_unwinds_chains_before_its_grants_wake() {
  let (_, waker) = Probe::new();
  let mut batch = Vec::new();
  unwind_a_partial_batch(|rx| poll_with(&mut rx.recv_many(&mut batch, 3), &waker));
  let lanes: Vec<Three> = batch.iter().map(Received::lane).collect();
  assert_eq!(lanes, [Three::A], "the batch holds A's item");
}

/// A partial batch that unwinds spends its notice, as its return would: the item it leaves wakes
/// one receive. Lane A express; a batch of every lane, then two receives of lane B alone, each
/// asleep; an item in each lane. B's commit comes first and notifies the batch, the oldest in B's
/// line; A's commit and C's then find it holding a notice already. The batch takes A's item, by
/// express, and the policy panics at its second choice, between B and C. Both receives of B are
/// held unpolled through the unwind: the batch's chain wakes the older for B's item, and nothing
/// wakes the younger. Every item still reaches a receive: the batch keeps A's, the older takes
/// B's, and the batch, polled again, takes C's.
#[test]
fn a_partial_batch_that_unwinds_spends_its_notice() {
  let options = Options::from_fn(|lane| match lane {
    Three::A => LaneOptions::new(cap(1)).with_express(true),
    Three::B | Three::C => LaneOptions::new(cap(1)),
  });
  let (tx, rx) = channel_with::<u32, Three, Panicky>(options, Panicky::default()).unwrap();
  let only_b = || Quota::up_to(1).lanes(Three::B..=Three::B);
  let (batch_probe, batch_waker) = Probe::new();
  let (older_probe, older_waker) = Probe::new();
  let (younger_probe, younger_waker) = Probe::new();
  let (mut batch, mut older_batch, mut younger_batch) = (Vec::new(), Vec::new(), Vec::new());
  let mut batched = rx.recv_many(&mut batch, 3);
  let mut older = rx.recv_many(&mut older_batch, only_b());
  let mut younger = rx.recv_many(&mut younger_batch, only_b());
  assert!(poll_with(&mut batched, &batch_waker).is_pending());
  assert!(poll_with(&mut older, &older_waker).is_pending());
  assert!(poll_with(&mut younger, &younger_waker).is_pending());
  tx.try_send(Three::B, 1).unwrap();
  assert!(batch_probe.take(), "B's commit notified the batch");
  tx.try_send(Three::A, 0).unwrap();
  tx.try_send(Three::C, 2).unwrap();
  assert!(!older_probe.take(), "the older receive of B sleeps");
  assert!(!younger_probe.take(), "the younger receive of B sleeps");

  rx.policy().armed.store(true, Ordering::SeqCst);
  let unwound = catch_unwind(AssertUnwindSafe(|| poll_with(&mut batched, &batch_waker)));
  rx.policy().armed.store(false, Ordering::SeqCst);
  assert!(unwound.is_err(), "the policy panicked at the second choice");
  assert_eq!(
    (older_probe.take(), younger_probe.take()),
    (true, false),
    "only the older receive of B is woken, for B's one item"
  );

  assert!(matches!(
    poll_with(&mut older, &older_waker),
    Poll::Ready(Ok(held)) if held.get() == 1
  ));
  assert!(matches!(
    poll_with(&mut batched, &batch_waker),
    Poll::Ready(Ok(held)) if held.get() == 1
  ));
  assert!(
    poll_with(&mut younger, &younger_waker).is_pending(),
    "no item is left for the younger receive of B"
  );
  drop((batched, older, younger));
  let lanes: Vec<Three> = batch.iter().map(Received::lane).collect();
  assert_eq!(
    lanes,
    [Three::A, Three::C],
    "the batch holds A's item, and then C's"
  );
  let lanes: Vec<Three> = older_batch.iter().map(Received::lane).collect();
  assert_eq!(lanes, [Three::B], "the older receive of B holds B's item");
  assert!(younger_batch.is_empty());
}
