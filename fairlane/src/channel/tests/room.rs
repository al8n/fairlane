//! Laws of a lane's room: `granted − received`, the grant word on the sending side and the
//! received count on the receiving side, and the reserve line between them.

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
