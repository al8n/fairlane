//! Laws of the doors with a limit: each answers what its door answers, or `Timeout`, and a wait
//! that gives up leaves nothing behind it.
//!
//! The awaited doors are polled by hand, with a `Probe` waker and a scripted limit. The blocking
//! doors run through their private `_parked` forms with a scripted deadline, which never sleeps. A
//! look is a poll of the limit, or a look at the deadline.

use core::{
  cell::{Cell, RefCell},
  future::Future,
  panic::AssertUnwindSafe,
  pin::{Pin, pin},
  sync::atomic::{AtomicBool, Ordering::SeqCst},
  task::{Context, Waker},
  time::Duration,
};
use std::{panic::catch_unwind, time::Instant};

use super::*;
use crate::{
  LaneOptions, LaneView, Options, Policy, Received, RecvManyTimeoutError, RecvTimeoutError,
  ReserveTimeoutError, Routed, SendTimeoutError, channel_with,
  testing::{Scripted, Tally, Three},
};

/// A limit the test completes by hand, as a timer fires: it keeps the waker of its last poll, and
/// `fire` wakes it.
#[derive(Default)]
struct Manual {
  fired: Cell<bool>,
  polls: Cell<usize>,
  waker: RefCell<Option<Waker>>,
}

impl Manual {
  fn fire(&self) {
    self.fired.set(true);
    let waker = self.waker.borrow_mut().take();
    if let Some(waker) = waker {
      waker.wake();
    }
  }
}

impl Future for &Manual {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    self.polls.set(self.polls.get() + 1);
    if self.fired.get() {
      return Poll::Ready(());
    }
    *self.waker.borrow_mut() = Some(cx.waker().clone());
    Poll::Pending
  }
}

/// A limit that never comes, and puts a context of no task in place of the one it is polled with.
struct Swaps;

impl Future for Swaps {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    *cx = Context::from_waker(Waker::noop());
    Poll::Pending
  }
}

/// A limit's output whose drop panics.
struct PanicsOnDrop;

impl Drop for PanicsOnDrop {
  fn drop(&mut self) {
    panic!("the limit's output panics as it is dropped");
  }
}

/// A limit that answers `Ready(PanicsOnDrop)` at its second poll, and `Pending` at every other. It
/// counts its polls.
struct Bomb<'a> {
  polls: &'a Cell<usize>,
}

impl Future for Bomb<'_> {
  type Output = PanicsOnDrop;

  fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<PanicsOnDrop> {
    let polls = self.polls.get() + 1;
    self.polls.set(polls);
    if polls == 2 {
      Poll::Ready(PanicsOnDrop)
    } else {
      Poll::Pending
    }
  }
}

/// A routed message whose `lane` sleeps for the time it holds.
struct Slow(Duration);

impl Routed for Slow {
  type Lane = Single;

  fn lane(&self) -> Single {
    std::thread::sleep(self.0);
    Single
  }
}

/// A policy of three lanes whose `owed` panics while armed.
struct OwedPanics(AtomicBool);

impl Policy<Three> for OwedPanics {
  type Stamp = ();

  fn stamp(&self) {}

  fn owed(&self, _: &LaneView<Three, ()>) -> Option<Three> {
    if self.0.load(SeqCst) {
      panic!("a policy that panics");
    }
    None
  }
}

/// What the items of a test count: their drops, and the readings of their lanes.
#[derive(Default)]
struct Counts {
  drops: Cell<usize>,
  lanes: Cell<usize>,
}

/// An item with a serial, on a channel of one lane: it counts its drops, and, as a routed
/// message, the readings of its lane.
struct Job<'a> {
  serial: usize,
  counts: &'a Counts,
}

impl<'a> Job<'a> {
  fn new(serial: usize, counts: &'a Counts) -> Self {
    Self { serial, counts }
  }
}

impl Drop for Job<'_> {
  fn drop(&mut self) {
    self.counts.drops.set(self.counts.drops.get() + 1);
  }
}

impl Routed for Job<'_> {
  type Lane = Single;

  fn lane(&self) -> Single {
    self.counts.lanes.set(self.counts.lanes.get() + 1);
    Single
  }
}

/// A sendable routed message of one lane, for blocking tests across threads.
#[derive(Debug, PartialEq, Eq)]
struct Parcel(u32);

impl Routed for Parcel {
  type Lane = Single;

  fn lane(&self) -> Single {
    Single
  }
}

/// An item with no `Debug`.
struct Opaque;

/// With room, or an item, a door with a limit answers at once: its door's success value, with
/// no look at the limit and no line joined. Each of the five doors, awaited.
#[test]
fn a_door_with_room_or_an_item_answers_at_once_awaited() {
  let tally = Tally::default();
  let counts = Counts::default();
  let (tx, rx) = bounded::<Job<'_>>(cap(4)).unwrap();
  let (_, waker) = Probe::new();

  let mut reserve = tx.reserve_until(Single, Scripted::never(&tally));
  assert!(matches!(
    poll_with(&mut reserve, &waker),
    Poll::Ready(Ok(_))
  ));
  drop(reserve);
  let mut send = tx.send_until(Single, Job::new(1, &counts), Scripted::never(&tally));
  assert!(matches!(poll_with(&mut send, &waker), Poll::Ready(Ok(()))));
  drop(send);
  let mut route = tx.route_until(Job::new(2, &counts), Scripted::never(&tally));
  assert!(matches!(poll_with(&mut route, &waker), Poll::Ready(Ok(()))));
  drop(route);
  assert_eq!(
    counts.lanes.get(),
    1,
    "the route read its message's lane once"
  );

  let mut recv = rx.recv_until(Scripted::never(&tally));
  assert!(matches!(
    poll_with(&mut recv, &waker),
    Poll::Ready(Ok(ref received)) if received.item().serial == 1
  ));
  drop(recv);
  let mut into = Vec::new();
  let mut recv_many = rx.recv_many_until(&mut into, 4, Scripted::never(&tally));
  assert!(matches!(
    poll_with(&mut recv_many, &waker),
    Poll::Ready(Ok(held)) if held.get() == 1
  ));
  drop(recv_many);
  assert_eq!(into.len(), 1);

  assert_eq!(tally.looks.get(), 0, "no limit was looked at");
  let snapshot = tx.snapshot();
  assert_eq!(snapshot.senders_waiting(Single), 0);
  assert_eq!(snapshot.receivers_waiting(Single), 0);
}

/// A limit that has come already joins no line. On a full lane, and on an empty channel,
/// each door answers `Timeout` after exactly one look, and no wait is counted at that look or
/// after it.
#[test]
fn a_limit_that_has_come_joins_no_line_awaited() {
  let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
  tx.try_send(Single, 0).unwrap();
  let (_, waker) = Probe::new();
  let seen = Cell::new(None);
  let senders = || seen.set(Some(tx.snapshot().senders_waiting(Single)));
  let receivers = || seen.set(Some(rx.snapshot().receivers_waiting(Single)));

  {
    let tally = Tally::default();
    let mut door = tx.reserve_until(Single, Scripted::with(&tally, 1, 1, senders));
    assert!(matches!(
      poll_with(&mut door, &waker),
      Poll::Ready(Err(ReserveTimeoutError::Timeout))
    ));
    drop(door);
    assert_eq!(tally.looks.get(), 1);
    assert_eq!(seen.take(), Some(0), "no reserve was in line at the look");
  }
  {
    let tally = Tally::default();
    let mut door = tx.send_until(Single, 1, Scripted::with(&tally, 1, 1, senders));
    assert!(matches!(
      poll_with(&mut door, &waker),
      Poll::Ready(Err(SendTimeoutError::Timeout(1)))
    ));
    drop(door);
    assert_eq!(tally.looks.get(), 1);
    assert_eq!(seen.take(), Some(0), "no send was in line at the look");
  }
  assert_eq!(tx.snapshot().senders_waiting(Single), 0);

  assert_eq!(
    rx.try_recv().unwrap().map(|received| received.into_item()),
    Some(0)
  );
  {
    let tally = Tally::default();
    let mut door = rx.recv_until(Scripted::with(&tally, 1, 1, receivers));
    assert!(matches!(
      poll_with(&mut door, &waker),
      Poll::Ready(Err(RecvTimeoutError::Timeout))
    ));
    drop(door);
    assert_eq!(tally.looks.get(), 1);
    assert_eq!(seen.take(), Some(0), "no receive was in line at the look");
  }
  {
    let tally = Tally::default();
    let mut into = Vec::new();
    let mut door = rx.recv_many_until(&mut into, 4, Scripted::with(&tally, 1, 1, receivers));
    assert!(matches!(
      poll_with(&mut door, &waker),
      Poll::Ready(Err(RecvManyTimeoutError::Timeout))
    ));
    drop(door);
    assert_eq!(tally.looks.get(), 1);
    assert_eq!(
      seen.take(),
      Some(0),
      "no batched receive was in line at the look"
    );
  }
  assert_eq!(rx.snapshot().receivers_waiting(Single), 0);
}

/// A reserve that was granted and then gave up passes its grant on. Capacity 1, full: the
/// door joins its line. At its next look a second reserve, W, joins behind it, and a receive
/// grants the door's reserve; the limit comes at that same look. The door answers `Timeout`, and
/// W is woken and granted, and the lane keeps its one unit.
#[test]
fn a_reserve_granted_then_given_up_passes_its_grant_on_awaited() {
  let tally = Tally::default();
  let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
  tx.try_send(Single, 0).unwrap();
  let (w_probe, w_waker) = Probe::new();
  let w = RefCell::new(tx.reserve(Single));
  let grant = || {
    assert!(
      poll_with(&mut *w.borrow_mut(), &w_waker).is_pending(),
      "W joins behind the door"
    );
    assert_eq!(
      rx.try_recv().unwrap().map(|received| received.into_item()),
      Some(0)
    );
  };
  let (_, waker) = Probe::new();
  let mut door = tx.reserve_until(Single, Scripted::with(&tally, 2, 2, grant));
  assert!(
    poll_with(&mut door, &waker).is_pending(),
    "the door joins its line"
  );
  assert!(matches!(
    poll_with(&mut door, &waker),
    Poll::Ready(Err(ReserveTimeoutError::Timeout))
  ));
  drop(door);
  assert!(w_probe.take(), "the grant passed on to W");
  let polled = poll_with(&mut *w.borrow_mut(), &w_waker);
  assert!(matches!(polled, Poll::Ready(Ok(_))), "W is granted");
  drop(polled);
  assert_eq!(
    tx.snapshot().remaining(Single),
    1,
    "the lane keeps its one unit"
  );
}

/// A receive that was woken and then gave up gives its notice again. The door joins its
/// lines. At its next look a second receive joins behind it, holding no notice, and a commit's
/// notice goes to the door; the limit comes at that same look. The door answers `Timeout`, and the
/// second receive is woken and takes the item.
#[test]
fn a_receive_woken_then_given_up_gives_its_notice_again_awaited() {
  let tally = Tally::default();
  let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
  let (other_probe, other_waker) = Probe::new();
  let other = RefCell::new(rx.recv());
  let notify = || {
    assert!(
      poll_with(&mut *other.borrow_mut(), &other_waker).is_pending(),
      "the second receive joins behind the door"
    );
    tx.try_send(Single, 7).unwrap();
  };
  let (_, waker) = Probe::new();
  let mut door = rx.recv_until(Scripted::with(&tally, 2, 2, notify));
  assert!(
    poll_with(&mut door, &waker).is_pending(),
    "the door joins its lines"
  );
  assert!(matches!(
    poll_with(&mut door, &waker),
    Poll::Ready(Err(RecvTimeoutError::Timeout))
  ));
  drop(door);
  assert!(
    other_probe.take(),
    "the notice was given again to the second receive"
  );
  let polled = poll_with(&mut *other.borrow_mut(), &other_waker);
  assert!(matches!(
    polled,
    Poll::Ready(Ok(ref received)) if *received.item() == 7
  ));
}

/// A send with a limit hands its item back. On a full lane the limit comes at the first look,
/// before the send waits, and at a later one, once it waits; and the same for a route. Each
/// `Timeout` carries its own item, and no item was dropped. The route read its message's lane
/// once.
#[test]
fn a_send_with_a_limit_hands_its_item_back_awaited() {
  let counts = Counts::default();
  let (tx, _rx) = bounded::<Job<'_>>(cap(1)).unwrap();
  tx.try_send(Single, Job::new(0, &counts)).unwrap();
  let (_, waker) = Probe::new();

  let before = Tally::default();
  let mut door = tx.send_until(Single, Job::new(1, &counts), Scripted::at(&before, 1));
  let first = poll_with(&mut door, &waker);
  drop(door);

  let waiting = Tally::default();
  let mut door = tx.send_until(Single, Job::new(2, &counts), Scripted::at(&waiting, 2));
  assert!(poll_with(&mut door, &waker).is_pending(), "the send waits");
  let second = poll_with(&mut door, &waker);
  drop(door);

  let routed = Tally::default();
  let mut door = tx.route_until(Job::new(3, &counts), Scripted::at(&routed, 2));
  assert!(poll_with(&mut door, &waker).is_pending(), "the route waits");
  let third = poll_with(&mut door, &waker);
  drop(door);

  for (polled, serial) in [(&first, 1), (&second, 2), (&third, 3)] {
    assert!(
      matches!(
        polled,
        Poll::Ready(Err(SendTimeoutError::Timeout(job))) if job.serial == serial
      ),
      "the item comes back in `Timeout`"
    );
  }
  assert_eq!(counts.drops.get(), 0, "no item was dropped");
  assert_eq!(
    counts.lanes.get(),
    1,
    "the route read its message's lane once"
  );
}

/// A close that comes with the limit answers the close. At the look after the wait joined,
/// the test closes the channel, and the limit comes at the look after that. The reserve reads
/// `Closed`, and the receive and the batched receive `Ended`, at the poll after the close, and none
/// looks again.
#[test]
fn a_close_that_comes_with_the_limit_answers_the_close_awaited() {
  let (_, waker) = Probe::new();
  {
    let tally = Tally::default();
    let (tx, _rx) = bounded::<u32>(cap(1)).unwrap();
    tx.try_send(Single, 0).unwrap();
    let close = || {
      tx.close();
    };
    let mut door = tx.reserve_until(Single, Scripted::with(&tally, 3, 2, close));
    assert!(
      poll_with(&mut door, &waker).is_pending(),
      "the reserve joins its line"
    );
    assert!(
      poll_with(&mut door, &waker).is_pending(),
      "the close comes, and the limit not yet"
    );
    assert!(matches!(
      poll_with(&mut door, &waker),
      Poll::Ready(Err(ReserveTimeoutError::Closed))
    ));
    drop(door);
    assert_eq!(
      tally.looks.get(),
      2,
      "the close answered before another look"
    );
  }
  {
    let tally = Tally::default();
    let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
    let close = || {
      tx.close();
    };
    let mut door = rx.recv_until(Scripted::with(&tally, 3, 2, close));
    assert!(
      poll_with(&mut door, &waker).is_pending(),
      "the receive joins its lines"
    );
    assert!(
      poll_with(&mut door, &waker).is_pending(),
      "the close comes, and the limit not yet"
    );
    assert!(matches!(
      poll_with(&mut door, &waker),
      Poll::Ready(Err(RecvTimeoutError::Ended))
    ));
    drop(door);
    assert_eq!(
      tally.looks.get(),
      2,
      "the close answered before another look"
    );
  }
  {
    let tally = Tally::default();
    let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
    let close = || {
      tx.close();
    };
    let mut into = Vec::new();
    let mut door = rx.recv_many_until(&mut into, 4, Scripted::with(&tally, 3, 2, close));
    assert!(
      poll_with(&mut door, &waker).is_pending(),
      "the batched receive joins its lines"
    );
    assert!(
      poll_with(&mut door, &waker).is_pending(),
      "the close comes, and the limit not yet"
    );
    assert!(matches!(
      poll_with(&mut door, &waker),
      Poll::Ready(Err(RecvManyTimeoutError::Ended))
    ));
    drop(door);
    assert_eq!(
      tally.looks.get(),
      2,
      "the close answered before another look"
    );
    assert!(into.is_empty(), "nothing was appended");
  }
}

/// The batched door. A quota that admits no lane is refused before any wait and any look. On
/// a `Timeout` nothing was appended, and `into` is as long as it was: where the limit has come at
/// the first look, and where the door waits and the limit comes at its next poll, after which no
/// receive is in line. With items queued it answers how many it appended.
#[test]
fn the_batched_door_with_a_limit_awaited() {
  let (tx, rx) = bounded::<u32>(cap(4)).unwrap();
  let (_, waker) = Probe::new();
  tx.try_send(Single, 1).unwrap();
  let mut into = Vec::new();
  assert_eq!(rx.try_recv_many(&mut into, 4), Ok(1));

  let refused = Tally::default();
  let mut door = rx.recv_many_until(&mut into, Quota::up_to(0), Scripted::at(&refused, 1));
  assert!(matches!(
    poll_with(&mut door, &waker),
    Poll::Ready(Err(RecvManyTimeoutError::EmptyQuota))
  ));
  drop(door);
  assert_eq!(
    refused.looks.get(),
    0,
    "the quota was refused before any look"
  );

  let timed_out = Tally::default();
  let mut door = rx.recv_many_until(&mut into, 4, Scripted::at(&timed_out, 1));
  assert!(matches!(
    poll_with(&mut door, &waker),
    Poll::Ready(Err(RecvManyTimeoutError::Timeout))
  ));
  drop(door);
  assert_eq!(into.len(), 1, "nothing was appended");

  let waited = Tally::default();
  let mut door = rx.recv_many_until(&mut into, 4, Scripted::at(&waited, 2));
  assert!(
    poll_with(&mut door, &waker).is_pending(),
    "the batched receive waits"
  );
  assert_eq!(rx.snapshot().receivers_waiting(Single), 1);
  assert!(matches!(
    poll_with(&mut door, &waker),
    Poll::Ready(Err(RecvManyTimeoutError::Timeout))
  ));
  drop(door);
  assert_eq!(waited.looks.get(), 2);
  assert_eq!(into.len(), 1, "nothing was appended");
  assert_eq!(
    rx.snapshot().receivers_waiting(Single),
    0,
    "no receive is in line"
  );

  tx.try_send(Single, 2).unwrap();
  tx.try_send(Single, 3).unwrap();
  let full = Tally::default();
  let mut door = rx.recv_many_until(&mut into, 4, Scripted::never(&full));
  assert!(matches!(
    poll_with(&mut door, &waker),
    Poll::Ready(Ok(held)) if held.get() == 2
  ));
  drop(door);
  assert_eq!(into.len(), 3);
}

/// The errors' faces. Each `Display` reads as its sibling's, or its own words for
/// `Timeout`; `SendTimeoutError`'s `Debug` names its variant and leaves the item out; `into_inner`
/// answers the item from either variant; and each `From` keeps its variant.
#[test]
fn the_timeout_errors_faces() {
  let waiting_for_room = "timed out waiting for room in the lane";
  let waiting_for_an_item = "timed out waiting for an item";
  assert_eq!(ReserveTimeoutError::Timeout.to_string(), waiting_for_room);
  assert_eq!(
    ReserveTimeoutError::Closed.to_string(),
    Closed::new().to_string()
  );
  assert_eq!(
    SendTimeoutError::Timeout(Opaque).to_string(),
    waiting_for_room
  );
  assert_eq!(
    SendTimeoutError::Closed(Opaque).to_string(),
    TrySendError::Closed(Opaque).to_string()
  );
  assert_eq!(RecvTimeoutError::Timeout.to_string(), waiting_for_an_item);
  assert_eq!(
    RecvTimeoutError::Ended.to_string(),
    Ended::new().to_string()
  );
  assert_eq!(
    RecvManyTimeoutError::Timeout.to_string(),
    waiting_for_an_item
  );
  assert_eq!(
    RecvManyTimeoutError::Ended.to_string(),
    Ended::new().to_string()
  );
  assert_eq!(
    RecvManyTimeoutError::EmptyQuota.to_string(),
    RecvManyError::EmptyQuota.to_string()
  );

  assert_eq!(
    format!("{:?}", SendTimeoutError::Timeout(Opaque)),
    "Timeout(..)"
  );
  assert_eq!(
    format!("{:?}", SendTimeoutError::Closed(Opaque)),
    "Closed(..)"
  );
  assert_eq!(SendTimeoutError::Timeout(7).into_inner(), 7);
  assert_eq!(SendTimeoutError::Closed(8).into_inner(), 8);

  assert_eq!(
    ReserveTimeoutError::from(Closed::new()),
    ReserveTimeoutError::Closed
  );
  assert_eq!(
    SendTimeoutError::from(SendError(9)),
    SendTimeoutError::Closed(9)
  );
  assert_eq!(
    RecvTimeoutError::from(Ended::new()),
    RecvTimeoutError::Ended
  );
  assert_eq!(
    RecvManyTimeoutError::from(Ended::new()),
    RecvManyTimeoutError::Ended
  );
  assert_eq!(
    RecvManyTimeoutError::from(RecvManyError::Ended),
    RecvManyTimeoutError::Ended
  );
  assert_eq!(
    RecvManyTimeoutError::from(RecvManyError::EmptyQuota),
    RecvManyTimeoutError::EmptyQuota
  );
}

/// The limit wakes the task. A send waits on a full lane; the limit completes and wakes,
/// and nothing else does: the task was woken, and its next poll answers `Timeout` with the item.
#[test]
fn the_limit_wakes_the_task_awaited() {
  let limit = Manual::default();
  let (tx, _rx) = bounded::<u32>(cap(1)).unwrap();
  tx.try_send(Single, 0).unwrap();
  let (probe, waker) = Probe::new();
  let mut door = tx.send_until(Single, 5, &limit);
  assert!(poll_with(&mut door, &waker).is_pending(), "the send waits");
  assert!(!probe.take(), "nothing has woken the task");
  limit.fire();
  assert!(probe.take(), "the limit woke the task");
  assert!(matches!(
    poll_with(&mut door, &waker),
    Poll::Ready(Err(SendTimeoutError::Timeout(5)))
  ));
}

/// The wait wins a tie. A reserve waits; it is granted, and the limit completes before the
/// next poll. That poll answers the permit, and does not poll the limit.
#[test]
fn the_wait_wins_a_tie_awaited() {
  let limit = Manual::default();
  let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
  tx.try_send(Single, 0).unwrap();
  let (probe, waker) = Probe::new();
  let mut door = tx.reserve_until(Single, &limit);
  assert!(
    poll_with(&mut door, &waker).is_pending(),
    "the reserve waits"
  );
  assert_eq!(limit.polls.get(), 1);
  assert_eq!(
    rx.try_recv().unwrap().map(|received| received.into_item()),
    Some(0)
  );
  assert!(probe.take(), "the grant woke the task");
  limit.fire();
  let polled = poll_with(&mut door, &waker);
  assert!(matches!(polled, Poll::Ready(Ok(_))), "the grant wins");
  assert_eq!(limit.polls.get(), 1, "the limit was not polled again");
}

/// A dropped door leaves its line. A send that was granted, and a receive that was
/// notified, each dropped while it waits: the grant passes on, the notice is given again, nothing
/// stays in line, the limit is dropped once, and the send's item is dropped with the door.
#[test]
fn a_dropped_door_leaves_its_line_awaited() {
  let (_, waker) = Probe::new();
  {
    let tally = Tally::default();
    let counts = Counts::default();
    let (tx, rx) = bounded::<Job<'_>>(cap(1)).unwrap();
    tx.try_send(Single, Job::new(0, &counts)).unwrap();
    let mut door = tx.send_until(Single, Job::new(1, &counts), Scripted::never(&tally));
    assert!(poll_with(&mut door, &waker).is_pending(), "the send waits");
    let (w_probe, w_waker) = Probe::new();
    let mut w = tx.reserve(Single);
    assert!(poll_with(&mut w, &w_waker).is_pending(), "W joins behind");
    drop(rx.try_recv().unwrap());
    assert_eq!(counts.drops.get(), 1, "the received item is dropped");
    drop(door);
    assert_eq!(tally.drops.get(), 1, "the limit is dropped once");
    assert_eq!(
      counts.drops.get(),
      2,
      "the send's item is dropped with the door"
    );
    assert!(w_probe.take(), "the grant passed on to W");
    assert!(matches!(poll_with(&mut w, &w_waker), Poll::Ready(Ok(_))));
    drop(w);
    assert_eq!(tx.snapshot().senders_waiting(Single), 0);
  }
  {
    let tally = Tally::default();
    let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
    let mut door = rx.recv_until(Scripted::never(&tally));
    assert!(
      poll_with(&mut door, &waker).is_pending(),
      "the receive waits"
    );
    let (other_probe, other_waker) = Probe::new();
    let mut other = rx.recv();
    assert!(
      poll_with(&mut other, &other_waker).is_pending(),
      "a second receive joins behind"
    );
    tx.try_send(Single, 3).unwrap();
    drop(door);
    assert_eq!(tally.drops.get(), 1, "the limit is dropped once");
    assert!(other_probe.take(), "the notice was given again");
    assert!(matches!(
      poll_with(&mut other, &other_waker),
      Poll::Ready(Ok(ref received)) if *received.item() == 3
    ));
    drop(other);
    assert_eq!(rx.snapshot().receivers_waiting(Single), 0);
  }
}

/// What a caught panic said.
fn panic_text(payload: Box<dyn core::any::Any + Send>) -> String {
  match payload.downcast::<String>() {
    Ok(text) => *text,
    Err(payload) => payload
      .downcast::<&'static str>()
      .map(|text| (*text).to_owned())
      .unwrap_or_default(),
  }
}

/// Asserts that polling an answered future panics with its door's name.
fn assert_polled_after_answer<F: Future + Unpin>(future: &mut F, waker: &Waker, door: &str) {
  let polled = catch_unwind(AssertUnwindSafe(|| poll_with(future, waker)));
  assert_eq!(
    polled.map(|_| ()).map_err(panic_text),
    Err(format!("`{door}` was polled after it had answered")),
    "polling `{door}` after it answered must panic by name"
  );
}

/// One limit bounds two doors, and a door that has answered polls nothing. A pinned limit is
/// given by `as_mut()` to a reserve, and then to a receive. The reserve ends by its wait, and the
/// limit's looks stay as they were; polled once more, the reserve panics by name, and the looks
/// still stay. The limit then comes, at the receive's first look, and the receive answers
/// `Timeout`. A send, a receive and a batched receive that answered at once each panic by name
/// when polled again, and none polls its limit.
#[test]
fn one_limit_bounds_two_doors_and_an_answered_door_polls_nothing() {
  let tally = Tally::default();
  let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
  tx.try_send(Single, 0).unwrap();
  let (_, waker) = Probe::new();
  let mut limit = pin!(Scripted::at(&tally, 2));

  let mut reserve = tx.reserve_until(Single, limit.as_mut());
  assert!(
    poll_with(&mut reserve, &waker).is_pending(),
    "the reserve waits"
  );
  assert_eq!(tally.looks.get(), 1);
  assert!(
    rx.try_recv().unwrap().is_some(),
    "a receive grants the reserve"
  );
  assert!(matches!(
    poll_with(&mut reserve, &waker),
    Poll::Ready(Ok(_))
  ));
  assert_eq!(
    tally.looks.get(),
    1,
    "a door that its wait answers looks no more"
  );
  assert_polled_after_answer(&mut reserve, &waker, "ReserveUntil");
  assert_eq!(tally.looks.get(), 1, "and polls no limit");
  drop(reserve);

  let mut recv = rx.recv_until(limit.as_mut());
  assert!(matches!(
    poll_with(&mut recv, &waker),
    Poll::Ready(Err(RecvTimeoutError::Timeout))
  ));
  drop(recv);
  assert_eq!(tally.looks.get(), 2);

  // The other three futures: each answers at once, and polled again panics by name.
  let still = Tally::default();
  let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
  let mut send = tx.send_until(Single, 1, Scripted::never(&still));
  assert!(matches!(poll_with(&mut send, &waker), Poll::Ready(Ok(()))));
  assert_polled_after_answer(&mut send, &waker, "SendingUntil");
  drop(send);
  assert_eq!(still.looks.get(), 0, "and polls no limit");
  let mut recv = rx.recv_until(Scripted::never(&still));
  assert!(matches!(poll_with(&mut recv, &waker), Poll::Ready(Ok(_))));
  assert_polled_after_answer(&mut recv, &waker, "RecvUntil");
  drop(recv);
  assert_eq!(still.looks.get(), 0, "and polls no limit");
  tx.try_send(Single, 2).unwrap();
  let mut into = Vec::new();
  let mut batch = rx.recv_many_until(&mut into, 4, Scripted::never(&still));
  assert!(matches!(poll_with(&mut batch, &waker), Poll::Ready(Ok(_))));
  assert_polled_after_answer(&mut batch, &waker, "RecvManyUntil");
  drop(batch);
  assert_eq!(still.looks.get(), 0, "and polls no limit");
}

/// A limit cannot take the door's waker. The limit puts a context of no task in place of the
/// one it is polled with, and never comes. At the first poll it is polled before the wait joins,
/// and the wait still registers the door's own waker: the grant wakes it, and the next poll
/// answers. One law for each of the four futures, as each polls its limit in its own poll.
#[test]
fn the_reserve_registers_its_own_waker_whatever_its_limit_does() {
  let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
  tx.try_send(Single, 0).unwrap();
  let (probe, waker) = Probe::new();
  let mut door = tx.reserve_until(Single, Swaps);
  assert!(
    poll_with(&mut door, &waker).is_pending(),
    "the reserve waits"
  );
  assert!(
    rx.try_recv().unwrap().is_some(),
    "a receive grants the reserve"
  );
  assert!(probe.take(), "the grant woke the door's own waker");
  assert!(matches!(poll_with(&mut door, &waker), Poll::Ready(Ok(_))));
}

/// The send: the grant wakes the door, and its next poll commits.
#[test]
fn the_send_registers_its_own_waker_whatever_its_limit_does() {
  let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
  tx.try_send(Single, 0).unwrap();
  let (probe, waker) = Probe::new();
  let mut door = tx.send_until(Single, 5, Swaps);
  assert!(poll_with(&mut door, &waker).is_pending(), "the send waits");
  assert_eq!(
    rx.try_recv().unwrap().map(|received| received.into_item()),
    Some(0)
  );
  assert!(probe.take(), "the grant woke the door's own waker");
  assert!(matches!(poll_with(&mut door, &waker), Poll::Ready(Ok(()))));
  assert_eq!(
    rx.try_recv().unwrap().map(|received| received.into_item()),
    Some(5)
  );
}

/// The receive: a commit's notice wakes the door, and its next poll takes the item.
#[test]
fn the_receive_registers_its_own_waker_whatever_its_limit_does() {
  let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
  let (probe, waker) = Probe::new();
  let mut door = rx.recv_until(Swaps);
  assert!(
    poll_with(&mut door, &waker).is_pending(),
    "the receive waits"
  );
  tx.try_send(Single, 3).unwrap();
  assert!(probe.take(), "the notice woke the door's own waker");
  assert!(matches!(
    poll_with(&mut door, &waker),
    Poll::Ready(Ok(ref received)) if *received.item() == 3
  ));
}

/// The batched receive: as the receive, a commit's notice wakes the door. Its next poll appends
/// the item.
#[test]
fn the_batched_receive_registers_its_own_waker_whatever_its_limit_does() {
  let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
  let (probe, waker) = Probe::new();
  let mut into = Vec::new();
  let mut door = rx.recv_many_until(&mut into, 4, Swaps);
  assert!(
    poll_with(&mut door, &waker).is_pending(),
    "the batched receive waits"
  );
  tx.try_send(Single, 3).unwrap();
  assert!(probe.take(), "the notice woke the door's own waker");
  assert!(matches!(
    poll_with(&mut door, &waker),
    Poll::Ready(Ok(held)) if held.get() == 1
  ));
  drop(door);
  assert_eq!(into.len(), 1);
}

/// A limit whose output panics as it is dropped is not polled again. A send waits on a full
/// lane; at its next poll the limit answers, and its output's drop unwinds out of the poll, which
/// has recorded that the limit completed. Polled again, the door does not poll the limit: it
/// answers as its wait answers, and no send waits in the lane. With the lane still full the wait
/// has no answer, and the item comes back in `Timeout`; where the channel was closed between the
/// two polls, it comes back in `Closed`.
#[test]
fn a_limit_whose_output_panics_as_it_drops_is_not_polled_again() {
  for closed in [false, true] {
    let counts = Counts::default();
    let (tx, _rx) = bounded::<Job<'_>>(cap(1)).unwrap();
    tx.try_send(Single, Job::new(0, &counts)).unwrap();
    let polls = Cell::new(0);
    let (_, waker) = Probe::new();
    let mut door = tx.send_until(Single, Job::new(1, &counts), Bomb { polls: &polls });
    assert!(poll_with(&mut door, &waker).is_pending(), "the send waits");
    assert_eq!(tx.snapshot().senders_waiting(Single), 1);
    let unwound = catch_unwind(AssertUnwindSafe(|| poll_with(&mut door, &waker)));
    assert!(
      unwound.is_err(),
      "the output's drop unwinds out of the poll"
    );
    assert_eq!(polls.get(), 2);
    assert_eq!(counts.drops.get(), 0, "the unwind dropped no item");
    if closed {
      assert!(tx.close());
    }
    let answered = poll_with(&mut door, &waker);
    assert_eq!(polls.get(), 2, "the limit is not polled again");
    if closed {
      assert!(
        matches!(
          answered,
          Poll::Ready(Err(SendTimeoutError::Closed(ref job))) if job.serial == 1
        ),
        "the next poll answers the close, with the item"
      );
    } else {
      assert!(
        matches!(
          answered,
          Poll::Ready(Err(SendTimeoutError::Timeout(ref job))) if job.serial == 1
        ),
        "the next poll hands the item back"
      );
    }
    assert_eq!(
      tx.snapshot().senders_waiting(Single),
      0,
      "no send waits in the lane"
    );
  }
}

/// A batched door with a limit whose first poll unwinds can be polled again, as `recv_many`
/// can. Two lanes hold an item each, so the try asks the policy, whose `owed` panics while armed:
/// the first poll unwinds out of the try. Polled again, with the policy quiet, the door tries again
/// and appends both items, and its limit was never looked at.
#[test]
fn a_batched_door_whose_first_poll_unwinds_can_be_polled_again() {
  let options = Options::from_fn(|_| LaneOptions::new(cap(2)));
  let (tx, rx) = channel_with::<u32, Three, _>(options, OwedPanics(AtomicBool::new(true))).unwrap();
  tx.try_send(Three::B, 1).unwrap();
  tx.try_send(Three::C, 2).unwrap();
  let tally = Tally::default();
  let (_, waker) = Probe::new();
  let mut into = Vec::new();
  let mut door = rx.recv_many_until(&mut into, 4, Scripted::never(&tally));
  let unwound = catch_unwind(AssertUnwindSafe(|| poll_with(&mut door, &waker)));
  rx.policy().0.store(false, SeqCst);
  assert!(
    unwound.is_err(),
    "the policy's `owed` unwound out of the first poll"
  );
  assert!(
    matches!(poll_with(&mut door, &waker), Poll::Ready(Ok(_))),
    "the next poll tries again"
  );
  drop(door);
  assert_eq!(into.len(), 2, "both items were appended");
  assert_eq!(tally.looks.get(), 0, "the limit was never looked at");
}

/// Blocking: with room, or an item, each of the five doors answers at once, with no look at
/// its deadline and no line joined.
#[test]
fn a_door_with_room_or_an_item_answers_at_once_blocking() {
  let tally = Tally::default();
  let counts = Counts::default();
  let (tx, rx) = bounded::<Job<'_>>(cap(4)).unwrap();
  let never = Scripted::never(&tally);

  assert!(tx.reserve_parked(Single, &never).is_ok());
  assert!(tx.send_parked(Single, Job::new(1, &counts), &never).is_ok());
  assert!(tx.route_parked(Job::new(2, &counts), &never).is_ok());
  assert_eq!(
    counts.lanes.get(),
    1,
    "the route read its message's lane once"
  );
  assert!(matches!(
    rx.recv_parked(&never),
    Ok(ref received) if received.item().serial == 1
  ));
  let mut into = Vec::new();
  assert!(matches!(
    rx.recv_many_parked(&mut into, Quota::up_to(4), &never),
    Ok(held) if held.get() == 1
  ));
  assert_eq!(into.len(), 1);

  assert_eq!(tally.looks.get(), 0, "no deadline was looked at");
  let snapshot = tx.snapshot();
  assert_eq!(snapshot.senders_waiting(Single), 0);
  assert_eq!(snapshot.receivers_waiting(Single), 0);
}

/// Blocking: a deadline that has passed already joins no line. On a full lane, and on an
/// empty channel, each door answers `Timeout` after exactly one look, and no wait is counted at
/// that look or after it.
#[test]
fn a_deadline_that_has_passed_joins_no_line_blocking() {
  let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
  tx.try_send(Single, 0).unwrap();
  let seen = Cell::new(None);
  let senders = || seen.set(Some(tx.snapshot().senders_waiting(Single)));
  let receivers = || seen.set(Some(rx.snapshot().receivers_waiting(Single)));

  let reserve = Tally::default();
  assert_eq!(
    tx.reserve_parked(Single, &Scripted::with(&reserve, 1, 1, senders))
      .err(),
    Some(ReserveTimeoutError::Timeout)
  );
  assert_eq!(reserve.looks.get(), 1);
  assert_eq!(seen.take(), Some(0), "no reserve was in line at the look");

  let send = Tally::default();
  assert!(matches!(
    tx.send_parked(Single, 1, &Scripted::with(&send, 1, 1, senders)),
    Err(SendTimeoutError::Timeout(1))
  ));
  assert_eq!(send.looks.get(), 1);
  assert_eq!(seen.take(), Some(0), "no send was in line at the look");
  assert_eq!(tx.snapshot().senders_waiting(Single), 0);

  assert_eq!(
    rx.try_recv().unwrap().map(|received| received.into_item()),
    Some(0)
  );
  let recv = Tally::default();
  assert!(matches!(
    rx.recv_parked(&Scripted::with(&recv, 1, 1, receivers)),
    Err(RecvTimeoutError::Timeout)
  ));
  assert_eq!(recv.looks.get(), 1);
  assert_eq!(seen.take(), Some(0), "no receive was in line at the look");

  let recv_many = Tally::default();
  let mut into = Vec::new();
  assert_eq!(
    rx.recv_many_parked(
      &mut into,
      Quota::up_to(4),
      &Scripted::with(&recv_many, 1, 1, receivers)
    ),
    Err(RecvManyTimeoutError::Timeout)
  );
  assert_eq!(recv_many.looks.get(), 1);
  assert_eq!(
    seen.take(),
    Some(0),
    "no batched receive was in line at the look"
  );
  assert_eq!(rx.snapshot().receivers_waiting(Single), 0);
}

/// Blocking: a reserve that was granted and then gave up passes its grant on. As the awaited
/// form: at the look after the reserve joined its line, W joins behind it and a receive grants the
/// door's reserve, and the deadline passes at that same look.
#[test]
fn a_reserve_granted_then_given_up_passes_its_grant_on_blocking() {
  let tally = Tally::default();
  let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
  tx.try_send(Single, 0).unwrap();
  let (w_probe, w_waker) = Probe::new();
  let w = RefCell::new(tx.reserve(Single));
  let grant = || {
    assert!(
      poll_with(&mut *w.borrow_mut(), &w_waker).is_pending(),
      "W joins behind the door"
    );
    assert_eq!(
      rx.try_recv().unwrap().map(|received| received.into_item()),
      Some(0)
    );
  };
  let deadline = Scripted::with(&tally, 2, 2, grant);
  assert_eq!(
    tx.reserve_parked(Single, &deadline).err(),
    Some(ReserveTimeoutError::Timeout)
  );
  drop(deadline);
  assert!(w_probe.take(), "the grant passed on to W");
  let polled = poll_with(&mut *w.borrow_mut(), &w_waker);
  assert!(matches!(polled, Poll::Ready(Ok(_))), "W is granted");
  drop(polled);
  assert_eq!(
    tx.snapshot().remaining(Single),
    1,
    "the lane keeps its one unit"
  );
}

/// Blocking: a receive that was woken and then gave up gives its notice again. As the awaited
/// form: at the look after the receive joined its lines, a second receive joins behind it and a
/// commit's notice goes to the door, and the deadline passes at that same look.
#[test]
fn a_receive_woken_then_given_up_gives_its_notice_again_blocking() {
  let tally = Tally::default();
  let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
  let (other_probe, other_waker) = Probe::new();
  let other = RefCell::new(rx.recv());
  let notify = || {
    assert!(
      poll_with(&mut *other.borrow_mut(), &other_waker).is_pending(),
      "the second receive joins behind the door"
    );
    tx.try_send(Single, 7).unwrap();
  };
  let deadline = Scripted::with(&tally, 2, 2, notify);
  assert!(matches!(
    rx.recv_parked(&deadline),
    Err(RecvTimeoutError::Timeout)
  ));
  drop(deadline);
  assert!(
    other_probe.take(),
    "the notice was given again to the second receive"
  );
  let polled = poll_with(&mut *other.borrow_mut(), &other_waker);
  assert!(matches!(
    polled,
    Poll::Ready(Ok(ref received)) if *received.item() == 7
  ));
}

/// Blocking: a send with a deadline hands its item back, where the deadline passes before the
/// send waits and once it waits; and the same for a route. Each `Timeout` carries its own item, and
/// no item was dropped. The route read its message's lane once.
#[test]
fn a_send_with_a_deadline_hands_its_item_back_blocking() {
  let counts = Counts::default();
  let (tx, _rx) = bounded::<Job<'_>>(cap(1)).unwrap();
  tx.try_send(Single, Job::new(0, &counts)).unwrap();
  let (before, waiting, routed) = (Tally::default(), Tally::default(), Tally::default());

  let first = tx.send_parked(Single, Job::new(1, &counts), &Scripted::at(&before, 1));
  let second = tx.send_parked(Single, Job::new(2, &counts), &Scripted::at(&waiting, 2));
  let third = tx.route_parked(Job::new(3, &counts), &Scripted::at(&routed, 2));

  for (sent, serial) in [(&first, 1), (&second, 2), (&third, 3)] {
    assert!(
      matches!(
        sent,
        Err(SendTimeoutError::Timeout(job)) if job.serial == serial
      ),
      "the item comes back in `Timeout`"
    );
  }
  assert_eq!(counts.drops.get(), 0, "no item was dropped");
  assert_eq!(
    counts.lanes.get(),
    1,
    "the route read its message's lane once"
  );
}

/// Blocking: a close that comes with the deadline answers the close. At the look after the
/// wait joined, the test closes the channel, and the deadline passes at the look after that. The
/// reserve reads `Closed`, and the receive and the batched receive `Ended`, at the poll after the
/// close, and none looks again. And where the close comes at the very look that finds the deadline
/// passed, the first look after a park, the wait stops and polls once more, and the reserve still
/// reads `Closed`.
#[test]
fn a_close_that_comes_with_the_deadline_answers_the_close_blocking() {
  // On a thread of its own, whose wait takes a fresh parker: a stale wake left in a parker of this
  // thread's pool would cost a poll, and that poll would move the looks.
  let answered = std::thread::spawn(|| {
    let tally = Tally::default();
    let (tx, _rx) = bounded::<u32>(cap(1)).unwrap();
    tx.try_send(Single, 0).unwrap();
    let close = || {
      tx.close();
    };
    let deadline = Scripted::with(&tally, 3, 3, close);
    tx.reserve_parked(Single, &deadline).err()
  })
  .join()
  .unwrap();
  assert_eq!(
    answered,
    Some(ReserveTimeoutError::Closed),
    "a close at the look that found the deadline passed, after a park, lost to the deadline"
  );
  {
    let tally = Tally::default();
    let (tx, _rx) = bounded::<u32>(cap(1)).unwrap();
    tx.try_send(Single, 0).unwrap();
    let close = || {
      tx.close();
    };
    let deadline = Scripted::with(&tally, 3, 2, close);
    assert_eq!(
      tx.reserve_parked(Single, &deadline).err(),
      Some(ReserveTimeoutError::Closed)
    );
    drop(deadline);
    assert_eq!(
      tally.looks.get(),
      2,
      "the close answered before another look"
    );
  }
  {
    let tally = Tally::default();
    let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
    let close = || {
      tx.close();
    };
    let deadline = Scripted::with(&tally, 3, 2, close);
    assert!(matches!(
      rx.recv_parked(&deadline),
      Err(RecvTimeoutError::Ended)
    ));
    drop(deadline);
    assert_eq!(
      tally.looks.get(),
      2,
      "the close answered before another look"
    );
  }
  {
    let tally = Tally::default();
    let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
    let close = || {
      tx.close();
    };
    let deadline = Scripted::with(&tally, 3, 2, close);
    let mut into = Vec::new();
    assert_eq!(
      rx.recv_many_parked(&mut into, Quota::up_to(4), &deadline),
      Err(RecvManyTimeoutError::Ended)
    );
    drop(deadline);
    assert_eq!(
      tally.looks.get(),
      2,
      "the close answered before another look"
    );
    assert!(into.is_empty(), "nothing was appended");
  }
}

/// Blocking: the batched door. A quota that admits no lane is refused before any wait and
/// any look. On a `Timeout` nothing was appended: where the deadline has passed at the first look,
/// and where the door waits and the deadline passes at the next look, after which no receive is in
/// line. With items queued it answers how many it appended.
#[test]
fn the_batched_door_with_a_deadline_blocking() {
  let (tx, rx) = bounded::<u32>(cap(4)).unwrap();
  tx.try_send(Single, 1).unwrap();
  let mut into = Vec::new();
  assert_eq!(rx.try_recv_many(&mut into, 4), Ok(1));

  let refused = Tally::default();
  assert_eq!(
    rx.recv_many_parked(&mut into, Quota::up_to(0), &Scripted::at(&refused, 1)),
    Err(RecvManyTimeoutError::EmptyQuota)
  );
  assert_eq!(
    refused.looks.get(),
    0,
    "the quota was refused before any look"
  );

  let timed_out = Tally::default();
  assert_eq!(
    rx.recv_many_parked(&mut into, Quota::up_to(4), &Scripted::at(&timed_out, 1)),
    Err(RecvManyTimeoutError::Timeout)
  );
  assert_eq!(into.len(), 1, "nothing was appended");

  let waited = Tally::default();
  assert_eq!(
    rx.recv_many_parked(&mut into, Quota::up_to(4), &Scripted::at(&waited, 2)),
    Err(RecvManyTimeoutError::Timeout)
  );
  assert_eq!(
    waited.looks.get(),
    2,
    "the deadline passed once the receive waited"
  );
  assert_eq!(into.len(), 1, "nothing was appended");
  assert_eq!(
    rx.snapshot().receivers_waiting(Single),
    0,
    "no receive is in line"
  );

  tx.try_send(Single, 2).unwrap();
  tx.try_send(Single, 3).unwrap();
  let full = Tally::default();
  assert!(matches!(
    rx.recv_many_parked(&mut into, Quota::up_to(4), &Scripted::never(&full)),
    Ok(held) if held.get() == 2
  ));
  assert_eq!(into.len(), 3);
}

/// Blocking: a zero timeout is the `try_` door. With room, or an item, each door answers at
/// once; on a full lane the reserve answers `Timeout`, and each send `Timeout` with its item; on an
/// empty channel each receive answers `Timeout`, and the batched one appends nothing; once closed,
/// each answers `Closed`, with the item, or `Ended`. The batched door refuses a quota that admits
/// no lane, whatever its timeout. That a zero timeout takes no deadline, and reads no clock for
/// one, is not seen here: every native target has a clock.
#[test]
fn a_zero_timeout_is_the_try_door_blocking() {
  let counts = Counts::default();
  let (tx, rx) = bounded::<Job<'_>>(cap(1)).unwrap();
  let zero = Duration::ZERO;

  assert!(
    tx.send_timeout_blocking(Single, Job::new(0, &counts), zero)
      .is_ok(),
    "with room, the send commits"
  );
  assert_eq!(
    tx.reserve_timeout_blocking(Single, zero).err(),
    Some(ReserveTimeoutError::Timeout),
    "a full lane: the reserve times out"
  );
  assert!(
    matches!(
      tx.send_timeout_blocking(Single, Job::new(1, &counts), zero),
      Err(SendTimeoutError::Timeout(ref job)) if job.serial == 1
    ),
    "a full lane: the send hands its item back"
  );
  assert!(
    matches!(
      tx.route_timeout_blocking(Job::new(2, &counts), zero),
      Err(SendTimeoutError::Timeout(ref job)) if job.serial == 2
    ),
    "a full lane: the route hands its message back"
  );

  assert!(
    matches!(
      rx.recv_timeout_blocking(zero),
      Ok(ref received) if received.item().serial == 0
    ),
    "with an item, the receive takes it"
  );
  assert!(
    matches!(
      rx.recv_timeout_blocking(zero),
      Err(RecvTimeoutError::Timeout)
    ),
    "an empty channel: the receive times out"
  );
  let mut into = Vec::new();
  assert_eq!(
    rx.recv_many_timeout_blocking(&mut into, 4, zero),
    Err(RecvManyTimeoutError::Timeout),
    "an empty channel: the batched receive times out"
  );
  assert!(into.is_empty(), "nothing was appended");
  assert_eq!(
    rx.recv_many_timeout_blocking(&mut into, Quota::up_to(0), Duration::from_secs(1)),
    Err(RecvManyTimeoutError::EmptyQuota),
    "a quota that admits no lane is refused"
  );

  assert!(tx.close());
  assert_eq!(
    tx.reserve_timeout_blocking(Single, zero).err(),
    Some(ReserveTimeoutError::Closed)
  );
  assert!(matches!(
    tx.send_timeout_blocking(Single, Job::new(3, &counts), zero),
    Err(SendTimeoutError::Closed(ref job)) if job.serial == 3
  ));
  assert!(matches!(
    tx.route_timeout_blocking(Job::new(4, &counts), zero),
    Err(SendTimeoutError::Closed(ref job)) if job.serial == 4
  ));
  assert!(matches!(
    rx.recv_timeout_blocking(zero),
    Err(RecvTimeoutError::Ended)
  ));
  assert_eq!(
    rx.recv_many_timeout_blocking(&mut into, 4, zero),
    Err(RecvManyTimeoutError::Ended)
  );
  assert_eq!(
    counts.lanes.get(),
    2,
    "each route read its message's lane once"
  );
}

/// Blocking: a route takes its deadline before it reads its message's lane, so the time
/// `lane` takes counts against the timeout. The lane is full, and `lane` sleeps three times the
/// timeout: the deadline has passed once `lane` returns, so the route answers `Timeout`, with the
/// message, and joins no line. A helper frees room only once it sees a send in line, as a route
/// that took its deadline after `lane` would be; it sees none. Only `lane`'s sleep is timed, and a
/// sleep is never shorter than asked, so a slow runner cannot turn the law red.
#[test]
#[cfg_attr(miri, ignore = "real time")]
fn a_route_takes_its_deadline_before_it_reads_its_lane_blocking() {
  let timeout = Duration::from_millis(200);
  let (tx, rx) = bounded::<Slow>(cap(1)).unwrap();
  tx.try_send(Single, Slow(Duration::ZERO)).unwrap();
  let answered = AtomicBool::new(false);
  let (helper_tx, helper_rx) = (tx.clone(), rx.clone());
  let routed = std::thread::scope(|scope| {
    let answered = &answered;
    scope.spawn(move || {
      // Ends once the route has answered, or once it has freed room for a send in line.
      while !answered.load(SeqCst) {
        if helper_tx.snapshot().senders_waiting(Single) > 0 {
          drop(helper_rx.try_recv());
          return;
        }
        std::thread::sleep(Duration::from_millis(1));
      }
    });
    let routed = tx.route_timeout_blocking(Slow(timeout * 3), timeout);
    answered.store(true, SeqCst);
    routed
  });
  assert!(
    matches!(routed, Err(SendTimeoutError::Timeout(_))),
    "the deadline was taken before the lane was read"
  );
  assert_eq!(tx.snapshot().queued(Single), 1, "nothing was committed");
}

/// Waits, for 5 seconds at most, until `holds` or `finished` answers true; and answers whether
/// `holds` did.
fn waits_while_running(holds: impl Fn() -> bool, finished: impl Fn() -> bool) -> bool {
  let deadline = Instant::now() + Duration::from_secs(5);
  while !holds() && !finished() && Instant::now() < deadline {
    std::thread::sleep(Duration::from_millis(1));
  }
  holds()
}

/// A timeout too large to add to now is no limit: each of the five blocking timeout doors waits
/// without a limit when full or empty, completes once another thread frees room or sends an item,
/// and converts `Closed` or `Ended` once closed.
#[test]
#[cfg_attr(miri, ignore = "real threads and a timeout")]
fn a_timeout_too_large_to_add_is_no_limit() {
  let (tx, rx) = bounded::<u32>(cap(1)).unwrap();

  // `recv_timeout_blocking`: waits on an empty channel until an item arrives.
  let (waited, received) = std::thread::scope(|scope| {
    let worker = scope.spawn(|| {
      rx.recv_timeout_blocking(Duration::MAX)
        .map(|received| received.into_item())
    });
    let waited = waits_while_running(
      || tx.snapshot().receivers_waiting(Single) == 1,
      || worker.is_finished(),
    );
    tx.try_send(Single, 4).unwrap();
    (waited, worker.join().unwrap())
  });
  assert!(waited, "recv_timeout_blocking(Duration::MAX) did not wait");
  assert_eq!(received, Ok(4));

  // `recv_many_timeout_blocking`: waits on an empty channel until an item arrives.
  let (waited, batch_res, items) = std::thread::scope(|scope| {
    let worker = scope.spawn(|| {
      let mut into = Vec::new();
      let res = rx.recv_many_timeout_blocking(&mut into, 4, Duration::MAX);
      let items: Vec<u32> = into.into_iter().map(Received::into_item).collect();
      (res, items)
    });
    let waited = waits_while_running(
      || tx.snapshot().receivers_waiting(Single) == 1,
      || worker.is_finished(),
    );
    tx.try_send(Single, 5).unwrap();
    let (res, items) = worker.join().unwrap();
    (waited, res, items)
  });
  assert!(
    waited,
    "recv_many_timeout_blocking(Duration::MAX) did not wait"
  );
  assert_eq!(batch_res, Ok(cap(1)));
  assert_eq!(items, [5]);

  // `reserve_timeout_blocking`: waits on a full lane until room is freed.
  tx.try_send(Single, 10).unwrap();
  let (waited, drained, reserved) = std::thread::scope(|scope| {
    let worker = scope.spawn(|| {
      tx.reserve_timeout_blocking(Single, Duration::MAX)
        .map(|permit| permit.send(6).unwrap())
    });
    let waited = waits_while_running(
      || tx.snapshot().senders_waiting(Single) == 1,
      || worker.is_finished(),
    );
    let drained = rx.try_recv().unwrap().map(Received::into_item);
    (waited, drained, worker.join().unwrap())
  });
  assert!(
    waited,
    "reserve_timeout_blocking(Duration::MAX) did not wait"
  );
  assert_eq!(drained, Some(10));
  assert_eq!(reserved, Ok(()));
  assert_eq!(rx.try_recv().unwrap().map(Received::into_item), Some(6));

  // `send_timeout_blocking`: waits on a full lane until room is freed.
  tx.try_send(Single, 11).unwrap();
  let (waited, drained, sent) = std::thread::scope(|scope| {
    let worker = scope.spawn(|| tx.send_timeout_blocking(Single, 7, Duration::MAX));
    let waited = waits_while_running(
      || tx.snapshot().senders_waiting(Single) == 1,
      || worker.is_finished(),
    );
    let drained = rx.try_recv().unwrap().map(Received::into_item);
    (waited, drained, worker.join().unwrap())
  });
  assert!(waited, "send_timeout_blocking(Duration::MAX) did not wait");
  assert_eq!(drained, Some(11));
  assert_eq!(sent, Ok(()));
  assert_eq!(rx.try_recv().unwrap().map(Received::into_item), Some(7));

  // `route_timeout_blocking`: waits on a full lane until room is freed.
  let (rtx, rrx) = bounded::<Parcel>(cap(1)).unwrap();
  rtx.try_send(Single, Parcel(12)).unwrap();
  let (waited, drained, routed) = std::thread::scope(|scope| {
    let worker = scope.spawn(|| rtx.route_timeout_blocking(Parcel(8), Duration::MAX));
    let waited = waits_while_running(
      || rtx.snapshot().senders_waiting(Single) == 1,
      || worker.is_finished(),
    );
    let drained = rrx.try_recv().unwrap().map(Received::into_item);
    (waited, drained, worker.join().unwrap())
  });
  assert!(waited, "route_timeout_blocking(Duration::MAX) did not wait");
  assert_eq!(drained, Some(Parcel(12)));
  assert_eq!(routed, Ok(()));
  assert_eq!(
    rrx.try_recv().unwrap().map(Received::into_item),
    Some(Parcel(8))
  );

  // Closed channel error conversion for each door.
  assert!(tx.close());
  assert!(rtx.close());
  assert_eq!(
    tx.reserve_timeout_blocking(Single, Duration::MAX).err(),
    Some(ReserveTimeoutError::Closed)
  );
  assert_eq!(
    tx.send_timeout_blocking(Single, 9, Duration::MAX),
    Err(SendTimeoutError::Closed(9))
  );
  assert_eq!(
    rtx.route_timeout_blocking(Parcel(13), Duration::MAX),
    Err(SendTimeoutError::Closed(Parcel(13)))
  );
  assert_eq!(
    rx.recv_timeout_blocking(Duration::MAX)
      .map(Received::into_item),
    Err(RecvTimeoutError::Ended)
  );
  let mut into = Vec::new();
  assert_eq!(
    rx.recv_many_timeout_blocking(&mut into, 4, Duration::MAX),
    Err(RecvManyTimeoutError::Ended)
  );
}

/// Blocking: each of the five public `*_deadline_blocking` doors waits on a full or empty channel
/// and succeeds once room or an item arrives before the deadline.
#[test]
#[cfg_attr(miri, ignore = "real threads and a timeout")]
fn the_deadline_doors_wait_and_answer_when_room_or_an_item_comes() {
  let future = || Instant::now() + Duration::from_secs(5);

  let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
  tx.try_send(Single, 0).unwrap();
  let (waited, drained, reserved) = std::thread::scope(|scope| {
    let worker = scope.spawn(|| {
      tx.reserve_deadline_blocking(Single, future())
        .map(|permit| permit.send(1).unwrap())
    });
    let waited = waits_while_running(
      || tx.snapshot().senders_waiting(Single) == 1,
      || worker.is_finished(),
    );
    let drained = rx.try_recv().unwrap().map(Received::into_item);
    (waited, drained, worker.join().unwrap())
  });
  assert!(waited, "reserve_deadline_blocking did not wait");
  assert_eq!(drained, Some(0));
  assert_eq!(reserved, Ok(()));
  assert_eq!(rx.try_recv().unwrap().map(Received::into_item), Some(1));

  tx.try_send(Single, 0).unwrap();
  let (waited, drained, sent) = std::thread::scope(|scope| {
    let worker = scope.spawn(|| tx.send_deadline_blocking(Single, 2, future()));
    let waited = waits_while_running(
      || tx.snapshot().senders_waiting(Single) == 1,
      || worker.is_finished(),
    );
    let drained = rx.try_recv().unwrap().map(Received::into_item);
    (waited, drained, worker.join().unwrap())
  });
  assert!(waited, "send_deadline_blocking did not wait");
  assert_eq!(drained, Some(0));
  assert_eq!(sent, Ok(()));
  assert_eq!(rx.try_recv().unwrap().map(Received::into_item), Some(2));

  let (rtx, rrx) = bounded::<Parcel>(cap(1)).unwrap();
  rtx.try_send(Single, Parcel(0)).unwrap();
  let (waited, drained, routed) = std::thread::scope(|scope| {
    let worker = scope.spawn(|| rtx.route_deadline_blocking(Parcel(3), future()));
    let waited = waits_while_running(
      || rtx.snapshot().senders_waiting(Single) == 1,
      || worker.is_finished(),
    );
    let drained = rrx.try_recv().unwrap().map(Received::into_item);
    (waited, drained, worker.join().unwrap())
  });
  assert!(waited, "route_deadline_blocking did not wait");
  assert_eq!(drained, Some(Parcel(0)));
  assert_eq!(routed, Ok(()));
  assert_eq!(
    rrx.try_recv().unwrap().map(Received::into_item),
    Some(Parcel(3))
  );

  let (waited, received) = std::thread::scope(|scope| {
    let worker = scope.spawn(|| rx.recv_deadline_blocking(future()).map(Received::into_item));
    let waited = waits_while_running(
      || tx.snapshot().receivers_waiting(Single) == 1,
      || worker.is_finished(),
    );
    tx.try_send(Single, 4).unwrap();
    (waited, worker.join().unwrap())
  });
  assert!(waited, "recv_deadline_blocking did not wait");
  assert_eq!(received, Ok(4));

  let (waited, batch_res, items) = std::thread::scope(|scope| {
    let worker = scope.spawn(|| {
      let mut into = Vec::new();
      let res = rx.recv_many_deadline_blocking(&mut into, 4, future());
      let items: Vec<u32> = into.into_iter().map(Received::into_item).collect();
      (res, items)
    });
    let waited = waits_while_running(
      || tx.snapshot().receivers_waiting(Single) == 1,
      || worker.is_finished(),
    );
    tx.try_send(Single, 5).unwrap();
    let (res, items) = worker.join().unwrap();
    (waited, res, items)
  });
  assert!(waited, "recv_many_deadline_blocking did not wait");
  assert_eq!(batch_res, Ok(cap(1)));
  assert_eq!(items, [5]);
}

/// Blocking: each of the five public `*_deadline_blocking` doors answers `Timeout` (handing its
/// item back where it took one, and appending nothing to a batch) no sooner than its deadline,
/// and leaves no waiter in line. All five run in parallel over one 20 ms wait.
#[test]
#[cfg_attr(miri, ignore = "real time")]
fn the_deadline_doors_time_out_after_their_deadline() {
  let timeout = Duration::from_millis(20);
  let (full_tx, _full_rx) = bounded::<u32>(cap(1)).unwrap();
  full_tx.try_send(Single, 0).unwrap();
  let (send_tx, _send_rx) = bounded::<u32>(cap(1)).unwrap();
  send_tx.try_send(Single, 0).unwrap();
  let (route_tx, _route_rx) = bounded::<Parcel>(cap(1)).unwrap();
  route_tx.try_send(Single, Parcel(0)).unwrap();
  let (_empty_tx1, empty_rx1) = bounded::<u32>(cap(1)).unwrap();
  let (_empty_tx2, empty_rx2) = bounded::<u32>(cap(1)).unwrap();

  std::thread::scope(|scope| {
    let h1 = scope.spawn(|| {
      let began = Instant::now();
      let res = full_tx
        .reserve_deadline_blocking(Single, began + timeout)
        .map(drop);
      (res, began.elapsed())
    });
    let h2 = scope.spawn(|| {
      let began = Instant::now();
      let res = send_tx.send_deadline_blocking(Single, 11, began + timeout);
      (res, began.elapsed())
    });
    let h3 = scope.spawn(|| {
      let began = Instant::now();
      let res = route_tx.route_deadline_blocking(Parcel(12), began + timeout);
      (res, began.elapsed())
    });
    let h4 = scope.spawn(|| {
      let began = Instant::now();
      let res = empty_rx1
        .recv_deadline_blocking(began + timeout)
        .map(Received::into_item);
      (res, began.elapsed())
    });
    let h5 = scope.spawn(|| {
      let mut into = Vec::new();
      let began = Instant::now();
      let res = empty_rx2.recv_many_deadline_blocking(&mut into, 4, began + timeout);
      (res, into.len(), began.elapsed())
    });

    let (res, elapsed) = h1.join().unwrap();
    assert_eq!(res, Err(ReserveTimeoutError::Timeout));
    assert!(elapsed >= timeout, "reserve answered early: {elapsed:?}");

    let (res, elapsed) = h2.join().unwrap();
    assert_eq!(res, Err(SendTimeoutError::Timeout(11)));
    assert!(elapsed >= timeout, "send answered early: {elapsed:?}");

    let (res, elapsed) = h3.join().unwrap();
    assert_eq!(res, Err(SendTimeoutError::Timeout(Parcel(12))));
    assert!(elapsed >= timeout, "route answered early: {elapsed:?}");

    let (res, elapsed) = h4.join().unwrap();
    assert_eq!(res, Err(RecvTimeoutError::Timeout));
    assert!(elapsed >= timeout, "recv answered early: {elapsed:?}");

    let (res, appended, elapsed) = h5.join().unwrap();
    assert_eq!(res, Err(RecvManyTimeoutError::Timeout));
    assert_eq!(appended, 0, "nothing was appended");
    assert!(elapsed >= timeout, "recv_many answered early: {elapsed:?}");
  });

  assert_eq!(full_tx.snapshot().senders_waiting(Single), 0);
  assert_eq!(send_tx.snapshot().senders_waiting(Single), 0);
  assert_eq!(route_tx.snapshot().senders_waiting(Single), 0);
  assert_eq!(empty_rx1.snapshot().receivers_waiting(Single), 0);
  assert_eq!(empty_rx2.snapshot().receivers_waiting(Single), 0);
}

/// Blocking: a deadline that has passed already takes room or items that are present immediately,
/// refuses a full or empty lane with `Timeout` (and hands any item back) without spinning or
/// parking, and answers `Closed` or `Ended` once closed.
#[test]
fn a_passed_deadline_takes_what_is_there_and_does_not_wait() {
  let past = Instant::now()
    .checked_sub(Duration::from_secs(1))
    .unwrap_or_else(Instant::now);
  #[cfg(not(loom))]
  let (parks_before, snoozes_before) = (crate::park::parks(), crate::channel::snoozes());

  let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
  tx.reserve_deadline_blocking(Single, past)
    .unwrap()
    .send(1)
    .unwrap();
  tx.send_deadline_blocking(Single, 2, past).unwrap();
  assert_eq!(
    tx.reserve_deadline_blocking(Single, past).err(),
    Some(ReserveTimeoutError::Timeout)
  );
  assert_eq!(
    tx.send_deadline_blocking(Single, 3, past),
    Err(SendTimeoutError::Timeout(3))
  );
  assert_eq!(
    rx.recv_deadline_blocking(past).map(Received::into_item),
    Ok(1)
  );
  let mut into = Vec::new();
  assert_eq!(
    rx.recv_many_deadline_blocking(&mut into, 4, past),
    Ok(cap(1))
  );
  assert_eq!(into.pop().unwrap().into_item(), 2);
  assert_eq!(
    rx.recv_deadline_blocking(past).map(Received::into_item),
    Err(RecvTimeoutError::Timeout)
  );
  assert_eq!(
    rx.recv_many_deadline_blocking(&mut into, 4, past),
    Err(RecvManyTimeoutError::Timeout)
  );
  assert!(into.is_empty());
  assert_eq!(
    rx.recv_many_deadline_blocking(&mut into, Quota::up_to(0), past),
    Err(RecvManyTimeoutError::EmptyQuota)
  );

  let (rtx, rrx) = bounded::<Parcel>(cap(1)).unwrap();
  rtx.route_deadline_blocking(Parcel(4), past).unwrap();
  assert_eq!(
    rtx.route_deadline_blocking(Parcel(5), past),
    Err(SendTimeoutError::Timeout(Parcel(5)))
  );
  assert_eq!(
    rrx.recv_deadline_blocking(past).map(Received::into_item),
    Ok(Parcel(4))
  );

  assert!(tx.close());
  assert!(rtx.close());
  assert_eq!(
    tx.reserve_deadline_blocking(Single, past).err(),
    Some(ReserveTimeoutError::Closed)
  );
  assert_eq!(
    tx.send_deadline_blocking(Single, 6, past),
    Err(SendTimeoutError::Closed(6))
  );
  assert_eq!(
    rtx.route_deadline_blocking(Parcel(7), past),
    Err(SendTimeoutError::Closed(Parcel(7)))
  );
  assert_eq!(
    rx.recv_deadline_blocking(past).map(Received::into_item),
    Err(RecvTimeoutError::Ended)
  );
  assert_eq!(
    rx.recv_many_deadline_blocking(&mut into, 4, past),
    Err(RecvManyTimeoutError::Ended)
  );

  #[cfg(not(loom))]
  {
    assert_eq!(
      crate::park::parks(),
      parks_before,
      "a passed deadline parked"
    );
    assert_eq!(
      crate::channel::snoozes(),
      snoozes_before,
      "a passed deadline spun"
    );
  }
}

/// Blocking: the three timeout doors (`reserve_timeout_blocking`, `send_timeout_blocking`,
/// `recv_many_timeout_blocking`) with a nonzero finite timeout take what is present without
/// waiting, and wait and succeed when room or an item comes.
#[test]
#[cfg_attr(miri, ignore = "real threads and a timeout")]
fn the_finite_timeout_doors_take_what_is_there_and_wait_when_full_or_empty() {
  let limit = Duration::from_secs(5);
  let (tx, rx) = bounded::<u32>(cap(2)).unwrap();

  // Immediate take when room or items are already present: no parking.
  #[cfg(not(loom))]
  let parks_before = crate::park::parks();
  tx.reserve_timeout_blocking(Single, limit)
    .unwrap()
    .send(1)
    .unwrap();
  tx.send_timeout_blocking(Single, 2, limit).unwrap();
  let mut into = Vec::new();
  assert_eq!(
    rx.recv_many_timeout_blocking(&mut into, 4, limit),
    Ok(cap(2))
  );
  let drained: Vec<u32> = into.drain(..).map(Received::into_item).collect();
  assert_eq!(drained, [1, 2]);
  #[cfg(not(loom))]
  assert_eq!(
    crate::park::parks(),
    parks_before,
    "a finite timeout parked when room or items were already present"
  );

  // Waiting and succeeding when room or an item arrives.
  let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
  tx.try_send(Single, 0).unwrap();
  let (waited, drained, reserved) = std::thread::scope(|scope| {
    let worker = scope.spawn(|| {
      tx.reserve_timeout_blocking(Single, limit)
        .map(|permit| permit.send(10).unwrap())
    });
    let waited = waits_while_running(
      || tx.snapshot().senders_waiting(Single) == 1,
      || worker.is_finished(),
    );
    let drained = rx.try_recv().unwrap().map(Received::into_item);
    (waited, drained, worker.join().unwrap())
  });
  assert!(waited, "reserve_timeout_blocking did not wait");
  assert_eq!(drained, Some(0));
  assert_eq!(reserved, Ok(()));
  assert_eq!(rx.try_recv().unwrap().map(Received::into_item), Some(10));

  tx.try_send(Single, 0).unwrap();
  let (waited, drained, sent) = std::thread::scope(|scope| {
    let worker = scope.spawn(|| tx.send_timeout_blocking(Single, 11, limit));
    let waited = waits_while_running(
      || tx.snapshot().senders_waiting(Single) == 1,
      || worker.is_finished(),
    );
    let drained = rx.try_recv().unwrap().map(Received::into_item);
    (waited, drained, worker.join().unwrap())
  });
  assert!(waited, "send_timeout_blocking did not wait");
  assert_eq!(drained, Some(0));
  assert_eq!(sent, Ok(()));
  assert_eq!(rx.try_recv().unwrap().map(Received::into_item), Some(11));

  let (waited, batch_res, items) = std::thread::scope(|scope| {
    let worker = scope.spawn(|| {
      let mut into = Vec::new();
      let res = rx.recv_many_timeout_blocking(&mut into, 4, limit);
      let items: Vec<u32> = into.into_iter().map(Received::into_item).collect();
      (res, items)
    });
    let waited = waits_while_running(
      || tx.snapshot().receivers_waiting(Single) == 1,
      || worker.is_finished(),
    );
    tx.try_send(Single, 12).unwrap();
    let (res, items) = worker.join().unwrap();
    (waited, res, items)
  });
  assert!(waited, "recv_many_timeout_blocking did not wait");
  assert_eq!(batch_res, Ok(cap(1)));
  assert_eq!(items, [12]);

  assert!(tx.close());
  assert_eq!(
    tx.reserve_timeout_blocking(Single, limit).err(),
    Some(ReserveTimeoutError::Closed)
  );
  assert_eq!(
    tx.send_timeout_blocking(Single, 13, limit),
    Err(SendTimeoutError::Closed(13))
  );
  assert_eq!(
    rx.recv_many_timeout_blocking(&mut into, 4, limit),
    Err(RecvManyTimeoutError::Ended)
  );
}

/// Blocking: `reserve_timeout_blocking`, `send_timeout_blocking` and `recv_many_timeout_blocking`
/// answer `Timeout` (handing back the item or appending nothing) no sooner than a finite timeout,
/// and leave no waiter in line. All three run in parallel over one 20 ms wait.
#[test]
#[cfg_attr(miri, ignore = "real time")]
fn the_finite_timeout_doors_time_out_after_their_timeout() {
  let timeout = Duration::from_millis(20);
  let (full_tx, _full_rx) = bounded::<u32>(cap(1)).unwrap();
  full_tx.try_send(Single, 0).unwrap();
  let (send_tx, _send_rx) = bounded::<u32>(cap(1)).unwrap();
  send_tx.try_send(Single, 0).unwrap();
  let (_empty_tx, empty_rx) = bounded::<u32>(cap(1)).unwrap();

  std::thread::scope(|scope| {
    let h1 = scope.spawn(|| {
      let began = Instant::now();
      let res = full_tx.reserve_timeout_blocking(Single, timeout).map(drop);
      (res, began.elapsed())
    });
    let h2 = scope.spawn(|| {
      let began = Instant::now();
      let res = send_tx.send_timeout_blocking(Single, 21, timeout);
      (res, began.elapsed())
    });
    let h3 = scope.spawn(|| {
      let mut into = Vec::new();
      let began = Instant::now();
      let res = empty_rx.recv_many_timeout_blocking(&mut into, 4, timeout);
      (res, into.len(), began.elapsed())
    });

    let (res, elapsed) = h1.join().unwrap();
    assert_eq!(res, Err(ReserveTimeoutError::Timeout));
    assert!(elapsed >= timeout, "reserve answered early: {elapsed:?}");

    let (res, elapsed) = h2.join().unwrap();
    assert_eq!(res, Err(SendTimeoutError::Timeout(21)));
    assert!(elapsed >= timeout, "send answered early: {elapsed:?}");

    let (res, appended, elapsed) = h3.join().unwrap();
    assert_eq!(res, Err(RecvManyTimeoutError::Timeout));
    assert_eq!(appended, 0, "nothing was appended");
    assert!(elapsed >= timeout, "recv_many answered early: {elapsed:?}");
  });

  assert_eq!(full_tx.snapshot().senders_waiting(Single), 0);
  assert_eq!(send_tx.snapshot().senders_waiting(Single), 0);
  assert_eq!(empty_rx.snapshot().receivers_waiting(Single), 0);
}

/// Real time, once. A receive on an empty channel answers `Timeout` no sooner than its
/// timeout after it began. No upper bound is asserted.
#[test]
#[cfg_attr(miri, ignore = "real time")]
fn a_blocking_receive_waits_out_its_timeout() {
  let (_tx, rx) = bounded::<u32>(cap(1)).unwrap();
  let timeout = Duration::from_millis(20);
  let began = Instant::now();
  assert_eq!(
    rx.recv_timeout_blocking(timeout)
      .map(|received| received.into_item()),
    Err(RecvTimeoutError::Timeout)
  );
  assert!(
    began.elapsed() >= timeout,
    "the receive answered `Timeout` before its timeout passed"
  );
}

/// Waits, for 5 seconds at most, until `holds` answers true; and answers whether it did.
#[cfg(not(loom))]
fn waits_until(holds: impl Fn() -> bool) -> bool {
  let deadline = Instant::now() + Duration::from_secs(5);
  while !holds() && Instant::now() < deadline {
    std::thread::sleep(Duration::from_millis(1));
  }
  holds()
}

/// Blocking: a door whose cache of the limit reads full looks at once where a share of its lane is
/// free. For capacities 1, 8, 64 and 1024: a full lane, then a share of its items received. The
/// cache still reads full, and the pop that frees that share has finished: a blocking send takes
/// with the truth at its first turn and commits, and its thread counted no snooze of its door.
#[cfg(not(loom))]
#[test]
fn a_blocking_door_at_a_full_cache_looks_at_once_where_a_share_is_free() {
  for (capacity, share) in [(1_u32, 1_u32), (8, 1), (64, 8), (1024, 128)] {
    let (tx, rx) = bounded::<u32>(cap(capacity as usize)).unwrap();
    for item in 0..capacity {
      tx.try_send(Single, item).unwrap();
    }
    for item in 0..share {
      assert_eq!(
        rx.try_recv().unwrap().map(|received| received.into_item()),
        Some(item)
      );
    }
    let snoozed = crate::channel::snoozes();
    assert!(
      tx.send_blocking(Single, capacity).is_ok(),
      "capacity {capacity}: the blocking send did not commit"
    );
    assert_eq!(
      crate::channel::snoozes() - snoozed,
      0,
      "capacity {capacity}: a door at a full cache waited, though a share of its lane was free"
    );
  }
}

/// Blocking: a door at a full lane waits out its bound for a share of the lane, and then joins. A
/// full lane with nobody in line; a blocking send runs on a second thread, and the test frees no
/// room until the snapshot reads one sender waiting: the door waited at its full cache for the pop
/// that frees a share, took with the truth once its bound was spent, was refused by the count, and
/// joined. A receive then frees a unit, which a pass grants to the send's place, and the send
/// returns. The send's thread counted snoozes of its door.
#[cfg(not(loom))]
#[cfg_attr(miri, ignore = "real threads and a timeout")]
#[test]
fn a_blocking_door_at_a_full_lane_waits_out_its_bound_and_joins() {
  let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
  tx.try_send(Single, 0).unwrap();
  let sender = tx.clone();
  let sending = std::thread::spawn(move || {
    let sent = sender.send_blocking(Single, 1).is_ok();
    (sent, crate::channel::snoozes())
  });
  let joined = waits_until(|| tx.snapshot().senders_waiting(Single) == 1);
  let received = rx.try_recv().unwrap().map(|received| received.into_item());
  let (sent, snoozes) = sending.join().unwrap();
  assert!(joined, "the blocking send did not join the line");
  assert_eq!(received, Some(0));
  assert!(sent, "the blocking send did not commit");
  assert!(
    snoozes > 0,
    "a door at a full lane joined without waiting for a share of it"
  );
}

/// Blocking: a door behind a line spins before it joins, and on its flag before it parks. A full
/// lane with one reserve in line, polled by hand; a blocking send runs on a second thread. The test
/// frees no room until the snapshot reads two senders waiting. Then it receives, which grants the
/// first reserve, and drops that reserve's permit unsent, which grants the send, and the send
/// returns. The send's thread counted snoozes of its door, and a spin on its flag: its join read
/// another place before its own.
#[cfg(not(loom))]
#[cfg_attr(miri, ignore = "real threads and a timeout")]
#[test]
fn a_blocking_door_behind_a_line_spins_before_it_joins() {
  let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
  tx.try_send(Single, 0).unwrap();
  let (probe, waker) = Probe::new();
  let mut first = tx.reserve(Single);
  assert!(
    poll_with(&mut first, &waker).is_pending(),
    "the first reserve joins the line"
  );
  let sender = tx.clone();
  let sending = std::thread::spawn(move || {
    let sent = sender.send_blocking(Single, 1).is_ok();
    (sent, crate::channel::snoozes(), crate::park::spins())
  });
  let both = waits_until(|| tx.snapshot().senders_waiting(Single) == 2);
  let received = rx.try_recv().unwrap().map(|received| received.into_item());
  let granted = probe.take();
  let polled = poll_with(&mut first, &waker);
  let collected = matches!(polled, Poll::Ready(Ok(_)));
  // The first reserve's permit, dropped unsent: its unit is granted to the send's place.
  drop(polled);
  let (sent, snoozes, spins) = sending.join().unwrap();
  assert!(
    both,
    "the blocking send did not join behind the first reserve"
  );
  assert_eq!(received, Some(0));
  assert!(
    granted && collected,
    "the receive did not grant the first reserve"
  );
  assert!(sent, "the blocking send did not commit");
  assert!(
    snoozes > 0,
    "a door refused by a reserve in line did not spin"
  );
  assert!(
    spins > 0,
    "the send did not spin on its flag: its join read no place before its own"
  );
}

/// A deadline with an hour left until this thread begins a spin of a wait on its flag, and passed
/// from then on: the spin outlasts it, however short the spin.
#[cfg(not(loom))]
struct PassesInTheSpin {
  /// The spins on a flag that this thread had made when the deadline was made.
  spins: usize,
}

#[cfg(not(loom))]
impl PassesInTheSpin {
  /// A deadline for a wait on this thread.
  fn new() -> Self {
    Self {
      spins: crate::park::spins(),
    }
  }
}

#[cfg(not(loom))]
impl crate::park::Deadline for PassesInTheSpin {
  fn left(&self) -> Option<Duration> {
    (crate::park::spins() == self.spins).then_some(Duration::from_secs(3600))
  }
}

/// Blocking: a deadline that passes while a wait spins on its flag ends the wait with the
/// deadline's answer. A full lane with one reserve in line, polled by hand; a timed reserve runs on
/// a second thread, under a deadline that has an hour left until the reserve's spin on its flag
/// begins, and has passed from then on. The reserve joins behind the first and spins, and nobody
/// wakes it: it answers `Timeout`, and never parks. Only then does a unit come back: the first
/// reserve leaves, and a receive frees its item's room, which no reserve is left in line to take.
///
/// The timed reserve's thread is not joined: a wait parked for the time read before its spin would
/// sleep for the hour. The test waits for its answer under a bound, frees the unit whether or not
/// the answer came, and waits again: a wait still parked is granted that unit, and answers with it.
#[cfg(not(loom))]
#[cfg_attr(miri, ignore = "real threads and a timeout")]
#[test]
fn a_deadline_that_passes_in_the_flags_spin_ends_the_wait_blocking() {
  let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
  tx.try_send(Single, 0).unwrap();
  let (_, waker) = Probe::new();
  let mut first = tx.reserve(Single);
  assert!(
    poll_with(&mut first, &waker).is_pending(),
    "the first reserve joins the line"
  );
  let sender = tx.clone();
  let (answers, answer) = std::sync::mpsc::channel();
  std::thread::spawn(move || {
    let deadline = PassesInTheSpin::new();
    let reserved = sender.reserve_parked(Single, &deadline).map(drop);
    let spins = crate::park::spins() - deadline.spins;
    let _ = answers.send((reserved, spins, crate::park::parks()));
  });
  let bound = Duration::from_secs(5);
  let early = answer.recv_timeout(bound).ok();
  // A unit back, after the deadline: the first reserve leaves, and the receive frees its item's
  // room, which a wait still in line is granted.
  drop(first);
  let received = rx.try_recv().unwrap().map(|received| received.into_item());
  let answered = early.or_else(|| answer.recv_timeout(bound).ok());
  assert_eq!(received, Some(0));
  let Some((reserved, spins, parks)) = answered else {
    panic!("the timed reserve did not answer");
  };
  assert_eq!(
    spins, 1,
    "the wait did not spin on its flag: its join read no place before its own"
  );
  assert_eq!(
    reserved,
    Err(ReserveTimeoutError::Timeout),
    "a timed reserve took a unit granted after its deadline passed in its spin"
  );
  assert_eq!(
    parks, 0,
    "a timed wait parked after its deadline passed in its spin"
  );
  assert_eq!(
    tx.snapshot().remaining(Single),
    1,
    "the unit freed after the deadline went to a wait that gave up"
  );
}
