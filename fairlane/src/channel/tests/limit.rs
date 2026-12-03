//! Laws of the doors with a limit: each answers what its door answers, or `Timeout`, and a wait
//! that gives up leaves nothing behind it.
//!
//! The awaited doors are polled by hand, with a `Probe` waker and a scripted limit, and a look is a
//! poll of the limit.

use core::{
  cell::{Cell, RefCell},
  future::Future,
  pin::{Pin, pin},
  task::{Context, Waker},
};

use super::*;
use crate::{
  RecvManyTimeoutError, RecvTimeoutError, ReserveTimeoutError, Routed, SendTimeoutError,
};

/// What a script counts, read by the test while the script is out with a door.
#[derive(Default)]
struct Tally {
  /// The looks at the script.
  looks: Cell<usize>,
  /// The drops of the script.
  drops: Cell<usize>,
}

/// The look at which a script runs the test's closure, and the closure.
type Step<'a> = (usize, Box<dyn FnOnce() + 'a>);

/// A limit that does what the test wrote, look by look: at the look its step names it runs the
/// test's closure, and from the look `fires` on it has come. It wakes nobody, and never sleeps.
struct Scripted<'a> {
  tally: &'a Tally,
  fires: usize,
  step: RefCell<Option<Step<'a>>>,
}

impl<'a> Scripted<'a> {
  /// A limit that has come at look `fires`, and does nothing else.
  fn at(tally: &'a Tally, fires: usize) -> Self {
    Self {
      tally,
      fires,
      step: RefCell::new(None),
    }
  }

  /// A limit that never comes.
  fn never(tally: &'a Tally) -> Self {
    Self::at(tally, usize::MAX)
  }

  /// A limit that has come at look `fires`, and runs `step` at look `at`, before it answers.
  fn with(tally: &'a Tally, fires: usize, at: usize, step: impl FnOnce() + 'a) -> Self {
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

impl Drop for Scripted<'_> {
  fn drop(&mut self) {
    self.tally.drops.set(self.tally.drops.get() + 1);
  }
}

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

/// An item with no `Debug`.
struct Opaque;

/// T-1: with room, or an item, a door with a limit answers at once: its door's success value, with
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

/// T-2: a limit that has come already joins no line. On a full lane, and on an empty channel,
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

/// T-3: a reserve that was granted and then gave up passes its grant on. Capacity 1, full: the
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

/// T-4: a receive that was woken and then gave up gives its notice again. The door joins its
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

/// T-5: a send with a limit hands its item back. On a full lane the limit comes at the first look,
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

/// T-6: a close that comes with the limit answers the close. At the look after the wait joined,
/// the test closes the channel, and the limit comes at the look after that. The reserve reads
/// `Closed`, and the receive `Ended`, at the poll after the close, and neither looks again.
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
}

/// T-7: the batched door. A quota that admits no lane is refused before any wait and any look. On
/// a `Timeout` nothing was appended, and `into` is as long as it was. With items queued it answers
/// how many it appended.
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

/// T-10: the errors' faces. Each `Display` reads as its sibling's, or its own words for
/// `Timeout`; `SendTimeoutError`'s `Debug` names its variant and leaves the item out; `into_inner`
/// answers the item from either variant; and each `From` keeps its variant.
#[test]
fn the_timeout_errors_faces() {
  let waiting_for_room = "timed out waiting for room in the lane";
  let waiting_for_an_item = "timed out waiting for an item";
  assert_eq!(ReserveTimeoutError::Timeout.to_string(), waiting_for_room);
  assert_eq!(ReserveTimeoutError::Closed.to_string(), Closed.to_string());
  assert_eq!(
    SendTimeoutError::Timeout(Opaque).to_string(),
    waiting_for_room
  );
  assert_eq!(
    SendTimeoutError::Closed(Opaque).to_string(),
    TrySendError::Closed(Opaque).to_string()
  );
  assert_eq!(RecvTimeoutError::Timeout.to_string(), waiting_for_an_item);
  assert_eq!(RecvTimeoutError::Ended.to_string(), Ended.to_string());
  assert_eq!(
    RecvManyTimeoutError::Timeout.to_string(),
    waiting_for_an_item
  );
  assert_eq!(RecvManyTimeoutError::Ended.to_string(), Ended.to_string());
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
    ReserveTimeoutError::from(Closed),
    ReserveTimeoutError::Closed
  );
  assert_eq!(
    SendTimeoutError::from(SendError(9)),
    SendTimeoutError::Closed(9)
  );
  assert_eq!(RecvTimeoutError::from(Ended), RecvTimeoutError::Ended);
  assert_eq!(
    RecvManyTimeoutError::from(Ended),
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

/// T-11: the limit wakes the task. A send waits on a full lane; the limit completes and wakes,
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

/// T-12: the wait wins a tie. A reserve waits; it is granted, and the limit completes before the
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

/// T-13: a dropped door leaves its line. A send that was granted, and a receive that was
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

/// T-14: one limit bounds two doors, and a door that has answered polls nothing. A pinned limit is
/// given by `as_mut()` to a reserve, and then to a receive. The reserve ends by its wait, and the
/// limit's looks stay as they were; polled once more, the reserve answers `Pending`, and the looks
/// still stay. The limit then comes, at the receive's first look, and the receive answers
/// `Timeout`.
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
  assert!(
    poll_with(&mut reserve, &waker).is_pending(),
    "a door that has answered answers `Pending`"
  );
  assert_eq!(tally.looks.get(), 1, "and polls no limit");
  drop(reserve);

  let mut recv = rx.recv_until(limit.as_mut());
  assert!(matches!(
    poll_with(&mut recv, &waker),
    Poll::Ready(Err(RecvTimeoutError::Timeout))
  ));
  drop(recv);
  assert_eq!(tally.looks.get(), 2);
}
