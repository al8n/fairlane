//! Laws of the sender's doors on a broadcast. Each door is the fan-out's reserve, its permit and
//! its commit, put together, and answers as its twin on a channel does, with "every subscriber" in
//! the place of "the channel". The fan-out's own laws run again through these doors: all or none
//! without waiting, a panic in the caller's code, a dead subscriber, no subscriber, and the wakes
//! of a departure.
//!
//! The awaited doors are polled by hand. The blocking doors with a deadline run through their
//! private `_parked` forms with a scripted deadline, which never sleeps, and a limit is scripted
//! the same way: a look is a poll of the limit, or a look at the deadline.

use core::{
  cell::Cell,
  future::{Future, pending},
  marker::PhantomPinned,
  task::Waker,
  time::Duration,
};
use std::{rc::Rc, time::Instant};

use super::*;
use crate::{
  Routed,
  broadcast::{
    ReserveTimeoutError, ReserveUntil, RouteError, SendTimeoutError, Sending, SendingUntil,
    TrySendError,
  },
  testing::{Scripted, Tally},
};

/// An item of one lane that names it: every committing door takes it, the plain ones and the
/// routed ones.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Job(u32);

impl Routed for Job {
  type Lane = Single;

  fn lane(&self) -> Single {
    Single
  }
}

/// A message that names its lane by a field, and counts the reads of its lane.
#[derive(Clone)]
struct Note<L> {
  lane: L,
  serial: u32,
  reads: Rc<Cell<usize>>,
}

impl<L> Note<L> {
  /// A message for `lane`, and the count of its lane's reads.
  fn new(lane: L, serial: u32) -> (Self, Rc<Cell<usize>>) {
    let reads = Rc::new(Cell::new(0));
    (
      Self {
        lane,
        serial,
        reads: reads.clone(),
      },
      reads,
    )
  }
}

impl<L: Lane> Routed for Note<L> {
  type Lane = L;

  fn lane(&self) -> L {
    self.reads.set(self.reads.get() + 1);
    self.lane
  }
}

/// A routed message of one lane whose `lane` sleeps for the time it holds.
#[derive(Clone)]
struct Slow(Duration);

impl Routed for Slow {
  type Lane = Single;

  fn lane(&self) -> Single {
    std::thread::sleep(self.0);
    Single
  }
}

/// A message whose `lane` panics, and whose drop reads the room left in its channel's lane.
#[derive(Clone)]
struct Unwinding {
  tx: Sender<Unwinding>,
  /// The room the drop read; `usize::MAX` until it runs.
  seen: StdArc<AtomicUsize>,
}

impl Routed for Unwinding {
  type Lane = Single;

  fn lane(&self) -> Single {
    panic!("a lane that panics");
  }
}

impl Drop for Unwinding {
  fn drop(&mut self) {
    self
      .seen
      .store(self.tx.snapshot().remaining(Single), SeqCst);
  }
}

/// An item with no `Debug`.
struct Opaque;

/// A channel of three lanes, each of `capacity`, served in strict order; subscribed.
fn join_lanes<T>(
  broadcast: &Broadcast<T, Three, Strict>,
  capacity: usize,
) -> Sub<T, Three, Strict> {
  let options = Options::from_fn(|_| LaneOptions::new(cap(capacity)));
  let (tx, rx) = channel_with::<T, Three, Strict>(options, Strict).unwrap();
  let id = broadcast.subscribe(tx.clone()).unwrap();
  Sub { id, tx, rx }
}

/// What a committing door answered, read the same way for every door.
#[derive(Debug, PartialEq, Eq)]
enum Answer {
  /// The item was committed.
  Sent,
  /// No subscriber took the item, and it came back.
  NoSubscribers(Job),
  /// The door found no room, at once or by its limit, and the item came back.
  NoRoom(Job),
}

/// The answer of a door whose error is a send's.
fn sent(answer: Result<(), SendError<Job>>) -> Answer {
  match answer {
    Ok(()) => Answer::Sent,
    Err(SendError(job)) => Answer::NoSubscribers(job),
  }
}

/// The answer of a door that never waits.
fn tried(answer: Result<(), TrySendError<Job>>) -> Answer {
  match answer {
    Ok(()) => Answer::Sent,
    Err(TrySendError::Full(job)) => Answer::NoRoom(job),
    Err(TrySendError::NoSubscribers(job)) => Answer::NoSubscribers(job),
  }
}

/// The answer of a door with a limit.
fn limited(answer: Result<(), SendTimeoutError<Job>>) -> Answer {
  match answer {
    Ok(()) => Answer::Sent,
    Err(SendTimeoutError::Timeout(job)) => Answer::NoRoom(job),
    Err(SendTimeoutError::NoSubscribers(job)) => Answer::NoSubscribers(job),
  }
}

/// What a door's future answers at its first poll, which must answer.
fn at_once<F: Future + Unpin>(mut future: F) -> F::Output {
  match poll_with(&mut future, Waker::noop()) {
    Poll::Ready(output) => output,
    Poll::Pending => panic!("the door answers at its first poll"),
  }
}

/// Polls `sending`, which waits at `dead`, a full subscriber; closes `dead`'s channel, whose close
/// wakes it; and polls it again, for its answer.
fn closed_under<F: Future + Unpin>(mut sending: F, dead: &Sub<Job>) -> F::Output {
  let (probe, waker) = Probe::new();
  assert!(
    poll_with(&mut sending, &waker).is_pending(),
    "the send waits at the full subscriber"
  );
  assert_eq!(reading(dead).3, 1, "it stands in that subscriber's line");
  assert!(dead.rx.close());
  assert!(probe.take(), "the close woke the send");
  match poll_with(&mut sending, &waker) {
    Poll::Ready(output) => output,
    Poll::Pending => panic!("the dead subscriber holds the send"),
  }
}

/// The twelve doors of a broadcast that commit an item: each `send` door, and its `route` twin.
#[derive(Debug, Clone, Copy)]
enum Committing {
  Send,
  TrySend,
  SendBlocking,
  SendUntil,
  SendTimeoutBlocking,
  SendDeadlineBlocking,
  Route,
  TryRoute,
  RouteBlocking,
  RouteUntil,
  RouteTimeoutBlocking,
  RouteDeadlineBlocking,
}

impl Committing {
  const ALL: [Self; 12] = [
    Self::Send,
    Self::TrySend,
    Self::SendBlocking,
    Self::SendUntil,
    Self::SendTimeoutBlocking,
    Self::SendDeadlineBlocking,
    Self::Route,
    Self::TryRoute,
    Self::RouteBlocking,
    Self::RouteUntil,
    Self::RouteTimeoutBlocking,
    Self::RouteDeadlineBlocking,
  ];

  /// Sends `job` through this door, on a broadcast none of whose subscribers is full, so that no
  /// door waits. A door with a limit is given one that never comes, and a blocking door a deadline
  /// an hour away.
  fn send(self, broadcast: &Broadcast<Job>, job: Job) -> Answer {
    let far = Duration::from_secs(3600);
    match self {
      Self::Send => sent(at_once(broadcast.send(Single, job))),
      Self::TrySend => tried(broadcast.try_send(Single, job)),
      Self::SendBlocking => sent(broadcast.send_blocking(Single, job)),
      Self::SendUntil => limited(at_once(broadcast.send_until(Single, job, pending::<()>()))),
      Self::SendTimeoutBlocking => limited(broadcast.send_timeout_blocking(Single, job, far)),
      Self::SendDeadlineBlocking => {
        limited(broadcast.send_deadline_blocking(Single, job, Instant::now() + far))
      }
      Self::Route => sent(at_once(broadcast.route(job))),
      Self::TryRoute => tried(broadcast.try_route(job)),
      Self::RouteBlocking => sent(broadcast.route_blocking(job)),
      Self::RouteUntil => limited(at_once(broadcast.route_until(job, pending::<()>()))),
      Self::RouteTimeoutBlocking => limited(broadcast.route_timeout_blocking(job, far)),
      Self::RouteDeadlineBlocking => {
        limited(broadcast.route_deadline_blocking(job, Instant::now() + far))
      }
    }
  }

  /// Sends `job` through this door's future, polled by hand, where the door has one: the future
  /// waits at `dead`, which is full, until `dead`'s channel closes. `None` for a door that has no
  /// future.
  fn send_past_a_close(
    self,
    broadcast: &Broadcast<Job>,
    job: Job,
    dead: &Sub<Job>,
  ) -> Option<Answer> {
    Some(match self {
      Self::Send => sent(closed_under(broadcast.send(Single, job), dead)),
      Self::SendUntil => limited(closed_under(
        broadcast.send_until(Single, job, pending::<()>()),
        dead,
      )),
      Self::Route => sent(closed_under(broadcast.route(job), dead)),
      Self::RouteUntil => limited(closed_under(
        broadcast.route_until(job, pending::<()>()),
        dead,
      )),
      _ => return None,
    })
  }
}

/// What a departure leaves, once a send of `Job(7)` through `door` met the second of two
/// subscribers dead: the first holds the item; the second is named once, and counted no more; its
/// room reads its capacity; and the broadcast let go of its sender.
fn departed_alone(broadcast: &Broadcast<Job>, subs: &[Sub<Job>], door: &str) {
  assert_eq!(
    take(&subs[0]),
    Some(Job(7)),
    "{door}: the first subscriber holds the item"
  );
  assert_eq!(
    broadcast.take_departed(),
    Some(subs[1].id),
    "{door}: the second departed"
  );
  assert_eq!(
    broadcast.take_departed(),
    None,
    "{door}: its departure is named once"
  );
  assert_eq!(
    broadcast.subscriber_count(),
    1,
    "{door}: it is counted no more"
  );
  assert_eq!(
    reading(&subs[1]).2,
    1,
    "{door}: its unit went back once: its room reads its capacity, not one more"
  );
  assert_eq!(
    subs[1].tx.sender_count(),
    1,
    "{door}: the broadcast let go of its sender"
  );
}

/// The doors with a limit, awaited. With no subscriber each answers `NoSubscribers` at once, and
/// with room in every subscriber its success, before any look at its limit. A limit that has come
/// already makes each door its `try_` form: on a full subscriber each answers `Timeout`, a send's
/// with its item, after one look, and nothing waits. A send that waits gives up at its limit: it
/// hands its item back in `Timeout`; every unit it took went back; it has left the line it waited
/// in; and no send of the broadcast waits.
#[test]
fn a_door_with_a_limit_gives_up_and_holds_nothing_awaited() {
  let (_, waker) = Probe::new();
  let early = Tally::default();
  let empty = Broadcast::<Job>::new();
  assert!(matches!(
    poll_with(
      &mut empty.reserve_until(Single, Scripted::at(&early, 1)),
      &waker
    ),
    Poll::Ready(Err(ReserveTimeoutError::NoSubscribers))
  ));
  assert!(matches!(
    poll_with(
      &mut empty.send_until(Single, Job(0), Scripted::at(&early, 1)),
      &waker
    ),
    Poll::Ready(Err(SendTimeoutError::NoSubscribers(Job(0))))
  ));
  let (broadcast, subs) = fanout::<Job>(&[1, 1]);
  assert!(matches!(
    poll_with(
      &mut broadcast.reserve_until(Single, Scripted::at(&early, 1)),
      &waker
    ),
    Poll::Ready(Ok(_))
  ));
  assert_eq!(early.looks.get(), 0, "no door looked at its limit");

  subs[1].tx.try_send(Single, Job(0)).unwrap();
  let come = Tally::default();
  assert!(matches!(
    poll_with(
      &mut broadcast.reserve_until(Single, Scripted::at(&come, 1)),
      &waker
    ),
    Poll::Ready(Err(ReserveTimeoutError::Timeout))
  ));
  assert!(matches!(
    poll_with(
      &mut broadcast.send_until(Single, Job(1), Scripted::at(&come, 1)),
      &waker
    ),
    Poll::Ready(Err(SendTimeoutError::Timeout(Job(1))))
  ));
  assert!(matches!(
    poll_with(
      &mut broadcast.route_until(Job(2), Scripted::at(&come, 1)),
      &waker
    ),
    Poll::Ready(Err(SendTimeoutError::Timeout(Job(2))))
  ));
  assert_eq!(come.looks.get(), 3, "each door looked once");
  assert_eq!(
    reading(&subs[0]),
    (0, 0, 1, 0),
    "A's unit went back each time"
  );
  assert_eq!(reading(&subs[1]).3, 0, "nothing waits at B");
  assert_eq!(broadcast.waiting(), 0);

  let waits = Tally::default();
  let mut send = broadcast.send_until(Single, Job(3), Scripted::at(&waits, 2));
  assert!(
    poll_with(&mut send, &waker).is_pending(),
    "the send waits at B, holding A"
  );
  assert_eq!(
    (
      reading(&subs[0]).1,
      reading(&subs[1]).3,
      broadcast.waiting()
    ),
    (1, 1, 1)
  );
  assert!(
    matches!(
      poll_with(&mut send, &waker),
      Poll::Ready(Err(SendTimeoutError::Timeout(Job(3))))
    ),
    "the send gives up at its limit, and hands its item back"
  );
  assert_eq!(
    reading(&subs[0]),
    (0, 0, 1, 0),
    "A's unit is back once the send gave up"
  );
  assert_eq!(reading(&subs[1]).3, 0, "it left B's line");
  assert_eq!(broadcast.waiting(), 0, "no send of the broadcast waits");
  drop(send);
}

/// A reserve of a subscriber's own channel, which the law stands in that subscriber's line: a
/// door's competitor for the unit that its first walk took there.
#[cfg(not(loom))]
struct Competitor {
  reserve: StdArc<StdMutex<crate::sender::ReserveOwned<Job, Single, DefaultPolicy<Single>>>>,
  probe: StdArc<Probe>,
  waker: Waker,
}

#[cfg(not(loom))]
impl Competitor {
  /// Two subscribers of one unit each, in the fan-out's order, the first empty and the second
  /// full; and a competitor at the first. A hook stands it in the first subscriber's line, once,
  /// right after the next walk that joins no line takes that subscriber's unit.
  fn behind_a_first_walk() -> (Broadcast<Job>, Vec<Sub<Job>>, Self) {
    let (broadcast, subs) = fanout::<Job>(&[1, 1]);
    subs[1].tx.try_send(Single, Job(0)).unwrap();
    let (probe, waker) = Probe::new();
    let reserve = StdArc::new(StdMutex::new(subs[0].tx.reserve_owned(Single)));
    let (in_hook, hook_waker) = (reserve.clone(), waker.clone());
    broadcast.after_a_take(move || {
      assert!(
        poll_with(&mut *in_hook.lock().unwrap(), &hook_waker).is_pending(),
        "the competitor waits in the first subscriber's line"
      );
    });
    (
      broadcast,
      subs,
      Self {
        reserve,
        probe,
        waker,
      },
    )
  }

  /// Whether the competitor still waits: polled once more, it is not granted.
  fn waits(&self) -> bool {
    poll_with(&mut *self.reserve.lock().unwrap(), &self.waker).is_pending()
  }
}

/// What a door with a limit holds while it waits: polled twice, it is `Pending`, and each time its
/// competitor at the first subscriber is not granted the unit there; once the door is dropped, that
/// unit goes back, to the competitor.
#[cfg(not(loom))]
fn holds_its_first_walk<F: Future + Unpin>(door: &str, mut wait: F, competitor: &Competitor) {
  let (_, waker) = Probe::new();
  assert!(
    poll_with(&mut wait, &waker).is_pending(),
    "{door}: the door waits at the second subscriber"
  );
  assert!(
    competitor.waits(),
    "{door}: the door gave back what its first walk took before it waited"
  );
  assert!(poll_with(&mut wait, &waker).is_pending());
  assert!(
    competitor.waits(),
    "{door}: the competitor was granted the unit while the door waited"
  );
  drop(wait);
  assert!(
    competitor.probe.take(),
    "{door}: the door's unit went back, to the competitor"
  );
  assert!(!competitor.waits(), "{door}: the competitor holds the unit");
}

/// A door with a limit keeps what its first walk took, and waits there. Two subscribers of one
/// unit each, the first empty and the second full. For `reserve_until`, `send_until` and
/// `route_until`, each with a limit that never comes, the door's first walk takes the first
/// subscriber's unit, a competitor of that subscriber's own channel joins its line behind the
/// door, and the walk finds the second full. The door waits; the competitor is not granted the
/// unit while it waits; once the door is dropped, the competitor is, and the door has left the
/// second subscriber's line.
#[cfg(not(loom))]
#[test]
fn a_door_with_a_limit_holds_what_its_first_walk_took_awaited() {
  for door in ["reserve_until", "send_until", "route_until"] {
    let (broadcast, subs, competitor) = Competitor::behind_a_first_walk();
    let _hooks = Disarm(&broadcast);
    let tally = Tally::default();
    let never = Scripted::never(&tally);
    match door {
      "reserve_until" => {
        holds_its_first_walk(door, broadcast.reserve_until(Single, never), &competitor);
      }
      "send_until" => {
        holds_its_first_walk(
          door,
          broadcast.send_until(Single, Job(1), never),
          &competitor,
        );
      }
      _ => holds_its_first_walk(door, broadcast.route_until(Job(1), never), &competitor),
    }
    assert_eq!(
      reading(&subs[1]).3,
      0,
      "{door}: the door left the second subscriber's line"
    );
  }
}

/// Runs a blocking door on a thread of its own, on the set of [`Competitor::behind_a_first_walk`].
/// The law waits, under a bound, until the second subscriber's line holds one sender, and polls
/// the competitor then; then a receive from the second subscriber frees the door. Every reading
/// is made before the door's thread is joined, and asserted after it, so that a door that waits
/// anywhere else is freed all the same. Answers what `run` answered.
#[cfg(not(loom))]
fn blocks_holding_its_first_walk<R: Send>(
  door: &str,
  subs: &[Sub<Job>],
  competitor: &Competitor,
  run: impl FnOnce() -> R + Send,
) -> R {
  std::thread::scope(|scope| {
    let blocking = scope.spawn(run);
    let deadline = Instant::now() + Duration::from_secs(5);
    while reading(&subs[1]).3 == 0 && Instant::now() < deadline {
      std::thread::sleep(Duration::from_millis(1));
    }
    let waited_there = reading(&subs[1]).3 == 1;
    let competitor_waits = competitor.waits();
    let freed = take(&subs[1]);
    let answer = blocking.join().unwrap();
    assert!(
      competitor_waits,
      "{door}: the door gave back what its first walk took before it waited"
    );
    assert!(
      waited_there,
      "{door}: the door waited at the second subscriber"
    );
    assert_eq!(
      freed,
      Some(Job(0)),
      "{door}: the second subscriber was full"
    );
    answer
  })
}

/// A blocking door keeps what its first walk took, and waits there: `reserve_blocking`,
/// `send_blocking` and `route_blocking`, each on a thread, as `blocks_holding_its_first_walk` has
/// it. Each is granted once the second subscriber has room.
#[cfg(not(loom))]
#[cfg_attr(miri, ignore = "real threads and a timeout")]
#[test]
fn a_blocking_door_holds_what_its_first_walk_took() {
  for door in ["reserve_blocking", "send_blocking", "route_blocking"] {
    let (broadcast, subs, competitor) = Competitor::behind_a_first_walk();
    let _hooks = Disarm(&broadcast);
    let granted = blocks_holding_its_first_walk(door, &subs, &competitor, || match door {
      "reserve_blocking" => broadcast.reserve_blocking(Single).map(drop).is_ok(),
      "send_blocking" => broadcast.send_blocking(Single, Job(1)).is_ok(),
      _ => broadcast.route_blocking(Job(1)).is_ok(),
    });
    assert!(granted, "{door}: the door was granted");
  }
}

/// A timed reserve keeps what its first walk took, and waits there: the body that both timed
/// reserves run, through `reserve_deadline_blocking` with a far deadline and
/// `reserve_timeout_blocking` with a long timeout, each on a thread, as
/// `blocks_holding_its_first_walk` has it.
#[cfg(not(loom))]
#[cfg_attr(miri, ignore = "real threads and a timeout")]
#[test]
fn a_timed_reserve_holds_what_its_first_walk_took() {
  let far = Duration::from_secs(3600);
  for door in ["reserve_deadline_blocking", "reserve_timeout_blocking"] {
    let (broadcast, subs, competitor) = Competitor::behind_a_first_walk();
    let _hooks = Disarm(&broadcast);
    let granted = blocks_holding_its_first_walk(door, &subs, &competitor, || match door {
      "reserve_deadline_blocking" => broadcast
        .reserve_deadline_blocking(Single, Instant::now() + far)
        .map(drop)
        .is_ok(),
      _ => broadcast
        .reserve_timeout_blocking(Single, far)
        .map(drop)
        .is_ok(),
    });
    assert!(granted, "{door}: the door was granted");
  }
}

/// A timed send keeps what its first walk took, and waits there: the body that the timed sends
/// and routes run, through `send_deadline_blocking` and `route_deadline_blocking`, each with a far
/// deadline, on a thread, as `blocks_holding_its_first_walk` has it.
#[cfg(not(loom))]
#[cfg_attr(miri, ignore = "real threads and a timeout")]
#[test]
fn a_timed_send_holds_what_its_first_walk_took() {
  let far = Duration::from_secs(3600);
  for door in ["send_deadline_blocking", "route_deadline_blocking"] {
    let (broadcast, subs, competitor) = Competitor::behind_a_first_walk();
    let _hooks = Disarm(&broadcast);
    let sent = blocks_holding_its_first_walk(door, &subs, &competitor, || match door {
      "send_deadline_blocking" => broadcast
        .send_deadline_blocking(Single, Job(1), Instant::now() + far)
        .is_ok(),
      _ => broadcast
        .route_deadline_blocking(Job(1), Instant::now() + far)
        .is_ok(),
    });
    assert!(sent, "{door}: the door committed its item");
  }
}

/// A limit that has come gives back what the door's first walk took, with the door's answer. A
/// limit ready at the door's first look, on `reserve_until`; and a deadline that has passed, on a
/// timed reserve and on a timed send. Each door looks once and answers `Timeout`, a send's with its
/// item; and its competitor was woken by then, and is granted the unit.
#[cfg(not(loom))]
#[test]
fn a_limit_that_has_come_gives_back_what_the_first_walk_took() {
  for door in ["reserve_until", "reserve_parked", "send_parked"] {
    let (broadcast, _subs, competitor) = Competitor::behind_a_first_walk();
    let _hooks = Disarm(&broadcast);
    let tally = Tally::default();
    let come = Scripted::at(&tally, 1);
    let timed_out = match door {
      "reserve_until" => matches!(
        poll_with(&mut broadcast.reserve_until(Single, come), Waker::noop()),
        Poll::Ready(Err(ReserveTimeoutError::Timeout))
      ),
      "reserve_parked" => matches!(
        broadcast.reserve_parked(Single, &come),
        Err(ReserveTimeoutError::Timeout)
      ),
      _ => matches!(
        broadcast.send_parked(Single, Job(1), &come),
        Err(SendTimeoutError::Timeout(Job(1)))
      ),
    };
    assert!(timed_out, "{door}: the door answers `Timeout`");
    assert_eq!(tally.looks.get(), 1, "{door}: the door looked once");
    assert!(
      competitor.probe.take(),
      "{door}: the unit its walk took went back, to the competitor"
    );
    assert!(!competitor.waits(), "{door}: the competitor holds the unit");
  }
}

/// A blocking door of a broadcast spins behind a line before it joins, as a channel's does. Two
/// subscribers of one unit each; the second full, with a reserve of its own channel in its line,
/// polled by hand. `reserve_blocking` runs on a thread: its first walk takes the first subscriber's
/// unit, and at the second, where a reserve in line refuses it, takes again under its backoff
/// before it joins. The law frees no room until the second subscriber's line holds two senders,
/// and reads the first subscriber's unit held then. Then it takes the second subscriber's item,
/// which grants the reserve in line; collects that reserve's permit and drops it, which grants the
/// door; and joins. The door's count of snoozes, read on its own thread, is not zero.
#[cfg(not(loom))]
#[cfg_attr(miri, ignore = "real threads and a timeout")]
#[test]
fn a_blocking_door_of_a_broadcast_spins_behind_a_line_before_it_joins() {
  let (broadcast, subs) = fanout::<Job>(&[1, 1]);
  subs[1].tx.try_send(Single, Job(0)).unwrap();
  let (_, waker) = Probe::new();
  let mut in_line = subs[1].tx.reserve(Single);
  assert!(
    poll_with(&mut in_line, &waker).is_pending(),
    "a reserve waits in the second subscriber's line"
  );
  let (snoozes, granted, joined, held) = std::thread::scope(|scope| {
    let door = scope.spawn(|| {
      let before = crate::channel::snoozes();
      let granted = broadcast.reserve_blocking(Single).map(drop).is_ok();
      (crate::channel::snoozes() - before, granted)
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    while reading(&subs[1]).3 < 2 && Instant::now() < deadline {
      std::thread::sleep(Duration::from_millis(1));
    }
    let joined = reading(&subs[1]).3 == 2;
    let held = reading(&subs[0]).1 == 1;
    let freed = take(&subs[1]);
    let collected = poll_with(&mut in_line, &waker);
    drop(collected);
    let (snoozes, granted) = door.join().unwrap();
    assert_eq!(freed, Some(Job(0)));
    (snoozes, granted, joined, held)
  });
  assert!(
    snoozes > 0,
    "the door took once at the subscriber behind a line, and joined it at once"
  );
  assert!(joined, "the door joined the second subscriber's line");
  assert!(
    held,
    "the door held the first subscriber's unit while it waited"
  );
  assert!(granted, "the door was granted");
}

/// A blocking door of a broadcast waits out its bound at a full subscriber, as a channel's does at
/// a full lane. The first law's set, with nobody in the second subscriber's line: the door's first
/// walk takes the first subscriber's unit, and at the second, full, waits for a share of its lane
/// before it takes with the truth. It then joins the second subscriber's line, and a receive there
/// grants it. Its count of snoozes, read on its own thread, is not zero.
#[cfg(not(loom))]
#[cfg_attr(miri, ignore = "real threads and a timeout")]
#[test]
fn a_blocking_door_of_a_broadcast_waits_out_its_bound_at_a_full_subscriber() {
  let (broadcast, subs) = fanout::<Job>(&[1, 1]);
  subs[1].tx.try_send(Single, Job(0)).unwrap();
  let (snoozes, granted, joined) = std::thread::scope(|scope| {
    let door = scope.spawn(|| {
      let before = crate::channel::snoozes();
      let granted = broadcast.reserve_blocking(Single).map(drop).is_ok();
      (crate::channel::snoozes() - before, granted)
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    while reading(&subs[1]).3 == 0 && Instant::now() < deadline {
      std::thread::sleep(Duration::from_millis(1));
    }
    let joined = reading(&subs[1]).3 == 1;
    let freed = take(&subs[1]);
    let (snoozes, granted) = door.join().unwrap();
    assert_eq!(freed, Some(Job(0)));
    (snoozes, granted, joined)
  });
  assert!(
    snoozes > 0,
    "the door took once at a full subscriber, and joined its line at once"
  );
  assert!(joined, "the door joined the second subscriber's line");
  assert!(granted, "a receive there granted the door");
}

/// A timed door of a broadcast whose deadline has passed does not spin. The first law's set, and
/// `reserve_deadline_blocking` with a deadline that has passed: it answers `Timeout`, and its walk
/// made no snooze.
#[cfg(not(loom))]
#[test]
fn a_timed_door_of_a_broadcast_whose_deadline_has_passed_does_not_spin() {
  let (broadcast, subs) = fanout::<Job>(&[1, 1]);
  subs[1].tx.try_send(Single, Job(0)).unwrap();
  let (_, waker) = Probe::new();
  let mut in_line = subs[1].tx.reserve(Single);
  assert!(poll_with(&mut in_line, &waker).is_pending());
  let before = crate::channel::snoozes();
  let answer = broadcast.reserve_deadline_blocking(Single, Instant::now());
  let snoozes = crate::channel::snoozes() - before;
  assert_eq!(answer.err(), Some(ReserveTimeoutError::Timeout));
  assert_eq!(
    snoozes, 0,
    "a timed door whose deadline had passed spun before it answered"
  );
  assert_eq!(
    reading(&subs[0]),
    (0, 0, 1, 0),
    "the first subscriber's unit went back with the answer"
  );
}

/// A direct door moves no count of the broadcast: its record borrows the fan-out's shared state.
/// The count of the state's handles reads the same before and after `try_send`, `try_route` and
/// `send_blocking`, and while a `send` future waits at a full subscriber. It reads one more while
/// a permit of `try_reserve` is out, which owns a count, and the same again once that permit is
/// sent.
#[cfg(not(loom))]
#[test]
fn a_direct_door_moves_no_count_of_the_broadcast() {
  let (broadcast, subs) = fanout::<Job>(&[4, 4]);
  let count = broadcast.shared_count();
  assert!(broadcast.try_send(Single, Job(1)).is_ok());
  assert_eq!(broadcast.shared_count(), count, "`try_send` moved a count");
  assert!(broadcast.try_route(Job(2)).is_ok());
  assert_eq!(broadcast.shared_count(), count, "`try_route` moved a count");
  assert!(broadcast.send_blocking(Single, Job(3)).is_ok());
  assert_eq!(
    broadcast.shared_count(),
    count,
    "`send_blocking` moved a count"
  );

  subs[1].tx.try_send(Single, Job(0)).unwrap();
  let (_, waker) = Probe::new();
  let mut send = broadcast.send(Single, Job(4));
  assert!(
    poll_with(&mut send, &waker).is_pending(),
    "the send waits at the second subscriber, which is full"
  );
  assert_eq!(
    broadcast.shared_count(),
    count,
    "a `send` that waits holds a count"
  );
  drop(send);

  assert_eq!(take(&subs[1]), Some(Job(1)));
  let permit = broadcast.try_reserve(Single).unwrap();
  assert_eq!(
    broadcast.shared_count(),
    count + 1,
    "a permit owns a count of the broadcast's state"
  );
  assert_eq!(permit.send(Job(5)), Ok(()));
  assert_eq!(
    broadcast.shared_count(),
    count,
    "a sent permit let go of its count"
  );
}

/// A door with a limit that has answered polls nothing more. A reserve that its wait answered,
/// once a receive granted it, and a send that its try answered: each, polled once more, answers
/// `Pending`, and its limit's looks stay as they were.
#[test]
fn an_answered_door_with_a_limit_polls_nothing() {
  let (broadcast, subs) = fanout::<Job>(&[1, 1]);
  subs[1].tx.try_send(Single, Job(0)).unwrap();
  let (probe, waker) = Probe::new();
  let waited = Tally::default();
  let mut reserve = broadcast.reserve_until(Single, Scripted::never(&waited));
  assert!(
    poll_with(&mut reserve, &waker).is_pending(),
    "the reserve waits at B"
  );
  assert_eq!(waited.looks.get(), 1);
  assert_eq!(take(&subs[1]), Some(Job(0)));
  assert!(probe.take(), "the receive at B granted the reserve");
  let Poll::Ready(Ok(permit)) = poll_with(&mut reserve, &waker) else {
    panic!("the reserve is granted");
  };
  assert_eq!(
    waited.looks.get(),
    1,
    "a door that its wait answered looks no more"
  );
  assert!(
    poll_with(&mut reserve, &waker).is_pending(),
    "a door that has answered answers `Pending`"
  );
  assert_eq!(waited.looks.get(), 1, "and polls no limit");
  drop(reserve);
  drop(permit);

  let quick = Tally::default();
  let mut send = broadcast.send_until(Single, Job(1), Scripted::never(&quick));
  assert!(matches!(poll_with(&mut send, &waker), Poll::Ready(Ok(()))));
  assert!(
    poll_with(&mut send, &waker).is_pending(),
    "a send that has answered answers `Pending`"
  );
  drop(send);
  assert_eq!(quick.looks.get(), 0, "and polls no limit");
}

/// A door with a limit, dropped while it waits, holds nothing: every unit it took is back, it has
/// left the line it waited in, and no send of the broadcast waits. Its limit is dropped once, and
/// a send's item is dropped with it.
#[test]
fn a_dropped_door_with_a_limit_holds_nothing() {
  let (broadcast, subs) = fanout::<Tracked>(&[1, 1]);
  let filler = StdArc::new(Book::default());
  subs[1]
    .tx
    .try_send(Single, Tracked::original(&filler))
    .unwrap();
  let (_, waker) = Probe::new();

  let reserving = Tally::default();
  let mut reserve = broadcast.reserve_until(Single, Scripted::never(&reserving));
  assert!(
    poll_with(&mut reserve, &waker).is_pending(),
    "the reserve waits at B, holding A"
  );
  drop(reserve);
  assert_eq!(
    reading(&subs[0]),
    (0, 0, 1, 0),
    "the reserve's unit in A is back"
  );
  assert_eq!(
    (reading(&subs[1]).3, broadcast.waiting()),
    (0, 0),
    "it left B's line, and no send waits"
  );
  assert_eq!(reserving.drops.get(), 1, "its limit was dropped once");

  let book = StdArc::new(Book::default());
  let sending = Tally::default();
  let mut send = broadcast.send_until(Single, Tracked::original(&book), Scripted::never(&sending));
  assert!(
    poll_with(&mut send, &waker).is_pending(),
    "the send waits at B, holding A"
  );
  drop(send);
  assert_eq!(
    reading(&subs[0]),
    (0, 0, 1, 0),
    "the send's unit in A is back"
  );
  assert_eq!(
    (reading(&subs[1]).3, broadcast.waiting()),
    (0, 0),
    "it left B's line, and no send waits"
  );
  assert_eq!(sending.drops.get(), 1, "its limit was dropped once");
  assert_eq!(book.dropped().len(), 1, "its item was dropped with it");
}

/// The doors with a deadline, blocking, through their private forms with a scripted deadline.
/// With room each answers at once, and looks at no deadline. A deadline that has passed already
/// makes each door its `try_` form: on a full subscriber each answers `Timeout`, a send's with its
/// item, after one look, and nothing waits. A send that waits gives up at its deadline: it hands
/// its item back in `Timeout`; every unit it took went back; it has left the line it waited in;
/// and no send of the broadcast waits.
#[test]
fn a_door_with_a_deadline_gives_up_and_holds_nothing_blocking() {
  let (broadcast, subs) = fanout::<Job>(&[1, 1]);
  let early = Tally::default();
  assert!(
    broadcast
      .reserve_parked(Single, &Scripted::at(&early, 1))
      .is_ok()
  );
  assert_eq!(
    early.looks.get(),
    0,
    "with room, the reserve looked at no deadline"
  );

  subs[1].tx.try_send(Single, Job(0)).unwrap();
  let passed = Tally::default();
  let deadline = Scripted::at(&passed, 1);
  assert_eq!(
    broadcast.reserve_parked(Single, &deadline).err(),
    Some(ReserveTimeoutError::Timeout)
  );
  assert_eq!(
    broadcast.send_parked(Single, Job(1), &deadline),
    Err(SendTimeoutError::Timeout(Job(1)))
  );
  assert_eq!(
    broadcast.route_parked(Job(2), &deadline),
    Err(SendTimeoutError::Timeout(Job(2)))
  );
  drop(deadline);
  assert_eq!(passed.looks.get(), 3, "each door looked once");
  assert_eq!(
    reading(&subs[0]),
    (0, 0, 1, 0),
    "A's unit went back each time"
  );
  assert_eq!(reading(&subs[1]).3, 0, "nothing waits at B");
  assert_eq!(broadcast.waiting(), 0);

  let waits = Tally::default();
  let deadline = Scripted::at(&waits, 2);
  assert_eq!(
    broadcast.send_parked(Single, Job(3), &deadline),
    Err(SendTimeoutError::Timeout(Job(3))),
    "the send gives up at its deadline, and hands its item back"
  );
  drop(deadline);
  assert_eq!(
    waits.looks.get(),
    2,
    "the deadline passed once the send waited"
  );
  assert_eq!(
    reading(&subs[0]),
    (0, 0, 1, 0),
    "A's unit is back once the send gave up"
  );
  assert_eq!(reading(&subs[1]).3, 0, "it left B's line");
  assert_eq!(broadcast.waiting(), 0, "no send of the broadcast waits");
}

/// A zero timeout is the `try_` door. With room, the send commits at once; on a full subscriber
/// the reserve answers `Timeout`, and the send and the route `Timeout` with their item; with no
/// subscriber, each answers `NoSubscribers`, the send and the route with their item. Nothing waits.
/// That a zero timeout takes no deadline, and reads no clock for one, is not seen here: every
/// native target has a clock.
#[test]
fn a_zero_timeout_is_the_try_door_blocking() {
  let zero = Duration::ZERO;
  let (broadcast, subs) = fanout::<Job>(&[1, 1]);
  assert_eq!(
    broadcast.send_timeout_blocking(Single, Job(0), zero),
    Ok(()),
    "with room, the send commits"
  );
  assert_eq!(
    broadcast.reserve_timeout_blocking(Single, zero).err(),
    Some(ReserveTimeoutError::Timeout),
    "a full subscriber: the reserve times out"
  );
  assert_eq!(
    broadcast.send_timeout_blocking(Single, Job(1), zero),
    Err(SendTimeoutError::Timeout(Job(1))),
    "a full subscriber: the send hands its item back"
  );
  assert_eq!(
    broadcast.route_timeout_blocking(Job(2), zero),
    Err(SendTimeoutError::Timeout(Job(2))),
    "a full subscriber: the route hands its message back"
  );
  for sub in &subs {
    assert_eq!(
      reading(sub),
      (1, 0, 0, 0),
      "the first item, and nothing held"
    );
  }
  assert_eq!(broadcast.waiting(), 0);

  for sub in &subs {
    assert!(broadcast.unsubscribe(sub.id));
  }
  assert_eq!(
    broadcast.reserve_timeout_blocking(Single, zero).err(),
    Some(ReserveTimeoutError::NoSubscribers)
  );
  assert_eq!(
    broadcast.send_timeout_blocking(Single, Job(3), zero),
    Err(SendTimeoutError::NoSubscribers(Job(3)))
  );
  assert_eq!(
    broadcast.route_timeout_blocking(Job(4), zero),
    Err(SendTimeoutError::NoSubscribers(Job(4)))
  );
}

/// A route takes its deadline before it reads its message's lane, so the time `lane` takes counts
/// against the timeout. The one subscriber is full, and `lane` sleeps three times the timeout: the
/// deadline has passed once `lane` returns, so the route answers `Timeout`, with the message, and
/// joins no line. A helper frees room only once it sees a send in line, as a route that took its
/// deadline after `lane` would be; it sees none. Only `lane`'s sleep is timed, and a sleep is never
/// shorter than asked, so a slow runner cannot turn the law red.
#[test]
#[cfg_attr(miri, ignore = "real time")]
fn a_route_takes_its_deadline_before_it_reads_its_lane_blocking() {
  let timeout = Duration::from_millis(200);
  let broadcast = Broadcast::<Slow>::new();
  let (tx, rx) = bounded::<Slow>(cap(1)).unwrap();
  broadcast.subscribe(tx.clone()).unwrap();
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
    let routed = broadcast.route_timeout_blocking(Slow(timeout * 3), timeout);
    answered.store(true, SeqCst);
    routed
  });
  assert!(
    matches!(routed, Err(SendTimeoutError::Timeout(_))),
    "the deadline was taken before the lane was read"
  );
  assert_eq!(tx.snapshot().queued(Single), 1, "nothing was committed");
}

/// A timeout too large to add to now is no limit: the door is its `_blocking` form. With room, the
/// reserve answers its permit. With no subscriber, the reserve, the send and the route each answer
/// `NoSubscribers` through the conversion of the error of their door with no limit, the send and
/// the route with their item.
#[test]
fn a_timeout_too_large_to_add_is_no_limit() {
  let broadcast = Broadcast::<Job>::new();
  let sub = join(&broadcast, 1);
  assert!(
    broadcast
      .reserve_timeout_blocking(Single, Duration::MAX)
      .is_ok()
  );
  assert!(broadcast.unsubscribe(sub.id));
  assert_eq!(
    broadcast
      .reserve_timeout_blocking(Single, Duration::MAX)
      .err(),
    Some(ReserveTimeoutError::NoSubscribers)
  );
  assert_eq!(
    broadcast.send_timeout_blocking(Single, Job(1), Duration::MAX),
    Err(SendTimeoutError::NoSubscribers(Job(1)))
  );
  assert_eq!(
    broadcast.route_timeout_blocking(Job(2), Duration::MAX),
    Err(SendTimeoutError::NoSubscribers(Job(2)))
  );
}

/// Each routed door reads its message's lane once, on every path: committed at once, refused at
/// once, given up at a limit or a deadline that had come, granted after a wait, and parked until a
/// receive freed room.
#[test]
fn each_routed_door_reads_the_lane_once() {
  let (broadcast, subs) = fanout::<Note<Single>>(&[1, 1]);
  let (probe, waker) = Probe::new();
  // Takes the item each subscriber holds, so that room comes back in both.
  let drain = || {
    for sub in &subs {
      assert!(take(sub).is_some(), "the subscriber held an item");
    }
  };

  let (msg, reads) = Note::new(Single, 1);
  assert!(matches!(
    poll_with(&mut broadcast.route(msg), &waker),
    Poll::Ready(Ok(()))
  ));
  assert_eq!(reads.get(), 1, "route, committed at once");
  // Both subscribers are full from here.
  let (msg, reads) = Note::new(Single, 2);
  assert!(matches!(
    broadcast.try_route(msg),
    Err(TrySendError::Full(_))
  ));
  assert_eq!(reads.get(), 1, "try_route, refused as full");
  let come = Tally::default();
  let (msg, reads) = Note::new(Single, 3);
  assert!(matches!(
    poll_with(
      &mut broadcast.route_until(msg, Scripted::at(&come, 1)),
      &waker
    ),
    Poll::Ready(Err(SendTimeoutError::Timeout(_)))
  ));
  assert_eq!(
    reads.get(),
    1,
    "route_until, given up at a limit that had come"
  );
  let (msg, reads) = Note::new(Single, 4);
  assert!(matches!(
    broadcast.route_timeout_blocking(msg, Duration::ZERO),
    Err(SendTimeoutError::Timeout(_))
  ));
  assert_eq!(reads.get(), 1, "route_timeout_blocking, of a zero timeout");
  let (msg, reads) = Note::new(Single, 5);
  assert!(matches!(
    broadcast.route_deadline_blocking(msg, Instant::now()),
    Err(SendTimeoutError::Timeout(_))
  ));
  assert_eq!(
    reads.get(),
    1,
    "route_deadline_blocking, of a deadline that had passed"
  );

  let (msg, reads) = Note::new(Single, 6);
  let mut sending = broadcast.route(msg);
  assert!(
    poll_with(&mut sending, &waker).is_pending(),
    "the route waits"
  );
  drain();
  assert!(probe.take(), "the receives granted the waiting route");
  assert!(matches!(
    poll_with(&mut sending, &waker),
    Poll::Ready(Ok(()))
  ));
  drop(sending);
  assert_eq!(reads.get(), 1, "route, granted after a wait");

  let parked = Tally::default();
  let (msg, reads) = Note::new(Single, 7);
  assert!(
    broadcast
      .route_parked(msg, &Scripted::with(&parked, usize::MAX, 2, drain))
      .is_ok()
  );
  assert_eq!(
    reads.get(),
    1,
    "a blocking route, parked until a receive freed room"
  );

  drain();
  let (msg, reads) = Note::new(Single, 8);
  assert!(broadcast.route_blocking(msg).is_ok());
  assert_eq!(reads.get(), 1, "route_blocking, committed at once");
  drain();
  let (msg, reads) = Note::new(Single, 9);
  assert!(
    broadcast
      .route_timeout_blocking(msg, Duration::from_secs(3600))
      .is_ok()
  );
  assert_eq!(reads.get(), 1, "route_timeout_blocking, committed at once");
}

/// A permit refuses a message of another lane before anything is committed, and gives back both
/// the message and its room in every subscriber: the reserve that waits behind it in the first
/// subscriber's line is woken, and granted. The message's lane was read once.
#[test]
fn a_permit_refuses_a_message_of_another_lane() {
  let broadcast = Broadcast::<Note<Three>, Three, Strict>::new();
  let mut subs: Vec<Sub<Note<Three>, Three, Strict>> =
    (0..2).map(|_| join_lanes(&broadcast, 1)).collect();
  in_order(&broadcast, &mut subs);
  let permit = broadcast.try_reserve(Three::A).unwrap();
  let (probe, waker) = Probe::new();
  let mut waiting = subs[0].tx.reserve(Three::A);
  assert!(
    poll_with(&mut waiting, &waker).is_pending(),
    "a plain reserve waits behind the permit"
  );

  let (msg, reads) = Note::new(Three::B, 7);
  let routed = permit.route(msg);
  assert!(
    matches!(routed, Err(RouteError::WrongLane(ref back)) if back.serial == 7),
    "a message of another lane is refused, and handed back"
  );
  assert_eq!(reads.get(), 1, "its lane was read once");
  assert!(
    probe.take(),
    "the refused permit's room went to the reserve in its line"
  );
  assert!(matches!(
    poll_with(&mut waiting, &waker),
    Poll::Ready(Ok(_))
  ));
  drop(waiting);
  for sub in &subs {
    let snapshot = sub.tx.snapshot();
    for lane in Three::ALL {
      assert_eq!(
        snapshot.committed(lane),
        0,
        "{lane:?}: nothing was committed"
      );
    }
  }
  assert_eq!(
    subs[1].tx.snapshot().remaining(Three::A),
    1,
    "the second subscriber's unit is back"
  );
}

/// A permit checks the message's lane first. From a permit whose every subscriber has left, a
/// message of another lane is still refused as `WrongLane`, and one of the permit's own lane comes
/// back as `NoSubscribers`. Every unit is back.
#[test]
fn the_lane_check_comes_before_no_subscribers() {
  let broadcast = Broadcast::<Note<Three>, Three, Strict>::new();
  let sub = join_lanes(&broadcast, 2);
  let first = broadcast.try_reserve(Three::A).unwrap();
  let second = broadcast.try_reserve(Three::A).unwrap();
  assert!(broadcast.unsubscribe(sub.id));
  let (msg, _) = Note::new(Three::B, 1);
  assert!(
    matches!(first.route(msg), Err(RouteError::WrongLane(ref back)) if back.serial == 1),
    "a message of another lane reads `WrongLane`"
  );
  let (msg, _) = Note::new(Three::A, 2);
  assert!(
    matches!(second.route(msg), Err(RouteError::NoSubscribers(ref back)) if back.serial == 2),
    "a message of the permit's lane comes back"
  );
  assert_eq!(
    sub.tx.snapshot().remaining(Three::A),
    2,
    "both permits' units are back"
  );
}

/// Where a message's `lane` panics inside a permit's `route`, every unit of the permit goes back
/// before the unwind drops the message: the message's drop finds its subscriber's one unit free.
#[test]
fn a_lane_that_panics_gives_the_room_back_before_the_message_drops() {
  let broadcast = Broadcast::<Unwinding>::new();
  let (tx, _rx) = bounded::<Unwinding>(cap(1)).unwrap();
  broadcast.subscribe(tx.clone()).unwrap();
  let seen = StdArc::new(AtomicUsize::new(usize::MAX));
  let msg = Unwinding {
    tx: tx.clone(),
    seen: seen.clone(),
  };
  let permit = broadcast.try_reserve(Single).unwrap();
  assert!(catch_unwind(AssertUnwindSafe(move || permit.route(msg))).is_err());
  assert_eq!(
    seen.load(SeqCst),
    1,
    "the room was back when the message dropped"
  );
  assert_eq!(tx.snapshot().remaining(Single), 1);
}

/// All or nothing, without waiting, through `try_send`. Three subscribers, the last one full:
/// `try_send` hands the item back as `Full`, and at every subscriber nothing was committed,
/// nothing is held, and what remains is what remained before.
#[test]
fn a_send_that_never_waits_commits_to_all_or_none() {
  let (broadcast, subs) = fanout::<u32>(&[2, 2, 2]);
  subs[2].tx.try_send(Single, 0).unwrap();
  subs[2].tx.try_send(Single, 0).unwrap();
  let before: Vec<_> = subs.iter().map(reading).collect();
  let committed: Vec<u64> = subs
    .iter()
    .map(|sub| sub.tx.snapshot().committed(Single))
    .collect();

  assert_eq!(broadcast.try_send(Single, 7), Err(TrySendError::Full(7)));
  for (at, sub) in subs.iter().enumerate() {
    assert_eq!(
      reading(sub),
      before[at],
      "subscriber {at} holds what it held before"
    );
    assert_eq!(reading(sub).1, 0, "no unit of subscriber {at} is held");
    assert_eq!(sub.tx.snapshot().committed(Single), committed[at]);
  }
  assert_eq!(broadcast.waiting(), 0, "it never waits");
}

/// A `Clone` that panics in a one-step send commits nothing. Three subscribers; the item's second
/// clone panics, inside the poll of `send`. No subscriber holds the item, and every unit is back;
/// the one copy made, and then the item, were each dropped once, by the unwind, and every unit was
/// back by then. The future holds nothing after it: polled again, it answers `Pending`, and its
/// drop drops nothing and gives nothing back.
#[test]
fn a_clone_that_panics_in_a_one_step_send_commits_nothing() {
  let (broadcast, subs) = fanout::<Tracked>(&[1, 1, 1]);
  let book = StdArc::new(Book::default());
  book.clone_panics_at.store(2, SeqCst);
  let senders: Vec<Sender<Tracked>> = subs.iter().map(|sub| sub.tx.clone()).collect();
  book.watch(move || {
    senders
      .iter()
      .all(|tx| tx.snapshot().remaining(Single) == 1)
  });

  let (_, waker) = Probe::new();
  let mut sending = broadcast.send(Single, Tracked::original(&book));
  let polled = catch_unwind(AssertUnwindSafe(|| poll_with(&mut sending, &waker)));
  book.unwatch();
  assert_eq!(
    polled.map(|_| ()).map_err(message),
    Err("a clone that panics".to_owned())
  );
  for sub in &subs {
    assert_eq!(
      reading(sub),
      (0, 0, 1, 0),
      "nothing is committed, and every unit is back"
    );
  }
  let unwound = |copy| Dropped {
    copy,
    unwinding: true,
    watched: true,
  };
  assert_eq!(
    book.dropped(),
    [unwound(1), unwound(0)],
    "the copy made, then the item, each once, with every unit back first"
  );
  assert!(
    poll_with(&mut sending, &waker).is_pending(),
    "the future holds nothing: polled again, it answers `Pending`"
  );
  drop(sending);
  assert_eq!(book.dropped().len(), 2, "its drop drops nothing more");
  for sub in &subs {
    assert_eq!(reading(sub), (0, 0, 1, 0), "and gives nothing back");
  }
}

/// A `stamp` that panics in a one-step send commits nothing. Three subscribers, each under its own
/// policy; the second subscriber's `stamp` panics, inside the poll of `send`. The first's was read,
/// and no subscriber holds the item: every stamp is read before the first push. Every unit is
/// back, and each copy was dropped once. The future holds nothing after it: polled again, it
/// answers `Pending`.
#[test]
fn a_stamp_that_panics_in_a_one_step_send_commits_nothing() {
  let broadcast = Broadcast::<Tracked, Three, Stamper>::new();
  let mut subs: Vec<_> = (0..3).map(|_| join_three(&broadcast, 0)).collect();
  in_order(&broadcast, &mut subs);
  let book = StdArc::new(Book::default());

  subs[1].tx.policy().armed.store(true, SeqCst);
  let (_, waker) = Probe::new();
  let mut sending = broadcast.send(Three::B, Tracked::original(&book));
  let polled = catch_unwind(AssertUnwindSafe(|| poll_with(&mut sending, &waker)));
  subs[1].tx.policy().armed.store(false, SeqCst);
  assert_eq!(
    polled.map(|_| ()).map_err(message),
    Err("a stamp that panics".to_owned())
  );
  let stamps: Vec<usize> = subs
    .iter()
    .map(|sub| sub.tx.policy().stamps.load(SeqCst))
    .collect();
  assert_eq!(stamps, [1, 1, 0], "the stamps are read in the order");
  for sub in &subs {
    let snapshot = sub.tx.snapshot();
    assert_eq!(
      (snapshot.queued(Three::B), snapshot.remaining(Three::B)),
      (0, 1),
      "nothing is committed, and every unit is back"
    );
  }
  let copies: Vec<usize> = book.dropped().iter().map(|dropped| dropped.copy).collect();
  assert_eq!(
    copies,
    [1, 2, 0],
    "the two copies, then the item, each once"
  );
  assert!(
    poll_with(&mut sending, &waker).is_pending(),
    "the future holds nothing: polled again, it answers `Pending`"
  );
}

/// A dead subscriber holds no committing door. Two subscribers, the second closed before the send,
/// through each of the twelve doors: the send commits to the first, and the second's departure is
/// all it leaves. Then through each door's future, polled by hand: the second subscriber is full,
/// the send waits at it, and its channel closes. The close wakes the send, and its next poll
/// commits to the first in the same way.
#[test]
fn a_dead_subscriber_holds_no_committing_door() {
  for door in Committing::ALL {
    let (broadcast, subs) = fanout::<Job>(&[1, 1]);
    assert!(subs[1].rx.close());
    assert_eq!(
      door.send(&broadcast, Job(7)),
      Answer::Sent,
      "{door:?}: the dead subscriber does not hold the send"
    );
    departed_alone(&broadcast, &subs, &format!("{door:?}"));
  }
  for door in Committing::ALL {
    let (broadcast, subs) = fanout::<Job>(&[1, 1]);
    let held = subs[1].tx.try_reserve(Single).unwrap();
    let Some(answer) = door.send_past_a_close(&broadcast, Job(7), &subs[1]) else {
      continue;
    };
    drop(held);
    assert_eq!(
      answer,
      Answer::Sent,
      "{door:?}, waiting: the dead subscriber does not hold the send"
    );
    departed_alone(&broadcast, &subs, &format!("{door:?}, waiting"));
  }
}

/// A subscriber closed after the grant departs at a permit's `route`: the route commits to the
/// other, and the departure is all the dead one leaves.
#[test]
fn a_subscriber_closed_after_the_grant_departs_at_a_permits_route() {
  let (broadcast, subs) = fanout::<Job>(&[1, 1]);
  let permit = broadcast.try_reserve(Single).unwrap();
  assert!(subs[1].rx.close());
  assert_eq!(
    (broadcast.subscriber_count(), broadcast.take_departed()),
    (2, None),
    "a departure is found only by a send"
  );
  assert_eq!(permit.route(Job(7)), Ok(()));
  departed_alone(&broadcast, &subs, "a permit's route");
}

/// No subscriber: each of the twelve doors refuses by name, and hands its item back. A permit
/// whose subscribers have all left hands back the message its `route` was given, and every unit
/// is back. And the refusal is not final: after a `subscribe`, each door commits.
#[test]
fn a_broadcast_with_no_subscriber_refuses_every_committing_door() {
  let broadcast = Broadcast::<Job>::new();
  for door in Committing::ALL {
    assert_eq!(
      door.send(&broadcast, Job(1)),
      Answer::NoSubscribers(Job(1)),
      "{door:?}: refused by name, with the item"
    );
  }

  let first = join(&broadcast, 1);
  let second = join(&broadcast, 1);
  let permit = broadcast.try_reserve(Single).unwrap();
  assert!(broadcast.unsubscribe(first.id));
  assert!(broadcast.unsubscribe(second.id));
  assert_eq!(
    permit.route(Job(2)),
    Err(RouteError::NoSubscribers(Job(2))),
    "none of the permit's subscribers is left"
  );
  assert_eq!(reading(&first), (0, 0, 1, 0));
  assert_eq!(reading(&second), (0, 0, 1, 0));

  let third = join(&broadcast, 1);
  for door in Committing::ALL {
    assert_eq!(
      door.send(&broadcast, Job(3)),
      Answer::Sent,
      "{door:?}: after a `subscribe`, the send commits"
    );
    assert_eq!(take(&third), Some(Job(3)), "{door:?}");
  }
}

/// A departure that a `try_send` finds wakes the sends that wait right after its lock: before the
/// send goes on to its item's `Clone`. Three subscribers of three lanes; a reserve sleeps in the
/// first one's lane A, which is full. The third subscriber closes, which reaches no line the
/// reserve waits in. Another producer's `try_send` on lane B meets the closed subscriber and marks
/// its departure, and its item's `clone` then panics. The sleeping reserve was woken all the same,
/// and nothing was committed on lane B.
#[test]
fn a_departure_at_a_try_send_wakes_the_sends_that_wait() {
  let broadcast = Broadcast::<Tracked, Three, Strict>::new();
  let mut subs: Vec<Sub<Tracked, Three, Strict>> =
    (0..3).map(|_| join_lanes(&broadcast, 1)).collect();
  in_order(&broadcast, &mut subs);
  let book = StdArc::new(Book::default());
  subs[0]
    .tx
    .try_send(Three::A, Tracked::original(&book))
    .unwrap();
  let (probe, waker) = Probe::new();
  let mut reserve = broadcast.reserve(Three::A);
  assert!(
    poll_with(&mut reserve, &waker).is_pending(),
    "the reserve sleeps at the first subscriber's lane A"
  );
  assert_eq!(broadcast.waiting(), 1);
  assert!(subs[2].rx.close());
  assert!(
    !probe.take(),
    "the close reaches no line the reserve waits in"
  );

  let producer = broadcast.clone();
  book.clone_panics_at.store(1, SeqCst);
  let item = Tracked::original(&book);
  let sent = catch_unwind(AssertUnwindSafe(move || producer.try_send(Three::B, item)));
  book.clone_panics_at.store(0, SeqCst);
  assert_eq!(
    sent.map(|_| ()).map_err(message),
    Err("a clone that panics".to_owned())
  );
  assert!(
    probe.take(),
    "the departure's wakes ran before the item's clone panicked"
  );
  assert_eq!(broadcast.take_departed(), Some(subs[2].id));
  for sub in &subs {
    let snapshot = sub.tx.snapshot();
    assert_eq!(
      (snapshot.queued(Three::B), snapshot.remaining(Three::B)),
      (0, 1),
      "nothing was committed on lane B, and every unit is back"
    );
  }
  drop(reserve);
}

/// The doors reach a channel through nothing but the fan-out's reserve, its permit and its commit.
/// Read from the text of `broadcast.rs` and `broadcast/doors.rs`: neither names a lane's raw
/// doors, the channel's commit or its halves, or a unit made by hand, and neither has a `Drop` of
/// its own. A door that gave room back, or left a line, by itself would do the fan-out's work a
/// second time, outside the one record whose drop the fan-out's own laws hold.
#[test]
fn the_doors_name_no_raw_door_of_a_channel() {
  for (file, source) in [
    ("mod.rs", include_str!("../mod.rs")),
    ("broadcast/doors.rs", include_str!("../doors.rs")),
  ] {
    for word in [
      "poll_reserve",
      "leave_reserve",
      ".release(",
      ".release_and_wake(",
      ".release_into(",
      ".commit(",
      "land(",
      "dispatch_lane(",
      "stamp(",
      "lane_at(",
      "Unit::granted",
      "Drop for",
    ] {
      assert!(!source.contains(word), "`{file}` names `{word}`");
    }
  }
}

/// The errors of the doors are twins of the channel's: each says by name why the door refused, in
/// the words of the error it reads as; none shows the item; a send's hands its item back from
/// either variant; and each conversion keeps its variant.
#[test]
fn the_doors_errors_say_why_by_name() {
  fn is_an_error<E: core::error::Error>(_: &E) {}

  let timed_out = "timed out waiting for room in every subscriber";
  assert_eq!(
    TrySendError::Full(Opaque).to_string(),
    TryReserveError::Full.to_string()
  );
  assert_eq!(
    TrySendError::NoSubscribers(Opaque).to_string(),
    NoSubscribers::new().to_string()
  );
  assert_eq!(ReserveTimeoutError::Timeout.to_string(), timed_out);
  assert_eq!(
    ReserveTimeoutError::NoSubscribers.to_string(),
    NoSubscribers::new().to_string()
  );
  assert_eq!(SendTimeoutError::Timeout(Opaque).to_string(), timed_out);
  assert_eq!(
    SendTimeoutError::NoSubscribers(Opaque).to_string(),
    NoSubscribers::new().to_string()
  );
  assert_eq!(
    RouteError::WrongLane(Opaque).to_string(),
    crate::RouteError::WrongLane(()).to_string()
  );
  assert_eq!(
    RouteError::NoSubscribers(Opaque).to_string(),
    NoSubscribers::new().to_string()
  );

  assert_eq!(format!("{:?}", TrySendError::Full(Opaque)), "Full(..)");
  assert_eq!(
    format!("{:?}", TrySendError::NoSubscribers(Opaque)),
    "NoSubscribers(..)"
  );
  assert_eq!(
    format!("{:?}", SendTimeoutError::Timeout(Opaque)),
    "Timeout(..)"
  );
  assert_eq!(
    format!("{:?}", SendTimeoutError::NoSubscribers(Opaque)),
    "NoSubscribers(..)"
  );
  assert_eq!(
    format!("{:?}", RouteError::WrongLane(Opaque)),
    "WrongLane(..)"
  );
  assert_eq!(
    format!("{:?}", RouteError::NoSubscribers(Opaque)),
    "NoSubscribers(..)"
  );
  is_an_error(&TrySendError::Full(Opaque));
  is_an_error(&ReserveTimeoutError::Timeout);
  is_an_error(&SendTimeoutError::Timeout(Opaque));
  is_an_error(&RouteError::WrongLane(Opaque));

  assert_eq!(SendTimeoutError::Timeout(7).into_inner(), 7);
  assert_eq!(SendTimeoutError::NoSubscribers(8).into_inner(), 8);
  assert_eq!(
    ReserveTimeoutError::from(NoSubscribers::new()),
    ReserveTimeoutError::NoSubscribers,
    "a reserve's refusal converts as its variant"
  );
  assert_eq!(
    SendTimeoutError::from(SendError(9)),
    SendTimeoutError::NoSubscribers(9),
    "a send's refusal converts as its variant"
  );
}

/// The doors' futures need no pin, whatever their item, and show themselves. A law of the
/// compiler's: it holds where this compiles. A limit that needs no pin keeps its door's future
/// free of one.
#[test]
fn the_doors_futures_need_no_pin_and_show_themselves() {
  type Limit = core::future::Pending<()>;

  fn unpinned<X: Unpin>() {}
  fn shows<X: core::fmt::Debug>() {}

  unpinned::<Sending<'static, PhantomPinned, Single, DefaultPolicy<Single>>>();
  unpinned::<ReserveUntil<'static, PhantomPinned, Single, DefaultPolicy<Single>, Limit>>();
  unpinned::<SendingUntil<'static, PhantomPinned, Single, DefaultPolicy<Single>, Limit>>();
  shows::<Sending<'static, PhantomPinned, Single, DefaultPolicy<Single>>>();
  shows::<ReserveUntil<'static, PhantomPinned, Single, DefaultPolicy<Single>, Limit>>();
  shows::<SendingUntil<'static, PhantomPinned, Single, DefaultPolicy<Single>, Limit>>();
}

/// A fan-out whose subscriber B stays full, beside channels that subscribe during a walk: in the
/// order of their addresses, `later` channels, then A, which has room, then B, which holds an item.
/// A and B are subscribers. Answers the broadcast, the later channels' senders, the highest last,
/// and A and B.
#[cfg(not(loom))]
fn before_a_full_subscriber(
  later: usize,
) -> (Broadcast<Job>, Vec<Sender<Job>>, Sub<Job>, Sub<Job>) {
  let mut channels: Vec<(Sender<Job>, Receiver<Job>)> = (0..later + 2)
    .map(|_| bounded::<Job>(cap(1)).unwrap())
    .collect();
  channels.sort_by_key(|(tx, _)| tx.shared().address());
  let broadcast = Broadcast::<Job>::new();
  let mut join = |(tx, rx): (Sender<Job>, Receiver<Job>)| Sub {
    id: broadcast.subscribe(tx.clone()).unwrap(),
    tx,
    rx,
  };
  let b = channels.pop().map(&mut join).unwrap();
  let a = channels.pop().map(&mut join).unwrap();
  b.tx.try_send(Single, Job(0)).unwrap();
  let later = channels.into_iter().map(|(tx, _)| tx).collect();
  (broadcast, later, a, b)
}

/// Arms the hook of a walk's take on `broadcast`. Each run counts itself in `runs`, subscribes the
/// last channel of `later`, which sorts before every subscriber there is then, and arms the hook
/// again with the rest. So a walk that is walked again takes from the front each time, and runs the
/// hook once more.
#[cfg(not(loom))]
fn arm_changes(broadcast: &Broadcast<Job>, mut later: Vec<Sender<Job>>, runs: StdArc<AtomicUsize>) {
  let handle = broadcast.clone();
  broadcast.after_a_take(move || {
    runs.fetch_add(1, SeqCst);
    if let Some(tx) = later.pop() {
      handle.subscribe(tx).unwrap();
      arm_changes(&handle, later, runs);
    }
  });
}

/// A walk that spins is one backoff at a subscriber that stays full, whatever the set does: it is
/// not walked again, and its door waits on its record. B stays full throughout. Each time a walk
/// that joins no line takes a unit, a hook subscribes one more channel, which sorts before every
/// subscriber, three times in all, so a walk that went back for the present set would walk from
/// the front, and spin at B again.
///
/// - The two first walks that spin, the reserve's and a sending door's record's, which the timed
///   doors make once their deadline leaves time, each spin at B for as long as one walk does with
///   no change, run the hook once, and answer `Full`. Each is then polled: it holds the room of
///   every subscriber before B, and stands in B's line.
/// - `reserve_blocking` and `send_blocking`, each on a thread, do the same, and are granted once B
///   is drained.
#[cfg(not(loom))]
#[cfg_attr(miri, ignore = "real threads and a timeout")]
#[test]
fn a_walk_that_spins_is_one_backoff_whatever_the_set_does() {
  use crate::broadcast::shared::{Direct, Retries, Take};

  // One walk that spins at B, with no change of the set: the backoff that the others are held to.
  let backoff = {
    let (broadcast, _later, _a, _b) = before_a_full_subscriber(0);
    let mut reserve = broadcast.reserve(Single);
    let before = crate::channel::snoozes();
    let walked = reserve
      .try_now(Take::Spinning, &mut Retries::new())
      .map(drop);
    let snoozed = crate::channel::snoozes() - before;
    assert_eq!(walked, Err(TryReserveError::Full));
    snoozed
  };
  assert!(
    backoff > 0,
    "a walk that spins at a full subscriber snoozed"
  );

  for record in ["reserve", "sending"] {
    let (broadcast, later, a, b) = before_a_full_subscriber(3);
    let _hooks = Disarm(&broadcast);
    let runs = StdArc::new(AtomicUsize::new(0));
    arm_changes(&broadcast, later, runs.clone());
    let mut reserve = broadcast.reserve(Single);
    let mut direct = Direct::new(&broadcast, 0, Single);
    let before = crate::channel::snoozes();
    let walked = match record {
      "reserve" => reserve
        .try_now(Take::Spinning, &mut Retries::new())
        .map(drop),
      _ => direct.try_now(Take::Spinning, &mut Retries::new()),
    };
    let snoozed = crate::channel::snoozes() - before;
    let polled = match record {
      "reserve" => poll_with(&mut reserve, Waker::noop()).is_pending(),
      _ => direct
        .poll(&mut core::task::Context::from_waker(Waker::noop()))
        .is_pending(),
    };
    assert_eq!(walked, Err(TryReserveError::Full), "{record}");
    assert_eq!(
      snoozed, backoff,
      "{record}: the walk that spins was walked again when the set changed, and spun at B again"
    );
    assert_eq!(runs.load(SeqCst), 1, "{record}: one walk took a unit");
    assert!(polled, "{record}: the record waits at B");
    assert_eq!(reading(&a).1, 1, "{record}: the record holds A's unit");
    assert_eq!(reading(&b).3, 1, "{record}: the record stands in B's line");
  }

  for door in ["reserve_blocking", "send_blocking"] {
    let (broadcast, later, _a, b) = before_a_full_subscriber(3);
    let _hooks = Disarm(&broadcast);
    let runs = StdArc::new(AtomicUsize::new(0));
    arm_changes(&broadcast, later, runs.clone());
    let (snoozed, granted, waited, drained) = std::thread::scope(|scope| {
      let blocking = scope.spawn(|| {
        let before = crate::channel::snoozes();
        let granted = match door {
          "reserve_blocking" => broadcast.reserve_blocking(Single).map(drop).is_ok(),
          _ => broadcast.send_blocking(Single, Job(1)).is_ok(),
        };
        (crate::channel::snoozes() - before, granted)
      });
      let deadline = Instant::now() + Duration::from_secs(5);
      while reading(&b).3 == 0 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(1));
      }
      let waited = reading(&b).3;
      let drained = take(&b);
      let (snoozed, granted) = blocking.join().unwrap();
      (snoozed, granted, waited, drained)
    });
    assert_eq!(drained, Some(Job(0)), "{door}: B held its item");
    assert!(granted, "{door}: the door was granted once B was drained");
    assert_eq!(
      snoozed, backoff,
      "{door}: the door's first walk was walked again when the set changed, and spun at B again"
    );
    assert_eq!(runs.load(SeqCst), 1, "{door}: one walk took a unit");
    assert_eq!(waited, 1, "{door}: the door stood in B's line");
  }
}

/// A timed door that meets a full subscriber while the set changes waits in that subscriber's
/// line, and times out by its deadline. B stays full; the hook of a walk's take subscribes a
/// channel before every subscriber, three times in all. `reserve_timeout_blocking` and
/// `send_timeout_blocking`, each on a thread with a timeout of 300 ms: each spins at B for one
/// backoff at most, stands in B's line, answers `Timeout` within its deadline and a margin, and
/// holds nothing after.
#[cfg(not(loom))]
#[cfg_attr(miri, ignore = "real threads and a timeout")]
#[test]
fn a_timed_door_waits_out_its_deadline_while_the_set_changes() {
  use crate::broadcast::shared::{Retries, Take};

  let backoff = {
    let (broadcast, _later, _a, _b) = before_a_full_subscriber(0);
    let mut reserve = broadcast.reserve(Single);
    let before = crate::channel::snoozes();
    let walked = reserve
      .try_now(Take::Spinning, &mut Retries::new())
      .map(drop);
    let snoozed = crate::channel::snoozes() - before;
    assert_eq!(walked, Err(TryReserveError::Full));
    snoozed
  };
  let timeout = Duration::from_millis(300);
  for door in ["reserve_timeout_blocking", "send_timeout_blocking"] {
    let (broadcast, later, a, b) = before_a_full_subscriber(3);
    let _hooks = Disarm(&broadcast);
    let runs = StdArc::new(AtomicUsize::new(0));
    arm_changes(&broadcast, later, runs);
    let (snoozed, timed_out, took, waited) = std::thread::scope(|scope| {
      let timed = scope.spawn(|| {
        let before = crate::channel::snoozes();
        let start = Instant::now();
        let timed_out = match door {
          "reserve_timeout_blocking" => matches!(
            broadcast.reserve_timeout_blocking(Single, timeout),
            Err(ReserveTimeoutError::Timeout)
          ),
          _ => matches!(
            broadcast.send_timeout_blocking(Single, Job(1), timeout),
            Err(SendTimeoutError::Timeout(Job(1)))
          ),
        };
        (
          crate::channel::snoozes() - before,
          timed_out,
          start.elapsed(),
        )
      });
      let deadline = Instant::now() + Duration::from_secs(5);
      while reading(&b).3 == 0 && Instant::now() < deadline && !timed.is_finished() {
        std::thread::sleep(Duration::from_millis(1));
      }
      let waited = reading(&b).3;
      let (snoozed, timed_out, took) = timed.join().unwrap();
      (snoozed, timed_out, took, waited)
    });
    assert!(timed_out, "{door}: the door answered `Timeout`");
    assert!(
      took >= timeout && took < timeout + Duration::from_secs(2),
      "{door}: the door timed out at its deadline, after {took:?}"
    );
    assert!(
      snoozed <= backoff,
      "{door}: the door spun at B for more than one backoff"
    );
    assert_eq!(waited, 1, "{door}: the door stood in B's line");
    assert_eq!(reading(&a).1, 0, "{door}: A's unit is back");
    assert_eq!(reading(&b).3, 0, "{door}: the door left B's line");
  }
}

/// Arms the hook of a walk's take on `broadcast`, until `stop` reads true: each run takes `z` into
/// the set or out of it, by turns, and arms the hook again. `z` sorts before every subscriber, so a
/// walk that goes back for the present set walks from the front, and its first take runs the hook
/// again: under such a walk, every walk changes the set.
#[cfg(not(loom))]
fn arm_toggles(
  broadcast: &Broadcast<Job>,
  z: Sender<Job>,
  subscribed: Option<SubscriberId>,
  stop: StdArc<AtomicBool>,
) {
  let handle = broadcast.clone();
  broadcast.after_a_take(move || {
    if stop.load(SeqCst) {
      return;
    }
    let subscribed = match subscribed {
      Some(id) => {
        handle.unsubscribe(id);
        None
      }
      None => handle.subscribe(z.clone()).ok(),
    };
    arm_toggles(&handle, z, subscribed, stop);
  });
}

/// A door with a deadline or a limit looks at it whatever the set does: its first walk goes back
/// for the present set once at most. B stays full; the hook of every take of a walk that joins no
/// line takes a channel that sorts before every subscriber into the set or out of it, by turns. The
/// channel is open, so a walk takes a unit in it, and every take changes the set: a walk that went
/// back for every change would never end. Each door, on a thread:
///
/// - `reserve_timeout_blocking` and `send_timeout_blocking`, with 200 ms, answer `Timeout` within
///   a margin of their deadline: their first walk ended, the door read its deadline, and waited at
///   B.
/// - `reserve_until` and `send_until`, whose limit is complete already, answer `Timeout` at their
///   first poll.
///
/// A watchdog stops the changes two seconds past the deadline, so a door whose first walk would not
/// end still returns, and the law fails by its own assertion.
#[cfg(not(loom))]
#[cfg_attr(miri, ignore = "real threads and a timeout")]
#[test]
fn a_doors_first_walk_reads_its_deadline_whatever_the_set_does() {
  let timeout = Duration::from_millis(200);
  for door in [
    "reserve_timeout_blocking",
    "send_timeout_blocking",
    "reserve_until",
    "send_until",
  ] {
    let Beside {
      broadcast,
      a,
      b,
      free: z,
      open: _open,
    } = a_full_subscriber_beside(Free::First);
    let _hooks = Disarm(&broadcast);
    let stop = StdArc::new(AtomicBool::new(false));
    arm_toggles(&broadcast, z, None, stop.clone());
    let (timed_out, took) = std::thread::scope(|scope| {
      let timed = scope.spawn(|| {
        let start = Instant::now();
        let timed_out = match door {
          "reserve_timeout_blocking" => matches!(
            broadcast.reserve_timeout_blocking(Single, timeout),
            Err(ReserveTimeoutError::Timeout)
          ),
          "send_timeout_blocking" => matches!(
            broadcast.send_timeout_blocking(Single, Job(1), timeout),
            Err(SendTimeoutError::Timeout(Job(1)))
          ),
          "reserve_until" => matches!(
            poll_with(
              &mut broadcast.reserve_until(Single, core::future::ready(())),
              Waker::noop()
            ),
            Poll::Ready(Err(ReserveTimeoutError::Timeout))
          ),
          _ => matches!(
            poll_with(
              &mut broadcast.send_until(Single, Job(1), core::future::ready(())),
              Waker::noop()
            ),
            Poll::Ready(Err(SendTimeoutError::Timeout(Job(1))))
          ),
        };
        (timed_out, start.elapsed())
      });
      let watchdog = Instant::now() + timeout + Duration::from_secs(2);
      while !timed.is_finished() && Instant::now() < watchdog {
        std::thread::sleep(Duration::from_millis(1));
      }
      stop.store(true, SeqCst);
      timed.join().unwrap()
    });
    assert!(
      took < timeout + Duration::from_secs(1),
      "{door}: the door read its deadline only after {took:?}"
    );
    assert!(timed_out, "{door}: the door answered `Timeout`");
    assert_eq!(reading(&a).1, 0, "{door}: A's unit is back");
    assert_eq!(reading(&b).3, 0, "{door}: the door left B's line");
  }
}

/// Where the channel that a law changes the set with sorts, against the two subscribers of
/// [`a_full_subscriber_beside`].
#[cfg(not(loom))]
#[derive(Clone, Copy)]
enum Free {
  /// Before both: a send that takes it in walks from the front, and keeps nothing.
  First,
  /// After both: a send that takes it in keeps its unit in A and its place in B's line.
  Last,
}

/// `n` channels of capacity one, in the order of their addresses, with their receivers: none is a
/// subscriber.
#[cfg(not(loom))]
fn by_address(n: usize) -> Vec<(Sender<Job>, Receiver<Job>)> {
  let mut channels: Vec<(Sender<Job>, Receiver<Job>)> =
    (0..n).map(|_| bounded::<Job>(cap(1)).unwrap()).collect();
  channels.sort_by_key(|(tx, _)| tx.shared().address());
  channels
}

/// `channel`, subscribed to `broadcast`.
#[cfg(not(loom))]
fn subscribed(broadcast: &Broadcast<Job>, (tx, rx): (Sender<Job>, Receiver<Job>)) -> Sub<Job> {
  Sub {
    id: broadcast.subscribe(tx.clone()).unwrap(),
    tx,
    rx,
  }
}

/// A fan-out of two subscribers, in the order of their addresses, beside a third channel, open and
/// no subscriber ([`a_full_subscriber_beside`]).
#[cfg(not(loom))]
struct Beside {
  broadcast: Broadcast<Job>,
  /// The first subscriber, which has room.
  a: Sub<Job>,
  /// The second, which holds an item.
  b: Sub<Job>,
  /// The third channel's sender.
  free: Sender<Job>,
  /// Its receiver, which keeps it open.
  open: Receiver<Job>,
}

/// A, which has room, and B, which holds an item, subscribers in the order of their addresses,
/// beside a third channel, open and no subscriber, which sorts as `free` says.
#[cfg(not(loom))]
fn a_full_subscriber_beside(free: Free) -> Beside {
  let mut channels = by_address(3);
  let (tx, rx) = match free {
    Free::First => channels.remove(0),
    Free::Last => channels.pop().unwrap(),
  };
  let broadcast = Broadcast::<Job>::new();
  let b = subscribed(&broadcast, channels.pop().unwrap());
  let a = subscribed(&broadcast, channels.pop().unwrap());
  b.tx.try_send(Single, Job(0)).unwrap();
  Beside {
    broadcast,
    a,
    b,
    free: tx,
    open: rx,
  }
}

/// Where a law's hook runs, in a send through its broadcast.
#[cfg(not(loom))]
#[derive(Clone, Copy)]
enum Hook {
  /// Right after a reconcile, with every lock let go: before the send reads the version again.
  AfterAReconcile,
  /// In a wait's poll, right before it listens.
  BeforeAListen,
}

/// Arms the hook `at` on `broadcast` for `left` runs more: each run counts itself in `runs`, takes
/// `z` into the set or out of it, by turns, and arms the hook again, for one run fewer.
#[cfg(not(loom))]
fn arm_toggles_at(
  at: Hook,
  broadcast: &Broadcast<Job>,
  z: Sender<Job>,
  subscribed: Option<SubscriberId>,
  runs: StdArc<AtomicUsize>,
  left: usize,
) {
  let Some(left) = left.checked_sub(1) else {
    return;
  };
  let handle = broadcast.clone();
  let run = move || {
    runs.fetch_add(1, SeqCst);
    let subscribed = match subscribed {
      Some(id) => {
        assert!(handle.unsubscribe(id), "the channel was a subscriber");
        None
      }
      None => Some(handle.subscribe(z.clone()).unwrap()),
    };
    arm_toggles_at(at, &handle, z, subscribed, runs, left);
  };
  match at {
    Hook::AfterAReconcile => broadcast.after_a_reconcile(run),
    Hook::BeforeAListen => broadcast.before_a_listen(run),
  }
}

/// A door's walks, and each poll of its wait, go back for the present set once at most, whatever
/// the set does between a reconcile and the next read of the version. A has room and B holds an
/// item. A hook that runs right after every reconcile of a send takes a channel that sorts before
/// both into the set or out of it, by turns, eight times at most: a send that went back at every
/// change would reconcile nine times. The handle has seen no set, so a door's first walk takes the
/// set under the lock, and that first taking is no going back.
///
/// - A deadline, or a limit, that has come at its first look: `reserve_parked`, `send_parked`,
///   `reserve_until` and `send_until` each answer `Timeout`, and the hook had run twice by that
///   look, for the first walk's taking of the set and its one going back.
/// - A deadline that comes at its second look: `reserve_parked` and `send_parked` answer `Timeout`,
///   and the hook had run three times by then. The door's walk that spins went back no more, and
///   took no unit; the wait's one poll went back once, and answered `Pending` to its driver.
///
/// Each door holds nothing after, and is in no line.
#[cfg(not(loom))]
#[test]
fn a_change_after_each_reconcile_keeps_no_door_from_its_deadline() {
  for (door, fires) in [
    ("reserve_parked", 1),
    ("send_parked", 1),
    ("reserve_until", 1),
    ("send_until", 1),
    ("reserve_parked", 2),
    ("send_parked", 2),
  ] {
    let Beside {
      broadcast,
      a,
      b,
      free: z,
      open: _open,
    } = a_full_subscriber_beside(Free::First);
    let _hooks = Disarm(&broadcast);
    let runs = StdArc::new(AtomicUsize::new(0));
    arm_toggles_at(Hook::AfterAReconcile, &broadcast, z, None, runs.clone(), 8);
    let tally = Tally::default();
    let looked = Cell::new(None);
    let script = Scripted::with(&tally, fires, fires, || looked.set(Some(runs.load(SeqCst))));
    let timed_out = match door {
      "reserve_parked" => matches!(
        broadcast.reserve_parked(Single, &script),
        Err(ReserveTimeoutError::Timeout)
      ),
      "send_parked" => matches!(
        broadcast.send_parked(Single, Job(1), &script),
        Err(SendTimeoutError::Timeout(Job(1)))
      ),
      "reserve_until" => matches!(
        poll_with(&mut broadcast.reserve_until(Single, script), Waker::noop()),
        Poll::Ready(Err(ReserveTimeoutError::Timeout))
      ),
      _ => matches!(
        poll_with(
          &mut broadcast.send_until(Single, Job(1), script),
          Waker::noop()
        ),
        Poll::Ready(Err(SendTimeoutError::Timeout(Job(1))))
      ),
    };
    assert!(
      timed_out,
      "{door} at look {fires}: the door answered `Timeout`"
    );
    assert_eq!(
      looked.get(),
      Some(fires + 1),
      "{door} at look {fires}: the reconciles by the door's look, each a run of the hook"
    );
    assert_eq!(reading(&a).1, 0, "{door} at look {fires}: A's unit is back");
    assert_eq!(
      reading(&b).3,
      0,
      "{door} at look {fires}: the door is in no line"
    );
  }
}

/// A wait's poll goes back for the present set once at most, whatever the set does right before
/// each of its listens. Where it would go back again, it keeps its unit and its place in line,
/// wakes its own waker, and answers `Pending`, so that its driver looks at the deadline or the
/// limit before the next poll. A has room, B holds an item, and a channel sorts after both. A hook
/// that runs in a wait's poll right before it listens takes that channel into the set or out of
/// it, by turns, eight times at most: a poll that went back at every change would listen nine
/// times. A change after B keeps the send's unit in A, and its place in B's line. The deadline, and
/// the limit, come at their second look.
///
/// - `reserve_parked` and `send_parked` answer `Timeout`, and the hook had run twice by the second
///   look: their wait's one poll listened twice.
/// - `reserve_until` and `send_until`: the first poll answers `Pending`, with the hook run twice,
///   its waker woken, A's unit held, and the door in B's line. The second answers `Timeout`, and
///   the hook had run three times by the limit's second look.
///
/// Each door holds nothing after, and is in no line.
#[cfg(not(loom))]
#[test]
fn a_change_before_each_listen_keeps_no_wait_from_its_deadline() {
  for door in [
    "reserve_parked",
    "send_parked",
    "reserve_until",
    "send_until",
  ] {
    let Beside {
      broadcast,
      a,
      b,
      free: c,
      open: _open,
    } = a_full_subscriber_beside(Free::Last);
    let _hooks = Disarm(&broadcast);
    let runs = StdArc::new(AtomicUsize::new(0));
    arm_toggles_at(Hook::BeforeAListen, &broadcast, c, None, runs.clone(), 8);
    let tally = Tally::default();
    let looked = Cell::new(None);
    let script = Scripted::with(&tally, 2, 2, || looked.set(Some(runs.load(SeqCst))));
    let (probe, waker) = Probe::new();
    // The first poll of a door with a limit: its first walk, a look at the limit, and its wait's
    // first poll, which goes back once and hands the wait back to its driver.
    let first_poll = |waits: bool| {
      assert!(waits, "{door}: the first poll waits");
      assert!(
        probe.take(),
        "{door}: the poll that went back no more woke its own waker"
      );
      assert_eq!(
        runs.load(SeqCst),
        2,
        "{door}: the first poll listened twice"
      );
      assert_eq!(reading(&a).1, 1, "{door}: the wait holds A's unit");
      assert_eq!(reading(&b).3, 1, "{door}: the wait stands in B's line");
    };
    let (timed_out, expected) = match door {
      "reserve_parked" => (
        matches!(
          broadcast.reserve_parked(Single, &script),
          Err(ReserveTimeoutError::Timeout)
        ),
        2,
      ),
      "send_parked" => (
        matches!(
          broadcast.send_parked(Single, Job(1), &script),
          Err(SendTimeoutError::Timeout(Job(1)))
        ),
        2,
      ),
      "reserve_until" => {
        let mut reserve = broadcast.reserve_until(Single, script);
        first_poll(poll_with(&mut reserve, &waker).is_pending());
        (
          matches!(
            poll_with(&mut reserve, &waker),
            Poll::Ready(Err(ReserveTimeoutError::Timeout))
          ),
          3,
        )
      }
      _ => {
        let mut send = broadcast.send_until(Single, Job(1), script);
        first_poll(poll_with(&mut send, &waker).is_pending());
        (
          matches!(
            poll_with(&mut send, &waker),
            Poll::Ready(Err(SendTimeoutError::Timeout(Job(1))))
          ),
          3,
        )
      }
    };
    assert!(timed_out, "{door}: the door answered `Timeout`");
    assert_eq!(
      looked.get(),
      Some(expected),
      "{door}: the listens by the door's second look, each a run of the hook"
    );
    assert_eq!(reading(&a).1, 0, "{door}: A's unit is back");
    assert_eq!(reading(&b).3, 0, "{door}: the door left B's line");
  }
}

/// A door with a deadline or a limit passes over the subscribers whose channels are closed, and is
/// granted where every other one has room: a closed subscriber is no retry. Four channels, in the
/// order of their addresses, subscribers all; the second has room, and the other three closed,
/// their receivers dropped, before the door. With a deadline, or a limit, that has come already,
/// each door answers at once, as `try_send` does, and never looks at its deadline or its limit:
/// `reserve_parked` and `reserve_until` a permit, which sends; `send_parked` and `send_until`
/// `Ok`. The subscriber with room holds the item, and the three departures are named.
#[cfg(not(loom))]
#[test]
fn a_door_passes_over_closed_subscribers_to_its_grant() {
  for door in [
    "try_send",
    "reserve_parked",
    "send_parked",
    "reserve_until",
    "send_until",
  ] {
    let broadcast = Broadcast::<Job>::new();
    let mut subs: Vec<Sub<Job>> = by_address(4)
      .into_iter()
      .map(|channel| subscribed(&broadcast, channel))
      .collect();
    let open = subs.remove(1);
    // Each of the other three is closed here, by its receiver's drop.
    let closed: Vec<SubscriberId> = subs.into_iter().map(|sub| sub.id).collect();
    let tally = Tally::default();
    let script = Scripted::at(&tally, 1);
    let sent = match door {
      "try_send" => broadcast.try_send(Single, Job(7)).is_ok(),
      "reserve_parked" => broadcast
        .reserve_parked(Single, &script)
        .is_ok_and(|permit| permit.send(Job(7)).is_ok()),
      "send_parked" => broadcast.send_parked(Single, Job(7), &script).is_ok(),
      "reserve_until" => {
        match poll_with(&mut broadcast.reserve_until(Single, script), Waker::noop()) {
          Poll::Ready(Ok(permit)) => permit.send(Job(7)).is_ok(),
          _ => false,
        }
      }
      _ => matches!(
        poll_with(
          &mut broadcast.send_until(Single, Job(7), script),
          Waker::noop()
        ),
        Poll::Ready(Ok(()))
      ),
    };
    assert!(
      sent,
      "{door}: the door was refused where every open subscriber had room"
    );
    assert_eq!(
      tally.looks.get(),
      0,
      "{door}: the door looked at its deadline or its limit"
    );
    assert_eq!(
      take(&open),
      Some(Job(7)),
      "{door}: the open subscriber holds the item"
    );
    let departed: Vec<SubscriberId> = core::iter::from_fn(|| broadcast.take_departed()).collect();
    assert!(
      departed.len() == closed.len() && closed.iter().all(|id| departed.contains(id)),
      "{door}: the closed subscribers departed, each once"
    );
  }
}

/// A try goes back for the present set as often as the set changes under it, and answers `Full`
/// only of a subscriber: it has no deadline or limit to hold, and no budget. A has room, B holds an
/// item, and a channel `z`, open, sorts before both. The try's first take, A's, subscribes `z`: B,
/// read full, is read with the version moved, and the try goes back. Its next take, `z`'s,
/// unsubscribes B: B, read full again, had left, and the try goes back a second time, where a
/// budget of one would answer `Full`. `try_send` then commits to `z` and A, and `try_reserve` is
/// granted on them and sends.
#[cfg(not(loom))]
#[test]
fn a_try_answers_full_only_of_a_subscriber_whatever_the_set_does() {
  for door in ["try_send", "try_reserve"] {
    let Beside {
      broadcast,
      a,
      b,
      free: z,
      open: z_rx,
    } = a_full_subscriber_beside(Free::First);
    let _hooks = Disarm(&broadcast);
    let handle = broadcast.clone();
    let b_id = b.id;
    broadcast.after_a_take(move || {
      handle.subscribe(z).unwrap();
      let again = handle.clone();
      handle.after_a_take(move || {
        assert!(again.unsubscribe(b_id), "B was a subscriber");
      });
    });
    let sent = match door {
      "try_send" => broadcast.try_send(Single, Job(7)).is_ok(),
      _ => broadcast
        .try_reserve(Single)
        .is_ok_and(|permit| permit.send(Job(7)).is_ok()),
    };
    assert!(
      sent,
      "{door}: the try answered `Full` of a channel that had left"
    );
    assert_eq!(
      z_rx
        .try_recv()
        .unwrap()
        .map(|received| received.into_item()),
      Some(Job(7)),
      "{door}: z holds the item"
    );
    assert_eq!(take(&a), Some(Job(7)), "{door}: A holds the item");
    assert_eq!(take(&b), Some(Job(0)), "{door}: B holds its own item");
    assert_eq!(take(&b), None, "{door}: and no other");
  }
}

/// A broadcast that keeps every departure, over three channels of capacity one in the order of
/// their addresses ([`one_subscriber_before_two_closed`]).
#[cfg(not(loom))]
struct ClosingFirst {
  broadcast: Broadcast<Job>,
  /// A, the one subscriber, open.
  a: Sub<Job>,
  /// B's sender and C's: closed channels, and no subscribers.
  later: [Sender<Job>; 2],
}

/// A, B and C, in the order of their addresses, on a broadcast that keeps every departure: A its
/// one subscriber, open, and B and C closed, and no subscribers yet.
#[cfg(not(loom))]
fn one_subscriber_before_two_closed() -> ClosingFirst {
  let mut channels = by_address(3).into_iter();
  let broadcast = Broadcast::<Job>::with_departures(crate::broadcast::Departures::All);
  let a = subscribed(&broadcast, channels.next().unwrap());
  let later = [(); 2].map(|()| {
    let (tx, rx) = channels.next().unwrap();
    assert!(rx.close(), "the channel was open");
    tx
  });
  ClosingFirst {
    broadcast,
    a,
    later,
  }
}

/// Arms the hook that runs right before `broadcast`'s next reconcile of a send takes the lock: it
/// subscribes `later` there, in order. Answers the ids they get, written when the hook runs.
#[cfg(not(loom))]
fn subscribe_before_a_reconcile(
  broadcast: &Broadcast<Job>,
  later: [Sender<Job>; 2],
) -> StdArc<StdMutex<Vec<SubscriberId>>> {
  let joined = StdArc::new(StdMutex::new(Vec::new()));
  let (handle, ids) = (broadcast.clone(), joined.clone());
  broadcast.before_a_reconcile(move || {
    for tx in later {
      let id = handle.subscribe(tx).unwrap();
      ids.lock().unwrap().push(id);
    }
  });
  joined
}

/// What [`one_subscriber_before_two_closed`]'s broadcast holds after a send found A, B and C
/// closed: the three departures, A's, B's and C's in that order, and then none; no departure
/// missed; and no subscriber.
#[cfg(not(loom))]
fn every_closure_found_is_recorded(
  arm: &str,
  broadcast: &Broadcast<Job>,
  a: SubscriberId,
  joined: &StdMutex<Vec<SubscriberId>>,
) {
  let joined = joined.lock().unwrap().clone();
  assert_eq!(
    joined.len(),
    2,
    "{arm}: B and C joined before A's departure"
  );
  let departed: Vec<SubscriberId> = core::iter::from_fn(|| broadcast.take_departed()).collect();
  assert_eq!(
    departed,
    [a, joined[0], joined[1]],
    "{arm}: the departures named are A's, B's and C's, in that order, and then none"
  );
  assert_eq!(
    broadcast.missed_departures(),
    0,
    "{arm}: no departure was missed"
  );
  assert_eq!(
    broadcast.subscriber_count(),
    0,
    "{arm}: a subscriber the send found closed is still in the set"
  );
}

/// A walk with no retry left still takes out a subscriber it found closed, and records its
/// departure, before it stops: its budget decides whether it walks on, never whether a departure
/// it found is recorded. A is the one subscriber, and the handle has seen the set: a send through
/// it took A's room. A closes. `reserve_until`, whose limit is complete already, makes its first
/// walk. It finds A closed, and a hook that runs right before that departure's reconcile subscribes
/// B and C, both closed. The walk takes A out, a free departure, since the first snapshot it walked
/// had one subscriber; then B, with its one retry; then finds C closed with none left. It takes C
/// out all the same, and answers that the broadcast has no subscriber, at once, with no look at its
/// limit.
#[cfg(not(loom))]
#[test]
fn a_walk_with_no_retry_left_still_records_a_departure_it_found() {
  let ClosingFirst {
    broadcast,
    a,
    later,
  } = one_subscriber_before_two_closed();
  let _hooks = Disarm(&broadcast);
  // The door's walk begins with the set its handle saw, with no reconcile: its first is A's
  // departure.
  assert_eq!(broadcast.try_send(Single, Job(0)), Ok(()));
  assert!(a.rx.close(), "A was open");
  let joined = subscribe_before_a_reconcile(&broadcast, later);
  let tally = Tally::default();
  let answered = poll_with(
    &mut broadcast.reserve_until(Single, Scripted::at(&tally, 1)),
    Waker::noop(),
  );
  every_closure_found_is_recorded("the walk", &broadcast, a.id, &joined);
  assert!(
    matches!(
      answered,
      Poll::Ready(Err(ReserveTimeoutError::NoSubscribers))
    ),
    "the walk answered as the set it settled reads: no subscriber"
  );
  assert_eq!(tally.looks.get(), 0, "the door looked at its limit");
}

/// A poll with no retry left still takes out a subscriber it found closed, and records its
/// departure, before it yields. A is the one subscriber, and full. `reserve_until`, whose limit
/// never comes, waits in A's line. A hook is armed to run right before the next reconcile of a
/// send, and A closes, which wakes the door. Its poll finds A closed, and the hook subscribes B and
/// C, both closed, right before A's departure. The poll takes A out, a free departure; then B, with
/// its one retry; then finds C closed with none left. It takes C out all the same, and yields. The
/// door is dropped then.
#[cfg(not(loom))]
#[test]
fn a_poll_with_no_retry_left_still_records_a_departure_it_found() {
  let ClosingFirst {
    broadcast,
    a,
    later,
  } = one_subscriber_before_two_closed();
  let _hooks = Disarm(&broadcast);
  a.tx.try_send(Single, Job(0)).unwrap();
  let tally = Tally::default();
  let mut door = broadcast.reserve_until(Single, Scripted::never(&tally));
  let (probe, waker) = Probe::new();
  assert!(
    poll_with(&mut door, &waker).is_pending(),
    "the door waits at A, which is full"
  );
  assert_eq!(reading(&a).3, 1, "the door stands in A's line");
  let joined = subscribe_before_a_reconcile(&broadcast, later);
  assert!(a.rx.close(), "A was open");
  assert!(probe.take(), "A's close woke the door");
  assert!(
    poll_with(&mut door, &waker).is_pending(),
    "the poll that went back no more yields"
  );
  drop(door);
  every_closure_found_is_recorded("the poll", &broadcast, a.id, &joined);
}

/// A poll that yields keeps its place in line with its own waker in it: a grant that comes before
/// the next poll wakes the waker of the poll that yielded, and no earlier one. A is full, and B and
/// C, later in the order, have room. A reserve polled with a first waker, W1, waits in A's line. B
/// unsubscribes. Polled with a second waker, W2, the reserve goes back for the set with its one
/// retry, and keeps its place at A; a hook that runs right after that reconcile unsubscribes C, so
/// the poll may go back no more, and yields, still in A's line. A receive from A then grants the
/// place: W2 is woken, and W1 is not.
///
/// - Polled again, the reserve collects the grant: a permit, whose drop gives the unit back.
/// - Dropped instead, the reserve gives back the unit granted to its place.
///
/// Either way, A has its one unit of room again, once, and nobody waits in its line.
#[cfg(not(loom))]
#[test]
fn a_grant_after_a_poll_that_yields_wakes_that_polls_waker() {
  for arm in ["collected", "cancelled"] {
    let mut channels = by_address(3).into_iter();
    let broadcast = Broadcast::<Job>::new();
    let _hooks = Disarm(&broadcast);
    let [a, b, c] = [(); 3].map(|()| subscribed(&broadcast, channels.next().unwrap()));
    a.tx.try_send(Single, Job(0)).unwrap();
    let mut reserve = broadcast.reserve(Single);
    let (first, w1) = Probe::new();
    let (second, w2) = Probe::new();
    assert!(
      poll_with(&mut reserve, &w1).is_pending(),
      "{arm}: the reserve waits at A"
    );
    assert_eq!(reading(&a).3, 1, "{arm}: the reserve stands in A's line");
    assert!(broadcast.unsubscribe(b.id), "B was a subscriber");
    let (handle, c_id) = (broadcast.clone(), c.id);
    broadcast.after_a_reconcile(move || assert!(handle.unsubscribe(c_id), "C was a subscriber"));
    assert!(
      poll_with(&mut reserve, &w2).is_pending(),
      "{arm}: the poll that went back no more yields"
    );
    assert!(
      second.take(),
      "{arm}: the poll that yielded woke its own waker"
    );
    assert_eq!(
      reading(&a).3,
      1,
      "{arm}: the reserve kept its place in A's line"
    );
    // W1 may have been woken by B's unsubscribe, before W2's poll: only what follows counts.
    first.take();
    assert_eq!(take(&a), Some(Job(0)), "{arm}: A held its item");
    assert!(
      second.take(),
      "{arm}: the grant woke the waker of the poll that yielded"
    );
    assert!(
      !first.take(),
      "{arm}: the grant woke the waker of an earlier poll"
    );
    match arm {
      "collected" => {
        let Poll::Ready(Ok(permit)) = poll_with(&mut reserve, &w2) else {
          panic!("{arm}: the reserve did not collect its grant");
        };
        drop(permit);
      }
      _ => drop(reserve),
    }
    assert_eq!(
      reading(&a),
      (0, 0, 1, 0),
      "{arm}: A's unit is back, once, and nobody waits in its line"
    );
  }
}

/// A limit that has come at its second poll, and nothing else: one that a door can carry to
/// another thread.
#[cfg(not(loom))]
struct ComesSecond(usize);

#[cfg(not(loom))]
impl Future for ComesSecond {
  type Output = ();

  fn poll(mut self: core::pin::Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
    self.0 += 1;
    if self.0 >= 2 {
      Poll::Ready(())
    } else {
      Poll::Pending
    }
  }
}

/// A poll that yields takes no lock of a line whose room a close has sealed: it does not wait for
/// that closer, which may be paused inside the lock. A has room, X is full, and Y, later in the
/// order, has room. `reserve_until`, whose limit comes at its second poll, takes A's unit and waits
/// in X's line. Then a closer seals X's room and stays inside X's line's lock, on this thread; a
/// second close marks X, and returns. Y unsubscribes. On another thread, the door is polled again.
/// It goes back for the set with its one retry, and keeps its place at X; a hook that runs right
/// after that reconcile subscribes Y again, so the poll may go back no more, and yields. It reads
/// X's seal, and leaves its place, with the wake owed in it, to the closer. Its limit has come: it
/// answers `Timeout`, and its drop gives A's unit back and leaves X's line, with no lock of X's
/// line. All of it before the closer lets the lock go, under a bound of five seconds.
#[cfg(not(loom))]
#[cfg_attr(miri, ignore = "real threads and a timeout")]
#[test]
fn a_poll_that_yields_does_not_wait_for_a_paused_sealer() {
  let mut channels = by_address(3).into_iter();
  let broadcast = Broadcast::<Job>::new();
  let _hooks = Disarm(&broadcast);
  let [a, x, y] = [(); 3].map(|()| subscribed(&broadcast, channels.next().unwrap()));
  x.tx.try_send(Single, Job(0)).unwrap();
  let mut door = broadcast.reserve_until(Single, ComesSecond(0));
  assert!(
    poll_with(&mut door, Waker::noop()).is_pending(),
    "the door waits at X"
  );
  assert_eq!(reading(&a).1, 1, "the door holds A's unit");
  assert_eq!(reading(&x).3, 1, "the door stands in X's line");
  // The closer: X's room sealed, and X's line's lock held on this thread from here on, as by a
  // closer paused before it lets the lock go.
  let paused = x.tx.shared().lane_at(0).seal_and_hold();
  assert!(x.rx.close(), "a second close marks X, and returns");
  assert!(broadcast.unsubscribe(y.id), "Y was a subscriber");
  let (handle, again) = (broadcast.clone(), y.tx.clone());
  broadcast.after_a_reconcile(move || {
    handle.subscribe(again).unwrap();
  });
  let a_tx = a.tx.clone();
  let (timed_out, held, waited) = std::thread::scope(|scope| {
    let running = scope.spawn(|| {
      let timed_out = matches!(
        poll_with(&mut door, Waker::noop()),
        Poll::Ready(Err(ReserveTimeoutError::Timeout))
      );
      (timed_out, a_tx.snapshot().reserved(Single))
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    while !running.is_finished() && Instant::now() < deadline {
      std::thread::sleep(Duration::from_millis(1));
    }
    let waited = !running.is_finished();
    // Let go, so that a poll that did wait can end, and the scope can join it.
    drop(paused);
    let (timed_out, held) = running.join().unwrap();
    (timed_out, held, waited)
  });
  assert!(
    !waited,
    "the poll that yielded waited for the lock of a line whose room was sealed"
  );
  assert!(timed_out, "the door answered `Timeout`");
  assert_eq!(
    held, 0,
    "A's unit was back before the closer let the lock go"
  );
  assert_eq!(reading(&x).3, 0, "the door left X's line");
}

/// A refresh of a waker never touches a place that a close has closed: the place, and the wake owed
/// in it, are the closer's, which delivers that wake. X is full, and Y and Z, later in the order,
/// have room. A reserve polled with a waker A waits in X's line. Y unsubscribes. Polled with a
/// waker B, the reserve goes back for the set with its one retry, and keeps its place at X; a hook
/// right after that reconcile unsubscribes Z, so the poll may go back no more, and yields. Its
/// refresh finds A in the place, clones B with the lock let go, and reads the seal clear again.
/// Right then, before it takes the lock, a closer seals X's room, which closes the place with A's
/// wake owed in it, and lets the lock go, its delivery still to come. Under the lock the refresh
/// finds the place closed, and leaves it: the poll answers `Pending`, having woken B. The closer
/// then delivers what it owes: A is woken, and B is not.
#[cfg(not(loom))]
#[test]
fn a_refresh_leaves_a_closed_place_and_its_wake_to_the_closer() {
  let mut channels = by_address(3).into_iter();
  let broadcast = Broadcast::<Job>::new();
  let _hooks = Disarm(&broadcast);
  let [x, y, z] = [(); 3].map(|()| subscribed(&broadcast, channels.next().unwrap()));
  x.tx.try_send(Single, Job(0)).unwrap();
  let mut reserve = broadcast.reserve(Single);
  let (a, waker_a) = Probe::new();
  let (b, waker_b) = Probe::new();
  assert!(
    poll_with(&mut reserve, &waker_a).is_pending(),
    "the reserve waits at X"
  );
  assert!(broadcast.unsubscribe(y.id), "Y was a subscriber");
  let (handle, z_id) = (broadcast.clone(), z.id);
  broadcast.after_a_reconcile(move || assert!(handle.unsubscribe(z_id), "Z was a subscriber"));
  let closer = x.tx.clone();
  crate::reserves::before_a_relock(move || {
    assert!(
      closer.shared().lane_at(0).seal_by_hand(),
      "this close sealed X's room"
    );
  });
  assert!(
    poll_with(&mut reserve, &waker_b).is_pending(),
    "the poll that went back no more yields"
  );
  assert!(b.take(), "the poll that yielded woke its own waker");
  // A may have been woken by Y's unsubscribe, before B's poll: only the closer's delivery counts.
  a.take();
  x.tx.shared().lane_at(0).deliver_by_hand();
  assert!(
    a.take(),
    "the closer delivered the wake owed in the closed place to its waker, A"
  );
  assert!(
    !b.take(),
    "the closer's wake went to the waker that the refresh put in a closed place"
  );
  drop(reserve);
  assert_eq!(reading(&x).3, 0, "the reserve left X's line");
}

/// A walk that spins spins at a subscriber once at most in one call, whatever it reconciles: once
/// it goes back for the present set, it takes as a try does. A, B and C in the order of their
/// addresses. B and C subscribe, and a send through the handle fills both; then C closes. The walk
/// starts at B, full: its first snooze runs a hook that subscribes A, below B, and receives B's
/// item, so the spin ends with B's unit taken. At C, closed, the walk takes C out, a free
/// departure, and takes the set that left: A leads it now, so B's unit goes back, and a hook right
/// after that reconcile fills B again. The walk goes on over A and B as a try does: it takes A's
/// unit, and answers `Full` at B, with no second spin there. One snooze in the whole call, the
/// first spin's. Both records: a reserve's, and a direct door's.
#[cfg(not(loom))]
#[test]
fn a_walk_that_spins_spins_at_a_subscriber_once_whatever_it_reconciles() {
  use crate::broadcast::shared::{Direct, Retries, Take};

  for record in ["reserve", "sending"] {
    let mut channels = by_address(3).into_iter();
    let broadcast = Broadcast::<Job>::new();
    let _hooks = Disarm(&broadcast);
    let (a_tx, _a_rx) = channels.next().unwrap();
    let [b, c] = [(); 2].map(|()| subscribed(&broadcast, channels.next().unwrap()));
    // The handle sees the set, and B and C are full.
    assert_eq!(broadcast.try_send(Single, Job(0)), Ok(()));
    assert!(c.rx.close(), "C was open");
    let (handle, joins, receiver) = (broadcast.clone(), a_tx.clone(), b.rx.clone());
    crate::channel::after_a_snooze(move || {
      handle.subscribe(joins).unwrap();
      assert_eq!(
        receiver
          .try_recv()
          .unwrap()
          .map(|received| received.into_item()),
        Some(Job(0)),
        "B held its item"
      );
    });
    let fills = b.tx.clone();
    broadcast.after_a_reconcile(move || fills.try_send(Single, Job(1)).unwrap());
    let mut reserve = broadcast.reserve(Single);
    let mut direct = Direct::new(&broadcast, 0, Single);
    let before = crate::channel::snoozes();
    let walked = match record {
      "reserve" => reserve
        .try_now(Take::Spinning, &mut Retries::new())
        .map(drop),
      _ => direct.try_now(Take::Spinning, &mut Retries::new()),
    };
    let snoozed = crate::channel::snoozes() - before;
    assert_eq!(
      walked,
      Err(TryReserveError::Full),
      "{record}: the walk ended at B, full"
    );
    assert_eq!(
      snoozed, 1,
      "{record}: the walk spun at B again, after its reconcile"
    );
    assert_eq!(
      a_tx.snapshot().reserved(Single),
      1,
      "{record}: the walk holds A's unit"
    );
    assert_eq!(
      broadcast.take_departed(),
      Some(c.id),
      "{record}: C departed"
    );
    drop((reserve, direct));
    assert_eq!(
      a_tx.snapshot().reserved(Single),
      0,
      "{record}: A's unit is back"
    );
  }
}

/// A timed door whose walk stopped for its budget walks no more in that call: with time left it
/// goes straight to its wait, whose poll has a budget of its own. Ten channels, A to J in the order
/// of their addresses; A, open, is the one subscriber, and every other but D is closed. The door's
/// first walk takes A's unit, and a hook right after that take subscribes B, C, D and E. Its grant
/// misses, and its one retry takes the set again; it takes B out, a free departure, since its first
/// snapshot had one subscriber; it finds C closed with nothing left, takes C out all the same, and
/// stops. The deadline's first look leaves time, and arms a hook that subscribes F to J right
/// before the next reconcile. The door's walk that spins walks not at all. The wait's first poll
/// begins with A, D and E: it takes D's unit, and finds E closed; the hook subscribes F to J then,
/// and the poll takes E, F and G out, free, H with its retry, finds I closed with nothing left,
/// takes it out, and yields. The deadline's second look finds it passed: `Timeout`. B, C, E, F,
/// G, H and I departed, in that order; A, D and J are subscribers still; and A's and D's units are
/// back. `send_parked` and `reserve_parked` alike.
#[cfg(not(loom))]
#[test]
fn a_timed_door_stopped_by_its_budget_goes_straight_to_its_wait() {
  for door in ["send_parked", "reserve_parked"] {
    let mut channels = by_address(10).into_iter();
    let broadcast = Broadcast::<Job>::new();
    let _hooks = Disarm(&broadcast);
    let a = subscribed(&broadcast, channels.next().unwrap());
    // B to J, with their receivers, which keep D, the one left open, open.
    let others: Vec<(Sender<Job>, Receiver<Job>)> = channels.collect();
    for (at, (_, rx)) in others.iter().enumerate() {
      if at != 2 {
        assert!(rx.close(), "the channel was open");
      }
    }
    let later: Vec<Sender<Job>> = others.iter().map(|(tx, _)| tx.clone()).collect();
    let d = later[2].clone();
    let joined = StdArc::new(StdMutex::new(Vec::new()));
    {
      let (handle, ids, first) = (broadcast.clone(), joined.clone(), later[..4].to_vec());
      broadcast.after_a_take(move || {
        for tx in first {
          ids.lock().unwrap().push(handle.subscribe(tx).unwrap());
        }
      });
    }
    let tally = Tally::default();
    let script = Scripted::with(&tally, 2, 1, || {
      let (handle, ids, rest) = (broadcast.clone(), joined.clone(), later[4..].to_vec());
      broadcast.before_a_reconcile(move || {
        for tx in rest {
          ids.lock().unwrap().push(handle.subscribe(tx).unwrap());
        }
      });
    });
    let timed_out = match door {
      "send_parked" => matches!(
        broadcast.send_parked(Single, Job(1), &script),
        Err(SendTimeoutError::Timeout(Job(1)))
      ),
      _ => matches!(
        broadcast.reserve_parked(Single, &script),
        Err(ReserveTimeoutError::Timeout)
      ),
    };
    assert!(
      timed_out,
      "{door}: a walk past the budget's stop granted the door after its deadline"
    );
    assert_eq!(tally.looks.get(), 2, "{door}: the deadline's looks");
    let joined = joined.lock().unwrap().clone();
    assert_eq!(joined.len(), 9, "{door}: B to J subscribed");
    let departed: Vec<SubscriberId> = core::iter::from_fn(|| broadcast.take_departed()).collect();
    assert_eq!(
      departed,
      [0, 1, 3, 4, 5, 6, 7].map(|at| joined[at]),
      "{door}: B, C, E, F, G, H and I departed, in that order"
    );
    assert_eq!(
      broadcast.subscriber_count(),
      3,
      "{door}: A, D and J are subscribers"
    );
    assert_eq!(
      a.tx.snapshot().reserved(Single),
      0,
      "{door}: A's unit is back"
    );
    assert_eq!(d.snapshot().reserved(Single), 0, "{door}: D's unit is back");
  }
}
