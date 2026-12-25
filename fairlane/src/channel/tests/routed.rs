//! Laws of the routed doors: a message names its own lane, and each door reads it once.

use core::{panic::AssertUnwindSafe, task::Waker};
use std::{panic::catch_unwind, rc::Rc};

use super::*;
use crate::{
  OwnedPermit, RouteError, Routed, Sending, Strict,
  testing::{Rng, Three},
};

/// Three lanes of `capacity` each, served in strict order.
fn three_lanes<T>(capacity: usize) -> (Sender<T, Three, Strict>, Receiver<T, Three, Strict>) {
  let options = Options::from_fn(|_| LaneOptions::new(cap(capacity)));
  channel_with(options, Strict).unwrap()
}

/// A message of each of `Three`'s lanes, routed by its variant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Msg {
  A(u32),
  B(u32),
  C(u32),
}

impl Routed for Msg {
  type Lane = Three;

  fn lane(&self) -> Three {
    match self {
      Self::A(_) => Three::A,
      Self::B(_) => Three::B,
      Self::C(_) => Three::C,
    }
  }
}

/// A message bound for one lane, which counts the reads of its lane.
struct Counted {
  lane: Three,
  reads: StdArc<AtomicUsize>,
}

impl Counted {
  /// A message for `lane`, and the count of its lane's reads.
  fn new(lane: Three) -> (Self, StdArc<AtomicUsize>) {
    let reads = StdArc::new(AtomicUsize::new(0));
    (
      Self {
        lane,
        reads: reads.clone(),
      },
      reads,
    )
  }
}

impl Routed for Counted {
  type Lane = Three;

  fn lane(&self) -> Three {
    self.reads.fetch_add(1, SeqCst);
    self.lane
  }
}

/// An owned permit for `lane`, which has room.
fn owned<T>(tx: &Sender<T, Three, Strict>, lane: Three) -> OwnedPermit<T, Three, Strict> {
  match poll_with(&mut tx.reserve_owned(lane), Waker::noop()) {
    Poll::Ready(Ok(permit)) => permit,
    other => panic!("{lane:?} has room: {other:?}"),
  }
}

/// Each routed door sends a message to the lane it names.
#[test]
fn the_message_names_the_lane() {
  let (tx, rx) = three_lanes::<Msg>(3);
  for msg in [Msg::A(0), Msg::B(1), Msg::C(2)] {
    let mut sending = tx.route(msg);
    assert!(matches!(
      poll_with(&mut sending, Waker::noop()),
      Poll::Ready(Ok(()))
    ));
  }
  for msg in [Msg::A(3), Msg::B(4), Msg::C(5)] {
    tx.try_route(msg).unwrap();
  }
  for msg in [Msg::A(6), Msg::B(7), Msg::C(8)] {
    tx.route_blocking(msg).unwrap();
  }
  let snapshot = tx.snapshot();
  for lane in Three::ALL {
    assert_eq!(snapshot.committed(lane), 3, "{lane:?}");
  }
  let mut batch = Vec::new();
  assert_eq!(rx.try_recv_many(&mut batch, 9), Ok(9));
  for received in &batch {
    assert_eq!(
      received.lane(),
      <Msg as Routed>::lane(received.item()),
      "{received:?}"
    );
  }
}

/// Each routed door reads the message's lane once, on every path: granted at once or after a wait,
/// committed or handed back, at once or parked.
#[test]
fn each_routed_door_reads_the_lane_once() {
  let (tx, rx) = three_lanes::<Counted>(1);

  let (msg, reads) = Counted::new(Three::A);
  let mut sending = tx.route(msg);
  assert!(matches!(
    poll_with(&mut sending, Waker::noop()),
    Poll::Ready(Ok(()))
  ));
  drop(sending);
  assert_eq!(reads.load(SeqCst), 1, "route, granted at once");

  // Lane A holds an item, and is full.
  let (msg, reads) = Counted::new(Three::A);
  assert!(matches!(tx.try_route(msg), Err(TrySendError::Full(_))));
  assert_eq!(reads.load(SeqCst), 1, "try_route, full");

  let (msg, reads) = Counted::new(Three::A);
  let (probe, waker) = Probe::new();
  let mut sending = tx.route(msg);
  assert!(poll_with(&mut sending, &waker).is_pending());
  assert!(rx.try_recv().unwrap().is_some());
  assert!(probe.take(), "the receive granted the waiting route");
  assert!(matches!(
    poll_with(&mut sending, &waker),
    Poll::Ready(Ok(()))
  ));
  drop(sending);
  assert_eq!(reads.load(SeqCst), 1, "route, granted after a wait");

  // Lane A is full again, and the only lane that holds an item: a blocking route parks until the
  // receive below frees it.
  let (msg, reads) = Counted::new(Three::A);
  let producer = {
    let tx = tx.clone();
    std::thread::spawn(move || tx.route_blocking(msg).is_ok())
  };
  while tx.snapshot().senders_waiting(Three::A) == 0 {
    std::thread::yield_now();
  }
  assert!(rx.try_recv().unwrap().is_some());
  assert!(producer.join().unwrap(), "the parked route committed");
  assert_eq!(reads.load(SeqCst), 1, "route_blocking, parked");

  let (msg, reads) = Counted::new(Three::B);
  assert!(tx.try_route(msg).is_ok());
  assert_eq!(reads.load(SeqCst), 1, "try_route, committed");

  let (msg, reads) = Counted::new(Three::C);
  assert!(tx.route_blocking(msg).is_ok());
  assert_eq!(reads.load(SeqCst), 1, "route_blocking, at once");
}

/// A message whose lane is the next of A, B, C, A, … at every read of any message that shares its
/// turn: a `lane` that breaks its contract.
struct Liar {
  id: usize,
  turn: StdArc<AtomicUsize>,
}

impl Routed for Liar {
  type Lane = Three;

  fn lane(&self) -> Three {
    Three::ALL[self.turn.fetch_add(1, SeqCst) % 3]
  }
}

/// A new liar, numbered by `outcomes`, where it counts as not yet out.
fn liar(outcomes: &mut Vec<usize>, turn: &StdArc<AtomicUsize>) -> Liar {
  outcomes.push(0);
  Liar {
    id: outcomes.len() - 1,
    turn: turn.clone(),
  }
}

/// Every lane holds at most its capacity, by the raw readings: what remains free, and what was
/// committed and not yet received.
fn within_capacity(tx: &Sender<Liar, Three, Strict>, capacity: usize, seed: u64) {
  let snapshot = tx.snapshot();
  for lane in Three::ALL {
    let remaining = snapshot.remaining(lane);
    let held = snapshot.committed(lane) - snapshot.received(lane);
    assert!(
      remaining <= capacity && held <= capacity as u64,
      "capacity {capacity}, seed {seed}: {lane:?} has {remaining} free and holds {held}"
    );
  }
}

/// Polls every waiting route once more. One that resolves leaves the list, and a message it hands
/// back is counted out.
fn poll_waiting(waiting: &mut Vec<Sending<'_, Liar, Three, Strict>>, outcomes: &mut [usize]) {
  waiting.retain_mut(|sending| match poll_with(sending, Waker::noop()) {
    Poll::Ready(Ok(())) => false,
    Poll::Ready(Err(SendError(msg))) => {
      outcomes[msg.id] += 1;
      false
    }
    Poll::Pending => true,
  });
}

/// Counts out the message a permit's `route` handed back.
fn handed_back(routed: Result<(), RouteError<Liar>>, outcomes: &mut [usize]) {
  if let Err(err) = routed {
    outcomes[err.into_inner().id] += 1;
  }
}

/// A blocking route, only where it cannot park: where every lane has room, no reserve waits in
/// any, so it commits at once, whichever lane the liar names.
fn route_blocking_at_once(
  tx: &Sender<Liar, Three, Strict>,
  outcomes: &mut Vec<usize>,
  turn: &StdArc<AtomicUsize>,
) {
  let snapshot = tx.snapshot();
  if Three::ALL.iter().any(|&lane| snapshot.remaining(lane) == 0) {
    return;
  }
  if let Err(SendError(msg)) = tx.route_blocking(liar(outcomes, turn)) {
    outcomes[msg.id] += 1;
  }
}

/// A `lane` that answers another lane at every read can only send a message to another lane than a
/// later read would name. Through a seeded mix of the routed doors and of both permits' `route`,
/// with receives between, on lanes of capacity 1 and 3: every lane holds at most its capacity at
/// every step, by the raw readings; drained, every unit is back and no reserve waits; and every
/// message was received once, or handed back once.
#[test]
fn a_lying_lane_can_only_misroute() {
  let seeds = if cfg!(miri) { 2 } else { 64 };
  for capacity in [1, 3] {
    for seed in 0..seeds {
      lying_walk(capacity, seed);
    }
  }
}

/// One walk of [`a_lying_lane_can_only_misroute`], replayed by its capacity and its seed.
fn lying_walk(capacity: usize, seed: u64) {
  const STEPS: usize = 200;
  let (tx, rx) = three_lanes::<Liar>(capacity);
  let turn = StdArc::new(AtomicUsize::new(0));
  let mut rng = Rng::new(seed);
  // How many times each message came out, received or handed back: once each, in the end.
  let mut outcomes = Vec::new();
  // The routes that wait for room, polled again after each receive.
  let mut waiting = Vec::new();
  for _ in 0..STEPS {
    let lane = Three::ALL[rng.below(3)];
    match rng.below(6) {
      0 => {
        if let Err(err) = tx.try_route(liar(&mut outcomes, &turn)) {
          outcomes[err.into_inner().id] += 1;
        }
      }
      1 => {
        let mut sending = tx.route(liar(&mut outcomes, &turn));
        match poll_with(&mut sending, Waker::noop()) {
          Poll::Ready(Ok(())) => {}
          Poll::Ready(Err(SendError(msg))) => outcomes[msg.id] += 1,
          Poll::Pending => waiting.push(sending),
        }
      }
      2 => route_blocking_at_once(&tx, &mut outcomes, &turn),
      3 => {
        if let Ok(permit) = tx.try_reserve(lane) {
          handed_back(permit.route(liar(&mut outcomes, &turn)), &mut outcomes);
        }
      }
      4 => {
        // Where the lane has no room, the reserve leaves the line again at once.
        if let Poll::Ready(Ok(permit)) = poll_with(&mut tx.reserve_owned(lane), Waker::noop()) {
          handed_back(permit.route(liar(&mut outcomes, &turn)), &mut outcomes);
        }
      }
      _ => {
        for _ in 0..=rng.below(3) {
          if let Some(received) = rx.try_recv().unwrap() {
            outcomes[received.into_item().id] += 1;
          }
        }
        poll_waiting(&mut waiting, &mut outcomes);
      }
    }
    within_capacity(&tx, capacity, seed);
  }
  // Drained: each receive frees a unit, which goes to the oldest route waiting in its lane.
  for _ in 0..=STEPS {
    while let Some(received) = rx.try_recv().unwrap() {
      outcomes[received.into_item().id] += 1;
    }
    poll_waiting(&mut waiting, &mut outcomes);
    within_capacity(&tx, capacity, seed);
    if waiting.is_empty() {
      break;
    }
  }
  while let Some(received) = rx.try_recv().unwrap() {
    outcomes[received.into_item().id] += 1;
  }
  assert!(
    waiting.is_empty(),
    "capacity {capacity}, seed {seed}: a route still waits"
  );
  let snapshot = tx.snapshot();
  for lane in Three::ALL {
    assert_eq!(
      (snapshot.remaining(lane), snapshot.senders_waiting(lane)),
      (capacity, 0),
      "capacity {capacity}, seed {seed}: {lane:?}"
    );
  }
  assert!(
    outcomes.iter().all(|&count| count == 1),
    "capacity {capacity}, seed {seed}: {outcomes:?}"
  );
}

/// A permit refuses a message of another lane before anything is committed, and gives back both
/// the message and the room: the reserve that waits behind it is woken, and granted.
#[test]
fn a_permit_refuses_a_message_of_another_lane() {
  let (tx, _rx) = three_lanes::<Msg>(1);
  let permit = tx.try_reserve(Three::A).unwrap();
  let (probe, waker) = Probe::new();
  let mut waiting = tx.reserve(Three::A);
  assert!(poll_with(&mut waiting, &waker).is_pending());
  assert_eq!(
    permit.route(Msg::B(7)),
    Err(RouteError::WrongLane(Msg::B(7)))
  );
  assert!(
    probe.take(),
    "the refused permit's room went to the waiting reserve"
  );
  match poll_with(&mut waiting, &waker) {
    Poll::Ready(Ok(granted)) => assert_eq!(granted.lane(), Three::A),
    other => panic!("the waiting reserve is granted the room: {other:?}"),
  }
  drop(waiting);
  let snapshot = tx.snapshot();
  for lane in Three::ALL {
    assert_eq!(
      snapshot.committed(lane),
      0,
      "{lane:?}: nothing was committed"
    );
  }
  assert_eq!(snapshot.remaining(Three::A), 1);
}

/// A permit checks the message's lane before the close: on a closed channel, a message of another
/// lane is still refused as `WrongLane`, and one of the permit's own lane comes back `Closed`.
#[test]
fn the_lane_check_comes_before_the_close() {
  let (tx, _rx) = three_lanes::<Msg>(2);
  let first = tx.try_reserve(Three::A).unwrap();
  let second = tx.try_reserve(Three::A).unwrap();
  assert!(tx.close());
  assert_eq!(
    first.route(Msg::B(1)),
    Err(RouteError::WrongLane(Msg::B(1)))
  );
  assert_eq!(second.route(Msg::A(2)), Err(RouteError::Closed(Msg::A(2))));
}

/// An owned permit routes as a borrowed one does, and a refusal lets its sender go: where it was
/// the last, the channel closes.
#[test]
fn an_owned_permit_routes_as_a_borrowed_one() {
  let (tx, rx) = three_lanes::<Msg>(1);
  let permit = owned(&tx, Three::A);
  let (probe, waker) = Probe::new();
  let mut waiting = tx.reserve(Three::A);
  assert!(poll_with(&mut waiting, &waker).is_pending());
  assert_eq!(
    permit.route(Msg::B(7)),
    Err(RouteError::WrongLane(Msg::B(7)))
  );
  assert!(
    probe.take(),
    "the refused permit's room went to the waiting reserve"
  );
  assert!(matches!(
    poll_with(&mut waiting, &waker),
    Poll::Ready(Ok(_))
  ));
  drop(waiting);

  assert_eq!(owned(&tx, Three::A).route(Msg::A(8)), Ok(()));
  assert_eq!(rx.try_recv().unwrap().unwrap().into_item(), Msg::A(8));

  let (wrong, right) = (owned(&tx, Three::B), owned(&tx, Three::C));
  assert!(tx.close());
  assert_eq!(
    wrong.route(Msg::A(1)),
    Err(RouteError::WrongLane(Msg::A(1)))
  );
  assert_eq!(right.route(Msg::C(2)), Err(RouteError::Closed(Msg::C(2))));

  let (tx, rx) = three_lanes::<Msg>(1);
  let permit = owned(&tx, Three::A);
  drop(tx);
  assert!(!rx.is_closed(), "the owned permit holds a sender");
  assert_eq!(
    permit.route(Msg::B(3)),
    Err(RouteError::WrongLane(Msg::B(3)))
  );
  assert!(
    rx.is_closed(),
    "the refusal let the last sender go, which closed the channel"
  );
}

/// Both forms serve one channel. A plain send and a routed one take a lane's ordinals in turn, and
/// a plain door uses the lane it is given, reading nothing of the message: the boundary the plain
/// doors state. The two share one line by construction, a routed door being the plain one after a
/// single read; that half has no plant.
#[test]
fn both_forms_serve_one_channel() {
  let (tx, rx) = three_lanes::<Counted>(2);
  let (plain, plain_reads) = Counted::new(Three::A);
  let (routed, routed_reads) = Counted::new(Three::A);
  let (stray, stray_reads) = Counted::new(Three::A);
  assert!(matches!(
    poll_with(&mut tx.send(Three::A, plain), Waker::noop()),
    Poll::Ready(Ok(()))
  ));
  assert!(matches!(
    poll_with(&mut tx.route(routed), Waker::noop()),
    Poll::Ready(Ok(()))
  ));
  assert!(matches!(
    poll_with(&mut tx.send(Three::B, stray), Waker::noop()),
    Poll::Ready(Ok(()))
  ));
  assert_eq!(
    (
      plain_reads.load(SeqCst),
      routed_reads.load(SeqCst),
      stray_reads.load(SeqCst)
    ),
    (0, 1, 0),
    "only the routed door read its message's lane"
  );
  let mut batch = Vec::new();
  assert_eq!(rx.try_recv_many(&mut batch, 3), Ok(3));
  let seen: Vec<(Three, u64, Three)> = batch
    .iter()
    .map(|received| (received.lane(), received.ordinal(), received.item().lane))
    .collect();
  assert_eq!(
    seen,
    [
      (Three::A, 0, Three::A),
      (Three::A, 1, Three::A),
      (Three::B, 0, Three::A)
    ]
  );
}

/// A `Box`, an `Arc` or an `Rc` of a routed message routes as the message does, and so does a
/// boxed trait object.
#[test]
fn pointer_wrappers_route() {
  let (tx, rx) = three_lanes::<Box<Msg>>(1);
  tx.try_route(Box::new(Msg::B(1))).unwrap();
  assert_eq!(rx.try_recv().unwrap().unwrap().lane(), Three::B);

  let (tx, rx) = three_lanes::<StdArc<Msg>>(1);
  tx.try_route(StdArc::new(Msg::C(2))).unwrap();
  assert_eq!(rx.try_recv().unwrap().unwrap().lane(), Three::C);

  let (tx, rx) = three_lanes::<Rc<Msg>>(1);
  tx.try_route(Rc::new(Msg::B(3))).unwrap();
  assert_eq!(rx.try_recv().unwrap().unwrap().lane(), Three::B);

  let (tx, rx) = three_lanes::<Box<dyn Routed<Lane = Three>>>(1);
  tx.try_route(Box::new(Msg::C(4))).unwrap();
  assert_eq!(rx.try_recv().unwrap().unwrap().lane(), Three::C);
}

/// A message whose `lane` panics, and whose drop reads the room left in its channel's lane.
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

/// Where a message's `lane` panics inside a permit's `route`, the permit's room goes back before
/// the unwind drops the message, as on an unwind out of a send: the message's drop finds the one
/// unit of its lane free. An owned permit's `route` goes the same way.
#[test]
fn a_lane_that_panics_gives_the_room_back_before_the_message_drops() {
  let (tx, _rx) = bounded::<Unwinding>(cap(1)).unwrap();
  let seen = StdArc::new(AtomicUsize::new(usize::MAX));

  let msg = Unwinding {
    tx: tx.clone(),
    seen: seen.clone(),
  };
  let permit = tx.try_reserve(Single).unwrap();
  assert!(catch_unwind(AssertUnwindSafe(move || permit.route(msg))).is_err());
  assert_eq!(
    seen.load(SeqCst),
    1,
    "the room was back when the message dropped"
  );

  seen.store(usize::MAX, SeqCst);
  let msg = Unwinding {
    tx: tx.clone(),
    seen: seen.clone(),
  };
  let permit = match poll_with(&mut tx.reserve_owned(Single), Waker::noop()) {
    Poll::Ready(Ok(permit)) => permit,
    other => panic!("the lane has room: {other:?}"),
  };
  assert!(catch_unwind(AssertUnwindSafe(move || permit.route(msg))).is_err());
  assert_eq!(
    seen.load(SeqCst),
    1,
    "the owned permit's room was back when the message dropped"
  );
  assert_eq!(tx.snapshot().remaining(Single), 1);
}

/// A route whose lane is closed reads as a send whose lane is closed: `RouteError::Closed`'s
/// `Display` is `SendError`'s, which says the lane.
#[test]
fn a_closed_route_reads_as_a_closed_send() {
  assert_eq!(
    RouteError::Closed(()).to_string(),
    SendError(()).to_string()
  );
  assert_eq!(
    RouteError::WrongLane(()).to_string(),
    "the message names another lane than the permit's"
  );
}

/// `TrySendError::into_inner` gives back the item from either variant.
#[test]
fn try_send_error_into_inner_returns_the_item() {
  assert_eq!(TrySendError::Full(1_u32).into_inner(), 1);
  assert_eq!(TrySendError::Closed(2_u32).into_inner(), 2);
}

/// `RouteError::into_inner` gives back the message from either variant.
#[test]
fn route_error_into_inner_returns_the_item() {
  assert_eq!(RouteError::WrongLane(3_u32).into_inner(), 3);
  assert_eq!(RouteError::Closed(4_u32).into_inner(), 4);
}
