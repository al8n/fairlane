//! Laws of the sink adapters: a lane sink holds one unit and gives it back once; a routed sink
//! routes, holding one message at most; `poll_close` settles what a sink holds and lets go of its
//! sender, and of no more.

use core::{
  cell::Cell,
  num::NonZeroUsize,
  panic::AssertUnwindSafe,
  pin::Pin,
  sync::atomic::{AtomicBool, Ordering::SeqCst},
  task::{Context, Poll, Waker},
};
use std::{panic::catch_unwind, sync::Arc};

use futures_sink::Sink;

use super::SinkError;
use crate::{
  LaneOptions, LaneView, Options, Policy, Routed, Single, Strict, bounded, channel_with,
  testing::{Faults, Probe, Three, poll_with},
};

mod broadcast;

fn cap(n: usize) -> NonZeroUsize {
  NonZeroUsize::new(n).unwrap()
}

/// Polls `sink` ready once, with `waker`.
fn ready<S: Sink<I> + Unpin, I>(sink: &mut S, waker: &Waker) -> Poll<Result<(), S::Error>> {
  Pin::new(sink).poll_ready(&mut Context::from_waker(waker))
}

/// Gives `item` to `sink`.
fn send<S: Sink<I> + Unpin, I>(sink: &mut S, item: I) -> Result<(), S::Error> {
  Pin::new(sink).start_send(item)
}

/// Polls `sink` flushed once, with `waker`.
fn flush<S: Sink<I> + Unpin, I>(sink: &mut S, waker: &Waker) -> Poll<Result<(), S::Error>> {
  Pin::new(sink).poll_flush(&mut Context::from_waker(waker))
}

/// Polls `sink` closed once, with `waker`.
fn close<S: Sink<I> + Unpin, I>(sink: &mut S, waker: &Waker) -> Poll<Result<(), S::Error>> {
  Pin::new(sink).poll_close(&mut Context::from_waker(waker))
}

/// Three lanes of `capacity` each, served in strict order.
fn three<T>(
  capacity: usize,
) -> (
  crate::Sender<T, Three, Strict>,
  crate::Receiver<T, Three, Strict>,
) {
  channel_with(
    Options::from_fn(|_| LaneOptions::new(cap(capacity))),
    Strict,
  )
  .unwrap()
}

/// A message that names its lane, with a serial, and counts the readings of its lane.
struct Msg<'a> {
  lane: Three,
  serial: u32,
  reads: &'a Cell<usize>,
}

impl<'a> Msg<'a> {
  fn new(lane: Three, serial: u32, reads: &'a Cell<usize>) -> Self {
    Self {
      lane,
      serial,
      reads,
    }
  }
}

impl Routed for Msg<'_> {
  type Lane = Three;

  fn lane(&self) -> Three {
    self.reads.set(self.reads.get() + 1);
    self.lane
  }
}

/// A policy whose `stamp` panics while armed. It is a policy of three lanes: a channel of one lane
/// keeps no stamp, since its policy never sees that lane, and calls no `stamp`.
#[derive(Default)]
struct Stamping {
  armed: AtomicBool,
}

impl Policy<Three> for Stamping {
  type Stamp = u64;

  fn stamp(&self) -> u64 {
    if self.armed.load(SeqCst) {
      panic!("a stamp that panics");
    }
    0
  }

  fn owed(&self, _: &LaneView<Three, u64>) -> Option<Three> {
    None
  }
}

/// A lane sink's `poll_ready` holds exactly one unit. One unit is reserved after it, and a
/// second `poll_ready` takes no more; `start_send` commits with no further step, to the sink's
/// lane.
#[test]
fn a_lane_sink_holds_exactly_one_unit() {
  let (tx, rx) = three::<u32>(2);
  let mut sink = tx.clone().into_sink(Three::B);
  let (_, waker) = Probe::new();
  assert!(matches!(ready(&mut sink, &waker), Poll::Ready(Ok(()))));
  assert_eq!(
    tx.snapshot().reserved(Three::B),
    1,
    "`poll_ready` holds one unit"
  );
  assert!(matches!(ready(&mut sink, &waker), Poll::Ready(Ok(()))));
  assert_eq!(
    tx.snapshot().reserved(Three::B),
    1,
    "a second `poll_ready` takes no more"
  );
  assert!(send(&mut sink, 5).is_ok());
  let snapshot = tx.snapshot();
  assert_eq!(
    (snapshot.reserved(Three::B), snapshot.queued(Three::B)),
    (0, 1),
    "`start_send` committed through the unit held"
  );
  assert_eq!(
    rx.try_recv()
      .unwrap()
      .map(|received| (received.lane(), received.into_item())),
    Some((Three::B, 5))
  );
}

/// A dropped lane sink gives back what it holds. Waiting, it leaves its line, and a grant it
/// was given goes to the reserve behind it; ready, its unit goes back.
#[test]
fn a_dropped_lane_sink_gives_back_what_it_holds() {
  let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
  tx.try_send(Single, 0).unwrap();
  let mut sink = tx.clone().into_sink(Single);
  let (_, waker) = Probe::new();
  assert!(
    ready(&mut sink, &waker).is_pending(),
    "the sink waits in line"
  );
  let (behind_probe, behind_waker) = Probe::new();
  let mut behind = tx.reserve(Single);
  assert!(poll_with(&mut behind, &behind_waker).is_pending());
  assert!(
    rx.try_recv().unwrap().is_some(),
    "a receive grants the sink"
  );
  drop(sink);
  assert!(
    behind_probe.take(),
    "the grant passed on to the reserve behind"
  );
  assert!(matches!(
    poll_with(&mut behind, &behind_waker),
    Poll::Ready(Ok(_))
  ));
  drop(behind);

  let mut sink = tx.clone().into_sink(Single);
  assert!(matches!(ready(&mut sink, &waker), Poll::Ready(Ok(()))));
  assert_eq!(
    tx.snapshot().remaining(Single),
    0,
    "the sink holds the unit"
  );
  drop(sink);
  assert_eq!(tx.snapshot().remaining(Single), 1, "the unit went back");
}

/// `start_send` with no room held is refused by name: `NotReady`, with the same item, and
/// nothing committed.
#[test]
fn start_send_with_no_room_held_is_refused_by_name() {
  let (tx, _rx) = bounded::<u32>(cap(1)).unwrap();
  let mut sink = tx.clone().into_sink(Single);
  assert!(matches!(send(&mut sink, 3), Err(SinkError::NotReady(3))));
  assert_eq!(tx.snapshot().queued(Single), 0, "nothing was committed");
}

/// A close. After the grant, `start_send` answers `Closed` with the item; on a closed channel,
/// `poll_ready` answers `Closed(None)`.
#[test]
fn a_close_hands_the_item_back() {
  let (tx, _rx) = bounded::<u32>(cap(1)).unwrap();
  let mut sink = tx.clone().into_sink(Single);
  let (_, waker) = Probe::new();
  assert!(matches!(ready(&mut sink, &waker), Poll::Ready(Ok(()))));
  assert!(tx.close());
  assert!(matches!(
    send(&mut sink, 4),
    Err(SinkError::Closed(Some(4)))
  ));
  let mut late = tx.clone().into_sink(Single);
  assert!(matches!(
    ready(&mut late, &waker),
    Poll::Ready(Err(SinkError::Closed(None)))
  ));
}

/// `poll_close` lets go of the sink's sender, and of no more. The sender count falls by one,
/// and another sender still sends. Where the sink held the last sender, the receiver reads `Ended`
/// after the drain.
#[test]
fn poll_close_lets_go_of_the_sinks_sender_and_of_no_more() {
  let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
  let other = tx.clone();
  let mut sink = tx.into_sink(Single);
  let (_, waker) = Probe::new();
  assert_eq!(rx.sender_count(), 2);
  assert!(matches!(close(&mut sink, &waker), Poll::Ready(Ok(()))));
  assert_eq!(rx.sender_count(), 1, "the sink let its sender go");
  assert!(sink.get_ref().is_none());
  assert_eq!(
    other.try_send(Single, 1),
    Ok(()),
    "the other sender still sends"
  );

  let mut last = other.into_sink(Single);
  assert!(matches!(close(&mut last, &waker), Poll::Ready(Ok(()))));
  assert_eq!(
    rx.try_recv().unwrap().map(|received| received.into_item()),
    Some(1)
  );
  assert!(matches!(rx.try_recv(), Err(crate::Ended(_))));
}

/// A routed sink routes. Each message lands in its own lane, its lane read once. With room,
/// `start_send` has committed when it returns. With the lane full the message is held: `poll_ready`
/// and `poll_flush` are pending until room comes, and a second `start_send` meanwhile answers
/// `NotReady` with its message; the sink reserves in no other lane. A close answers `Held` with the
/// held message, from the poll.
#[test]
fn a_routed_sink_routes() {
  let reads = Cell::new(0);
  let (tx, rx) = three::<Msg<'_>>(1);
  let mut sink = tx.clone().into_routed_sink();
  let (probe, waker) = Probe::new();

  assert!(matches!(ready(&mut sink, &waker), Poll::Ready(Ok(()))));
  assert!(send(&mut sink, Msg::new(Three::A, 1, &reads)).is_ok());
  assert_eq!(tx.snapshot().queued(Three::A), 1, "committed at once");
  assert!(matches!(flush(&mut sink, &waker), Poll::Ready(Ok(()))));
  assert_eq!(reads.get(), 1, "the lane was read once");

  tx.try_send(Three::B, Msg::new(Three::B, 2, &reads))
    .unwrap();
  assert!(
    send(&mut sink, Msg::new(Three::B, 3, &reads)).is_ok(),
    "the message is held"
  );
  assert!(ready(&mut sink, &waker).is_pending());
  assert!(flush(&mut sink, &waker).is_pending());
  assert!(matches!(
    send(&mut sink, Msg::new(Three::C, 4, &reads)),
    Err(SinkError::NotReady(ref msg)) if msg.serial == 4
  ));
  let snapshot = tx.snapshot();
  assert_eq!(
    (snapshot.reserved(Three::A), snapshot.reserved(Three::C)),
    (0, 0),
    "the sink reserves in no other lane"
  );
  assert_eq!(snapshot.queued(Three::C), 0);

  assert_eq!(
    rx.try_recv().unwrap().map(|received| received.lane()),
    Some(Three::A)
  );
  assert_eq!(
    rx.try_recv()
      .unwrap()
      .map(|received| received.item().serial),
    Some(2)
  );
  assert!(probe.take(), "room in the message's lane woke the sink");
  assert!(matches!(flush(&mut sink, &waker), Poll::Ready(Ok(()))));
  assert_eq!(
    rx.try_recv()
      .unwrap()
      .map(|received| (received.lane(), received.item().serial)),
    Some((Three::B, 3)),
    "the held message landed in its own lane"
  );

  tx.try_send(Three::B, Msg::new(Three::B, 5, &reads))
    .unwrap();
  assert!(send(&mut sink, Msg::new(Three::B, 6, &reads)).is_ok());
  assert!(tx.close());
  assert!(matches!(
    flush(&mut sink, &waker),
    Poll::Ready(Err(SinkError::Held(ref msg))) if msg.serial == 6
  ));
  assert_eq!(reads.get(), 3, "each message's lane was read once");
}

/// A dropped routed sink leaves its line. Holding a message and waiting, it is dropped; room
/// that then comes in that lane goes to the reserve behind it.
#[test]
fn a_dropped_routed_sink_leaves_its_line() {
  let reads = Cell::new(0);
  let (tx, rx) = three::<Msg<'_>>(1);
  tx.try_send(Three::B, Msg::new(Three::B, 1, &reads))
    .unwrap();
  let mut sink = tx.clone().into_routed_sink();
  let (_, waker) = Probe::new();
  assert!(send(&mut sink, Msg::new(Three::B, 2, &reads)).is_ok());
  assert!(
    flush(&mut sink, &waker).is_pending(),
    "the sink waits in line"
  );
  let (behind_probe, behind_waker) = Probe::new();
  let mut behind = tx.reserve(Three::B);
  assert!(poll_with(&mut behind, &behind_waker).is_pending());
  drop(sink);
  assert!(rx.try_recv().unwrap().is_some(), "room comes in the lane");
  assert!(behind_probe.take(), "the reserve behind is granted");
  assert!(matches!(
    poll_with(&mut behind, &behind_waker),
    Poll::Ready(Ok(_))
  ));
}

/// A sink gives its unit back exactly once. A lane sink holds a unit of lane B, on a channel
/// of three lanes whose policy stamps, and `start_send` runs a `stamp` that panics: afterwards the
/// lane's room reads its capacity, not one more; the sink still holds its sender; and a later
/// `poll_ready` reserves afresh.
#[test]
fn a_sink_gives_its_unit_back_exactly_once() {
  let options = Options::from_fn(|_| LaneOptions::new(cap(1)));
  let (tx, _rx) = channel_with::<u32, Three, _>(options, Stamping::default()).unwrap();
  let mut sink = tx.clone().into_sink(Three::B);
  let (_, waker) = Probe::new();
  assert!(matches!(ready(&mut sink, &waker), Poll::Ready(Ok(()))));
  tx.policy().armed.store(true, SeqCst);
  let sent = catch_unwind(AssertUnwindSafe(|| send(&mut sink, 1)));
  tx.policy().armed.store(false, SeqCst);
  assert!(sent.is_err(), "the stamp panicked");
  assert_eq!(
    tx.snapshot().remaining(Three::B),
    1,
    "the unit went back once"
  );
  assert!(sink.get_ref().is_some(), "the sink still holds its sender");
  assert!(matches!(ready(&mut sink, &waker), Poll::Ready(Ok(()))));
  assert_eq!(
    tx.snapshot().remaining(Three::B),
    0,
    "a later `poll_ready` reserves afresh"
  );
  drop(sink);
  assert_eq!(tx.snapshot().remaining(Three::B), 1);
}

/// `poll_close` settles what the sink holds, and `get_ref` says so. A sink granted in line
/// passes the grant on to the reserve behind it at the `poll_close`; a sink that holds a unit
/// gives it back. Afterwards `get_ref` is `None`, `poll_ready` and `start_send` answer
/// `SinkClosed`, and `poll_flush` and `poll_close` are ready.
#[test]
fn poll_close_settles_what_the_sink_holds() {
  let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
  tx.try_send(Single, 0).unwrap();
  let mut sink = tx.clone().into_sink(Single);
  let (_, waker) = Probe::new();
  assert!(
    ready(&mut sink, &waker).is_pending(),
    "the sink waits in line"
  );
  let (behind_probe, behind_waker) = Probe::new();
  let mut behind = tx.reserve(Single);
  assert!(poll_with(&mut behind, &behind_waker).is_pending());
  assert!(
    rx.try_recv().unwrap().is_some(),
    "a receive grants the sink"
  );
  assert!(matches!(close(&mut sink, &waker), Poll::Ready(Ok(()))));
  assert!(
    behind_probe.take(),
    "the grant passed on at the `poll_close`"
  );
  assert!(sink.get_ref().is_none());
  assert!(matches!(
    ready(&mut sink, &waker),
    Poll::Ready(Err(SinkError::SinkClosed(None)))
  ));
  assert!(matches!(
    send(&mut sink, 9),
    Err(SinkError::SinkClosed(Some(9)))
  ));
  assert!(matches!(flush(&mut sink, &waker), Poll::Ready(Ok(()))));
  assert!(matches!(close(&mut sink, &waker), Poll::Ready(Ok(()))));
  assert!(matches!(
    poll_with(&mut behind, &behind_waker),
    Poll::Ready(Ok(_))
  ));
  drop(behind);

  let mut sink = tx.clone().into_sink(Single);
  assert!(matches!(ready(&mut sink, &waker), Poll::Ready(Ok(()))));
  assert_eq!(tx.snapshot().remaining(Single), 0);
  assert!(matches!(close(&mut sink, &waker), Poll::Ready(Ok(()))));
  assert_eq!(tx.snapshot().remaining(Single), 1, "the unit went back");
}

/// A sink that unwinds while it is granted holds nothing. A waiting `poll_ready` stores one
/// waker; a second `poll_ready`, with another waker, is granted while it clones that waker, and
/// the clone's drop then panics. Afterwards the channel is open, the lane's room reads its
/// capacity, and a later `poll_ready` reserves.
///
/// The clone's receive goes through a clone of the receiver: the hook is dropped once it has run,
/// and a receiver it owned alone would close the channel with its drop.
#[test]
fn a_sink_that_unwinds_while_granted_holds_nothing() {
  let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
  tx.try_send(Single, 0).unwrap();
  let mut sink = tx.clone().into_sink(Single);
  let first = Arc::new(Faults::default());
  assert!(
    ready(&mut sink, &first.waker()).is_pending(),
    "the sink waits in line"
  );
  let second = Arc::new(Faults::default());
  let receiver = rx.clone();
  *second.on_clone.lock().unwrap() = Some(Box::new(move || {
    drop(receiver.try_recv());
  }));
  let waker = second.waker();
  second.drop_panics.store(true, SeqCst);
  let unwound = catch_unwind(AssertUnwindSafe(|| ready(&mut sink, &waker)));
  second.drop_panics.store(false, SeqCst);
  drop(waker);
  assert!(unwound.is_err(), "the spare waker's drop panicked");
  assert_eq!(
    tx.snapshot().queued(Single),
    0,
    "the clone's receive took the item"
  );
  assert!(!tx.is_closed(), "the channel is open");
  assert_eq!(
    tx.snapshot().remaining(Single),
    1,
    "the granted unit went back as the poll unwound"
  );
  let (_, fine) = Probe::new();
  assert!(
    matches!(ready(&mut sink, &fine), Poll::Ready(Ok(()))),
    "a later `poll_ready` reserves"
  );
}

/// A sink reaches the channel only through its two values, a wait that owns its handle and a
/// unit. The text of `sink.rs` names none of a lane's raw doors and none of the commit's halves,
/// mints no unit of its own, and has no `Drop` of its own: a wait's leave and a unit's give-back
/// are those values' own drops, and no path of a sink can forget them.
#[test]
fn a_sink_names_no_raw_door_of_the_channel() {
  let source = include_str!("../mod.rs");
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
    assert!(!source.contains(word), "`sink.rs` names `{word}`");
  }
}

/// A lane sink moves no count of its channel between items. After the sink's first item, the
/// channel's strong count reads the same after `poll_ready`, after `start_send`, and across three
/// more items; and the same once the sink has waited on a full lane and been granted: a unit takes
/// the sink's spare handle, a grant moves the wait's into its unit, and a commit hands it back.
/// `poll_close` lets go of the spare handle with the sender.
#[cfg(not(loom))]
#[test]
fn a_lane_sink_moves_no_count_between_items() {
  let (tx, rx) = bounded::<u32>(cap(4)).unwrap();
  let mut sink = tx.clone().into_sink(Single);
  let (probe, waker) = Probe::new();
  assert!(matches!(ready(&mut sink, &waker), Poll::Ready(Ok(()))));
  assert!(send(&mut sink, 0).is_ok());
  let count = tx.strong_count();
  for item in 1..4 {
    assert!(matches!(ready(&mut sink, &waker), Poll::Ready(Ok(()))));
    assert_eq!(
      tx.strong_count(),
      count,
      "`poll_ready` moved the channel's count"
    );
    assert!(send(&mut sink, item).is_ok());
    assert_eq!(
      tx.strong_count(),
      count,
      "`start_send` moved the channel's count"
    );
  }
  assert!(
    ready(&mut sink, &waker).is_pending(),
    "the sink waits on the full lane"
  );
  assert_eq!(
    tx.strong_count(),
    count,
    "the wait moved the channel's count"
  );
  assert_eq!(
    rx.try_recv().unwrap().map(|received| received.into_item()),
    Some(0)
  );
  assert!(probe.take(), "the receive granted the sink");
  assert!(matches!(ready(&mut sink, &waker), Poll::Ready(Ok(()))));
  assert_eq!(
    tx.strong_count(),
    count,
    "the grant moved the channel's count"
  );
  assert!(send(&mut sink, 4).is_ok());
  assert_eq!(
    tx.strong_count(),
    count,
    "the commit after the grant moved the channel's count"
  );
  assert!(matches!(close(&mut sink, &waker), Poll::Ready(Ok(()))));
  assert_eq!(
    tx.strong_count(),
    count - 2,
    "`poll_close` kept a handle on the channel alive"
  );
}

/// A held message whose lane closes comes back from `poll_ready` as `Held`, never confused with a
/// later message given to `start_send` (which comes back as `Closed(Some(second))`), and
/// `poll_close` leaves both `poll_ready` and `start_send` answering `SinkClosed`.
#[test]
fn a_held_message_comes_back_as_held_and_sink_closed_is_distinct() {
  let reads = Cell::new(0);
  let (tx, _rx) = three::<Msg<'_>>(1);
  tx.try_send(Three::B, Msg::new(Three::B, 1, &reads))
    .unwrap();
  let mut sink = tx.clone().into_routed_sink();
  let (_, waker) = Probe::new();
  assert!(send(&mut sink, Msg::new(Three::B, 2, &reads)).is_ok());
  assert!(tx.close());
  assert!(matches!(
    ready(&mut sink, &waker),
    Poll::Ready(Err(SinkError::Held(ref msg))) if msg.serial == 2
  ));
  assert!(matches!(
    send(&mut sink, Msg::new(Three::B, 3, &reads)),
    Err(SinkError::Closed(Some(ref msg))) if msg.serial == 3
  ));
  assert!(matches!(close(&mut sink, &waker), Poll::Ready(Ok(()))));
  assert!(matches!(
    ready(&mut sink, &waker),
    Poll::Ready(Err(SinkError::SinkClosed(None)))
  ));
  assert!(matches!(
    send(&mut sink, Msg::new(Three::A, 4, &reads)),
    Err(SinkError::SinkClosed(Some(ref msg))) if msg.serial == 4
  ));

  assert_eq!(SinkError::Closed(Some(1_u32)).into_inner(), Some(1));
  assert_eq!(SinkError::<u32>::Closed(None).into_inner(), None);
  assert_eq!(SinkError::SinkClosed(Some(2_u32)).into_inner(), Some(2));
  assert_eq!(SinkError::<u32>::SinkClosed(None).into_inner(), None);
  assert_eq!(SinkError::Held(3_u32).into_inner(), Some(3));
  assert_eq!(SinkError::NotReady(4_u32).into_inner(), Some(4));
  assert_eq!(
    format!("{}", SinkError::<u32>::Closed(None)),
    "the lane is closed"
  );
  assert_eq!(
    format!("{}", SinkError::<u32>::SinkClosed(None)),
    "the sink was closed"
  );
  assert_eq!(
    format!("{}", SinkError::Held(1_u32)),
    "the message the sink held was refused"
  );
  assert_eq!(
    format!("{:?}", SinkError::SinkClosed(Some(1_u32))),
    "SinkClosed(Some(..))"
  );
  assert_eq!(
    format!("{:?}", SinkError::<u32>::SinkClosed(None)),
    "SinkClosed(None)"
  );
  assert_eq!(format!("{:?}", SinkError::Held(1_u32)), "Held(..)");
}

/// A `poll_close` that answers `Held` closes the sink all the same. A routed sink holds a message,
/// and its lane closes: `poll_close` hands the message back in `Held`, and lets go of the sender.
/// Afterwards `poll_ready` and `start_send` answer `SinkClosed`.
#[test]
fn a_poll_close_that_answers_held_closes_the_sink() {
  let reads = Cell::new(0);
  let (tx, _rx) = three::<Msg<'_>>(1);
  tx.try_send(Three::B, Msg::new(Three::B, 1, &reads))
    .unwrap();
  let mut sink = tx.clone().into_routed_sink();
  let (_, waker) = Probe::new();
  assert!(
    send(&mut sink, Msg::new(Three::B, 2, &reads)).is_ok(),
    "the message is held"
  );
  assert!(tx.close());
  assert!(matches!(
    close(&mut sink, &waker),
    Poll::Ready(Err(SinkError::Held(ref msg))) if msg.serial == 2
  ));
  assert!(sink.get_ref().is_none(), "the sink let its sender go");
  assert!(matches!(
    ready(&mut sink, &waker),
    Poll::Ready(Err(SinkError::SinkClosed(None)))
  ));
  assert!(matches!(
    send(&mut sink, Msg::new(Three::A, 3, &reads)),
    Err(SinkError::SinkClosed(Some(ref msg))) if msg.serial == 3
  ));
}
