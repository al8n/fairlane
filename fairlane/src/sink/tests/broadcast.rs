//! The laws of the sinks, again over a broadcast of two subscribers, beside the laws of the
//! channel's sinks they twin, and named as those are where the words are the same. One unit is one
//! unit in every subscriber. A broadcast refuses as `NoSubscribers`, which is not final, where a
//! channel refuses as `Closed`; a broadcast's sink answers `SinkClosed` only once `poll_close` has
//! closed it.

use core::{cell::Cell, panic::AssertUnwindSafe, sync::atomic::Ordering::SeqCst, task::Poll};
use std::{
  panic::catch_unwind,
  sync::{Arc, Mutex},
};

use super::{Stamping, cap, close, flush, ready, send, three};
use crate::{
  Broadcast, DefaultPolicy, Lane, LaneOptions, Options, Policy, Receiver, Routed, Sender, Single,
  Strict, bounded,
  broadcast::SinkError,
  channel_with,
  testing::{Faults, Probe, Three, poll_with},
};

/// A subscriber of a law's broadcast: a sender the law keeps beside the broadcast's own, and the
/// channel's receiver.
struct Sub<T, L: Lane = Single, Y: Policy<L> = DefaultPolicy<L>> {
  tx: Sender<T, L, Y>,
  rx: Receiver<T, L, Y>,
}

/// A law's broadcast, and its subscribers in the broadcast's order.
type Fanout<T, L, Y> = (Broadcast<T, L, Y>, Vec<Sub<T, L, Y>>);

/// A broadcast over two channels made by `make`, in the broadcast's order: the order a send
/// reserves in.
fn two_of<T, L: Lane, Y: Policy<L>>(
  make: impl Fn() -> (Sender<T, L, Y>, Receiver<T, L, Y>),
) -> Fanout<T, L, Y> {
  let broadcast = Broadcast::<T, L, Y>::new();
  let mut ids = Vec::new();
  let mut subs = Vec::new();
  for _ in 0..2 {
    let (tx, rx) = make();
    ids.push(broadcast.subscribe(tx.clone()).unwrap());
    subs.push(Sub { tx, rx });
  }
  if broadcast.order() != ids {
    subs.reverse();
  }
  (broadcast, subs)
}

/// A message that names its lane, with a serial, and counts the readings of its lane. A
/// broadcast's sink asks `Clone` of its items.
#[derive(Clone)]
struct Note<'a> {
  lane: Three,
  serial: u32,
  reads: &'a Cell<usize>,
}

impl<'a> Note<'a> {
  fn new(lane: Three, serial: u32, reads: &'a Cell<usize>) -> Self {
    Self {
      lane,
      serial,
      reads,
    }
  }
}

impl Routed for Note<'_> {
  type Lane = Three;

  fn lane(&self) -> Three {
    self.reads.set(self.reads.get() + 1);
    self.lane
  }
}

/// A lane sink's `poll_ready` holds exactly one unit in every subscriber. One unit is reserved in
/// each after it, and a second `poll_ready` takes no more; `start_send` commits with no further
/// step, to the sink's lane of every subscriber.
#[test]
fn a_lane_sink_holds_exactly_one_unit() {
  let (broadcast, subs) = two_of(|| three::<u32>(2));
  let mut sink = broadcast.clone().into_sink(Three::B);
  let (_, waker) = Probe::new();
  assert!(matches!(ready(&mut sink, &waker), Poll::Ready(Ok(()))));
  for sub in &subs {
    assert_eq!(
      sub.tx.snapshot().reserved(Three::B),
      1,
      "`poll_ready` holds one unit in each subscriber"
    );
  }
  assert!(matches!(ready(&mut sink, &waker), Poll::Ready(Ok(()))));
  for sub in &subs {
    assert_eq!(
      sub.tx.snapshot().reserved(Three::B),
      1,
      "a second `poll_ready` takes no more"
    );
  }
  assert!(send(&mut sink, 5).is_ok());
  for sub in &subs {
    let snapshot = sub.tx.snapshot();
    assert_eq!(
      (snapshot.reserved(Three::B), snapshot.queued(Three::B)),
      (0, 1),
      "`start_send` committed through the unit held"
    );
    assert_eq!(
      sub
        .rx
        .try_recv()
        .unwrap()
        .map(|received| (received.lane(), received.into_item())),
      Some((Three::B, 5))
    );
  }
}

/// A lane sink's later items take no lock of the broadcast's: after its first item, `poll_ready` is
/// ready and `start_send` commits beside a held lock.
#[cfg(not(loom))]
#[cfg_attr(miri, ignore = "real threads and a timeout")]
#[test]
fn a_lane_sinks_later_items_take_no_lock_of_the_broadcast() {
  let (broadcast, subs) = two_of(|| bounded::<u32>(cap(2)).unwrap());
  let mut sink = broadcast.clone().into_sink(Single);
  let (_, waker) = Probe::new();
  assert!(matches!(ready(&mut sink, &waker), Poll::Ready(Ok(()))));
  assert!(send(&mut sink, 1).is_ok());
  let (beside, sent) = crate::testing::beside_a_held_lock(&broadcast, || {
    let is_ready = matches!(ready(&mut sink, &waker), Poll::Ready(Ok(())));
    is_ready && send(&mut sink, 2).is_ok()
  });
  assert!(
    beside,
    "a lane sink's later item waited for the broadcast's lock"
  );
  assert!(
    sent,
    "the sink's `poll_ready` was ready, and its `start_send` committed"
  );
  for sub in &subs {
    let items: Vec<u32> = core::iter::from_fn(|| {
      sub
        .rx
        .try_recv()
        .unwrap()
        .map(|received| received.into_item())
    })
    .collect();
    assert_eq!(items, [1, 2], "each subscriber holds both items");
  }
}

/// A dropped lane sink gives back what it holds. Waiting at the second subscriber, holding the
/// first's unit, and granted there, it is dropped: its unit in the first is back, and the grant
/// goes to the reserve behind it in the second. Ready, holding a unit in each, it is dropped, and
/// every unit goes back.
#[test]
fn a_dropped_lane_sink_gives_back_what_it_holds() {
  let (broadcast, subs) = two_of(|| bounded::<u32>(cap(1)).unwrap());
  subs[1].tx.try_send(Single, 0).unwrap();
  let mut sink = broadcast.clone().into_sink(Single);
  let (_, waker) = Probe::new();
  assert!(
    ready(&mut sink, &waker).is_pending(),
    "the sink waits at the second subscriber"
  );
  assert_eq!(
    subs[0].tx.snapshot().reserved(Single),
    1,
    "it holds the first's unit"
  );
  let (behind_probe, behind_waker) = Probe::new();
  let mut behind = subs[1].tx.reserve(Single);
  assert!(poll_with(&mut behind, &behind_waker).is_pending());
  assert!(
    subs[1].rx.try_recv().unwrap().is_some(),
    "a receive grants the sink"
  );
  drop(sink);
  assert_eq!(
    subs[0].tx.snapshot().remaining(Single),
    1,
    "its unit in the first is back"
  );
  assert!(
    behind_probe.take(),
    "the grant passed on to the reserve behind"
  );
  assert!(matches!(
    poll_with(&mut behind, &behind_waker),
    Poll::Ready(Ok(_))
  ));
  drop(behind);

  let mut sink = broadcast.clone().into_sink(Single);
  assert!(matches!(ready(&mut sink, &waker), Poll::Ready(Ok(()))));
  for sub in &subs {
    assert_eq!(
      sub.tx.snapshot().remaining(Single),
      0,
      "the sink holds a unit in each"
    );
  }
  drop(sink);
  for sub in &subs {
    assert_eq!(
      sub.tx.snapshot().remaining(Single),
      1,
      "every unit went back"
    );
  }
}

/// A lane sink that waits holds what it took. Two subscribers of one unit each, in the broadcast's
/// order: the first empty, the second full. The sink's `poll_ready` waits. A reserve of the first
/// subscriber's own sender, polled meanwhile, waits in that subscriber's line, and is not granted
/// its unit while the sink waits. Once the sink is dropped, the unit goes back, to that reserve.
///
/// The law sets a hook to poll the reserve first. The walk of a reserve that never waits runs it,
/// once, right after it takes a unit in a subscriber: the walk of the broadcast's `try_reserve`,
/// and of each door that tries before it waits. A lane sink's `poll_ready` takes room only through
/// its wait, which never reaches the hook, and the reserve is then first polled after it. A lane
/// sink that took room by that walk before its wait would reach the hook between its take in the
/// first subscriber and its look at the second, with the reserve in line, and would give it the
/// unit it took. The law holds whichever poll of the reserve comes first.
#[cfg(not(loom))]
#[test]
fn a_lane_sink_that_waits_holds_what_it_took() {
  let (broadcast, subs) = two_of(|| bounded::<u32>(cap(1)).unwrap());
  let _hooks = crate::testing::Disarm(&broadcast);
  subs[1].tx.try_send(Single, 0).unwrap();
  let competitor = Arc::new(Mutex::new(subs[0].tx.reserve_owned(Single)));
  let (competitor_probe, competitor_waker) = Probe::new();
  let in_hook = competitor.clone();
  let hook_waker = competitor_waker.clone();
  broadcast.after_a_take(move || {
    assert!(
      poll_with(&mut *in_hook.lock().unwrap(), &hook_waker).is_pending(),
      "the reserve waits in the first subscriber's line"
    );
  });
  let mut sink = broadcast.clone().into_sink(Single);
  let (_, waker) = Probe::new();
  assert!(ready(&mut sink, &waker).is_pending(), "the sink waits");
  assert!(
    poll_with(&mut *competitor.lock().unwrap(), &competitor_waker).is_pending(),
    "the first subscriber's unit is not granted to the reserve while the sink waits"
  );
  drop(sink);
  assert!(
    competitor_probe.take(),
    "the sink's unit in the first subscriber went back, to the reserve"
  );
  assert!(matches!(
    poll_with(&mut *competitor.lock().unwrap(), &competitor_waker),
    Poll::Ready(Ok(_))
  ));
}

/// `start_send` with no room held is refused by name: `NotReady`, with the same item, and nothing
/// committed anywhere.
#[test]
fn start_send_with_no_room_held_is_refused_by_name() {
  let (broadcast, subs) = two_of(|| bounded::<u32>(cap(1)).unwrap());
  let mut sink = broadcast.clone().into_sink(Single);
  assert!(matches!(send(&mut sink, 3), Err(SinkError::NotReady(3))));
  for sub in &subs {
    assert_eq!(sub.tx.snapshot().queued(Single), 0, "nothing was committed");
  }
}

/// A refusal hands the item back. Granted, the sink's subscribers all close: `start_send` answers
/// `NoSubscribers` with the item. With no subscriber left, `poll_ready` answers
/// `NoSubscribers(None)`.
#[test]
fn a_refusal_hands_the_item_back() {
  let (broadcast, subs) = two_of(|| bounded::<u32>(cap(1)).unwrap());
  let mut sink = broadcast.clone().into_sink(Single);
  let (_, waker) = Probe::new();
  assert!(matches!(ready(&mut sink, &waker), Poll::Ready(Ok(()))));
  for sub in &subs {
    assert!(sub.rx.close());
  }
  assert!(matches!(
    send(&mut sink, 4),
    Err(SinkError::NoSubscribers(Some(4)))
  ));
  let mut late = broadcast.clone().into_sink(Single);
  assert!(matches!(
    ready(&mut late, &waker),
    Poll::Ready(Err(SinkError::NoSubscribers(None)))
  ));
}

/// `poll_close` lets go of the sink's handle on the broadcast, and of no more. The broadcast holds
/// its subscriber's only sender: while another handle lives, the channel stays open, and that
/// handle still sends. Where the sink held the last handle, its `poll_close` lets the broadcast's
/// sender go, and the receiver reads `Ended` after the drain.
#[test]
fn poll_close_lets_go_of_the_sinks_handle_and_of_no_more() {
  let broadcast = Broadcast::<u32>::new();
  let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
  broadcast.subscribe(tx).unwrap();
  let other = broadcast.clone();
  let mut sink = broadcast.into_sink(Single);
  let (_, waker) = Probe::new();
  assert!(matches!(close(&mut sink, &waker), Poll::Ready(Ok(()))));
  assert!(sink.get_ref().is_none(), "the sink let its handle go");
  assert!(
    !rx.is_closed(),
    "another handle of the broadcast holds the channel open"
  );
  assert_eq!(
    other.try_send(Single, 1),
    Ok(()),
    "the other handle still sends"
  );

  let mut last = other.into_sink(Single);
  assert!(matches!(close(&mut last, &waker), Poll::Ready(Ok(()))));
  assert_eq!(
    rx.try_recv().unwrap().map(|received| received.into_item()),
    Some(1)
  );
  assert!(matches!(rx.try_recv(), Err(crate::Ended(_))));
}

/// A routed sink routes. Each message lands in its own lane of every subscriber, its lane read
/// once. With room, `start_send` has committed when it returns. Where the second subscriber's lane
/// is full the message is held: `poll_ready` and `poll_flush` are pending until room comes, and a
/// second `start_send` meanwhile answers `NotReady` with its message; the sink reserves in no other
/// lane. A message held where every subscriber has since closed comes back in `Held`, from the
/// poll.
#[test]
fn a_routed_sink_routes() {
  let reads = Cell::new(0);
  let (broadcast, subs) = two_of(|| three::<Note<'_>>(1));
  let mut sink = broadcast.clone().into_routed_sink();
  let (probe, waker) = Probe::new();

  assert!(matches!(ready(&mut sink, &waker), Poll::Ready(Ok(()))));
  assert!(send(&mut sink, Note::new(Three::A, 1, &reads)).is_ok());
  for sub in &subs {
    assert_eq!(
      sub.tx.snapshot().queued(Three::A),
      1,
      "committed at once, in every subscriber"
    );
  }
  assert!(matches!(flush(&mut sink, &waker), Poll::Ready(Ok(()))));
  assert_eq!(reads.get(), 1, "the lane was read once");

  subs[1]
    .tx
    .try_send(Three::B, Note::new(Three::B, 2, &reads))
    .unwrap();
  assert!(
    send(&mut sink, Note::new(Three::B, 3, &reads)).is_ok(),
    "the message is held"
  );
  assert!(ready(&mut sink, &waker).is_pending());
  assert!(flush(&mut sink, &waker).is_pending());
  assert!(matches!(
    send(&mut sink, Note::new(Three::C, 4, &reads)),
    Err(SinkError::NotReady(ref msg)) if msg.serial == 4
  ));
  for sub in &subs {
    let snapshot = sub.tx.snapshot();
    assert_eq!(
      (snapshot.reserved(Three::A), snapshot.reserved(Three::C)),
      (0, 0),
      "the sink reserves in no other lane"
    );
    assert_eq!(snapshot.queued(Three::C), 0);
  }

  assert_eq!(
    subs[1]
      .rx
      .try_recv()
      .unwrap()
      .map(|received| received.lane()),
    Some(Three::A)
  );
  assert_eq!(
    subs[1]
      .rx
      .try_recv()
      .unwrap()
      .map(|received| received.item().serial),
    Some(2)
  );
  assert!(probe.take(), "room in the message's lane woke the sink");
  assert!(matches!(flush(&mut sink, &waker), Poll::Ready(Ok(()))));
  for sub in &subs {
    assert_eq!(
      sub.tx.snapshot().queued(Three::B),
      1,
      "the held message landed in its own lane, in every subscriber"
    );
  }
  assert_eq!(
    subs[1]
      .rx
      .try_recv()
      .unwrap()
      .map(|received| (received.lane(), received.item().serial)),
    Some((Three::B, 3))
  );

  subs[1]
    .tx
    .try_send(Three::B, Note::new(Three::B, 5, &reads))
    .unwrap();
  assert!(send(&mut sink, Note::new(Three::B, 6, &reads)).is_ok());
  for sub in &subs {
    assert!(sub.rx.close());
  }
  assert!(matches!(
    flush(&mut sink, &waker),
    Poll::Ready(Err(SinkError::Held(ref msg))) if msg.serial == 6
  ));
  assert_eq!(reads.get(), 3, "each message's lane was read once");
}

/// A dropped routed sink leaves its line. Holding a message, waiting at the second subscriber and
/// holding the first's unit, it is dropped: its unit in the first is back, and room that then comes
/// in the second goes to the reserve behind it.
#[test]
fn a_dropped_routed_sink_leaves_its_line() {
  let reads = Cell::new(0);
  let (broadcast, subs) = two_of(|| three::<Note<'_>>(1));
  subs[1]
    .tx
    .try_send(Three::B, Note::new(Three::B, 1, &reads))
    .unwrap();
  let mut sink = broadcast.clone().into_routed_sink();
  let (_, waker) = Probe::new();
  assert!(send(&mut sink, Note::new(Three::B, 2, &reads)).is_ok());
  assert!(
    flush(&mut sink, &waker).is_pending(),
    "the sink waits at the second subscriber"
  );
  let (behind_probe, behind_waker) = Probe::new();
  let mut behind = subs[1].tx.reserve(Three::B);
  assert!(poll_with(&mut behind, &behind_waker).is_pending());
  drop(sink);
  assert_eq!(
    subs[0].tx.snapshot().remaining(Three::B),
    1,
    "its unit in the first is back"
  );
  assert!(
    subs[1].rx.try_recv().unwrap().is_some(),
    "room comes in the lane"
  );
  assert!(behind_probe.take(), "the reserve behind is granted");
  assert!(matches!(
    poll_with(&mut behind, &behind_waker),
    Poll::Ready(Ok(_))
  ));
}

/// A sink gives its units back exactly once. A lane sink holds a unit of lane B in each
/// subscriber, of three lanes whose policies stamp, and `start_send` runs a `stamp` that panics, at
/// the second subscriber. Afterwards nothing is committed, and each lane's room reads its capacity,
/// not one more; the sink still holds its handle; and a later `poll_ready` reserves afresh.
#[test]
fn a_sink_gives_its_unit_back_exactly_once() {
  let (broadcast, subs) = two_of(|| {
    let options = Options::from_fn(|_| LaneOptions::new(cap(1)));
    channel_with::<u32, Three, _>(options, Stamping::default()).unwrap()
  });
  let mut sink = broadcast.clone().into_sink(Three::B);
  let (_, waker) = Probe::new();
  assert!(matches!(ready(&mut sink, &waker), Poll::Ready(Ok(()))));
  subs[1].tx.policy().armed.store(true, SeqCst);
  let sent = catch_unwind(AssertUnwindSafe(|| send(&mut sink, 1)));
  subs[1].tx.policy().armed.store(false, SeqCst);
  assert!(sent.is_err(), "the stamp panicked");
  for sub in &subs {
    let snapshot = sub.tx.snapshot();
    assert_eq!(
      (snapshot.queued(Three::B), snapshot.remaining(Three::B)),
      (0, 1),
      "nothing was committed, and each unit went back once"
    );
  }
  assert!(sink.get_ref().is_some(), "the sink still holds its handle");
  assert!(matches!(ready(&mut sink, &waker), Poll::Ready(Ok(()))));
  for sub in &subs {
    assert_eq!(
      sub.tx.snapshot().remaining(Three::B),
      0,
      "a later `poll_ready` reserves afresh"
    );
  }
  drop(sink);
  for sub in &subs {
    assert_eq!(sub.tx.snapshot().remaining(Three::B), 1);
  }
}

/// `poll_close` settles what the sink holds, and `get_ref` says so. A sink that waits at the second
/// subscriber, holding the first's unit, and is granted there, gives the first's unit back and
/// passes the grant on to the reserve behind it, at the `poll_close`; a sink that holds a unit in
/// each gives them back. Afterwards `get_ref` is `None`, `poll_ready` and `start_send` answer
/// `SinkClosed`, and `poll_flush` and `poll_close` are ready.
#[test]
fn poll_close_settles_what_the_sink_holds() {
  let (broadcast, subs) = two_of(|| bounded::<u32>(cap(1)).unwrap());
  subs[1].tx.try_send(Single, 0).unwrap();
  let mut sink = broadcast.clone().into_sink(Single);
  let (_, waker) = Probe::new();
  assert!(
    ready(&mut sink, &waker).is_pending(),
    "the sink waits at the second subscriber"
  );
  let (behind_probe, behind_waker) = Probe::new();
  let mut behind = subs[1].tx.reserve(Single);
  assert!(poll_with(&mut behind, &behind_waker).is_pending());
  assert!(
    subs[1].rx.try_recv().unwrap().is_some(),
    "a receive grants the sink"
  );
  assert!(matches!(close(&mut sink, &waker), Poll::Ready(Ok(()))));
  assert_eq!(
    subs[0].tx.snapshot().remaining(Single),
    1,
    "its unit in the first went back at the `poll_close`"
  );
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

  let mut sink = broadcast.clone().into_sink(Single);
  assert!(matches!(ready(&mut sink, &waker), Poll::Ready(Ok(()))));
  for sub in &subs {
    assert_eq!(sub.tx.snapshot().remaining(Single), 0);
  }
  assert!(matches!(close(&mut sink, &waker), Poll::Ready(Ok(()))));
  for sub in &subs {
    assert_eq!(
      sub.tx.snapshot().remaining(Single),
      1,
      "every unit went back"
    );
  }
}

/// A sink that unwinds while it is granted holds nothing. A waiting `poll_ready` stores one waker,
/// at the second subscriber; a second `poll_ready`, with another waker, is granted there while it
/// clones that waker, and the clone's drop then panics. Afterwards every lane's room reads its
/// capacity, no send of the broadcast waits, and a later `poll_ready` reserves.
///
/// The clone's receive goes through a clone of the receiver: the hook is dropped once it has run,
/// and a receiver it owned alone would close the channel with its drop.
#[test]
fn a_sink_that_unwinds_while_granted_holds_nothing() {
  let (broadcast, subs) = two_of(|| bounded::<u32>(cap(1)).unwrap());
  subs[1].tx.try_send(Single, 0).unwrap();
  let mut sink = broadcast.clone().into_sink(Single);
  let first = Arc::new(Faults::default());
  assert!(
    ready(&mut sink, &first.waker()).is_pending(),
    "the sink waits at the second subscriber"
  );
  let second = Arc::new(Faults::default());
  let receiver = subs[1].rx.clone();
  *second.on_clone.lock().unwrap() = Some(Box::new(move || {
    drop(receiver.try_recv());
  }));
  let waker = second.waker();
  second.drop_panics.store(true, SeqCst);
  let unwound = catch_unwind(AssertUnwindSafe(|| ready(&mut sink, &waker)));
  second.drop_panics.store(false, SeqCst);
  drop(waker);
  assert!(unwound.is_err(), "a spare waker's drop panicked");
  assert_eq!(
    subs[1].tx.snapshot().queued(Single),
    0,
    "the clone's receive took the item"
  );
  for sub in &subs {
    assert_eq!(
      sub.tx.snapshot().remaining(Single),
      1,
      "every granted unit went back as the poll unwound"
    );
  }
  assert_eq!(broadcast.waiting(), 0, "no send of the broadcast waits");
  let (_, fine) = Probe::new();
  assert!(
    matches!(ready(&mut sink, &fine), Poll::Ready(Ok(()))),
    "a later `poll_ready` reserves"
  );
}

/// A broadcast with no subscriber refuses a sink by name, and not for good. A lane sink's
/// `poll_ready` answers `NoSubscribers(None)`, and the sink keeps its handle; a routed sink's
/// `start_send` hands its message back in `NoSubscribers`. After a `subscribe`, the same sinks
/// reserve afresh, and send.
#[test]
fn a_sink_with_no_subscriber_refuses_until_one_joins() {
  let broadcast = Broadcast::<u32>::new();
  let mut sink = broadcast.clone().into_sink(Single);
  let (_, waker) = Probe::new();
  assert!(matches!(
    ready(&mut sink, &waker),
    Poll::Ready(Err(SinkError::NoSubscribers(None)))
  ));
  assert!(
    sink.get_ref().is_some(),
    "the refusal is not final: the sink keeps its handle"
  );
  let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
  broadcast.subscribe(tx).unwrap();
  assert!(
    matches!(ready(&mut sink, &waker), Poll::Ready(Ok(()))),
    "after a `subscribe`, the sink reserves afresh"
  );
  assert!(send(&mut sink, 7).is_ok());
  assert_eq!(
    rx.try_recv().unwrap().map(|received| received.into_item()),
    Some(7)
  );

  let reads = Cell::new(0);
  let routing = Broadcast::<Note<'_>, Three, Strict>::new();
  let mut routed = routing.clone().into_routed_sink();
  assert!(matches!(
    send(&mut routed, Note::new(Three::A, 1, &reads)),
    Err(SinkError::NoSubscribers(Some(ref msg))) if msg.serial == 1
  ));
  let (tx, rx) = three::<Note<'_>>(1);
  routing.subscribe(tx).unwrap();
  assert!(send(&mut routed, Note::new(Three::A, 2, &reads)).is_ok());
  assert_eq!(
    rx.try_recv()
      .unwrap()
      .map(|received| received.item().serial),
    Some(2)
  );
}

/// A broadcast's sink reaches the broadcast only through the fan-out's two values, its owned
/// reserve and its permit. The text of `sink/broadcast.rs` names none of a lane's raw doors and
/// none of the commit's halves, mints no unit of its own, and has no `Drop` of its own.
#[test]
fn a_sink_names_no_raw_door_of_the_channel() {
  let source = include_str!("../broadcast.rs");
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
    assert!(!source.contains(word), "`sink/broadcast.rs` names `{word}`");
  }
}

/// On a broadcast's routed sink, a held message refused because every subscriber left comes back
/// from `poll_ready` as `Held`, a later message given to `start_send` comes back as
/// `NoSubscribers(Some(second))`, subscribing again restores the sink (`Held` is not final), and
/// `poll_close` leaves both `poll_ready` and `start_send` answering `SinkClosed`.
#[test]
fn a_held_message_comes_back_as_held_and_sink_closed_is_distinct() {
  let reads = Cell::new(0);
  let (broadcast, subs) = two_of(|| three::<Note<'_>>(1));
  subs[1]
    .tx
    .try_send(Three::B, Note::new(Three::B, 1, &reads))
    .unwrap();
  let mut sink = broadcast.clone().into_routed_sink();
  let (_, waker) = Probe::new();
  assert!(send(&mut sink, Note::new(Three::B, 2, &reads)).is_ok());
  for sub in &subs {
    assert!(sub.rx.close());
  }
  assert!(matches!(
    ready(&mut sink, &waker),
    Poll::Ready(Err(SinkError::Held(ref msg))) if msg.serial == 2
  ));
  assert!(matches!(
    send(&mut sink, Note::new(Three::B, 3, &reads)),
    Err(SinkError::NoSubscribers(Some(ref msg))) if msg.serial == 3
  ));
  let (tx, rx) = three::<Note<'_>>(1);
  broadcast.subscribe(tx).unwrap();
  assert!(matches!(ready(&mut sink, &waker), Poll::Ready(Ok(()))));
  assert!(send(&mut sink, Note::new(Three::A, 4, &reads)).is_ok());
  assert_eq!(
    rx.try_recv()
      .unwrap()
      .map(|received| received.item().serial),
    Some(4),
    "`Held` is not final: subscribing again restores the routed sink"
  );
  assert!(matches!(close(&mut sink, &waker), Poll::Ready(Ok(()))));
  assert!(matches!(
    ready(&mut sink, &waker),
    Poll::Ready(Err(SinkError::SinkClosed(None)))
  ));
  assert!(matches!(
    send(&mut sink, Note::new(Three::A, 5, &reads)),
    Err(SinkError::SinkClosed(Some(ref msg))) if msg.serial == 5
  ));

  assert_eq!(SinkError::NoSubscribers(Some(1_u32)).into_inner(), Some(1));
  assert_eq!(SinkError::<u32>::NoSubscribers(None).into_inner(), None);
  assert_eq!(SinkError::SinkClosed(Some(2_u32)).into_inner(), Some(2));
  assert_eq!(SinkError::<u32>::SinkClosed(None).into_inner(), None);
  assert_eq!(SinkError::Held(3_u32).into_inner(), Some(3));
  assert_eq!(SinkError::NotReady(4_u32).into_inner(), Some(4));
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
/// and every subscriber leaves: `poll_close` hands the message back in `Held`, and lets go of the
/// broadcast. Afterwards `poll_ready` and `start_send` answer `SinkClosed`, after a `subscribe`
/// too.
#[test]
fn a_poll_close_that_answers_held_closes_the_sink() {
  let reads = Cell::new(0);
  let (broadcast, subs) = two_of(|| three::<Note<'_>>(1));
  subs[1]
    .tx
    .try_send(Three::B, Note::new(Three::B, 1, &reads))
    .unwrap();
  let mut sink = broadcast.clone().into_routed_sink();
  let (_, waker) = Probe::new();
  assert!(
    send(&mut sink, Note::new(Three::B, 2, &reads)).is_ok(),
    "the message is held"
  );
  for sub in &subs {
    assert!(sub.rx.close());
  }
  assert!(matches!(
    close(&mut sink, &waker),
    Poll::Ready(Err(SinkError::Held(ref msg))) if msg.serial == 2
  ));
  assert!(sink.get_ref().is_none(), "the sink let its handle go");
  let (tx, _rx) = three::<Note<'_>>(1);
  broadcast.subscribe(tx).unwrap();
  assert!(matches!(
    ready(&mut sink, &waker),
    Poll::Ready(Err(SinkError::SinkClosed(None)))
  ));
  assert!(matches!(
    send(&mut sink, Note::new(Three::A, 3, &reads)),
    Err(SinkError::SinkClosed(Some(ref msg))) if msg.serial == 3
  ));
}
