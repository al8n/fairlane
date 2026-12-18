//! The fan-out: its reserve in every subscriber, its commit to all, and the changes of its set.
//!
//! - **A model names a subscriber by its place in the fan-out's order,** the order a send reserves
//!   in, read from the broadcast. That order is the channels' addresses, which may differ from one
//!   execution to the next; what each actor does is told by the places, so every execution runs
//!   the same steps under the same schedule, as loom needs.
//! - **A wait that a defect could leave without its wake is polled by hand,** with a waker that
//!   sets a flag, and judged once every actor is joined: a wake that never comes fails an
//!   assertion. A thread parked for ever would end loom's run as a deadlock, which loom 0.7 does
//!   not report cleanly (`mc13`). A wait is parked only where an actor of the model always ends
//!   it.
//! - **Every verdict is read on the main thread,** after the joins: the actors answer what they
//!   saw, and assert nothing.

use core::{
  num::NonZeroUsize,
  task::{Context, Poll, Waker},
};

use loom::{
  future::block_on,
  sync::atomic::{AtomicBool, Ordering::SeqCst},
  thread,
};

use super::{Fuse, model_with_branches};
use crate::{
  Broadcast, DefaultPolicy, Receiver, Sender, Single, bounded,
  broadcast::{
    Departures, NoSubscribers, Permit, ReserveTimeoutError, SubscriberId, TryReserveError,
    shared::OwnedReserve,
  },
  testing::poll_with,
};

/// A reserve that its actor can hand back to the main thread: the form that borrows nothing.
type Reserve = OwnedReserve<u8, Single, DefaultPolicy<Single>>;

/// What a reserve's poll answers.
type Polled = Poll<Result<Permit<u8, Single, DefaultPolicy<Single>>, NoSubscribers>>;

/// One subscriber of a model's broadcast: its id, a sender beside the fan-out's own, and its
/// receiver.
struct Sub {
  id: SubscriberId,
  tx: Sender<u8>,
  rx: Receiver<u8>,
}

/// A channel of capacity 1.
fn channel() -> (Sender<u8>, Receiver<u8>) {
  bounded(NonZeroUsize::MIN).unwrap()
}

/// A broadcast over `N` channels of capacity 1, with its subscribers in the fan-out's order.
fn fanout<const N: usize>() -> (Broadcast<u8>, [Sub; N]) {
  let broadcast = Broadcast::new();
  let mut subs: [Sub; N] = core::array::from_fn(|_| {
    let (tx, rx) = channel();
    let id = broadcast.subscribe(tx.clone()).unwrap();
    Sub { id, tx, rx }
  });
  let order = broadcast.order();
  subs.sort_by_key(|sub| order.iter().position(|id| *id == sub.id));
  (broadcast, subs)
}

/// The next item a channel holds, where it holds one.
fn take(rx: &Receiver<u8>) -> Option<u8> {
  rx.try_recv()
    .ok()
    .flatten()
    .map(|received| received.into_item())
}

/// A waker that sets a flag: whether anyone told the send that holds it.
struct Flag(AtomicBool);

impl std::task::Wake for Flag {
  fn wake(self: std::sync::Arc<Self>) {
    self.0.store(true, SeqCst);
  }

  fn wake_by_ref(self: &std::sync::Arc<Self>) {
    self.0.store(true, SeqCst);
  }
}

/// A flag, and the waker that sets it.
fn flag_and_waker() -> (std::sync::Arc<Flag>, Waker) {
  let flag = std::sync::Arc::new(Flag(AtomicBool::new(false)));
  let waker = Waker::from(flag.clone());
  (flag, waker)
}

/// A waker that reads, each time it is woken, whether a handle's own lock is free: whether the
/// wake came from under that lock.
struct ReadsHandle {
  handle: std::sync::Arc<Broadcast<u8>>,
  /// Whether it was woken.
  woken: AtomicBool,
  /// Whether a wake found the handle's lock held.
  held: AtomicBool,
}

impl std::task::Wake for ReadsHandle {
  fn wake(self: std::sync::Arc<Self>) {
    self.wake_by_ref();
  }

  fn wake_by_ref(self: &std::sync::Arc<Self>) {
    if !self.handle.handle_is_free() {
      self.held.store(true, SeqCst);
    }
    self.woken.store(true, SeqCst);
  }
}

/// Polls `reserve` once with `waker`.
fn poll(reserve: &mut Reserve, waker: &Waker) -> Polled {
  reserve.poll(&mut Context::from_waker(waker))
}

/// Two fan-outs that share two subscribers never each hold what the other waits for. X subscribes
/// one channel and then the other, and Y the other way round; both lanes have capacity 1. P1 polls
/// a reserve of X once, with a waker that sets a flag, and drops a permit it gets; P2 does the same
/// on Y. Both reserve in the one order of the channels' addresses, so one of them at most waits,
/// and the other's permit, dropped, grants it: once both are joined, a reserve that still waits has
/// its flag set, and polled again it is granted. No unit is lost.
///
/// The reserves are polled by hand: under an order that differs between the two fan-outs, each
/// holds one channel's only unit and waits for the other's, and nobody wakes either.
#[test]
fn mf1_two_fan_outs_that_share_subscribers_reserve_in_one_order() {
  model_with_branches(20_000, || {
    let (one, two) = (channel(), channel());
    let x = Broadcast::<u8>::new();
    let y = Broadcast::<u8>::new();
    x.subscribe(one.0.clone()).unwrap();
    x.subscribe(two.0.clone()).unwrap();
    y.subscribe(two.0.clone()).unwrap();
    y.subscribe(one.0.clone()).unwrap();

    let producer = |broadcast: &Broadcast<u8>| {
      let (flag, waker) = flag_and_waker();
      let mut reserve = OwnedReserve::new(broadcast, 0, Single);
      let actor = thread::spawn(move || {
        // A permit it gets is dropped at once.
        let waits = poll(&mut reserve, &waker).map(drop).is_pending();
        (waits, reserve)
      });
      (flag, actor)
    };
    let (flag_x, p1) = producer(&x);
    let (flag_y, p2) = producer(&y);
    let (waits_x, mut reserve_x) = p1.join().unwrap();
    let (waits_y, mut reserve_y) = p2.join().unwrap();

    for (waits, flag, reserve) in [
      (waits_x, &flag_x, &mut reserve_x),
      (waits_y, &flag_y, &mut reserve_y),
    ] {
      if waits {
        assert!(
          flag.0.load(SeqCst),
          "a send waits for room in a subscriber, and nobody woke it"
        );
        assert!(
          matches!(poll(reserve, Waker::noop()), Poll::Ready(Ok(_))),
          "a send that was woken found no room in a subscriber"
        );
      }
    }
    for tx in [&one.0, &two.0] {
      let snapshot = tx.snapshot();
      assert_eq!(
        (snapshot.remaining(Single), snapshot.senders_waiting(Single)),
        (1, 0),
        "a unit is lost, or a reserve is still counted as waiting"
      );
    }
    drop((reserve_x, reserve_y));
  });
}

/// A reserve in every subscriber racing a subscriber's death. A and B of capacity 1; the later one
/// in the order is full, so the send holds the earlier one's unit while it waits. S awaits its
/// reserve, and sends 7 through the permit; D drops the full subscriber's last receiver, which
/// closes its channel. The send answers `Ok`: the dead subscriber leaves, and never holds the
/// producer. The other holds 7; the departure is named once; and the survivor's unit is its
/// item's room.
///
/// S parks while it waits: D always closes the channel S waits in, and that close wakes it.
#[test]
fn mf2_a_subscriber_that_dies_never_holds_a_reserve() {
  model_with_branches(20_000, || {
    let (broadcast, [alive, dead]) = fanout::<2>();
    dead.tx.try_send(Single, 0).unwrap();
    let Sub {
      id: dead_id,
      tx: dead_tx,
      rx: dead_rx,
    } = dead;
    let sender = {
      let broadcast = broadcast.clone();
      thread::spawn(move || block_on(broadcast.reserve(Single)).map(|permit| permit.send(7)))
    };
    let dropper = thread::spawn(move || drop(dead_rx));
    let sent = sender.join().unwrap();
    dropper.join().unwrap();

    assert_eq!(sent, Ok(Ok(())), "a subscriber that died refused the send");
    let snapshot = alive.tx.snapshot();
    assert_eq!(
      (snapshot.queued(Single), snapshot.reserved(Single)),
      (1, 0),
      "the survivor's unit is its item's room"
    );
    assert_eq!(take(&alive.rx), Some(7));
    assert_eq!(
      (broadcast.take_departed(), broadcast.take_departed()),
      (Some(dead_id), None),
      "the dead subscriber's departure is named once"
    );
    assert_eq!(broadcast.subscriber_count(), 1);
    assert_eq!(broadcast.waiting(), 0);
    drop(dead_tx);
  });
}

/// A commit racing an `unsubscribe`. A and B of capacity 1, both empty, and a permit granted on
/// both before the actors start. S sends 7 through it; R unsubscribes B. No lock is held across
/// the commit, so B holds 7 or nothing: the commit read B's mark before the `unsubscribe` wrote
/// it, or after. Either way B's unit is accounted for: it is the item's room, or it went back.
/// A holds 7, B is a subscriber no more, and no departure is recorded.
#[test]
fn mf3_a_commit_racing_an_unsubscribe_accounts_for_its_unit() {
  model_with_branches(20_000, || {
    let (broadcast, [a, b]) = fanout::<2>();
    let permit = broadcast.try_reserve(Single).unwrap();
    let sender = thread::spawn(move || permit.send(7));
    let leaver = {
      let (broadcast, id) = (broadcast.clone(), b.id);
      thread::spawn(move || broadcast.unsubscribe(id))
    };
    let sent = sender.join().unwrap();
    let left = leaver.join().unwrap();

    assert_eq!(sent, Ok(()), "the subscriber that stayed took the item");
    assert!(left, "the subscriber was there to take out");
    let snapshot = b.tx.snapshot();
    assert_eq!(
      (
        snapshot.reserved(Single),
        snapshot.queued(Single) + snapshot.remaining(Single)
      ),
      (0, 1),
      "a subscriber that was passed over kept its unit"
    );
    assert_eq!(take(&a.rx), Some(7));
    assert!(
      matches!(take(&b.rx), Some(7) | None),
      "the subscriber that left holds the item, or nothing"
    );
    assert_eq!(broadcast.subscriber_count(), 1);
    assert_eq!(
      broadcast.take_departed(),
      None,
      "an `unsubscribe` is no departure"
    );
  });
}

/// A reserve in every subscriber with a limit, racing its grant. A and B of capacity 1; the later
/// one in the order is full. W waits with a fuse as its limit, and drops a permit it gets; R
/// receives the item of the full subscriber, which grants W where W is in its line; F fires the
/// fuse. W answers a permit or `Timeout`. Wherever the firing lands, before W's first poll, between
/// a poll and the sleep, or between the grant and the poll that would take it, every unit comes
/// back: both lanes have their room, no reserve is left in a line, and the list of waiting sends
/// is empty.
///
/// W parks while it waits: R's receive grants it, or F's firing ends its limit, and both always
/// run.
#[test]
fn mf4_a_reserve_with_a_limit_racing_its_grant_keeps_every_unit() {
  model_with_branches(20_000, || {
    let (broadcast, [open, full]) = fanout::<2>();
    full.tx.try_send(Single, 0).unwrap();
    let Sub {
      tx: full_tx,
      rx: full_rx,
      ..
    } = full;
    let fuse = Fuse::new();
    let waiter = {
      let (broadcast, limit) = (broadcast.clone(), fuse.clone());
      // A permit it gets is dropped at once.
      thread::spawn(move || block_on(broadcast.reserve_until(Single, limit)).map(drop))
    };
    let receiver = thread::spawn(move || {
      let got = take(&full_rx);
      (got, full_rx)
    });
    let firer = thread::spawn(move || fuse.fire());
    let reserved = waiter.join().unwrap();
    firer.join().unwrap();
    let (got, full_rx) = receiver.join().unwrap();

    assert!(
      matches!(reserved, Ok(()) | Err(ReserveTimeoutError::Timeout)),
      "a reserve with a limit answered neither a permit nor `Timeout`"
    );
    assert_eq!(got, Some(0), "the full subscriber held its item");
    for tx in [&open.tx, &full_tx] {
      let snapshot = tx.snapshot();
      assert_eq!(
        (snapshot.remaining(Single), snapshot.senders_waiting(Single)),
        (1, 0),
        "a reserve with a limit lost a unit, or is still counted as waiting"
      );
    }
    assert_eq!(
      broadcast.waiting(),
      0,
      "a reserve with a limit kept its place in the list of waiting sends"
    );
    drop(full_rx);
  });
}

/// `unsubscribe` reaches a send that waits. A and B of capacity 1; the later one in the order is
/// full, and is never drained. S polls its reserve once, with a waker that sets a flag; R
/// unsubscribes the full subscriber. Once both are joined: S's poll was a permit, taken on the set
/// without that subscriber; or S waits, and then its flag is set, and polled again it is a
/// permit. Its send lands in the other subscriber, and no reserve is left in the full one's line.
///
/// S is polled by hand: were the change to wake nobody, S would wait for ever at a subscriber
/// that is none.
#[test]
fn mf5_an_unsubscribe_wakes_the_send_that_waits_there() {
  model_with_branches(20_000, || {
    let (broadcast, [open, full]) = fanout::<2>();
    full.tx.try_send(Single, 0).unwrap();
    let (flag, waker) = flag_and_waker();
    let sender = {
      let mut reserve = OwnedReserve::new(&broadcast, 0, Single);
      thread::spawn(move || {
        let polled = poll(&mut reserve, &waker);
        (polled, reserve)
      })
    };
    let leaver = {
      let (broadcast, id) = (broadcast.clone(), full.id);
      thread::spawn(move || broadcast.unsubscribe(id))
    };
    let (polled, mut reserve) = sender.join().unwrap();
    let left = leaver.join().unwrap();

    assert!(left, "the subscriber was there to take out");
    let polled = if polled.is_pending() {
      assert!(
        flag.0.load(SeqCst),
        "a send waits at a subscriber that was taken out, and nobody woke it"
      );
      poll(&mut reserve, Waker::noop())
    } else {
      polled
    };
    let Poll::Ready(Ok(permit)) = polled else {
      panic!("a send still waits at a subscriber that was taken out");
    };
    assert_eq!(permit.send(7), Ok(()));
    assert_eq!(take(&open.rx), Some(7));
    assert_eq!(
      full.tx.snapshot().senders_waiting(Single),
      0,
      "a reserve is left in the line of a subscriber that was taken out"
    );
    assert_eq!(broadcast.waiting(), 0);
    drop(reserve);
  });
}

/// A `subscribe` and an `unsubscribe` that overlap lose no subscriber. The set is A, B and C; D is
/// a channel above all three in the order. S1 subscribes D; S2 unsubscribes B. Each checks,
/// builds its list and installs it in one hold of the lock, so neither installs a list built from
/// a stale one: afterwards the set is A, C and D, and a send lands in those three, and not in B.
#[test]
fn mf6_a_subscribe_and_an_unsubscribe_that_overlap_lose_no_subscriber() {
  model_with_branches(20_000, || {
    // Four channels in the order of their addresses: the first three subscribe in that order,
    // and the last one joins during the race, always at the list's end.
    let mut channels: [(Sender<u8>, Receiver<u8>); 4] = core::array::from_fn(|_| channel());
    channels.sort_by_key(|(tx, _)| tx.shared().address());
    let [a, b, c, d] = channels;
    let broadcast = Broadcast::<u8>::new();
    let a_id = broadcast.subscribe(a.0.clone()).unwrap();
    let b_id = broadcast.subscribe(b.0.clone()).unwrap();
    let c_id = broadcast.subscribe(c.0.clone()).unwrap();

    let joiner = {
      let (broadcast, tx) = (broadcast.clone(), d.0.clone());
      thread::spawn(move || broadcast.subscribe(tx).ok())
    };
    let leaver = {
      let broadcast = broadcast.clone();
      thread::spawn(move || broadcast.unsubscribe(b_id))
    };
    let joined = joiner.join().unwrap();
    let left = leaver.join().unwrap();

    let Some(d_id) = joined else {
      panic!("the channel was no subscriber, and was refused");
    };
    assert!(left, "the subscriber was there to take out");
    assert_eq!(
      broadcast.order(),
      [a_id, c_id, d_id],
      "a list was installed that was built from a stale one"
    );
    assert_eq!(broadcast.subscriber_count(), 3);
    let sent = broadcast.try_reserve(Single).map(|permit| permit.send(7));
    assert_eq!(sent, Ok(Ok(())), "every subscriber has room");
    assert_eq!(
      (take(&a.1), take(&c.1), take(&d.1)),
      (Some(7), Some(7), Some(7)),
      "a subscriber is in no list"
    );
    assert_eq!(
      take(&b.1),
      None,
      "a subscriber that was taken out is in the list"
    );
  });
}

/// A reserve in every subscriber, dropped at a third party's signal while its grant is on its
/// way. A and B of capacity 1; the later one in the order is full. W polls its reserve once, waits
/// for a fuse, and then drops the reserve with what it holds, or the permit it got. R receives the
/// item of the full subscriber, which grants W where W is in its line. F fires the fuse. Wherever
/// the signal lands, before the grant, beside it or after it, every unit comes back: both lanes
/// have their room, no reserve is left in a line, and the list of waiting sends is empty.
#[test]
fn mf7_a_reserve_dropped_at_a_signal_racing_its_grant_loses_no_room() {
  model_with_branches(20_000, || {
    let (broadcast, [open, full]) = fanout::<2>();
    full.tx.try_send(Single, 0).unwrap();
    let Sub {
      tx: full_tx,
      rx: full_rx,
      ..
    } = full;
    let fuse = Fuse::new();
    let waiter = {
      let mut reserve = OwnedReserve::new(&broadcast, 0, Single);
      let signal = fuse.clone();
      thread::spawn(move || {
        let polled = poll(&mut reserve, Waker::noop());
        block_on(signal);
        // The permit it got, or the reserve with what it holds.
        drop((polled, reserve));
      })
    };
    let receiver = thread::spawn(move || {
      let got = take(&full_rx);
      (got, full_rx)
    });
    let firer = thread::spawn(move || fuse.fire());
    waiter.join().unwrap();
    firer.join().unwrap();
    let (got, full_rx) = receiver.join().unwrap();

    assert_eq!(got, Some(0), "the full subscriber held its item");
    for tx in [&open.tx, &full_tx] {
      let snapshot = tx.snapshot();
      assert_eq!(
        (snapshot.remaining(Single), snapshot.senders_waiting(Single)),
        (1, 0),
        "a dropped reserve lost a unit, or is still counted as waiting"
      );
    }
    assert_eq!(
      broadcast.waiting(),
      0,
      "a dropped reserve kept its place in the list of waiting sends"
    );
    drop(full_rx);
  });
}

/// A reserve that never waits, racing an `unsubscribe` and a send that fills the channel that
/// left. X of capacity 1 is the one subscriber, and it is empty. T asks for room without waiting.
/// R unsubscribes X, and only then fills it, through a sender of its own. X is full at no instant
/// at which it is a subscriber, so `Full` is true at no instant of T's call: T answers a permit,
/// taken while X was a subscriber, or `NoSubscribers`. And X's one unit is accounted for: it is
/// its item's room, or it is free.
#[test]
fn mf8_a_reserve_that_never_waits_answers_full_of_no_channel_that_left() {
  model_with_branches(20_000, || {
    let (broadcast, [x]) = fanout::<1>();
    let reserver = {
      let broadcast = broadcast.clone();
      thread::spawn(move || broadcast.try_reserve(Single))
    };
    let leaver = {
      let (broadcast, id, tx) = (broadcast.clone(), x.id, x.tx.clone());
      thread::spawn(move || {
        let left = broadcast.unsubscribe(id);
        let filled = tx.try_send(Single, 0).is_ok();
        (left, filled)
      })
    };
    let reserved = reserver.join().unwrap();
    let (left, filled) = leaver.join().unwrap();

    assert!(left, "the subscriber was there to take out");
    assert!(
      !matches!(reserved, Err(TryReserveError::Full)),
      "a reserve that never waits answered `Full` of a channel that had left"
    );
    // A permit it got is dropped here: its unit goes back.
    drop(reserved);
    let snapshot = x.tx.snapshot();
    assert_eq!(
      (
        snapshot.reserved(Single),
        snapshot.queued(Single) + snapshot.remaining(Single)
      ),
      (0, 1),
      "the unit of the channel that left is held, or counted twice"
    );
    assert_eq!(
      snapshot.queued(Single),
      usize::from(filled),
      "the channel holds the item of the send that filled it, and no other"
    );
    assert_eq!(broadcast.subscriber_count(), 0);
  });
}

/// `mf2`'s race, through `send_blocking`: the door that reserves and commits in one call. Its
/// first walk joins no line, and where a subscriber has no room, the door keeps what the walk took
/// and waits there, on the same record. A and B of capacity 1; the later one in the order is full.
/// S sends 7; D drops the full subscriber's last receiver, which closes its channel. Wherever the
/// close lands, before the walk, between the walk and the wait, where the record holds the earlier
/// subscriber's unit and is in no line, or during the wait, the send answers `Ok`: the dead
/// subscriber leaves, and never holds the producer. The other holds 7; the departure is named
/// once; the survivor's unit is its item's room; and the list of waiting sends is empty.
///
/// S parks while it waits: D always closes the channel S waits in, and that close wakes it.
#[test]
fn mf9_a_subscriber_that_dies_never_holds_a_send_that_blocks() {
  model_with_branches(20_000, || {
    let (broadcast, [alive, dead]) = fanout::<2>();
    dead.tx.try_send(Single, 0).unwrap();
    let Sub {
      id: dead_id,
      tx: dead_tx,
      rx: dead_rx,
    } = dead;
    let sender = {
      let broadcast = broadcast.clone();
      thread::spawn(move || broadcast.send_blocking(Single, 7))
    };
    let dropper = thread::spawn(move || drop(dead_rx));
    let sent = sender.join().unwrap();
    dropper.join().unwrap();

    assert_eq!(sent, Ok(()), "a subscriber that died refused the send");
    let snapshot = alive.tx.snapshot();
    assert_eq!(
      (snapshot.queued(Single), snapshot.reserved(Single)),
      (1, 0),
      "the survivor's unit is its item's room"
    );
    assert_eq!(take(&alive.rx), Some(7));
    assert_eq!(
      (broadcast.take_departed(), broadcast.take_departed()),
      (Some(dead_id), None),
      "the dead subscriber's departure is named once"
    );
    assert_eq!(broadcast.subscriber_count(), 1);
    assert_eq!(
      broadcast.waiting(),
      0,
      "a send that ended kept its place in the list of waiting sends"
    );
    drop(dead_tx);
  });
}

/// A send through a handle whose list is stale. A at the first place and X at the second, each of
/// capacity 1, and the broadcast's sender is X's only one. `g` and `h` are clones of the handle,
/// made before any send, `h` behind an `Arc`: each sends one item, which the main thread takes out
/// of A and of X, so both have seen the list of two. S sends 7 through `g`, which goes with its
/// answer; R unsubscribes X. Once both are joined, a receive of X waits, under a waker that reads
/// whether `h`'s own lock is free when it is woken, and `h` sends 8.
///
/// S's send pins the list of two, and walks on it only where the version is its address; every
/// later check is as for a send that began under the lock, so X's unit is its item's room or is
/// back. `h`'s send begins after the `unsubscribe` has returned: the list `h` saw is not the
/// version's, so the send takes the present set under the lock, and 8 never reaches X. Under loom
/// a handle's pointer keeps its list alive, and by then nothing else holds the list of two: R's
/// change let go of it after its wakes, and S's record and `g` are gone. So the pointer that `h`'s
/// swap replaces is that list's last holder. Its drop, made after `h`'s lock is let go, drops the
/// broadcast's sender of X, which closes X and wakes the receive with the lock free.
#[test]
fn mf10_a_send_through_a_handle_whose_list_is_stale() {
  model_with_branches(20_000, || {
    let (broadcast, [a, x]) = fanout::<2>();
    let Sub {
      id: x_id,
      tx: x_tx,
      rx: x_rx,
    } = x;
    drop(x_tx);
    let g = broadcast.clone();
    let h = std::sync::Arc::new(broadcast.clone());
    for (handle, item) in [(&g, 1), (&*h, 2)] {
      assert!(handle.try_send(Single, item).is_ok());
      assert_eq!((take(&a.rx), take(&x_rx)), (Some(item), Some(item)));
    }

    // `g` is dropped with the answer.
    let sender = thread::spawn(move || g.try_send(Single, 7).is_ok());
    let leaver = {
      let broadcast = broadcast.clone();
      thread::spawn(move || broadcast.unsubscribe(x_id))
    };
    let sent = sender.join().unwrap();
    let left = leaver.join().unwrap();

    assert!(sent, "the subscriber that stayed took the item");
    assert!(left, "the subscriber was there to take out");
    assert_eq!(take(&a.rx), Some(7));
    assert!(
      matches!(take(&x_rx), Some(7) | None),
      "the subscriber that left holds the item, or nothing"
    );
    let reads = std::sync::Arc::new(ReadsHandle {
      handle: h.clone(),
      woken: AtomicBool::new(false),
      held: AtomicBool::new(false),
    });
    let waker = Waker::from(reads.clone());
    let mut receive = x_rx.recv();
    assert!(
      poll_with(&mut receive, &waker).is_pending(),
      "the channel that left is open while a handle still holds the list of two"
    );
    assert!(h.try_send(Single, 8).is_ok());
    assert_eq!(take(&a.rx), Some(8));
    let received = poll_with(&mut receive, &waker);
    assert!(
      !matches!(received, Poll::Ready(Ok(_))),
      "an item reached a subscriber after its unsubscribe had returned"
    );
    assert!(
      matches!(received, Poll::Ready(Err(_))),
      "a handle kept the sender of a subscriber that had left"
    );
    assert!(
      reads.woken.load(SeqCst) && !reads.held.load(SeqCst),
      "a subscriber's sender was let go under a handle's lock"
    );
    drop(receive);
    assert_eq!(
      x_rx.snapshot().reserved(Single),
      0,
      "a unit of the channel that left is held"
    );
    assert_eq!(broadcast.subscriber_count(), 1);
    assert_eq!(
      broadcast.take_departed(),
      None,
      "an `unsubscribe` is no departure"
    );
  });
}

/// A commit that passes a subscriber over reads that departure counted: recorded, under
/// `Departures::All`, or missed, under `Departures::Discard`; the body runs under each. X at the
/// first place and A at the second, each of capacity 1, and a permit P granted on both; then X's
/// receiver closes X's channel. C owns P and a clone of the handle: it sends 7 through P, and then
/// takes a departure, under `All`, or reads the count of those missed, under `Discard`. D, through
/// a clone, asks for room without waiting: its walk meets X closed, and a permit it gets is
/// dropped.
///
/// A departure is counted in the hold that marks it, before the mark. So where C's commit reads
/// X's mark set, and passes X over, X's departure is counted by then; and where C's push is refused
/// by X's closed channel, C's own hold records X, or finds it recorded by a hold that has ended.
/// Either way, the call C makes after its send's answer finds X's departure counted, once.
#[test]
fn mf11_a_commit_that_passes_a_subscriber_over_reads_its_departure_counted() {
  for setting in [Departures::All, Departures::Discard] {
    model_with_branches(20_000, move || {
      let mut channels = [channel(), channel()];
      channels.sort_by_key(|(tx, _)| tx.shared().address());
      let [(x_tx, x_rx), (a_tx, a_rx)] = channels;
      let broadcast = Broadcast::<u8>::with_departures(setting);
      let x_id = broadcast.subscribe(x_tx.clone()).unwrap();
      broadcast.subscribe(a_tx.clone()).unwrap();
      let permit = broadcast.try_reserve(Single).unwrap();
      assert!(x_rx.close());

      let committer = {
        let broadcast = broadcast.clone();
        thread::spawn(move || {
          let sent = permit.send(7);
          let counted = match setting {
            Departures::All => broadcast.take_departed() == Some(x_id),
            _ => broadcast.missed_departures() == 1,
          };
          (sent, counted)
        })
      };
      let departer = {
        let broadcast = broadcast.clone();
        thread::spawn(move || drop(broadcast.try_reserve(Single)))
      };
      let (sent, counted) = committer.join().unwrap();
      departer.join().unwrap();

      assert_eq!(sent, Ok(()), "the subscriber that stayed took the item");
      assert!(
        counted,
        "a commit passed a subscriber over, and its departure was not counted"
      );
      let missed = match setting {
        Departures::All => 0,
        _ => 1,
      };
      assert_eq!(
        (broadcast.take_departed(), broadcast.missed_departures()),
        (None, missed),
        "a departure was counted twice"
      );
      assert_eq!(take(&a_rx), Some(7));
      assert_eq!(broadcast.subscriber_count(), 1);
      drop((x_tx, a_tx));
    });
  }
}

/// A name that a trim drops untaken is counted missed before it leaves the count of departures
/// that can be taken. A broadcast under `Departures::All`, with one subscriber X, whose receiver
/// closes its channel; a `try_reserve` meets X closed, and records its departure. Then the setting
/// becomes `Departures::Discard`, which keeps none. T, through a clone, takes a departure. O,
/// through a clone, takes one, and then reads the count of those missed.
///
/// Whichever take comes to the lock first trims X: the pop, then the count of those missed, then
/// the count of those that can be taken. O's first read of the latter is one, and O goes to the
/// lock and answers under it; or it is zero, read after T lowered it, and then T had counted X
/// missed before. Either way O reads one after its `None`.
#[test]
fn mf12_a_name_dropped_untaken_is_counted_before_it_leaves_the_count() {
  model_with_branches(20_000, || {
    let broadcast = Broadcast::<u8>::with_departures(Departures::All);
    let (x_tx, x_rx) = channel();
    broadcast.subscribe(x_tx).unwrap();
    assert!(x_rx.close());
    assert!(matches!(
      broadcast.try_reserve(Single),
      Err(TryReserveError::NoSubscribers)
    ));
    broadcast.set_departures(Departures::Discard);

    let taker = {
      let broadcast = broadcast.clone();
      thread::spawn(move || broadcast.take_departed())
    };
    let other = {
      let broadcast = broadcast.clone();
      thread::spawn(move || {
        let taken = broadcast.take_departed();
        (taken, broadcast.missed_departures())
      })
    };
    let taken = taker.join().unwrap();
    let (other_taken, other_missed) = other.join().unwrap();

    assert_eq!(
      (taken, other_taken),
      (None, None),
      "a name past the bound was answered"
    );
    assert_eq!(
      other_missed, 1,
      "a name left the count before it was counted as missed"
    );
    assert_eq!(
      broadcast.missed_departures(),
      1,
      "a name dropped untaken was counted twice, or never"
    );
  });
}

/// A commit that passes a subscriber over reads its mark only after the set's version was
/// withdrawn. X of capacity 2 is the one subscriber, and a permit P holds one unit of it, so X has
/// room while it is a subscriber. R unsubscribes X. C sends 7 through P, and then fills X with two
/// items through a sender of its own. T asks for room without waiting. Where C's send passed X
/// over and both fills landed, X was full only after it had left: T answers no `Full`.
///
/// A change that takes X out withdraws the version before it sets X's mark, in one hold. So T,
/// whose snapshot may hold X, reads X full only after C's fills, which follow C's read of X's
/// mark; and T reads the version again after that, finds it moved, and goes back for the present
/// set.
#[test]
fn mf13_a_commit_that_passes_a_subscriber_over_finds_the_version_withdrawn() {
  model_with_branches(20_000, || {
    let (x_tx, x_rx) = bounded::<u8>(NonZeroUsize::new(2).unwrap()).unwrap();
    let broadcast = Broadcast::<u8>::new();
    let x_id = broadcast.subscribe(x_tx.clone()).unwrap();
    let permit = broadcast.try_reserve(Single).unwrap();
    let leaver = {
      let broadcast = broadcast.clone();
      thread::spawn(move || broadcast.unsubscribe(x_id))
    };
    let committer = {
      let tx = x_tx.clone();
      thread::spawn(move || {
        let sent = permit.send(7);
        let filled = tx.try_send(Single, 1).is_ok() && tx.try_send(Single, 2).is_ok();
        (sent, filled)
      })
    };
    let reserver = {
      let broadcast = broadcast.clone();
      thread::spawn(move || broadcast.try_reserve(Single).map(drop))
    };
    let left = leaver.join().unwrap();
    let (sent, filled) = committer.join().unwrap();
    let reserved = reserver.join().unwrap();

    assert!(left, "the subscriber was there to take out");
    if sent.is_err() && filled {
      assert!(
        !matches!(reserved, Err(TryReserveError::Full)),
        "a reserve that never waits answered `Full` of a channel that a commit had passed over"
      );
    }
    let snapshot = x_tx.snapshot();
    assert_eq!(
      (
        snapshot.reserved(Single),
        snapshot.queued(Single) + snapshot.remaining(Single)
      ),
      (0, 2),
      "a unit of the channel that left is held, or counted twice"
    );
    assert_eq!(broadcast.subscriber_count(), 0);
    drop(x_rx);
  });
}
