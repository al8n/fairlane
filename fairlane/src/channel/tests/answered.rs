//! Laws for the rule that every public future panics by its name when polled after it has
//! answered, leaves no lock held, keeps `is_terminated` in lockstep behind `futures-core`, and
//! allows polling again after an unwind that left it unanswered.

use core::{
  future::Future,
  panic::AssertUnwindSafe,
  sync::atomic::{AtomicBool, Ordering::SeqCst},
  task::Waker,
};
use std::panic::catch_unwind;

use super::*;
use crate::{
  Broadcast, LaneOptions, LaneView, Options, Policy, channel_with,
  testing::{Scripted, Tally, Three},
};

fn panic_text(payload: Box<dyn core::any::Any + Send>) -> String {
  match payload.downcast::<String>() {
    Ok(text) => *text,
    Err(payload) => payload
      .downcast::<&'static str>()
      .map(|text| (*text).to_owned())
      .unwrap_or_default(),
  }
}

fn assert_polled_after_answer<F: Future + Unpin>(future: &mut F, waker: &Waker, door: &str) {
  let polled = catch_unwind(AssertUnwindSafe(|| poll_with(future, waker)));
  assert_eq!(
    polled.map(|_| ()).map_err(panic_text),
    Err(format!("`{door}` was polled after it had answered")),
    "polling `{door}` after it answered must panic by name"
  );
}

/// A policy whose `owed` panics while armed.
#[derive(Default)]
struct OwedPanics {
  armed: AtomicBool,
}

impl Policy<Three> for OwedPanics {
  type Stamp = ();

  fn stamp(&self) {}

  fn owed(&self, _: &LaneView<Three, ()>) -> Option<Three> {
    if self.armed.load(SeqCst) {
      panic!("owed panicked");
    }
    None
  }
}

/// A stamp policy whose `stamp` panics while armed.
#[derive(Default)]
struct StampPanics {
  armed: AtomicBool,
}

impl Policy<Three> for StampPanics {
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

/// Every one of the fourteen public futures panics by its name when polled after it has answered,
/// and leaves no lock held: the same channel or broadcast still sends and receives.
#[test]
fn every_answered_future_panics_by_name_and_leaves_no_lock_held() {
  let (_, waker) = Probe::new();
  let tally = Tally::default();

  // 1. Reserve
  {
    let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
    let mut future = tx.reserve(Single);
    let Poll::Ready(Ok(permit)) = poll_with(&mut future, &waker) else {
      panic!("room is free");
    };
    assert_polled_after_answer(&mut future, &waker, "Reserve");
    drop(future);
    drop(permit);
    tx.try_send(Single, 10).unwrap();
    assert_eq!(rx.try_recv().unwrap().unwrap().into_item(), 10);
  }

  // 2. ReserveOwned (granted, and refused on closed)
  {
    let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
    let mut future = tx.reserve_owned(Single);
    let Poll::Ready(Ok(permit)) = poll_with(&mut future, &waker) else {
      panic!("room is free");
    };
    assert_polled_after_answer(&mut future, &waker, "ReserveOwned");
    drop(future);
    drop(permit);
    tx.try_send(Single, 11).unwrap();
    assert_eq!(rx.try_recv().unwrap().unwrap().into_item(), 11);

    rx.close();
    let mut closed = tx.reserve_owned(Single);
    assert!(matches!(
      poll_with(&mut closed, &waker),
      Poll::Ready(Err(Closed(_)))
    ));
    assert_polled_after_answer(&mut closed, &waker, "ReserveOwned");
    drop(closed);
    assert!(tx.is_closed());
  }

  // 3. Sending
  {
    let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
    let mut future = tx.send(Single, 1);
    assert!(matches!(
      poll_with(&mut future, &waker),
      Poll::Ready(Ok(()))
    ));
    assert_polled_after_answer(&mut future, &waker, "Sending");
    drop(future);
    assert_eq!(rx.try_recv().unwrap().unwrap().into_item(), 1);
    tx.try_send(Single, 12).unwrap();
    assert_eq!(rx.try_recv().unwrap().unwrap().into_item(), 12);
  }

  // 4. ReserveUntil
  {
    let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
    let mut future = tx.reserve_until(Single, Scripted::never(&tally));
    let Poll::Ready(Ok(permit)) = poll_with(&mut future, &waker) else {
      panic!("room is free");
    };
    assert_polled_after_answer(&mut future, &waker, "ReserveUntil");
    drop(future);
    drop(permit);
    tx.try_send(Single, 13).unwrap();
    assert_eq!(rx.try_recv().unwrap().unwrap().into_item(), 13);
  }

  // 5. SendingUntil
  {
    let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
    let mut future = tx.send_until(Single, 1, Scripted::never(&tally));
    assert!(matches!(
      poll_with(&mut future, &waker),
      Poll::Ready(Ok(()))
    ));
    assert_polled_after_answer(&mut future, &waker, "SendingUntil");
    drop(future);
    assert_eq!(rx.try_recv().unwrap().unwrap().into_item(), 1);
    tx.try_send(Single, 14).unwrap();
    assert_eq!(rx.try_recv().unwrap().unwrap().into_item(), 14);
  }

  // 6. WhenClosed
  {
    let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
    rx.close();
    let mut future = tx.closed();
    assert_eq!(poll_with(&mut future, &waker), Poll::Ready(()));
    assert_polled_after_answer(&mut future, &waker, "WhenClosed");
    drop(future);
    assert!(tx.is_closed());
    assert_eq!(tx.try_send(Single, 1), Err(TrySendError::Closed(1)));
  }

  // 7. Recv (a second item stays queued, untouched)
  {
    let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
    tx.try_send(Single, 1).unwrap();
    tx.try_send(Single, 2).unwrap();
    let mut future = rx.recv();
    let Poll::Ready(Ok(first)) = poll_with(&mut future, &waker) else {
      panic!("item is queued");
    };
    assert_eq!(first.into_item(), 1);
    assert_polled_after_answer(&mut future, &waker, "Recv");
    drop(future);
    assert_eq!(rx.try_recv().unwrap().unwrap().into_item(), 2);
    tx.try_send(Single, 15).unwrap();
    assert_eq!(rx.try_recv().unwrap().unwrap().into_item(), 15);
  }

  // 8. RecvMany (item taken, and EmptyQuota)
  {
    let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
    tx.try_send(Single, 1).unwrap();
    tx.try_send(Single, 2).unwrap();
    let mut batch = Vec::new();
    let mut future = rx.recv_many(&mut batch, 1);
    assert!(matches!(poll_with(&mut future, &waker), Poll::Ready(Ok(_))));
    assert_polled_after_answer(&mut future, &waker, "RecvMany");
    drop(future);
    assert_eq!(batch.len(), 1);
    assert_eq!(rx.try_recv().unwrap().unwrap().into_item(), 2);

    let mut empty = rx.recv_many(&mut batch, Quota::up_to(0));
    assert_eq!(
      poll_with(&mut empty, &waker),
      Poll::Ready(Err(RecvManyError::EmptyQuota))
    );
    assert_polled_after_answer(&mut empty, &waker, "RecvMany");
    drop(empty);
    tx.try_send(Single, 16).unwrap();
    assert_eq!(rx.try_recv().unwrap().unwrap().into_item(), 16);
  }

  // 9. RecvUntil
  {
    let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
    tx.try_send(Single, 1).unwrap();
    let mut future = rx.recv_until(Scripted::never(&tally));
    assert!(matches!(poll_with(&mut future, &waker), Poll::Ready(Ok(_))));
    assert_polled_after_answer(&mut future, &waker, "RecvUntil");
    drop(future);
    tx.try_send(Single, 17).unwrap();
    assert_eq!(rx.try_recv().unwrap().unwrap().into_item(), 17);
  }

  // 10. RecvManyUntil
  {
    let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
    tx.try_send(Single, 1).unwrap();
    let mut batch = Vec::new();
    let mut future = rx.recv_many_until(&mut batch, 4, Scripted::never(&tally));
    assert!(matches!(poll_with(&mut future, &waker), Poll::Ready(Ok(_))));
    assert_polled_after_answer(&mut future, &waker, "RecvManyUntil");
    drop(future);
    tx.try_send(Single, 18).unwrap();
    assert_eq!(rx.try_recv().unwrap().unwrap().into_item(), 18);
  }

  // 11. broadcast::Reserve
  {
    let broadcast = Broadcast::<u32>::new();
    let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
    broadcast.subscribe(tx).unwrap();
    let mut future = broadcast.reserve(Single);
    let Poll::Ready(Ok(permit)) = poll_with(&mut future, &waker) else {
      panic!("room is free");
    };
    assert_polled_after_answer(&mut future, &waker, "broadcast::Reserve");
    drop(future);
    drop(permit);
    broadcast.try_send(Single, 19).unwrap();
    assert_eq!(rx.try_recv().unwrap().unwrap().into_item(), 19);
  }

  // 12. broadcast::Sending
  {
    let broadcast = Broadcast::<u32>::new();
    let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
    broadcast.subscribe(tx).unwrap();
    let mut future = broadcast.send(Single, 1);
    assert!(matches!(
      poll_with(&mut future, &waker),
      Poll::Ready(Ok(()))
    ));
    assert_polled_after_answer(&mut future, &waker, "broadcast::Sending");
    drop(future);
    assert_eq!(rx.try_recv().unwrap().unwrap().into_item(), 1);
    broadcast.try_send(Single, 20).unwrap();
    assert_eq!(rx.try_recv().unwrap().unwrap().into_item(), 20);
  }

  // 13. broadcast::ReserveUntil
  {
    let broadcast = Broadcast::<u32>::new();
    let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
    broadcast.subscribe(tx).unwrap();
    let mut future = broadcast.reserve_until(Single, Scripted::never(&tally));
    let Poll::Ready(Ok(permit)) = poll_with(&mut future, &waker) else {
      panic!("room is free");
    };
    assert_polled_after_answer(&mut future, &waker, "broadcast::ReserveUntil");
    drop(future);
    drop(permit);
    broadcast.try_send(Single, 21).unwrap();
    assert_eq!(rx.try_recv().unwrap().unwrap().into_item(), 21);
  }

  // 14. broadcast::SendingUntil
  {
    let broadcast = Broadcast::<u32>::new();
    let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
    broadcast.subscribe(tx).unwrap();
    let mut future = broadcast.send_until(Single, 1, Scripted::never(&tally));
    assert!(matches!(
      poll_with(&mut future, &waker),
      Poll::Ready(Ok(()))
    ));
    assert_polled_after_answer(&mut future, &waker, "broadcast::SendingUntil");
    drop(future);
    assert_eq!(rx.try_recv().unwrap().unwrap().into_item(), 1);
    broadcast.try_send(Single, 22).unwrap();
    assert_eq!(rx.try_recv().unwrap().unwrap().into_item(), 22);
  }
}

/// A `Recv` whose policy panicked during `poll` has not answered: once the policy stops panicking,
/// polling the same future receives an item, and only a poll after that panics.
#[test]
fn a_recv_whose_policy_panicked_can_be_polled_again() {
  let options = Options::from_fn(|_| LaneOptions::new(cap(2)));
  let (tx, rx) = channel_with::<u32, Three, OwedPanics>(options, OwedPanics::default()).unwrap();
  tx.try_send(Three::A, 1).unwrap();
  tx.try_send(Three::B, 2).unwrap();
  let (_, waker) = Probe::new();

  rx.policy().armed.store(true, SeqCst);
  let mut recv = rx.recv();
  let unwound = catch_unwind(AssertUnwindSafe(|| poll_with(&mut recv, &waker)));
  rx.policy().armed.store(false, SeqCst);
  assert_eq!(
    unwound.map(|_| ()).map_err(panic_text),
    Err("owed panicked".to_owned())
  );

  let Poll::Ready(Ok(received)) = poll_with(&mut recv, &waker) else {
    panic!("the future can still receive after an unwind");
  };
  assert_eq!(received.into_item(), 1);
  assert_polled_after_answer(&mut recv, &waker, "Recv");
}

/// In both families, a `send_until` that waits, is granted, and whose commit's `stamp` panics
/// answers `Pending` while its limit has not completed, and panics under its own name once the
/// limit completes.
#[test]
fn a_send_until_whose_waiting_commit_unwound_panics_at_give_up() {
  let (_, waker) = Probe::new();

  // Channel
  {
    let tally = Tally::default();
    let options = Options::from_fn(|_| LaneOptions::new(cap(1)));
    let (tx, rx) =
      channel_with::<u32, Three, StampPanics>(options, StampPanics::default()).unwrap();
    tx.try_send(Three::B, 0).unwrap();

    let mut door = tx.send_until(Three::B, 1, Scripted::at(&tally, 3));
    assert!(poll_with(&mut door, &waker).is_pending());
    assert_eq!(tally.looks.get(), 1);

    tx.policy().armed.store(true, SeqCst);
    assert_eq!(rx.try_recv().unwrap().unwrap().into_item(), 0);
    let unwound = catch_unwind(AssertUnwindSafe(|| poll_with(&mut door, &waker)));
    tx.policy().armed.store(false, SeqCst);
    assert_eq!(
      unwound.map(|_| ()).map_err(panic_text),
      Err("a stamp that panics".to_owned())
    );

    assert!(
      poll_with(&mut door, &waker).is_pending(),
      "before its limit completes, the door answers `Pending` rather than panicking under `Sending`"
    );
    assert_eq!(tally.looks.get(), 2);

    assert_polled_after_answer(&mut door, &waker, "SendingUntil");
    assert_eq!(tally.looks.get(), 3);
    drop(door);

    tx.try_send(Three::B, 2).unwrap();
    assert_eq!(rx.try_recv().unwrap().unwrap().into_item(), 2);
  }

  // Broadcast
  {
    let tally = Tally::default();
    let broadcast = Broadcast::<u32, Three, StampPanics>::new();
    let options = Options::from_fn(|_| LaneOptions::new(cap(1)));
    let (tx, rx) =
      channel_with::<u32, Three, StampPanics>(options, StampPanics::default()).unwrap();
    broadcast.subscribe(tx.clone()).unwrap();
    tx.try_send(Three::B, 0).unwrap();

    let mut door = broadcast.send_until(Three::B, 1, Scripted::at(&tally, 3));
    assert!(poll_with(&mut door, &waker).is_pending());
    assert_eq!(tally.looks.get(), 1);

    tx.policy().armed.store(true, SeqCst);
    assert_eq!(rx.try_recv().unwrap().unwrap().into_item(), 0);
    let unwound = catch_unwind(AssertUnwindSafe(|| poll_with(&mut door, &waker)));
    tx.policy().armed.store(false, SeqCst);
    assert_eq!(
      unwound.map(|_| ()).map_err(panic_text),
      Err("a stamp that panics".to_owned())
    );

    assert!(
      poll_with(&mut door, &waker).is_pending(),
      "before its limit completes, the door answers `Pending` rather than panicking under `broadcast::Sending`"
    );
    assert_eq!(tally.looks.get(), 2);

    assert_polled_after_answer(&mut door, &waker, "broadcast::SendingUntil");
    assert_eq!(tally.looks.get(), 3);
    drop(door);

    broadcast.try_send(Three::B, 2).unwrap();
    assert_eq!(rx.try_recv().unwrap().unwrap().into_item(), 2);
  }
}

/// Under `futures-core`, every one of the fourteen public futures reports `is_terminated() == false`
/// before its first poll and while pending, and `true` once it has answered; and a hand-written
/// `select!`-shaped loop guarded by `is_terminated` finishes cleanly.
#[cfg(feature = "futures-core")]
#[test]
fn every_public_future_reports_is_terminated_and_works_in_a_select_loop() {
  use futures_core::future::FusedFuture;

  fn check_lifecycle<F: FusedFuture + Unpin>(
    future: &mut F,
    waker: &Waker,
    unblock: impl FnOnce(),
    name: &str,
  ) {
    assert!(!future.is_terminated(), "{name} before first poll");
    assert!(poll_with(future, waker).is_pending(), "{name} pending");
    assert!(!future.is_terminated(), "{name} while pending");
    unblock();
    assert!(poll_with(future, waker).is_ready(), "{name} ready");
    assert!(future.is_terminated(), "{name} after answer");
  }

  let (_, waker) = Probe::new();
  let tally = Tally::default();

  // 1. Reserve
  {
    let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
    tx.try_send(Single, 0).unwrap();
    let mut future = tx.reserve(Single);
    check_lifecycle(
      &mut future,
      &waker,
      || {
        assert!(rx.try_recv().unwrap().is_some());
      },
      "Reserve",
    );
  }

  // 2. ReserveOwned
  {
    let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
    tx.try_send(Single, 0).unwrap();
    let mut future = tx.reserve_owned(Single);
    check_lifecycle(
      &mut future,
      &waker,
      || {
        assert!(rx.try_recv().unwrap().is_some());
      },
      "ReserveOwned",
    );
  }

  // 3. Sending
  {
    let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
    tx.try_send(Single, 0).unwrap();
    let mut future = tx.send(Single, 1);
    check_lifecycle(
      &mut future,
      &waker,
      || {
        assert!(rx.try_recv().unwrap().is_some());
      },
      "Sending",
    );
  }

  // 4. ReserveUntil
  {
    let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
    tx.try_send(Single, 0).unwrap();
    let mut future = tx.reserve_until(Single, Scripted::never(&tally));
    check_lifecycle(
      &mut future,
      &waker,
      || {
        assert!(rx.try_recv().unwrap().is_some());
      },
      "ReserveUntil",
    );
  }

  // 5. SendingUntil
  {
    let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
    tx.try_send(Single, 0).unwrap();
    let mut future = tx.send_until(Single, 1, Scripted::never(&tally));
    check_lifecycle(
      &mut future,
      &waker,
      || {
        assert!(rx.try_recv().unwrap().is_some());
      },
      "SendingUntil",
    );
  }

  // 6. WhenClosed
  {
    let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
    let mut future = tx.closed();
    check_lifecycle(&mut future, &waker, || drop(rx), "WhenClosed");
  }

  // 7. Recv
  {
    let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
    let mut future = rx.recv();
    check_lifecycle(
      &mut future,
      &waker,
      || tx.try_send(Single, 1).unwrap(),
      "Recv",
    );
  }

  // 8. RecvMany
  {
    let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
    let mut batch = Vec::new();
    let mut future = rx.recv_many(&mut batch, 4);
    check_lifecycle(
      &mut future,
      &waker,
      || tx.try_send(Single, 1).unwrap(),
      "RecvMany",
    );
  }

  // 9. RecvUntil
  {
    let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
    let mut future = rx.recv_until(Scripted::never(&tally));
    check_lifecycle(
      &mut future,
      &waker,
      || tx.try_send(Single, 1).unwrap(),
      "RecvUntil",
    );
  }

  // 10. RecvManyUntil
  {
    let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
    let mut batch = Vec::new();
    let mut future = rx.recv_many_until(&mut batch, 4, Scripted::never(&tally));
    check_lifecycle(
      &mut future,
      &waker,
      || tx.try_send(Single, 1).unwrap(),
      "RecvManyUntil",
    );
  }

  // 11. broadcast::Reserve
  {
    let broadcast = Broadcast::<u32>::new();
    let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
    broadcast.subscribe(tx.clone()).unwrap();
    tx.try_send(Single, 0).unwrap();
    let mut future = broadcast.reserve(Single);
    check_lifecycle(
      &mut future,
      &waker,
      || {
        assert!(rx.try_recv().unwrap().is_some());
      },
      "broadcast::Reserve",
    );
  }

  // 12. broadcast::Sending
  {
    let broadcast = Broadcast::<u32>::new();
    let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
    broadcast.subscribe(tx.clone()).unwrap();
    tx.try_send(Single, 0).unwrap();
    let mut future = broadcast.send(Single, 1);
    check_lifecycle(
      &mut future,
      &waker,
      || {
        assert!(rx.try_recv().unwrap().is_some());
      },
      "broadcast::Sending",
    );
  }

  // 13. broadcast::ReserveUntil
  {
    let broadcast = Broadcast::<u32>::new();
    let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
    broadcast.subscribe(tx.clone()).unwrap();
    tx.try_send(Single, 0).unwrap();
    let mut future = broadcast.reserve_until(Single, Scripted::never(&tally));
    check_lifecycle(
      &mut future,
      &waker,
      || {
        assert!(rx.try_recv().unwrap().is_some());
      },
      "broadcast::ReserveUntil",
    );
  }

  // 14. broadcast::SendingUntil
  {
    let broadcast = Broadcast::<u32>::new();
    let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
    broadcast.subscribe(tx.clone()).unwrap();
    tx.try_send(Single, 0).unwrap();
    let mut future = broadcast.send_until(Single, 1, Scripted::never(&tally));
    check_lifecycle(
      &mut future,
      &waker,
      || {
        assert!(rx.try_recv().unwrap().is_some());
      },
      "broadcast::SendingUntil",
    );
  }

  // Hand-written select!-shaped loop driven by is_terminated().
  {
    let (tx_a, rx_a) = bounded::<u32>(cap(1)).unwrap();
    let (tx_b, rx_b) = bounded::<u32>(cap(1)).unwrap();
    let mut a = rx_a.recv();
    let mut b = rx_b.recv();
    let mut got = Vec::new();
    let mut turns = 0;
    while !a.is_terminated() || !b.is_terminated() {
      if turns == 1 {
        tx_a.try_send(Single, 100).unwrap();
      } else if turns == 2 {
        tx_b.try_send(Single, 200).unwrap();
      }
      if !a.is_terminated()
        && let Poll::Ready(Ok(received)) = poll_with(&mut a, &waker)
      {
        got.push(received.into_item());
      }
      if !b.is_terminated()
        && let Poll::Ready(Ok(received)) = poll_with(&mut b, &waker)
      {
        got.push(received.into_item());
      }
      turns += 1;
      assert!(turns <= 5, "the select loop must end once both answer");
    }
    assert_eq!(got, [100, 200]);
  }
}
