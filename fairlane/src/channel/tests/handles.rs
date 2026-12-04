//! Laws of the handles: the counts follow them, `same_channel` is identity, a weak sender holds
//! nothing open, and a broadcast's subscription is one sender.

use super::*;

/// C-1: the counts follow the handles: the clones and drops of both halves, the sender that a
/// pending owned reserve holds, and then the owned permit it resolves to, and the receiver that a
/// stream holds. A weak sender is not counted. Read through a sender, the sender count is at least
/// 1.
#[test]
fn the_counts_follow_the_handles() {
  let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
  assert_eq!((tx.sender_count(), tx.receiver_count()), (1, 1));
  let tx2 = tx.clone();
  let rx2 = rx.clone();
  let rx3 = rx.clone();
  assert_eq!((tx.sender_count(), tx.receiver_count()), (2, 3));
  assert_eq!((rx.sender_count(), rx.receiver_count()), (2, 3));

  let weak = tx.downgrade();
  let weak2 = weak.clone();
  assert_eq!(tx.sender_count(), 2, "a weak sender is not counted");
  drop(weak);
  drop(weak2);
  assert_eq!(tx.sender_count(), 2);

  let (_, waker) = Probe::new();
  let mut reserve = tx.reserve_owned(Single);
  assert_eq!(
    tx.sender_count(),
    3,
    "a pending owned reserve holds a sender"
  );
  let Poll::Ready(Ok(permit)) = poll_with(&mut reserve, &waker) else {
    panic!("room is free");
  };
  drop(reserve);
  assert_eq!(
    tx.sender_count(),
    3,
    "the owned permit holds the reserve's sender"
  );
  drop(permit);
  assert_eq!(tx.sender_count(), 2);

  drop(tx2);
  drop(rx2);
  drop(rx3);
  assert_eq!((tx.sender_count(), tx.receiver_count()), (1, 1));
  assert_eq!((rx.sender_count(), rx.receiver_count()), (1, 1));
  assert!(tx.sender_count() >= 1);

  #[cfg(feature = "futures-core")]
  {
    let stream = rx.clone().into_stream();
    assert_eq!(
      tx.receiver_count(),
      2,
      "a stream holds the receiver it was made from"
    );
    drop(stream);
    assert_eq!(tx.receiver_count(), 1);
  }
}

/// C-2: `same_channel` is identity: true for the clones of each half, and false for two channels
/// made from equal options.
#[test]
fn same_channel_is_identity() {
  let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
  let (other_tx, other_rx) = bounded::<u32>(cap(2)).unwrap();
  assert!(tx.same_channel(&tx.clone()));
  assert!(rx.same_channel(&rx.clone()));
  assert!(!tx.same_channel(&other_tx));
  assert!(!rx.same_channel(&other_rx));
}

/// W-1: a weak sender does not hold the channel open. The last sender's drop closes it, whatever
/// weak senders exist, and `upgrade` answers `None` from then on: while the receiver keeps the
/// channel's state alive, and once it has gone too.
#[test]
fn a_weak_sender_does_not_hold_the_channel_open() {
  let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
  let weak = tx.downgrade();
  drop(tx);
  assert!(
    matches!(rx.try_recv(), Err(Ended)),
    "the last sender is gone, so the channel is closed"
  );
  assert!(weak.upgrade().is_none(), "no sender is alive");
  assert!(weak.upgrade().is_none(), "`None` is final");
  drop(rx);
  assert!(weak.upgrade().is_none(), "the channel's state is gone");
}

/// W-2: `upgrade` gives a counted sender. Dropping an upgraded sender leaves the channel to the
/// sender it came from; an upgraded sender holds the channel open after that sender has gone, and
/// sends; its drop, the last sender's, closes the channel.
#[test]
fn an_upgrade_gives_a_counted_sender() {
  let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
  let weak = tx.downgrade();
  drop(weak.upgrade());
  assert!(
    !rx.is_closed(),
    "dropping an upgraded sender closed a channel that still has a sender"
  );
  let upgraded = weak.upgrade();
  assert_eq!(tx.sender_count(), 2, "the upgraded sender is counted");
  drop(tx);
  assert!(
    !rx.is_closed(),
    "the upgraded sender holds the channel open"
  );
  let upgraded = upgraded.unwrap();
  upgraded.try_send(Single, 7).unwrap();
  drop(upgraded);
  assert!(rx.is_closed(), "the last sender's drop closes the channel");
  assert_eq!(rx.try_recv().unwrap().unwrap().into_item(), 7);
  assert!(matches!(rx.try_recv(), Err(Ended)));
}

/// W-3: an owned permit is a strong sender. With every `Sender` gone and one `OwnedPermit` out,
/// `upgrade` answers `Some`; once the permit is sent and the upgraded sender dropped, the channel
/// is closed.
#[test]
fn an_owned_permit_is_a_strong_sender() {
  let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
  let weak = tx.downgrade();
  let (_, waker) = Probe::new();
  let mut reserve = tx.reserve_owned(Single);
  let Poll::Ready(Ok(permit)) = poll_with(&mut reserve, &waker) else {
    panic!("room is free");
  };
  drop(reserve);
  drop(tx);
  let upgraded = weak.upgrade();
  assert!(
    upgraded.is_some(),
    "the owned permit is a sender, so one is alive"
  );
  permit.send(7).unwrap();
  assert!(!rx.is_closed(), "the upgraded sender is alive");
  drop(upgraded);
  assert!(
    rx.is_closed(),
    "the permit's sender and the upgraded one were the last"
  );
  assert!(weak.upgrade().is_none());
  assert_eq!(rx.try_recv().unwrap().unwrap().into_item(), 7);
}

/// W-4: `Some` is not "open". After `close()` the senders are alive, so `upgrade` answers `Some`,
/// and that sender reads `is_closed()`: an upgrade opens nothing again.
#[test]
fn an_upgrade_after_a_close_is_a_sender_of_a_closed_channel() {
  let (tx, _rx) = bounded::<u32>(cap(2)).unwrap();
  let weak = tx.downgrade();
  assert!(tx.close());
  let upgraded = weak.upgrade();
  assert!(upgraded.is_some(), "after close() the senders are alive");
  let upgraded = upgraded.unwrap();
  assert!(upgraded.is_closed(), "the upgraded sender reads the close");
  assert!(matches!(
    upgraded.try_send(Single, 1),
    Err(TrySendError::Closed(1))
  ));
}

/// C-1, for a subscription: a broadcast's subscriber is one sender of its channel. With every other
/// `Sender` gone, `upgrade` answers `Some` while the subscription lives. After `unsubscribe`, with
/// no send in flight, the broadcast holds no sender of the channel: the count fell, `upgrade`
/// answers `None`, and the receiver reads `Ended`.
#[test]
fn a_subscription_is_one_sender() {
  let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
  let weak = tx.downgrade();
  let broadcast = crate::Broadcast::<u32>::new();
  let id = broadcast.subscribe(tx).unwrap();
  assert_eq!(
    rx.sender_count(),
    1,
    "the subscription is the channel's one sender"
  );
  let upgraded = weak.upgrade();
  assert!(
    upgraded.is_some(),
    "the subscription holds the channel open"
  );
  drop(upgraded);
  assert!(!rx.is_closed());

  assert!(broadcast.unsubscribe(id));
  assert_eq!(
    rx.sender_count(),
    0,
    "the broadcast let go of its sender of the channel"
  );
  assert!(weak.upgrade().is_none());
  assert!(matches!(rx.try_recv(), Err(Ended)));
}
