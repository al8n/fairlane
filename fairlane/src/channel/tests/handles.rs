//! Laws of the handles: the counts follow them, and `same_channel` is identity.

use super::*;

/// The counts follow the handles: the clones and drops of both halves, and the sender that a
/// pending owned reserve holds, and then the owned permit it resolves to. Read through a sender,
/// the sender count is at least 1.
#[test]
fn the_counts_follow_the_handles() {
  let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
  assert_eq!((tx.sender_count(), tx.receiver_count()), (1, 1));
  let tx2 = tx.clone();
  let rx2 = rx.clone();
  let rx3 = rx.clone();
  assert_eq!((tx.sender_count(), tx.receiver_count()), (2, 3));
  assert_eq!((rx.sender_count(), rx.receiver_count()), (2, 3));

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
}

/// `same_channel` is identity: true for the clones of each half, and false for two channels made
/// from equal options.
#[test]
fn same_channel_is_identity() {
  let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
  let (other_tx, other_rx) = bounded::<u32>(cap(2)).unwrap();
  assert!(tx.same_channel(&tx.clone()));
  assert!(rx.same_channel(&rx.clone()));
  assert!(!tx.same_channel(&other_tx));
  assert!(!rx.same_channel(&other_rx));
}
