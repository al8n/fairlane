//! Laws of the fan-out, over its own doors.

use core::num::NonZeroUsize;

use crate::{Broadcast, bounded};

fn cap(n: usize) -> NonZeroUsize {
  NonZeroUsize::new(n).unwrap()
}

/// F-10: a channel joins once. A second sender of a subscriber's channel is refused, with the id
/// the channel has and the sender given, and nothing changes. After `unsubscribe` the id names
/// nobody, and the channel joins again as a new subscriber, under a new id.
#[test]
fn a_channel_joins_once() {
  let broadcast = Broadcast::<u32>::new();
  let (tx, _rx) = bounded::<u32>(cap(1)).unwrap();
  let id = broadcast.subscribe(tx.clone()).unwrap();
  assert_eq!(broadcast.subscriber_count(), 1);

  let refused = broadcast.subscribe(tx.clone()).unwrap_err();
  assert_eq!(
    refused.id(),
    id,
    "the refusal names the subscriber the channel is"
  );
  assert!(
    refused.into_inner().same_channel(&tx),
    "the refusal hands the sender back"
  );
  assert_eq!(broadcast.subscriber_count(), 1, "a refusal changes nothing");

  assert!(broadcast.unsubscribe(id));
  assert_eq!(broadcast.subscriber_count(), 0);
  assert!(
    !broadcast.unsubscribe(id),
    "an id that was unsubscribed names nobody"
  );
  let again = broadcast.subscribe(tx).unwrap();
  assert_ne!(again, id, "a channel that left joins as a new subscriber");
  assert_eq!(broadcast.subscriber_count(), 1);
}

/// F-25: an id of another broadcast is no subscriber here. Two broadcasts, one subscriber each:
/// neither takes the other's subscriber out by its id.
#[test]
fn an_id_of_another_broadcast_names_nobody_here() {
  let first = Broadcast::<u32>::new();
  let second = Broadcast::<u32>::new();
  let (tx_a, _rx_a) = bounded::<u32>(cap(1)).unwrap();
  let (tx_b, _rx_b) = bounded::<u32>(cap(1)).unwrap();
  let mine = first.subscribe(tx_a).unwrap();
  let theirs = second.subscribe(tx_b).unwrap();
  assert_ne!(mine, theirs);
  assert!(
    !first.unsubscribe(theirs),
    "the id is a subscriber of another broadcast"
  );
  assert!(!second.unsubscribe(mine));
  assert_eq!(
    (first.subscriber_count(), second.subscriber_count()),
    (1, 1)
  );
}

/// A clone is another handle on the same subscribers, and `Default` is `new`.
#[test]
fn clones_share_the_subscribers() {
  let broadcast = Broadcast::<u32>::default();
  let other = broadcast.clone();
  let (tx, _rx) = bounded::<u32>(cap(1)).unwrap();
  let id = other.subscribe(tx).unwrap();
  assert_eq!(broadcast.subscriber_count(), 1);
  assert!(broadcast.unsubscribe(id));
  assert_eq!(other.subscriber_count(), 0);
}
