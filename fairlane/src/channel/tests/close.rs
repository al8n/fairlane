//! Laws of a lane's close: one instant for every door.

use super::*;
use crate::{
  Strict,
  ring::{LAST, Refused},
  testing::Three,
};

/// The first half of a lane's close, made by hand: its room is sealed, and its ring not yet marked.
/// A reserve that reads the seal marks the ring before it answers, so the lane is closed for every
/// door by then: its receive reads `Ended`, and a permit granted before hands its item back.
#[test]
fn a_reserve_that_reads_closed_has_closed_its_lane() {
  let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
  let permit = tx.try_reserve(Single).unwrap();
  let state = tx.shared().lane_at(0);
  let _sealed = state.reserves.close(&state.remaining);
  assert!(!state.ring.is_closed(), "the seal alone marks nothing");
  assert_eq!(tx.try_reserve(Single).err(), Some(TryReserveError::Closed));
  assert!(
    state.ring.is_closed(),
    "the reserve marked the ring before it answered"
  );
  assert_eq!(rx.try_recv().map(|received| received.is_some()), Err(Ended));
  assert_eq!(permit.send(7), Err(SendError(7)));
}

/// The same for a reserve in line. The seal closes it there, and it reads `Closed` only once it
/// has marked the ring.
#[test]
fn a_waiting_reserve_that_reads_closed_has_closed_its_lane() {
  let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
  let permit = tx.try_reserve(Single).unwrap();
  let (_, waker) = Probe::new();
  let mut waiting = tx.reserve(Single);
  assert!(poll_with(&mut waiting, &waker).is_pending());
  let state = tx.shared().lane_at(0);
  let _sealed = state.reserves.close(&state.remaining);
  assert!(!state.ring.is_closed(), "the seal alone marks nothing");
  assert!(matches!(
    poll_with(&mut waiting, &waker),
    Poll::Ready(Err(Closed))
  ));
  assert!(
    state.ring.is_closed(),
    "the reserve marked the ring before it answered"
  );
  assert_eq!(rx.try_recv().map(|received| received.is_some()), Err(Ended));
  assert_eq!(permit.send(7), Err(SendError(7)));
}

/// A lane whose positions are spent. A push on its ring finds them so and marks nothing: the lane
/// reads open to every door until a send closes it, which seals its room before it marks its ring.
#[test]
fn a_spent_lane_is_open_until_its_room_is_sealed() {
  let options = Options::from_fn(|_| LaneOptions::new(cap(2)));
  let (tx, rx) = channel_with::<u32, Three, _>(options, Strict).unwrap();
  let only_b = || Quota::up_to(1).lanes(Three::B..=Three::B);
  let state = tx.shared().lane_at(1);
  state.ring.skip_to(LAST + 1);
  assert_eq!(state.ring.push(1, || ()), Err(Refused::Exhausted(1)));
  let mut batch = Vec::new();
  assert_eq!(
    rx.try_recv_many(&mut batch, only_b()),
    Ok(0),
    "the lane is not ended: its room is not sealed"
  );
  drop(tx.try_reserve(Three::B).unwrap());
  assert_eq!(tx.try_send(Three::B, 2), Err(TrySendError::Closed(2)));
  assert_eq!(
    rx.try_recv_many(&mut batch, only_b()),
    Err(RecvManyError::Ended)
  );
  assert_eq!(
    tx.try_reserve(Three::B).err(),
    Some(TryReserveError::Closed)
  );
}

/// A channel is closed once every lane's ring is marked, whoever marked it. Its lanes are closed
/// here one by one, with no close of the channel: `is_closed` turns true with the last, and a
/// `closed()` future in line reads ready when it is polled.
#[test]
fn a_channel_reads_closed_once_every_lane_is_marked() {
  let options = Options::from_fn(|_| LaneOptions::new(cap(1)));
  let (tx, rx) = channel_with::<u32, Three, _>(options, Strict).unwrap();
  let (_, waker) = Probe::new();
  let mut closed = tx.closed();
  assert!(poll_with(&mut closed, &waker).is_pending());
  for index in 0..3 {
    assert!(!tx.is_closed(), "a lane is still open");
    tx.shared().lane_at(index).close();
  }
  assert!(tx.is_closed());
  assert!(rx.is_closed());
  assert!(tx.snapshot().is_closed());
  assert_eq!(poll_with(&mut closed, &waker), Poll::Ready(()));
}

/// A channel is closed once every lane is. Where every lane closes alone, at its last position,
/// the send that closes the last one finishes the channel's close, and wakes its `closed()`
/// futures. No call closed the channel, so a `close` after it answers `false`.
#[test]
fn a_channel_whose_lanes_all_close_alone_wakes_its_closed_futures() {
  let options = Options::from_fn(|_| LaneOptions::new(cap(1)));
  let (tx, _rx) = channel_with::<u32, Three, _>(options, Strict).unwrap();
  let (probe, waker) = Probe::new();
  let mut closed = tx.closed();
  assert!(poll_with(&mut closed, &waker).is_pending());
  for (index, lane) in Three::ALL.into_iter().enumerate() {
    assert!(!tx.is_closed(), "a lane is still open");
    assert!(!probe.take(), "no wake before the last lane closes");
    tx.shared().lane_at(index).ring.skip_to(LAST + 1);
    assert_eq!(tx.try_send(lane, 1), Err(TrySendError::Closed(1)));
  }
  assert!(tx.is_closed());
  assert!(
    probe.take(),
    "the send that closed the last lane woke the future"
  );
  assert_eq!(poll_with(&mut closed, &waker), Poll::Ready(()));
  assert!(!tx.close(), "its lanes closed the channel: no call did");
}
