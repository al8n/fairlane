//! Laws of a lane's close: one instant for every door.

use std::{
  thread,
  time::{Duration, Instant},
};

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
  let _sealed = state.reserves.close(&state.grants);
  assert!(!state.ring.is_closed(), "the seal alone marks nothing");
  assert_eq!(tx.try_reserve(Single).err(), Some(TryReserveError::Closed));
  assert!(
    state.ring.is_closed(),
    "the reserve marked the ring before it answered"
  );
  assert_eq!(
    rx.try_recv().map(|received| received.is_some()),
    Err(Ended(()))
  );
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
  let _sealed = state.reserves.close(&state.grants);
  assert!(!state.ring.is_closed(), "the seal alone marks nothing");
  assert!(matches!(
    poll_with(&mut waiting, &waker),
    Poll::Ready(Err(Closed(_)))
  ));
  assert!(
    state.ring.is_closed(),
    "the reserve marked the ring before it answered"
  );
  assert_eq!(
    rx.try_recv().map(|received| received.is_some()),
    Err(Ended(()))
  );
  assert_eq!(permit.send(7), Err(SendError(7)));
}

/// A lane whose positions are spent. A push on its ring finds them so and marks nothing: the lane
/// reads open to every door until a send closes it, which seals its room before it marks its ring.
#[test]
fn a_spent_lane_is_open_until_its_room_is_sealed() {
  let options = Options::from_fn(|_| LaneOptions::new(cap(2)));
  let spent = |index: usize| if index == 1 { LAST + 1 } else { 0 };
  let (tx, rx) = pair_from::<u32, Three, _>(&options, Strict, spent).unwrap();
  let only_b = || Quota::up_to(1).lanes(Three::B..=Three::B);
  let state = tx.shared().lane_at(1);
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
/// futures. No call closed the channel, so a `close` after it answers `false`. Every lane's
/// positions are spent from the start, and each lane closes at the send that finds them so.
#[test]
fn a_channel_whose_lanes_all_close_alone_wakes_its_closed_futures() {
  let options = Options::from_fn(|_| LaneOptions::new(cap(1)));
  let (tx, _rx) = pair_from::<u32, Three, _>(&options, Strict, |_| LAST + 1).unwrap();
  let (probe, waker) = Probe::new();
  let mut closed = tx.closed();
  assert!(poll_with(&mut closed, &waker).is_pending());
  for lane in Three::ALL {
    assert!(!tx.is_closed(), "a lane is still open");
    assert!(!probe.take(), "no wake before the last lane closes");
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

/// Runs `door` on another thread while this one stands as a closer paused inside the reserve
/// line's lock, its seal already set. Answers what the door answered, and whether it was still
/// waiting five seconds on: for the lock, which a reserve that read the seal has no need of.
fn beside_a_paused_closer(door: fn(&Sender<u32>) -> bool) -> (bool, bool) {
  let (tx, _rx) = bounded::<u32>(cap(1)).unwrap();
  let state = tx.shared().lane_at(0);
  let _sealed = state.reserves.close(&state.grants);
  thread::scope(|scope| {
    // This thread is the closer: its seal is set, and it has not let the line's lock go.
    let held = state.reserves.hold();
    let running = scope.spawn(|| door(&tx));
    let deadline = Instant::now() + Duration::from_secs(5);
    while !running.is_finished() && Instant::now() < deadline {
      thread::sleep(Duration::from_millis(1));
    }
    let waited = !running.is_finished();
    // Let go, so that a door that did wait can end, and the scope can join it.
    drop(held);
    (running.join().unwrap(), waited)
  })
}

/// A close paused inside the reserve line's lock, its seal already set. A reserve that never
/// waits reads the seal, and answers `Closed` with no need of that lock: it does not wait for the
/// closer. On real threads, under a timeout.
#[cfg_attr(miri, ignore = "real threads and a timeout")]
#[test]
fn a_reserve_told_closed_does_not_wait_for_a_paused_closer() {
  let (closed, waited) =
    beside_a_paused_closer(|tx| matches!(tx.try_reserve(Single), Err(TryReserveError::Closed)));
  assert!(
    !waited,
    "a reserve that read the seal waited for the line's lock"
  );
  assert!(closed);
}

/// The same for the first poll of a reserve that would wait.
#[cfg_attr(miri, ignore = "real threads and a timeout")]
#[test]
fn a_reserve_first_polled_closed_does_not_wait_for_a_paused_closer() {
  let (closed, waited) = beside_a_paused_closer(|tx| {
    let (_, waker) = Probe::new();
    let mut waiting = tx.reserve(Single);
    matches!(poll_with(&mut waiting, &waker), Poll::Ready(Err(Closed(_))))
  });
  assert!(
    !waited,
    "a reserve that read the seal waited for the line's lock"
  );
  assert!(closed);
}

/// The same for a reserve that is in line already. Polled again beside the paused closer, it
/// reads the seal before the line's lock, and answers `Closed`. Its place, and the wake it is
/// owed, stay with the closer, so dropping it afterwards takes no lock of the line either.
#[cfg_attr(miri, ignore = "real threads and a timeout")]
#[test]
fn a_reserve_in_line_told_closed_does_not_wait_for_a_paused_closer() {
  let (tx, _rx) = bounded::<u32>(cap(1)).unwrap();
  let _permit = tx.try_reserve(Single).unwrap();
  let (_, waker) = Probe::new();
  let mut waiting = tx.reserve(Single);
  assert!(poll_with(&mut waiting, &waker).is_pending());
  let state = tx.shared().lane_at(0);
  let _sealed = state.reserves.close(&state.grants);
  let (closed, waited) = thread::scope(|scope| {
    // This thread is the closer: its seal is set, and it has not let the line's lock go.
    let held = state.reserves.hold();
    let running = scope.spawn(move || {
      let closed = matches!(poll_with(&mut waiting, &waker), Poll::Ready(Err(Closed(_))));
      drop(waiting);
      closed
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    while !running.is_finished() && Instant::now() < deadline {
      thread::sleep(Duration::from_millis(1));
    }
    let waited = !running.is_finished();
    // Let go, so that a reserve that did wait can end, and the scope can join it.
    drop(held);
    (running.join().unwrap(), waited)
  });
  assert!(
    !waited,
    "a reserve in line that read the seal waited for the line's lock"
  );
  assert!(closed);
  assert_eq!(tx.snapshot().senders_waiting(Single), 0);
}

/// And for a reserve dropped while it is in line: the close has settled what its place held, so
/// its drop reads the seal and takes no lock.
#[cfg_attr(miri, ignore = "real threads and a timeout")]
#[test]
fn a_reserve_dropped_in_line_does_not_wait_for_a_paused_closer() {
  let (tx, _rx) = bounded::<u32>(cap(1)).unwrap();
  let _permit = tx.try_reserve(Single).unwrap();
  let (_, waker) = Probe::new();
  let mut waiting = tx.reserve(Single);
  assert!(poll_with(&mut waiting, &waker).is_pending());
  let state = tx.shared().lane_at(0);
  let _sealed = state.reserves.close(&state.grants);
  let waited = thread::scope(|scope| {
    // This thread is the closer: its seal is set, and it has not let the line's lock go.
    let held = state.reserves.hold();
    let running = scope.spawn(move || drop(waiting));
    let deadline = Instant::now() + Duration::from_secs(5);
    while !running.is_finished() && Instant::now() < deadline {
      thread::sleep(Duration::from_millis(1));
    }
    let waited = !running.is_finished();
    // Let go, so that a drop that did wait can end, and the scope can join it.
    drop(held);
    running.join().unwrap();
    waited
  });
  assert!(
    !waited,
    "a reserve dropped in line waited for the line's lock"
  );
  assert_eq!(tx.snapshot().senders_waiting(Single), 0);
}

/// An owned reserve waits in line, and holds the last sender. A close from the receiving side has
/// sealed the lane, and is paused inside the reserve line's lock. Polled again, the reserve
/// answers `Closed`. Dropped, it lets the last sender go, whose close finds the lane sealed by
/// another: it owes that line no wake, and takes no lock of it. The closer that sealed delivers.
#[cfg_attr(miri, ignore = "real threads and a timeout")]
#[test]
fn the_last_senders_close_does_not_wait_for_the_closer_that_sealed() {
  let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
  tx.try_send(Single, 1).unwrap();
  let (_, waker) = Probe::new();
  let mut waiting = tx.reserve_owned(Single);
  assert!(poll_with(&mut waiting, &waker).is_pending());
  drop(tx);
  let state = rx.shared().lane_at(0);
  let _sealed = state.reserves.close(&state.grants);
  let (closed, waited) = thread::scope(|scope| {
    // This thread is the receiving side's close: its seal is set, and it has not let the line's
    // lock go.
    let held = state.reserves.hold();
    let running = scope.spawn(move || {
      let closed = matches!(poll_with(&mut waiting, &waker), Poll::Ready(Err(Closed(_))));
      // The future holds the last sender: its drop closes the channel from the sending side.
      drop(waiting);
      closed
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    while !running.is_finished() && Instant::now() < deadline {
      thread::sleep(Duration::from_millis(1));
    }
    let waited = !running.is_finished();
    // Let go, so that a close that did wait can end, and the scope can join it.
    drop(held);
    (running.join().unwrap(), waited)
  });
  assert!(
    !waited,
    "the last sender's close waited for the reserve line's lock"
  );
  assert!(closed);
  assert!(rx.is_closed());
}
