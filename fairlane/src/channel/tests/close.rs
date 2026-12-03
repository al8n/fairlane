//! Laws of a lane's close: one instant for every door.

use super::*;
use crate::{
  Strict,
  ring::{LAST, Refused},
  testing::Three,
};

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
