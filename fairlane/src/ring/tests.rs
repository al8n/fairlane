use std::{
  sync::{
    Arc,
    atomic::{AtomicUsize, Ordering::SeqCst},
  },
  thread,
};

use super::*;
use crate::remaining::Remaining;

/// A proof that a lane's room is sealed, as a ring's mark asks for: here, of a room made for it.
fn sealed() -> Sealed {
  Remaining::new(1).seal(0)
}

/// Counts its drops, so a test sees every item dropped exactly once.
struct Counted(Arc<AtomicUsize>);

impl Drop for Counted {
  fn drop(&mut self) {
    self.0.fetch_add(1, SeqCst);
  }
}

#[test]
fn ring_is_fifo_and_its_ordinals_are_positions() {
  let ring = Ring::<u32, ()>::new(4, false).unwrap();
  for item in 0..4 {
    assert_eq!(ring.push(item, || ()), Ok(u64::from(item)));
  }
  assert_eq!(ring.committed() - ring.received(), 4);
  for item in 0..4 {
    let popped = ring.pop().unwrap();
    assert_eq!((popped.ordinal, popped.item), (u64::from(item), item));
    assert_eq!(popped.stamp, None);
  }
  assert!(ring.pop().is_none());
  assert!(ring.is_empty());
  assert_eq!((ring.committed(), ring.received()), (4, 4));
}

#[test]
fn ring_laps_over_a_buffer_larger_than_its_capacity() {
  let ring = Ring::<u64, ()>::new(3, false).unwrap();
  assert_eq!(ring.mask, 3);
  let mut next = 0;
  for _ in 0..50 {
    for _ in 0..3 {
      assert_eq!(ring.push(next, || ()), Ok(next));
      next += 1;
    }
    for expected in next - 3..next {
      let popped = ring.pop().unwrap();
      assert_eq!((popped.ordinal, popped.item), (expected, expected));
    }
  }
  assert_eq!(ring.committed(), 150);
}

#[test]
fn ring_of_one() {
  let ring = Ring::<&str, ()>::new(1, false).unwrap();
  assert_eq!(ring.mask, 1, "a ring of capacity one has two cells");
  for round in 0..5_u64 {
    assert_eq!(ring.push("x", || ()), Ok(round));
    assert_eq!(ring.pop().unwrap().item, "x");
  }
}

/// A ring of capacity one takes a second push that holds no room: it lands in the second cell, and
/// both items come out in order.
#[test]
fn ring_of_one_takes_a_push_beyond_its_capacity() {
  let ring = Ring::<u32, ()>::new(1, false).unwrap();
  assert_eq!(ring.push(1, || ()), Ok(0));
  assert_eq!(ring.push(2, || ()), Ok(1));
  assert_eq!(ring.pop().unwrap().item, 1);
  assert_eq!(ring.pop().unwrap().item, 2);
  assert!(ring.pop().is_none());
}

#[test]
fn ring_close_hands_a_later_push_its_item() {
  let ring = Ring::<String, ()>::new(2, false).unwrap();
  ring.push("kept".to_owned(), || ()).unwrap();
  assert!(!ring.is_closed());
  assert!(ring.close(&sealed()));
  assert!(!ring.close(&sealed()));
  assert!(ring.is_closed());
  assert_eq!(
    ring.push("late".to_owned(), || ()),
    Err(Refused::Closed("late".to_owned()))
  );
  assert!(!ring.is_ended());
  assert_eq!(ring.pop().unwrap().item, "kept");
  assert!(ring.is_ended());
  assert!(ring.pop().is_none());
  assert_eq!(ring.committed(), 1);
}

#[test]
fn ring_is_ended_only_when_closed_and_empty() {
  let ring = Ring::<u8, ()>::new(2, false).unwrap();
  assert!(!ring.is_ended());
  ring.close(&sealed());
  assert!(ring.is_ended());
}

#[test]
fn ring_drops_what_is_left_once() {
  let drops = Arc::new(AtomicUsize::new(0));
  let ring = Ring::<Counted, ()>::new(4, false).unwrap();
  for _ in 0..3 {
    assert!(ring.push(Counted(drops.clone()), || ()).is_ok());
  }
  drop(ring.pop().unwrap());
  assert_eq!(drops.load(SeqCst), 1);
  drop(ring);
  assert_eq!(drops.load(SeqCst), 3);
}

#[test]
fn ring_drops_heap_items_left_across_a_lap() {
  let ring = Ring::<Box<u64>, ()>::new(2, false).unwrap();
  for item in 0..5 {
    // Room first, as a permit would hold it: a full ring is popped before the next push.
    if ring.committed() - ring.received() == 2 {
      ring.pop().unwrap();
    }
    ring.push(Box::new(item), || ()).unwrap();
  }
  assert_eq!(ring.committed() - ring.received(), 2);
  drop(ring);
}

#[test]
fn ring_carries_stamps() {
  let ring = Ring::<u8, (u64, u32)>::new(2, true).unwrap();
  ring.push(1, || (10, 20)).unwrap();
  ring.push(2, || (30, 40)).unwrap();
  assert_eq!(ring.pop().unwrap().stamp, Some((10, 20)));
  assert_eq!(ring.pop().unwrap().stamp, Some((30, 40)));
}

#[test]
fn ring_holds_zero_sized_items() {
  let ring = Ring::<(), ()>::new(2, true).unwrap();
  for round in 0..10_u64 {
    assert_eq!(ring.push((), || ()), Ok(round));
    assert_eq!(ring.pop().unwrap().ordinal, round);
  }
}

#[test]
fn ring_refuses_what_cannot_be_held() {
  assert!(Ring::<u8, ()>::new(usize::MAX, false).is_none());
  assert!(Ring::<[u8; 1 << 20], ()>::new(usize::MAX >> 4, false).is_none());
  assert!(Ring::<u8, [u8; 1 << 20]>::new(usize::MAX >> 4, true).is_none());
}

/// 2^50 cells of 16 bytes: a layout that fits `isize`, and an allocation no system gives. Not
/// under miri, which stops at an allocation it cannot make instead of failing it; and only where
/// `usize` holds 2^50.
#[test]
#[cfg(target_pointer_width = "64")]
#[cfg_attr(miri, ignore)]
fn ring_refuses_an_allocation_the_system_cannot_give() {
  assert!(Ring::<u8, ()>::new(1 << 50, false).is_none());
}

/// Two pushers and two poppers on real threads. Room is counted as permits count it: a pusher
/// takes a unit before it pushes, and a popper gives one back after its pop is complete.
#[test]
fn ring_moves_items_between_threads() {
  let per_pusher: u64 = if cfg!(miri) { 20 } else { 2_000 };
  let capacity = 3;
  let ring = Arc::new(Ring::<(u64, u64), ()>::new(capacity, false).unwrap());
  let room = Arc::new(AtomicUsize::new(capacity));
  let popped = Arc::new(AtomicUsize::new(0));
  let total = 2 * per_pusher as usize;

  let pushers: Vec<_> = (0..2)
    .map(|pusher| {
      let (ring, room) = (ring.clone(), room.clone());
      thread::spawn(move || {
        for sequence in 0..per_pusher {
          loop {
            let free = room.load(SeqCst);
            if free > 0
              && room
                .compare_exchange(free, free - 1, SeqCst, SeqCst)
                .is_ok()
            {
              break;
            }
            thread::yield_now();
          }
          ring.push((pusher, sequence), || ()).unwrap();
        }
      })
    })
    .collect();
  let poppers: Vec<_> = (0..2)
    .map(|_| {
      let (ring, room, popped) = (ring.clone(), room.clone(), popped.clone());
      thread::spawn(move || {
        let mut seen = Vec::new();
        while popped.load(SeqCst) < total {
          match ring.pop() {
            Some(item) => {
              room.fetch_add(1, SeqCst);
              popped.fetch_add(1, SeqCst);
              seen.push((item.ordinal, item.item));
            }
            None => thread::yield_now(),
          }
        }
        seen
      })
    })
    .collect();
  for pusher in pushers {
    pusher.join().unwrap();
  }
  let mut seen: Vec<(u64, (u64, u64))> = poppers
    .into_iter()
    .flat_map(|popper| popper.join().unwrap())
    .collect();
  seen.sort();
  assert_eq!(seen.len(), total);
  for (at, (ordinal, _)) in seen.iter().enumerate() {
    assert_eq!(*ordinal, at as u64, "each ordinal once, with no gap");
  }
  for pusher in 0..2 {
    let order: Vec<u64> = seen
      .iter()
      .filter(|(_, (from, _))| *from == pusher)
      .map(|(_, (_, sequence))| *sequence)
      .collect();
    assert_eq!(order, (0..per_pusher).collect::<Vec<_>>());
  }
}

/// The empty decision, pinned: in a quiescent ring, "empty" is exactly "head meets tail", and a
/// pop answers `None` exactly then. Its ordering (both reads `SeqCst`, head first) is argued in the
/// module's comment: no test on one thread, nor loom, nor miri, can show a reordering of it.
#[test]
fn ring_answers_empty_only_where_head_meets_tail() {
  let ring = Ring::<u32, ()>::new(4, false).unwrap();
  let mut next = 0;
  for round in 0..40 {
    let pushes = round % 4;
    for _ in 0..pushes {
      ring.push(next, || ()).unwrap();
      next += 1;
    }
    for _ in 0..=pushes {
      let meets = ring.received() == ring.committed();
      assert_eq!(ring.is_empty(), meets);
      assert_eq!(ring.pop().is_none(), meets);
    }
  }
}

#[test]
fn ring_takes_a_stamp_only_where_it_keeps_one() {
  let unstamped = Ring::<u8, u64>::new(2, false).unwrap();
  unstamped
    .push(1, || unreachable!("an unstamped ring never takes a stamp"))
    .unwrap();
  assert_eq!(unstamped.pop().unwrap().stamp, None);
  let stamped = Ring::<u8, u64>::new(2, true).unwrap();
  let mut taken = 0;
  stamped
    .push(1, || {
      taken += 1;
      9
    })
    .unwrap();
  assert_eq!(taken, 1);
  assert_eq!(stamped.pop().unwrap().stamp, Some(9));
}

/// A ring takes pushes up to its last position; the next push claims none and gets its item back
/// without a stamp. It marks nothing: the ring is closed by its lane, which seals its room first.
/// Every item committed is still popped, with its ordinal.
#[test]
fn ring_refuses_a_push_past_its_last_position() {
  let ring = Ring::<u32, u64>::new(2, true).unwrap();
  ring.skip_to(LAST - 1);
  assert_eq!(ring.push(1, || 0), Ok(LAST - 1));
  assert_eq!(ring.push(2, || 0), Ok(LAST));
  assert_eq!(
    ring.push(3, || unreachable!(
      "no stamp for a push past the last position"
    )),
    Err(Refused::Exhausted(3))
  );
  assert!(!ring.is_closed(), "the push marks nothing");
  assert_eq!(ring.committed(), LAST + 1);
  assert_eq!(ring.pop().unwrap().ordinal, LAST - 1);
  assert_eq!(ring.pop().unwrap().ordinal, LAST);
  assert!(ring.pop().is_none());
  assert!(!ring.is_ended());
  ring.close(&sealed());
  assert!(ring.is_ended());
  assert_eq!(ring.push(4, || 0), Err(Refused::Exhausted(4)));
}
