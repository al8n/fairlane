use std::{
  collections::VecDeque,
  panic::{AssertUnwindSafe, catch_unwind},
  sync::{
    Arc,
    atomic::{AtomicUsize, Ordering::SeqCst},
  },
  thread,
};

use super::*;
use crate::{grants::Grants, testing::Rng};

/// A proof that a lane's room is sealed, as a ring's mark asks for: here, of a room made for it.
fn sealed() -> Sealed {
  Grants::new(1).seal(0)
}

/// Counts its drops, so a test sees every item dropped exactly once.
struct Counted(Arc<AtomicUsize>);

impl Drop for Counted {
  fn drop(&mut self) {
    self.0.fetch_add(1, SeqCst);
  }
}

/// Counts its drops, and panics in its drop where it was made to.
struct Bomb {
  drops: Arc<AtomicUsize>,
  panics: bool,
}

impl Drop for Bomb {
  fn drop(&mut self) {
    self.drops.fetch_add(1, SeqCst);
    if self.panics {
      panic!("an item's drop panicked");
    }
  }
}

/// `n` as the most a run takes.
fn most(n: usize) -> NonZeroUsize {
  NonZeroUsize::new(n).unwrap()
}

/// The sequence of the cell of `position`, as a push or a pop reads it: `position + 1` where it is
/// published, and `position + len` once it is free for the push of the next lap.
fn sequence<T, S: Copy>(ring: &Ring<T, S>, position: u64) -> u64 {
  ring.cells[(position & ring.mask) as usize]
    .sequence
    .load(Ordering::Acquire)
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
  let mut ring = Ring::<u32, u64>::new(2, true).unwrap();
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

/// A run of a ring that holds three items, stamped: it knows its length before its first item,
/// and hands the items over in position order, each with its ordinal and its stamp.
#[test]
fn a_run_takes_the_published_positions_in_order() {
  let ring = Ring::<u32, u64>::new(4, true).unwrap();
  for item in 1..=3_u32 {
    ring.push(item, || u64::from(item) * 10).unwrap();
  }
  let run = ring.pop_run(most(3)).unwrap();
  assert_eq!(run.len(), 3);
  let taken: Vec<(u64, u32, Option<u64>)> = run
    .map(|popped| (popped.ordinal, popped.item, popped.stamp))
    .collect();
  assert_eq!(
    taken,
    [(0, 1, Some(10)), (1, 2, Some(20)), (2, 3, Some(30))],
    "a run hands its items over in position order"
  );
  assert!(ring.is_empty());
}

/// A run of four on a ring of four cells that holds two items has two: it stops at the first
/// position that is not published. Its length is read before any item, and a run of the wrong
/// length is forgotten before the law fails, so that no position that was never published is read.
#[test]
fn a_run_stops_at_a_position_that_is_not_published() {
  let ring = Ring::<u32, ()>::new(4, false).unwrap();
  ring.push(1, || ()).unwrap();
  ring.push(2, || ()).unwrap();
  let run = ring.pop_run(most(4)).unwrap();
  let len = run.len();
  if len != 2 {
    core::mem::forget(run);
    panic!("a run of a ring that holds two items has length {len}");
  }
  let items: Vec<u32> = run.map(|popped| popped.item).collect();
  assert_eq!(items, [1, 2]);
  assert!(ring.pop_run(most(4)).is_none());
}

/// A run takes no more positions than it is asked for: of four items, a run of two takes the
/// first two, and a second run the other two.
#[test]
fn a_run_takes_no_more_than_it_is_asked() {
  let ring = Ring::<u32, ()>::new(4, false).unwrap();
  for item in 0..4 {
    ring.push(item, || ()).unwrap();
  }
  let first = ring.pop_run(most(2)).unwrap();
  assert_eq!(first.len(), 2, "a run of two took more");
  let first: Vec<u64> = first.map(|popped| popped.ordinal).collect();
  let second: Vec<u64> = ring
    .pop_run(most(2))
    .unwrap()
    .map(|popped| popped.ordinal)
    .collect();
  assert_eq!(first, [0, 1]);
  assert_eq!(second, [2, 3]);
  assert!(ring.pop_run(most(2)).is_none());
}

/// On a quiescent ring a run answers `None` exactly where the ring is empty, and that answer moves
/// neither the head nor the tail.
#[test]
fn an_empty_ring_gives_no_run() {
  let ring = Ring::<u32, ()>::new(4, false).unwrap();
  let mut next = 0;
  for round in 0..40 {
    for _ in 0..round % 4 {
      ring.push(next, || ()).unwrap();
      next += 1;
    }
    loop {
      let (received, committed) = (ring.received(), ring.committed());
      let empty = ring.is_empty();
      assert_eq!(empty, received == committed);
      let Some(run) = ring.pop_run(most(1 + round % 3)) else {
        assert!(empty, "a run of a ring that holds an item answered nothing");
        assert_eq!(
          (ring.received(), ring.committed()),
          (received, committed),
          "an empty answer moved the head or the tail"
        );
        break;
      };
      assert!(!empty, "an empty ring gave a run");
      assert!(run.count() >= 1);
    }
  }
}

/// Positions that cross the end of the buffer come out of a run in order.
#[test]
fn a_run_laps_the_buffer() {
  let ring = Ring::<u64, ()>::new(4, false).unwrap();
  let mut next = 0;
  for round in 0..30 {
    let pushes = 1 + round % 4;
    for _ in 0..pushes {
      assert_eq!(ring.push(next, || ()), Ok(next));
      next += 1;
    }
    let taken: Vec<(u64, u64)> = ring
      .pop_run(most(4))
      .unwrap()
      .map(|popped| (popped.ordinal, popped.item))
      .collect();
    let expected: Vec<(u64, u64)> = (next - pushes..next).map(|at| (at, at)).collect();
    assert_eq!(taken, expected);
  }
}

/// A run frees each cell as it reads it, and not before: on a ring of two cells, while the run
/// holds a position unread, that position's cell still reads published, so no push of the next
/// lap can write it. Checked on one thread, with no wait.
#[test]
fn a_run_frees_a_cell_only_once_it_has_read_it() {
  let ring = Ring::<u32, ()>::new(2, false).unwrap();
  ring.push(1, || ()).unwrap();
  ring.push(2, || ()).unwrap();
  let mut run = ring.pop_run(most(2)).unwrap();
  assert_eq!(sequence(&ring, 0), 1, "a run freed a cell it had not read");
  assert_eq!(run.next().map(|popped| popped.item), Some(1));
  assert_eq!(
    sequence(&ring, 0),
    2,
    "a run did not free a cell it had read"
  );
  assert_eq!(sequence(&ring, 1), 2, "a run freed a cell it had not read");
  assert_eq!(run.next().map(|popped| popped.item), Some(2));
  assert_eq!(
    sequence(&ring, 1),
    3,
    "a run did not free a cell it had read"
  );
  assert!(run.next().is_none());
}

/// A run dropped unread drops each of its items once, and frees their cells: the next lap's
/// pushes then land in every cell.
#[test]
fn a_dropped_run_drops_its_items_once_and_frees_their_cells() {
  let drops = Arc::new(AtomicUsize::new(0));
  let ring = Ring::<Counted, ()>::new(4, false).unwrap();
  for _ in 0..3 {
    assert!(ring.push(Counted(drops.clone()), || ()).is_ok());
  }
  drop(ring.pop_run(most(3)).unwrap());
  // The count first: where the drop left a cell claimed, a push of the next lap into it would
  // wait for ever.
  assert_eq!(
    drops.load(SeqCst),
    3,
    "a dropped run drops each item it holds once"
  );
  for position in 0..3 {
    assert_eq!(
      sequence(&ring, position),
      position + 4,
      "a dropped run left a cell claimed"
    );
  }
  // Positions 3 to 6: the cell no run held, then the three that the run held.
  for position in 3..7 {
    assert_eq!(
      ring.push(Counted(drops.clone()), || ()).ok(),
      Some(position)
    );
  }
  for position in 3..7 {
    assert_eq!(ring.pop().map(|popped| popped.ordinal), Some(position));
  }
  assert_eq!(drops.load(SeqCst), 7);
}

/// A run dropped unread whose second item panics in its drop: the panic comes out of the run's
/// drop, the third item is still dropped, once, and every cell of the run is free.
#[test]
fn a_dropped_run_frees_its_cells_where_an_items_drop_panics() {
  let drops: [Arc<AtomicUsize>; 3] = Default::default();
  let ring = Ring::<Bomb, ()>::new(4, false).unwrap();
  for (index, count) in drops.iter().enumerate() {
    let bomb = Bomb {
      drops: count.clone(),
      panics: index == 1,
    };
    assert!(ring.push(bomb, || ()).is_ok());
  }
  let run = ring.pop_run(most(3)).unwrap();
  let unwound = catch_unwind(AssertUnwindSafe(move || drop(run)));
  assert!(
    unwound.is_err(),
    "the item's panic comes out of the run's drop"
  );
  let dropped: Vec<usize> = drops.iter().map(|count| count.load(SeqCst)).collect();
  assert_eq!(
    dropped,
    [1, 1, 1],
    "a run whose item panicked in its drop drops the rest, once each"
  );
  for position in 0..3 {
    assert_eq!(
      sequence(&ring, position),
      position + 4,
      "a run whose item panicked in its drop left a cell claimed"
    );
  }
}

/// One walk of random pushes, pops and runs over a ring and a `VecDeque`, which answer alike,
/// ordinals and stamps included. A run is sometimes dropped before its end: the items it did not
/// hand over go with it, and its cells come back.
fn walk_runs(seed: u64, steps: usize) {
  let mut rng = Rng::new(seed);
  let capacity = 1 + rng.below(6);
  let ring = Ring::<u64, u64>::new(capacity, true).unwrap();
  let mut model: VecDeque<(u64, u64, Option<u64>)> = VecDeque::new();
  let mut next = 0;
  for step in 0..steps {
    let at = (seed, step);
    match rng.below(3) {
      0 => {
        if model.len() < capacity {
          let (item, stamp) = (rng.next(), rng.next());
          assert_eq!(ring.push(item, || stamp), Ok(next), "{at:?}");
          model.push_back((next, item, Some(stamp)));
          next += 1;
        }
      }
      1 => {
        let popped = ring
          .pop()
          .map(|popped| (popped.ordinal, popped.item, popped.stamp));
        assert_eq!(popped, model.pop_front(), "{at:?}");
      }
      _ => {
        let max = 1 + rng.below(capacity + 2);
        let wanted = max.min(model.len());
        match ring.pop_run(most(max)) {
          None => assert_eq!(wanted, 0, "{at:?}: no run of a ring that holds an item"),
          Some(run) => {
            assert_eq!(run.len(), wanted, "{at:?}");
            let read = rng.below(wanted + 1);
            let taken: Vec<(u64, u64, Option<u64>)> = run
              .take(read)
              .map(|popped| (popped.ordinal, popped.item, popped.stamp))
              .collect();
            let expected: Vec<(u64, u64, Option<u64>)> = model.drain(..wanted).collect();
            assert_eq!(taken, expected[..read], "{at:?}");
          }
        }
      }
    }
    assert_eq!(ring.is_empty(), model.is_empty(), "{at:?}");
    assert_eq!(
      ring.committed() - ring.received(),
      model.len() as u64,
      "{at:?}"
    );
  }
}

#[test]
#[cfg_attr(miri, ignore)]
fn runs_and_single_pops_leave_the_same_items() {
  for seed in 0..200 {
    walk_runs(seed, 300);
  }
}

#[test]
fn runs_and_single_pops_leave_the_same_items_one_seed() {
  walk_runs(7, 60);
}

/// `ring_moves_items_between_threads`, with poppers that take runs: every item once, each pusher's
/// items in its order, and each run's ordinals one after another. A popper gives a unit back for
/// each item a run hands over.
#[test]
fn runs_move_items_between_threads() {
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
    .map(|popper| {
      let (ring, room, popped) = (ring.clone(), room.clone(), popped.clone());
      thread::spawn(move || {
        let mut seen = Vec::new();
        while popped.load(SeqCst) < total {
          match ring.pop_run(most(2 + popper)) {
            Some(run) => {
              let mut last: Option<u64> = None;
              for item in run {
                if let Some(last) = last {
                  assert_eq!(
                    item.ordinal,
                    last + 1,
                    "a run's positions follow one another"
                  );
                }
                last = Some(item.ordinal);
                room.fetch_add(1, SeqCst);
                popped.fetch_add(1, SeqCst);
                seen.push((item.ordinal, item.item));
              }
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

/// On real threads: a run of both cells of a ring of two, against a pusher that pushes two more
/// items, each into a cell that the run holds or held. Each push waits for its cell to be read, and
/// the four items arrive once each, in order. Under Miri, a write to a cell before its read is a
/// race that it reports.
#[test]
fn a_run_of_every_cell_against_the_next_lap() {
  let ring = Arc::new(Ring::<Box<u64>, ()>::new(2, false).unwrap());
  ring.push(Box::new(1), || ()).unwrap();
  ring.push(Box::new(2), || ()).unwrap();
  let runner = {
    let ring = ring.clone();
    thread::spawn(move || {
      ring
        .pop_run(most(2))
        .expect("a run of a ring that holds two items answered nothing")
        .map(|popped| (popped.ordinal, *popped.item))
        .collect::<Vec<_>>()
    })
  };
  let pusher = {
    let ring = ring.clone();
    thread::spawn(move || [3, 4].map(|item| ring.push(Box::new(item), || ()).unwrap()))
  };
  assert_eq!(runner.join().unwrap(), [(0, 1), (1, 2)]);
  assert_eq!(pusher.join().unwrap(), [2, 3]);
  let rest: Vec<(u64, u64)> = [ring.pop(), ring.pop()]
    .into_iter()
    .flatten()
    .map(|popped| (popped.ordinal, *popped.item))
    .collect();
  assert_eq!(rest, [(2, 3), (3, 4)]);
  assert!(ring.pop().is_none());
}

/// On a quiescent ring that holds `n` items, `published(max)` reads the smaller of `n` and `max`,
/// for every `max`: as the ring fills, as it empties, and as its positions lap the buffer.
#[test]
fn published_counts_the_published_positions_at_the_head() {
  let ring = Ring::<u32, ()>::new(4, false).unwrap();
  let check = |ring: &Ring<u32, ()>| {
    let held = (ring.committed() - ring.received()) as usize;
    for max in 0..=6 {
      assert_eq!(
        ring.published(max),
        held.min(max),
        "{held} items held, at most {max} asked for"
      );
    }
  };
  check(&ring);
  let mut next = 0;
  for round in 0..24 {
    // Up to 1 + round % 4 items, then down to round % 2: the positions lap the buffer often.
    while ring.committed() - ring.received() < 1 + round % 4 {
      ring.push(next, || ()).unwrap();
      next += 1;
      check(&ring);
    }
    while ring.committed() - ring.received() > round % 2 {
      ring.pop().unwrap();
      check(&ring);
    }
  }
}

/// `freed` reads true once the pop of a position has read its cell, and not before: false for a
/// position never committed, and for one committed and not yet popped; true once it is popped,
/// and still true a lap behind, once the cell holds a later position's item. A position that a
/// run claimed reads freed once the run has handed its item over, and not at the claim.
#[test]
fn freed_reads_the_end_of_a_pop() {
  let ring = Ring::<u32, ()>::new(4, false).unwrap();
  assert_eq!(ring.mask, 3);
  assert!(!ring.freed(0), "a position never committed read freed");
  assert_eq!(ring.push(0, || ()), Ok(0));
  assert!(
    !ring.freed(0),
    "a position committed and not popped read freed"
  );
  assert_eq!(ring.pop().unwrap().item, 0);
  assert!(ring.freed(0), "a popped position did not read freed");
  assert!(!ring.freed(1), "a position never committed read freed");
  // Positions 1 to 4: position 4 lives in the cell of position 0, a lap on.
  for item in 1..=4 {
    assert_eq!(ring.push(item, || ()), Ok(u64::from(item)));
  }
  assert!(ring.freed(0), "a position a lap behind did not read freed");
  assert!(
    !ring.freed(4),
    "a position committed and not popped read freed"
  );
  let mut run = ring.pop_run(most(4)).unwrap();
  assert!(
    !ring.freed(1),
    "a position that a run claimed, and has not read, read freed"
  );
  assert_eq!(run.next().map(|popped| popped.item), Some(1));
  assert!(
    ring.freed(1),
    "a position that a run handed over did not read freed"
  );
  assert!(
    !ring.freed(2),
    "a position that a run claimed, and has not read, read freed"
  );
  assert_eq!(run.map(|popped| popped.item).collect::<Vec<_>>(), [2, 3, 4]);
  assert!(ring.freed(4), "a popped position did not read freed");
  assert!(ring.freed(0), "a position a lap behind did not read freed");
  assert!(!ring.freed(8), "a position never committed read freed");
}
