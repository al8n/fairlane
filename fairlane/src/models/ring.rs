use core::num::NonZeroUsize;

use loom::{
  sync::{
    Arc,
    atomic::{AtomicUsize, Ordering::SeqCst},
  },
  thread,
};

use super::model;
use crate::ring::{LAST, Refused, Ring};

/// A run of up to two positions.
const TWO: NonZeroUsize = NonZeroUsize::new(2).unwrap();

/// Two pushers, each with a permit, and one popper, on a ring of two cells. Both items are popped
/// once, each with the ordinal its push answered.
#[test]
fn mk1_two_pushers_one_popper() {
  model(|| {
    let ring = Arc::new(Ring::<u32, ()>::new(2, false).unwrap());
    let pushers: Vec<_> = [10, 20]
      .into_iter()
      .map(|item| {
        let ring = ring.clone();
        thread::spawn(move || (item, ring.push(item, || ()).unwrap()))
      })
      .collect();
    let popper = {
      let ring = ring.clone();
      thread::spawn(move || {
        let mut popped = Vec::new();
        while popped.len() < 2 {
          match ring.pop() {
            Some(item) => popped.push((item.item, item.ordinal)),
            None => thread::yield_now(),
          }
        }
        popped
      })
    };
    let mut pushed: Vec<(u32, u64)> = pushers.into_iter().map(|h| h.join().unwrap()).collect();
    let mut popped = popper.join().unwrap();
    pushed.sort_unstable();
    popped.sort_unstable();
    assert_eq!(popped, pushed);
    let mut ordinals: Vec<u64> = popped.iter().map(|(_, ordinal)| *ordinal).collect();
    ordinals.sort_unstable();
    assert_eq!(ordinals, [0, 1]);
    assert!(ring.pop().is_none());
  });
}

/// A pop against a push that has moved the tail and not yet filled its cell. Where the popper saw
/// the ring not empty, the pop waits and returns the item.
#[test]
fn mk2_a_pop_waits_for_a_claimed_cell() {
  model(|| {
    let ring = Arc::new(Ring::<u32, ()>::new(1, false).unwrap());
    let pusher = {
      let ring = ring.clone();
      thread::spawn(move || ring.push(7, || ()).unwrap())
    };
    let popper = {
      let ring = ring.clone();
      thread::spawn(move || {
        let seen = !ring.is_empty();
        (seen, ring.pop().map(|item| item.item))
      })
    };
    pusher.join().unwrap();
    let (seen, popped) = popper.join().unwrap();
    if seen {
      assert_eq!(
        popped,
        Some(7),
        "a pop beside a committed item returned nothing"
      );
    }
  });
}

/// Two pushes that hold no room, into a ring of capacity one, against a popper: the cells alone keep
/// each push and pop apart, and each item is popped once. With one cell, the second push would read
/// the first item's published sequence as its own free one and write while the popper reads.
#[test]
fn mk4_a_ring_of_one_needs_no_room_to_be_sound() {
  model(|| {
    let ring = Arc::new(Ring::<u32, ()>::new(1, false).unwrap());
    let pushers: Vec<_> = [10, 20]
      .into_iter()
      .map(|item| {
        let ring = ring.clone();
        thread::spawn(move || ring.push(item, || ()).unwrap())
      })
      .collect();
    let popper = {
      let ring = ring.clone();
      thread::spawn(move || {
        let mut popped = Vec::new();
        while popped.len() < 2 {
          match ring.pop() {
            Some(item) => popped.push(item.item),
            None => thread::yield_now(),
          }
        }
        popped
      })
    };
    for pusher in pushers {
      pusher.join().unwrap();
    }
    let mut popped = popper.join().unwrap();
    popped.sort_unstable();
    assert_eq!(popped, [10, 20]);
  });
}

/// The next lap: two poppers, capacity 2, three items. The third is pushed on room a popper gave
/// back, into a cell a slower popper of the previous lap may still be reading.
#[test]
fn mk3_a_push_of_the_next_lap_waits_for_a_slow_popper() {
  model(|| {
    let ring = Arc::new(Ring::<u32, ()>::new(2, false).unwrap());
    ring.push(1, || ()).unwrap();
    ring.push(2, || ()).unwrap();
    let room = Arc::new(AtomicUsize::new(0));
    let poppers: Vec<_> = (0..2)
      .map(|_| {
        let (ring, room) = (ring.clone(), room.clone());
        thread::spawn(move || {
          let item = ring.pop().unwrap().item;
          room.fetch_add(1, SeqCst);
          item
        })
      })
      .collect();
    let pusher = {
      let (ring, room) = (ring.clone(), room.clone());
      thread::spawn(move || {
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
        ring.push(3, || ()).unwrap()
      })
    };
    let mut items: Vec<u32> = poppers.into_iter().map(|h| h.join().unwrap()).collect();
    assert_eq!(pusher.join().unwrap(), 2);
    items.push(ring.pop().unwrap().item);
    items.sort_unstable();
    assert_eq!(items, [1, 2, 3]);
  });
}

/// Two pushers race for a ring's last position: one commits there, the other finds every position
/// spent and gets its item back. Neither marks the ring: its lane closes it, sealing its room
/// first. The committed item is popped with its ordinal.
#[test]
fn mk5_the_last_position_is_committed_once() {
  model(|| {
    let mut ring = Ring::<u32, ()>::new(2, false).unwrap();
    ring.skip_to(LAST);
    let ring = Arc::new(ring);
    let pushers: Vec<_> = [1, 2]
      .into_iter()
      .map(|item| {
        let ring = ring.clone();
        thread::spawn(move || ring.push(item, || ()))
      })
      .collect();
    let pushed: Vec<_> = pushers.into_iter().map(|h| h.join().unwrap()).collect();
    let committed: Vec<u64> = pushed
      .iter()
      .filter_map(|p| p.as_ref().ok().copied())
      .collect();
    assert_eq!(committed, [LAST], "one push commits at the last position");
    assert!(
      pushed
        .iter()
        .any(|p| matches!(p, Err(Refused::Exhausted(_)))),
      "the other finds every position spent"
    );
    assert!(
      !ring.is_closed(),
      "a push that finds the positions spent marks nothing"
    );
    assert_eq!(ring.pop().map(|popped| popped.ordinal), Some(LAST));
    assert!(ring.pop().is_none());
    assert!(!ring.is_ended());
  });
}

/// A run beside a push that has claimed its position and not yet published it, on a ring of two
/// cells that holds one item: the run takes the published position before it, and never that one.
/// The pushed item comes by a later run, once, in order. Where the run would read the position that
/// the push has claimed and not published, loom's cell tracking would report the read.
#[test]
fn mk6_a_run_stops_at_a_push_that_has_not_published() {
  model(|| {
    let ring = Arc::new(Ring::<u32, ()>::new(2, false).unwrap());
    ring.push(10, || ()).unwrap();
    let pusher = {
      let ring = ring.clone();
      thread::spawn(move || ring.push(20, || ()).unwrap())
    };
    let runner = {
      let ring = ring.clone();
      thread::spawn(move || {
        let mut held = Vec::new();
        while held.len() < 2 {
          match ring.pop_run(TWO) {
            Some(run) => held.extend(run.map(|popped| (popped.item, popped.ordinal))),
            None => thread::yield_now(),
          }
        }
        held
      })
    };
    assert_eq!(pusher.join().unwrap(), 1);
    let held = runner.join().unwrap();
    assert_eq!(
      held,
      [(10, 0), (20, 1)],
      "a run took an item out of order, or twice"
    );
    assert!(ring.pop().is_none());
  });
}

/// Two runs of up to two, on a ring of four cells that holds four items, then the main thread pops
/// the rest. Right after the two runs are joined, and before any pop, their positions are disjoint:
/// a run owns only what its own compare-and-swap of the head claimed. Each run's positions follow
/// one another, and over the runs and the rest every item is taken once. The items are integers,
/// so a position read twice is a duplicate here, not a double drop.
#[test]
fn mk7_two_runs_take_disjoint_positions() {
  model(|| {
    let ring = Arc::new(Ring::<u64, ()>::new(4, false).unwrap());
    for item in 0..4 {
      assert_eq!(ring.push(item, || ()), Ok(item));
    }
    let runners: Vec<_> = (0..2)
      .map(|_| {
        let ring = ring.clone();
        thread::spawn(move || {
          ring
            .pop_run(TWO)
            .expect("a run of a ring that holds an item answered nothing")
            .map(|popped| popped.ordinal)
            .collect::<Vec<u64>>()
        })
      })
      .collect();
    let runs: Vec<Vec<u64>> = runners.into_iter().map(|h| h.join().unwrap()).collect();
    let mut taken: Vec<u64> = runs.iter().flatten().copied().collect();
    taken.sort_unstable();
    assert!(
      taken.windows(2).all(|pair| pair[0] != pair[1]),
      "an item was taken twice"
    );
    for run in &runs {
      assert!(
        run.windows(2).all(|pair| pair[1] == pair[0] + 1),
        "a run's positions do not follow one another"
      );
    }
    while let Some(popped) = ring.pop() {
      taken.push(popped.ordinal);
    }
    taken.sort_unstable();
    assert_eq!(taken, [0, 1, 2, 3], "an item was never taken");
  });
}

/// `mk2`, for a run: a run of one against a push that has moved the tail and not yet filled its
/// cell. Where the runner saw the ring not empty, the run waits and takes the item.
#[test]
fn mk8_a_run_waits_for_a_claimed_cell() {
  model(|| {
    let ring = Arc::new(Ring::<u32, ()>::new(1, false).unwrap());
    let pusher = {
      let ring = ring.clone();
      thread::spawn(move || ring.push(7, || ()).unwrap())
    };
    let runner = {
      let ring = ring.clone();
      thread::spawn(move || {
        let seen = !ring.is_empty();
        let taken: Vec<u32> = ring
          .pop_run(NonZeroUsize::MIN)
          .map_or_else(Vec::new, |run| run.map(|popped| popped.item).collect());
        (seen, taken)
      })
    };
    pusher.join().unwrap();
    let (seen, taken) = runner.join().unwrap();
    if seen {
      assert_eq!(taken, [7], "a run beside a committed item returned nothing");
    }
  });
}

/// A run of both cells of a ring of two, against a push of the next lap into the first of them:
/// the push waits for that cell's read. Both items arrive once, in order, the push answers the next
/// position, and its item is popped after them. loom's cell tracking is the law here: no schedule
/// writes a cell that its run has not read.
#[test]
fn mk9_a_run_of_every_cell_and_the_next_lap() {
  model(|| {
    let ring = Arc::new(Ring::<u32, ()>::new(2, false).unwrap());
    ring.push(1, || ()).unwrap();
    ring.push(2, || ()).unwrap();
    let runner = {
      let ring = ring.clone();
      thread::spawn(move || {
        ring
          .pop_run(TWO)
          .expect("a run of a ring that holds two items answered nothing")
          .map(|popped| (popped.item, popped.ordinal))
          .collect::<Vec<_>>()
      })
    };
    let pusher = {
      let ring = ring.clone();
      thread::spawn(move || ring.push(3, || ()).unwrap())
    };
    assert_eq!(runner.join().unwrap(), [(1, 0), (2, 1)]);
    assert_eq!(pusher.join().unwrap(), 2);
    assert_eq!(
      ring.pop().map(|popped| (popped.item, popped.ordinal)),
      Some((3, 2))
    );
    assert!(ring.pop().is_none());
  });
}
