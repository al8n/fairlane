use core::num::NonZeroU32;

use super::*;
use crate::{
  policy::{PassLimit, Strict},
  testing::{Three, Wide},
};

/// A policy that always names the same lane, in the view or not.
struct Names(Three);

impl Policy<Three> for Names {
  type Stamp = ();

  fn stamp(&self) {}

  fn owed(&self, _: &LaneView<Three, ()>) -> Option<Three> {
    Some(self.0)
  }
}

fn view(lanes: &[Three]) -> LaneView<Three, ()> {
  lanes.iter().fold(LaneView::new(()), |view, &lane| {
    view.with_lane(lane, 1, Some(()), 0)
  })
}

#[test]
fn choose_takes_the_first_lane_unless_one_is_owed() {
  assert_eq!(
    choose(&view(&[Three::B, Three::C]), &Strict),
    Some(Three::B)
  );
  assert_eq!(
    choose(&view(&[Three::B, Three::C]), &Names(Three::C)),
    Some(Three::C)
  );
}

#[test]
fn choose_ignores_an_owed_lane_outside_the_view() {
  assert_eq!(
    choose(&view(&[Three::B, Three::C]), &Names(Three::A)),
    Some(Three::B)
  );
}

#[test]
fn choose_finds_nothing_in_an_empty_view() {
  assert_eq!(choose(&view(&[]), &Names(Three::A)), None);
}

#[test]
fn count_resets_the_served_lane() {
  let mut passed = PerLane::<u64, Three>::from_fn(|_| 5);
  count(&mut passed, Three::B, &view(&[Three::A, Three::B]));
  assert_eq!(passed.as_slice(), &[6, 0, 5]);
}

#[test]
fn count_touches_only_the_view() {
  let mut passed = PerLane::<u64, Three>::default();
  count(&mut passed, Three::A, &view(&[Three::A, Three::C]));
  assert_eq!(*passed.get(Three::B), 0);
  assert_eq!(*passed.get(Three::C), 1);
}

#[test]
fn count_passes_u32_max_and_saturates_at_u64_max() {
  let mut passed = PerLane::<u64, Three>::from_fn(|_| u64::from(u32::MAX));
  *passed.get_mut(Three::C) = u64::MAX;
  count(
    &mut passed,
    Three::A,
    &view(&[Three::A, Three::B, Three::C]),
  );
  assert_eq!(
    passed.as_slice(),
    &[0, u64::from(u32::MAX) + 1, u64::MAX],
    "a count goes past `u32::MAX`, and stops at `u64::MAX`"
  );
}

/// A lane at a limit of `u32::MAX` is served once it is passed over one more time than that, ahead
/// of lanes that are only at their own limits: the excess is compared in full, and the count does
/// not stop at the limit.
#[test]
fn choose_and_count_serve_a_lane_at_a_limit_of_u32_max() {
  let policy =
    PassLimit::<Three>::new(NonZeroU32::MIN).with_lane(Three::C, NonZeroU32::new(u32::MAX));
  let mut passed = PerLane::<u64, Three>::default();
  *passed.get_mut(Three::C) = u64::from(u32::MAX) - 1;
  let mut served = Vec::new();
  for _ in 0..4 {
    let view = [Three::A, Three::B, Three::C]
      .iter()
      .fold(LaneView::new(()), |view, &lane| {
        view.with_lane(lane, 1, Some(()), *passed.get(lane))
      });
    let lane = choose(&view, &policy).unwrap();
    count(&mut passed, lane, &view);
    served.push(lane);
  }
  assert_eq!(
    served,
    [Three::A, Three::B, Three::C, Three::A],
    "C reaches its limit at the second choice with no excess, and is owed longest at the third"
  );
}

/// With two lanes always waiting and a limit `f` on the second, the second lane is passed over
/// exactly `f` times between two of its own.
#[test]
fn choose_and_count_serve_a_limited_lane_every_f_plus_one() {
  let f = 3;
  let policy = PassLimit::<Three>::new(NonZeroU32::new(f).unwrap()).with_lane(Three::A, None);
  let mut passed = PerLane::<u64, Three>::default();
  let mut served = Vec::new();
  for _ in 0..12 {
    let view = [Three::A, Three::B]
      .iter()
      .fold(LaneView::new(()), |view, &lane| {
        view.with_lane(lane, 1, Some(()), *passed.get(lane))
      });
    let lane = choose(&view, &policy).unwrap();
    count(&mut passed, lane, &view);
    served.push(lane);
  }
  let positions: Vec<usize> = served
    .iter()
    .enumerate()
    .filter(|(_, lane)| **lane == Three::B)
    .map(|(at, _)| at)
    .collect();
  assert_eq!(positions, [3, 7, 11]);
}

#[test]
fn fits_holds_a_batch_to_its_limit() {
  assert!(fits(0, 32, usize::MAX));
  assert!(fits(31, 32, usize::MAX));
  assert!(!fits(32, 32, usize::MAX));
  assert!(!fits(0, 0, usize::MAX));
}

/// A batch that holds one batch item may not take an interactive item whose limit is one.
#[test]
fn fits_stops_at_x4s_shape() {
  // The quota's limit is 32, and the batch lane's limit is 32: the effective limit stays 32.
  let held = 1;
  let limit = 32;
  assert!(!fits(held, limit, 1));
  assert!(fits(0, 32, 1));
}

/// Seed 198 of `x2_histories_are_linearizable`, on the reading alone. Lane B holds an item and C
/// is read empty; then C and A come to hold one, in that order, and A is read holding it. No
/// instant had A's item without C's, so C is read again, alone, and is in the cut.
#[test]
fn a_cut_reads_again_a_lane_read_empty_before_one_found_holding() {
  let mut held = [false, true, false];
  let mut reads = 0;
  let cut = Cut::<Three>::read(
    |_| true,
    |index| {
      // After the first read, which is lane C's.
      if reads == 1 {
        held[Three::C.index()] = true;
        held[Three::A.index()] = true;
      }
      reads += 1;
      held[index]
    },
  );
  for lane in Three::ALL {
    assert!(
      cut.holds(lane.index()),
      "{lane:?} held an item with the others"
    );
  }
  assert_eq!(reads, 4, "one pass over the three lanes, and lane C again");
}

/// Every run of distinct lanes of `empty`, the run of none included: the orders in which lanes can
/// come to hold an item between two reads.
fn runs(empty: &[usize]) -> Vec<Vec<usize>> {
  let mut all = vec![Vec::new()];
  for (at, &lane) in empty.iter().enumerate() {
    let mut rest = empty.to_vec();
    rest.remove(at);
    for mut run in runs(&rest) {
      run.insert(0, lane);
      all.push(run);
    }
  }
  all
}

/// Replays [`Cut::read`] over lanes that hold what `start` says, where the lanes of `script[r]`
/// come to hold an item, one after another, just before read number `r`. Where the reading asks
/// for a read the script does not cover, the schedule goes on every way it can: each run of gains
/// before that read is tried in turn. At a schedule's end, the cut must be a state the lanes
/// passed through during the reading. `most` keeps the most reads one schedule took.
fn explore<L: Lane>(
  admits: &[bool],
  start: &[bool],
  script: &mut Vec<Vec<usize>>,
  most: &mut usize,
) {
  let mut held = start.to_vec();
  // Every state the lanes passed through, the start first.
  let mut states = vec![held.clone()];
  let mut found = vec![false; held.len()];
  let mut reads = 0;
  // The lanes' state at the first read the script does not cover.
  let mut uncovered: Option<Vec<bool>> = None;
  let cut = Cut::<L>::read(
    |index| admits[index],
    |index| {
      assert!(admits[index], "a lane the quota does not admit was read");
      assert!(!found[index], "a lane found holding an item was read again");
      match script.get(reads) {
        Some(gains) => {
          for &lane in gains {
            held[lane] = true;
            states.push(held.clone());
          }
        }
        None if uncovered.is_none() => uncovered = Some(held.clone()),
        None => {}
      }
      reads += 1;
      found[index] = held[index];
      held[index]
    },
  );
  if let Some(at) = uncovered {
    let empty: Vec<usize> = (0..at.len())
      .filter(|&lane| admits[lane] && !at[lane])
      .collect();
    for run in runs(&empty) {
      script.push(run);
      explore::<L>(admits, start, script, most);
      script.pop();
    }
    return;
  }
  *most = (*most).max(reads);
  let instant = states
    .iter()
    .any(|state| (0..state.len()).all(|lane| cut.holds(lane) == (state[lane] && admits[lane])));
  assert!(
    instant,
    "admitted {admits:?}, holding {start:?} at the start, gains {script:?}: the cut is no state \
     the lanes passed through"
  );
}

/// [`explore`], for every set of `L`'s lanes a quota can admit, from every start.
fn explore_every_quota<L: Lane>() {
  let count = lane_count::<L>();
  let lanes_of =
    |set: u32| -> Vec<bool> { (0..count).map(|lane| (set >> lane) & 1 == 1).collect() };
  for admitted in 0..(1_u32 << count) {
    let admits = lanes_of(admitted);
    let lanes = admits.iter().filter(|&&lane| lane).count();
    let mut most = 0;
    // Any of the admitted lanes may hold an item before the reading begins.
    for holding in (0..(1_u32 << count)).filter(|holding| (holding & !admitted) == 0) {
      explore::<L>(&admits, &lanes_of(holding), &mut Vec::new(), &mut most);
    }
    assert!(most <= lanes * (lanes + 1) / 2, "{admits:?}: {most} reads");
    assert!(
      lanes < 2 || most > lanes,
      "{admits:?}: no schedule made the reading read a lane again"
    );
  }
}

/// Whatever the senders do during a reading, the cut is the lanes' state at one instant of it:
/// every quota, every start, and every order of gains before every read. A lane found holding is
/// never read again, and `k` admitted lanes take `k(k + 1) / 2` reads at most.
#[test]
fn a_cut_is_one_instant_under_every_schedule() {
  explore_every_quota::<Three>();
  // A fourth lane lets a reading be torn three times running. Left out under Miri, which has
  // nothing to find here: the reading is safe code, and the schedules are many.
  if !cfg!(miri) {
    explore_every_quota::<Wide<4>>();
  }
}

/// Where no reading can be torn, each admitted lane is read once: with nothing queued, with every
/// lane holding an item, and with the lanes that hold one all below the empty one.
#[test]
fn a_cut_reads_each_lane_once_where_no_reading_is_torn() {
  for held in [[false; 3], [true; 3], [false, true, true]] {
    let mut reads = 0;
    let cut = Cut::<Three>::read(
      |_| true,
      |index| {
        reads += 1;
        held[index]
      },
    );
    assert_eq!(reads, 3, "{held:?}");
    for (index, holds) in held.iter().enumerate() {
      assert_eq!(cut.holds(index), *holds, "{held:?}");
    }
  }
}
