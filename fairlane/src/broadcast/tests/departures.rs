//! Laws of the departures a broadcast keeps, as the caller sets them.

use super::*;
use crate::broadcast::Departures;

fn latest(n: usize) -> Departures {
  Departures::Latest(NonZeroUsize::new(n).unwrap())
}

/// Makes `count` departures, each by a `try_reserve` that meets a subscriber closed. Answers their
/// ids, oldest first.
fn depart(broadcast: &Broadcast<u32>, count: usize) -> Vec<SubscriberId> {
  (0..count)
    .map(|_| {
      let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
      let id = broadcast.subscribe(tx).unwrap();
      assert!(rx.close());
      drop(broadcast.try_reserve(Single));
      id
    })
    .collect()
}

/// A new broadcast keeps the latest 1024 departures. Each setting reads back as it was given, but
/// `Latest(usize::MAX)` as `All`.
#[test]
fn a_new_broadcast_keeps_the_latest_1024() {
  assert_eq!(Broadcast::<u32>::new().departures(), latest(1024));
  for setting in [Departures::All, latest(2), Departures::Discard] {
    assert_eq!(
      Broadcast::<u32>::with_departures(setting).departures(),
      setting,
      "`with_departures` reads back"
    );
    let broadcast = Broadcast::<u32>::new();
    broadcast.set_departures(setting);
    assert_eq!(
      broadcast.departures(),
      setting,
      "`set_departures` reads back"
    );
  }
  let broadcast = Broadcast::<u32>::new();
  broadcast.set_departures(latest(usize::MAX));
  assert_eq!(broadcast.departures(), Departures::All);
}

/// A departure past the bound drops the oldest name, and counts it.
#[test]
fn a_departure_past_the_bound_drops_the_oldest_name() {
  let broadcast = Broadcast::<u32>::with_departures(latest(2));
  let ids = depart(&broadcast, 3);
  assert_eq!(
    broadcast.missed_departures(),
    1,
    "the departure past the bound dropped one name, and counted it"
  );
  assert_eq!(broadcast.take_departed(), Some(ids[1]));
  assert_eq!(broadcast.take_departed(), Some(ids[2]));
  assert_eq!(broadcast.take_departed(), None);
}

/// The departures' room does not grow with the departures nobody takes: under `Latest(8)`, it reads
/// the same after 64 departures as after 1,024, and the queue never holds more than 8 names.
#[cfg(not(loom))]
#[test]
fn the_departures_room_does_not_grow_with_departures_untaken() {
  let broadcast = Broadcast::<u32>::with_departures(latest(8));
  let _stays = join(&broadcast, 1);
  let mut room = 0;
  for count in 1..=1024 {
    depart(&broadcast, 1);
    let (held, now) = broadcast.departures_held();
    assert!(
      held <= 8,
      "the queue held {held} names after {count} departures"
    );
    if count == 64 {
      room = now;
    }
  }
  assert_eq!(
    broadcast.departures_held().1,
    room,
    "the room grew between 64 departures and 1,024"
  );
}

/// A take trims to a smaller bound. `set_departures` drops nothing by itself; the next take drops
/// the oldest, counts them, and answers the first one left.
#[test]
fn a_take_trims_to_a_smaller_bound() {
  let broadcast = Broadcast::<u32>::with_departures(Departures::All);
  let ids = depart(&broadcast, 5);
  broadcast.set_departures(latest(2));
  assert_eq!(
    broadcast.missed_departures(),
    0,
    "`set_departures` trimmed by itself"
  );
  assert_eq!(broadcast.take_departed(), Some(ids[3]));
  assert_eq!(broadcast.missed_departures(), 3);
  assert_eq!(broadcast.take_departed(), Some(ids[4]));
  assert_eq!(broadcast.take_departed(), None);
}

/// `Discard` keeps no name, and counts each.
#[test]
fn discard_keeps_no_name_and_counts_each() {
  let broadcast = Broadcast::<u32>::with_departures(Departures::Discard);
  depart(&broadcast, 3);
  assert_eq!(broadcast.take_departed(), None);
  assert_eq!(
    broadcast.missed_departures(),
    3,
    "each departure under `Discard` is counted"
  );
}

/// A departure under `Discard` drops the names an earlier setting kept, and counts them with its
/// own. Then `take_departed` answers `None` beside a held lock, from its count alone.
#[cfg(not(loom))]
#[cfg_attr(miri, ignore = "real threads and a timeout")]
#[test]
fn a_departure_under_discard_drops_the_names_an_earlier_setting_kept() {
  let broadcast = Broadcast::<u32>::with_departures(Departures::All);
  depart(&broadcast, 3);
  broadcast.set_departures(Departures::Discard);
  assert_eq!(
    broadcast.missed_departures(),
    0,
    "`set_departures` trimmed by itself"
  );
  depart(&broadcast, 1);
  assert_eq!(
    broadcast.missed_departures(),
    4,
    "a departure under `Discard` dropped the names an earlier setting kept, and counted them"
  );
  let (beside, taken) =
    crate::testing::beside_a_held_lock(&broadcast, || broadcast.take_departed());
  assert!(
    beside,
    "a take with no name to take waited for the fan-out's lock"
  );
  assert_eq!(taken, None);
}

/// `All` keeps every name, in order.
#[test]
fn all_keeps_every_name() {
  let broadcast = Broadcast::<u32>::with_departures(Departures::All);
  let ids = depart(&broadcast, 40);
  for id in ids {
    assert_eq!(broadcast.take_departed(), Some(id));
  }
  assert_eq!(broadcast.take_departed(), None);
  assert_eq!(broadcast.missed_departures(), 0);
}

/// A trim lowers the count that answers `None`: after a take under `Discard` dropped every name, a
/// second take answers `None` beside a held lock.
#[cfg(not(loom))]
#[cfg_attr(miri, ignore = "real threads and a timeout")]
#[test]
fn a_trim_lowers_the_count_that_answers_none() {
  let broadcast = Broadcast::<u32>::new();
  depart(&broadcast, 3);
  broadcast.set_departures(Departures::Discard);
  assert_eq!(broadcast.take_departed(), None);
  assert_eq!(broadcast.missed_departures(), 3);
  let (beside, taken) =
    crate::testing::beside_a_held_lock(&broadcast, || broadcast.take_departed());
  assert!(
    beside,
    "a take whose names a trim had dropped waited for the fan-out's lock"
  );
  assert_eq!(taken, None);
}
