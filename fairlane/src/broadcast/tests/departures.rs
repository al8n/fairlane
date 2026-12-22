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

/// A departure found by its channel's address is the one a scan finds by its id. Two broadcasts
/// over the same channels take the same steps in a random order, one through each door, and read
/// the same after each. An id that left is refused by both, where its channel has subscribed again
/// too: that one is at the same address under a new id.
#[cfg(not(loom))]
#[test]
fn a_departure_found_by_its_address_is_the_one_a_scan_finds() {
  const CHANNELS: usize = 8;
  let seeds = if cfg!(miri) { 6 } else { 300 };
  for seed in 0..seeds {
    let mut rng = crate::testing::Rng::new(seed);
    let setting = [Departures::All, latest(3), Departures::Discard][(seed % 3) as usize];
    let scanned = Broadcast::<u32>::with_departures(setting);
    let searched = Broadcast::<u32>::with_departures(setting);
    let channels: Vec<_> = (0..CHANNELS)
      .map(|_| bounded::<u32>(cap(1)).unwrap())
      .collect();
    // Every subscription so far: its channel, and its id in each broadcast. The two broadcasts'
    // ids differ, so they are compared by their place here.
    let mut joined: Vec<(usize, SubscriberId, SubscriberId)> = Vec::new();
    // Each channel's subscription that has not left, by its place in `joined`.
    let mut present = [None::<usize>; CHANNELS];

    for step in 0..64 {
      let at = format!("seed {seed}, step {step}");
      // The first steps subscribe every channel.
      let channel = if step < CHANNELS {
        step
      } else {
        rng.below(CHANNELS)
      };
      let tx = &channels[channel].0;
      let address = tx.shared().address();
      if let Some(place) = present[channel].take() {
        let (_, one, other) = joined[place];
        assert_eq!(
          (
            scanned.depart_by_hand(one, || {}),
            searched.depart_at_by_hand(other, address, || {})
          ),
          (Some(()), Some(())),
          "{at}: a present subscriber departs through both doors"
        );
      } else {
        present[channel] = Some(joined.len());
        joined.push((
          channel,
          scanned.subscribe(tx.clone()).unwrap(),
          searched.subscribe(tx.clone()).unwrap(),
        ));
      }
      for (place, &(of, one, other)) in joined.iter().enumerate() {
        if of == channel && present[channel] != Some(place) {
          assert_eq!(
            (
              scanned.depart_by_hand(one, || {}),
              searched.depart_at_by_hand(other, address, || {})
            ),
            (None, None),
            "{at}: an id that left departs through neither door"
          );
        }
      }

      let place_of_one =
        |id: SubscriberId| joined.iter().position(|&(_, one, _)| one == id).unwrap();
      let place_of_other = |id: SubscriberId| {
        joined
          .iter()
          .position(|&(_, _, other)| other == id)
          .unwrap()
      };
      let one: Vec<_> = scanned.order().into_iter().map(place_of_one).collect();
      let other: Vec<_> = searched.order().into_iter().map(place_of_other).collect();
      assert_eq!(one, other, "{at}: the subscribers");
      assert_eq!(
        scanned.departures_held(),
        searched.departures_held(),
        "{at}: the departures' queue"
      );
      // One take now and then, so that the queue also grows past a bound; and at the end, every one.
      let takes = if step == 63 {
        joined.len()
      } else {
        usize::from(rng.one_in(4))
      };
      for _ in 0..takes {
        assert_eq!(
          scanned.take_departed().map(place_of_one),
          searched.take_departed().map(place_of_other),
          "{at}: the oldest departure"
        );
      }
      assert_eq!(
        scanned.missed_departures(),
        searched.missed_departures(),
        "{at}: the departures missed"
      );
    }
  }
}

/// A commit records every subscriber it finds closed, in the list's order, and no other. The permit
/// is taken while all forty are open. Then every one closes, or every second one, and one send
/// takes them out, under a setting that keeps them all and one that keeps the latest three.
#[test]
fn a_commit_records_every_subscriber_it_finds_closed() {
  for (every, bound) in [(1, 1024), (2, 1024), (1, 3), (2, 3)] {
    let (broadcast, subs) = fanout::<u32>(&[1; 40]);
    broadcast.set_departures(latest(bound));
    let (_, waker) = Probe::new();
    let mut reserve = broadcast.reserve(Single);
    let Poll::Ready(Ok(permit)) = poll_with(&mut reserve, &waker) else {
      panic!("every subscriber is open and has room");
    };

    let mut closed = Vec::new();
    let mut open = Vec::new();
    for (place, sub) in subs.into_iter().enumerate() {
      if place % every == 0 {
        drop(sub.rx);
        closed.push(sub.id);
      } else {
        open.push(sub);
      }
    }
    let answer = if open.is_empty() {
      Err(SendError(7))
    } else {
      Ok(())
    };
    assert_eq!(permit.send(7), answer);

    let dropped = closed.len().saturating_sub(bound);
    assert_eq!(broadcast.missed_departures(), dropped as u64);
    for &id in &closed[dropped..] {
      assert_eq!(broadcast.take_departed(), Some(id));
    }
    assert_eq!(broadcast.take_departed(), None);
    let stay: Vec<_> = open.iter().map(|sub| sub.id).collect();
    assert_eq!(
      broadcast.order(),
      stay,
      "the open ones stay, and they alone"
    );
    for sub in &open {
      assert_eq!(take(sub), Some(7));
    }
  }
}
