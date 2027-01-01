//! A multi-producer stress test for `Broadcast` on real threads, with no timing assertion. Four
//! producers send across two lanes through seven subscribers that come and go, crossing
//! `SLOTS_INLINE` in both directions: every subscriber sees gapless ordinals per lane and each
//! producer's items in order per lane, and steady subscribers receive every item once.

use std::collections::BTreeMap;

use super::*;
use crate::{broadcast::TrySendError, park::park_on};

/// Two lanes, neither express.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Two {
  High,
  Low,
}

impl Two {
  const ALL: [Self; 2] = [Self::High, Self::Low];
}

impl Lane for Two {
  type N = typenum::U2;

  fn index(self) -> usize {
    self as usize
  }

  fn from_index(index: usize) -> Option<Self> {
    Self::ALL.get(index).copied()
  }

  fn as_str(self) -> &'static str {
    match self {
      Self::High => "high",
      Self::Low => "low",
    }
  }
}

#[test]
fn stress_broadcast_every_subscriber_keeps_order() {
  const PRODUCERS: u64 = 4;
  const SUBSCRIBERS: usize = 7;
  let per_producer: u64 = if cfg!(miri) { 8 } else { 1_000 };

  let broadcast = Broadcast::<u64, Two, Strict>::new();
  let mut subs: Vec<Sub<u64, Two, Strict>> = (0..SUBSCRIBERS)
    .map(|_| {
      let options = Options::<Two>::from_fn(|_| LaneOptions::new(cap(4)));
      let (tx, rx) = channel_with::<u64, Two, Strict>(options, Strict).unwrap();
      let id = broadcast.subscribe(tx.clone()).unwrap();
      Sub { id, tx, rx }
    })
    .collect();
  // Sort in the fan-out's address order: subs[0] (lowest) and subs[6] (highest, sitting in heap
  // slots whenever 6 or 7 subscribers are present) stay subscribed throughout, while subs[1..6]
  // come and go.
  in_order(&broadcast, &mut subs);

  let mut receivers = Vec::with_capacity(SUBSCRIBERS);
  let mut churning = Vec::with_capacity(SUBSCRIBERS - 2);
  for (at, sub) in subs.into_iter().enumerate() {
    receivers.push((at, sub.rx));
    if at > 0 && at < SUBSCRIBERS - 1 {
      churning.push((sub.tx, Some(sub.id)));
    }
  }

  let item = |producer: u64, sequence: u64| (producer << 32) | sequence;
  let lane_of = |sequence: u64| {
    if sequence.is_multiple_of(2) {
      Two::High
    } else {
      Two::Low
    }
  };
  let producers_done = AtomicBool::new(false);

  type SubscriberLog = (usize, Vec<(Two, u64, u64)>);

  let collected: Vec<SubscriberLog> = std::thread::scope(|scope| {
    let drainer_handles: Vec<_> = receivers
      .into_iter()
      .map(|(at, rx)| {
        scope.spawn(move || {
          let mut got = Vec::new();
          while let Ok(received) = rx.recv_blocking() {
            got.push((received.lane(), received.ordinal(), received.into_item()));
          }
          (at, got)
        })
      })
      .collect();

    let churn_broadcast = broadcast.clone();
    let done_ref = &producers_done;
    let churner = scope.spawn(move || {
      let mut cursor = 0_usize;
      let mut removing = true;
      let mut active = churning.len();
      while !done_ref.load(SeqCst) {
        let (tx, slot) = &mut churning[cursor];
        if removing {
          if let Some(id) = slot.take() {
            assert!(churn_broadcast.unsubscribe(id));
            active -= 1;
          }
          if active <= 2 {
            removing = false;
          }
        } else {
          if slot.is_none() {
            *slot = Some(churn_broadcast.subscribe(tx.clone()).unwrap());
            active += 1;
          }
          if active == churning.len() {
            removing = true;
          }
        }
        cursor = (cursor + 1) % churning.len();
        std::thread::yield_now();
      }
      drop(churning);
      drop(churn_broadcast);
    });

    let producer_handles: Vec<_> = (0..PRODUCERS)
      .map(|producer| {
        let broadcast = broadcast.clone();
        scope.spawn(move || {
          for sequence in 0..per_producer {
            let lane = lane_of(sequence);
            let value = item(producer, sequence);
            match producer {
              0 => park_on(broadcast.send(lane, value)).unwrap(),
              1 => broadcast.send_blocking(lane, value).unwrap(),
              2 => {
                let mut value = value;
                loop {
                  match broadcast.try_send(lane, value) {
                    Ok(()) => break,
                    Err(TrySendError::Full(back)) => {
                      value = back;
                      std::thread::yield_now();
                    }
                    Err(TrySendError::NoSubscribers(_)) => {
                      panic!("steady subscribers never leave")
                    }
                  }
                }
              }
              _ => broadcast
                .reserve_blocking(lane)
                .unwrap()
                .send(value)
                .unwrap(),
            }
          }
        })
      })
      .collect();

    for handle in producer_handles {
      handle.join().unwrap();
    }
    producers_done.store(true, SeqCst);
    churner.join().unwrap();
    drop(broadcast);

    drainer_handles
      .into_iter()
      .map(|handle| handle.join().unwrap())
      .collect()
  });

  for (at, got) in collected {
    let steady = at == 0 || at == SUBSCRIBERS - 1;
    if steady {
      assert_eq!(
        got.len() as u64,
        PRODUCERS * per_producer,
        "steady subscriber {at}: every item, once"
      );
    }
    let mut by_lane: BTreeMap<usize, Vec<(u64, u64)>> = BTreeMap::new();
    for (lane, ordinal, value) in got {
      by_lane
        .entry(lane.index())
        .or_default()
        .push((ordinal, value));
    }
    for (lane, mut items) in by_lane {
      items.sort_unstable();
      for (pos, (ordinal, _)) in items.iter().enumerate() {
        assert_eq!(
          *ordinal, pos as u64,
          "subscriber {at}, lane {lane}: ordinals with no gap"
        );
      }
      for producer in 0..PRODUCERS {
        let order: Vec<u64> = items
          .iter()
          .filter(|(_, value)| value >> 32 == producer)
          .map(|(_, value)| value & 0xffff_ffff)
          .collect();
        assert!(
          order.windows(2).all(|pair| pair[0] < pair[1]),
          "subscriber {at}, lane {lane}: producer {producer}'s items out of order"
        );
        if steady {
          assert_eq!(
            order.len() as u64,
            per_producer / 2,
            "steady subscriber {at}, lane {lane}: every item of producer {producer}"
          );
        }
      }
    }
  }
}
