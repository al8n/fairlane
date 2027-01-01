//! Linearizability: concurrent histories on real threads, each checked for an order of the model's
//! steps that keeps real time and gives every operation its answer. The model keeps no stamp, so the
//! policies are `Strict` and `PassLimit`, whose choice reads none, and a stamped policy that never
//! owes, checked against the model's `Strict`. A choice reads its lanes as one instant
//! (`choice::Cut`), so each choice is one step of the model.

use std::sync::{
  Barrier,
  atomic::{AtomicU64, Ordering::SeqCst},
};

use super::*;
use crate::{
  LaneView, PassLimit, Policy, Quota, Strict,
  model::check::{Answer, Event, Held, Op, linearizable, perform, perform_held},
  testing::{Rng, Three},
};

fn random_op(rng: &mut Rng, item: u64) -> Op<Three> {
  match rng.below(2) {
    0 => Op::Send {
      lane: Three::ALL[rng.below(3)],
      item,
    },
    _ => {
      let mut quota = Quota::up_to(1 + rng.below(3));
      if rng.one_in(3) {
        quota = quota.limit_with(Three::ALL[rng.below(3)], rng.below(2));
      }
      if rng.one_in(3) {
        quota = quota.lanes(..=Three::ALL[rng.below(3)]);
      }
      Op::Recv { quota }
    }
  }
}

/// Three lanes of capacity 1 or 2; lane A express in one shape of three.
fn random_options(rng: &mut Rng) -> Options<Three> {
  let capacity = 1 + rng.below(2);
  let express = rng.one_in(3);
  Options::from_fn(|lane| {
    let options = LaneOptions::new(cap(capacity));
    if lane == Three::A {
      options.with_express(express)
    } else {
      options
    }
  })
}

/// Two passes: the limit of both the channel's `PassLimit` and the model's.
fn two_passes() -> PassLimit<Three> {
  PassLimit::new(core::num::NonZeroU32::MIN.saturating_add(1))
}

/// A policy that needs stamps, of one byte, and never owes: it chooses as `Strict` does, and its
/// lanes look ahead.
struct Stamped;

impl Policy<Three> for Stamped {
  type Stamp = u8;

  fn stamp(&self) -> u8 {
    0
  }

  fn owed(&self, _: &LaneView<Three, u8>) -> Option<Three> {
    None
  }
}

/// A history of three threads, three operations each, on a channel under `policy`, checked against
/// the model under `model`.
fn history<Y: Policy<Three>, M: Policy<Three, Stamp = ()>>(
  seed: u64,
  options: &Options<Three>,
  policy: Y,
  model: &M,
) {
  let mut rng = Rng::new(seed);
  let threads: Vec<Vec<Op<Three>>> = (0..3_u64)
    .map(|thread| {
      (0..3_u64)
        .map(|step| random_op(&mut rng, thread * 10 + step + 1))
        .collect()
    })
    .collect();
  let (tx, rx) = channel_with::<u64, Three, Y>(options.clone(), policy).unwrap();
  let clock = AtomicU64::new(0);
  let start = Barrier::new(threads.len());
  let events: Vec<Event<Three>> = std::thread::scope(|scope| {
    let handles: Vec<_> = threads
      .iter()
      .map(|ops| {
        let (tx, rx, clock, start) = (&tx, &rx, &clock, &start);
        scope.spawn(move || {
          start.wait();
          ops
            .iter()
            .map(|op| {
              let call = clock.fetch_add(1, SeqCst);
              let answer = perform(tx, rx, op);
              let ret = clock.fetch_add(1, SeqCst);
              Event {
                call,
                ret,
                op: op.clone(),
                answer,
              }
            })
            .collect::<Vec<_>>()
        })
      })
      .collect();
    handles
      .into_iter()
      .flat_map(|handle| handle.join().unwrap())
      .collect()
  });
  assert!(
    linearizable(options, model, &events),
    "seed {seed}: no order of the model explains {events:#?}"
  );
}

#[test]
#[cfg_attr(miri, ignore)]
fn x2_histories_are_linearizable() {
  for seed in 0..400 {
    let mut rng = Rng::new(seed ^ 0x5eed);
    let options = random_options(&mut rng);
    if rng.one_in(2) {
      history(seed, &options, Strict, &Strict);
    } else {
      history(seed, &options, two_passes(), &two_passes());
    }
  }
}

/// The histories of `x2_histories_are_linearizable`, on lanes that look ahead.
#[test]
#[cfg_attr(miri, ignore)]
fn x2_stamped_histories_are_linearizable() {
  for seed in 0..400 {
    let options = random_options(&mut Rng::new(seed ^ 0x5eed));
    history(seed, &options, Stamped, &Strict);
  }
}

/// One of today's two operations, or one of the four on what the thread holds.
fn random_op_with_holds(rng: &mut Rng, thread: usize, item: u64) -> Op<Three> {
  let lane = Three::ALL[rng.below(3)];
  match rng.below(6) {
    0 | 1 => random_op(rng, item),
    2 => Op::TryReserve { thread, lane },
    3 => Op::SendPermit { thread, item },
    4 => Op::DropHeld { thread },
    _ => Op::Reserve { thread, lane },
  }
}

/// A history of three threads, four operations each, where a thread keeps what it holds between
/// its operations: a permit, or a reserve that waits. The channel is under `policy`, and the model
/// under `model`.
fn history_with_holds<Y: Policy<Three>, M: Policy<Three, Stamp = ()>>(
  seed: u64,
  options: &Options<Three>,
  policy: Y,
  model: &M,
) {
  let mut rng = Rng::new(seed);
  let threads: Vec<Vec<Op<Three>>> = (0..3_usize)
    .map(|thread| {
      (0..4_u64)
        .map(|step| random_op_with_holds(&mut rng, thread, thread as u64 * 10 + step + 1))
        .collect()
    })
    .collect();
  let (tx, rx) = channel_with::<u64, Three, Y>(options.clone(), policy).unwrap();
  let clock = AtomicU64::new(0);
  let start = Barrier::new(threads.len());
  let end = Barrier::new(threads.len());
  let events: Vec<Event<Three>> = std::thread::scope(|scope| {
    let handles: Vec<_> = threads
      .iter()
      .map(|ops| {
        let (tx, rx, clock, start, end) = (&tx, &rx, &clock, &start, &end);
        scope.spawn(move || {
          start.wait();
          let mut held = Held::Nothing;
          let events = ops
            .iter()
            .map(|op| {
              let call = clock.fetch_add(1, SeqCst);
              let answer = perform_held(tx, rx, op, &mut held);
              let ret = clock.fetch_add(1, SeqCst);
              Event {
                call,
                ret,
                op: op.clone(),
                answer,
              }
            })
            .collect::<Vec<_>>();
          // Let go only once every thread has finished: a reserve dropped now passes a grant on,
          // and no operation of the history records that step.
          end.wait();
          drop(held);
          events
        })
      })
      .collect();
    handles
      .into_iter()
      .flat_map(|handle| handle.join().unwrap())
      .collect()
  });
  assert!(
    linearizable(options, model, &events),
    "seed {seed}: no order of the model explains {events:#?}"
  );
}

#[test]
#[cfg_attr(miri, ignore)]
fn x2_histories_with_permits_and_waits_are_linearizable() {
  for seed in 0..300 {
    let mut rng = Rng::new(seed ^ 0x401d);
    let options = random_options(&mut rng);
    if rng.one_in(2) {
      history_with_holds(seed, &options, Strict, &Strict);
    } else {
      history_with_holds(seed, &options, two_passes(), &two_passes());
    }
  }
}

/// The histories of `x2_histories_with_permits_and_waits_are_linearizable`, on lanes that look
/// ahead.
#[test]
#[cfg_attr(miri, ignore)]
fn x2_stamped_histories_with_permits_and_waits_are_linearizable() {
  for seed in 0..300 {
    let options = random_options(&mut Rng::new(seed ^ 0x401d));
    history_with_holds(seed, &options, Stamped, &Strict);
  }
}

/// Two concurrent phases separated by a barrier where `ManualClock` advances past `Elapsed`'s
/// `max_wait`, so items left queued in phase 0 are overdue in phase 1 and `Elapsed::owed` drives
/// real choices.
#[cfg(feature = "test-util")]
fn history_elapsed(seed: u64, options: &Options<Three>) {
  use core::time::Duration;

  use crate::{Clock, Elapsed, ManualClock, Moment, model::check::linearizable_stamped};

  let mut rng = Rng::new(seed);
  let phases: Vec<[Vec<Op<Three>>; 2]> = (0..3_u64)
    .map(|thread| {
      [
        (0..2_u64)
          .map(|step| random_op(&mut rng, thread * 10 + step + 1))
          .collect(),
        (0..2_u64)
          .map(|step| random_op(&mut rng, thread * 10 + step + 3))
          .collect(),
      ]
    })
    .collect();
  let clock = ManualClock::new();
  let max_wait = Duration::from_millis(5);
  let step = Duration::from_millis(6);
  let policy = Elapsed::<Three, _>::with_clock(max_wait, clock.clone());
  let model = Elapsed::<Three, _>::with_clock(max_wait, clock.clone());
  let (tx, rx) = channel_with::<u64, Three, _>(options.clone(), policy).unwrap();
  let order = AtomicU64::new(0);
  let start = Barrier::new(phases.len());
  let advance = Barrier::new(phases.len());
  let resumed = Barrier::new(phases.len());
  let (events, stamps): (Vec<Event<Three>>, Vec<Moment>) = std::thread::scope(|scope| {
    let handles: Vec<_> = phases
      .iter()
      .map(|ops| {
        let (tx, rx, order, clock, start, advance, resumed) =
          (&tx, &rx, &order, &clock, &start, &advance, &resumed);
        scope.spawn(move || {
          start.wait();
          let t0 = clock.now();
          let mut out = Vec::with_capacity(4);
          for op in &ops[0] {
            let call = order.fetch_add(1, SeqCst);
            let answer = perform(tx, rx, op);
            let ret = order.fetch_add(1, SeqCst);
            out.push((
              Event {
                call,
                ret,
                op: op.clone(),
                answer,
              },
              t0,
            ));
          }
          if advance.wait().is_leader() {
            clock.advance(step);
          }
          resumed.wait();
          let t1 = clock.now();
          for op in &ops[1] {
            let call = order.fetch_add(1, SeqCst);
            let answer = perform(tx, rx, op);
            let ret = order.fetch_add(1, SeqCst);
            out.push((
              Event {
                call,
                ret,
                op: op.clone(),
                answer,
              },
              t1,
            ));
          }
          out
        })
      })
      .collect();
    handles
      .into_iter()
      .flat_map(|handle| handle.join().unwrap())
      .unzip()
  });
  assert!(
    linearizable_stamped(options, &model, &events, &stamps),
    "seed {seed}: no order of the model explains {events:#?}"
  );
}

/// [`history_elapsed`] with permits and waiting reserves carried across the clock step.
#[cfg(feature = "test-util")]
fn history_elapsed_with_holds(seed: u64, options: &Options<Three>) {
  use core::time::Duration;

  use crate::{Clock, Elapsed, ManualClock, Moment, model::check::linearizable_stamped};

  let mut rng = Rng::new(seed);
  let phases: Vec<[Vec<Op<Three>>; 2]> = (0..3_usize)
    .map(|thread| {
      [
        (0..2_u64)
          .map(|step| random_op_with_holds(&mut rng, thread, thread as u64 * 10 + step + 1))
          .collect(),
        (0..2_u64)
          .map(|step| random_op_with_holds(&mut rng, thread, thread as u64 * 10 + step + 3))
          .collect(),
      ]
    })
    .collect();
  let clock = ManualClock::new();
  let max_wait = Duration::from_millis(5);
  let step = Duration::from_millis(6);
  let policy = Elapsed::<Three, _>::with_clock(max_wait, clock.clone());
  let model = Elapsed::<Three, _>::with_clock(max_wait, clock.clone());
  let (tx, rx) = channel_with::<u64, Three, _>(options.clone(), policy).unwrap();
  let order = AtomicU64::new(0);
  let start = Barrier::new(phases.len());
  let advance = Barrier::new(phases.len());
  let resumed = Barrier::new(phases.len());
  let end = Barrier::new(phases.len());
  let (events, stamps): (Vec<Event<Three>>, Vec<Moment>) = std::thread::scope(|scope| {
    let handles: Vec<_> = phases
      .iter()
      .map(|ops| {
        let (tx, rx, order, clock, start, advance, resumed, end) =
          (&tx, &rx, &order, &clock, &start, &advance, &resumed, &end);
        scope.spawn(move || {
          start.wait();
          let mut held = Held::Nothing;
          let t0 = clock.now();
          let mut out = Vec::with_capacity(4);
          for op in &ops[0] {
            let call = order.fetch_add(1, SeqCst);
            let answer = perform_held(tx, rx, op, &mut held);
            let ret = order.fetch_add(1, SeqCst);
            out.push((
              Event {
                call,
                ret,
                op: op.clone(),
                answer,
              },
              t0,
            ));
          }
          if advance.wait().is_leader() {
            clock.advance(step);
          }
          resumed.wait();
          let t1 = clock.now();
          for op in &ops[1] {
            let call = order.fetch_add(1, SeqCst);
            let answer = perform_held(tx, rx, op, &mut held);
            let ret = order.fetch_add(1, SeqCst);
            out.push((
              Event {
                call,
                ret,
                op: op.clone(),
                answer,
              },
              t1,
            ));
          }
          end.wait();
          drop(held);
          out
        })
      })
      .collect();
    handles
      .into_iter()
      .flat_map(|handle| handle.join().unwrap())
      .unzip()
  });
  assert!(
    linearizable_stamped(options, &model, &events, &stamps),
    "seed {seed}: no order of the model explains {events:#?}"
  );
}

#[cfg(feature = "test-util")]
#[test]
#[cfg_attr(miri, ignore)]
fn x2_elapsed_histories_are_linearizable() {
  for seed in 0..300 {
    let options = random_options(&mut Rng::new(seed ^ 0xe1a5));
    history_elapsed(seed, &options);
  }
}

#[cfg(feature = "test-util")]
#[test]
#[cfg_attr(miri, ignore)]
fn x2_elapsed_histories_with_permits_and_waits_are_linearizable() {
  for seed in 0..200 {
    let options = random_options(&mut Rng::new(seed ^ 0xe1a5));
    history_elapsed_with_holds(seed, &options);
  }
}

/// A history whose operations each return before the next is called.
fn one_after_another(ops: Vec<(Op<Three>, Answer<Three>)>) -> Vec<Event<Three>> {
  ops
    .into_iter()
    .zip(0_u64..)
    .map(|((op, answer), at)| Event {
      call: 2 * at,
      ret: 2 * at + 1,
      op,
      answer,
    })
    .collect()
}

/// Two sends fill lane B, of capacity 2; a reserve waits; two receives take an item each, and the
/// first one's room is the waiting reserve's, the second's free. So a `try_reserve` after them, on
/// another thread, has room.
fn grant_then_free(last: Answer<Three>) -> Vec<(Op<Three>, Answer<Three>)> {
  vec![
    (
      Op::Send {
        lane: Three::B,
        item: 1,
      },
      Answer::Sent,
    ),
    (
      Op::Send {
        lane: Three::B,
        item: 2,
      },
      Answer::Sent,
    ),
    (
      Op::Reserve {
        thread: 0,
        lane: Three::B,
      },
      Answer::Waiting,
    ),
    (
      Op::Recv {
        quota: Quota::up_to(1),
      },
      Answer::Took(vec![(Three::B, 0, 1)]),
    ),
    (
      Op::Recv {
        quota: Quota::up_to(1),
      },
      Answer::Took(vec![(Three::B, 1, 2)]),
    ),
    (
      Op::TryReserve {
        thread: 1,
        lane: Three::B,
      },
      last,
    ),
  ]
}

/// The proof that the checker can refuse a history with a reserve that waits: a `try_reserve`
/// that answers `Full` where a free unit stands is explained by no order.
#[test]
fn the_checker_refuses_a_full_that_no_order_explains() {
  let options = Options::from_fn(|_| LaneOptions::new(cap(2)));
  let history = one_after_another(grant_then_free(Answer::Full));
  assert!(
    !linearizable(&options, &Strict, &history),
    "the checker explained a `Full` that no order explains"
  );
}

/// The same history with the `try_reserve` answering `Kept`, and the waiting reserve polled again,
/// holding the unit its grant gave it: explained.
#[test]
fn the_checker_accepts_a_grant_that_another_call_made() {
  let options = Options::from_fn(|_| LaneOptions::new(cap(2)));
  let mut ops = grant_then_free(Answer::Kept);
  ops.push((
    Op::Reserve {
      thread: 0,
      lane: Three::B,
    },
    Answer::Kept,
  ));
  let history = one_after_another(ops);
  assert!(
    linearizable(&options, &Strict, &history),
    "no order of the model explains {history:#?}"
  );
}

/// A send fills lane B, of capacity 1. A reserve's first poll overlaps everything after it, and
/// waits. Inside it, a receive overlaps a `try_reserve` that keeps its permit, that permit's drop,
/// and a second `try_reserve` that answers `Full`. Explained: the receive's room comes back before
/// the first `try_reserve`, the reserve begins to wait while that permit is out, and the permit's
/// drop grants it, so the second finds the lane full.
#[test]
fn the_checker_accepts_a_give_before_a_refusal() {
  let options = Options::from_fn(|_| LaneOptions::new(cap(1)));
  let event = |call: u64, ret: u64, op: Op<Three>, answer: Answer<Three>| Event {
    call,
    ret,
    op,
    answer,
  };
  let history = vec![
    event(
      0,
      1,
      Op::Send {
        lane: Three::B,
        item: 1,
      },
      Answer::Sent,
    ),
    event(
      2,
      13,
      Op::Reserve {
        thread: 0,
        lane: Three::B,
      },
      Answer::Waiting,
    ),
    event(
      3,
      12,
      Op::Recv {
        quota: Quota::up_to(1),
      },
      Answer::Took(vec![(Three::B, 0, 1)]),
    ),
    event(
      4,
      5,
      Op::TryReserve {
        thread: 1,
        lane: Three::B,
      },
      Answer::Kept,
    ),
    event(6, 7, Op::DropHeld { thread: 1 }, Answer::Dropped),
    event(
      8,
      9,
      Op::TryReserve {
        thread: 1,
        lane: Three::B,
      },
      Answer::Full,
    ),
  ];
  assert!(
    linearizable(&options, &Strict, &history),
    "no order of the model explains {history:#?}"
  );
}

/// Lane B, of capacity 2, holds two items, and a reserve waits. A batch of two, called at 6, takes
/// both, and returns at `batch_returns`. On another thread a receive, from 7 to 8, takes nothing;
/// then a `try_reserve`, from 10 to 11, answers `Full`.
fn a_full_beside_a_batch(batch_returns: u64) -> Vec<Event<Three>> {
  let event = |call: u64, ret: u64, op: Op<Three>, answer: Answer<Three>| Event {
    call,
    ret,
    op,
    answer,
  };
  vec![
    event(
      0,
      1,
      Op::Send {
        lane: Three::B,
        item: 1,
      },
      Answer::Sent,
    ),
    event(
      2,
      3,
      Op::Send {
        lane: Three::B,
        item: 2,
      },
      Answer::Sent,
    ),
    event(
      4,
      5,
      Op::Reserve {
        thread: 0,
        lane: Three::B,
      },
      Answer::Waiting,
    ),
    event(
      6,
      batch_returns,
      Op::Recv {
        quota: Quota::up_to(2),
      },
      Answer::Took(vec![(Three::B, 0, 1), (Three::B, 1, 2)]),
    ),
    event(
      7,
      8,
      Op::Recv {
        quota: Quota::up_to(1),
      },
      Answer::Nothing,
    ),
    event(
      10,
      11,
      Op::TryReserve {
        thread: 1,
        lane: Three::B,
      },
      Answer::Full,
    ),
  ]
}

/// [`a_full_beside_a_batch`], the batch returning after the `try_reserve`: explained. The batch's
/// two choices and the choice that closes its run; the empty receive's choice; the refusal, with
/// the reserve in line; and only then the batch's two gives, the first to the waiting reserve and
/// the second free.
#[test]
fn the_checker_accepts_a_full_while_a_batch_owes_its_room() {
  let options = Options::from_fn(|_| LaneOptions::new(cap(2)));
  let history = a_full_beside_a_batch(12);
  assert!(
    linearizable(&options, &Strict, &history),
    "no order of the model explains {history:#?}"
  );
}

/// [`a_full_beside_a_batch`], the batch returning before the `try_reserve` is called: no order
/// explains it. Both of the batch's gives come before the refusal: the first grants the waiting
/// reserve, and the second leaves a unit free beside an empty line.
#[test]
fn the_checker_refuses_a_full_after_the_batch_returned() {
  let options = Options::from_fn(|_| LaneOptions::new(cap(2)));
  let history = a_full_beside_a_batch(9);
  assert!(
    !linearizable(&options, &Strict, &history),
    "the checker explained a `Full` after the batch gave its room back: {history:#?}"
  );
}
