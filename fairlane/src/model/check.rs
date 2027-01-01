//! The linearizability checker: whether the model's steps can explain a concurrent history.
//!
//! A history is a list of operations, each with the instant it was called and the instant it
//! returned, read from one counter that every thread increments. It is linearizable where some
//! order of the model's steps keeps real time and gives every operation the answer it got:
//!
//! - a `try_send` is a reserve step, which ends it where it reads `Full`, and then a commit step;
//! - a `try_recv_many` is a run of choices, each taking one item for the batch so far, closed by
//!   one choice that takes nothing. No other receive's choice falls inside a run. Each item's
//!   room comes back by a step of its own, after its choice and before the receive returns: the
//!   channel gives room back with the item's pop, and grants it to a waiting reserve before the
//!   receive returns, so no instant of that grant is fixed at the pop, and a unit beyond the
//!   reserves that wait is free only from that grant on;
//! - an operation on what its thread holds is one step: a `try_reserve` whose permit the thread
//!   keeps, the send or the drop of what it holds, and a reserve that waits, polled once and polled
//!   again. The search keeps what each thread holds in the model, beside the model;
//! - every step of an operation lies between its call and its return, and an operation that
//!   returned before another was called has placed all of its steps before that one's first.
//!
//! A close is not an operation here: it closes lane after lane, and its laws are checked by the
//! loom close models (`mc1` to `mc4`) and the unit laws.

use core::{
  future::Future,
  hash::Hash,
  mem,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::collections::HashSet;

use crate::{
  error::{TryReserveError, TrySendError},
  lane::Lane,
  options::Options,
  permit::Permit,
  policy::Policy,
  quota::Quota,
  receiver::{Receiver, RecvManyError},
  sender::{Reserve, Sender},
};

use super::{Batch, Choice, Model, PermitId, Reserved, WaiterId};

/// One operation of a history. The last four act on what their thread holds, and name it.
#[derive(Debug, Clone)]
pub(crate) enum Op<L: Lane> {
  Send {
    lane: L,
    item: u64,
  },
  Recv {
    quota: Quota<L>,
  },
  /// A `try_reserve` whose permit the thread keeps: where it holds nothing.
  TryReserve {
    thread: usize,
    lane: L,
  },
  /// The send of the permit the thread holds.
  SendPermit {
    thread: usize,
    item: u64,
  },
  /// The drop of what the thread holds: a permit, or a reserve that waits.
  DropHeld {
    thread: usize,
  },
  /// A reserve that waits: made and polled once, by hand, where the thread holds nothing; polled
  /// again where it holds one that waits.
  Reserve {
    thread: usize,
    lane: L,
  },
}

impl<L: Lane> Op<L> {
  /// The thread whose holding the operation acts on: none for a send or a receive.
  fn thread(&self) -> Option<usize> {
    match self {
      Self::Send { .. } | Self::Recv { .. } => None,
      Self::TryReserve { thread, .. }
      | Self::SendPermit { thread, .. }
      | Self::DropHeld { thread }
      | Self::Reserve { thread, .. } => Some(*thread),
    }
  }
}

/// What it answered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Answer<L> {
  Sent,
  Full,
  Closed,
  /// Each item as (lane, ordinal, item).
  Took(Vec<(L, u64, u64)>),
  Nothing,
  Ended,
  EmptyQuota,
  /// A permit that the thread now holds: a `try_reserve`'s, or a reserve's poll's.
  Kept,
  /// The permit the thread held, dropped.
  Dropped,
  /// The reserve that waited, dropped: it left its line.
  Left,
  /// A reserve's poll found no room yet: the thread holds the reserve.
  Waiting,
  /// The thread held nothing the operation acts on, or held what it cannot act beside: it did
  /// nothing.
  Skipped,
}

#[derive(Debug, Clone)]
pub(crate) struct Event<L: Lane> {
  pub(crate) call: u64,
  pub(crate) ret: u64,
  pub(crate) op: Op<L>,
  pub(crate) answer: Answer<L>,
}

/// How far one operation has come through its steps.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Progress {
  /// No step placed.
  Start,
  /// A `try_send` whose reserve took room: its commit is next.
  Reserved(PermitId),
  /// A receive's run: `taken` items chosen into `batch`; `closed` once the choice that took
  /// nothing is placed; `given`, one bit per item whose room is back.
  Run {
    taken: usize,
    batch: Batch,
    closed: bool,
    given: u32,
  },
  Done,
}

/// What a thread holds in the model between its operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Hold {
  Nothing,
  Permit(PermitId),
  Waiter(WaiterId),
}

/// The search's state: the model, every operation's progress, the receive whose run is open, and
/// what each thread holds in the model.
#[derive(Clone, PartialEq, Eq, Hash)]
struct State<L: Lane, S> {
  model: Model<u64, L, S>,
  progress: Vec<Progress>,
  open: Option<usize>,
  held: Vec<Hold>,
}

/// Whether `history` is linearizable against a fresh model of `options` under `policy`.
pub(crate) fn linearizable<L: Lane + Hash, Y: Policy<L, Stamp = ()>>(
  options: &Options<L>,
  policy: &Y,
  history: &[Event<L>],
) -> bool {
  let stamps = vec![(); history.len()];
  check_stamped(options, policy, history, &stamps)
}

/// Whether `history`, whose operations each ran at the corresponding stamp in `stamps`, is
/// linearizable against a fresh model of `options` under `policy`.
#[cfg(feature = "test-util")]
pub(crate) fn linearizable_stamped<L: Lane + Hash, Y: Policy<L>>(
  options: &Options<L>,
  policy: &Y,
  history: &[Event<L>],
  stamps: &[Y::Stamp],
) -> bool
where
  Y::Stamp: Eq + Hash,
{
  assert_eq!(history.len(), stamps.len());
  check_stamped(options, policy, history, stamps)
}

fn check_stamped<L: Lane + Hash, Y: Policy<L>>(
  options: &Options<L>,
  policy: &Y,
  history: &[Event<L>],
  stamps: &[Y::Stamp],
) -> bool
where
  Y::Stamp: Eq + Hash,
{
  let threads = history
    .iter()
    .filter_map(|event| event.op.thread())
    .max()
    .map_or(0, |last| last + 1);
  let state = State {
    model: Model::new(options),
    progress: vec![Progress::Start; history.len()],
    open: None,
    held: vec![Hold::Nothing; threads],
  };
  let mut refuted = HashSet::new();
  search(state, policy, history, stamps, &mut refuted)
}

fn search<L: Lane + Hash, Y: Policy<L>>(
  state: State<L, Y::Stamp>,
  policy: &Y,
  history: &[Event<L>],
  stamps: &[Y::Stamp],
  refuted: &mut HashSet<State<L, Y::Stamp>>,
) -> bool
where
  Y::Stamp: Eq + Hash,
{
  if state
    .progress
    .iter()
    .all(|progress| *progress == Progress::Done)
  {
    return true;
  }
  if refuted.contains(&state) {
    return false;
  }
  for at in 0..history.len() {
    if state.progress[at] == Progress::Done {
      continue;
    }
    // Real time: every operation that returned before this one was called is done.
    let ready = (0..history.len()).all(|other| {
      state.progress[other] == Progress::Done || history[other].ret > history[at].call
    });
    if !ready {
      continue;
    }
    for next in steps(&state, at, policy, &history[at], stamps[at]) {
      if search(next, policy, history, stamps, refuted) {
        return true;
      }
    }
  }
  refuted.insert(state);
  false
}

/// Every state that one step of operation `at` can lead to, where that step answers as the
/// history says.
fn steps<L: Lane + Hash, Y: Policy<L>>(
  state: &State<L, Y::Stamp>,
  at: usize,
  policy: &Y,
  event: &Event<L>,
  stamp: Y::Stamp,
) -> Vec<State<L, Y::Stamp>> {
  let mut next = Vec::new();
  let with = |model: Model<u64, L, Y::Stamp>, progress: Progress, open: Option<usize>| {
    let mut after = state.clone();
    after.model = model;
    after.progress[at] = progress;
    after.open = open;
    after
  };
  // The one step of an operation on what `thread` holds, which leaves it holding `hold`.
  let done = |model: Model<u64, L, Y::Stamp>, thread: usize, hold: Hold| {
    let mut after = state.clone();
    after.model = model;
    after.progress[at] = Progress::Done;
    after.held[thread] = hold;
    after
  };
  match (&event.op, state.progress[at]) {
    (Op::Send { lane, .. }, Progress::Start) => {
      let mut model = state.model.clone();
      match (model.try_reserve(*lane), &event.answer) {
        (Ok(permit), Answer::Sent | Answer::Closed) => {
          next.push(with(model, Progress::Reserved(permit), state.open));
        }
        (Err(TryReserveError::Full), Answer::Full)
        | (Err(TryReserveError::Closed), Answer::Closed) => {
          next.push(with(model, Progress::Done, state.open));
        }
        _ => {}
      }
    }
    (Op::Send { item, .. }, Progress::Reserved(permit)) => {
      let mut model = state.model.clone();
      let sent = model.send(permit, *item, stamp).is_ok();
      if sent == (event.answer == Answer::Sent) {
        next.push(with(model, Progress::Done, state.open));
      }
    }
    (Op::Recv { quota }, Progress::Start) if !quota.admits_any() => {
      if event.answer == Answer::EmptyQuota {
        next.push(with(state.model.clone(), Progress::Done, state.open));
      }
    }
    (Op::Recv { quota }, progress) => {
      let (taken, batch, closed, given) = match progress {
        Progress::Start => (0, Batch::new(quota), false, 0),
        Progress::Run {
          taken,
          batch,
          closed,
          given,
        } => (taken, batch, closed, given),
        Progress::Reserved(_) | Progress::Done => return next,
      };
      let expected: &[(L, u64, u64)] = match &event.answer {
        Answer::Took(items) => items,
        Answer::Nothing | Answer::Ended => &[],
        _ => return next,
      };
      // The next choice, where the run is not closed and no other run is open.
      if !closed && state.open.is_none_or(|open| open == at) {
        let mut model = state.model.clone();
        let mut batch = batch;
        match model.choose_held(quota, stamp, policy, &mut batch) {
          Choice::Took(item) => {
            if expected.get(taken) == Some(&(item.lane, item.ordinal, item.item)) {
              let run = Progress::Run {
                taken: taken + 1,
                batch,
                closed: false,
                given,
              };
              next.push(with(model, run, Some(at)));
            }
          }
          Choice::Stopped | Choice::Nothing => {
            let answers = match &event.answer {
              Answer::Took(_) => true,
              Answer::Nothing => !model.ended(quota),
              Answer::Ended => model.ended(quota),
              _ => false,
            };
            if taken == expected.len() && answers {
              let run = Progress::Run {
                taken,
                batch,
                closed: true,
                given,
              };
              next.push(with(model, settle(run, expected.len()), None));
            }
          }
        }
      }
      // A room given back, for any item chosen whose room is still held.
      for item in 0..taken {
        if given & (1 << item) == 0 {
          let mut model = state.model.clone();
          model.give(expected[item].0);
          let run = Progress::Run {
            taken,
            batch,
            closed,
            given: given | (1 << item),
          };
          next.push(with(model, settle(run, expected.len()), state.open));
        }
      }
    }
    // A send's run cannot be; a done operation has no step.
    (Op::Send { .. }, Progress::Run { .. } | Progress::Done) => {}
    (Op::TryReserve { thread, lane }, Progress::Start) => match state.held[*thread] {
      Hold::Nothing => {
        let mut model = state.model.clone();
        match (model.try_reserve(*lane), &event.answer) {
          (Ok(permit), Answer::Kept) => next.push(done(model, *thread, Hold::Permit(permit))),
          (Err(TryReserveError::Full), Answer::Full)
          | (Err(TryReserveError::Closed), Answer::Closed) => {
            next.push(done(model, *thread, Hold::Nothing));
          }
          _ => {}
        }
      }
      hold => {
        if event.answer == Answer::Skipped {
          next.push(done(state.model.clone(), *thread, hold));
        }
      }
    },
    (Op::SendPermit { thread, item }, Progress::Start) => match state.held[*thread] {
      Hold::Permit(permit) => {
        let mut model = state.model.clone();
        let answer = match model.send(permit, *item, stamp) {
          Ok(_) => Answer::Sent,
          Err(_) => Answer::Closed,
        };
        if event.answer == answer {
          next.push(done(model, *thread, Hold::Nothing));
        }
      }
      hold => {
        if event.answer == Answer::Skipped {
          next.push(done(state.model.clone(), *thread, hold));
        }
      }
    },
    (Op::DropHeld { thread }, Progress::Start) => {
      let mut model = state.model.clone();
      let answer = match state.held[*thread] {
        Hold::Permit(permit) => {
          model.drop_permit(permit);
          Answer::Dropped
        }
        Hold::Waiter(waiter) => {
          model.leave(waiter);
          Answer::Left
        }
        Hold::Nothing => Answer::Skipped,
      };
      if event.answer == answer {
        next.push(done(model, *thread, Hold::Nothing));
      }
    }
    (Op::Reserve { thread, lane }, Progress::Start) => {
      let mut model = state.model.clone();
      let (answer, hold) = match state.held[*thread] {
        Hold::Nothing => match model.reserve(*lane) {
          Reserved::Granted(permit) => (Answer::Kept, Hold::Permit(permit)),
          Reserved::Waiting(waiter) => (Answer::Waiting, Hold::Waiter(waiter)),
          Reserved::Closed => (Answer::Closed, Hold::Nothing),
        },
        Hold::Waiter(waiter) => match model.verdict(waiter) {
          Some(Ok(permit)) => (Answer::Kept, Hold::Permit(permit)),
          None => (Answer::Waiting, Hold::Waiter(waiter)),
          Some(Err(_)) => (Answer::Closed, Hold::Nothing),
        },
        hold @ Hold::Permit(_) => (Answer::Skipped, hold),
      };
      if event.answer == answer {
        next.push(done(model, *thread, hold));
      }
    }
    // One step each: a done operation has no other.
    (
      Op::TryReserve { .. } | Op::SendPermit { .. } | Op::DropHeld { .. } | Op::Reserve { .. },
      Progress::Reserved(_) | Progress::Run { .. } | Progress::Done,
    ) => {}
  }
  next
}

/// A run that is closed with every room back is done.
fn settle(progress: Progress, items: usize) -> Progress {
  match progress {
    Progress::Run {
      closed: true,
      given,
      ..
    } if given.count_ones() as usize == items => Progress::Done,
    progress => progress,
  }
}

/// What one thread of a history holds between its operations on the channel: nothing, a permit,
/// or a reserve that waits.
pub(crate) enum Held<'a, L: Lane, Y: Policy<L>> {
  Nothing,
  Permit(Permit<'a, u64, L, Y>),
  Waiting(Reserve<'a, u64, L, Y>),
}

/// The channel's answer to `op`, from a thread that holds `held`: the operations on what a thread
/// holds act on it, and the others are [`perform`]'s.
pub(crate) fn perform_held<'a, L: Lane, Y: Policy<L>>(
  tx: &'a Sender<u64, L, Y>,
  rx: &Receiver<u64, L, Y>,
  op: &Op<L>,
  held: &mut Held<'a, L, Y>,
) -> Answer<L> {
  match (op, mem::replace(held, Held::Nothing)) {
    (Op::Send { .. } | Op::Recv { .. }, kept) => {
      *held = kept;
      perform(tx, rx, op)
    }
    (Op::TryReserve { lane, .. }, Held::Nothing) => match tx.try_reserve(*lane) {
      Ok(permit) => {
        *held = Held::Permit(permit);
        Answer::Kept
      }
      Err(TryReserveError::Full) => Answer::Full,
      Err(TryReserveError::Closed) => Answer::Closed,
    },
    (Op::SendPermit { item, .. }, Held::Permit(permit)) => match permit.send(*item) {
      Ok(()) => Answer::Sent,
      Err(_) => Answer::Closed,
    },
    (Op::DropHeld { .. }, Held::Permit(permit)) => {
      drop(permit);
      Answer::Dropped
    }
    (Op::DropHeld { .. }, Held::Waiting(reserve)) => {
      drop(reserve);
      Answer::Left
    }
    (Op::Reserve { lane, .. }, Held::Nothing) => poll_reserve(tx.reserve(*lane), held),
    (Op::Reserve { .. }, Held::Waiting(reserve)) => poll_reserve(reserve, held),
    (_, kept) => {
      *held = kept;
      Answer::Skipped
    }
  }
}

/// Polls `reserve` once, by hand, under a waker that does nothing, and leaves `held` holding what
/// it answered: its permit, or the reserve that still waits.
fn poll_reserve<'a, L: Lane, Y: Policy<L>>(
  mut reserve: Reserve<'a, u64, L, Y>,
  held: &mut Held<'a, L, Y>,
) -> Answer<L> {
  match Pin::new(&mut reserve).poll(&mut Context::from_waker(Waker::noop())) {
    Poll::Ready(Ok(permit)) => {
      *held = Held::Permit(permit);
      Answer::Kept
    }
    Poll::Ready(Err(_)) => Answer::Closed,
    Poll::Pending => {
      *held = Held::Waiting(reserve);
      Answer::Waiting
    }
  }
}

/// The channel's answer to `op`: a send or a receive. An operation on what a thread holds is
/// [`perform_held`]'s, and answers `Skipped` here.
pub(crate) fn perform<L: Lane, Y: Policy<L>>(
  tx: &Sender<u64, L, Y>,
  rx: &Receiver<u64, L, Y>,
  op: &Op<L>,
) -> Answer<L> {
  match op {
    Op::Send { lane, item } => match tx.try_send(*lane, *item) {
      Ok(()) => Answer::Sent,
      Err(TrySendError::Full(_)) => Answer::Full,
      Err(TrySendError::Closed(_)) => Answer::Closed,
    },
    Op::Recv { quota } => {
      let mut batch = Vec::new();
      match rx.try_recv_many(&mut batch, quota) {
        Ok(0) => Answer::Nothing,
        Ok(_) => Answer::Took(
          batch
            .into_iter()
            .map(|received| (received.lane(), received.ordinal(), received.into_item()))
            .collect(),
        ),
        Err(RecvManyError::Ended) => Answer::Ended,
        Err(RecvManyError::EmptyQuota) => Answer::EmptyQuota,
      }
    }
    Op::TryReserve { .. } | Op::SendPermit { .. } | Op::DropHeld { .. } | Op::Reserve { .. } => {
      Answer::Skipped
    }
  }
}
