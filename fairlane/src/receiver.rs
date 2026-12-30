use core::{
  fmt,
  future::Future,
  mem,
  num::NonZeroUsize,
  pin::Pin,
  task::{Context, Poll, Waker},
  time::Duration,
};
use std::time::Instant;

use hybrid_array::Array;

use crate::{
  arrivals::{Receive, pool},
  channel::Shared,
  choice::{Choice, Cut, choose, fits},
  counters::{self, Event},
  error::{ENDED, Ended, RecvManyTimeoutError, RecvTimeoutError},
  lane::{Lane, PerLane, Single, lane_count},
  park::{Deadline, park_on, park_on_until},
  policy::{DefaultPolicy, LaneView, Policy},
  quota::Quota,
  reentry::{self, Choosing},
  reserves::Pass,
  snapshot::Snapshot,
  sync::{Arc, Mutex, Ordering, Spin, lock},
  until::{Door, Stage, Until, polled_after_answer},
  waiters::Key,
  wake::Wakes,
};

/// The receiving half of a channel. Clones share the channel: each item goes to one receive.
/// The last one dropped closes the channel and lets go of what is queued, on its own thread. It
/// runs the wakes its own close resolves before the destructors of the items it drops; a wake that
/// a concurrent call is delivering, such as another close or a permit dropped unsent, may run
/// later. No destructor may rely on either order: it must not block on anyone who waits on this
/// channel (the crate's documentation, "Wakers, policies and items").
///
/// The last one drops the queued items as a `Vec` does: if an item's destructor panics, the panic
/// unwinds out of the drop, and the rest are still dropped, and their room given back, while it
/// unwinds; a second destructor that panics then aborts the process.
pub struct Receiver<T, L: Lane = Single, Y: Policy<L> = DefaultPolicy<L>> {
  shared: Arc<Shared<T, L, Y>>,
}

/// One item as it left the channel.
pub struct Received<T, L: Lane> {
  item: T,
  lane: L,
  ordinal: u64,
}

impl<T, L: Lane> Received<T, L> {
  /// The item.
  #[inline]
  pub fn item(&self) -> &T {
    &self.item
  }

  /// The lane it was committed to. For a message sent through a routed door, it is the lane the
  /// message named there.
  #[inline]
  pub fn lane(&self) -> L {
    self.lane
  }

  /// Its place among everything ever committed to its lane: 0 for the lane's first item, and no
  /// gap. Order is defined within a lane; across lanes, priority decides.
  ///
  /// A lane takes 2^61 − 1 items in its life, so an ordinal is below that. The send that finds
  /// every one spent closes that lane alone, and gets its item back.
  #[inline]
  pub fn ordinal(&self) -> u64 {
    self.ordinal
  }

  /// The item, by value.
  #[inline]
  pub fn into_item(self) -> T {
    self.item
  }
}

impl<T: fmt::Debug, L: Lane> fmt::Debug for Received<T, L> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("Received")
      .field("item", &self.item)
      .field("lane", &self.lane)
      .field("ordinal", &self.ordinal)
      .finish()
  }
}

/// Why a batched receive took nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RecvManyError {
  /// Every lane the quota admits is closed and empty.
  Ended,
  /// The quota admits no lane: its limit is 0, its range holds no lane, or every lane in its
  /// range has a limit of 0. Refused by name, before any wait.
  EmptyQuota,
}

impl From<Ended> for RecvManyError {
  #[inline]
  fn from(_: Ended) -> Self {
    Self::Ended
  }
}

impl fmt::Display for RecvManyError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Ended => fmt::Display::fmt(&ENDED, f),
      Self::EmptyQuota => f.write_str("the quota admits no lane"),
    }
  }
}

impl core::error::Error for RecvManyError {}

/// What one receive found.
pub(crate) enum Took {
  /// It took this many items, at least one.
  Items(NonZeroUsize),
  /// Nothing now.
  Nothing,
  /// Every lane the quota admits is closed and empty.
  Ended,
}

/// Where a receive puts the items it takes.
///
/// An item leaves its lane only into room the collector has made for it, so that putting it there
/// runs no user code and cannot fail: between the pop and the collector, nothing can drop it.
pub(crate) trait Collector<T, L: Lane> {
  /// Makes room for up to `wanted` more items, before they are taken, and answers for how many it
  /// has room: zero where there is none, and the batch stops there, keeping what it holds. A single
  /// receive's slot has room for one while it is empty; a batch's `Vec` makes room for all, as std
  /// grows it.
  fn room_for(&mut self, wanted: usize) -> usize;

  /// Room for one more.
  fn room(&mut self) -> bool {
    self.room_for(1) == 1
  }

  /// Puts an item into the room [`room_for`](Self::room_for) made.
  fn put(&mut self, received: Received<T, L>);
}

/// A batch's `Vec`, grown as std grows it, for the items that read published: reserving a whole
/// quota up front would reserve for items the batch never takes.
impl<T, L: Lane> Collector<T, L> for Vec<Received<T, L>> {
  fn room_for(&mut self, wanted: usize) -> usize {
    self.reserve(wanted);
    wanted
  }

  fn put(&mut self, received: Received<T, L>) {
    debug_assert!(self.len() < self.capacity(), "room was made first");
    self.push(received);
  }
}

/// A single receive's result.
impl<T, L: Lane> Collector<T, L> for Option<Received<T, L>> {
  fn room_for(&mut self, wanted: usize) -> usize {
    if self.is_none() { wanted.min(1) } else { 0 }
  }

  fn put(&mut self, received: Received<T, L>) {
    *self = Some(received);
  }
}

impl<T, L: Lane, Y: Policy<L>> Shared<T, L, Y> {
  /// One receive under `quota`, without waiting: every item it takes goes to `collector` at once,
  /// before the next choice, so an unwind out of a policy never drops an item that was taken.
  ///
  /// An item's room is back the instant it leaves its lane. The receive owes, for each lane that
  /// gave an item, one load of the lane's count of reserves in line, and a pass where it is not
  /// zero: at its end, on every exit ([`Passes`]). The wakers of the reserves those passes grant go
  /// to `granted`, and do not run here: the caller wakes them once the receive has left its lines
  /// and run the chain, so that a granted waker that blocks for a while holds no notification, and
  /// no chain, from another receiver.
  ///
  /// From its first item on, the receive owes the chain as well: the take sets `taken` there, in
  /// the caller's guard, so that a take that unwinds after it has taken an item is chained by the
  /// guard, before the granted wakers run ([`Unwind`], [`TryUnwind`]).
  pub(crate) fn take(
    &self,
    quota: &Quota<L>,
    collector: &mut impl Collector<T, L>,
    granted: &mut Granted<'_, T, L, Y>,
    taken: &mut bool,
  ) -> Took {
    match self.choice() {
      None => self.take_one_lane(quota, collector, granted, taken),
      Some(choice) => self.take_lanes(choice, quota, collector, granted, taken),
    }
  }

  /// A channel of one lane: no lock, and a batch taken as runs, each a stretch of published
  /// positions claimed in one step.
  ///
  /// - **The destination's room is made first,** for the positions that read published, never for
  ///   the whole quota, and a run is asked for no more than that room: every position it claims
  ///   has its place. No other code runs between a claim and its last read, and a run is read to
  ///   its end. A claim of one position is a pop: a single receive never scans past its own cell.
  /// - **Where a batch ends.** A batch that ends short of its limit has seen its lane empty at an
  ///   instant: it ends on a pop's or a run's `None`, which only the ring's look answers, after its
  ///   loads of the head and then the tail; or, holding nothing, on `is_empty`. Where the next
  ///   position is claimed and not yet published, the claim waits for it, as a pop does; one
  ///   backoff serves the whole batch, so repeated waits back off across items as well as within
  ///   one claim.
  /// - **An empty lane leaves the destination as it was:** a take that holds nothing and finds
  ///   nothing published looks at the lane before it makes any room. That is the only read of the
  ///   tail before a claim.
  fn take_one_lane(
    &self,
    quota: &Quota<L>,
    collector: &mut impl Collector<T, L>,
    granted: &mut Granted<'_, T, L, Y>,
    taken: &mut bool,
  ) -> Took {
    let state = self.lane_at(0);
    let limit = quota.limit().min(quota.limit_at(0));
    // Declared first: the pass the take owes runs on every exit, an unwind out of the collector's
    // room among them, after the last item is in the collector.
    let mut passes = Passes::new(self, granted, taken);
    // One for the whole batch, lent to each claim: consecutive waits behind a sender that has not
    // published yet back off across items as well as within one claim.
    let spin = Spin::new();
    let mut held = 0;
    while held < limit {
      // A hint, on which nothing is decided: how many positions from the head read published.
      let mut ready = state.ring.published(limit - held);
      if ready == 0 {
        if held == 0 && state.ring.is_empty() {
          break;
        }
        // One position is asked for, and its claim decides.
        ready = 1;
      }
      let Some(room) = NonZeroUsize::new(collector.room_for(ready)) else {
        break;
      };
      if room == NonZeroUsize::MIN {
        let Some(popped) = state.ring.pop_with(&spin) else {
          break;
        };
        // The pop moved the head: the item's room is back, and the lane is owed its pass. Then
        // the item to the collector, with nothing between the pop and the collector.
        passes.owe(0);
        collector.put(Received {
          item: popped.item,
          lane: self.name(0),
          ordinal: popped.ordinal,
        });
        held += 1;
      } else {
        let Some(run) = state.ring.pop_run_with(room, &spin) else {
          break;
        };
        // The claim moved the head over every position of the run: their room is back, and the
        // lane is owed its pass. Then each item to the collector, in position order, the run read
        // to its end with nothing else between.
        passes.owe(0);
        for popped in run {
          collector.put(Received {
            item: popped.item,
            lane: self.name(0),
            ordinal: popped.ordinal,
          });
          held += 1;
        }
      }
    }
    match NonZeroUsize::new(held) {
      Some(held) => Took::Items(held),
      None if state.ring.is_ended() => Took::Ended,
      None => Took::Nothing,
    }
  }

  /// A channel of two lanes or more: one receiver chooses at a time, under the choice lock, for a
  /// whole batch. For each item:
  ///
  /// 1. the lanes the quota admits are read as ONE INSTANT ([`Cut`]): LOWEST priority first, and
  ///    again where a lane was found holding an item after another had been read empty, since the
  ///    empty one may hold an item by then. Only the lock's holder pops, so a lane can gain items
  ///    and not lose any: the lanes read as holding are exactly those that held an item at one
  ///    instant of the reading. The policy's view adds how many items each holds, read after
  ///    that instant, and the stamp of its oldest, popped ahead to be read: only where the view
  ///    holds two lanes or more;
  /// 2. the first express lane that holds an item is chosen; else the lane the policy says is owed;
  ///    else the first lane that holds an item;
  /// 3. where taking it would break the chosen lane's limit, the batch STOPS: it never takes
  ///    another lane instead;
  /// 4. a lane that is not express is counted: its passed-over count to zero, and one more for
  ///    every other lane of the view.
  ///
  /// From the pop of an item to its delivery to the collector, no user code runs: its room is
  /// recorded, the counts move by index, and its lane's name comes from the table read at the
  /// construction.
  /// The policy and the `Lane` methods it calls run only before the pop, while every item already
  /// taken is in the collector and every item looked ahead at is in the choice state.
  ///
  /// A batch that holds as many items as its effective limit stops before it reads the lanes
  /// again: no policy call comes after its last item, so a receive of one item makes none after
  /// its take.
  ///
  /// The room of an item taken is back at its take: at its pop, or on a lane that looks ahead, at
  /// the store of `taken`. The passes that room owes run after the lock is let go, even on an
  /// unwind out of the policy, so that no pass runs under the choice lock.
  fn take_lanes(
    &self,
    choice: &Mutex<Choice<T, L, Y::Stamp>>,
    quota: &Quota<L>,
    collector: &mut impl Collector<T, L>,
    granted: &mut Granted<'_, T, L, Y>,
    taken: &mut bool,
  ) -> Took {
    let count = lane_count::<L>();
    // Declared first, so that it is dropped last: unlocked and unmarked.
    let mut passes = Passes::new(self, granted, taken);
    reentry::refuse(self.address(), "received");
    counters::hit(Event::ChoiceLock);
    let mut guard = lock(choice);
    // Dropped first, on every exit, an unwind out of the policy included.
    let _choosing = Choosing::enter(self.address());
    let choice = &mut *guard;
    let mut now: Option<Y::Stamp> = None;
    let mut held = 0;
    let mut limit = quota.limit();
    while held < limit {
      let cut = Cut::<L>::read(
        |index| quota.admits_at(index),
        |index| choice.ahead[index].is_some() || !self.lane_at(index).ring.is_empty(),
      );
      let express = (0..count).find(|&index| cut.holds(index) && self.is_express_at(index));
      // The view: the admitted lanes that hold an item and are not express.
      let in_view = |index: usize| cut.holds(index) && !self.is_express_at(index);
      let chosen = match express {
        Some(index) => index,
        None => {
          let mut lanes = (0..count).filter(|&index| in_view(index));
          let Some(first) = lanes.next() else {
            break;
          };
          if lanes.next().is_none() {
            first
          } else {
            let now = *now.get_or_insert_with(|| {
              counters::hit(Event::RecvNowStamp);
              self.policy().stamp()
            });
            let mut lane_view = LaneView::new(now);
            for index in (0..count).filter(|&index| in_view(index)) {
              let state = self.lane_at(index);
              let ahead = &mut choice.ahead[index];
              if state.fixed.lookahead && ahead.is_none() {
                // The oldest stamp is read from the item itself: pop it ahead. The cut read the
                // ring's tail past its head, and only this lock's holder moves the head, so the
                // pop finds the item, or waits for its publication.
                counters::hit(Event::LookaheadPop);
                *ahead = state.ring.pop();
                debug_assert!(ahead.is_some(), "a lane of the cut holds an item");
              }
              let queued = state
                .ring
                .committed()
                .saturating_sub(state.ring.received())
                .saturating_add(u64::from(ahead.is_some()));
              // A lane in the view holds an item, so it shows an oldest: `now` where nothing is
              // recorded. The lane's flag says so, and not the stamp's size: a stamp of any size
              // may be one that its policy never reads.
              let oldest = if state.fixed.lookahead {
                ahead.as_ref().and_then(|popped| popped.stamp)
              } else {
                Some(now)
              };
              lane_view = lane_view.with_index(
                index,
                usize::try_from(queued).unwrap_or(usize::MAX),
                oldest,
                *choice.passed_over.at(index),
              );
            }
            let owed = choose(&lane_view, self.policy()).map_or(first, Lane::index);
            if owed < count && in_view(owed) {
              owed
            } else {
              first
            }
          }
        }
      };

      let lane_limit = quota.limit_at(chosen);
      // Only the destination's room is made before the item leaves its lane. The pass its room
      // owes runs after the choice lock, and its wakers are kept as std allocates ([`Passes`]).
      if !fits(held, limit, lane_limit) || !collector.room() {
        break;
      }
      let state = self.lane_at(chosen);
      let popped = match choice.ahead[chosen].take() {
        Some(popped) => popped,
        None => match state.ring.pop() {
          Some(popped) => popped,
          None => break,
        },
      };
      if state.fixed.lookahead {
        // Stored whether the item came from the slot or straight from the ring, and only by this
        // lock's holder, in ordinal order: the lane's `received` never goes backward. `SeqCst`: on
        // a lane that looks ahead this store is how the item's room comes back, and one half of
        // the pair whose other half is a reserve's count of itself in line. The pass this room
        // owes loads that count after it, once the lock is let go.
        state.taken.store(popped.ordinal + 1, Ordering::SeqCst);
      }
      passes.owe(chosen);
      held += 1;
      limit = limit.min(lane_limit);
      if express.is_none() {
        let passed_over = choice.passed_over.as_mut_slice();
        for index in (0..count).filter(|&index| index != chosen && in_view(index)) {
          passed_over[index] = passed_over[index].saturating_add(1);
        }
        passed_over[chosen] = 0;
      }
      collector.put(Received {
        item: popped.item,
        lane: self.name(chosen),
        ordinal: popped.ordinal,
      });
    }
    match NonZeroUsize::new(held) {
      Some(held) => Took::Items(held),
      None => {
        let ended = (0..count)
          .filter(|&index| quota.admits_at(index))
          .all(|index| choice.ahead[index].is_none() && self.lane_at(index).ring.is_ended());
        if ended { Took::Ended } else { Took::Nothing }
      }
    }
  }

  /// After a receive that took items: where items are left in a lane the quota admits, one more
  /// waiting receiver of that lane is woken. Every admitted lane is looked at, not only the one
  /// this receive woke on.
  ///
  /// - **What a lane holds is read where no item is in transit.** On a channel of two lanes or
  ///   more, every pop is made under the choice lock, and an item popped ahead stays in the
  ///   lookahead until a choice takes it. Read under that lock, a lane's ring and its lookahead
  ///   together show every item it holds: one moving from the ring into the lookahead cannot look
  ///   like neither. The lock is let go before any waker runs. A channel of one lane has no
  ///   lookahead, and its ring alone shows what it holds.
  /// - **The lock is taken only where a place is queued** on a lane the quota admits: the line's
  ///   count of the receives in it with no notice of that lane, read by the same read as a commit's
  ///   ([`queued`](crate::arrivals::Arrivals::queued)). A receive that holds a lane's notice is
  ///   awake, and chains after its own take. So a chain beside receives that all hold a notice
  ///   takes no choice lock.
  /// - **Every lane's notification is made before any waker runs,** each then under its own
  ///   catch. A waker that panics leaves no other lane's receiver asleep. One that blocks for a
  ///   while, as an unpark may, delays the wakes after it without losing them: their notifications
  ///   are already made.
  /// - **It runs before the take's granted wakers,** which wait for it ([`take`](Self::take)): a
  ///   granted waker that blocks for a while delays only the wakes staged after it in that take,
  ///   and leaves no receiver asleep.
  /// - **On an unwind out of a take** that had taken an item, or of a receive that had spent its
  ///   notifications, the receive's guard runs it, still before the granted wakers. A receive in
  ///   its lines whose take had taken an item leaves them first as a return does, the notification
  ///   it held spent: one passed on beside the chain would wake a second receiver for an item the
  ///   chain wakes one for. The choice lock may be poisoned then, by a policy that panicked under
  ///   it, and is read through, as every lock of the crate is ([`lock`]). A waker's panic there is
  ///   disposed of, never raised over the unwind.
  pub(crate) fn chain(&self, quota: &Quota<L>) {
    let count = lane_count::<L>();
    let waited = |index: usize| quota.admits_at(index) && self.lane_at(index).arrivals.queued();
    if !(0..count).any(waited) {
      return;
    }
    let holds: PerLane<bool, L> = match self.choice() {
      Some(choice) => {
        counters::hit(Event::ChainLock);
        let choice = lock(choice);
        PerLane::from_array(Array::from_fn(|index| {
          waited(index) && (choice.ahead[index].is_some() || !self.lane_at(index).ring.is_empty())
        }))
      }
      None => PerLane::from_array(Array::from_fn(|index| {
        waited(index) && !self.lane_at(index).ring.is_empty()
      })),
    };
    let mut wakers: PerLane<Option<Waker>, L> = PerLane::from_array(Array::from_fn(|_| None));
    for (index, waker) in wakers.as_mut_slice().iter_mut().enumerate() {
      if holds.as_slice()[index] {
        *waker = self.notify(index);
      }
    }
    // A `Wakes` only where a notice answered a waker.
    if wakers.as_slice().iter().all(Option::is_none) {
      return;
    }
    let mut wakes = Wakes::new();
    for waker in wakers.as_mut_slice() {
      wakes.wake(waker.take());
    }
    wakes.finish();
  }

  /// One receive that does not wait, the `try_` doors': the take; then, where it took items, the
  /// chain, and then the wakers of the reserves its passes granted. A take that unwinds after its
  /// first item keeps that order: its guard chains, and then the `Granted` wakes.
  pub(crate) fn try_receive(&self, quota: &Quota<L>, collector: &mut impl Collector<T, L>) -> Took {
    // Declared first, so that on an unwind it is dropped last: the granted reserves are woken once
    // the guard below has chained.
    let mut granted = Granted::new(self);
    let mut unwind = TryUnwind {
      shared: self,
      quota,
      taken: false,
    };
    let took = self.take(quota, collector, &mut granted, &mut unwind.taken);
    if let Took::Items(_) = took {
      // The chain the take owes runs here, once: the guard runs it no more.
      unwind.taken = false;
      self.chain(quota);
      granted.run();
    }
    took
  }

  /// One item of any lane, without waiting: the `try_` door of a single receive. On a channel of
  /// one lane it is [`receive_one_lane`](Self::receive_one_lane). On two lanes or more it is the
  /// take of a quota of one item into a slot, under its guard ([`try_receive`](Self::try_receive)):
  /// that take asks the policy.
  #[inline]
  pub(crate) fn try_receive_one(&self, quota: &Quota<L>) -> Result<Option<Received<T, L>>, Ended> {
    if self.choice().is_none() {
      return self.receive_one_lane(quota);
    }
    let mut slot = None;
    match self.try_receive(quota, &mut slot) {
      Took::Items(_) => Ok(slot),
      Took::Nothing => Ok(None),
      Took::Ended => Err(Ended::new()),
    }
  }

  /// One item of a channel of one lane, with no guard for an unwind: the pop, the pass its room
  /// owes, the chain under `quota`, and then the wakers of the reserves the pass granted. It is in
  /// no line, so it has none to leave.
  ///
  /// **No code of the caller's runs between the pop and the chain,** so nothing there can unwind,
  /// and no record that an item was taken has a reader. Each call between them, in a build without
  /// debug assertions:
  ///
  /// - [`Ring::pop`](crate::ring::Ring::pop): loads, one compare-and-swap, a move of the item's
  ///   bytes out of its cell, and one store, beside the bounds-checked index of the cell. Its wait
  ///   for a push that has claimed the position is a spin hint, or a yield. No code of the item's
  ///   type runs: an item is moved, never cloned or dropped;
  /// - the lane's name: a bounds-checked read of a table that holds one name for each lane, and a
  ///   copy of it;
  /// - `Granted::new`: two tables on the stack;
  /// - [`after_receive`](crate::channel::LaneState::after_receive): one load; where it reads a
  ///   place, one load of the grant word, and the pass. The pass takes the reserve line's lock,
  ///   read through a poison, which never unwinds; then loads, a compare-and-swap, and the
  ///   waiters' own list; then the guard's drop lets the lock go. A waker is taken out of its
  ///   place, and none is woken, cloned or dropped;
  /// - `Granted::keep`: the waker stored over a `None`, and a flag;
  /// - the counters' `hit`, in the pop and in the pass: nothing without their switch, and with it
  ///   an add to a count reached through a `const` `Cell` with no destructor, whose `with` cannot
  ///   fail.
  ///
  /// From the chain on, wakers run, and they are the caller's code. Each runs under a catch, and
  /// the first panic is raised again by the chain's last step, or by the last step of the grants'
  /// run. It unwinds through `granted`, whose drop wakes the grants, and after it through the item:
  /// the wakers before the item's own drop, as on a guarded path.
  ///
  /// In a build with debug assertions, an assertion of the crate's own can fire in the list above,
  /// and so can an overflow check where a profile turns them on: either is a defect of the crate's,
  /// whose law fails, and nothing waits on that build's chain. A call added between the pop and
  /// the chain is read against this list. Code that can run the caller's, as a collector that makes
  /// room or a policy that chooses, needs the guard that every other take keeps.
  #[inline]
  fn receive_one_lane(&self, quota: &Quota<L>) -> Result<Option<Received<T, L>>, Ended> {
    let state = self.lane_at(0);
    let Some(popped) = state.ring.pop() else {
      return if state.ring.is_ended() {
        Err(Ended::new())
      } else {
        Ok(None)
      };
    };
    // Declared before `granted`, so that an unwind out of the chain or out of the grants' run drops
    // `granted` first: the grants are woken before the item is dropped.
    let received = Received {
      item: popped.item,
      lane: self.name(0),
      ordinal: popped.ordinal,
    };
    let mut granted = Granted::new(self);
    // The pop moved the head: the item's room is back, and the pass it owes runs here, at the
    // take's end.
    granted.keep(0, state.after_receive());
    self.chain(quota);
    granted.run();
    Ok(Some(received))
  }
}

/// What a receive's poll owes the other receivers, should it unwind, wherever and whatever the
/// panic: a destination or a waiter line that cannot grow, a `Lane` or policy method, a waker's
/// clone, or a waker's drop, raised once the poll has chosen to wait. Dropped while armed, after
/// the poll's own locks are let go, and before the poll's [`Granted`], which then wakes the
/// reserves the take's passes granted: so an unwind keeps a return's order, the leave, then the
/// chain, then those wakers.
///
/// - **Where its take had taken no item,** the places the receive holds are left as a dropped
///   receive leaves them, the notification it holds passed on to the next receiver in its lane's
///   line. A notification held across the unwind would hold that line for as long as the future is
///   kept, and wake nobody.
/// - **Where its take had taken an item,** they are left as a return leaves them, the notification
///   spent. The chain then wakes a receiver of each lane where items are left, as on a return; a
///   notification passed on as well would wake a second receiver for one item.
/// - **Where the receive spent its notifications,** or its take had taken an item, and the take
///   then unwound, the chain runs, once: the receivers it would have woken by taking, or that its
///   return would have woken for the items it left, are woken still.
///
/// So a poll that unwinds leaves the channel's lines as they were before the receive joined them.
/// A future polled again after it joins the lines afresh.
struct Unwind<'a, T, L: Lane, Y: Policy<L>> {
  arrival: &'a mut Arrival<L>,
  shared: &'a Shared<T, L, Y>,
  quota: &'a Quota<L>,
  spent: bool,
  /// The take under way has taken an item, and the chain it owes has not run: set by the take at
  /// its first item ([`Shared::take`]).
  taken: bool,
  armed: bool,
}

impl<T, L: Lane, Y: Policy<L>> Drop for Unwind<'_, T, L, Y> {
  fn drop(&mut self) {
    if !self.armed {
      return;
    }
    let mut wakes = Wakes::new();
    // The notification is spent where the take had taken an item, as a return spends it: the
    // chain below wakes a receiver of each lane where items are left, and the notification passed
    // on as well would wake a second receiver for one item.
    self.arrival.leave(self.shared, self.taken, &mut wakes);
    wakes.finish();
    if self.spent || self.taken {
      self.shared.chain(self.quota);
    }
  }
}

impl<T, L: Lane, Y: Policy<L>> Unwind<'_, T, L, Y> {
  /// One look of a receive's wait: the take, under this guard. Where it took items, the receive
  /// leaves its lines with its notice spent and runs the chain the take owes, and the poll answers
  /// with them; where every lane it admits is closed and empty, it leaves, and the poll answers
  /// that. A take that found nothing answers nothing.
  fn look(
    &mut self,
    collector: &mut impl Collector<T, L>,
    granted: &mut Granted<'_, T, L, Y>,
    wakes: &mut Wakes,
  ) -> Option<Poll<Result<NonZeroUsize, RecvManyError>>> {
    let took = self
      .shared
      .take(self.quota, collector, granted, &mut self.taken);
    self.spent = false;
    match took {
      Took::Items(held) => {
        self.arrival.leave(self.shared, true, wakes);
        // The chain the take owes runs here, once: the guard runs it no more.
        self.taken = false;
        self.shared.chain(self.quota);
        Some(Poll::Ready(Ok(held)))
      }
      Took::Ended => {
        self.arrival.leave(self.shared, true, wakes);
        Some(Poll::Ready(Err(RecvManyError::Ended)))
      }
      Took::Nothing => None,
    }
  }
}

/// What a receive that does not wait owes the other receivers, should its take unwind after it has
/// taken an item: the chain, as its return runs it. Such a receive is in no line, so it has no
/// line to leave. Dropped before the receive's [`Granted`], so that no reserve its passes granted
/// is woken before the chain, as on a return. A take that took nothing owes no chain.
struct TryUnwind<'a, T, L: Lane, Y: Policy<L>> {
  shared: &'a Shared<T, L, Y>,
  quota: &'a Quota<L>,
  /// The take has taken an item, and the chain it owes has not run: set by the take at its first
  /// item ([`Shared::take`]).
  taken: bool,
}

impl<T, L: Lane, Y: Policy<L>> Drop for TryUnwind<'_, T, L, Y> {
  fn drop(&mut self) {
    if self.taken {
      self.shared.chain(self.quota);
    }
  }
}

/// The passes one receive owes, run when it is dropped: after the choice lock is let go, on a
/// return and on an unwind alike.
///
/// An item's room is back the instant the item leaves its lane: at its pop or its run's claim, or
/// on a lane that looks ahead, at the store of `taken`. What the receive still owes, for each lane
/// that gave an item, is one load of the lane's count of reserves in line, and the pass where it is
/// not zero; and it owes them on an unwind too, or a reserve would sleep beside the room of an item
/// taken. One pass for each lane, at the take's end, grants for every unit the take gave back in
/// that lane. The room is usable from the pop on, while the receive is still in its lines: by any
/// call's pass, and by a take while `WAITING` is clear.
///
/// What each pass leaves is kept in the caller's [`Granted`], with no lock of fairlane's held. None
/// runs here: the caller runs them once the receive has left its lines and chained, or, on an
/// unwind, the `Granted` does as it is dropped, after the receive's guard has left the lines and
/// chained ([`Unwind`], [`TryUnwind`]).
///
/// An item taken makes the receive owe the chain too, once: [`owe`](Self::owe) records it in the
/// guard's `taken`, so that a take that unwinds after its first item leaves its guard to chain, as
/// a return chains.
struct Passes<'a, 'g, T, L: Lane, Y: Policy<L>> {
  shared: &'a Shared<T, L, Y>,
  /// The lanes that gave an item.
  owed: PerLane<bool, L>,
  granted: &'a mut Granted<'g, T, L, Y>,
  /// The guard's record that the take has taken an item.
  taken: &'a mut bool,
}

impl<'a, 'g, T, L: Lane, Y: Policy<L>> Passes<'a, 'g, T, L, Y> {
  #[inline]
  fn new(
    shared: &'a Shared<T, L, Y>,
    granted: &'a mut Granted<'g, T, L, Y>,
    taken: &'a mut bool,
  ) -> Self {
    Self {
      shared,
      owed: PerLane::filled(false),
      granted,
      taken,
    }
  }

  /// Lane `index` gave an item: its room is back, the receive owes the lane its pass, and it owes
  /// the chain.
  #[inline]
  fn owe(&mut self, index: usize) {
    self.owed.as_mut_slice()[index] = true;
    *self.taken = true;
  }
}

impl<T, L: Lane, Y: Policy<L>> Drop for Passes<'_, '_, T, L, Y> {
  fn drop(&mut self) {
    for (index, &owed) in self.owed.as_slice().iter().enumerate() {
      if owed {
        self
          .granted
          .keep(index, self.shared.lane_at(index).after_receive());
      }
    }
  }
}

/// The wakers of the grants a receive's passes made: for each lane, the first waker of the pass
/// the receive ran there, and whether that pass left more wakes owed in the lane's line. They are
/// kept until the receive has left its lines and chained, and run then ([`run`](Self::run)); where
/// the receive unwinds, by the drop, which runs last, its holder having declared it first: after
/// the receive's guard has left the lines and run the chain that the take owed ([`Unwind`],
/// [`TryUnwind`]).
///
/// It allocates nothing: two tables on the stack, one waker and one flag a lane. A receive that
/// granted nobody keeps nothing, and runs nothing.
pub(crate) struct Granted<'a, T, L: Lane, Y: Policy<L>> {
  /// The channel, to dispatch a lane's line.
  shared: &'a Shared<T, L, Y>,
  /// Each lane's first waker.
  first: PerLane<Option<Waker>, L>,
  /// The lanes whose pass left more wakes owed in their line.
  more: PerLane<bool, L>,
  /// Whether anything is kept.
  kept: bool,
}

impl<'a, T, L: Lane, Y: Policy<L>> Granted<'a, T, L, Y> {
  pub(crate) fn new(shared: &'a Shared<T, L, Y>) -> Self {
    Self {
      shared,
      first: PerLane::from_array(Array::from_fn(|_| None)),
      more: PerLane::filled(false),
      kept: false,
    }
  }

  /// Keeps what the receive's pass on lane `index` left: one pass for each lane for each receive,
  /// so the lane's slot is empty.
  fn keep(&mut self, index: usize, pass: Pass) {
    let Pass { first, more } = pass;
    if first.is_none() && !more {
      return;
    }
    let slot = &mut self.first.as_mut_slice()[index];
    debug_assert!(
      slot.is_none() && !self.more.as_slice()[index],
      "a receive passed twice on one lane"
    );
    *slot = first;
    self.more.as_mut_slice()[index] = more;
    self.kept = true;
  }

  /// Wakes every first waker kept, then dispatches the line of every lane that owes more, up to the
  /// lane's seal, each under one `Wakes`' catch; the first panic is raised last, unless the thread
  /// is unwinding. Each lane's dispatch takes out no more wakes than it finds owed at its first
  /// look, so grants that go on in one lane hold back no other lane's. Where nothing was kept it
  /// returns at once, and makes no `Wakes`: the receive's fast path. It keeps nothing after.
  pub(crate) fn run(&mut self) {
    if !mem::take(&mut self.kept) {
      return;
    }
    let mut wakes = Wakes::new();
    for waker in self.first.as_mut_slice() {
      wakes.wake(waker.take());
    }
    for (index, more) in self.more.as_mut_slice().iter_mut().enumerate() {
      if mem::take(more) {
        self.shared.lane_at(index).dispatch_granted(&mut wakes);
      }
    }
    wakes.finish();
  }
}

impl<T, L: Lane, Y: Policy<L>> Drop for Granted<'_, T, L, Y> {
  /// A waker kept is a grant's: it is woken, never dropped unwoken.
  fn drop(&mut self) {
    self.run();
  }
}

impl<T, L: Lane, Y: Policy<L>> Receiver<T, L, Y> {
  #[inline]
  pub(crate) fn new(shared: Arc<Shared<T, L, Y>>) -> Self {
    Self { shared }
  }

  /// The channel's shared state: what a stream's wait polls, and how a test reaches a lane's state
  /// where no sender is left to ask.
  #[cfg(any(test, feature = "futures-core"))]
  #[inline]
  pub(crate) fn shared(&self) -> &Shared<T, L, Y> {
    &self.shared
  }

  /// Waits for at least one item the quota admits, then appends a batch to `into`: the urgent
  /// lanes first, never waiting to fill it. The answer is how many it appended.
  ///
  /// A number converts into a quota of that many items of any lane.
  ///
  /// ```
  /// use fairlane::RecvManyError;
  ///
  /// async fn drain(rx: fairlane::Receiver<u64>) {
  ///   let mut batch = Vec::new();
  ///   loop {
  ///     match rx.recv_many(&mut batch, 32).await {
  ///       Ok(n) => batch.truncate(batch.len() - n.get()),
  ///       Err(RecvManyError::Ended) => break,
  ///       Err(RecvManyError::EmptyQuota) => unreachable!("32 admits every lane"),
  ///     }
  ///   }
  /// }
  /// ```
  ///
  /// # Errors
  ///
  /// [`RecvManyError::Ended`] once every lane the quota admits is closed and empty, and
  /// [`RecvManyError::EmptyQuota`] at once for a quota that admits no lane.
  ///
  /// # Polling when woken
  ///
  /// A receive that is woken must be polled promptly, or dropped (the crate's documentation,
  /// "Wakers, policies and items"). One left unpolled keeps its notice, and can delay other
  /// receives of the same lanes until it is polled or dropped; it loses no item and no unit.
  ///
  /// # Panics
  ///
  /// Where the policy panics, or, against its contract (the crate's documentation, "Wakers,
  /// policies and items"), the waker of another task that this receive wakes, the panic unwinds out
  /// of this call. Every item taken before it is already in `into`, and stays there for a caller
  /// that catches the unwind; no other item, and no room, is lost. A batch that has taken an item
  /// still wakes what a return after that item would, in the same order, before the panic leaves
  /// this call: one more waiting receiver of each lane it admits where items are left, and then
  /// the reserves granted the room it took.
  ///
  /// # Cancel safety
  ///
  /// Dropping the future while it waits leaves its lines, and a notice it held is given again in
  /// its lane. Nothing is appended to `into` except in the poll that answers.
  #[inline]
  pub fn recv_many<'a>(
    &'a self,
    into: &'a mut Vec<Received<T, L>>,
    quota: impl Into<Quota<L>>,
  ) -> RecvMany<'a, T, L, Y> {
    RecvMany {
      shared: &self.shared,
      into,
      quota: quota.into(),
      wait: Arrival::new(),
      answered: false,
    }
  }

  /// A batch, as [`recv_many`](Self::recv_many) takes it, without waiting: `Ok(0)` where nothing
  /// the quota admits is queued now.
  ///
  /// # Panics
  ///
  /// As [`recv_many`](Self::recv_many): the items taken before a panic stay in `into`.
  pub fn try_recv_many(
    &self,
    into: &mut Vec<Received<T, L>>,
    quota: impl Into<Quota<L>>,
  ) -> Result<usize, RecvManyError> {
    let quota = quota.into();
    if !quota.admits_any() {
      return Err(RecvManyError::EmptyQuota);
    }
    match self.shared.try_receive(&quota, into) {
      Took::Items(held) => Ok(held.get()),
      Took::Nothing => Ok(0),
      Took::Ended => Err(RecvManyError::Ended),
    }
  }

  /// [`recv_many`](Self::recv_many), parking this thread while it waits. It polls as soon as it is
  /// woken, so it keeps the receive's contract by itself.
  ///
  /// # Panics
  ///
  /// As [`recv_many`](Self::recv_many): the items taken before a panic stay in `into`.
  pub fn recv_many_blocking(
    &self,
    into: &mut Vec<Received<T, L>>,
    quota: impl Into<Quota<L>>,
  ) -> Result<NonZeroUsize, RecvManyError> {
    let quota = quota.into();
    match self.try_recv_many(into, &quota)? {
      0 => {
        counters::hit(Event::ParkOnRecv);
        park_on(self.recv_many(into, quota))
      }
      held => NonZeroUsize::new(held).ok_or(RecvManyError::Ended),
    }
  }

  /// [`recv_many`](Self::recv_many), until the future `limit` completes: how many it appended to
  /// `into`, or [`Timeout`](RecvManyTimeoutError::Timeout) once the limit has completed.
  ///
  /// A quota that admits no lane is refused at once, before any wait and before the limit is
  /// looked at. Otherwise it waits as [`recv_until`](Self::recv_until) does, and appends only in
  /// the poll that answers.
  ///
  /// # Errors
  ///
  /// [`RecvManyTimeoutError::Timeout`] where the limit is seen complete after the wait, looked at
  /// first, found no item the quota admits, with nothing appended;
  /// [`RecvManyTimeoutError::Ended`] once every lane the quota admits is closed and empty; and
  /// [`RecvManyTimeoutError::EmptyQuota`] at once for a quota that admits no lane.
  ///
  /// # The limit
  ///
  /// `limit` is any future: this door waits until the future `limit` completes, and no longer. Its
  /// output is dropped. It must be `Unpin`; pin a timer that is not, as in `pin!(sleep(d))`.
  ///
  /// The door polls `limit` until it completes, and never after that, nor after the door has
  /// answered. A limit that has not completed can be given to the next door, by `limit.as_mut()`
  /// or `&mut limit`.
  ///
  /// **fairlane cannot tell that a limit completed in an earlier door.** One given to a second door
  /// after it has completed must answer `Ready` again, and timers do not promise that: tokio's
  /// `Sleep` may answer `Pending` for a turn where its task's budget is spent; futures-timer's
  /// `Delay`, under wasm-bindgen, throws when it is polled after it completed; async-io's `Timer`
  /// never answers again; `core::future::ready` panics at a second poll; and a `fuse()`d future
  /// answers `Pending` for ever. To share one deadline across doors, give each door its own timer
  /// to that deadline, as tokio's `sleep_until(deadline)` or async-io's `Timer::at(deadline)`.
  ///
  /// The limit is polled inside this door's poll: at the first poll before the wait joins its
  /// lines, and after that while the wait holds its places in them. It is polled through a context
  /// of its own, made from the caller's waker. It must not block, and must not call into the
  /// channel it limits.
  ///
  /// # Polling when woken
  ///
  /// A receive that is woken must be polled promptly, or dropped (the crate's documentation,
  /// "Wakers, policies and items"). One left unpolled keeps its notice, and can delay other
  /// receives of the same lanes until it is polled or dropped; it loses no item and no unit. The
  /// limit ends the wait at this door's next poll, not before it.
  ///
  /// # Cancel safety
  ///
  /// Dropping the future while it waits leaves its lines, and a notice it held is given again in
  /// its lane. Nothing is appended to `into` except in the poll that answers.
  ///
  /// # Panics
  ///
  /// As [`recv_many`](Self::recv_many): the items taken before a panic stay in `into`. A limit
  /// that panics unwinds out of the poll; the door's future still holds its wait, and leaves its
  /// lines when it is dropped. So does a limit's output whose drop panics, after the door has
  /// recorded that the limit completed: the limit is never polled again, and the next poll answers
  /// as the wait, looked at first, answers: the items it appends, or `Ended` once every lane the
  /// quota admits is closed and empty. Where the wait has no answer, the door answers `Timeout`.
  #[inline]
  pub fn recv_many_until<'a, F: Future + Unpin>(
    &'a self,
    into: &'a mut Vec<Received<T, L>>,
    quota: impl Into<Quota<L>>,
    limit: F,
  ) -> RecvManyUntil<'a, T, L, Y, F> {
    RecvManyUntil {
      door: RecvManyDoor { receiver: self },
      until: Until::new(
        Batch {
          into,
          quota: quota.into(),
        },
        limit,
      ),
    }
  }

  /// [`recv_many_blocking`](Self::recv_many_blocking), giving up once `timeout` has passed: how
  /// many it appended to `into`, or [`Timeout`](RecvManyTimeoutError::Timeout).
  ///
  /// A quota that admits no lane is refused at once, before any wait and before the clock is read.
  /// Otherwise it makes its deadline, tries once, and then parks against the deadline, as
  /// [`recv_timeout_blocking`](Self::recv_timeout_blocking) does, and appends only where it
  /// answers with items. A zero timeout makes it [`try_recv_many`](Self::try_recv_many),
  /// answering `Timeout` where that answers `Ok(0)`, and takes no deadline, so the door reads no
  /// clock for one; a policy that reads a clock to choose, as `Elapsed` does, may still read it. A
  /// timeout too large to add to now is no limit, and it waits as `recv_many_blocking` does.
  ///
  /// # Errors
  ///
  /// [`RecvManyTimeoutError::Timeout`] where the deadline is seen passed after the wait, looked at
  /// first, found no item the quota admits, with nothing appended;
  /// [`RecvManyTimeoutError::Ended`] once every lane the quota admits is closed and empty; and
  /// [`RecvManyTimeoutError::EmptyQuota`] at once for a quota that admits no lane.
  ///
  /// # Panics
  ///
  /// As [`recv_many`](Self::recv_many): the items taken before a panic stay in `into`. Where std
  /// has no clock, as on `wasm32-unknown-unknown`, a nonzero timeout panics in `Instant::now`,
  /// before the door tries; a quota that admits no lane is refused before that.
  pub fn recv_many_timeout_blocking(
    &self,
    into: &mut Vec<Received<T, L>>,
    quota: impl Into<Quota<L>>,
    timeout: Duration,
  ) -> Result<NonZeroUsize, RecvManyTimeoutError> {
    // A quota that admits no lane is refused, and a zero timeout is the `try_` door alone, before
    // any deadline is taken: some targets have no clock.
    let quota = quota.into();
    if !quota.admits_any() {
      return Err(RecvManyTimeoutError::EmptyQuota);
    }
    if timeout.is_zero() {
      return NonZeroUsize::new(self.try_recv_many(into, &quota)?)
        .ok_or(RecvManyTimeoutError::Timeout);
    }
    match Instant::now().checked_add(timeout) {
      Some(deadline) => self.recv_many_parked(into, quota, &deadline),
      None => self
        .recv_many_blocking(into, quota)
        .map_err(RecvManyTimeoutError::from),
    }
  }

  /// [`recv_many_blocking`](Self::recv_many_blocking), giving up at `deadline`: as
  /// [`recv_many_timeout_blocking`](Self::recv_many_timeout_blocking), with the instant given. A
  /// deadline that has passed already makes it [`try_recv_many`](Self::try_recv_many), answering
  /// `Timeout` where that answers `Ok(0)`.
  ///
  /// # Errors
  ///
  /// As [`recv_many_timeout_blocking`](Self::recv_many_timeout_blocking).
  ///
  /// # Panics
  ///
  /// As [`recv_many`](Self::recv_many): the items taken before a panic stay in `into`.
  pub fn recv_many_deadline_blocking(
    &self,
    into: &mut Vec<Received<T, L>>,
    quota: impl Into<Quota<L>>,
    deadline: Instant,
  ) -> Result<NonZeroUsize, RecvManyTimeoutError> {
    self.recv_many_parked(into, quota.into(), &deadline)
  }

  /// The blocking batched receive with a deadline: the `try_` door once, which refuses an empty
  /// quota; then, where the deadline has not passed, the receive's own wait, parked against the
  /// deadline, and dropped where it passes.
  pub(crate) fn recv_many_parked(
    &self,
    into: &mut Vec<Received<T, L>>,
    quota: Quota<L>,
    deadline: &impl Deadline,
  ) -> Result<NonZeroUsize, RecvManyTimeoutError> {
    if let Some(held) = NonZeroUsize::new(self.try_recv_many(into, &quota)?) {
      return Ok(held);
    }
    if deadline.left().is_none() {
      return Err(RecvManyTimeoutError::Timeout);
    }
    let mut recv_many = self.recv_many(into, quota);
    match park_on_until(&mut recv_many, deadline) {
      Some(verdict) => verdict.map_err(RecvManyTimeoutError::from),
      // The deadline was seen passed: the wait's drop, at the end of this call, leaves the lines
      // and gives again a notice it held.
      None => Err(RecvManyTimeoutError::Timeout),
    }
  }

  /// Waits for one item of any lane.
  ///
  /// ```
  /// # use core::num::NonZeroUsize;
  /// use fairlane::{Ended, Single};
  ///
  /// # let (tx, rx) = fairlane::bounded::<u8>(NonZeroUsize::new(4).unwrap())?;
  /// # tx.send_blocking(Single, 1)?;
  /// # drop(tx);
  /// loop {
  ///   match rx.recv_blocking() {
  ///     Ok(received) => assert_eq!(received.into_item(), 1),
  ///     Err(Ended { .. }) => break,
  ///   }
  /// }
  /// # Ok::<(), Box<dyn core::error::Error>>(())
  /// ```
  ///
  /// # Panics
  ///
  /// - A `Waker` must not panic, block on the channel or wait for another party's progress
  ///   through it, or call into a channel (the crate's documentation, "Wakers, policies and
  ///   items"): a channel has no executor, and every wake runs on the caller's thread. If one this
  ///   receive wakes panics anyway, after the item was taken, the panic unwinds out of this call
  ///   and the item is dropped with it; no room is lost, and every other wake still runs.
  ///   [`recv_many`](Self::recv_many) keeps such an item in its `into`.
  /// - Where the policy panics, the panic unwinds out of this call before any item is taken.
  ///
  /// # Polling when woken
  ///
  /// As [`recv_many`](Self::recv_many): a receive that is woken must be polled promptly, or
  /// dropped. One left unpolled can delay the others, and loses no item and no unit.
  ///
  /// # Cancel safety
  ///
  /// Dropping the future while it waits leaves its lines, and a notice it held is given again in
  /// its lane. No item is lost: an item leaves the channel only in the poll that answers it.
  #[inline]
  pub fn recv(&self) -> Recv<'_, T, L, Y> {
    Recv {
      shared: &self.shared,
      wait: Arrival::new(),
      answered: false,
    }
  }

  /// One item of any lane, where one is queued now.
  ///
  /// # Panics
  ///
  /// As [`recv`](Self::recv).
  pub fn try_recv(&self) -> Result<Option<Received<T, L>>, Ended> {
    self.shared.try_receive_one(&Quota::up_to(1))
  }

  /// [`recv`](Self::recv), parking this thread while it waits. It polls as soon as it is woken, so
  /// it keeps the receive's contract by itself.
  ///
  /// # Panics
  ///
  /// As [`recv`](Self::recv).
  pub fn recv_blocking(&self) -> Result<Received<T, L>, Ended> {
    match self.try_recv()? {
      Some(received) => Ok(received),
      None => {
        counters::hit(Event::ParkOnRecv);
        park_on(self.recv())
      }
    }
  }

  /// [`recv`](Self::recv), until the future `limit` completes: one item, or
  /// [`Timeout`](RecvTimeoutError::Timeout) once the limit has completed.
  ///
  /// It tries once, then looks at the limit, and only then joins its lines: with an item queued it
  /// answers at once, and with a limit that has come already it answers `Timeout` and joins no
  /// line. Once in its lines, each poll looks at the wait before the limit, and answers `Timeout`
  /// only where the limit is then complete. An item or a close that came before that look at the
  /// wait wins; one that comes after it does not change the answer. The wait then leaves its lines
  /// as a dropped wait does: such an item stays in the channel, and a notice the wait held is given
  /// again in its lane.
  ///
  /// The limit here is complete already, and the door is polled once by hand:
  ///
  /// ```
  /// use core::{
  ///   future::{Future, ready},
  ///   num::NonZeroUsize,
  ///   pin::pin,
  ///   task::{Context, Poll, Waker},
  /// };
  ///
  /// use fairlane::RecvTimeoutError;
  ///
  /// let (_tx, rx) = fairlane::bounded::<u32>(NonZeroUsize::MIN)?;
  /// let recv = pin!(rx.recv_until(ready(())));
  /// assert!(matches!(
  ///   recv.poll(&mut Context::from_waker(Waker::noop())),
  ///   Poll::Ready(Err(RecvTimeoutError::Timeout))
  /// ));
  /// # Ok::<(), fairlane::Malformed>(())
  /// ```
  ///
  /// # Errors
  ///
  /// [`RecvTimeoutError::Timeout`] where the limit is seen complete after the wait, looked at
  /// first, found no item; and [`RecvTimeoutError::Ended`] once every lane is closed and empty.
  ///
  /// # The limit
  ///
  /// `limit` is any future: this door waits until the future `limit` completes, and no longer. Its
  /// output is dropped. It must be `Unpin`; pin a timer that is not, as in `pin!(sleep(d))`.
  ///
  /// The door polls `limit` until it completes, and never after that, nor after the door has
  /// answered. A limit that has not completed can be given to the next door, by `limit.as_mut()`
  /// or `&mut limit`.
  ///
  /// **fairlane cannot tell that a limit completed in an earlier door.** One given to a second door
  /// after it has completed must answer `Ready` again, and timers do not promise that: tokio's
  /// `Sleep` may answer `Pending` for a turn where its task's budget is spent; futures-timer's
  /// `Delay`, under wasm-bindgen, throws when it is polled after it completed; async-io's `Timer`
  /// never answers again; `core::future::ready` panics at a second poll; and a `fuse()`d future
  /// answers `Pending` for ever. To share one deadline across doors, give each door its own timer
  /// to that deadline, as tokio's `sleep_until(deadline)` or async-io's `Timer::at(deadline)`.
  ///
  /// The limit is polled inside this door's poll: at the first poll before the wait joins its
  /// lines, and after that while the wait holds its places in them. It is polled through a context
  /// of its own, made from the caller's waker. It must not block, and must not call into the
  /// channel it limits.
  ///
  /// # Polling when woken
  ///
  /// A receive that is woken must be polled promptly, or dropped (the crate's documentation,
  /// "Wakers, policies and items"). One left unpolled keeps its notice, and can delay other
  /// receives of the same lanes until it is polled or dropped; it loses no item and no unit. The
  /// limit ends the wait at this door's next poll, not before it.
  ///
  /// # Cancel safety
  ///
  /// Dropping the future while it waits leaves its lines, and a notice it held is given again in
  /// its lane. No item is lost: an item leaves the channel only in the poll that answers it.
  ///
  /// # Panics
  ///
  /// As [`recv`](Self::recv). A limit that panics unwinds out of the poll; the door's future
  /// still holds its wait, and leaves its lines when it is dropped. So does a limit's output whose
  /// drop panics, after the door has recorded that the limit completed: the limit is never polled
  /// again, and the next poll answers as the wait, looked at first, answers: an item, or `Ended`
  /// once every lane is closed and empty. Where the wait has no answer, the door answers `Timeout`.
  #[inline]
  pub fn recv_until<F: Future + Unpin>(&self, limit: F) -> RecvUntil<'_, T, L, Y, F> {
    RecvUntil {
      door: RecvDoor { receiver: self },
      until: Until::new((), limit),
    }
  }

  /// [`recv_blocking`](Self::recv_blocking), giving up once `timeout` has passed: one item, or
  /// [`Timeout`](RecvTimeoutError::Timeout).
  ///
  /// A nonzero timeout reads the clock once, at entry, to make its deadline. The door then tries
  /// once, and parks against that deadline. It polls as soon as it is woken, and drops its wait at
  /// its deadline, so it keeps the receive's contract by itself. It checks the deadline only after
  /// a poll of the wait that found no item, and answers `Timeout` only where the deadline has then
  /// passed. An item or a close that came before that poll wins; one that comes after it does not
  /// change the answer. The wait then leaves its lines as a dropped wait does: such an item stays
  /// in the channel, and a notice the wait held is given again in its lane. A zero timeout makes it
  /// [`try_recv`](Self::try_recv), answering `Timeout` where that answers `Ok(None)`, and takes no
  /// deadline, so the door reads no clock for one; a policy that reads a clock to choose, as
  /// `Elapsed` does, may still read it. A timeout too large to add to now is no limit, and it waits
  /// as `recv_blocking` does.
  ///
  /// ```
  /// use core::{num::NonZeroUsize, time::Duration};
  ///
  /// use fairlane::{RecvTimeoutError, Single};
  ///
  /// let (tx, rx) = fairlane::bounded::<u32>(NonZeroUsize::MIN)?;
  /// tx.try_send(Single, 1).unwrap();
  /// drop(tx);
  /// let timeout = Duration::from_millis(10);
  /// loop {
  ///   match rx.recv_timeout_blocking(timeout) {
  ///     Ok(received) => assert_eq!(received.into_item(), 1),
  ///     // Nothing came within the timeout: the channel is still open.
  ///     Err(RecvTimeoutError::Timeout) => continue,
  ///     Err(RecvTimeoutError::Ended) => break,
  ///   }
  /// }
  /// # Ok::<(), fairlane::Malformed>(())
  /// ```
  ///
  /// # Errors
  ///
  /// [`RecvTimeoutError::Timeout`] where the deadline is seen passed after the wait, looked at
  /// first, found no item; and [`RecvTimeoutError::Ended`] once every lane is closed and empty.
  ///
  /// # Panics
  ///
  /// As [`recv`](Self::recv). Where std has no clock, as on `wasm32-unknown-unknown`, a nonzero
  /// timeout panics in `Instant::now`, before the door tries.
  pub fn recv_timeout_blocking(
    &self,
    timeout: Duration,
  ) -> Result<Received<T, L>, RecvTimeoutError> {
    // A zero timeout is the `try_` door alone, and takes no deadline: some targets have no clock.
    if timeout.is_zero() {
      return self.try_recv()?.ok_or(RecvTimeoutError::Timeout);
    }
    match Instant::now().checked_add(timeout) {
      Some(deadline) => self.recv_parked(&deadline),
      None => self.recv_blocking().map_err(RecvTimeoutError::from),
    }
  }

  /// [`recv_blocking`](Self::recv_blocking), giving up at `deadline`: as
  /// [`recv_timeout_blocking`](Self::recv_timeout_blocking), with the instant given. A deadline
  /// that has passed already makes it [`try_recv`](Self::try_recv), answering `Timeout` where that
  /// answers `Ok(None)`.
  ///
  /// # Errors
  ///
  /// As [`recv_timeout_blocking`](Self::recv_timeout_blocking).
  ///
  /// # Panics
  ///
  /// As [`recv`](Self::recv).
  pub fn recv_deadline_blocking(
    &self,
    deadline: Instant,
  ) -> Result<Received<T, L>, RecvTimeoutError> {
    self.recv_parked(&deadline)
  }

  /// The blocking receive with a deadline: the `try_` door once; then, where the deadline has not
  /// passed, the receive's own wait, parked against the deadline, and dropped where it passes.
  pub(crate) fn recv_parked(
    &self,
    deadline: &impl Deadline,
  ) -> Result<Received<T, L>, RecvTimeoutError> {
    if let Some(received) = self.try_recv()? {
      return Ok(received);
    }
    if deadline.left().is_none() {
      return Err(RecvTimeoutError::Timeout);
    }
    let mut recv = self.recv();
    match park_on_until(&mut recv, deadline) {
      Some(verdict) => verdict.map_err(RecvTimeoutError::from),
      // The deadline was seen passed: the wait's drop, at the end of this call, leaves the lines
      // and gives again a notice it held.
      None => Err(RecvTimeoutError::Timeout),
    }
  }

  /// Closes the channel, as [`Sender::close`](crate::Sender::close) does. What is queued can
  /// still be received.
  #[inline]
  pub fn close(&self) -> bool {
    self.shared.close()
  }

  /// Whether the channel is closed: every lane is, by a close or each alone at its last position.
  #[inline]
  pub fn is_closed(&self) -> bool {
    self.shared.is_closed()
  }

  /// The channel's policy. Its numbers are live: the next choice reads them.
  #[inline]
  pub fn policy(&self) -> &Y {
    self.shared.policy()
  }

  /// A reading of the channel's queues.
  #[inline]
  pub fn snapshot(&self) -> Snapshot<L> {
    self.shared.snapshot()
  }

  /// The channel's senders, read as [`Sender::sender_count`](crate::Sender::sender_count) reads
  /// them: one reading, true at one instant during the call. Zero, read through a receiver, says
  /// that every sender has gone, and the channel is closed or closing.
  #[inline]
  pub fn sender_count(&self) -> usize {
    self.shared.sender_count()
  }

  /// The channel's receivers: every [`Receiver`]. Read through a receiver, it is at least 1. A
  /// snapshot, as [`sender_count`](Self::sender_count) is: never decide liveness by a count.
  #[inline]
  pub fn receiver_count(&self) -> usize {
    self.shared.receiver_count()
  }

  /// Whether `other` is a receiver of the same channel: an identity, true for as long as both
  /// live. Two channels made from equal options are not the same channel.
  #[inline]
  pub fn same_channel(&self, other: &Self) -> bool {
    Arc::ptr_eq(&self.shared, &other.shared)
  }

  /// This receiver as a [`Stream`](futures_core::Stream) of what it receives: a
  /// [`RecvStream`](crate::stream::RecvStream), which is [`recv`](Self::recv) again and again,
  /// and ends once every lane is closed and empty. The stream owns the receiver, and gives it back
  /// by reference, [`get_ref`](crate::stream::RecvStream::get_ref); clone the receiver first to
  /// keep one.
  ///
  /// A stream that is woken must be polled promptly, or dropped, as a receive must: its
  /// documentation says how a `select!` in a loop keeps that.
  ///
  /// ```no_run
  /// use core::{future::poll_fn, pin::Pin};
  ///
  /// use futures_core::Stream;
  ///
  /// async fn sum(rx: fairlane::Receiver<u64>) -> u64 {
  ///   let mut stream = rx.into_stream();
  ///   let mut sum = 0;
  ///   while let Some(received) = poll_fn(|cx| Pin::new(&mut stream).poll_next(cx)).await {
  ///     sum += received.into_item();
  ///   }
  ///   sum
  /// }
  /// ```
  #[cfg(feature = "futures-core")]
  #[cfg_attr(docsrs, doc(cfg(feature = "futures-core")))]
  #[inline]
  pub fn into_stream(self) -> crate::stream::RecvStream<T, L, Y> {
    crate::stream::RecvStream::new(self)
  }
}

impl<T, L: Lane, Y: Policy<L>> Clone for Receiver<T, L, Y> {
  #[inline]
  fn clone(&self) -> Self {
    self.shared.add_receiver();
    Self {
      shared: self.shared.clone(),
    }
  }
}

impl<T, L: Lane, Y: Policy<L>> Drop for Receiver<T, L, Y> {
  /// The last one closes the channel and drops what is queued, as a `Vec` drops its items: if a
  /// destructor panics, the rest are still dropped, and their room given back, while it unwinds,
  /// and a second panic aborts the process.
  #[inline]
  fn drop(&mut self) {
    self.shared.drop_receiver();
  }
}

impl<T, L: Lane, Y: Policy<L>> fmt::Debug for Receiver<T, L, Y> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("Receiver")
      .field("closed", &self.is_closed())
      .finish_non_exhaustive()
  }
}

/// A receive's wait: its place in the line of each lane its quota admits.
///
/// - **To sleep** it joins the line of each lane, then looks again. Each place goes into the
///   future the moment it exists, so that a panic on a later lane, a waker clone's or a line's that
///   cannot grow, leaves the earlier places to the poll's [`Unwind`].
/// - **On waking** it leaves every line, spending its notifications, and takes.
/// - **Wherever its poll unwinds,** the [`Unwind`] leaves every line the receive is in: as a return
///   leaves them where its take had taken an item, its notification spent, and else as a dropped
///   receive does, its notification passed on. It runs the chain where the receive had spent its
///   notifications, or its take had taken an item, and the take unwound; then the reserves the
///   take granted are woken. A future polled again after joins every line afresh, before it can
///   wait.
/// - **Dropped while it waits,** it leaves every line and gives again the notice it held. Every
///   line is left first, each under its own lock; then the wakers it let go run, each under its
///   own catch. So a waker that panics leaves no place behind, and the notice of a place left
///   behind would be held, by a receive no one polls, for ever.
pub(crate) struct Arrival<L: Lane> {
  /// Its place in each lane it sleeps on.
  keys: PerLane<Option<Key>, L>,
  /// Its notification identity while it is in the lines, shared by its places: on several lanes
  /// alone. A receive of one lane has none, and its one place's state is its notice.
  receive: Option<Arc<Receive>>,
  /// Whether it is in the lines: from the start of [`sleep`](Self::sleep) to its
  /// [`leave`](Self::leave). Every unwind leaves every line, so it is in the line of every lane
  /// its quota admits exactly while this is true.
  asleep: bool,
}

impl<L: Lane> Arrival<L> {
  pub(crate) fn new() -> Self {
    Self {
      keys: PerLane::from_array(Array::from_fn(|_| None)),
      receive: None,
      asleep: false,
    }
  }

  /// Joins the line of every lane `quota` admits. It is called only from outside the lines: a
  /// panic on a later lane leaves the earlier places to the poll's [`Unwind`], which leaves every
  /// line.
  ///
  /// A receive whose quota admits one lane joins with no identity: its place's state is its
  /// notice. One whose quota admits several takes an identity from its thread's pool, before its
  /// first place, each time it joins the lines.
  fn sleep<T, Y: Policy<L>>(&mut self, shared: &Shared<T, L, Y>, quota: &Quota<L>, waker: &Waker) {
    debug_assert!(
      !self.asleep,
      "a receive joins the lines only from outside them"
    );
    let several = (0..lane_count::<L>())
      .filter(|&index| quota.admits_at(index))
      .nth(1)
      .is_some();
    let receive = several.then(pool::take);
    self.receive = receive.clone();
    self.asleep = true;
    for (index, key) in self.keys.as_mut_slice().iter_mut().enumerate() {
      if quota.admits_at(index) {
        debug_assert!(key.is_none(), "every unwind left every line");
        let fresh = waker.clone();
        *key = Some(
          shared
            .lane_at(index)
            .arrivals
            .listen(fresh, receive.clone()),
        );
      }
    }
  }

  /// Whether a lane's notification has come.
  fn woken<T, Y: Policy<L>>(
    &self,
    shared: &Shared<T, L, Y>,
    waker: &Waker,
    wakes: &mut Wakes,
  ) -> bool {
    self.keys.as_slice().iter().enumerate().any(|(index, key)| {
      key
        .as_ref()
        .is_some_and(|key| shared.lane_at(index).arrivals.woken(key, waker, wakes))
    })
  }

  /// Leaves every line: spending the notifications it holds (`spend`), or passing them on.
  ///
  /// Every line is left before any waker it lets go runs: a waker that blocks then holds up no
  /// lane of this receive's, and a notification can no longer come to a place it is leaving.
  ///
  /// - **With an identity,** the identity's swap answers the lane whose notice it held, before any
  ///   lock, and no line gives it a notice after it. Once every line is left, with no lock held,
  ///   the identity goes back to its thread's pool, unless a place still holds it.
  /// - **With none,** a receive of one lane, its one place's leave answers the notice it held: its
  ///   state, read in the hold of the lock that frees the place. A close's notice reads as held
  ///   too. Passed on, it finds nobody queued, since the close stored the count at zero; or it
  ///   wakes one receive that joined after the close, which then reads the lane ended.
  fn leave<T, Y: Policy<L>>(&mut self, shared: &Shared<T, L, Y>, spend: bool, wakes: &mut Wakes) {
    if !self.asleep {
      return;
    }
    self.asleep = false;
    // First the identity, so that no line gives the receive a notice while it leaves.
    let receive = self.receive.take();
    let mut held = receive.as_ref().and_then(|receive| receive.leave());
    let mut stored: PerLane<Option<Waker>, L> = PerLane::from_array(Array::from_fn(|_| None));
    for (index, key) in self.keys.as_mut_slice().iter_mut().enumerate() {
      if let Some(key) = key.take() {
        let (waker, notified) = shared.lane_at(index).arrivals.leave(key);
        stored.as_mut_slice()[index] = waker;
        if receive.is_none() && notified {
          held = Some(index);
        }
      }
    }
    // Every line is left, and no lock is held.
    if let Some(receive) = receive {
      pool::put(receive);
    }
    // A notice not spent is given again in its lane, once every line is left.
    let passed = held.filter(|_| !spend).and_then(|lane| shared.notify(lane));
    for waker in stored.as_mut_slice() {
      wakes.discard(waker.take());
    }
    wakes.wake(passed);
  }

  /// Polls a single receive of any lane to its end: `recv`'s, and a stream's.
  ///
  /// A receive in no line looks first through the door that never waits; only where that finds
  /// nothing does the poll make its guards and wait ([`wait`](Self::wait)). So a poll that finds
  /// an item, or the lane ended, at once makes no guard and no `Wakes`. That door's own guard
  /// serves here: a receive in no line has no line to leave, and where the door's take unwinds
  /// after its item, the guard chains, and the grants are woken after it.
  #[inline]
  pub(crate) fn poll_one<T, Y: Policy<L>>(
    &mut self,
    shared: &Shared<T, L, Y>,
    cx: &mut Context<'_>,
  ) -> Poll<Result<Received<T, L>, Ended>> {
    let quota = Quota::up_to(1);
    if !self.asleep {
      match shared.try_receive_one(&quota) {
        Ok(Some(received)) => return Poll::Ready(Ok(received)),
        Err(ended) => return Poll::Ready(Err(ended)),
        Ok(None) => {}
      }
    }
    let mut slot = None;
    match self.wait(shared, &quota, cx, &mut slot) {
      Poll::Pending => Poll::Pending,
      Poll::Ready(Ok(_)) => match slot {
        Some(received) => Poll::Ready(Ok(received)),
        None => Poll::Pending,
      },
      Poll::Ready(Err(_)) => Poll::Ready(Err(Ended::new())),
    }
  }

  /// Polls a batch to its end, as [`poll_one`](Self::poll_one) polls a single receive: a receive
  /// in no line looks first through the door that never waits, under that door's own guard, and
  /// waits only where that finds nothing.
  #[inline]
  pub(crate) fn poll<T, Y: Policy<L>>(
    &mut self,
    shared: &Shared<T, L, Y>,
    quota: &Quota<L>,
    cx: &mut Context<'_>,
    collector: &mut impl Collector<T, L>,
  ) -> Poll<Result<NonZeroUsize, RecvManyError>> {
    if !quota.admits_any() {
      return Poll::Ready(Err(RecvManyError::EmptyQuota));
    }
    if !self.asleep {
      match shared.try_receive(quota, collector) {
        Took::Items(held) => return Poll::Ready(Ok(held)),
        Took::Ended => return Poll::Ready(Err(RecvManyError::Ended)),
        Took::Nothing => {}
      }
    }
    self.wait(shared, quota, cx, collector)
  }

  /// The receive's wait, under its three guards. Entered in no line, it comes from a look that has
  /// just found nothing: it joins its lines first, and then looks again, in them. Entered in its
  /// lines, it looks first. Where it finds itself notified and nothing to take, it leaves its lines
  /// with its notices spent, takes once in no line, and joins again where that take finds nothing.
  /// A poll that joined, and whose look again found nothing, answers `Pending` with no read of its
  /// places: the wake of any notice given since is on its way to the waker it stored.
  fn wait<T, Y: Policy<L>>(
    &mut self,
    shared: &Shared<T, L, Y>,
    quota: &Quota<L>,
    cx: &mut Context<'_>,
    collector: &mut impl Collector<T, L>,
  ) -> Poll<Result<NonZeroUsize, RecvManyError>> {
    // Declared first, so that on an unwind it is dropped last: the granted reserves are woken once
    // the guard below has left the lines and chained.
    let mut granted = Granted::new(shared);
    let mut wakes = Wakes::new();
    // Declared after `wakes`, so that an unwind leaves the lines before the wakers `wakes` holds
    // are dropped; and after `granted`, so that the chain a take owes runs before any granted
    // reserve is woken.
    let mut unwind = Unwind {
      arrival: self,
      shared,
      quota,
      spent: false,
      taken: false,
      armed: true,
    };
    // Whether this poll joined the lines.
    let mut joined = false;
    let polled = loop {
      if !unwind.arrival.asleep {
        unwind.arrival.sleep(shared, quota, cx.waker());
        joined = true;
      }
      // The look again, in its lines.
      if let Some(answer) = unwind.look(collector, &mut granted, &mut wakes) {
        break answer;
      }
      // The poll that joined answers `Pending` here, with no read of its places, and takes no
      // lock for it. The join stored a clone of this poll's own waker in each place. A notice given
      // since took that waker out of its place, and wakes it once the notifier has let its lock go,
      // as a close's delivery does: so this task is polled again, and that poll finds its place
      // notified. Reading the places here would learn only what that wake already carries.
      if joined {
        break Poll::Pending;
      }
      // A later poll reads its places under their locks: to learn of a notice, and to put a new
      // waker in where the task's waker has changed.
      if !unwind.arrival.woken(shared, cx.waker(), &mut wakes) {
        break Poll::Pending;
      }
      unwind.arrival.leave(shared, true, &mut wakes);
      unwind.spent = true;
      // One take in no line, as a receive that has just left its lines: it answers what that take
      // finds, and where it finds nothing, the receive joins its lines again.
      if let Some(answer) = unwind.look(collector, &mut granted, &mut wakes) {
        break answer;
      }
    };
    if polled.is_ready() {
      unwind.armed = false;
      drop(unwind);
      // After the receive has left its lines and chained.
      granted.run();
      wakes.finish();
    } else {
      // The receive waits in its lines: its guard stays armed until `wakes` has run. A waker the
      // poll let go, as the one a new waker replaced, may have panicked in its drop, and that
      // panic, raised here, leaves the lines as every unwind of a receive does. A take that found
      // nothing granted nobody: `granted` holds nothing.
      wakes.finish();
      unwind.armed = false;
    }
    polled
  }

  /// The receive is dropped: it leaves every line, passing on what it was notified of. A receive in
  /// no line returns at once, and makes no `Wakes`.
  pub(crate) fn drop_wait<T, Y: Policy<L>>(&mut self, shared: &Shared<T, L, Y>) {
    if !self.asleep {
      return;
    }
    let mut wakes = Wakes::new();
    self.leave(shared, false, &mut wakes);
    wakes.finish();
  }
}

/// The future of [`Receiver::recv_many`].
///
/// # Panics
///
/// Where it is polled after it has answered.
#[must_use = "a future does nothing unless polled"]
pub struct RecvMany<'a, T, L: Lane, Y: Policy<L>> {
  shared: &'a Shared<T, L, Y>,
  into: &'a mut Vec<Received<T, L>>,
  quota: Quota<L>,
  wait: Arrival<L>,
  answered: bool,
}

impl<T, L: Lane, Y: Policy<L>> RecvMany<'_, T, L, Y> {
  #[inline]
  pub(crate) fn answered(&self) -> bool {
    self.answered
  }

  #[inline]
  pub(crate) fn poll_wait(
    &mut self,
    cx: &mut Context<'_>,
  ) -> Poll<Result<NonZeroUsize, RecvManyError>> {
    self
      .wait
      .poll(self.shared, &self.quota, cx, &mut *self.into)
  }
}

/// No field is pinned: the future moves items out, never keeps one in place.
impl<T, L: Lane, Y: Policy<L>> Unpin for RecvMany<'_, T, L, Y> {}

impl<T, L: Lane, Y: Policy<L>> Future for RecvMany<'_, T, L, Y> {
  type Output = Result<NonZeroUsize, RecvManyError>;

  #[inline]
  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    if this.answered() {
      polled_after_answer("RecvMany");
    }
    let polled = this.poll_wait(cx);
    if polled.is_ready() {
      this.answered = true;
    }
    polled
  }
}

impl<T, L: Lane, Y: Policy<L>> Drop for RecvMany<'_, T, L, Y> {
  #[inline]
  fn drop(&mut self) {
    self.wait.drop_wait(self.shared);
  }
}

impl<T, L: Lane, Y: Policy<L>> fmt::Debug for RecvMany<'_, T, L, Y> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("RecvMany")
      .field("quota", &self.quota)
      .finish_non_exhaustive()
  }
}

/// The future of [`Receiver::recv`].
///
/// # Panics
///
/// Where it is polled after it has answered.
#[must_use = "a future does nothing unless polled"]
pub struct Recv<'a, T, L: Lane, Y: Policy<L>> {
  shared: &'a Shared<T, L, Y>,
  wait: Arrival<L>,
  answered: bool,
}

impl<T, L: Lane, Y: Policy<L>> Recv<'_, T, L, Y> {
  #[inline]
  pub(crate) fn answered(&self) -> bool {
    self.answered
  }

  #[inline]
  pub(crate) fn poll_wait(&mut self, cx: &mut Context<'_>) -> Poll<Result<Received<T, L>, Ended>> {
    self.wait.poll_one(self.shared, cx)
  }
}

/// No field is pinned.
impl<T, L: Lane, Y: Policy<L>> Unpin for Recv<'_, T, L, Y> {}

impl<T, L: Lane, Y: Policy<L>> Future for Recv<'_, T, L, Y> {
  type Output = Result<Received<T, L>, Ended>;

  #[inline]
  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    if this.answered() {
      polled_after_answer("Recv");
    }
    let polled = this.poll_wait(cx);
    if polled.is_ready() {
      this.answered = true;
    }
    polled
  }
}

impl<T, L: Lane, Y: Policy<L>> Drop for Recv<'_, T, L, Y> {
  #[inline]
  fn drop(&mut self) {
    self.wait.drop_wait(self.shared);
  }
}

impl<T, L: Lane, Y: Policy<L>> fmt::Debug for Recv<'_, T, L, Y> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("Recv").finish_non_exhaustive()
  }
}

/// The future of [`Receiver::recv_many_until`].
///
/// # Panics
///
/// Where it is polled after it has answered.
#[must_use = "a future does nothing unless polled"]
pub struct RecvManyUntil<'a, T, L: Lane, Y: Policy<L>, F> {
  door: RecvManyDoor<'a, T, L, Y>,
  until: Until<Batch<'a, T, L>, RecvMany<'a, T, L, Y>, F>,
}

impl<T, L: Lane, Y: Policy<L>, F> RecvManyUntil<'_, T, L, Y, F> {
  #[cfg(feature = "futures-core")]
  #[inline]
  pub(crate) fn answered(&self) -> bool {
    self.until.answered()
  }
}

/// Where a batch goes, and its quota, until the first poll hands them to the wait.
struct Batch<'a, T, L: Lane> {
  into: &'a mut Vec<Received<T, L>>,
  quota: Quota<L>,
}

/// The batched receive with a limit, as the driver takes it.
struct RecvManyDoor<'a, T, L: Lane, Y: Policy<L>> {
  receiver: &'a Receiver<T, L, Y>,
}

/// The wait is `Unpin`, and so is the limit.
impl<T, L: Lane, Y: Policy<L>, F: Unpin> Unpin for RecvManyUntil<'_, T, L, Y, F> {}

impl<T, L: Lane, Y: Policy<L>, F: Future + Unpin> Future for RecvManyUntil<'_, T, L, Y, F> {
  type Output = Result<NonZeroUsize, RecvManyTimeoutError>;

  #[inline]
  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    this.until.poll(&this.door, "RecvManyUntil", cx)
  }
}

impl<'a, T, L: Lane, Y: Policy<L>> Door for RecvManyDoor<'a, T, L, Y> {
  type Start = Batch<'a, T, L>;
  type Wait = RecvMany<'a, T, L, Y>;
  type Output = Result<NonZeroUsize, RecvManyTimeoutError>;

  /// The `try_` door refuses an empty quota. It tries through a reborrow of the batch, which
  /// leaves the stage only where the door must wait: a try that unwinds, as where the policy's
  /// `owed` panics, leaves the batch in the stage, and the door can be polled again, as a
  /// `recv_many` can.
  fn try_once(
    &self,
    stage: &mut Stage<Batch<'a, T, L>, RecvMany<'a, T, L, Y>>,
  ) -> Option<Self::Output> {
    let Stage::Start(batch) = &mut *stage else {
      return None;
    };
    let answer = match self.receiver.try_recv_many(&mut *batch.into, &batch.quota) {
      Err(error) => Err(RecvManyTimeoutError::from(error)),
      Ok(held) => match NonZeroUsize::new(held) {
        Some(held) => Ok(held),
        None => {
          if let Stage::Start(Batch { into, quota }) = mem::replace(stage, Stage::Answered) {
            *stage = Stage::Waiting(self.receiver.recv_many(into, quota));
          }
          return None;
        }
      },
    };
    *stage = Stage::Answered;
    Some(answer)
  }

  fn wait(wait: &mut RecvMany<'a, T, L, Y>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    wait
      .poll_wait(cx)
      .map(|verdict| verdict.map_err(RecvManyTimeoutError::from))
  }

  /// The wait's drop leaves its lines and gives again a notice it held. Nothing was appended.
  fn give_up(wait: RecvMany<'a, T, L, Y>) -> Poll<Self::Output> {
    drop(wait);
    Poll::Ready(Err(RecvManyTimeoutError::Timeout))
  }
}

impl<T, L: Lane, Y: Policy<L>, F> fmt::Debug for RecvManyUntil<'_, T, L, Y, F> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("RecvManyUntil").finish_non_exhaustive()
  }
}

/// The future of [`Receiver::recv_until`].
///
/// # Panics
///
/// Where it is polled after it has answered.
#[must_use = "a future does nothing unless polled"]
pub struct RecvUntil<'a, T, L: Lane, Y: Policy<L>, F> {
  door: RecvDoor<'a, T, L, Y>,
  until: Until<(), Recv<'a, T, L, Y>, F>,
}

impl<T, L: Lane, Y: Policy<L>, F> RecvUntil<'_, T, L, Y, F> {
  #[cfg(feature = "futures-core")]
  #[inline]
  pub(crate) fn answered(&self) -> bool {
    self.until.answered()
  }
}

/// The receive with a limit, as the driver takes it.
struct RecvDoor<'a, T, L: Lane, Y: Policy<L>> {
  receiver: &'a Receiver<T, L, Y>,
}

/// The wait is `Unpin`, and so is the limit.
impl<T, L: Lane, Y: Policy<L>, F: Unpin> Unpin for RecvUntil<'_, T, L, Y, F> {}

impl<T, L: Lane, Y: Policy<L>, F: Future + Unpin> Future for RecvUntil<'_, T, L, Y, F> {
  type Output = Result<Received<T, L>, RecvTimeoutError>;

  #[inline]
  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    this.until.poll(&this.door, "RecvUntil", cx)
  }
}

impl<'a, T, L: Lane, Y: Policy<L>> Door for RecvDoor<'a, T, L, Y> {
  type Start = ();
  type Wait = Recv<'a, T, L, Y>;
  type Output = Result<Received<T, L>, RecvTimeoutError>;

  fn try_once(&self, stage: &mut Stage<(), Recv<'a, T, L, Y>>) -> Option<Self::Output> {
    match self.receiver.try_recv() {
      Ok(Some(received)) => {
        *stage = Stage::Answered;
        Some(Ok(received))
      }
      Err(Ended(_)) => {
        *stage = Stage::Answered;
        Some(Err(RecvTimeoutError::Ended))
      }
      Ok(None) => {
        *stage = Stage::Waiting(self.receiver.recv());
        None
      }
    }
  }

  fn wait(wait: &mut Recv<'a, T, L, Y>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    wait
      .poll_wait(cx)
      .map(|verdict| verdict.map_err(RecvTimeoutError::from))
  }

  /// The wait's drop leaves its lines and gives again a notice it held.
  fn give_up(wait: Recv<'a, T, L, Y>) -> Poll<Self::Output> {
    drop(wait);
    Poll::Ready(Err(RecvTimeoutError::Timeout))
  }
}

impl<T, L: Lane, Y: Policy<L>, F> fmt::Debug for RecvUntil<'_, T, L, Y, F> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("RecvUntil").finish_non_exhaustive()
  }
}
