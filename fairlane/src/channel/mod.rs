//! What the two halves share, and the constructors.

use core::{
  mem,
  num::NonZeroUsize,
  task::{Poll, Waker},
};

use crossbeam_utils::CachePadded;
use hybrid_array::Array;

use crate::{
  arrivals::Arrivals,
  choice::{Choice, table},
  counters::{self, Event},
  error::{Closed, TryReserveError},
  grants::{Cached, Grants, Refusal, Sealed, WAITING, granted},
  lane::{Lane, PerLane, Single, index_of, lane_at, lane_count},
  options::{LaneOptions, Malformed, Options},
  policy::{DefaultPolicy, Policy},
  receiver::Receiver,
  reserves::{Left, Pass, Reserves, Wait},
  ring::{Refused, Ring},
  sender::Sender,
  snapshot::{Reading, Snapshot},
  sync::{Arc, AtomicBool, AtomicU64, AtomicUsize, Mutex, Ordering, lock},
  waiters::{self, Key, State, Waiters},
  wake::{Spare, Staged, Wakes, wake},
};

/// A channel of several lanes, with the default policy: a count and a time, whichever comes first
/// ([`DefaultPolicy`]).
///
/// # Errors
///
/// [`Malformed`], by name: no lane, or more than 256; a [`Lane`] whose indices do not round-trip;
/// an express lane behind one that is not; a capacity that cannot be held as a ring, laid out or
/// allocated.
///
/// # Panics
///
/// The construction reads no clock. Where std has none, as on `wasm32-unknown-unknown`, a commit
/// to a lane that takes stamps ([`Policy::stamp`]) panics in `Instant::now`.
///
/// ```
/// use core::num::NonZeroUsize;
///
/// use fairlane::{Lane, LaneOptions, Options};
///
/// # #[cfg(feature = "derive")] {
/// #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Lane)]
/// enum Urgency {
///   Interactive,
///   Batch,
/// }
///
/// let options = Options::from_fn(|lane| match lane {
///   Urgency::Interactive => LaneOptions::new(NonZeroUsize::new(64).unwrap()),
///   Urgency::Batch => LaneOptions::new(NonZeroUsize::new(1024).unwrap()),
/// });
/// let (tx, rx) = fairlane::channel::<&str, Urgency>(options)?;
/// tx.send_blocking(Urgency::Batch, "later")?;
/// tx.send_blocking(Urgency::Interactive, "now")?;
/// assert_eq!(rx.recv_blocking()?.into_item(), "now");
/// assert_eq!(rx.recv_blocking()?.into_item(), "later");
/// # }
/// # Ok::<(), Box<dyn core::error::Error>>(())
/// ```
pub fn channel<T, L: Lane>(
  options: Options<L>,
) -> Result<Halves<T, L, DefaultPolicy<L>>, Malformed> {
  // The lane count first: the default policy keeps numbers per lane.
  Options::<L>::check_count()?;
  pair(&options, DefaultPolicy::default())
}

/// A channel of several lanes, with `policy` against starvation.
///
/// # Errors
///
/// As [`channel`].
///
/// ```
/// use core::num::{NonZeroU32, NonZeroUsize};
///
/// use fairlane::{LaneOptions, Options, PassLimit};
/// # #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
/// # enum Urgency { Interactive, Batch }
/// # impl fairlane::Lane for Urgency {
/// #   type N = typenum::U2;
/// #   fn index(self) -> usize { self as usize }
/// #   fn from_index(i: usize) -> Option<Self> { [Self::Interactive, Self::Batch].get(i).copied() }
/// #   fn as_str(self) -> &'static str { match self { Self::Interactive => "interactive", Self::Batch => "batch" } }
/// # }
///
/// let options = Options::from_fn(|_| LaneOptions::new(NonZeroUsize::new(4).unwrap()));
/// let policy = PassLimit::new(NonZeroU32::new(2).unwrap());
/// let (tx, rx) = fairlane::channel_with::<&str, Urgency, _>(options, policy)?;
/// for item in ["i1", "i2", "i3"] {
///   tx.try_send(Urgency::Interactive, item)?;
/// }
/// tx.try_send(Urgency::Batch, "b1")?;
/// let got: Vec<&str> = (0..4).map(|_| rx.try_recv().unwrap().unwrap().into_item()).collect();
/// assert_eq!(got, ["i1", "i2", "b1", "i3"]);
/// # Ok::<(), Box<dyn core::error::Error>>(())
/// ```
pub fn channel_with<T, L: Lane, Y: Policy<L>>(
  options: Options<L>,
  policy: Y,
) -> Result<Halves<T, L, Y>, Malformed> {
  pair(&options, policy)
}

/// A bounded channel of one lane, with the default policy, which a channel of one lane never
/// consults.
///
/// # Errors
///
/// [`Malformed::Capacity`] where `capacity` cannot be held as a ring: its power of two, or the
/// ring's cells, do not fit the address space, or the ring's memory cannot be allocated.
///
/// ```
/// use core::num::NonZeroUsize;
///
/// use fairlane::{Closed, Single};
///
/// let (tx, rx) = fairlane::bounded::<u32>(NonZeroUsize::new(8).unwrap())?;
/// tx.send_blocking(Single, 7)?;
/// assert_eq!(rx.recv_blocking()?.into_item(), 7);
/// # Ok::<(), Box<dyn core::error::Error>>(())
/// ```
pub fn bounded<T>(capacity: NonZeroUsize) -> Result<(Sender<T>, Receiver<T>), Malformed> {
  let options = Options::<Single>::from_fn(|Single| LaneOptions::new(capacity));
  pair(&options, DefaultPolicy::default())
}

/// A channel's two halves.
pub(crate) type Halves<T, L, Y> = (Sender<T, L, Y>, Receiver<T, L, Y>);

/// Both halves of a new channel.
pub(crate) fn pair<T, L: Lane, Y: Policy<L>>(
  options: &Options<L>,
  policy: Y,
) -> Result<Halves<T, L, Y>, Malformed> {
  let shared = Arc::new(Shared::new(options, policy)?);
  Ok((Sender::new(shared.clone()), Receiver::new(shared)))
}

/// [`pair`], each lane's positions starting at `start(index)`, as if that many items had been
/// granted, committed and received: how a test reaches the end of a lane's positions. Each lane is
/// moved there before the channel is shared, so nothing is under way in it.
#[cfg(test)]
pub(crate) fn pair_from<T, L: Lane, Y: Policy<L>>(
  options: &Options<L>,
  policy: Y,
  start: impl Fn(usize) -> u64,
) -> Result<Halves<T, L, Y>, Malformed> {
  let mut shared = Shared::new(options, policy)?;
  for (index, state) in shared.fixed.lanes.iter_mut().enumerate() {
    state.skip_to(start(index));
  }
  let shared = Arc::new(shared);
  Ok((Sender::new(shared.clone()), Receiver::new(shared)))
}

/// [`bounded`], its one lane's positions starting at `start`: [`pair_from`].
#[cfg(test)]
pub(crate) fn bounded_from<T>(
  capacity: NonZeroUsize,
  start: u64,
) -> Result<(Sender<T>, Receiver<T>), Malformed> {
  let options = Options::<Single>::from_fn(|Single| LaneOptions::new(capacity));
  pair_from(&options, DefaultPolicy::default(), |_| start)
}

/// One lane's whole state.
///
/// **A lane is closed at one instant: the mark on its ring.** Its room is sealed before that, so
/// that no reserve is granted on a closed lane, and nothing says the lane is closed that has not
/// seen the mark set:
///
/// - a permit's send and a receive read the mark itself;
/// - a reserve reads the seal, which comes first, so it marks the ring before it answers
///   ([`closed`](Self::closed)). It never waits for the close that set the seal: the seal's proof
///   takes no lock, and the mark is the reserve's own to make.
///
/// The room and its line are private to this module for that reason: a door reaches them through
/// the lane, and cannot read the seal as the close.
///
/// **A lane's room is `granted − received`,** and each half lives on the side that moves it: the
/// grant word on the sending side, and the ring's head, or `taken`, on the receiving side
/// ([`received`](Self::received)). A send takes a unit from the word and pushes; a receive gives
/// its room back by taking its item, and writes nothing the sending side writes.
///
/// **Each group of what moves together sits on cache lines of its own,** ten for a lane, so that
/// no write of one group moves another's line:
///
/// - the room's: the grant word and its cache of the lane's limit, written by the senders, and by
///   the reserve line's holder for a grant, a flag or the seal;
/// - the ring's three: its head, written by the receivers; its tail, by the senders; and its fixed
///   fields, by nobody;
/// - `taken`, written on a lane that looks ahead by the choice lock's holder and by the last
///   receiver's drain;
/// - the reserve line's counts, written by the line's slow paths: a receive loads them at each
///   take;
/// - the reserve line, its lock and its waiters, written under its lock;
/// - the arrivals line's counts, of its places queued and of its receives, written by the line's
///   slow paths: a commit loads the first at each item;
/// - the arrivals line, its lock and its waiters, written under its lock;
/// - the fixed fields, the capacity, the lookahead flag and the share, written by nobody once the
///   lane is built: a take that refreshes its cache of the limit reads the flag, and a blocking
///   door at a full cache reads the capacity and the share.
pub(crate) struct LaneState<T, S> {
  pub(crate) ring: Ring<T, S>,
  /// The grant word and its cache of the lane's limit: the senders write it, and the reserve
  /// line's holder for a grant, a flag or the seal. It shares a cache line with no lock.
  grants: CachePadded<Grants>,
  reserves: Reserves,
  pub(crate) arrivals: Arrivals,
  /// On a lane with a lookahead, every item taken out: the lane's `received`, stored by the holder
  /// of the choice lock and by the last receiver's drain, `SeqCst`. On a lane without one, that is
  /// the ring's head.
  pub(crate) taken: CachePadded<AtomicU64>,
  /// What the lane's construction fixed, on a line that no door writes.
  pub(crate) fixed: CachePadded<Fixed>,
}

/// A lane's fields that nothing writes once the lane is built.
pub(crate) struct Fixed {
  /// The units of room the lane holds.
  pub(crate) capacity: usize,
  /// Whether the receiving side pops this lane's oldest item ahead, to read its stamp: exactly
  /// where the lane's ring keeps stamps. That is a lane that is not express, beside another that
  /// is not, under a policy that needs stamps.
  pub(crate) lookahead: bool,
  /// The units that a blocking door at a full cache waits to see freed before it takes with the
  /// truth: an eighth of the capacity, and one where that is less.
  pub(crate) share: usize,
}

impl<T, S> LaneState<T, S> {
  /// A reserve dropped: one that waits leaves the line, passing on a grant it holds. It runs no
  /// waker: it answers the waker its place held and the waker of the reserve its grant passed to,
  /// for the caller to run once its own state changes are done.
  #[inline]
  pub(crate) fn leave_reserve(&self, wait: &mut Wait) -> Left {
    self.reserves.leave(&self.grants, wait)
  }

  /// Makes `waker` the waker of the reserve at `wait` ([`Reserves::rewake`]). It runs no waker: the
  /// one replaced, and a clone not stored, go to `spare`, for the caller to drop once every lock is
  /// let go.
  #[inline]
  pub(crate) fn rewake_reserve(&self, wait: &Wait, waker: &Waker, spare: &mut Spare) {
    self.reserves.rewake(&self.grants, wait, waker, spare);
  }

  /// The first half of a closer: seals the lane's room, and leaves the wakes it owes in their
  /// places, for [`deliver_by_hand`](Self::deliver_by_hand). Answers whether this call sealed the
  /// room.
  #[cfg(all(test, not(loom)))]
  pub(crate) fn seal_by_hand(&self) -> bool {
    self.reserves.close(&self.grants).1
  }

  /// The second half of the closer: delivers every wake owed in the lane's reserve line.
  #[cfg(all(test, not(loom)))]
  pub(crate) fn deliver_by_hand(&self) {
    let mut wakes = Wakes::new();
    self.reserves.dispatch(&mut wakes);
    wakes.finish();
  }

  /// Seals the lane's room, then holds its reserve line's lock until the guard is dropped: a closer
  /// paused inside its hold, its ring not marked yet.
  #[cfg(all(test, not(loom)))]
  pub(crate) fn seal_and_hold(&self) -> crate::sync::MutexGuard<'_, crate::waiters::Waiters> {
    let _sealed = self.reserves.close(&self.grants);
    self.reserves.hold()
  }

  /// Wakes the reserves whose wakes are owed in the lane's line, a chunk at a time, each chunk
  /// after the line's lock: what a pass that granted more than one reserve left for its caller. It
  /// is the delivery of a call that did not seal the lane's room, and it stops at the seal: from
  /// then on, every wake owed in the line is the sealing call's ([`Shared::close`]).
  #[inline]
  pub(crate) fn dispatch_granted(&self, wakes: &mut Wakes) {
    self.reserves.dispatch_granted(&self.grants, wakes);
  }

  /// Every unit ever taken out of the lane's room and not given back: a reading of the grant word,
  /// for the laws.
  #[cfg(test)]
  pub(crate) fn granted(&self) -> u64 {
    granted(self.grants.load())
  }

  /// Keeps what a pass left in `staged`: its first waker, and, where it left more wakes owed, the
  /// wakes owed in the lane's reserve line, taken out now up to the seal, as
  /// [`dispatch_granted`](Self::dispatch_granted) takes them. None runs here.
  pub(crate) fn stage(&self, pass: Pass, staged: &mut Staged) {
    staged.keep(pass.first);
    if pass.more {
      self
        .reserves
        .take_granted(&self.grants, |waker| staged.keep(Some(waker)));
    }
  }
}

/// The lane's room: its one reading of `received`, the take, and the give-backs, each of which
/// can run a pass.
impl<T, S: Copy> LaneState<T, S> {
  /// Every item ever taken out of the lane: the lane's one reading of `received`, a `SeqCst` load.
  /// On a lane that looks ahead it is `taken`, which the holder of the choice lock stores at each
  /// take; elsewhere it is the ring's head, which each pop moves. A pop into the lookahead moves
  /// the head and nothing else: the item keeps its room until it is taken.
  #[inline]
  pub(crate) fn received(&self) -> u64 {
    if self.fixed.lookahead {
      self.taken.load(Ordering::SeqCst)
    } else {
      self.ring.received()
    }
  }

  /// The take, with its three refusals: sealed, a reserve in line, full. A refusal by `WAITING`
  /// is decided on the grant word alone, and one by the count on the truth of the lane's limit.
  #[inline]
  pub(crate) fn try_take(&self) -> Result<(), Refusal> {
    self.grants.try_take(|| self.received())
  }

  /// One unit back to the lane with no item: one read-modify-write of the grant word, which reads
  /// `WAITING` in the same step. Where it does, the pass runs before this returns; where it does
  /// not, one load of the count of reserves in line follows, and the pass runs where it reads one.
  /// Answers what the pass left, for the caller to run once its own state changes are done.
  #[inline]
  pub(crate) fn release(&self) -> Pass {
    self.reserves.release(&self.grants, || self.received())
  }

  /// [`release`](Self::release), for a caller with no other state to change: a permit's drop, a
  /// unit's, a commit guard's. The pass's first waker is woken and, where it left more wakes owed,
  /// the line is dispatched up to its seal ([`dispatch_granted`](Self::dispatch_granted)), each
  /// under one `Wakes`' catch. Where the pass left nothing, no `Wakes` is made.
  pub(crate) fn release_and_wake(&self) {
    let Pass { first, more } = self.release();
    if first.is_none() && !more {
      return;
    }
    let mut wakes = Wakes::new();
    wakes.wake(first);
    if more {
      self.dispatch_granted(&mut wakes);
    }
    wakes.finish();
  }

  /// [`release`](Self::release), its wakers kept in `staged`, for a caller that runs them later:
  /// the fan-out's give-backs.
  pub(crate) fn release_into(&self, staged: &mut Staged) {
    let pass = self.release();
    self.stage(pass, staged);
  }

  /// A receive's half of the room, once it has taken items of this lane: their room is back at
  /// their pops, or at the store of `taken`. One load of `in_line`, and the pass where it is not
  /// zero. Answers what the pass left, for the receive to run after it has left its lines and
  /// chained.
  #[inline]
  pub(crate) fn after_receive(&self) -> Pass {
    self
      .reserves
      .after_receive(&self.grants, || self.received())
  }

  /// Moves an unused lane's positions on to `start`, as if `start` items had been granted,
  /// committed and received: its ring, its grant word and the word's cache, and `taken`. How a
  /// test reaches the end of a lane's positions; `start` may be one past the last.
  ///
  /// It takes the lane by `&mut`, so it runs before the channel is shared ([`pair_from`]): no
  /// receive, and no run of the ring, is under way.
  #[cfg(test)]
  fn skip_to(&mut self, start: u64) {
    self.ring.skip_to(start);
    self.grants.skip_to(start);
    self.taken.store(start, Ordering::SeqCst);
  }
}

/// The doors that can find the lane closed, and the close itself: each reaches the ring's mark.
impl<T, S: Copy> LaneState<T, S> {
  /// One unit of room now, or why not. A refusal by a reserve in line and one by the count both
  /// answer `Full`.
  pub(crate) fn try_reserve(&self) -> Result<(), TryReserveError> {
    self.reserved(self.try_take())
  }

  /// [`try_reserve`](Self::try_reserve), for a blocking door that parks where it is refused. The
  /// take is made again, under one bounded backoff, while a reserve in line refuses it, and while
  /// its cache of the lane's limit reads full and the pop that frees a share of the lane has not
  /// finished.
  ///
  /// - **Behind a line,** a refusal by `WAITING` reads the grant word alone, so the spin reads no
  ///   line of the receiving side.
  /// - **At a full cache,** the door loads no `received`, the receiving side's line, while it
  ///   waits. It watches one cell of the ring, that of the pop that frees a share of the lane past
  ///   the units out ([`watched`](Self::watched)). A pop stores its cell's next sequence once it
  ///   has moved the head past it, so the door learns that a share is free from a cell that the
  ///   receiving side writes once on that lap. Once the cell reads freed, or the backoff
  ///   completes, it takes with the truth, as `try_reserve` does.
  /// - **The take with the truth is the door's last,** and its answer, whatever it is, is the
  ///   door's. It is the only take that refuses by the count, and a turn after it would load
  ///   `received` again, and so at every turn. A seal ends the door too, and so does the backoff's
  ///   end behind a line.
  /// - **It holds nothing:** no unit and no place, and a send's item is not moved while it waits.
  ///   It passes no reserve in line, since every take is refused while one waits.
  /// - **The cell decides nothing:** no refusal, grant or wake rests on it. One that reads freed
  ///   early costs a take with the truth, which may refuse; one that reads freed late costs the
  ///   rest of the bound. On a lane that looks ahead the head runs ahead of `received` by the item
  ///   that the choice holds ahead, one at most, so the cell can read freed one item early.
  #[cfg(not(loom))]
  pub(crate) fn reserve_behind_a_line(&self) -> Result<(), TryReserveError> {
    let backoff = crossbeam_utils::Backoff::new();
    loop {
      match self.grants.try_take_cached() {
        Ok(()) => return Ok(()),
        Err(Cached::Refused(Refusal::Waiting)) if !backoff.is_completed() => {
          counters::hit(Event::DoorSpin);
          #[cfg(test)]
          let _ = SNOOZES.try_with(|snoozes| snoozes.set(snoozes.get() + 1));
          backoff.snooze();
          #[cfg(test)]
          run_after_a_snooze();
        }
        Err(Cached::Refused(refusal)) => return self.reserved(Err(refusal)),
        Err(Cached::Full { granted }) => {
          // The bound: once the backoff is spent, the truth, and its answer.
          if backoff.is_completed() {
            return self.reserved(self.try_take());
          }
          if self.ring.freed(self.watched(granted)) {
            counters::hit(Event::EdgeFreed);
            return self.reserved(self.try_take());
          }
          counters::hit(Event::EdgeWait);
          #[cfg(test)]
          let _ = SNOOZES.try_with(|snoozes| snoozes.set(snoozes.get() + 1));
          backoff.snooze();
          #[cfg(test)]
          run_after_a_snooze();
        }
      }
    }
  }

  /// The position whose pop frees a share of the lane past `granted` units out: the cell that a
  /// blocking door at a full cache watches. `granted` is the count of the word that the door's take
  /// compared with the cache, and found full beside it.
  ///
  /// The lane holds `granted − received` units, so a share of its room is free once `received`
  /// reaches `granted − capacity + share`: once the pop of the position just below that has moved
  /// the head past it.
  ///
  /// - **The word's count, not the cache's limit.** A grant by a pass adds a unit to the word and
  ///   leaves the cache where it was, so a position made from the cache's limit can name a pop
  ///   that finished long ago. A sender that parked and was granted would read that pop freed at
  ///   its next send, take with the truth, be refused, and park again: on a lane of one unit, at
  ///   every unit. Where the cache's limit is the word's count, the two positions are one.
  /// - **It is never below zero:** the take answers a full cache only where `granted` is at least
  ///   the cache's limit, and every value of the cache is some `received` plus the capacity.
  /// - **It is at most a share of pops past the head:** each step that raises `granted` keeps it
  ///   at most `received + capacity`, and `received` never goes back. Where some of the units out
  ///   are not items yet, the watched pop waits for their sends too, and the door may wait out its
  ///   bound.
  #[inline]
  fn watched(&self, granted: u64) -> u64 {
    granted - self.fixed.capacity as u64 + (self.fixed.share as u64 - 1)
  }

  /// The position that this lane's blocking door would watch now: its take on the cache alone,
  /// and where that reads full, the position it watches. `None` where the take answers anything
  /// else. A law asks it of a full lane: elsewhere the take can succeed, and its unit is then out.
  #[cfg(test)]
  pub(crate) fn edge(&self) -> Option<u64> {
    match self.grants.try_take_cached() {
      Err(Cached::Full { granted }) => Some(self.watched(granted)),
      _ => None,
    }
  }

  /// Under loom a door does not spin: it takes once, as [`try_reserve`](Self::try_reserve) does.
  #[cfg(loom)]
  pub(crate) fn reserve_behind_a_line(&self) -> Result<(), TryReserveError> {
    self.try_reserve()
  }

  /// A take's answer as the doors give it. A refusal by a reserve in line and one by the count
  /// both answer `Full`; a seal answers `Closed` through the lane, which marks its ring first.
  #[inline]
  fn reserved(&self, taken: Result<(), Refusal>) -> Result<(), TryReserveError> {
    match taken {
      Ok(()) => Ok(()),
      Err(Refusal::Waiting | Refusal::Full) => Err(TryReserveError::Full),
      Err(Refusal::Sealed) => {
        // The word was read sealed, and the lane is closed only at its ring's mark: the answer
        // comes from the lane, which makes the mark first.
        let _: Closed = self.closed(self.reserves.close(&self.grants).0);
        Err(TryReserveError::Closed)
      }
    }
  }

  /// Polls the reserve at `wait`, of the channel at `channel`, to its verdict. Wakers it no longer
  /// needs go to `spare`, which the caller drops once it owns the verdict.
  pub(crate) fn poll_reserve(
    &self,
    wait: &mut Wait,
    waker: &Waker,
    spare: &mut Spare,
    channel: usize,
  ) -> Poll<Result<(), Closed>> {
    self
      .reserves
      .poll(
        &self.grants,
        || self.received(),
        wait,
        waker,
        spare,
        channel,
      )
      .map_err(|sealed| self.closed(sealed))
  }

  /// Closes the lane: seals its room, then marks its ring. It is the one sequence every close
  /// runs. A second call changes nothing. Answers whether THIS call sealed the room.
  ///
  /// **The call that sealed the room delivers every wake owed in the lane's reserve line from the
  /// seal on,** its close's and any a grant pass left there: a call that did not seal takes none
  /// out after it ([`dispatch_granted`](Self::dispatch_granted)). A call that finds the room
  /// sealed takes no lock of the reserve line, so it never waits for the closer that sealed, which
  /// may be paused inside that lock. The wakes of the receivers in the lane's arrivals are every
  /// caller's to deliver.
  fn close(&self) -> bool {
    let (sealed, mine) = self.reserves.close(&self.grants);
    self.mark(&sealed);
    mine
  }

  /// The answer to a reserve that found the lane's room sealed: `Closed`, once the ring is marked.
  /// The seal comes before the mark, and the mark is the close, so the reserve makes the mark
  /// itself rather than answer ahead of it, or wait for the close that set the seal.
  fn closed(&self, sealed: Sealed) -> Closed {
    self.mark(&sealed);
    Closed::new()
  }

  /// Marks the ring of a lane whose room is sealed: the lane's close instant. No other code marks
  /// a ring.
  #[inline]
  fn mark(&self, sealed: &Sealed) {
    self.ring.close(sealed);
  }
}

/// A permit's unit while its commit runs. Dropped, as on an unwind out of the policy's `stamp`, it
/// gives the unit back, and wakes the reserve the unit is granted to.
///
/// A settle takes it by value instead, and consumes it by one of its two forms. So no path of a
/// settle has an armed guard beside a give-back, which would be one unit given back twice, and a
/// lane over its capacity.
///
/// It is bounded as its drop is: a give-back that can run a pass reads the lane's `received`.
struct Refund<'a, T, S: Copy>(&'a LaneState<T, S>);

impl<T, S: Copy> Refund<'_, T, S> {
  /// The push claimed its position: the unit is the item's room now, and nothing goes back.
  #[inline]
  fn spend(self) {
    mem::forget(self);
  }

  /// The push was refused: the one give-back. The guard is disarmed first, and the unit given back
  /// only then, so that not even an unwind out of the give-back finds the guard armed.
  ///
  /// It runs no pass, and loads no count of reserves in line. A push is refused by a closed lane,
  /// whose room was sealed before its ring was marked, or by a spent lane, which the settle shuts
  /// first. Either way the word reads `SEALED`, and the seal cleared `WAITING`, which never stands
  /// beside it: the give-back reads no reserve in line. Nor is a join inside its look: a join reads
  /// the seal under the line's lock before it counts a place, and a look that came before the seal
  /// ended before the seal took that lock. So nobody is owed a pass. A settle is no drop, so the
  /// check below never runs during an unwind. It checks the flag alone: the seal stores the
  /// count's zero after its step on the word, and a push can be refused between the two.
  #[inline]
  fn give_back(self) {
    let state = self.0;
    mem::forget(self);
    let read = state.grants.give_back();
    debug_assert!(
      read & WAITING == 0,
      "a refused push's give-back read a reserve in line"
    );
  }
}

impl<T, S: Copy> Drop for Refund<'_, T, S> {
  /// An unwind out of the policy's `stamp`, on a lane that may be open: the unit goes back, and is
  /// granted to a reserve in line where one waits.
  fn drop(&mut self) {
    self.0.release_and_wake();
  }
}

/// What a settle leaves its caller to run, once the caller's own state changes are done. No waker
/// ran in the settle.
#[must_use = "the waker is to be woken, and a shut lane's wakes dispatched"]
pub(crate) struct Settled {
  /// The waker of the receive the landing notified: to be woken. A refused push's give-back grants
  /// nobody, so it leaves none.
  pub(crate) waker: Option<Waker>,
  /// What the lane left owed, where the settle shut it, its positions spent: to be dispatched.
  pub(crate) shut: Option<Shut>,
}

/// What the close of one lane left owed: the lane, whether this call sealed its room, and whether
/// it read every lane closed and ran the channel's `finish`. [`Shared::dispatch_lane`] delivers
/// it.
#[must_use = "a shut lane's wakes are to be dispatched"]
pub(crate) struct Shut {
  index: usize,
  /// This call sealed the lane's room, so it owes the wakes of the reserves in the lane's line. A
  /// call that found the room sealed owes none, and takes no lock of that line.
  sealed: bool,
  /// This call read every lane closed, and ran `finish`: it owes the `closed()` futures their
  /// wakes. Two calls can both read it, where one marks its lane and another marks the last lane
  /// before the first looks. Each then runs `finish`, which changes nothing a second time, and
  /// each delivers the wakes it finds owed.
  last: bool,
  /// The channel that shut the lane, checked in debug builds where the token is dispatched. A
  /// token dispatched on another channel would wake that channel's lines, and leave its own
  /// lane's waiters asleep.
  #[cfg(debug_assertions)]
  channel: usize,
}

/// Allocates `value` on the heap, answering `None` where the system refuses its memory.
fn boxed<E>(value: E) -> Option<Box<[E; 1]>> {
  let mut slot = Vec::new();
  slot.try_reserve_exact(1).ok()?;
  slot.push(value);
  let slice: Box<[E]> = slot.into_boxed_slice();
  Box::<[E; 1]>::try_from(slice).ok()
}

/// A boxed, cache-padded multi-lane choice lock.
type ChoiceLock<T, L, S> = Box<[CachePadded<Mutex<Choice<T, L, S>>>; 1]>;

/// What every door reads, written by no door once the channel is built.
struct SharedFixed<T, L: Lane, Y: Policy<L>> {
  /// One state per lane, by index, on the heap: a channel of many lanes is built without an array
  /// of lane states on the stack.
  lanes: Box<[LaneState<T, Y::Stamp>]>,
  /// Each index's lane, read once at the construction: the receiving side never calls back into
  /// `Lane` to name an item's lane. On the heap, built one lane at a time, as the lane states are:
  /// a large lane type makes no large table on the stack.
  names: Box<[L]>,
  /// Each lane's express flag, as the options resolved it.
  express: PerLane<bool, L>,
  /// The receiving side's lock, for two lanes or more: the passed-over counts and the lookahead,
  /// on a heap cache line of its own so senders never share a line with it. `None` for one lane,
  /// which allocates nothing for it.
  choice: Option<ChoiceLock<T, L, Y::Stamp>>,
  policy: Y,
}

/// The handle counts and close flags, written by handle clones, drops and close.
struct Handles {
  senders: AtomicUsize,
  receivers: AtomicUsize,
  /// Set by the first `close` of a channel that is not closed yet, so that one call at most
  /// answers `true`.
  closing: AtomicBool,
  /// Set once every lane is marked, by a close or by the last lane to close alone: the memo of
  /// `is_closed`, which reads the marks themselves until it is stored.
  closed: AtomicBool,
}

/// What the channel's two halves share.
///
/// **Each group of what moves together sits on cache lines of its own,** so that no write of a
/// take, a handle or a close moves the line that a send reads, and the `Arc`'s own counts sit on
/// a line ahead of `Shared` too:
///
/// - the fixed fields (`lanes`, `names`, `express`, `choice`, `policy`), written by no door once
///   the channel is built;
/// - the choice lock, on a heap allocation of its own for two lanes or more (`None` for one
///   lane);
/// - the handles' counts and close flags, written by handle clones, drops and close;
/// - the closers line, its lock and its waiters, written under its lock.
pub(crate) struct Shared<T, L: Lane, Y: Policy<L>> {
  fixed: CachePadded<SharedFixed<T, L, Y>>,
  handles: CachePadded<Handles>,
  /// The `closed()` futures that wait, notified once the channel is closed.
  closers: CachePadded<Mutex<Waiters>>,
}

impl<T, L: Lane, Y: Policy<L>> Shared<T, L, Y> {
  fn new(options: &Options<L>, policy: Y) -> Result<Self, Malformed> {
    options.check()?;
    let count = lane_count::<L>();
    let lanes = count >= 2;
    let express = PerLane::from_array(Array::from_fn(|index| options.is_express_at(index)));
    // The policy is asked once, so that a lane's ring and its lookahead cannot differ.
    let needs_stamp = policy.needs_stamp();
    // The policy is asked only of two lanes or more that are not express, so no choice reads the
    // stamp of an express lane, or of the one lane that is not.
    let plain = (0..count).filter(|&index| !*express.at(index)).count();
    let stamped = |index: usize| needs_stamp && !*express.at(index) && plain >= 2;
    let capacity = |index: usize| options.lane_at(index).capacity().get();
    // Every ring's layout is checked before the first ring is allocated, so a lane that cannot be
    // held is refused with nothing built.
    if let Some(index) =
      (0..count).find(|&index| !Ring::<T, Y::Stamp>::fits(capacity(index), stamped(index)))
    {
      return Err(Malformed::Capacity(index));
    }
    // Each table is reserved fallibly, and filled within what was reserved, so that boxing it
    // reuses the allocation. A table that spans every lane is refused as lane 0's.
    let mut states = Vec::new();
    states
      .try_reserve_exact(count)
      .map_err(|_| Malformed::Capacity(0))?;
    for index in 0..count {
      states.push(LaneState {
        ring: Ring::new(capacity(index), stamped(index)).ok_or(Malformed::Capacity(index))?,
        grants: CachePadded::new(Grants::new(capacity(index))),
        reserves: Reserves::new(),
        arrivals: Arrivals::new(),
        taken: CachePadded::new(AtomicU64::new(0)),
        fixed: CachePadded::new(Fixed {
          capacity: capacity(index),
          lookahead: stamped(index),
          share: (capacity(index) / 8).max(1),
        }),
      });
    }
    let names = table(count, lane_at::<L>).ok_or(Malformed::Capacity(0))?;
    let choice = if lanes {
      let choice = Choice::new().ok_or(Malformed::Capacity(0))?;
      Some(boxed(CachePadded::new(Mutex::new(choice))).ok_or(Malformed::Capacity(0))?)
    } else {
      None
    };
    let shared = Self {
      fixed: CachePadded::new(SharedFixed {
        lanes: states.into_boxed_slice(),
        names,
        express,
        choice,
        policy,
      }),
      handles: CachePadded::new(Handles {
        senders: AtomicUsize::new(1),
        receivers: AtomicUsize::new(1),
        closing: AtomicBool::new(false),
        closed: AtomicBool::new(false),
      }),
      closers: CachePadded::new(Mutex::new(Waiters::new())),
    };
    shared.warm();
    Ok(shared)
  }

  /// Takes every lock once, before the channel is shared: each lock's first use is at construction.
  fn warm(&self) {
    for state in self.fixed.lanes.iter() {
      state.reserves.warm();
      state.arrivals.warm();
    }
    drop(lock(&self.closers));
    if let Some(choice) = self.choice() {
      drop(lock(choice));
    }
  }

  /// The index of `lane`: one call into [`Lane::index`], checked against `L::N`. A door resolves
  /// its lane once and carries the index to its commit or its refund, so a `Lane` whose answer
  /// changes cannot send a permit's item into a lane it holds no room in.
  #[inline]
  pub(crate) fn resolve(&self, lane: L) -> usize {
    index_of(lane)
  }

  #[inline]
  pub(crate) fn lane_at(&self, index: usize) -> &LaneState<T, Y::Stamp> {
    &self.fixed.lanes[index]
  }

  /// The channel's address: the name the re-entry marker knows it by.
  #[inline]
  pub(crate) fn address(&self) -> usize {
    core::ptr::from_ref(self).addr()
  }

  /// The lane at `index`, as read at the construction.
  #[inline]
  pub(crate) fn name(&self, index: usize) -> L {
    self.fixed.names[index]
  }

  /// Whether lane `index` is express.
  #[inline]
  pub(crate) fn is_express_at(&self, index: usize) -> bool {
    *self.fixed.express.at(index)
  }

  /// The choice lock, for a channel of two lanes or more.
  #[inline]
  pub(crate) fn choice(&self) -> Option<&Mutex<Choice<T, L, Y::Stamp>>> {
    let [choice] = self.fixed.choice.as_deref()?;
    Some(choice)
  }

  #[inline]
  pub(crate) fn policy(&self) -> &Y {
    &self.fixed.policy
  }

  /// The stamp a commit to lane `index` takes: the policy's, where the lane's ring takes stamps
  /// and its positions are open, and none where a push now would take none. It is a commit's one
  /// call into the policy, which is the caller's code and may panic: a commit makes it before its
  /// push, with the item still its own.
  #[inline]
  pub(crate) fn stamp(&self, index: usize) -> Option<Y::Stamp> {
    self.lane_at(index).ring.takes_stamp().then(|| {
      counters::hit(Event::StampSome);
      self.fixed.policy.stamp()
    })
  }

  /// Commits `item` through a permit of lane `index`, or hands it back where the lane closed after
  /// the permit was granted, or has spent its positions; the permit's room is let go then, and
  /// also where the policy's `stamp` unwinds before the commit.
  ///
  /// It is the commit's halves in their order: the refund guard, the stamp, the push and the
  /// settle, and then the wakers the settle answered, once every state change is made. Where the
  /// lane has spent its positions, the settle shuts it and gives the unit back, and the wakes this
  /// commit delivers come after both. A wake is delivered by the thread that took it from its
  /// waiter's place, so a concurrent close may wake one of the lane's waiters before the unit has
  /// gone back.
  pub(crate) fn commit(&self, index: usize, item: T) -> Result<(), T> {
    // Declared after `item`, so that an unwind out of `stamp` gives the room back, and grants it,
    // before the item is dropped, as a refund after a commit does.
    let refund = Refund(self.lane_at(index));
    // Read here, before the item moves into the push, for the same reason.
    let stamp = self.stamp(index);
    let pushed = self.push(index, item, stamp);
    let (verdict, Settled { waker, shut }) = self.settle(index, refund, pushed);
    match shut {
      // The landing, and a refusal by a closed lane: no `Wakes` is made where there is no waker.
      None => wake(waker),
      Some(shut) => {
        let mut wakes = Wakes::new();
        wakes.wake(waker);
        self.dispatch_lane(shut, &mut wakes);
        wakes.finish();
      }
    }
    verdict
  }

  /// The push and the settle of one unit that the caller holds in lane `index`, with the stamp it
  /// read through [`stamp`](Self::stamp): a commit for a caller that runs the wakers itself, after
  /// state changes of its own. The item is committed, or handed back where the lane is closed or
  /// has spent its positions, and the unit is then given back, once. No user code and no waker
  /// runs here: what the settle left to run is answered.
  ///
  /// The unit is the commit's from the call on, and the refund guard is made here: no caller
  /// holds a value whose drop gives a unit back with a waker run inside. [`commit`](Self::commit)
  /// is this with the stamp read under the guard, and the wakers run. A broadcast's commit calls
  /// it once for each subscriber, with the stamps of all read first.
  pub(crate) fn land(
    &self,
    index: usize,
    item: T,
    stamp: Option<Y::Stamp>,
  ) -> (Result<(), T>, Settled) {
    let refund = Refund(self.lane_at(index));
    let pushed = self.push(index, item, stamp);
    self.settle(index, refund, pushed)
  }

  /// The push half of a commit: `item` at the next position of lane `index`, with the stamp in
  /// hand. It runs no user code, takes no lock and allocates nothing.
  ///
  /// The ring calls for a stamp only where [`stamp`](Self::stamp) read one: `takes_stamp` answered
  /// `true` then, and a push that comes after an answer of `false` takes none. So the closure
  /// answers the stamp in hand, and has no path into the policy.
  #[inline]
  fn push(&self, index: usize, item: T, stamp: Option<Y::Stamp>) -> Result<u64, Refused<T>> {
    self.lane_at(index).ring.push(item, move || {
      stamp.expect("a ring takes a stamp only where its commit read one")
    })
  }

  /// The settle half of a commit: what a push's verdict owes its lane, as state changes only. It
  /// runs no waker, and answers each for its caller to run. It consumes the refund guard, by
  /// exactly one of three paths:
  ///
  /// - **the push landed:** the guard is spent, since the unit is the item's room now, and the
  ///   lane's notice is given;
  /// - **refused, the lane is closed:** the one give-back, which lands on a sealed room and grants
  ///   nobody;
  /// - **refused, the positions are spent:** the lane is shut first, so that the unit lands on a
  ///   closed lane and grants nobody, and then given back, once. The shut lane's token is
  ///   answered.
  #[inline]
  fn settle(
    &self,
    index: usize,
    refund: Refund<'_, T, Y::Stamp>,
    pushed: Result<u64, Refused<T>>,
  ) -> (Result<(), T>, Settled) {
    match pushed {
      Ok(_) => {
        refund.spend();
        let waker = self.notify(index);
        (Ok(()), Settled { waker, shut: None })
      }
      Err(Refused::Closed(item)) => {
        refund.give_back();
        (
          Err(item),
          Settled {
            waker: None,
            shut: None,
          },
        )
      }
      Err(Refused::Exhausted(item)) => {
        let shut = self.shut_lane(index);
        refund.give_back();
        (
          Err(item),
          Settled {
            waker: None,
            shut: Some(shut),
          },
        )
      }
    }
  }

  /// Every state change of the close of lane `index` alone, its ring's positions spent: its room
  /// sealed, its ring marked and the receivers in its line notified, as a close does each lane. No
  /// waker runs: each wake is left owed in its waiter's place, and the token answers what this
  /// call owes, for [`dispatch_lane`](Self::dispatch_lane).
  ///
  /// The push that found the positions spent marked nothing, so the lane closes here, its room
  /// sealed first. Every push that finds the lane so runs it, so the lane's waiters never wait on
  /// the thread that spent its last position.
  ///
  /// The channel stays open, unless every lane is closed by then: a channel is closed once every
  /// lane is, so a call that reads them all closed finishes the channel's close too, and owes the
  /// `closed()` futures their wakes.
  fn shut_lane(&self, index: usize) -> Shut {
    let state = self.lane_at(index);
    let sealed = state.close();
    state.arrivals.close();
    let last = self.is_closed();
    if last {
      self.finish();
    }
    Shut {
      index,
      sealed,
      last,
      #[cfg(debug_assertions)]
      channel: self.address(),
    }
  }

  /// Wakes every waiter the close of one lane left owed: the reserves in its line, where the
  /// token's call sealed the lane's room; the receivers in its line; and the `closed()` futures,
  /// where that call ran the channel's `finish`. Each chunk of wakers is taken out under its
  /// line's lock, and woken after it, through the caller's `wakes`.
  pub(crate) fn dispatch_lane(&self, shut: Shut, wakes: &mut Wakes) {
    // Under no lock: the token is checked before any line is touched.
    #[cfg(debug_assertions)]
    debug_assert_eq!(
      shut.channel,
      self.address(),
      "a shut lane's token is dispatched by the channel that shut the lane"
    );
    let state = self.lane_at(shut.index);
    // The reserves' wakes are the sealing call's: another push that found the lane spent, or a
    // close of the channel, may have sealed it first, and delivers them. Their line's lock is not
    // taken here then.
    if shut.sealed {
      state.reserves.dispatch(wakes);
    }
    state.arrivals.dispatch(wakes);
    if shut.last {
      waiters::dispatch(&self.closers, None, wakes);
    }
  }

  /// Gives lane `index`'s notice to the oldest receive in its line that holds none, and answers
  /// that receive's waker, for the caller to wake (the arrivals module). No waker runs here.
  #[inline]
  pub(crate) fn notify(&self, index: usize) -> Option<Waker> {
    self.lane_at(index).arrivals.notify(index)
  }

  /// Closes every lane, in index order: its room first, so that no reserve is granted, then its
  /// ring's mark, so that no permit commits. Every call marks every lane before it returns, so
  /// nothing commits anywhere once any `close` has returned. True for the one call that came
  /// first; for none, where every lane had closed alone before any call.
  ///
  /// A lane is closed at one instant, its ring's mark ([`LaneState`]): from it on no permit
  /// commits to the lane and a receive that finds it empty reads it ended, and before it no
  /// reserve is told `Closed`.
  ///
  /// Everything a close wakes, its reserves, its receivers and its `closed()` futures, is left owed
  /// in its waiter's place by the state changes, and delivered after them, a chunk at a time: a
  /// waker is user code, and one that panics leaves no lane open. A concurrent close, or a lane
  /// closed by a send that spends its last position, may deliver an owed wake first, while a
  /// later lane is still open; none is lost. A wake is delivered by the thread that took it from
  /// its waiter's place, a send's as a close's: a thread paused there delays that wake, and does
  /// not lose it.
  ///
  /// **Who delivers what.** A lane's reserves are woken by the call that sealed the lane's room:
  /// this close, a concurrent one, or the send that found the lane spent. Every seal is made by
  /// such a call, and each delivers once its state changes are done, so no reserve's wake is
  /// lost. Before the seal, a call whose grant pass left wakes owed in the line delivers them; it
  /// reads the seal under the line's lock before each chunk it takes, and stops there, so every
  /// wake owed at the seal is the sealing call's. A close that finds a room sealed takes no lock of
  /// that reserve line: it does not wait for the closer that sealed it. The receivers of every
  /// lane, and the `closed()` futures, are woken by every close, each from a line of its own.
  pub(crate) fn close(&self) -> bool {
    let (first, sealed) = self.shut();
    let mut wakes = Wakes::new();
    self.dispatch_close(&sealed, &mut wakes);
    wakes.finish();
    first
  }

  /// Every state change of a close, with no waker run and no allocation of fairlane's: each lane's
  /// room and its ring's mark, each lane's waiting receivers notified, the closed flag, and the
  /// `closed()` futures notified. Every wake is left owed in its waiter's place.
  ///
  /// Answers whether this call came first, and which lanes' rooms it sealed: it owes the wakes of
  /// those lanes' reserves, and of no other lane's.
  fn shut(&self) -> (bool, PerLane<bool, L>) {
    // Read before the swap: a channel whose lanes have all closed alone is closed already, and no
    // call closes it. One that reads it open and wins the swap closes it, whoever marks its last
    // lane: every lane is marked before this call returns.
    let first = !self.is_closed() && !self.handles.closing.swap(true, Ordering::SeqCst);
    let mut sealed = PerLane::<bool, L>::filled(false);
    for (state, mine) in self.fixed.lanes.iter().zip(sealed.as_mut_slice()) {
      *mine = state.close();
    }
    for state in self.fixed.lanes.iter() {
      state.arrivals.close();
    }
    self.finish();
    (first, sealed)
  }

  /// The last step of a channel's close, once every lane is marked: the flag, and the `closed()`
  /// futures notified, each wake left owed in its waiter's place.
  fn finish(&self) {
    // `Release`, after every mark: a thread that reads the flag set (`Acquire`) sees every lane
    // closed, so a send it makes afterwards reads its lane's mark. And the flag's answer is
    // ordered as the marks' is. Before this store, this thread made or read every lane's mark in a
    // `SeqCst` step, or read the flag set by a thread that did. So each such step strongly
    // happens before every `SeqCst` step that a reader of the flag makes after its load, and
    // comes before it in `S`, the one total order of the `SeqCst` operations.
    self.handles.closed.store(true, Ordering::Release);
    lock(&self.closers).notify_all();
  }

  /// Wakes every waiter a close left owed: the reserves of the lanes this close `sealed`, each
  /// lane's receivers, then the `closed()` futures. The reserves of a lane that another call
  /// sealed are that call's to wake, and their line's lock is not taken here.
  fn dispatch_close(&self, sealed: &PerLane<bool, L>, wakes: &mut Wakes) {
    for (state, &mine) in self.fixed.lanes.iter().zip(sealed.as_slice()) {
      if mine {
        state.reserves.dispatch(wakes);
      }
      state.arrivals.dispatch(wakes);
    }
    waiters::dispatch(&self.closers, None, wakes);
  }

  /// Whether the channel is closed: every lane's ring is marked, by a close or by each lane
  /// closing alone.
  ///
  /// The flag is the memo of a close that has finished. Before it is stored the marks answer for
  /// themselves, so that no door reads every lane closed and the channel open. A mark is never
  /// taken back, so reading them one after another is sound: all read marked are all marked at
  /// the last read, and one read unmarked was open then. They are read from the last lane back: a
  /// close marks it last, so an open channel costs one read.
  ///
  /// The flag's load is `Acquire`, and the marks' are `SeqCst`. Either way, the marks that an
  /// answer of closed rests on come, in `S`, before every `SeqCst` step that the caller makes after
  /// it, on this channel and on any other: the flag is stored only after a `SeqCst` step that made
  /// or read each mark ([`finish`](Self::finish)).
  #[inline]
  pub(crate) fn is_closed(&self) -> bool {
    self.handles.closed.load(Ordering::Acquire)
      || self
        .fixed
        .lanes
        .iter()
        .rev()
        .all(|state| state.ring.is_closed())
  }

  /// Polls a `closed()` future, whose place in the closers' line is `key`: ready once the channel
  /// is closed, else in line with `waker`.
  ///
  /// **A place that a close has notified is not freed here.** The close left the place's wake
  /// owed in it, and that wake is the closing call's to deliver: every call that runs `finish`
  /// dispatches this line before it returns. The future lets go of its key and answers, and the
  /// place stays, with the wake, until that dispatch takes the wake out and runs it. Freed here,
  /// the place would take the wake with it, and the future would drop it unwoken. A place still in
  /// line where every lane reads marked owes no wake yet, since no `finish` has notified it: it is
  /// freed, and `finish` finds it gone.
  ///
  /// A place left so stays until the line goes. No future joins the line once the channel reads
  /// closed, and each future holds one place at most, so the places left are those that the
  /// close notified.
  pub(crate) fn poll_closed(&self, key: &mut Option<Key>, waker: &Waker) -> Poll<()> {
    if key.is_none() && self.is_closed() {
      return Poll::Ready(());
    }
    // The waker the place held, or the one a new waker replaced: dropped after the lock.
    let mut spare: Option<Waker> = None;
    let mut fresh: Option<Waker> = None;
    let polled = loop {
      {
        let mut closers = lock(&self.closers);
        // Read under the lock a close takes after it has marked every lane: either this read sees
        // the channel closed, or the close finds this future in line.
        let closed = self.is_closed();
        match key {
          None if closed => break Poll::Ready(()),
          None => {
            if fresh.is_some() {
              // Room first, the clone still in `fresh`: should the room panic, the clone is
              // dropped after the lock, not under it.
              closers.make_room();
              if let Some(new) = fresh.take() {
                *key = Some(closers.insert(new, ()));
                break Poll::Pending;
              }
            }
          }
          Some(place) => match closers.state(place) {
            State::Queued if !closed && closers.will_wake(place, waker) => break Poll::Pending,
            State::Queued if !closed => {
              if let Some(new) = fresh.take() {
                spare = closers.set_waker(place, new);
                break Poll::Pending;
              }
            }
            // Still in line where every lane is marked already, and no `finish` has come to
            // notify it: closed, and owed no wake. The place goes, with the waker it held.
            State::Queued => {
              let place = key.take().expect("the future is in line");
              spare = closers.remove(place).1;
              break Poll::Ready(());
            }
            // Notified by a close, which left its wake owed in the place: the place stays, with
            // that wake, for the closing call's dispatch, and the future lets go of its key.
            State::Notified | State::Closed => {
              *key = None;
              break Poll::Ready(());
            }
          },
        }
      }
      // A clone is user code: it is made with the lock let go, and the line read again after it.
      fresh = Some(waker.clone());
    };
    // The lock is let go. A `Wakes` only where the poll lets a waker go: the one its place held,
    // the one a new waker replaced, or a clone it made and did not store.
    if spare.is_some() || fresh.is_some() {
      let mut wakes = Wakes::new();
      wakes.discard(spare);
      wakes.discard(fresh);
      wakes.finish();
    }
    polled
  }

  /// A `closed()` future dropped: it leaves the closers' line. A close wakes every future in line,
  /// so there is no notification to pass on. A place that a close has notified stays, with the
  /// wake owed in it, for the closing call's dispatch, as it does where the future is polled
  /// ([`poll_closed`](Self::poll_closed)).
  pub(crate) fn leave_closed(&self, key: &mut Option<Key>) {
    if let Some(place) = key.take() {
      let stored = {
        let mut closers = lock(&self.closers);
        match closers.state(&place) {
          State::Queued => closers.remove(place).1,
          // Notified by a close: the key goes, and the place, with its wake, stays.
          State::Notified | State::Closed => None,
        }
      };
      // A `Wakes` only where the place held a waker.
      if stored.is_some() {
        let mut wakes = Wakes::new();
        wakes.discard(stored);
        wakes.finish();
      }
    }
  }

  pub(crate) fn snapshot(&self) -> Snapshot<L> {
    let readings = Array::from_fn(|index| {
      let state = &self.fixed.lanes[index];
      // In this order: `received`, `committed`, then the grant word. An item the choice lock holds
      // ahead is popped and not taken, so a lane with a lookahead counts its takes apart: its head
      // moves when an item moves into the lookahead, before any receive takes it. The lane's one
      // reading of `received` knows which.
      let received = state.received();
      let committed = state.ring.committed();
      let word = state.grants.load();
      // Each derived from two readings, `received` first, so that a difference is never below
      // what it was at the later reading; clamped to what the lane can hold, with no arithmetic
      // that can wrap or panic. A word that a defect drove below zero reads as a full lane.
      let capacity = state.fixed.capacity;
      let queued = usize::try_from(committed.saturating_sub(received))
        .unwrap_or(usize::MAX)
        .min(capacity);
      let held = usize::try_from(granted(word).saturating_sub(received))
        .unwrap_or(usize::MAX)
        .min(capacity);
      let remaining = capacity - held;
      Reading {
        queued,
        reserved: capacity.saturating_sub(remaining).saturating_sub(queued),
        remaining,
        senders_waiting: state.reserves.parked(),
        receivers_waiting: state.arrivals.waiting(),
        committed,
        received,
      }
    });
    Snapshot::new(PerLane::from_array(readings), self.is_closed())
  }

  /// Counts one more sender: a clone of one alive. `SeqCst`, as every step of the count
  /// ([`sender_count`](Self::sender_count)).
  pub(crate) fn add_sender(&self) {
    self.handles.senders.fetch_add(1, Ordering::SeqCst);
  }

  /// Counts one more sender where one is still alive, never from none: the last sender's drop
  /// closes the channel, and no sender is counted after it. `false` where the count reads 0.
  ///
  /// `SeqCst`, the load and the compare-and-swap on success and on failure, as every step of the
  /// count: `false` is an answer, a weak sender's `None`, and the read of 0 that decides it is that
  /// answer's step in `S` ([`sender_count`](Self::sender_count)). The compare-and-swap orders this
  /// add and the last sender's decrement. Where the add lands first, the decrement does not reach 0
  /// and closes nothing; where the decrement lands first, the count reads 0, now and for ever.
  pub(crate) fn try_add_sender(&self) -> bool {
    let mut count = self.handles.senders.load(Ordering::SeqCst);
    while count != 0 {
      match self.handles.senders.compare_exchange_weak(
        count,
        count + 1,
        Ordering::SeqCst,
        Ordering::SeqCst,
      ) {
        Ok(_) => return true,
        Err(now) => count = now,
      }
    }
    false
  }

  /// The senders alive, read once: true at one instant, and no more.
  ///
  /// The count is an answer, here and in a weak sender's `None`
  /// ([`try_add_sender`](Self::try_add_sender)), so this load is `SeqCst`, and so is every step of
  /// the count. The load then reads what the last step before it in `S`, the one total order of
  /// the `SeqCst` operations, left, and comes before every `SeqCst` step that the caller makes
  /// after it, on this channel and on any other. A `Relaxed` step or load could leave a count that
  /// `S` places after the caller's later steps: a thread that dropped a sender and then found
  /// another channel empty, beside one that sent to that channel and then read the count from
  /// before the drop.
  #[inline]
  pub(crate) fn sender_count(&self) -> usize {
    self.handles.senders.load(Ordering::SeqCst)
  }

  /// The receivers alive, read once: true at one instant, and no more.
  ///
  /// `SeqCst`, and so is every step of the count, for the reason the senders' count is
  /// ([`sender_count`](Self::sender_count)): the count is an answer, and this load is its step in
  /// `S`.
  #[inline]
  pub(crate) fn receiver_count(&self) -> usize {
    self.handles.receivers.load(Ordering::SeqCst)
  }

  /// The last sender gone closes the channel; what is queued can still be received. `SeqCst`, as
  /// every step of the count ([`sender_count`](Self::sender_count)).
  pub(crate) fn drop_sender(&self) {
    if self.handles.senders.fetch_sub(1, Ordering::SeqCst) == 1 {
      self.close();
    }
  }

  /// Counts one more receiver: a clone of one alive. `SeqCst`, as every step of the count
  /// ([`receiver_count`](Self::receiver_count)).
  pub(crate) fn add_receiver(&self) {
    self.handles.receivers.fetch_add(1, Ordering::SeqCst);
  }

  /// The last receiver gone closes the channel and lets go of every queued item, as a `Vec` drops
  /// its items: where a destructor panics, the panic unwinds out of this call, and the rest are
  /// still dropped, and their room given back, while it unwinds. A second destructor that panics
  /// then aborts the process, as Rust does.
  ///
  /// The wakes this close resolves run before the destructors of the items it drops: in a lane
  /// whose room it sealed, every wake owed in the reserve line from the seal on is this call's, and
  /// is delivered before the first item is dropped. A wake that another call took from its
  /// waiter's place first is that call's to deliver, and may run later: a concurrent close's, or
  /// that of a reserve granted before this close, which the call that granted it delivers. The
  /// item contract makes neither order one a destructor can wait on.
  ///
  /// A waker that panics is caught, so the other wakes still run. The first such panic is resumed
  /// once every item is dropped, and a later one is dropped at once; where the thread is unwinding
  /// already, the first is disposed of too ([`Wakes::finish`]).
  pub(crate) fn drop_receiver(&self) {
    // `SeqCst`, as every step of the count (see `receiver_count`).
    if self.handles.receivers.fetch_sub(1, Ordering::SeqCst) != 1 {
      return;
    }
    let (_, sealed) = self.shut();
    let mut wakes = Wakes::new();
    self.dispatch_close(&sealed, &mut wakes);
    // Each item is dropped with every lock let go. Its pop is its room: nothing is given back here,
    // and the close has emptied every line before the first item is dropped.
    let mut drain = Drain {
      left: Leftovers {
        shared: self,
        ahead: 0,
        ring: 0,
      },
    };
    while let Some(item) = drain.left.next() {
      drop(item);
    }
    // Nothing is left: its drop finds nothing.
    drop(drain);
    wakes.finish();
  }
}

/// What a teardown has left: the lookahead's items, then each ring's, each answered with every lock
/// let go.
struct Leftovers<'a, T, L: Lane, Y: Policy<L>> {
  shared: &'a Shared<T, L, Y>,
  /// The next lookahead slot to look at; past the last, the rings'.
  ahead: usize,
  /// The next ring to drain.
  ring: usize,
}

impl<T, L: Lane, Y: Policy<L>> Leftovers<'_, T, L, Y> {
  /// The next item left, `None` once every lane is empty. Its room is back once it is out: at its
  /// pop, or on a lane that looks ahead at the store of `taken`, which the snapshot reads.
  ///
  /// One item at a time: each cell is freed before its item is dropped, so a destructor that sends
  /// into the same lane waits on no cell that its own thread holds.
  fn next(&mut self) -> Option<T> {
    let shared = self.shared;
    if let Some(choice) = shared.choice() {
      // No re-entry check: a receive inside this choice borrows a live receiver, so none is last.
      while let Some(state) = shared.fixed.lanes.get(self.ahead) {
        let index = self.ahead;
        // A slot holds one item at most.
        self.ahead += 1;
        let mut choice = lock(choice);
        if let Some(popped) = choice.ahead[index].take() {
          // Under the choice lock, as every store of `taken`, and `SeqCst`: on a lane that looks
          // ahead it is the lane's `received`. The item goes out after the lock is let go.
          state.taken.store(popped.ordinal + 1, Ordering::SeqCst);
          return Some(popped.item);
        }
      }
    }
    while let Some(state) = shared.fixed.lanes.get(self.ring) {
      if let Some(popped) = state.ring.pop() {
        if state.fixed.lookahead {
          // `SeqCst`, as every store of `taken`.
          state.taken.store(popped.ordinal + 1, Ordering::SeqCst);
        }
        return Some(popped.item);
      }
      self.ring += 1;
    }
    None
  }
}

/// Drops what a teardown has left, as a `Vec` drops its items: where a destructor panics, its drop
/// goes on with the rest while the panic unwinds. A second destructor that panics then aborts the
/// process, as Rust does. After a complete drain it finds nothing.
struct Drain<'a, T, L: Lane, Y: Policy<L>> {
  left: Leftovers<'a, T, L, Y>,
}

impl<T, L: Lane, Y: Policy<L>> Drop for Drain<'_, T, L, Y> {
  fn drop(&mut self) {
    while let Some(item) = self.left.next() {
      drop(item);
    }
  }
}

#[cfg(all(test, not(loom)))]
std::thread_local! {
  /// The snoozes of the doors' spins on this thread. A `const` count with no destructor.
  static SNOOZES: core::cell::Cell<usize> = const { core::cell::Cell::new(0) };
  /// Set by a law to run once, on this thread, right after the next snooze of a take that spins
  /// ([`LaneState::reserve_behind_a_line`]).
  static AFTER_A_SNOOZE: core::cell::RefCell<Option<Box<dyn FnOnce()>>> =
    const { core::cell::RefCell::new(None) };
}

/// Sets the hook that frees room, or changes a fan-out's set, while a door spins.
#[cfg(all(test, not(loom)))]
pub(crate) fn after_a_snooze(hook: impl FnOnce() + 'static) {
  AFTER_A_SNOOZE.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
}

/// Drops this thread's hook of [`after_a_snooze`], where one is armed still.
#[cfg(all(test, not(loom)))]
pub(crate) fn disarm_snooze() {
  let hook = AFTER_A_SNOOZE
    .try_with(|slot| slot.borrow_mut().take())
    .ok()
    .flatten();
  drop(hook);
}

/// Runs the hook of [`after_a_snooze`], where one is set, taken out of its place first.
#[cfg(all(test, not(loom)))]
fn run_after_a_snooze() {
  let hook = AFTER_A_SNOOZE.with(|slot| slot.borrow_mut().take());
  if let Some(hook) = hook {
    hook();
  }
}

/// The snoozes of the doors' spins on this thread so far: how a law tells whether a door spun.
#[cfg(all(test, not(loom)))]
pub(crate) fn snoozes() -> usize {
  SNOOZES.try_with(core::cell::Cell::get).unwrap_or(0)
}

#[cfg(test)]
mod tests;
