//! A lane's waiting reserves: oldest first, and a unit that comes back while one waits is granted
//! to it by a holder of the line's lock.
//!
//! - **The line** is a [`Waiters`] queue under the lane's reserve lock. A place is *queued* while it
//!   is in line with no grant, and `in_line` counts the places queued. A grant makes the oldest
//!   queued place `Notified`, with its unit; a close makes every place `Closed`. A reserve reads
//!   its verdict from its own state, so a wake carries nothing.
//! - **The invariant of the line.** At every exit from the line's lock, on a lane whose room is not
//!   sealed, `WAITING` is set exactly while a place is queued.
//! - **One order, at every instant.** `in_line` rises before `WAITING` is set, and `WAITING` is
//!   cleared before `in_line` falls. So a call that gives a unit back while `WAITING` is set always
//!   reads a place in `in_line`.
//! - **One rule.** Wherever a grant or a leave empties the queue, `WAITING` is cleared in that hold
//!   of the lock.
//! - **A grant is a take** that the lock's holder makes for the oldest queued place: one
//!   compare-and-swap of the grant word, from a word that read `SEALED` clear and the lane below
//!   its limit. While `WAITING` is set no other take succeeds, so a unit that comes back then goes
//!   to nobody but that place.
//! - **A call that gives a unit back and learns of a reserve in line runs a pass before it
//!   returns:** under the lock, while a place is queued and the lane has room, the oldest is
//!   granted. A unit given back with no item learns of it from its own read-modify-write of the
//!   word, where that step reads `WAITING`, and, where it reads neither flag, from one load of
//!   `in_line` after it; a receive, from its load of `in_line` once it has moved `received`. The
//!   pass's first waker is taken out for the caller; each further one is left owed in its place,
//!   for the caller to dispatch. No waker runs in the pass, and none under the lock.
//! - **A call that finds the room sealed owes no pass, and takes no lock for one.** A unit given
//!   back with no item reads `SEALED` in its own step, and returns at once, with no load of
//!   `in_line`. A receive whose load of `in_line` reads a place loads the word once before its
//!   pass, and returns at once where it reads `SEALED`. The seal closed every place and settled
//!   every grant, nothing is granted after it, and no place goes in after it, since a join reads
//!   the seal under the lock before it inserts. So neither waits for the closer that sealed, which
//!   may not have let the lock go yet, nor stored `in_line` at zero.
//! - **No instant of a grant is fixed at the pop.** A unit that comes back is granted within the
//!   call that gave it, by its return, where its pass runs. With two gives and one reserve in
//!   line, the pass that runs first grants it, whichever pop came first.
//! - **A join** counts its place, then looks at the word and at `received`. A receive moves
//!   `received`, then loads the count; a unit given back with no item moves the word, then, where
//!   its step read neither flag, loads the count. Each is a pair with the join: in the one total
//!   order of the `SeqCst` operations, the later of the two loads, the look's and the count's,
//!   follows the other side's write, and reads it. So a unit that comes back unseen by a join's
//!   look is owed a pass by the call that gave it, which finds the place in the count; and once a
//!   join ends with its place queued, every call that gives a unit back finds it, in the count or
//!   in the flag, and runs a pass before it returns.
//! - **When a reserve begins to wait:** at some instant between its join's look that found no room
//!   and the compare-and-swap that set `WAITING`; or behind others, within the hold of the lock in
//!   which it read the flag set.
//! - **A close seals the room here, and no more.** The lane is closed at its ring's mark, which
//!   comes after. So a reserve that finds the room sealed does not answer `Closed` itself: it
//!   answers with the proof, a [`Sealed`], and its lane marks the ring before it says `Closed`.
//! - **Every path of a reserve reads the seal before it takes the lock:** its first poll, its
//!   join, a later poll, its drop, and a refresh of its waker ([`rewake`](Reserves::rewake)).
//!   Where the seal reads set, the path takes no lock: a reserve that reads the seal never waits
//!   for the closer that set it, which may be paused before it lets the lock go. A reserve in line
//!   then leaves its place where it is. The close closed that place and settled a grant it held,
//!   so nothing of the lane's rests on it; the place, and the wake owed in it, are the closer's, in
//!   a line that takes no waiter again.
//! - **A reserve never frees a place that a close has closed.** Its read of the seal can come
//!   before the seal, and its lock after it: a later poll or its drop then finds its place closed
//!   under the lock, and leaves it where it is, as a reserve that read the seal does. Freed, the
//!   place would take out the wake that the close left owed in it, and the reserve would drop that
//!   wake unwoken: the sealing call would never run a wake it owes.
//! - **No user code runs under the lock.** A waker is cloned before the lock is taken; one taken
//!   out under it is woken or dropped after it is let go. So even a waker that breaks its contract
//!   by taking this lock again, through a fairlane call, finds it free.
//! - **A pass and a leave run no waker at all.** Each answers the wakers it took out, a pass in a
//!   [`Pass`] and a leave in a [`Left`], for its caller to run once the caller's own state changes
//!   are done.
//! - **Who delivers a wake left owed.** A pass that grants more than one reserve leaves the wake
//!   of each after the first owed in its place, and a close leaves owed the wake of every place it
//!   closes. Before the seal the line holds the passes' wakes alone, and a call whose pass left
//!   some takes out at most what its first look finds owed, so it ends. A wake it takes may be one
//!   that a later pass left, since another call may have taken some of those it counted: any call
//!   may deliver any wake owed in the line, and none is left owed with no call to deliver it. From
//!   the seal on, every wake owed in the line is the sealing call's. No pass grants after the seal
//!   and no join puts a place in, so nothing more is left owed; and a call that did not seal reads
//!   the seal under the lock before each chunk it takes, and stops there; nor does a reserve take
//!   one out, since it leaves its place once the place is closed. So no call but the sealing one
//!   delivers a wake owed at the seal, and it
//!   delivers each before it returns; a chunk that another call took out before the seal holds
//!   none of the close's, which the seal leaves owed in its own hold of the lock.
//! - **No user code runs while a place or a grant has no owner.** A reserve's [`Key`] stays in its
//!   future across every waker clone. It leaves it under the lock, in the step that frees its
//!   place; or, where its place is closed, in the step that ends its wait and leaves the place,
//!   under the lock or with no lock where the room reads sealed, and the place is then the
//!   closer's. Wakers a poll no longer needs go back to the caller in a [`Spare`], to be dropped
//!   once the caller holds its permit.

use core::{
  mem,
  task::{Poll, Waker},
};

use crossbeam_utils::CachePadded;

use crate::{
  counters::{self, Event},
  grants::{Grants, Refusal, SEALED, Sealed, WAITING},
  reentry,
  sync::{AtomicUsize, Mutex, Ordering, lock, pair_fence},
  waiters::{self, Key, Reach, State, Waiters},
  wake::{Spare, Wakes},
};

/// Where a reserve is.
pub(crate) enum Wait {
  Start,
  /// In the line, or granted or closed and not yet told.
  Waiting {
    key: Key,
    /// Whether its join's look read other places queued before it, `WAITING` set already. The
    /// bit is written at the join, and never again. A join that set the flag itself stands alone,
    /// and so does one whose look stopped at a sealed word.
    behind: bool,
  },
  Done,
}

impl Wait {
  /// Whether the reserve's place stands behind another, as its join read: false in no line.
  #[inline]
  pub(crate) fn behind(&self) -> bool {
    matches!(self, Self::Waiting { behind: true, .. })
  }

  /// Marks the reserve's place as one that stands behind another.
  #[inline]
  fn stand_behind(&mut self) {
    if let Self::Waiting { behind, .. } = self {
      *behind = true;
    }
  }
}

/// What a reserve that left its line leaves its caller to run. None of it ran in the leave: a
/// caller with more state to change, more units to give back for one, runs it after that.
#[must_use = "the stored waker is to be dropped, and the granted reserve's woken"]
pub(crate) struct Left {
  /// The waker its place held: to be dropped.
  pub(crate) stored: Option<Waker>,
  /// The waker of the reserve its grant passed to: to be woken.
  pub(crate) granted: Option<Waker>,
}

impl Left {
  /// Nothing to run: the reserve was in no line, or its place is the closer's.
  #[inline]
  const fn nothing() -> Self {
    Self {
      stored: None,
      granted: None,
    }
  }

  /// Drops the stored waker, then wakes the granted reserve's, each under `wakes`'s catch.
  #[inline]
  pub(crate) fn run(self, wakes: &mut Wakes) {
    wakes.discard(self.stored);
    wakes.wake(self.granted);
  }
}

/// What a grant pass leaves its caller to run, once the caller's own state changes are done. No
/// waker ran in the pass.
#[must_use = "the first grant's waker is to be woken, and the line dispatched where more are owed"]
pub(crate) struct Pass {
  /// The waker of the first reserve the pass granted, taken out of its place: to be woken.
  pub(crate) first: Option<Waker>,
  /// The pass granted more than one reserve, and left the wakes of the others owed in their
  /// places: the line is to be dispatched, up to its seal
  /// ([`dispatch_granted`](Reserves::dispatch_granted)).
  pub(crate) more: bool,
}

impl Pass {
  /// A pass that granted nobody, or none that ran.
  #[inline]
  pub(crate) const fn nothing() -> Self {
    Self {
      first: None,
      more: false,
    }
  }
}

pub(crate) struct Reserves {
  /// The line, under its lock, on a cache line of its own.
  line: CachePadded<Mutex<Waiters>>,
  /// The counts that the slow paths alone write, on a cache line of their own: a receive loads
  /// `in_line` at each take, and a give-back whose step read neither flag at each unit; a
  /// reserve's join, grant or leave writes it.
  quiet: CachePadded<Quiet>,
}

/// A reserve line's counts.
struct Quiet {
  /// The places queued: in line with no grant. Written under the line's lock.
  in_line: AtomicUsize,
  /// Reserves that wait and have not resolved: the snapshot's `senders_waiting`.
  parked: AtomicUsize,
}

impl Reserves {
  pub(crate) fn new() -> Self {
    Self {
      line: CachePadded::new(Mutex::new(Waiters::new())),
      quiet: CachePadded::new(Quiet {
        in_line: AtomicUsize::new(0),
        parked: AtomicUsize::new(0),
      }),
    }
  }

  /// Takes the line's lock once, at the channel's construction: no later call is its first use.
  pub(crate) fn warm(&self) {
    counters::hit(Event::ReserveLineLock);
    drop(lock(&self.line));
  }

  /// Reserves that wait now.
  #[inline]
  pub(crate) fn parked(&self) -> usize {
    self.quiet.parked.load(Ordering::SeqCst)
  }

  /// Polls the reserve at `wait`, of the channel at `channel`, to its verdict: a unit, or the
  /// proof that the lane's room is sealed. `received` is the lane's reading of every item taken
  /// out of it. Wakers the poll no longer needs go to `spare`, for the caller to drop once it owns
  /// the verdict.
  pub(crate) fn poll(
    &self,
    grants: &Grants,
    received: impl Fn() -> u64,
    wait: &mut Wait,
    waker: &Waker,
    spare: &mut Spare,
    channel: usize,
  ) -> Poll<Result<(), Sealed>> {
    match wait {
      Wait::Start => match grants.try_take(&received) {
        Ok(()) => done(wait, Ok(())),
        Err(Refusal::Sealed) => done(wait, Err(self.close(grants).0)),
        Err(Refusal::Waiting | Refusal::Full) => {
          // A reserve that must wait, inside its own channel's choice, would wait for a receive
          // that can never come. Only this slow path pays for the check.
          reentry::refuse(channel, "waited for room");
          self.begin(grants, received, wait, waker.clone(), spare)
        }
      },
      Wait::Waiting { .. } => self.again(grants, wait, waker, spare, channel),
      // Polled after it resolved: the future's contract leaves this open, and it never wakes.
      Wait::Done => Poll::Pending,
    }
  }

  /// The join: a reserve whose take was refused, with its waker's clone. It reads the seal with no
  /// lock; then, in one hold of the line's lock, it reads the seal again, puts its place in line,
  /// and looks. It grants no place but its own, and wakes nobody.
  fn begin(
    &self,
    grants: &Grants,
    received: impl Fn() -> u64,
    wait: &mut Wait,
    fresh: Waker,
    spare: &mut Spare,
  ) -> Poll<Result<(), Sealed>> {
    // The seal first, with no lock: the waker's clone ran since the take was refused, and a close
    // may have sealed the room meanwhile.
    if let Some(sealed) = grants.sealed() {
      spare.keep(Some(fresh));
      return done(wait, Err(sealed));
    }
    counters::hit(Event::ReserveLineLock);
    let mut line = lock(&self.line);
    // The seal again, under the lock. A seal takes this lock, so none can come later in this hold.
    // A place that went into a line already sealed would be closed by nobody, and woken by nobody.
    if let Some(sealed) = grants.sealed() {
      self.check(&line);
      drop(line);
      spare.keep(Some(fresh));
      return done(wait, Err(sealed));
    }
    // The place goes in, room first, and its key into the future at once, before anything that
    // follows.
    line.make_room();
    *wait = Wait::Waiting {
      key: line.insert(fresh, ()),
      behind: false,
    };
    // `SeqCst`: this side of two pairs. This join counts its place, then looks; a receive moves
    // `received`, then loads this count; a unit given back with no item moves the word, then loads
    // this count where its step read neither flag. The later of the two loads in the one total
    // order reads the other side's write: a pop or a give-back that the look misses finds this
    // place in the count, and runs a pass. The order of the line: the count rises before `WAITING`
    // is set.
    self.quiet.in_line.fetch_add(1, Ordering::SeqCst);
    self.quiet.parked.fetch_add(1, Ordering::SeqCst);
    // The point of both pairs on this side, under loom: after the count, before the look.
    pair_fence();
    let polled = loop {
      // `SeqCst`: the look's half of the give-backs' pair, as the load of `received` below is of
      // the receives'. The compare-and-swaps below check that the word has not moved since this
      // load, but a take and a give-back can move it and move it back: such a give-back, which
      // this load misses, finds this place in its load of the count, and runs a pass.
      let word = grants.load();
      // Older places are queued, and every unit the counts show free is owed a pass by a call
      // that has not returned, which grants them in line order. A join that granted them would
      // hold wakers it has nowhere to run: it waits behind them, and says so. The bit is read from
      // this look alone, since only the line's holder sets the flag, and this join holds the line.
      if word & WAITING != 0 {
        wait.stand_behind();
        break Poll::Pending;
      }
      // The seal read clear in this hold, so the word cannot read sealed here. Where it does all
      // the same, the look stops: the read of the seal under the lock is what keeps a place out of
      // a sealed line.
      if word & SEALED != 0 {
        break Poll::Pending;
      }
      // No flag: this place is the only one queued, by the invariant. `received` is loaded after
      // the word, `SeqCst`.
      if grants.has_room(word, received()) {
        // The grant is this place's own, the oldest and the only one queued. Where the word moved
        // meanwhile, the look runs again.
        let Some(own) = self.grant_oldest(&mut line, grants, word, false) else {
          continue;
        };
        // The place is collected in this same hold: its grant took out its own waker, and the
        // remove answers none.
        let Wait::Waiting { key, .. } = mem::replace(wait, Wait::Done) else {
          unreachable!("the place went in above");
        };
        let (_, stored) = line.remove(key);
        self.quiet.parked.fetch_sub(1, Ordering::SeqCst);
        spare.keep(own);
        spare.keep(stored);
        break Poll::Ready(Ok(()));
      }
      // No room: `WAITING`, set only on the word this look read. Where the word moved since, the
      // look runs again, at the word and at `received`.
      if grants.wait(word) {
        break Poll::Pending;
      }
    };
    self.check(&line);
    polled
  }

  /// The waker of the reserve at `wait` made `waker`, its most recent poll's, and nothing else of
  /// it changed: a grant in its place is not collected, a place in line keeps its turn, and no
  /// reentry is checked, since the reserve does not wait anew. Where its place stores a waker, in
  /// line or with a wake owed in it, a clone of `waker` takes its place. Where a notice took the
  /// place's waker out, nothing is stored: that notice's wake is on its way already.
  ///
  /// **It reads the seal before each taking of the lock,** as every path of a reserve does, the
  /// first and the one after the clone. Where the room reads sealed it takes no lock, and changes
  /// nothing: the close closed the place, and the place, with the wake owed in it, is the
  /// closer's, which may be paused inside the lock. The reserve's next poll, or its drop, reads
  /// the seal too, and ends its wait with no lock.
  ///
  /// **And under the lock it reads the place's state before its waker.** A read of the seal before
  /// the lock is not enough alone: a close can come between, and close the place, leaving the
  /// wake owed in it, before this call takes the lock. A place found `Closed` is left as it is,
  /// with that wake, which its closer delivers; a clone this call made goes back through `spare`.
  ///
  /// The clone is made with the lock let go, as [`again`](Self::again) makes it. The waker
  /// replaced, and a clone that was not stored, go to `spare`, for the caller to drop once every
  /// lock is let go. A reserve in no line returns at once.
  pub(crate) fn rewake(&self, grants: &Grants, wait: &Wait, waker: &Waker, spare: &mut Spare) {
    let Wait::Waiting { key, .. } = wait else {
      return;
    };
    let mut fresh: Option<Waker> = None;
    loop {
      if grants.sealed().is_some() {
        spare.keep(fresh);
        return;
      }
      #[cfg(all(test, not(loom)))]
      if fresh.is_some() {
        run_before_a_relock();
      }
      {
        counters::hit(Event::ReserveLineLock);
        let mut line = lock(&self.line);
        if line.state(key) == State::Closed || !line.stores_waker(key) || line.will_wake(key, waker)
        {
          self.check(&line);
          spare.keep(fresh);
          return;
        }
        if let Some(new) = fresh.take() {
          spare.keep(line.replace_waker(key, new));
          self.check(&line);
          return;
        }
        self.check(&line);
      }
      // The waker changed. Its clone is user code: it is made with the lock let go.
      fresh = Some(waker.clone());
    }
  }

  /// A reserve in the line, polled again: its verdict, read from its own state, or its waker kept
  /// up to date. The collect.
  ///
  /// A verdict is collected at once: a grant's frees its place, and a close's leaves the place,
  /// with the wake owed in it, to the sealing call. A reserve still in line, polled inside its own
  /// channel's choice, is refused by name before it waits again, as one that joins the line is.
  fn again(
    &self,
    grants: &Grants,
    wait: &mut Wait,
    waker: &Waker,
    spare: &mut Spare,
    channel: usize,
  ) -> Poll<Result<(), Sealed>> {
    let mut fresh: Option<Waker> = None;
    let mut checked = false;
    loop {
      // The seal first, before each taking of the lock: where it reads set, the verdict needs no
      // lock.
      if let Some(sealed) = self.sealed_in_line(grants, wait) {
        spare.keep(fresh);
        return Poll::Ready(Err(sealed));
      }
      {
        counters::hit(Event::ReserveLineLock);
        let mut line = lock(&self.line);
        let Wait::Waiting { key, .. } = &*wait else {
          self.check(&line);
          return Poll::Pending;
        };
        match line.state(key) {
          State::Queued if !checked => {
            // Checked with the lock let go: a panic there leaves the line as it is.
            self.check(&line);
            drop(line);
            reentry::refuse(channel, "waited for room");
            checked = true;
            continue;
          }
          State::Queued => {
            if line.will_wake(key, waker) {
              self.check(&line);
              spare.keep(fresh);
              return Poll::Pending;
            }
            if let Some(new) = fresh.take() {
              spare.keep(line.set_waker(key, new));
              self.check(&line);
              return Poll::Pending;
            }
          }
          State::Notified => {
            let Wait::Waiting { key, .. } = mem::replace(wait, Wait::Done) else {
              unreachable!("the reserve is in the line");
            };
            let (_, stored) = line.remove(key);
            self.quiet.parked.fetch_sub(1, Ordering::SeqCst);
            spare.keep(stored);
            spare.keep(fresh);
            self.check(&line);
            return Poll::Ready(Ok(()));
          }
          // Closed by the close that sealed the room, in one hold of this lock, after this call
          // read the seal clear. The place stays, with the wake that close left owed in it, as it
          // does where the seal reads set: both are the sealing call's, which runs that wake
          // before it returns.
          State::Closed => {
            *wait = Wait::Done;
            self.quiet.parked.fetch_sub(1, Ordering::SeqCst);
            spare.keep(fresh);
            let sealed = self.seal(&mut line, grants).0;
            self.check(&line);
            return Poll::Ready(Err(sealed));
          }
        }
        self.check(&line);
      }
      // The waker changed. Its clone is user code: it is made with the lock let go, and with the
      // key still in `wait`, so a panic in it leaves the reserve to its future's drop.
      fresh = Some(waker.clone());
    }
  }

  /// A reserve dropped while it waits: it gives up its place, or passes on a grant it holds.
  /// Where its lane's room reads sealed it holds neither, and takes no lock.
  ///
  /// It runs no waker. It answers the waker its place held, to be dropped, and the waker of the
  /// reserve its grant passed to, to be woken; and neither where the reserve was in no line, or
  /// where its place is closed, whether it read the room sealed or found the place closed under
  /// the lock. A closed place stays, with the wake owed in it, for the sealing call.
  pub(crate) fn leave(&self, grants: &Grants, wait: &mut Wait) -> Left {
    if !matches!(wait, Wait::Waiting { .. }) {
      return Left::nothing();
    }
    // The seal first: where it reads set, the close has settled what this place held.
    if self.sealed_in_line(grants, wait).is_some() {
      return Left::nothing();
    }
    let (stored, granted) = {
      counters::hit(Event::ReserveLineLock);
      let mut line = lock(&self.line);
      let Wait::Waiting { key, .. } = mem::replace(wait, Wait::Done) else {
        unreachable!("the reserve is in the line");
      };
      self.quiet.parked.fetch_sub(1, Ordering::SeqCst);
      let (stored, granted) = match line.state(&key) {
        State::Queued => {
          let (_, stored) = line.remove(key);
          // The rule of the line: where this was the last place queued, `WAITING` is cleared in
          // this hold. And its order: the flag is cleared before the count falls.
          if line.queued() == 0 {
            grants.clear_waiting();
          }
          self.quiet.in_line.fetch_sub(1, Ordering::SeqCst);
          (stored, None)
        }
        State::Notified => {
          let (_, stored) = line.remove(key);
          (stored, self.pass_on(&mut line, grants))
        }
        // Closed by the close that sealed the room, after this call read the seal clear. The
        // place stays, with the wake that close left owed in it, as it does where the seal reads
        // set: both are the sealing call's, which runs that wake before it returns.
        State::Closed => (None, None),
      };
      self.check(&line);
      (stored, granted)
    };
    Left { stored, granted }
  }

  /// Ends the wait of a reserve in line whose lane's room reads sealed, with no lock, and answers
  /// the proof; `None` where the room is not sealed.
  ///
  /// The close that set the seal closed every place in the line, this one among them, and settled
  /// a grant it held, before its seal showed. So the verdict is `Closed`, and nothing of the
  /// lane's rests on the place. The place stays in the line, with the wake that close left owed
  /// in it: both are the closer's, so neither this call nor the future's drop after it waits for
  /// this line's lock, which that closer may still hold.
  fn sealed_in_line(&self, grants: &Grants, wait: &mut Wait) -> Option<Sealed> {
    debug_assert!(
      matches!(wait, Wait::Waiting { .. }),
      "the reserve is in the line"
    );
    let sealed = grants.sealed()?;
    *wait = Wait::Done;
    self.quiet.parked.fetch_sub(1, Ordering::SeqCst);
    Some(sealed)
  }

  /// One unit back with no item: [`Grants::give_back`], and the pass where a reserve is in line.
  /// The give-back's step reads both flags. Where it reads `SEALED`, this returns at once, with no
  /// pass, no load and no lock. Where it reads `WAITING`, the pass runs; where it reads neither, one
  /// load of `in_line` follows, and the pass runs where that load reads a place. Answers what the
  /// pass left, for the caller to run once its own state changes are done.
  ///
  /// A sealed word owes no pass: the seal closed every place in the line and settled every grant
  /// not taken up, and nothing is granted after it, so a pass could grant nobody. And it must not
  /// wait for one: the closer that sealed may still hold the line's lock, and `in_line` still reads
  /// the places it closed until that closer stores its zero. So a unit given back after a close has
  /// returned never waits for another closer that has not, as a reserve that reads the seal never
  /// does.
  ///
  /// The load is for a join inside its look, its place counted and the flag not yet set. A take
  /// and this give-back can leave the word as that look read it, and the step that sets the flag
  /// then succeeds beside this unit: had this call returned with no pass, the flag would stand
  /// beside a unit that no call still owes a pass. Its cost is that one load, on no hot path: a
  /// permit dropped unsent, a guard's unwind and a fan-out's give-back call this, and a send that
  /// commits or a receive does not.
  pub(crate) fn release(&self, grants: &Grants, received: impl Fn() -> u64) -> Pass {
    let read = grants.give_back();
    if read & SEALED != 0 {
      return Pass::nothing();
    }
    if read & WAITING == 0 {
      // The pair's point on this side, under loom: after the give-back, before the load.
      pair_fence();
      // `SeqCst`: the pair's other half. A join counts its place, then loads the word; this
      // give-back moved the word before this load. Of the two loads, the later in the one total
      // order reads the other side's write: where the join's look missed this unit, this load
      // reads its place. The pass then takes the lock after that look, and grants the place where
      // the lane has room.
      if self.quiet.in_line.load(Ordering::SeqCst) == 0 {
        return Pass::nothing();
      }
    }
    self.pass(grants, received)
  }

  /// A receive's half, once it has taken items: their room is back already, at the pop or at the
  /// store of the lane's `received`. One load of `in_line`; where it reads a place, one load of the
  /// word, and the pass where the word reads no seal. Answers what the pass left, for the caller
  /// to run after the receive.
  ///
  /// A sealed word owes no pass: the seal closed every place in the line and settled every grant
  /// not taken up, nothing is granted after it, and no place goes in after it, since a join reads
  /// the seal under the lock before it inserts. So a pass could grant nobody. And it must not wait
  /// for one: the closer that sealed may still hold the line's lock, and `in_line` still reads the
  /// places it closed until that closer stores its zero. So a receive after a close has returned
  /// never waits for another closer that has not, as a unit given back never does. The word is
  /// loaded only where `in_line` reads a place: a receive beside an empty line pays one load.
  #[inline]
  pub(crate) fn after_receive(&self, grants: &Grants, received: impl Fn() -> u64) -> Pass {
    // The pair's point on this side, under loom: after the move of `received`, before the load.
    pair_fence();
    // `SeqCst`: the pair's other half. A join counts its place, then looks; this receive moved
    // `received` before this load. Of the two loads, the later in the one total order reads the
    // other side's write: where the join's look missed this receive's room, this load reads its
    // place.
    if self.quiet.in_line.load(Ordering::SeqCst) == 0 {
      return Pass::nothing();
    }
    // The seal, with no lock. Where it reads set, the seal closed every place this load read.
    if grants.sealed().is_some() {
      return Pass::nothing();
    }
    self.pass(grants, received)
  }

  /// The grant pass. Under the line's lock, while a place is queued: it stops where the word reads
  /// sealed, or where the lane has no room; else it grants the oldest queued place. The first
  /// grant's waker is taken out for the caller; each further one is left owed in its place, and
  /// `more` is set.
  ///
  /// A unit that the counts showed free is granted here by the time the call that gave it
  /// returns, or by another call's pass that ran first. A unit given back while the pass runs
  /// fails its compare-and-swap, and the pass loads the word again.
  fn pass(&self, grants: &Grants, received: impl Fn() -> u64) -> Pass {
    counters::hit(Event::PassCalls);
    counters::hit(Event::ReserveLineLock);
    let mut line = lock(&self.line);
    let mut pass = Pass::nothing();
    let mut granted = false;
    while line.queued() > 0 {
      // `SeqCst`, though it could be weaker: every decision on its count is checked by the grant's
      // compare-and-swap, and its flags change only under the lock this holder holds.
      let word = grants.load();
      // Nothing is granted on a sealed lane: a seal waits for this lock, and after it nobody is
      // queued.
      if word & SEALED != 0 {
        break;
      }
      // `received`, `SeqCst`, after the word.
      if !grants.has_room(word, received()) {
        break;
      }
      let Some(waker) = self.grant_oldest(&mut line, grants, word, granted) else {
        continue;
      };
      if granted {
        pass.more = true;
      } else {
        pass.first = waker;
        granted = true;
      }
    }
    self.check(&line);
    pass
  }

  /// The one grant: a take that the lock's holder makes for the oldest queued place, one
  /// compare-and-swap of the grant word from `read`, the word its look loaded. It clears `WAITING`
  /// in that same step where the place is the last one queued: the rule of the line. Where it
  /// stands, the place is `Notified`, and `in_line` falls by one, after the flag: the order of the
  /// line.
  ///
  /// The place's wake is taken out and answered, or, with `owed`, left owed in its place for
  /// [`dispatch_granted`](Self::dispatch_granted); where the room is sealed first, for the sealing
  /// call's [`dispatch`](Self::dispatch). `None` where the word has moved since `read`: the caller
  /// looks again.
  fn grant_oldest(
    &self,
    line: &mut Waiters,
    grants: &Grants,
    read: u64,
    owed: bool,
  ) -> Option<Option<Waker>> {
    if !grants.grant(read, line.queued() == 1) {
      return None;
    }
    let waker = if owed {
      let notified = line.notify_oldest_owed();
      debug_assert!(notified, "a place is queued");
      None
    } else {
      line.notify_oldest().flatten()
    };
    // `SeqCst`: the lock orders it, and `SeqCst` is the simplest.
    self.quiet.in_line.fetch_sub(1, Ordering::SeqCst);
    Some(waker)
  }

  /// Under the lock: the unit of a granted place that left before it was told. It passes to the
  /// oldest queued place, which is `Notified` and holds it, and no count of units moves: where
  /// that place was the last queued, `WAITING` is cleared first, by the rule of the line, and
  /// `in_line` falls after. Its waker is answered, for the caller to wake.
  ///
  /// With no place queued the unit is free again, given back: `WAITING` is clear already, by the
  /// invariant of the line.
  fn pass_on(&self, line: &mut Waiters, grants: &Grants) -> Option<Waker> {
    match line.queued() {
      0 => {
        // No place is queued, and the room is not sealed: a seal takes this lock, and would have
        // closed the leaving place. So the word reads no `WAITING`, and nobody is owed a pass.
        // Nor the load of `in_line` that a give-back owes where it reads neither flag: a join
        // counts its place and looks in one hold of this lock, which this call holds, so no join
        // is inside its look, and the count reads no place.
        let _ = grants.give_back();
        None
      }
      queued => {
        if queued == 1 {
          grants.clear_waiting();
        }
        let waker = line.notify_oldest().flatten();
        // `SeqCst`: the lock orders it, and `SeqCst` is the simplest.
        self.quiet.in_line.fetch_sub(1, Ordering::SeqCst);
        waker
      }
    }
  }

  /// Seals the lane's room, and answers the proof, with whether THIS call sealed it: `SEALED`
  /// set, every grant not taken up settled back, and every reserve in line closed, its wake owed.
  /// A second call changes nothing, and answers the same proof with `false`.
  ///
  /// **The call that seals owes every wake owed in the line from then on,** its close's and any a
  /// pass left there, and delivers them with [`dispatch`](Self::dispatch) once every state change
  /// of its close is done. A call that finds the room sealed owes none: another call sealed it,
  /// and delivers.
  ///
  /// A room sealed already answers its proof with no lock. A reserve that read the seal comes
  /// here for it, and must not wait for the closer that set the seal, which may be paused before
  /// it lets the lock go. For a reserve the answer is always `false`: the seal it read is never
  /// taken back. A closer closes every place before its seal shows, so every reserve in line is
  /// closed by the time the seal reads set.
  pub(crate) fn close(&self, grants: &Grants) -> (Sealed, bool) {
    if let Some(sealed) = grants.sealed() {
      return (sealed, false);
    }
    counters::hit(Event::ReserveLineLock);
    let mut line = lock(&self.line);
    let sealed = self.seal(&mut line, grants);
    self.check(&line);
    sealed
  }

  /// Under the lock: the proof that the room is sealed, and whether this call sealed it.
  ///
  /// Every place is closed and every grant not taken up is counted first; then one step on the
  /// word gives those units back, clears `WAITING` and sets `SEALED`. So every place is closed and
  /// every grant settled before the seal shows. Every take and every grant expects `SEALED` clear,
  /// so each comes before the seal, which comes before the ring's mark.
  fn seal(&self, line: &mut Waiters, grants: &Grants) -> (Sealed, bool) {
    if let Some(sealed) = grants.sealed() {
      return (sealed, false);
    }
    let settled = line.close_all();
    let sealed = grants.seal(settled);
    // Nobody is queued in a sealed line. The order of the line: the flag was cleared in the step
    // above, before the count falls. `SeqCst`, the simplest.
    self.quiet.in_line.store(0, Ordering::SeqCst);
    (sealed, true)
  }

  /// Wakes the reserves whose wakes are owed in the line, a chunk at a time, each chunk after the
  /// lock: **the delivery of the call that sealed the room,** once every state change of its close
  /// is done. From the seal on, every wake owed in the line is that call's: its close's, and any a
  /// pass left that no other call took out before the seal. A wake is delivered by the thread that
  /// took it from its waiter's place.
  pub(crate) fn dispatch(&self, wakes: &mut Wakes) {
    waiters::dispatch(&self.line, Some(Event::ReserveLineLock), wakes);
  }

  /// [`take_granted`](Self::take_granted), each waker woken under `wakes`'s catch: **the delivery
  /// of a call that did not seal the room,** whose pass left wakes owed.
  pub(crate) fn dispatch_granted(&self, grants: &Grants, wakes: &mut Wakes) {
    self.take_granted(grants, |waker| wakes.wake(Some(waker)));
  }

  /// Takes out the wakes owed in the line for a call that did not seal the room, a chunk at a time
  /// under the lock, and hands each waker to `each` after the lock. Before each chunk, under the
  /// lock, it reads the seal; where the seal reads set, it takes nothing more, and every wake still
  /// owed is left to the sealing call, which delivers it before it returns.
  ///
  /// A seal takes this lock, and leaves its close's wakes owed in that hold. So a chunk taken in an
  /// earlier hold holds none of them, and none is taken in a later one: a call that did not seal
  /// delivers the wakes of grants alone, and the sealing call every wake its close leaves owed.
  ///
  /// **It takes out at most as many wakes as its first look finds owed** ([`Reach::Seen`]), so it
  /// ends. A wake it takes may be one that a later pass left, since another call may have taken
  /// some of those it counted: any call may deliver any wake owed in the line, after its own pass.
  /// No wake is left owed with no call to deliver it. The caller of a pass comes here after its
  /// pass, and its first look counts each wake of that pass, where the wake is still owed then,
  /// neither taken out by another call nor taken off by its reserve, polled first. So at every
  /// instant the wakes owed number no more than what the calls under way here may still take, by
  /// their counts, and the wakes of passes whose callers have not looked yet. A call ends short of
  /// its count only where it finds none left, or at the seal, which leaves the rest to the sealing
  /// call. And no call waits on the grants of others: one with no count could go on taking one
  /// lane's wakes for as long as grants go on there, while a reserve that it granted in another
  /// lane waited for it.
  pub(crate) fn take_granted(&self, grants: &Grants, each: impl FnMut(Waker)) {
    waiters::drain_owed(
      &self.line,
      Some(Event::ReserveLineLock),
      || grants.sealed().is_some(),
      Reach::Seen,
      each,
    );
  }

  /// The check of the count, at each exit from the line's lock, in debug builds: `in_line` is the
  /// line's own count of the places queued. It checks nothing else.
  #[inline]
  fn check(&self, line: &Waiters) {
    debug_assert_eq!(
      self.quiet.in_line.load(Ordering::SeqCst),
      line.queued(),
      "`in_line` counts the places queued"
    );
  }

  /// Holds the line's lock, as a close paused inside it does: how a test stands a reserve beside
  /// a closer that has not let the lock go.
  #[cfg(test)]
  pub(crate) fn hold(&self) -> crate::sync::MutexGuard<'_, Waiters> {
    counters::hit(Event::ReserveLineLock);
    lock(&self.line)
  }

  /// The address and the length of each of its two groups, the line and its counts, for the law
  /// that no two groups of a lane's state share a cache line.
  #[cfg(test)]
  pub(crate) fn spans(&self) -> [(usize, usize); 2] {
    [
      (
        core::ptr::from_ref(&self.line).addr(),
        size_of_val(&self.line),
      ),
      (
        core::ptr::from_ref(&self.quiet).addr(),
        size_of_val(&self.quiet),
      ),
    ]
  }
}

#[inline]
fn done(wait: &mut Wait, verdict: Result<(), Sealed>) -> Poll<Result<(), Sealed>> {
  *wait = Wait::Done;
  Poll::Ready(verdict)
}

#[cfg(all(test, not(loom)))]
std::thread_local! {
  /// Set by a law to run once, on this thread, in a refresh of a waker ([`Reserves::rewake`]):
  /// right after the read of the seal that comes with its clone in hand, and before it takes the
  /// line's lock again. How a law lands a close between that read and that lock.
  static BEFORE_A_RELOCK: core::cell::RefCell<Option<Box<dyn FnOnce()>>> =
    const { core::cell::RefCell::new(None) };
}

/// Sets `hook` to run once, on this thread, in the next refresh of a waker that reads the seal
/// with its clone in hand, right before it takes the line's lock again.
#[cfg(all(test, not(loom)))]
pub(crate) fn before_a_relock(hook: impl FnOnce() + 'static) {
  BEFORE_A_RELOCK.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
}

/// Takes out this thread's hook of [`before_a_relock`], where one is armed still, and drops it.
#[cfg(all(test, not(loom)))]
pub(crate) fn disarm_relock() {
  let hook = BEFORE_A_RELOCK
    .try_with(|slot| slot.borrow_mut().take())
    .ok()
    .flatten();
  drop(hook);
}

/// Runs the hook of [`before_a_relock`], where one is set on this thread. It is taken out of its
/// place before it runs: it runs once.
#[cfg(all(test, not(loom)))]
fn run_before_a_relock() {
  let hook = BEFORE_A_RELOCK.with(|slot| slot.borrow_mut().take());
  if let Some(hook) = hook {
    hook();
  }
}

#[cfg(test)]
mod tests;
