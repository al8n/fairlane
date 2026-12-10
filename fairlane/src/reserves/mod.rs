//! A lane's waiting reserves: oldest first, and a unit that comes back is granted, not freed.
//!
//! - **The line** is a [`Waiters`] queue under the lane's reserve lock. A release that finds a
//!   reserve in line GRANTS the oldest one its unit by making it `Notified`, under the lock, and
//!   `free` does not move. A close makes every reserve `Closed`, and settles each grant not yet
//!   taken up back into the remaining capacity. A reserve reads its verdict from its own state, so
//!   a wake carries nothing; a reserve that leaves reads what it holds, and passes a grant on or
//!   gives up its place.
//! - **A close seals the room here, and no more.** The lane is closed at its ring's mark, which
//!   comes after. So a reserve that finds the room sealed does not answer `Closed` itself: it
//!   answers with the proof, a [`Sealed`], and its lane marks the ring before it says `Closed`.
//! - **Every path of a reserve reads the seal before it takes the lock:** its first poll, its
//!   join, a later poll and its drop. Where the seal reads set, the path takes no lock: a reserve
//!   that reads the seal never waits for the closer that set it, which may be paused before it
//!   lets the lock go. A reserve in line then leaves its place where it is. The close closed that
//!   place and settled a grant it held, so nothing of the lane's rests on it; the place, and the
//!   wake owed in it, are the closer's, in a line that takes no waiter again.
//! - **The word's flags** change only under the lock, through the line's transitions in
//!   [`remaining`](crate::remaining): `WAITING` is set exactly while a reserve is in line.
//! - **No user code runs under the lock.** A waker is cloned before the lock is taken; one taken
//!   out under it is woken or dropped after it is let go. So even a waker that breaks its contract
//!   by taking this lock again, through a fairlane call, finds it free.
//! - **A release and a leave run no waker at all.** Each answers the wakers it took out, a leave
//!   in a [`Left`], for its caller to run once the caller's own state changes are done.
//! - **No user code runs while a place or a grant has no owner.** A reserve's [`Key`] stays in its
//!   future across every waker clone. It leaves it under the lock, in the step that frees its
//!   place; or with no lock where the room reads sealed, and the place is then the closer's.
//!   Wakers a poll no longer needs go back to the caller in a [`Spare`], to be dropped once the
//!   caller holds its permit.

use core::{
  mem,
  task::{Poll, Waker},
};

use crate::{
  counters::{self, Event},
  reentry,
  remaining::{Back, Join, Refusal, Remaining, Sealed, back, join, left},
  sync::{AtomicUsize, Mutex, Ordering, lock},
  waiters::{self, Key, State, Waiters},
  wake::{Spare, Wakes},
};

/// Where a reserve is.
pub(crate) enum Wait {
  Start,
  /// In the line, or granted or closed and not yet told.
  Waiting(Key),
  Done,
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

pub(crate) struct Reserves {
  line: Mutex<Waiters>,
  /// Reserves that wait and have not resolved: the snapshot's `senders_waiting`.
  parked: AtomicUsize,
}

impl Reserves {
  pub(crate) fn new() -> Self {
    Self {
      line: Mutex::new(Waiters::new()),
      parked: AtomicUsize::new(0),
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
    self.parked.load(Ordering::SeqCst)
  }

  /// Polls the reserve at `wait`, of the channel at `channel`, to its verdict: a unit, or the
  /// proof that the lane's room is sealed. Wakers it no longer needs go to `spare`, for the caller
  /// to drop once it owns the verdict.
  pub(crate) fn poll(
    &self,
    remaining: &Remaining,
    wait: &mut Wait,
    waker: &Waker,
    spare: &mut Spare,
    channel: usize,
  ) -> Poll<Result<(), Sealed>> {
    match wait {
      Wait::Start => match remaining.try_take() {
        Ok(()) => done(wait, Ok(())),
        Err(Refusal::Closed) => done(wait, Err(self.close(remaining).0)),
        Err(Refusal::Busy) => {
          // A reserve that must wait, inside its own channel's choice, would wait for a receive
          // that can never come. Only this slow path pays for the check.
          reentry::refuse(channel, "waited for room");
          self.begin(remaining, wait, waker.clone(), spare)
        }
      },
      Wait::Waiting(_) => self.again(remaining, wait, waker, spare, channel),
      // Polled after it resolved: the future's contract leaves this open, and it never wakes.
      Wait::Done => Poll::Pending,
    }
  }

  /// A reserve whose `take` was refused, with its waker's clone: it takes a unit that came back
  /// meanwhile, or joins the line.
  fn begin(
    &self,
    remaining: &Remaining,
    wait: &mut Wait,
    fresh: Waker,
    spare: &mut Spare,
  ) -> Poll<Result<(), Sealed>> {
    // The seal first: the waker's clone ran since the take was refused, and a close may have
    // sealed the room meanwhile.
    if let Some(sealed) = remaining.sealed() {
      spare.keep(Some(fresh));
      return done(wait, Err(sealed));
    }
    counters::hit(Event::ReserveLineLock);
    let mut line = lock(&self.line);
    let mut current = remaining.load();
    loop {
      // Classified first, each time round: a closed lane or a unit that came back needs no place
      // in line, so only a reserve that joins it can fail to find room.
      let step = join(current);
      let next = match step {
        Join::Closed => {
          let (sealed, _) = Self::seal(&mut line, remaining);
          drop(line);
          spare.keep(Some(fresh));
          return done(wait, Err(sealed));
        }
        Join::Take(next) => next,
        Join::Queue(next) => {
          // Before the word changes, and before the waker is handed over.
          line.make_room();
          next
        }
      };
      match remaining.replace(current, next) {
        Ok(()) if matches!(step, Join::Take(_)) => {
          drop(line);
          spare.keep(Some(fresh));
          return done(wait, Ok(()));
        }
        Ok(()) => {
          *wait = Wait::Waiting(line.insert(fresh, ()));
          self.parked.fetch_add(1, Ordering::SeqCst);
          return Poll::Pending;
        }
        Err(seen) => current = seen,
      }
    }
  }

  /// A reserve in the line, polled again: its verdict, read from its own state, or its waker kept
  /// up to date.
  ///
  /// A verdict is collected at once. A reserve still in line, polled inside its own channel's
  /// choice, is refused by name before it waits again, as one that joins the line is.
  fn again(
    &self,
    remaining: &Remaining,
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
      if let Some(sealed) = self.sealed_in_line(remaining, wait) {
        spare.keep(fresh);
        return Poll::Ready(Err(sealed));
      }
      {
        counters::hit(Event::ReserveLineLock);
        let mut line = lock(&self.line);
        let Wait::Waiting(key) = &*wait else {
          return Poll::Pending;
        };
        match line.state(key) {
          State::Queued if !checked => {
            // Checked with the lock let go: a panic there leaves the line as it is.
            drop(line);
            reentry::refuse(channel, "waited for room");
            checked = true;
            continue;
          }
          State::Queued => {
            if line.will_wake(key, waker) {
              spare.keep(fresh);
              return Poll::Pending;
            }
            if let Some(new) = fresh.take() {
              spare.keep(line.set_waker(key, new));
              return Poll::Pending;
            }
          }
          State::Notified | State::Closed => {
            let Wait::Waiting(key) = mem::replace(wait, Wait::Done) else {
              unreachable!("the reserve is in the line");
            };
            let (state, stored) = line.remove(key);
            self.parked.fetch_sub(1, Ordering::SeqCst);
            spare.keep(stored);
            spare.keep(fresh);
            return Poll::Ready(match state {
              State::Notified => Ok(()),
              // Closed by the close that sealed the room, in one hold of this lock.
              _ => Err(Self::seal(&mut line, remaining).0),
            });
          }
        }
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
  /// reserve its grant passed to, to be woken; and neither, where the room read sealed or the
  /// reserve was in no line.
  pub(crate) fn leave(&self, remaining: &Remaining, wait: &mut Wait) -> Left {
    if !matches!(wait, Wait::Waiting(_)) {
      return Left::nothing();
    }
    // The seal first: where it reads set, the close has settled what this place held.
    if self.sealed_in_line(remaining, wait).is_some() {
      return Left::nothing();
    }
    let (stored, granted) = {
      counters::hit(Event::ReserveLineLock);
      let mut line = lock(&self.line);
      let Wait::Waiting(key) = mem::replace(wait, Wait::Done) else {
        unreachable!("the reserve is in the line");
      };
      let (state, stored) = line.remove(key);
      self.parked.fetch_sub(1, Ordering::SeqCst);
      let granted = match state {
        State::Queued => {
          let queued = line.queued();
          remaining.update(|current| left(current, queued));
          None
        }
        State::Notified => Self::pass_on(&mut line, remaining),
        State::Closed => None,
      };
      (stored, granted)
    };
    Left { stored, granted }
  }

  /// Ends the wait of a reserve in line whose lane's room reads sealed, with no lock, and answers
  /// the proof; `None` where the room is not sealed.
  ///
  /// The close that set the seal closed every place in the line first, this one among them, and
  /// settled a grant it held: the seal is the last change that close makes under the lock. So the
  /// verdict is `Closed`, and nothing of the lane's rests on the place. The place stays in the
  /// line, with the wake that close left owed in it: both are the closer's, so neither this call
  /// nor the future's drop after it waits for this line's lock, which that closer may still hold.
  fn sealed_in_line(&self, remaining: &Remaining, wait: &mut Wait) -> Option<Sealed> {
    debug_assert!(
      matches!(wait, Wait::Waiting(_)),
      "the reserve is in the line"
    );
    let sealed = remaining.sealed()?;
    *wait = Wait::Done;
    self.parked.fetch_sub(1, Ordering::SeqCst);
    Some(sealed)
  }

  /// One unit back: free again where nobody is in line, else granted to the oldest reserve in
  /// line. Answers the granted reserve's waker, for the caller to wake once its own state changes
  /// are done.
  #[must_use = "the granted reserve's waker is to be woken"]
  pub(crate) fn release(&self, remaining: &Remaining) -> Option<Waker> {
    if remaining.try_give().is_ok() {
      return None;
    }
    counters::hit(Event::ReserveLineLock);
    let mut line = lock(&self.line);
    Self::pass_on(&mut line, remaining)
  }

  /// Under the lock: a unit goes to the oldest reserve in line, or to `free` where nobody is in
  /// line.
  fn pass_on(line: &mut Waiters, remaining: &Remaining) -> Option<Waker> {
    // Where to is decided by the line, which only this lock changes; the compare-and-swap loop
    // only absorbs a `take` or a `give`, which move `free` while `WAITING` is clear.
    let queued = line.queued();
    remaining.update(|current| match back(current, queued) {
      Back::Grant(next) | Back::Add(next) => next,
    });
    if queued > 0 {
      line.notify_oldest().flatten()
    } else {
      None
    }
  }

  /// Seals the lane's room, and answers the proof, with whether THIS call sealed it: `CLOSED` set,
  /// every grant not taken up settled back, and every reserve in line closed, its wake owed. A
  /// second call changes nothing, and answers the same proof with `false`.
  ///
  /// **The call that seals owes the line's wakes,** and delivers them with
  /// [`dispatch`](Self::dispatch) once every state change of its close is done. A call that finds
  /// the room sealed owes none: another call sealed it, and delivers.
  ///
  /// A room sealed already answers its proof with no lock. A reserve that read the seal comes
  /// here for it, and must not wait for the closer that set the seal, which may be paused before
  /// it lets the lock go. For a reserve the answer is always `false`: the seal it read is never
  /// taken back. The seal is the last change a closer makes under the lock, so every reserve in
  /// line is closed by the time the seal reads set.
  pub(crate) fn close(&self, remaining: &Remaining) -> (Sealed, bool) {
    if let Some(sealed) = remaining.sealed() {
      return (sealed, false);
    }
    counters::hit(Event::ReserveLineLock);
    let mut line = lock(&self.line);
    Self::seal(&mut line, remaining)
  }

  /// Under the lock: the proof that the room is sealed, and whether this call sealed it.
  fn seal(line: &mut Waiters, remaining: &Remaining) -> (Sealed, bool) {
    if let Some(sealed) = remaining.sealed() {
      return (sealed, false);
    }
    let granted = line.close_all();
    (remaining.seal(granted), true)
  }

  /// Wakes the reserves a close left owed, a chunk at a time, each chunk after the lock. It is the
  /// sealing call's to run: only that call left a wake owed here.
  pub(crate) fn dispatch(&self, wakes: &mut Wakes) {
    waiters::dispatch(&self.line, wakes);
  }

  /// Holds the line's lock, as a close paused inside it does: how a test stands a reserve beside
  /// a closer that has not let the lock go.
  #[cfg(test)]
  pub(crate) fn hold(&self) -> crate::sync::MutexGuard<'_, Waiters> {
    counters::hit(Event::ReserveLineLock);
    lock(&self.line)
  }
}

#[inline]
fn done(wait: &mut Wait, verdict: Result<(), Sealed>) -> Poll<Result<(), Sealed>> {
  *wait = Wait::Done;
  Poll::Ready(verdict)
}

#[cfg(test)]
mod tests;
