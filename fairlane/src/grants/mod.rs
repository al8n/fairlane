//! A lane's grant word: the units taken out of the lane's room, and the two flags that decide who
//! may take one, in one word.
//!
//! The word is `granted << 2 | WAITING | SEALED`.
//!
//! - **`granted`** counts every unit ever taken out of the lane's room, less every unit given back
//!   with no item. The lane's other count, `received`, is every item ever taken out of it. So the
//!   lane holds `granted − received` units, in items queued and in units held, and its free room is
//!   its capacity less that: the sending side moves the first count, and the receiving side the
//!   second. A receive gives room back by taking its item, and writes nothing here.
//! - **`WAITING`** is set while a reserve waits in the lane's line. No take succeeds while it is
//!   set: a unit that comes back is granted to the oldest reserve in line.
//! - **`SEALED`** seals the lane's room: once set it stays set, and nothing is granted from then on.
//!   It is a step of the lane's close, not the close itself, which is the mark on the lane's ring;
//!   a [`Sealed`] is the proof that the step is made, and the mark asks for it.
//!
//! The flags change only under the lane's reserve lock: the line sets `WAITING` and clears it, and
//! the close seals ([`reserves`](crate::reserves)).
//!
//! **A take** is one compare-and-swap that expects both flags clear and `granted` below the lane's
//! limit, `received + capacity`, so the bound and both flags are read in the step that acts on them.
//! It reads the word's flags first, and a refusal by one reads the word alone. Then it reads the
//! limit from a cache, stored `Release` and loaded `Acquire`: the `SeqCst` load of `received` that
//! a cached limit was made from comes before each compare-and-swap that spends it, in the one total
//! order of the `SeqCst` operations. Where the cache reads full, the take loads `received` once
//! and compares again, with the truth: a refusal by the count is made only on a limit loaded after
//! the word it compares. A blocking door's take can stop at the full cache instead, with no load
//! of `received` ([`Grants::try_take_cached`]): it refuses nothing by the count then, and the door
//! takes with the truth before it answers that the lane is full.
//!
//! **A unit back with no item,** a permit dropped unsent, a guard's unwind or a fan-out's
//! give-back, is one `fetch_sub`, which reads both flags in the same step, and answers them. Where
//! it reads `SEALED`, its caller owes no pass, and returns at once: the seal closed every place in
//! the line, and nothing is granted after it. Where it reads `WAITING`, its caller runs a pass
//! before it returns. Where it reads neither, its caller loads the count of places queued after
//! that step, and runs the pass where the count reads one: a reserve may be inside its join's look
//! then, its place counted and the flag not yet set ([`reserves`](crate::reserves)).
//!
//! **While `WAITING` is set,** no take succeeds, whatever the counts read. A unit that the counts
//! show free then is one that a call still in progress gave back, with its item or with none, and
//! that no pass has reached. By the time that call returns a pass has run, its own or another
//! call's that ran first: it grants such units to the places queued, oldest first. The grant of the
//! last place clears the flag, as the leave of the last place does, and whatever is left is free.
//! Until then the lane can show more free units than places queued, and still refuse.
//!
//! - **Who may take a unit.** While `WAITING` is set, no take succeeds: a unit that comes back is
//!   granted by a holder of the line's lock, to the oldest place queued. Between a reserve's count
//!   of itself in the line and its setting of the flag, its place is queued with the flag clear,
//!   and a take may still spend a unit then: that take comes before the reserve begins to wait.
//! - **What a refusal by the flag claims.** That some order of the calls' steps explains it, in
//!   which an item's room comes back by a step of its own, after the item is taken and before its
//!   receive returns: the pop itself while `WAITING` is clear, a pass's step while it is set. Where
//!   the refusal stands in that order a reserve waits, and every unit is in an item queued, in a
//!   unit held, or in the room of an item taken that is not back yet. It does not claim that the
//!   lane held its capacity in items and units then: a receive still running may have emptied it,
//!   and another call may have seen it empty. A unit given back by a call that has returned can
//!   come before the refusal in that order.
//!
//! `granted` has 62 bits. It is at most every item ever committed to the lane, plus the lane's
//! capacity: the items committed are below 2^61, and so is the capacity, so `granted` fits its
//! bits. A constant assertion below keeps that true.

use crate::{
  counters::{self, Event},
  options::MAX_CAPACITY,
  ring::LAST,
  sync::{AtomicU64, Ordering},
};

/// A reserve waits in the lane's line: no take succeeds.
pub(crate) const WAITING: u64 = 0b01;
/// The lane's room is sealed: nothing is granted from now on.
pub(crate) const SEALED: u64 = 0b10;
/// One unit of `granted`.
pub(crate) const UNIT: u64 = 0b100;

// The most `granted` reaches: one past a lane's last position, plus the largest capacity. It fits
// the word's 62 bits, and no later edit of either bound can break that and still compile.
const _: () = assert!(LAST + 1 + (MAX_CAPACITY as u64) < 1 << 62);

/// Why a take could not.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Refusal {
  /// The lane's room is sealed.
  Sealed,
  /// A reserve waits in the lane's line.
  Waiting,
  /// Every unit of the lane's room is out.
  Full,
}

/// Why a take that loads no `received` took nothing ([`Grants::try_take_cached`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Cached {
  /// A refusal by a flag, as [`Grants::try_take`] answers it.
  Refused(Refusal),
  /// The cache of the lane's limit reads full beside the word the take compared, which counts
  /// `granted` units out. It is no refusal by the count: the lane may have room all the same.
  Full { granted: u64 },
}

/// The units a word counts as taken out.
#[inline]
pub(crate) const fn granted(word: u64) -> u64 {
  word >> 2
}

/// A word of `granted` units and the given flags.
#[inline]
pub(crate) const fn word(granted: u64, flags: u64) -> u64 {
  granted << 2 | flags
}

/// The refusal a word's flags make whatever the limit, where it has either: `SEALED` first, then
/// `WAITING`. A take reads it before anything else.
#[inline]
const fn flagged(word: u64) -> Option<Refusal> {
  if word & SEALED != 0 {
    Some(Refusal::Sealed)
  } else if word & WAITING != 0 {
    Some(Refusal::Waiting)
  } else {
    None
  }
}

/// The word after one unit is taken where `limit` units may be out, or why it cannot be.
///
/// The refusals are read in this order, and the order is part of the contract: `SEALED` first,
/// then `WAITING`, then the count. A refusal by a flag never looks at the limit.
#[inline]
pub(crate) const fn take(word: u64, limit: u64) -> Result<u64, Refusal> {
  if let Some(refusal) = flagged(word) {
    Err(refusal)
  } else if granted(word) >= limit {
    Err(Refusal::Full)
  } else {
    Ok(word + UNIT)
  }
}

/// The word after a grant to the oldest reserve in line: one more unit, and `WAITING` cleared where
/// that reserve is the `last` one in line.
#[inline]
pub(crate) const fn grant(word: u64, last: bool) -> u64 {
  let next = word + UNIT;
  if last { emptied(next) } else { next }
}

/// The word with `WAITING` set.
#[inline]
pub(crate) const fn waiting(word: u64) -> u64 {
  word | WAITING
}

/// The word with `WAITING` cleared: no reserve is left in line.
#[inline]
pub(crate) const fn emptied(word: u64) -> u64 {
  word & !WAITING
}

/// The word a seal leaves: the `settled` units of grants that no reserve took up given back,
/// `WAITING` cleared, `SEALED` set.
///
/// It wraps rather than panics: a seal runs inside drops, and a count that a defect left short
/// must show as a lane that reads full, never as a panic during an unwind.
#[inline]
pub(crate) const fn sealed(word: u64, settled: u64) -> u64 {
  self::word(granted(word).wrapping_sub(settled), SEALED)
}

/// Whether a word leaves room for one more unit where `limit` units may be out.
#[inline]
pub(crate) const fn room(word: u64, limit: u64) -> bool {
  granted(word) < limit
}

/// Proof that a lane's room is sealed: its word reads `SEALED`, for good, and no reserve of the
/// lane is granted from now on.
///
/// It is made only here, where the word is read sealed ([`Grants::sealed`]) or made so
/// ([`Grants::seal`]). A ring's mark asks for one, so no lane is marked before its room is sealed;
/// and a reserve that holds one answers `Closed` only through its lane, which marks the ring first.
///
/// It names no lane: the type would take the proof of another lane's room as well. The lane's own
/// state is the one caller of a ring's mark, and it pairs the proof of its room with its own ring;
/// that pairing is the caller's to keep.
#[derive(Debug)]
#[must_use = "a sealed room is followed by its ring's mark"]
pub(crate) struct Sealed(());

/// A lane's grant word, with a cache of the lane's limit beside it. Every step that changes the
/// word is one named method, each one read-modify-write: there is no general update, so no retry
/// can carry an old verdict into a step.
pub(crate) struct Grants {
  /// `granted << 2 | WAITING | SEALED`.
  word: AtomicU64,
  /// A past `received + capacity`, stored `Release` and loaded `Acquire`: the load of `received`
  /// that it was made from comes before each take that spends it. Where it reads full, a take
  /// reads the truth.
  limit: AtomicU64,
  capacity: u64,
}

impl Grants {
  /// The word of a lane of `capacity` that nothing has left: no unit out, no flag, and the cache
  /// holding the truth, `received + capacity` with nothing received.
  pub(crate) fn new(capacity: usize) -> Self {
    let capacity = capacity as u64;
    Self {
      word: AtomicU64::new(0),
      limit: AtomicU64::new(capacity),
      capacity,
    }
  }

  /// The word: one `SeqCst` load.
  #[inline]
  pub(crate) fn load(&self) -> u64 {
    self.word.load(Ordering::SeqCst)
  }

  /// Whether `word` leaves room for one more unit beside `received`: the test of a look and of a
  /// pass, against the truth.
  #[inline]
  pub(crate) fn has_room(&self, word: u64, received: u64) -> bool {
    room(word, received + self.capacity)
  }

  /// Takes one unit, or answers why not: the first step of every reserve and every send.
  ///
  /// `received` is the lane's reading of every item taken out of it, a `SeqCst` load. It is called
  /// only where the cache reads full, once for each word read, and never for a refusal by a flag.
  ///
  /// - **The bound,** in `S`, the one total order of the `SeqCst` operations. `granted` rises here
  ///   only by a compare-and-swap that read `granted` below a limit. That limit is the cache's
  ///   first value, the truth with nothing received, or was made from a `SeqCst` load of
  ///   `received` that precedes the compare-and-swap in `S`: this call's own load, or, through the
  ///   cache, the load of the take that stored it. `received` never goes back, so at the
  ///   compare-and-swap's place in `S` the limit is at most `received + capacity`, and `granted`
  ///   rises at most to it. The word holds the count and both flags, so an equal word is an equal
  ///   state, and a compare-and-swap that succeeds late is still right.
  /// - **A refusal by the count** is answered only for a limit loaded after the word it compares:
  ///   the lane was full when that word was read, since `received` only rises.
  /// - **A refusal by a flag** reads this word alone. What one by `WAITING` claims is the module's
  ///   to say.
  pub(crate) fn try_take(&self, received: impl Fn() -> u64) -> Result<(), Refusal> {
    counters::hit(Event::TakeCalls);
    // `SeqCst`: a refusal is decided on this word, or on one that a failed compare-and-swap below
    // answers, with no compare-and-swap after it.
    let mut word = self.word.load(Ordering::SeqCst);
    // The flags first, before anything else is loaded: a refusal by one reads this word alone. A
    // word that a failed compare-and-swap answers has its flags read first too, by `take`.
    if let Some(refusal) = flagged(word) {
      return Err(refusal);
    }
    // `Acquire`, against the `Release` of each store into the cache. The value read is the cache's
    // first, the truth with nothing received, or one that a take made from its `SeqCst` load of
    // `received`, sequenced before its store. That store synchronizes with this load, and this
    // load is sequenced before each compare-and-swap below. So the load of `received` strongly
    // happens before the compare-and-swap that spends the limit, and precedes it in `S`, as does
    // every item taken out that it counted. At the compare-and-swap's place in `S`, `received` is
    // at least what the limit was made from, so `granted` rises at most to `received + capacity`.
    // `Relaxed` would order nothing: `S` could then place the compare-and-swap before an item taken
    // out that the limit counted, and there the lane would hold one unit more than its capacity. A
    // stale value is never above the truth, and costs one more look; no refusal rests on it.
    let mut limit = self.limit.load(Ordering::Acquire);
    // Whether `limit` is the truth, loaded after `word`.
    let mut fresh = false;
    loop {
      match take(word, limit) {
        Ok(next) => {
          // `SeqCst` on success: the bound, `WAITING` and the seal are read in this one step. And
          // on failure: the word it answers can decide a refusal.
          match self
            .word
            .compare_exchange_weak(word, next, Ordering::SeqCst, Ordering::SeqCst)
          {
            Ok(_) => return Ok(()),
            Err(seen) => {
              counters::hit(Event::TakeCasFail);
              word = seen;
              // A new word: a refusal by the count must load the truth again, after it.
              fresh = false;
            }
          }
        }
        Err(Refusal::Full) if !fresh => {
          counters::hit(Event::TakeLimitRead);
          limit = received() + self.capacity;
          // `Release`: the `SeqCst` load of `received` just made is sequenced before this store, so
          // a take whose `Acquire` load reads the value has that load of `received` before its own
          // compare-and-swap in `S`.
          self.limit.store(limit, Ordering::Release);
          fresh = true;
        }
        Err(refusal) => return Err(refusal),
      }
    }
  }

  /// [`try_take`](Self::try_take) on the cache of the limit alone, with no load of `received`: the
  /// take of a blocking door, which waits at a full cache before it looks at the truth.
  ///
  /// It reads the word's flags first, and answers a refusal by one as `try_take` does. Then it
  /// compares the word with the cache. Where the cache leaves room it takes, with `try_take`'s
  /// loads and its compare-and-swap, so under `try_take`'s bound. Where the cache reads full it
  /// answers [`Cached::Full`], with the `granted` of the word it compared, and refuses nothing by
  /// the count: the cache may be stale, and its caller takes with the truth before it answers that
  /// the lane is full.
  ///
  /// The counters see it as a take: its call, and each compare-and-swap it loses.
  pub(crate) fn try_take_cached(&self) -> Result<(), Cached> {
    counters::hit(Event::TakeCalls);
    // `SeqCst`, and the flags read first, as by `try_take`: a refusal by one reads this word alone.
    let mut word = self.word.load(Ordering::SeqCst);
    if let Some(refusal) = flagged(word) {
      return Err(Cached::Refused(refusal));
    }
    // `Acquire`, as `try_take`'s load of the cache, for its bound: the `SeqCst` load of `received`
    // that the value was made from precedes, in `S`, each compare-and-swap that spends it.
    let limit = self.limit.load(Ordering::Acquire);
    loop {
      match take(word, limit) {
        Ok(next) => {
          // `SeqCst` on success and on failure, as `try_take`'s.
          match self
            .word
            .compare_exchange_weak(word, next, Ordering::SeqCst, Ordering::SeqCst)
          {
            Ok(_) => return Ok(()),
            Err(seen) => {
              counters::hit(Event::TakeCasFail);
              word = seen;
            }
          }
        }
        // The count of the word compared: read `SeqCst`, by the load above or by the lost
        // compare-and-swap that answered it. Nothing is decided on it here.
        Err(Refusal::Full) => {
          return Err(Cached::Full {
            granted: granted(word),
          });
        }
        Err(refusal) => return Err(Cached::Refused(refusal)),
      }
    }
  }

  /// One unit back with no item: a permit dropped, a guard's unwind, a fan-out's give-back. One
  /// `fetch_sub`, `SeqCst`, which reads both flags in the same step. It answers them: the word's
  /// `WAITING` and `SEALED` bits as that step found them. The two never stand together, since the
  /// seal clears `WAITING` and nothing sets it after.
  ///
  /// - **`SEALED`:** the caller owes nothing, and returns at once, with no pass, no load and no
  ///   lock. The seal closed every place in the line and settled every grant not taken up, and no
  ///   grant follows it, so a pass could grant nobody. The closer that set it may not have let the
  ///   line's lock go yet, nor stored the count of places queued at zero, and the caller never
  ///   waits for it.
  /// - **`WAITING`:** a reserve waits in line, and the caller runs a pass before it returns.
  /// - **Neither:** the caller owes one `SeqCst` load of the line's count of places queued, after
  ///   this step, and the pass where it reads a place: a join may be inside its look, its place
  ///   counted and the flag not yet set, and a take and this give-back can leave the word as that
  ///   look read it. This step and that load are one side of a pair; the join's count of its place
  ///   and its load of the word are the other. A give-back that no join can be looking beside owes
  ///   no load: one under the line's lock, which every look holds, and one that reads `SEALED`,
  ///   after which no join counts a place.
  ///
  /// It asserts nothing. It runs in drops, where a panic during an unwind would abort the process:
  /// a unit given back twice shows in the counts, as a lane that reads full.
  #[must_use = "a give-back owes a pass where it read `WAITING`, a load where it read no flag"]
  #[inline]
  pub(crate) fn give_back(&self) -> u64 {
    counters::hit(Event::GiveCalls);
    let read = self.word.fetch_sub(UNIT, Ordering::SeqCst) & (WAITING | SEALED);
    if read & WAITING != 0 {
      counters::hit(Event::GiveWaiting);
    }
    read
  }

  /// A grant, which a holder of the line's lock makes for the oldest reserve in line: one strong
  /// compare-and-swap from `read`, the word that holder's look loaded, to [`grant`]. A grant is a
  /// take made for that reserve, so a unit that comes back while `WAITING` is set goes to nobody
  /// else. False where the word has moved since `read`: the holder loads it again.
  #[inline]
  pub(crate) fn grant(&self, read: u64, last: bool) -> bool {
    // `SeqCst` on success: the bound and the seal are read in this step. On failure the word is
    // not used: the holder loads it again, so the failure ordering could be weaker.
    self
      .word
      .compare_exchange(read, grant(read, last), Ordering::SeqCst, Ordering::SeqCst)
      .is_ok()
  }

  /// Sets `WAITING`: one strong compare-and-swap from `read`, the word a look loaded and found no
  /// room beside. False where the word has moved since: the look runs again, at the word and at
  /// `received`.
  ///
  /// It is the only place that sets the flag: never by `fetch_or`, and never by a retry that
  /// carries one look's verdict into a second attempt. Where the word has moved since the look,
  /// the step fails, and the look runs again: it sees a unit given back meanwhile, and where that
  /// unit is still free, grants it to the caller's own place in the same hold, which nobody need
  /// wake. The step can succeed on a word that moved and moved back: while the caller holds the
  /// line's lock only takes and give-backs move the count, and those in between balance: a unit
  /// taken and given back, or given back and taken again. A unit then free beside the flag came
  /// back after the look: through a receive, which loads the count of places queued once it has
  /// moved `received`, or through a give-back that read neither flag, which loads that count
  /// after its step. Either finds the caller's place there, and owes a pass.
  #[inline]
  pub(crate) fn wait(&self, read: u64) -> bool {
    // `SeqCst` on success: `WAITING` is set in the step that reads the word unchanged. On failure
    // the word is not used: the look loads it again, so the failure ordering could be weaker.
    self
      .word
      .compare_exchange(read, waiting(read), Ordering::SeqCst, Ordering::SeqCst)
      .is_ok()
  }

  /// Clears `WAITING`: the step of a leave, or of a grant passed on, that empties the line. The
  /// holder of the line's lock alone calls it. `SeqCst`, as every step of the word.
  #[inline]
  pub(crate) fn clear_waiting(&self) {
    self.word.fetch_and(!WAITING, Ordering::SeqCst);
  }

  /// Seals the room, under the line's lock: the word becomes [`sealed`], the `settled` units of
  /// grants that no reserve took up given back. A compare-and-swap loop that decides each attempt
  /// on the word as it reads then, so a retry carries no stale verdict.
  pub(crate) fn seal(&self, settled: usize) -> Sealed {
    let settled = settled as u64;
    let mut word = self.word.load(Ordering::SeqCst);
    loop {
      // `SeqCst`: every take and every grant expects `SEALED` clear, so each comes before this
      // step in the one total order, and this step before the ring's mark.
      match self.word.compare_exchange_weak(
        word,
        sealed(word, settled),
        Ordering::SeqCst,
        Ordering::SeqCst,
      ) {
        Ok(_) => return Sealed(()),
        Err(seen) => word = seen,
      }
    }
  }

  /// The proof that the room is sealed, where the word reads `SEALED`: one `SeqCst` load, with no
  /// lock. The flag is never cleared, so the proof holds from then on.
  #[inline]
  pub(crate) fn sealed(&self) -> Option<Sealed> {
    if self.load() & SEALED != 0 {
      Some(Sealed(()))
    } else {
      None
    }
  }

  /// Moves an unused word on to `start` units, and its cache to the truth there, as if `start`
  /// items had been granted, committed and received: a lane's door to the end of its positions.
  #[cfg(test)]
  pub(crate) fn skip_to(&self, start: u64) {
    assert_eq!(self.load(), 0, "the word is unused");
    self.word.store(word(start, 0), Ordering::SeqCst);
    // `Release`, as every store into the cache.
    self.limit.store(start + self.capacity, Ordering::Release);
  }
}

#[cfg(test)]
mod tests;
