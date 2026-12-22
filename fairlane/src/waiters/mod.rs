//! A queue of waiters, oldest first, behind its owner's lock.
//!
//! - **Each waiter has a place,** named by a [`Key`] its one future holds, and a [`State`] that only
//!   the holder of the owner's lock changes. A waiter learns what happened to it by reading its own
//!   state, so a wake carries nothing.
//! - **Its waker is stored with it.** A notice to one waiter takes the waker out, for the caller to
//!   wake after the lock, or leaves it owed. A notice to all changes every waiter's state and leaves
//!   each waker in its place, on the owed list; [`dispatch`] then wakes them a fixed number at a
//!   time, each chunk after the lock. So a notice to all, or to several, needs no memory beyond the
//!   places themselves. Nothing here clones, wakes or drops a waker under the lock.
//! - **The places live in one vector,** reused. The queued ones form a list through it, oldest
//!   first, and the owed ones another, so a place leaves its list at once. The vector keeps the
//!   most places ever taken at once: waiters, and places left with a wake still owed in them. It
//!   grows through [`Waiters::make_room`], before a waker is handed over.
//! - **A holder that leaves through [`Waiters::leave`] leaves a wake owed in its place where it
//!   is,** for the call that owes it: [`Waiters::take_owed`] frees the place once it takes the
//!   waker out. Until then the place is on no free list, so no waiter that joins meanwhile is put
//!   in it. [`Waiters::remove`] frees a place at once, and an owed waker goes with it: a line frees
//!   a place so only where the wakes owed in it are its holders' to take.

use core::{ops::DerefMut, task::Waker};

use crate::{
  counters::{self, Event},
  sync::{Mutex, lock},
  wake::Wakes,
};

/// No place.
const NIL: usize = usize::MAX;

/// How many owed wakers [`dispatch`] takes out under the lock at a time.
pub(crate) const CHUNK: usize = 32;

/// Where a waiter is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum State {
  /// In line.
  Queued,
  /// Taken out of the line by its owner's notice: for a reserve, granted a unit.
  Notified,
  /// Taken out of the line by a close.
  Closed,
}

/// A waiter's place. Its one holder gives it back to [`Waiters::remove`] or [`Waiters::leave`]; it
/// is neither `Clone` nor `Copy`, so a place has one owner and is freed once. A holder may also
/// drop the key of a place that a close has closed, in a line that takes no waiter again: the
/// place then stays until the line goes, as a reserve of a sealed lane leaves it.
#[derive(Debug)]
pub(crate) struct Key {
  index: usize,
  /// The queue the key belongs to, checked in debug builds.
  #[cfg(debug_assertions)]
  queue: usize,
}

struct Entry<X> {
  state: State,
  /// The waiter's own mark: for a receive, its notification identity.
  tag: X,
  /// `Some` while queued, and while the wake of a notice to all is owed.
  waker: Option<Waker>,
  /// Whether it is on the owed list: a notice to all changed its state and left its waker here.
  owed: bool,
  /// Whether its holder left it while its wake was owed ([`Waiters::leave`]): it stays for that
  /// wake alone, and is freed once [`Waiters::take_owed`] takes the waker out.
  left: bool,
  /// The neighbours in its list: the line while queued, the owed list while owed.
  prev: usize,
  next: usize,
}

enum Slot<X> {
  /// Free, with the next free place.
  Vacant(usize),
  Taken(Entry<X>),
}

/// The ends of a list through the places, and how many places it holds.
#[derive(Clone, Copy)]
struct List {
  head: usize,
  tail: usize,
  len: usize,
}

impl List {
  const EMPTY: Self = Self {
    head: NIL,
    tail: NIL,
    len: 0,
  };
}

/// Which list a place is on.
#[derive(Clone, Copy)]
enum Which {
  Line,
  Owed,
}

pub(crate) struct Waiters<X = ()> {
  slots: Vec<Slot<X>>,
  /// The first free place.
  vacant: usize,
  /// The queued places, oldest first.
  line: List,
  /// The places a notice to all left a waker in, to be woken.
  owed: List,
  queued: usize,
  notified: usize,
  #[cfg(debug_assertions)]
  id: usize,
}

impl<X> Waiters<X> {
  pub(crate) fn new() -> Self {
    Self {
      slots: Vec::new(),
      vacant: NIL,
      line: List::EMPTY,
      owed: List::EMPTY,
      queued: 0,
      notified: 0,
      #[cfg(debug_assertions)]
      id: next_id(),
    }
  }

  /// Waiters in line.
  #[inline]
  pub(crate) fn queued(&self) -> usize {
    self.queued
  }

  /// Places on the owed list: their wakes are owed, and not yet taken out.
  #[inline]
  pub(crate) fn owed(&self) -> usize {
    self.owed.len
  }

  /// The places the vector holds room for, taken or not.
  #[cfg(test)]
  pub(crate) fn room(&self) -> usize {
    self.slots.capacity()
  }

  /// Waiters notified, and not yet removed or left by their holders.
  #[cfg(test)]
  #[inline]
  pub(crate) fn notified(&self) -> usize {
    self.notified
  }

  /// Makes room for one more waiter, where no freed place is left, before a waker is handed over:
  /// the waker is never in a place that is still being made. It allocates as std does.
  pub(crate) fn make_room(&mut self) {
    if self.vacant == NIL {
      self.slots.reserve(1);
    }
  }

  /// Puts a waiter at the back of the line, with its waker and its mark, in the room
  /// [`make_room`](Self::make_room) made: it allocates nothing and cannot fail.
  pub(crate) fn insert(&mut self, waker: Waker, tag: X) -> Key {
    debug_assert!(
      self.vacant != NIL || self.slots.len() < self.slots.capacity(),
      "room was made first"
    );
    let entry = Entry {
      state: State::Queued,
      tag,
      waker: Some(waker),
      owed: false,
      left: false,
      prev: NIL,
      next: NIL,
    };
    let index = if self.vacant == NIL {
      self.slots.push(Slot::Taken(entry));
      self.slots.len() - 1
    } else {
      let index = self.vacant;
      self.vacant = match self.slots[index] {
        Slot::Vacant(next) => next,
        Slot::Taken(_) => unreachable!("the free list names a taken place"),
      };
      self.slots[index] = Slot::Taken(entry);
      index
    };
    self.link_back(Which::Line, index);
    self.queued += 1;
    Key {
      index,
      #[cfg(debug_assertions)]
      queue: self.id,
    }
  }

  /// Where the waiter of `key` is.
  #[inline]
  pub(crate) fn state(&self, key: &Key) -> State {
    self.entry(key).state
  }

  /// Whether the waker stored for `key` wakes the same task as `waker`. No user code runs.
  #[inline]
  pub(crate) fn will_wake(&self, key: &Key, waker: &Waker) -> bool {
    self
      .entry(key)
      .waker
      .as_ref()
      .is_some_and(|stored| stored.will_wake(waker))
  }

  /// Stores `waker` for the queued waiter of `key`, and answers the one it replaces, for the caller
  /// to drop after the lock.
  #[inline]
  pub(crate) fn set_waker(&mut self, key: &Key, waker: Waker) -> Option<Waker> {
    let entry = self.entry_mut(key);
    debug_assert_eq!(entry.state, State::Queued);
    entry.waker.replace(waker)
  }

  /// Whether a waker is stored for the waiter of `key` in an open place: one `Queued`, in line, or
  /// one `Notified` whose wake its notice left owed there. A notice that took the waker out leaves
  /// none. A `Closed` place answers false whatever it holds: the place, and the wake its close left
  /// owed in it, are the closer's, and no other call takes either.
  #[inline]
  pub(crate) fn stores_waker(&self, key: &Key) -> bool {
    let entry = self.entry(key);
    entry.state != State::Closed && entry.waker.is_some()
  }

  /// Stores `waker` for the waiter of `key` in place of the waker stored for it, in an open place
  /// that stores one ([`stores_waker`](Self::stores_waker)), and answers that one, for the caller
  /// to drop after the lock. The place keeps its state, its list and its turn: an owed wake goes
  /// to `waker`.
  #[inline]
  pub(crate) fn replace_waker(&mut self, key: &Key, waker: Waker) -> Option<Waker> {
    let entry = self.entry_mut(key);
    debug_assert!(
      entry.state != State::Closed && entry.waker.is_some(),
      "the waiter's place is open, and stores a waker"
    );
    entry.waker.replace(waker)
  }

  /// Notifies the oldest waiter in line: out of the line, `Notified`, and its waker taken out to be
  /// woken. `None` where nobody is in line.
  pub(crate) fn notify_oldest(&mut self) -> Option<Option<Waker>> {
    let index = self.first_queued()?;
    Some(self.notify_at(index))
  }

  /// Notifies the oldest waiter in line, and leaves its wake owed: out of the line, `Notified`,
  /// and onto the owed list with its waker left in its place, for [`dispatch`] to wake. It counts
  /// as notified, as a waiter whose waker was taken out does: a close reads that count for the
  /// grants not taken up. False where nobody is in line.
  ///
  /// A holder that is polled before the wake reaches it takes its place off the owed list, and its
  /// waker with it ([`remove`](Self::remove)); a close turns it `Closed`, and leaves its wake owed
  /// ([`close_all`](Self::close_all)).
  pub(crate) fn notify_oldest_owed(&mut self) -> bool {
    let Some(index) = self.first_queued() else {
      return false;
    };
    self.unlink(Which::Line, index);
    self.queued -= 1;
    self.notified += 1;
    let entry = self.entry_at_mut(index);
    entry.state = State::Notified;
    entry.owed = true;
    self.link_back(Which::Owed, index);
    true
  }

  /// The oldest place in line, where any is.
  #[inline]
  pub(crate) fn first_queued(&self) -> Option<usize> {
    (self.line.head != NIL).then_some(self.line.head)
  }

  /// The place after `index` in line, where any is. `index` is a place in line.
  #[inline]
  pub(crate) fn next_queued(&self, index: usize) -> Option<usize> {
    let next = self.entry_at(index).next;
    (next != NIL).then_some(next)
  }

  /// The mark of the waiter at the place `index`.
  #[inline]
  pub(crate) fn tag_at(&self, index: usize) -> &X {
    &self.entry_at(index).tag
  }

  /// Notifies the waiter in line at the place `index`: out of the line, `Notified`, and its waker
  /// taken out to be woken.
  pub(crate) fn notify_at(&mut self, index: usize) -> Option<Waker> {
    debug_assert_eq!(self.entry_at(index).state, State::Queued);
    self.unlink(Which::Line, index);
    self.queued -= 1;
    self.notified += 1;
    let entry = self.entry_at_mut(index);
    entry.state = State::Notified;
    entry.waker.take()
  }

  /// Notifies every waiter in line, and leaves each waker owed, for [`dispatch`] to wake.
  pub(crate) fn notify_all(&mut self) {
    self.notified += self.queued;
    self.set_all(State::Notified);
  }

  /// Closes every waiter, queued or notified, and leaves the wakers of those in line owed, for
  /// [`dispatch`] to wake. Answers how many had been notified: for a reserve line, the grants not
  /// taken up.
  pub(crate) fn close_all(&mut self) -> usize {
    let notified = self.notified;
    for slot in &mut self.slots {
      if let Slot::Taken(entry) = slot
        && entry.state == State::Notified
      {
        entry.state = State::Closed;
      }
    }
    self.notified = 0;
    self.set_all(State::Closed);
    notified
  }

  /// Moves every waiter in line to `state` and onto the owed list, its waker left in place.
  fn set_all(&mut self, state: State) {
    let mut at = self.line.head;
    while at != NIL {
      let entry = self.entry_at_mut(at);
      entry.state = state;
      entry.owed = true;
      at = entry.next;
    }
    let line = core::mem::replace(&mut self.line, List::EMPTY);
    if line.head != NIL {
      match self.owed.tail {
        NIL => self.owed.head = line.head,
        tail => {
          self.entry_at_mut(tail).next = line.head;
          self.entry_at_mut(line.head).prev = tail;
        }
      }
      self.owed.tail = line.tail;
      self.owed.len += line.len;
    }
    self.queued = 0;
  }

  /// Takes the wakers of up to `out.len()` owed places into `out`, and answers how many. A place
  /// whose holder left it while its wake was owed ([`leave`](Self::leave)) is freed here, once its
  /// waker is out.
  pub(crate) fn take_owed(&mut self, out: &mut [Option<Waker>]) -> usize {
    let mut taken = 0;
    while taken < out.len() && self.owed.head != NIL {
      let index = self.owed.head;
      self.unlink(Which::Owed, index);
      let entry = self.entry_at_mut(index);
      entry.owed = false;
      out[taken] = entry.waker.take();
      if entry.left {
        drop(self.free(index));
      }
      taken += 1;
    }
    taken
  }

  /// Frees the place of `key`, whatever its state, and answers the state it had and the waker it
  /// still held, for the caller to drop after the lock.
  ///
  /// An owed waker goes with it, unwoken: the holder was polled before its wake reached it, and
  /// needs none. So a line frees a place here only where the wakes owed in it are its holders' to
  /// take: a grant's, in a reserve line, or a change's, in a fan-out's list of waiting sends. A
  /// wake that a close left owed is the closing call's to deliver: a holder that may find one in
  /// its place leaves through [`leave`](Self::leave), or lets go of its key.
  pub(crate) fn remove(&mut self, key: Key) -> (State, Option<Waker>) {
    let (state, owed) = {
      let entry = self.entry(&key);
      (entry.state, entry.owed)
    };
    if owed {
      self.unlink(Which::Owed, key.index);
    } else if state == State::Queued {
      self.unlink(Which::Line, key.index);
      self.queued -= 1;
    }
    if state == State::Notified {
      self.notified -= 1;
    }
    (state, self.free(key.index).waker)
  }

  /// Lets go of the place of `key`, for a holder that leaves its line, and answers the waker the
  /// place still held, for the caller to drop after the lock.
  ///
  /// **A place whose wake is owed is not freed, and its waker is not taken out.** That wake is
  /// owed by the call whose notice left it there, which delivers it ([`dispatch`]); taken out here,
  /// it would be dropped unwoken. So the place stays on the owed list, with its waker, held by
  /// nobody, and counts as notified no more: [`take_owed`](Self::take_owed) frees it once it takes
  /// the waker out. It is on no free list until then, so no waiter that joins meanwhile is put in
  /// it. It answers no waker.
  ///
  /// Any other place is freed, as [`remove`](Self::remove) frees it, and its waker answered.
  pub(crate) fn leave(&mut self, key: Key) -> Option<Waker> {
    let (state, owed) = {
      let entry = self.entry(&key);
      (entry.state, entry.owed)
    };
    if !owed {
      return self.remove(key).1;
    }
    if state == State::Notified {
      self.notified -= 1;
    }
    self.entry_mut(&key).left = true;
    None
  }

  /// Puts the place at `index`, which is on no list, back on the free list, and answers the entry
  /// it held.
  fn free(&mut self, index: usize) -> Entry<X> {
    let slot = core::mem::replace(&mut self.slots[index], Slot::Vacant(self.vacant));
    self.vacant = index;
    match slot {
      Slot::Taken(entry) => entry,
      Slot::Vacant(_) => unreachable!("a key names a taken place"),
    }
  }

  fn list(&mut self, which: Which) -> &mut List {
    match which {
      Which::Line => &mut self.line,
      Which::Owed => &mut self.owed,
    }
  }

  /// Puts the place at `index` at the back of a list.
  fn link_back(&mut self, which: Which, index: usize) {
    let tail = self.list(which).tail;
    {
      let entry = self.entry_at_mut(index);
      entry.prev = tail;
      entry.next = NIL;
    }
    match tail {
      NIL => self.list(which).head = index,
      tail => self.entry_at_mut(tail).next = index,
    }
    let list = self.list(which);
    list.tail = index;
    list.len += 1;
  }

  /// Takes the place at `index` out of a list.
  fn unlink(&mut self, which: Which, index: usize) {
    let (prev, next) = {
      let entry = self.entry_at(index);
      (entry.prev, entry.next)
    };
    match prev {
      NIL => self.list(which).head = next,
      prev => self.entry_at_mut(prev).next = next,
    }
    match next {
      NIL => self.list(which).tail = prev,
      next => self.entry_at_mut(next).prev = prev,
    }
    self.list(which).len -= 1;
    let entry = self.entry_at_mut(index);
    entry.prev = NIL;
    entry.next = NIL;
  }

  #[inline]
  fn entry(&self, key: &Key) -> &Entry<X> {
    #[cfg(debug_assertions)]
    debug_assert_eq!(key.queue, self.id, "a key used on another queue");
    self.entry_at(key.index)
  }

  #[inline]
  fn entry_mut(&mut self, key: &Key) -> &mut Entry<X> {
    #[cfg(debug_assertions)]
    debug_assert_eq!(key.queue, self.id, "a key used on another queue");
    self.entry_at_mut(key.index)
  }

  #[inline]
  fn entry_at(&self, index: usize) -> &Entry<X> {
    match &self.slots[index] {
      Slot::Taken(entry) => entry,
      Slot::Vacant(_) => unreachable!("a key names a taken place"),
    }
  }

  #[inline]
  fn entry_at_mut(&mut self, index: usize) -> &mut Entry<X> {
    match &mut self.slots[index] {
      Slot::Taken(entry) => entry,
      Slot::Vacant(_) => unreachable!("a key names a taken place"),
    }
  }
}

/// Wakes every waker left owed in `line`, [`CHUNK`] at a time: [`drain_owed`], with `counted` as
/// there, no stop and [`Reach::All`], each waker woken under `wakes`'s catch. Fairlane allocates
/// nothing here, so no allocation of its own stands between the notices' state changes and their
/// wakes.
pub(crate) fn dispatch<X>(line: &Mutex<Waiters<X>>, counted: Option<Event>, wakes: &mut Wakes) {
  drain_owed(
    line,
    counted,
    || false,
    Reach::All,
    |waker| wakes.wake(Some(waker)),
  );
}

/// How many places of a line's owed list one drain takes out at most.
#[derive(Clone, Copy)]
pub(crate) enum Reach {
  /// Every one, to the end of the list, with those that other calls leave owed while the drain
  /// runs: [`dispatch`]'s, the delivery of a call that closed the line.
  All,
  /// At most as many as the drain's first look finds owed, so the drain ends however many places
  /// other calls go on leaving. A place it takes may be one that another call left after that
  /// look, since another drain may have taken some of those it counted: any drain may take any
  /// place owed. No place is left owed with no drain to take it: a drain ends short of its count
  /// only where the list is empty, and the places owed never outnumber what the drains under way
  /// may still take, by their counts, plus the places of callers that have not yet looked.
  ///
  /// That rests on each call that leaves places owed draining them right after, under the lock it
  /// left them under: its first look then counts each of its own places that is still owed,
  /// neither taken out by another drain nor taken off by its holder, polled first. And it is what
  /// keeps a caller from waiting on the others: a drain with no count could go on for as long as
  /// other calls left places, and their holders waited again, while its own caller waited for it.
  Seen,
}

/// [`drain`], for a line under its own lock: each taking of `line`'s lock is a hold of the drain.
pub(crate) fn drain_owed<X>(
  line: &Mutex<Waiters<X>>,
  counted: Option<Event>,
  stop: impl Fn() -> bool,
  reach: Reach,
  each: impl FnMut(Waker),
) {
  drain(|| lock(line), counted, stop, reach, each);
}

/// Takes out the wakers left owed in a list of waiters, [`CHUNK`] at a time: each chunk is taken
/// out under its owner's lock into a buffer on the stack, and handed to `each` after it, one waker
/// at a time. For a caller that wakes them now, [`dispatch`]; for one that keeps them for later, a
/// closure that keeps.
///
/// `hold` takes the owner's lock, and answers a guard through which the waiters are reached: a
/// line's own lock ([`drain_owed`]), or the lock of a fan-out's subscribers, whose state holds the
/// sends that wait. Each chunk takes one hold, which is let go before the chunk's wakers are
/// handed out.
///
/// `stop` is asked under the lock, before each chunk is taken. Where it answers true, the drain
/// ends there with nothing more taken, and every waker still owed stays in its place, for another
/// call to take. [`dispatch`] never stops.
///
/// `reach` bounds the drain. With [`Reach::Seen`], its first look, made under the lock that takes
/// its first chunk, counts the places owed, and the drain takes no more than that count: each
/// chunk asks for no more than is left of it. Under either reach, a chunk short of a full one ends
/// the drain: the list was empty, or the count is spent. A place taken under [`Reach::Seen`] may
/// have been left after the first look; see there.
///
/// `counted` is the event that each taking of the lock counts, as every other taking of that lock
/// does; `None` for a lock that counts none, or one whose hold counts itself. The last taking
/// counts too, even one that finds nothing, or that stops.
pub(crate) fn drain<X, G: DerefMut<Target = Waiters<X>>>(
  hold: impl Fn() -> G,
  counted: Option<Event>,
  stop: impl Fn() -> bool,
  reach: Reach,
  mut each: impl FnMut(Waker),
) {
  // With `Reach::Seen`, what is left of the count that the first look made.
  let mut left = None;
  loop {
    let mut chunk: [Option<Waker>; CHUNK] = [const { None }; CHUNK];
    if let Some(event) = counted {
      counters::hit(event);
    }
    let taken = {
      let mut waiters = hold();
      if stop() {
        return;
      }
      let asked = match reach {
        Reach::All => CHUNK,
        Reach::Seen => (*left.get_or_insert_with(|| waiters.owed())).min(CHUNK),
      };
      waiters.take_owed(&mut chunk[..asked])
    };
    for waker in chunk[..taken].iter_mut().filter_map(Option::take) {
      each(waker);
    }
    if taken < CHUNK {
      return;
    }
    if let Some(left) = &mut left {
      *left -= taken;
      if *left == 0 {
        return;
      }
    }
  }
}

/// A fresh queue's identity, for the debug check that a key goes back to its own queue. A plain
/// std atomic: it is not part of any model.
#[cfg(debug_assertions)]
fn next_id() -> usize {
  static NEXT: core::sync::atomic::AtomicUsize = core::sync::atomic::AtomicUsize::new(0);
  NEXT.fetch_add(1, core::sync::atomic::Ordering::Relaxed)
}

#[cfg(test)]
mod tests;
