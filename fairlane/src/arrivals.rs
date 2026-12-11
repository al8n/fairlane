//! A lane's waiting receivers: a line of them under the lane's arrivals lock, and two counts.
//!
//! - **A receive going to sleep** joins the line of every lane its quota admits, under each lane's
//!   lock, and publishes its place in that lane's count of places queued. Then it looks again, in
//!   full.
//! - **A notice belongs to a receive,** not to its place in one lane's line, and a receive holds
//!   one at most. A receive of one lane has no identity: its one place's state is its notice, read
//!   when it leaves, in the hold of the lock that frees the place, so no notice comes between the
//!   read and the leave. A receive of several lanes has one identity, a [`Receive`], shared by its
//!   places in every line: its word holds at most one notice, of one lane, and two receives that
//!   share a task waker are still two.
//! - **An identity comes from its thread's pool,** and goes back to it only through
//!   `Arc::get_mut`, once its receive has left every line, with no lock held. `get_mut` answers
//!   only once no place holds a clone. A place that a close notified, and that its receive left
//!   with the wake owed in it, keeps its clone in the line until the closing call's delivery frees
//!   it: that identity is not pooled, and is dropped with its last place. So no identity is reset
//!   while a place still holds it, and the type keeps that.
//! - **A place is queued** while it is in line with no notice of this lane. `in_line` is the line's
//!   own count of its queued places: the holder of the line's lock stores it whole at each exit
//!   that changed the line ([`publish`](Arrivals::publish)), and nothing else writes it. It is
//!   never moved by one. A count kept by steps could drift from the line by one missed step, and a
//!   count that read zero beside a queued place would lose a wake. `waiting`, the snapshot's count
//!   of receives in the line, notified or not, is kept apart, by its own steps.
//! - **A commit** moves the tail, then reads `in_line` ([`queued`](Arrivals::queued)). Only where
//!   it is not zero does it take the lock and give its lane's notice: to the oldest receive in line
//!   that holds none, whatever notices are outstanding. Where every receive in line holds a notice
//!   already, the notice is dropped: each of them is awake, and must be polled promptly, or dropped
//!   (the crate's contract, "Wakers, policies and items"); the chain covers what is left once one
//!   of them takes. So a commit beside receives that all hold this lane's notice takes no lock.
//! - **The pair: no wakeup is lost.** A receive R joins: it stores the count, then looks. A commit
//!   moves the tail, then loads the count. Both writes and both reads are `SeqCst`, and every write
//!   of the count is made under the line's lock, so the count's modification order is the lock's.
//!   In `S`, the one total order of the `SeqCst` operations: where the commit's load comes before
//!   R's store, the commit's move of the tail comes before R's look, and the look sees the item. A
//!   take reads its lanes through the ring's look at the head and the tail, and waits for a push
//!   that has claimed its position. Where the load comes after the store, it reads the count that
//!   R's store wrote, or a later one.
//! - **A later count that reads zero.** The count is the line's queued places, so zero, read after
//!   R's store, says that R's place is no longer queued: R was notified, or R has left. A place
//!   never goes back to the queue. A notified receive is awake, and its task polls it or drops it.
//!   A receive that left took its items, or is being dropped, or joins again: a join stores the
//!   count again after the commit's load, and looks after it, so its look sees the item. Either way
//!   R does not sleep beside the item.
//! - **What is left for the others.** Where a receive takes fewer items than were committed, the
//!   chain wakes one more queued receive of each lane that still holds an item, by the same read.
//! - **A place that stays counted.** A receive of several lanes that holds another lane's notice
//!   stays queued here. A commit to this lane then takes the lock, finds that receive's identity
//!   held, and gives its notice to the next queued place, or drops it. It costs that lock, until
//!   the receive is polled.
//! - **A notified receive that is dropped** gives its notice again in its lane, by the same rule.
//!   One that woke and goes on to take spends it: the receive that takes the items wakes the next
//!   receive where items are left (the chain), by the same rule.
//! - **A wake that a close leaves owed is the closing call's to deliver.** A close notifies every
//!   receive in line, leaves each wake owed in its place, for its delivery once every state change
//!   of the close is done, and stores the count at zero. A receive polled or dropped before that
//!   delivery reaches it leaves the line, and is counted out, but leaves its place, with the wake
//!   owed in it, where it is: freed, the place would take the wake with it, and the receive would
//!   drop it unwoken. The delivery takes the wake out, runs it, and frees the place. Every call
//!   that delivers here closed this line, a close or a send that found its lane's positions spent,
//!   so only a closing call takes a wake a close owes out of its place: it runs before that close
//!   returns, or on the thread of a concurrent close whose delivery took it out first.

use core::task::Waker;

use crossbeam_utils::CachePadded;

use crate::{
  counters::{self, Event},
  sync::{Arc, AtomicUsize, Mutex, Ordering, lock, pair_fence},
  waiters::{self, Key, State, Waiters},
  wake::Wakes,
};

/// The notification identity of a receive of several lanes, shared by its places in every lane's
/// line.
///
/// One word. A lane giving a notice changes it only by compare-and-swap, `FREE` to its lane, under
/// that lane's lock: the lanes' locks differ, so one word is what keeps a receive to one notice.
/// The receive's leave swaps it to `GONE` unconditionally, before it takes any lock: a notice given
/// before the swap is what the swap answers, given again by the leave, and one given after it fails
/// on `GONE`.
pub(crate) struct Receive {
  /// [`FREE`], a notice's lane plus one, or [`GONE`].
  held: AtomicUsize,
}

/// It holds no notice.
const FREE: usize = 0;
/// It is leaving, and takes no notice.
const GONE: usize = usize::MAX;

impl Receive {
  pub(crate) fn new() -> Self {
    Self {
      held: AtomicUsize::new(FREE),
    }
  }

  /// Leaves for good, before its places do: no line gives it a notice from now on. Answers the
  /// lane whose notice it held, for its leave to give again.
  pub(crate) fn leave(&self) -> Option<usize> {
    match self.held.swap(GONE, Ordering::SeqCst) {
      FREE | GONE => None,
      held => Some(held - 1),
    }
  }
}

pub(crate) struct Arrivals {
  /// The line, under its lock, on a cache line of its own. A place's mark is its receive's
  /// identity, and none for a receive of one lane.
  line: CachePadded<Mutex<Waiters<Option<Arc<Receive>>>>>,
  /// The counts that the slow paths alone write, on a cache line of their own: a commit loads
  /// `in_line` at each item, and a join, a notice, a close or a leave writes it.
  quiet: CachePadded<Quiet>,
}

/// An arrivals line's counts.
struct Quiet {
  /// The places queued: in line with no notice of this lane. The line's own count, stored whole
  /// under the line's lock at each exit that changed the line ([`Arrivals::publish`]).
  in_line: AtomicUsize,
  /// Receives in the line, notified or not: the snapshot's `receivers_waiting`.
  waiting: AtomicUsize,
}

impl Arrivals {
  pub(crate) fn new() -> Self {
    Self {
      line: CachePadded::new(Mutex::new(Waiters::new())),
      quiet: CachePadded::new(Quiet {
        in_line: AtomicUsize::new(0),
        waiting: AtomicUsize::new(0),
      }),
    }
  }

  /// Stores the line's own count of its queued places into `in_line`, `SeqCst`: the one write of
  /// that count, made by the holder of the line's lock, which `line` shows is held, at each exit
  /// that changed the line. It is stored whole, and never moved by one: only the lock's holder
  /// writes it, and it writes what the line itself counts, so no missed step can leave it off by
  /// one. The count's modification order is then the lock's order.
  #[inline]
  fn publish(&self, line: &Waiters<Option<Arc<Receive>>>) {
    self.quiet.in_line.store(line.queued(), Ordering::SeqCst);
  }

  /// Whether a place in the line is queued, with no notice of this lane: `pair_fence`, then one
  /// `SeqCst` load of `in_line`. It is the one read of that count, and it decides whether a notice
  /// is given: a commit's, a chain's, and a notice passed on all ask it.
  ///
  /// It is the commit's half of the pair (the module's documentation): a commit moves the tail,
  /// then reads the count here; a receive going to sleep publishes its place in the count, then
  /// looks. Zero says that no place is queued: every receive in the line holds a notice of this
  /// lane and is awake, or none is in the line.
  #[inline]
  pub(crate) fn queued(&self) -> bool {
    // The pair's point on this side, under loom: after the move of the tail, before the load.
    pair_fence();
    self.quiet.in_line.load(Ordering::SeqCst) != 0
  }

  /// Takes the line's lock once, at the channel's construction: no later call is its first use.
  pub(crate) fn warm(&self) {
    counters::hit(Event::ArrivalsLineLock);
    drop(lock(&self.line));
  }

  /// Joins the line with `waker`, a clone made before the lock, and with the identity of its
  /// receive, none for a receive of one lane; counts itself, and publishes its place in the count
  /// of places queued. The receive looks again after this: it is the receive's half of the pair
  /// (the module's documentation).
  pub(crate) fn listen(&self, waker: Waker, receive: Option<Arc<Receive>>) -> Key {
    let key = {
      counters::hit(Event::ArrivalsLineLock);
      let mut line = lock(&self.line);
      // Room first: it is the one step here that can unwind, and it changes nothing of the line.
      line.make_room();
      let key = line.insert(waker, receive);
      self.quiet.waiting.fetch_add(1, Ordering::SeqCst);
      // The place is published before the lock is let go, and before the receive looks again.
      self.publish(&line);
      key
    };
    // The pair's point on this side, under loom: after the store, before the look.
    pair_fence();
    key
  }

  /// Whether the receiver of `key` was notified. Where not, its waker is kept up to date; a waker
  /// it no longer needs is dropped through `wakes`, after the lock.
  pub(crate) fn woken(&self, key: &Key, waker: &Waker, wakes: &mut Wakes) -> bool {
    let mut fresh: Option<Waker> = None;
    loop {
      {
        counters::hit(Event::ArrivalsLineLock);
        let mut line = lock(&self.line);
        match line.state(key) {
          State::Queued => {
            if line.will_wake(key, waker) {
              drop(line);
              wakes.discard(fresh);
              return false;
            }
            if let Some(new) = fresh.take() {
              let replaced = line.set_waker(key, new);
              drop(line);
              wakes.discard(replaced);
              return false;
            }
          }
          State::Notified | State::Closed => {
            drop(line);
            wakes.discard(fresh);
            return true;
          }
        }
      }
      // The waker changed. Its clone is user code, made with the lock let go; the state is read
      // again once the clone is in hand, so a notification in between is not missed.
      fresh = Some(waker.clone());
    }
  }

  /// Leaves the line, and answers the waker its place held, to be dropped by the caller once the
  /// receive has left every line, and whether the place was notified when it left.
  ///
  /// - **The notice of a receive of one lane** is that answer: its place's state, read in the one
  ///   hold of the lock that frees the place, so no notice can come between the read and the
  ///   leave. A close's notice reads as held too. A notice of a receive with an identity is the
  ///   identity's, answered by its swap before any lock ([`Receive::leave`]), and this answer is
  ///   not its.
  /// - **A place whose wake a close left owed is not freed here,** and answers no waker: the place
  ///   stays, with that wake, for the closing call's [`dispatch`](Self::dispatch), which frees it
  ///   once the wake is out ([`Waiters::leave`]). The receive is counted out all the same, once,
  ///   and the count of places queued is stored again.
  #[must_use = "the stored waker is to be dropped after the lock, and a notice held given again"]
  pub(crate) fn leave(&self, key: Key) -> (Option<Waker>, bool) {
    counters::hit(Event::ArrivalsLineLock);
    let mut line = lock(&self.line);
    // Read in the hold that frees the place: a notice given to it is in its state by now, and
    // none can come after.
    let notified = line.state(&key) != State::Queued;
    let stored = line.leave(key);
    self.quiet.waiting.fetch_sub(1, Ordering::SeqCst);
    self.publish(&line);
    (stored, notified)
  }

  /// Gives lane `lane`'s notice, this line's lane, to the oldest receive in line that holds none,
  /// and answers its waker, for the caller to wake. Where every receive in line holds a notice, the
  /// notice is dropped: they are all awake. Under this line's lock only; no waker runs here.
  ///
  /// Where [`queued`](Self::queued) reads no place queued, it answers `None` and takes no lock:
  /// the pair's argument, in the module's documentation, is why no receive sleeps beside the item
  /// then.
  #[must_use = "the notified receive's waker is to be woken"]
  pub(crate) fn notify(&self, lane: usize) -> Option<Waker> {
    if !self.queued() {
      return None;
    }
    counters::hit(Event::ArrivalsLineLock);
    counters::hit(Event::ArrivalsNotifyLocked);
    let mut line = lock(&self.line);
    let mut at = line.first_queued();
    while let Some(index) = at {
      // A place with no identity is a receive of this lane alone, whose notice is its place's
      // state: it is notified as it is. One with an identity is notified where the identity's
      // compare-and-swap from free succeeds, and passed over where the identity holds a notice.
      let free = line.tag_at(index).as_ref().is_none_or(|receive| {
        receive
          .held
          .compare_exchange(FREE, lane + 1, Ordering::SeqCst, Ordering::SeqCst)
          .is_ok()
      });
      if free {
        let waker = line.notify_at(index);
        // The place is notified, and no longer queued.
        self.publish(&line);
        return waker;
      }
      at = line.next_queued(index);
    }
    None
  }

  /// Notifies every waiting receiver, at a close, each wake owed, for
  /// [`dispatch`](Self::dispatch) once every state change of the close is done. Nobody is queued
  /// after it, and the count of places queued is stored at zero.
  pub(crate) fn close(&self) {
    counters::hit(Event::ArrivalsLineLock);
    let mut line = lock(&self.line);
    line.notify_all();
    self.publish(&line);
  }

  /// Wakes the receivers a close left owed, a chunk at a time, each chunk after the lock, and
  /// frees the place of each that left before its wake was taken out. Only a call that closed this
  /// line delivers here: a close, or a send that found the lane's positions spent.
  pub(crate) fn dispatch(&self, wakes: &mut Wakes) {
    waiters::dispatch(&self.line, Some(Event::ArrivalsLineLock), wakes);
  }

  /// Receivers counted as waiting.
  #[inline]
  pub(crate) fn waiting(&self) -> usize {
    self.quiet.waiting.load(Ordering::SeqCst)
  }

  /// Holds the line's lock, as a call paused inside it does: how a test stands a commit beside a
  /// holder of that lock.
  #[cfg(test)]
  pub(crate) fn hold(&self) -> crate::sync::MutexGuard<'_, Waiters<Option<Arc<Receive>>>> {
    counters::hit(Event::ArrivalsLineLock);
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

/// The identities of the receives of several lanes: each thread keeps a few, so that a sleep takes
/// one and allocates none.
///
/// - **A pool is a fixed array in a thread-local,** reached through `try_with`: it allocates
///   nothing of its own, and cannot keep more than its size. Where the thread's storage is gone,
///   as inside a thread-local's destructor, [`take`](pool::take) makes a fresh identity and
///   [`put`](pool::put) drops it.
/// - **It keeps [`KEPT`](pool::KEPT) at most.** An identity is taken on the thread that sleeps and
///   handed back on the thread that leaves. A runtime that moves tasks between threads would grow
///   a pool with no bound on the thread that only hands them back.
/// - **No code of the caller's runs inside a pool's borrow,** and an identity's drop runs none.
#[cfg(not(loom))]
pub(crate) mod pool {
  use core::cell::RefCell;

  use super::{FREE, Receive};
  use crate::{
    counters::{self, Event},
    sync::Arc,
  };

  /// The identities a thread keeps at most: the rest are dropped.
  pub(crate) const KEPT: usize = 8;

  std::thread_local! {
    /// This thread's identities.
    static POOL: RefCell<[Option<Arc<Receive>>; KEPT]> =
      const { RefCell::new([const { None }; KEPT]) };
  }

  #[cfg(test)]
  std::thread_local! {
    /// The identities allocated on this thread. A `const` count with no destructor.
    static ALLOCATED: core::cell::Cell<usize> = const { core::cell::Cell::new(0) };
  }

  /// An identity for a receive of several lanes: one from this thread's pool, or a fresh one where
  /// the pool is empty or the thread's storage is gone.
  pub(crate) fn take() -> Arc<Receive> {
    POOL
      .try_with(|pool| {
        let mut pool = pool.try_borrow_mut().ok()?;
        pool.iter_mut().rev().find_map(Option::take)
      })
      .ok()
      .flatten()
      .unwrap_or_else(fresh)
  }

  /// Hands `receive` back, once its receive has left every line, with no lock held. It goes back
  /// only through `Arc::get_mut`, which answers only once no place holds a clone: a place that a
  /// close left with its wake owed holds one until the closing call's delivery frees it. So an
  /// identity is reset only where nothing else can reach it: through that exclusive borrow, with
  /// no atomic step. One that a place still holds is let go here, and is dropped with its last
  /// place; one that finds the pool full, or the thread's storage gone, is dropped here.
  pub(crate) fn put(mut receive: Arc<Receive>) {
    let Some(only) = Arc::get_mut(&mut receive) else {
      return;
    };
    *only.held.get_mut() = FREE;
    let _ = POOL.try_with(move |pool| {
      if let Ok(mut pool) = pool.try_borrow_mut() {
        if let Some(slot) = pool.iter_mut().find(|slot| slot.is_none()) {
          *slot = Some(receive);
        }
      }
    });
  }

  /// A fresh identity: the one allocation of the pool, counted.
  fn fresh() -> Arc<Receive> {
    counters::hit(Event::ReceiveArcAlloc);
    #[cfg(test)]
    let _ = ALLOCATED.try_with(|allocated| allocated.set(allocated.get() + 1));
    Arc::new(Receive::new())
  }

  /// The identities allocated on this thread so far.
  #[cfg(test)]
  pub(crate) fn allocated() -> usize {
    ALLOCATED.try_with(core::cell::Cell::get).unwrap_or(0)
  }

  /// The identities this thread's pool keeps now.
  #[cfg(test)]
  pub(crate) fn kept() -> usize {
    POOL
      .try_with(|pool| pool.borrow().iter().filter(|slot| slot.is_some()).count())
      .unwrap_or(0)
  }
}

/// Under loom there is no pool: a model allocates each identity, and drops it at its leave, so no
/// model gains a state.
#[cfg(loom)]
pub(crate) mod pool {
  use super::Receive;
  use crate::{
    counters::{self, Event},
    sync::Arc,
  };

  /// A fresh identity.
  pub(crate) fn take() -> Arc<Receive> {
    counters::hit(Event::ReceiveArcAlloc);
    Arc::new(Receive::new())
  }

  /// Drops `receive`.
  pub(crate) fn put(receive: Arc<Receive>) {
    drop(receive);
  }
}
