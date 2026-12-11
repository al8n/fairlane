//! A lane's waiting receivers: a line of them under the lane's arrivals lock, and a count.
//!
//! - **A receive going to sleep** joins the line of every lane its quota admits, and is counted on
//!   each, under each lane's lock. Then it looks again, in full.
//! - **A notice belongs to a receive,** not to its place in one lane's line. Each pending receive
//!   has one identity, a [`Receive`], shared by its places in every line: it holds at most one
//!   notice, of one lane, and two receives that share a task waker are still two.
//! - **A commit** moves the tail, then reads the count. Only where it is not zero does it take the
//!   lock and give its lane's notice: to the oldest receive in line that holds none, whatever
//!   notices are outstanding. Where every receive in line holds one already, the notice is dropped:
//!   each of them is awake, and must be polled promptly, or dropped (the crate's contract, "Wakers,
//!   policies and items"); the chain covers what is left once one of them takes. The count keeps a
//!   commit that nobody waits for off the lock.
//! - **No wakeup is lost.** The count's changes and the tail's moves are `SeqCst` read-modify-writes,
//!   and both reads are `SeqCst` loads. In the single total order `S`, if the receive's look at the
//!   tail comes before the commit's compare-and-swap, the commit's count load comes after the
//!   receive's increment and reads it, or a later value that still counts the receive while it is
//!   in line. That increment happens-before the load, so the commit's lock comes after the
//!   receive's critical section and finds the receive in line, or the receive already left it,
//!   awake. Otherwise the receive's look comes after the compare-and-swap, and sees the item.
//! - **A notified receive that is dropped** gives its notice again in its lane, by the same rule.
//!   One that woke and goes on to take spends it: the receive that takes the items wakes the next
//!   receive where items are left (the chain), by the same rule.
//! - **A wake that a close leaves owed is the closing call's to deliver.** A close notifies every
//!   receive in line, and leaves each wake owed in its place, for its delivery once every state
//!   change of the close is done. A receive polled or dropped before that delivery reaches it
//!   leaves the line, and is counted out, but leaves its place, with the wake owed in it, where it
//!   is: freed, the place would take the wake with it, and the receive would drop it unwoken. The
//!   delivery takes the wake out, runs it, and frees the place. Every call that delivers here
//!   closed this line, a close or a send that found its lane's positions spent, so only a closing
//!   call takes a wake a close owes out of its place: it runs before that close returns, or on the
//!   thread of a concurrent close whose delivery took it out first.

use core::task::Waker;

use crossbeam_utils::CachePadded;

use crate::{
  counters::{self, Event},
  sync::{Arc, AtomicUsize, Mutex, Ordering, lock, pair_fence},
  waiters::{self, Key, State, Waiters},
  wake::Wakes,
};

/// A pending receive's notification identity, shared by its places in every lane's line.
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
  /// The line, under its lock, on a cache line of its own.
  line: CachePadded<Mutex<Waiters<Arc<Receive>>>>,
  /// The count that the slow paths alone write, on a cache line of its own: a commit loads it at
  /// each item, and a join or a leave writes it.
  quiet: CachePadded<Quiet>,
}

/// An arrivals line's count.
struct Quiet {
  /// Receives in the line, notified or not: the snapshot's `receivers_waiting`.
  waiting: AtomicUsize,
}

impl Arrivals {
  pub(crate) fn new() -> Self {
    Self {
      line: CachePadded::new(Mutex::new(Waiters::new())),
      quiet: CachePadded::new(Quiet {
        waiting: AtomicUsize::new(0),
      }),
    }
  }

  /// Takes the line's lock once, at the channel's construction: no later call is its first use.
  pub(crate) fn warm(&self) {
    counters::hit(Event::ArrivalsLineLock);
    drop(lock(&self.line));
  }

  /// Joins the line with `waker`, a clone made before the lock, and with the identity of its
  /// receive, and counts itself. The receive looks again after this.
  pub(crate) fn listen(&self, waker: Waker, receive: Arc<Receive>) -> Key {
    let key = {
      counters::hit(Event::ArrivalsLineLock);
      let mut line = lock(&self.line);
      line.make_room();
      let key = line.insert(waker, receive);
      self.quiet.waiting.fetch_add(1, Ordering::SeqCst);
      key
    };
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
  /// receive has left every line. A notice the receive held is its identity's, given again by its
  /// leave ([`Receive::leave`]), not by this line.
  ///
  /// A place whose wake a close left owed is not freed here, and answers no waker: the place
  /// stays, with that wake, for the closing call's [`dispatch`](Self::dispatch), which frees it
  /// once the wake is out ([`Waiters::leave`]). The receive is counted out all the same, once.
  #[must_use = "the stored waker is to be dropped after the lock"]
  pub(crate) fn leave(&self, key: Key) -> Option<Waker> {
    counters::hit(Event::ArrivalsLineLock);
    let mut line = lock(&self.line);
    let stored = line.leave(key);
    self.quiet.waiting.fetch_sub(1, Ordering::SeqCst);
    stored
  }

  /// Gives lane `lane`'s notice, this line's lane, to the oldest receive in line that holds none,
  /// and answers its waker, for the caller to wake. Where every receive in line holds a notice, the
  /// notice is dropped: they are all awake. Under this line's lock only; no waker runs here.
  #[must_use = "the notified receive's waker is to be woken"]
  pub(crate) fn notify(&self, lane: usize) -> Option<Waker> {
    pair_fence();
    if self.quiet.waiting.load(Ordering::SeqCst) == 0 {
      return None;
    }
    counters::hit(Event::ArrivalsLineLock);
    counters::hit(Event::ArrivalsNotifyLocked);
    let mut line = lock(&self.line);
    let mut at = line.first_queued();
    while let Some(index) = at {
      if line
        .tag_at(index)
        .held
        .compare_exchange(FREE, lane + 1, Ordering::SeqCst, Ordering::SeqCst)
        .is_ok()
      {
        return line.notify_at(index);
      }
      at = line.next_queued(index);
    }
    None
  }

  /// Notifies every waiting receiver, at a close, each wake owed, for
  /// [`dispatch`](Self::dispatch) once every state change of the close is done.
  pub(crate) fn close(&self) {
    counters::hit(Event::ArrivalsLineLock);
    lock(&self.line).notify_all();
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

  /// The address and the length of each of its two groups, the line and its count, for the law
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
