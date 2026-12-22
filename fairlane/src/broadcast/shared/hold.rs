//! The hold of the fan-out's lock, and everything that only a hold writes.
//!
//! - **This module alone stores a subscriber's mark, and the set's version.** A send trusts its
//!   snapshot while the version is its snapshot's address, and reads both the version and the
//!   marks with no lock. So a change that takes a subscriber out must withdraw the version before
//!   any mark of it can be read, and install a list's version before it lets the lock go. A mark
//!   stored beside a list's address would let a commit pass that subscriber over and answer, while
//!   a send whose snapshot still held it read its snapshot's version, and answered `Full` of a
//!   lane that was filled only after the commit's answer. A version stored from outside would leave
//!   a hold's flag set beside a list's address, and that hold's next mark would withdraw nothing.
//!   So both stores are private here, each in one function, and the lock is private here too:
//!   every taking of it is a [`Hold`].
//! - **A hold's flag says one thing:** zero stands in the version, and this hold stored it.
//!   [`withdraw`] stores zero where the flag is clear, and sets it; an install stores a list's
//!   address, and clears it. No other code stores the version, and one hold at a time has the
//!   lock. So [`mark`], the one store of any mark, withdraws first: at a hold's first mark, and
//!   again at a mark that follows an install of the same hold. No mark is ever stored beside a
//!   list's address.
//! - **A hold is given ids, and never an entry.** [`Hold::leave`] and [`Hold::depart`] find the
//!   entry of their id in the hold's own list. No door of a hold takes an entry, and the hold's list
//!   shares every present entry, each made by [`Hold::admit`], the one maker of a mark that is
//!   read. So a hold marks nothing but an entry of its own set: an id of another broadcast names
//!   nobody here, as no two subscriptions of the process share an id.
//! - **Every list a hold installs is built by one function,** [`built`], from the hold's own present
//!   list, without the entries whose mark is set, and with a join's newcomer at its place. So no
//!   list that holds a marked subscriber is installed, and none is built from a stale list.
//! - **Nothing between a withdrawal and its install can unwind.** A hold that let the lock go with
//!   zero in the version would send every send back for the present set for ever. A departure's
//!   push never grows the queue: every subscriber's room there was made when it joined
//!   ([`Hold::admit`]). The list without those that left is built in room the size of the present
//!   one, so no size that it asks for can overflow. An allocation that fails aborts the process:
//!   it does not unwind. The hold's drop is a second barrier behind that argument, not a reason to
//!   let a step that can unwind in.
//!
//! What is private here: the lock and what it guards, the version's word, the count of the
//! departures that can be taken, a mark's flag with its one store and its maker, a hold's fields,
//! [`withdraw`], [`mark`] and [`built`]. Each of those has no `pub`, and this module has no child,
//! so no other code can reach them. Each word is a cell whose every access is `SeqCst`
//! (`sync::seq`), so no access here is weaker either.

use core::{
  mem,
  ops::{Deref, DerefMut},
};
use std::collections::VecDeque;

use super::{Entry, List, Shared, Subscriber, SubscriberId, WITHDRAWN, version_of};
use crate::{
  counters::{self, Event},
  lane::Lane,
  policy::Policy,
  sender::Sender,
  sync::{
    self, Arc, Mutex, MutexGuard, lock,
    seq::{SeqBool, SeqUsize},
  },
  waiters::Waiters,
  wake::Wakes,
};

/// A subscriber's mark: whether it has left. Set once, by a hold of this module, after that hold
/// has withdrawn the set's version, and never cleared.
pub(super) struct Mark(SeqBool);

impl Mark {
  /// A mark that is not set: the only value a mark is made with, by [`Hold::admit`].
  #[inline]
  fn new() -> Self {
    Self(SeqBool::new(false))
  }

  /// Whether the subscriber has left: a commit reads it with no lock, before its first copy and
  /// again beside each push. A mark only ever goes one way.
  #[inline]
  pub(super) fn is_set(&self) -> bool {
    self.0.load()
  }

  /// The mark's store: [`mark`]'s alone.
  #[inline]
  fn set(&self) {
    self.0.store(true);
  }
}

/// What the fan-out's lock guards.
struct Subscribers<T, L: Lane, Y: Policy<L>> {
  /// The present subscribers, in the order of their channels' addresses.
  list: List<T, L, Y>,
  /// The subscribers that left because their channel was found closed, oldest first, until
  /// `take_departed` takes them.
  departed: VecDeque<SubscriberId>,
  /// The sends that sleep in a subscriber's line: their wakers, and nothing else. A change of the
  /// set notifies every one of them.
  waiting: Waiters,
}

/// The fan-out's set: its lock, with what the lock guards, and the words that a hold alone writes.
pub(super) struct Set<T, L: Lane, Y: Policy<L>> {
  subscribers: Mutex<Subscribers<T, L, Y>>,
  /// The set's version: the address of the present list ([`version_of`]), or [`WITHDRAWN`] inside
  /// a hold that takes a subscriber out, from before its first step that a send can read without
  /// the lock to its install. Stored by a hold alone, and read without the lock.
  version: SeqUsize,
  /// The departures nobody has taken yet: `take_departed`'s first read, which answers `None` where
  /// it reads none. Raised in the hold that records a departure, before its mark, and lowered in
  /// the hold that takes one.
  recorded: SeqUsize,
}

impl<T, L: Lane, Y: Policy<L>> Set<T, L, Y> {
  pub(super) fn new() -> Self {
    let list: List<T, L, Y> = sync::arc_slice(Vec::new());
    let version = SeqUsize::new(version_of(&list));
    Self {
      subscribers: Mutex::new(Subscribers {
        list,
        departed: VecDeque::new(),
        waiting: Waiters::new(),
      }),
      version,
      recorded: SeqUsize::new(0),
    }
  }

  /// The set's version, read with no lock: a send compares it with its snapshot's address.
  #[inline]
  pub(super) fn version(&self) -> usize {
    self.version.load()
  }

  /// The departures that can be taken, read with no lock: `take_departed`'s `None` rests on it.
  #[inline]
  pub(super) fn recorded(&self) -> usize {
    self.recorded.load()
  }

  /// Whether the fan-out's lock is free at this instant: a lock that a panic poisoned, and that
  /// nobody holds, reads free.
  #[cfg(test)]
  pub(super) fn is_free(&self) -> bool {
    sync::try_lock(&self.subscribers).is_some()
  }
}

/// One hold of the fan-out's lock. Every field is this module's own, so no hold is made by hand,
/// and its flag is written by [`withdraw`] and by an install alone.
///
/// A hold ends through [`end`](Self::end), which installs a list where the hold has withdrawn the
/// set's version, lets the lock go, and only then answers the list it replaced. Its drop does the
/// same for a hold that did not end so: on an unwind, or a path that forgot to end it.
pub(super) struct Hold<'a, T, L: Lane, Y: Policy<L>> {
  /// The lock's guard: `None` once the hold has ended.
  subscribers: Option<MutexGuard<'a, Subscribers<T, L, Y>>>,
  shared: &'a Shared<T, L, Y>,
  /// Whether zero stands in the version, stored by this hold, with no list installed since.
  withdrawn: bool,
}

impl<T, L: Lane, Y: Policy<L>> Shared<T, L, Y> {
  /// A hold of the fan-out's lock: the one taking of the lock, counted.
  pub(super) fn hold(&self) -> Hold<'_, T, L, Y> {
    counters::hit(Event::BroadcastLock);
    Hold {
      subscribers: Some(lock(&self.set.subscribers)),
      shared: self,
      withdrawn: false,
    }
  }

  /// A hold, as one drain of the sends that wait takes it.
  pub(super) fn sends_waiting(&self) -> SendsWaiting<'_, T, L, Y> {
    SendsWaiting(self.hold())
  }
}

/// Zero into the version, where it does not stand there already by this hold: the first step of a
/// change that takes a subscriber out that a send can read without the lock. A read of the version
/// that `S` places after a read of a mark, or after any step that followed one through steps on
/// any channel, comes after this store, and reads it or a later one: none of them is the address
/// of a list that a send has held since before the change, since a replaced list is never installed
/// again, and no list takes the address of one that is alive. So that send goes back for the
/// present set, under the lock.
fn withdraw<T, L: Lane, Y: Policy<L>>(set: &Set<T, L, Y>, withdrawn: &mut bool) {
  if !*withdrawn {
    set.version.store(WITHDRAWN);
    *withdrawn = true;
  }
}

/// The one store of any mark. It withdraws the version first: at the first mark of a hold, and
/// again at a mark that follows an install of the same hold, which stored a list's address there.
fn mark<T, L: Lane, Y: Policy<L>>(
  set: &Set<T, L, Y>,
  withdrawn: &mut bool,
  entry: &Subscriber<T, L, Y>,
) {
  withdraw(set, withdrawn);
  entry.left.set();
}

/// The entry of `id` in `list` that has not left: a hold marks no other entry.
fn present<T, L: Lane, Y: Policy<L>>(
  list: &[Entry<T, L, Y>],
  id: SubscriberId,
) -> Option<&Entry<T, L, Y>> {
  list
    .iter()
    .find(|entry| entry.id == id && !entry.left.is_set())
}

/// The one list a hold installs: the entries of `list` whose mark is not set, in their order, with
/// `newcomer` at its address's place. It is built in room the size of `list`, and one more for a
/// newcomer, so no size that it asks for can overflow.
fn built<T, L: Lane, Y: Policy<L>>(
  list: &[Entry<T, L, Y>],
  newcomer: Option<Entry<T, L, Y>>,
) -> List<T, L, Y> {
  let mut next = Vec::with_capacity(list.len() + usize::from(newcomer.is_some()));
  next.extend(list.iter().filter(|entry| !entry.left.is_set()).cloned());
  if let Some(newcomer) = newcomer {
    let address = newcomer.address();
    let before = next
      .iter()
      .take_while(|present| present.address() < address)
      .count();
    next.insert(before, newcomer);
  }
  sync::arc_slice(next)
}

/// Makes room in the departures for one more subscriber's departure, beside the room of every
/// subscriber in the list and of every departure not taken yet. False where it cannot be made, and
/// then nothing is changed. A join makes it before it adds its subscriber, whatever the departures'
/// setting reads.
///
/// So the queue always has room for the departure of each subscriber in the list: a departure
/// moves one from the list to the queue, and a leave or a take only frees room. A hold that has
/// withdrawn the set's version then pushes with no growth, and cannot unwind there.
fn room<T, L: Lane, Y: Policy<L>>(
  shared: &Shared<T, L, Y>,
  departed: &mut VecDeque<SubscriberId>,
  subscribers: usize,
) -> bool {
  #[cfg(all(test, not(loom)))]
  if shared.no_room.load(crate::sync::Ordering::SeqCst) {
    return false;
  }
  #[cfg(not(all(test, not(loom))))]
  let _ = shared;
  departed.try_reserve(subscribers + 1).is_ok()
}

impl<T, L: Lane, Y: Policy<L>> Hold<'_, T, L, Y> {
  /// What the lock guards. A hold that has ended is gone with its caller's last use of it, so
  /// every door finds the guard.
  #[inline]
  fn guard(&self) -> &Subscribers<T, L, Y> {
    self
      .subscribers
      .as_deref()
      .expect("a hold reaches its guard until it ends")
  }

  #[inline]
  fn guard_mut(&mut self) -> &mut Subscribers<T, L, Y> {
    self
      .subscribers
      .as_deref_mut()
      .expect("a hold reaches its guard until it ends")
  }

  /// The present list, to read.
  #[inline]
  pub(super) fn list(&self) -> &List<T, L, Y> {
    &self.guard().list
  }

  /// The sends that wait: their places, and their wakers.
  #[inline]
  pub(super) fn waiting(&mut self) -> &mut Waiters {
    &mut self.guard_mut().waiting
  }

  /// An `unsubscribe`'s change: the subscriber `id` of this hold's own list, marked, the version
  /// withdrawn first. False, with nothing changed, where the list holds no such subscriber that
  /// has not left. The list without it is installed at the hold's end.
  pub(super) fn leave(&mut self, id: SubscriberId) -> bool {
    let Self {
      subscribers,
      shared,
      withdrawn,
    } = self;
    let Some(subscribers) = subscribers.as_deref() else {
      return false;
    };
    let Some(entry) = present(&subscribers.list, id) else {
      return false;
    };
    mark(&shared.set, withdrawn, entry);
    true
  }

  /// The departure of the subscriber `id` of this hold's own list, found closed by a send: the
  /// version withdrawn; the id queued, in the room its join made, and counted; and the mark last,
  /// so that the departure is counted before its mark can be read. False, with nothing changed,
  /// where the list holds no such subscriber that has not left: it has left already, as many sends
  /// may find one dead subscriber, or `id` is no subscriber of this broadcast. The list without it
  /// is installed at the hold's end.
  ///
  /// `SeqCst`, as every step of the count, which answers `take_departed`'s `None`: a send reads the
  /// mark beside its push with no lock, so a send that passes this subscriber over reads a mark
  /// that `S` places after the count's rise, and the call that follows its answer reads the
  /// departure counted.
  pub(super) fn depart(&mut self, id: SubscriberId) -> bool {
    let Self {
      subscribers,
      shared,
      withdrawn,
    } = self;
    let Some(subscribers) = subscribers.as_deref_mut() else {
      return false;
    };
    // The list and the queue are borrowed apart: the entry is read out of the one while the other
    // is written. Nothing is cloned, and nothing is dropped, under the lock.
    let Subscribers { list, departed, .. } = subscribers;
    let Some(entry) = present(list, id) else {
      return false;
    };
    withdraw(&shared.set, withdrawn);
    #[cfg(all(test, not(loom)))]
    if departed.len() == departed.capacity() {
      shared
        .grown_withdrawn
        .fetch_add(1, crate::sync::Ordering::SeqCst);
    }
    departed.push_back(id);
    shared.set.recorded.add(1);
    mark(&shared.set, withdrawn, entry);
    true
  }

  /// A join: room for its subscriber's departure first. Where that cannot be made, nothing is
  /// changed, and the sender comes back: it is the caller's, and may be its channel's last, so it
  /// is let go after the hold has ended. Then the entry is made, here and nowhere else, and the
  /// list with it at its place is installed, in one store of the version. A join withdraws
  /// nothing. Answers the list it replaced.
  pub(super) fn admit(
    &mut self,
    id: SubscriberId,
    sender: Sender<T, L, Y>,
  ) -> Result<List<T, L, Y>, Sender<T, L, Y>> {
    let Self {
      subscribers,
      shared,
      ..
    } = self;
    let Some(subscribers) = subscribers.as_deref_mut() else {
      return Err(sender);
    };
    if !room(shared, &mut subscribers.departed, subscribers.list.len()) {
      return Err(sender);
    }
    let entry = Arc::new(Subscriber {
      id,
      sender,
      left: Mark::new(),
    });
    Ok(self.install_with(Some(entry)))
  }

  /// The list without the entries that have left, installed: its address into the version, and
  /// every send that waits notified. Answers the list it replaced, which the caller lets go once
  /// the lock is let go.
  pub(super) fn install(&mut self) -> List<T, L, Y> {
    self.install_with(None)
  }

  fn install_with(&mut self, newcomer: Option<Entry<T, L, Y>>) -> List<T, L, Y> {
    let next = built(&self.guard().list, newcomer);
    let Self {
      subscribers,
      shared,
      withdrawn,
    } = self;
    let subscribers = subscribers
      .as_deref_mut()
      .expect("a hold reaches its guard until it ends");
    let old = mem::replace(&mut subscribers.list, next);
    shared.set.version.store(version_of(&subscribers.list));
    subscribers.waiting.notify_all();
    *withdrawn = false;
    old
  }

  /// A take: the oldest departure that nobody has taken, and the count lowered for it.
  pub(super) fn take(&mut self) -> Option<SubscriberId> {
    let Self {
      subscribers,
      shared,
      ..
    } = self;
    let id = subscribers.as_deref_mut()?.departed.pop_front()?;
    shared.set.recorded.sub(1);
    Some(id)
  }

  /// The end of a hold: a list installed where zero stands in the version; then the lock let go;
  /// then the list the install replaced, for the caller to let go after its wakers. The lock is let
  /// go before that list reaches the caller, so no caller can drop it under the lock.
  pub(super) fn end(mut self) -> Option<List<T, L, Y>> {
    let old = if self.withdrawn {
      Some(self.install())
    } else {
      None
    };
    self.subscribers = None;
    old
  }
}

/// A hold that did not end through [`end`](Hold::end): on an unwind, or on a path that forgot to
/// end it. A hold that has ended is left alone, whatever its flag reads, and so is one that
/// withdrew nothing: its guard lets the lock go.
///
/// Where it withdrew the version, in this order: the list without those that left is installed;
/// the lock is let go; the sends it notified are woken, each under its own catch, by the dispatch a
/// change runs; the list it replaced is let go; and a waker's panic is raised again, or disposed of
/// where the thread is unwinding. So no lock is let go with zero in the version, no send sleeps on
/// a notice, and none of the caller's code runs under the lock.
///
/// It is a second barrier, not a leave to put a step that can unwind into a hold. The list it lets
/// go may hold a channel's last sender, whose drop closes that channel and may drop the items it
/// still holds: an item's drop that panics there, inside an unwind, aborts the process, as it
/// would in std.
impl<T, L: Lane, Y: Policy<L>> Drop for Hold<'_, T, L, Y> {
  fn drop(&mut self) {
    if self.subscribers.is_none() || !self.withdrawn {
      return;
    }
    let old = self.install();
    self.subscribers = None;
    let mut wakes = Wakes::new();
    self.shared.dispatch(&mut wakes);
    drop(old);
    wakes.finish();
  }
}

/// A hold, as one drain of the sends that wait takes it: the guard through which it reaches them.
pub(super) struct SendsWaiting<'a, T, L: Lane, Y: Policy<L>>(Hold<'a, T, L, Y>);

impl<T, L: Lane, Y: Policy<L>> Deref for SendsWaiting<'_, T, L, Y> {
  type Target = Waiters;

  #[inline]
  fn deref(&self) -> &Waiters {
    &self.0.guard().waiting
  }
}

impl<T, L: Lane, Y: Policy<L>> DerefMut for SendsWaiting<'_, T, L, Y> {
  #[inline]
  fn deref_mut(&mut self) -> &mut Waiters {
    self.0.waiting()
  }
}
