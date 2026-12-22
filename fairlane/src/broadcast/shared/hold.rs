//! The hold of the fan-out's lock, and everything that only a hold writes.
//!
//! - **This module alone stores a subscriber's mark, and the set's version.** Sends read both with
//!   no lock, and trust their snapshot while the version is its address. So a change that takes a
//!   subscriber out withdraws the version before any mark of it can be read, and installs a list's
//!   version before it lets the lock go. A mark stored beside a list's address would let a commit
//!   pass that subscriber over and answer, while a send whose snapshot still held it answered
//!   `Full` of a lane that was filled only after that answer.
//! - **A hold's flag says one thing:** zero stands in the version, and this hold stored it.
//!   [`withdraw`] sets it and an install clears it, each with its store of the version. [`mark`],
//!   the one store of any mark, withdraws first, so no mark is ever stored beside a list's address,
//!   one that follows an install of the same hold included.
//! - **A hold is given ids, and never an entry,** and, for a departure, the address of its channel
//!   beside the id. [`Hold::leave`] and [`Hold::depart_at`] find the entry in the hold's own list,
//!   so a hold marks nothing but an entry of its own set. [`Hold::admit`] is the one maker of an
//!   entry and its mark.
//! - **Every list a hold installs is built by [`built`],** from the hold's own present list,
//!   without the marked entries. So no installed list holds a marked subscriber, or comes from a
//!   stale list.
//! - **Nothing between a withdrawal and its install can unwind.** A hold that let the lock go with
//!   zero in the version would send every send back for the present set for ever. A departure's
//!   push never grows the queue: its room was made at the join ([`room`]). A trim only pops. The
//!   new list is built in room the size of the present one, so no size it asks for can overflow,
//!   and an allocation that fails aborts the process. The hold's drop is a second barrier behind
//!   that argument, not a reason to let a step that can unwind in.
//! - **A departure is counted, recorded or missed, before its mark can be read,** and an id that a
//!   trim drops is counted missed before it leaves the count of those that can be taken. So the
//!   call that follows a commit's answer finds the departure in one of the two counts, and a `None`
//!   of `take_departed` never hides an id that is neither kept nor counted.
//!
//! The lock, what it guards, and the words are private here, and this module has no child, so no
//! other code can reach them. Every access of a word is `SeqCst` (`sync::seq`).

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
    seq::{SeqBool, SeqU64, SeqUsize},
  },
  waiters::Waiters,
  wake::Wakes,
};

/// A subscriber's mark: whether it has left. Set once, by a hold that has withdrawn the set's
/// version, and never cleared.
pub(super) struct Mark(SeqBool);

impl Mark {
  #[inline]
  fn new() -> Self {
    Self(SeqBool::new(false))
  }

  /// Whether the subscriber has left. A commit reads it with no lock.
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
  /// The subscribers that left because their channel was found closed, untaken, oldest first: no
  /// more than the setting keeps, at the end of a departure's hold and of a take's.
  departed: VecDeque<SubscriberId>,
  /// The sends that sleep in a subscriber's line. A change of the set notifies every one of them.
  waiting: Waiters,
}

/// The fan-out's set: its lock, with what it guards, and the words read without it.
pub(super) struct Set<T, L: Lane, Y: Policy<L>> {
  subscribers: Mutex<Subscribers<T, L, Y>>,
  /// The set's version: the address of the present list ([`version_of`]), or [`WITHDRAWN`] inside a
  /// hold that takes a subscriber out. Stored by a hold alone.
  version: SeqUsize,
  /// The departures that can be taken. Raised in the hold that records one, before its mark;
  /// lowered by a take, and for each id a trim drops, after that id was counted missed.
  recorded: SeqUsize,
  /// The departures' setting, as one word (`departures_word`). `set_departures` stores it with no
  /// lock. Each departure and each take reads it once, and acts on what it read.
  departures: SeqUsize,
  /// The ids dropped untaken. Raised in a hold, before the departure's mark, or before the id
  /// leaves `recorded`.
  missed: SeqU64,
}

impl<T, L: Lane, Y: Policy<L>> Set<T, L, Y> {
  /// A set with no subscriber, under the setting whose word is `departures`.
  pub(super) fn new(departures: usize) -> Self {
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
      departures: SeqUsize::new(departures),
      missed: SeqU64::new(0),
    }
  }

  #[inline]
  pub(super) fn version(&self) -> usize {
    self.version.load()
  }

  /// The departures that can be taken. `take_departed`'s `None` rests on this one load.
  #[inline]
  pub(super) fn recorded(&self) -> usize {
    self.recorded.load()
  }

  #[inline]
  pub(super) fn departures(&self) -> usize {
    self.departures.load()
  }

  /// The setting's one store. It trims nothing: the next departure or take acts on it.
  #[inline]
  pub(super) fn set_departures(&self, departures: usize) {
    self.departures.store(departures);
  }

  #[inline]
  pub(super) fn missed(&self) -> u64 {
    self.missed.load()
  }

  /// Whether the fan-out's lock is free at this instant: a lock that a panic poisoned, and that
  /// nobody holds, reads free.
  #[cfg(test)]
  pub(super) fn is_free(&self) -> bool {
    sync::try_lock(&self.subscribers).is_some()
  }
}

/// One hold of the fan-out's lock.
///
/// A hold ends through [`end`](Self::end), which installs a list where the hold has withdrawn the
/// set's version. Its drop does the same for a hold that did not end so.
pub(super) struct Hold<'a, T, L: Lane, Y: Policy<L>> {
  /// The lock's guard: `None` once the hold has ended.
  subscribers: Option<MutexGuard<'a, Subscribers<T, L, Y>>>,
  shared: &'a Shared<T, L, Y>,
  /// Whether zero stands in the version, stored by this hold, with no list installed since.
  withdrawn: bool,
}

impl<T, L: Lane, Y: Policy<L>> Shared<T, L, Y> {
  /// The one taking of the fan-out's lock, counted.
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

/// Stores zero into the version, where this hold has not already: the first step that a send can
/// read without the lock of a change that takes a subscriber out.
///
/// A read of the version that `S`, the total order of the `SeqCst` operations, places after a read
/// of a mark, or after any step that followed one, reads this store or a later one. None of them is
/// the address of a list that a send has held since before the change. So that send goes back for
/// the present set, under the lock.
fn withdraw<T, L: Lane, Y: Policy<L>>(set: &Set<T, L, Y>, withdrawn: &mut bool) {
  if !*withdrawn {
    set.version.store(WITHDRAWN);
    *withdrawn = true;
  }
}

/// The one store of any mark. It withdraws the version first, again where an install of the same
/// hold has stored a list's address there.
fn mark<T, L: Lane, Y: Policy<L>>(
  set: &Set<T, L, Y>,
  withdrawn: &mut bool,
  entry: &Subscriber<T, L, Y>,
) {
  withdraw(set, withdrawn);
  entry.left.set();
}

/// The entry of `id` in `list` that has not left.
fn present<T, L: Lane, Y: Policy<L>>(
  list: &[Entry<T, L, Y>],
  id: SubscriberId,
) -> Option<&Entry<T, L, Y>> {
  list
    .iter()
    .find(|entry| entry.id == id && !entry.left.is_set())
}

/// As [`present`], for a subscriber whose channel is at `address`: `list` is in the order of its
/// channels' addresses, so only the entries of that address are looked at.
fn present_at<T, L: Lane, Y: Policy<L>>(
  list: &[Entry<T, L, Y>],
  id: SubscriberId,
  address: usize,
) -> Option<&Entry<T, L, Y>> {
  let from = list.partition_point(|present| present.address() < address);
  list
    .iter()
    .skip(from)
    .take_while(|entry| entry.address() == address)
    .find(|entry| entry.id == id && !entry.left.is_set())
}

/// The one list a hold installs: the entries of `list` whose mark is not set, in their order, with
/// `newcomer` at its address's place. Its room is reserved up front, so no size it asks for can
/// overflow.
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

/// Drops the oldest ids in `departed` beyond `bound`, each counted missed before it leaves the
/// count of those that can be taken. That count then reads one too many for an instant, which only
/// sends a take to the lock; it never reads too few beside an id that is neither kept nor counted.
/// It cannot unwind.
fn trim<T, L: Lane, Y: Policy<L>>(
  set: &Set<T, L, Y>,
  departed: &mut VecDeque<SubscriberId>,
  bound: usize,
) {
  while departed.len() > bound && departed.pop_front().is_some() {
    set.missed.add(1);
    set.recorded.sub(1);
  }
}

/// Makes room in the departures for one more subscriber's departure, beside the room of every
/// subscriber in the list and of every departure not taken yet. False where it cannot be made, with
/// nothing changed. A join makes it whatever the setting reads, since the setting can change before
/// that subscriber leaves.
///
/// So the queue always has room for the departure of each subscriber in the list, and a hold that
/// has withdrawn the set's version pushes with no growth.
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
  /// What the lock guards. A hold is consumed by its end, so every door finds the guard.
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

  #[inline]
  pub(super) fn list(&self) -> &List<T, L, Y> {
    &self.guard().list
  }

  #[inline]
  pub(super) fn waiting(&mut self) -> &mut Waiters {
    &mut self.guard_mut().waiting
  }

  /// An `unsubscribe`'s change: the subscriber `id` marked. False, with nothing changed, where the
  /// list holds no such subscriber that has not left. The list without it is installed at the
  /// hold's end.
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

  /// The departure of the subscriber `id`, whose channel, at `address`, a send found closed. False,
  /// with nothing changed, where the list holds no such subscriber that has not left: many sends
  /// may find one dead subscriber. The list without it is installed at the hold's end.
  ///
  /// The address finds its place by a binary search: a commit may record as many departures in one
  /// hold as the list has entries.
  pub(super) fn depart_at(&mut self, id: SubscriberId, address: usize) -> bool {
    self.depart_found(|list| present_at(list, id, address))
  }

  /// [`depart_at`](Self::depart_at) by the id alone, with a scan of the list: the laws' reference.
  #[cfg(all(test, not(loom)))]
  pub(super) fn depart(&mut self, id: SubscriberId) -> bool {
    self.depart_found(|list| present(list, id))
  }

  /// The departure of the entry that `find` finds in the hold's own list. False, with nothing
  /// changed, where it finds none.
  ///
  /// The order is load-bearing: the version withdrawn, the departure counted, the ids beyond the
  /// setting trimmed, and the mark last. A send that passes this subscriber over reads the mark
  /// with no lock, and `S` places that read after the count, so the call that follows its answer
  /// finds the departure counted. The trim runs under every setting, so ids that an earlier, larger
  /// setting kept are dropped here too.
  fn depart_found(
    &mut self,
    find: impl FnOnce(&[Entry<T, L, Y>]) -> Option<&Entry<T, L, Y>>,
  ) -> bool {
    let Self {
      subscribers,
      shared,
      withdrawn,
    } = self;
    let Some(subscribers) = subscribers.as_deref_mut() else {
      return false;
    };
    // The list and the queue are borrowed apart: nothing is cloned or dropped under the lock.
    let Subscribers { list, departed, .. } = subscribers;
    let Some(entry) = find(list) else {
      return false;
    };
    withdraw(&shared.set, withdrawn);
    let bound = shared.set.departures.load();
    if bound == 0 {
      shared.set.missed.add(1);
    } else {
      #[cfg(all(test, not(loom)))]
      if departed.len() == departed.capacity() {
        shared
          .grown_withdrawn
          .fetch_add(1, crate::sync::Ordering::SeqCst);
      }
      departed.push_back(entry.id);
      shared.set.recorded.add(1);
    }
    trim(&shared.set, departed, bound);
    mark(&shared.set, withdrawn, entry);
    true
  }

  /// A join. Answers the list it replaced; or the sender, with nothing changed, where there is no
  /// room for its departure: it may be its channel's last, so the caller drops it after the hold
  /// has ended. A join withdraws nothing.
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

  /// Installs the list without the entries that have left, and notifies every send that waits.
  /// Answers the list it replaced, which the caller drops after the lock.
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

  /// A take: the ids beyond the setting trimmed first, and then the oldest departure left.
  pub(super) fn take(&mut self) -> Option<SubscriberId> {
    let Self {
      subscribers,
      shared,
      ..
    } = self;
    let departed = &mut subscribers.as_deref_mut()?.departed;
    trim(&shared.set, departed, shared.set.departures.load());
    let id = departed.pop_front()?;
    shared.set.recorded.sub(1);
    Some(id)
  }

  /// The ids the departures' queue holds, and its room: for the laws.
  #[cfg(all(test, not(loom)))]
  pub(super) fn departed(&self) -> (usize, usize) {
    let departed = &self.guard().departed;
    (departed.len(), departed.capacity())
  }

  /// The end of a hold: a list installed where the version is withdrawn, and the lock let go before
  /// the list it replaced reaches the caller.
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
/// end it.
///
/// Where it withdrew the version, a list is installed, the lock is let go, the sends it notified
/// are woken, the replaced list is dropped, and a waker's panic is raised again, or disposed of
/// where the thread is unwinding. So no lock is let go with zero in the version, no send sleeps on
/// a notice, and none of the caller's code runs under the lock.
///
/// The list it drops may hold a channel's last sender, whose drop may drop the items still queued:
/// an item's drop that panics there, inside an unwind, aborts the process, as it would in std.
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

/// A hold, as the guard through which a drain reaches the sends that wait.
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
