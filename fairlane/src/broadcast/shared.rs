//! The fan-out's shared state and its one lock, and what a send does with them: the subscribers
//! and every change of the set, the reserve in every subscriber, and the commit to all.
//!
//! - **The list is exactly the present subscribers,** in the order of their channels' addresses,
//!   and a list is never changed: a `subscribe`, an `unsubscribe` and a departure each make a new
//!   one. The check, the new list, the move of the version and the notice to the sends that wait
//!   share one hold of the lock, so no list is installed that was built from a stale one.
//! - **An entry is shared** by every list and every snapshot that holds its subscriber, and owns
//!   the fan-out's one sender of that channel: a subscriber counts as one sender of its channel,
//!   whatever sends are in flight. It leaves once: its mark is set under the lock, in the hold
//!   that makes the list without it, and never changes again.
//! - **Every taking of the lock is a hold** of the hold's own module ([`hold`]), which alone
//!   stores a subscriber's mark and the set's version, and builds every list it installs. Every
//!   other step reads them, and reaches the list, the departures and the sends that wait through
//!   a hold's doors.
//! - **Under the lock** no user code runs, no other lock is taken, and nothing waits: of a channel,
//!   only its address is read there. A waker is cloned before the lock is taken, and woken or
//!   dropped after it is let go. A list, an entry or a sender is dropped after it too: a sender's
//!   drop may close a channel, and run that close's wakers. And fairlane raises no panic there
//!   that can be reached, since a panic hook is the caller's code too, and runs before the unwind
//!   lets the lock go.
//! - **A change's wakes run right after its lock,** each under its own catch, before any of the
//!   caller's code that the same call runs next.
//! - **The set's version is the present list's address,** and no count: nothing in it can wrap. A
//!   send compares it with the address of its own snapshot, which it keeps alive. No other list
//!   is at that address meanwhile, and a list that was replaced is never installed again. So the
//!   two are equal only while the send's snapshot is the present list.
//! - **A change that takes a subscriber out withdraws the version first,** in its hold: zero,
//!   which is no list's address, stands there from before any word of the change can be read
//!   without the lock, the departures' count and the marks, until the new list's version is
//!   installed at the hold's end, on every exit of the hold, an unwind included. So a send that has
//!   read a mark, or anything that followed one, never reads its snapshot's version again: it goes
//!   back for the present set under the lock, where the version is never zero.
//! - **A send's subscribers are the entries of its snapshot:** a list, which it keeps alive. The
//!   send reserves in them in the list's order, and holds one unit of its lane in each entry
//!   before its place in the walk, and none elsewhere. So what it holds lies below the channel it
//!   waits in, whatever the present list is, and two fan-outs that share subscribers never each
//!   hold what the other waits for.
//! - **One record holds what a send took,** and the record's drop is the one give-back of all of
//!   it: a reserve, a permit and a commit are that record, and add no drop of their own.
//! - **A step has one order:** every state change first, with no waker run and none of the
//!   caller's code; then its wakers, each under its own catch; then what it lets go of, an old
//!   snapshot or the copies of an item; then the first waker's panic, raised again. So every unit
//!   is back before any waker runs.
//! - **A channel is reached through its own doors,** each of which answers its wakers and runs
//!   none: a lane's reserve that never waits, the reserve's poll, a lane's leave and its release,
//!   the stamp, the push with its settle, and the dispatch of a lane that a push shut.

use core::{
  fmt,
  future::Future,
  mem,
  num::NonZeroUsize,
  ops::Deref,
  panic::{RefUnwindSafe, UnwindSafe},
  pin::Pin,
  task::{Context, Poll, Waker},
};

use self::hold::{Mark, Set};
use super::{AlreadySubscribed, NoSubscribers, SendError, TryReserveError};
#[cfg(all(test, not(loom)))]
use crate::sync::{AtomicBool, AtomicUsize, Ordering};
use crate::{
  channel::{Settled, Shut},
  counters::{self, Event},
  error::{self, Closed},
  lane::{Lane, Single, index_of},
  policy::{DefaultPolicy, Policy},
  reserves::{Pass, Wait},
  sender::Sender,
  sync::{self, Arc, Mutex, Weak, lock},
  waiters::{self, Key, Reach},
  wake::{Spare, Staged, Wakes},
};

mod hold;

/// How many slots a commit keeps inline, one for each subscriber: a commit to more subscribers
/// than this keeps the slots of the rest on the heap, in its handle's buffer where it has one.
const SLOTS_INLINE: usize = 5;

/// The set's version while a change that takes a subscriber out is under way, inside its hold:
/// zero, which is no list's address ([`version_of`]), so that no send's snapshot is the present
/// list then ([`hold`]).
const WITHDRAWN: usize = 0;

/// The name a subscriber has in the broadcast it joined, answered by
/// [`subscribe`](Broadcast::subscribe). It is opaque, and no two subscriptions of the process
/// share one: the id of a subscriber that has left, or of another broadcast, names nobody.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SubscriberId(u64);

/// What a [`Broadcast`] keeps of the departures that nobody has taken yet: the ids of the
/// subscribers that left because a send found their channel closed, which
/// [`take_departed`](Broadcast::take_departed) takes, oldest first. [`Broadcast::new`] keeps the
/// latest 1024; [`with_departures`](Broadcast::with_departures) and
/// [`set_departures`](Broadcast::set_departures) choose. Every name dropped untaken is counted, and
/// [`missed_departures`](Broadcast::missed_departures) reads that count.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Departures {
  /// Every departure is kept until it is taken. Nothing is dropped, and nothing bounds the queue.
  All,
  /// The latest `n` departures that nobody has taken. Where one more comes, the oldest is dropped,
  /// and counted.
  Latest(NonZeroUsize),
  /// None is kept. Each departure is counted, and `take_departed` answers `None`.
  Discard,
}

/// The departures a new broadcast keeps: the latest 1024.
const LATEST: NonZeroUsize = NonZeroUsize::new(1024).unwrap();

/// The setting's one word: zero keeps none, `usize::MAX` keeps every one, and any other value is
/// the most names kept. So `Latest(usize::MAX)` is the word of `All`.
fn departures_word(departures: Departures) -> usize {
  match departures {
    Departures::All => usize::MAX,
    Departures::Latest(bound) => bound.get(),
    Departures::Discard => 0,
  }
}

/// The setting a word stands for.
fn departures_of(word: usize) -> Departures {
  match NonZeroUsize::new(word) {
    None => Departures::Discard,
    Some(_) if word == usize::MAX => Departures::All,
    Some(bound) => Departures::Latest(bound),
  }
}

/// Takes the next id of `counter`, or none where the counter is spent. A spent counter stays
/// spent: it never wraps onto an id that it gave before.
pub(super) fn take_id(counter: &core::sync::atomic::AtomicU64) -> Option<SubscriberId> {
  use core::sync::atomic::Ordering::Relaxed;

  counter
    .try_update(Relaxed, Relaxed, |seen| seen.checked_add(1))
    .ok()
    .map(SubscriberId)
}

/// A fresh id. One counter serves every broadcast of the process, so an id of one broadcast is no
/// subscriber of another, and no id is given twice. A plain std atomic: it is part of no model.
///
/// # Panics
///
/// Where the process has spent its ids, 2^64 − 1 of them, as std's `ThreadId` does. So it is
/// called with no lock held.
fn next_id() -> SubscriberId {
  static NEXT: core::sync::atomic::AtomicU64 = core::sync::atomic::AtomicU64::new(0);
  let Some(id) = take_id(&NEXT) else {
    panic!("fairlane: the process has spent every subscriber id");
  };
  id
}

/// A fan-out: an item sent through it is committed to every subscriber that is alive, or to none.
/// Each subscriber is an ordinary fairlane channel, which the caller made, and still receives from
/// through that channel's own [`Receiver`](crate::Receiver).
///
/// **This is not tokio's `broadcast`.** There, every receiver reads one shared ring, and a
/// receiver that falls behind loses the oldest items: its next receive answers `Lagged`. Here:
///
/// - each subscriber is its own bounded fairlane channel, with its own lanes, its own capacities
///   and its own policy;
/// - a send waits until every subscriber has room in the lane it names, and then commits to all
///   of them;
/// - so no subscriber lags or loses an item, and the slowest subscriber sets the pace of every
///   producer;
/// - a subscriber whose channel closes leaves, and [`take_departed`](Self::take_departed) names
///   it. An item on its way still reaches every other subscriber.
///
/// Choose tokio's where a slow consumer may miss items and must never slow a producer. Choose this
/// one where every consumer must see every item.
///
/// # Subscribers
///
/// A broadcast makes no channel: [`subscribe`](Self::subscribe) takes a [`Sender`] the caller
/// already has. So each subscriber has its own [`Options`](crate::Options) and its own policy
/// value. `L`, the lane vocabulary, and `Y`, the policy type, are one for every subscriber. The
/// caller may keep a sender of a subscriber's channel, and send to that channel directly.
///
/// A subscriber's receivers are under the channel's contract: a receive that is woken must be
/// polled promptly, or dropped. Behind a broadcast a breach costs more than one channel. A
/// subscriber whose woken receive is left unpolled fills, and a full subscriber makes every
/// producer of the broadcast wait.
///
/// # Departures
///
/// A subscriber whose channel a send finds closed leaves, and its id is kept for
/// [`take_departed`](Self::take_departed) as the broadcast's [`Departures`] setting says. A new
/// broadcast keeps the latest 1024 that nobody has taken. Under `Latest(n)` the queue holds `n`
/// names at most at the end of each departure and of each take, and each name dropped untaken is
/// counted ([`missed_departures`](Self::missed_departures)); under `All` it grows with every
/// departure that nobody takes, by the caller's choice; under `Discard` it holds none. A
/// [`set_departures`](Self::set_departures) trims nothing by itself: the next departure or take
/// does.
///
/// The queue's room is never given back. Each join makes room for its own subscriber's departure,
/// whatever the setting reads, and a smaller setting drops names and keeps their room. So the room
/// follows the most names and subscribers the broadcast has held at once, and a period under `All`
/// leaves its room behind.
///
/// # Sending
///
/// [`reserve`](Self::reserve) takes room in one lane of every subscriber, waiting where it must,
/// and answers a [`Permit`]. The permit's [`send`](Permit::send) commits an item to all of them,
/// and never waits for room. [`try_reserve`](Self::try_reserve) is the reserve that never waits
/// for room.
///
/// A send takes its subscribers one after another, in one order that every broadcast shares, and
/// keeps what it has taken while it waits for the next. So two broadcasts that share subscribers
/// never each hold the room the other waits for; and a send that waits keeps the room it holds,
/// which nobody else can use, while the set stands. When the set changes, its next poll keeps the
/// part that leads the new walk, and gives the rest back.
///
/// **A handle for each producer.** A send through a handle begins with the set that handle last
/// saw: it takes the broadcast's lock to begin only where the set has changed since, or where the
/// handle has seen none yet. A send that waits still takes that lock to wait, and at its grant.
/// Producers that share one handle by reference meet on that handle's own small lock at the start
/// of each send. So each producer should keep a clone of its own: a clone begins with what its
/// source saw, and no two clones share a lock.
///
/// **The room a handle keeps.** A send through a handle to more than five subscribers keeps a slot
/// for each subscriber beyond the fifth, and leaves those slots in the handle, empty, for its next
/// send. The handle keeps the room of its largest send so far, while it is idle, until it is
/// dropped: an emptied buffer keeps its room. A slot has room for a copy of the item, a stamp of
/// the subscriber's policy, a waker, and what a lane's close left owed, with their flags. A
/// permit's own [`send`](Permit::send) keeps nothing: above five subscribers it makes its slots
/// each time.
///
/// **Holding while waiting.** While a send through a broadcast waits, it holds a unit of its lane
/// in the subscribers before it. So a task on which any subscriber's progress depends, directly or
/// through other channels, must not wait for room in a lane that a broadcast feeds (any
/// broadcast). Send that traffic on a lane that no broadcast feeds: a full lane never holds a
/// sender of another lane. The other way is capacity: more than all the broadcast sends that can
/// be in flight on that lane, plus that traffic, where the lane's own consumers are not caught
/// themselves.
///
/// A send that is caught so is freed where its future is dropped, which gives every unit back.
/// And it goes on without the subscriber it waits for, once that subscriber is taken out by
/// [`unsubscribe`](Self::unsubscribe), or its channel closes.
///
/// # Order
///
/// Each producer's items arrive in that producer's order, at every subscriber. Precisely: take two
/// items sent through one broadcast to one lane, where the commit of the first had returned before
/// the commit of the second began. Every subscriber that receives both receives the first one
/// first. A commit is the last step of any sending door, a permit's [`send`](Permit::send) and
/// [`route`](Permit::route) among them; when a permit was granted does not count.
///
/// Nothing more is promised. Two sends that overlap in time may reach two subscribers in two
/// orders:
///
/// ```text
/// producer P1: send(x)               producer P2: send(y)
///   x is committed to A
///                                      y is committed to A
///                                      y is committed to B
///   x is committed to B
///
/// subscriber A receives x, then y    subscriber B receives y, then x
/// ```
///
/// A caller that needs one order for every subscriber gives its commits one order itself. It sends
/// from one task; or it reserves as it likes, and calls [`Permit::send`] under a lock of its own.
/// A permit's `send` never waits for room, so that lock is held across the commit only. The commit
/// can still be held up, and the lock with it: a push waits for a receive that is still taking the
/// previous item out of the same cell, and that receiver's thread may have been descheduled.
///
/// Order is within a lane, as in any channel: across lanes, priority decides. A subscriber that is
/// also fed by plain senders, or by another broadcast, receives those items interleaved as they
/// come.
///
/// # Its end
///
/// A broadcast has no `close`, and no closed state of its own. Its clones share its subscribers:
/// each is another producer's handle. Once the last handle is gone, and the last reserve and
/// permit made from one, the broadcast's senders are dropped, and each subscriber's channel
/// closes where that was its last sender: its receivers read what is queued, and then `Ended`.
///
/// ```
/// use core::num::NonZeroUsize;
///
/// use fairlane::{Broadcast, Single};
///
/// let broadcast = Broadcast::<&str>::new();
/// let (tx_a, rx_a) = fairlane::bounded::<&str>(NonZeroUsize::new(4).unwrap())?;
/// let (tx_b, rx_b) = fairlane::bounded::<&str>(NonZeroUsize::MIN)?;
/// broadcast
///   .subscribe(tx_a)
///   .expect("the channel is no subscriber yet");
/// let b = broadcast
///   .subscribe(tx_b)
///   .expect("the channel is no subscriber yet");
///
/// // Room in both subscribers, and then the item in both.
/// let permit = broadcast.try_reserve(Single)?;
/// permit.send("first").expect("both subscribers are alive");
/// assert_eq!(rx_a.try_recv()?.unwrap().into_item(), "first");
/// assert_eq!(rx_b.try_recv()?.unwrap().into_item(), "first");
///
/// // A subscriber that is taken out receives nothing more. The broadcast held its channel's
/// // last sender, so the channel closes.
/// assert!(broadcast.unsubscribe(b));
/// assert!(rx_b.is_closed());
/// let permit = broadcast.try_reserve(Single)?;
/// permit.send("second").expect("one subscriber is alive");
/// assert_eq!(rx_a.try_recv()?.unwrap().into_item(), "second");
/// # Ok::<(), Box<dyn core::error::Error>>(())
/// ```
pub struct Broadcast<T, L: Lane = Single, Y: Policy<L> = DefaultPolicy<L>> {
  shared: Arc<Shared<T, L, Y>>,
  /// The list this handle last saw, held weakly: it keeps no entry and no sender alive. A send
  /// through this handle begins with it, where it is still the present set ([`Record::begin`]).
  ///
  /// Its lock is held for one of three things, and let go before anything more is done: the
  /// upgrade of a send's first step ([`pinned`](Self::pinned)), the copy that a clone of the handle
  /// makes, and the swap of a send that tells the handle the list it took ([`saw`](Self::saw)).
  /// It is never held while another lock is taken, and no list and no weak pointer is dropped
  /// under it. On std a weak pointer's drop frees a list's memory at most; under loom the stand-in
  /// pointer holds a strong count, and its drop can drop a list and a subscriber's sender, and run
  /// the wakers of the close that follows.
  ///
  /// The pointer is a hint. Two sends through one handle shared by reference can each tell it, in
  /// either order, and leave the older of their two lists there: the next send then finds it stale,
  /// and takes the present set under the fan-out's lock once. Nothing rests on it being the newest:
  /// the compare with the set's version decides, and the pointer only saves a lock.
  seen: Mutex<Seen<T, L, Y>>,
  /// The heap slots of this handle's largest commit so far, empty, kept for its next: the slots of
  /// the subscribers beyond the inline ones ([`spare_slots`](Self::spare_slots)).
  ///
  /// Its lock is the handle's second, and is held to take the buffer out and to put it back, and
  /// for nothing else. The buffer is empty whenever it is stored, so nothing but room is dropped
  /// with it, and a buffer that a put-back replaces is dropped after that lock.
  spare: Mutex<Spill<T, L, Y>>,
}

/// One subscriber's entry, as every list and every snapshot that holds the subscriber shares it.
type Entry<T, L, Y> = Arc<Subscriber<T, L, Y>>;

/// The present subscribers, in the order of their channels' addresses.
type List<T, L, Y> = Arc<[Entry<T, L, Y>]>;

/// The list a handle last saw, held weakly, where it has seen one. A weak pointer to a slice has no
/// empty form, so a handle that has seen nothing holds `None`.
type Seen<T, L, Y> = Option<Weak<[Entry<T, L, Y>]>>;

/// A commit's heap slots: one for each subscriber beyond the inline ones.
type Spill<T, L, Y> = Vec<Slot<T, <Y as Policy<L>>::Stamp>>;

/// What a broadcast's handles, and its sends in flight, share.
struct Shared<T, L: Lane, Y: Policy<L>> {
  /// The set: the fan-out's one lock, with the list, the departures and the sends that wait, and
  /// the words that only a hold writes, the set's version and the departures' count ([`hold`]).
  set: Set<T, L, Y>,
  /// The sends' reconciles so far, each counted as it comes to the lock: how a law that holds the
  /// lock knows that a send it stands beside has gone back for the present set.
  #[cfg(all(test, not(loom)))]
  reconciles: AtomicUsize,
  /// The pushes into the departures that grew the queue while the set's version was withdrawn,
  /// each counted before it is made: how a law knows that no hold could have unwound there.
  #[cfg(all(test, not(loom)))]
  grown_withdrawn: AtomicUsize,
  /// Set by a law to stand for a queue that cannot grow: a join then finds no room for its
  /// subscriber's departure.
  #[cfg(all(test, not(loom)))]
  no_room: AtomicBool,
  /// Set by a law to run once, in a walk that joins no line, right after it takes a unit in a
  /// subscriber, with no lock held: how a law stands a reserve of that subscriber's own channel in
  /// its line while the walk holds the unit
  /// ([`run_after_a_take`](Self::run_after_a_take)).
  #[cfg(all(test, not(loom)))]
  after_a_take: Mutex<Option<Box<dyn FnOnce() + Send>>>,
  /// Set by a law to run once, right after a send's reconcile, with every lock let go: how a law
  /// changes the set between a send's taking of the present set and its next read of the version
  /// ([`run_after_a_reconcile`](Self::run_after_a_reconcile)).
  #[cfg(all(test, not(loom)))]
  after_a_reconcile: Mutex<Option<Box<dyn FnOnce() + Send>>>,
  /// Set by a law to run once, right before a send's reconcile takes the lock: how a law changes
  /// the set between a walk's finding and the hold that settles it
  /// ([`run_before_a_reconcile`](Self::run_before_a_reconcile)).
  #[cfg(all(test, not(loom)))]
  before_a_reconcile: Mutex<Option<Box<dyn FnOnce() + Send>>>,
  /// Set by a law to run once, in a wait's poll, right before it listens: the send stands in a
  /// subscriber's line, and holds no lock ([`run_before_a_listen`](Self::run_before_a_listen)).
  #[cfg(all(test, not(loom)))]
  before_a_listen: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

/// One subscriber's entry.
struct Subscriber<T, L: Lane, Y: Policy<L>> {
  id: SubscriberId,
  /// The fan-out's one sender of this channel.
  sender: Sender<T, L, Y>,
  /// Not set while it is a subscriber. Set once, by the hold that makes the list without it,
  /// after that hold has withdrawn the set's version ([`hold`]). A commit reads it without the
  /// lock, before its first copy and again beside its push.
  left: Mark,
}

impl<T, L: Lane, Y: Policy<L>> Subscriber<T, L, Y> {
  /// The address of its channel's shared state: the list's order, and the one thing of a channel
  /// that is read under the fan-out's lock. It cannot change while the entry holds its sender.
  #[inline]
  fn address(&self) -> usize {
    self.sender.shared().address()
  }
}

/// The version of the set that `list` is: the list's address, which nothing is read through.
///
/// A list that is alive shares its address with no other. Every change of the set installs a
/// list made while the one it replaces was alive, and installs no list a second time. So the
/// set's version is equal to the address of a list that someone holds only while that list is
/// the present one, however many changes come between.
///
/// It is never zero: it is the address of the list's entries, inside a live allocation, and no
/// allocation is at address zero. So [`WITHDRAWN`] is no list's version.
#[inline]
fn version_of<T, L: Lane, Y: Policy<L>>(list: &List<T, L, Y>) -> usize {
  Arc::as_ptr(list).cast::<()>().addr()
}

/// What a send keeps when it takes `present` as its own, holding one unit in each entry of
/// `mine`: the length of the longest prefix of `present` whose every entry `mine` holds. Every
/// other entry of `mine` goes to `give_back`, in `mine`'s order: one that has left, and one above
/// a newcomer, which the send must not hold while it waits below that newcomer.
///
/// It is one pass over both lists, and rests on two facts of a fan-out's lists:
///
/// - **Each is in the order of its channels' addresses** (`address`), and neither holds a channel
///   twice. So an entry of `mine` below the prefix's next entry is in no later place of `present`.
/// - **Two entries are one only by identity** (`same`). A channel that left and subscribed again
///   is at its old address under a new entry: the address matches and the identity does not, so
///   the prefix ends there, and the old entry's unit goes back.
///
/// It runs under no lock, and reads nothing of a channel but its address.
pub(super) fn kept<E>(
  mine: &[E],
  present: &[E],
  address: impl Fn(&E) -> usize,
  same: impl Fn(&E, &E) -> bool,
  mut give_back: impl FnMut(&E),
) -> usize {
  // Every entry of `mine` before `at` is walked: kept, or given back.
  let mut at = 0;
  let mut keep = 0;
  while let Some(next) = present.get(keep) {
    while let Some(held) = mine.get(at)
      && address(held) < address(next)
    {
      give_back(held);
      at += 1;
    }
    match mine.get(at) {
      Some(held) if same(held, next) => {
        keep += 1;
        at += 1;
      }
      // `next` is no entry of `mine`: the prefix ends before it.
      _ => break,
    }
  }
  for held in mine.iter().skip(at) {
    give_back(held);
  }
  keep
}

impl<T, L: Lane, Y: Policy<L>> Shared<T, L, Y> {
  fn new(departures: Departures) -> Self {
    Self {
      set: Set::new(departures_word(departures)),
      #[cfg(all(test, not(loom)))]
      reconciles: AtomicUsize::new(0),
      #[cfg(all(test, not(loom)))]
      grown_withdrawn: AtomicUsize::new(0),
      #[cfg(all(test, not(loom)))]
      no_room: AtomicBool::new(false),
      #[cfg(all(test, not(loom)))]
      after_a_take: Mutex::new(None),
      #[cfg(all(test, not(loom)))]
      after_a_reconcile: Mutex::new(None),
      #[cfg(all(test, not(loom)))]
      before_a_reconcile: Mutex::new(None),
      #[cfg(all(test, not(loom)))]
      before_a_listen: Mutex::new(None),
    }
  }

  /// Runs the law's hook of [`after_a_take`](Self::after_a_take), where one is set. It is taken out
  /// of its place, and that lock let go, before it runs: it runs once, and with no lock held.
  #[cfg(all(test, not(loom)))]
  fn run_after_a_take(&self) {
    let hook = lock(&self.after_a_take).take();
    if let Some(hook) = hook {
      hook();
    }
  }

  /// Runs the law's hook of [`after_a_reconcile`](Self::after_a_reconcile), as
  /// [`run_after_a_take`](Self::run_after_a_take) runs its own.
  #[cfg(all(test, not(loom)))]
  fn run_after_a_reconcile(&self) {
    let hook = lock(&self.after_a_reconcile).take();
    if let Some(hook) = hook {
      hook();
    }
  }

  /// Runs the law's hook of [`before_a_reconcile`](Self::before_a_reconcile), as
  /// [`run_after_a_take`](Self::run_after_a_take) runs its own.
  #[cfg(all(test, not(loom)))]
  fn run_before_a_reconcile(&self) {
    let hook = lock(&self.before_a_reconcile).take();
    if let Some(hook) = hook {
      hook();
    }
  }

  /// Runs the law's hook of [`before_a_listen`](Self::before_a_listen), as
  /// [`run_after_a_take`](Self::run_after_a_take) runs its own.
  #[cfg(all(test, not(loom)))]
  fn run_before_a_listen(&self) {
    let hook = lock(&self.before_a_listen).take();
    if let Some(hook) = hook {
      hook();
    }
  }

  /// What a change of the set does once its lock is let go: the sends it notified are woken, each
  /// under its own catch; the old list is dropped, which may drop a subscriber's sender; and the
  /// first waker's panic is raised again.
  fn changed(&self, old: List<T, L, Y>) {
    let mut wakes = Wakes::new();
    self.dispatch(&mut wakes);
    drop(old);
    wakes.finish();
  }

  /// Wakes the sends that a change of the set notified: the lines' own drain ([`waiters::drain`]),
  /// over the fan-out's lock, which holds the list of waiting sends. Each chunk is taken out under
  /// the lock and woken after it, each waker under `wakes`' catch.
  ///
  /// **It takes out at most as many wakes as its first look finds owed** ([`Reach::Seen`]), so it
  /// ends however many changes follow. A wake it takes may be one that a later change left, and
  /// any dispatch may deliver any wake owed in the list. Every change notifies the sends that
  /// wait under its lock, and dispatches right after it, so no wake is left owed with no dispatch
  /// to deliver it: [`Reach::Seen`] says why.
  fn dispatch(&self, wakes: &mut Wakes) {
    waiters::drain(
      || self.sends_waiting(),
      None,
      || false,
      Reach::Seen,
      |waker| wakes.wake(Some(waker)),
    );
  }
}

impl<T, L: Lane, Y: Policy<L>> Broadcast<T, L, Y> {
  /// A broadcast with no subscriber yet. It keeps the latest 1024 departures that nobody has
  /// taken ([`Departures::Latest`]).
  #[inline]
  pub fn new() -> Self {
    Self::with_departures(Departures::Latest(LATEST))
  }

  /// A broadcast with no subscriber yet, which keeps the departures that nobody has taken as
  /// `departures` says.
  pub fn with_departures(departures: Departures) -> Self {
    Self {
      shared: Arc::new(Shared::new(departures)),
      seen: Mutex::new(None),
      spare: Mutex::new(Vec::new()),
    }
  }

  /// Sets what the broadcast keeps of the departures that nobody has taken: one store, with no
  /// lock. `Latest(n)` with `n` at `usize::MAX` is `All`, and [`departures`](Self::departures)
  /// reads it back so.
  ///
  /// The store trims nothing. A smaller setting drops the oldest names beyond it at the next
  /// departure or the next [`take_departed`](Self::take_departed), whichever comes first, and
  /// counts each there ([`missed_departures`](Self::missed_departures)).
  /// A departure or a take that is under way, on another thread, acts on the setting it read
  /// before this store: so a caller can read the new setting, and then see the count of missed
  /// names rise by the old one's rule.
  #[inline]
  pub fn set_departures(&self, departures: Departures) {
    self.shared.set.set_departures(departures_word(departures));
  }

  /// What the broadcast keeps of the departures that nobody has taken: the setting, as the last
  /// [`set_departures`](Self::set_departures) stored it, read with no lock. It reads the setting,
  /// and not what the departures' queue holds: names above a smaller setting stay there until the
  /// next departure or take.
  #[inline]
  pub fn departures(&self) -> Departures {
    departures_of(self.shared.set.departures())
  }

  /// The departures dropped untaken so far: each one under [`Departures::Discard`], and each name
  /// that a bound dropped, oldest first. One load, with no lock. A name is counted here before it
  /// leaves what [`take_departed`](Self::take_departed) can answer: a `None` from it is followed
  /// by a count that holds every name dropped by then.
  #[inline]
  pub fn missed_departures(&self) -> u64 {
    self.shared.set.missed()
  }

  /// The list this handle last saw, pinned, where it is still alive: the weak pointer, upgraded
  /// under the handle's lock. The lock is let go before the list is looked at, compared or dropped.
  ///
  /// An idle handle pins no subscriber: its weak pointer holds no entry and no sender, only the
  /// list's own memory, so the moment at which a broadcast lets go of a subscriber's sender is the
  /// one `unsubscribe` documents. A send that is just beginning can be a subscriber's last holder
  /// for an instant: it pins a list that a change replaced, which a permit granted earlier kept
  /// alive; the permit goes; and the send's own letting go of its pin, after the compare, is what
  /// drops the broadcast's sender of that channel. That send takes no room there and delivers
  /// nothing there: it held the list only while it compared.
  fn pinned(&self) -> Option<List<T, L, Y>> {
    counters::hit(Event::HandleLock);
    let seen = lock(&self.seen);
    let pinned = seen.as_ref().and_then(Weak::upgrade);
    drop(seen);
    pinned
  }

  /// Tells this handle the list that a send through it took: a weak pointer to `list`, made with
  /// no lock held, swapped in under the handle's lock. The pointer it replaces is dropped after
  /// that lock is let go, in a statement of its own: an assignment through the guard would drop it
  /// under the lock.
  fn saw(&self, list: &List<T, L, Y>) {
    let fresh = sync::downgrade(list);
    counters::hit(Event::HandleLock);
    let replaced = lock(&self.seen).replace(fresh);
    drop(replaced);
  }

  /// This handle's heap slots, taken out for a commit through it, under its second lock, which is
  /// let go before they are looked at. Empty where it keeps none yet, and where another commit
  /// through it has them now: that one makes its own.
  fn spare_slots(&self) -> Spill<T, L, Y> {
    counters::hit(Event::HandleLock);
    mem::take(&mut *lock(&self.spare))
  }

  /// A commit's heap slots, empty now, back to this handle. They are kept, under its second lock,
  /// where they are more room than it keeps: so the handle keeps the room of its largest commit,
  /// and of two that overlapped, one buffer. The buffer it does not keep is dropped after the
  /// lock.
  fn keep_slots(&self, slots: Spill<T, L, Y>) {
    counters::hit(Event::HandleLock);
    let unkept = {
      let mut kept = lock(&self.spare);
      if kept.capacity() < slots.capacity() {
        mem::replace(&mut *kept, slots)
      } else {
        slots
      }
    };
    drop(unkept);
  }

  /// Takes `sender` as a subscriber: where tokio's `subscribe` makes a receiver, this one takes a
  /// sender of a channel that the caller made. Answers the subscriber's id.
  ///
  /// The subscriber starts at "now": it receives the items of the sends that are granted their
  /// room after it joined, and nothing earlier is replayed. A permit that was granted before it
  /// joined does not reach it, even where that permit is sent later. A send that waits takes room
  /// in the newcomer too before it is granted: changes of the set wake it, at least once after the
  /// first one it has not seen, and its next poll sees them all.
  ///
  /// A sender of a channel that is closed already is accepted. It leaves when a send first finds
  /// its channel closed, which need not be the next send: a `try_reserve` that an earlier
  /// subscriber refuses as full ends before it reaches the closed one. A channel that left may
  /// subscribe again, and is then a new subscriber, under a new id.
  ///
  /// # Errors
  ///
  /// [`AlreadySubscribed`] where the channel is a subscriber already, whichever of its senders is
  /// given: it carries the id the channel has, and hands the sender back. Nothing is changed.
  ///
  /// # Panics
  ///
  /// - Where the process has given every subscriber id it has, 2^64 − 1 of them: no id is given
  ///   twice. The panic is raised before anything is changed.
  /// - Where the broadcast cannot make room to record this subscriber's departure, beside the
  ///   room of every subscriber and of every departure not taken yet with
  ///   [`take_departed`](Self::take_departed): its queue's size would overflow, or the memory is
  ///   not there. The room is made whatever [`departures`](Self::departures) reads, since the
  ///   setting can change before this subscriber leaves. Nothing of the broadcast is changed. The
  ///   panic is raised once the lock is let go, and the sender given is let go first: where it was
  ///   the last sender of its channel, that channel is closed.
  /// - A send that waits is woken right after the lock of the change that takes its waker from
  ///   the list of waiting sends: this call, or a change that overlaps it on another thread.
  ///   Changes coalesce until the send registers again: a send that waits is woken at least once
  ///   after the first change it has not seen, and its next poll sees every change since. Whether
  ///   a change can still take a send's waker is decided under the lock, by whether the send's
  ///   place is still in the list. This call can return before that other change has run a
  ///   waker. A waker must keep the crate's contract ("Wakers, policies and items"). If one
  ///   panics anyway, the panic unwinds out of the call that ran it. When that call is this one,
  ///   the subscriber stays in the set and its id is not answered: a second `subscribe` with a
  ///   sender of that channel answers [`AlreadySubscribed`], which carries it.
  pub fn subscribe(
    &self,
    sender: Sender<T, L, Y>,
  ) -> Result<SubscriberId, AlreadySubscribed<T, L, Y>> {
    let shared = &*self.shared;
    // Taken before the lock: where the ids are spent this panics, and no panic is raised under
    // the lock. An id taken for a channel that is then refused is never used.
    let fresh = next_id();
    // One hold: the check, and the join where the channel is no subscriber. Whatever it decides,
    // the hold ends before anything it hands back is let go or raised: a refused sender may be its
    // channel's last, whose drop closes the channel and runs that close's wakers.
    let mut hold = shared.hold();
    let present = hold
      .list()
      .iter()
      .find(|entry| entry.sender.same_channel(&sender))
      .map(|entry| entry.id);
    let joined = match present {
      // A refusal changes nothing. The sender is handed back once the lock is let go.
      Some(id) => Err(Err(AlreadySubscribed::new(id, sender))),
      // No room for its departure: nothing of the broadcast is changed. The sender comes back to
      // be let go, and the panic waits for the lock to be let go.
      None => hold.admit(fresh, sender).map_err(Ok),
    };
    // A join withdraws nothing, so the hold's end installs nothing more.
    let ended = hold.end();
    let old = match joined {
      Ok(old) => old,
      Err(Err(refused)) => return Err(refused),
      Err(Ok(sender)) => {
        drop(sender);
        panic!("a broadcast has no room for one more subscriber's departure");
      }
    };
    shared.changed(old);
    drop(ended);
    Ok(fresh)
  }

  /// Takes the subscriber `id` out. True where it was a subscriber: an id that left before, by an
  /// `unsubscribe` or by a departure, or an id of another broadcast, names nobody, and changes
  /// nothing.
  ///
  /// No lock is held across a commit, so what it promises is this:
  ///
  /// - a send that begins after `unsubscribe` has returned neither waits for that subscriber nor
  ///   delivers to it. A send begins at its first poll: a future made earlier, and first polled
  ///   later, takes the new set;
  /// - a send that waits when `unsubscribe` runs gives back that subscriber's unit where it holds
  ///   one, or leaves that subscriber's line where it waits there, and goes on with the others:
  ///   changes of the set wake it, at least once after the first one it has not seen, and its
  ///   next poll sees them all. So this is how a producer stops being paced by a subscriber that
  ///   is stuck;
  /// - a commit that overlaps `unsubscribe` may or may not deliver its item there;
  /// - a permit granted earlier, and sent after `unsubscribe` has returned, does not deliver
  ///   there, and gives that unit back at its `send`. Until then it holds the unit;
  /// - among a producer's commits whose permits were granted while the channel was a subscriber,
  ///   an unsubscribed channel has received a prefix: once one of them has passed it over, every
  ///   later one does. A commit whose permit was granted before the channel subscribed never
  ///   included it, and is not counted.
  ///
  /// The broadcast lets go of its sender of that channel once nothing that began before
  /// `unsubscribe` returned still holds the subscriber. A send that is not granted yet lets go
  /// of it, its unit there and the snapshot that held the sender, when it next sees the change,
  /// and may go on waiting at another subscriber after that; a permit lets go when it is sent or
  /// dropped. A change of the set that overlaps this one on another thread, a `subscribe`, an
  /// `unsubscribe` or a departure, holds the set it replaced until it has woken the sends it took
  /// from the list of waiting sends, right after its lock. And a send that is just beginning,
  /// through a handle that last saw that subscriber, can hold the set this call replaced, where
  /// one of these still held it when the send began: it holds it for the instant in which it
  /// compares it with the present set, takes no room in the subscriber, and delivers nothing to
  /// it. So the sender can go a moment after the last of the others has let go of it. With none
  /// of these under way, the sender is gone when `unsubscribe` returns. Where it was the channel's
  /// last sender, the channel closes then.
  ///
  /// # Panics
  ///
  /// A send that waits is woken right after the lock of the change that takes its waker from the
  /// list of waiting sends: this call, or a change that overlaps it on another thread. Changes
  /// coalesce until the send registers again: a send that waits is woken at least once after the
  /// first change it has not seen, and its next poll sees every change since. Whether a change
  /// can still take a send's waker is decided under the lock, by whether the send's place is
  /// still in the list. This call can return before that other change has run a waker. A waker
  /// must keep the crate's contract ("Wakers, policies and items"). If one panics anyway, the
  /// panic unwinds out of the call that ran it. When that call is this one, the subscriber stays
  /// taken out.
  pub fn unsubscribe(&self, id: SubscriberId) -> bool {
    let shared = &*self.shared;
    let mut hold = shared.hold();
    if !hold.leave(id) {
      return false;
    }
    // The list without it is installed at the hold's end, which lets the lock go before it
    // answers the list it replaced.
    if let Some(old) = hold.end() {
      shared.changed(old);
    }
    true
  }

  /// The present subscribers, read once: true at one instant during the call, and no more.
  #[inline]
  pub fn subscriber_count(&self) -> usize {
    // The list's own length, read under the fan-out's lock. The count is an answer, and the set it
    // counts is the list, which a change installs, with the version, in one hold of this lock. So
    // the reading is the list of one hold, and the lock orders it against every change: a change
    // whose hold came first happens before every later step of this caller's, and its steps come
    // before each of the caller's later `SeqCst` steps in `S`, the one total order of the `SeqCst`
    // operations; a change whose hold comes after this one follows every earlier step of the
    // caller's. A count in an atomic of its own, beside the list, would be ordered by nothing with
    // `Relaxed` steps; with `SeqCst` ones it would still be a second word, moved in a step of its
    // own beside the version's, while the list's own length needs no argument that the two agree.
    // No door reads the count, so its lock costs no send anything.
    self.shared.hold().list().len()
  }

  /// Takes the oldest departure that the broadcast still keeps: the id of a subscriber that left
  /// because a send found its channel closed. `None` where there is none, which one load tells,
  /// with no lock: calling it after every send costs that load.
  ///
  /// What is kept is the setting's ([`Departures`]). Under `Latest(n)`, a departure past the `n`
  /// latest untaken drops the oldest, and counts it in
  /// [`missed_departures`](Self::missed_departures); a take that finds names above a smaller
  /// setting drops them first, and counts them, before it answers. Under `Discard` none is kept,
  /// each departure is counted, and this answers `None`.
  ///
  /// The subscriber has left by then, as after an [`unsubscribe`](Self::unsubscribe): a departure
  /// takes it out of the present set. A send that began before the departure, and is not granted
  /// yet, lets go of the subscriber, its unit there and the snapshot that holds its sender of the
  /// channel, when it next sees the change, and may go on waiting at another subscriber after
  /// that. A permit granted before the departure holds them until it is sent or dropped. And a
  /// send that is just beginning, through a handle that last saw the subscriber, can hold the set
  /// the departure replaced, where one of these still held it when the send began: it holds it for
  /// the instant in which it compares it with the present set, takes no room in the subscriber,
  /// and delivers nothing to it. An `unsubscribe` is not recorded here: the caller did it.
  ///
  /// **A departure is found only by a send:** by a reserve that reads the subscriber's lane
  /// closed, or by a commit that the subscriber's channel refuses. Fairlane runs no task of its
  /// own, so a subscriber whose channel has closed is still counted, and is not named here, until
  /// a send meets it. A caller that must know at once awaits [`closed`](Sender::closed) on a
  /// sender of its own of that channel.
  ///
  /// It is the lane a send names that is read. A lane that closed alone, having taken its
  /// 2^61 − 1 items ([`Received::ordinal`](crate::Received::ordinal)), reads closed too: its
  /// subscriber then leaves the broadcast entirely, though its channel is open.
  pub fn take_departed(&self) -> Option<SubscriberId> {
    let shared = &*self.shared;
    // `SeqCst`, as every step of the count: a `None` is an answer, and this load is its step in
    // `S`, the one total order of the `SeqCst` operations. It reads the count as the last step
    // before it in `S` left it. A departure is counted in the hold of the lock that marks its
    // subscriber, before the mark and before that hold installs the list without it; a send that
    // reads the version withdrawn, earlier in that hold, takes the lock before it answers. So a
    // send that met the departure answers after the count's rise, and a call that comes after
    // that answer in `S`, through a step on any channel, reads the count past zero, and takes the
    // id under the lock, unless another call took it first. A `Relaxed` load could read the count
    // from before the departure: a reserve could take out its last subscriber, closed, and answer
    // `NoSubscribers`, its caller then find another channel empty, and a call that sent to that
    // channel next read no departure.
    //
    // The count decides the `None`, rather than the lock, so that a call where nothing is recorded
    // takes no lock. Where it reads a departure that another call takes first, the `None` is
    // decided under the lock, by the queue in that hold.
    if shared.set.recorded() == 0 {
      return None;
    }
    shared.hold().take()
  }

  /// Room in `lane` of every subscriber now, or why not: a [`Permit`]. It never waits for room.
  ///
  /// A subscriber whose channel is found closed leaves, as [`take_departed`](Self::take_departed)
  /// tells, and the reserve goes on with the others: a dead subscriber never refuses a send.
  ///
  /// # Errors
  ///
  /// - [`Full`](TryReserveError::Full) where one subscriber has no room, or an earlier reserve
  ///   waits in its line. Every unit already taken goes back, each to its lane's oldest waiting
  ///   reserve first.
  /// - [`NoSubscribers`](TryReserveError::NoSubscribers) where the broadcast has no subscriber.
  #[inline]
  pub fn try_reserve(&self, lane: L) -> Result<Permit<T, L, Y>, TryReserveError> {
    self.try_reserve_at(index_of(lane), lane)
  }

  /// [`try_reserve`](Self::try_reserve), with the lane's index as a door resolved it.
  pub(crate) fn try_reserve_at(
    &self,
    index: usize,
    lane: L,
  ) -> Result<Permit<T, L, Y>, TryReserveError> {
    let mut record = Record::new(self.shared.clone(), index, lane);
    // Refused, the record is dropped here, and its drop gives back what the walk took.
    record.try_now(Take::Once, &mut Retries::unbounded(), Some(self))?;
    Ok(Permit { record })
  }

  /// Room in `lane` of every subscriber, waiting for it where there is none: a [`Permit`].
  ///
  /// The send takes its subscribers one after another, in the broadcast's order, and keeps what
  /// it has taken while it waits for the next (the type's documentation, "Holding while
  /// waiting"). In each subscriber it waits as a channel's reserve does: in the lane's line,
  /// behind the reserves that began to wait before it. A subscriber whose channel is found closed
  /// leaves, as [`take_departed`](Self::take_departed) tells, and the send goes on with the
  /// others: it never waits for a dead subscriber, and is never refused for one.
  ///
  /// It answers [`NoSubscribers`] where the broadcast has no subscriber, at once.
  ///
  /// The send begins at the future's first poll, with the subscribers there are then. After any
  /// change of the subscribers, a send that waits goes on by the new set: changes of the set wake
  /// it, at least once after the first one it has not seen, and its next poll sees them all. A
  /// poll goes back for the set once at most, besides the subscribers it finds closed: where the
  /// set changes again while the poll runs, the poll wakes its own waker and answers `Pending`,
  /// holding what it holds, and the next poll goes on. A send that is woken must be polled, or
  /// dropped: until then it keeps the room it holds, and a grant that is its own. Where a waker
  /// that a poll runs panics, against its contract, the panic
  /// unwinds out of the poll with no unit lost: the future still holds its room, and gives it back
  /// when it is dropped.
  ///
  /// # Cancel safety
  ///
  /// Dropping the future while it waits gives back every unit it holds, each to its lane's oldest
  /// waiting reserve first, and leaves the line it waits in, passing on a grant it held there. So
  /// no unit is lost. It loses its place: a reserve made again begins again, and joins at the back
  /// of each line it waits in.
  #[inline]
  pub fn reserve(&self, lane: L) -> Reserve<'_, T, L, Y> {
    self.reserve_at(index_of(lane), lane)
  }

  /// [`reserve`](Self::reserve), with the lane's index as a door resolved it.
  #[inline]
  pub(crate) fn reserve_at(&self, index: usize, lane: L) -> Reserve<'_, T, L, Y> {
    Reserve {
      record: Some(Record::new(self.shared.clone(), index, lane)),
      broadcast: self,
    }
  }
}

/// The tests' doors.
#[cfg(test)]
impl<T, L: Lane, Y: Policy<L>> Broadcast<T, L, Y> {
  /// The ids of the present subscribers, in the list's order: the order a send reserves in.
  pub(crate) fn order(&self) -> Vec<SubscriberId> {
    let list = self.shared.hold().list().clone();
    list.iter().map(|entry| entry.id).collect()
  }

  /// The places taken in the list of waiting sends: those in line, and those a change notified
  /// whose sends have not given them back yet.
  pub(crate) fn waiting(&self) -> usize {
    let mut hold = self.shared.hold();
    let waiting = hold.waiting();
    waiting.queued() + waiting.notified()
  }

  /// Whether the fan-out's lock is free at this instant: a lock that a panic poisoned, and that
  /// nobody holds, reads free.
  pub(crate) fn lock_is_free(&self) -> bool {
    self.shared.set.is_free()
  }

  /// The names the departures' queue holds, and its room for names.
  #[cfg(not(loom))]
  pub(crate) fn departures_held(&self) -> (usize, usize) {
    self.shared.hold().departed()
  }

  /// Whether this handle's own lock is free at this instant: a lock that a panic poisoned, and that
  /// nobody holds, reads free.
  pub(crate) fn handle_is_free(&self) -> bool {
    sync::try_lock(&self.seen).is_some()
  }

  /// Runs `during` inside a plain hold of the fan-out's lock, which changes nothing, and answers
  /// what it answered: how a law stands a send beside a held lock. The hold ends as a change's
  /// does, with nothing to install.
  #[cfg(not(loom))]
  pub(crate) fn hold_by_hand<R>(&self, during: impl FnOnce() -> R) -> R {
    let hold = self.shared.hold();
    let answer = during();
    if let Some(old) = hold.end() {
      self.shared.changed(old);
    }
    answer
  }

  /// Whether the set's version is a list's address, read with no lock: false only inside a hold
  /// that has withdrawn it.
  #[cfg(not(loom))]
  pub(crate) fn version_is_a_lists(&self) -> bool {
    self.shared.set.version() != WITHDRAWN
  }

  /// Puts a place for each of `wakers` in the list of waiting sends, as a send that waits puts
  /// its own, with no send behind it: its key is let go, and the place stays until the fan-out
  /// goes.
  pub(crate) fn listen_by_hand(&self, wakers: Vec<Waker>) {
    let mut hold = self.shared.hold();
    let waiting = hold.waiting();
    for waker in wakers {
      waiting.make_room();
      waiting.insert(waker, ());
    }
  }

  /// Notifies every place in line in the list of waiting sends, as a change does, and dispatches
  /// nothing: a change whose dispatch has not come yet. The wakes stay owed until a dispatch takes
  /// them out.
  pub(crate) fn notify_by_hand(&self) {
    self.shared.hold().waiting().notify_all();
  }

  /// A change's dispatch, by hand: the wakes owed in the list of waiting sends, woken.
  pub(crate) fn dispatch_by_hand(&self) {
    let mut wakes = Wakes::new();
    self.shared.dispatch(&mut wakes);
    wakes.finish();
  }

  /// A departure of the subscriber `id`, by hand, paused inside its hold while `during` runs:
  /// recorded as a send that finds the subscriber's lane closed records it, and `during` run
  /// before the list without it is installed. The hold then ends as that send's does, and the
  /// change's step runs after the lock; a panic out of `during` is raised again after both. How a
  /// test stands a send beside a departure that has not let the lock go. `None`, with nothing
  /// run, where `id` is no subscriber.
  #[cfg(not(loom))]
  pub(crate) fn depart_by_hand<R>(
    &self,
    id: SubscriberId,
    during: impl FnOnce() -> R,
  ) -> Option<R> {
    let mut hold = self.shared.hold();
    if !hold.depart(id) {
      return None;
    }
    let during = std::panic::catch_unwind(core::panic::AssertUnwindSafe(during));
    Some(self.end_by_hand(hold, during))
  }

  /// An `unsubscribe` of `id`, by hand, paused inside its hold while `during` runs: the subscriber
  /// taken out as `unsubscribe` takes it, and `during` run before the list without it is
  /// installed. The rest is [`depart_by_hand`](Self::depart_by_hand)'s.
  #[cfg(not(loom))]
  pub(crate) fn unsubscribe_by_hand<R>(
    &self,
    id: SubscriberId,
    during: impl FnOnce() -> R,
  ) -> Option<R> {
    let mut hold = self.shared.hold();
    if !hold.leave(id) {
      return None;
    }
    let during = std::panic::catch_unwind(core::panic::AssertUnwindSafe(during));
    Some(self.end_by_hand(hold, during))
  }

  /// The end of a change by hand: its hold's end, which installs the list without the subscribers
  /// that left and lets the lock go; the change's step, after the lock; and then what ran inside
  /// the hold, answered, or its panic raised again.
  #[cfg(not(loom))]
  fn end_by_hand<R>(&self, hold: hold::Hold<'_, T, L, Y>, during: std::thread::Result<R>) -> R {
    if let Some(old) = hold.end() {
      self.shared.changed(old);
    }
    match during {
      Ok(answer) => answer,
      Err(panic) => std::panic::resume_unwind(panic),
    }
  }

  /// One hold that takes `first` out, installs the list without it, and takes `second` out; then
  /// `between` runs inside the hold, and the hold ends, as a change's does. Answers what `between`
  /// answered. How a law reads the set's version after a mark that follows an install of the
  /// same hold.
  #[cfg(not(loom))]
  pub(crate) fn leave_twice_by_hand<R>(
    &self,
    first: SubscriberId,
    second: SubscriberId,
    between: impl FnOnce() -> R,
  ) -> R {
    let mut hold = self.shared.hold();
    hold.leave(first);
    let replaced = hold.install();
    hold.leave(second);
    let answer = between();
    if let Some(old) = hold.end() {
      self.shared.changed(old);
    }
    drop(replaced);
    answer
  }

  /// One hold that takes `id` out, and panics inside the hold, with nothing to catch it there: the
  /// hold's drop ends it. Where `id` is no subscriber, it returns.
  #[cfg(not(loom))]
  pub(crate) fn unwind_by_hand(&self, id: SubscriberId) {
    let mut hold = self.shared.hold();
    if hold.leave(id) {
      panic!("a hold that took a subscriber out unwinds");
    }
  }

  /// The count of handles on the fan-out's shared state: this one, its clones, and each record that
  /// owns a count of it.
  #[cfg(not(loom))]
  pub(crate) fn shared_count(&self) -> usize {
    Arc::strong_count(&self.shared)
  }

  /// The sends' reconciles so far, each counted as it comes to the fan-out's lock.
  #[cfg(not(loom))]
  pub(crate) fn reconciles(&self) -> usize {
    self.shared.reconciles.load(Ordering::SeqCst)
  }

  /// The pushes into the departures that grew the queue while the set's version was withdrawn.
  #[cfg(not(loom))]
  pub(crate) fn grown_while_withdrawn(&self) -> usize {
    self.shared.grown_withdrawn.load(Ordering::SeqCst)
  }

  /// Stands for a departures queue that cannot grow, or lets it grow again.
  #[cfg(not(loom))]
  pub(crate) fn refuse_room(&self, refused: bool) {
    self.shared.no_room.store(refused, Ordering::SeqCst);
  }

  /// Sets `hook` to run once, in this broadcast's next walk that joins no line, right after that
  /// walk takes a unit in a subscriber, with no lock held.
  #[cfg(not(loom))]
  pub(crate) fn after_a_take(&self, hook: impl FnOnce() + Send + 'static) {
    *lock(&self.shared.after_a_take) = Some(Box::new(hook));
  }

  /// Sets `hook` to run once, right after this broadcast's next reconcile of a send, with every
  /// lock let go: before that send reads the set's version again.
  #[cfg(not(loom))]
  pub(crate) fn after_a_reconcile(&self, hook: impl FnOnce() + Send + 'static) {
    *lock(&self.shared.after_a_reconcile) = Some(Box::new(hook));
  }

  /// Sets `hook` to run once, right before this broadcast's next reconcile of a send takes the
  /// lock, with no lock held.
  #[cfg(not(loom))]
  pub(crate) fn before_a_reconcile(&self, hook: impl FnOnce() + Send + 'static) {
    *lock(&self.shared.before_a_reconcile) = Some(Box::new(hook));
  }

  /// Sets `hook` to run once, in this broadcast's next poll of a wait, right before that poll
  /// listens: it stands in a subscriber's line, and holds no lock.
  #[cfg(not(loom))]
  pub(crate) fn before_a_listen(&self, hook: impl FnOnce() + Send + 'static) {
    *lock(&self.shared.before_a_listen) = Some(Box::new(hook));
  }

  /// Takes out every law's hook still armed on this broadcast, and drops each with no lock held,
  /// as a law's [`Disarm`](crate::testing::Disarm) does when the law ends. A hook may hold a
  /// handle of this broadcast: armed still, it would keep the broadcast alive from inside its own
  /// state.
  #[cfg(not(loom))]
  pub(crate) fn disarm(&self) {
    let shared = &*self.shared;
    for place in [
      &shared.after_a_take,
      &shared.after_a_reconcile,
      &shared.before_a_reconcile,
      &shared.before_a_listen,
    ] {
      let hook = lock(place).take();
      drop(hook);
    }
  }
}

// A `Broadcast` crosses `catch_unwind` under either lock. What the two impls claim: a panic that
// unwinds through a call on a broadcast leaves it sound to use. The crate claims that of every
// lock it has, and so reads std's poison through: each critical section leaves its state whole
// before it can unwind. For the fan-out, a hold that unwinds with the set's version withdrawn
// still installs a list; a commit's wakers are woken on every exit; and a record's drop gives
// back all it holds.
//
// They are written by hand because the default lock, `parking_lot`'s, has neither trait, where
// std's has both whatever it holds; and the feature that picks the lock must not change what
// compiles.
//
// Written so, they stop the compiler from reading the type's fields for either trait: the fields
// there are, and every field that comes later. So every field added later to `Broadcast`, or to
// the state its handles share, must keep the claim, for the compiler no longer asks. A field that
// a panic can leave in a state from which a later call would answer wrongly gets a critical
// section that is whole, or these two impls go.
impl<T, L: Lane, Y: Policy<L>> UnwindSafe for Broadcast<T, L, Y> {}
impl<T, L: Lane, Y: Policy<L>> RefUnwindSafe for Broadcast<T, L, Y> {}

impl<T, L: Lane, Y: Policy<L>> Default for Broadcast<T, L, Y> {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

/// Another handle on the same subscribers, which has seen what this one saw: its first send begins
/// with that list. It keeps no heap slots of its own yet.
impl<T, L: Lane, Y: Policy<L>> Clone for Broadcast<T, L, Y> {
  fn clone(&self) -> Self {
    // The copy is made under this handle's lock, in a statement of its own, so that the lock is let
    // go before the new handle is built.
    counters::hit(Event::HandleLock);
    let seen = lock(&self.seen).as_ref().cloned();
    Self {
      shared: self.shared.clone(),
      seen: Mutex::new(seen),
      spare: Mutex::new(Vec::new()),
    }
  }
}

impl<T, L: Lane, Y: Policy<L>> fmt::Debug for Broadcast<T, L, Y> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("Broadcast")
      .field("subscribers", &self.subscriber_count())
      .finish_non_exhaustive()
  }
}

/// The entries of a snapshot, and none where no snapshot was taken yet.
fn entries<T, L: Lane, Y: Policy<L>>(snapshot: &Option<List<T, L, Y>>) -> &[Entry<T, L, Y>] {
  let Some(list) = snapshot else {
    return &[];
  };
  list
}

/// How a walk that joins no line takes a unit in a subscriber ([`Record::try_now`]): whether its
/// take spins. How often the walk goes back for the present set is its send's [`Retries`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Take {
  /// The lane's take that never waits: a try's, `try_reserve`, `try_send` and `try_route`; the
  /// first walk of a door with a limit or a deadline; and the rest of a walk that spins, once it
  /// has gone back for the present set.
  Once,
  /// The lane's blocking take, the one a channel's blocking door makes: made again under one
  /// bounded backoff while a reserve in line refuses it, or while the lane is nearly full, and
  /// then made with the truth, whose answer is the take's. Under loom it is the take that never
  /// waits, as a channel's is.
  ///
  /// A fan-out's door that spins holds its prefix: one unit in each subscriber before the one it
  /// spins at, as it holds them while it waits there, by the type's documented contract ("Holding
  /// while waiting"). It holds no unit and no place of the lane it spins at, and passes no reserve
  /// in that lane's line.
  ///
  /// **A walk spins in its first pass alone.** Once it goes back for the present set, for a
  /// subscriber found closed or for a set that moved, its first taking of the set aside, the rest
  /// of the walk takes as a try does ([`Take::Once`]). A pass reaches each subscriber once, and the
  /// walk that spins is a door's last walk before its wait, a blocking door's first, and a timed
  /// door's second, once its deadline leaves time; no other walk of a door, and no poll, spins.
  /// **So one door's call spins at each subscriber at most once:** one backoff at most for each
  /// subscriber, each with the prefix held. The driver of a blocking door spins too, on its own
  /// flag and with no take: before each park, while the place it waits in stands behind another
  /// reserve, one backoff for each park, as a channel's blocking door does.
  ///
  /// **A take that spins has waited at its subscriber.** Its `Full` ends the walk, whatever the
  /// version reads, and the door waits on the same record, whose poll reads the version before
  /// anything else ([`Record::try_now`]).
  Spinning,
}

/// The retries of a door's call, its walks all together, and of each poll of its wait: one. A
/// retry is a going back for the present set. A send's first taking of the set is none, and so is
/// its departure of a subscriber it found closed ([`Retries`]).
const RETRIES: usize = 1;

/// How often a send may go back for the present set: the one progress rule of every walk and every
/// poll of a door with a deadline, a limit or a wait, whatever path goes back. [`may`](Self::may)
/// alone decides.
///
/// - **A subscriber found closed is no retry.** The send takes it out, in a hold that records its
///   departure and takes the present set, and goes on. Such departures are free up to the length
///   of the first snapshot that the walk or the poll walks, which bounds them: each takes one
///   subscriber out. One beyond that is a retry. A send with none left still takes out the
///   subscriber it found closed, once, and only then stops: the budget decides whether it walks
///   on, never whether a departure it found is recorded.
/// - **Every other going back is one retry,** by whatever path it comes: a lane read `Full` with
///   the version moved, a grant whose read of the version missed, a wait's listen that found the
///   version moved, or a version that moved between a reconcile and the next read of it. Each
///   leads to the head of the walk, which reads the version, and spends the retry there. A door's
///   call has [`RETRIES`] for its walks together, and each poll of its wait as many of its own. A
///   send's first taking of the set is no going back.
/// - **A send that may not go back stops where it stands,** with what it holds. A walk answers
///   `Full`, or `NoSubscribers` where its snapshot has no subscriber, and its door reads its
///   deadline or polls its limit, where it has one, before it waits on the record. A poll keeps
///   its record and its place, wakes its own waker with every lock let go, and answers `Pending`,
///   so that its driver reads the deadline or polls the limit, where there is one, before the next
///   poll. So no walk and no poll is unbounded, whatever the set does, and a wait's progress is its
///   driver's. Nothing the send found is dropped there: a departure is recorded before it stops, a
///   unit granted to its place stays in that place, and a set that moved is the next poll's to
///   take, as the change that moved it has already recorded and announced it.
/// - **A stop holds for the rest of its call** ([`refused`](Self::refused)). A later walk of the
///   same call, a timed door's walk that spins, walks not at all, whatever its snapshot reads: the
///   door goes on to wait on the record, whose polls go back by budgets of their own.
/// - **A try has no budget** ([`unbounded`](Self::unbounded)): its walk goes back as often as the
///   set changes under it. It has no deadline or limit to hold: each walk is one pass that waits
///   for nobody, and each walk again needs another change of the set.
///
/// The rule counts walks and polls, not the retries of an atomic read-modify-write inside a lane's
/// take: that take repeats its compare-and-swap on the lane's grant word only where another
/// operation on the word has succeeded, or where the weak compare-and-swap failed spuriously. It is
/// lock-free, as every channel's take is.
#[derive(Debug)]
pub(crate) struct Retries {
  /// The retries left; `None` for a try, which has no bound.
  left: Option<usize>,
  /// The departures left that are no retry: the length of the first snapshot walked, less the
  /// departures made since. `None` until a snapshot is walked.
  free: Option<usize>,
  /// Whether [`may`](Self::may) has refused: the send stopped where it stood, and no later walk
  /// of the same call walks.
  refused: bool,
}

/// Why a send goes back for the present set ([`Retries::may`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Back {
  /// The set's version moved from its snapshot's.
  Moved,
  /// The subscriber the send stands at answered that its lane is closed.
  Departed,
}

impl Retries {
  /// A door's call, for its walks together, or one poll of a wait: [`RETRIES`].
  #[inline]
  pub(crate) const fn new() -> Self {
    Self {
      left: Some(RETRIES),
      free: None,
      refused: false,
    }
  }

  /// A try's walk, which goes back as often as the set changes.
  #[inline]
  pub(crate) const fn unbounded() -> Self {
    Self {
      left: None,
      free: None,
      refused: false,
    }
  }

  /// Whether a going back was refused in this call: its walks stopped, and none walks again.
  #[inline]
  fn refused(&self) -> bool {
    self.refused
  }

  /// The send walks a snapshot of `len` subscribers. The first sets the departures that are free.
  #[inline]
  fn walks(&mut self, len: usize) {
    self.free.get_or_insert(len);
  }

  /// Whether the send may go back for the present set, for `back`: the rule's one decision. A free
  /// departure spends no retry; every other going back spends one, where one is left.
  #[inline]
  fn may(&mut self, back: Back) -> bool {
    if back == Back::Departed
      && let Some(free @ 1..) = &mut self.free
    {
      *free -= 1;
      return true;
    }
    match &mut self.left {
      None => true,
      Some(0) => {
        self.refused = true;
        false
      }
      Some(left) => {
        *left -= 1;
        true
      }
    }
  }
}

/// What the head of a walk or a poll found ([`Record::refresh`]).
enum Refresh {
  /// The snapshot is the present set: the walk goes on.
  Current,
  /// The send took the present set under the lock: the walk reads the version again.
  Taken,
  /// The version moved, and the send may not go back: it stops where it stands.
  Spent,
}

/// What a walk over a send's subscribers found.
enum Found {
  /// One unit in every subscriber of the snapshot.
  Every,
  /// The subscriber the walk stands at answered that its lane is closed: it has departed.
  Closed,
  /// The subscriber the walk stands at has no room: the send is in its line.
  Waiting,
}

/// What one send holds, and how it gives it back.
///
/// A reserve that waits, a permit and a commit are this one record, from the door that made it to
/// its end: nothing moves between two records at a grant, which is where a unit could be counted
/// twice, or dropped. Its drop is this file's one destructor, and the one give-back of everything
/// a send can hold: its units, its place in a subscriber's line, and its place in the list of
/// waiting sends.
///
/// `H` is what it holds of the fan-out's shared state, and one body serves both forms: nothing of
/// the walk, the reconcile, the commit or the drop knows which it holds.
///
/// - **A count, `Arc<Shared>`** ([`Owned`]): the record of `try_reserve`, of `reserve` with its
///   limited, timed and blocking forms, and of a sink's wait. Its permit leaves the call that made
///   it, so it borrows nothing.
/// - **A borrow, `&Shared`** ([`Borrowed`], held by [`Direct`]): the record of a door that sends
///   in one call, or in a future that borrows its broadcast. It never leaves that borrow, so it
///   moves no count of the state that every producer shares: a count's two moves for each send
///   are spared.
///
/// No record changes its form: one made over a count keeps it to its end, and so does one made
/// over a borrow.
struct Record<T, L: Lane, Y: Policy<L>, H: Deref<Target = Shared<T, L, Y>>> {
  shared: H,
  /// The lane's index, resolved once, at the door: every reserve, the commit and each give-back
  /// name this lane, whatever `Lane::index` answers later.
  index: usize,
  /// The lane as the caller named it, for the permit's `lane`.
  lane: L,
  /// The send's subscribers: a list, which the record keeps alive, so that the set's version
  /// can be compared with its address. `None` until the first poll, where the send begins.
  snapshot: Option<List<T, L, Y>>,
  /// The send holds one unit of its lane in each entry of `from..held`, and none elsewhere. A
  /// reserve counts `held` up from the front, one for each unit it takes. A commit counts `from`
  /// up, one for each unit it takes over: that unit is the push's from then on.
  from: usize,
  held: usize,
  /// The channel's own wait, in the line of the entry at `held`.
  wait: Wait,
  /// Its place in the list of waiting sends, where it has one. The place is always of the present
  /// snapshot: a reconcile gives it back in the hold of the lock that takes the new one.
  listed: Option<Key>,
}

/// A record that owns a count of the fan-out's shared state: a permit's, which leaves its call.
type Owned<T, L, Y> = Record<T, L, Y, Arc<Shared<T, L, Y>>>;

/// A record over a borrow of the fan-out's shared state: a direct door's, which never leaves that
/// borrow.
type Borrowed<'a, T, L, Y> = Record<T, L, Y, &'a Shared<T, L, Y>>;

impl<T, L: Lane, Y: Policy<L>, H: Deref<Target = Shared<T, L, Y>>> Record<T, L, Y, H> {
  /// A send that has not begun: it holds nothing, and has no snapshot.
  #[inline]
  fn new(shared: H, index: usize, lane: L) -> Self {
    Self {
      shared,
      index,
      lane,
      snapshot: None,
      from: 0,
      held: 0,
      wait: Wait::Start,
      listed: None,
    }
  }

  /// Whether the send's snapshot is the list of `version`: false too where it has not begun, and
  /// where `version` is [`WITHDRAWN`], which is no list's. A send that finds it false takes the
  /// present set under the lock, where the version is a list's.
  #[inline]
  fn taken_at(&self, version: usize) -> bool {
    matches!(&self.snapshot, Some(list) if version_of(list) == version)
  }

  /// A reserve's poll: the walk over the send's subscribers, in the list's order, to one unit in
  /// each. `Ready(Ok)` is the grant: the record then holds one unit in every subscriber of the
  /// set as it was at the grant's read of the version.
  ///
  /// **Each poll goes back for the present set by a budget of its own** ([`Retries`]). A subscriber
  /// found closed is no retry: the send takes it out, always, and walks on where its budget lets
  /// it. Every other going back is one: a version found moved at the head, which is where a grant
  /// that missed and a listen that found the version moved both lead. A poll that may not go back
  /// keeps its record, its units and its place in line, wakes its own waker once every lock is let
  /// go, and answers `Pending`: so its driver reads its deadline, or polls its limit, before the
  /// next poll, which begins with a budget of its own. One poll is bounded whatever the set does,
  /// and the wait's progress is its driver's.
  fn poll(
    &mut self,
    cx: &mut Context<'_>,
    handle: Option<&Broadcast<T, L, Y>>,
  ) -> Poll<Result<(), NoSubscribers>> {
    let mut retries = Retries::new();
    loop {
      // The send begins here, or the set changed since its snapshot was taken.
      match self.refresh(&mut retries, handle) {
        Refresh::Current => {}
        Refresh::Taken => continue,
        Refresh::Spent => return self.yielded(cx),
      }
      let list = entries(&self.snapshot);
      if list.is_empty() {
        return Poll::Ready(Err(NoSubscribers::new()));
      }
      retries.walks(list.len());
      let found = loop {
        let Some(entry) = list.get(self.held) else {
          break Found::Every;
        };
        // A `Spare` of its own for each call of the reserve's poll, which keeps two wakers at
        // most: one for the whole walk would take a third, and drop it where it stands, under
        // the line's lock or between a unit taken and its count.
        let mut spare = Spare::new();
        let polled = entry
          .sender
          .shared()
          .poll_reserve(self.index, &mut self.wait, cx, &mut spare);
        // The verdict goes into the record before the spare wakers are dropped: their drops are
        // user code, and where one panics, the record's drop still gives everything back.
        match polled {
          Poll::Ready(Ok(())) => {
            self.held += 1;
            self.wait = Wait::Start;
            drop(spare);
          }
          Poll::Ready(Err(Closed(_))) => {
            self.wait = Wait::Start;
            drop(spare);
            break Found::Closed;
          }
          Poll::Pending => {
            drop(spare);
            break Found::Waiting;
          }
        }
      };
      match found {
        Found::Every => {
          if self.granted() {
            return Poll::Ready(Ok(()));
          }
        }
        // The channel's own door answered it: the subscriber leaves, always, in the hold that
        // takes the present set. The send then goes on where its budget lets it, and else yields.
        Found::Closed => {
          let goes_on = retries.may(Back::Departed);
          self.reconcile(true, handle);
          if !goes_on {
            return self.yielded(cx);
          }
        }
        Found::Waiting => {
          #[cfg(all(test, not(loom)))]
          self.shared.run_before_a_listen();
          if self.listen(cx.waker()) {
            return Poll::Pending;
          }
        }
      }
    }
  }

  /// A poll that may not go back for the present set. The place it keeps in a line, where it keeps
  /// one, is given this poll's waker, and nothing else of it changes: a grant in it is not
  /// collected, and it keeps its turn ([`Reserves::rewake`](crate::reserves::Reserves::rewake)).
  /// So a grant that comes before the next poll wakes this poll's waker, and no earlier one. Then
  /// the poll wakes its own waker, with no lock held, and answers `Pending`: its driver reads its
  /// deadline, or polls its limit, before it polls again, with a budget of its own ([`Retries`]).
  ///
  /// The waker the place held, and a clone it did not store, are dropped after the line's lock,
  /// before the wake. A drop that panics unwinds out of the poll, with the record whole: its place
  /// holds this poll's waker.
  fn yielded<R>(&self, cx: &Context<'_>) -> Poll<R> {
    if matches!(self.wait, Wait::Waiting { .. })
      && let Some(entry) = entries(&self.snapshot).get(self.held)
    {
      let mut spare = Spare::new();
      entry
        .sender
        .shared()
        .lane_at(self.index)
        .rewake_reserve(&self.wait, cx.waker(), &mut spare);
      drop(spare);
    }
    cx.waker().wake_by_ref();
    Poll::Pending
  }

  /// The walk that joins no line. It is never in the list of waiting sends. Refused as `Full`, it
  /// leaves what it took in the record, one unit in each subscriber before the one that refused.
  ///
  /// A send makes one of three walks, and each says what it does where a subscriber is full:
  ///
  /// - **A try,** the walk of a door that never waits: its record is dropped with its answer, and
  ///   its drop gives back what the walk took.
  /// - **A door's first walk,** a blocking door's, or a door's with a limit or a deadline: this
  ///   walk too, and the door keeps the record as its wait, holding what the walk took, and waits
  ///   at the subscriber that refused it ([`Reserve::try_now`]). A blocking door's first walk takes
  ///   as a channel's blocking door does ([`Take::Spinning`]), and may spin, once at most at each
  ///   subscriber.
  /// - **A wait's own walk** ([`poll`](Self::poll)): it holds what it took, and joins the line of
  ///   the subscriber that refused it.
  ///
  /// **`Full` is answered only of a channel that was a subscriber when it was read full.** The
  /// lane is read after the version, with no lock: a channel can leave the set in between, and
  /// be filled only then. So the version is read again after the lane, and where it has moved,
  /// the send takes the new set and walks again. A change that takes the channel out withdraws
  /// the version before its mark can be read ([`hold`]): a lane read full after
  /// anything that the mark let happen, such as a fill that came after a commit passed the
  /// channel over and answered, is followed by a read of the version that finds it moved.
  ///
  /// **How often a walk goes back for the present set** is its `retries`' ([`Retries`]): where a
  /// lane read `Full` and the version has moved, and where the version moved before its grant,
  /// each of which leads to the head of the walk, which reads the version; and where it met a
  /// subscriber closed, which is no retry.
  ///
  /// - **A try goes back as often as the set changes** ([`Retries::unbounded`]). It has no deadline
  ///   or limit to hold: each walk is one pass that waits for nobody, and each walk again needs
  ///   another change of the set. It is lock-free, not wait-free.
  /// - **A door's walks go back once at most, all together** ([`RETRIES`]), besides the subscribers
  ///   they find closed. Where one would go back again, it answers `Full` with what it holds, or
  ///   `NoSubscribers` where its snapshot, as the hold of the lock that took it found the set, has
  ///   no subscriber ([`stopped`](Self::stopped)). A subscriber it found closed it takes out first,
  ///   whatever its budget. So a stream of changes of the set keeps no door from its deadline or
  ///   its limit. And a closed subscriber never turns a door that the set could grant at once into
  ///   a `Timeout`: the walk takes it out, and walks on over what is left, to its grant, to an
  ///   empty set, or to a subscriber that is full.
  /// - **A take that spins ends the walk at its `Full`,** whatever the version reads
  ///   ([`Take::Spinning`]). Its door waits on this record, whose poll reads the version before
  ///   anything else, takes the present set where it has moved, and walks as a wait does, joining
  ///   the line of a subscriber that is full.
  /// - **A walk that spins spins in its first pass alone.** Once it goes back for the present set,
  ///   for a subscriber found closed or for a set that moved, its first taking of the set aside,
  ///   it takes as a try does. So a pass that walks again reaches no subscriber with a spin, and
  ///   one door's call spins at each subscriber at most once, a door with a deadline looking at it
  ///   again after those backoffs.
  ///
  /// A door's `Full` is no answer: its door waits on the record, or gives up where its deadline
  /// has passed or its limit has completed. Only a try's `Full` is an answer, and it is given only
  /// where the version still reads the snapshot's.
  fn try_now(
    &mut self,
    mut take: Take,
    retries: &mut Retries,
    handle: Option<&Broadcast<T, L, Y>>,
  ) -> Result<(), TryReserveError> {
    // A call whose budget refused a going back walks no more, whatever the snapshot reads: its
    // door reads its deadline, or polls its limit, and waits on the record.
    if retries.refused() {
      return Err(self.stopped());
    }
    'walk: loop {
      // Whether the send has a snapshot: a taking of the set is then a going back, not its first.
      let begun = self.snapshot.is_some();
      match self.refresh(retries, handle) {
        Refresh::Current => {}
        Refresh::Taken => {
          // A walk that spins spins in its first pass alone.
          if begun {
            take = Take::Once;
          }
          continue;
        }
        Refresh::Spent => return Err(self.stopped()),
      }
      let list = entries(&self.snapshot);
      if list.is_empty() {
        return Err(TryReserveError::NoSubscribers);
      }
      retries.walks(list.len());
      let closed = loop {
        let Some(entry) = list.get(self.held) else {
          break false;
        };
        let lane = entry.sender.shared().lane_at(self.index);
        let taken = match take {
          Take::Once => lane.try_reserve(),
          Take::Spinning => lane.reserve_behind_a_line(),
        };
        match taken {
          Ok(()) => self.held += 1,
          Err(error::TryReserveError::Full) => {
            if take == Take::Spinning || self.taken_at(self.shared.set.version()) {
              return Err(TryReserveError::Full);
            }
            // The version moved: the head reads it again, and goes back where `retries` let it.
            continue 'walk;
          }
          Err(error::TryReserveError::Closed) => break true,
        }
        // Only a take comes here, counted in the record already.
        #[cfg(all(test, not(loom)))]
        self.shared.run_after_a_take();
      };
      if !closed {
        if self.granted() {
          return Ok(());
        }
        // The version moved before the grant: the head reads it again, as after a `Full`.
        continue;
      }
      // The subscriber leaves, always: its departure is recorded in the hold that takes the present
      // set. The walk then goes on over what is left where `retries` let it, and else stops there.
      let goes_on = retries.may(Back::Departed);
      self.reconcile(true, handle);
      // A walk that spins spins in its first pass alone.
      take = Take::Once;
      if !goes_on {
        return Err(self.stopped());
      }
    }
  }

  /// The answer of a walk that may not go back for the present set: `NoSubscribers` where its
  /// snapshot has no subscriber, as the hold of the lock that took it found the set; `Full`
  /// otherwise, with what the walk holds. Its door then reads its deadline or polls its limit,
  /// and waits on this record.
  fn stopped(&self) -> TryReserveError {
    if entries(&self.snapshot).is_empty() {
      TryReserveError::NoSubscribers
    } else {
      TryReserveError::Full
    }
  }

  /// Whether the send's snapshot is the present set, at the head of a walk or a poll, and what the
  /// send does where it is not. A send that has no snapshot yet begins here
  /// ([`begin`](Self::begin)), and that first taking of the set is no going back. One whose
  /// snapshot's version has moved goes back for the present set where `retries` let it
  /// ([`Retries::may`]): it takes that set under the lock, and tells `handle` what it took. Where
  /// the send went to the lock, it answers [`Refresh::Taken`], and the walk reads the version again
  /// before it goes on. Where `retries` let it go back no more, it takes nothing, and answers
  /// [`Refresh::Spent`].
  fn refresh(&mut self, retries: &mut Retries, handle: Option<&Broadcast<T, L, Y>>) -> Refresh {
    if self.snapshot.is_none() {
      return if self.begin(handle) {
        Refresh::Current
      } else {
        Refresh::Taken
      };
    }
    if self.taken_at(self.shared.set.version()) {
      return Refresh::Current;
    }
    if !retries.may(Back::Moved) {
      return Refresh::Spent;
    }
    self.reconcile(false, handle);
    Refresh::Taken
  }

  /// A send's first step, with no snapshot yet: at its first poll, or its first walk.
  ///
  /// Where a handle is given, the list it last saw is pinned ([`Broadcast::pinned`]), and only then
  /// compared with the set's version. Where the list's address is the version, that list is the
  /// snapshot, and no lock of the fan-out's is taken: the answer is true, and the walk goes on with
  /// no second read of the version. Otherwise the pinned list is let go here, before anything else,
  /// with no lock held, and the send takes the present set under the fan-out's lock, as a reconcile
  /// does, and tells its handle what it took: the answer is false.
  ///
  /// - **Pinned before compared.** The version is an address, and an address says nothing unless
  ///   its list is alive. The upgrade makes it so: it answers a list only while someone holds it,
  ///   and from then on this send does. The weak pointer kept the list's own memory from being used
  ///   again, so no other list has had that address since the handle saw it, and a list that was
  ///   replaced is never installed again. So an equal compare, a `SeqCst` load made after the
  ///   upgrade, says that this list is the present set at that load's place in `S`, the one total
  ///   order of the `SeqCst` operations, as the compare at the head of every walk says it.
  /// - **The upgrade decides nothing,** so it needs no fence of its own, where a weak sender's
  ///   `upgrade` has one because its `None` is an answer. Where it fails, and where the list it
  ///   pins is not the version's, the send goes to the fan-out's lock. Every later check of the
  ///   send is the same as for a send that began under the lock: the version read at the head of
  ///   each later walk, after a lane reads `Full`, at the grant, and under the lock before it
  ///   sleeps. A version of zero, inside a hold that takes a subscriber out, is unequal at each.
  fn begin(&mut self, handle: Option<&Broadcast<T, L, Y>>) -> bool {
    if let Some(list) = handle.and_then(Broadcast::pinned) {
      if version_of(&list) == self.shared.set.version() {
        self.snapshot = Some(list);
        return true;
      }
      drop(list);
    }
    self.reconcile(false, handle);
    false
  }

  /// The grant: the poll's last read of the version. Where it is still the snapshot's, the send's
  /// subscribers are fixed, and the record is a permit: a subscriber that joins later is not one
  /// of them, and none of them has left, since a change that takes one out withdraws the version
  /// before its mark can be read ([`hold`]). A send in the list of waiting sends
  /// leaves the list in the hold of the lock that reads the version.
  fn granted(&mut self) -> bool {
    let Some(list) = &self.snapshot else {
      return false;
    };
    let version = version_of(list);
    let Some(key) = self.listed.take() else {
      return self.shared.set.version() == version;
    };
    let (current, stored) = {
      let mut hold = self.shared.hold();
      let current = self.shared.set.version();
      let (_, stored) = hold.waiting().remove(key);
      (current, stored)
    };
    // The waker its place held is the send's own: dropped after the lock, under a catch, where
    // the place still held one.
    if stored.is_some() {
      let mut wakes = Wakes::new();
      wakes.discard(stored);
      wakes.finish();
    }
    current == version
  }

  /// The wait: a send that is in a subscriber's line goes into the list of waiting sends, or
  /// brings its waker there up to date, so that a change of the set can wake it. True where the
  /// send may sleep; false where the set has changed, and the send reconciles instead.
  ///
  /// **The version is read first, under the lock, and the list is touched only where it has not
  /// moved.** So a send sleeps only after one hold of the lock in which it read its snapshot's
  /// version with its waker in the list: a change that came before that hold shows in the
  /// version, and one that comes after it finds the send in the list. And a place that a change
  /// has notified is never brought up to date: every notice comes with a move of the version.
  fn listen(&mut self, waker: &Waker) -> bool {
    let Some(list) = &self.snapshot else {
      return false;
    };
    let version = version_of(list);
    let shared = &*self.shared;
    // The waker a place held before this one replaced it.
    let mut replaced = None;
    // A clone is user code, so it is made with the lock let go. A send that is not in the list
    // stores one whatever it finds, and makes it before it takes the lock.
    let mut fresh = if self.listed.is_none() {
      Some(waker.clone())
    } else {
      None
    };
    let sleeps = loop {
      {
        let mut hold = shared.hold();
        if shared.set.version() != version {
          break false;
        }
        let waiting = hold.waiting();
        if let Some(key) = &self.listed {
          if waiting.will_wake(key, waker) {
            break true;
          }
          if let Some(new) = fresh.take() {
            replaced = waiting.set_waker(key, new);
            break true;
          }
        } else if fresh.is_some() {
          // Room first, with the clone still in `fresh`: should the room panic, the clone is
          // dropped after the lock, not under it.
          waiting.make_room();
          if let Some(new) = fresh.take() {
            self.listed = Some(waiting.insert(new, ()));
            break true;
          }
        }
      }
      // The waker changed: its clone is made with the lock let go, and the version read again
      // after it.
      fresh = Some(waker.clone());
    };
    // The wakers the wait lets go of, after the lock: the one its place held, and a clone it did
    // not store. A wait that lets none go makes no `Wakes`.
    if replaced.is_some() || fresh.is_some() {
      let mut wakes = Wakes::new();
      wakes.discard(replaced);
      wakes.discard(fresh);
      wakes.finish();
    }
    sleeps
  }

  /// One step: the send takes the present set as its own, and tells `handle`, where it has one, the
  /// list it took. With `departed`, the entry the walk stands at answered that its lane is closed,
  /// and its departure is marked in the same hold of the lock.
  ///
  /// The send keeps the units of the longest prefix of the present list that it holds, and gives
  /// every other unit back: a subscriber's that left, and those above a newcomer, which it must
  /// not hold while it waits below them. It keeps its place in line where the entry it waits at
  /// is that prefix's next. Entries are compared by identity: a channel that left and subscribed
  /// again is another subscriber. One merge of the two lists finds what it keeps ([`kept`]).
  ///
  /// **The record switches after the give-back, and before any waker runs.** Nothing can unwind
  /// before the switch: no user code runs there. Switched after the wakers, a waker that panics
  /// would leave the old record to the drop, which would give the same units back a second time.
  fn reconcile(&mut self, departed: bool, handle: Option<&Broadcast<T, L, Y>>) {
    let shared = &*self.shared;
    let index = self.index;
    let (from, held) = (self.from, self.held);
    #[cfg(all(test, not(loom)))]
    shared.run_before_a_reconcile();

    // State, under the lock: the send leaves the list of waiting sends; the mark, where there is
    // one, with the list made without the subscriber; and the present list, whose address is
    // the version in this hold.
    let (present, stored, replaced) = {
      #[cfg(all(test, not(loom)))]
      shared.reconciles.fetch_add(1, Ordering::SeqCst);
      let mut hold = shared.hold();
      let stored = match self.listed.take() {
        Some(key) => hold.waiting().remove(key).1,
        None => None,
      };
      let departing = if departed {
        entries(&self.snapshot).get(held)
      } else {
        None
      };
      // The list without the subscriber is installed before the present list is read, in this
      // hold: the send takes the set that its own change left.
      let replaced = match departing {
        Some(entry) if hold.depart(entry.id) => Some(hold.install()),
        _ => None,
      };
      let present = hold.list().clone();
      // Nothing is withdrawn now, so the end installs nothing more.
      let ended = hold.end();
      (present, stored, replaced.or(ended))
    };

    // State, by the old record: what the send keeps, what goes back, and its place in line.
    let before = entries(&self.snapshot);
    let mut staged = Staged::new();
    let keep = kept(
      before.get(from..held).unwrap_or_default(),
      &present,
      |entry| entry.address(),
      Arc::ptr_eq,
      |mine| {
        mine
          .sender
          .shared()
          .lane_at(index)
          .release_into(&mut staged);
      },
    );
    let mut left = None;
    if let Some(at) = before.get(held) {
      let stays = present.get(keep).is_some_and(|next| Arc::ptr_eq(next, at));
      if !stays {
        let gone = at
          .sender
          .shared()
          .lane_at(index)
          .leave_reserve(&mut self.wait);
        staged.keep(gone.granted);
        left = gone.stored;
        self.wait = Wait::Start;
      }
    }

    // The record switches.
    let old = self.snapshot.replace(present);
    self.from = 0;
    self.held = keep;

    // The wakers: what the mark left owed to the sends that wait, first; then the reserves the
    // units were granted to; then the wakers the send lets go of, dropped. A reconcile that lets
    // no waker go, and installed no list, makes no `Wakes`.
    let wakes = if replaced.is_none() && staged.is_empty() && left.is_none() && stored.is_none() {
      None
    } else {
      let mut wakes = Wakes::new();
      if replaced.is_some() {
        shared.dispatch(&mut wakes);
      }
      staged.wake_into(&mut wakes);
      wakes.discard(left);
      wakes.discard(stored);
      Some(wakes)
    };
    // The old snapshot, and the list the mark replaced: either may drop the fan-out's sender of
    // a channel that has left, and so close that channel.
    drop(old);
    drop(replaced);
    // The send tells its handle the set it took, with no lock of the fan-out's held: the next send
    // through that handle begins with this list. The pointer the handle replaces is let go after
    // the handle's lock, as the old lists were let go after the fan-out's.
    if let (Some(handle), Some(list)) = (handle, &self.snapshot) {
      handle.saw(list);
    }
    if let Some(wakes) = wakes {
      wakes.finish();
    }
    #[cfg(all(test, not(loom)))]
    shared.run_after_a_reconcile();
  }

  /// The commit through this record, which holds one unit in every subscriber of its snapshot: the
  /// prepare, the original into its slot, and the settle. A permit's `send` is this, and so is a
  /// direct door's commit at its grant, through the record that waited: no permit is made there.
  ///
  /// `handle` is the broadcast the commit came through, where it has one: a direct door's. Above
  /// five subscribers, the commit's heap slots are that handle's buffer, taken out and given back.
  /// A permit's commit has no handle in reach, and makes its own.
  fn send(self, item: T, handle: Option<&Broadcast<T, L, Y>>) -> Result<(), SendError<T>>
  where
    T: Clone,
  {
    // The slots are declared first, and the record moves into a local after them. The locals
    // drop in reverse, and the parameters after every local. So where the prepare unwinds, out
    // of the item's `Clone` or a policy's `stamp`, the record goes first: every unit goes back,
    // and the reserves they are granted to are woken. Then the copies made so far are dropped,
    // and the item after them.
    let mut slots: Slots<T, Y::Stamp> = Slots::for_commit(entries(&self.snapshot).len(), || {
      handle.map(Broadcast::spare_slots).unwrap_or_default()
    });
    let record = self;
    record.prepare(&item, &mut slots);
    // The prepare is over: from here to the last push, nothing of the caller's runs.
    slots.hold(item);
    record.settle(slots, handle)
  }

  /// A commit's first step, where the caller's code runs. Every subscriber's mark is read first,
  /// once, with none of the caller's code between; a subscriber whose mark is set has left, and is
  /// passed over from then on: it takes no copy, and its policy is asked for no stamp. Then a copy
  /// of the item for every other subscriber but the last of them, and then each other
  /// subscriber's stamp, read from that subscriber's own policy into its own slot. Every copy and
  /// every stamp is made before the first push, so an unwind here commits nothing anywhere.
  ///
  /// The marks are read before the first copy so that the last subscriber that has not left is
  /// known: the original goes to it, once the prepare is over. A mark only ever goes one way, so a
  /// subscriber passed over here is passed over at its push; the push reads the mark again, for
  /// one that left while the caller's code ran.
  fn prepare(&self, item: &T, slots: &mut Slots<T, Y::Stamp>)
  where
    T: Clone,
  {
    let list = entries(&self.snapshot);
    let mut last = None;
    each(list, slots, |at, entry, slot| {
      slot.passed = entry.left.is_set();
      if !slot.passed {
        last = Some(at);
      }
    });
    slots.last = last;
    each(list, slots, |at, _, slot| {
      if !slot.passed && Some(at) != last {
        slot.item = Some(item.clone());
      }
    });
    let index = self.index;
    each(list, slots, |_, entry, slot| {
      if !slot.passed {
        slot.stamp = entry.sender.shared().stamp(index);
      }
    });
  }

  /// The rest of a commit, once every copy and every stamp is in its slot: the pushes, the marks
  /// of the subscribers that refused, and the wake step. It consumes the record from the front,
  /// one unit for each subscriber, and is the record's end.
  ///
  /// **A waker that the commit takes out of its place is owed:** woken, never dropped unwoken. Each
  /// is kept in its subscriber's slot, with what else that subscriber's step left owed, until the
  /// wake step, whose guard ([`Owed`]) is made before the first push. So the step's order holds
  /// on every exit: every state change, then the wakers, then what the commit lets go of, then the
  /// first waker's panic.
  fn settle(
    mut self,
    slots: Slots<T, Y::Stamp>,
    handle: Option<&Broadcast<T, L, Y>>,
  ) -> Result<(), SendError<T>> {
    let index = self.index;
    let mut landed = false;
    let mut refused = false;
    let mut owes = false;
    let mut owed = Owed {
      slots,
      list: entries(&self.snapshot),
      shared: &self.shared,
      index,
      owes: false,
      installed: false,
      woken: false,
    };

    // The pushes, in the list's order: no user code, no lock held across a push, no wait for
    // room, and no waker run.
    let from = &mut self.from;
    owed.each(|at, entry, slot| {
      // The record lets go of this one unit. From here it is the push's, or it goes back below:
      // a unit never has two owners, and never none.
      *from = at + 1;
      let channel = entry.sender.shared();
      // The mark is read again, beside the push. A subscriber that the prepare passed over is
      // passed over here, and so is one that left while the caller's code ran; a copy it has
      // stays in its slot.
      let copy = if slot.passed || entry.left.is_set() {
        None
      } else {
        slot.item.take()
      };
      let Some(copy) = copy else {
        // The unit goes back. The waker of the reserve it was granted to is kept, and so is
        // whether the pass left the wakes of others owed in that lane's line: its own dispatch
        // delivers those, in the wake step, and none is copied here.
        let Pass { first, more } = channel.lane_at(index).release();
        owes |= first.is_some() || more;
        slot.waker = first;
        slot.more = more;
        return;
      };
      let (pushed, Settled { waker, shut }) = channel.land(index, copy, slot.stamp);
      owes |= waker.is_some() || shut.is_some();
      slot.waker = waker;
      slot.shut = shut;
      match pushed {
        Ok(()) => landed = true,
        // The channel refused: it closed after the grant, or the lane has spent its positions.
        // The settle gave the unit back, and the copy came home.
        Err(copy) => {
          slot.item = Some(copy);
          slot.refused = true;
          refused = true;
        }
      }
    });
    owed.owes = owes;

    // The subscribers that refused have departed. One hold of the lock marks them all and makes
    // the one list without them, after the last push: no push waits behind this lock.
    let replaced = if refused {
      let mut hold = self.shared.hold();
      owed.each(|_, entry, slot| {
        if slot.refused {
          hold.depart(entry.id);
        }
      });
      hold.end()
    } else {
      None
    };
    owed.installed = replaced.is_some();

    // Afterwards, every state change is made, and the caller's code runs again: the wake step,
    // which is the guard's. The wakers first, each under its own catch, where any is owed.
    let wakes = owed.wake();
    // Where no push landed, the original is still the commit's: in the slot of the last
    // subscriber that had not left at the prepare, or its own where every one had left. It is the
    // answer, and never a copy.
    let original = if landed { None } else { owed.slots.original() };
    // The copies that were not delivered are dropped as a `Vec` drops its items, under no catch:
    // every waker has run, and no waker's panic is raised yet. The inline slots' go with the
    // guard, and then the heap slots'.
    let mut more = mem::take(&mut owed.slots.more);
    drop(owed);
    more.clear();
    // The heap slots, empty now, back to the handle the commit came through.
    match handle {
      Some(handle) if more.capacity() > 0 => handle.keep_slots(more),
      _ => drop(more),
    }
    // The record, which holds no unit now, with its snapshot; and the list the marks replaced.
    drop(self);
    drop(replaced);
    if let Some(wakes) = wakes {
      wakes.finish();
    }
    match original {
      Some(original) => Err(SendError(original)),
      None => Ok(()),
    }
  }
}

/// The one give-back of everything a send holds, for a reserve, a permit and a commit alike: the
/// units first, each to its lane's oldest waiting reserve; then its place in the line it waits
/// in, passing on a grant it holds there; then its place in the list of waiting sends. Only then
/// do the wakers run, each under its own catch: the reserves the units and the grant went to are
/// woken, and the send's own two wakers are dropped. So a waker that panics loses no unit. The
/// snapshot is let go after them, and the first panic is raised last.
///
/// A record that holds nothing, as after a commit, lets its snapshot go and returns. One that
/// gives back makes a `Wakes` only where a waker is let go: kept by a grant, or held by a place it
/// leaves.
impl<T, L: Lane, Y: Policy<L>, H: Deref<Target = Shared<T, L, Y>>> Drop for Record<T, L, Y, H> {
  fn drop(&mut self) {
    let Some(list) = self.snapshot.take() else {
      // The send never began: it holds nothing.
      return;
    };
    if self.from >= self.held && !matches!(self.wait, Wait::Waiting { .. }) && self.listed.is_none()
    {
      // No unit, no place in a line, and none in the list of waiting sends.
      return;
    }
    let index = self.index;
    let mut staged = Staged::new();
    while self.from < self.held {
      let at = self.from;
      self.from = at + 1;
      if let Some(entry) = list.get(at) {
        entry
          .sender
          .shared()
          .lane_at(index)
          .release_into(&mut staged);
      }
    }
    let mut left = None;
    if let Some(entry) = list.get(self.held) {
      let gone = entry
        .sender
        .shared()
        .lane_at(index)
        .leave_reserve(&mut self.wait);
      staged.keep(gone.granted);
      left = gone.stored;
    }
    let stored = match self.listed.take() {
      Some(key) => {
        let (_, stored) = self.shared.hold().waiting().remove(key);
        stored
      }
      None => None,
    };

    let wakes = if staged.is_empty() && left.is_none() && stored.is_none() {
      None
    } else {
      let mut wakes = Wakes::new();
      staged.wake_into(&mut wakes);
      wakes.discard(left);
      wakes.discard(stored);
      Some(wakes)
    };
    // The snapshot: it may drop the fan-out's sender of a channel that has left, and so close
    // that channel.
    drop(list);
    if let Some(wakes) = wakes {
      wakes.finish();
    }
  }
}

/// What a commit keeps for ONE subscriber, from its prepare to its last step: the subscriber's
/// copy, its stamp, and what its step left owed, its waker among them.
///
/// They sit together so that each meets only the channel it belongs to. A stamp is pushed into
/// the channel whose policy made it: a lane that takes stamps, handed none, would panic in the
/// middle of the commit. And what a shut lane left owed is dispatched by the channel that shut
/// the lane: dispatched by another, it would leave that lane's reserves asleep for good. Every
/// walk of a commit takes a subscriber with this slot of its own, from [`each`].
struct Slot<T, S> {
  /// The subscriber's copy, or the original: here until its push takes it, and here again where
  /// the push handed it back. A copy still here once the commit's wakers have run was not
  /// delivered, and is dropped.
  item: Option<T>,
  /// The stamp read from the subscriber's policy, where its lane takes stamps.
  stamp: Option<S>,
  /// The waker that the subscriber's step took out of its place, owed a wake: the receive that its
  /// landing notified, or the reserve that its unit, given back, was granted to.
  waker: Option<Waker>,
  /// Whether the give-back of the subscriber's unit granted more than one reserve, and left the
  /// wakes of the others owed in that lane's line, for the lane's own dispatch.
  more: bool,
  /// What the subscriber's lane left owed, where the push found its positions spent and shut it.
  shut: Option<Shut>,
  /// Whether the subscriber's channel refused the push: it has departed.
  refused: bool,
  /// Whether the prepare read the subscriber's mark set: it had left, and is passed over. It
  /// takes no copy and no stamp, and its unit goes back at its push.
  passed: bool,
}

impl<T, S> Slot<T, S> {
  #[inline]
  fn new() -> Self {
    Self {
      item: None,
      stamp: None,
      waker: None,
      more: false,
      shut: None,
      refused: false,
      passed: false,
    }
  }
}

/// A commit's slots, one for each subscriber of its snapshot, in the snapshot's order. No slot
/// is the last subscriber's by its place: the original goes to the last subscriber that the
/// prepare found not left.
///
/// It is plain data, and its drop is the compiler's: the copies still in it are dropped front to
/// back, as a `Vec` drops its items, and where one destructor panics, the rest are still dropped.
struct Slots<T, S> {
  /// The slots of the first subscribers.
  inline: [Slot<T, S>; SLOTS_INLINE],
  /// The slots of the rest, on the heap.
  more: Vec<Slot<T, S>>,
  /// How many subscribers the commit has: its slots are the first this many.
  len: usize,
  /// The place of the last subscriber that the prepare found not left, where there is one: its
  /// slot holds the original once the prepare is over.
  last: Option<usize>,
  /// The original, where the prepare found every subscriber left: no slot takes it, and it is the
  /// commit's answer.
  own: Option<T>,
}

impl<T, S> Slots<T, S> {
  /// Slots for a commit to `subscribers` subscribers: the first few inline, and the rest on the
  /// heap, only where there are more. The heap slots are in the buffer that `spare` answers: the
  /// handle's, taken out under its own lock, or a new one. Kept, a buffer is empty, so its room
  /// alone is reused; it is grown here, with no lock held, where it is too small.
  fn for_commit(subscribers: usize, spare: impl FnOnce() -> Vec<Slot<T, S>>) -> Self {
    let beyond = subscribers.saturating_sub(SLOTS_INLINE);
    let more = if beyond == 0 {
      Vec::new()
    } else {
      let mut more = spare();
      #[cfg(all(test, not(loom)))]
      if more.capacity() < beyond {
        let _ = SLOTS_MADE.try_with(|made| made.set(made.get() + 1));
      }
      more.reserve_exact(beyond);
      more.resize_with(beyond, Slot::new);
      more
    };
    Self {
      inline: core::array::from_fn(|_| Slot::new()),
      more,
      len: subscribers,
      last: None,
      own: None,
    }
  }

  /// The slot of the last subscriber that the prepare found not left, where there is one.
  fn last_slot(&mut self) -> Option<&mut Slot<T, S>> {
    match self.last {
      Some(at) if at < SLOTS_INLINE => self.inline.get_mut(at),
      Some(at) => self.more.get_mut(at - SLOTS_INLINE),
      None => None,
    }
  }

  /// Takes the original, once the prepare is over: into the slot of the last subscriber that had
  /// not left, or the commit's own where every one had left.
  fn hold(&mut self, original: T) {
    match self.last_slot() {
      Some(slot) => slot.item = Some(original),
      None => self.own = Some(original),
    }
  }

  /// The original back, for a commit that landed nowhere: its own, or still in its slot.
  fn original(&mut self) -> Option<T> {
    match self.own.take() {
      Some(own) => Some(own),
      None => self.last_slot().and_then(|slot| slot.item.take()),
    }
  }
}

#[cfg(all(test, not(loom)))]
std::thread_local! {
  /// The heap buffers of slots made on this thread: how a law tells that a handle kept the slots
  /// of its last commit. A `const` count with no destructor, so it is reached for the thread's
  /// whole life.
  static SLOTS_MADE: core::cell::Cell<usize> = const { core::cell::Cell::new(0) };
}

/// The heap buffers of slots made on this thread so far.
#[cfg(all(test, not(loom)))]
pub(super) fn slots_made() -> usize {
  SLOTS_MADE.try_with(core::cell::Cell::get).unwrap_or(0)
}

/// The one pairing of a commit's subscribers with their slots: `step` runs on each subscriber,
/// with its slot and its place, in the snapshot's order. Each walk of a commit takes it: the
/// marks, the copies, the stamps, the pushes, the departures and the wakes. No walk reads a slot
/// by a number of its own, so a stamp, a copy, a waker and what a shut lane left owed meet only
/// the channel they came from.
///
/// It is two walks, the inline slots and then the heap slots, each zipped with its own part of
/// the list, so that no walk's state crosses from the one part to the other.
fn each<T, L: Lane, Y: Policy<L>>(
  list: &[Entry<T, L, Y>],
  slots: &mut Slots<T, Y::Stamp>,
  mut step: impl FnMut(usize, &Entry<T, L, Y>, &mut Slot<T, Y::Stamp>),
) {
  let inline = slots.len.min(SLOTS_INLINE).min(list.len());
  let (first, rest) = list.split_at(inline);
  for (at, (entry, slot)) in first.iter().zip(&mut slots.inline[..inline]).enumerate() {
    step(at, entry, slot);
  }
  for (at, (entry, slot)) in rest.iter().zip(&mut slots.more).enumerate() {
    step(inline + at, entry, slot);
  }
}

/// A commit's slots, from its first push to its wake step: the commit's guard. A waker that the
/// commit took out of its place is owed, woken and never dropped unwoken, and so are the lane's
/// dispatch where a give-back granted more than one reserve, and a shut lane's token. Each is kept
/// in its subscriber's slot until the wake step ([`wake`](Self::wake)) runs them.
///
/// Its drop is for a commit that unwinds before its wake step, which nothing of fairlane's does
/// between the first push and that step: the wakers all the same. The drop runs the step's first
/// lines, the dispatch where the commit's hold installed a list and each slot's wakes, under their
/// own catch, and then the slots go with it, the copies that no subscriber took among them. It
/// wakes, and gives nothing back: the record's drop does that.
struct Owed<'a, T, L: Lane, Y: Policy<L>> {
  slots: Slots<T, Y::Stamp>,
  /// The snapshot's entries: the subscriber of each slot, at its place.
  list: &'a [Entry<T, L, Y>],
  shared: &'a Shared<T, L, Y>,
  /// The lane's index, as the door resolved it.
  index: usize,
  /// Whether a slot holds anything owed: a waker, a give-back that left more wakes owed, or a
  /// shut lane's token.
  owes: bool,
  /// Whether the commit's hold installed a list: the sends that wait are owed a dispatch.
  installed: bool,
  /// Whether the wake step has run.
  woken: bool,
}

impl<T, L: Lane, Y: Policy<L>> Owed<'_, T, L, Y> {
  /// Runs `step` on each subscriber with its slot, as [`each`] does.
  #[inline]
  fn each(&mut self, step: impl FnMut(usize, &Entry<T, L, Y>, &mut Slot<T, Y::Stamp>)) {
    each(self.list, &mut self.slots, step);
  }

  /// The wake step's wakers, once. A `Wakes` is made only where anything is owed. Then, each
  /// under its own catch: the dispatch of the sends that wait, where the hold installed a list,
  /// right after their lock; and for each slot, in the snapshot's order, its waker woken, its
  /// lane's dispatch where its give-back left more wakes owed, and its channel's dispatch where
  /// its lane was shut. Answers the `Wakes`, whose first panic the commit raises at its very end.
  fn wake(&mut self) -> Option<Wakes> {
    self.woken = true;
    if !self.owes && !self.installed {
      return None;
    }
    let mut wakes = Wakes::new();
    if self.installed {
      self.shared.dispatch(&mut wakes);
    }
    let index = self.index;
    each(self.list, &mut self.slots, |_, entry, slot| {
      wakes.wake(slot.waker.take());
      let channel = entry.sender.shared();
      if mem::take(&mut slot.more) {
        channel.lane_at(index).dispatch_granted(&mut wakes);
      }
      if let Some(shut) = slot.shut.take() {
        channel.dispatch_lane(shut, &mut wakes);
      }
    });
    Some(wakes)
  }
}

/// The guard of a commit that unwound before its wake step: that step's wakers run, every slot
/// read whatever the flags say, and their panic is disposed of while the thread unwinds. The
/// slots, with their copies, go after it.
impl<T, L: Lane, Y: Policy<L>> Drop for Owed<'_, T, L, Y> {
  fn drop(&mut self) {
    if self.woken {
      return;
    }
    self.owes = true;
    if let Some(wakes) = self.wake() {
      wakes.finish();
    }
  }
}

/// The poll of a reserve, for the future and for the owned form alike: both are one record.
///
/// A reserve that can reach its handle begins with the list that handle last saw, and tells it the
/// set it takes; one driven with no handle begins under the fan-out's lock.
fn poll_record<T, L: Lane, Y: Policy<L>>(
  place: &mut Option<Owned<T, L, Y>>,
  cx: &mut Context<'_>,
  handle: Option<&Broadcast<T, L, Y>>,
) -> Poll<Result<Permit<T, L, Y>, NoSubscribers>> {
  // Polled after it has answered: the future's contract leaves this open, and it never wakes.
  let Some(record) = place.as_mut() else {
    return Poll::Pending;
  };
  // The record stays in its place while it is polled: where a poll unwinds, out of a waker, the
  // record is still the future's, and the future's drop gives back what it holds.
  let verdict = match record.poll(cx, handle) {
    Poll::Ready(verdict) => verdict,
    Poll::Pending => return Poll::Pending,
  };
  match (place.take(), verdict) {
    // The grant: the record that waited is the permit.
    (Some(record), Ok(())) => Poll::Ready(Ok(Permit { record })),
    // No subscriber: the record holds nothing, and is dropped here.
    (_, Err(refused)) => Poll::Ready(Err(refused)),
    (None, Ok(())) => Poll::Pending,
  }
}

/// The future of [`Broadcast::reserve`]: a [`Permit`], or [`NoSubscribers`].
///
/// Dropped while it waits, it gives back every unit it holds, and leaves the line it waits in.
#[must_use = "a future does nothing unless polled"]
pub struct Reserve<'a, T, L: Lane, Y: Policy<L>> {
  /// `None` once it has answered: the permit took it.
  record: Option<Owned<T, L, Y>>,
  /// The handle the reserve was made through: its send begins with the list that handle last saw,
  /// and tells it the set it takes. The record owns a count of the shared state all the same, for
  /// the permit that leaves this future.
  broadcast: &'a Broadcast<T, L, Y>,
}

/// No field is pinned.
impl<T, L: Lane, Y: Policy<L>> Unpin for Reserve<'_, T, L, Y> {}

impl<T, L: Lane, Y: Policy<L>> Reserve<'_, T, L, Y> {
  /// A door's walk, on the reserve's own record, joining no line, taking at each subscriber as
  /// `take` says, and going back for the present set where `retries`, the door's call's, let it: a
  /// [`Permit`] where every subscriber has room. Where one has none, `Full`, and the reserve keeps
  /// what the walk took, one unit in each subscriber before that one: the door waits there, by
  /// polling this same reserve, or drops it, which gives those units back. A walk that may not go
  /// back answers `Full` too, with what it holds, and a walk that spins answers `Full` at the
  /// subscriber it spun at: the door waits on the reserve all the same, and its poll takes the
  /// set ([`Retries`], [`Take::Spinning`]). `NoSubscribers` where the broadcast has none. A
  /// reserve that has answered holds no record, and answers `NoSubscribers`.
  ///
  /// Between this walk and the reserve's first poll, the record is in no line and in no list: it
  /// holds its units as a permit does. That poll reads the set's version before anything else, so
  /// a change of the set in between is seen there.
  pub(crate) fn try_now(
    &mut self,
    take: Take,
    retries: &mut Retries,
  ) -> Result<Permit<T, L, Y>, TryReserveError> {
    let record = self.record.as_mut().ok_or(TryReserveError::NoSubscribers)?;
    record.try_now(take, retries, Some(self.broadcast))?;
    self
      .record
      .take()
      .map(|record| Permit { record })
      .ok_or(TryReserveError::NoSubscribers)
  }

  /// Whether the reserve's place, in the line of the subscriber it waits at, stands behind
  /// another, as its join read: what a blocking door's driver asks after each poll that answered
  /// `Pending`, to spin on its flag before it parks.
  #[inline]
  pub(crate) fn behind(&self) -> bool {
    self
      .record
      .as_ref()
      .is_some_and(|record| record.wait.behind())
  }
}

impl<T, L: Lane, Y: Policy<L>> Future for Reserve<'_, T, L, Y> {
  type Output = Result<Permit<T, L, Y>, NoSubscribers>;

  #[inline]
  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    poll_record(&mut this.record, cx, Some(this.broadcast))
  }
}

impl<T, L: Lane, Y: Policy<L>> fmt::Debug for Reserve<'_, T, L, Y> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let mut debug = f.debug_struct("Reserve");
    if let Some(record) = &self.record {
      debug.field("lane", &record.lane);
    }
    debug.finish_non_exhaustive()
  }
}

/// A broadcast's reserve that borrows nothing, for a sink: [`Reserve`] without its borrow, over
/// the same record and the same drop. Dropped while it waits, it gives back every unit it holds,
/// and leaves the line it waits in. Its users are the broadcast's sinks, behind `futures-sink`;
/// the laws and the loom models make one too.
#[cfg_attr(not(any(test, feature = "futures-sink")), allow(dead_code))]
pub(crate) struct OwnedReserve<T, L: Lane, Y: Policy<L>> {
  /// `None` once it has answered: the permit took it.
  record: Option<Owned<T, L, Y>>,
}

#[cfg_attr(not(any(test, feature = "futures-sink")), allow(dead_code))]
impl<T, L: Lane, Y: Policy<L>> OwnedReserve<T, L, Y> {
  /// A reserve of `broadcast` for the lane at `index`, as a door resolved it.
  pub(crate) fn new(broadcast: &Broadcast<T, L, Y>, index: usize, lane: L) -> Self {
    Self {
      record: Some(Record::new(broadcast.shared.clone(), index, lane)),
    }
  }

  /// The reserve's poll, as [`Reserve`]'s, with no handle: its send begins under the fan-out's
  /// lock, as one through a handle that has seen nothing does. The laws and the loom models drive
  /// it; a sink polls through its handle ([`poll_from`](Self::poll_from)). After it has answered,
  /// it answers `Pending`.
  #[cfg(test)]
  pub(crate) fn poll(
    &mut self,
    cx: &mut Context<'_>,
  ) -> Poll<Result<Permit<T, L, Y>, NoSubscribers>> {
    poll_record(&mut self.record, cx, None)
  }

  /// The reserve's poll through `handle`, the broadcast a sink holds: its send begins with the list
  /// that `handle` last saw, and tells it the set it takes. After it has answered, it answers
  /// `Pending`.
  #[cfg_attr(not(feature = "futures-sink"), allow(dead_code))]
  pub(crate) fn poll_from(
    &mut self,
    handle: &Broadcast<T, L, Y>,
    cx: &mut Context<'_>,
  ) -> Poll<Result<Permit<T, L, Y>, NoSubscribers>> {
    poll_record(&mut self.record, cx, Some(handle))
  }
}

/// A direct door's send: one record over a borrow of its broadcast, which never leaves that borrow,
/// and both the reserve and the commit of that record. A door that sends in one call, or in a
/// future that borrows its broadcast, holds this, and no permit: at its grant it commits through
/// the record that waited, so nothing moves between two records. It moves no count of the
/// fan-out's shared state.
///
/// Dropped before it commits, its record gives back every unit it holds, and leaves the line it
/// waits in.
pub(crate) struct Direct<'a, T, L: Lane, Y: Policy<L>> {
  /// `None` once it has committed, or answered that the broadcast has no subscriber.
  record: Option<Borrowed<'a, T, L, Y>>,
  /// The handle the door was opened through: its send begins with the list that handle last saw,
  /// and tells it the set it takes.
  broadcast: &'a Broadcast<T, L, Y>,
}

impl<'a, T, L: Lane, Y: Policy<L>> Direct<'a, T, L, Y> {
  /// A direct send through `broadcast`, for the lane at `index` as a door resolved it.
  #[inline]
  pub(crate) fn new(broadcast: &'a Broadcast<T, L, Y>, index: usize, lane: L) -> Self {
    Self {
      record: Some(Record::new(&*broadcast.shared, index, lane)),
      broadcast,
    }
  }

  /// The send's walk that joins no line, taking at each subscriber as `take` says, and going back
  /// for the present set where `retries` let it: `Ok` where the record holds one unit in every
  /// subscriber, granted, for the commit. Where one has none, `Full`, and the record keeps what
  /// the walk took, to wait there; `NoSubscribers` where the broadcast has none.
  pub(crate) fn try_now(
    &mut self,
    take: Take,
    retries: &mut Retries,
  ) -> Result<(), TryReserveError> {
    match &mut self.record {
      Some(record) => record.try_now(take, retries, Some(self.broadcast)),
      None => Err(TryReserveError::NoSubscribers),
    }
  }

  /// The send's wait: `Ready(Ok)` once the record holds one unit in every subscriber, granted, for
  /// the commit; `Ready(Err)`, letting the record go, where the broadcast has no subscriber. The
  /// record stays in its place while it is polled, so a poll that unwinds out of a waker leaves it
  /// to this value's drop. A send that has answered answers `Pending`.
  pub(crate) fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), NoSubscribers>> {
    let Some(record) = self.record.as_mut() else {
      return Poll::Pending;
    };
    let verdict = match record.poll(cx, Some(self.broadcast)) {
      Poll::Ready(verdict) => verdict,
      Poll::Pending => return Poll::Pending,
    };
    if verdict.is_err() {
      self.record = None;
    }
    Poll::Ready(verdict)
  }

  /// Whether the send's place, in the line of the subscriber it waits at, stands behind another
  /// ([`Reserve::behind`]).
  #[inline]
  pub(crate) fn behind(&self) -> bool {
    self
      .record
      .as_ref()
      .is_some_and(|record| record.wait.behind())
  }

  /// The commit of `item`, through the record that a walk or the wait granted: the same commit as a
  /// permit's [`send`](Permit::send). A send that has no record hands the item back.
  pub(crate) fn send(&mut self, item: T) -> Result<(), SendError<T>>
  where
    T: Clone,
  {
    match self.record.take() {
      Some(record) => record.send(item, Some(self.broadcast)),
      None => Err(SendError(item)),
    }
  }
}

/// Room held in one lane of every subscriber of a [`Broadcast`]. Its [`send`](Self::send) commits
/// an item to all of them, and never waits for room.
///
/// It is owned: it borrows nothing, and keeps the subscribers as they were when it was granted. A
/// subscriber that joins later is not among them, and one that leaves is passed over. It is meant
/// to be sent at once: while it is out, it holds one unit of its lane in EVERY subscriber.
///
/// Dropping it unsent gives every unit back, each to its lane's oldest waiting reserve first.
#[must_use = "dropping a permit gives its room back unused"]
pub struct Permit<T, L: Lane, Y: Policy<L>> {
  record: Owned<T, L, Y>,
}

impl<T, L: Lane, Y: Policy<L>> Permit<T, L, Y> {
  /// The lane the room is held in, in every subscriber.
  #[inline]
  pub fn lane(&self) -> L {
    self.record.lane
  }

  /// The index of the permit's lane, as the door that reserved resolved it.
  #[inline]
  pub(crate) fn index(&self) -> usize {
    self.record.index
  }

  /// Commits `item` to the permit's lane in every subscriber: each that has not left takes a
  /// copy, and the last of them the original. It never waits for room: the permit holds it. Where
  /// a position wraps onto a cell that a receiver is still freeing, a push spins, then yields its
  /// thread, as the send of a channel's permit does.
  ///
  /// A subscriber that has left since the permit was granted is passed over, and its unit goes
  /// back: one that was taken out by [`unsubscribe`](Broadcast::unsubscribe); and one whose
  /// channel has closed, which leaves here, as [`take_departed`](Broadcast::take_departed) tells.
  /// The others have the item all the same.
  ///
  /// The caller's code runs first, while the send holds room in every subscriber: the item's
  /// `Clone`, once for each subscriber that has not left but the last of them, and then the
  /// `stamp` of each such subscriber's policy. A subscriber that has left by then takes no copy,
  /// and its policy is asked for no stamp. Neither must block on anyone who waits for that room.
  /// Every copy and every stamp is made before the item is committed anywhere.
  ///
  /// # Errors
  ///
  /// [`SendError`], with the item, where no subscriber took it: none of the subscribers THIS
  /// PERMIT holds room in, each having left since it was granted. The broadcast may have newer
  /// subscribers, which a later send reaches.
  ///
  /// # Panics
  ///
  /// - Where the item's `Clone` or a policy's `stamp` panics, nothing is committed anywhere.
  ///   Every unit goes back, and then the copies made so far, and the item, are dropped by the
  ///   unwind.
  /// - A copy that no subscriber took is dropped here, as a `Vec` drops its items, once the send
  ///   has committed everywhere it could. Where its destructor panics, the panic unwinds out of
  ///   this call, and the other copies are still dropped.
  /// - A `Waker` must not panic, must not block on the channel or wait for another party's
  ///   progress through it, and must not call a fairlane channel operation, from `wake`,
  ///   `wake_by_ref`, `clone` or `drop` (the crate's documentation, "Wakers, policies and
  ///   items"); here the channel is every subscriber's, and the broadcast with them. A channel
  ///   has no executor, and every wake runs on the caller's thread. If one this send wakes
  ///   panics anyway, the panic unwinds out of this call once the send has committed to every
  ///   subscriber it could, and dropped the copies that none took; where the answer was an
  ///   error, the item it was handing back is dropped by that unwind.
  ///
  /// ```
  /// use core::num::NonZeroUsize;
  ///
  /// use fairlane::{Broadcast, Single, broadcast::SendError};
  ///
  /// let broadcast = Broadcast::<&str>::new();
  /// let (tx, rx) = fairlane::bounded::<&str>(NonZeroUsize::MIN)?;
  /// let id = broadcast.subscribe(tx).expect("the channel is no subscriber yet");
  ///
  /// let permit = broadcast.try_reserve(Single)?;
  /// // The permit's one subscriber leaves before the permit is sent.
  /// assert!(broadcast.unsubscribe(id));
  /// match permit.send("late") {
  ///   Ok(()) => unreachable!("the subscriber had left"),
  ///   Err(SendError(item)) => assert_eq!(item, "late"),
  /// }
  /// assert!(rx.try_recv().is_err(), "nothing was committed, and the channel has closed");
  /// # Ok::<(), Box<dyn core::error::Error>>(())
  /// ```
  pub fn send(self, item: T) -> Result<(), SendError<T>>
  where
    T: Clone,
  {
    // A permit has no handle in reach: its commit makes its own heap slots.
    self.record.send(item, None)
  }
}

impl<T, L: Lane, Y: Policy<L>> fmt::Debug for Permit<T, L, Y> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("Permit")
      .field("lane", &self.record.lane)
      .finish_non_exhaustive()
  }
}
