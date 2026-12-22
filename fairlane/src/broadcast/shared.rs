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
//!   installed at the hold's end. So a send that has read a mark, or anything that followed one,
//!   never reads its snapshot's version again: it goes back for the present set under the lock,
//!   where the version is never zero.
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
  marker::PhantomData,
  mem,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::collections::VecDeque;

use super::{AlreadySubscribed, NoSubscribers, SendError, TryReserveError};
use crate::{
  channel::{Settled, Shut},
  counters::{self, Event},
  error::{self, Closed},
  lane::{Lane, Single, index_of},
  policy::{DefaultPolicy, Policy},
  reserves::Wait,
  sender::Sender,
  sync::{self, Arc, AtomicBool, AtomicUsize, Mutex, Ordering, lock},
  waiters::{Key, Waiters},
  wake::{Spare, Staged, Wakes},
};

/// How many owed wakers a change's dispatch takes out under the lock at a time.
pub(super) const CHUNK: usize = 32;

/// How many slots a commit keeps inline, one for each subscriber: a commit to more subscribers
/// than this allocates the slots of the rest.
const SLOTS_INLINE: usize = 5;

/// The set's version while a change that takes a subscriber out is under way, inside its hold:
/// zero, which is no list's address ([`version_of`]), so that no send's snapshot is the present
/// list then ([`Subscribers::withdraw`]).
const WITHDRAWN: usize = 0;

/// The name a subscriber has in the broadcast it joined, answered by
/// [`subscribe`](Broadcast::subscribe). It is opaque, and no two subscriptions of the process
/// share one: the id of a subscriber that has left, or of another broadcast, names nobody.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SubscriberId(u64);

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
}

/// One subscriber's entry, as every list and every snapshot that holds the subscriber shares it.
type Entry<T, L, Y> = Arc<Subscriber<T, L, Y>>;

/// The present subscribers, in the order of their channels' addresses.
type List<T, L, Y> = Arc<[Entry<T, L, Y>]>;

/// What a broadcast's handles, and its sends in flight, share.
struct Shared<T, L: Lane, Y: Policy<L>> {
  /// The fan-out's one lock.
  subscribers: Mutex<Subscribers<T, L, Y>>,
  /// The set's version: the address of the present list ([`version_of`]), or [`WITHDRAWN`] inside
  /// the hold of a change that takes a subscriber out, from before its first word that a send
  /// reads without the lock to its install ([`Subscribers::withdraw`]). Moved under the lock only,
  /// and read without it.
  version: AtomicUsize,
  /// The departures nobody has taken yet: `take_departed`'s first read, which answers `None` where
  /// it reads none. Moved under the lock, in the hold that changes the departures, and `SeqCst` at
  /// every step ([`take_departed`](Broadcast::take_departed)).
  recorded: AtomicUsize,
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
  /// Set by a law to run once, in the walk of a reserve that never waits, right after it takes a
  /// unit in a subscriber, with no lock held: how a law stands a reserve of that subscriber's own
  /// channel in its line while the walk holds the unit
  /// ([`run_after_a_take`](Self::run_after_a_take)).
  #[cfg(all(test, not(loom)))]
  after_a_take: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

/// What the lock guards.
struct Subscribers<T, L: Lane, Y: Policy<L>> {
  list: List<T, L, Y>,
  /// The subscribers that left because their channel was found closed, oldest first, until
  /// `take_departed` takes them.
  departed: VecDeque<SubscriberId>,
  /// The sends that sleep in a subscriber's line: their wakers, and nothing else. A change of the
  /// set notifies every one of them.
  waiting: Waiters,
}

/// One subscriber's entry.
struct Subscriber<T, L: Lane, Y: Policy<L>> {
  id: SubscriberId,
  /// The fan-out's one sender of this channel.
  sender: Sender<T, L, Y>,
  /// False while it is a subscriber. Set once, under the lock, in the hold that makes the list
  /// without it, after that hold has withdrawn the set's version ([`Subscribers::withdraw`]). A
  /// commit reads it without the lock, once, beside its push.
  left: AtomicBool,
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

/// `list` with `entry` at its address's place: built by one insertion, so nothing is sorted.
fn joined<T, L: Lane, Y: Policy<L>>(
  list: &[Entry<T, L, Y>],
  entry: Entry<T, L, Y>,
) -> List<T, L, Y> {
  let address = entry.address();
  let before = list
    .iter()
    .take_while(|present| present.address() < address)
    .count();
  let mut next = Vec::with_capacity(list.len() + 1);
  next.extend(list.iter().take(before).cloned());
  next.push(entry);
  next.extend(list.iter().skip(before).cloned());
  sync::arc_slice(next)
}

/// `list` without the entries that have left, in the order it had: built by leaving them out.
///
/// It is built in room the size of `list`, which never grows, so no size that it asks for can
/// overflow: a change that has withdrawn the set's version builds it before its install, and
/// must not unwind in between ([`Subscribers::withdraw`]).
fn remaining<T, L: Lane, Y: Policy<L>>(list: &[Entry<T, L, Y>]) -> List<T, L, Y> {
  let mut next = Vec::with_capacity(list.len());
  next.extend(
    list
      .iter()
      .filter(|entry| !entry.left.load(Ordering::SeqCst))
      .cloned(),
  );
  sync::arc_slice(next)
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

impl<T, L: Lane, Y: Policy<L>> Subscribers<T, L, Y> {
  /// Installs `next` as the list, moves the version and notifies every send that waits: the last
  /// steps of a change, in the hold of the lock that checked it and built `next`. Answers the old
  /// list, for the caller to drop once the lock is let go.
  ///
  /// `next` is a list made in this hold, with the list it replaces still alive: the version moves
  /// to a value that no send's snapshot has. Where the change takes a subscriber out, this is the
  /// version's next move after the hold withdrew it ([`withdraw`](Self::withdraw)), so the lock is
  /// never let go with [`WITHDRAWN`] in place.
  fn install(&mut self, shared: &Shared<T, L, Y>, next: List<T, L, Y>) -> List<T, L, Y> {
    let old = mem::replace(&mut self.list, next);
    shared
      .version
      .store(version_of(&self.list), Ordering::SeqCst);
    self.waiting.notify_all();
    old
  }

  /// Makes the list without the entries that have left, and installs it: the rest of a leave or a
  /// departure, in the hold of the lock that withdrew the version and marked them. Answers the old
  /// list.
  fn shed(&mut self, shared: &Shared<T, L, Y>) -> List<T, L, Y> {
    let next = remaining(&self.list);
    self.install(shared, next)
  }

  /// Withdraws the set's version: [`WITHDRAWN`] in its place, which is no send's snapshot. Of the
  /// steps of a change that takes a subscriber out, it is the first that a send can read without
  /// the lock: before the departures' count, and before any mark. The install, at the end of the
  /// same hold, is the version's next move. A method of what the lock guards, so that it runs
  /// under the lock.
  ///
  /// - **Why first.** A send trusts its snapshot while the version is its snapshot's, and reads
  ///   the version with no lock. Were a mark set first, a commit could read it, pass the
  ///   subscriber over, and answer; and a send whose snapshot held that subscriber could still
  ///   read its snapshot's version, before the install. It would answer of a subscriber that had
  ///   left: `Full` of a lane that was filled only after the commit's answer, or a grant in a
  ///   lane whose room came only from the unit that the commit gave back.
  /// - **What it buys.** A read of the version that `S`, the one total order of the `SeqCst`
  ///   operations, places after a read of a mark, or after any step that followed one through
  ///   steps on any channel, comes after this store, and reads it or a later one: [`WITHDRAWN`],
  ///   the new list's address, or a later change's. None is the address of a list that a send
  ///   has held since before the change: a replaced list is never installed again, and no list
  ///   takes the address of one that is alive. So that send goes back for the present set.
  /// - **Nothing between it and the install can unwind.** A hold that let the lock go with
  ///   [`WITHDRAWN`] in place would leave every send going back for the present set for ever. A
  ///   mark's push never grows the departures: every subscriber's room there was made when it
  ///   joined ([`room`](Self::room)). The list without them is built in room the size of the
  ///   present one ([`remaining`]), so no size that it asks for can overflow. An allocation that
  ///   fails aborts the process: it does not unwind.
  /// - **No send waits on it for longer than this hold.** A send that reads [`WITHDRAWN`] takes
  ///   the present set under the lock, which it gets once this hold ends. Every hold that
  ///   withdraws the version installs a list before it lets the lock go, and runs no user code
  ///   and waits for nothing in between, so no holder of the lock finds [`WITHDRAWN`] there.
  #[inline]
  fn withdraw(&self, shared: &Shared<T, L, Y>) {
    shared.version.store(WITHDRAWN, Ordering::SeqCst);
  }

  /// Makes room in the departures for one more subscriber's departure, beside the room of every
  /// subscriber in the list and of every departure not taken yet. False where it cannot be made,
  /// and then nothing is changed. A join makes it before it adds its subscriber.
  ///
  /// So the queue always has room for the departure of each subscriber in the list: a departure
  /// moves one from the list to the queue, and a leave or a take only frees room. A hold that
  /// marks subscribers, after it has withdrawn the set's version, then pushes with no growth, and
  /// cannot unwind there ([`withdraw`](Self::withdraw)). Each subscriber it marks is in the list,
  /// since a mark is made once, and one that has left is never marked.
  fn room(&mut self, shared: &Shared<T, L, Y>) -> bool {
    #[cfg(all(test, not(loom)))]
    if shared.no_room.load(Ordering::SeqCst) {
      return false;
    }
    #[cfg(not(all(test, not(loom))))]
    let _ = shared;
    self.departed.try_reserve(self.list.len() + 1).is_ok()
  }

  /// Takes the subscriber `id` out, where it is one: the version withdrawn, and then its mark. The
  /// caller sheds it in the same hold, which installs the list without it. Answers whether it was
  /// a subscriber: where it was none, nothing is changed.
  fn take_out(&self, shared: &Shared<T, L, Y>, id: SubscriberId) -> bool {
    let Some(entry) = self.list.iter().find(|entry| entry.id == id) else {
      return false;
    };
    self.withdraw(shared);
    entry.left.store(true, Ordering::SeqCst);
    true
  }

  /// Records the departure of `entry`, where it has not left yet: its id among the departures,
  /// which only the lock reads; the version withdrawn; their count; and its mark. Answers whether
  /// THIS call marked it: many sends may find one dead subscriber, and its departure is recorded
  /// once. The caller sheds it in the same hold, which installs the list without it. Its push
  /// never grows the departures: the subscriber's room was made when it joined
  /// ([`room`](Self::room)).
  fn mark(&mut self, shared: &Shared<T, L, Y>, entry: &Subscriber<T, L, Y>) -> bool {
    if entry.left.load(Ordering::SeqCst) {
      return false;
    }
    #[cfg(all(test, not(loom)))]
    if self.departed.len() == self.departed.capacity()
      && shared.version.load(Ordering::SeqCst) == WITHDRAWN
    {
      shared.grown_withdrawn.fetch_add(1, Ordering::SeqCst);
    }
    self.departed.push_back(entry.id);
    self.withdraw(shared);
    // `SeqCst`, as every step of the count, which answers `take_departed`'s `None`. The count
    // rises before the mark is set, and the caller sheds the subscriber after both, in the same
    // hold. A send reads the mark beside its push with no lock, so a send that passes this
    // subscriber over reads a mark that `S` places after the count's rise: the call that follows
    // its answer reads the departure counted. Set first, the mark could be read while the count
    // was still zero, and a `take_departed` after that send answer `None`. The lock keeps these
    // steps one hold, so the departure is still recorded once.
    shared.recorded.fetch_add(1, Ordering::SeqCst);
    entry.left.store(true, Ordering::SeqCst);
    true
  }
}

impl<T, L: Lane, Y: Policy<L>> Shared<T, L, Y> {
  fn new() -> Self {
    let list: List<T, L, Y> = sync::arc_slice(Vec::new());
    let version = AtomicUsize::new(version_of(&list));
    Self {
      subscribers: Mutex::new(Subscribers {
        list,
        departed: VecDeque::new(),
        waiting: Waiters::new(),
      }),
      version,
      recorded: AtomicUsize::new(0),
      #[cfg(all(test, not(loom)))]
      reconciles: AtomicUsize::new(0),
      #[cfg(all(test, not(loom)))]
      grown_withdrawn: AtomicUsize::new(0),
      #[cfg(all(test, not(loom)))]
      no_room: AtomicBool::new(false),
      #[cfg(all(test, not(loom)))]
      after_a_take: Mutex::new(None),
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

  /// What a change of the set does once its lock is let go: the sends it notified are woken, each
  /// under its own catch; the old list is dropped, which may drop a subscriber's sender; and the
  /// first waker's panic is raised again.
  fn changed(&self, old: List<T, L, Y>) {
    let mut wakes = Wakes::new();
    self.dispatch(&mut wakes);
    drop(old);
    wakes.finish();
  }

  /// Wakes the sends that a change of the set notified, [`CHUNK`] at a time: each chunk is taken
  /// out under the lock, into a buffer on the stack, and woken after it.
  ///
  /// **It takes out at most as many wakes as its first look finds owed,** under the lock that
  /// takes its first chunk, so it ends however many changes follow. A wake it takes may be one
  /// that a later change notified, since another dispatch may have taken some of those it
  /// counted: any dispatch may deliver any wake owed in the list, after its own change. No wake is
  /// left owed with no dispatch to deliver it. Every change notifies the sends that wait under its
  /// lock, and dispatches right after it, so its first look counts each wake of its notice that is
  /// still owed then, neither taken out by another dispatch nor taken off by its send, polled
  /// first. So at every instant the wakes owed number no more than what the dispatches under way
  /// may still take, by their counts, and the wakes of changes that have not looked yet; a
  /// dispatch ends short of its count only where it finds none left. And no change waits on the
  /// others: a dispatch with no count could go on for as long as changes came, and sends waited
  /// again, while its own caller waited for it.
  fn dispatch(&self, wakes: &mut Wakes) {
    // What is left of the count that the first look made.
    let mut left = None;
    loop {
      let mut chunk: [Option<Waker>; CHUNK] = [const { None }; CHUNK];
      counters::hit(Event::BroadcastLock);
      let taken = {
        let mut subscribers = lock(&self.subscribers);
        let asked = (*left.get_or_insert_with(|| subscribers.waiting.owed())).min(CHUNK);
        subscribers.waiting.take_owed(&mut chunk[..asked])
      };
      for waker in chunk.iter_mut().take(taken) {
        wakes.wake(waker.take());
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
}

impl<T, L: Lane, Y: Policy<L>> Broadcast<T, L, Y> {
  /// A broadcast with no subscriber yet.
  #[inline]
  pub fn new() -> Self {
    Self {
      shared: Arc::new(Shared::new()),
    }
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
  ///   not there. Nothing of the broadcast is changed. The panic is raised once the lock is let go,
  ///   and the sender given is let go first: where it was the last sender of its channel, that
  ///   channel is closed.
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
    let outcome = {
      counters::hit(Event::BroadcastLock);
      let mut subscribers = lock(&shared.subscribers);
      let present = subscribers
        .list
        .iter()
        .find(|entry| entry.sender.same_channel(&sender))
        .map(|entry| entry.id);
      match present {
        // A refusal changes nothing. The sender is handed back once the lock is let go.
        Some(id) => Ok((Err(AlreadySubscribed::new(id, sender)), None)),
        // No room for its departure: nothing of the broadcast is changed. The sender is given back
        // to be let go, and the panic waits for the lock to be let go.
        None if !subscribers.room(shared) => Err(sender),
        None => {
          let entry = Arc::new(Subscriber {
            id: fresh,
            sender,
            left: AtomicBool::new(false),
          });
          let next = joined(&subscribers.list, entry);
          Ok((Ok(fresh), Some(subscribers.install(shared, next))))
        }
      }
    };
    let (answer, old) = match outcome {
      Ok(outcome) => outcome,
      Err(sender) => {
        drop(sender);
        panic!("a broadcast has no room for one more subscriber's departure");
      }
    };
    if let Some(old) = old {
      shared.changed(old);
    }
    answer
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
  /// from the list of waiting sends, right after its lock. With none of these under way, the
  /// sender is gone when `unsubscribe` returns. Where it was the channel's last sender, the
  /// channel closes then.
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
    let old = {
      counters::hit(Event::BroadcastLock);
      let mut subscribers = lock(&shared.subscribers);
      if !subscribers.take_out(shared, id) {
        return false;
      }
      subscribers.shed(shared)
    };
    shared.changed(old);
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
    counters::hit(Event::BroadcastLock);
    lock(&self.shared.subscribers).list.len()
  }

  /// Takes the oldest departure that nobody has taken yet: the id of a subscriber that left
  /// because a send found its channel closed. `None` where there is none, which one load tells,
  /// with no lock: calling it after every send costs that load.
  ///
  /// The subscriber has left by then, as after an [`unsubscribe`](Self::unsubscribe): a departure
  /// takes it out of the present set. A send that began before the departure, and is not granted
  /// yet, lets go of the subscriber, its unit there and the snapshot that holds its sender of the
  /// channel, when it next sees the change, and may go on waiting at another subscriber after
  /// that. A permit granted before the departure holds them until it is sent or dropped. An
  /// `unsubscribe` is not recorded here: the caller did it.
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
    if shared.recorded.load(Ordering::SeqCst) == 0 {
      return None;
    }
    counters::hit(Event::BroadcastLock);
    let mut subscribers = lock(&shared.subscribers);
    let id = subscribers.departed.pop_front()?;
    // `SeqCst`, as every step of the count.
    shared.recorded.fetch_sub(1, Ordering::SeqCst);
    Some(id)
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
    record.try_now()?;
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
  /// send that is woken must be polled, or dropped: until then it keeps the room it holds, and a
  /// grant that is its own. Where a waker that a poll runs panics, against its contract, the panic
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
      _borrow: PhantomData,
    }
  }
}

/// The tests' doors.
#[cfg(test)]
impl<T, L: Lane, Y: Policy<L>> Broadcast<T, L, Y> {
  /// The ids of the present subscribers, in the list's order: the order a send reserves in.
  pub(crate) fn order(&self) -> Vec<SubscriberId> {
    counters::hit(Event::BroadcastLock);
    let list = lock(&self.shared.subscribers).list.clone();
    list.iter().map(|entry| entry.id).collect()
  }

  /// The places taken in the list of waiting sends: those in line, and those a change notified
  /// whose sends have not given them back yet.
  pub(crate) fn waiting(&self) -> usize {
    counters::hit(Event::BroadcastLock);
    let subscribers = lock(&self.shared.subscribers);
    subscribers.waiting.queued() + subscribers.waiting.notified()
  }

  /// Whether the fan-out's lock is free at this instant: a lock that a panic poisoned, and that
  /// nobody holds, reads free.
  pub(crate) fn lock_is_free(&self) -> bool {
    sync::try_lock(&self.shared.subscribers).is_some()
  }

  /// Puts a place for each of `wakers` in the list of waiting sends, as a send that waits puts
  /// its own, with no send behind it: its key is let go, and the place stays until the fan-out
  /// goes.
  pub(crate) fn listen_by_hand(&self, wakers: Vec<Waker>) {
    counters::hit(Event::BroadcastLock);
    let mut subscribers = lock(&self.shared.subscribers);
    for waker in wakers {
      subscribers.waiting.make_room();
      subscribers.waiting.insert(waker, ());
    }
  }

  /// Notifies every place in line in the list of waiting sends, as a change does, and dispatches
  /// nothing: a change whose dispatch has not come yet. The wakes stay owed until a dispatch takes
  /// them out.
  pub(crate) fn notify_by_hand(&self) {
    counters::hit(Event::BroadcastLock);
    lock(&self.shared.subscribers).waiting.notify_all();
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
    let shared = &*self.shared;
    counters::hit(Event::BroadcastLock);
    let mut subscribers = lock(&shared.subscribers);
    let entry = subscribers
      .list
      .iter()
      .find(|entry| entry.id == id)
      .cloned()?;
    subscribers.mark(shared, &entry);
    let during = std::panic::catch_unwind(core::panic::AssertUnwindSafe(during));
    let answer = self.end_by_hand(subscribers, during);
    // The entry, after the lock.
    drop(entry);
    Some(answer)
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
    let shared = &*self.shared;
    counters::hit(Event::BroadcastLock);
    let subscribers = lock(&shared.subscribers);
    if !subscribers.take_out(shared, id) {
      return None;
    }
    let during = std::panic::catch_unwind(core::panic::AssertUnwindSafe(during));
    Some(self.end_by_hand(subscribers, during))
  }

  /// The end of a change by hand, whose hold is `subscribers`: the list without the subscribers
  /// that left, installed in that hold; the change's step, after the lock; and then what ran
  /// inside the hold, answered, or its panic raised again.
  #[cfg(not(loom))]
  fn end_by_hand<R>(
    &self,
    mut subscribers: sync::MutexGuard<'_, Subscribers<T, L, Y>>,
    during: std::thread::Result<R>,
  ) -> R {
    let old = subscribers.shed(&self.shared);
    drop(subscribers);
    self.shared.changed(old);
    match during {
      Ok(answer) => answer,
      Err(panic) => std::panic::resume_unwind(panic),
    }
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

  /// Sets `hook` to run once, in this broadcast's next walk of a reserve that never waits, right
  /// after that walk takes a unit in a subscriber, with no lock held.
  #[cfg(all(not(loom), feature = "futures-sink"))]
  pub(crate) fn after_a_take(&self, hook: impl FnOnce() + Send + 'static) {
    *lock(&self.shared.after_a_take) = Some(Box::new(hook));
  }
}

impl<T, L: Lane, Y: Policy<L>> Default for Broadcast<T, L, Y> {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

/// Another handle on the same subscribers.
impl<T, L: Lane, Y: Policy<L>> Clone for Broadcast<T, L, Y> {
  #[inline]
  fn clone(&self) -> Self {
    Self {
      shared: self.shared.clone(),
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
/// It owns a count of the fan-out's shared state, so that a permit borrows nothing.
struct Record<T, L: Lane, Y: Policy<L>> {
  shared: Arc<Shared<T, L, Y>>,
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

impl<T, L: Lane, Y: Policy<L>> Record<T, L, Y> {
  /// A send that has not begun: it holds nothing, and has no snapshot.
  #[inline]
  fn new(shared: Arc<Shared<T, L, Y>>, index: usize, lane: L) -> Self {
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
  fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), NoSubscribers>> {
    loop {
      // The send begins here, or the set changed since its snapshot was taken.
      if !self.taken_at(self.shared.version.load(Ordering::SeqCst)) {
        self.reconcile(false);
        continue;
      }
      let list = entries(&self.snapshot);
      if list.is_empty() {
        return Poll::Ready(Err(NoSubscribers::new()));
      }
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
        // The channel's own door answered it: the subscriber leaves, and the send goes on.
        Found::Closed => self.reconcile(true),
        Found::Waiting => {
          if self.listen(cx.waker()) {
            return Poll::Pending;
          }
        }
      }
    }
  }

  /// The walk of a reserve that never waits. It is never in the list of waiting sends. Refused,
  /// it leaves what it took in the record, whose drop gives it back.
  ///
  /// **`Full` is answered only of a channel that was a subscriber when it was read full.** The
  /// lane is read after the version, with no lock: a channel can leave the set in between, and
  /// be filled only then. So the version is read again after the lane, and where it has moved,
  /// the send takes the new set and walks again. A change that takes the channel out withdraws
  /// the version before its mark can be read ([`Subscribers::withdraw`]): a lane read full after
  /// anything that the mark let happen, such as a fill that came after a commit passed the
  /// channel over and answered, is followed by a read of the version that finds it moved.
  fn try_now(&mut self) -> Result<(), TryReserveError> {
    'walk: loop {
      if !self.taken_at(self.shared.version.load(Ordering::SeqCst)) {
        self.reconcile(false);
        continue;
      }
      let list = entries(&self.snapshot);
      if list.is_empty() {
        return Err(TryReserveError::NoSubscribers);
      }
      let closed = loop {
        let Some(entry) = list.get(self.held) else {
          break false;
        };
        match entry.sender.shared().lane_at(self.index).try_reserve() {
          Ok(()) => self.held += 1,
          Err(error::TryReserveError::Full) => {
            if self.taken_at(self.shared.version.load(Ordering::SeqCst)) {
              return Err(TryReserveError::Full);
            }
            continue 'walk;
          }
          Err(error::TryReserveError::Closed) => break true,
        }
        // Only a take comes here, counted in the record already.
        #[cfg(all(test, not(loom)))]
        self.shared.run_after_a_take();
      };
      if closed {
        self.reconcile(true);
      } else if self.granted() {
        return Ok(());
      }
    }
  }

  /// The grant: the poll's last read of the version. Where it is still the snapshot's, the send's
  /// subscribers are fixed, and the record is a permit: a subscriber that joins later is not one
  /// of them, and none of them has left, since a change that takes one out withdraws the version
  /// before its mark can be read ([`Subscribers::withdraw`]). A send in the list of waiting sends
  /// leaves the list in the hold of the lock that reads the version.
  fn granted(&mut self) -> bool {
    let Some(list) = &self.snapshot else {
      return false;
    };
    let version = version_of(list);
    let Some(key) = self.listed.take() else {
      return self.shared.version.load(Ordering::SeqCst) == version;
    };
    let (current, stored) = {
      counters::hit(Event::BroadcastLock);
      let mut subscribers = lock(&self.shared.subscribers);
      let current = self.shared.version.load(Ordering::SeqCst);
      let (_, stored) = subscribers.waiting.remove(key);
      (current, stored)
    };
    // The waker its place held is the send's own: dropped after the lock, under a catch.
    let mut wakes = Wakes::new();
    wakes.discard(stored);
    wakes.finish();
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
    let mut wakes = Wakes::new();
    // A clone is user code, so it is made with the lock let go. A send that is not in the list
    // stores one whatever it finds, and makes it before it takes the lock.
    let mut fresh = if self.listed.is_none() {
      Some(waker.clone())
    } else {
      None
    };
    let sleeps = loop {
      {
        counters::hit(Event::BroadcastLock);
        let mut subscribers = lock(&shared.subscribers);
        if shared.version.load(Ordering::SeqCst) != version {
          break false;
        }
        if let Some(key) = &self.listed {
          if subscribers.waiting.will_wake(key, waker) {
            break true;
          }
          if let Some(new) = fresh.take() {
            let replaced = subscribers.waiting.set_waker(key, new);
            drop(subscribers);
            wakes.discard(replaced);
            break true;
          }
        } else if fresh.is_some() {
          // Room first, with the clone still in `fresh`: should the room panic, the clone is
          // dropped after the lock, not under it.
          subscribers.waiting.make_room();
          if let Some(new) = fresh.take() {
            self.listed = Some(subscribers.waiting.insert(new, ()));
            break true;
          }
        }
      }
      // The waker changed: its clone is made with the lock let go, and the version read again
      // after it.
      fresh = Some(waker.clone());
    };
    wakes.discard(fresh);
    wakes.finish();
    sleeps
  }

  /// One step: the send takes the present set as its own. With `departed`, the entry the walk
  /// stands at answered that its lane is closed, and its departure is marked in the same hold of
  /// the lock.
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
  fn reconcile(&mut self, departed: bool) {
    let shared = &*self.shared;
    let index = self.index;
    let (from, held) = (self.from, self.held);

    // State, under the lock: the send leaves the list of waiting sends; the mark, where there is
    // one, with the list made without the subscriber; and the present list, whose address is
    // the version in this hold.
    let (present, stored, replaced) = {
      #[cfg(all(test, not(loom)))]
      shared.reconciles.fetch_add(1, Ordering::SeqCst);
      counters::hit(Event::BroadcastLock);
      let mut subscribers = lock(&shared.subscribers);
      let stored = match self.listed.take() {
        Some(key) => subscribers.waiting.remove(key).1,
        None => None,
      };
      let departing = if departed {
        entries(&self.snapshot).get(held)
      } else {
        None
      };
      let marked = departing.is_some_and(|entry| subscribers.mark(shared, entry));
      let replaced = if marked {
        Some(subscribers.shed(shared))
      } else {
        None
      };
      (subscribers.list.clone(), stored, replaced)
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
    // units were granted to; then the wakers the send lets go of, dropped.
    let mut wakes = Wakes::new();
    if replaced.is_some() {
      shared.dispatch(&mut wakes);
    }
    staged.wake_into(&mut wakes);
    wakes.discard(left);
    wakes.discard(stored);
    // The old snapshot, and the list the mark replaced: either may drop the fan-out's sender of
    // a channel that has left, and so close that channel.
    drop(old);
    drop(replaced);
    wakes.finish();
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
    for (at, (entry, slot)) in paired(list, slots).enumerate() {
      slot.passed = entry.left.load(Ordering::SeqCst);
      if !slot.passed {
        last = Some(at);
      }
    }
    slots.last = last;
    for (at, slot) in slots.iter_mut().enumerate() {
      if !slot.passed && Some(at) != last {
        slot.item = Some(item.clone());
      }
    }
    for (entry, slot) in paired(list, slots) {
      if !slot.passed {
        slot.stamp = entry.sender.shared().stamp(self.index);
      }
    }
  }

  /// The rest of a commit, once every copy and every stamp is in its slot: the pushes, the marks
  /// of the subscribers that refused, and the step afterwards. It consumes the record from the
  /// front, one unit for each subscriber, and is the record's end.
  fn settle(mut self, mut slots: Slots<T, Y::Stamp>) -> Result<(), SendError<T>> {
    let index = self.index;
    let mut staged = Staged::new();
    let mut landed = false;
    let mut refused = false;

    // The pushes, in the list's order: no user code, no lock held across a push, and no wait for
    // room.
    for (at, (entry, slot)) in paired(entries(&self.snapshot), &mut slots).enumerate() {
      // The record lets go of this one unit. From here it is the push's, or it goes back below:
      // a unit never has two owners, and never none.
      self.from = at + 1;
      let channel = entry.sender.shared();
      // The mark is read again, beside the push. A subscriber that the prepare passed over is
      // passed over here, and so is one that left while the caller's code ran; a copy it has
      // stays in its slot.
      let copy = if slot.passed || entry.left.load(Ordering::SeqCst) {
        None
      } else {
        slot.item.take()
      };
      let Some(copy) = copy else {
        channel.lane_at(index).release_into(&mut staged);
        continue;
      };
      let (pushed, Settled { waker, shut }) = channel.land(index, copy, slot.stamp);
      staged.keep(waker);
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
    }

    // The subscribers that refused have departed. One hold of the lock marks them all and makes
    // the one list without them, after the last push: no push waits behind this lock.
    let replaced = if refused {
      let shared = &*self.shared;
      counters::hit(Event::BroadcastLock);
      let mut subscribers = lock(&shared.subscribers);
      let mut marked = false;
      for (entry, slot) in paired(entries(&self.snapshot), &mut slots) {
        if slot.refused {
          marked |= subscribers.mark(shared, entry);
        }
      }
      if marked {
        Some(subscribers.shed(shared))
      } else {
        None
      }
    } else {
      None
    };

    // Afterwards, every state change is made, and the caller's code runs again. The wakers
    // first, each under its own catch: what the marks left owed to the sends that wait, right
    // after their lock; then the receives the landings notified, and the reserves the units
    // given back were granted to; then what each shut lane left owed, to the channel that shut
    // it.
    let mut wakes = Wakes::new();
    if replaced.is_some() {
      self.shared.dispatch(&mut wakes);
    }
    staged.wake_into(&mut wakes);
    for (entry, slot) in paired(entries(&self.snapshot), &mut slots) {
      if let Some(shut) = slot.shut.take() {
        entry.sender.shared().dispatch_lane(shut, &mut wakes);
      }
    }
    // Where no push landed, the original is still the commit's: in the slot of the last
    // subscriber that had not left at the prepare, or its own where every one had left. It is the
    // answer, and never a copy.
    let original = if landed { None } else { slots.original() };
    // The copies that were not delivered are dropped as a `Vec` drops its items, under no catch:
    // every waker has run, and no waker's panic is raised yet.
    drop(slots);
    // The record, which holds no unit now, with its snapshot; and the list the marks replaced.
    drop(self);
    drop(replaced);
    wakes.finish();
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
impl<T, L: Lane, Y: Policy<L>> Drop for Record<T, L, Y> {
  fn drop(&mut self) {
    let Some(list) = self.snapshot.take() else {
      // The send never began: it holds nothing.
      return;
    };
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
        counters::hit(Event::BroadcastLock);
        let (_, stored) = lock(&self.shared.subscribers).waiting.remove(key);
        stored
      }
      None => None,
    };

    let mut wakes = Wakes::new();
    staged.wake_into(&mut wakes);
    wakes.discard(left);
    wakes.discard(stored);
    // The snapshot: it may drop the fan-out's sender of a channel that has left, and so close
    // that channel.
    drop(list);
    wakes.finish();
  }
}

/// What a commit keeps for ONE subscriber, from its prepare to its last step: the subscriber's
/// copy, its stamp, and what its push left owed.
///
/// They sit together so that each meets only the channel it belongs to. A stamp is pushed into
/// the channel whose policy made it: a lane that takes stamps, handed none, would panic in the
/// middle of the commit. And what a shut lane left owed is dispatched by the channel that shut
/// the lane: dispatched by another, it would leave that lane's reserves asleep for good. Every
/// walk of a commit takes a subscriber with this slot of its own, from [`paired`].
struct Slot<T, S> {
  /// The subscriber's copy, or the original: here until its push takes it, and here again where
  /// the push handed it back. A copy still here once the commit's wakers have run was not
  /// delivered, and is dropped.
  item: Option<T>,
  /// The stamp read from the subscriber's policy, where its lane takes stamps.
  stamp: Option<S>,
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
  /// heap.
  fn new(subscribers: usize) -> Self {
    Self {
      inline: core::array::from_fn(|_| Slot::new()),
      more: (SLOTS_INLINE..subscribers).map(|_| Slot::new()).collect(),
      len: subscribers,
      last: None,
      own: None,
    }
  }

  /// Every slot, in the order of the subscribers.
  fn iter_mut(&mut self) -> impl Iterator<Item = &mut Slot<T, S>> {
    self
      .inline
      .iter_mut()
      .take(self.len)
      .chain(self.more.iter_mut())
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

/// A subscriber of a commit, with its own slot.
type Paired<'a, T, L, Y> = (&'a Entry<T, L, Y>, &'a mut Slot<T, <Y as Policy<L>>::Stamp>);

/// The one pairing of a commit's subscribers with their slots, in the snapshot's order. Each walk
/// of a commit takes it: the stamps, the pushes, the marks and the dispatches. No walk reads a
/// slot by a number of its own, so a stamp, a copy and what a shut lane left owed meet only the
/// channel they came from.
fn paired<'a, T, L: Lane, Y: Policy<L>>(
  list: &'a [Entry<T, L, Y>],
  slots: &'a mut Slots<T, Y::Stamp>,
) -> impl Iterator<Item = Paired<'a, T, L, Y>> {
  list.iter().zip(slots.iter_mut())
}

/// The poll of a reserve, for the future and for the owned form alike: both are one record.
fn poll_record<T, L: Lane, Y: Policy<L>>(
  place: &mut Option<Record<T, L, Y>>,
  cx: &mut Context<'_>,
) -> Poll<Result<Permit<T, L, Y>, NoSubscribers>> {
  // Polled after it has answered: the future's contract leaves this open, and it never wakes.
  let Some(record) = place.as_mut() else {
    return Poll::Pending;
  };
  // The record stays in its place while it is polled: where a poll unwinds, out of a waker, the
  // record is still the future's, and the future's drop gives back what it holds.
  let verdict = match record.poll(cx) {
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
  record: Option<Record<T, L, Y>>,
  /// The future borrows its broadcast, as a channel's reserve borrows its sender, though the
  /// record owns what it needs: a form that truly borrows can then come later, and break nobody.
  _borrow: PhantomData<&'a Broadcast<T, L, Y>>,
}

/// No field is pinned.
impl<T, L: Lane, Y: Policy<L>> Unpin for Reserve<'_, T, L, Y> {}

impl<T, L: Lane, Y: Policy<L>> Future for Reserve<'_, T, L, Y> {
  type Output = Result<Permit<T, L, Y>, NoSubscribers>;

  #[inline]
  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    poll_record(&mut self.get_mut().record, cx)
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
  record: Option<Record<T, L, Y>>,
}

#[cfg_attr(not(any(test, feature = "futures-sink")), allow(dead_code))]
impl<T, L: Lane, Y: Policy<L>> OwnedReserve<T, L, Y> {
  /// A reserve of `broadcast` for the lane at `index`, as a door resolved it.
  pub(crate) fn new(broadcast: &Broadcast<T, L, Y>, index: usize, lane: L) -> Self {
    Self {
      record: Some(Record::new(broadcast.shared.clone(), index, lane)),
    }
  }

  /// The reserve's poll, as [`Reserve`]'s: after it has answered, it answers `Pending`.
  pub(crate) fn poll(
    &mut self,
    cx: &mut Context<'_>,
  ) -> Poll<Result<Permit<T, L, Y>, NoSubscribers>> {
    poll_record(&mut self.record, cx)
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
  record: Record<T, L, Y>,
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
  /// and its policy is asked for no stamp. Neither must block on anyone who waits for that room. Every copy and every stamp is made before the item is committed anywhere.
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
    // The slots are declared first, and the record moves into a local after them. The locals
    // drop in reverse, and the parameters after every local. So where the prepare unwinds, out
    // of the item's `Clone` or a policy's `stamp`, the record goes first: every unit goes back,
    // and the reserves they are granted to are woken. Then the copies made so far are dropped,
    // and the item after them.
    let mut slots: Slots<T, Y::Stamp> = Slots::new(entries(&self.record.snapshot).len());
    let record = self.record;
    record.prepare(&item, &mut slots);
    // The prepare is over: from here to the last push, nothing of the caller's runs.
    slots.hold(item);
    record.settle(slots)
  }
}

impl<T, L: Lane, Y: Policy<L>> fmt::Debug for Permit<T, L, Y> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("Permit")
      .field("lane", &self.record.lane)
      .finish_non_exhaustive()
  }
}
