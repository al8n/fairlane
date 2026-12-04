//! The fan-out's shared state and its one lock: the subscribers, and every change of the set.
//!
//! - **The list is exactly the present subscribers,** in the order of their channels' addresses,
//!   and a list is never changed: a `subscribe` and an `unsubscribe` each make a new one. The
//!   check, the new list, the move of the version and the notice to the sends that wait share one
//!   hold of the lock, so no list is installed that was built from a stale one.
//! - **An entry is shared** by every list that holds its subscriber, and owns the fan-out's one
//!   sender of that channel: a subscriber counts as one sender of its channel. It leaves once: its
//!   mark is set under the lock, in the hold that makes the list without it, and never changes
//!   again.
//! - **Under the lock** no user code runs, no other lock is taken, and nothing waits: of a channel,
//!   only its address is read there. A waker is woken, and a list, an entry or a sender dropped,
//!   after the lock is let go: a sender's drop may close a channel, and run that close's wakers.
//!   And fairlane raises no panic there that can be reached, since a panic hook is the caller's
//!   code too, and runs before the unwind lets the lock go.
//! - **A change's wakes run right after its lock,** each under its own catch. Then what the change
//!   let go of is dropped, and then the first waker's panic is raised again.

use core::{fmt, mem, task::Waker};

use super::AlreadySubscribed;
use crate::{
  lane::{Lane, Single},
  policy::{DefaultPolicy, Policy},
  sender::Sender,
  sync::{self, Arc, AtomicBool, AtomicU64, AtomicUsize, Mutex, Ordering, lock},
  waiters::Waiters,
  wake::Wakes,
};

/// How many owed wakers a change's dispatch takes out under the lock at a time.
const CHUNK: usize = 32;

/// The name a subscriber has in the broadcast it joined, answered by
/// [`subscribe`](Broadcast::subscribe). It is opaque, and no two subscriptions of the process
/// share one: the id of a subscriber that has left, or of another broadcast, names nobody.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SubscriberId(u64);

/// A fresh id. One counter serves every broadcast of the process, so an id of one broadcast is no
/// subscriber of another. A plain std atomic: it is part of no model.
fn next_id() -> SubscriberId {
  static NEXT: core::sync::atomic::AtomicU64 = core::sync::atomic::AtomicU64::new(0);
  SubscriberId(NEXT.fetch_add(1, core::sync::atomic::Ordering::Relaxed))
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
/// - a subscriber whose channel closes leaves. An item on its way still reaches every other
///   subscriber.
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
/// # Its end
///
/// A broadcast has no `close`, and no closed state of its own. Its clones share its subscribers:
/// each is another producer's handle. Once the last handle is gone, the broadcast's senders are
/// dropped, and each subscriber's channel closes where that was its last sender: its receivers
/// read what is queued, and then `Ended`.
///
/// ```
/// use core::num::NonZeroUsize;
///
/// use fairlane::Broadcast;
///
/// let broadcast = Broadcast::<u32>::new();
/// let (tx, rx) = fairlane::bounded::<u32>(NonZeroUsize::MIN)?;
/// let id = broadcast.subscribe(tx).expect("the channel is no subscriber yet");
/// assert_eq!(broadcast.subscriber_count(), 1);
/// assert!(broadcast.unsubscribe(id));
/// // The broadcast held the channel's last sender.
/// assert!(rx.is_closed());
/// # Ok::<(), fairlane::Malformed>(())
/// ```
pub struct Broadcast<T, L: Lane = Single, Y: Policy<L> = DefaultPolicy<L>> {
  shared: Arc<Shared<T, L, Y>>,
}

/// The present subscribers, in the order of their channels' addresses.
type List<T, L, Y> = Arc<[Arc<Subscriber<T, L, Y>>]>;

/// What a broadcast's handles share.
struct Shared<T, L: Lane, Y: Policy<L>> {
  /// The fan-out's one lock.
  subscribers: Mutex<Subscribers<T, L, Y>>,
  /// Moved under the lock whenever the list is replaced, and read without it.
  version: AtomicU64,
  /// The present subscribers: `subscriber_count`.
  count: AtomicUsize,
}

/// What the lock guards.
struct Subscribers<T, L: Lane, Y: Policy<L>> {
  list: List<T, L, Y>,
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
  /// without it.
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

/// `list` with `entry` at its address's place: built by one insertion, so nothing is sorted.
fn joined<T, L: Lane, Y: Policy<L>>(
  list: &[Arc<Subscriber<T, L, Y>>],
  entry: Arc<Subscriber<T, L, Y>>,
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
fn remaining<T, L: Lane, Y: Policy<L>>(list: &[Arc<Subscriber<T, L, Y>>]) -> List<T, L, Y> {
  sync::arc_slice(
    list
      .iter()
      .filter(|entry| !entry.left.load(Ordering::SeqCst))
      .cloned()
      .collect(),
  )
}

impl<T, L: Lane, Y: Policy<L>> Subscribers<T, L, Y> {
  /// Installs `next` as the list, moves the version and notifies every send that waits: the last
  /// steps of a change, in the hold of the lock that checked it and built `next`. Answers the old
  /// list, for the caller to drop once the lock is let go.
  fn install(&mut self, shared: &Shared<T, L, Y>, next: List<T, L, Y>) -> List<T, L, Y> {
    let old = mem::replace(&mut self.list, next);
    shared.version.fetch_add(1, Ordering::SeqCst);
    self.waiting.notify_all();
    old
  }
}

impl<T, L: Lane, Y: Policy<L>> Shared<T, L, Y> {
  fn new() -> Self {
    Self {
      subscribers: Mutex::new(Subscribers {
        list: sync::arc_slice(Vec::new()),
        waiting: Waiters::new(),
      }),
      version: AtomicU64::new(0),
      count: AtomicUsize::new(0),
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
  fn dispatch(&self, wakes: &mut Wakes) {
    loop {
      let mut chunk: [Option<Waker>; CHUNK] = [const { None }; CHUNK];
      let taken = lock(&self.subscribers).waiting.take_owed(&mut chunk);
      for waker in chunk.iter_mut().take(taken) {
        wakes.wake(waker.take());
      }
      if taken < CHUNK {
        return;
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
  /// The subscriber starts at "now": nothing sent earlier is replayed. A sender of a channel that
  /// is closed already is accepted. A channel that left may subscribe again, and is then a new
  /// subscriber, under a new id.
  ///
  /// # Errors
  ///
  /// [`AlreadySubscribed`] where the channel is a subscriber already, whichever of its senders is
  /// given: it carries the id the channel has, and hands the sender back. Nothing is changed.
  pub fn subscribe(
    &self,
    sender: Sender<T, L, Y>,
  ) -> Result<SubscriberId, AlreadySubscribed<T, L, Y>> {
    let shared = &*self.shared;
    let (answer, old) = {
      let mut subscribers = lock(&shared.subscribers);
      let present = subscribers
        .list
        .iter()
        .find(|entry| entry.sender.same_channel(&sender))
        .map(|entry| entry.id);
      match present {
        // A refusal changes nothing. The sender is handed back once the lock is let go.
        Some(id) => (Err(AlreadySubscribed::new(id, sender)), None),
        None => {
          let id = next_id();
          let entry = Arc::new(Subscriber {
            id,
            sender,
            left: AtomicBool::new(false),
          });
          let next = joined(&subscribers.list, entry);
          shared.count.fetch_add(1, Ordering::Relaxed);
          (Ok(id), Some(subscribers.install(shared, next)))
        }
      }
    };
    if let Some(old) = old {
      shared.changed(old);
    }
    answer
  }

  /// Takes the subscriber `id` out. True where it was a subscriber: an id that left before, or an
  /// id of another broadcast, names nobody, and changes nothing.
  ///
  /// The broadcast lets go of its sender of that channel. Where it was the channel's last sender,
  /// the channel closes.
  pub fn unsubscribe(&self, id: SubscriberId) -> bool {
    let shared = &*self.shared;
    let old = {
      let mut subscribers = lock(&shared.subscribers);
      let Some(entry) = subscribers.list.iter().find(|entry| entry.id == id) else {
        return false;
      };
      entry.left.store(true, Ordering::SeqCst);
      shared.count.fetch_sub(1, Ordering::Relaxed);
      let next = remaining(&subscribers.list);
      subscribers.install(shared, next)
    };
    shared.changed(old);
    true
  }

  /// The present subscribers, read once: true at one instant during the call, and no more.
  #[inline]
  pub fn subscriber_count(&self) -> usize {
    self.shared.count.load(Ordering::Relaxed)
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
