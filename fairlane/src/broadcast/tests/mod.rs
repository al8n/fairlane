//! Laws of the fan-out, over its own doors: `try_reserve`, `reserve` polled by hand, and the
//! permit's `send`. A law names a subscriber by its place in the fan-out's order, the order a
//! send reserves in, read through `order()`.

use core::{
  cell::RefCell,
  num::NonZeroUsize,
  panic::AssertUnwindSafe,
  task::{Context, Poll},
};
use std::{
  collections::VecDeque,
  panic::catch_unwind,
  sync::{
    Arc as StdArc, Mutex as StdMutex,
    atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
  },
};

use super::{
  NoSubscribers, SendError, SubscriberId, TryReserveError,
  shared::{OwnedReserve, kept, take_id},
};
use crate::{
  Broadcast, Closed, DefaultPolicy, Ended, LaneOptions, LaneView, Options, Policy, Receiver,
  Sender, Single, Strict, bounded, channel_with,
  lane::Lane,
  testing::{Faults, Probe, Three, poll_with},
};

#[cfg(not(loom))]
use crate::testing::Disarm;

mod departures;
mod differential;
mod doors;
#[cfg(not(loom))]
mod paused;

fn cap(n: usize) -> NonZeroUsize {
  NonZeroUsize::new(n).unwrap()
}

/// One subscriber of a law's broadcast, with the handles the law kept: a sender beside the
/// fan-out's own, and the channel's receiver.
struct Sub<T, L: Lane = Single, Y: Policy<L> = DefaultPolicy<L>> {
  id: SubscriberId,
  tx: Sender<T, L, Y>,
  rx: Receiver<T, L, Y>,
}

/// Puts `subs` in the fan-out's order: the order a send reserves in.
fn in_order<T, L: Lane, Y: Policy<L>>(broadcast: &Broadcast<T, L, Y>, subs: &mut [Sub<T, L, Y>]) {
  let order = broadcast.order();
  subs.sort_by_key(|sub| order.iter().position(|id| *id == sub.id));
}

/// A new channel of one lane, subscribed.
fn join<T>(broadcast: &Broadcast<T>, capacity: usize) -> Sub<T> {
  let (tx, rx) = bounded::<T>(cap(capacity)).unwrap();
  let id = broadcast.subscribe(tx.clone()).unwrap();
  Sub { id, tx, rx }
}

/// A broadcast over one channel of one lane for each capacity, with its subscribers in the
/// fan-out's order. The capacities go to the channels as they are made: they follow the order
/// only where they are equal.
fn fanout<T>(capacities: &[usize]) -> (Broadcast<T>, Vec<Sub<T>>) {
  let broadcast = Broadcast::new();
  let mut subs: Vec<Sub<T>> = capacities
    .iter()
    .map(|&capacity| join(&broadcast, capacity))
    .collect();
  in_order(&broadcast, &mut subs);
  (broadcast, subs)
}

/// One subscriber's reading: queued, reserved, remaining, and the reserves that wait.
fn reading<T>(sub: &Sub<T>) -> (usize, usize, usize, usize) {
  let snapshot = sub.tx.snapshot();
  (
    snapshot.queued(Single),
    snapshot.reserved(Single),
    snapshot.remaining(Single),
    snapshot.senders_waiting(Single),
  )
}

/// The next item a subscriber holds, where it holds one.
fn take<T>(sub: &Sub<T>) -> Option<T> {
  sub
    .rx
    .try_recv()
    .unwrap()
    .map(|received| received.into_item())
}

/// What a caught panic said.
fn message(payload: Box<dyn core::any::Any + Send>) -> String {
  match payload.downcast::<String>() {
    Ok(message) => *message,
    Err(payload) => payload
      .downcast::<&'static str>()
      .map(|message| (*message).to_owned())
      .unwrap_or_default(),
  }
}

/// An item that counts its clones.
struct Counted {
  value: u32,
  clones: StdArc<AtomicUsize>,
}

impl Clone for Counted {
  fn clone(&self) -> Self {
    self.clones.fetch_add(1, SeqCst);
    Self {
      value: self.value,
      clones: self.clones.clone(),
    }
  }
}

/// Every subscriber takes every item. Three subscribers of capacities 1, 2 and 4, and three
/// items on one lane of three, each by `try_reserve` and `send`, with a receive at each subscriber
/// between. Each permit's index is its lane's. Each subscriber receives each item once, in that
/// lane, with its own ordinals 0, 1 and 2. And the item's `Clone` ran twice for each item: two
/// copies, and the original.
#[test]
fn every_subscriber_takes_every_item() {
  let clones = StdArc::new(AtomicUsize::new(0));
  let broadcast = Broadcast::<Counted, Three, Strict>::new();
  let mut subs: Vec<Sub<Counted, Three, Strict>> = [1, 2, 4]
    .into_iter()
    .map(|capacity| {
      let options = Options::from_fn(|_| LaneOptions::new(cap(capacity)));
      let (tx, rx) = channel_with::<Counted, Three, Strict>(options, Strict).unwrap();
      let id = broadcast.subscribe(tx.clone()).unwrap();
      Sub { id, tx, rx }
    })
    .collect();
  in_order(&broadcast, &mut subs);

  for value in 0..3_u32 {
    let before = clones.load(SeqCst);
    let permit = broadcast.try_reserve(Three::B).unwrap();
    assert_eq!(permit.index(), 1, "the permit's index is its lane's");
    assert_eq!(permit.lane(), Three::B);
    let item = Counted {
      value,
      clones: clones.clone(),
    };
    assert!(permit.send(item).is_ok());
    assert_eq!(
      clones.load(SeqCst) - before,
      2,
      "three subscribers take two copies and the original"
    );
    for sub in &subs {
      let received = sub.rx.try_recv().unwrap().unwrap();
      assert_eq!(
        (received.lane(), received.ordinal(), received.item().value),
        (Three::B, u64::from(value), value)
      );
      assert!(
        sub.rx.try_recv().unwrap().is_none(),
        "a subscriber takes each item once"
      );
      assert_eq!(
        sub.tx.snapshot().remaining(Three::B),
        sub.tx.snapshot().remaining(Three::A),
        "the item's room is back, as in a lane the send never touched"
      );
    }
  }
}

/// All or nothing, without waiting. Three subscribers, the last one full. `try_reserve`
/// answers `Full`, and at every subscriber nothing was committed, nothing is held, and what
/// remains is what remained before.
#[test]
fn a_reserve_that_never_waits_takes_all_or_nothing() {
  let (broadcast, subs) = fanout::<u32>(&[2, 2, 2]);
  subs[2].tx.try_send(Single, 0).unwrap();
  subs[2].tx.try_send(Single, 0).unwrap();
  let before: Vec<_> = subs.iter().map(reading).collect();
  let committed: Vec<u64> = subs
    .iter()
    .map(|sub| sub.tx.snapshot().committed(Single))
    .collect();

  assert_eq!(
    broadcast.try_reserve(Single).unwrap_err(),
    TryReserveError::Full
  );
  for (at, sub) in subs.iter().enumerate() {
    assert_eq!(
      reading(sub),
      before[at],
      "subscriber {at} holds what it held before"
    );
    assert_eq!(reading(sub).1, 0, "no unit of subscriber {at} is held");
    assert_eq!(sub.tx.snapshot().committed(Single), committed[at]);
  }
  assert_eq!(broadcast.waiting(), 0, "it never waits");
}

/// The slowest paces. A, B and C, with B full. A reserve polled once waits: it holds its unit
/// in A, none in C, and stands in B's line. One receive at B wakes it. Polled, it is a permit, and
/// sent, every subscriber holds the item.
#[test]
fn the_slowest_subscriber_paces_the_send() {
  let (broadcast, subs) = fanout::<u32>(&[1, 1, 1]);
  subs[1].tx.try_send(Single, 0).unwrap();
  let (probe, waker) = Probe::new();
  let mut reserve = broadcast.reserve(Single);
  assert!(poll_with(&mut reserve, &waker).is_pending());
  assert_eq!(
    reading(&subs[0]).1,
    1,
    "it holds its unit in A while it waits"
  );
  assert_eq!(
    reading(&subs[2]).1,
    0,
    "it holds nothing above the subscriber it waits at"
  );
  assert_eq!(reading(&subs[1]).3, 1, "it stands in B's line");
  assert_eq!(broadcast.waiting(), 1);
  assert!(!probe.take(), "nothing has woken it yet");

  assert_eq!(take(&subs[1]), Some(0));
  assert!(probe.take(), "the receive at B woke the send");
  let Poll::Ready(Ok(permit)) = poll_with(&mut reserve, &waker) else {
    panic!("every subscriber has room now");
  };
  assert_eq!(
    broadcast.waiting(),
    0,
    "a granted send is in the list no more"
  );
  assert_eq!(permit.send(7), Ok(()));
  for sub in &subs {
    assert_eq!(take(sub), Some(7));
  }
}

/// Never polled: a reserve that was made and dropped took nothing, and leaves nothing.
#[test]
fn a_reserve_dropped_unpolled_leaves_nothing() {
  let (broadcast, subs) = fanout::<u32>(&[1, 1]);
  drop(broadcast.reserve(Single));
  for sub in &subs {
    assert_eq!(reading(sub), (0, 0, 1, 0));
  }
  assert_eq!(broadcast.waiting(), 0);
}

/// Queued at B: a reserve that holds A and waits in B's line, dropped. Its unit in A is back,
/// B's line is empty, and its place in the list of waiting sends is given back.
#[test]
fn a_reserve_dropped_in_line_leaves_nothing() {
  let (broadcast, subs) = fanout::<u32>(&[1, 1]);
  subs[1].tx.try_send(Single, 0).unwrap();
  let (_, waker) = Probe::new();
  let mut reserve = broadcast.reserve(Single);
  assert!(poll_with(&mut reserve, &waker).is_pending());
  assert_eq!((reading(&subs[0]).1, reading(&subs[1]).3), (1, 1));
  assert_eq!(broadcast.waiting(), 1);

  drop(reserve);
  assert_eq!(reading(&subs[0]), (0, 0, 1, 0), "A's unit is back");
  assert_eq!(reading(&subs[1]).3, 0, "B's line is left");
  assert_eq!(
    broadcast.waiting(),
    0,
    "its place in the list is given back"
  );
}

/// Queued at B, through the form a sink holds: an owned reserve leaves as the future does.
/// Polled again after it was granted, it answers `Pending`.
#[test]
fn an_owned_reserve_dropped_in_line_leaves_nothing() {
  let (broadcast, subs) = fanout::<u32>(&[1, 1]);
  subs[1].tx.try_send(Single, 0).unwrap();
  let (_, waker) = Probe::new();
  let mut cx = Context::from_waker(&waker);
  let mut reserve = OwnedReserve::new(&broadcast, 0, Single);
  assert!(reserve.poll(&mut cx).is_pending());
  assert_eq!((reading(&subs[0]).1, reading(&subs[1]).3), (1, 1));
  assert_eq!(broadcast.waiting(), 1);

  drop(reserve);
  assert_eq!(reading(&subs[0]), (0, 0, 1, 0), "A's unit is back");
  assert_eq!(reading(&subs[1]).3, 0, "B's line is left");
  assert_eq!(
    broadcast.waiting(),
    0,
    "its place in the list is given back"
  );

  assert_eq!(take(&subs[1]), Some(0));
  let mut reserve = OwnedReserve::new(&broadcast, 0, Single);
  let Poll::Ready(Ok(permit)) = reserve.poll(&mut cx) else {
    panic!("every subscriber has room");
  };
  assert_eq!(permit.index(), 0);
  assert!(
    reserve.poll(&mut cx).is_pending(),
    "polled after it has answered, it answers `Pending`"
  );
  drop(reserve);
  assert_eq!(
    (reading(&subs[0]).1, reading(&subs[1]).1),
    (1, 1),
    "the permit holds the units, and the spent reserve's drop gave none back"
  );
  drop(permit);
}

/// Granted at B and not polled again: a reserve that holds A, was granted its unit in B, and
/// is dropped before it looks. The grant passes to the reserve behind it in B's line, whose waker
/// is woken; A's unit is back; nothing of it is left.
#[test]
fn a_reserve_dropped_with_a_grant_passes_the_grant_on() {
  let (broadcast, subs) = fanout::<u32>(&[1, 1]);
  subs[1].tx.try_send(Single, 0).unwrap();
  let (probe, waker) = Probe::new();
  let mut reserve = broadcast.reserve(Single);
  assert!(poll_with(&mut reserve, &waker).is_pending());
  let (behind_probe, behind_waker) = Probe::new();
  let mut behind = subs[1].tx.reserve(Single);
  assert!(poll_with(&mut behind, &behind_waker).is_pending());
  assert_eq!(reading(&subs[1]).3, 2);

  assert_eq!(take(&subs[1]), Some(0));
  assert!(
    probe.take(),
    "B's unit was granted to the send, the oldest in line"
  );
  assert!(!behind_probe.take());

  drop(reserve);
  assert!(
    behind_probe.take(),
    "the grant passed to the reserve behind it, whose waker was woken"
  );
  assert!(matches!(
    poll_with(&mut behind, &behind_waker),
    Poll::Ready(Ok(_))
  ));
  assert_eq!(reading(&subs[0]), (0, 0, 1, 0), "A's unit is back");
  assert_eq!(reading(&subs[1]), (0, 0, 1, 0), "B's unit is back, once");
  assert_eq!(broadcast.waiting(), 0);
}

/// B's lane closed while it waited: the close wakes the send, and it is dropped before it
/// looks. A's unit is back, and nothing of it is left in B's line or in the list. The subscriber
/// is still counted: the next send that meets it records its departure.
#[test]
fn a_reserve_dropped_at_a_closed_lane_leaves_nothing() {
  let (broadcast, subs) = fanout::<u32>(&[1, 1]);
  subs[1].tx.try_send(Single, 0).unwrap();
  let (probe, waker) = Probe::new();
  let mut reserve = broadcast.reserve(Single);
  assert!(poll_with(&mut reserve, &waker).is_pending());

  assert!(subs[1].rx.close());
  assert!(probe.take(), "the close woke the send in its line");
  drop(reserve);
  assert_eq!(reading(&subs[0]), (0, 0, 1, 0), "A's unit is back");
  assert_eq!(reading(&subs[1]).3, 0, "its place in B's line is freed");
  assert_eq!(broadcast.waiting(), 0);
  assert_eq!(
    (broadcast.subscriber_count(), broadcast.take_departed()),
    (2, None),
    "no send has met the closed subscriber yet"
  );

  let permit = broadcast.try_reserve(Single).unwrap();
  assert_eq!(broadcast.subscriber_count(), 1);
  assert_eq!(broadcast.take_departed(), Some(subs[1].id));
  drop(permit);
}

/// Woken by a change and not polled again: its snapshot is out of date, and what it holds is
/// real all the same. Dropped, A's unit is back, B's line is left, and the place a change
/// notified is given back.
#[test]
fn a_reserve_dropped_after_a_change_leaves_nothing() {
  let (broadcast, subs) = fanout::<u32>(&[1, 1]);
  subs[1].tx.try_send(Single, 0).unwrap();
  let (probe, waker) = Probe::new();
  let mut reserve = broadcast.reserve(Single);
  assert!(poll_with(&mut reserve, &waker).is_pending());

  let newcomer = join(&broadcast, 1);
  assert!(probe.take(), "the change woke the send that waits");
  assert_eq!(
    broadcast.waiting(),
    1,
    "its place stays taken until it gives it back"
  );
  drop(reserve);
  assert_eq!(reading(&subs[0]), (0, 0, 1, 0), "A's unit is back");
  assert_eq!(reading(&subs[1]).3, 0, "B's line is left");
  assert_eq!(reading(&newcomer), (0, 0, 1, 0));
  assert_eq!(broadcast.waiting(), 0);
}

/// Granted everywhere: a permit dropped unsent gives every unit back, each to its lane's
/// oldest waiting reserve first.
#[test]
fn a_permit_dropped_unsent_gives_every_unit_back() {
  let (broadcast, subs) = fanout::<u32>(&[1, 1]);
  let permit = broadcast.try_reserve(Single).unwrap();
  assert_eq!((reading(&subs[0]).1, reading(&subs[1]).1), (1, 1));
  let (probe, waker) = Probe::new();
  let mut behind = subs[0].tx.reserve(Single);
  assert!(poll_with(&mut behind, &waker).is_pending());

  drop(permit);
  assert!(probe.take(), "A's unit went to the reserve in its line");
  assert!(matches!(poll_with(&mut behind, &waker), Poll::Ready(Ok(_))));
  for sub in &subs {
    assert_eq!(reading(sub), (0, 0, 1, 0));
  }
}

/// After the commit: a permit that was sent holds nothing, and gives nothing back. Each
/// subscriber's one unit is its item's room.
#[test]
fn a_sent_permit_gives_nothing_back() {
  let (broadcast, subs) = fanout::<u32>(&[1, 1]);
  let permit = broadcast.try_reserve(Single).unwrap();
  assert_eq!(permit.send(7), Ok(()));
  for sub in &subs {
    assert_eq!(reading(sub), (1, 0, 0, 0), "the unit is the item's room");
  }
}

/// What the copies of one tracked item share: their count, their drops, and the switches that
/// make a `Clone` or a `Drop` panic.
#[derive(Default)]
struct Book {
  /// The clones made.
  clones: AtomicUsize,
  /// The clone, counted from 1, that panics; 0 for none.
  clone_panics_at: AtomicUsize,
  /// One more than the copy whose drop panics; 0 for none.
  drop_panics_at: AtomicUsize,
  /// Each drop, in its order.
  drops: StdMutex<Vec<Dropped>>,
  /// A fact of the instant a copy's destructor runs, read by each drop.
  watch: StdMutex<Option<Watch>>,
}

type Watch = Box<dyn Fn() -> bool + Send>;

/// One drop of a tracked copy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Dropped {
  /// 0 for the original, and k for the k-th clone made.
  copy: usize,
  /// Whether the thread was unwinding.
  unwinding: bool,
  /// What the book's watch read; true where there is none.
  watched: bool,
}

impl Book {
  fn watch(&self, fact: impl Fn() -> bool + Send + 'static) {
    *self.watch.lock().unwrap() = Some(Box::new(fact));
  }

  /// Lets go of the watch, and of what it holds.
  fn unwatch(&self) {
    let watch = self.watch.lock().unwrap().take();
    drop(watch);
  }

  fn dropped(&self) -> Vec<Dropped> {
    self.drops.lock().unwrap().clone()
  }
}

/// An item whose copies are numbered, and whose `Clone` and `Drop` are written in its book.
struct Tracked {
  copy: usize,
  book: StdArc<Book>,
}

impl Tracked {
  fn original(book: &StdArc<Book>) -> Self {
    Self {
      copy: 0,
      book: book.clone(),
    }
  }
}

impl Clone for Tracked {
  fn clone(&self) -> Self {
    let copy = self.book.clones.fetch_add(1, SeqCst) + 1;
    if self.book.clone_panics_at.load(SeqCst) == copy {
      panic!("a clone that panics");
    }
    Self {
      copy,
      book: self.book.clone(),
    }
  }
}

impl Drop for Tracked {
  fn drop(&mut self) {
    let watched = self
      .book
      .watch
      .lock()
      .unwrap()
      .as_ref()
      .is_none_or(|watch| watch());
    self.book.drops.lock().unwrap().push(Dropped {
      copy: self.copy,
      unwinding: std::thread::panicking(),
      watched,
    });
    if self.book.drop_panics_at.load(SeqCst) == self.copy + 1 {
      panic!("a copy's drop panics");
    }
  }
}

/// A `Clone` that panics commits nothing. Three subscribers and a permit; the item's
/// second clone panics. No subscriber holds the item, and every unit is back. The one copy made,
/// and then the item, were each dropped once, by the unwind, and every unit was back by then.
#[test]
fn a_clone_that_panics_commits_nothing() {
  let (broadcast, subs) = fanout::<Tracked>(&[1, 1, 1]);
  let book = StdArc::new(Book::default());
  let permit = broadcast.try_reserve(Single).unwrap();
  book.clone_panics_at.store(2, SeqCst);
  let senders: Vec<Sender<Tracked>> = subs.iter().map(|sub| sub.tx.clone()).collect();
  book.watch(move || {
    senders
      .iter()
      .all(|tx| tx.snapshot().remaining(Single) == 1)
  });

  let item = Tracked::original(&book);
  let sent = catch_unwind(AssertUnwindSafe(move || permit.send(item)));
  book.unwatch();
  assert_eq!(
    sent.map(|_| ()).map_err(message),
    Err("a clone that panics".to_owned())
  );
  for sub in &subs {
    assert_eq!(
      reading(sub),
      (0, 0, 1, 0),
      "nothing is committed, and every unit is back"
    );
  }
  let unwound = |copy| Dropped {
    copy,
    unwinding: true,
    watched: true,
  };
  assert_eq!(
    book.dropped(),
    [unwound(1), unwound(0)],
    "the copy made, then the item, each once, with every unit back first"
  );
}

/// A policy that keeps stamps, counts its calls, and panics from `stamp` while armed.
#[derive(Default)]
struct Stamper {
  stamps: AtomicUsize,
  armed: AtomicBool,
}

impl Policy<Three> for Stamper {
  type Stamp = u64;

  fn stamp(&self) -> u64 {
    self.stamps.fetch_add(1, SeqCst);
    if self.armed.load(SeqCst) {
      panic!("a stamp that panics");
    }
    0
  }

  fn owed(&self, _: &LaneView<Three, u64>) -> Option<Three> {
    None
  }
}

/// A new channel of three lanes, each of capacity 1, under a policy value of its own, with its
/// first `express` lanes express; subscribed.
fn join_three<T>(
  broadcast: &Broadcast<T, Three, Stamper>,
  express: usize,
) -> Sub<T, Three, Stamper> {
  let options =
    Options::from_fn(|lane: Three| LaneOptions::new(cap(1)).with_express(lane.index() < express));
  let (tx, rx) = channel_with::<T, Three, Stamper>(options, Stamper::default()).unwrap();
  let id = broadcast.subscribe(tx.clone()).unwrap();
  Sub { id, tx, rx }
}

/// A `stamp` that panics commits nothing. Three subscribers, each under its own policy,
/// and a permit; the second subscriber's `stamp` panics. The first's was read, and no subscriber
/// holds the item: every stamp is read before the first push. Every unit is back, and each copy
/// was dropped once.
#[test]
fn a_stamp_that_panics_commits_nothing() {
  let broadcast = Broadcast::<Tracked, Three, Stamper>::new();
  let mut subs: Vec<_> = (0..3).map(|_| join_three(&broadcast, 0)).collect();
  in_order(&broadcast, &mut subs);
  let book = StdArc::new(Book::default());
  let permit = broadcast.try_reserve(Three::B).unwrap();

  subs[1].tx.policy().armed.store(true, SeqCst);
  let item = Tracked::original(&book);
  let sent = catch_unwind(AssertUnwindSafe(move || permit.send(item)));
  subs[1].tx.policy().armed.store(false, SeqCst);
  assert_eq!(
    sent.map(|_| ()).map_err(message),
    Err("a stamp that panics".to_owned())
  );
  let stamps: Vec<usize> = subs
    .iter()
    .map(|sub| sub.tx.policy().stamps.load(SeqCst))
    .collect();
  assert_eq!(stamps, [1, 1, 0], "the stamps are read in the order");
  for sub in &subs {
    let snapshot = sub.tx.snapshot();
    assert_eq!(
      (snapshot.queued(Three::B), snapshot.remaining(Three::B)),
      (0, 1),
      "nothing is committed, and every unit is back"
    );
  }
  let copies: Vec<usize> = book.dropped().iter().map(|dropped| dropped.copy).collect();
  assert_eq!(
    copies,
    [1, 2, 0],
    "the two copies, then the item, each once"
  );
}

/// A commit copies its item for no subscriber that has left, and reads no stamp for one. A permit
/// over four subscribers, the second and the fourth unsubscribed after the grant: its send runs
/// `Clone` once and reads two stamps, the first's and the third's, and those two hold the item,
/// the third the original. Then a permit whose four subscribers have all left: its send runs no
/// `Clone`, reads no stamp, and its error carries the original.
#[test]
fn a_commit_copies_for_no_subscriber_that_has_left() {
  let four = || {
    let broadcast = Broadcast::<Tracked, Three, Stamper>::new();
    let mut subs: Vec<_> = (0..4).map(|_| join_three(&broadcast, 0)).collect();
    in_order(&broadcast, &mut subs);
    (broadcast, subs)
  };
  let stamps = |subs: &[Sub<Tracked, Three, Stamper>]| -> Vec<usize> {
    subs
      .iter()
      .map(|sub| sub.tx.policy().stamps.load(SeqCst))
      .collect()
  };

  let (broadcast, subs) = four();
  let permit = broadcast.try_reserve(Three::B).unwrap();
  assert!(broadcast.unsubscribe(subs[1].id));
  assert!(broadcast.unsubscribe(subs[3].id));
  let book = StdArc::new(Book::default());
  assert!(permit.send(Tracked::original(&book)).is_ok());
  assert_eq!(
    book.clones.load(SeqCst),
    1,
    "a commit copied its item for a subscriber that had left"
  );
  assert_eq!(
    stamps(&subs),
    [1, 0, 1, 0],
    "a commit read a stamp for a subscriber that had left"
  );
  let held: Vec<Option<usize>> = subs
    .iter()
    .map(|sub| {
      sub
        .rx
        .try_recv()
        .unwrap()
        .map(|received| received.into_item().copy)
    })
    .collect();
  assert_eq!(
    held,
    [Some(1), None, Some(0), None],
    "the first holds the copy, and the third the original"
  );

  let (broadcast, subs) = four();
  let permit = broadcast.try_reserve(Three::B).unwrap();
  for sub in &subs {
    assert!(broadcast.unsubscribe(sub.id));
  }
  let book = StdArc::new(Book::default());
  let Err(SendError(item)) = permit.send(Tracked::original(&book)) else {
    panic!("a commit whose subscribers have all left landed somewhere");
  };
  assert_eq!(item.copy, 0, "the error carries the original");
  assert_eq!(book.clones.load(SeqCst), 0, "a commit copied its item");
  assert_eq!(stamps(&subs), [0; 4], "a commit read a stamp");
}

type TrackedPermit = super::Permit<Tracked, Single, DefaultPolicy<Single>>;

/// The set of the three tests that follow: three subscribers and a permit, whose first two
/// subscribers' channels close after the grant. A send copies the item for those two, which have
/// not left yet, delivers the original to the third, and the two copies come back: each closed
/// channel refuses its push.
fn two_copies_come_back() -> (Broadcast<Tracked>, Vec<Sub<Tracked>>, TrackedPermit) {
  let (broadcast, subs) = fanout::<Tracked>(&[1, 1, 1]);
  let permit = broadcast.try_reserve(Single).unwrap();
  assert!(subs[0].rx.close());
  assert!(subs[1].rx.close());
  (broadcast, subs, permit)
}

/// A copy is dropped as a `Vec` drops its items. The first copy's `Drop` panics: that
/// panic comes out of `send`, the second copy is still dropped, the third subscriber holds the
/// item, and every unit is accounted for.
#[test]
fn a_copy_whose_drop_panics_takes_no_other_copy_with_it() {
  let (_broadcast, subs, permit) = two_copies_come_back();
  let book = StdArc::new(Book::default());
  book.drop_panics_at.store(2, SeqCst);
  let item = Tracked::original(&book);
  let sent = catch_unwind(AssertUnwindSafe(move || permit.send(item)));
  book.drop_panics_at.store(0, SeqCst);
  assert_eq!(
    sent.map(|_| ()).map_err(message),
    Err("a copy's drop panics".to_owned())
  );
  assert_eq!(
    book.dropped(),
    [
      Dropped {
        copy: 1,
        unwinding: false,
        watched: true
      },
      Dropped {
        copy: 2,
        unwinding: true,
        watched: true
      }
    ],
    "the second copy was dropped while the first's panic unwound"
  );
  assert_eq!(reading(&subs[0]), (0, 0, 1, 0), "its unit went back");
  assert_eq!(reading(&subs[1]), (0, 0, 1, 0), "its unit went back");
  assert_eq!(
    reading(&subs[2]),
    (1, 0, 0, 0),
    "its unit is the item's room"
  );
  assert_eq!(take(&subs[2]).map(|item| item.copy), Some(0));
}

/// The wakers run before the copies are dropped. As
/// `a_copy_whose_drop_panics_takes_no_other_copy_with_it`, with a receive in line at the
/// third subscriber, whose waker panics too. One panic comes out, the copy's; both copies were
/// dropped; and when the first copy's destructor ran, that waker had been woken.
#[test]
fn the_wakers_run_before_the_copies_are_dropped() {
  let (_broadcast, subs, permit) = two_copies_come_back();
  let book = StdArc::new(Book::default());
  let faults = StdArc::new(Faults::default());
  let mut receive = subs[2].rx.recv();
  assert!(poll_with(&mut receive, &faults.waker()).is_pending());
  let woken = faults.clone();
  book.watch(move || woken.wakes.load(SeqCst) == 1);

  faults.wake_panics.store(true, SeqCst);
  book.drop_panics_at.store(2, SeqCst);
  let item = Tracked::original(&book);
  let sent = catch_unwind(AssertUnwindSafe(move || permit.send(item)));
  faults.wake_panics.store(false, SeqCst);
  book.drop_panics_at.store(0, SeqCst);
  book.unwatch();
  assert_eq!(
    sent.map(|_| ()).map_err(message),
    Err("a copy's drop panics".to_owned()),
    "one panic comes out: the copy's"
  );
  assert_eq!(
    book.dropped(),
    [
      Dropped {
        copy: 1,
        unwinding: false,
        watched: true
      },
      Dropped {
        copy: 2,
        unwinding: true,
        watched: true
      }
    ],
    "the waker had been woken when the first copy's destructor ran"
  );
  let (_, fine) = Probe::new();
  let Poll::Ready(Ok(received)) = poll_with(&mut receive, &fine) else {
    panic!("the third subscriber holds the item");
  };
  assert_eq!(received.item().copy, 0);
}

/// A copy's destructor never runs inside a waker's unwind. On the same set, with no drop
/// that panics, and a receive in line at the third subscriber whose waker panics. That panic
/// comes out of `send`, and each copy that was not delivered was dropped before it was raised:
/// its destructor read the thread as not unwinding.
#[test]
fn a_copy_is_never_dropped_inside_a_wakers_unwind() {
  let (_broadcast, subs, permit) = two_copies_come_back();
  let book = StdArc::new(Book::default());
  let faults = StdArc::new(Faults::default());
  let mut receive = subs[2].rx.recv();
  assert!(poll_with(&mut receive, &faults.waker()).is_pending());

  faults.wake_panics.store(true, SeqCst);
  let item = Tracked::original(&book);
  let sent = catch_unwind(AssertUnwindSafe(move || permit.send(item)));
  faults.wake_panics.store(false, SeqCst);
  assert_eq!(
    sent.map(|_| ()).map_err(message),
    Err("a waker's wake panics".to_owned())
  );
  let calm = |copy| Dropped {
    copy,
    unwinding: false,
    watched: true,
  };
  assert_eq!(
    book.dropped(),
    [calm(1), calm(2)],
    "each copy was dropped before the waker's panic was raised"
  );
  let (_, fine) = Probe::new();
  let Poll::Ready(Ok(received)) = poll_with(&mut receive, &fine) else {
    panic!("the third subscriber holds the item");
  };
  assert_eq!(received.item().copy, 0);
}

/// Closed before the reserve: a dead subscriber never holds the producer. The reserve meets
/// it, records its departure, and goes on: the send answers `Ok`, and the other holds the item.
/// The departure is named once; the count fell; the dead channel's room is whole; and nothing of
/// it lingers in the fan-out: its channel is down to the sender the law kept.
#[test]
fn a_subscriber_closed_before_the_reserve_departs() {
  let (broadcast, subs) = fanout::<u32>(&[1, 1]);
  assert!(subs[1].rx.close());
  let permit = broadcast.try_reserve(Single).unwrap();
  assert_eq!(broadcast.subscriber_count(), 1);
  assert_eq!(permit.send(7), Ok(()));
  assert_eq!(take(&subs[0]), Some(7));
  assert_eq!(broadcast.take_departed(), Some(subs[1].id));
  assert_eq!(broadcast.take_departed(), None, "it is named once");
  assert_eq!(reading(&subs[1]).2, 1, "its room reads its capacity");
  assert_eq!(
    subs[1].tx.sender_count(),
    1,
    "the fan-out let go of its sender"
  );
  assert_eq!(broadcast.order(), [subs[0].id]);
}

/// Closed while the reserve waits at it: the close wakes the send, which records the
/// departure and is granted in the same poll, with no room given in the dead subscriber.
#[test]
fn a_subscriber_closed_under_a_waiting_reserve_departs() {
  let (broadcast, subs) = fanout::<u32>(&[1, 1]);
  let held = subs[1].tx.try_reserve(Single).unwrap();
  let (probe, waker) = Probe::new();
  let mut reserve = broadcast.reserve(Single);
  assert!(poll_with(&mut reserve, &waker).is_pending());
  assert_eq!(
    reading(&subs[1]).3,
    1,
    "it waits at the subscriber that will die"
  );

  assert!(subs[1].rx.close());
  assert!(probe.take(), "the close woke the send");
  let Poll::Ready(Ok(permit)) = poll_with(&mut reserve, &waker) else {
    panic!("the dead subscriber does not hold the producer");
  };
  assert_eq!(broadcast.waiting(), 0);
  assert_eq!(permit.send(7), Ok(()));
  assert_eq!(take(&subs[0]), Some(7));
  assert_eq!(broadcast.take_departed(), Some(subs[1].id));
  assert_eq!(broadcast.take_departed(), None, "it is named once");
  assert_eq!(broadcast.subscriber_count(), 1);
  drop(held);
  assert_eq!(
    reading(&subs[1]),
    (0, 0, 1, 0),
    "its room reads its capacity, and no reserve waits in it"
  );
  assert_eq!(
    subs[1].tx.sender_count(),
    1,
    "the fan-out let go of its sender"
  );
}

/// Closed after the grant: the commit's push is refused there. The send answers `Ok`, the
/// other subscriber holds the item, and the dead one departs at the commit: named once, its unit
/// back once, and nothing of it left in the fan-out.
#[test]
fn a_subscriber_closed_after_the_grant_departs_at_the_commit() {
  let (broadcast, subs) = fanout::<u32>(&[1, 1]);
  let permit = broadcast.try_reserve(Single).unwrap();
  assert!(subs[1].rx.close());
  assert_eq!(
    (broadcast.subscriber_count(), broadcast.take_departed()),
    (2, None),
    "a departure is found only by a send"
  );

  assert_eq!(permit.send(7), Ok(()));
  assert_eq!(take(&subs[0]), Some(7));
  assert_eq!(broadcast.take_departed(), Some(subs[1].id));
  assert_eq!(broadcast.take_departed(), None, "it is named once");
  assert_eq!(broadcast.subscriber_count(), 1);
  assert_eq!(
    reading(&subs[1]),
    (0, 0, 1, 0),
    "its unit went back once: its room reads its capacity, not one more"
  );
  assert_eq!(
    reading(&subs[0]),
    (0, 0, 1, 0),
    "the survivor's unit was its item's room"
  );
  assert_eq!(
    subs[1].tx.sender_count(),
    1,
    "the fan-out let go of its sender"
  );
}

/// A commit that finds many subscribers closed records them all in one hold, and grows no queue
/// in that hold once it has withdrawn the set's version: a push that grew the departures there
/// could unwind with the version withdrawn. Each subscriber's room was made when it joined. Nine
/// subscribers of capacity 1 are granted, and then eight of them close: more than a queue that
/// grew only at its pushes would hold after its first. The commit answers `Ok`, the survivor
/// holds the item, and each of the eight is named once.
#[cfg(not(loom))]
#[test]
fn a_commit_that_loses_many_subscribers_grows_no_queue_while_the_version_is_withdrawn() {
  let (broadcast, subs) = fanout::<u32>(&[1; 9]);
  let permit = broadcast.try_reserve(Single).unwrap();
  for sub in &subs[1..] {
    assert!(sub.rx.close());
  }

  assert_eq!(permit.send(7), Ok(()));
  assert_eq!(take(&subs[0]), Some(7));
  assert_eq!(
    broadcast.grown_while_withdrawn(),
    0,
    "every departure's room was reserved before the version was withdrawn"
  );
  let mut named = Vec::new();
  while let Some(id) = broadcast.take_departed() {
    named.push(id);
  }
  assert_eq!(named.len(), 8, "each departure is named once");
  assert!(
    subs[1..].iter().all(|sub| named.contains(&sub.id)),
    "the eight that closed are the ones named"
  );
  assert_eq!(broadcast.subscriber_count(), 1);
}

/// Two commits that both find one subscriber closed record its departure once. Two permits are
/// granted in two subscribers, and then one of them closes. The first commit records it, and
/// the second, whose snapshot still holds it, finds it gone already: it records nothing more,
/// and grows no queue.
#[cfg(not(loom))]
#[test]
fn two_commits_that_meet_one_closed_subscriber_record_it_once() {
  let (broadcast, subs) = fanout::<u32>(&[2, 2]);
  let first = broadcast.try_reserve(Single).unwrap();
  let second = broadcast.try_reserve(Single).unwrap();
  assert!(subs[1].rx.close());

  assert_eq!(first.send(1), Ok(()));
  assert_eq!(second.send(2), Ok(()));
  assert_eq!((take(&subs[0]), take(&subs[0])), (Some(1), Some(2)));
  assert_eq!(broadcast.take_departed(), Some(subs[1].id));
  assert_eq!(broadcast.take_departed(), None, "it is recorded once");
  assert_eq!(broadcast.grown_while_withdrawn(), 0);
  assert_eq!(broadcast.subscriber_count(), 1);
}

/// A join that cannot make room for its subscriber's departure changes nothing, and panics only
/// once the lock is let go: the set stands as it was, and a later join, with room, is a
/// subscriber. The sender given is its channel's last, with a receive asleep on that channel: the
/// refused join lets that sender go only after its hold has ended, so the close it makes wakes the
/// receive with the fan-out's lock free.
#[cfg(not(loom))]
#[test]
fn a_join_with_no_room_for_its_departure_changes_nothing() {
  let (broadcast, _subs) = fanout::<u32>(&[1]);
  let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
  let woken_free = StdArc::new(StdMutex::new(None));
  let waker = {
    let (broadcast, woken_free) = (broadcast.clone(), woken_free.clone());
    core::task::Waker::from(StdArc::new(OnWake(Box::new(move || {
      *woken_free.lock().unwrap() = Some(broadcast.lock_is_free());
    }))))
  };
  let mut receive = rx.recv();
  assert!(poll_with(&mut receive, &waker).is_pending());

  broadcast.refuse_room(true);
  let joined = catch_unwind(AssertUnwindSafe(|| broadcast.subscribe(tx)));
  assert!(joined.is_err(), "the join panics");
  assert!(broadcast.lock_is_free(), "the panic left no lock held");
  assert_eq!(broadcast.subscriber_count(), 1, "nothing was changed");
  assert_eq!(
    *woken_free.lock().unwrap(),
    Some(true),
    "the sender given, its channel's last, was let go under the fan-out's lock"
  );

  broadcast.refuse_room(false);
  let (tx, _rx) = bounded::<u32>(cap(1)).unwrap();
  assert!(broadcast.subscribe(tx).is_ok());
  assert_eq!(broadcast.subscriber_count(), 2);
}

/// A waker that runs a closure at each wake.
#[cfg(not(loom))]
struct OnWake(Box<dyn Fn() + Send + Sync>);

#[cfg(not(loom))]
impl std::task::Wake for OnWake {
  fn wake(self: StdArc<Self>) {
    (self.0)();
  }

  fn wake_by_ref(self: &StdArc<Self>) {
    (self.0)();
  }
}

/// A hold that unwinds with the set's version withdrawn still installs a list. Three subscribers,
/// and a send that waits at the second, which is full, under a probe. A hold takes the third out
/// and panics inside, and the law catches that panic outside. Then, in this order: the version is
/// a list's; the third is out of the set; the waiting send was woken; the lock is free; and a
/// `try_reserve` answers.
#[cfg(not(loom))]
#[test]
fn a_hold_that_unwinds_withdrawn_installs_a_list() {
  let (broadcast, subs) = fanout::<u32>(&[1, 1, 1]);
  subs[1].tx.try_send(Single, 0).unwrap();
  let (probe, waker) = Probe::new();
  let mut reserve = broadcast.reserve(Single);
  assert!(
    poll_with(&mut reserve, &waker).is_pending(),
    "the send waits at the second subscriber"
  );

  let unwound = catch_unwind(AssertUnwindSafe(|| {
    broadcast.unwind_by_hand(subs[2].id);
  }));
  assert!(unwound.is_err(), "the hold unwound");
  assert!(
    broadcast.version_is_a_lists(),
    "a hold that unwound left the set's version withdrawn"
  );
  assert_eq!(
    broadcast.order(),
    [subs[0].id, subs[1].id],
    "the third is out of the set"
  );
  assert!(probe.take(), "the change woke the send that waits");
  assert!(broadcast.lock_is_free());
  assert_eq!(
    broadcast.try_reserve(Single).unwrap_err(),
    TryReserveError::Full,
    "the send that waits holds the first subscriber's unit"
  );
  drop(reserve);
}

/// A commit that shuts a subscriber's lane wakes that lane's waiters. A subscriber of one
/// lane of capacity 2, its positions spent, beside one subscriber more. The law holds one of its
/// units in a plain permit, and the broadcast's permit the other; a plain reserve and a `closed()`
/// future stand in its lines. The broadcast's send finds the positions spent there and shuts the
/// lane: it answers `Ok`, the other subscriber holds the item, the spent one departs once, and
/// the reserve and the future are each woken once, to read `Closed` and the close.
#[test]
fn a_commit_that_shuts_a_lane_wakes_its_waiters() {
  use crate::ring::LAST;

  let broadcast = Broadcast::<u32>::new();
  let spent = {
    let (tx, rx) = crate::channel::bounded_from::<u32>(cap(2), LAST + 1).unwrap();
    let id = broadcast.subscribe(tx.clone()).unwrap();
    Sub { id, tx, rx }
  };
  let other = join(&broadcast, 1);

  let plain = spent.tx.try_reserve(Single).unwrap();
  let permit = broadcast.try_reserve(Single).unwrap();
  let reserving = StdArc::new(Faults::default());
  let mut reserve = spent.tx.reserve(Single);
  assert!(poll_with(&mut reserve, &reserving.waker()).is_pending());
  let closing = StdArc::new(Faults::default());
  let mut closed = spent.tx.closed();
  assert!(poll_with(&mut closed, &closing.waker()).is_pending());

  assert_eq!(permit.send(7), Ok(()));
  assert_eq!(take(&other), Some(7));
  assert_eq!(broadcast.take_departed(), Some(spent.id));
  assert_eq!(broadcast.take_departed(), None, "it departs once");
  assert_eq!(
    reserving.wakes.load(SeqCst),
    1,
    "the send that shut the lane woke the reserve in its line"
  );
  assert_eq!(
    closing.wakes.load(SeqCst),
    1,
    "the lane was the channel's last, and the send woke its `closed()` future"
  );
  let (_, fine) = Probe::new();
  assert!(matches!(
    poll_with(&mut reserve, &fine),
    Poll::Ready(Err(Closed(())))
  ));
  assert!(poll_with(&mut closed, &fine).is_ready());
  assert_eq!(
    spent.tx.snapshot().remaining(Single),
    1,
    "the broadcast's unit went back once, while the plain permit is out"
  );
  drop(plain);
  assert_eq!(spent.tx.snapshot().remaining(Single), 2);
}

/// No subscriber. `try_reserve` and `reserve` are refused by name, and that reserve, polled
/// once more, answers `Pending`. A permit whose subscribers have all been unsubscribed hands back
/// the item it was given, the original, and makes no copy. And the refusal is not final: after a
/// `subscribe`, a send lands.
#[test]
fn a_broadcast_with_no_subscriber_refuses_by_name() {
  let broadcast = Broadcast::<Tracked>::new();
  assert_eq!(
    broadcast.try_reserve(Single).unwrap_err(),
    TryReserveError::NoSubscribers
  );
  let (_, waker) = Probe::new();
  let mut reserve = broadcast.reserve(Single);
  assert!(matches!(
    poll_with(&mut reserve, &waker),
    Poll::Ready(Err(NoSubscribers(_)))
  ));
  assert!(
    poll_with(&mut reserve, &waker).is_pending(),
    "polled after it has answered, it answers `Pending`"
  );
  drop(reserve);

  let first = join(&broadcast, 1);
  let second = join(&broadcast, 1);
  let permit = broadcast.try_reserve(Single).unwrap();
  assert!(broadcast.unsubscribe(first.id));
  assert!(broadcast.unsubscribe(second.id));
  let book = StdArc::new(Book::default());
  let Err(SendError(back)) = permit.send(Tracked::original(&book)) else {
    panic!("none of the permit's subscribers is left");
  };
  assert_eq!(back.copy, 0, "the item handed back is the original");
  assert_eq!(
    book.clones.load(SeqCst),
    0,
    "no copy was made for a subscriber that had left"
  );
  drop(back);
  assert_eq!(reading(&first), (0, 0, 1, 0));
  assert_eq!(reading(&second), (0, 0, 1, 0));
  assert_eq!(
    broadcast.try_reserve(Single).unwrap_err(),
    TryReserveError::NoSubscribers
  );

  let third = join(&broadcast, 1);
  let permit = broadcast.try_reserve(Single).unwrap();
  assert!(permit.send(Tracked::original(&book)).is_ok());
  assert_eq!(take(&third).map(|item| item.copy), Some(0));
}

/// The grant fixes a send's subscribers. A permit over A and B; C joins; a second
/// permit, over all three, sends y; then the first sends x. A and B hold y and then x, and C
/// holds y alone: it joined after the first permit was granted.
#[test]
fn a_subscriber_that_joins_after_the_grant_is_not_reached() {
  let (broadcast, subs) = fanout::<&str>(&[2, 2]);
  let first = broadcast.try_reserve(Single).unwrap();
  let newcomer = join(&broadcast, 2);
  let second = broadcast.try_reserve(Single).unwrap();
  assert_eq!(second.send("y"), Ok(()));
  assert_eq!(first.send("x"), Ok(()));
  for sub in &subs {
    assert_eq!(
      (take(sub), take(sub), take(sub)),
      (Some("y"), Some("x"), None)
    );
  }
  assert_eq!(
    (take(&newcomer), take(&newcomer)),
    (Some("y"), None),
    "it joined after the first permit's grant"
  );
}

/// A subscriber unsubscribed after the grant is passed over. A permit over A and B;
/// `unsubscribe(B)`; the send. B holds nothing, and its unit is back.
///
/// Then the same, with B unsubscribed while the send's own `Clone` runs: after its prepare read
/// the marks, so that the push's own read of B's mark is what passes B over. B holds nothing,
/// and its unit is back.
#[test]
fn a_subscriber_unsubscribed_after_the_grant_is_passed_over() {
  let (broadcast, subs) = fanout::<u32>(&[1, 1]);
  let permit = broadcast.try_reserve(Single).unwrap();
  assert!(broadcast.unsubscribe(subs[1].id));
  assert_eq!(
    reading(&subs[1]).1,
    1,
    "the permit holds its unit until it is sent"
  );
  assert_eq!(permit.send(7), Ok(()));
  assert_eq!(take(&subs[0]), Some(7));
  assert_eq!(
    reading(&subs[1]),
    (0, 0, 1, 0),
    "it holds nothing, and its unit is back"
  );
  assert_eq!(
    broadcast.take_departed(),
    None,
    "an `unsubscribe` is not a departure"
  );

  let (broadcast, subs) = fanout::<Hooked>(&[1, 1]);
  let permit = broadcast.try_reserve(Single).unwrap();
  let left = StdArc::new(AtomicBool::new(false));
  let item = {
    let (broadcast, id, left) = (broadcast.clone(), subs[1].id, left.clone());
    Hooked::new(7, move || left.store(broadcast.unsubscribe(id), SeqCst))
  };
  assert!(permit.send(item).is_ok());
  assert!(left.load(SeqCst), "B was unsubscribed inside the send");
  assert_eq!(take(&subs[0]).map(|item| item.value), Some(7));
  assert_eq!(
    reading(&subs[1]),
    (0, 0, 1, 0),
    "a subscriber that left while the send's `Clone` ran holds nothing, and its unit is back"
  );
}

/// The hook of a [`Hooked`] item: run once, by the first `Clone` of any of its copies.
type CloneHook = StdArc<StdMutex<Option<Box<dyn FnOnce() + Send>>>>;

/// An item whose first `Clone` runs a hook: the caller's code, inside a commit's prepare.
struct Hooked {
  value: u32,
  hook: CloneHook,
}

impl Hooked {
  fn new(value: u32, hook: impl FnOnce() + Send + 'static) -> Self {
    Self {
      value,
      hook: StdArc::new(StdMutex::new(Some(Box::new(hook)))),
    }
  }
}

impl Clone for Hooked {
  fn clone(&self) -> Self {
    let hook = self.hook.lock().unwrap().take();
    if let Some(hook) = hook {
      hook();
    }
    Self {
      value: self.value,
      hook: self.hook.clone(),
    }
  }
}

/// The grant is the last read of the version. A and B, with B full. The reserve's waker,
/// cloned at B, the last subscriber, takes B's item out and subscribes C: a change between the
/// last unit and the grant. The reserve does not answer over A and B: it takes room in C too, and
/// its permit's send reaches C.
#[test]
fn a_join_between_the_last_unit_and_the_grant_is_seen() {
  let (broadcast, subs) = fanout::<u32>(&[1, 1]);
  subs[1].tx.try_send(Single, 0).unwrap();
  let (newcomer_tx, newcomer_rx) = bounded::<u32>(cap(1)).unwrap();
  let faults = StdArc::new(Faults::default());
  let last = subs[1].rx.clone();
  let joining = broadcast.clone();
  let joiner = newcomer_tx.clone();
  *faults.on_clone.lock().unwrap() = Some(Box::new(move || {
    drop(last.try_recv());
    joining.subscribe(joiner).unwrap();
  }));

  let mut reserve = broadcast.reserve(Single);
  let Poll::Ready(Ok(permit)) = poll_with(&mut reserve, &faults.waker()) else {
    panic!("every subscriber has room, the newcomer among them");
  };
  assert_eq!(broadcast.subscriber_count(), 3);
  assert_eq!(
    newcomer_tx.snapshot().reserved(Single),
    1,
    "the permit holds room in the subscriber that joined before its grant"
  );
  assert_eq!(permit.send(7), Ok(()));
  assert_eq!(
    newcomer_rx
      .try_recv()
      .unwrap()
      .map(|received| received.into_item()),
    Some(7)
  );
  for sub in &subs {
    assert_eq!(take(sub), Some(7));
  }
}

/// Each producer's own order, and no more. One producer sends x and then y, while another's
/// permit, granted before x, is sent between the two: x is before y at every subscriber. And two
/// permits of one producer, sent in the opposite order of their grants, arrive in the order of
/// their sends: when a permit was granted does not count.
#[test]
fn each_producers_items_arrive_in_its_order() {
  let (broadcast, subs) = fanout::<&str>(&[4, 4]);
  let other = broadcast.try_reserve(Single).unwrap();
  assert_eq!(broadcast.try_reserve(Single).unwrap().send("x"), Ok(()));
  assert_eq!(other.send("between"), Ok(()));
  assert_eq!(broadcast.try_reserve(Single).unwrap().send("y"), Ok(()));
  for sub in &subs {
    assert_eq!(
      (take(sub), take(sub), take(sub)),
      (Some("x"), Some("between"), Some("y"))
    );
  }

  let granted_first = broadcast.try_reserve(Single).unwrap();
  let granted_second = broadcast.try_reserve(Single).unwrap();
  assert_eq!(granted_second.send("sent first"), Ok(()));
  assert_eq!(granted_first.send("sent second"), Ok(()));
  for sub in &subs {
    assert_eq!(
      (take(sub), take(sub)),
      (Some("sent first"), Some("sent second"))
    );
  }
}

/// A channel joins once. A second sender of a subscriber's channel is refused, with the id
/// the channel has and the sender given, and nothing changes. After `unsubscribe` the id names
/// nobody, and the channel joins again as a new subscriber, under a new id.
#[test]
fn a_channel_joins_once() {
  let broadcast = Broadcast::<u32>::new();
  let (tx, _rx) = bounded::<u32>(cap(1)).unwrap();
  let id = broadcast.subscribe(tx.clone()).unwrap();
  assert_eq!(broadcast.subscriber_count(), 1);

  let refused = broadcast.subscribe(tx.clone()).unwrap_err();
  assert_eq!(
    refused.id(),
    id,
    "the refusal names the subscriber the channel is"
  );
  assert!(
    refused.into_inner().same_channel(&tx),
    "the refusal hands the sender back"
  );
  assert_eq!(broadcast.subscriber_count(), 1, "a refusal changes nothing");

  assert!(broadcast.unsubscribe(id));
  assert_eq!(broadcast.subscriber_count(), 0);
  assert!(
    !broadcast.unsubscribe(id),
    "an id that was unsubscribed names nobody"
  );
  let again = broadcast.subscribe(tx).unwrap();
  assert_ne!(again, id, "a channel that left joins as a new subscriber");
  assert_eq!(broadcast.subscriber_count(), 1);
}

/// On an id that has left: `unsubscribe` of a subscriber that departed, or that was
/// unsubscribed before, answers `false`, changes nothing, and wakes no send that waits.
#[test]
fn an_id_that_left_names_nobody_and_wakes_nobody() {
  let (broadcast, subs) = fanout::<u32>(&[1, 1]);
  let dead = join(&broadcast, 1);
  let gone = join(&broadcast, 1);
  assert!(dead.rx.close());
  drop(broadcast.try_reserve(Single).unwrap());
  assert_eq!(broadcast.take_departed(), Some(dead.id));
  assert!(broadcast.unsubscribe(gone.id));
  assert_eq!(broadcast.subscriber_count(), 2);

  subs[1].tx.try_send(Single, 0).unwrap();
  let (probe, waker) = Probe::new();
  let mut reserve = broadcast.reserve(Single);
  assert!(poll_with(&mut reserve, &waker).is_pending());
  assert_eq!(broadcast.waiting(), 1);

  assert!(
    !broadcast.unsubscribe(dead.id),
    "an id that departed names nobody"
  );
  assert!(
    !broadcast.unsubscribe(gone.id),
    "an id that was unsubscribed names nobody"
  );
  assert!(!probe.take(), "a refusal wakes no send that waits");
  assert_eq!(broadcast.subscriber_count(), 2, "a refusal changes nothing");
  assert_eq!(broadcast.order(), [subs[0].id, subs[1].id]);
  assert!(
    poll_with(&mut reserve, &waker).is_pending(),
    "the send still waits where it waited"
  );
  assert_eq!(broadcast.waiting(), 1);
}

/// The order is the address order, whatever the order of `subscribe`. Two channels,
/// subscribed in each order, with the later one by address full. A reserve polled once holds its
/// one unit in the earlier, and waits in the later.
#[test]
fn a_send_reserves_in_address_order() {
  for later_first in [false, true] {
    let one = bounded::<u32>(cap(1)).unwrap();
    let two = bounded::<u32>(cap(1)).unwrap();
    let (earlier, later) = if one.0.shared().address() < two.0.shared().address() {
      (one, two)
    } else {
      (two, one)
    };
    let broadcast = Broadcast::<u32>::new();
    let (first, second) = if later_first {
      (&later.0, &earlier.0)
    } else {
      (&earlier.0, &later.0)
    };
    let first = broadcast.subscribe(first.clone()).unwrap();
    let second = broadcast.subscribe(second.clone()).unwrap();
    let in_address_order = if later_first {
      [second, first]
    } else {
      [first, second]
    };
    assert_eq!(broadcast.order(), in_address_order);

    later.0.try_send(Single, 0).unwrap();
    let (_, waker) = Probe::new();
    let mut reserve = broadcast.reserve(Single);
    assert!(poll_with(&mut reserve, &waker).is_pending());
    assert_eq!(
      earlier.0.snapshot().reserved(Single),
      1,
      "it holds its one unit in the earlier channel"
    );
    assert_eq!(
      later.0.snapshot().senders_waiting(Single),
      1,
      "it waits in the later channel"
    );
  }
}

/// A leave: a reconcile gives back only what it must. A reserve holds A and B and waits at
/// C, with a plain reserve behind it in C's line; `unsubscribe(B)` wakes it. At its next poll only
/// B's unit goes back, and it keeps its place at C: one receive at C grants it, not the reserve
/// behind it.
#[test]
fn a_leave_costs_a_waiting_send_one_unit() {
  let (broadcast, subs) = fanout::<u32>(&[1, 1, 1]);
  subs[2].tx.try_send(Single, 0).unwrap();
  let (probe, waker) = Probe::new();
  let mut reserve = broadcast.reserve(Single);
  assert!(poll_with(&mut reserve, &waker).is_pending());
  let (behind_probe, behind_waker) = Probe::new();
  let mut behind = subs[2].tx.reserve(Single);
  assert!(poll_with(&mut behind, &behind_waker).is_pending());
  assert_eq!(
    (
      reading(&subs[0]).1,
      reading(&subs[1]).1,
      reading(&subs[2]).3
    ),
    (1, 1, 2)
  );

  assert!(broadcast.unsubscribe(subs[1].id));
  assert!(probe.take(), "the leave woke the send that waits");
  assert!(poll_with(&mut reserve, &waker).is_pending());
  assert_eq!(reading(&subs[0]).1, 1, "A's unit is kept");
  assert_eq!(reading(&subs[1]), (0, 0, 1, 0), "only B's unit went back");
  assert_eq!(reading(&subs[2]).3, 2, "it never left C's line");

  assert_eq!(take(&subs[2]), Some(0));
  assert!(probe.take(), "it kept its place: C's unit is granted to it");
  assert!(!behind_probe.take(), "and not to the reserve behind it");
  let Poll::Ready(Ok(permit)) = poll_with(&mut reserve, &waker) else {
    panic!("it holds A and C, its two subscribers");
  };
  assert_eq!(permit.send(7), Ok(()));
  assert_eq!((take(&subs[0]), take(&subs[1])), (Some(7), None));
}

/// A join: a reserve holds A and C and waits at D; X subscribes, full, and between A and C
/// by address. The send is woken. At its next poll C's unit goes back, since it must not hold C
/// while it waits below it; D's line is left; and it waits at X, holding A alone.
#[test]
fn a_join_costs_a_waiting_send_the_units_above_the_newcomer() {
  let mut channels: Vec<_> = (0..4).map(|_| bounded::<u32>(cap(1)).unwrap()).collect();
  channels.sort_by_key(|(tx, _)| tx.shared().address());
  let [a, x, c, d] = [0, 1, 2, 3].map(|at| &channels[at]);
  let broadcast = Broadcast::<u32>::new();
  for (tx, _) in [a, c, d] {
    broadcast.subscribe(tx.clone()).unwrap();
  }
  d.0.try_send(Single, 0).unwrap();
  let (probe, waker) = Probe::new();
  let mut reserve = broadcast.reserve(Single);
  assert!(poll_with(&mut reserve, &waker).is_pending());
  let held = |tx: &Sender<u32>| tx.snapshot().reserved(Single);
  let waiting = |tx: &Sender<u32>| tx.snapshot().senders_waiting(Single);
  assert_eq!((held(&a.0), held(&c.0), waiting(&d.0)), (1, 1, 1));

  x.0.try_send(Single, 0).unwrap();
  broadcast.subscribe(x.0.clone()).unwrap();
  assert!(probe.take(), "the join woke the send that waits");
  assert!(poll_with(&mut reserve, &waker).is_pending());
  assert_eq!(held(&a.0), 1, "A's unit is kept");
  assert_eq!(held(&c.0), 0, "C's unit went back: C is above the newcomer");
  assert_eq!(waiting(&d.0), 0, "D's line is left");
  assert_eq!(waiting(&x.0), 1, "it waits at the newcomer");
  assert_eq!(broadcast.waiting(), 1);
}

/// `unsubscribe` reaches a send that waits. A and B of capacity 1, with B full; a
/// reserve holds A and waits at B. `unsubscribe(B)` wakes it, and polled, it is a permit, with no
/// receive at B: this is how a producer stops being paced by a subscriber that is stuck.
#[test]
fn an_unsubscribe_frees_the_send_that_waits_there() {
  let (broadcast, subs) = fanout::<u32>(&[1, 1]);
  subs[1].tx.try_send(Single, 0).unwrap();
  let (probe, waker) = Probe::new();
  let mut reserve = broadcast.reserve(Single);
  assert!(poll_with(&mut reserve, &waker).is_pending());

  assert!(broadcast.unsubscribe(subs[1].id));
  assert!(probe.take(), "the change woke the send that waits");
  let Poll::Ready(Ok(permit)) = poll_with(&mut reserve, &waker) else {
    panic!("the one subscriber left has room");
  };
  assert_eq!(
    reading(&subs[1]),
    (1, 0, 0, 0),
    "no receive at B, and no reserve in its line"
  );
  assert_eq!(permit.send(7), Ok(()));
  assert_eq!(take(&subs[0]), Some(7));
  assert_eq!(
    subs[1].tx.sender_count(),
    1,
    "the fan-out let go of its sender of B"
  );
}

/// A change elsewhere costs a waiting send nothing. A, B and C; the reserve waits at B,
/// and a plain reserve joins B's line behind it. `unsubscribe(C)` wakes it. Polled, it still waits
/// at B, and it never left the line: one receive at B grants it, not the reserve behind it.
#[test]
fn a_change_elsewhere_keeps_a_waiting_sends_place() {
  let (broadcast, subs) = fanout::<u32>(&[1, 1, 1]);
  subs[1].tx.try_send(Single, 0).unwrap();
  let (probe, waker) = Probe::new();
  let mut reserve = broadcast.reserve(Single);
  assert!(poll_with(&mut reserve, &waker).is_pending());
  let (behind_probe, behind_waker) = Probe::new();
  let mut behind = subs[1].tx.reserve(Single);
  assert!(poll_with(&mut behind, &behind_waker).is_pending());
  assert_eq!(reading(&subs[1]).3, 2);

  assert!(broadcast.unsubscribe(subs[2].id));
  assert!(probe.take(), "the change woke the send that waits");
  assert_eq!(reading(&subs[1]).3, 2);
  assert!(poll_with(&mut reserve, &waker).is_pending());
  assert_eq!(reading(&subs[1]).3, 2, "it never left B's line");
  assert_eq!(reading(&subs[0]).1, 1, "it kept A's unit");

  assert_eq!(take(&subs[1]), Some(0));
  assert!(probe.take(), "B's unit is granted to it");
  assert!(!behind_probe.take(), "and not to the reserve behind it");
  assert!(matches!(
    poll_with(&mut reserve, &waker),
    Poll::Ready(Ok(_))
  ));
}

/// An entry of the merge's law: a channel's address, and the identity of its entry. One address
/// under two identities is a channel that left and subscribed again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Listed {
  address: usize,
  identity: usize,
}

/// What a send keeps by the two scans that the merge replaced: the longest prefix of `present`
/// whose every entry `mine` holds, by identity; and every entry of `mine` outside that prefix, in
/// `mine`'s order, which goes back.
fn scanned(mine: &[Listed], present: &[Listed]) -> (usize, Vec<Listed>) {
  let keep = present
    .iter()
    .take_while(|entry| mine.iter().any(|held| held.identity == entry.identity))
    .count();
  let back = mine
    .iter()
    .filter(|held| {
      !present
        .iter()
        .take(keep)
        .any(|entry| entry.identity == held.identity)
    })
    .copied()
    .collect();
  (keep, back)
}

/// A send's reconcile keeps what the two scans it replaced keep, and gives back the same units in
/// the same order. Over seeded pairs of lists in address order, with channels that left and joined
/// again among them, and every prefix of the first list as what the send holds, the merge answers
/// the scans' `keep` and their units given back. Some pairs hold one address under two
/// identities, where the merge must compare entries by identity and not by address.
#[test]
fn the_merge_keeps_what_the_scan_keeps() {
  let mut rng = crate::testing::Rng::new(0x5eed);
  let pairs = if cfg!(miri) { 64 } else { 4_096 };
  let mut twins = 0;
  for _ in 0..pairs {
    let (mut before, mut present) = (Vec::new(), Vec::new());
    for address in 0..1 + rng.below(9) {
      let held = !rng.one_in(3);
      if held {
        before.push(Listed {
          address,
          identity: 2 * address,
        });
      }
      if !rng.one_in(3) {
        // One time in four, a channel that the send held left and subscribed again.
        let rejoined = held && rng.one_in(4);
        twins += usize::from(rejoined);
        let identity = if held && !rejoined {
          2 * address
        } else {
          2 * address + 1
        };
        present.push(Listed { address, identity });
      }
    }
    for holds in 0..=before.len() {
      let mine = &before[..holds];
      let mut back = Vec::new();
      let keep = kept(
        mine,
        &present,
        |entry| entry.address,
        |one, other| one.identity == other.identity,
        |entry| back.push(*entry),
      );
      assert_eq!(
        (keep, back),
        scanned(mine, &present),
        "the merge and the scans disagree: the send holds {mine:?}, and the set is {present:?}"
      );
    }
  }
  assert!(
    twins > 0,
    "no pair held a channel that left and subscribed again"
  );
}

thread_local! {
  /// What the spies of this thread's law ask: whether the fan-out's lock is free now, and the own
  /// lock of the handle the law sends through.
  static LOCK_IS_FREE: RefCell<Option<Ask>> = const { RefCell::new(None) };
}

type Ask = Box<dyn Fn() -> bool>;

/// Takes the question back when the law ends, however it ends.
struct Asked;

impl Drop for Asked {
  fn drop(&mut self) {
    let ask = LOCK_IS_FREE.try_with(|ask| ask.borrow_mut().take());
    drop(ask);
  }
}

/// What the spies saw: each piece of the caller's code that ran, with whether the locks the law
/// asks of were free then.
type Seen = StdArc<StdMutex<Vec<(&'static str, bool)>>>;

fn note(seen: &Seen, what: &'static str) {
  let free = LOCK_IS_FREE
    .try_with(|ask| ask.borrow().as_ref().is_none_or(|ask| ask()))
    .unwrap_or(true);
  seen.lock().unwrap().push((what, free));
}

/// An item that tells of its `Clone` and its `Drop`.
struct Spy(Seen);

impl Clone for Spy {
  fn clone(&self) -> Self {
    note(&self.0, "an item's clone");
    Self(self.0.clone())
  }
}

impl Drop for Spy {
  fn drop(&mut self) {
    note(&self.0, "an item's drop");
  }
}

/// A policy that tells of its `stamp`.
struct SpyPolicy(Seen);

impl Policy<Three> for SpyPolicy {
  type Stamp = u64;

  fn stamp(&self) -> u64 {
    note(&self.0, "a stamp");
    0
  }

  fn owed(&self, _: &LaneView<Three, u64>) -> Option<Three> {
    None
  }
}

/// A waker that tells of its `clone`, its `wake` and its `drop`. `std::task::Wake` gives no hook
/// on `clone` or on `drop`, so the waker is built on a raw vtable.
#[allow(unsafe_code)]
mod wiretap {
  use std::{
    sync::Arc,
    task::{RawWaker, RawWakerVTable, Waker},
  };

  use super::{Seen, note};

  pub(super) struct Wiretap(pub(super) Seen);

  /// A waker over `tap`.
  pub(super) fn waker(tap: &Arc<Wiretap>) -> Waker {
    let data = Arc::into_raw(tap.clone());
    // SAFETY: every function of `VTABLE` takes `data` as an `Arc<Wiretap>` made by
    // `Arc::into_raw`, each waker holding one strong count: a clone adds one, and a wake or a
    // drop releases its own.
    unsafe { Waker::from_raw(raw(data)) }
  }

  const VTABLE: RawWakerVTable = RawWakerVTable::new(clone, wake, wake_by_ref, drop);

  fn raw(data: *const Wiretap) -> RawWaker {
    RawWaker::new(data.cast(), &VTABLE)
  }

  unsafe fn clone(data: *const ()) -> RawWaker {
    let tap = data.cast::<Wiretap>();
    // SAFETY: `data` is a live `Arc<Wiretap>` of this vtable, borrowed.
    note(unsafe { &(*tap).0 }, "a waker's clone");
    // SAFETY: as above; the new waker owns the count added here.
    unsafe { Arc::increment_strong_count(tap) };
    raw(tap)
  }

  unsafe fn wake(data: *const ()) {
    // SAFETY: this waker's own count, released here.
    let tap = unsafe { Arc::from_raw(data.cast::<Wiretap>()) };
    note(&tap.0, "a waker's wake");
  }

  unsafe fn wake_by_ref(data: *const ()) {
    // SAFETY: a live `Arc<Wiretap>` of this vtable, borrowed.
    note(unsafe { &(*data.cast::<Wiretap>()).0 }, "a waker's wake");
  }

  unsafe fn drop(data: *const ()) {
    // SAFETY: this waker's own count, released here.
    let tap = unsafe { Arc::from_raw(data.cast::<Wiretap>()) };
    note(&tap.0, "a waker's drop");
  }
}

type Spied = (
  Sender<Spy, Three, SpyPolicy>,
  Receiver<Spy, Three, SpyPolicy>,
);

/// A channel of three lanes of capacity 1, under a spying policy.
fn spied(seen: &Seen) -> Spied {
  let options = Options::from_fn(|_| LaneOptions::new(cap(1)));
  channel_with(options, SpyPolicy(seen.clone())).unwrap()
}

/// A commit wakes each subscriber's receive that waits, once. Sixteen subscribers, a receive
/// asleep in each under a waker of its own: the commit keeps each waker that its landings took
/// out of their places in that subscriber's slot, inline or on the heap. One `try_send`: each
/// waker was woken once, and each receive, polled again, takes the item.
#[test]
fn a_commit_wakes_each_waiting_subscriber_once() {
  let (broadcast, subs) = fanout::<u32>(&[1; 16]);
  let wakers: Vec<StdArc<Faults>> = subs
    .iter()
    .map(|_| StdArc::new(Faults::default()))
    .collect();
  let mut receives: Vec<_> = subs.iter().map(|sub| sub.rx.recv()).collect();
  for (receive, faults) in receives.iter_mut().zip(&wakers) {
    assert!(poll_with(receive, &faults.waker()).is_pending());
  }
  assert!(broadcast.try_send(Single, 7).is_ok());
  for (at, faults) in wakers.iter().enumerate() {
    assert_eq!(
      faults.wakes.load(SeqCst),
      1,
      "the receive at the subscriber in place {at} was woken once"
    );
  }
  let (_, fine) = Probe::new();
  for receive in &mut receives {
    let Poll::Ready(Ok(received)) = poll_with(receive, &fine) else {
      panic!("each subscriber holds the item");
    };
    assert_eq!(received.into_item(), 7);
  }
}

/// A handle keeps the slots of its last commit. Eight subscribers: the handle's first `try_send`
/// makes the heap slots of the three beyond the inline ones, and its next three make none. A
/// permit's own `send`, which has no handle in reach, makes them each time.
#[cfg(not(loom))]
#[test]
fn a_handle_keeps_the_slots_of_its_last_commit() {
  use super::shared::slots_made;

  let (broadcast, _subs) = fanout::<u32>(&[8; 8]);
  let made = slots_made();
  assert!(broadcast.try_send(Single, 0).is_ok());
  assert_eq!(
    slots_made(),
    made + 1,
    "the handle's first commit made its heap slots"
  );
  for item in 1..4 {
    assert!(broadcast.try_send(Single, item).is_ok());
  }
  assert_eq!(
    slots_made(),
    made + 1,
    "the handle's next three commits made none"
  );
  for item in 4..6 {
    let permit = broadcast.try_reserve(Single).unwrap();
    assert_eq!(permit.send(item), Ok(()));
  }
  assert_eq!(
    slots_made(),
    made + 3,
    "a permit's own send made its heap slots each time"
  );
}

/// A send that lets no waker go makes no `Wakes`. Two subscribers with room, and nobody waits
/// anywhere: a `try_send` through a handle that has seen no set yet; a `try_reserve` and its
/// permit's `send`; a `send` future polled to its answer and dropped; and a permit dropped unsent,
/// whose units go back to empty lines. None of them makes a `Wakes` on this thread.
#[cfg(not(loom))]
#[test]
fn a_send_that_lets_no_waker_go_makes_no_wakes() {
  let (broadcast, _subs) = fanout::<u32>(&[4, 4]);
  let made = crate::wake::made();
  assert!(broadcast.try_send(Single, 1).is_ok());
  let permit = broadcast.try_reserve(Single).unwrap();
  assert_eq!(permit.send(2), Ok(()));
  {
    let mut send = broadcast.send(Single, 3);
    assert!(matches!(
      poll_with(&mut send, core::task::Waker::noop()),
      Poll::Ready(Ok(()))
    ));
  }
  drop(broadcast.try_reserve(Single).unwrap());
  assert_eq!(
    crate::wake::made(),
    made,
    "a send that let no waker go made a `Wakes`"
  );
}

/// A send through a handle that has seen the set takes no lock of the fan-out's. Two subscribers
/// with room for four items, and one `try_send` through a handle, which takes the set under the
/// lock and tells the handle. Then, beside a held lock, through that handle: a `try_send`, a
/// `try_reserve` with its permit's `send`, and a `send` future polled to its answer. All three
/// finish while the lock is held, and each subscriber holds the four items.
#[cfg(not(loom))]
#[cfg_attr(miri, ignore = "real threads and a timeout")]
#[test]
fn a_send_through_a_handle_that_has_seen_the_set_takes_no_lock() {
  let (broadcast, subs) = fanout::<u32>(&[4, 4]);
  assert!(broadcast.try_send(Single, 0).is_ok());
  let (beside, sent) = crate::testing::beside_a_held_lock(&broadcast, || {
    let tried = broadcast.try_send(Single, 1).is_ok();
    let reserved = broadcast
      .try_reserve(Single)
      .is_ok_and(|permit| permit.send(2).is_ok());
    let mut send = broadcast.send(Single, 3);
    let awaited = matches!(
      poll_with(&mut send, core::task::Waker::noop()),
      Poll::Ready(Ok(()))
    );
    [tried, reserved, awaited]
  });
  assert!(
    beside,
    "a send through a handle that had seen the set waited for the fan-out's lock"
  );
  assert_eq!(
    sent, [true; 3],
    "each of the three sends took room in both subscribers"
  );
  for sub in &subs {
    let items: Vec<u32> = core::iter::from_fn(|| take(sub)).collect();
    assert_eq!(items, [0, 1, 2, 3], "each subscriber holds the four items");
  }
}

/// A handle learns the set that a send through it reconciles to. A send waits at a full
/// subscriber, and a third channel subscribes. The send, woken and polled again, takes the new set
/// under the lock, and tells its handle. Then, beside a held lock, a `try_reserve` through the
/// same handle begins with that set, and answers `Full`: the send holds the room of each subscriber
/// before the full one, and the full one is still full.
#[cfg(not(loom))]
#[cfg_attr(miri, ignore = "real threads and a timeout")]
#[test]
fn a_handle_learns_the_set_its_send_reconciles_to() {
  let (broadcast, subs) = fanout::<u32>(&[1, 1]);
  subs[1].tx.try_send(Single, 0).unwrap();
  let (probe, waker) = Probe::new();
  let mut send = broadcast.send(Single, 1);
  assert!(
    poll_with(&mut send, &waker).is_pending(),
    "the send waits at the second subscriber, which is full"
  );
  let third = join(&broadcast, 1);
  assert!(probe.take(), "the change woke the send");
  let reconciled = broadcast.reconciles();
  assert!(
    poll_with(&mut send, &waker).is_pending(),
    "the send waits on"
  );
  assert_eq!(
    broadcast.reconciles(),
    reconciled + 1,
    "the send took the new set"
  );
  let (beside, reserved) =
    crate::testing::beside_a_held_lock(&broadcast, || broadcast.try_reserve(Single).map(drop));
  assert!(
    beside,
    "a send through a handle whose send had reconciled to the set waited for the fan-out's lock"
  );
  assert_eq!(reserved, Err(TryReserveError::Full));
  drop(send);
  assert_eq!(broadcast.waiting(), 0);
  for sub in subs.iter().chain([&third]) {
    assert_eq!(reading(sub).1, 0, "a unit is still held");
  }
}

/// A send that begins after a leave takes nothing in the channel that left. One subscriber of
/// capacity 2. A permit through the handle is granted and kept, so that the list the handle saw
/// stays alive. The subscriber is taken out, and the hook of a walk's take is set to raise a flag.
/// A `try_reserve` through the handle pins that list, finds it unequal to the set's version, and
/// takes the present set: it answers `NoSubscribers`, and the flag is not raised.
#[cfg(not(loom))]
#[test]
fn a_send_that_begins_after_a_leave_takes_nothing_in_the_channel_that_left() {
  let (broadcast, subs) = fanout::<u32>(&[2]);
  let _hooks = Disarm(&broadcast);
  let permit = broadcast.try_reserve(Single).unwrap();
  assert!(broadcast.unsubscribe(subs[0].id));
  let raised = StdArc::new(AtomicBool::new(false));
  let flag = raised.clone();
  broadcast.after_a_take(move || flag.store(true, SeqCst));
  assert_eq!(
    broadcast.try_reserve(Single).map(drop),
    Err(TryReserveError::NoSubscribers)
  );
  assert!(
    !raised.load(SeqCst),
    "a send that began after a leave took a unit in the channel that left"
  );
  drop(permit);
  assert_eq!(
    reading(&subs[0]),
    (0, 0, 2, 0),
    "the channel's units are back"
  );
}

/// A handle whose list is gone begins under the lock. A handle sends, and a third channel
/// subscribes: nothing holds the list the handle saw any more, and its weak pointer pins nothing.
/// The handle's next send takes the present set under the lock, once, and lands in all three.
#[cfg(not(loom))]
#[test]
fn a_handle_whose_list_is_gone_begins_under_the_lock() {
  let (broadcast, subs) = fanout::<u32>(&[2, 2]);
  assert!(broadcast.try_send(Single, 1).is_ok());
  let third = join(&broadcast, 2);
  let reconciled = broadcast.reconciles();
  assert!(broadcast.try_send(Single, 2).is_ok());
  assert_eq!(
    broadcast.reconciles(),
    reconciled + 1,
    "the send took the present set under the lock, once"
  );
  for sub in &subs {
    assert_eq!((take(sub), take(sub)), (Some(1), Some(2)));
  }
  assert_eq!(
    take(&third),
    Some(2),
    "the send landed in the subscriber that joined"
  );
}

/// An idle handle keeps no subscriber's sender. A handle sends to a subscriber whose only sender
/// is the broadcast's, and so has seen the list that holds it. Once `unsubscribe` returns, that
/// channel reads closed: the handle's weak pointer holds no entry and no sender.
#[cfg(not(loom))]
#[test]
fn an_idle_handle_keeps_no_subscribers_sender() {
  let broadcast = Broadcast::<u32>::new();
  let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
  let id = broadcast.subscribe(tx).unwrap();
  assert!(broadcast.try_send(Single, 1).is_ok());
  assert!(broadcast.unsubscribe(id));
  assert!(
    rx.is_closed(),
    "an idle handle kept the sender of a subscriber that had left"
  );
}

/// A clone of a handle begins with what its source saw. A handle sends, and is cloned. The clone,
/// which has sent nothing, sends beside a held lock, and lands in both subscribers.
#[cfg(not(loom))]
#[cfg_attr(miri, ignore = "real threads and a timeout")]
#[test]
fn a_clone_of_a_handle_begins_with_what_its_source_saw() {
  let (broadcast, subs) = fanout::<u32>(&[2, 2]);
  assert!(broadcast.try_send(Single, 1).is_ok());
  let clone = broadcast.clone();
  let (beside, sent) =
    crate::testing::beside_a_held_lock(&broadcast, || clone.try_send(Single, 2).is_ok());
  assert!(
    beside,
    "a clone of a handle that had seen the set waited for the fan-out's lock"
  );
  assert!(sent, "the clone's send took room in both subscribers");
  for sub in &subs {
    assert_eq!((take(sub), take(sub)), (Some(1), Some(2)));
  }
}

/// None of the caller's code runs under the fan-out's lock, or under the own lock of a handle. An
/// item's `Clone` and `Drop`, a waker's `wake`, `clone` and `drop`, and a policy's `stamp` each
/// write down whether both locks are free when they run. They run over: a reserve that waits; a
/// `subscribe` and an `unsubscribe` with a send waiting; a departure at a reserve, and one at a
/// commit; and an `unsubscribe` that drops a channel's last sender, whose close wakes a receive.
/// Every one of them found the fan-out's lock free, and the own lock of the handle that every send
/// went through.
#[test]
fn none_of_the_callers_code_runs_under_the_lock() {
  let seen = Seen::default();
  let broadcast = StdArc::new(Broadcast::<Spy, Three, SpyPolicy>::new());
  let asked = broadcast.clone();
  LOCK_IS_FREE.with(|ask| {
    *ask.borrow_mut() = Some(Box::new(move || {
      asked.lock_is_free() && asked.handle_is_free()
    }))
  });
  let _asked = Asked;
  let tap = StdArc::new(wiretap::Wiretap(seen.clone()));
  let waker = wiretap::waker(&tap);

  // A reserve that waits: the later subscriber's lane is full.
  let (one, two) = (spied(&seen), spied(&seen));
  let one_id = broadcast.subscribe(one.0.clone()).unwrap();
  broadcast.subscribe(two.0.clone()).unwrap();
  let later = if broadcast.order()[1] == one_id {
    &one
  } else {
    &two
  };
  later.0.try_send(Three::B, Spy(seen.clone())).unwrap();
  let mut reserve = broadcast.reserve(Three::B);
  assert!(poll_with(&mut reserve, &waker).is_pending());

  // A `subscribe` and an `unsubscribe` with a send waiting.
  let third = spied(&seen);
  let third_id = broadcast.subscribe(third.0.clone()).unwrap();
  assert!(poll_with(&mut reserve, &waker).is_pending());
  assert!(broadcast.unsubscribe(third_id));
  assert!(poll_with(&mut reserve, &waker).is_pending());

  // A departure at a reserve: the waiting one's where its walk reaches the dead subscriber, and
  // else that of a reserve of another lane, which is free everywhere.
  let dead = spied(&seen);
  assert!(dead.1.close());
  let dead_id = broadcast.subscribe(dead.0.clone()).unwrap();
  assert!(poll_with(&mut reserve, &waker).is_pending());
  drop(broadcast.try_reserve(Three::A).unwrap());
  assert_eq!(broadcast.take_departed(), Some(dead_id));
  assert!(poll_with(&mut reserve, &waker).is_pending());

  // A departure at a commit: a subscriber that closes after the grant. Its copy comes back, and
  // is dropped.
  let dying = spied(&seen);
  let dying_id = broadcast.subscribe(dying.0.clone()).unwrap();
  assert!(poll_with(&mut reserve, &waker).is_pending());
  let permit = broadcast.try_reserve(Three::A).unwrap();
  assert!(dying.1.close());
  assert!(permit.send(Spy(seen.clone())).is_ok());
  assert_eq!(broadcast.take_departed(), Some(dying_id));
  drop(reserve);

  // An `unsubscribe` that drops a channel's last sender: the close that follows wakes a receive.
  let (only_sender, receiver) = spied(&seen);
  let last_id = broadcast.subscribe(only_sender).unwrap();
  let mut receive = receiver.recv();
  assert!(poll_with(&mut receive, &waker).is_pending());
  assert!(broadcast.unsubscribe(last_id));
  assert!(matches!(
    poll_with(&mut receive, &waker),
    Poll::Ready(Err(Ended(_)))
  ));

  let notes = seen.lock().unwrap().clone();
  for kind in [
    "an item's clone",
    "an item's drop",
    "a waker's clone",
    "a waker's wake",
    "a waker's drop",
    "a stamp",
  ] {
    assert!(
      notes.iter().any(|(what, _)| *what == kind),
      "the law ran {kind}"
    );
  }
  for (what, free) in notes {
    assert!(free, "{what} ran under the fan-out's lock, or its handle's");
  }
}

/// A waker whose drop panics loses no unit. A reserve holds A and waits at B, with a
/// waker whose drop panics; a second reserve waits at A. The first is dropped: the panic comes
/// out of the drop, and A's unit went to the second reserve first, whose waker was woken.
#[test]
fn a_dropped_reserve_gives_its_units_back_before_its_wakers_run() {
  let (broadcast, subs) = fanout::<u32>(&[1, 1]);
  subs[1].tx.try_send(Single, 0).unwrap();
  let faults = StdArc::new(Faults::default());
  let mut first = broadcast.reserve(Single);
  assert!(poll_with(&mut first, &faults.waker()).is_pending());
  let (probe, waker) = Probe::new();
  let mut second = subs[0].tx.reserve(Single);
  assert!(poll_with(&mut second, &waker).is_pending());

  faults.drop_panics.store(true, SeqCst);
  let dropped = catch_unwind(AssertUnwindSafe(move || drop(first)));
  faults.drop_panics.store(false, SeqCst);
  assert_eq!(
    dropped.map_err(message),
    Err("a waker's drop panics".to_owned()),
    "the panic comes out of the drop"
  );
  assert!(
    probe.take(),
    "A's unit went to the second reserve, whose waker was woken"
  );
  assert!(matches!(poll_with(&mut second, &waker), Poll::Ready(Ok(_))));
  assert_eq!(reading(&subs[0]), (0, 0, 1, 0), "A's unit came back once");
  assert_eq!(reading(&subs[1]).3, 0, "B's line is left");
  assert_eq!(broadcast.waiting(), 0);
}

/// A waker that panics after a commit costs no unit and no item. Three subscribers, a
/// receive in line at each, and the first one's waker panics. The panic comes out of `send`;
/// every subscriber holds the item; every other waker ran; and each lane's item and room add up
/// to its capacity.
#[test]
fn a_waker_that_panics_after_a_commit_costs_nothing() {
  let (broadcast, subs) = fanout::<u32>(&[1, 1, 1]);
  let faults = StdArc::new(Faults::default());
  let mut first = subs[0].rx.recv();
  assert!(poll_with(&mut first, &faults.waker()).is_pending());
  let (second_probe, second_waker) = Probe::new();
  let mut second = subs[1].rx.recv();
  assert!(poll_with(&mut second, &second_waker).is_pending());
  let (third_probe, third_waker) = Probe::new();
  let mut third = subs[2].rx.recv();
  assert!(poll_with(&mut third, &third_waker).is_pending());
  let permit = broadcast.try_reserve(Single).unwrap();

  faults.wake_panics.store(true, SeqCst);
  let sent = catch_unwind(AssertUnwindSafe(move || permit.send(7)));
  faults.wake_panics.store(false, SeqCst);
  assert_eq!(
    sent.map(|_| ()).map_err(message),
    Err("a waker's wake panics".to_owned())
  );
  assert!(
    second_probe.take() && third_probe.take(),
    "every other waker ran"
  );
  for sub in &subs {
    let (queued, _, remaining, _) = reading(sub);
    assert_eq!(
      (queued, queued + remaining),
      (1, 1),
      "it holds the item, and its item and its room add up to its capacity"
    );
  }
  drop((first, second, third));
}

/// A reconcile switches its record after its give-back, and before its wakers. A, B and
/// C of capacity 1; a reserve holds A and B and waits at C; a plain reserve waits at B, with a
/// waker whose `wake` panics. `unsubscribe(B)`, and the reserve is polled: its reconcile gives B's
/// unit to the plain reserve, whose waker panics out of the poll. The reserve is dropped. B's unit
/// went back once: the plain reserve's next poll takes its grant, and B has no room beside it.
#[test]
fn a_reconcile_whose_waker_panics_gives_no_unit_back_twice() {
  let (broadcast, subs) = fanout::<u32>(&[1, 1, 1]);
  subs[2].tx.try_send(Single, 0).unwrap();
  let (_, waker) = Probe::new();
  let mut reserve = broadcast.reserve(Single);
  assert!(poll_with(&mut reserve, &waker).is_pending());
  let faults = StdArc::new(Faults::default());
  let mut plain = subs[1].tx.reserve(Single);
  assert!(poll_with(&mut plain, &faults.waker()).is_pending());

  assert!(broadcast.unsubscribe(subs[1].id));
  faults.wake_panics.store(true, SeqCst);
  let polled = catch_unwind(AssertUnwindSafe(|| {
    poll_with(&mut reserve, &waker).is_pending()
  }));
  faults.wake_panics.store(false, SeqCst);
  assert_eq!(
    polled.map_err(message),
    Err("a waker's wake panics".to_owned()),
    "the panic comes out of the poll"
  );
  drop(reserve);

  let (_, fine) = Probe::new();
  let Poll::Ready(Ok(granted)) = poll_with(&mut plain, &fine) else {
    panic!("B's unit was granted to the plain reserve");
  };
  assert_eq!(
    reading(&subs[1]).2,
    0,
    "B's unit went back once: nothing remains beside the grant"
  );
  assert_eq!(
    subs[1].tx.try_reserve(Single).unwrap_err(),
    crate::TryReserveError::Full
  );
  drop(granted);
  assert_eq!(reading(&subs[0]), (0, 0, 1, 0), "A's unit came back once");
  assert_eq!(reading(&subs[2]).3, 0, "C's line is left");
  assert_eq!(broadcast.waiting(), 0);
}

/// The wait touches no place that a change has notified. A, B and C, with B full; a
/// reserve sleeps at B, in the list. It is polled with another waker, whose `clone` unsubscribes
/// C: a change between the poll's first read of the version and its wait. No assertion trips. The
/// reserve reconciles in that same poll, and lets go of C; it is in the list again; and a later
/// change wakes it, by the waker it was last polled with.
#[test]
fn the_wait_reads_the_version_before_it_touches_its_place() {
  let (broadcast, subs) = fanout::<u32>(&[1, 1, 1]);
  subs[1].tx.try_send(Single, 0).unwrap();
  let (probe, waker) = Probe::new();
  let mut reserve = broadcast.reserve(Single);
  assert!(poll_with(&mut reserve, &waker).is_pending());
  assert_eq!(broadcast.waiting(), 1);

  let faults = StdArc::new(Faults::default());
  let changing = broadcast.clone();
  let leaving = subs[2].id;
  *faults.on_clone.lock().unwrap() = Some(Box::new(move || {
    assert!(changing.unsubscribe(leaving));
  }));
  assert!(poll_with(&mut reserve, &faults.waker()).is_pending());
  assert!(
    probe.take(),
    "the change woke the waker the send slept with"
  );
  assert_eq!(
    subs[2].tx.sender_count(),
    1,
    "the send reconciled in that poll, and let go of the subscriber that left"
  );
  assert_eq!(broadcast.waiting(), 1, "it is in the list again");
  assert_eq!((reading(&subs[0]).1, reading(&subs[1]).3), (1, 1));

  let newcomer = join(&broadcast, 1);
  assert_eq!(
    faults.wakes.load(SeqCst),
    1,
    "a later change wakes it, by the waker it was last polled with"
  );
  drop(reserve);
  assert_eq!(reading(&newcomer), (0, 0, 1, 0));
  assert_eq!(broadcast.waiting(), 0);
}

/// A change's wakes run right after its lock. A reserve sleeps, in the list. Another
/// producer's permit loses a subscriber after its grant, and is sent: the commit marks the
/// departure, and the copy that came back panics in its `Drop`. The sleeping reserve was woken
/// all the same: the mark's wakes ran before the copy was dropped.
#[test]
fn a_departure_at_a_commit_wakes_the_sends_that_wait() {
  let (broadcast, subs) = fanout::<Tracked>(&[1, 1]);
  let permit = broadcast.try_reserve(Single).unwrap();
  let (probe, waker) = Probe::new();
  let mut reserve = broadcast.reserve(Single);
  assert!(poll_with(&mut reserve, &waker).is_pending());
  assert_eq!(broadcast.waiting(), 1);

  assert!(subs[1].rx.close());
  let book = StdArc::new(Book::default());
  // The last subscriber's copy is the original: it is the one that comes back.
  book.drop_panics_at.store(1, SeqCst);
  let item = Tracked::original(&book);
  let sent = catch_unwind(AssertUnwindSafe(move || permit.send(item)));
  book.drop_panics_at.store(0, SeqCst);
  assert_eq!(
    sent.map(|_| ()).map_err(message),
    Err("a copy's drop panics".to_owned())
  );
  assert!(
    probe.take(),
    "the departure's wakes ran before the copy that came back was dropped"
  );
  assert_eq!(broadcast.take_departed(), Some(subs[1].id));
  assert_eq!(reading(&subs[0]).0, 1, "the survivor holds the item");
  drop(reserve);
}

/// Arms `faults` so that each of its next clones runs the next of `steps`.
fn chain(faults: &StdArc<Faults>, mut steps: VecDeque<Box<dyn FnOnce() + Send>>) {
  let Some(step) = steps.pop_front() else {
    return;
  };
  let again = StdArc::downgrade(faults);
  *faults.on_clone.lock().unwrap() = Some(Box::new(move || {
    step();
    if let Some(faults) = again.upgrade() {
      chain(&faults, steps);
    }
  }));
}

/// Each call of the channel's reserve poll has a `Spare` of its own. Three subscribers,
/// each full when the walk first looks; the waker's `clone` takes an item out of the subscriber
/// the walk stands at, so that each call keeps one waker it no longer needs. The walk holds three
/// units, and no assertion trips: no call was handed another call's wakers.
#[test]
fn each_reserve_of_a_walk_keeps_its_own_spare_wakers() {
  let (broadcast, subs) = fanout::<u32>(&[1, 1, 1]);
  let mut steps: VecDeque<Box<dyn FnOnce() + Send>> = VecDeque::new();
  for sub in &subs {
    sub.tx.try_send(Single, 0).unwrap();
    let rx = sub.rx.clone();
    steps.push_back(Box::new(move || drop(rx.try_recv())));
  }
  let faults = StdArc::new(Faults::default());
  chain(&faults, steps);

  let mut reserve = broadcast.reserve(Single);
  let Poll::Ready(Ok(permit)) = poll_with(&mut reserve, &faults.waker()) else {
    panic!("each subscriber's room came back as the walk reached it");
  };
  for sub in &subs {
    assert_eq!(reading(sub), (0, 1, 0, 0), "the walk holds its unit");
  }
  drop(permit);
}

/// The handles cross threads where a `Sender` does, the reserve is `Unpin`, and the permit
/// and the reserve show themselves. A law of the compiler's: it holds where this compiles. It is
/// of std's build: loom's stand-ins for the locks and the counts promise no auto trait.
#[cfg(not(loom))]
#[test]
fn the_handles_cross_threads_where_a_sender_does() {
  type Permit = super::Permit<u32, Single, DefaultPolicy<Single>>;
  type Reserve = super::Reserve<'static, u32, Single, DefaultPolicy<Single>>;

  fn crosses<X: Send + Sync>() {}
  fn unpinned<X: Unpin>() {}
  fn shows<X: core::fmt::Debug>() {}

  crosses::<Sender<u32>>();
  crosses::<Broadcast<u32>>();
  crosses::<Permit>();
  crosses::<Reserve>();
  unpinned::<Reserve>();
  shows::<Permit>();
  shows::<Reserve>();
}

/// A `Broadcast` crosses `catch_unwind` under either lock, as it did when std's lock was its only
/// one. A law of the compiler's: for every item, lane vocabulary and policy, a function generic
/// over them, with the struct's bounds and no other, asks for both traits of the broadcast, and it
/// compiles. And the caller's own line: a `try_send` inside `catch_unwind`, on a broadcast with no
/// subscriber, answers that error.
#[test]
fn a_broadcast_crosses_an_unwind_under_either_lock() {
  fn both<X: core::panic::UnwindSafe + core::panic::RefUnwindSafe>() {}
  fn for_every<T, L: Lane, Y: Policy<L>>() {
    both::<Broadcast<T, L, Y>>();
  }
  for_every::<u32, Single, DefaultPolicy<Single>>();
  let broadcast = Broadcast::<u32>::new();
  let sent = catch_unwind(|| broadcast.try_send(Single, 7));
  assert!(matches!(sent, Ok(Err(_))));
}

/// The fan-out's files reach a channel only through the channel's doors that answer their wakers,
/// and give back through one `Drop`, the record's. Read from the text of `shared.rs` and of the
/// hold's module: neither names the values whose drop runs a waker inside a give-back or a leave,
/// a channel's permit, an owned wait, a unit; neither calls the channel's commit nor the free
/// `wake`. Each has the `Drop`s it names and no other: in `shared.rs` the record's, which is the
/// fan-out's one give-back, and a commit's guard's, which wakes and gives nothing back; in the
/// hold's module the hold's, which gives nothing back either. So no `Drop` but the record's names
/// a door of a channel that gives a unit back. Each reaches a subscriber's sender only for its
/// channel's shared state, or to ask whether two senders are of one channel: a sender's own doors
/// make those same values, which a call need not name. And the hold's module and the cells' module
/// have no child, which would read all that each keeps private.
#[test]
fn the_fan_out_reaches_a_channel_through_its_doors_alone() {
  for (file, source, drops) in [
    (
      "broadcast/shared.rs",
      include_str!("../shared.rs"),
      &["Record", "Owed"][..],
    ),
    (
      "broadcast/shared/hold.rs",
      include_str!("../shared/hold.rs"),
      &["Hold"][..],
    ),
  ] {
    for word in [
      ".commit(",
      "fn commit",
      "permit::",
      "crate::Permit",
      "Permit as",
      "OwnedPermit",
      "OwnedWait",
      "ReserveOwned",
      "Unit::",
      "Unit<",
      "wake::wake",
      "wake::*",
    ] {
      assert!(!source.contains(word), "`{file}` names `{word}`");
    }
    for list in source.split("wake::{").skip(1) {
      let items = list.split('}').next().unwrap_or_default();
      for item in items.split(',').map(str::trim) {
        assert!(
          item != "wake" && !item.starts_with("wake as"),
          "`{file}` takes the free `wake` from `wake::{{{items}}}`"
        );
      }
    }
    // Each `Drop` of the file, by its type's name, with the text of its impl.
    let impls: Vec<(&str, &str)> = source
      .split("Drop for ")
      .skip(1)
      .map(|rest| {
        let name = rest.split(['<', ' ']).next().unwrap_or_default();
        (name, rest.split("\n}\n").next().unwrap_or_default())
      })
      .collect();
    let names: Vec<&str> = impls.iter().map(|(name, _)| *name).collect();
    assert_eq!(
      names, drops,
      "`{file}` has the `Drop`s it names, and no other"
    );
    for (name, body) in impls {
      if name == "Record" {
        continue;
      }
      for door in ["release", "leave_reserve"] {
        assert!(
          !body.contains(door),
          "`{file}`: the drop of `{name}` gives back, through `{door}`"
        );
      }
    }
    // Read with the white space taken out, so that a call broken over lines is read as one.
    let dense: String = source.split_whitespace().collect();
    for after in dense.split(".sender.").skip(1) {
      let door: String = after.chars().take(24).collect();
      assert!(
        after.starts_with("shared()") || after.starts_with("same_channel("),
        "`{file}` calls a door of a subscriber's sender: `.sender.{door}`"
      );
    }
  }
  for (file, source) in [
    (
      "broadcast/shared/hold.rs",
      include_str!("../shared/hold.rs"),
    ),
    ("sync/seq.rs", include_str!("../../sync/seq.rs")),
  ] {
    assert!(!source.contains("mod "), "`{file}` has a child module");
  }
}

/// An id of another broadcast is no subscriber here. Two broadcasts, one subscriber each:
/// neither takes the other's subscriber out by its id.
#[test]
fn an_id_of_another_broadcast_names_nobody_here() {
  let first = Broadcast::<u32>::new();
  let second = Broadcast::<u32>::new();
  let (tx_a, _rx_a) = bounded::<u32>(cap(1)).unwrap();
  let (tx_b, _rx_b) = bounded::<u32>(cap(1)).unwrap();
  let mine = first.subscribe(tx_a).unwrap();
  let theirs = second.subscribe(tx_b).unwrap();
  assert_ne!(mine, theirs);
  assert!(
    !first.unsubscribe(theirs),
    "the id is a subscriber of another broadcast"
  );
  assert!(!second.unsubscribe(mine));
  assert_eq!(
    (first.subscriber_count(), second.subscriber_count()),
    (1, 1)
  );
}

/// A subscriber's id is given once. Two steps of a counter give two ids. A counter gives its last
/// id, and then none, however often it is asked: it never wraps onto an id that it gave before.
#[test]
fn a_subscriber_id_is_given_once() {
  use core::sync::atomic::AtomicU64;

  let counter = AtomicU64::new(0);
  let first = take_id(&counter);
  let second = take_id(&counter);
  assert!(first.is_some() && second.is_some());
  assert_ne!(first, second, "two steps give two ids");
  let counter = AtomicU64::new(u64::MAX - 1);
  assert!(take_id(&counter).is_some(), "the last id is given");
  assert_eq!(take_id(&counter), None, "a spent counter gives no id");
  assert_eq!(take_id(&counter), None, "and it stays spent");
}

/// A commit pairs each subscriber with its own stamp. Two subscribers of three lanes, each
/// under its own policy value, which counts its stamps. Lane B is express in one, and takes
/// stamps in the other. One item is sent on B: both hold it; the policy of the subscriber whose
/// B takes stamps made one stamp, and the other none. Each stamp was read from the policy of the
/// channel it was pushed into.
#[test]
fn a_commit_pairs_each_subscriber_with_its_own_stamp() {
  let broadcast = Broadcast::<u32, Three, Stamper>::new();
  let express = join_three(&broadcast, 2);
  let stamped = join_three(&broadcast, 0);
  let permit = broadcast.try_reserve(Three::B).unwrap();
  assert_eq!(permit.send(7), Ok(()));
  for sub in [&express, &stamped] {
    assert_eq!(
      sub.tx.snapshot().queued(Three::B),
      1,
      "both subscribers hold the item"
    );
  }
  assert_eq!(
    stamped.tx.policy().stamps.load(SeqCst),
    1,
    "the lane that takes stamps took one, from its own policy"
  );
  assert_eq!(
    express.tx.policy().stamps.load(SeqCst),
    0,
    "the express lane's policy was not asked"
  );
  assert_eq!(
    stamped
      .rx
      .try_recv()
      .unwrap()
      .map(|received| received.into_item()),
    Some(7)
  );
  assert_eq!(
    express
      .rx
      .try_recv()
      .unwrap()
      .map(|received| received.into_item()),
    Some(7)
  );
}

/// The errors of the fan-out's doors are twins of the channel's: each says by name why the door
/// refused, a send's hands its item back, and none shows the item.
#[test]
fn the_errors_say_why_by_name() {
  fn is_an_error<E: core::error::Error>(_: &E) {}

  assert_eq!(
    NoSubscribers::new().to_string(),
    "the broadcast has no subscriber"
  );
  assert_eq!(
    TryReserveError::Full.to_string(),
    "a subscriber's lane is full"
  );
  assert_eq!(
    TryReserveError::NoSubscribers.to_string(),
    NoSubscribers::new().to_string()
  );
  let refused = SendError(7_u32);
  assert_eq!(
    refused.to_string(),
    "sending through a broadcast with no subscriber"
  );
  assert_eq!(format!("{refused:?}"), "SendError { .. }");
  is_an_error(&NoSubscribers::new());
  is_an_error(&TryReserveError::Full);
  is_an_error(&refused);
  assert_eq!(refused.into_inner(), 7);
}

/// A clone is another handle on the same subscribers, and `Default` is `new`.
#[test]
fn clones_share_the_subscribers() {
  let broadcast = Broadcast::<u32>::default();
  let other = broadcast.clone();
  let (tx, _rx) = bounded::<u32>(cap(1)).unwrap();
  let id = other.subscribe(tx).unwrap();
  assert_eq!(broadcast.subscriber_count(), 1);
  assert!(broadcast.unsubscribe(id));
  assert_eq!(other.subscriber_count(), 0);
}

/// A waker that counts its wakes, and those of its clones.
struct Counts(AtomicUsize);

impl std::task::Wake for Counts {
  fn wake(self: StdArc<Self>) {
    self.wake_by_ref();
  }

  fn wake_by_ref(self: &StdArc<Self>) {
    self.0.fetch_add(1, SeqCst);
  }
}

/// The first wake of a change's dispatch: it puts `count` places, each with a clone of `later`,
/// in the list of waiting sends, and notifies them as a later change does before its own dispatch.
struct Hook {
  broadcast: Broadcast<u32>,
  later: core::task::Waker,
  count: usize,
}

impl std::task::Wake for Hook {
  fn wake(self: StdArc<Self>) {
    self.wake_by_ref();
  }

  fn wake_by_ref(self: &StdArc<Self>) {
    let wakers = (0..self.count).map(|_| self.later.clone()).collect();
    self.broadcast.listen_by_hand(wakers);
    self.broadcast.notify_by_hand();
  }
}

/// A change's dispatch takes out no more wakes than its first look finds owed: the notice of a
/// later change, left between its chunks, stays owed where no other dispatch took any of those
/// counted, and keeps the first dispatch going no longer.
///
/// A full chunk of places waits in the list of waiting sends, the first of them a hook's. A
/// `subscribe` notifies them all, and its dispatch takes them out in one chunk. The hook, woken
/// first, puts another chunk of places in the list and notifies them, as a later change does
/// before its own dispatch. The `subscribe` returns having woken none of those; that later
/// change's dispatch, made here by hand, then wakes each of them once.
#[test]
fn a_changes_dispatch_takes_no_wake_that_a_later_change_left_owed() {
  let chunk = crate::waiters::CHUNK;
  let broadcast = Broadcast::<u32>::new();
  let early = StdArc::new(Counts(AtomicUsize::new(0)));
  let later = StdArc::new(Counts(AtomicUsize::new(0)));
  let hook = core::task::Waker::from(StdArc::new(Hook {
    broadcast: broadcast.clone(),
    later: core::task::Waker::from(later.clone()),
    count: chunk,
  }));
  let mut waiting = vec![hook];
  waiting.extend((1..chunk).map(|_| core::task::Waker::from(early.clone())));
  broadcast.listen_by_hand(waiting);
  let (tx, _rx) = bounded::<u32>(cap(1)).unwrap();
  broadcast.subscribe(tx).unwrap();
  let at_return = later.0.load(SeqCst);
  assert_eq!(
    early.0.load(SeqCst),
    chunk - 1,
    "the change woke every place it notified"
  );
  assert_eq!(
    at_return, 0,
    "a change's dispatch took the wakes that a later change left owed"
  );
  broadcast.dispatch_by_hand();
  assert_eq!(
    later.0.load(SeqCst),
    chunk,
    "a wake that the later change left owed was delivered by nobody"
  );
}
