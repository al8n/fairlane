//! The fan-out, differentially. A broadcast and a sequential model of it are driven by the
//! same seeded steps on one thread, and must agree after each.
//!
//! The model is one of the channel's reference models for each channel, the set of subscribers,
//! the departures with their setting and their count of names dropped untaken, and, for each send
//! in flight, what it holds: its snapshot, its prefix of units, and its place in a line. It states
//! the reserve's walk, the reconcile, the commit and the departures' bound a second time, as plain
//! sequential code. Its walks start under each of the three settings, and a step changes it.
//!
//! A waiting reserve is polled only once its waker was woken, as an executor would. After every
//! step the woken ones are polled until none is woken. Then no send may be left asleep on a set
//! that has changed, or beside a verdict that is its own.

use std::{sync::Arc as StdArc, task::Waker};

use super::*;
use crate::{
  Quota,
  broadcast::{Departures, Permit, Reserve},
  model::{Model, PermitId, Reserved, WaiterId},
  testing::Rng,
};

type Policy1 = DefaultPolicy<Single>;
type Channel = Model<u64, Single, ()>;

/// How many channels a walk has to subscribe.
const CHANNELS: usize = 5;

/// One subscription, as the model knows it: the channel, and the id the broadcast gave it. A
/// channel that left and subscribed again is another subscription.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Entry {
  channel: usize,
  id: SubscriberId,
}

/// The model of the fan-out.
struct Fan {
  channels: Vec<Channel>,
  /// Each channel's address: the order of the set.
  addresses: Vec<usize>,
  /// The present subscribers, in the order of their channels' addresses.
  present: Vec<Entry>,
  /// Moved by every change of the set.
  version: u64,
  /// The departures nobody has taken, oldest first.
  departed: VecDeque<SubscriberId>,
  /// The most names `departed` keeps: zero for `Discard`, `usize::MAX` for `All`.
  setting: usize,
  /// The names dropped untaken.
  missed: u64,
}

/// The most names a setting keeps.
fn kept_by(setting: Departures) -> usize {
  match setting {
    Departures::All => usize::MAX,
    Departures::Latest(bound) => bound.get(),
    Departures::Discard => 0,
  }
}

/// `Latest(n)`.
fn latest(n: usize) -> Departures {
  Departures::Latest(NonZeroUsize::new(n).unwrap())
}

impl Fan {
  fn subscribe(&mut self, channel: usize, id: SubscriberId) {
    let address = self.addresses[channel];
    let at = self
      .present
      .iter()
      .take_while(|entry| self.addresses[entry.channel] < address)
      .count();
    self.present.insert(at, Entry { channel, id });
    self.version += 1;
  }

  fn unsubscribe(&mut self, id: SubscriberId) -> bool {
    let Some(at) = self.present.iter().position(|entry| entry.id == id) else {
      return false;
    };
    self.present.remove(at);
    self.version += 1;
    true
  }

  /// A send found `entry`'s channel closed: it leaves, where it has not left, and is kept, or
  /// counted missed where the setting keeps none. The names beyond the setting are dropped then,
  /// under every setting.
  fn depart(&mut self, entry: Entry) {
    if let Some(at) = self.present.iter().position(|present| *present == entry) {
      self.present.remove(at);
      if self.setting == 0 {
        self.missed += 1;
      } else {
        self.departed.push_back(entry.id);
      }
      self.trim();
      self.version += 1;
    }
  }

  /// Drops the oldest names beyond the setting, each counted missed.
  fn trim(&mut self) {
    while self.departed.len() > self.setting {
      self.departed.pop_front();
      self.missed += 1;
    }
  }

  /// A take: the names beyond the setting dropped first, and then the oldest left.
  fn take(&mut self) -> Option<SubscriberId> {
    self.trim();
    self.departed.pop_front()
  }
}

/// What one send holds, in the model.
struct Held {
  /// Its subscribers, and the version they were taken at: `None` until the send begins.
  snapshot: Vec<Entry>,
  version: Option<u64>,
  /// One unit in each of the snapshot's first entries.
  units: Vec<PermitId>,
  /// Its place in the line of the entry after them.
  place: Option<WaiterId>,
}

/// What a walk of the model answered.
#[derive(Debug, PartialEq, Eq)]
enum Walked {
  Granted,
  Waiting,
  NoSubscribers,
}

impl Held {
  fn new() -> Self {
    Self {
      snapshot: Vec::new(),
      version: None,
      units: Vec::new(),
      place: None,
    }
  }

  /// The send takes the present set: it keeps the units of the longest prefix of the present set
  /// that it holds, gives every other unit back, and keeps its place where the entry it waits at
  /// is that prefix's next.
  fn reconcile(&mut self, fan: &mut Fan) {
    let present = fan.present.clone();
    let held = self.units.len();
    let keep = present
      .iter()
      .take_while(|entry| self.snapshot[..held].contains(entry))
      .count();
    let mut kept = Vec::new();
    for (entry, unit) in self.snapshot.iter().zip(self.units.drain(..)) {
      if present[..keep].contains(entry) {
        kept.push(unit);
      } else {
        fan.channels[entry.channel].drop_permit(unit);
      }
    }
    if let Some(waiter) = self.place.take() {
      let at = self.snapshot[held];
      if present.get(keep) == Some(&at) {
        self.place = Some(waiter);
      } else {
        fan.channels[at.channel].leave(waiter);
      }
    }
    self.snapshot = present;
    self.units = kept;
    self.version = Some(fan.version);
  }

  /// A reserve's poll: the walk to one unit in every subscriber.
  fn walk(&mut self, fan: &mut Fan) -> Walked {
    loop {
      if self.version != Some(fan.version) {
        self.reconcile(fan);
      }
      if self.snapshot.is_empty() {
        return Walked::NoSubscribers;
      }
      let mut closed = None;
      while let Some(&entry) = self.snapshot.get(self.units.len()) {
        let channel = &mut fan.channels[entry.channel];
        let unit = match self.place.take() {
          None => match channel.reserve(Single) {
            Reserved::Granted(unit) => Some(unit),
            Reserved::Waiting(waiter) => {
              self.place = Some(waiter);
              return Walked::Waiting;
            }
            Reserved::Closed => None,
          },
          Some(waiter) => match channel.verdict(waiter) {
            None => {
              self.place = Some(waiter);
              return Walked::Waiting;
            }
            Some(Ok(unit)) => Some(unit),
            Some(Err(Closed(_))) => None,
          },
        };
        match unit {
          Some(unit) => self.units.push(unit),
          None => {
            closed = Some(entry);
            break;
          }
        }
      }
      match closed {
        // The subscriber departs, and the send goes on.
        Some(entry) => {
          fan.depart(entry);
          self.reconcile(fan);
        }
        None => return Walked::Granted,
      }
    }
  }

  /// A reserve that never waits: all or nothing.
  fn try_walk(fan: &mut Fan) -> Result<Self, TryReserveError> {
    let mut send = Self::new();
    loop {
      if send.version != Some(fan.version) {
        send.reconcile(fan);
      }
      if send.snapshot.is_empty() {
        return Err(TryReserveError::NoSubscribers);
      }
      let mut closed = None;
      while let Some(&entry) = send.snapshot.get(send.units.len()) {
        match fan.channels[entry.channel].try_reserve(Single) {
          Ok(unit) => send.units.push(unit),
          Err(crate::TryReserveError::Full) => {
            send.give_up(fan);
            return Err(TryReserveError::Full);
          }
          Err(crate::TryReserveError::Closed) => {
            closed = Some(entry);
            break;
          }
        }
      }
      match closed {
        Some(entry) => {
          fan.depart(entry);
          send.reconcile(fan);
        }
        None => return Ok(send),
      }
    }
  }

  /// A send dropped: its units go back, and then it leaves its line.
  fn give_up(self, fan: &mut Fan) {
    let held = self.units.len();
    for (entry, unit) in self.snapshot.iter().zip(self.units) {
      fan.channels[entry.channel].drop_permit(unit);
    }
    if let Some(waiter) = self.place {
      let at = self.snapshot[held];
      fan.channels[at.channel].leave(waiter);
    }
  }

  /// A permit's commit: each subscriber that has not left takes the item, or refuses it and
  /// departs. Answers whether any took it.
  fn send(self, fan: &mut Fan, item: u64) -> bool {
    let mut landed = false;
    let mut refused = Vec::new();
    for (&entry, unit) in self.snapshot.iter().zip(self.units) {
      let left = !fan.present.contains(&entry);
      let channel = &mut fan.channels[entry.channel];
      if left {
        channel.drop_permit(unit);
      } else if channel.send(unit, item, ()).is_ok() {
        landed = true;
      } else {
        refused.push(entry);
      }
    }
    for entry in refused {
      fan.depart(entry);
    }
    landed
  }
}

/// A reserve that waits, on both sides.
struct Waiting<'a> {
  future: Reserve<'a, u64, Single, Policy1>,
  probe: StdArc<Probe>,
  waker: Waker,
  /// Woken, and not polled since.
  woken: bool,
  model: Held,
}

/// A permit, on both sides.
struct Granted {
  permit: Permit<u64, Single, Policy1>,
  model: Held,
}

fn walk(seed: u64, steps: usize) {
  let mut rng = Rng::new(seed);
  let capacities: Vec<usize> = (0..CHANNELS).map(|_| 1 + rng.below(2)).collect();
  let channels: Vec<(Sender<u64>, Receiver<u64>)> = capacities
    .iter()
    .map(|&capacity| bounded::<u64>(cap(capacity)).unwrap())
    .collect();
  let mut fan = Fan {
    channels: capacities
      .iter()
      .map(|&capacity| Channel::new(&Options::from_fn(|Single| LaneOptions::new(cap(capacity)))))
      .collect(),
    addresses: channels
      .iter()
      .map(|(tx, _)| tx.shared().address())
      .collect(),
    present: Vec::new(),
    version: 0,
    departed: VecDeque::new(),
    setting: 0,
    missed: 0,
  };
  // The order of the set is the channels' addresses, which differ from one run to the next: a
  // failure says which order it walked.
  let mut by_address: Vec<usize> = (0..CHANNELS).collect();
  by_address.sort_by_key(|&channel| fan.addresses[channel]);
  // Each walk starts under one of the three settings, by its seed.
  let start = [Departures::All, latest(3), Departures::Discard][(seed % 3) as usize];
  fan.setting = kept_by(start);
  let broadcast = Broadcast::<u64>::with_departures(start);
  let mut waiting: Vec<Waiting<'_>> = Vec::new();
  let mut granted: Vec<Granted> = Vec::new();
  let mut gone: Vec<SubscriberId> = Vec::new();
  let mut next_item = 0_u64;

  for step in 0..steps {
    let at = format!("seed {seed}, step {step}, channels by address {by_address:?}");
    let mut changed = false;
    match rng.below(18) {
      0 | 1 => match (broadcast.try_reserve(Single), Held::try_walk(&mut fan)) {
        (Ok(permit), Ok(model)) => granted.push(Granted { permit, model }),
        (Err(ours), Err(theirs)) => assert_eq!(ours, theirs, "try_reserve, {at}"),
        (ours, theirs) => panic!("try_reserve: {:?} for {:?}, {at}", ours.err(), theirs.err()),
      },
      2..=4 if waiting.len() < 4 => {
        let (probe, waker) = Probe::new();
        let mut future = broadcast.reserve(Single);
        let mut model = Held::new();
        match (poll_with(&mut future, &waker), model.walk(&mut fan)) {
          (Poll::Ready(Ok(permit)), Walked::Granted) => granted.push(Granted { permit, model }),
          (Poll::Ready(Err(NoSubscribers(_))), Walked::NoSubscribers) => {}
          (Poll::Pending, Walked::Waiting) => waiting.push(Waiting {
            future,
            probe,
            waker,
            woken: false,
            model,
          }),
          (ours, theirs) => panic!("reserve: ready {} for {theirs:?}, {at}", ours.is_ready()),
        }
      }
      5 if !waiting.is_empty() => {
        let Waiting { future, model, .. } = waiting.swap_remove(rng.below(waiting.len()));
        drop(future);
        model.give_up(&mut fan);
      }
      6 | 7 if !granted.is_empty() => {
        let Granted { permit, model } = granted.swap_remove(rng.below(granted.len()));
        next_item += 1;
        let landed = model.send(&mut fan, next_item);
        match permit.send(next_item) {
          Ok(()) => assert!(landed, "a send landed where the model's did not, {at}"),
          Err(SendError(item)) => {
            assert!(!landed, "a send landed nowhere, and the model's did, {at}");
            assert_eq!(item, next_item, "{at}");
          }
        }
      }
      8 if !granted.is_empty() => {
        let Granted { permit, model } = granted.swap_remove(rng.below(granted.len()));
        drop(permit);
        model.give_up(&mut fan);
      }
      9..=11 => {
        let channel = rng.below(CHANNELS);
        let subscribed = fan
          .present
          .iter()
          .find(|entry| entry.channel == channel)
          .map(|entry| entry.id);
        match (broadcast.subscribe(channels[channel].0.clone()), subscribed) {
          (Ok(id), None) => {
            fan.subscribe(channel, id);
            changed = true;
          }
          (Err(refused), Some(id)) => assert_eq!(refused.id(), id, "subscribe, {at}"),
          (ours, theirs) => panic!(
            "subscribe: {:?} for {theirs:?}, {at}",
            ours.map_err(|refused| refused.id())
          ),
        }
      }
      12 if !fan.present.is_empty() => {
        let entry = fan.present[rng.below(fan.present.len())];
        assert!(broadcast.unsubscribe(entry.id), "unsubscribe, {at}");
        assert!(fan.unsubscribe(entry.id));
        gone.push(entry.id);
        changed = true;
      }
      13 if !gone.is_empty() => {
        let id = gone[rng.below(gone.len())];
        assert!(
          !broadcast.unsubscribe(id),
          "an id that left names nobody, {at}"
        );
        for pending in &waiting {
          assert!(
            !pending.probe.take(),
            "a refused `unsubscribe` woke a send, {at}"
          );
        }
      }
      14 | 15 => {
        let channel = rng.below(CHANNELS);
        let ended = fan.channels[channel].ended(&Quota::up_to(1));
        let theirs = fan.channels[channel]
          .recv_many(&Quota::up_to(1), (), &Strict)
          .pop()
          .map(|taken| (taken.ordinal, taken.item));
        match channels[channel].1.try_recv() {
          Ok(received) => assert_eq!(
            received.map(|received| (received.ordinal(), received.into_item())),
            theirs,
            "try_recv, {at}"
          ),
          Err(Ended(_)) => assert!(ended && theirs.is_none(), "try_recv ended early, {at}"),
        }
      }
      16 if rng.one_in(3) => {
        let channel = rng.below(CHANNELS);
        channels[channel].0.close();
        fan.channels[channel].close();
      }
      17 => {
        let setting = [Departures::All, latest(1), latest(2), Departures::Discard][rng.below(4)];
        broadcast.set_departures(setting);
        fan.setting = kept_by(setting);
      }
      _ => assert_eq!(broadcast.take_departed(), fan.take(), "take_departed, {at}"),
    }

    // A change of the set wakes every send that waits.
    if changed {
      for pending in &mut waiting {
        pending.woken |= pending.probe.take();
        assert!(pending.woken, "a change woke no send that waits, {at}");
      }
    }

    // Quiescence: poll every woken reserve until none is woken.
    loop {
      let mut woke = false;
      let mut still = Vec::new();
      for mut pending in waiting.drain(..) {
        pending.woken |= pending.probe.take();
        if !pending.woken {
          still.push(pending);
          continue;
        }
        woke = true;
        pending.woken = false;
        match (
          poll_with(&mut pending.future, &pending.waker),
          pending.model.walk(&mut fan),
        ) {
          (Poll::Pending, Walked::Waiting) => still.push(pending),
          (Poll::Ready(Ok(permit)), Walked::Granted) => granted.push(Granted {
            permit,
            model: pending.model,
          }),
          (Poll::Ready(Err(NoSubscribers(_))), Walked::NoSubscribers) => {}
          (ours, theirs) => panic!(
            "a woken reserve: ready {} for {theirs:?}, {at}",
            ours.is_ready()
          ),
        }
      }
      waiting = still;
      if !woke {
        break;
      }
    }

    // No send sleeps on a set that has changed, or beside a verdict that is its own.
    for pending in &waiting {
      let model = &pending.model;
      assert_eq!(
        model.version,
        Some(fan.version),
        "a send sleeps on a set that has changed, {at}"
      );
      let entry = model.snapshot[model.units.len()];
      let place = model.place.expect("a send that waits has a place");
      assert_eq!(
        fan.channels[entry.channel].verdict(place),
        None,
        "a send sleeps beside its verdict, {at}"
      );
    }

    // Both sides agree: every channel, the set, and the list of waiting sends.
    for (channel, (tx, _)) in channels.iter().enumerate() {
      let ours = tx.snapshot();
      let theirs = fan.channels[channel].counts(Single);
      assert_eq!(
        (
          ours.queued(Single),
          ours.reserved(Single),
          ours.remaining(Single),
          ours.senders_waiting(Single),
          ours.committed(Single),
          ours.received(Single),
          ours.is_closed(),
        ),
        (
          theirs.queued,
          theirs.reserved,
          theirs.remaining,
          theirs.senders_waiting,
          theirs.committed,
          theirs.received,
          theirs.closed,
        ),
        "channel {channel}, {at}"
      );
    }
    assert_eq!(
      kept_by(broadcast.departures()),
      fan.setting,
      "the departures' setting, {at}"
    );
    assert_eq!(
      broadcast.missed_departures(),
      fan.missed,
      "the departures dropped untaken, {at}"
    );
    let order: Vec<SubscriberId> = fan.present.iter().map(|entry| entry.id).collect();
    assert_eq!(broadcast.order(), order, "the set, {at}");
    assert_eq!(broadcast.subscriber_count(), order.len(), "{at}");
    assert_eq!(broadcast.waiting(), waiting.len(), "{at}");
  }
  drop(waiting);
  drop(granted);
}

#[test]
#[cfg_attr(miri, ignore)]
fn differential_fan_out() {
  for seed in 0..300 {
    walk(seed, 150);
  }
}

#[test]
fn differential_fan_out_one_seed() {
  walk(11, 80);
}
