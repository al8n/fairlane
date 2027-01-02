use core::fmt;

use crate::lane::{Lane, PerLane};

/// A reading of a channel's queues, lane by lane.
///
/// - [`committed`](Self::committed), [`received`](Self::received),
///   [`senders_waiting`](Self::senders_waiting) and
///   [`receivers_waiting`](Self::receivers_waiting) are each one reading of its own counter, exact
///   for that counter at the instant it was read. `committed` and `received` never go backward
///   from one snapshot to the next.
/// - A step of the channel can move its counters one after another, and a snapshot taken between
///   them shows it part done. On a channel of two lanes or more, a receive chooses its item and
///   only then takes it: `received` counts the take once it is made. Until then the item reads as
///   queued, though the receive is already ordered before any later send to another lane.
/// - [`queued`](Self::queued), [`reserved`](Self::reserved) and [`remaining`](Self::remaining)
///   are derived from several of those readings, taken one after another while the lane may move,
///   so each is an estimate: between 0 and the lane's capacity, and exact while the lane is still.
/// - While a reserve waits, `remaining` can show units for an instant: ones that a receive or a
///   dropped permit gave back. Before that call returns they go to the waiting reserves, oldest
///   first, and what is left once none waits is free.
/// - The lanes are read one after another too, so a snapshot is not one instant of the channel.
///
/// ```
/// use core::num::NonZeroUsize;
///
/// use fairlane::Single;
///
/// let (tx, rx) = fairlane::bounded::<u32>(NonZeroUsize::new(4).unwrap())?;
/// tx.try_send(Single, 1)?;
/// tx.try_send(Single, 2)?;
/// assert_eq!(rx.try_recv()?.unwrap().into_item(), 1);
/// let _permit = tx.try_reserve(Single)?;
/// let snap = tx.snapshot();
/// assert_eq!((snap.queued(Single), snap.reserved(Single), snap.remaining(Single)), (1, 1, 2));
/// assert_eq!((snap.committed(Single), snap.received(Single)), (2, 1));
/// assert_eq!((snap.senders_waiting(Single), snap.receivers_waiting(Single)), (0, 0));
/// assert!(!snap.is_closed());
/// # Ok::<(), Box<dyn core::error::Error>>(())
/// ```
#[derive(Clone, PartialEq, Eq)]
pub struct Snapshot<L: Lane> {
  lanes: PerLane<Reading, L>,
  closed: bool,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Reading {
  pub(crate) queued: usize,
  pub(crate) reserved: usize,
  pub(crate) remaining: usize,
  pub(crate) senders_waiting: usize,
  pub(crate) receivers_waiting: usize,
  pub(crate) committed: u64,
  pub(crate) received: u64,
}

impl<L: Lane> Snapshot<L> {
  #[inline]
  pub(crate) fn new(lanes: PerLane<Reading, L>, closed: bool) -> Self {
    Self { lanes, closed }
  }

  /// Items committed to `lane` and not yet received: `committed` less `received`, at most the
  /// lane's capacity. Derived.
  ///
  /// # Panics
  ///
  /// Only for a hand-written [`Lane`] whose `index` is not below `N`.
  #[inline]
  pub fn queued(&self, lane: L) -> usize {
    self.lanes.get(lane).queued
  }

  /// Room held in `lane` by permits, and by reserves granted and not yet resumed: its capacity,
  /// less what remains, less what is queued. Derived from the readings that `remaining` and
  /// `queued` are derived from.
  ///
  /// # Panics
  ///
  /// Only for a hand-written [`Lane`] whose `index` is not below `N`.
  #[inline]
  pub fn reserved(&self, lane: L) -> usize {
    self.lanes.get(lane).reserved
  }

  /// `lane`'s unused capacity: what a reserve could take now, were the lane open. A closed lane
  /// keeps its count, though every reserve of it answers `Closed`. Derived from two readings: the
  /// capacity, less every unit ever taken out of the lane's room and not given back, plus every
  /// item [`received`](Self::received). While a reserve waits it can show, for an instant, units
  /// given back: they go to the waiting reserves, oldest first, and what is left once none waits
  /// is free.
  ///
  /// # Panics
  ///
  /// Only for a hand-written [`Lane`] whose `index` is not below `N`.
  #[inline]
  pub fn remaining(&self, lane: L) -> usize {
    self.lanes.get(lane).remaining
  }

  /// Reserves of `lane` that wait.
  ///
  /// # Panics
  ///
  /// Only for a hand-written [`Lane`] whose `index` is not below `N`.
  #[inline]
  pub fn senders_waiting(&self, lane: L) -> usize {
    self.lanes.get(lane).senders_waiting
  }

  /// Receives that wait, counted on each lane they admit. A receive is counted from its join to
  /// its leave, which comes after its take: for an instant it can be counted beside room that its
  /// take gave back.
  ///
  /// # Panics
  ///
  /// Only for a hand-written [`Lane`] whose `index` is not below `N`.
  #[inline]
  pub fn receivers_waiting(&self, lane: L) -> usize {
    self.lanes.get(lane).receivers_waiting
  }

  /// Every item ever committed to `lane`: the next item's ordinal.
  ///
  /// # Panics
  ///
  /// Only for a hand-written [`Lane`] whose `index` is not below `N`.
  #[inline]
  pub fn committed(&self, lane: L) -> u64 {
    self.lanes.get(lane).committed
  }

  /// Every item ever taken out of `lane`, received or let go at a disconnect.
  ///
  /// # Panics
  ///
  /// Only for a hand-written [`Lane`] whose `index` is not below `N`.
  #[inline]
  pub fn received(&self, lane: L) -> u64 {
    self.lanes.get(lane).received
  }

  /// Whether the channel is closed, every lane of it: nothing more is taken in.
  #[inline]
  pub fn is_closed(&self) -> bool {
    self.closed
  }
}

impl<L: Lane> fmt::Debug for Snapshot<L> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("Snapshot")
      .field("lanes", &self.lanes)
      .field("closed", &self.closed)
      .finish()
  }
}
