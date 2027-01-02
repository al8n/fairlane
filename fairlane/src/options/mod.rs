use core::{fmt, num::NonZeroUsize};

use crate::{
  __private::MAX_LANES,
  lane::{Lane, PerLane, lane_count},
};

/// One lane's options.
///
/// ```
/// use core::num::NonZeroUsize;
///
/// use fairlane::LaneOptions;
///
/// let plain = LaneOptions::new(NonZeroUsize::new(16).unwrap());
/// assert_eq!(plain.capacity().get(), 16);
/// assert_eq!(plain.express(), None);
///
/// let express = plain.with_express(true);
/// assert_eq!(express.express(), Some(true));
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct LaneOptions {
  capacity: NonZeroUsize,
  express: Option<bool>,
}

impl LaneOptions {
  /// A lane that holds at most `capacity` items, queued and reserved together.
  ///
  /// The capacity has no default: it is the lane's bound, and a required decision. Whether the
  /// lane is express follows the lane's own declaration ([`Lane::is_express`]).
  #[inline]
  pub const fn new(capacity: NonZeroUsize) -> Self {
    Self {
      capacity,
      express: None,
    }
  }

  /// The lane's capacity: its queued items and its permits out, together, never exceed it.
  #[inline]
  pub const fn capacity(&self) -> NonZeroUsize {
    self.capacity
  }

  /// Whether the lane is express, where these options say so; `None` follows the lane's own
  /// declaration.
  #[inline]
  pub const fn express(&self) -> Option<bool> {
    self.express
  }

  /// The lane is express, or is not, whatever its declaration says.
  #[must_use]
  #[inline]
  pub const fn with_express(mut self, express: bool) -> Self {
    self.express = Some(express);
    self
  }
}

/// A channel's options: one [`LaneOptions`] for each lane.
///
/// It has no `Default`, because a capacity is a required decision. [`from_fn`](Self::from_fn) is
/// the one constructor, so a lane cannot silently take another lane's numbers.
///
/// ```
/// use core::num::NonZeroUsize;
///
/// use fairlane::{LaneOptions, Options};
/// # #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
/// # enum Urgency { Interactive, Batch }
/// # impl fairlane::Lane for Urgency {
/// #   type N = typenum::U2;
/// #   fn index(self) -> usize { self as usize }
/// #   fn from_index(i: usize) -> Option<Self> { [Self::Interactive, Self::Batch].get(i).copied() }
/// #   fn as_str(self) -> &'static str { match self { Self::Interactive => "interactive", Self::Batch => "batch" } }
/// # }
///
/// let options = Options::from_fn(|_| LaneOptions::new(NonZeroUsize::new(8).unwrap()))
///   .with_lane(Urgency::Interactive, LaneOptions::new(NonZeroUsize::new(32).unwrap()));
/// assert_eq!(options.lane(Urgency::Interactive).capacity().get(), 32);
/// assert_eq!(options.lane(Urgency::Batch).capacity().get(), 8);
/// let (_tx, _rx) = fairlane::channel::<u32, Urgency>(options)?;
/// # Ok::<(), fairlane::Malformed>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Options<L: Lane> {
  lanes: PerLane<LaneOptions, L>,
}

impl<L: Lane> Options<L> {
  /// Every lane's options, from `f`.
  ///
  /// # Panics
  ///
  /// As [`PerLane::from_fn`]: only for a hand-written [`Lane`] that breaks its contract.
  #[inline]
  pub fn from_fn(f: impl FnMut(L) -> LaneOptions) -> Self {
    Self {
      lanes: PerLane::from_fn(f),
    }
  }

  /// The options of `lane`.
  ///
  /// # Panics
  ///
  /// Only for a hand-written [`Lane`] whose `index` is not below `N`.
  #[inline]
  pub fn lane(&self, lane: L) -> &LaneOptions {
    self.lanes.get(lane)
  }

  /// The same options with `lane`'s replaced.
  ///
  /// # Panics
  ///
  /// Only for a hand-written [`Lane`] whose `index` is not below `N`.
  #[must_use]
  #[inline]
  pub fn with_lane(mut self, lane: L, options: LaneOptions) -> Self {
    *self.lanes.get_mut(lane) = options;
    self
  }

  /// The options of lane `index`.
  #[inline]
  pub(crate) fn lane_at(&self, index: usize) -> &LaneOptions {
    self.lanes.at(index)
  }

  /// Whether lane `index` is express: its options' word, else its declaration's.
  #[inline]
  pub(crate) fn is_express_at(&self, index: usize) -> bool {
    let options = self.lanes.at(index);
    options
      .express
      .unwrap_or_else(|| L::from_index(index).is_some_and(Lane::is_express))
  }

  /// Refuses, by name, options no channel can be made from: no lane, or more than 256; a
  /// vocabulary whose indices do not round-trip; an express lane behind a lane that is not; a
  /// capacity above [`MAX_CAPACITY`]. A capacity the ring cannot allocate for its item type is
  /// refused where the ring is made.
  pub(crate) fn check(&self) -> Result<(), Malformed> {
    Self::check_count()?;
    let count = lane_count::<L>();
    for index in 0..count {
      if L::from_index(index).is_none_or(|lane| lane.index() != index) {
        return Err(Malformed::Indices(index));
      }
    }
    if L::from_index(count).is_some() {
      return Err(Malformed::Indices(count));
    }
    for index in 1..count {
      if self.is_express_at(index) && !self.is_express_at(index - 1) {
        return Err(Malformed::ExpressBehind(index));
      }
    }
    for index in 0..count {
      if self.lanes.at(index).capacity.get() > MAX_CAPACITY {
        return Err(Malformed::Capacity(index));
      }
    }
    Ok(())
  }
}

impl<L: Lane> Options<L> {
  /// Refuses a vocabulary of no lane, or of more than [`MAX_LANES`]: before anything whose size
  /// grows with the lane count is built.
  pub(crate) fn check_count() -> Result<(), Malformed> {
    match lane_count::<L>() {
      0 => Err(Malformed::NoLanes),
      count if count > MAX_LANES => Err(Malformed::TooManyLanes),
      _ => Ok(()),
    }
  }
}

/// The largest capacity a lane can have: the smaller of 2^61 − 1 and `usize::MAX`.
///
/// The units out of a lane are counted in one word beside two flags, in 62 bits, and that count is
/// at most the lane's positions plus its capacity. A lane's positions stay below 2^61, so its
/// capacity does too, and the two together fit. It is computed in `u64`, so that it compiles where
/// `usize` is 32 bits: there it is `usize::MAX`, and the ring's layout refuses what cannot be
/// allocated.
pub(crate) const MAX_CAPACITY: usize = if usize::BITS < 64 {
  usize::MAX
} else {
  ((1_u64 << 61) - 1) as usize
};

/// Options no channel can be made from, refused by name. Each payload is the index of the first
/// lane at fault.
///
/// ```
/// use core::num::NonZeroUsize;
///
/// use fairlane::{LaneOptions, Malformed, Options};
/// # #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
/// # enum Urgency { Interactive, Batch }
/// # impl fairlane::Lane for Urgency {
/// #   type N = typenum::U2;
/// #   fn index(self) -> usize { self as usize }
/// #   fn from_index(i: usize) -> Option<Self> { [Self::Interactive, Self::Batch].get(i).copied() }
/// #   fn as_str(self) -> &'static str { match self { Self::Interactive => "interactive", Self::Batch => "batch" } }
/// # }
///
/// let options = Options::from_fn(|lane| match lane {
///   Urgency::Interactive => LaneOptions::new(NonZeroUsize::MIN),
///   Urgency::Batch => LaneOptions::new(NonZeroUsize::MIN).with_express(true),
/// });
/// assert_eq!(fairlane::channel::<u32, Urgency>(options).unwrap_err(), Malformed::ExpressBehind(1));
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Malformed {
  /// The vocabulary has no lane.
  NoLanes,
  /// The vocabulary has more than 256 lanes, the most a channel has: every receive and snapshot
  /// keeps a reading per lane on the stack, and 256 keeps those small.
  TooManyLanes,
  /// `Lane::from_index` and `Lane::index` do not round-trip at this index, or `from_index` is
  /// `Some` at the lane count.
  Indices(usize),
  /// This lane is express, and the lane before it is not.
  ExpressBehind(usize),
  /// This lane's capacity cannot be held as a ring: a capacity that cannot be laid out or
  /// allocated. It comes from the options, so it is refused, not aborted on.
  ///
  /// A table the channel keeps for every lane, of the lanes' states, their names or the
  /// lookahead, that cannot be allocated is refused as lane 0's.
  Capacity(usize),
}

impl fmt::Display for Malformed {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::NoLanes => f.write_str("the lane vocabulary has no lane"),
      Self::TooManyLanes => write!(
        f,
        "the lane vocabulary has more than {MAX_LANES} lanes, the most a channel has"
      ),
      Self::Indices(index) => write!(
        f,
        "`Lane::from_index` and `Lane::index` do not round-trip at index {index}"
      ),
      Self::ExpressBehind(index) => {
        write!(f, "lane {index} is express behind a lane that is not")
      }
      Self::Capacity(index) => write!(f, "lane {index}'s capacity cannot be held as a ring"),
    }
  }
}

impl core::error::Error for Malformed {}

#[cfg(feature = "serde")]
mod serde_impls;

#[cfg(test)]
mod tests;
