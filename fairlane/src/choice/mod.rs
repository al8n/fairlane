//! The lane choice, as pure functions over a [`LaneView`].
//!
//! The channel calls them for each item it takes, under its choice lock. Any other queue that
//! serves lanes may call them too, so that one rule decides everywhere: build a view of the lanes
//! that wait, [`choose`] one, and [`count`] the choice.
//!
//! ```
//! use core::num::NonZeroU32;
//! use fairlane::{LaneView, PassLimit, PerLane, choice};
//! # #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
//! # enum Urgency { Interactive, Batch }
//! # impl fairlane::Lane for Urgency {
//! #   type N = typenum::U2;
//! #   fn index(self) -> usize { self as usize }
//! #   fn from_index(i: usize) -> Option<Self> { [Self::Interactive, Self::Batch].get(i).copied() }
//! #   fn as_str(self) -> &'static str { match self { Self::Interactive => "interactive", Self::Batch => "batch" } }
//! # }
//!
//! let policy = PassLimit::new(NonZeroU32::new(1).unwrap());
//! let mut passed = PerLane::<u64, Urgency>::default();
//! let mut served = Vec::new();
//! for _ in 0..2 {
//!   let view = LaneView::new(())
//!     .with_lane(Urgency::Interactive, 1, None, *passed.get(Urgency::Interactive))
//!     .with_lane(Urgency::Batch, 1, None, *passed.get(Urgency::Batch));
//!   let lane = choice::choose(&view, &policy).unwrap();
//!   choice::count(&mut passed, lane, &view);
//!   served.push(lane);
//! }
//! assert_eq!(served, [Urgency::Interactive, Urgency::Batch]);
//! ```

use crate::{
  lane::{Lane, PerLane, lane_count},
  policy::{LaneView, Policy},
  ring::Popped,
};

/// The lane `policy` says is owed, where the view holds it; else the view's first lane, by
/// priority. `None` for a view with no lane.
///
/// The view holds the lanes that may be served now: admitted, not express, and not empty.
/// Express lanes are served before this choice is made.
///
/// ```
/// use core::num::NonZeroU32;
///
/// use fairlane::{LaneView, PassLimit, choice};
/// # #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
/// # enum Urgency { Interactive, Batch }
/// # impl fairlane::Lane for Urgency {
/// #   type N = typenum::U2;
/// #   fn index(self) -> usize { self as usize }
/// #   fn from_index(i: usize) -> Option<Self> { [Self::Interactive, Self::Batch].get(i).copied() }
/// #   fn as_str(self) -> &'static str { match self { Self::Interactive => "interactive", Self::Batch => "batch" } }
/// # }
///
/// let policy = PassLimit::new(NonZeroU32::new(2).unwrap());
/// let fresh = LaneView::new(())
///   .with_lane(Urgency::Interactive, 1, None, 0)
///   .with_lane(Urgency::Batch, 1, None, 1);
/// assert_eq!(choice::choose(&fresh, &policy), Some(Urgency::Interactive));
/// let overdue = fresh.with_lane(Urgency::Batch, 1, None, 2);
/// assert_eq!(choice::choose(&overdue, &policy), Some(Urgency::Batch));
/// ```
#[inline]
pub fn choose<L: Lane, Y: Policy<L>>(view: &LaneView<L, Y::Stamp>, policy: &Y) -> Option<L> {
  policy
    .owed(view)
    .filter(|&lane| view.contains(lane))
    .or_else(|| view.lanes().next())
}

/// After an item of `served` was taken: `served`'s passed-over count is zero, and every other lane
/// of the view has one more. A lane outside the view keeps its count. A count stops at `u64::MAX`,
/// 2⁶⁴ − 1 takes on, rather than wrap; see [`LaneView::passed_over`].
///
/// The view is to be one instant's reading of the lanes: a lane left out of it while it held an
/// item is passed over without being counted.
///
/// # Panics
///
/// Only for a hand-written [`Lane`] whose `index` is not below `N`.
///
/// ```
/// use fairlane::{LaneView, PerLane, choice};
/// # #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
/// # enum Urgency { Interactive, Batch }
/// # impl fairlane::Lane for Urgency {
/// #   type N = typenum::U2;
/// #   fn index(self) -> usize { self as usize }
/// #   fn from_index(i: usize) -> Option<Self> { [Self::Interactive, Self::Batch].get(i).copied() }
/// #   fn as_str(self) -> &'static str { match self { Self::Interactive => "interactive", Self::Batch => "batch" } }
/// # }
///
/// let mut passed = PerLane::from_fn(|_| 3_u64);
/// let view = LaneView::new(())
///   .with_lane(Urgency::Interactive, 1, None, 3)
///   .with_lane(Urgency::Batch, 1, None, 3);
/// choice::count(&mut passed, Urgency::Interactive, &view);
/// assert_eq!(*passed.get(Urgency::Interactive), 0);
/// assert_eq!(*passed.get(Urgency::Batch), 4);
/// ```
#[inline]
pub fn count<L: Lane, S: Copy>(
  passed_over: &mut PerLane<u64, L>,
  served: L,
  view: &LaneView<L, S>,
) {
  for lane in view.lanes() {
    if lane != served {
      let count = passed_over.get_mut(lane);
      *count = count.saturating_add(1);
    }
  }
  *passed_over.get_mut(served) = 0;
}

/// Whether a batch that holds `held` items, under an effective `limit`, may take one more of a
/// lane whose limit is `lane_limit`. The effective limit is the quota's, lowered by the limit of
/// every lane the batch already holds an item of.
#[inline]
pub(crate) fn fits(held: usize, limit: usize, lane_limit: usize) -> bool {
  held < limit.min(lane_limit)
}

/// The lanes that held an item at ONE instant: what a choice reads before it chooses.
///
/// The lanes are read one after another, while senders commit without the choice lock. One pass
/// alone can answer lanes that no instant held together: a lane is read empty and then takes an
/// item, a lane above it takes one after that, and is read holding it. A view made of that pass
/// would hold the higher lane without the lower one, and the lower lane's pass would go
/// uncounted. [`read`](Self::read) is the only way to a `Cut`, and it reads again until what it
/// answers is one instant's.
pub(crate) struct Cut<L: Lane> {
  holds: PerLane<bool, L>,
}

impl<L: Lane> Cut<L> {
  /// Reads the lanes `admits` names, lowest priority first, through `holds`, which answers
  /// whether one lane holds an item now.
  ///
  /// The caller holds the choice lock: only its holder pops, and `holds` takes no item out of its
  /// lane. So while this runs a lane can come to hold an item and cannot stop holding one, and a
  /// lane found holding is not read again.
  ///
  /// A pass is torn where it finds a lane holding after it read another empty, since the empty
  /// one may hold an item by then. The lanes not yet found holding are then read again, until a
  /// pass is not torn. In that last pass every lane found holding was read before every lane read
  /// empty. Take the instant at which it found the last of them, or its start where it found none:
  ///
  /// - every lane of the cut was found holding at or before that instant, and held an item then;
  /// - every other admitted lane was read empty after it, and was empty then.
  ///
  /// A torn pass found a lane, and a lane is found once, so `k ≥ 1` admitted lanes take `k` passes
  /// at most, however fast the senders commit. With no lane admitted, which every receiving door
  /// refuses before it reads, the one pass reads nothing. One pass is all where nothing is queued,
  /// where every lane holds an item, and where every lane that holds one is below every empty one:
  /// the lowest priority is read first for that last case, the urgent lanes idle and the others
  /// busy.
  pub(crate) fn read(admits: impl Fn(usize) -> bool, mut holds: impl FnMut(usize) -> bool) -> Self {
    let mut cut = PerLane::<bool, L>::filled(false);
    loop {
      // Whether this pass read a lane empty, and whether it found another holding after that.
      let mut read_empty = false;
      let mut torn = false;
      for index in (0..lane_count::<L>()).rev() {
        if cut.as_slice()[index] || !admits(index) {
          continue;
        }
        if holds(index) {
          cut.as_mut_slice()[index] = true;
          torn |= read_empty;
        } else {
          read_empty = true;
        }
      }
      if !torn {
        return Self { holds: cut };
      }
    }
  }

  /// Whether lane `index` held an item at the cut's instant.
  #[inline]
  pub(crate) fn holds(&self, index: usize) -> bool {
    *self.holds.at(index)
  }
}

/// What the receiving side's lock guards, on a channel of two lanes or more.
///
/// - **The passed-over counts**, which the lane choice and the policy read and change together:
///   two receivers that both read them unlocked could both serve one owed lane.
/// - **The lookahead:** at most one item per lane, popped from its ring so that its stamp can be
///   read, and still queued until a choice takes it. Its room is not given back before then.
///
/// While the lock is held only its holder pops, so a lane can gain items and cannot lose any.
///
/// The lookahead is on the heap, one slot per lane by index, so that the shared state holds no
/// item inline: a channel of large items is built without moving them through the stack.
pub(crate) struct Choice<T, L: Lane, S> {
  pub(crate) passed_over: PerLane<u64, L>,
  pub(crate) ahead: Box<[Option<Popped<T, S>>]>,
}

impl<T, L: Lane, S> Choice<T, L, S> {
  /// `None` where the lookahead's memory cannot be allocated.
  pub(crate) fn new() -> Option<Self> {
    Some(Self {
      passed_over: PerLane::filled(0),
      ahead: table(lane_count::<L>(), |_| None)?,
    })
  }
}

/// A table of `count` entries, `fill` giving each by index: reserved fallibly, then filled within
/// what was reserved, so that boxing it reuses the allocation. `None` where the memory cannot be
/// allocated.
pub(crate) fn table<E>(count: usize, fill: impl FnMut(usize) -> E) -> Option<Box<[E]>> {
  let mut entries = Vec::new();
  entries.try_reserve_exact(count).ok()?;
  entries.extend((0..count).map(fill));
  Some(entries.into_boxed_slice())
}

#[cfg(test)]
mod tests;
