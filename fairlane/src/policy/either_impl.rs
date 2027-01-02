use either::Either;

use super::{LaneView, Policy};
use crate::lane::Lane;

/// One policy of two, chosen at run time: from a deployment's configuration, for example. Unlike
/// [`FirstOf`](super::FirstOf), only the chosen side applies.
///
/// ```
/// use core::num::{NonZeroU32, NonZeroUsize};
///
/// use either::Either;
/// use fairlane::{LaneOptions, Options, PassLimit, Strict};
/// # #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
/// # enum Urgency { Interactive, Batch }
/// # impl fairlane::Lane for Urgency {
/// #   type N = typenum::U2;
/// #   fn index(self) -> usize { self as usize }
/// #   fn from_index(i: usize) -> Option<Self> { [Self::Interactive, Self::Batch].get(i).copied() }
/// #   fn as_str(self) -> &'static str { match self { Self::Interactive => "interactive", Self::Batch => "batch" } }
/// # }
///
/// let options = Options::from_fn(|_| LaneOptions::new(NonZeroUsize::new(4).unwrap()));
/// let policy: Either<Strict, PassLimit<Urgency>> = Either::Right(PassLimit::new(NonZeroU32::new(1).unwrap()));
/// let (tx, rx) = fairlane::channel_with::<&str, Urgency, _>(options, policy)?;
/// tx.try_send(Urgency::Interactive, "i1")?;
/// tx.try_send(Urgency::Interactive, "i2")?;
/// tx.try_send(Urgency::Batch, "b1")?;
/// assert_eq!(rx.try_recv()?.unwrap().into_item(), "i1");
/// assert_eq!(rx.try_recv()?.unwrap().into_item(), "b1");
/// # Ok::<(), Box<dyn core::error::Error>>(())
/// ```
impl<L: Lane, A: Policy<L>, B: Policy<L>> Policy<L> for Either<A, B> {
  type Stamp = Either<A::Stamp, B::Stamp>;

  #[inline]
  fn stamp(&self) -> Self::Stamp {
    match self {
      Either::Left(left) => Either::Left(left.stamp()),
      Either::Right(right) => Either::Right(right.stamp()),
    }
  }

  #[inline]
  fn needs_stamp(&self) -> bool {
    match self {
      Either::Left(left) => left.needs_stamp(),
      Either::Right(right) => right.needs_stamp(),
    }
  }

  /// A stamp of the other side cannot come from this policy, whose side is fixed for its life; one
  /// would be read as `now`, which is never owed.
  fn owed(&self, view: &LaneView<L, Self::Stamp>) -> Option<L> {
    match self {
      Either::Left(left) => {
        let now = view.now().left().unwrap_or_else(|| left.stamp());
        left.owed(&view.map(|stamp| stamp.left().unwrap_or(now)))
      }
      Either::Right(right) => {
        let now = view.now().right().unwrap_or_else(|| right.stamp());
        right.owed(&view.map(|stamp| stamp.right().unwrap_or(now)))
      }
    }
  }
}
