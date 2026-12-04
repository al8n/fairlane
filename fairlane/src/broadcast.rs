//! The names of a [`Broadcast`](crate::Broadcast): its subscribers' ids, and the errors of its
//! doors, each a twin of the channel's error of the same name where there is one.
//!
//! The type itself is at the crate's root.

use core::fmt;

use crate::{lane::Lane, policy::Policy, sender::Sender};

pub use self::shared::SubscriberId;

/// [`subscribe`](crate::Broadcast::subscribe) was given a sender of a channel that is a subscriber
/// already. It names the subscriber the channel is, and hands the sender back.
///
/// A channel in the set twice would be reserved twice by one send, and on a lane of capacity 1 the
/// second reserve would wait for ever on the first.
pub struct AlreadySubscribed<T, L: Lane, Y: Policy<L>> {
  id: SubscriberId,
  sender: Sender<T, L, Y>,
}

impl<T, L: Lane, Y: Policy<L>> AlreadySubscribed<T, L, Y> {
  #[inline]
  pub(crate) fn new(id: SubscriberId, sender: Sender<T, L, Y>) -> Self {
    Self { id, sender }
  }

  /// The id the channel has as a subscriber.
  #[inline]
  pub fn id(&self) -> SubscriberId {
    self.id
  }

  /// The sender that was not taken.
  #[inline]
  pub fn into_inner(self) -> Sender<T, L, Y> {
    self.sender
  }
}

impl<T, L: Lane, Y: Policy<L>> fmt::Debug for AlreadySubscribed<T, L, Y> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("AlreadySubscribed")
      .field("id", &self.id)
      .finish_non_exhaustive()
  }
}

impl<T, L: Lane, Y: Policy<L>> fmt::Display for AlreadySubscribed<T, L, Y> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("the channel is already a subscriber")
  }
}

impl<T, L: Lane, Y: Policy<L>> core::error::Error for AlreadySubscribed<T, L, Y> {}

pub(crate) mod shared;

#[cfg(test)]
mod tests;
