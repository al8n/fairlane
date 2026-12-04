//! The names of a [`Broadcast`](crate::Broadcast): its permit and its reserve, its subscribers'
//! ids, and the errors of its doors, each a twin of the channel's error of the same name where
//! there is one.
//!
//! The type itself is at the crate's root.

use core::fmt;

use crate::{lane::Lane, policy::Policy, sender::Sender};

pub use self::shared::{Permit, Reserve, SubscriberId};

/// A [`Broadcast`](crate::Broadcast) has no subscriber: none yet, or every one has left.
///
/// It stands where a channel answers [`Closed`](crate::Closed), and unlike a close it is not
/// final: after a [`subscribe`](crate::Broadcast::subscribe), sends work again. A send is refused
/// so, and neither waits nor succeeds: it would wait for ever where the last subscriber has gone,
/// and an item sent to nobody would be dropped unseen.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct NoSubscribers;

impl fmt::Display for NoSubscribers {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("the broadcast has no subscriber")
  }
}

impl core::error::Error for NoSubscribers {}

/// Why a reserve that never waits took no room: the error of
/// [`try_reserve`](crate::Broadcast::try_reserve).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TryReserveError {
  /// A subscriber's lane has no room now, or an earlier reserve is waiting for it. Every unit the
  /// reserve had taken in other subscribers went back.
  Full,
  /// The broadcast has no subscriber, as [`NoSubscribers`] says.
  NoSubscribers,
}

impl fmt::Display for TryReserveError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Full => f.write_str("a subscriber's lane is full"),
      Self::NoSubscribers => fmt::Display::fmt(&NoSubscribers, f),
    }
  }
}

impl core::error::Error for TryReserveError {}

/// A send that no subscriber took, with the item it could not commit.
///
/// From a [`Permit`], "no subscriber" is none of the subscribers that permit holds room in: each
/// has left since the permit was granted. The broadcast may have newer subscribers, which a later
/// send reaches.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct SendError<T>(pub T);

impl<T> SendError<T> {
  /// The item that was not sent.
  #[inline]
  pub fn into_inner(self) -> T {
    self.0
  }
}

impl<T> fmt::Debug for SendError<T> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("SendError").finish_non_exhaustive()
  }
}

impl<T> fmt::Display for SendError<T> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("sending through a broadcast with no subscriber")
  }
}

impl<T> core::error::Error for SendError<T> {}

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
