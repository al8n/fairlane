//! The names of a [`Broadcast`](crate::Broadcast): its permit, its reserve and the futures of its
//! other doors, its sinks under `futures-sink`, its subscribers' ids, and the errors of its doors,
//! each a twin of the channel's name where there is one.
//!
//! The type itself is at the crate's root.

use core::fmt;

use crate::{lane::Lane, policy::Policy, sender::Sender};

pub use self::doors::{ReserveUntil, Sending, SendingUntil};
pub use self::shared::{Departures, Permit, Reserve, SubscriberId};
#[cfg(feature = "futures-sink")]
#[cfg_attr(docsrs, doc(cfg(feature = "futures-sink")))]
pub use crate::sink::broadcast::{LaneSink, RoutedSink, SinkError};

pub(crate) const NO_SUBSCRIBERS: NoSubscribers = NoSubscribers::new();

/// A [`Broadcast`](crate::Broadcast) has no subscriber: none yet, or every one has left.
///
/// It stands where a channel answers [`Closed`](crate::Closed), and unlike a close it is not
/// final: after a [`subscribe`](crate::Broadcast::subscribe), sends work again. A send is refused
/// so, and neither waits nor succeeds: it would wait for ever where the last subscriber has gone,
/// and an item sent to nobody would be dropped unseen.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct NoSubscribers(pub(crate) ());

impl NoSubscribers {
  /// Creates a new `NoSubscribers` error.
  #[inline]
  pub(crate) const fn new() -> Self {
    Self(())
  }
}

impl fmt::Display for NoSubscribers {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("the broadcast has no subscriber")
  }
}

impl core::error::Error for NoSubscribers {}

/// Why a reserve that never waits for room took none: the error of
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
      Self::NoSubscribers => fmt::Display::fmt(&NO_SUBSCRIBERS, f),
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

/// Why a send that never waits for room committed nothing, with the item: the error of
/// [`try_send`](crate::Broadcast::try_send) and [`try_route`](crate::Broadcast::try_route).
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub enum TrySendError<T> {
  /// A subscriber's lane has no room now, or an earlier reserve is waiting for it, as
  /// [`TryReserveError::Full`] says. Nothing was committed, and every unit the send had taken in
  /// other subscribers went back.
  Full(T),
  /// No subscriber took the item: the broadcast has none, as [`NoSubscribers`] says, or each one
  /// the send held room in left before the item was committed.
  NoSubscribers(T),
}

impl<T> TrySendError<T> {
  /// The item that was not sent.
  #[inline]
  pub fn into_inner(self) -> T {
    match self {
      Self::Full(item) | Self::NoSubscribers(item) => item,
    }
  }
}

impl<T> fmt::Debug for TrySendError<T> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Full(_) => f.write_str("Full(..)"),
      Self::NoSubscribers(_) => f.write_str("NoSubscribers(..)"),
    }
  }
}

impl<T> fmt::Display for TrySendError<T> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Full(_) => fmt::Display::fmt(&TryReserveError::Full, f),
      Self::NoSubscribers(_) => fmt::Display::fmt(&TryReserveError::NoSubscribers, f),
    }
  }
}

impl<T> core::error::Error for TrySendError<T> {}

/// Why a permit's [`route`](Permit::route) committed nothing, with the message.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub enum RouteError<T> {
  /// The message names another lane than the permit's. Nothing was committed, and the permit's
  /// room went back in every subscriber.
  WrongLane(T),
  /// None of the permit's subscribers took the message, each having left since the permit was
  /// granted: where [`Permit::send`] answers [`SendError`].
  NoSubscribers(T),
}

impl<T> RouteError<T> {
  /// The item that was not sent.
  #[inline]
  pub fn into_inner(self) -> T {
    match self {
      Self::WrongLane(item) | Self::NoSubscribers(item) => item,
    }
  }
}

impl<T> fmt::Debug for RouteError<T> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::WrongLane(_) => f.write_str("WrongLane(..)"),
      Self::NoSubscribers(_) => f.write_str("NoSubscribers(..)"),
    }
  }
}

impl<T> fmt::Display for RouteError<T> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::WrongLane(_) => fmt::Display::fmt(&crate::RouteError::WrongLane(()), f),
      Self::NoSubscribers(_) => fmt::Display::fmt(&NO_SUBSCRIBERS, f),
    }
  }
}

impl<T> core::error::Error for RouteError<T> {}

/// Why a reserve with a limit took no room: the error of
/// [`reserve_until`](crate::Broadcast::reserve_until),
/// [`reserve_timeout_blocking`](crate::Broadcast::reserve_timeout_blocking) and
/// [`reserve_deadline_blocking`](crate::Broadcast::reserve_deadline_blocking).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ReserveTimeoutError {
  /// The limit was seen complete after the wait, looked at first, had not been granted room in
  /// every subscriber. It says how the wait ended, not that a subscriber is full: room may have
  /// come back within the limit and gone to reserves that had waited longer. Every unit the
  /// reserve had taken went back, and the wait has left its line as a dropped wait does: a grant
  /// that came after that look has passed to the next reserve in that line.
  Timeout,
  /// The broadcast has no subscriber, as [`NoSubscribers`] says.
  NoSubscribers,
}

impl From<NoSubscribers> for ReserveTimeoutError {
  #[inline]
  fn from(_: NoSubscribers) -> Self {
    Self::NoSubscribers
  }
}

impl fmt::Display for ReserveTimeoutError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Timeout => f.write_str("timed out waiting for room in every subscriber"),
      Self::NoSubscribers => fmt::Display::fmt(&NO_SUBSCRIBERS, f),
    }
  }
}

impl core::error::Error for ReserveTimeoutError {}

/// Why a send with a limit committed nothing, with the item: the error of
/// [`send_until`](crate::Broadcast::send_until) and
/// [`route_until`](crate::Broadcast::route_until), and of the `_timeout_blocking` and
/// `_deadline_blocking` forms of `send` and `route`.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub enum SendTimeoutError<T> {
  /// As [`ReserveTimeoutError::Timeout`]: the limit was seen complete after the wait, looked at
  /// first, had not been granted room in every subscriber. Every unit went back, nothing was
  /// committed anywhere, and the item is here.
  Timeout(T),
  /// No subscriber took the item: the broadcast has none, as [`NoSubscribers`] says, or each one
  /// the send held room in left before the item was committed.
  NoSubscribers(T),
}

impl<T> SendTimeoutError<T> {
  /// The item that was not sent.
  #[inline]
  pub fn into_inner(self) -> T {
    match self {
      Self::Timeout(item) | Self::NoSubscribers(item) => item,
    }
  }
}

impl<T> From<SendError<T>> for SendTimeoutError<T> {
  #[inline]
  fn from(SendError(item): SendError<T>) -> Self {
    Self::NoSubscribers(item)
  }
}

impl<T> fmt::Debug for SendTimeoutError<T> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Timeout(_) => f.write_str("Timeout(..)"),
      Self::NoSubscribers(_) => f.write_str("NoSubscribers(..)"),
    }
  }
}

impl<T> fmt::Display for SendTimeoutError<T> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Timeout(_) => fmt::Display::fmt(&ReserveTimeoutError::Timeout, f),
      Self::NoSubscribers(_) => fmt::Display::fmt(&ReserveTimeoutError::NoSubscribers, f),
    }
  }
}

impl<T> core::error::Error for SendTimeoutError<T> {}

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

mod doors;
pub(crate) mod shared;

#[cfg(test)]
mod tests;
