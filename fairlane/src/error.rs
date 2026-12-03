use core::fmt;

use crate::receiver::RecvManyError;

/// Nothing more is taken in: the lane is closed.
///
/// A close of the channel closes every lane, one after another. A lane also closes alone, once it
/// has taken every item it can in its life ([`Received::ordinal`](crate::Received::ordinal)).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Closed;

impl fmt::Display for Closed {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("the lane is closed")
  }
}

impl core::error::Error for Closed {}

/// Nothing the receive admits is left, and none can come: every lane it admits is closed and
/// empty.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Ended;

impl fmt::Display for Ended {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("every lane the receive admits is closed and empty")
  }
}

impl core::error::Error for Ended {}

/// A send that failed because its lane is closed, with the item it could not commit.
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
    f.write_str("sending to a closed lane")
  }
}

impl<T> core::error::Error for SendError<T> {}

/// Why a reserve that never waits took no room.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TryReserveError {
  /// The lane has no room now, or an earlier reserve is waiting for it.
  Full,
  /// The lane is closed.
  Closed,
}

impl fmt::Display for TryReserveError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Full => f.write_str("the lane is full"),
      Self::Closed => f.write_str("the lane is closed"),
    }
  }
}

impl core::error::Error for TryReserveError {}

/// Why a send that never waits committed nothing, with the item.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub enum TrySendError<T> {
  /// The lane has no room now, or an earlier reserve is waiting for it.
  Full(T),
  /// The lane is closed.
  Closed(T),
}

impl<T> fmt::Debug for TrySendError<T> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Full(_) => f.write_str("Full(..)"),
      Self::Closed(_) => f.write_str("Closed(..)"),
    }
  }
}

impl<T> fmt::Display for TrySendError<T> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Full(_) => f.write_str("the lane is full"),
      Self::Closed(_) => f.write_str("the lane is closed"),
    }
  }
}

impl<T> core::error::Error for TrySendError<T> {}

/// Why a permit's [`route`](crate::Permit::route) committed nothing, with the message.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub enum RouteError<T> {
  /// The message names another lane than the permit's. Nothing was committed, and the permit's
  /// room went back.
  WrongLane(T),
  /// The channel closed after the permit was granted, or the permit's lane has spent its
  /// positions and closed alone: where [`Permit::send`](crate::Permit::send) answers
  /// [`SendError`].
  Closed(T),
}

impl<T> fmt::Debug for RouteError<T> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::WrongLane(_) => f.write_str("WrongLane(..)"),
      Self::Closed(_) => f.write_str("Closed(..)"),
    }
  }
}

impl<T> fmt::Display for RouteError<T> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::WrongLane(_) => f.write_str("the message names another lane than the permit's"),
      Self::Closed(_) => f.write_str("sending on a closed channel"),
    }
  }
}

impl<T> core::error::Error for RouteError<T> {}

/// Why a reserve with a limit took no room: the error of
/// [`reserve_until`](crate::Sender::reserve_until),
/// [`reserve_timeout_blocking`](crate::Sender::reserve_timeout_blocking) and
/// [`reserve_deadline_blocking`](crate::Sender::reserve_deadline_blocking).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ReserveTimeoutError {
  /// The limit came before room was granted. It says how the wait ended, not that the lane is
  /// full: room may have come back within the limit and gone to reserves that had waited longer.
  /// The wait has left its line.
  Timeout,
  /// The door's lane is closed, as [`Closed`] says.
  Closed,
}

impl From<Closed> for ReserveTimeoutError {
  #[inline]
  fn from(_: Closed) -> Self {
    Self::Closed
  }
}

impl fmt::Display for ReserveTimeoutError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Timeout => f.write_str("timed out waiting for room in the lane"),
      Self::Closed => fmt::Display::fmt(&Closed, f),
    }
  }
}

impl core::error::Error for ReserveTimeoutError {}

/// Why a send with a limit committed nothing, with the item: the error of
/// [`send_until`](crate::Sender::send_until) and [`route_until`](crate::Sender::route_until), and
/// of the `_timeout_blocking` and `_deadline_blocking` forms of `send` and `route`.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub enum SendTimeoutError<T> {
  /// The limit came before room was granted, as [`ReserveTimeoutError::Timeout`]. The wait has
  /// left its line, and the item is here.
  Timeout(T),
  /// The door's lane is closed, as [`Closed`] says.
  Closed(T),
}

impl<T> SendTimeoutError<T> {
  /// The item that was not sent.
  #[inline]
  pub fn into_inner(self) -> T {
    match self {
      Self::Timeout(item) | Self::Closed(item) => item,
    }
  }
}

impl<T> From<SendError<T>> for SendTimeoutError<T> {
  #[inline]
  fn from(SendError(item): SendError<T>) -> Self {
    Self::Closed(item)
  }
}

impl<T> fmt::Debug for SendTimeoutError<T> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Timeout(_) => f.write_str("Timeout(..)"),
      Self::Closed(_) => f.write_str("Closed(..)"),
    }
  }
}

impl<T> fmt::Display for SendTimeoutError<T> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Timeout(_) => f.write_str("timed out waiting for room in the lane"),
      Self::Closed(_) => fmt::Display::fmt(&TrySendError::Closed(()), f),
    }
  }
}

impl<T> core::error::Error for SendTimeoutError<T> {}

/// Why a receive with a limit took nothing: the error of
/// [`recv_until`](crate::Receiver::recv_until),
/// [`recv_timeout_blocking`](crate::Receiver::recv_timeout_blocking) and
/// [`recv_deadline_blocking`](crate::Receiver::recv_deadline_blocking).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RecvTimeoutError {
  /// The limit came before an item did. The wait has left its lines, and a notice it held was
  /// given again in its lane.
  Timeout,
  /// Every lane is closed and empty, as [`Ended`] says.
  Ended,
}

impl From<Ended> for RecvTimeoutError {
  #[inline]
  fn from(_: Ended) -> Self {
    Self::Ended
  }
}

impl fmt::Display for RecvTimeoutError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Timeout => f.write_str("timed out waiting for an item"),
      Self::Ended => fmt::Display::fmt(&Ended, f),
    }
  }
}

impl core::error::Error for RecvTimeoutError {}

/// Why a batched receive with a limit took nothing: the error of
/// [`recv_many_until`](crate::Receiver::recv_many_until),
/// [`recv_many_timeout_blocking`](crate::Receiver::recv_many_timeout_blocking) and
/// [`recv_many_deadline_blocking`](crate::Receiver::recv_many_deadline_blocking).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RecvManyTimeoutError {
  /// The limit came before an item the quota admits did. Nothing was appended, and a notice the
  /// wait held was given again in its lane.
  Timeout,
  /// Every lane the quota admits is closed and empty, as [`Ended`] says.
  Ended,
  /// The quota admits no lane, as [`RecvManyError::EmptyQuota`] says. Refused by name, before any
  /// wait and before the limit is looked at.
  EmptyQuota,
}

impl From<Ended> for RecvManyTimeoutError {
  #[inline]
  fn from(_: Ended) -> Self {
    Self::Ended
  }
}

impl From<RecvManyError> for RecvManyTimeoutError {
  #[inline]
  fn from(error: RecvManyError) -> Self {
    match error {
      RecvManyError::Ended => Self::Ended,
      RecvManyError::EmptyQuota => Self::EmptyQuota,
    }
  }
}

impl fmt::Display for RecvManyTimeoutError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Timeout => f.write_str("timed out waiting for an item"),
      Self::Ended => fmt::Display::fmt(&Ended, f),
      Self::EmptyQuota => fmt::Display::fmt(&RecvManyError::EmptyQuota, f),
    }
  }
}

impl core::error::Error for RecvManyTimeoutError {}
