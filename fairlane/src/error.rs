use core::fmt;

use crate::receiver::RecvManyError;

pub(crate) const ENDED: Ended = Ended::new();
pub(crate) const CLOSED: Closed = Closed::new();

/// Nothing more is taken in: the lane is closed.
///
/// A close of the channel closes every lane, one after another. A lane also closes alone, once it
/// has taken every item it can in its life ([`Received::ordinal`](crate::Received::ordinal)).
///
/// ```
/// use core::num::NonZeroUsize;
///
/// use fairlane::{Closed, Single};
///
/// let (tx, rx) = fairlane::bounded::<u32>(NonZeroUsize::MIN)?;
/// drop(rx);
/// assert!(matches!(tx.reserve_blocking(Single), Err(Closed { .. })));
/// # Ok::<(), fairlane::Malformed>(())
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Closed(pub(crate) ());

impl Closed {
  /// Creates a new `Closed` error.
  #[inline]
  pub(crate) const fn new() -> Self {
    Self(())
  }
}

impl fmt::Display for Closed {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("the lane is closed")
  }
}

impl core::error::Error for Closed {}

/// Nothing the receive admits is left, and none can come: every lane it admits is closed and
/// empty.
///
/// ```
/// use core::num::NonZeroUsize;
///
/// use fairlane::Ended;
///
/// let (tx, rx) = fairlane::bounded::<u32>(NonZeroUsize::MIN)?;
/// drop(tx);
/// assert!(matches!(rx.recv_blocking(), Err(Ended { .. })));
/// # Ok::<(), fairlane::Malformed>(())
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Ended(pub(crate) ());

impl Ended {
  /// Creates a new `Ended` error.
  #[inline]
  pub(crate) const fn new() -> Self {
    Self(())
  }
}

impl fmt::Display for Ended {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("every lane the receive admits is closed and empty")
  }
}

impl core::error::Error for Ended {}

/// A send that failed because its lane is closed, with the item it could not commit.
///
/// ```
/// use core::num::NonZeroUsize;
///
/// use fairlane::Single;
///
/// let (tx, rx) = fairlane::bounded::<&str>(NonZeroUsize::MIN)?;
/// drop(rx);
/// let err = tx.send_blocking(Single, "unsent").unwrap_err();
/// assert_eq!(err.into_inner(), "unsent");
/// # Ok::<(), fairlane::Malformed>(())
/// ```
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
///
/// ```
/// use core::num::NonZeroUsize;
///
/// use fairlane::{Single, TryReserveError};
///
/// let (tx, rx) = fairlane::bounded::<u32>(NonZeroUsize::MIN)?;
/// let _held = tx.try_reserve(Single)?;
/// assert_eq!(tx.try_reserve(Single).unwrap_err(), TryReserveError::Full);
/// drop(rx);
/// assert_eq!(tx.try_reserve(Single).unwrap_err(), TryReserveError::Closed);
/// # Ok::<(), Box<dyn core::error::Error>>(())
/// ```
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

/// Why a send that never waits for room committed nothing, with the item.
///
/// ```
/// use core::num::NonZeroUsize;
///
/// use fairlane::{Single, TrySendError};
///
/// let (tx, rx) = fairlane::bounded::<&str>(NonZeroUsize::MIN)?;
/// tx.try_send(Single, "first")?;
/// let err = tx.try_send(Single, "second").unwrap_err();
/// assert_eq!(err, TrySendError::Full("second"));
/// assert_eq!(err.into_inner(), "second");
/// drop(rx);
/// assert_eq!(tx.try_send(Single, "third"), Err(TrySendError::Closed("third")));
/// # Ok::<(), Box<dyn core::error::Error>>(())
/// ```
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub enum TrySendError<T> {
  /// The lane has no room now, or an earlier reserve is waiting for it.
  Full(T),
  /// The lane is closed.
  Closed(T),
}

impl<T> TrySendError<T> {
  /// The item that was not sent.
  #[inline]
  pub fn into_inner(self) -> T {
    match self {
      Self::Full(item) | Self::Closed(item) => item,
    }
  }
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
///
/// ```
/// use core::num::NonZeroUsize;
///
/// use fairlane::{LaneOptions, Options, RouteError};
/// # #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
/// # enum Urgency { Interactive, Batch }
/// # impl fairlane::Lane for Urgency {
/// #   type N = typenum::U2;
/// #   fn index(self) -> usize { self as usize }
/// #   fn from_index(i: usize) -> Option<Self> { [Self::Interactive, Self::Batch].get(i).copied() }
/// #   fn as_str(self) -> &'static str { match self { Self::Interactive => "interactive", Self::Batch => "batch" } }
/// # }
/// # #[derive(Debug, PartialEq)]
/// # struct Msg(Urgency, u32);
/// # impl fairlane::Routed for Msg {
/// #   type Lane = Urgency;
/// #   fn lane(&self) -> Urgency { self.0 }
/// # }
///
/// let options = Options::from_fn(|_| LaneOptions::new(NonZeroUsize::new(2).unwrap()));
/// let (tx, _rx) = fairlane::channel::<Msg, Urgency>(options)?;
/// let permit = tx.try_reserve(Urgency::Interactive)?;
/// let err = permit.route(Msg(Urgency::Batch, 7)).unwrap_err();
/// assert_eq!(err, RouteError::WrongLane(Msg(Urgency::Batch, 7)));
/// assert_eq!(err.into_inner(), Msg(Urgency::Batch, 7));
/// # Ok::<(), Box<dyn core::error::Error>>(())
/// ```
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

impl<T> RouteError<T> {
  /// The item that was not sent.
  #[inline]
  pub fn into_inner(self) -> T {
    match self {
      Self::WrongLane(item) | Self::Closed(item) => item,
    }
  }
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
      Self::Closed(_) => fmt::Display::fmt(&SendError(()), f),
    }
  }
}

impl<T> core::error::Error for RouteError<T> {}

/// Why a reserve with a limit took no room: the error of
/// [`reserve_until`](crate::Sender::reserve_until),
/// [`reserve_timeout_blocking`](crate::Sender::reserve_timeout_blocking) and
/// [`reserve_deadline_blocking`](crate::Sender::reserve_deadline_blocking).
///
/// ```
/// use core::{num::NonZeroUsize, time::Duration};
///
/// use fairlane::{ReserveTimeoutError, Single};
///
/// let (tx, _rx) = fairlane::bounded::<u32>(NonZeroUsize::MIN)?;
/// tx.try_send(Single, 1)?;
/// assert_eq!(tx.reserve_timeout_blocking(Single, Duration::ZERO).unwrap_err(), ReserveTimeoutError::Timeout);
/// tx.close();
/// assert_eq!(tx.reserve_timeout_blocking(Single, Duration::ZERO).unwrap_err(), ReserveTimeoutError::Closed);
/// # Ok::<(), Box<dyn core::error::Error>>(())
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ReserveTimeoutError {
  /// The limit was seen complete after the wait, looked at first, had not been granted. It says
  /// how the wait ended, not that the lane is full: room may have come back within the limit and
  /// gone to reserves that had waited longer. The wait has left its line as a dropped wait does: a
  /// grant that came after that look has passed to the next reserve in line.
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
      Self::Closed => fmt::Display::fmt(&CLOSED, f),
    }
  }
}

impl core::error::Error for ReserveTimeoutError {}

/// Why a send with a limit committed nothing, with the item: the error of
/// [`send_until`](crate::Sender::send_until) and [`route_until`](crate::Sender::route_until), and
/// of the `_timeout_blocking` and `_deadline_blocking` forms of `send` and `route`.
///
/// ```
/// use core::{num::NonZeroUsize, time::Duration};
///
/// use fairlane::{SendTimeoutError, Single};
///
/// let (tx, _rx) = fairlane::bounded::<&str>(NonZeroUsize::MIN)?;
/// tx.try_send(Single, "full")?;
/// let err = tx.send_timeout_blocking(Single, "shed", Duration::ZERO).unwrap_err();
/// assert_eq!(err, SendTimeoutError::Timeout("shed"));
/// assert_eq!(err.into_inner(), "shed");
/// # Ok::<(), Box<dyn core::error::Error>>(())
/// ```
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub enum SendTimeoutError<T> {
  /// As [`ReserveTimeoutError::Timeout`]: the limit was seen complete after the wait, looked at
  /// first, had not been granted. The wait has left its line, and the item is here.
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
///
/// ```
/// use core::{num::NonZeroUsize, time::Duration};
///
/// use fairlane::RecvTimeoutError;
///
/// let (tx, rx) = fairlane::bounded::<u32>(NonZeroUsize::MIN)?;
/// assert_eq!(rx.recv_timeout_blocking(Duration::ZERO).unwrap_err(), RecvTimeoutError::Timeout);
/// drop(tx);
/// assert_eq!(rx.recv_timeout_blocking(Duration::ZERO).unwrap_err(), RecvTimeoutError::Ended);
/// # Ok::<(), fairlane::Malformed>(())
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RecvTimeoutError {
  /// The limit was seen complete after the wait, looked at first, had found no item. The wait has
  /// left its lines as a dropped wait does: an item committed after that look stays in the
  /// channel, and a notice the wait held was given again in its lane.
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
      Self::Ended => fmt::Display::fmt(&ENDED, f),
    }
  }
}

impl core::error::Error for RecvTimeoutError {}

/// Why a batched receive with a limit took nothing: the error of
/// [`recv_many_until`](crate::Receiver::recv_many_until),
/// [`recv_many_timeout_blocking`](crate::Receiver::recv_many_timeout_blocking) and
/// [`recv_many_deadline_blocking`](crate::Receiver::recv_many_deadline_blocking).
///
/// ```
/// use core::{num::NonZeroUsize, time::Duration};
///
/// use fairlane::RecvManyTimeoutError;
///
/// let (tx, rx) = fairlane::bounded::<u32>(NonZeroUsize::MIN)?;
/// let mut batch = Vec::new();
/// assert_eq!(rx.recv_many_timeout_blocking(&mut batch, 0, Duration::ZERO), Err(RecvManyTimeoutError::EmptyQuota));
/// assert_eq!(rx.recv_many_timeout_blocking(&mut batch, 4, Duration::ZERO), Err(RecvManyTimeoutError::Timeout));
/// drop(tx);
/// assert_eq!(rx.recv_many_timeout_blocking(&mut batch, 4, Duration::ZERO), Err(RecvManyTimeoutError::Ended));
/// # Ok::<(), fairlane::Malformed>(())
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RecvManyTimeoutError {
  /// The limit was seen complete after the wait, looked at first, had found no item the quota
  /// admits. Nothing was appended. The wait has left its lines as a dropped wait does: an item
  /// committed after that look stays in the channel, and a notice the wait held was given again in
  /// its lane.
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
      Self::Ended => fmt::Display::fmt(&ENDED, f),
      Self::EmptyQuota => fmt::Display::fmt(&RecvManyError::EmptyQuota, f),
    }
  }
}

impl core::error::Error for RecvManyTimeoutError {}
