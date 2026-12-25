//! A [`Broadcast`]'s side of the sinks' seam, and its two sinks: [`LaneSink`], made by
//! [`Broadcast::into_sink`], and [`RoutedSink`], made by [`Broadcast::into_routed_sink`].
//!
//! A broadcast's sink holds the fan-out's own two values, and nothing rawer: its reserve in every
//! subscriber, in a form that borrows nothing, and the permit that reserve is granted. Each is the
//! fan-out's one record, whose drop is the one give-back of all it holds. So a broadcast's sink has
//! no `Drop` of its own either, and leaves no line and gives back no room by code of its own.

use core::{
  fmt,
  pin::Pin,
  task::{Context, Poll},
};

use futures_sink::Sink;

use super::{Commit, LaneCore, Refused, RoutedCore, Target, Untaken};
use crate::{
  Broadcast,
  broadcast::{NO_SUBSCRIBERS, Permit, SendError, TryReserveError, shared::OwnedReserve},
  lane::{Lane, Single, index_of},
  policy::{DefaultPolicy, Policy},
  routed::Routed,
};

/// A broadcast's wait and its room each hold the broadcast's shared state themselves, so its
/// sinks' handle is nothing.
impl<T, L: Lane, Y: Policy<L>> Target for Broadcast<T, L, Y> {
  type Item = T;
  type Lane = L;
  type Handle = ();
  type Wait = OwnedReserve<T, L, Y>;
  type Unit = Permit<T, L, Y>;
  type Error = SinkError<T>;

  #[inline]
  fn resolve(&self, lane: L) -> usize {
    index_of(lane)
  }

  #[inline]
  fn handle(&self) {}

  #[inline]
  fn wait(&self, (): (), index: usize, lane: L) -> OwnedReserve<T, L, Y> {
    OwnedReserve::new(self, index, lane)
  }

  /// The wait begins with the list this handle last saw, and so with no lock of the fan-out's where
  /// that is still the present set.
  #[inline]
  fn poll(
    &self,
    wait: &mut OwnedReserve<T, L, Y>,
    cx: &mut Context<'_>,
  ) -> Poll<Result<Permit<T, L, Y>, Refused>> {
    wait
      .poll_from(self, cx)
      .map(|granted| granted.map_err(|_| Refused))
  }

  #[inline]
  fn try_take(&self, (): (), index: usize, lane: L) -> Result<Permit<T, L, Y>, (Untaken, ())> {
    self
      .try_reserve_at(index, lane)
      .map_err(|refused| match refused {
        TryReserveError::Full => (Untaken::Full, ()),
        TryReserveError::NoSubscribers => (Untaken::Refused, ()),
      })
  }

  /// `Full` at once, with no walk. The broadcast's take walks its subscribers, and where a later
  /// one is full it gives back what it took in the earlier ones, each unit to the oldest reserve in
  /// that lane's line: one that the sink's wait, holding the unit, would have kept behind it. The
  /// wait's first poll takes room at once where every subscriber has some, and otherwise holds
  /// what it took while it waits. A broadcast with no subscriber is refused by that poll, as
  /// [`Refused`].
  #[inline]
  fn try_take_before_wait(&self, (): (), _: usize, _: L) -> Result<Permit<T, L, Y>, (Untaken, ())> {
    Err((Untaken::Full, ()))
  }

  /// A broadcast refuses where it has no subscriber, and not for good: until the sink is closed, a
  /// `subscribe` gives it room again.
  #[inline]
  fn refused(item: Option<T>) -> SinkError<T> {
    SinkError::NoSubscribers(item)
  }

  #[inline]
  fn held(item: T) -> SinkError<T> {
    SinkError::Held(item)
  }

  #[inline]
  fn not_ready(item: T) -> SinkError<T> {
    SinkError::NotReady(item)
  }

  #[inline]
  fn sink_closed(item: Option<T>) -> SinkError<T> {
    SinkError::SinkClosed(item)
  }
}

impl<T: Clone, L: Lane, Y: Policy<L>> Commit for Broadcast<T, L, Y> {
  #[inline]
  fn send(unit: Permit<T, L, Y>, item: T) -> (Result<(), T>, Option<()>) {
    (unit.send(item).map_err(SendError::into_inner), Some(()))
  }
}

/// Why a broadcast's sink took no item, or could not settle one: the error of [`LaneSink`] and
/// [`RoutedSink`].
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub enum SinkError<T> {
  /// No subscriber took the item: the broadcast has none, as
  /// [`NoSubscribers`](crate::broadcast::NoSubscribers) says, or each one the sink held room in
  /// has left since. It is not final until the sink is closed: after a
  /// [`subscribe`](Broadcast::subscribe), the sink reserves again. Once its `poll_close` has
  /// completed, `poll_ready` and `start_send` answer [`SinkClosed`](Self::SinkClosed), even after
  /// a subscriber joins. The item comes back where there was one.
  NoSubscribers(Option<T>),
  /// The sink was closed, by `poll_close`. It is final. The item comes back where there was one.
  SinkClosed(Option<T>),
  /// The message a [`RoutedSink`] held was refused, because no subscriber took it: from
  /// `poll_ready`, `poll_flush` or `poll_close`. It carries the message that an earlier
  /// `start_send` took. So, through futures-util's `SinkExt`, a `send(msg)` refused at its flush
  /// hands back `msg` itself; and a `send(msg)` or `feed(msg)` refused at its `poll_ready` hands
  /// back an earlier message, and drops `msg` with its future. It is not final: after a
  /// [`subscribe`](Broadcast::subscribe), the sink takes items again, unless `poll_close` answered
  /// it, which closes the sink all the same.
  Held(T),
  /// `start_send` with no room held, on a [`LaneSink`], or with a message still held, on a
  /// [`RoutedSink`]: `poll_ready` had not answered ready. The item comes back.
  NotReady(T),
}

impl<T> SinkError<T> {
  /// The item that was not sent, where there was one.
  #[inline]
  pub fn into_inner(self) -> Option<T> {
    match self {
      Self::NoSubscribers(item) | Self::SinkClosed(item) => item,
      Self::Held(item) | Self::NotReady(item) => Some(item),
    }
  }
}

impl<T> fmt::Debug for SinkError<T> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::NoSubscribers(Some(_)) => f.write_str("NoSubscribers(Some(..))"),
      Self::NoSubscribers(None) => f.write_str("NoSubscribers(None)"),
      Self::SinkClosed(Some(_)) => f.write_str("SinkClosed(Some(..))"),
      Self::SinkClosed(None) => f.write_str("SinkClosed(None)"),
      Self::Held(_) => f.write_str("Held(..)"),
      Self::NotReady(_) => f.write_str("NotReady(..)"),
    }
  }
}

impl<T> fmt::Display for SinkError<T> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::NoSubscribers(_) => fmt::Display::fmt(&NO_SUBSCRIBERS, f),
      Self::SinkClosed(_) => f.write_str("the sink was closed"),
      Self::Held(_) => f.write_str("the message the sink held was refused"),
      Self::NotReady(_) => fmt::Display::fmt(&super::SinkError::NotReady(()), f),
    }
  }
}

impl<T> core::error::Error for SinkError<T> {}

/// A broadcast as a [`Sink`] of items for one lane, made by [`Broadcast::into_sink`]. It is
/// [`reserve`](Broadcast::reserve), then the permit's [`send`](Permit::send): room in the lane of
/// every subscriber, and then the item committed to all of them.
///
/// `poll_ready` waits for one unit of room in the sink's lane of every subscriber, and holds it; a
/// second `poll_ready` takes no more. `start_send` commits through the room held, as
/// [`Permit::send`] does: it never waits for room, and when it returns the item is in each
/// subscriber that has not left, or comes back in the error. A subscriber that joined after the
/// room was granted does not receive it.
/// Nothing is buffered, so dropping the sink loses no item, and `poll_flush` is always ready.
/// `start_send` with no room held is refused by name, [`SinkError::NotReady`].
///
/// A sink that waits is a send that waits. It holds room in the subscribers before the one it
/// waits for (the documentation of [`Broadcast`], "Holding while waiting"), and changes of the
/// subscribers wake its task, at least once after the first one it has not seen, as they wake any
/// send that waits. A sink that is woken, or granted, holds what it has until it is polled again or
/// dropped, as any reserve does: other senders of those lanes find that room taken.
///
/// A broadcast with no subscriber is refused by name, [`SinkError::NoSubscribers`], and not for
/// good while the sink is open: after a [`subscribe`](Broadcast::subscribe), the sink reserves
/// again.
///
/// `poll_close` lets go of what the sink holds, its room in every subscriber or its place in a
/// line, and then of its handle on the broadcast. It closes no channel: the broadcast lets go of
/// its subscribers once its last handle, and every reserve and permit made from one, is gone, as
/// always. After it, [`get_ref`](Self::get_ref) answers `None`, `poll_ready` and `start_send`
/// answer [`SinkClosed`](SinkError::SinkClosed), and `poll_flush` and `poll_close` are ready.
///
/// # Cancel safety
///
/// An item given to a `send` or `feed` future (futures-util's `SinkExt`) is that future's until
/// `poll_ready` answers and `start_send` takes it: dropping the future before that, as the loser of
/// a `select!` is dropped, drops the item. What the sink holds stays in it, its place in line or
/// its room in every subscriber, until it is polled again or dropped. Dropping the sink gives back
/// every unit it holds, each to its lane's oldest waiting reserve first, and leaves the line it
/// waits in, passing on a grant it was given, as a dropped reserve or permit does.
///
/// # Panics
///
/// As [`Permit::send`], in `start_send`: where the item's `Clone` or a policy's `stamp` panics,
/// nothing is committed anywhere, every unit goes back, once, and then the copies made so far, and
/// the item, are dropped by the unwind; the sink then holds nothing.
pub struct LaneSink<T, L: Lane = Single, Y: Policy<L> = DefaultPolicy<L>> {
  core: LaneCore<Broadcast<T, L, Y>>,
}

impl<T, L: Lane, Y: Policy<L>> LaneSink<T, L, Y> {
  /// The broadcast this sink sends through, or `None` once `poll_close` has let it go.
  #[inline]
  pub fn get_ref(&self) -> Option<&Broadcast<T, L, Y>> {
    self.core.target.as_ref()
  }
}

/// No field is pinned.
impl<T, L: Lane, Y: Policy<L>> Unpin for LaneSink<T, L, Y> {}

impl<T: Clone, L: Lane, Y: Policy<L>> Sink<T> for LaneSink<T, L, Y> {
  type Error = SinkError<T>;

  fn poll_ready(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), SinkError<T>>> {
    self.get_mut().core.poll_ready(cx)
  }

  fn start_send(self: Pin<&mut Self>, item: T) -> Result<(), SinkError<T>> {
    self.get_mut().core.start_send(item)
  }

  fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), SinkError<T>>> {
    Poll::Ready(Ok(()))
  }

  fn poll_close(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), SinkError<T>>> {
    self.get_mut().core.poll_close()
  }
}

impl<T, L: Lane, Y: Policy<L>> fmt::Debug for LaneSink<T, L, Y> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("LaneSink")
      .field("lane", &self.core.lane)
      .finish_non_exhaustive()
  }
}

/// A broadcast as a [`Sink`] of routed messages, made by [`Broadcast::into_routed_sink`]. It is
/// [`route`](Broadcast::route), one message at a time.
///
/// `start_send` reads the message's lane once. Where that lane has room in every subscriber, it
/// commits there and then, as [`Permit::send`] does: it never waits for room. Where it has none,
/// the sink keeps the message, and its next `poll_ready`, `poll_flush` or `poll_close` waits for
/// room in that lane of every subscriber and commits it, or hands it back in
/// [`Held`](SinkError::Held) where no subscriber took it. The sink holds one
/// message at most, and reserves in no other lane: a full lane holds back this sink's later
/// messages, and no sender of another lane. A sink that waits is a send that waits, as a
/// [`LaneSink`] that waits is, and room it was granted is taken from other senders of that lane
/// until the sink commits the message through it, or is dropped. `start_send` while a message is
/// held is refused by name, [`SinkError::NotReady`].
///
/// `poll_close` commits the message the sink holds, waiting for room as `poll_flush` does, or
/// hands it back in [`Held`](SinkError::Held) where no subscriber took it; then
/// it lets go of its handle on the broadcast, all the same. It closes no channel. After it,
/// [`get_ref`](Self::get_ref) answers `None`, `poll_ready` and `start_send` answer
/// [`SinkClosed`](SinkError::SinkClosed), and `poll_flush` and `poll_close` are ready.
///
/// # Cancel safety
///
/// A message given to a `send` or `feed` future (futures-util's `SinkExt`) is that future's until
/// `poll_ready` answers and `start_send` takes it: dropping the future before that, as the loser of
/// a `select!` is dropped, drops that message. A message the sink holds already, one that
/// `start_send` found no room for, stays in the sink, with its wait, when such a future or a
/// `flush` future is dropped; dropping the sink drops it, after its wait has given back every unit
/// it holds and left its line, passing on a grant it was given. A message that `start_send`
/// committed is already in the subscribers of the room it was committed through, each one that
/// had not left: a subscriber that joined after that room was granted does not receive it, as
/// [`Permit`] says.
///
/// # Panics
///
/// Where a message's [`lane`](Routed::lane) panics, the panic unwinds out of `start_send` before
/// any room is taken, and the message goes with it. Otherwise as [`Permit::send`].
pub struct RoutedSink<T, L: Lane = Single, Y: Policy<L> = DefaultPolicy<L>> {
  core: RoutedCore<Broadcast<T, L, Y>>,
}

impl<T, L: Lane, Y: Policy<L>> RoutedSink<T, L, Y> {
  /// The broadcast this sink sends through, or `None` once `poll_close` has let it go.
  #[inline]
  pub fn get_ref(&self) -> Option<&Broadcast<T, L, Y>> {
    self.core.target.as_ref()
  }
}

/// No field is pinned.
impl<T, L: Lane, Y: Policy<L>> Unpin for RoutedSink<T, L, Y> {}

impl<T: Clone + Routed<Lane = L>, L: Lane, Y: Policy<L>> Sink<T> for RoutedSink<T, L, Y> {
  type Error = SinkError<T>;

  fn poll_ready(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), SinkError<T>>> {
    self.get_mut().core.poll_ready(cx)
  }

  fn start_send(self: Pin<&mut Self>, msg: T) -> Result<(), SinkError<T>> {
    self.get_mut().core.start_send(msg)
  }

  fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), SinkError<T>>> {
    self.get_mut().core.poll_flush(cx)
  }

  fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), SinkError<T>>> {
    self.get_mut().core.poll_close(cx)
  }
}

impl<T, L: Lane, Y: Policy<L>> fmt::Debug for RoutedSink<T, L, Y> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("RoutedSink")
      .field("holds_a_message", &self.core.held.is_some())
      .finish_non_exhaustive()
  }
}

/// A broadcast's sinks: each owns a handle on the broadcast, and commits through permits, which
/// copy the item for every subscriber that has not left but the last of them.
impl<T: Clone, L: Lane, Y: Policy<L>> Broadcast<T, L, Y> {
  /// This broadcast as a [`Sink`] of items for `lane`: a [`LaneSink`], whose `poll_ready` reserves
  /// one unit of room in the lane of every subscriber, and whose `start_send` commits through it.
  /// The lane is resolved once, here. The sink owns this handle, and gives it back by reference,
  /// [`get_ref`](LaneSink::get_ref): a caller that keeps sending through the broadcast clones the
  /// handle first.
  ///
  /// On a broadcast of routed messages, the sink uses `lane` as it is: the message's own lane is
  /// not read. [`into_routed_sink`](Self::into_routed_sink) reads it.
  #[cfg_attr(docsrs, doc(cfg(feature = "futures-sink")))]
  #[inline]
  pub fn into_sink(self, lane: L) -> LaneSink<T, L, Y> {
    LaneSink {
      core: LaneCore::new(self, lane),
    }
  }
}

/// A broadcast's routed sink: on a broadcast whose item is a [`Routed`] message among the
/// broadcast's own lanes.
impl<T: Clone + Routed<Lane = L>, L: Lane, Y: Policy<L>> Broadcast<T, L, Y> {
  /// This broadcast as a [`Sink`] of routed messages: a [`RoutedSink`], whose `start_send` reads
  /// each message's lane once and sends it there, in every subscriber, holding one message at most
  /// while that lane has no room. The sink owns this handle, and gives it back by reference,
  /// [`get_ref`](RoutedSink::get_ref).
  #[cfg_attr(docsrs, doc(cfg(feature = "futures-sink")))]
  #[inline]
  pub fn into_routed_sink(self) -> RoutedSink<T, L, Y> {
    RoutedSink {
      core: RoutedCore::new(self),
    }
  }
}
