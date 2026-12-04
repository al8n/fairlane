//! A message that names its own lane.

// std's `Arc`, not the crate's loom stand-in: these are the caller's pointers.
use std::{rc::Rc, sync::Arc};

use crate::lane::Lane;

/// A message that names its own lane: the item of a channel, or of a broadcast, whose routed doors
/// send it there.
///
/// The routed doors are a sender's [`route`](crate::Sender::route), with its `try_` and
/// `_blocking` forms and its forms with a limit ([`route_until`](crate::Sender::route_until),
/// [`route_timeout_blocking`](crate::Sender::route_timeout_blocking) and
/// [`route_deadline_blocking`](crate::Sender::route_deadline_blocking)); a permit's
/// [`route`](crate::Permit::route), borrowed or owned; and the routed sink,
/// `Sender::into_routed_sink`, behind the `futures-sink` feature. A broadcast has the same six
/// doors, [`route`](crate::Broadcast::route), [`try_route`](crate::Broadcast::try_route),
/// [`route_blocking`](crate::Broadcast::route_blocking),
/// [`route_until`](crate::Broadcast::route_until),
/// [`route_timeout_blocking`](crate::Broadcast::route_timeout_blocking) and
/// [`route_deadline_blocking`](crate::Broadcast::route_deadline_blocking); its permit's
/// [`route`](crate::broadcast::Permit::route); and its routed sink, `Broadcast::into_routed_sink`.
/// Through them, a lane receives only the messages that name it: through a broadcast, where the
/// message's `Clone` keeps its lane, since every copy goes to the lane read from the original. The
/// plain doors, such as `send(lane, item)` and a permit's `send`, take the lane they are given and
/// do not read the message.
///
/// `#[derive(Routed)]` (the `derive` feature) implements it for an enum, and writes the enum of
/// its lanes beside it: one lane for each variant. A hand-written implementation may route by any
/// rule that reads only the message, such as a field:
///
/// ```
/// # #[cfg(feature = "derive")] {
/// use core::num::NonZeroUsize;
///
/// use fairlane::{Lane, LaneOptions, Options, Routed};
///
/// #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Lane)]
/// enum Urgency {
///   Interactive,
///   Batch,
/// }
///
/// struct Job {
///   urgency: Urgency,
///   rows: Vec<u8>,
/// }
///
/// impl Routed for Job {
///   type Lane = Urgency;
///
///   fn lane(&self) -> Urgency {
///     self.urgency
///   }
/// }
///
/// let options = Options::from_fn(|_| LaneOptions::new(NonZeroUsize::new(4).unwrap()));
/// let (tx, rx) = fairlane::channel::<Job, Urgency>(options)?;
/// tx.route_blocking(Job { urgency: Urgency::Batch, rows: vec![1, 2] })?;
/// tx.route_blocking(Job { urgency: Urgency::Interactive, rows: vec![3] })?;
/// let first = rx.recv_blocking()?;
/// assert_eq!(first.lane(), Urgency::Interactive);
/// assert_eq!(first.into_item().rows, [3]);
/// # }
/// # Ok::<(), Box<dyn core::error::Error>>(())
/// ```
///
/// `Box`, `Arc` and `Rc` of a routed message route as the message does.
///
/// # Contract
///
/// A hand-written implementation must keep all of these:
///
/// - [`lane`](Routed::lane) answers the same lane every time it is asked about the same message;
/// - it reads the message and nothing else: no clock, counter or thread state;
/// - it must not block, and must not call into fairlane. It runs once at a routed door's entry,
///   and inside a permit's `route`, while that permit holds its room (the crate's documentation,
///   "Wakers, policies and items").
///
/// A routed door reads the message's lane once and carries that lane's index from there, so an
/// implementation that breaks the contract can only send a message to another lane than a later
/// call would name. It cannot cost the channel a unit of room or an item.
///
/// Where `lane` panics, the panic unwinds out of a sender's door before any room is taken, or out
/// of a permit's `route` once the permit's room is given back. The message is dropped by the
/// unwind, after the room is back.
pub trait Routed {
  /// The lanes the message is routed among: the lane type of the channels that carry it.
  type Lane: Lane;

  /// The lane this message goes to.
  fn lane(&self) -> Self::Lane;
}

impl<M: Routed + ?Sized> Routed for Box<M> {
  type Lane = M::Lane;

  #[inline]
  fn lane(&self) -> M::Lane {
    <M as Routed>::lane(&**self)
  }
}

impl<M: Routed + ?Sized> Routed for Arc<M> {
  type Lane = M::Lane;

  #[inline]
  fn lane(&self) -> M::Lane {
    <M as Routed>::lane(&**self)
  }
}

impl<M: Routed + ?Sized> Routed for Rc<M> {
  type Lane = M::Lane;

  #[inline]
  fn lane(&self) -> M::Lane {
    <M as Routed>::lane(&**self)
  }
}
