use core::{fmt, mem::ManuallyDrop};

use crate::{
  channel::Shared,
  error::{RouteError, SendError, TryReserveError},
  lane::Lane,
  policy::Policy,
  routed::Routed,
  sender::Sender,
  sync::Arc,
};

/// Room held in one lane, borrowed from its sender. Its `send` commits an item there and never
/// waits for capacity.
///
/// Dropping it unsent gives the room back, to the lane's oldest waiting reserve first.
///
/// ```
/// use core::num::NonZeroUsize;
///
/// use fairlane::Single;
///
/// let (tx, rx) = fairlane::bounded::<&str>(NonZeroUsize::MIN)?;
/// let permit = tx.try_reserve(Single)?;
/// assert_eq!(permit.lane(), Single);
/// assert_eq!(tx.snapshot().remaining(Single), 0);
/// drop(permit);
/// assert_eq!(tx.snapshot().remaining(Single), 1);
/// tx.try_reserve(Single)?.send("ready")?;
/// assert_eq!(rx.try_recv()?.unwrap().into_item(), "ready");
/// # Ok::<(), Box<dyn core::error::Error>>(())
/// ```
#[must_use = "dropping a permit gives its room back unused"]
pub struct Permit<'a, T, L: Lane, Y: Policy<L>> {
  shared: &'a Shared<T, L, Y>,
  /// The lane's index, resolved once when the room was reserved: the commit and the refund go to
  /// this lane whatever `Lane::index` answers later.
  index: usize,
  /// The lane as the caller named it, for [`lane`](Self::lane).
  lane: L,
}

impl<'a, T, L: Lane, Y: Policy<L>> Permit<'a, T, L, Y> {
  #[inline]
  pub(crate) fn new(shared: &'a Shared<T, L, Y>, index: usize, lane: L) -> Self {
    Self {
      shared,
      index,
      lane,
    }
  }

  /// The lane the room is held in.
  #[inline]
  pub fn lane(&self) -> L {
    self.lane
  }

  /// Commits `item` to the permit's lane. It never waits for capacity: the permit holds its room.
  /// Where its position wraps onto a cell that a receiver has claimed and is still freeing, it
  /// spins, then yields its thread, until that receiver runs again.
  ///
  /// It fails only where the permit's lane closed after the permit was granted: with the channel,
  /// or alone, having taken its 2^61 − 1 items ([`Received::ordinal`](crate::Received::ordinal)).
  /// It then hands the item back and lets the room go.
  ///
  /// On a channel of routed messages, the permit's lane is used as it is: the message's own lane
  /// is not read. [`route`](Self::route) reads it.
  ///
  /// # Panics
  ///
  /// - Where the policy's `stamp` panics, before the commit, the room is given back, and then the
  ///   item is dropped by the unwind.
  /// - A `Waker` must not panic, block on the channel or wait for another party's progress
  ///   through it, or call into a channel (the crate's documentation, "Wakers, policies and
  ///   items"): a channel has no executor, and every wake runs on the caller's thread. If one this
  ///   send wakes panics anyway, the panic unwinds out of this call: after the item is committed,
  ///   or, where the lane has spent its positions and closes, with the item it was handing back
  ///   dropped.
  ///
  /// ```
  /// # use core::num::NonZeroUsize;
  /// use fairlane::{SendError, Single};
  ///
  /// # let (tx, rx) = fairlane::bounded::<&str>(NonZeroUsize::MIN)?;
  /// let permit = tx.try_reserve(Single)?;
  /// tx.close();
  /// match permit.send("late") {
  ///   Ok(()) => unreachable!("the channel closed first"),
  ///   Err(SendError(item)) => assert_eq!(item, "late"),
  /// }
  /// # drop(rx);
  /// # Ok::<(), Box<dyn core::error::Error>>(())
  /// ```
  #[inline]
  pub fn send(self, item: T) -> Result<(), SendError<T>> {
    let this = ManuallyDrop::new(self);
    this.shared.commit(this.index, item).map_err(SendError)
  }
}

/// A permit's routed door: on a channel whose item is a [`Routed`] message among the channel's own
/// lanes.
impl<T: Routed<Lane = L>, L: Lane, Y: Policy<L>> Permit<'_, T, L, Y> {
  /// Commits `msg` where it names the permit's lane. It never waits for capacity, and may spin,
  /// then yield, for a cell that a receiver is still freeing, as [`send`](Self::send) does.
  ///
  /// `msg`'s lane is read once, and its index is compared with the index the room was reserved
  /// at, before anything is committed:
  ///
  /// - a message of another lane is refused as [`WrongLane`](RouteError::WrongLane): nothing is
  ///   committed, and the room goes back, to the lane's oldest waiting reserve first;
  /// - a message of the permit's lane is committed as [`send`](Self::send) commits it, at the index
  ///   the room was reserved at, or comes back as [`Closed`](RouteError::Closed) where `send` hands
  ///   its item back.
  ///
  /// The lane is checked before the close, so a message of another lane reads `WrongLane` on a
  /// closed channel too.
  ///
  /// ```
  /// # #[cfg(feature = "derive")] {
  /// use core::num::NonZeroUsize;
  ///
  /// use fairlane::{Lane, LaneOptions, Options, RouteError, Routed};
  ///
  /// #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Lane)]
  /// enum Urgency {
  ///   Interactive,
  ///   Batch,
  /// }
  ///
  /// #[derive(Debug, PartialEq)]
  /// enum Job {
  ///   Query(u32),
  ///   Rows(Vec<u8>),
  /// }
  ///
  /// impl Routed for Job {
  ///   type Lane = Urgency;
  ///
  ///   fn lane(&self) -> Urgency {
  ///     match self {
  ///       Self::Query(_) => Urgency::Interactive,
  ///       Self::Rows(_) => Urgency::Batch,
  ///     }
  ///   }
  /// }
  ///
  /// let options = Options::from_fn(|_| LaneOptions::new(NonZeroUsize::new(4).unwrap()));
  /// let (tx, rx) = fairlane::channel::<Job, Urgency>(options)?;
  /// let permit = tx.try_reserve(Urgency::Interactive)?;
  /// // Rows go to `Batch`, and the permit holds room in `Interactive`.
  /// match permit.route(Job::Rows(vec![1, 2])) {
  ///   Err(RouteError::WrongLane(job)) => assert_eq!(job, Job::Rows(vec![1, 2])),
  ///   other => unreachable!("{other:?}"),
  /// }
  /// // The room went back with the refusal.
  /// assert_eq!(tx.snapshot().remaining(Urgency::Interactive), 4);
  /// # drop(rx);
  /// # }
  /// # Ok::<(), Box<dyn core::error::Error>>(())
  /// ```
  ///
  /// A permit has this door where its sender has [`route`](crate::Sender::route): where the item
  /// names lanes of the channel's own type.
  ///
  /// ```compile_fail
  /// use core::num::NonZeroUsize;
  ///
  /// use fairlane::{Lane, Routed, Single};
  ///
  /// #[derive(Debug, Clone, Copy, PartialEq, Eq)]
  /// struct Elsewhere;
  ///
  /// impl Lane for Elsewhere {
  ///   type N = typenum::U1;
  ///
  ///   fn index(self) -> usize {
  ///     0
  ///   }
  ///
  ///   fn from_index(index: usize) -> Option<Self> {
  ///     (index == 0).then_some(Self)
  ///   }
  ///
  ///   fn as_str(self) -> &'static str {
  ///     "elsewhere"
  ///   }
  /// }
  ///
  /// struct Job;
  ///
  /// impl Routed for Job {
  ///   type Lane = Elsewhere;
  ///
  ///   fn lane(&self) -> Elsewhere {
  ///     Elsewhere
  ///   }
  /// }
  ///
  /// // `Job` names `Elsewhere`'s lanes, and this channel's lane is `Single`.
  /// let (tx, _rx) = fairlane::bounded::<Job>(NonZeroUsize::MIN).unwrap();
  /// let permit = tx.try_reserve(Single).unwrap();
  /// let _ = permit.route(Job);
  /// ```
  ///
  /// # Panics
  ///
  /// - Where `msg`'s [`lane`](Routed::lane) panics, the room is given back, and then the message
  ///   is dropped by the unwind.
  /// - A `Waker` must not panic (the crate's documentation, "Wakers, policies and items"). If one
  ///   that a refused permit's room wakes panics anyway, the panic unwinds out of this call, and
  ///   the message is dropped with it.
  /// - Otherwise as [`send`](Self::send).
  pub fn route(self, msg: T) -> Result<(), RouteError<T>> {
    // The parameters drop after every local, and `msg` before `self`. So the permit is moved into a
    // local: where `lane` unwinds, its room goes back before the message is dropped, as on an
    // unwind out of a send.
    let permit = self;
    let index = permit.shared.resolve(<T as Routed>::lane(&msg));
    if index != permit.index {
      // The room goes back before the message is handed back.
      drop(permit);
      return Err(RouteError::WrongLane(msg));
    }
    permit
      .send(msg)
      .map_err(|SendError(msg)| RouteError::Closed(msg))
  }
}

impl<T, L: Lane, Y: Policy<L>> Drop for Permit<'_, T, L, Y> {
  #[inline]
  fn drop(&mut self) {
    self.shared.lane_at(self.index).release_and_wake();
  }
}

impl<T, L: Lane, Y: Policy<L>> fmt::Debug for Permit<'_, T, L, Y> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("Permit").field("lane", &self.lane).finish()
  }
}

/// Room held in one lane, owning its channel: it holds a [`Sender`], so while it is out the
/// channel stays open even where every other sender is gone.
///
/// ```
/// use core::{future::Future, num::NonZeroUsize, pin::pin, task::{Context, Poll, Waker}};
/// use fairlane::Single;
///
/// let (tx, rx) = fairlane::bounded::<&str>(NonZeroUsize::MIN)?;
/// let reserve = pin!(tx.reserve_owned(Single));
/// let Poll::Ready(Ok(permit)) = reserve.poll(&mut Context::from_waker(Waker::noop())) else {
///   unreachable!("the lane has room");
/// };
/// drop(tx);
/// assert_eq!(permit.lane(), Single);
/// assert!(!rx.is_closed());
/// permit.send("last")?;
/// assert!(rx.is_closed());
/// assert_eq!(rx.try_recv()?.unwrap().into_item(), "last");
/// # Ok::<(), Box<dyn core::error::Error>>(())
/// ```
#[must_use = "dropping a permit gives its room back unused"]
pub struct OwnedPermit<T, L: Lane, Y: Policy<L>> {
  /// `None` once sent.
  sender: Option<Sender<T, L, Y>>,
  /// As [`Permit`]'s: resolved once, when the room was reserved.
  index: usize,
  lane: L,
}

impl<T, L: Lane, Y: Policy<L>> OwnedPermit<T, L, Y> {
  #[inline]
  pub(crate) fn new(sender: Sender<T, L, Y>, index: usize, lane: L) -> Self {
    Self {
      sender: Some(sender),
      index,
      lane,
    }
  }

  /// The lane the room is held in.
  #[inline]
  pub fn lane(&self) -> L {
    self.lane
  }

  /// [`Permit::send`], for an owned permit. Its sender goes once the item is committed. Where it
  /// was the last sender, that closes the channel, and a waker the close runs that panics unwinds
  /// out of this call with the item already committed.
  ///
  /// On a channel of routed messages, the permit's lane is used as it is: the message's own lane
  /// is not read. [`route`](Self::route) reads it.
  ///
  /// # Panics
  ///
  /// As [`Permit::send`].
  pub fn send(mut self, item: T) -> Result<(), SendError<T>> {
    match self.sender.take() {
      Some(sender) => Permit::new(sender.shared(), self.index, self.lane).send(item),
      None => Err(SendError(item)),
    }
  }
}

/// An owned permit's routed door, as a borrowed one's.
impl<T: Routed<Lane = L>, L: Lane, Y: Policy<L>> OwnedPermit<T, L, Y> {
  /// [`Permit::route`], for an owned permit. Its sender goes once the message is committed or
  /// refused. Where it was the last sender, that closes the channel, and a waker the close runs
  /// that panics unwinds out of this call: after the message is committed, or with a refused
  /// message dropped.
  ///
  /// # Panics
  ///
  /// As [`Permit::route`].
  ///
  /// ```
  /// use core::{future::Future, num::NonZeroUsize, pin::pin, task::{Context, Poll, Waker}};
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
  /// let options = Options::from_fn(|_| LaneOptions::new(NonZeroUsize::new(2).unwrap()));
  /// let (tx, rx) = fairlane::channel::<Msg, Urgency>(options)?;
  /// let mut cx = Context::from_waker(Waker::noop());
  /// let r1 = pin!(tx.reserve_owned(Urgency::Interactive));
  /// let Poll::Ready(Ok(p1)) = r1.poll(&mut cx) else { unreachable!() };
  /// assert_eq!(p1.route(Msg(Urgency::Batch, 1)), Err(RouteError::WrongLane(Msg(Urgency::Batch, 1))));
  /// let r2 = pin!(tx.reserve_owned(Urgency::Interactive));
  /// let Poll::Ready(Ok(p2)) = r2.poll(&mut cx) else { unreachable!() };
  /// p2.route(Msg(Urgency::Interactive, 2))?;
  /// assert_eq!(rx.try_recv()?.unwrap().into_item(), Msg(Urgency::Interactive, 2));
  /// # Ok::<(), Box<dyn core::error::Error>>(())
  /// ```
  pub fn route(mut self, msg: T) -> Result<(), RouteError<T>> {
    match self.sender.take() {
      Some(sender) => Permit::new(sender.shared(), self.index, self.lane).route(msg),
      None => Err(RouteError::Closed(msg)),
    }
  }
}

impl<T, L: Lane, Y: Policy<L>> Drop for OwnedPermit<T, L, Y> {
  #[inline]
  fn drop(&mut self) {
    if let Some(sender) = self.sender.take() {
      sender.shared().lane_at(self.index).release_and_wake();
    }
  }
}

impl<T, L: Lane, Y: Policy<L>> fmt::Debug for OwnedPermit<T, L, Y> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("OwnedPermit")
      .field("lane", &self.lane)
      .finish()
  }
}

/// One unit of one lane's room, with a handle on its channel, for a sink. Dropped, it gives the
/// unit back as a dropped [`Permit`] does. It counts as no sender, and is made by a grant, in
/// [`OwnedWait::poll`](crate::sender::OwnedWait::poll), or by [`try_take`](Self::try_take), and by
/// nothing else. The sinks, behind `futures-sink`, are its users; without that feature only the
/// laws make one.
#[cfg_attr(not(any(test, feature = "futures-sink")), allow(dead_code))]
pub(crate) struct Unit<T, L: Lane, Y: Policy<L>> {
  /// `None` once sent: the commit owns the unit from then on.
  shared: Option<Arc<Shared<T, L, Y>>>,
  /// As [`Permit`]'s: resolved once, when the unit was taken.
  index: usize,
  lane: L,
}

/// What [`Unit::try_take`] answers: the unit, holding the handle it was given; or why not, with
/// that handle back.
#[cfg_attr(not(any(test, feature = "futures-sink")), allow(dead_code))]
pub(crate) type Taken<T, L, Y> = Result<Unit<T, L, Y>, (TryReserveError, Arc<Shared<T, L, Y>>)>;

/// What [`Unit::send`] answers: the verdict, beside the unit's handle on its channel where the
/// unit still held one.
#[cfg_attr(not(any(test, feature = "futures-sink")), allow(dead_code))]
pub(crate) type Sent<T, L, Y> = (Result<(), SendError<T>>, Option<Arc<Shared<T, L, Y>>>);

#[cfg_attr(not(any(test, feature = "futures-sink")), allow(dead_code))]
impl<T, L: Lane, Y: Policy<L>> Unit<T, L, Y> {
  /// The unit a grant gave: for [`OwnedWait::poll`](crate::sender::OwnedWait::poll) alone.
  pub(crate) fn granted(shared: Arc<Shared<T, L, Y>>, index: usize, lane: L) -> Self {
    Self {
      shared: Some(shared),
      index,
      lane,
    }
  }

  /// Room now, holding `shared`, a handle on the channel; or why not, with `shared` back:
  /// `try_reserve`'s take, the lane's own. It joins no line.
  pub(crate) fn try_take(shared: Arc<Shared<T, L, Y>>, index: usize, lane: L) -> Taken<T, L, Y> {
    match shared.lane_at(index).try_reserve() {
      Ok(()) => Ok(Self::granted(shared, index, lane)),
      Err(refused) => Err((refused, shared)),
    }
  }

  /// Commits `item` through a [`Permit`] over the unit, and hands the unit's handle back beside
  /// the verdict, for a sink's next item. The unit is consumed first: the commit owns it from then
  /// on, and gives it back itself where it refuses or where a `stamp` unwinds, and the handle goes
  /// with such an unwind.
  pub(crate) fn send(mut self, item: T) -> Sent<T, L, Y> {
    match self.shared.take() {
      Some(shared) => {
        let sent = Permit::new(&shared, self.index, self.lane).send(item);
        (sent, Some(shared))
      }
      None => (Err(SendError(item)), None),
    }
  }
}

impl<T, L: Lane, Y: Policy<L>> Drop for Unit<T, L, Y> {
  #[inline]
  fn drop(&mut self) {
    if let Some(shared) = self.shared.take() {
      shared.lane_at(self.index).release_and_wake();
    }
  }
}
