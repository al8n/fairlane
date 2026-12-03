use core::{
  fmt,
  future::Future,
  pin::Pin,
  task::{Context, Poll},
};

use crate::{
  channel::Shared,
  error::{Closed, SendError, TryReserveError, TrySendError},
  lane::{Lane, Single},
  park::park_on,
  permit::{OwnedPermit, Permit},
  policy::{DefaultPolicy, Policy},
  reserves::Wait,
  routed::Routed,
  snapshot::Snapshot,
  sync::{self, Arc, Weak},
  waiters::Key,
  wake::Spare,
};

/// The sending half of a channel. Clones share the channel; the last one dropped closes it, and
/// what is queued can still be received.
///
/// Every door takes the lane, also on a channel of one lane: `tx.send(Single, item)`. The
/// exception is the routed doors ([`route`](Self::route) and its forms), whose message names the
/// lane.
pub struct Sender<T, L: Lane = Single, Y: Policy<L> = DefaultPolicy<L>> {
  shared: Arc<Shared<T, L, Y>>,
}

impl<T, L: Lane, Y: Policy<L>> Sender<T, L, Y> {
  #[inline]
  pub(crate) fn new(shared: Arc<Shared<T, L, Y>>) -> Self {
    Self { shared }
  }

  #[inline]
  pub(crate) fn shared(&self) -> &Shared<T, L, Y> {
    &self.shared
  }

  /// Room in `lane`, waiting for it where there is none: a [`Permit`].
  ///
  /// Waiting reserves are granted in the order they began to wait, and a reserve that does not
  /// wait never passes one that does. Dropping the future while it waits gives a grant it already
  /// holds to the next waiter.
  ///
  /// It answers [`Closed`] once the channel is closed. A reserve that was granted room, and had
  /// not resumed to take it when the channel closed, answers [`Closed`] too: a close settles every
  /// grant not yet taken up.
  #[inline]
  pub fn reserve(&self, lane: L) -> Reserve<'_, T, L, Y> {
    self.reserve_at(self.shared.resolve(lane), lane)
  }

  #[inline]
  fn reserve_at(&self, index: usize, lane: L) -> Reserve<'_, T, L, Y> {
    Reserve {
      shared: &self.shared,
      index,
      lane,
      wait: Wait::Start,
    }
  }

  /// Room in `lane` now, or why not: [`Full`](TryReserveError::Full) where it has none, or where
  /// an earlier reserve waits for it.
  pub fn try_reserve(&self, lane: L) -> Result<Permit<'_, T, L, Y>, TryReserveError> {
    self.try_reserve_at(self.shared.resolve(lane), lane)
  }

  fn try_reserve_at(&self, index: usize, lane: L) -> Result<Permit<'_, T, L, Y>, TryReserveError> {
    self
      .shared
      .lane_at(index)
      .try_reserve()
      .map(|()| Permit::new(&self.shared, index, lane))
  }

  /// [`reserve`](Self::reserve), parking this thread while it waits.
  ///
  /// ```
  /// # use core::num::NonZeroUsize;
  /// use fairlane::{Closed, Single};
  ///
  /// fn produce(tx: &fairlane::Sender<u32>) {
  ///   loop {
  ///     let permit = match tx.reserve_blocking(Single) {
  ///       Ok(permit) => permit,
  ///       Err(Closed) => return,
  ///     };
  ///     if permit.send(1).is_err() {
  ///       return;
  ///     }
  ///   }
  /// }
  ///
  /// let (tx, rx) = fairlane::bounded::<u32>(NonZeroUsize::MIN)?;
  /// drop(rx);
  /// produce(&tx);
  /// # Ok::<(), fairlane::Malformed>(())
  /// ```
  pub fn reserve_blocking(&self, lane: L) -> Result<Permit<'_, T, L, Y>, Closed> {
    let index = self.shared.resolve(lane);
    match self.try_reserve_at(index, lane) {
      Ok(permit) => Ok(permit),
      Err(TryReserveError::Closed) => Err(Closed),
      Err(TryReserveError::Full) => park_on(self.reserve_at(index, lane)),
    }
  }

  /// [`reserve`](Self::reserve), for a permit that owns its channel: an [`OwnedPermit`].
  #[inline]
  pub fn reserve_owned(&self, lane: L) -> ReserveOwned<T, L, Y> {
    let index = self.shared.resolve(lane);
    ReserveOwned {
      sender: Some(self.clone()),
      index,
      lane,
      wait: Wait::Start,
    }
  }

  /// Reserves room in `lane`, waiting for it, and commits `item` there. The item comes back in
  /// the error where the channel is closed.
  ///
  /// On a channel of routed messages, the lane given is used as it is: the message's own lane is
  /// not read.
  ///
  /// # Panics
  ///
  /// As [`Permit::send`]: a panicking `stamp`, or a `Waker` that panics against its contract,
  /// unwinds out of the poll, and an item being handed back may be dropped with it.
  #[inline]
  pub fn send(&self, lane: L, item: T) -> Sending<'_, T, L, Y> {
    Sending {
      reserve: self.reserve(lane),
      item: Some(item),
    }
  }

  /// Commits `item` to `lane` now, or hands it back: `Full` where the lane has no room, or where
  /// an earlier reserve waits for it.
  ///
  /// On a channel of routed messages, the lane given is used as it is: the message's own lane is
  /// not read.
  ///
  /// # Panics
  ///
  /// As [`Permit::send`].
  pub fn try_send(&self, lane: L, item: T) -> Result<(), TrySendError<T>> {
    self.try_send_at(self.shared.resolve(lane), lane, item)
  }

  fn try_send_at(&self, index: usize, lane: L, item: T) -> Result<(), TrySendError<T>> {
    match self.try_reserve_at(index, lane) {
      Ok(permit) => permit
        .send(item)
        .map_err(|SendError(item)| TrySendError::Closed(item)),
      Err(TryReserveError::Full) => Err(TrySendError::Full(item)),
      Err(TryReserveError::Closed) => Err(TrySendError::Closed(item)),
    }
  }

  /// [`send`](Self::send), parking this thread while it waits.
  ///
  /// On a channel of routed messages, the lane given is used as it is: the message's own lane is
  /// not read.
  ///
  /// # Panics
  ///
  /// As [`Permit::send`].
  pub fn send_blocking(&self, lane: L, item: T) -> Result<(), SendError<T>> {
    let index = self.shared.resolve(lane);
    match self.try_send_at(index, lane, item) {
      Ok(()) => Ok(()),
      Err(TrySendError::Closed(item)) => Err(SendError(item)),
      Err(TrySendError::Full(item)) => park_on(Sending {
        reserve: self.reserve_at(index, lane),
        item: Some(item),
      }),
    }
  }

  /// Closes the channel: no reserve is granted and no permit commits from now on, in any lane.
  /// Every waiting reserve resolves [`Closed`], and what is queued can still be received.
  ///
  /// The lanes close one after another, in index order, so a commit to a later lane can land
  /// while an earlier lane is closed; once this call returns, nothing commits anywhere. True for
  /// the one call that closed the channel.
  ///
  /// A lane is closed at one instant. From it on no permit commits to the lane, and a receive
  /// that finds the lane empty reads it ended; before it no reserve of the lane answers
  /// [`Closed`].
  ///
  /// A close marks lane by lane. Every waiter it resolves is woken, on this thread or on a thread
  /// whose close, or whose send to a lane that spends its last position, delivers that wake first,
  /// and none is lost. A wake is delivered by the thread that took it, so a thread paused there
  /// delays that wake, and does not lose it. A waiter woken by one lane's close may find a later
  /// lane still open until this call completes. Their wakers must keep the crate's contract
  /// ("Wakers, policies and items").
  #[inline]
  pub fn close(&self) -> bool {
    self.shared.close()
  }

  /// Whether the channel is closed: every lane is, by a close or each alone at its last position.
  #[inline]
  pub fn is_closed(&self) -> bool {
    self.shared.is_closed()
  }

  /// Resolves once the channel is closed.
  #[inline]
  pub fn closed(&self) -> WhenClosed<'_, T, L, Y> {
    WhenClosed {
      shared: &self.shared,
      key: None,
    }
  }

  /// The channel's policy. Its numbers are live: the next choice reads them.
  #[inline]
  pub fn policy(&self) -> &Y {
    self.shared.policy()
  }

  /// A reading of the channel's queues.
  #[inline]
  pub fn snapshot(&self) -> Snapshot<L> {
    self.shared.snapshot()
  }

  /// A [`WeakSender`] of the channel: one that is not counted as a sender, and so does not hold
  /// the channel open.
  #[inline]
  pub fn downgrade(&self) -> WeakSender<T, L, Y> {
    WeakSender {
      shared: sync::downgrade(&self.shared),
    }
  }

  /// The channel's senders: every [`Sender`], those held by an [`OwnedPermit`] and by a pending
  /// [`reserve_owned`](Self::reserve_owned) among them. A [`WeakSender`] is not counted, and a
  /// borrowed permit or future holds no sender of its own. Read through a sender, it is at least
  /// 1.
  ///
  /// One reading, true at one instant during the call: by the time it is compared, handles may
  /// have been cloned or dropped. Never decide liveness by a count:
  /// [`is_closed`](Self::is_closed), [`closed`](Self::closed) and a send's answer are the doors for
  /// that.
  #[inline]
  pub fn sender_count(&self) -> usize {
    self.shared.sender_count()
  }

  /// The channel's receivers, read as [`sender_count`](Self::sender_count) is. Zero, read through a
  /// sender, says that every receiver has gone, and the channel is closed or closing.
  #[inline]
  pub fn receiver_count(&self) -> usize {
    self.shared.receiver_count()
  }

  /// Whether `other` is a sender of the same channel: an identity, true for as long as both
  /// live. Two channels made from equal options are not the same channel.
  #[inline]
  pub fn same_channel(&self, other: &Self) -> bool {
    Arc::ptr_eq(&self.shared, &other.shared)
  }
}

/// The routed doors: on a channel whose item is a [`Routed`] message among the channel's own lanes,
/// each sends a message to the lane it names.
impl<T: Routed<Lane = L>, L: Lane, Y: Policy<L>> Sender<T, L, Y> {
  /// [`send`](Self::send), to the lane `msg` names. The lane is read once, here: the wait, the
  /// grant and the commit all go to that lane.
  ///
  /// ```
  /// # #[cfg(feature = "derive")] {
  /// use fairlane::{Lane, Routed, Sender};
  ///
  /// #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Lane)]
  /// enum Urgency {
  ///   Interactive,
  ///   Batch,
  /// }
  ///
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
  /// async fn produce(tx: Sender<Job, Urgency>) {
  ///   for query in 0..8 {
  ///     // Waits for room in `Interactive`, the lane a query names.
  ///     if tx.route(Job::Query(query)).await.is_err() {
  ///       return;
  ///     }
  ///   }
  ///   let _ = tx.route(Job::Rows(vec![1, 2, 3])).await;
  /// }
  /// # }
  /// ```
  ///
  /// The routed doors exist where the item names lanes of the channel's own type. A channel of
  /// items that name no lane has none:
  ///
  /// ```compile_fail
  /// use core::num::NonZeroUsize;
  ///
  /// let (tx, _rx) = fairlane::bounded::<u32>(NonZeroUsize::MIN).unwrap();
  /// // `u32` is not `Routed`.
  /// let _ = tx.route(7);
  /// ```
  ///
  /// Nor has a channel whose lanes are not the ones its messages name. Such a channel is made
  /// without complaint, and its routed doors do not compile:
  ///
  /// ```compile_fail
  /// use core::num::NonZeroUsize;
  ///
  /// use fairlane::{Lane, Routed};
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
  /// let _ = tx.route(Job);
  /// ```
  ///
  /// # Panics
  ///
  /// Where `msg`'s [`lane`](Routed::lane) panics, the panic unwinds out of this call before any
  /// room is taken, and the message goes with it. Otherwise as [`send`](Self::send).
  #[inline]
  pub fn route(&self, msg: T) -> Sending<'_, T, L, Y> {
    let lane = <T as Routed>::lane(&msg);
    self.send(lane, msg)
  }

  /// [`try_send`](Self::try_send), to the lane `msg` names: committed now, or handed back. The
  /// lane is read once, here.
  ///
  /// # Panics
  ///
  /// Where `msg`'s [`lane`](Routed::lane) panics, the panic unwinds out of this call before any
  /// room is taken, and the message goes with it. Otherwise as [`try_send`](Self::try_send).
  pub fn try_route(&self, msg: T) -> Result<(), TrySendError<T>> {
    let lane = <T as Routed>::lane(&msg);
    self.try_send(lane, msg)
  }

  /// [`route`](Self::route), parking this thread while it waits. The lane is read once, here,
  /// before the first try: a wait after it is for room in the same lane.
  ///
  /// # Panics
  ///
  /// Where `msg`'s [`lane`](Routed::lane) panics, the panic unwinds out of this call before any
  /// room is taken, and the message goes with it. Otherwise as
  /// [`send_blocking`](Self::send_blocking).
  pub fn route_blocking(&self, msg: T) -> Result<(), SendError<T>> {
    let lane = <T as Routed>::lane(&msg);
    self.send_blocking(lane, msg)
  }
}

impl<T, L: Lane, Y: Policy<L>> Clone for Sender<T, L, Y> {
  #[inline]
  fn clone(&self) -> Self {
    self.shared.add_sender();
    Self {
      shared: self.shared.clone(),
    }
  }
}

impl<T, L: Lane, Y: Policy<L>> Drop for Sender<T, L, Y> {
  #[inline]
  fn drop(&mut self) {
    self.shared.drop_sender();
  }
}

impl<T, L: Lane, Y: Policy<L>> fmt::Debug for Sender<T, L, Y> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("Sender")
      .field("closed", &self.is_closed())
      .finish_non_exhaustive()
  }
}

/// A sender that does not hold the channel open, made by [`Sender::downgrade`]. It is not counted
/// as a sender: the channel closes when its last [`Sender`] goes, whatever weak senders exist.
/// [`upgrade`](Self::upgrade) gives a [`Sender`] while one is still alive, and its `None` is how a
/// weak sender learns that every sender has gone.
///
/// It owns none of the channel's state: once every sender and receiver is gone, the queues are
/// freed, and only the allocation's shell waits for the weak senders.
pub struct WeakSender<T, L: Lane = Single, Y: Policy<L> = DefaultPolicy<L>> {
  shared: Weak<Shared<T, L, Y>>,
}

impl<T, L: Lane, Y: Policy<L>> WeakSender<T, L, Y> {
  /// A [`Sender`] of the channel, counted as one, while the channel still has a sender: `None`
  /// once its last sender is gone, and for ever after.
  ///
  /// It never counts a sender from none. The last sender's drop closes the channel, so no
  /// upgrade can hand out a sender of a channel that the drop is closing. `Some` promises a
  /// sender, not an open channel: after [`close`](Sender::close) the senders are still alive, so
  /// `upgrade` answers `Some`, and that sender reads [`is_closed`](Sender::is_closed).
  ///
  /// ```
  /// use core::num::NonZeroUsize;
  /// use fairlane::Single;
  ///
  /// let (tx, rx) = fairlane::bounded::<u32>(NonZeroUsize::MIN)?;
  /// let weak = tx.downgrade();
  /// let upgraded = weak.upgrade().expect("a sender is alive");
  /// upgraded.try_send(Single, 1).unwrap();
  /// drop((tx, upgraded));
  /// // The last sender is gone: the channel is closed, and no upgrade succeeds again.
  /// assert!(weak.upgrade().is_none());
  /// assert_eq!(rx.recv_blocking().unwrap().into_item(), 1);
  /// # Ok::<(), fairlane::Malformed>(())
  /// ```
  pub fn upgrade(&self) -> Option<Sender<T, L, Y>> {
    let shared = self.shared.upgrade()?;
    shared.try_add_sender().then(|| Sender::new(shared))
  }
}

impl<T, L: Lane, Y: Policy<L>> Clone for WeakSender<T, L, Y> {
  #[inline]
  fn clone(&self) -> Self {
    Self {
      shared: self.shared.clone(),
    }
  }
}

impl<T, L: Lane, Y: Policy<L>> fmt::Debug for WeakSender<T, L, Y> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("WeakSender").finish_non_exhaustive()
  }
}

impl<T, L: Lane, Y: Policy<L>> Shared<T, L, Y> {
  /// Polls the reserve at `wait`, of lane `index`, to its verdict. Wakers it no longer needs go to
  /// `spare`, which the caller drops once it owns the verdict.
  #[inline]
  fn poll_reserve(
    &self,
    index: usize,
    wait: &mut Wait,
    cx: &mut Context<'_>,
    spare: &mut Spare,
  ) -> Poll<Result<(), Closed>> {
    self
      .lane_at(index)
      .poll_reserve(wait, cx.waker(), spare, self.address())
  }

  /// A reserve dropped: one that waits leaves the line, passing on a grant it holds.
  #[inline]
  fn leave_reserve(&self, index: usize, wait: &mut Wait) {
    self.lane_at(index).leave_reserve(wait);
  }
}

/// The future of [`Sender::reserve`]: a [`Permit`], or [`Closed`].
#[must_use = "a future does nothing unless polled"]
pub struct Reserve<'a, T, L: Lane, Y: Policy<L>> {
  shared: &'a Shared<T, L, Y>,
  /// The lane's index, resolved once by the door: every poll, the grant and a cancel name it.
  index: usize,
  lane: L,
  wait: Wait,
}

/// No field is pinned.
impl<T, L: Lane, Y: Policy<L>> Unpin for Reserve<'_, T, L, Y> {}

impl<'a, T, L: Lane, Y: Policy<L>> Future for Reserve<'a, T, L, Y> {
  type Output = Result<Permit<'a, T, L, Y>, Closed>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    let mut spare = Spare::new();
    let output = this
      .shared
      .poll_reserve(this.index, &mut this.wait, cx, &mut spare)
      .map_ok(|()| Permit::new(this.shared, this.index, this.lane));
    // The permit exists before a spare waker's drop runs, so a panic there gives its room back.
    drop(spare);
    output
  }
}

impl<T, L: Lane, Y: Policy<L>> Drop for Reserve<'_, T, L, Y> {
  #[inline]
  fn drop(&mut self) {
    self.shared.leave_reserve(self.index, &mut self.wait);
  }
}

impl<T, L: Lane, Y: Policy<L>> fmt::Debug for Reserve<'_, T, L, Y> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("Reserve")
      .field("lane", &self.lane)
      .finish_non_exhaustive()
  }
}

/// The future of [`Sender::reserve_owned`]: an [`OwnedPermit`], or [`Closed`].
#[must_use = "a future does nothing unless polled"]
pub struct ReserveOwned<T, L: Lane, Y: Policy<L>> {
  /// `None` once the permit took it.
  sender: Option<Sender<T, L, Y>>,
  /// As [`Reserve`]'s: resolved once by the door.
  index: usize,
  lane: L,
  wait: Wait,
}

/// No field is pinned.
impl<T, L: Lane, Y: Policy<L>> Unpin for ReserveOwned<T, L, Y> {}

impl<T, L: Lane, Y: Policy<L>> Future for ReserveOwned<T, L, Y> {
  type Output = Result<OwnedPermit<T, L, Y>, Closed>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    let Some(sender) = &this.sender else {
      return Poll::Pending;
    };
    let mut spare = Spare::new();
    let output = match sender
      .shared
      .poll_reserve(this.index, &mut this.wait, cx, &mut spare)
    {
      Poll::Pending => Poll::Pending,
      Poll::Ready(Err(closed)) => Poll::Ready(Err(closed)),
      Poll::Ready(Ok(())) => match this.sender.take() {
        Some(sender) => Poll::Ready(Ok(OwnedPermit::new(sender, this.index, this.lane))),
        None => Poll::Pending,
      },
    };
    // As `Reserve`'s: the permit exists before a spare waker's drop runs.
    drop(spare);
    output
  }
}

impl<T, L: Lane, Y: Policy<L>> Drop for ReserveOwned<T, L, Y> {
  #[inline]
  fn drop(&mut self) {
    if let Some(sender) = &self.sender {
      sender.shared.leave_reserve(self.index, &mut self.wait);
    }
  }
}

impl<T, L: Lane, Y: Policy<L>> fmt::Debug for ReserveOwned<T, L, Y> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("ReserveOwned")
      .field("lane", &self.lane)
      .finish_non_exhaustive()
  }
}

/// The future of [`Sender::send`].
#[must_use = "a future does nothing unless polled"]
pub struct Sending<'a, T, L: Lane, Y: Policy<L>> {
  reserve: Reserve<'a, T, L, Y>,
  /// `None` once sent, or handed back.
  item: Option<T>,
}

/// The item is moved, never pinned.
impl<T, L: Lane, Y: Policy<L>> Unpin for Sending<'_, T, L, Y> {}

impl<T, L: Lane, Y: Policy<L>> Future for Sending<'_, T, L, Y> {
  type Output = Result<(), SendError<T>>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    let reserve = &mut this.reserve;
    let mut spare = Spare::new();
    let verdict =
      match reserve
        .shared
        .poll_reserve(reserve.index, &mut reserve.wait, cx, &mut spare)
      {
        Poll::Pending => return Poll::Pending,
        Poll::Ready(verdict) => verdict,
      };
    let permit = verdict.map(|()| Permit::new(reserve.shared, reserve.index, reserve.lane));
    // As `Reserve`'s: the permit exists before a spare waker's drop runs, and the item is still
    // the future's.
    drop(spare);
    let Some(item) = this.item.take() else {
      return Poll::Pending;
    };
    Poll::Ready(match permit {
      Ok(permit) => permit.send(item),
      Err(Closed) => Err(SendError(item)),
    })
  }
}

impl<T, L: Lane, Y: Policy<L>> fmt::Debug for Sending<'_, T, L, Y> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("Sending")
      .field("lane", &self.reserve.lane)
      .finish_non_exhaustive()
  }
}

/// The future of [`Sender::closed`]: resolves once the channel is closed.
#[must_use = "a future does nothing unless polled"]
pub struct WhenClosed<'a, T, L: Lane, Y: Policy<L>> {
  shared: &'a Shared<T, L, Y>,
  /// Its place in the closers' line, once it waits.
  key: Option<Key>,
}

impl<T, L: Lane, Y: Policy<L>> Future for WhenClosed<'_, T, L, Y> {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    let this = self.get_mut();
    this.shared.poll_closed(&mut this.key, cx.waker())
  }
}

impl<T, L: Lane, Y: Policy<L>> Drop for WhenClosed<'_, T, L, Y> {
  #[inline]
  fn drop(&mut self) {
    self.shared.leave_closed(&mut self.key);
  }
}

impl<T, L: Lane, Y: Policy<L>> fmt::Debug for WhenClosed<'_, T, L, Y> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("WhenClosed").finish_non_exhaustive()
  }
}
