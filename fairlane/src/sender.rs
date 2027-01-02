use core::{
  fmt,
  future::Future,
  mem,
  pin::Pin,
  task::{Context, Poll},
  time::Duration,
};
use std::time::Instant;

use crate::{
  channel::Shared,
  counters::{self, Event},
  error::{
    Closed, ReserveTimeoutError, SendError, SendTimeoutError, TryReserveError, TrySendError,
  },
  lane::{Lane, Single},
  park::{Deadline, park_on_spinning, park_on_until_spinning},
  permit::{OwnedPermit, Permit, Unit},
  policy::{DefaultPolicy, Policy},
  reserves::Wait,
  routed::Routed,
  snapshot::Snapshot,
  sync::{self, Arc, Weak},
  until::{Door, Stage, Until, polled_after_answer},
  waiters::Key,
  wake::{Spare, Wakes},
};

/// The sending half of a channel. Clones share the channel; the last one dropped closes it, and
/// what is queued can still be received.
///
/// Every door takes the lane, also on a channel of one lane: `tx.send(Single, item)`. The
/// exception is the routed doors ([`route`](Self::route) and its forms), whose message names the
/// lane.
///
/// ```
/// use core::num::NonZeroUsize;
///
/// use fairlane::{Ended, Single};
///
/// let (tx, rx) = fairlane::bounded::<&str>(NonZeroUsize::new(4).unwrap())?;
/// let tx2 = tx.clone();
/// tx.send_blocking(Single, "a")?;
/// tx2.send_blocking(Single, "b")?;
/// drop((tx, tx2));
/// assert_eq!(rx.recv_blocking()?.into_item(), "a");
/// assert_eq!(rx.recv_blocking()?.into_item(), "b");
/// assert!(matches!(rx.recv_blocking(), Err(Ended { .. })));
/// # Ok::<(), Box<dyn core::error::Error>>(())
/// ```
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

  /// The channel's `Arc`, for a value that holds the channel and counts as no sender.
  #[cfg_attr(not(any(test, feature = "futures-sink")), allow(dead_code))]
  #[inline]
  pub(crate) fn shared_arc(&self) -> &Arc<Shared<T, L, Y>> {
    &self.shared
  }

  /// The strong count of the channel's `Arc`: one for each half and each handle that holds the
  /// channel. A door for the sinks' laws, built with them.
  #[cfg(all(test, not(loom), feature = "futures-sink"))]
  pub(crate) fn strong_count(&self) -> usize {
    Arc::strong_count(&self.shared)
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
  ///
  /// # Cancel safety
  ///
  /// Dropping the future while it waits leaves its line. A grant it held passes to the next reserve
  /// in line, so no unit is lost. It loses its place: a reserve made again joins at the back.
  ///
  /// ```
  /// use core::{future::Future, num::NonZeroUsize, pin::pin, task::{Context, Poll, Waker}};
  ///
  /// use fairlane::Single;
  ///
  /// let (tx, rx) = fairlane::bounded::<&str>(NonZeroUsize::MIN)?;
  /// let reserve = pin!(tx.reserve(Single));
  /// let Poll::Ready(Ok(permit)) = reserve.poll(&mut Context::from_waker(Waker::noop())) else {
  ///   unreachable!("the lane has room");
  /// };
  /// permit.send("built-after-reserve")?;
  /// assert_eq!(rx.try_recv()?.unwrap().into_item(), "built-after-reserve");
  /// # Ok::<(), Box<dyn core::error::Error>>(())
  /// ```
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
  ///
  /// Room that comes back while a reserve waits goes to the waiting reserves first, oldest first,
  /// and that is done by the time the call that gave it back returns: a receive that took items,
  /// or a permit dropped unsent. Until then this answers `Full`, even of a lane that another call
  /// has just found empty.
  ///
  /// ```
  /// use core::num::NonZeroUsize;
  ///
  /// use fairlane::{Single, TryReserveError};
  ///
  /// let (tx, rx) = fairlane::bounded::<u32>(NonZeroUsize::MIN)?;
  /// let permit = tx.try_reserve(Single)?;
  /// assert_eq!(tx.try_reserve(Single).unwrap_err(), TryReserveError::Full);
  /// permit.send(7)?;
  /// assert_eq!(rx.try_recv()?.unwrap().into_item(), 7);
  /// # Ok::<(), Box<dyn core::error::Error>>(())
  /// ```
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

  /// [`try_reserve_at`](Self::try_reserve_at) for a blocking door: the lane's take, made again
  /// under a bounded backoff while a reserve in line refuses it, or while the lane is full until a
  /// share of it is free, and answered as the `try_` door answers it.
  fn spin_reserve_at(&self, index: usize, lane: L) -> Result<Permit<'_, T, L, Y>, TryReserveError> {
    self
      .shared
      .lane_at(index)
      .reserve_behind_a_line()
      .map(|()| Permit::new(&self.shared, index, lane))
  }

  /// [`reserve`](Self::reserve), parking this thread while it waits. Where other reserves are in
  /// line, or where its lane is nearly full, it may spin for a few microseconds before it parks.
  ///
  /// ```
  /// # use core::num::NonZeroUsize;
  /// use fairlane::{Closed, Single};
  ///
  /// fn produce(tx: &fairlane::Sender<u32>) {
  ///   loop {
  ///     let permit = match tx.reserve_blocking(Single) {
  ///       Ok(permit) => permit,
  ///       Err(Closed { .. }) => return,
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
    match self.spin_reserve_at(index, lane) {
      Ok(permit) => Ok(permit),
      Err(TryReserveError::Closed) => Err(Closed::new()),
      Err(TryReserveError::Full) => park_on_spinning(self.reserve_at(index, lane), Reserve::behind),
    }
  }

  /// [`reserve`](Self::reserve), until the future `limit` completes: a [`Permit`], or
  /// [`Timeout`](ReserveTimeoutError::Timeout) once the limit has completed.
  ///
  /// It tries once, then looks at the limit, and only then joins the line: with room it answers at
  /// once, and with a limit that has come already it answers `Timeout` and joins no line. Once in
  /// line, each poll looks at the wait before the limit, and answers `Timeout` only where the limit
  /// is then complete. A grant or a close that came before that look at the wait wins; one that
  /// comes after it does not change the answer. The wait then leaves its line as a dropped wait
  /// does, and such a grant goes to the next reserve.
  ///
  /// # Errors
  ///
  /// [`ReserveTimeoutError::Timeout`] where the limit is seen complete after the wait, looked at
  /// first, was not granted; and [`ReserveTimeoutError::Closed`] once the lane is closed.
  ///
  /// # The limit
  ///
  /// `limit` is any future: this door waits until the future `limit` completes, and no longer. Its
  /// output is dropped. It must be `Unpin`; pin a timer that is not, as in `pin!(sleep(d))`.
  ///
  /// The door polls `limit` until it completes, and never after that, nor after the door has
  /// answered. A limit that has not completed can be given to the next door, by `limit.as_mut()`
  /// or `&mut limit`.
  ///
  /// **fairlane cannot tell that a limit completed in an earlier door.** One given to a second door
  /// after it has completed must answer `Ready` again, and timers do not promise that: tokio's
  /// `Sleep` may answer `Pending` for a turn where its task's budget is spent; futures-timer's
  /// `Delay`, under wasm-bindgen, throws when it is polled after it completed; async-io's `Timer`
  /// never answers again; `core::future::ready` panics at a second poll; and a `fuse()`d future
  /// answers `Pending` for ever. To share one deadline across doors, give each door its own timer
  /// to that deadline, as tokio's `sleep_until(deadline)` or async-io's `Timer::at(deadline)`.
  ///
  /// The limit is polled inside this door's poll: at the first poll before the wait joins the line,
  /// and after that while the wait holds its place in it. It is polled through a context of its
  /// own, made from the caller's waker. It must not block, and must not call into the channel it
  /// limits.
  ///
  /// # Cancel safety
  ///
  /// Dropping the future while it waits leaves its line. A grant it held passes to the next
  /// reserve in line, so no unit is lost. It loses its place: a reserve made again joins at the
  /// back.
  ///
  /// # Panics
  ///
  /// A limit that panics unwinds out of the poll. The door's future still holds its wait, and
  /// leaves its line when it is dropped. So does a limit's output whose drop panics, after the door
  /// has recorded that the limit completed: the limit is never polled again, and the next poll
  /// answers as the wait, looked at first, answers: a permit where it was granted, or `Closed` once
  /// the lane is closed. Where the wait has no answer, the door answers `Timeout`.
  ///
  /// ```
  /// use core::{
  ///   future::{Future, ready},
  ///   num::NonZeroUsize,
  ///   pin::pin,
  ///   task::{Context, Poll, Waker},
  /// };
  /// use fairlane::{ReserveTimeoutError, Single};
  ///
  /// let (tx, _rx) = fairlane::bounded::<u32>(NonZeroUsize::MIN)?;
  /// tx.try_send(Single, 1)?;
  /// let wait = pin!(tx.reserve_until(Single, ready(())));
  /// assert!(matches!(
  ///   wait.poll(&mut Context::from_waker(Waker::noop())),
  ///   Poll::Ready(Err(ReserveTimeoutError::Timeout))
  /// ));
  /// # Ok::<(), Box<dyn core::error::Error>>(())
  /// ```
  #[inline]
  pub fn reserve_until<F: Future + Unpin>(
    &self,
    lane: L,
    limit: F,
  ) -> ReserveUntil<'_, T, L, Y, F> {
    ReserveUntil {
      door: ReserveDoor {
        sender: self,
        index: self.shared.resolve(lane),
        lane,
      },
      until: Until::new((), limit),
    }
  }

  /// [`reserve_blocking`](Self::reserve_blocking), giving up once `timeout` has passed: a
  /// [`Permit`], or [`Timeout`](ReserveTimeoutError::Timeout). Where other reserves are in line,
  /// or where its lane is nearly full, it may spin for a few microseconds before it parks.
  ///
  /// A nonzero timeout reads the clock once, at entry, to make its deadline. The door then tries
  /// once, and parks against that deadline, polling its wait each time it is woken. It checks the
  /// deadline only after a poll of the wait that found no grant, and answers `Timeout` only where
  /// the deadline has then passed. A grant or a close that came before that poll wins; one that
  /// comes after it does not change the answer. The wait then leaves its line as a dropped wait
  /// does, and such a grant goes to the next reserve. A zero timeout makes it
  /// [`try_reserve`](Self::try_reserve), answering `Timeout` where that answers `Full`, and takes
  /// no deadline, so it reads no clock; a timeout too large to add to now is no limit, and it waits
  /// as `reserve_blocking` does.
  ///
  /// # Errors
  ///
  /// [`ReserveTimeoutError::Timeout`] where the deadline is seen passed after the wait, looked at
  /// first, was not granted; and [`ReserveTimeoutError::Closed`] once the lane is closed.
  ///
  /// # Panics
  ///
  /// Where std has no clock, as on `wasm32-unknown-unknown`, a nonzero timeout panics in
  /// `Instant::now`, before the door tries.
  ///
  /// ```
  /// use core::{num::NonZeroUsize, time::Duration};
  ///
  /// use fairlane::{ReserveTimeoutError, Single};
  ///
  /// let (tx, rx) = fairlane::bounded::<u32>(NonZeroUsize::MIN)?;
  /// tx.try_send(Single, 1)?;
  /// assert_eq!(
  ///   tx.reserve_timeout_blocking(Single, Duration::ZERO).unwrap_err(),
  ///   ReserveTimeoutError::Timeout
  /// );
  /// assert_eq!(rx.try_recv()?.unwrap().into_item(), 1);
  /// tx.reserve_timeout_blocking(Single, Duration::ZERO)?.send(2)?;
  /// assert_eq!(rx.try_recv()?.unwrap().into_item(), 2);
  /// # Ok::<(), Box<dyn core::error::Error>>(())
  /// ```
  pub fn reserve_timeout_blocking(
    &self,
    lane: L,
    timeout: Duration,
  ) -> Result<Permit<'_, T, L, Y>, ReserveTimeoutError> {
    // A zero timeout is the `try_` door alone, and takes no deadline: some targets have no clock.
    if timeout.is_zero() {
      return self.try_reserve(lane).map_err(|error| match error {
        TryReserveError::Full => ReserveTimeoutError::Timeout,
        TryReserveError::Closed => ReserveTimeoutError::Closed,
      });
    }
    match Instant::now().checked_add(timeout) {
      Some(deadline) => self.reserve_parked(lane, &deadline),
      None => self
        .reserve_blocking(lane)
        .map_err(ReserveTimeoutError::from),
    }
  }

  /// [`reserve_blocking`](Self::reserve_blocking), giving up at `deadline`: as
  /// [`reserve_timeout_blocking`](Self::reserve_timeout_blocking), with the instant given. A
  /// deadline that has passed already makes it [`try_reserve`](Self::try_reserve), answering
  /// `Timeout` where that answers `Full`. Where other reserves are in line, or where its lane is
  /// nearly full, it may spin for a few microseconds before it parks.
  ///
  /// # Errors
  ///
  /// As [`reserve_timeout_blocking`](Self::reserve_timeout_blocking):
  /// [`ReserveTimeoutError::Timeout`] where the deadline is seen passed after the wait, looked at
  /// first, was not granted; and [`ReserveTimeoutError::Closed`] once the lane is closed.
  ///
  /// ```
  /// use core::num::NonZeroUsize;
  /// use std::time::Instant;
  ///
  /// use fairlane::{ReserveTimeoutError, Single};
  ///
  /// let (tx, _rx) = fairlane::bounded::<u32>(NonZeroUsize::MIN)?;
  /// tx.try_send(Single, 1)?;
  /// assert_eq!(
  ///   tx.reserve_deadline_blocking(Single, Instant::now()).unwrap_err(),
  ///   ReserveTimeoutError::Timeout
  /// );
  /// # Ok::<(), Box<dyn core::error::Error>>(())
  /// ```
  pub fn reserve_deadline_blocking(
    &self,
    lane: L,
    deadline: Instant,
  ) -> Result<Permit<'_, T, L, Y>, ReserveTimeoutError> {
    self.reserve_parked(lane, &deadline)
  }

  /// The blocking reserve with a deadline: the `try_` door once; then, where the deadline has not
  /// passed, the take again under the door's backoff, and the reserve's own wait, parked against
  /// the deadline, and dropped where it passes.
  pub(crate) fn reserve_parked(
    &self,
    lane: L,
    deadline: &impl Deadline,
  ) -> Result<Permit<'_, T, L, Y>, ReserveTimeoutError> {
    let index = self.shared.resolve(lane);
    match self.try_reserve_at(index, lane) {
      Ok(permit) => return Ok(permit),
      Err(TryReserveError::Closed) => return Err(ReserveTimeoutError::Closed),
      Err(TryReserveError::Full) => {}
    }
    if deadline.left().is_none() {
      return Err(ReserveTimeoutError::Timeout);
    }
    // Time is left: the door's spin, which goes on only while a reserve in line refuses it, or
    // while the lane is full until a share of it is free.
    match self.spin_reserve_at(index, lane) {
      Ok(permit) => return Ok(permit),
      Err(TryReserveError::Closed) => return Err(ReserveTimeoutError::Closed),
      Err(TryReserveError::Full) => {}
    }
    let mut reserve = self.reserve_at(index, lane);
    match park_on_until_spinning(&mut reserve, deadline, Reserve::behind) {
      Some(verdict) => verdict.map_err(ReserveTimeoutError::from),
      // The deadline was seen passed: the wait's drop, at the end of this call, leaves the line.
      None => Err(ReserveTimeoutError::Timeout),
    }
  }

  /// [`reserve`](Self::reserve), for a permit that owns its channel: an [`OwnedPermit`].
  ///
  /// # Cancel safety
  ///
  /// As [`reserve`](Self::reserve)'s: dropping the future while it waits leaves its line, and a
  /// grant it held passes to the next reserve in line. It loses its place. The drop also drops the
  /// sender the future holds, which is counted as one: where it was the channel's last sender,
  /// that closes the channel.
  ///
  /// ```
  /// use core::{future::Future, num::NonZeroUsize, pin::pin, task::{Context, Poll, Waker}};
  /// use std::thread;
  /// use fairlane::Single;
  ///
  /// let (tx, rx) = fairlane::bounded::<u32>(NonZeroUsize::MIN)?;
  /// let reserve = pin!(tx.reserve_owned(Single));
  /// let Poll::Ready(Ok(permit)) = reserve.poll(&mut Context::from_waker(Waker::noop())) else {
  ///   unreachable!("the lane has room");
  /// };
  /// thread::scope(|s| {
  ///   s.spawn(move || permit.send(99).unwrap());
  /// });
  /// assert_eq!(rx.try_recv()?.unwrap().into_item(), 99);
  /// # Ok::<(), Box<dyn core::error::Error>>(())
  /// ```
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
  ///
  /// # Cancel safety
  ///
  /// Dropping the future while it waits leaves its line, as a dropped reserve does: a grant it held
  /// passes to the next reserve in line, and it loses its place. **The item is dropped with the
  /// future.** To keep it in a `select!`, [`reserve`](Self::reserve) first, then send through the
  /// permit, whose [`send`](Permit::send) never waits for capacity; or give the other branch to
  /// [`send_until`](Self::send_until) as its limit, which hands the item back.
  ///
  /// ```
  /// use core::{future::Future, num::NonZeroUsize, pin::pin, task::{Context, Poll, Waker}};
  ///
  /// use fairlane::Single;
  ///
  /// let (tx, rx) = fairlane::bounded::<u32>(NonZeroUsize::MIN)?;
  /// let sending = pin!(tx.send(Single, 42));
  /// assert_eq!(sending.poll(&mut Context::from_waker(Waker::noop())), Poll::Ready(Ok(())));
  /// assert_eq!(rx.try_recv()?.unwrap().into_item(), 42);
  /// # Ok::<(), Box<dyn core::error::Error>>(())
  /// ```
  #[inline]
  pub fn send(&self, lane: L, item: T) -> Sending<'_, T, L, Y> {
    Sending {
      reserve: self.reserve(lane),
      item: Some(item),
    }
  }

  /// Commits `item` to `lane` now, or hands it back: `Full` where the lane has no room, or where
  /// an earlier reserve waits for it. Room that comes back while a reserve waits goes to the
  /// waiting reserves first, as [`try_reserve`](Self::try_reserve) says.
  ///
  /// On a channel of routed messages, the lane given is used as it is: the message's own lane is
  /// not read.
  ///
  /// # Panics
  ///
  /// As [`Permit::send`].
  ///
  /// ```
  /// use core::num::NonZeroUsize;
  ///
  /// use fairlane::{Single, TrySendError};
  ///
  /// let (tx, rx) = fairlane::bounded::<u32>(NonZeroUsize::MIN)?;
  /// tx.try_send(Single, 1)?;
  /// assert_eq!(tx.try_send(Single, 2), Err(TrySendError::Full(2)));
  /// assert_eq!(rx.try_recv()?.unwrap().into_item(), 1);
  /// # Ok::<(), Box<dyn core::error::Error>>(())
  /// ```
  pub fn try_send(&self, lane: L, item: T) -> Result<(), TrySendError<T>> {
    self.try_send_at(self.shared.resolve(lane), lane, item)
  }

  fn try_send_at(&self, index: usize, lane: L, item: T) -> Result<(), TrySendError<T>> {
    send_through(self.try_reserve_at(index, lane), item)
  }

  /// [`try_send_at`](Self::try_send_at) for a blocking door, its take
  /// [`spin_reserve_at`](Self::spin_reserve_at)'s. The item is not moved while the door spins.
  fn spin_send_at(&self, index: usize, lane: L, item: T) -> Result<(), TrySendError<T>> {
    send_through(self.spin_reserve_at(index, lane), item)
  }

  /// [`send`](Self::send), parking this thread while it waits. Where other reserves are in line,
  /// or where its lane is nearly full, it may spin for a few microseconds before it parks.
  ///
  /// On a channel of routed messages, the lane given is used as it is: the message's own lane is
  /// not read.
  ///
  /// # Panics
  ///
  /// As [`Permit::send`].
  ///
  /// ```
  /// use core::num::NonZeroUsize;
  /// use std::thread;
  ///
  /// use fairlane::Single;
  ///
  /// let (tx, rx) = fairlane::bounded::<u32>(NonZeroUsize::MIN)?;
  /// thread::scope(|s| {
  ///   s.spawn(|| {
  ///     tx.send_blocking(Single, 1).unwrap();
  ///     tx.send_blocking(Single, 2).unwrap();
  ///   });
  ///   assert_eq!(rx.recv_blocking().unwrap().into_item(), 1);
  ///   assert_eq!(rx.recv_blocking().unwrap().into_item(), 2);
  /// });
  /// # Ok::<(), fairlane::Malformed>(())
  /// ```
  pub fn send_blocking(&self, lane: L, item: T) -> Result<(), SendError<T>> {
    let index = self.shared.resolve(lane);
    match self.spin_send_at(index, lane, item) {
      Ok(()) => Ok(()),
      Err(TrySendError::Closed(item)) => Err(SendError(item)),
      Err(TrySendError::Full(item)) => {
        counters::hit(Event::ParkOnSend);
        park_on_spinning(
          Sending {
            reserve: self.reserve_at(index, lane),
            item: Some(item),
          },
          Sending::behind,
        )
      }
    }
  }

  /// [`send`](Self::send), until the future `limit` completes: the item is committed, or handed
  /// back in [`Timeout`](SendTimeoutError::Timeout) once the limit has completed.
  ///
  /// It waits as [`reserve_until`](Self::reserve_until) does, then sends through the permit, and
  /// keeps the item in its future meanwhile: where it gives up, it takes the item out of its wait
  /// before it drops the wait, and the error carries the item.
  ///
  /// On a channel of routed messages, the lane given is used as it is: the message's own lane is
  /// not read.
  ///
  /// The limit here is complete already, and the door is polled once by hand. It tries, finds the
  /// lane full, and hands the item back:
  ///
  /// ```
  /// use core::{
  ///   future::{Future, ready},
  ///   num::NonZeroUsize,
  ///   pin::pin,
  ///   task::{Context, Poll, Waker},
  /// };
  ///
  /// use fairlane::{SendTimeoutError, Single};
  ///
  /// let (tx, _rx) = fairlane::bounded::<&str>(NonZeroUsize::MIN)?;
  /// tx.try_send(Single, "first").unwrap();
  /// let sending = pin!(tx.send_until(Single, "second", ready(())));
  /// assert!(matches!(
  ///   sending.poll(&mut Context::from_waker(Waker::noop())),
  ///   Poll::Ready(Err(SendTimeoutError::Timeout("second")))
  /// ));
  /// # Ok::<(), fairlane::Malformed>(())
  /// ```
  ///
  /// A runtime's timer is the limit: the door takes the caller's clock, and names no runtime.
  ///
  /// ```
  /// use core::future::Future;
  ///
  /// use fairlane::Single;
  ///
  /// /// Sends `job`, or hands it back where the lane is closed or the send gives up at `limit`.
  /// /// With tokio: `send_or_shed(&tx, job, pin!(tokio::time::sleep(d)))`, as `Sleep` is not
  /// /// `Unpin`.
  /// async fn send_or_shed<F: Future + Unpin>(
  ///   tx: &fairlane::Sender<String>,
  ///   job: String,
  ///   limit: F,
  /// ) -> Option<String> {
  ///   tx.send_until(Single, job, limit)
  ///     .await
  ///     .err()
  ///     .map(|error| error.into_inner())
  /// }
  /// ```
  ///
  /// # Errors
  ///
  /// [`SendTimeoutError::Timeout`] where the limit is seen complete after the wait, looked at
  /// first, was not granted; and [`SendTimeoutError::Closed`] once the lane is closed: each with
  /// the item.
  ///
  /// # The limit
  ///
  /// `limit` is any future: this door waits until the future `limit` completes, and no longer. Its
  /// output is dropped. It must be `Unpin`; pin a timer that is not, as in `pin!(sleep(d))`.
  ///
  /// The door polls `limit` until it completes, and never after that, nor after the door has
  /// answered. A limit that has not completed can be given to the next door, by `limit.as_mut()`
  /// or `&mut limit`.
  ///
  /// **fairlane cannot tell that a limit completed in an earlier door.** One given to a second door
  /// after it has completed must answer `Ready` again, and timers do not promise that: tokio's
  /// `Sleep` may answer `Pending` for a turn where its task's budget is spent; futures-timer's
  /// `Delay`, under wasm-bindgen, throws when it is polled after it completed; async-io's `Timer`
  /// never answers again; `core::future::ready` panics at a second poll; and a `fuse()`d future
  /// answers `Pending` for ever. To share one deadline across doors, give each door its own timer
  /// to that deadline, as tokio's `sleep_until(deadline)` or async-io's `Timer::at(deadline)`.
  ///
  /// The limit is polled inside this door's poll: at the first poll before the wait joins the line,
  /// and after that while the wait holds its place in it. It is polled through a context of its
  /// own, made from the caller's waker. It must not block, and must not call into the channel it
  /// limits.
  ///
  /// # Cancel safety
  ///
  /// Dropping the future while it waits leaves its line, as a dropped reserve does: a grant it
  /// held passes to the next reserve in line, and it loses its place. **The item is dropped with
  /// the future.** To keep it in a `select!`, [`reserve`](Self::reserve) first, then send through
  /// the permit, whose [`send`](Permit::send) never waits for capacity; or give the other branch
  /// to this door as its limit, which hands the item back.
  ///
  /// # Panics
  ///
  /// As [`send`](Self::send): a policy's `stamp` that panics in the first poll's try takes the
  /// item with the unwind, and the door has answered. A limit that panics unwinds out of the poll;
  /// the item stays in the door's future, which leaves its line when it is dropped. So does a
  /// limit's output whose drop panics, after the door has recorded that the limit completed: the
  /// limit is never polled again, and the next poll answers as the wait, looked at first, answers:
  /// the item is committed where the wait was granted, or comes back in `Closed` once the lane is
  /// closed. Where the wait has no answer, the item comes back in `Timeout`. Where the door gives
  /// up and a waker that the wait's drop runs panics, the panic unwinds out of the poll, the item
  /// goes with it, and the door has answered.
  #[inline]
  pub fn send_until<F: Future + Unpin>(
    &self,
    lane: L,
    item: T,
    limit: F,
  ) -> SendingUntil<'_, T, L, Y, F> {
    SendingUntil {
      door: SendDoor {
        sender: self,
        index: self.shared.resolve(lane),
        lane,
      },
      until: Until::new(item, limit),
    }
  }

  /// [`send_blocking`](Self::send_blocking), giving up once `timeout` has passed: the item is
  /// committed, or handed back in [`Timeout`](SendTimeoutError::Timeout). Where other reserves are
  /// in line, or where its lane is nearly full, it may spin for a few microseconds before it parks.
  ///
  /// It makes its deadline, tries once, and then parks against the deadline, as
  /// [`reserve_timeout_blocking`](Self::reserve_timeout_blocking) does, with the item in its wait.
  /// Where it gives up, it takes the item out of the wait before it drops the wait, and the error
  /// carries the item. A zero timeout makes it [`try_send`](Self::try_send), answering `Timeout`
  /// where that answers `Full`, and takes no deadline, so the door reads no clock for one; a policy
  /// that stamps from a clock, as `Elapsed` does, may still read it to stamp the item. A timeout
  /// too large to add to now is no limit, and it waits as `send_blocking` does.
  ///
  /// On a channel of routed messages, the lane given is used as it is: the message's own lane is
  /// not read.
  ///
  /// # Errors
  ///
  /// [`SendTimeoutError::Timeout`] where the deadline is seen passed after the wait, looked at
  /// first, was not granted; and [`SendTimeoutError::Closed`] once the lane is closed: each with
  /// the item.
  ///
  /// # Panics
  ///
  /// As [`send_blocking`](Self::send_blocking). Where the door gives up and a waker that the
  /// wait's drop runs panics, the panic unwinds out of this call, and the item goes with it. Where
  /// std has no clock, as on `wasm32-unknown-unknown`, a nonzero timeout panics in
  /// `Instant::now`, before the door tries, and the item goes with the unwind.
  ///
  /// ```
  /// use core::{num::NonZeroUsize, time::Duration};
  ///
  /// use fairlane::{SendTimeoutError, Single};
  ///
  /// let (tx, _rx) = fairlane::bounded::<&str>(NonZeroUsize::MIN)?;
  /// tx.try_send(Single, "first")?;
  /// assert_eq!(
  ///   tx.send_timeout_blocking(Single, "drop", Duration::ZERO),
  ///   Err(SendTimeoutError::Timeout("drop"))
  /// );
  /// # Ok::<(), Box<dyn core::error::Error>>(())
  /// ```
  pub fn send_timeout_blocking(
    &self,
    lane: L,
    item: T,
    timeout: Duration,
  ) -> Result<(), SendTimeoutError<T>> {
    // As `reserve_timeout_blocking`'s: a zero timeout takes no deadline.
    if timeout.is_zero() {
      return self.try_send(lane, item).map_err(zero_timeout);
    }
    match Instant::now().checked_add(timeout) {
      Some(deadline) => self.send_parked(lane, item, &deadline),
      None => self
        .send_blocking(lane, item)
        .map_err(SendTimeoutError::from),
    }
  }

  /// [`send_blocking`](Self::send_blocking), giving up at `deadline`: as
  /// [`send_timeout_blocking`](Self::send_timeout_blocking), with the instant given. Where other
  /// reserves are in line, or where its lane is nearly full, it may spin for a few microseconds
  /// before it parks. A deadline that has passed already makes it [`try_send`](Self::try_send),
  /// answering `Timeout` where that answers `Full`:
  ///
  /// ```
  /// use core::num::NonZeroUsize;
  /// use std::time::Instant;
  ///
  /// use fairlane::{SendTimeoutError, Single};
  ///
  /// let (tx, _rx) = fairlane::bounded::<&str>(NonZeroUsize::MIN)?;
  /// tx.try_send(Single, "first").unwrap();
  /// // The lane is full, and the deadline has passed already: the item comes back.
  /// assert!(matches!(
  ///   tx.send_deadline_blocking(Single, "second", Instant::now()),
  ///   Err(SendTimeoutError::Timeout("second"))
  /// ));
  /// # Ok::<(), fairlane::Malformed>(())
  /// ```
  ///
  /// # Errors
  ///
  /// As [`send_timeout_blocking`](Self::send_timeout_blocking): [`SendTimeoutError::Timeout`] where
  /// the deadline is seen passed after the wait, looked at first, was not granted; and
  /// [`SendTimeoutError::Closed`] once the lane is closed: each with the item.
  ///
  /// # Panics
  ///
  /// As [`send_blocking`](Self::send_blocking). Where the door gives up and a waker that the
  /// wait's drop runs panics, the panic unwinds out of this call, and the item goes with it.
  pub fn send_deadline_blocking(
    &self,
    lane: L,
    item: T,
    deadline: Instant,
  ) -> Result<(), SendTimeoutError<T>> {
    self.send_parked(lane, item, &deadline)
  }

  /// The blocking send with a deadline: the `try_` door once; then, where the deadline has not
  /// passed, the take again under the door's backoff, and the send's own wait, holding the item,
  /// parked against the deadline. Where the deadline is seen passed, the item is taken out of the
  /// wait, and only then is the wait dropped.
  pub(crate) fn send_parked(
    &self,
    lane: L,
    item: T,
    deadline: &impl Deadline,
  ) -> Result<(), SendTimeoutError<T>> {
    let index = self.shared.resolve(lane);
    let item = match self.try_send_at(index, lane, item) {
      Ok(()) => return Ok(()),
      Err(TrySendError::Closed(item)) => return Err(SendTimeoutError::Closed(item)),
      Err(TrySendError::Full(item)) => item,
    };
    if deadline.left().is_none() {
      return Err(SendTimeoutError::Timeout(item));
    }
    // Time is left: the door's spin, which goes on only while a reserve in line refuses it, or
    // while the lane is full until a share of it is free.
    let item = match self.spin_send_at(index, lane, item) {
      Ok(()) => return Ok(()),
      Err(TrySendError::Closed(item)) => return Err(SendTimeoutError::Closed(item)),
      Err(TrySendError::Full(item)) => item,
    };
    let mut sending = Sending {
      reserve: self.reserve_at(index, lane),
      item: Some(item),
    };
    match park_on_until_spinning(&mut sending, deadline, Sending::behind) {
      Some(verdict) => verdict.map_err(SendTimeoutError::from),
      None => {
        let item = sending
          .take_item()
          .expect("a send that has not answered holds its item");
        drop(sending);
        Err(SendTimeoutError::Timeout(item))
      }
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
  ///
  /// ```
  /// use core::num::NonZeroUsize;
  ///
  /// use fairlane::Single;
  ///
  /// let (tx, rx) = fairlane::bounded::<u32>(NonZeroUsize::new(2).unwrap())?;
  /// tx.try_send(Single, 1)?;
  /// assert!(tx.close());
  /// assert!(!tx.close());
  /// assert!(tx.is_closed());
  /// assert!(tx.try_send(Single, 2).is_err());
  /// assert_eq!(rx.try_recv()?.unwrap().into_item(), 1);
  /// # Ok::<(), Box<dyn core::error::Error>>(())
  /// ```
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
  ///
  /// # Cancel safety
  ///
  /// Dropping the future while it waits leaves its line. It held nothing else.
  ///
  /// ```
  /// use core::{future::Future, num::NonZeroUsize, pin::pin, task::{Context, Poll, Waker}};
  ///
  /// let (tx, rx) = fairlane::bounded::<u32>(NonZeroUsize::MIN)?;
  /// let mut cx = Context::from_waker(Waker::noop());
  /// let mut closed = pin!(tx.closed());
  /// assert_eq!(closed.as_mut().poll(&mut cx), Poll::Pending);
  /// rx.close();
  /// assert_eq!(closed.as_mut().poll(&mut cx), Poll::Ready(()));
  /// # Ok::<(), fairlane::Malformed>(())
  /// ```
  #[inline]
  pub fn closed(&self) -> WhenClosed<'_, T, L, Y> {
    WhenClosed {
      shared: &self.shared,
      key: None,
      answered: false,
    }
  }

  /// The channel's policy. Its numbers are live: the next choice reads them.
  ///
  /// ```
  /// use core::num::{NonZeroU32, NonZeroUsize};
  ///
  /// use fairlane::Single;
  ///
  /// let (tx, _rx) = fairlane::bounded::<u32>(NonZeroUsize::MIN)?;
  /// tx.policy().first().set_limit(Single, NonZeroU32::new(3));
  /// assert_eq!(tx.policy().first().limit(Single), NonZeroU32::new(3));
  /// # Ok::<(), fairlane::Malformed>(())
  /// ```
  #[inline]
  pub fn policy(&self) -> &Y {
    self.shared.policy()
  }

  /// A reading of the channel's queues.
  ///
  /// ```
  /// use core::num::NonZeroUsize;
  ///
  /// use fairlane::Single;
  ///
  /// let (tx, _rx) = fairlane::bounded::<u32>(NonZeroUsize::new(4).unwrap())?;
  /// tx.try_send(Single, 1)?;
  /// let snap = tx.snapshot();
  /// assert_eq!(snap.queued(Single), 1);
  /// assert_eq!(snap.remaining(Single), 3);
  /// # Ok::<(), Box<dyn core::error::Error>>(())
  /// ```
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
  ///
  /// ```
  /// use core::num::NonZeroUsize;
  ///
  /// let (tx, rx) = fairlane::bounded::<u32>(NonZeroUsize::MIN)?;
  /// let tx2 = tx.clone();
  /// let rx2 = rx.clone();
  /// assert_eq!((tx.sender_count(), tx.receiver_count()), (2, 2));
  /// drop((tx2, rx2));
  /// assert_eq!((tx.sender_count(), tx.receiver_count()), (1, 1));
  /// # Ok::<(), fairlane::Malformed>(())
  /// ```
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
  ///
  /// ```
  /// use core::num::NonZeroUsize;
  ///
  /// let (tx, _rx) = fairlane::bounded::<u32>(NonZeroUsize::MIN)?;
  /// let (other, _other_rx) = fairlane::bounded::<u32>(NonZeroUsize::MIN)?;
  /// assert!(tx.same_channel(&tx.clone()));
  /// assert!(!tx.same_channel(&other));
  /// # Ok::<(), fairlane::Malformed>(())
  /// ```
  #[inline]
  pub fn same_channel(&self, other: &Self) -> bool {
    Arc::ptr_eq(&self.shared, &other.shared)
  }

  /// This sender as a [`Sink`](futures_sink::Sink) of items for `lane`: a
  /// [`LaneSink`](crate::sink::LaneSink), whose `poll_ready` reserves one unit of room in the lane
  /// and whose `start_send` commits through it. The lane is resolved once, here. The sink owns the
  /// sender, and gives it back by reference, [`get_ref`](crate::sink::LaneSink::get_ref).
  ///
  /// On a channel of routed messages, the sink uses `lane` as it is: the message's own lane is not
  /// read. [`into_routed_sink`](Self::into_routed_sink) reads it.
  ///
  /// ```
  /// use core::{num::NonZeroUsize, pin::Pin, task::{Context, Poll, Waker}};
  /// use fairlane::Single;
  /// use futures_sink::Sink;
  ///
  /// let (tx, rx) = fairlane::bounded::<u64>(NonZeroUsize::new(2).unwrap())?;
  /// let mut sink = tx.into_sink(Single);
  /// let mut cx = Context::from_waker(Waker::noop());
  /// for item in [10, 20] {
  ///   assert_eq!(Pin::new(&mut sink).poll_ready(&mut cx), Poll::Ready(Ok(())));
  ///   Pin::new(&mut sink).start_send(item)?;
  /// }
  /// assert_eq!(Pin::new(&mut sink).poll_close(&mut cx), Poll::Ready(Ok(())));
  /// assert_eq!(rx.try_recv()?.unwrap().into_item(), 10);
  /// assert_eq!(rx.try_recv()?.unwrap().into_item(), 20);
  /// # Ok::<(), Box<dyn core::error::Error>>(())
  /// ```
  #[cfg(feature = "futures-sink")]
  #[cfg_attr(docsrs, doc(cfg(feature = "futures-sink")))]
  #[inline]
  pub fn into_sink(self, lane: L) -> crate::sink::LaneSink<T, L, Y> {
    crate::sink::LaneSink::new(self, lane)
  }
}

/// The routed doors: on a channel whose item is a [`Routed`] message among the channel's own lanes,
/// each sends a message to the lane it names.
impl<T: Routed<Lane = L>, L: Lane, Y: Policy<L>> Sender<T, L, Y> {
  /// [`send`](Self::send), to the lane `msg` names. The lane is read once, here: the wait, the
  /// grant and the commit all go to that lane.
  ///
  /// ```
  /// use core::{future::Future, num::NonZeroUsize, pin::pin, task::{Context, Poll, Waker}};
  /// use fairlane::{LaneOptions, Options};
  /// # #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
  /// # enum Urgency { Interactive, Batch }
  /// # impl fairlane::Lane for Urgency {
  /// #   type N = typenum::U2;
  /// #   fn index(self) -> usize { self as usize }
  /// #   fn from_index(i: usize) -> Option<Self> { [Self::Interactive, Self::Batch].get(i).copied() }
  /// #   fn as_str(self) -> &'static str { match self { Self::Interactive => "interactive", Self::Batch => "batch" } }
  /// # }
  /// # #[derive(Debug, PartialEq)]
  /// # enum Job { Query(u32), Bulk(u32) }
  /// # impl fairlane::Routed for Job {
  /// #   type Lane = Urgency;
  /// #   fn lane(&self) -> Urgency {
  /// #     match self { Self::Query(_) => Urgency::Interactive, Self::Bulk(_) => Urgency::Batch }
  /// #   }
  /// # }
  ///
  /// let options = Options::from_fn(|_| LaneOptions::new(NonZeroUsize::new(4).unwrap()));
  /// let (tx, rx) = fairlane::channel::<Job, Urgency>(options)?;
  /// let mut cx = Context::from_waker(Waker::noop());
  /// let s1 = pin!(tx.route(Job::Bulk(1)));
  /// assert_eq!(s1.poll(&mut cx), Poll::Ready(Ok(())));
  /// let s2 = pin!(tx.route(Job::Query(2)));
  /// assert_eq!(s2.poll(&mut cx), Poll::Ready(Ok(())));
  /// assert_eq!(rx.try_recv()?.unwrap().into_item(), Job::Query(2));
  /// assert_eq!(rx.try_recv()?.unwrap().into_item(), Job::Bulk(1));
  /// # Ok::<(), Box<dyn core::error::Error>>(())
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
  ///
  /// # Cancel safety
  ///
  /// As [`send`](Self::send)'s: the wait leaves its line, and **the message is dropped with the
  /// future**. [`route_until`](Self::route_until) hands it back where it gives up at its limit.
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
  ///
  /// ```
  /// use core::num::NonZeroUsize;
  /// use fairlane::{LaneOptions, Options, TrySendError};
  /// # #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
  /// # enum Urgency { Interactive, Batch }
  /// # impl fairlane::Lane for Urgency {
  /// #   type N = typenum::U2;
  /// #   fn index(self) -> usize { self as usize }
  /// #   fn from_index(i: usize) -> Option<Self> { [Self::Interactive, Self::Batch].get(i).copied() }
  /// #   fn as_str(self) -> &'static str { match self { Self::Interactive => "interactive", Self::Batch => "batch" } }
  /// # }
  /// # #[derive(Debug, PartialEq)]
  /// # enum Job { Query(u32), Bulk(u32) }
  /// # impl fairlane::Routed for Job {
  /// #   type Lane = Urgency;
  /// #   fn lane(&self) -> Urgency {
  /// #     match self { Self::Query(_) => Urgency::Interactive, Self::Bulk(_) => Urgency::Batch }
  /// #   }
  /// # }
  ///
  /// let options = Options::from_fn(|_| LaneOptions::new(NonZeroUsize::MIN));
  /// let (tx, _rx) = fairlane::channel::<Job, Urgency>(options)?;
  /// tx.try_route(Job::Query(1))?;
  /// assert_eq!(tx.try_route(Job::Query(2)), Err(TrySendError::Full(Job::Query(2))));
  /// tx.try_route(Job::Bulk(3))?;
  /// # Ok::<(), Box<dyn core::error::Error>>(())
  /// ```
  pub fn try_route(&self, msg: T) -> Result<(), TrySendError<T>> {
    let lane = <T as Routed>::lane(&msg);
    self.try_send(lane, msg)
  }

  /// [`route`](Self::route), parking this thread while it waits. The lane is read once, here,
  /// before the first try: a wait after it is for room in the same lane. Where other reserves are
  /// in line, or where its lane is nearly full, it may spin for a few microseconds before it parks.
  ///
  /// # Panics
  ///
  /// Where `msg`'s [`lane`](Routed::lane) panics, the panic unwinds out of this call before any
  /// room is taken, and the message goes with it. Otherwise as
  /// [`send_blocking`](Self::send_blocking).
  ///
  /// ```
  /// use core::num::NonZeroUsize;
  /// use fairlane::{LaneOptions, Options};
  /// # #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
  /// # enum Urgency { Interactive, Batch }
  /// # impl fairlane::Lane for Urgency {
  /// #   type N = typenum::U2;
  /// #   fn index(self) -> usize { self as usize }
  /// #   fn from_index(i: usize) -> Option<Self> { [Self::Interactive, Self::Batch].get(i).copied() }
  /// #   fn as_str(self) -> &'static str { match self { Self::Interactive => "interactive", Self::Batch => "batch" } }
  /// # }
  /// # #[derive(Debug, PartialEq)]
  /// # enum Job { Query(u32), Bulk(u32) }
  /// # impl fairlane::Routed for Job {
  /// #   type Lane = Urgency;
  /// #   fn lane(&self) -> Urgency {
  /// #     match self { Self::Query(_) => Urgency::Interactive, Self::Bulk(_) => Urgency::Batch }
  /// #   }
  /// # }
  ///
  /// let options = Options::from_fn(|_| LaneOptions::new(NonZeroUsize::new(4).unwrap()));
  /// let (tx, rx) = fairlane::channel::<Job, Urgency>(options)?;
  /// tx.route_blocking(Job::Bulk(1))?;
  /// tx.route_blocking(Job::Query(2))?;
  /// assert_eq!(rx.recv_blocking()?.into_item(), Job::Query(2));
  /// assert_eq!(rx.recv_blocking()?.into_item(), Job::Bulk(1));
  /// # Ok::<(), Box<dyn core::error::Error>>(())
  /// ```
  pub fn route_blocking(&self, msg: T) -> Result<(), SendError<T>> {
    let lane = <T as Routed>::lane(&msg);
    self.send_blocking(lane, msg)
  }

  /// [`send_until`](Self::send_until), to the lane `msg` names, until the future `limit`
  /// completes. The lane is read once, here, before the first try: a wait after it is for room in
  /// the same lane.
  ///
  /// # Errors
  ///
  /// As [`send_until`](Self::send_until): [`SendTimeoutError::Timeout`] where the limit is seen
  /// complete after the wait, looked at first, was not granted; and [`SendTimeoutError::Closed`]
  /// once the message's lane is closed: each with the message.
  ///
  /// # The limit
  ///
  /// `limit` is any future: this door waits until the future `limit` completes, and no longer. Its
  /// output is dropped. It must be `Unpin`; pin a timer that is not, as in `pin!(sleep(d))`.
  ///
  /// The door polls `limit` until it completes, and never after that, nor after the door has
  /// answered. A limit that has not completed can be given to the next door, by `limit.as_mut()`
  /// or `&mut limit`.
  ///
  /// **fairlane cannot tell that a limit completed in an earlier door.** One given to a second door
  /// after it has completed must answer `Ready` again, and timers do not promise that: tokio's
  /// `Sleep` may answer `Pending` for a turn where its task's budget is spent; futures-timer's
  /// `Delay`, under wasm-bindgen, throws when it is polled after it completed; async-io's `Timer`
  /// never answers again; `core::future::ready` panics at a second poll; and a `fuse()`d future
  /// answers `Pending` for ever. To share one deadline across doors, give each door its own timer
  /// to that deadline, as tokio's `sleep_until(deadline)` or async-io's `Timer::at(deadline)`.
  ///
  /// The limit is polled inside this door's poll: at the first poll before the wait joins the line,
  /// and after that while the wait holds its place in it. It is polled through a context of its
  /// own, made from the caller's waker. It must not block, and must not call into the channel it
  /// limits.
  ///
  /// # Cancel safety
  ///
  /// As [`send_until`](Self::send_until)'s: the wait leaves its line, and **the message is
  /// dropped with the future.**
  ///
  /// # Panics
  ///
  /// Where `msg`'s [`lane`](Routed::lane) panics, the panic unwinds out of this call before any
  /// room is taken, and the message goes with it. Otherwise as
  /// [`send_until`](Self::send_until).
  ///
  /// ```
  /// use core::{
  ///   future::{Future, ready}, num::NonZeroUsize, pin::pin, task::{Context, Poll, Waker},
  /// };
  /// use fairlane::{LaneOptions, Options, SendTimeoutError};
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
  /// let options = Options::from_fn(|_| LaneOptions::new(NonZeroUsize::MIN));
  /// let (tx, _rx) = fairlane::channel::<Msg, Urgency>(options)?;
  /// tx.try_route(Msg(Urgency::Interactive, 1))?;
  /// let wait = pin!(tx.route_until(Msg(Urgency::Interactive, 2), ready(())));
  /// assert_eq!(
  ///   wait.poll(&mut Context::from_waker(Waker::noop())),
  ///   Poll::Ready(Err(SendTimeoutError::Timeout(Msg(Urgency::Interactive, 2))))
  /// );
  /// # Ok::<(), Box<dyn core::error::Error>>(())
  /// ```
  #[inline]
  pub fn route_until<F: Future + Unpin>(&self, msg: T, limit: F) -> SendingUntil<'_, T, L, Y, F> {
    let lane = <T as Routed>::lane(&msg);
    self.send_until(lane, msg, limit)
  }

  /// [`send_timeout_blocking`](Self::send_timeout_blocking), to the lane `msg` names. The lane is
  /// read once, here, before the first try: a wait after it is for room in the same lane. The
  /// deadline is taken before the lane is read, so the time `lane` takes counts against the
  /// timeout. A zero timeout makes it [`try_route`](Self::try_route), answering `Timeout` where
  /// that answers `Full`, and takes no deadline. Where other reserves are in line, or where its
  /// lane is nearly full, it may spin for a few microseconds before it parks.
  ///
  /// # Errors
  ///
  /// As [`send_timeout_blocking`](Self::send_timeout_blocking): [`SendTimeoutError::Timeout`]
  /// where the deadline is seen passed after the wait, looked at first, was not granted; and
  /// [`SendTimeoutError::Closed`] once the message's lane is closed: each with the message.
  ///
  /// # Panics
  ///
  /// Where `msg`'s [`lane`](Routed::lane) panics, the panic unwinds out of this call before any
  /// room is taken, and the message goes with it. Otherwise as
  /// [`send_timeout_blocking`](Self::send_timeout_blocking).
  ///
  /// ```
  /// use core::{num::NonZeroUsize, time::Duration};
  /// use fairlane::{LaneOptions, Options, SendTimeoutError};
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
  /// let options = Options::from_fn(|_| LaneOptions::new(NonZeroUsize::MIN));
  /// let (tx, _rx) = fairlane::channel::<Msg, Urgency>(options)?;
  /// tx.try_route(Msg(Urgency::Interactive, 1))?;
  /// assert_eq!(
  ///   tx.route_timeout_blocking(Msg(Urgency::Interactive, 2), Duration::ZERO),
  ///   Err(SendTimeoutError::Timeout(Msg(Urgency::Interactive, 2)))
  /// );
  /// # Ok::<(), Box<dyn core::error::Error>>(())
  /// ```
  pub fn route_timeout_blocking(
    &self,
    msg: T,
    timeout: Duration,
  ) -> Result<(), SendTimeoutError<T>> {
    // A zero timeout is the `try_` door alone, and takes no deadline. Any other deadline is taken
    // before the message's `lane` runs, so that the time `lane` takes counts against the timeout.
    if timeout.is_zero() {
      return self.try_route(msg).map_err(zero_timeout);
    }
    match Instant::now().checked_add(timeout) {
      Some(deadline) => self.route_parked(msg, &deadline),
      None => self.route_blocking(msg).map_err(SendTimeoutError::from),
    }
  }

  /// [`send_deadline_blocking`](Self::send_deadline_blocking), to the lane `msg` names. The lane
  /// is read once, here, before the first try. Where other reserves are in line, or where its lane
  /// is nearly full, it may spin for a few microseconds before it parks.
  ///
  /// # Errors
  ///
  /// As [`send_deadline_blocking`](Self::send_deadline_blocking), each with the message.
  ///
  /// # Panics
  ///
  /// Where `msg`'s [`lane`](Routed::lane) panics, the panic unwinds out of this call before any
  /// room is taken, and the message goes with it. Otherwise as
  /// [`send_deadline_blocking`](Self::send_deadline_blocking).
  ///
  /// ```
  /// use core::num::NonZeroUsize;
  /// use std::time::Instant;
  /// use fairlane::{LaneOptions, Options, SendTimeoutError};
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
  /// let options = Options::from_fn(|_| LaneOptions::new(NonZeroUsize::MIN));
  /// let (tx, _rx) = fairlane::channel::<Msg, Urgency>(options)?;
  /// tx.try_route(Msg(Urgency::Interactive, 1))?;
  /// assert_eq!(
  ///   tx.route_deadline_blocking(Msg(Urgency::Interactive, 2), Instant::now()),
  ///   Err(SendTimeoutError::Timeout(Msg(Urgency::Interactive, 2)))
  /// );
  /// # Ok::<(), Box<dyn core::error::Error>>(())
  /// ```
  pub fn route_deadline_blocking(
    &self,
    msg: T,
    deadline: Instant,
  ) -> Result<(), SendTimeoutError<T>> {
    self.route_parked(msg, &deadline)
  }

  /// This sender as a [`Sink`](futures_sink::Sink) of routed messages: a
  /// [`RoutedSink`](crate::sink::RoutedSink), whose `start_send` reads each message's lane once
  /// and sends it there, holding one message at most while its lane has no room. The sink owns
  /// the sender, and gives it back by reference, [`get_ref`](crate::sink::RoutedSink::get_ref).
  ///
  /// ```
  /// use core::{num::NonZeroUsize, pin::Pin, task::{Context, Poll, Waker}};
  /// use fairlane::{LaneOptions, Options};
  /// use futures_sink::Sink;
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
  /// let (tx, rx) = fairlane::channel::<Msg, Urgency>(options)?;
  /// let mut sink = tx.into_routed_sink();
  /// let mut cx = Context::from_waker(Waker::noop());
  /// for msg in [Msg(Urgency::Batch, 1), Msg(Urgency::Interactive, 2)] {
  ///   assert_eq!(Pin::new(&mut sink).poll_ready(&mut cx), Poll::Ready(Ok(())));
  ///   Pin::new(&mut sink).start_send(msg)?;
  /// }
  /// assert_eq!(Pin::new(&mut sink).poll_close(&mut cx), Poll::Ready(Ok(())));
  /// assert_eq!(rx.try_recv()?.unwrap().into_item(), Msg(Urgency::Interactive, 2));
  /// assert_eq!(rx.try_recv()?.unwrap().into_item(), Msg(Urgency::Batch, 1));
  /// # Ok::<(), Box<dyn core::error::Error>>(())
  /// ```
  #[cfg(feature = "futures-sink")]
  #[cfg_attr(docsrs, doc(cfg(feature = "futures-sink")))]
  #[inline]
  pub fn into_routed_sink(self) -> crate::sink::RoutedSink<T, L, Y> {
    crate::sink::RoutedSink::new(self)
  }

  /// The blocking route with a deadline: the message's lane, read once, and then the blocking send
  /// with a deadline.
  pub(crate) fn route_parked(
    &self,
    msg: T,
    deadline: &impl Deadline,
  ) -> Result<(), SendTimeoutError<T>> {
    let lane = <T as Routed>::lane(&msg);
    self.send_parked(lane, msg, deadline)
  }
}

/// A zero timeout's answer, where the `try_` door refused the send: `Full` reads as `Timeout`.
fn zero_timeout<T>(refused: TrySendError<T>) -> SendTimeoutError<T> {
  match refused {
    TrySendError::Full(item) => SendTimeoutError::Timeout(item),
    TrySendError::Closed(item) => SendTimeoutError::Closed(item),
  }
}

/// A send through what a take answered: the item committed through the permit, or handed back
/// where the take was refused, or where the permit's lane has closed since.
#[inline]
fn send_through<T, L: Lane, Y: Policy<L>>(
  reserved: Result<Permit<'_, T, L, Y>, TryReserveError>,
  item: T,
) -> Result<(), TrySendError<T>> {
  match reserved {
    Ok(permit) => permit
      .send(item)
      .map_err(|SendError(item)| TrySendError::Closed(item)),
    Err(TryReserveError::Full) => Err(TrySendError::Full(item)),
    Err(TryReserveError::Closed) => Err(TrySendError::Closed(item)),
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
    let Some(shared) = self.shared.upgrade() else {
      // Every handle of the channel is gone, the last sender's among them: std's `upgrade` read the
      // count of handles at zero, by a read that std does not say orders anything. The fence makes
      // that read an acquire. Every step of that count is a read-modify-write, a clone, an upgrade
      // or a drop, and each drop releases: so the drop of the last sender's handle heads a release
      // sequence that holds the zero read here, and it synchronizes with the fence. That sender's
      // `SeqCst` step of the senders' count came before its handle's drop, so it strongly happens
      // before every `SeqCst` step that this caller makes after the fence, and precedes each in
      // `S`, the one total order of the `SeqCst` operations: the `None` is ordered after the last
      // sender, on this channel and on any other. Under loom the stand-in `Weak` always upgrades.
      #[cfg(not(loom))]
      core::sync::atomic::fence(core::sync::atomic::Ordering::Acquire);
      return None;
    };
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
  ///
  /// A caller outside this module keeps the wait itself, and leaves its line through the lane's
  /// own leave, which answers its wakers.
  #[inline]
  pub(crate) fn poll_reserve(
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

  /// A reserve dropped: one that waits leaves the line, passing on a grant it holds. The lane's
  /// leave answers its wakers and runs none, so they run here, after it: the waker the place held
  /// is dropped, then the reserve the grant passed to is woken.
  ///
  /// A reserve in no line returns at once, and a leave that answered no waker makes no `Wakes`:
  /// a drop that lets no waker go runs nothing.
  ///
  /// It is this module's alone, for its three drops, which have no other state to change first.
  #[inline]
  fn leave_reserve(&self, index: usize, wait: &mut Wait) {
    if !matches!(wait, Wait::Waiting { .. }) {
      return;
    }
    let left = self.lane_at(index).leave_reserve(wait);
    if left.stored.is_none() && left.granted.is_none() {
      return;
    }
    let mut wakes = Wakes::new();
    left.run(&mut wakes);
    wakes.finish();
  }
}

/// The future of [`Sender::reserve`]: a [`Permit`], or [`Closed`].
///
/// # Panics
///
/// Where it is polled after it has answered.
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

  #[inline]
  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    if this.answered() {
      polled_after_answer("Reserve");
    }
    this.poll_wait(cx)
  }
}

impl<'a, T, L: Lane, Y: Policy<L>> Reserve<'a, T, L, Y> {
  #[inline]
  pub(crate) fn answered(&self) -> bool {
    self.wait.is_done()
  }

  #[inline]
  pub(crate) fn poll_wait(
    &mut self,
    cx: &mut Context<'_>,
  ) -> Poll<Result<Permit<'a, T, L, Y>, Closed>> {
    let mut spare = Spare::new();
    let output = self
      .shared
      .poll_reserve(self.index, &mut self.wait, cx, &mut spare)
      .map_ok(|()| Permit::new(self.shared, self.index, self.lane));
    // The permit exists before a spare waker's drop runs, so a panic there gives its room back.
    drop(spare);
    output
  }

  /// Whether the reserve's place stands behind another, as its join read: what a blocking door's
  /// driver asks before it parks, to spin on its flag first, so that a grant that comes within a
  /// few microseconds costs no park and no unpark. A place alone in line parks at once: spinning,
  /// it would be granted at the next pop, send one item and join again, and every unit would then
  /// go through the line's lock.
  #[inline]
  pub(crate) fn behind(&self) -> bool {
    self.wait.behind()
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

/// A reserve's wait that owns a handle on its channel, for a sink: no place yet, a place in one
/// lane's line, or done. Dropped, it leaves its line as a dropped [`Reserve`] does. It counts as no
/// sender. The sinks, behind `futures-sink`, are its users; without that feature only the laws
/// make one.
#[cfg_attr(not(any(test, feature = "futures-sink")), allow(dead_code))]
pub(crate) struct OwnedWait<T, L: Lane, Y: Policy<L>> {
  /// The handle on the channel: `None` once a grant has moved it into its unit. The wait reads
  /// `Done` then, and its drop owes nothing.
  shared: Option<Arc<Shared<T, L, Y>>>,
  /// As [`Reserve`]'s: resolved once, by the caller.
  index: usize,
  lane: L,
  wait: Wait,
}

#[cfg_attr(not(any(test, feature = "futures-sink")), allow(dead_code))]
impl<T, L: Lane, Y: Policy<L>> OwnedWait<T, L, Y> {
  /// A wait for room in lane `index`, holding `shared`, a handle on the channel that counts as no
  /// sender. It joins no line until it is polled.
  pub(crate) fn new(shared: Arc<Shared<T, L, Y>>, index: usize, lane: L) -> Self {
    Self {
      shared: Some(shared),
      index,
      lane,
      wait: Wait::Start,
    }
  }

  /// The reserve's poll. A grant comes out as a [`Unit`], which takes the wait's handle, and is
  /// made before a spare waker is dropped. Polled after it answered, it answers `Pending`.
  pub(crate) fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Result<Unit<T, L, Y>, Closed>> {
    let Some(shared) = &self.shared else {
      return Poll::Pending;
    };
    let mut spare = Spare::new();
    let output = match shared.poll_reserve(self.index, &mut self.wait, cx, &mut spare) {
      Poll::Pending => Poll::Pending,
      Poll::Ready(Err(closed)) => Poll::Ready(Err(closed)),
      // The handle's one move: the grant ends the wait, which reads `Done`, and its unit takes the
      // handle.
      Poll::Ready(Ok(())) => match self.shared.take() {
        Some(shared) => Poll::Ready(Ok(Unit::granted(shared, self.index, self.lane))),
        None => Poll::Pending,
      },
    };
    // As `Reserve`'s: the unit exists before a spare waker's drop runs.
    drop(spare);
    output
  }
}

impl<T, L: Lane, Y: Policy<L>> Drop for OwnedWait<T, L, Y> {
  #[inline]
  fn drop(&mut self) {
    if let Some(shared) = &self.shared {
      shared.leave_reserve(self.index, &mut self.wait);
    }
  }
}

/// The future of [`Sender::reserve_owned`]: an [`OwnedPermit`], or [`Closed`].
///
/// # Panics
///
/// Where it is polled after it has answered.
#[must_use = "a future does nothing unless polled"]
pub struct ReserveOwned<T, L: Lane, Y: Policy<L>> {
  /// `None` once the permit took it.
  sender: Option<Sender<T, L, Y>>,
  /// As [`Reserve`]'s: resolved once by the door.
  index: usize,
  lane: L,
  wait: Wait,
}

impl<T, L: Lane, Y: Policy<L>> ReserveOwned<T, L, Y> {
  #[inline]
  pub(crate) fn answered(&self) -> bool {
    self.wait.is_done()
  }
}

/// No field is pinned.
impl<T, L: Lane, Y: Policy<L>> Unpin for ReserveOwned<T, L, Y> {}

impl<T, L: Lane, Y: Policy<L>> Future for ReserveOwned<T, L, Y> {
  type Output = Result<OwnedPermit<T, L, Y>, Closed>;

  #[inline]
  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    if this.answered() {
      polled_after_answer("ReserveOwned");
    }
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
///
/// # Panics
///
/// Where it is polled after it has answered.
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

  #[inline]
  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    if this.answered() {
      polled_after_answer("Sending");
    }
    this.poll_wait(cx)
  }
}

impl<T, L: Lane, Y: Policy<L>> Sending<'_, T, L, Y> {
  #[inline]
  pub(crate) fn answered(&self) -> bool {
    self.reserve.answered()
  }

  #[inline]
  pub(crate) fn poll_wait(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), SendError<T>>> {
    let reserve = &mut self.reserve;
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
    let Some(item) = self.item.take() else {
      return Poll::Pending;
    };
    Poll::Ready(match permit {
      Ok(permit) => permit.send(item),
      Err(Closed(_)) => Err(SendError(item)),
    })
  }

  /// Whether the send's place stands behind another, as its reserve's join read
  /// ([`Reserve::behind`]).
  #[inline]
  pub(crate) fn behind(&self) -> bool {
    self.reserve.behind()
  }

  /// The item, out of a send that is about to be dropped unsent: the drop would drop it.
  /// [`SendingUntil`] takes it so where it gives up at its limit. `None` once sent.
  #[inline]
  pub(crate) fn take_item(&mut self) -> Option<T> {
    self.item.take()
  }
}

impl<T, L: Lane, Y: Policy<L>> fmt::Debug for Sending<'_, T, L, Y> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("Sending")
      .field("lane", &self.reserve.lane)
      .finish_non_exhaustive()
  }
}

/// The future of [`Sender::reserve_until`]: a [`Permit`], or why not.
///
/// # Panics
///
/// Where it is polled after it has answered.
#[must_use = "a future does nothing unless polled"]
pub struct ReserveUntil<'a, T, L: Lane, Y: Policy<L>, F> {
  door: ReserveDoor<'a, T, L, Y>,
  until: Until<(), Reserve<'a, T, L, Y>, F>,
}

impl<T, L: Lane, Y: Policy<L>, F> ReserveUntil<'_, T, L, Y, F> {
  #[cfg(feature = "futures-core")]
  #[inline]
  pub(crate) fn answered(&self) -> bool {
    self.until.answered()
  }
}

/// The reserve with a limit, as the driver takes it.
struct ReserveDoor<'a, T, L: Lane, Y: Policy<L>> {
  sender: &'a Sender<T, L, Y>,
  /// As [`Reserve`]'s: resolved once by the door.
  index: usize,
  lane: L,
}

/// The wait is `Unpin`, and so is the limit.
impl<T, L: Lane, Y: Policy<L>, F: Unpin> Unpin for ReserveUntil<'_, T, L, Y, F> {}

impl<'a, T, L: Lane, Y: Policy<L>, F: Future + Unpin> Future for ReserveUntil<'a, T, L, Y, F> {
  type Output = Result<Permit<'a, T, L, Y>, ReserveTimeoutError>;

  #[inline]
  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    this.until.poll(&this.door, "ReserveUntil", cx)
  }
}

impl<'a, T, L: Lane, Y: Policy<L>> Door for ReserveDoor<'a, T, L, Y> {
  type Start = ();
  type Wait = Reserve<'a, T, L, Y>;
  type Output = Result<Permit<'a, T, L, Y>, ReserveTimeoutError>;

  fn try_once(&self, stage: &mut Stage<(), Reserve<'a, T, L, Y>>) -> Option<Self::Output> {
    match self.sender.try_reserve_at(self.index, self.lane) {
      Ok(permit) => {
        *stage = Stage::Answered;
        Some(Ok(permit))
      }
      Err(TryReserveError::Closed) => {
        *stage = Stage::Answered;
        Some(Err(ReserveTimeoutError::Closed))
      }
      Err(TryReserveError::Full) => {
        *stage = Stage::Waiting(self.sender.reserve_at(self.index, self.lane));
        None
      }
    }
  }

  fn wait(wait: &mut Reserve<'a, T, L, Y>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    wait
      .poll_wait(cx)
      .map(|verdict| verdict.map_err(ReserveTimeoutError::from))
  }

  /// The wait's drop leaves its line, and passes on a grant that came after its last poll.
  fn give_up(wait: Reserve<'a, T, L, Y>) -> Poll<Self::Output> {
    drop(wait);
    Poll::Ready(Err(ReserveTimeoutError::Timeout))
  }
}

impl<T, L: Lane, Y: Policy<L>, F> fmt::Debug for ReserveUntil<'_, T, L, Y, F> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("ReserveUntil")
      .field("lane", &self.door.lane)
      .finish_non_exhaustive()
  }
}

/// The future of [`Sender::send_until`] and [`Sender::route_until`].
///
/// # Panics
///
/// Where it is polled after it has answered.
#[must_use = "a future does nothing unless polled"]
pub struct SendingUntil<'a, T, L: Lane, Y: Policy<L>, F> {
  door: SendDoor<'a, T, L, Y>,
  /// The item is here before the first poll, and in the wait after it.
  until: Until<T, Sending<'a, T, L, Y>, F>,
}

impl<T, L: Lane, Y: Policy<L>, F> SendingUntil<'_, T, L, Y, F> {
  #[cfg(feature = "futures-core")]
  #[inline]
  pub(crate) fn answered(&self) -> bool {
    self.until.answered()
  }
}

/// The send with a limit, as the driver takes it.
struct SendDoor<'a, T, L: Lane, Y: Policy<L>> {
  sender: &'a Sender<T, L, Y>,
  /// As [`Reserve`]'s: resolved once by the door.
  index: usize,
  lane: L,
}

/// The item is moved, never pinned; the wait is `Unpin`, and so is the limit.
impl<T, L: Lane, Y: Policy<L>, F: Unpin> Unpin for SendingUntil<'_, T, L, Y, F> {}

impl<T, L: Lane, Y: Policy<L>, F: Future + Unpin> Future for SendingUntil<'_, T, L, Y, F> {
  type Output = Result<(), SendTimeoutError<T>>;

  #[inline]
  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    this.until.poll(&this.door, "SendingUntil", cx)
  }
}

impl<'a, T, L: Lane, Y: Policy<L>> Door for SendDoor<'a, T, L, Y> {
  type Start = T;
  type Wait = Sending<'a, T, L, Y>;
  type Output = Result<(), SendTimeoutError<T>>;

  /// The item goes into the try by need, as a send's does: the stage reads `Answered` while the try
  /// runs, so a try that unwinds takes the item with it, and leaves a door that has answered.
  fn try_once(&self, stage: &mut Stage<T, Sending<'a, T, L, Y>>) -> Option<Self::Output> {
    let Stage::Start(item) = mem::replace(stage, Stage::Answered) else {
      return None;
    };
    match self.sender.try_send_at(self.index, self.lane, item) {
      Ok(()) => Some(Ok(())),
      Err(TrySendError::Closed(item)) => Some(Err(SendTimeoutError::Closed(item))),
      Err(TrySendError::Full(item)) => {
        *stage = Stage::Waiting(Sending {
          reserve: self.sender.reserve_at(self.index, self.lane),
          item: Some(item),
        });
        None
      }
    }
  }

  fn wait(wait: &mut Sending<'a, T, L, Y>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    wait
      .poll_wait(cx)
      .map(|verdict| verdict.map_err(SendTimeoutError::from))
  }

  /// The item is taken out of the wait, and only then is the wait dropped, which leaves its line
  /// and passes on a grant that came after its last poll.
  fn give_up(mut wait: Sending<'a, T, L, Y>) -> Poll<Self::Output> {
    let item = wait.take_item();
    drop(wait);
    match item {
      Some(item) => Poll::Ready(Err(SendTimeoutError::Timeout(item))),
      None => polled_after_answer("SendingUntil"),
    }
  }
}

impl<T, L: Lane, Y: Policy<L>, F> fmt::Debug for SendingUntil<'_, T, L, Y, F> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("SendingUntil")
      .field("lane", &self.door.lane)
      .finish_non_exhaustive()
  }
}

/// The future of [`Sender::closed`]: resolves once the channel is closed.
///
/// # Panics
///
/// Where it is polled after it has answered.
#[must_use = "a future does nothing unless polled"]
pub struct WhenClosed<'a, T, L: Lane, Y: Policy<L>> {
  shared: &'a Shared<T, L, Y>,
  /// Its place in the closers' line, once it waits.
  key: Option<Key>,
  answered: bool,
}

impl<T, L: Lane, Y: Policy<L>> WhenClosed<'_, T, L, Y> {
  #[inline]
  pub(crate) fn answered(&self) -> bool {
    self.answered
  }
}

impl<T, L: Lane, Y: Policy<L>> Future for WhenClosed<'_, T, L, Y> {
  type Output = ();

  #[inline]
  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    let this = self.get_mut();
    if this.answered() {
      polled_after_answer("WhenClosed");
    }
    let polled = this.shared.poll_closed(&mut this.key, cx.waker());
    if polled.is_ready() {
      this.answered = true;
    }
    polled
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
