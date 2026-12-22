//! The sender's doors on a [`Broadcast`], each a composition of the fan-out's own three: the
//! reserve that never waits for room, the reserve that waits, and the permit's commit.
//!
//! A door takes no room, gives none back, and leaves no line by itself. What a send takes is the
//! fan-out's record, behind the reserve or the permit the door holds, and the record's drop is the
//! one give-back of all of it. So a door that gives up, or is dropped, lets go of that reserve,
//! and nothing more. The doors with a limit are the reserve's own future and the send's, driven by
//! the one awaited order of the doors with a limit, or parked by the one blocking driver.

use core::{
  fmt,
  future::Future,
  mem,
  pin::Pin,
  task::{Context, Poll},
  time::Duration,
};
use std::time::Instant;

use super::{
  NoSubscribers, ReserveTimeoutError, RouteError, SendError, SendTimeoutError, TryReserveError,
  TrySendError,
  shared::{Broadcast, Direct, Permit, Reserve, Retries, Take},
};
use crate::{
  lane::{Lane, index_of},
  park::{Deadline, park_on_spinning, park_on_until_spinning},
  policy::Policy,
  routed::Routed,
  until::{Door, Stage, Until},
};

impl<T, L: Lane, Y: Policy<L>> Broadcast<T, L, Y> {
  /// [`reserve`](Self::reserve), parking this thread while it waits: a [`Permit`] that holds room
  /// in `lane` of every subscriber.
  ///
  /// Its first walk takes room in each subscriber in turn, and makes its thread's waker only where
  /// one has none: where every subscriber has room, it answers at once. Where one has none, it
  /// keeps what it took, and waits there as `reserve` does, polling as soon as it is woken. While
  /// it waits, it holds room in the subscribers before the one it waits for (the type's
  /// documentation, "Holding while waiting").
  ///
  /// Where other reserves are in line at a subscriber, or where that subscriber's lane is nearly
  /// full, its walk may spin there for a few microseconds before it parks, once at most at each
  /// subscriber in one call, holding meanwhile the room it has taken in the subscribers before.
  /// While it waits behind other reserves in a subscriber's line, it may also spin for a few
  /// microseconds before each park, as a channel's blocking door does.
  ///
  /// # Errors
  ///
  /// [`NoSubscribers`] where the broadcast has no subscriber, at once.
  ///
  /// # Panics
  ///
  /// A `Waker` must not panic, must not block on the channel or wait for another party's progress
  /// through it, and must not call a fairlane channel operation, from `wake`, `wake_by_ref`,
  /// `clone` or `drop` (the crate's documentation, "Wakers, policies and items"); here the channel
  /// is every subscriber's, and the broadcast with them. If one this reserve runs panics anyway,
  /// the panic unwinds out of this call with no unit lost: the reserve gives back the room it held
  /// as the unwind drops it.
  pub fn reserve_blocking(&self, lane: L) -> Result<Permit<T, L, Y>, NoSubscribers> {
    let mut reserve = self.reserve_at(index_of(lane), lane);
    match reserve.try_now(Take::Spinning, &mut Retries::new()) {
      Ok(permit) => Ok(permit),
      Err(TryReserveError::NoSubscribers) => Err(NoSubscribers::new()),
      // The reserve keeps what its first walk took, and waits there.
      Err(TryReserveError::Full) => park_on_spinning(reserve, Reserve::behind),
    }
  }

  /// [`reserve`](Self::reserve), until the future `limit` completes: a [`Permit`], or
  /// [`Timeout`](ReserveTimeoutError::Timeout) once the limit has completed.
  ///
  /// Its first walk takes room in each subscriber in turn: where every one has room, it answers at
  /// once. Where one has none, it keeps what it took, and looks at the limit before it waits there:
  /// with a limit that has come already it answers `Timeout`, gives back what the walk took, and
  /// waits nowhere. Once it waits, each poll looks at the wait
  /// before the limit, and answers `Timeout` only where the limit is then complete. A grant that
  /// came before that look at the wait wins; one that comes after it does not change the answer.
  /// The wait then gives back every unit it took, and leaves the line it waits in as a dropped
  /// reserve does: such a grant goes to the next reserve in that line.
  ///
  /// # Errors
  ///
  /// [`ReserveTimeoutError::Timeout`] where the limit is seen complete after the wait, looked at
  /// first, was not granted room in every subscriber; and [`ReserveTimeoutError::NoSubscribers`]
  /// where the broadcast has no subscriber.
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
  /// The limit is polled inside this door's poll: at the first poll after the first walk, while
  /// the send holds what that walk took and before it waits anywhere, and after that while the
  /// send holds room in the subscribers before the one it waits at, and its place in that one's
  /// line. It is polled through a context of its own, made
  /// from the caller's waker. It must not block, and must not call into the broadcast it limits,
  /// nor into a channel of its subscribers.
  ///
  /// # Cancel safety
  ///
  /// Dropping the future while it waits gives back every unit it holds, each to its lane's oldest
  /// waiting reserve first, and leaves the line it waits in, passing on a grant it held there. It
  /// takes its place out of the list of waiting sends too: a waker that a change of the
  /// subscribers took from that list before then may still run once, after the drop. So no unit
  /// is lost. It loses its place: a reserve made again begins again, and joins at the back of each
  /// line it waits in.
  ///
  /// # Panics
  ///
  /// A `Waker` must not panic, must not block on the channel or wait for another party's progress
  /// through it, and must not call a fairlane channel operation, from `wake`, `wake_by_ref`,
  /// `clone` or `drop` (the crate's documentation, "Wakers, policies and items"); here the channel
  /// is every subscriber's, and the broadcast with them. If one this reserve runs panics anyway,
  /// the panic unwinds out of the poll with no unit lost: the future still holds its room, and
  /// gives it back when it is dropped.
  ///
  /// A limit that panics unwinds out of the poll in the same way. So does a limit's output whose
  /// drop panics, after the door has recorded that the limit completed: the limit is never polled
  /// again, and the next poll answers as the wait, looked at first, answers: a permit where it was
  /// granted, or `NoSubscribers`. Where the wait has no answer, the door answers `Timeout`.
  #[inline]
  pub fn reserve_until<F: Future + Unpin>(
    &self,
    lane: L,
    limit: F,
  ) -> ReserveUntil<'_, T, L, Y, F> {
    ReserveUntil {
      door: ReserveDoor {
        broadcast: self,
        index: index_of(lane),
        lane,
      },
      until: Until::new((), limit),
    }
  }

  /// [`reserve_blocking`](Self::reserve_blocking), giving up once `timeout` has passed: a
  /// [`Permit`], or [`Timeout`](ReserveTimeoutError::Timeout).
  ///
  /// Where other reserves are in line at a subscriber, or where that subscriber's lane is nearly
  /// full, its walk may spin there for a few microseconds before it parks, where its deadline has
  /// not passed, once at most at each subscriber in one call, holding meanwhile the room it has
  /// taken in the subscribers before. While it waits behind other reserves in a subscriber's line,
  /// it may also spin for a few microseconds before each park, as a channel's blocking door does.
  ///
  /// A nonzero timeout reads the clock once, at entry, to make its deadline. The door's first walk
  /// then takes room in each subscriber in turn, and where every one has room it answers at once.
  /// Where one has none, it keeps what it took, and parks against that deadline, waiting there and
  /// polling its wait each time it is woken; a deadline that has passed by then is answered
  /// `Timeout`, with what the walk took given back, and nothing waits. It checks the
  /// deadline only after a poll of the wait that found no grant, and answers `Timeout` only where
  /// the deadline has then passed. A grant that came before that poll wins; one that comes after
  /// it does not change the answer. The wait then gives back every unit it took, and leaves its
  /// line as a dropped reserve does, and such a grant goes to the next reserve in that line. A
  /// zero timeout makes it [`try_reserve`](Self::try_reserve), answering `Timeout` where that
  /// answers `Full`, and takes no deadline, so it reads no clock; a timeout too large to add to
  /// now is no limit, and it waits as `reserve_blocking` does.
  ///
  /// # Errors
  ///
  /// [`ReserveTimeoutError::Timeout`] where the deadline is seen passed after the wait, looked at
  /// first, was not granted room in every subscriber; and [`ReserveTimeoutError::NoSubscribers`]
  /// where the broadcast has no subscriber.
  ///
  /// # Panics
  ///
  /// Where std has no clock, as on `wasm32-unknown-unknown`, a nonzero timeout panics in
  /// `Instant::now`, before the door tries.
  ///
  /// A `Waker` must not panic, must not block on the channel or wait for another party's progress
  /// through it, and must not call a fairlane channel operation, from `wake`, `wake_by_ref`,
  /// `clone` or `drop` (the crate's documentation, "Wakers, policies and items"); here the channel
  /// is every subscriber's, and the broadcast with them. If one this reserve runs panics anyway,
  /// the panic unwinds out of this call with no unit lost: the reserve gives back the room it held
  /// as the unwind drops it.
  pub fn reserve_timeout_blocking(
    &self,
    lane: L,
    timeout: Duration,
  ) -> Result<Permit<T, L, Y>, ReserveTimeoutError> {
    // A zero timeout is the `try_` door alone, and takes no deadline: some targets have no clock.
    if timeout.is_zero() {
      return self.try_reserve(lane).map_err(|error| match error {
        TryReserveError::Full => ReserveTimeoutError::Timeout,
        TryReserveError::NoSubscribers => ReserveTimeoutError::NoSubscribers,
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
  /// deadline that has passed already leaves it its first walk alone, with no spin and no wait: it
  /// answers `Timeout` where a subscriber has no room. Where the subscribers change under that
  /// walk, it starts over once at most, and answers `Timeout` at the next change, where
  /// [`try_reserve`](Self::try_reserve) would start over again.
  ///
  /// Where other reserves are in line at a subscriber, or where that subscriber's lane is nearly
  /// full, its walk may spin there for a few microseconds before it parks, where its deadline has
  /// not passed, once at most at each subscriber in one call, holding meanwhile the room it has
  /// taken in the subscribers before. While it waits behind other reserves in a subscriber's line,
  /// it may also spin for a few microseconds before each park, as a channel's blocking door does.
  ///
  /// # Errors
  ///
  /// As [`reserve_timeout_blocking`](Self::reserve_timeout_blocking):
  /// [`ReserveTimeoutError::Timeout`] where the deadline is seen passed after the wait, looked at
  /// first, was not granted room in every subscriber; and [`ReserveTimeoutError::NoSubscribers`]
  /// where the broadcast has no subscriber.
  ///
  /// # Panics
  ///
  /// A `Waker` must not panic, must not block on the channel or wait for another party's progress
  /// through it, and must not call a fairlane channel operation, from `wake`, `wake_by_ref`,
  /// `clone` or `drop` (the crate's documentation, "Wakers, policies and items"); here the channel
  /// is every subscriber's, and the broadcast with them. If one this reserve runs panics anyway,
  /// the panic unwinds out of this call with no unit lost: the reserve gives back the room it held
  /// as the unwind drops it.
  pub fn reserve_deadline_blocking(
    &self,
    lane: L,
    deadline: Instant,
  ) -> Result<Permit<T, L, Y>, ReserveTimeoutError> {
    self.reserve_parked(lane, &deadline)
  }

  /// The blocking reserve with a deadline: the reserve's first walk; then, where a subscriber had
  /// no room and the deadline has not passed, the same reserve, waiting where the walk stopped,
  /// parked against the deadline, and dropped where it passes. Where the deadline has passed, the
  /// reserve is dropped with the answer, and gives back what its walk took. Its two walks go back
  /// for the present set by one budget, the call's ([`Retries`]): where the first stops for it,
  /// the second walks not at all, and the reserve, with time left, goes straight to its wait.
  pub(crate) fn reserve_parked(
    &self,
    lane: L,
    deadline: &impl Deadline,
  ) -> Result<Permit<T, L, Y>, ReserveTimeoutError> {
    let mut reserve = self.reserve_at(index_of(lane), lane);
    let mut retries = Retries::new();
    match reserve.try_now(Take::Once, &mut retries) {
      Ok(permit) => return Ok(permit),
      Err(TryReserveError::NoSubscribers) => return Err(ReserveTimeoutError::NoSubscribers),
      Err(TryReserveError::Full) => {}
    }
    if deadline.left().is_none() {
      return Err(ReserveTimeoutError::Timeout);
    }
    // Time is left: the same walk goes on, from the subscriber where it stopped, taking as a
    // channel's blocking door takes.
    match reserve.try_now(Take::Spinning, &mut retries) {
      Ok(permit) => return Ok(permit),
      Err(TryReserveError::NoSubscribers) => return Err(ReserveTimeoutError::NoSubscribers),
      Err(TryReserveError::Full) => {}
    }
    match park_on_until_spinning(&mut reserve, deadline, Reserve::behind) {
      Some(verdict) => verdict.map_err(ReserveTimeoutError::from),
      // The deadline was seen passed: the wait's drop, at the end of this call, gives back what
      // it took and leaves its line.
      None => Err(ReserveTimeoutError::Timeout),
    }
  }

  /// The send's own future, for the lane at `index` as a door resolved it, holding `item`.
  #[inline]
  fn sending_at(&self, index: usize, lane: L, item: T) -> Sending<'_, T, L, Y> {
    Sending {
      direct: Direct::new(self, index, lane),
      lane,
      item: Some(item),
    }
  }
}

/// The sending doors: each commits an item to every subscriber through a permit, whose commit
/// asks `T: Clone`, for the copies.
impl<T: Clone, L: Lane, Y: Policy<L>> Broadcast<T, L, Y> {
  /// Reserves room in `lane` of every subscriber, waiting for it, and commits `item` to all of
  /// them: [`reserve`](Self::reserve), then the permit's [`send`](Permit::send). The item comes
  /// back in the error where no subscriber took it.
  ///
  /// While it waits, it holds room in the subscribers before the one it waits for (the type's
  /// documentation, "Holding while waiting"). On a broadcast of routed messages, the lane given is
  /// used as it is: the message's own lane is not read.
  ///
  /// # Errors
  ///
  /// [`SendError`], with the item, where no subscriber took it: the broadcast has none, or each
  /// one the send held room in left before the item was committed.
  ///
  /// # Panics
  ///
  /// As [`Permit::send`]: where the item's `Clone` or a policy's `stamp` panics, nothing is
  /// committed anywhere, every unit goes back, and then the copies made so far, and the item, are
  /// dropped by the unwind; and a copy that no subscriber took is dropped as a `Vec` drops its
  /// items, once the send has committed everywhere it could.
  ///
  /// A `Waker` must not panic, must not block on the channel or wait for another party's progress
  /// through it, and must not call a fairlane channel operation, from `wake`, `wake_by_ref`,
  /// `clone` or `drop` (the crate's documentation, "Wakers, policies and items"); here the channel
  /// is every subscriber's, and the broadcast with them. If one this send runs panics anyway, the
  /// panic unwinds out of the poll. While the send waits, no unit is lost: the future still holds
  /// its room and its item, and its drop gives the room back, and then drops the item. Once it
  /// commits, the panic comes after the send has committed to every subscriber it could; where the
  /// answer was an error, the item it was handing back is dropped by that unwind.
  ///
  /// # Cancel safety
  ///
  /// Dropping the future while it waits gives back every unit it holds, and leaves the line it
  /// waits in, as a dropped [`reserve`](Self::reserve) does: no unit is lost, and it loses its
  /// place. **The item is dropped with the future.** To keep it in a `select!`, `reserve` first,
  /// then send through the permit, whose [`send`](Permit::send) never waits for room; or give the
  /// other branch to [`send_until`](Self::send_until) as its limit, which hands the item back.
  #[inline]
  pub fn send(&self, lane: L, item: T) -> Sending<'_, T, L, Y> {
    self.sending_at(index_of(lane), lane, item)
  }

  /// Commits `item` to `lane` of every subscriber now, or hands it back: it never waits for room.
  /// [`try_reserve`](Self::try_reserve), then the permit's [`send`](Permit::send).
  ///
  /// A subscriber whose channel is found closed leaves, as
  /// [`take_departed`](Self::take_departed) tells, and the send goes on with the others. On a
  /// broadcast of routed messages, the lane given is used as it is: the message's own lane is not
  /// read.
  ///
  /// # Errors
  ///
  /// - [`TrySendError::Full`], with the item, where a subscriber's lane has no room now, or an
  ///   earlier reserve waits for it. Every unit already taken goes back, each to its lane's oldest
  ///   waiting reserve first.
  /// - [`TrySendError::NoSubscribers`], with the item, where no subscriber took it: the broadcast
  ///   has none, or each one the send held room in left before the item was committed.
  ///
  /// # Panics
  ///
  /// As [`Permit::send`]: where the item's `Clone` or a policy's `stamp` panics, nothing is
  /// committed anywhere, every unit goes back, and then the copies made so far, and the item, are
  /// dropped by the unwind.
  ///
  /// A `Waker` must not panic, must not block on the channel or wait for another party's progress
  /// through it, and must not call a fairlane channel operation, from `wake`, `wake_by_ref`,
  /// `clone` or `drop` (the crate's documentation, "Wakers, policies and items"); here the channel
  /// is every subscriber's, and the broadcast with them. If one this send runs panics anyway, the
  /// panic unwinds out of this call: before the commit, with every unit given back and the item
  /// dropped by the unwind; after it, once the send has committed to every subscriber it could,
  /// and where the answer was an error, the item it was handing back is dropped by that unwind.
  pub fn try_send(&self, lane: L, item: T) -> Result<(), TrySendError<T>> {
    self.try_send_at(index_of(lane), lane, item)
  }

  /// [`try_send`](Self::try_send), for the lane at `index` as a door resolved it.
  ///
  /// Its record borrows the broadcast, and commits through itself: no permit is made. Refused, it
  /// is dropped with the answer, and gives back what its walk took.
  fn try_send_at(&self, index: usize, lane: L, item: T) -> Result<(), TrySendError<T>> {
    let mut direct = Direct::new(self, index, lane);
    match direct.try_now(Take::Once, &mut Retries::unbounded()) {
      Ok(()) => direct
        .send(item)
        .map_err(|SendError(item)| TrySendError::NoSubscribers(item)),
      Err(TryReserveError::Full) => Err(TrySendError::Full(item)),
      Err(TryReserveError::NoSubscribers) => Err(TrySendError::NoSubscribers(item)),
    }
  }

  /// [`send`](Self::send), parking this thread while it waits.
  ///
  /// Its first walk takes room in each subscriber in turn: where every one has room, it commits at
  /// once, and makes no waker for its thread. Where one has none, it keeps what it took, and waits
  /// there as `send` does, polling as soon as it is woken. On a broadcast of routed messages, the
  /// lane given is used as it is: the message's own lane is not read.
  ///
  /// Where other reserves are in line at a subscriber, or where that subscriber's lane is nearly
  /// full, its walk may spin there for a few microseconds before it parks, once at most at each
  /// subscriber in one call, holding meanwhile the room it has taken in the subscribers before.
  /// While it waits behind other reserves in a subscriber's line, it may also spin for a few
  /// microseconds before each park, as a channel's blocking door does.
  ///
  /// # Errors
  ///
  /// [`SendError`], with the item, where no subscriber took it: the broadcast has none, or each
  /// one the send held room in left before the item was committed.
  ///
  /// # Panics
  ///
  /// As [`Permit::send`]: where the item's `Clone` or a policy's `stamp` panics, nothing is
  /// committed anywhere, every unit goes back, and then the copies made so far, and the item, are
  /// dropped by the unwind.
  ///
  /// A `Waker` must not panic, must not block on the channel or wait for another party's progress
  /// through it, and must not call a fairlane channel operation, from `wake`, `wake_by_ref`,
  /// `clone` or `drop` (the crate's documentation, "Wakers, policies and items"); here the channel
  /// is every subscriber's, and the broadcast with them. If one this send runs panics anyway, the
  /// panic unwinds out of this call: while the send waits, with every unit given back as the
  /// unwind drops the wait, and the item with it; once it commits, after the send has committed to
  /// every subscriber it could, and where the answer was an error, the item it was handing back is
  /// dropped by that unwind.
  pub fn send_blocking(&self, lane: L, item: T) -> Result<(), SendError<T>> {
    let mut direct = Direct::new(self, index_of(lane), lane);
    match direct.try_now(Take::Spinning, &mut Retries::new()) {
      Ok(()) => direct.send(item),
      Err(TryReserveError::NoSubscribers) => Err(SendError(item)),
      // The send keeps what its first walk took, with its item, and waits there.
      Err(TryReserveError::Full) => park_on_spinning(
        Sending {
          direct,
          lane,
          item: Some(item),
        },
        Sending::behind,
      ),
    }
  }

  /// [`send`](Self::send), until the future `limit` completes: the item is committed to every
  /// subscriber, or handed back in [`Timeout`](SendTimeoutError::Timeout) once the limit has
  /// completed.
  ///
  /// It waits as [`reserve_until`](Self::reserve_until) does, then sends through the permit, and
  /// keeps the item in its future meanwhile: where it gives up, it takes the item out of its wait
  /// before it drops the wait, and the error carries the item. On a broadcast of routed messages,
  /// the lane given is used as it is: the message's own lane is not read.
  ///
  /// The limit here is complete already, and the door is polled once by hand. Its first walk finds
  /// the subscriber full, and the door hands the item back:
  ///
  /// ```
  /// use core::{
  ///   future::{Future, ready},
  ///   num::NonZeroUsize,
  ///   pin::pin,
  ///   task::{Context, Poll, Waker},
  /// };
  ///
  /// use fairlane::{Broadcast, Single, broadcast::SendTimeoutError};
  ///
  /// let broadcast = Broadcast::<&str>::new();
  /// let (tx, _rx) = fairlane::bounded::<&str>(NonZeroUsize::MIN)?;
  /// broadcast
  ///   .subscribe(tx.clone())
  ///   .expect("the channel is no subscriber yet");
  /// tx.try_send(Single, "first").unwrap();
  /// let sending = pin!(broadcast.send_until(Single, "second", ready(())));
  /// assert!(matches!(
  ///   sending.poll(&mut Context::from_waker(Waker::noop())),
  ///   Poll::Ready(Err(SendTimeoutError::Timeout("second")))
  /// ));
  /// # Ok::<(), fairlane::Malformed>(())
  /// ```
  ///
  /// # Errors
  ///
  /// [`SendTimeoutError::Timeout`] where the limit is seen complete after the wait, looked at
  /// first, was not granted room in every subscriber; and [`SendTimeoutError::NoSubscribers`]
  /// where no subscriber took the item: each with the item.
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
  /// The limit is polled inside this door's poll: at the first poll after the first walk, while
  /// the send holds what that walk took and before it waits anywhere, and after that while the
  /// send holds room in the subscribers before the one it waits at, and its place in that one's
  /// line. It is polled through a context of its own, made
  /// from the caller's waker. It must not block, and must not call into the broadcast it limits,
  /// nor into a channel of its subscribers.
  ///
  /// # Cancel safety
  ///
  /// Dropping the future while it waits gives back every unit it holds, and leaves the line it
  /// waits in, as a dropped [`reserve`](Self::reserve) does: no unit is lost, and it loses its
  /// place. **The item is dropped with the future.** To keep it in a `select!`,
  /// [`reserve`](Self::reserve) first, then send through the permit, whose
  /// [`send`](Permit::send) never waits for room; or give the other branch to this door as its
  /// limit, which hands the item back.
  ///
  /// # Panics
  ///
  /// As [`send`](Self::send): where the item's `Clone` or a policy's `stamp` panics, nothing is
  /// committed anywhere, every unit goes back, and then the copies made so far, and the item, are
  /// dropped by the unwind.
  ///
  /// A `Waker` must not panic, must not block on the channel or wait for another party's progress
  /// through it, and must not call a fairlane channel operation, from `wake`, `wake_by_ref`,
  /// `clone` or `drop` (the crate's documentation, "Wakers, policies and items"); here the channel
  /// is every subscriber's, and the broadcast with them. If one this send runs panics anyway, the
  /// panic unwinds out of the poll, as it does out of `send`'s. One that panics in the first poll's
  /// walk takes the item with the unwind where the walk did not commit it, and the door answers
  /// `Pending` from then on, with no unit lost. Where the door gives up and a waker that the wait's
  /// drop runs panics, the item goes with that unwind.
  ///
  /// A limit that panics unwinds out of the poll; the item stays in the door's future, which gives
  /// back its room when it is dropped. So does a limit's output whose drop panics, after the door
  /// has recorded that the limit completed: the limit is never polled again, and the next poll
  /// answers as the wait, looked at first, answers: the item is committed where the wait was
  /// granted, or comes back in `NoSubscribers`. Where the wait has no answer, the item comes back
  /// in `Timeout`.
  #[inline]
  pub fn send_until<F: Future + Unpin>(
    &self,
    lane: L,
    item: T,
    limit: F,
  ) -> SendingUntil<'_, T, L, Y, F> {
    SendingUntil {
      door: SendDoor {
        broadcast: self,
        index: index_of(lane),
        lane,
      },
      until: Until::new(item, limit),
    }
  }

  /// [`send_blocking`](Self::send_blocking), giving up once `timeout` has passed: the item is
  /// committed to every subscriber, or handed back in [`Timeout`](SendTimeoutError::Timeout).
  ///
  /// Where other reserves are in line at a subscriber, or where that subscriber's lane is nearly
  /// full, its walk may spin there for a few microseconds before it parks, where its deadline has
  /// not passed, once at most at each subscriber in one call, holding meanwhile the room it has
  /// taken in the subscribers before. While it waits behind other reserves in a subscriber's line,
  /// it may also spin for a few microseconds before each park, as a channel's blocking door does.
  ///
  /// It makes its deadline, then walks, keeps what it took where a subscriber has none, and parks
  /// against the deadline, as [`reserve_timeout_blocking`](Self::reserve_timeout_blocking) does,
  /// with the item in its wait.
  /// Where it gives up, it takes the item out of the wait before it drops the wait, and the error
  /// carries the item. A zero timeout makes it [`try_send`](Self::try_send), answering `Timeout`
  /// where that answers `Full`, and takes no deadline, so the door reads no clock for one; a
  /// policy that stamps from a clock, as `Elapsed` does, still reads it to stamp the item. A
  /// timeout too large to add to now is no limit, and it waits as `send_blocking` does. On a
  /// broadcast of routed messages, the lane given is used as it is: the message's own lane is not
  /// read.
  ///
  /// # Errors
  ///
  /// [`SendTimeoutError::Timeout`] where the deadline is seen passed after the wait, looked at
  /// first, was not granted room in every subscriber; and [`SendTimeoutError::NoSubscribers`]
  /// where no subscriber took the item: each with the item.
  ///
  /// # Panics
  ///
  /// Where std has no clock, as on `wasm32-unknown-unknown`, a nonzero timeout panics in
  /// `Instant::now`, before the door tries, and the item goes with the unwind. Otherwise as
  /// [`send_blocking`](Self::send_blocking): where the item's `Clone` or a policy's `stamp`
  /// panics, nothing is committed anywhere, every unit goes back, and then the copies made so far,
  /// and the item, are dropped by the unwind.
  ///
  /// A `Waker` must not panic, must not block on the channel or wait for another party's progress
  /// through it, and must not call a fairlane channel operation, from `wake`, `wake_by_ref`,
  /// `clone` or `drop` (the crate's documentation, "Wakers, policies and items"); here the channel
  /// is every subscriber's, and the broadcast with them. If one this send runs panics anyway, the
  /// panic unwinds out of this call, as it does out of `send_blocking`. Where the door gives up and
  /// a waker that the wait's drop runs panics, the item goes with that unwind.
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
  /// [`send_timeout_blocking`](Self::send_timeout_blocking), with the instant given. A deadline
  /// that has passed already leaves it its first walk alone, as it leaves
  /// [`reserve_deadline_blocking`](Self::reserve_deadline_blocking): it answers `Timeout` where a
  /// subscriber has no room, or where the subscribers change under that walk more than once. With
  /// time left, it may spin before it parks, as
  /// [`send_timeout_blocking`](Self::send_timeout_blocking) does:
  ///
  /// ```
  /// use core::num::NonZeroUsize;
  /// use std::time::Instant;
  ///
  /// use fairlane::{Broadcast, Single, broadcast::SendTimeoutError};
  ///
  /// let broadcast = Broadcast::<&str>::new();
  /// let (tx, _rx) = fairlane::bounded::<&str>(NonZeroUsize::MIN)?;
  /// broadcast
  ///   .subscribe(tx.clone())
  ///   .expect("the channel is no subscriber yet");
  /// tx.try_send(Single, "first").unwrap();
  /// // The subscriber is full, and the deadline has passed already: the item comes back.
  /// assert!(matches!(
  ///   broadcast.send_deadline_blocking(Single, "second", Instant::now()),
  ///   Err(SendTimeoutError::Timeout("second"))
  /// ));
  /// # Ok::<(), fairlane::Malformed>(())
  /// ```
  ///
  /// # Errors
  ///
  /// As [`send_timeout_blocking`](Self::send_timeout_blocking): [`SendTimeoutError::Timeout`] where
  /// the deadline is seen passed after the wait, looked at first, was not granted room in every
  /// subscriber; and [`SendTimeoutError::NoSubscribers`] where no subscriber took the item: each
  /// with the item.
  ///
  /// # Panics
  ///
  /// As [`send_blocking`](Self::send_blocking): where the item's `Clone` or a policy's `stamp`
  /// panics, nothing is committed anywhere, every unit goes back, and then the copies made so far,
  /// and the item, are dropped by the unwind.
  ///
  /// A `Waker` must not panic, must not block on the channel or wait for another party's progress
  /// through it, and must not call a fairlane channel operation, from `wake`, `wake_by_ref`,
  /// `clone` or `drop` (the crate's documentation, "Wakers, policies and items"); here the channel
  /// is every subscriber's, and the broadcast with them. If one this send runs panics anyway, the
  /// panic unwinds out of this call, as it does out of `send_blocking`. Where the door gives up and
  /// a waker that the wait's drop runs panics, the item goes with that unwind.
  pub fn send_deadline_blocking(
    &self,
    lane: L,
    item: T,
    deadline: Instant,
  ) -> Result<(), SendTimeoutError<T>> {
    self.send_parked(lane, item, &deadline)
  }

  /// The blocking send with a deadline: the send's first walk; then, where a subscriber had no room
  /// and the deadline has not passed, the same record, holding the item beside it, waiting where
  /// the walk stopped, parked against the deadline. Where the deadline is seen passed, the walk's
  /// record is dropped, giving back what it took, and the item comes back; once the send waits, the
  /// item is taken out of the wait, and only then is the wait dropped. Its two walks go back for
  /// the present set by one budget, the call's ([`Retries`]): where the first stops for it, the
  /// second walks not at all, and the send, with time left, goes straight to its wait.
  pub(crate) fn send_parked(
    &self,
    lane: L,
    item: T,
    deadline: &impl Deadline,
  ) -> Result<(), SendTimeoutError<T>> {
    let mut direct = Direct::new(self, index_of(lane), lane);
    let mut retries = Retries::new();
    match direct.try_now(Take::Once, &mut retries) {
      Ok(()) => return direct.send(item).map_err(SendTimeoutError::from),
      Err(TryReserveError::NoSubscribers) => return Err(SendTimeoutError::NoSubscribers(item)),
      Err(TryReserveError::Full) => {}
    }
    if deadline.left().is_none() {
      drop(direct);
      return Err(SendTimeoutError::Timeout(item));
    }
    // Time is left: the same walk goes on, from the subscriber where it stopped, taking as a
    // channel's blocking door takes. The item is not moved while it spins.
    match direct.try_now(Take::Spinning, &mut retries) {
      Ok(()) => return direct.send(item).map_err(SendTimeoutError::from),
      Err(TryReserveError::NoSubscribers) => return Err(SendTimeoutError::NoSubscribers(item)),
      Err(TryReserveError::Full) => {}
    }
    let mut sending = Sending {
      direct,
      lane,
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
}

/// The routed doors: on a broadcast whose item is a [`Routed`] message among the broadcast's own
/// lanes, each sends a message to the lane it names, in every subscriber. That lane is read from
/// the original, and every copy is committed to it: a lane receives only its own variant where
/// the message's `Clone` keeps its lane.
impl<T: Clone + Routed<Lane = L>, L: Lane, Y: Policy<L>> Broadcast<T, L, Y> {
  /// [`send`](Self::send), to the lane `msg` names. The lane is read once, here: the wait, the
  /// grant and the commit all go to that lane, in every subscriber.
  ///
  /// # Errors
  ///
  /// As [`send`](Self::send): [`SendError`], with the message, where no subscriber took it.
  ///
  /// # Panics
  ///
  /// Where `msg`'s [`lane`](Routed::lane) panics, the panic unwinds out of this call before any
  /// room is taken, and the message goes with it. Otherwise as [`send`](Self::send): where the
  /// message's `Clone` or a policy's `stamp` panics, nothing is committed anywhere, every unit
  /// goes back, and then the copies made so far, and the message, are dropped by the unwind.
  ///
  /// A `Waker` must not panic, must not block on the channel or wait for another party's progress
  /// through it, and must not call a fairlane channel operation, from `wake`, `wake_by_ref`,
  /// `clone` or `drop` (the crate's documentation, "Wakers, policies and items"); here the channel
  /// is every subscriber's, and the broadcast with them. If one this route runs panics anyway, the
  /// panic unwinds out of the poll, as it does out of `send`'s.
  ///
  /// # Cancel safety
  ///
  /// As [`send`](Self::send)'s: the wait gives back every unit it holds and leaves its line, and
  /// **the message is dropped with the future**. [`route_until`](Self::route_until) hands it back
  /// where it gives up at its limit.
  #[inline]
  pub fn route(&self, msg: T) -> Sending<'_, T, L, Y> {
    let lane = <T as Routed>::lane(&msg);
    self.send(lane, msg)
  }

  /// [`try_send`](Self::try_send), to the lane `msg` names: committed to every subscriber now, or
  /// handed back. The lane is read once, here.
  ///
  /// # Errors
  ///
  /// As [`try_send`](Self::try_send): [`TrySendError::Full`] and [`TrySendError::NoSubscribers`],
  /// each with the message.
  ///
  /// # Panics
  ///
  /// Where `msg`'s [`lane`](Routed::lane) panics, the panic unwinds out of this call before any
  /// room is taken, and the message goes with it. Otherwise as [`try_send`](Self::try_send): where
  /// the message's `Clone` or a policy's `stamp` panics, nothing is committed anywhere, every unit
  /// goes back, and then the copies made so far, and the message, are dropped by the unwind.
  ///
  /// A `Waker` must not panic, must not block on the channel or wait for another party's progress
  /// through it, and must not call a fairlane channel operation, from `wake`, `wake_by_ref`,
  /// `clone` or `drop` (the crate's documentation, "Wakers, policies and items"); here the channel
  /// is every subscriber's, and the broadcast with them. If one this route runs panics anyway, the
  /// panic unwinds out of this call, as it does out of `try_send`.
  pub fn try_route(&self, msg: T) -> Result<(), TrySendError<T>> {
    let lane = <T as Routed>::lane(&msg);
    self.try_send(lane, msg)
  }

  /// [`route`](Self::route), parking this thread while it waits. The lane is read once, here,
  /// before the first walk: a wait after it is for room in the same lane. It may spin before it
  /// parks, as [`send_blocking`](Self::send_blocking) does.
  ///
  /// # Errors
  ///
  /// As [`send_blocking`](Self::send_blocking): [`SendError`], with the message, where no
  /// subscriber took it.
  ///
  /// # Panics
  ///
  /// Where `msg`'s [`lane`](Routed::lane) panics, the panic unwinds out of this call before any
  /// room is taken, and the message goes with it. Otherwise as
  /// [`send_blocking`](Self::send_blocking): where the message's `Clone` or a policy's `stamp`
  /// panics, nothing is committed anywhere, every unit goes back, and then the copies made so far,
  /// and the message, are dropped by the unwind.
  ///
  /// A `Waker` must not panic, must not block on the channel or wait for another party's progress
  /// through it, and must not call a fairlane channel operation, from `wake`, `wake_by_ref`,
  /// `clone` or `drop` (the crate's documentation, "Wakers, policies and items"); here the channel
  /// is every subscriber's, and the broadcast with them. If one this route runs panics anyway, the
  /// panic unwinds out of this call, as it does out of `send_blocking`.
  pub fn route_blocking(&self, msg: T) -> Result<(), SendError<T>> {
    let lane = <T as Routed>::lane(&msg);
    self.send_blocking(lane, msg)
  }

  /// [`send_until`](Self::send_until), to the lane `msg` names, until the future `limit`
  /// completes. The lane is read once, here, before the first walk: a wait after it is for room in
  /// the same lane.
  ///
  /// # Errors
  ///
  /// As [`send_until`](Self::send_until): [`SendTimeoutError::Timeout`] where the limit is seen
  /// complete after the wait, looked at first, was not granted room in every subscriber; and
  /// [`SendTimeoutError::NoSubscribers`] where no subscriber took the message: each with the
  /// message.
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
  /// The limit is polled inside this door's poll: at the first poll after the first walk, while
  /// the send holds what that walk took and before it waits anywhere, and after that while the
  /// send holds room in the subscribers before the one it waits at, and its place in that one's
  /// line. It is polled through a context of its own, made
  /// from the caller's waker. It must not block, and must not call into the broadcast it limits,
  /// nor into a channel of its subscribers.
  ///
  /// # Cancel safety
  ///
  /// As [`send_until`](Self::send_until)'s: the wait gives back every unit it holds and leaves its
  /// line, and **the message is dropped with the future.**
  ///
  /// # Panics
  ///
  /// Where `msg`'s [`lane`](Routed::lane) panics, the panic unwinds out of this call before any
  /// room is taken, and the message goes with it. Otherwise as [`send_until`](Self::send_until):
  /// where the message's `Clone` or a policy's `stamp` panics, nothing is committed anywhere,
  /// every unit goes back, and then the copies made so far, and the message, are dropped by the
  /// unwind; and a limit that panics leaves the message in the door's future.
  ///
  /// A `Waker` must not panic, must not block on the channel or wait for another party's progress
  /// through it, and must not call a fairlane channel operation, from `wake`, `wake_by_ref`,
  /// `clone` or `drop` (the crate's documentation, "Wakers, policies and items"); here the channel
  /// is every subscriber's, and the broadcast with them. If one this route runs panics anyway, the
  /// panic unwinds out of the poll, as it does out of `send_until`'s. Where the door gives up and a
  /// waker that the wait's drop runs panics, the message goes with that unwind.
  #[inline]
  pub fn route_until<F: Future + Unpin>(&self, msg: T, limit: F) -> SendingUntil<'_, T, L, Y, F> {
    let lane = <T as Routed>::lane(&msg);
    self.send_until(lane, msg, limit)
  }

  /// [`send_timeout_blocking`](Self::send_timeout_blocking), to the lane `msg` names. The lane is
  /// read once, here, before the first walk: a wait after it is for room in the same lane. The
  /// deadline is taken before the lane is read, so the time `lane` takes counts against the
  /// timeout. A zero timeout makes it [`try_route`](Self::try_route), answering `Timeout` where
  /// that answers `Full`, and takes no deadline. It may spin before it parks, as
  /// [`send_timeout_blocking`](Self::send_timeout_blocking) does.
  ///
  /// # Errors
  ///
  /// As [`send_timeout_blocking`](Self::send_timeout_blocking): [`SendTimeoutError::Timeout`]
  /// where the deadline is seen passed after the wait, looked at first, was not granted room in
  /// every subscriber; and [`SendTimeoutError::NoSubscribers`] where no subscriber took the
  /// message: each with the message.
  ///
  /// # Panics
  ///
  /// Where `msg`'s [`lane`](Routed::lane) panics, the panic unwinds out of this call before any
  /// room is taken, and the message goes with it. Otherwise as
  /// [`send_timeout_blocking`](Self::send_timeout_blocking): a nonzero timeout with no clock
  /// panics in `Instant::now`; and where the message's `Clone` or a policy's `stamp` panics,
  /// nothing is committed anywhere, every unit goes back, and then the copies made so far, and the
  /// message, are dropped by the unwind.
  ///
  /// A `Waker` must not panic, must not block on the channel or wait for another party's progress
  /// through it, and must not call a fairlane channel operation, from `wake`, `wake_by_ref`,
  /// `clone` or `drop` (the crate's documentation, "Wakers, policies and items"); here the channel
  /// is every subscriber's, and the broadcast with them. If one this route runs panics anyway, the
  /// panic unwinds out of this call, as it does out of `send_timeout_blocking`. Where the door
  /// gives up and a waker that the wait's drop runs panics, the message goes with that unwind.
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
  /// is read once, here, before the first walk. It may spin before it parks, as
  /// [`send_deadline_blocking`](Self::send_deadline_blocking) does.
  ///
  /// # Errors
  ///
  /// As [`send_deadline_blocking`](Self::send_deadline_blocking), each with the message.
  ///
  /// # Panics
  ///
  /// Where `msg`'s [`lane`](Routed::lane) panics, the panic unwinds out of this call before any
  /// room is taken, and the message goes with it. Otherwise as
  /// [`send_deadline_blocking`](Self::send_deadline_blocking): where the message's `Clone` or a
  /// policy's `stamp` panics, nothing is committed anywhere, every unit goes back, and then the
  /// copies made so far, and the message, are dropped by the unwind.
  ///
  /// A `Waker` must not panic, must not block on the channel or wait for another party's progress
  /// through it, and must not call a fairlane channel operation, from `wake`, `wake_by_ref`,
  /// `clone` or `drop` (the crate's documentation, "Wakers, policies and items"); here the channel
  /// is every subscriber's, and the broadcast with them. If one this route runs panics anyway, the
  /// panic unwinds out of this call, as it does out of `send_deadline_blocking`. Where the door
  /// gives up and a waker that the wait's drop runs panics, the message goes with that unwind.
  pub fn route_deadline_blocking(
    &self,
    msg: T,
    deadline: Instant,
  ) -> Result<(), SendTimeoutError<T>> {
    self.route_parked(msg, &deadline)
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

/// A permit's routed door: on a broadcast whose item is a [`Routed`] message among the broadcast's
/// own lanes.
impl<T: Clone + Routed<Lane = L>, L: Lane, Y: Policy<L>> Permit<T, L, Y> {
  /// Commits `msg` to every subscriber where it names the permit's lane. It never waits for room,
  /// and may spin, then yield, for a cell that a receiver is still freeing, as
  /// [`send`](Self::send) does.
  ///
  /// `msg`'s lane is read once, and its index is compared with the index the room was reserved
  /// at, before anything is committed:
  ///
  /// - a message of another lane is refused as [`WrongLane`](RouteError::WrongLane): nothing is
  ///   committed, and every unit goes back, each to its lane's oldest waiting reserve first;
  /// - a message of the permit's lane is committed as [`send`](Self::send) commits it, or comes
  ///   back as [`NoSubscribers`](RouteError::NoSubscribers) where `send` hands its item back.
  ///
  /// The lane is checked first, so a message of another lane reads `WrongLane` from a permit whose
  /// subscribers have all left too.
  ///
  /// ```
  /// # #[cfg(feature = "derive")] {
  /// use core::num::NonZeroUsize;
  ///
  /// use fairlane::{Broadcast, Lane, LaneOptions, Options, Routed, broadcast::RouteError};
  ///
  /// #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Lane)]
  /// enum Urgency {
  ///   Interactive,
  ///   Batch,
  /// }
  ///
  /// #[derive(Debug, Clone, PartialEq)]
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
  /// let broadcast = Broadcast::<Job, Urgency>::new();
  /// let options = Options::from_fn(|_| LaneOptions::new(NonZeroUsize::new(4).unwrap()));
  /// let (tx, rx) = fairlane::channel::<Job, Urgency>(options)?;
  /// broadcast
  ///   .subscribe(tx.clone())
  ///   .expect("the channel is no subscriber yet");
  /// let permit = broadcast.try_reserve(Urgency::Interactive)?;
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
  /// # Errors
  ///
  /// - [`RouteError::WrongLane`], with the message, where it names another lane than the
  ///   permit's.
  /// - [`RouteError::NoSubscribers`], with the message, where none of the subscribers this permit
  ///   holds room in took it, each having left since the permit was granted.
  ///
  /// # Panics
  ///
  /// - Where `msg`'s [`lane`](Routed::lane) panics, every unit goes back, and then the message is
  ///   dropped by the unwind.
  /// - A `Waker` must not panic, must not block on the channel or wait for another party's
  ///   progress through it, and must not call a fairlane channel operation, from `wake`,
  ///   `wake_by_ref`, `clone` or `drop` (the crate's documentation, "Wakers, policies and
  ///   items"); here the channel is every subscriber's, and the broadcast with them. If one that a
  ///   refused permit's room wakes panics anyway, the panic unwinds out of this call, and the
  ///   message is dropped with it.
  /// - Otherwise as [`send`](Self::send).
  pub fn route(self, msg: T) -> Result<(), RouteError<T>> {
    // The parameters drop after every local, and `msg` before `self`. So the permit is moved into a
    // local: where `lane` unwinds, its room goes back before the message is dropped, as on an
    // unwind out of a send.
    let permit = self;
    let index = index_of(<T as Routed>::lane(&msg));
    if index != permit.index() {
      // Every unit goes back before the message is handed back.
      drop(permit);
      return Err(RouteError::WrongLane(msg));
    }
    permit
      .send(msg)
      .map_err(|SendError(msg)| RouteError::NoSubscribers(msg))
  }
}

/// A zero timeout's answer, where the `try_` door refused the send: `Full` reads as `Timeout`.
fn zero_timeout<T>(refused: TrySendError<T>) -> SendTimeoutError<T> {
  match refused {
    TrySendError::Full(item) => SendTimeoutError::Timeout(item),
    TrySendError::NoSubscribers(item) => SendTimeoutError::NoSubscribers(item),
  }
}

/// The future of [`Broadcast::send`] and [`Broadcast::route`]: the item, committed to every
/// subscriber, or handed back where none took it.
///
/// Dropped while it waits, it gives back every unit it holds and leaves the line it waits in, and
/// then its item is dropped.
#[must_use = "a future does nothing unless polled"]
pub struct Sending<'a, T, L: Lane, Y: Policy<L>> {
  /// The send's record, over a borrow of its broadcast: it waits for room in every subscriber, and
  /// commits the item through itself at its grant. It is declared first, so that a dropped send
  /// gives its room back before its item is dropped.
  direct: Direct<'a, T, L, Y>,
  /// The lane, as the door was given it.
  lane: L,
  /// `None` once sent, or handed back.
  item: Option<T>,
}

/// The item is moved, never pinned.
impl<T, L: Lane, Y: Policy<L>> Unpin for Sending<'_, T, L, Y> {}

impl<T: Clone, L: Lane, Y: Policy<L>> Future for Sending<'_, T, L, Y> {
  type Output = Result<(), SendError<T>>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    // A send that has answered holds no item: polled again, it answers `Pending`. So does one whose
    // item was taken out to be handed back, which is dropped unpolled, and gives its room back.
    if this.item.is_none() {
      return Poll::Pending;
    }
    let verdict = match this.direct.poll(cx) {
      Poll::Pending => return Poll::Pending,
      Poll::Ready(verdict) => verdict,
    };
    let Some(item) = this.item.take() else {
      return Poll::Pending;
    };
    Poll::Ready(match verdict {
      // The grant: the commit, through the record that waited.
      Ok(()) => this.direct.send(item),
      Err(NoSubscribers(_)) => Err(SendError(item)),
    })
  }
}

impl<T, L: Lane, Y: Policy<L>> Sending<'_, T, L, Y> {
  /// Whether the send's place, in the line of the subscriber it waits at, stands behind another
  /// ([`Reserve::behind`]).
  #[inline]
  pub(crate) fn behind(&self) -> bool {
    self.direct.behind()
  }

  /// The item, out of a send that is about to be dropped unsent: the drop would drop it. A door
  /// with a limit takes it so where it gives up. `None` once sent.
  #[inline]
  pub(crate) fn take_item(&mut self) -> Option<T> {
    self.item.take()
  }
}

impl<T, L: Lane, Y: Policy<L>> fmt::Debug for Sending<'_, T, L, Y> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("Sending")
      .field("lane", &self.lane)
      .finish_non_exhaustive()
  }
}

/// The future of [`Broadcast::reserve_until`]: a [`Permit`], or why not.
#[must_use = "a future does nothing unless polled"]
pub struct ReserveUntil<'a, T, L: Lane, Y: Policy<L>, F> {
  door: ReserveDoor<'a, T, L, Y>,
  until: Until<(), Reserve<'a, T, L, Y>, F>,
}

/// The reserve with a limit, as the awaited order takes it.
struct ReserveDoor<'a, T, L: Lane, Y: Policy<L>> {
  broadcast: &'a Broadcast<T, L, Y>,
  /// The lane's index, resolved once by the door: the try and the wait both name it.
  index: usize,
  lane: L,
}

/// The wait is `Unpin`, and so is the limit.
impl<T, L: Lane, Y: Policy<L>, F: Unpin> Unpin for ReserveUntil<'_, T, L, Y, F> {}

impl<T, L: Lane, Y: Policy<L>, F: Future + Unpin> Future for ReserveUntil<'_, T, L, Y, F> {
  type Output = Result<Permit<T, L, Y>, ReserveTimeoutError>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    this.until.poll(&this.door, cx)
  }
}

impl<'a, T, L: Lane, Y: Policy<L>> Door for ReserveDoor<'a, T, L, Y> {
  type Start = ();
  type Wait = Reserve<'a, T, L, Y>;
  type Output = Result<Permit<T, L, Y>, ReserveTimeoutError>;

  /// The reserve's first walk. Where a subscriber has no room, the reserve, holding what the walk
  /// took, is the door's wait.
  fn try_once(&self, stage: &mut Stage<(), Reserve<'a, T, L, Y>>) -> Option<Self::Output> {
    let mut reserve = self.broadcast.reserve_at(self.index, self.lane);
    match reserve.try_now(Take::Once, &mut Retries::new()) {
      Ok(permit) => {
        *stage = Stage::Answered;
        Some(Ok(permit))
      }
      Err(TryReserveError::NoSubscribers) => {
        *stage = Stage::Answered;
        Some(Err(ReserveTimeoutError::NoSubscribers))
      }
      Err(TryReserveError::Full) => {
        *stage = Stage::Waiting(reserve);
        None
      }
    }
  }

  fn wait(wait: &mut Reserve<'a, T, L, Y>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    Pin::new(wait)
      .poll(cx)
      .map(|verdict| verdict.map_err(ReserveTimeoutError::from))
  }

  /// The wait's drop gives back what it took, and leaves its line, passing on a grant that came
  /// after its last poll.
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

/// The future of [`Broadcast::send_until`] and [`Broadcast::route_until`].
#[must_use = "a future does nothing unless polled"]
pub struct SendingUntil<'a, T, L: Lane, Y: Policy<L>, F> {
  door: SendDoor<'a, T, L, Y>,
  /// The item is here before the first poll, and in the wait after it.
  until: Until<T, Sending<'a, T, L, Y>, F>,
}

/// The send with a limit, as the awaited order takes it.
struct SendDoor<'a, T, L: Lane, Y: Policy<L>> {
  broadcast: &'a Broadcast<T, L, Y>,
  /// As [`ReserveDoor`]'s: resolved once by the door.
  index: usize,
  lane: L,
}

/// The item is moved, never pinned; the wait is `Unpin`, and so is the limit.
impl<T, L: Lane, Y: Policy<L>, F: Unpin> Unpin for SendingUntil<'_, T, L, Y, F> {}

impl<T: Clone, L: Lane, Y: Policy<L>, F: Future + Unpin> Future for SendingUntil<'_, T, L, Y, F> {
  type Output = Result<(), SendTimeoutError<T>>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    this.until.poll(&this.door, cx)
  }
}

impl<'a, T: Clone, L: Lane, Y: Policy<L>> Door for SendDoor<'a, T, L, Y> {
  type Start = T;
  type Wait = Sending<'a, T, L, Y>;
  type Output = Result<(), SendTimeoutError<T>>;

  /// The send's first walk. Where a subscriber has no room, the walk's record, holding what it
  /// took, and the item beside it, are the door's wait. The item goes into the walk by need, as a
  /// send's does: the stage reads `Answered` while the walk runs, so a walk that unwinds takes the
  /// item with it, and leaves a door that answers `Pending`.
  fn try_once(&self, stage: &mut Stage<T, Sending<'a, T, L, Y>>) -> Option<Self::Output> {
    let Stage::Start(item) = mem::replace(stage, Stage::Answered) else {
      return None;
    };
    let mut direct = Direct::new(self.broadcast, self.index, self.lane);
    match direct.try_now(Take::Once, &mut Retries::new()) {
      Ok(()) => Some(direct.send(item).map_err(SendTimeoutError::from)),
      Err(TryReserveError::NoSubscribers) => Some(Err(SendTimeoutError::NoSubscribers(item))),
      Err(TryReserveError::Full) => {
        *stage = Stage::Waiting(Sending {
          direct,
          lane: self.lane,
          item: Some(item),
        });
        None
      }
    }
  }

  fn wait(wait: &mut Sending<'a, T, L, Y>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    Pin::new(wait)
      .poll(cx)
      .map(|verdict| verdict.map_err(SendTimeoutError::from))
  }

  /// The item is taken out of the wait, and only then is the wait dropped, which gives back what
  /// it took and leaves its line, passing on a grant that came after its last poll.
  fn give_up(mut wait: Sending<'a, T, L, Y>) -> Poll<Self::Output> {
    let item = wait.take_item();
    drop(wait);
    match item {
      Some(item) => Poll::Ready(Err(SendTimeoutError::Timeout(item))),
      None => Poll::Pending,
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
