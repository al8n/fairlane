//! `Sink` for a sender: [`LaneSink`], made by
//! [`Sender::into_sink`](crate::Sender::into_sink), and [`RoutedSink`], made by
//! [`Sender::into_routed_sink`](crate::Sender::into_routed_sink). A [`Broadcast`](crate::Broadcast)
//! has the same two sinks, under [`broadcast`](crate::broadcast).
//!
//! A sink holds two values of its target's own, and nothing rawer: a wait for room, whose drop
//! leaves the line it waits in as a dropped reserve does, and the room it was granted, whose drop
//! gives it back as a dropped permit does. A sink has no `Drop` of its own, and leaves no line and
//! gives back no room by code of its own: whatever its paths do, each value's drop runs once.
//! Beside them it keeps one spare handle on its target, which the next of them takes, so that its
//! items clone no handle.

use core::{
  fmt, mem,
  pin::Pin,
  task::{Context, Poll},
};

use futures_sink::Sink;

use crate::{
  channel::Shared,
  error::{Closed, SendError, TryReserveError},
  lane::{Lane, Single},
  permit::Unit,
  policy::{DefaultPolicy, Policy},
  routed::Routed,
  sender::{OwnedWait, Sender},
  sync::Arc,
};

/// Where a sink reserves room and sends: a channel's sender, or a broadcast. The seam has no leave
/// and no give-back: the wait and the room it grants are values whose drops are those. It names no
/// error of its targets': a target says how it refused through the sink's error it makes.
pub(crate) trait Target {
  type Item;
  type Lane: Lane;
  /// What a wait and a unit hold of their target: for a sender, the `Arc` of the channel's shared
  /// state, which counts as no sender. A grant moves the wait's into its unit, and a commit hands
  /// the unit's back, so that one handle goes round a sink's items and moves no count of the
  /// target's.
  type Handle;
  /// A wait for room in one lane: dropped, it leaves the line it waits in, passing on a grant.
  type Wait;
  /// Room in one lane: dropped, it gives the room back.
  type Unit;
  /// The error of the target's sinks.
  type Error;

  /// The index of `lane`, read once.
  fn resolve(&self, lane: Self::Lane) -> usize;
  /// A fresh handle on the target, for a sink that holds none.
  fn handle(&self) -> Self::Handle;
  /// A wait for room in the lane at `index`, holding `handle`. It joins no line until it is polled.
  fn wait(&self, handle: Self::Handle, index: usize, lane: Self::Lane) -> Self::Wait;
  /// Polls a wait, made of this target: the room once it is granted, which takes the wait's handle,
  /// or the target's refusal.
  fn poll(&self, wait: &mut Self::Wait, cx: &mut Context<'_>) -> Poll<Result<Self::Unit, Refused>>;
  /// Room now, holding `handle`; or why not, with `handle` back. It joins no line: a routed sink's
  /// `start_send`, which cannot wait, takes room so. A take that walks several queues, and finds a
  /// later one full, gives back what it took in the earlier ones, as a failed try does.
  fn try_take(
    &self,
    handle: Self::Handle,
    index: usize,
    lane: Self::Lane,
  ) -> Result<Self::Unit, (Untaken, Self::Handle)>;
  /// Room now, holding `handle`; or why not, with `handle` back: the take a lane sink makes before
  /// a wait, which it makes only where this answers `Full`. It joins no line, and gives nothing
  /// back: where it answers `Full` it has taken nothing. A target whose take walks several queues
  /// answers `Full` at once, and takes room only through its wait.
  fn try_take_before_wait(
    &self,
    handle: Self::Handle,
    index: usize,
    lane: Self::Lane,
  ) -> Result<Self::Unit, (Untaken, Self::Handle)>;
  /// The sink's error where the target refused, with the item where there was one.
  fn refused(item: Option<Self::Item>) -> Self::Error;
  /// The sink's error where a message a routed sink held was refused.
  fn held(item: Self::Item) -> Self::Error;
  /// The sink's error where `start_send` came before `poll_ready` had answered ready.
  fn not_ready(item: Self::Item) -> Self::Error;
  /// The sink's error where `poll_close` has closed the sink, with the item where there was one.
  fn sink_closed(item: Option<Self::Item>) -> Self::Error;
}

/// The commit through room a sink holds: the seam's second half, apart from the first, since a
/// broadcast commits only an item it can copy.
pub(crate) trait Commit: Target {
  /// Commits `item` through `unit`, which the commit owns from then on. The item comes back where
  /// the target refused it. Beside the verdict comes the unit's handle, for the sink's next item;
  /// where the commit unwinds, the handle goes with the unwind.
  fn send(unit: Self::Unit, item: Self::Item) -> (Result<(), Self::Item>, Option<Self::Handle>);
}

/// A target refused room: a channel's lane is closed, or a broadcast has no subscriber.
pub(crate) struct Refused;

/// Why a target answered no room now.
pub(crate) enum Untaken {
  /// The lane has no room now, or an earlier reserve waits for it; or, from a take before a wait,
  /// the target takes room only through its wait.
  Full,
  /// The target refused, as [`Refused`] says.
  Refused,
}

/// Commits `item` through `unit`, as [`Commit::send`] does, and keeps the handle it hands back in
/// `spare`, for the sink's next item. Hands the item back where the target refused it, for the
/// caller to name the error. Where the commit unwinds, the handle goes with the unwind, and the
/// sink's next item takes a fresh one.
fn commit<G: Commit>(
  spare: &mut Option<G::Handle>,
  unit: G::Unit,
  item: G::Item,
) -> Result<(), G::Item> {
  let (sent, handle) = G::send(unit, item);
  *spare = handle;
  sent
}

impl<T, L: Lane, Y: Policy<L>> Target for Sender<T, L, Y> {
  type Item = T;
  type Lane = L;
  type Handle = Arc<Shared<T, L, Y>>;
  type Wait = OwnedWait<T, L, Y>;
  type Unit = Unit<T, L, Y>;
  type Error = SinkError<T>;

  #[inline]
  fn resolve(&self, lane: L) -> usize {
    self.shared().resolve(lane)
  }

  #[inline]
  fn handle(&self) -> Arc<Shared<T, L, Y>> {
    self.shared_arc().clone()
  }

  #[inline]
  fn wait(&self, handle: Arc<Shared<T, L, Y>>, index: usize, lane: L) -> OwnedWait<T, L, Y> {
    OwnedWait::new(handle, index, lane)
  }

  #[inline]
  fn poll(
    &self,
    wait: &mut OwnedWait<T, L, Y>,
    cx: &mut Context<'_>,
  ) -> Poll<Result<Unit<T, L, Y>, Refused>> {
    wait
      .poll(cx)
      .map(|granted| granted.map_err(|Closed(_)| Refused))
  }

  #[inline]
  fn try_take(
    &self,
    handle: Arc<Shared<T, L, Y>>,
    index: usize,
    lane: L,
  ) -> Result<Unit<T, L, Y>, (Untaken, Arc<Shared<T, L, Y>>)> {
    Unit::try_take(handle, index, lane).map_err(|(refused, handle)| {
      let untaken = match refused {
        TryReserveError::Full => Untaken::Full,
        TryReserveError::Closed => Untaken::Refused,
      };
      (untaken, handle)
    })
  }

  /// The channel's own take: one lane's, which answers `Full` having taken nothing.
  #[inline]
  fn try_take_before_wait(
    &self,
    handle: Arc<Shared<T, L, Y>>,
    index: usize,
    lane: L,
  ) -> Result<Unit<T, L, Y>, (Untaken, Arc<Shared<T, L, Y>>)> {
    self.try_take(handle, index, lane)
  }

  /// A channel refuses where the lane is closed.
  #[inline]
  fn refused(item: Option<T>) -> SinkError<T> {
    SinkError::Closed(item)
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

impl<T, L: Lane, Y: Policy<L>> Commit for Sender<T, L, Y> {
  #[inline]
  fn send(unit: Unit<T, L, Y>, item: T) -> (Result<(), T>, Option<Arc<Shared<T, L, Y>>>) {
    let (sent, handle) = unit.send(item);
    (sent.map_err(SendError::into_inner), handle)
  }
}

/// Why a sink took no item, or could not settle one: the error of [`LaneSink`] and [`RoutedSink`].
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub enum SinkError<T> {
  /// The lane is closed: a [`LaneSink`]'s own lane, or the lane of the message a [`RoutedSink`]
  /// was given in `start_send`. The item comes back where there was one.
  Closed(Option<T>),
  /// The sink was closed, by `poll_close`. It is final. The item comes back where there was one.
  SinkClosed(Option<T>),
  /// The message a [`RoutedSink`] held was refused, because its lane is closed: from `poll_ready`,
  /// `poll_flush` or `poll_close`. It carries the message that an earlier `start_send` took. So,
  /// through futures-util's `SinkExt`, a `send(msg)` refused at its flush hands back `msg` itself;
  /// and a `send(msg)` or `feed(msg)` refused at its `poll_ready` hands back an earlier message,
  /// and drops `msg` with its future. It is not final: the sink still sends to its other lanes,
  /// unless `poll_close` answered it, which closes the sink all the same.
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
      Self::Closed(item) | Self::SinkClosed(item) => item,
      Self::Held(item) | Self::NotReady(item) => Some(item),
    }
  }
}

impl<T> fmt::Debug for SinkError<T> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Closed(Some(_)) => f.write_str("Closed(Some(..))"),
      Self::Closed(None) => f.write_str("Closed(None)"),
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
      Self::Closed(_) => f.write_str("the lane is closed"),
      Self::SinkClosed(_) => f.write_str("the sink was closed"),
      Self::Held(_) => f.write_str("the message the sink held was refused"),
      Self::NotReady(_) => f.write_str("the sink was not ready for the item"),
    }
  }
}

impl<T> core::error::Error for SinkError<T> {}

/// What a lane sink holds between two calls: nothing, a wait for room, or the room granted.
enum Held<W, U> {
  Nothing,
  Waiting(W),
  Ready(U),
}

/// A lane sink, written once over its target.
struct LaneCore<G: Target> {
  /// Declared before the handles: a sink has no `Drop` of its own, so its fields drop in order, the
  /// wait or the room first, then the spare handle and the target.
  held: Held<G::Wait, G::Unit>,
  /// The handle that the sink's next wait or unit takes: handed back by its last commit, and kept
  /// where a take is refused. `None` before the first item, after a commit that unwound, and once
  /// `poll_close` has let it go.
  spare: Option<G::Handle>,
  /// `None` once `poll_close` has let it go.
  target: Option<G>,
  /// The lane's index, resolved once.
  index: usize,
  lane: G::Lane,
}

impl<G: Target> LaneCore<G> {
  fn new(target: G, lane: G::Lane) -> Self {
    let index = target.resolve(lane);
    Self {
      held: Held::Nothing,
      spare: None,
      target: Some(target),
      index,
      lane,
    }
  }

  fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), G::Error>> {
    let Some(target) = &self.target else {
      return Poll::Ready(Err(G::sink_closed(None)));
    };
    if let Held::Ready(_) = self.held {
      return Poll::Ready(Ok(()));
    }
    // The wait is out of the state while it is polled, and goes back only on `Pending`: a grant
    // puts the unit in its place, a close leaves nothing, and an unwind drops the wait as a local,
    // so that the sink holds nothing.
    let mut wait = match mem::replace(&mut self.held, Held::Nothing) {
      Held::Waiting(wait) => wait,
      Held::Nothing | Held::Ready(_) => {
        // Room now first, by the take before a wait, with the spare handle. A wait is made only
        // where that take answers `Full`, having taken nothing, as it does where a reserve waits
        // in line: so the sink passes nobody. A target whose take walks several queues takes
        // room only through its wait: such a take, finding a later queue full, would give back
        // what it took in an earlier one, to a reserve in that one's line.
        let handle = self.spare.take().unwrap_or_else(|| target.handle());
        match target.try_take_before_wait(handle, self.index, self.lane) {
          Ok(unit) => {
            self.held = Held::Ready(unit);
            return Poll::Ready(Ok(()));
          }
          Err((Untaken::Refused, handle)) => {
            self.spare = Some(handle);
            return Poll::Ready(Err(G::refused(None)));
          }
          Err((Untaken::Full, handle)) => target.wait(handle, self.index, self.lane),
        }
      }
    };
    match target.poll(&mut wait, cx) {
      Poll::Pending => {
        self.held = Held::Waiting(wait);
        Poll::Pending
      }
      Poll::Ready(Ok(unit)) => {
        self.held = Held::Ready(unit);
        Poll::Ready(Ok(()))
      }
      Poll::Ready(Err(Refused)) => Poll::Ready(Err(G::refused(None))),
    }
  }

  fn poll_close(&mut self) -> Poll<Result<(), G::Error>> {
    // What the sink holds first: room gives itself back, and a wait leaves its line and passes on
    // a grant it was given. Then the spare handle, and the target's: a sender, whose drop closes
    // the channel only where it was the last, or a broadcast, which lets go of its subscribers only
    // with its last. A closed sink keeps no handle on its target alive.
    self.held = Held::Nothing;
    self.spare = None;
    self.target = None;
    Poll::Ready(Ok(()))
  }
}

impl<G: Commit> LaneCore<G> {
  fn start_send(&mut self, item: G::Item) -> Result<(), G::Error> {
    if self.target.is_none() {
      return Err(G::sink_closed(Some(item)));
    }
    // The room is out of the state before the commit runs: from then on it is the commit's, which
    // gives it back itself where it refuses, or where the caller's code unwinds in it.
    match mem::replace(&mut self.held, Held::Nothing) {
      Held::Ready(unit) => {
        commit::<G>(&mut self.spare, unit, item).map_err(|item| G::refused(Some(item)))
      }
      held => {
        self.held = held;
        Err(G::not_ready(item))
      }
    }
  }
}

/// A message a routed sink holds, with its lane's index and its lane, read once.
struct Message<I, N> {
  item: I,
  index: usize,
  lane: N,
}

/// A routed sink, written once over its target.
struct RoutedCore<G: Target> {
  /// The wait for the held message's lane. Declared before the message: dropped, the wait leaves
  /// its line and passes on a grant, and then the message is dropped.
  wait: Option<G::Wait>,
  /// The message whose lane had no room.
  held: Option<Message<G::Item, G::Lane>>,
  /// The handle that the sink's next wait or unit takes, as a lane sink's.
  spare: Option<G::Handle>,
  /// `None` once `poll_close` has let it go.
  target: Option<G>,
}

impl<G: Target> RoutedCore<G> {
  fn new(target: G) -> Self {
    Self {
      wait: None,
      held: None,
      spare: None,
      target: Some(target),
    }
  }
}

impl<G: Commit> RoutedCore<G>
where
  G::Item: Routed<Lane = G::Lane>,
{
  fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), G::Error>> {
    if self.target.is_none() {
      return Poll::Ready(Err(G::sink_closed(None)));
    }
    self.poll_flush(cx)
  }

  fn start_send(&mut self, msg: G::Item) -> Result<(), G::Error> {
    let Some(target) = &self.target else {
      return Err(G::sink_closed(Some(msg)));
    };
    if self.held.is_some() {
      return Err(G::not_ready(msg));
    }
    let lane = <G::Item as Routed>::lane(&msg);
    let index = target.resolve(lane);
    let handle = self.spare.take().unwrap_or_else(|| target.handle());
    match target.try_take(handle, index, lane) {
      Ok(unit) => commit::<G>(&mut self.spare, unit, msg).map_err(|msg| G::refused(Some(msg))),
      Err((Untaken::Full, handle)) => {
        self.spare = Some(handle);
        self.held = Some(Message {
          item: msg,
          index,
          lane,
        });
        Ok(())
      }
      Err((Untaken::Refused, handle)) => {
        self.spare = Some(handle);
        Err(G::refused(Some(msg)))
      }
    }
  }

  fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), G::Error>> {
    let (Some(target), Some(held)) = (&self.target, &self.held) else {
      return Poll::Ready(Ok(()));
    };
    // As a lane sink's: the wait is out of the state while it is polled.
    let mut wait = match self.wait.take() {
      Some(wait) => wait,
      None => {
        let handle = self.spare.take().unwrap_or_else(|| target.handle());
        target.wait(handle, held.index, held.lane)
      }
    };
    let verdict = match target.poll(&mut wait, cx) {
      Poll::Pending => {
        self.wait = Some(wait);
        return Poll::Pending;
      }
      Poll::Ready(verdict) => verdict,
    };
    // Granted or refused: the message is taken out, and committed or handed back, before the poll
    // returns.
    let Some(Message { item, .. }) = self.held.take() else {
      return Poll::Ready(Ok(()));
    };
    let outcome = match verdict {
      Ok(unit) => commit::<G>(&mut self.spare, unit, item),
      Err(Refused) => Err(item),
    };
    Poll::Ready(outcome.map_err(G::held))
  }

  fn poll_close(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), G::Error>> {
    // What the sink holds first: the message is committed, as `poll_flush` commits it. Then the
    // spare handle and the target's, as a lane sink lets go of them.
    let flushed = match self.poll_flush(cx) {
      Poll::Pending => return Poll::Pending,
      Poll::Ready(flushed) => flushed,
    };
    self.spare = None;
    self.target = None;
    Poll::Ready(flushed)
  }
}

/// A sender as a [`Sink`] of items for one lane, made by
/// [`Sender::into_sink`](crate::Sender::into_sink). It is `reserve`, then the permit's `send`.
///
/// `poll_ready` waits for one unit of room in the sink's lane, and holds it; a second `poll_ready`
/// takes no more. `start_send` commits through the unit held, as
/// [`Permit::send`](crate::Permit::send) does: it never waits for capacity, but where its position
/// wraps onto a cell that a receiver has claimed and is still freeing, it spins, then yields its
/// thread, until that receiver runs again. The item is in the channel when it returns, or it comes
/// back in the error. Nothing is buffered, so dropping the sink loses no item, and `poll_flush` is
/// always ready. `start_send` with no unit held is refused by name, [`SinkError::NotReady`].
///
/// A sink that waits and is then granted holds that grant until it is polled again or dropped,
/// as any reserve does. A unit the sink holds, or a grant it was given, is its lane's room: other
/// senders of the lane find it taken until the sink sends through it, is dropped, or lets it go at
/// `poll_close`, which gives a held unit back and passes a grant on. A close of the lane also
/// settles a grant the sink's wait has not collected.
///
/// `poll_close` lets go of what the sink holds, a unit or a place in line, and then of its
/// sender. It does not close the channel: the channel closes where that sender was the last, as
/// always. After it, [`get_ref`](Self::get_ref) answers `None`, `poll_ready` and `start_send`
/// answer [`SinkClosed`](SinkError::SinkClosed), and `poll_flush` and `poll_close` are ready.
///
/// # Cancel safety
///
/// An item given to a `send` or `feed` future (futures-util's `SinkExt`) is that future's until
/// `poll_ready` answers and `start_send` takes it: dropping the future before that, as the loser of
/// a `select!` is dropped, drops the item. What the sink holds stays in it, its place in line or
/// its unit, until it is polled again or dropped. Dropping the sink leaves its line, passing on a
/// grant it was given, or gives its unit back, as a dropped reserve or permit does.
///
/// # Panics
///
/// As [`Permit::send`](crate::Permit::send), in `start_send`: where the policy's `stamp` panics,
/// the unit goes back, once, and the item is dropped by the unwind; the sink then holds nothing.
pub struct LaneSink<T, L: Lane = Single, Y: Policy<L> = DefaultPolicy<L>> {
  core: LaneCore<Sender<T, L, Y>>,
}

impl<T, L: Lane, Y: Policy<L>> LaneSink<T, L, Y> {
  #[inline]
  pub(crate) fn new(sender: Sender<T, L, Y>, lane: L) -> Self {
    Self {
      core: LaneCore::new(sender, lane),
    }
  }

  /// The sender this sink sends through, or `None` once `poll_close` has let it go.
  #[inline]
  pub fn get_ref(&self) -> Option<&Sender<T, L, Y>> {
    self.core.target.as_ref()
  }
}

/// No field is pinned.
impl<T, L: Lane, Y: Policy<L>> Unpin for LaneSink<T, L, Y> {}

impl<T, L: Lane, Y: Policy<L>> Sink<T> for LaneSink<T, L, Y> {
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

/// A sender as a [`Sink`] of routed messages, made by
/// [`Sender::into_routed_sink`](crate::Sender::into_routed_sink). It is `route`, one message at a
/// time.
///
/// `start_send` reads the message's lane once. Where the lane has room it commits there and then,
/// as [`Permit::send`](crate::Permit::send) does: it never waits for capacity, and may spin, then
/// yield, for a cell that a receiver is still freeing. Where the lane has no room, the sink keeps
/// the message, and its next `poll_ready`, `poll_flush` or `poll_close` waits for room in that lane
/// and commits it, or hands it back in [`Held`](SinkError::Held) where the lane has closed. The
/// sink holds one message at most, and reserves in no other lane: a full lane holds back this
/// sink's later messages, and no sender of another lane. A grant its wait was given is that lane's
/// room, as any reserve's grant is: other senders of the lane find it taken until the sink commits
/// the message through it, at its next `poll_ready`, `poll_flush` or `poll_close`, or is dropped,
/// which passes the grant on. A close of the lane also settles a grant the sink's wait has not
/// collected. `start_send` while a message is held is refused by name, [`SinkError::NotReady`].
///
/// `poll_close` commits the message the sink holds, waiting for room as `poll_flush` does, or hands
/// it back in [`Held`](SinkError::Held) where its lane has closed; then it lets go of its
/// sender, all the same. It does not close the channel: the channel closes where that sender was
/// the last, as always. After it, [`get_ref`](Self::get_ref) answers `None`, `poll_ready` and
/// `start_send` answer [`SinkClosed`](SinkError::SinkClosed), and `poll_flush` and `poll_close` are
/// ready.
///
/// # Cancel safety
///
/// A message given to a `send` or `feed` future (futures-util's `SinkExt`) is that future's until
/// `poll_ready` answers and `start_send` takes it: dropping the future before that, as the loser of
/// a `select!` is dropped, drops that message. A message the sink holds already, one that
/// `start_send` found no room for, stays in the sink, with its wait, when such a future or a
/// `flush` future is dropped; dropping the sink drops it, after its wait has left its line and
/// passed on a grant it was given. A message that `start_send` committed is in the channel
/// already.
///
/// # Panics
///
/// Where a message's [`lane`](Routed::lane) panics, the panic unwinds out of `start_send` before
/// any room is taken, and the message goes with it. Otherwise as
/// [`Permit::send`](crate::Permit::send).
pub struct RoutedSink<T, L: Lane = Single, Y: Policy<L> = DefaultPolicy<L>> {
  core: RoutedCore<Sender<T, L, Y>>,
}

impl<T: Routed<Lane = L>, L: Lane, Y: Policy<L>> RoutedSink<T, L, Y> {
  #[inline]
  pub(crate) fn new(sender: Sender<T, L, Y>) -> Self {
    Self {
      core: RoutedCore::new(sender),
    }
  }

  /// The sender this sink sends through, or `None` once `poll_close` has let it go.
  #[inline]
  pub fn get_ref(&self) -> Option<&Sender<T, L, Y>> {
    self.core.target.as_ref()
  }
}

/// No field is pinned.
impl<T, L: Lane, Y: Policy<L>> Unpin for RoutedSink<T, L, Y> {}

impl<T: Routed<Lane = L>, L: Lane, Y: Policy<L>> Sink<T> for RoutedSink<T, L, Y> {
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

pub(crate) mod broadcast;

#[cfg(test)]
mod tests;
