//! `Stream` for a receiver: [`RecvStream`], made by
//! [`Receiver::into_stream`](crate::Receiver::into_stream).

use core::{
  fmt,
  pin::Pin,
  task::{Context, Poll},
};

use futures_core::{FusedStream, Stream};

use crate::{
  lane::{Lane, Single},
  policy::{DefaultPolicy, Policy},
  quota::Quota,
  receiver::{Arrival, Received, Receiver},
};

/// A receiver as a [`Stream`]: [`recv`](Receiver::recv), again and again. Made by
/// [`Receiver::into_stream`].
///
/// Each item is chosen as a `recv` chooses it: every lane admitted, express lanes first, then the
/// policy. An item comes as a [`Received`], with its lane and its ordinal, which
/// `.map(Received::into_item)` drops. Once every lane is closed and empty, the stream answers
/// `None`, and `None` from then on: it is a [`FusedStream`].
///
/// # Polling when woken
///
/// A stream that is woken must be polled promptly, or dropped (the crate's documentation, "Wakers,
/// policies and items"). One left unpolled keeps its notice, and can delay other receives of the
/// same lanes until it is polled or dropped; it loses no item and no unit.
///
/// A stream needs this more than a `recv` does: a `recv` is usually one `await`, and a stream
/// outlives every one of its `next()`. In a `select!` in a loop, the `next()` future that loses the
/// race is dropped and the stream is kept, so a stream that was woken keeps its notice until
/// `next()` is polled again. A loop whose turns are short polls it again at once, and keeps the
/// contract. A branch that waits on other work before the loop comes round does not: give that
/// work to another task, or drop the stream first.
///
/// To drop a stream and keep the channel open, clone its receiver first,
/// `let rx = stream.get_ref().clone();`, then drop the stream, and make a new one with
/// [`into_stream`](Receiver::into_stream) when the task comes back.
///
/// # Cancel safety
///
/// Dropping a `next()` future leaves no line: the stream keeps its place and its notice, so a
/// woken stream must be polled again promptly, or dropped. Dropping the stream leaves its lines,
/// and gives a notice it held again in its lane, as a dropped `recv` does.
///
/// The stream holds its receiver: where it is the last receiver, dropping it closes the channel
/// and drops what is queued, as dropping any last receiver does.
///
/// # Panics
///
/// As [`recv`](Receiver::recv): a waker that panics after the item was taken unwinds out of
/// `poll_next`, and the item is dropped with it.
pub struct RecvStream<T, L: Lane = Single, Y: Policy<L> = DefaultPolicy<L>> {
  receiver: Receiver<T, L, Y>,
  /// One item at a time, of any lane.
  quota: Quota<L>,
  /// The receive's wait: its place in the line of each lane while it is pending.
  wait: Arrival<L>,
  /// Set once every lane is closed and empty, which is final: every poll after answers `None`.
  ended: bool,
}

impl<T, L: Lane, Y: Policy<L>> RecvStream<T, L, Y> {
  #[inline]
  pub(crate) fn new(receiver: Receiver<T, L, Y>) -> Self {
    Self {
      receiver,
      quota: Quota::up_to(1),
      wait: Arrival::new(),
      ended: false,
    }
  }

  /// The receiver this stream receives through: for [`close`](Receiver::close),
  /// [`snapshot`](Receiver::snapshot), [`policy`](Receiver::policy) and the counts, or to clone.
  #[inline]
  pub fn get_ref(&self) -> &Receiver<T, L, Y> {
    &self.receiver
  }
}

/// No field is pinned.
impl<T, L: Lane, Y: Policy<L>> Unpin for RecvStream<T, L, Y> {}

impl<T, L: Lane, Y: Policy<L>> Stream for RecvStream<T, L, Y> {
  type Item = Received<T, L>;

  fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
    let this = self.get_mut();
    if this.ended {
      return Poll::Ready(None);
    }
    let mut slot = None;
    match this
      .wait
      .poll(this.receiver.shared(), &this.quota, cx, &mut slot)
    {
      Poll::Pending => Poll::Pending,
      Poll::Ready(Ok(_)) => match slot {
        Some(received) => Poll::Ready(Some(received)),
        None => Poll::Pending,
      },
      Poll::Ready(Err(_)) => {
        this.ended = true;
        Poll::Ready(None)
      }
    }
  }
}

impl<T, L: Lane, Y: Policy<L>> FusedStream for RecvStream<T, L, Y> {
  #[inline]
  fn is_terminated(&self) -> bool {
    self.ended
  }
}

impl<T, L: Lane, Y: Policy<L>> Drop for RecvStream<T, L, Y> {
  /// A pending stream leaves every line, and gives a notice it held again in its lane, as a
  /// dropped `recv` does. Its receiver goes after.
  #[inline]
  fn drop(&mut self) {
    self.wait.drop_wait(self.receiver.shared());
  }
}

impl<T, L: Lane, Y: Policy<L>> fmt::Debug for RecvStream<T, L, Y> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("RecvStream")
      .field("ended", &self.ended)
      .finish_non_exhaustive()
  }
}

#[cfg(test)]
mod tests;
