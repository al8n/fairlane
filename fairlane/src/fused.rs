//! [`FusedFuture`] for every public future of the crate: once its `poll` has answered `Ready`,
//! `is_terminated` answers `true` and a later poll panics.

use core::future::Future;

use futures_core::future::FusedFuture;

use crate::{
  broadcast::{
    Reserve as BroadcastReserve, ReserveUntil as BroadcastReserveUntil,
    Sending as BroadcastSending, SendingUntil as BroadcastSendingUntil,
  },
  lane::Lane,
  policy::Policy,
  receiver::{Recv, RecvMany, RecvManyUntil, RecvUntil},
  sender::{Reserve, ReserveOwned, ReserveUntil, Sending, SendingUntil, WhenClosed},
};

impl<T, L: Lane, Y: Policy<L>> FusedFuture for Reserve<'_, T, L, Y> {
  #[inline]
  fn is_terminated(&self) -> bool {
    self.answered()
  }
}

impl<T, L: Lane, Y: Policy<L>> FusedFuture for ReserveOwned<T, L, Y> {
  #[inline]
  fn is_terminated(&self) -> bool {
    self.answered()
  }
}

impl<T, L: Lane, Y: Policy<L>> FusedFuture for Sending<'_, T, L, Y> {
  #[inline]
  fn is_terminated(&self) -> bool {
    self.answered()
  }
}

impl<T, L: Lane, Y: Policy<L>, F: Future + Unpin> FusedFuture for ReserveUntil<'_, T, L, Y, F> {
  #[inline]
  fn is_terminated(&self) -> bool {
    self.answered()
  }
}

impl<T, L: Lane, Y: Policy<L>, F: Future + Unpin> FusedFuture for SendingUntil<'_, T, L, Y, F> {
  #[inline]
  fn is_terminated(&self) -> bool {
    self.answered()
  }
}

impl<T, L: Lane, Y: Policy<L>> FusedFuture for WhenClosed<'_, T, L, Y> {
  #[inline]
  fn is_terminated(&self) -> bool {
    self.answered()
  }
}

impl<T, L: Lane, Y: Policy<L>> FusedFuture for Recv<'_, T, L, Y> {
  #[inline]
  fn is_terminated(&self) -> bool {
    self.answered()
  }
}

impl<T, L: Lane, Y: Policy<L>> FusedFuture for RecvMany<'_, T, L, Y> {
  #[inline]
  fn is_terminated(&self) -> bool {
    self.answered()
  }
}

impl<T, L: Lane, Y: Policy<L>, F: Future + Unpin> FusedFuture for RecvUntil<'_, T, L, Y, F> {
  #[inline]
  fn is_terminated(&self) -> bool {
    self.answered()
  }
}

impl<T, L: Lane, Y: Policy<L>, F: Future + Unpin> FusedFuture for RecvManyUntil<'_, T, L, Y, F> {
  #[inline]
  fn is_terminated(&self) -> bool {
    self.answered()
  }
}

impl<T, L: Lane, Y: Policy<L>> FusedFuture for BroadcastReserve<'_, T, L, Y> {
  #[inline]
  fn is_terminated(&self) -> bool {
    self.answered()
  }
}

impl<T: Clone, L: Lane, Y: Policy<L>> FusedFuture for BroadcastSending<'_, T, L, Y> {
  #[inline]
  fn is_terminated(&self) -> bool {
    self.answered()
  }
}

impl<T, L: Lane, Y: Policy<L>, F: Future + Unpin> FusedFuture
  for BroadcastReserveUntil<'_, T, L, Y, F>
{
  #[inline]
  fn is_terminated(&self) -> bool {
    self.answered()
  }
}

impl<T: Clone, L: Lane, Y: Policy<L>, F: Future + Unpin> FusedFuture
  for BroadcastSendingUntil<'_, T, L, Y, F>
{
  #[inline]
  fn is_terminated(&self) -> bool {
    self.answered()
  }
}
