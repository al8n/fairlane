//! The awaited shape of a door with a limit, written once, as [`park_on_until`] is the blocking
//! shape. The first poll tries the door, then looks at the limit, and only then waits; every later
//! poll waits, then looks at the limit; and a door that has answered panics by its name, and looks
//! at nothing. Each future of a door with a limit holds an [`Until`], and gives it the door's three
//! steps, a [`Door`].
//!
//! [`park_on_until`]: crate::park::park_on_until

use core::{
  future::Future,
  mem,
  pin::Pin,
  task::{Context, Poll},
};

/// Where a door with a limit is: before its first poll, with what its try takes; waiting, in its
/// door's own wait, which may hold what the door's try took, and joins no line until it is polled;
/// or answered, with nothing.
///
/// The wait is the door's own future, untouched, so a door with a limit reaches no line but
/// through it and the `try_` door. Dropping it is the leave that every dropped wait runs.
pub(crate) enum Stage<S, W> {
  /// Not polled yet.
  Start(S),
  /// The door's own wait, made by the first poll's try: it may hold what that try took.
  Waiting(W),
  /// The door has answered: polled again, it panics by its name, and polls no limit.
  Answered,
}

/// Panics with the message every public future uses when polled after it has answered.
#[cold]
pub(crate) fn polled_after_answer(door: &'static str) -> ! {
  panic!("`{door}` was polled after it had answered")
}

/// A door's limit: the caller's future, and whether it has been seen complete.
pub(crate) struct Limit<F> {
  future: F,
  /// Set where a poll of the limit answered, before its output is dropped: an output whose drop
  /// unwinds leaves a limit that no later poll looks at again.
  done: bool,
}

impl<F> Limit<F> {
  fn new(future: F) -> Self {
    Self {
      future,
      done: false,
    }
  }
}

impl<F: Future + Unpin> Limit<F> {
  /// Whether the limit has completed: at this look, or at an earlier one, which this look does not
  /// repeat.
  ///
  /// The limit is polled through a context of its own, made from the caller's waker. The door's
  /// wait registers through the caller's context alone, so a limit that puts another context in
  /// place of its own changes nothing the door registers.
  fn poll_done(&mut self, cx: &Context<'_>) -> bool {
    if self.done {
      return true;
    }
    let mut own = Context::from_waker(cx.waker());
    match Pin::new(&mut self.future).poll(&mut own) {
      Poll::Pending => false,
      Poll::Ready(output) => {
        self.done = true;
        drop(output);
        true
      }
    }
  }
}

/// A door with a limit, as [`Until`] drives it: its `try_` door, its own wait, and its answer
/// where it gives up at its limit.
pub(crate) trait Door {
  /// What the first poll's try takes.
  type Start;
  /// The door's own future, which waits.
  type Wait;
  type Output;

  /// The door's try, once, at the first poll, with the stage at `Start`. It answers, and leaves the
  /// stage `Answered`; or it puts the door's own wait in the stage, not yet polled, and answers
  /// `None`. Where the try unwinds, the stage is as the door left it.
  fn try_once(&self, stage: &mut Stage<Self::Start, Self::Wait>) -> Option<Self::Output>;

  /// Polls the door's own wait.
  fn wait(wait: &mut Self::Wait, cx: &mut Context<'_>) -> Poll<Self::Output>;

  /// The limit was seen complete: the door's answer, with its wait, which leaves its line where it
  /// is dropped here.
  fn give_up(wait: Self::Wait) -> Poll<Self::Output>;
}

/// The state of a future of a door with a limit: its stage, and its limit.
pub(crate) struct Until<S, W, F> {
  stage: Stage<S, W>,
  limit: Limit<F>,
}

impl<S, W, F> Until<S, W, F> {
  pub(crate) fn new(start: S, limit: F) -> Self {
    Self {
      stage: Stage::Start(start),
      limit: Limit::new(limit),
    }
  }

  #[cfg(feature = "futures-core")]
  #[inline]
  pub(crate) fn answered(&self) -> bool {
    matches!(self.stage, Stage::Answered)
  }
}

impl<S, W, F: Future + Unpin> Until<S, W, F> {
  /// Polls the door. The order is this one's alone: a door with a limit looks at its wait before
  /// its limit, and a door that has answered panics by `name`, looking at neither.
  #[inline]
  pub(crate) fn poll<D: Door<Start = S, Wait = W>>(
    &mut self,
    door: &D,
    name: &'static str,
    cx: &mut Context<'_>,
  ) -> Poll<D::Output> {
    match self.stage {
      // The first poll: the `try_` door, then the limit, and only then the wait, which joins its
      // line.
      Stage::Start(_) => {
        if let Some(answer) = door.try_once(&mut self.stage) {
          return Poll::Ready(answer);
        }
        if self.limit.poll_done(cx) {
          return self.give_up::<D>();
        }
        self.wait::<D>(cx)
      }
      // Every later poll: the wait, then the limit.
      Stage::Waiting(_) => {
        let polled = self.wait::<D>(cx);
        if polled.is_pending() && self.limit.poll_done(cx) {
          return self.give_up::<D>();
        }
        polled
      }
      Stage::Answered => polled_after_answer(name),
    }
  }

  /// Polls the door's own wait, which answers for the door where it ends.
  fn wait<D: Door<Start = S, Wait = W>>(&mut self, cx: &mut Context<'_>) -> Poll<D::Output> {
    let Stage::Waiting(wait) = &mut self.stage else {
      return Poll::Pending;
    };
    match D::wait(wait, cx) {
      Poll::Pending => Poll::Pending,
      Poll::Ready(answer) => {
        // `Answered` first, then the finished wait's drop, as where the door gives up: an
        // assignment would drop the wait before it wrote the stage.
        drop(mem::replace(&mut self.stage, Stage::Answered));
        Poll::Ready(answer)
      }
    }
  }

  /// The limit was seen complete: the stage reads `Answered` before the wait is dropped, so a
  /// waker that panics in the wait's leave unwinds out of a door that has answered.
  fn give_up<D: Door<Start = S, Wait = W>>(&mut self) -> Poll<D::Output> {
    match mem::replace(&mut self.stage, Stage::Answered) {
      Stage::Waiting(wait) => D::give_up(wait),
      // Not reached: the door gives up only with its wait in the stage.
      Stage::Start(_) | Stage::Answered => Poll::Pending,
    }
  }
}
