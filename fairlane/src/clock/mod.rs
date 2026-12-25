use core::time::Duration;
use std::{sync::OnceLock, time::Instant};

/// A reading of a monotonic clock: nanoseconds since the start that clock counts from.
///
/// Every [`Monotonic`] counts from one start, so the moments of any two of them compare. Any other
/// [`Clock`] has a start of its own, and its moments mean nothing beside another clock's. A policy
/// compares only the moments its own clock gave.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Moment(u64);

impl Moment {
  /// The moment `nanos` nanoseconds after its clock's start.
  #[inline]
  pub const fn from_nanos(nanos: u64) -> Self {
    Self(nanos)
  }

  /// Nanoseconds since its clock's start.
  #[inline]
  pub const fn as_nanos(self) -> u64 {
    self.0
  }

  /// The time from `earlier` to this moment, or zero where `earlier` is the later one.
  #[inline]
  pub const fn saturating_since(self, earlier: Moment) -> Duration {
    Duration::from_nanos(self.0.saturating_sub(earlier.0))
  }
}

/// A source of [`Moment`]s, never going back.
///
/// It is read on whichever thread commits or receives, so it must not depend on that thread.
pub trait Clock: Send + Sync + 'static {
  /// The present moment.
  fn now(&self) -> Moment;
}

/// The start of every [`Monotonic`]. std's lock under loom too: no model reads this clock.
static START: OnceLock<Instant> = OnceLock::new();

/// The machine's monotonic clock. Every value reads the time since one start: the first reading of
/// any `Monotonic` in the process. So moments of any two of them compare.
///
/// # Panics
///
/// Making one reads no clock. Where std has no clock, as on `wasm32-unknown-unknown`,
/// [`now`](Clock::now) panics in `Instant::now`. In a channel whose policy reads this clock, that
/// is at a commit to a lane that takes stamps ([`Policy::stamp`](crate::Policy::stamp)), or at a
/// receive that finds two lanes or more that are not express holding an item.
#[derive(Debug, Clone, Copy, Default)]
pub struct Monotonic(());

impl Monotonic {
  /// The clock. It reads nothing until its first [`now`](Clock::now).
  #[inline]
  pub const fn new() -> Self {
    Self(())
  }
}

impl Clock for Monotonic {
  #[inline]
  fn now(&self) -> Moment {
    let start = *START.get_or_init(Instant::now);
    Moment(saturating_nanos(
      Instant::now().saturating_duration_since(start),
    ))
  }
}

/// Nanoseconds in `duration`, saturating at `u64::MAX` (about 584 years).
#[inline]
pub(crate) fn saturating_nanos(duration: Duration) -> u64 {
  u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

#[cfg(feature = "test-util")]
pub use manual::ManualClock;

#[cfg(feature = "test-util")]
mod manual {
  use core::{
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
  };
  use std::sync::Arc;

  use super::{Clock, Moment, saturating_nanos};

  /// A clock that a test sets. Its clones share one reading, so a test keeps one and hands
  /// another to the policy.
  #[derive(Debug, Clone, Default)]
  pub struct ManualClock {
    nanos: Arc<AtomicU64>,
  }

  impl ManualClock {
    /// A clock that reads `Moment::from_nanos(0)` until it is moved.
    #[inline]
    pub fn new() -> Self {
      Self::default()
    }

    /// Moves the clock on by `by`, saturating.
    pub fn advance(&self, by: Duration) {
      let by = saturating_nanos(by);
      let mut current = self.nanos.load(Ordering::SeqCst);
      while let Err(seen) = self.nanos.compare_exchange_weak(
        current,
        current.saturating_add(by),
        Ordering::SeqCst,
        Ordering::SeqCst,
      ) {
        current = seen;
      }
    }

    /// Sets the clock to `to`. A test that moves it back breaks [`Clock`]'s promise itself.
    #[inline]
    pub fn set(&self, to: Moment) {
      self.nanos.store(to.as_nanos(), Ordering::SeqCst);
    }
  }

  impl Clock for ManualClock {
    #[inline]
    fn now(&self) -> Moment {
      Moment::from_nanos(self.nanos.load(Ordering::SeqCst))
    }
  }
}

#[cfg(test)]
mod tests;
