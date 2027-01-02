use core::time::Duration;
use std::{sync::OnceLock, time::Instant};

/// A reading of a monotonic clock: nanoseconds since the start that clock counts from.
///
/// Every [`Monotonic`] counts from one start, so the moments of any two of them compare. Any other
/// [`Clock`] has a start of its own, and its moments mean nothing beside another clock's. A policy
/// compares only the moments its own clock gave.
///
/// ```
/// use core::time::Duration;
///
/// use fairlane::Moment;
///
/// let earlier = Moment::from_nanos(1_000_000);
/// let later = Moment::from_nanos(3_500_000);
/// assert_eq!(earlier.as_nanos(), 1_000_000);
/// assert_eq!(later.saturating_since(earlier), Duration::from_micros(2_500));
/// assert_eq!(earlier.saturating_since(later), Duration::ZERO);
/// ```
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
///
/// ```
/// use std::sync::{Arc, atomic::{AtomicU64, Ordering}};
///
/// use fairlane::{Clock, Moment};
///
/// #[derive(Clone)]
/// struct StepClock(Arc<AtomicU64>);
/// impl Clock for StepClock {
///   fn now(&self) -> Moment { Moment::from_nanos(self.0.load(Ordering::Relaxed)) }
/// }
///
/// let clock = StepClock(Arc::new(AtomicU64::new(0)));
/// assert_eq!(clock.now(), Moment::from_nanos(0));
/// clock.0.store(5_000, Ordering::Relaxed);
/// assert_eq!(clock.now(), Moment::from_nanos(5_000));
/// ```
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
///
/// ```
/// use fairlane::{Clock, Monotonic};
///
/// let clock = Monotonic::new();
/// let first = clock.now();
/// let second = clock.now();
/// assert!(second >= first);
/// ```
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
  ///
  /// ```
  /// use core::{num::NonZeroUsize, time::Duration};
  ///
  /// use fairlane::{Clock, Elapsed, LaneOptions, ManualClock, Moment, Options};
  /// # #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
  /// # enum Urgency { Interactive, Batch }
  /// # impl fairlane::Lane for Urgency {
  /// #   type N = typenum::U2;
  /// #   fn index(self) -> usize { self as usize }
  /// #   fn from_index(i: usize) -> Option<Self> { [Self::Interactive, Self::Batch].get(i).copied() }
  /// #   fn as_str(self) -> &'static str { match self { Self::Interactive => "interactive", Self::Batch => "batch" } }
  /// # }
  ///
  /// let clock = ManualClock::new();
  /// let policy = Elapsed::with_clock(Duration::from_secs(1), clock.clone());
  /// let options = Options::from_fn(|_| LaneOptions::new(NonZeroUsize::new(4).unwrap()));
  /// let (tx, rx) = fairlane::channel_with::<&str, Urgency, _>(options, policy)?;
  /// tx.try_send(Urgency::Batch, "old")?;
  /// clock.advance(Duration::from_secs(2));
  /// tx.try_send(Urgency::Interactive, "fresh")?;
  /// assert_eq!(rx.try_recv()?.unwrap().into_item(), "old");
  /// clock.set(Moment::from_nanos(5_000_000_000));
  /// assert_eq!(clock.now(), Moment::from_nanos(5_000_000_000));
  /// # Ok::<(), Box<dyn core::error::Error>>(())
  /// ```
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
