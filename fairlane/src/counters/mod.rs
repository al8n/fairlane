//! Event counters for measuring the channel, behind `--cfg fairlane_counters`.
//!
//! The switch is a build flag, not a Cargo feature, and no release is built with it. Without it,
//! [`hit`] is an empty function that the compiler removes, so a hook costs nothing and the module
//! is private. With it, the module is public and [`hit`] adds one to the count of an event, in a
//! stripe that the calling thread keeps, so the counts of many threads do not share a cache line.
//! A count is exact whatever the threads do; [`totals`] sums the stripes.
//!
//! The switch cannot be combined with `--cfg loom`: a counter is not a model object.
//!
//! The probe in the `fairlane-bench` member prints the counts of each bench shape:
//!
//! ```text
//! RUSTFLAGS="--cfg fairlane_counters" cargo run -p fairlane-bench --example probe --release -- s6
//! ```

#[cfg(all(loom, fairlane_counters))]
compile_error!(
  "`--cfg fairlane_counters` cannot be built with `--cfg loom`: a counter is no model object"
);

#[cfg(fairlane_counters)]
use std::{
  cell::Cell,
  sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed},
};

// One table makes the variants and the names together, so that the two cannot drift apart.
macro_rules! events {
  ($($(#[$doc:meta])* $variant:ident => $name:literal,)+) => {
    /// An event that the channel counts.
    // The blocking driver and the doors' spins are not built on loom, so their events have no
    // hook there.
    #[cfg_attr(loom, allow(dead_code))]
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum Event {
      $($(#[$doc])* $variant,)+
    }

    /// The number of events.
    #[cfg(fairlane_counters)]
    pub const COUNT: usize = [$($name),+].len();

    /// Each event's printed name, in the order of the variants.
    #[cfg(fairlane_counters)]
    pub const NAMES: [&str; COUNT] = [$($name),+];
  };
}

events! {
  /// One call of `Grants::try_take`, or of `Grants::try_take_cached`.
  TakeCalls => "take_calls",
  /// One compare-and-swap in `Grants::try_take`, or in `Grants::try_take_cached`, that lost.
  TakeCasFail => "take_cas_fail",
  /// One load of a lane's `received` by `Grants::try_take`, whose cache of the lane's limit read
  /// full.
  TakeLimitRead => "take_limit_read",
  /// One unit given back with no item: one call of `Grants::give_back`.
  GiveCalls => "give_calls",
  /// One give-back whose own step read `WAITING`, and owes a grant pass. A give-back that read the
  /// flag clear, and found a place in the count after it, runs a pass too, and is not counted here.
  GiveWaiting => "give_waiting",
  /// One grant pass of a lane's reserve line, which took the line's lock.
  PassCalls => "pass_calls",
  /// One compare-and-swap of the ring's tail that lost.
  PushCasFail => "push_cas_fail",
  /// One turn of a push's wait for its cell.
  PushSpin => "push_spin",
  /// One call of `Ring::pop`.
  PopCalls => "pop_calls",
  /// One answer of `None` from the look that `Ring::pop` and `Ring::pop_run` share.
  PopEmpty => "pop_empty",
  /// One compare-and-swap of the ring's head, by `Ring::pop`, that lost.
  PopCasFail => "pop_cas_fail",
  /// One wait of `Ring::pop` or `Ring::pop_run` for a cell that a push has claimed and not yet
  /// published.
  PopSpin => "pop_spin",
  /// One call of `Ring::pop_run`.
  RunCalls => "run_calls",
  /// One run that `Ring::pop_run` claimed: a compare-and-swap of the ring's head that won.
  RunClaims => "run_claims",
  /// One compare-and-swap of the ring's head, by `Ring::pop_run`, that lost.
  RunCasFail => "run_cas_fail",
  /// One acquisition of the lock of a lane's reserve line.
  ReserveLineLock => "reserve_line_lock",
  /// One acquisition of the lock of a lane's arrivals line.
  ArrivalsLineLock => "arrivals_line_lock",
  /// One notify of the arrivals that got past its count and took the lock.
  ArrivalsNotifyLocked => "arrivals_notify_locked",
  /// One blocking send that found its lane full at the door that never waits.
  ParkOnSend => "park_on_send",
  /// One blocking receive that found nothing at the door that never waits.
  ParkOnRecv => "park_on_recv",
  /// One park of the blocking driver, timed or not.
  ThreadPark => "thread_park",
  /// One wake of the blocking driver's waker.
  UnparkerWake => "unparker_wake",
  /// One identity allocated for a receive that sleeps on several lanes: its thread's pool held
  /// none, or its thread's storage was gone. A receive of one lane takes none.
  ReceiveArcAlloc => "receive_arc_alloc",
  /// One acquisition of the choice lock by the take of several lanes.
  ChoiceLock => "choice_lock",
  /// One acquisition of the choice lock by the chain.
  ChainLock => "chain_lock",
  /// One acquisition of the lock of a fan-out's subscribers.
  BroadcastLock => "broadcast_lock",
  /// One read of the policy's stamp at a commit into a stamped ring.
  StampSome => "stamp_some",
  /// One read of the policy's stamp as `now`, by the take of several lanes.
  RecvNowStamp => "recv_now_stamp",
  /// One `Wakes` made: the catch under which a call runs the wakers it lets go. A poll or a drop
  /// that lets no waker go makes none.
  WakesMade => "wakes_made",
  /// One parker made for a wait of the blocking driver: its thread's pool held none, or its
  /// thread's storage was gone.
  ParkerAlloc => "parker_alloc",
  /// One snooze of a blocking door's spin, whose take a reserve in line refused.
  DoorSpin => "door_spin",
  /// One wait of the blocking driver that its flag ended while it spun, before any park.
  FlagWake => "flag_wake",
  /// One snooze of a blocking door whose cache of its lane's limit read full, while the cell of
  /// the pop that frees a share of the lane had not read freed.
  EdgeWait => "edge_wait",
  /// One wait of a blocking door at a full cache that the watched cell ended before its bound,
  /// after any number of snoozes, none included: the door then took with the truth.
  EdgeFreed => "edge_freed",
  /// One taking of either of a broadcast handle's two locks.
  HandleLock => "handle_lock",
  /// One item popped ahead by the take of several lanes.
  LookaheadPop => "lookahead_pop",
}

/// Counts one occurrence of `event`. It does nothing without `--cfg fairlane_counters`.
#[cfg(not(fairlane_counters))]
#[inline(always)]
pub fn hit(_event: Event) {}

/// Counts one occurrence of `event` on the calling thread's stripe.
#[cfg(fairlane_counters)]
#[inline]
pub fn hit(event: Event) {
  let stripe = MINE.with(|mine| {
    let taken = mine.get();
    if taken != UNSET {
      return taken;
    }
    let fresh = NEXT.fetch_add(1, Relaxed) % STRIPES;
    mine.set(fresh);
    fresh
  });
  STRIPE_TABLE[stripe].0[event as usize].fetch_add(1, Relaxed);
}

/// The sum of each event's count over every stripe, in the order of [`NAMES`].
#[cfg(fairlane_counters)]
pub fn totals() -> [u64; COUNT] {
  let mut sums = [0; COUNT];
  for stripe in &STRIPE_TABLE {
    for (sum, count) in sums.iter_mut().zip(&stripe.0) {
      *sum += count.load(Relaxed);
    }
  }
  sums
}

/// Sets every count to zero.
#[cfg(fairlane_counters)]
pub fn reset() {
  for stripe in &STRIPE_TABLE {
    for count in &stripe.0 {
      count.store(0, Relaxed);
    }
  }
}

/// How many stripes there are. A thread takes one at its first hit.
#[cfg(fairlane_counters)]
const STRIPES: usize = 64;

/// The value of a thread's stripe before its first hit.
#[cfg(fairlane_counters)]
const UNSET: usize = usize::MAX;

/// One stripe: a count for each event, on cache lines that no other stripe shares.
#[cfg(fairlane_counters)]
#[repr(align(128))]
struct Stripe([AtomicU64; COUNT]);

#[cfg(fairlane_counters)]
impl Stripe {
  const fn new() -> Self {
    Self([const { AtomicU64::new(0) }; COUNT])
  }
}

#[cfg(fairlane_counters)]
static STRIPE_TABLE: [Stripe; STRIPES] = [const { Stripe::new() }; STRIPES];

/// The stripe that the next new thread takes.
#[cfg(fairlane_counters)]
static NEXT: AtomicUsize = AtomicUsize::new(0);

#[cfg(fairlane_counters)]
std::thread_local! {
  static MINE: Cell<usize> = const { Cell::new(UNSET) };
}

#[cfg(all(test, fairlane_counters))]
mod tests;
