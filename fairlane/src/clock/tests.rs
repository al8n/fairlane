use super::*;

#[test]
fn moment_saturating_since() {
  let early = Moment::from_nanos(5);
  let late = Moment::from_nanos(2_000_000_005);
  assert_eq!(late.saturating_since(early), Duration::from_secs(2));
  assert_eq!(early.saturating_since(late), Duration::ZERO);
  assert_eq!(late.as_nanos(), 2_000_000_005);
  assert!(early < late);
}

#[test]
fn saturating_nanos_caps_at_u64_max() {
  assert_eq!(saturating_nanos(Duration::MAX), u64::MAX);
  assert_eq!(saturating_nanos(Duration::from_nanos(7)), 7);
}

#[test]
fn monotonic_never_goes_back() {
  let clock = Monotonic::new();
  let mut last = clock.now();
  for _ in 0..1000 {
    let now = clock.now();
    assert!(now >= last);
    last = now;
  }
}

#[test]
fn monotonic_is_made_in_a_constant() {
  const CLOCK: Monotonic = Monotonic::new();
  let first = CLOCK.now();
  assert!(CLOCK.now() >= first);
}

/// Two clocks, the second made after the first was read, count from one start: at least the
/// millisecond that `Instant` saw pass between their readings lies between their moments.
#[test]
fn every_monotonic_counts_from_one_start() {
  let first = Monotonic::new().now();
  let mark = Instant::now();
  while mark.elapsed() < Duration::from_millis(1) {
    std::thread::sleep(Duration::from_millis(1));
  }
  let second = Monotonic::new().now();
  assert!(
    second.saturating_since(first) >= Duration::from_millis(1),
    "two clocks count from two starts: {first:?}, then {second:?}"
  );
}

#[cfg(feature = "test-util")]
#[test]
fn manual_clock_moves_only_when_told() {
  let clock = ManualClock::new();
  let shared = clock.clone();
  assert_eq!(clock.now(), Moment::from_nanos(0));
  clock.advance(Duration::from_millis(3));
  assert_eq!(shared.now(), Moment::from_nanos(3_000_000));
  shared.set(Moment::from_nanos(u64::MAX - 1));
  clock.advance(Duration::from_secs(1));
  assert_eq!(clock.now(), Moment::from_nanos(u64::MAX));
}
