//! Runs each bench shape and prints what it cost: time, allocations and, in the measuring build,
//! the channel's event counts.
//!
//! The counts need `--cfg fairlane_counters`; without it the probe prints times, allocations and
//! its own histogram of batch sizes:
//!
//! ```text
//! RUSTFLAGS="--cfg fairlane_counters" cargo run -p fairlane-bench --example probe --release -- s6
//! ```
//!
//! Arguments: `probe [--smoke] [PREFIX]`. With a prefix, only the shapes whose name starts with it
//! run. `--smoke` runs every shape once on a few items, and then checks that the counters are
//! still hooked: where the measuring build's counts of takes and pops on `s1 1:1` read less than
//! the items sent, it exits with status 1.
//!
//! A shape prints one line of tab-separated `name=value` fields: `shape`, `items`, `ns_per_item`,
//! `allocs`; for a batch shape `calls`, `b1`, `b2_7`, `b8_31` and `b32`; and each count that is
//! not zero as `name=count(per_item)`, the raw count first. Counts, not times, are what the probe
//! is for: the counters perturb the timing.

use std::{
  alloc::{GlobalAlloc, Layout, System},
  hint::black_box,
  num::NonZeroUsize,
  process,
  sync::atomic::{AtomicU64, Ordering::Relaxed},
  thread,
  time::Instant,
};

use fairlane::{
  Clock, DEFAULT_MAX_WAIT, Elapsed, FirstOf, Lane, LaneOptions, Moment, Options, PassLimit, Quota,
  Receiver, Sender, Single, Strict,
};

/// The system allocator, counting each request that makes memory.
struct Counting;

/// The requests seen since the probe last reset it.
static ALLOCS: AtomicU64 = AtomicU64::new(0);

// SAFETY: every request is the system allocator's, passed on as it came.
unsafe impl GlobalAlloc for Counting {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    ALLOCS.fetch_add(1, Relaxed);
    // SAFETY: the caller's contract, passed on.
    unsafe { System.alloc(layout) }
  }

  unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
    // SAFETY: the caller's contract, passed on.
    unsafe { System.dealloc(pointer, layout) }
  }

  unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
    ALLOCS.fetch_add(1, Relaxed);
    // SAFETY: the caller's contract, passed on.
    unsafe { System.alloc_zeroed(layout) }
  }

  unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, size: usize) -> *mut u8 {
    ALLOCS.fetch_add(1, Relaxed);
    // SAFETY: the caller's contract, passed on.
    unsafe { System.realloc(pointer, layout, size) }
  }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

const ITEMS: u64 = 100_000;
const ROUNDS: u64 = 10_000;
const CAPACITY: usize = 1024;
/// The items of a shape under `--smoke`, and the rounds of the ping-pong.
const SMOKE_ITEMS: u64 = 2_000;
const SMOKE_ROUNDS: u64 = 200;
/// The turns of work that the slow receiver does for each item: an amount of work, not a time.
const WORK: u32 = 64;

/// The sizes of the batches that `recv_many` took: the bucket of each call.
static BATCHES: [AtomicU64; 5] = [const { AtomicU64::new(0) }; 5];

fn capacity() -> NonZeroUsize {
  NonZeroUsize::new(CAPACITY).unwrap()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Lane)]
enum Two {
  High,
  Low,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Lane)]
enum Three {
  High,
  Mid,
  Low,
}

const THREE: [Three; 3] = [Three::High, Three::Mid, Three::Low];

/// A clock that always reads zero.
#[derive(Debug, Clone, Copy)]
struct ConstClock;

impl Clock for ConstClock {
  fn now(&self) -> Moment {
    Moment::from_nanos(0)
  }
}

#[cfg(fairlane_counters)]
fn counts() -> Vec<(&'static str, u64)> {
  fairlane::counters::NAMES
    .iter()
    .copied()
    .zip(fairlane::counters::totals())
    .collect()
}

#[cfg(not(fairlane_counters))]
fn counts() -> Vec<(&'static str, u64)> {
  Vec::new()
}

#[cfg(fairlane_counters)]
fn reset_counts() {
  fairlane::counters::reset();
}

#[cfg(not(fairlane_counters))]
fn reset_counts() {}

/// What the probe asks of a run: how many items, and how many times to repeat it.
#[derive(Clone, Copy)]
struct Plan {
  smoke: bool,
}

impl Plan {
  fn items(self) -> u64 {
    if self.smoke { SMOKE_ITEMS } else { ITEMS }
  }

  fn rounds(self) -> u64 {
    if self.smoke { SMOKE_ROUNDS } else { ROUNDS }
  }

  /// Repeats of a shape: one under `--smoke`, otherwise `normal`.
  fn reps(self, normal: u32) -> u32 {
    if self.smoke { 1 } else { normal }
  }
}

/// What a measured shape left behind: the items it moved, and its counts.
struct Outcome {
  items: u64,
  counts: Vec<(&'static str, u64)>,
}

/// One shape: a warm-up run, then the counters are reset and `reps` runs are timed together.
/// `batch` says that the shape records the sizes of its batches in `BATCHES`.
fn measure(name: &str, items: u64, reps: u32, batch: bool, run: &dyn Fn()) -> Outcome {
  run();
  reset_counts();
  ALLOCS.store(0, Relaxed);
  for bucket in &BATCHES {
    bucket.store(0, Relaxed);
  }
  let start = Instant::now();
  for _ in 0..reps {
    run();
  }
  let elapsed = start.elapsed();
  let allocs = ALLOCS.load(Relaxed);
  let counts = counts();
  let items = items * u64::from(reps);
  let each = items as f64;

  let mut line = format!(
    "shape={name}\titems={items}\tns_per_item={:.1}\tallocs={allocs}",
    elapsed.as_nanos() as f64 / each
  );
  if batch {
    let [b1, b2_7, b8_31, b32] = [0_usize, 1, 2, 3].map(|bucket| BATCHES[bucket].load(Relaxed));
    let calls = BATCHES[4].load(Relaxed);
    line.push_str(&format!(
      "\tcalls={calls}\tb1={b1}\tb2_7={b2_7}\tb8_31={b8_31}\tb32={b32}"
    ));
  }
  for (event, count) in &counts {
    if *count > 0 {
      line.push_str(&format!("\t{event}={count}({:.4})", *count as f64 / each));
    }
  }
  println!("{line}");
  Outcome { items, counts }
}

/// Adds one `recv_many` call that took `taken` items to the local histogram.
fn tally(local: &mut [u64; 5], taken: usize) {
  let bucket = match taken {
    0 => return,
    1 => 0,
    2..=7 => 1,
    8..=31 => 2,
    _ => 3,
  };
  local[bucket] += 1;
  local[4] += 1;
}

/// Adds a thread's local histogram to the shared one.
fn publish(local: &[u64; 5]) {
  for (bucket, count) in BATCHES.iter().zip(local) {
    bucket.fetch_add(*count, Relaxed);
  }
}

/// `senders` threads send `items` in all; `receivers` threads take them until the channel ends.
fn blocking(items: u64, senders: u64, receivers: usize, reserve_first: bool) {
  let (tx, rx) = fairlane::bounded::<u64>(capacity()).unwrap();
  thread::scope(|scope| {
    for _ in 0..senders {
      let tx = tx.clone();
      scope.spawn(move || {
        for item in 0..items / senders {
          if reserve_first {
            tx.reserve_blocking(Single).unwrap().send(item).unwrap();
          } else {
            tx.send_blocking(Single, item).unwrap();
          }
        }
      });
    }
    drop(tx);
    for _ in 0..receivers {
      let rx = rx.clone();
      scope.spawn(move || while rx.recv_blocking().is_ok() {});
    }
  });
}

/// Two lanes of capacity 1, and `rounds` rounds of an item there and back.
fn ping_pong(rounds: u64) {
  let (ping_tx, ping_rx) = fairlane::bounded::<u64>(NonZeroUsize::MIN).unwrap();
  let (pong_tx, pong_rx) = fairlane::bounded::<u64>(NonZeroUsize::MIN).unwrap();
  let echo = thread::spawn(move || {
    while let Ok(received) = ping_rx.recv_blocking() {
      pong_tx.send_blocking(Single, received.into_item()).unwrap();
    }
  });
  for round in 0..rounds {
    ping_tx.send_blocking(Single, round).unwrap();
    pong_rx.recv_blocking().unwrap();
  }
  drop(ping_tx);
  echo.join().unwrap();
}

/// One sender thread sends `items`; this thread takes them in batches of up to `batch`, or one at
/// a time where `batch` is 1, and counts its batches.
fn batches(items: u64, batch: usize) {
  let (tx, rx) = fairlane::bounded::<u64>(capacity()).unwrap();
  let sender = thread::spawn(move || {
    for item in 0..items {
      tx.send_blocking(Single, item).unwrap();
    }
  });
  if batch == 1 {
    while rx.recv_blocking().is_ok() {}
  } else {
    let mut local = [0; 5];
    let mut into = Vec::with_capacity(batch);
    while let Ok(taken) = rx.recv_many_blocking(&mut into, Quota::up_to(batch)) {
      tally(&mut local, taken.get());
      into.clear();
    }
    publish(&local);
  }
  sender.join().unwrap();
}

fn options<L: Lane>() -> Options<L> {
  Options::from_fn(|_| LaneOptions::new(capacity()))
}

/// `senders` threads send `items` in all, round robin over `lanes`, so that every lane stays
/// saturated; `receivers` threads take them until the channel ends.
fn saturate<L: Lane, Y: fairlane::Policy<L>>(
  (tx, rx): (Sender<u64, L, Y>, Receiver<u64, L, Y>),
  items: u64,
  senders: u64,
  receivers: usize,
  lanes: &[L],
) where
  Sender<u64, L, Y>: Send,
  Receiver<u64, L, Y>: Send,
{
  thread::scope(|scope| {
    for _ in 0..senders {
      let tx = tx.clone();
      scope.spawn(move || {
        for item in 0..items / senders {
          let lane = lanes[(item % lanes.len() as u64) as usize];
          tx.send_blocking(lane, item).unwrap();
        }
      });
    }
    drop(tx);
    for _ in 0..receivers {
      let rx = rx.clone();
      scope.spawn(move || while rx.recv_blocking().is_ok() {});
    }
  });
}

/// Which policy a `s9` shape runs under.
#[derive(Clone, Copy)]
enum Pick {
  Strict,
  PassLimit,
  ConstClock,
  Default,
}

/// Three lanes, every lane saturated, under the policy `pick`.
fn policy_split(items: u64, senders: u64, pick: Pick) {
  match pick {
    Pick::Strict => saturate(
      fairlane::channel_with::<u64, Three, _>(options(), Strict).unwrap(),
      items,
      senders,
      1,
      &THREE,
    ),
    Pick::PassLimit => saturate(
      fairlane::channel_with::<u64, Three, _>(options(), PassLimit::<Three>::default()).unwrap(),
      items,
      senders,
      1,
      &THREE,
    ),
    Pick::ConstClock => {
      let policy = FirstOf::new(
        PassLimit::<Three>::default(),
        Elapsed::<Three, ConstClock>::with_clock(DEFAULT_MAX_WAIT, ConstClock),
      );
      saturate(
        fairlane::channel_with::<u64, Three, _>(options(), policy).unwrap(),
        items,
        senders,
        1,
        &THREE,
      );
    }
    Pick::Default => saturate(
      fairlane::channel::<u64, Three>(options()).unwrap(),
      items,
      senders,
      1,
      &THREE,
    ),
  }
}

/// Two lanes, the first express and the second plain; the senders send to the plain lane alone.
fn express_and_one(items: u64, senders: u64, strict: bool) {
  let options = Options::from_fn(|lane| {
    let options = LaneOptions::new(capacity());
    if lane == Two::High {
      options.with_express(true)
    } else {
      options
    }
  });
  if strict {
    saturate(
      fairlane::channel_with::<u64, Two, _>(options, Strict).unwrap(),
      items,
      senders,
      1,
      &[Two::Low],
    );
  } else {
    saturate(
      fairlane::channel::<u64, Two>(options).unwrap(),
      items,
      senders,
      1,
      &[Two::Low],
    );
  }
}

/// One thread, one lane: fill it with `try_send`, then drain it, one pass of each. The drain takes
/// batches of 32 where `batch` is set, and single items otherwise.
fn fill_then_drain(batch: bool) {
  let (tx, rx) = fairlane::bounded::<u64>(capacity()).unwrap();
  for item in 0..CAPACITY as u64 {
    tx.try_send(Single, item).unwrap();
  }
  if batch {
    let mut local = [0; 5];
    let mut into = Vec::with_capacity(32);
    while let Ok(taken) = rx.try_recv_many(&mut into, Quota::up_to(32)) {
      if taken == 0 {
        break;
      }
      tally(&mut local, taken);
      into.clear();
    }
    publish(&local);
  } else {
    while let Ok(Some(received)) = rx.try_recv() {
      black_box(received.into_item());
    }
  }
}

/// A fixed amount of work, not a time.
fn work() {
  let mut x = 0_u64;
  for _ in 0..WORK {
    x = black_box(
      x.wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407),
    );
  }
  black_box(x);
}

/// One sender; one receiver that does `work` for each item it takes, on a lane of `lane` room.
fn slow_receiver(items: u64, lane: usize) {
  let (tx, rx) = fairlane::bounded::<u64>(NonZeroUsize::new(lane).unwrap()).unwrap();
  let receiver = thread::spawn(move || {
    while let Ok(received) = rx.recv_blocking() {
      black_box(received.into_item());
      work();
    }
  });
  for item in 0..items {
    tx.send_blocking(Single, item).unwrap();
  }
  drop(tx);
  receiver.join().unwrap();
}

/// A fan-out to `subscribers` channels, fed by `producers` threads.
fn fan_out(items: u64, subscribers: usize, producers: u64) {
  let broadcast = fairlane::Broadcast::<u64>::new();
  thread::scope(|scope| {
    for _ in 0..subscribers {
      let (tx, rx) = fairlane::bounded::<u64>(capacity()).unwrap();
      broadcast.subscribe(tx).unwrap();
      scope.spawn(move || while rx.recv_blocking().is_ok() {});
    }
    for _ in 0..producers {
      let broadcast = broadcast.clone();
      scope.spawn(move || {
        for _ in 0..items / producers {
          broadcast.send_blocking(Single, 0).unwrap();
        }
      });
    }
    drop(broadcast);
  });
}

/// A fan-out to four channels, fed by `producers` threads, the first of whose receivers does `work`
/// for each item it takes: a producer waits at that subscriber while it holds room in the others.
fn fan_out_slow_subscriber(items: u64, producers: u64) {
  let broadcast = fairlane::Broadcast::<u64>::new();
  thread::scope(|scope| {
    for subscriber in 0..4 {
      let (tx, rx) = fairlane::bounded::<u64>(capacity()).unwrap();
      broadcast.subscribe(tx).unwrap();
      scope.spawn(move || {
        while let Ok(received) = rx.recv_blocking() {
          black_box(received.into_item());
          if subscriber == 0 {
            work();
          }
        }
      });
    }
    for _ in 0..producers {
      let broadcast = broadcast.clone();
      scope.spawn(move || {
        for _ in 0..items / producers {
          broadcast.send_blocking(Single, 0).unwrap();
        }
      });
    }
    drop(broadcast);
  });
}

/// The smoke check: the takes and the pops of `s1 1:1` are each at least the items it sent, so
/// that a hook lost in a later edit turns the job red. Returns whether it holds.
fn check_hooks(outcome: &Outcome) -> bool {
  if outcome.counts.is_empty() {
    println!("smoke: the counters are off in this build, so the hooks were not checked");
    return true;
  }
  let mut holds = true;
  for event in ["take_calls", "pop_calls"] {
    let seen = outcome
      .counts
      .iter()
      .find_map(|(name, count)| (*name == event).then_some(*count))
      .unwrap_or(0);
    if seen < outcome.items {
      println!(
        "smoke: {event} reads {seen}, less than the {} items sent on s1 1:1",
        outcome.items
      );
      holds = false;
    }
  }
  holds
}

fn main() {
  let mut smoke = false;
  let mut prefix: Option<String> = None;
  for argument in std::env::args().skip(1) {
    if argument == "--smoke" {
      smoke = true;
    } else {
      prefix = Some(argument);
    }
  }
  let want = |name: &str| {
    prefix
      .as_deref()
      .is_none_or(|prefix| name.starts_with(prefix))
  };
  let plan = Plan { smoke };
  let items = plan.items();
  let reps = plan.reps(5);
  let mut s1 = None;

  for (name, senders, receivers) in [
    ("s1 1:1", 1, 1),
    ("s2 4:1", 4, 1),
    ("s2 16:1", 16, 1),
    ("s3 1:4", 1, 4),
    ("s3 4:4", 4, 4),
    ("s3 16:16", 16, 16),
  ] {
    if want(name) {
      let outcome = measure(name, items, reps, false, &|| {
        blocking(items, senders, receivers, false);
      });
      if name == "s1 1:1" {
        s1 = Some(outcome);
      }
    }
  }
  if want("s4 ping-pong") {
    let rounds = plan.rounds();
    measure("s4 ping-pong", rounds, reps, false, &|| ping_pong(rounds));
  }
  for (name, pick) in [
    ("strict", Pick::Strict),
    ("passlimit", Pick::PassLimit),
    ("const-clock", Pick::ConstClock),
    ("default", Pick::Default),
  ] {
    for (shape, senders) in [("4:1", 4), ("1:1", 1)] {
      let name = format!("s9 policy/{name} {shape}");
      if want(&name) {
        measure(&name, items, reps, false, &|| {
          policy_split(items, senders, pick);
        });
      }
    }
  }
  if want("s6 recv_many_32") {
    measure("s6 recv_many_32", items, reps, true, &|| batches(items, 32));
  }
  if want("s6 recv") {
    measure("s6 recv", items, reps, false, &|| batches(items, 1));
  }
  if want("s7 reserve_then_send") {
    measure("s7 reserve_then_send", items, reps, false, &|| {
      blocking(items, 1, 1, true);
    });
  }
  for (name, subscribers, producers) in [
    ("fan 1:1", 1, 1),
    ("fan 1:2", 2, 1),
    ("fan 1:4", 4, 1),
    ("fan 1:8", 8, 1),
    ("fan 1:16", 16, 1),
    ("fan 4:1", 1, 4),
    ("fan 4:4", 4, 4),
    ("fan 4:16", 16, 4),
  ] {
    if want(name) {
      measure(name, items, plan.reps(2), false, &|| {
        fan_out(items, subscribers, producers);
      });
    }
  }
  for (name, producers) in [("fan slow 1:4", 1), ("fan slow 4:4", 4)] {
    if want(name) {
      measure(name, items, plan.reps(2), false, &|| {
        fan_out_slow_subscriber(items, producers);
      });
    }
  }
  for (shape, senders) in [("1:1", 1), ("4:1", 4)] {
    for (name, strict) in [("default", false), ("strict", true)] {
      let name = format!("s10 express-and-one/{name} {shape}");
      if want(&name) {
        measure(&name, items, reps, false, &|| {
          express_and_one(items, senders, strict);
        });
      }
    }
  }
  for (name, batch) in [("recv_many_32", true), ("recv", false)] {
    let name = format!("s11 fill-then-drain/{name}");
    if want(&name) {
      let runs = plan.reps(500);
      measure(&name, CAPACITY as u64, runs, batch, &|| {
        fill_then_drain(batch);
      });
    }
  }
  for lane in [1024, 1] {
    let name = format!("s12 slow-receiver/{lane}");
    if want(&name) {
      let items = if smoke {
        SMOKE_ITEMS
      } else if lane == 1 {
        ITEMS / 10
      } else {
        ITEMS
      };
      measure(&name, items, plan.reps(3), false, &|| {
        slow_receiver(items, lane)
      });
    }
  }

  if smoke {
    match s1 {
      Some(outcome) if !check_hooks(&outcome) => process::exit(1),
      Some(_) => {}
      None => println!("smoke: s1 1:1 did not run, so the hooks were not checked"),
    }
  }
}
