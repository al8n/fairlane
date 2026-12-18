//! Single-thread runner for instruction counts, allocations and advisory wall-clock timings,
//! adapted from `smear`'s `wall_clock` and `peak_alloc` binaries.
//!
//! # Why one target where `smear` has two
//!
//! `smear` separates its counting-allocator binary from its instruction-count binary so that the
//! allocator's thread-local bookkeeping never enters an instruction count. Here one target (`solo`,
//! `harness = false`) serves every single-thread stage, and that is sound for `fairlane`'s corpus:
//!
//! - Nine of the eleven workloads (`fill_drain`, `reserve_send`, `recv_many`,
//!   `three_lanes_default`, `three_lanes_strict`, `express_and_one`, `broadcast_1_4`,
//!   `awaited_fill_drain` and `handoff_reserve`) allocate nothing inside their measured region, so
//!   the counting allocator's bookkeeping enters none of their instruction counts.
//! - Two workloads allocate inside their region, and run the identical counting allocator on both
//!   sides of every A/B comparison: `handoff_recv`, one allocation for each receive that waits; and
//!   `broadcast_1_8`, for the slots of the subscribers beyond those a commit keeps inline. A build
//!   whose broadcast handle keeps those slots between its sends allocates them once, at its
//!   handle's first commit, which the allocations job's warm-up iteration takes; a build whose
//!   handle keeps none allocates them at every commit. Where both sides allocate alike, both
//!   carry that fixed bookkeeping equally. Where one side allocates fewer times, its instruction
//!   count carries less of it: the allocations job is then the exact reading, and the instruction
//!   counts are read with that said.
//!
//! # Modes
//!
//! - `--list`: prints `<name> <family> <lo> <hi>` for each workload, which `ci/perf/icount.py`
//!   reads.
//! - `--test`: runs each workload once at `lo`, timing nothing, so `cargo bench ... -- --test`
//!   exercises `solo` alongside the four criterion targets.
//! - `--only <name> --size lo|hi --iterations <n>`: runs one workload's measured region `n` times
//!   untimed under callgrind and prints `<name> <lo|hi> <n>` last.
//! - `--mode alloc [--events-json <path>] [--bytes-json <path>]`: runs one unmeasured warm-up
//!   iteration on each channel, then 16 measured iterations, and reports allocation events per
//!   iteration and bytes asked for per iteration in separate tables.
//! - `--mode wall [--rounds <r>] [--json <path>]` (or default `--bench`): calibrates a batch near
//!   20 ms and reports the fastest batch's nanoseconds per iteration.

#[path = "solo/counting.rs"]
mod counting;
#[path = "solo/harness.rs"]
mod harness;
#[path = "solo/workloads.rs"]
mod workloads;

use std::{
  hint::black_box,
  time::{Duration, Instant},
};

use harness::{Reading, Request, Size};
use workloads::{Region, WORKLOADS, Workload};

#[global_allocator]
static ALLOCATOR: counting::Counting = counting::Counting;

/// Measured iterations for the allocation rates, after one unmeasured warm-up iteration.
const ALLOC_ITERS: u64 = 16;

/// Target duration of one timed wall-clock batch.
const BATCH: Duration = Duration::from_millis(20);

/// Ceiling on the calibrated batch iteration count.
const MAX_ITERS: u64 = 100_000;

fn main() {
  let args: Vec<String> = std::env::args().skip(1).collect();
  match harness::request(&args, WORKLOADS) {
    Request::List => harness::list(WORKLOADS),
    Request::Test => smoke(WORKLOADS),
    Request::Count {
      workload,
      size,
      iterations,
    } => count(workload, size, iterations),
    Request::Alloc {
      events_json,
      bytes_json,
    } => alloc(WORKLOADS, events_json, bytes_json),
    Request::Wall { json, rounds } => clock(WORKLOADS, json, rounds),
  }
}

fn smoke(workloads: &[Workload]) {
  for workload in workloads {
    harness::assert_doubling(workload);
    (workload.run)(workload.lo, &mut |body: &mut dyn FnMut()| {
      body();
    });
  }
}

fn count(workload: &Workload, size: Size, iterations: u64) {
  harness::assert_doubling(workload);
  counting::touch();
  (workload.run)(size.of(workload), &mut |body: &mut dyn FnMut()| {
    for _ in 0..iterations {
      body();
    }
  });
  println!("{} {} {iterations}", workload.name, size.as_str());
}

fn alloc(workloads: &[Workload], events_json: Option<String>, bytes_json: Option<String>) {
  counting::touch();
  let mut event_readings = Vec::with_capacity(workloads.len());
  let mut byte_readings = Vec::with_capacity(workloads.len());

  for workload in workloads {
    harness::assert_doubling(workload);
    let (lo_events, lo_bytes) = measure_alloc(workload.run, workload.lo);
    let (hi_events, hi_bytes) = measure_alloc(workload.run, workload.hi);
    event_readings.push(Reading {
      name: workload.name,
      family: workload.family,
      lo_size: workload.lo,
      hi_size: workload.hi,
      lo: lo_events,
      hi: hi_events,
    });
    byte_readings.push(Reading {
      name: workload.name,
      family: workload.family,
      lo_size: workload.lo,
      hi_size: workload.hi,
      lo: lo_bytes,
      hi: hi_bytes,
    });
  }

  harness::print_table("alloc events", "alloc/iter", &event_readings);
  harness::print_table("alloc bytes", "bytes/iter", &byte_readings);

  if let Some(path) = events_json {
    let json = harness::emit_json(
      "alloc_events",
      "alloc/iter",
      ALLOC_ITERS as usize,
      &event_readings,
    );
    std::fs::write(&path, json).unwrap_or_else(|error| panic!("cannot write {path}: {error}"));
    println!("alloc_events: wrote {path}");
  }
  if let Some(path) = bytes_json {
    let json = harness::emit_json(
      "alloc_bytes",
      "bytes/iter",
      ALLOC_ITERS as usize,
      &byte_readings,
    );
    std::fs::write(&path, json).unwrap_or_else(|error| panic!("cannot write {path}: {error}"));
    println!("alloc_bytes: wrote {path}");
  }
}

fn measure_alloc(run: fn(usize, &mut Region<'_>), size: usize) -> (f64, f64) {
  let mut events_rate = 0.0;
  let mut bytes_rate = 0.0;
  run(size, &mut |body: &mut dyn FnMut()| {
    // One unmeasured iteration warms any reusable waiter slot before the 16 measured iterations.
    body();
    let (events, bytes) = counting::measure(|| {
      for _ in 0..ALLOC_ITERS {
        body();
      }
    });
    events_rate = events as f64 / ALLOC_ITERS as f64;
    bytes_rate = bytes as f64 / ALLOC_ITERS as f64;
  });
  (events_rate, bytes_rate)
}

fn clock(workloads: &[Workload], destination: Option<String>, rounds: usize) {
  counting::touch();
  let readings: Vec<Reading> = workloads
    .iter()
    .map(|workload| {
      harness::assert_doubling(workload);
      Reading {
        name: workload.name,
        family: workload.family,
        lo_size: workload.lo,
        hi_size: workload.hi,
        lo: measure_wall(workload.run, workload.lo, rounds),
        hi: measure_wall(workload.run, workload.hi, rounds),
      }
    })
    .collect();

  harness::print_table("wall clock", "ns/iter", &readings);

  if let Some(path) = destination {
    let json = harness::emit_json("wall_clock", "ns/iter", rounds, &readings);
    std::fs::write(&path, json).unwrap_or_else(|error| panic!("cannot write {path}: {error}"));
    println!("wall_clock: wrote {path}");
  }
}

fn measure_wall(run: fn(usize, &mut Region<'_>), size: usize, rounds: usize) -> f64 {
  let mut best = f64::INFINITY;
  run(size, &mut |body: &mut dyn FnMut()| {
    let probe = Instant::now();
    body();
    let single = probe.elapsed().as_nanos().max(1) as u64;
    let iters = (BATCH.as_nanos() as u64 / single).clamp(1, MAX_ITERS);

    for _ in 0..rounds {
      let started = Instant::now();
      for _ in 0..iters {
        body();
      }
      let elapsed = started.elapsed();
      black_box(&elapsed);
      let per_iter = elapsed.as_nanos() as f64 / iters as f64;
      if per_iter < best {
        best = per_iter;
      }
    }
  });
  best
}
