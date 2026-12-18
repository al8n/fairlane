//! The fan-out: one `Broadcast` sending each item to every subscriber, beside tokio's `broadcast`.
//! The two keep different contracts. A fan-out holds its producer until every subscriber has room,
//! and each subscriber is a channel of its own. tokio's is one ring that every receiver reads: its
//! sender never waits, and a receiver that falls a lap behind skips what it missed. So tokio's
//! number is another contract's, and stands beside fairlane's only as that.
//!
//! The throughput counts the items sent, each of which goes to every subscriber. No law asserts a
//! time: these inform a release and gate nothing.

use std::{hint::black_box, num::NonZeroUsize, sync::Arc, thread};

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use fairlane::Single;
use tokio::sync::broadcast::error::RecvError;

const ITEMS: u64 = 100_000;
const CAPACITY: usize = 1024;

/// A send keeps the slots of its first few subscribers, and the wakers of its step, inline: 16
/// subscribers take both past their inline sizes.
const SUBSCRIBERS: [usize; 5] = [1, 2, 4, 8, 16];

const PRODUCERS: [u64; 2] = [1, 4];

fn capacity() -> NonZeroUsize {
  NonZeroUsize::new(CAPACITY).unwrap()
}

/// `producers` threads send `ITEMS` in all through one broadcast to `subscribers` channels, each
/// drained by a thread of its own. The channels end once the last handle of the broadcast, which
/// holds their senders, is dropped.
fn fairlane_fan_out<T: Clone + Send + Sync>(subscribers: usize, producers: u64, item: &T) {
  let broadcast = fairlane::Broadcast::<T>::new();
  thread::scope(|scope| {
    for _ in 0..subscribers {
      let (tx, rx) = fairlane::bounded::<T>(capacity()).unwrap();
      broadcast.subscribe(tx).unwrap();
      scope.spawn(move || while rx.recv_blocking().is_ok() {});
    }
    for _ in 0..producers {
      let broadcast = broadcast.clone();
      scope.spawn(move || {
        for _ in 0..ITEMS / producers {
          broadcast.send_blocking(Single, item.clone()).unwrap();
        }
      });
    }
    drop(broadcast);
  });
}

/// tokio's `broadcast` in the same shape: `producers` threads send `ITEMS` in all, and each of
/// `subscribers` receivers takes them on a thread of its own until every sender is dropped.
fn tokio_fan_out<T: Clone + Send + Sync>(subscribers: usize, producers: u64, item: &T) {
  let (tx, _) = tokio::sync::broadcast::channel::<T>(CAPACITY);
  thread::scope(|scope| {
    for _ in 0..subscribers {
      let mut rx = tx.subscribe();
      // A receiver that lagged goes on from the oldest item the ring still holds.
      scope.spawn(move || while !matches!(rx.blocking_recv(), Err(RecvError::Closed)) {});
    }
    for _ in 0..producers {
      let tx = tx.clone();
      scope.spawn(move || {
        for _ in 0..ITEMS / producers {
          // Every receiver outlives the senders, so a send always finds them.
          assert!(tx.send(item.clone()).is_ok());
        }
      });
    }
    drop(tx);
  });
}

/// `producers` threads send `ITEMS` in all straight into one channel, drained by one thread.
fn fairlane_channel(producers: u64) {
  let (tx, rx) = fairlane::bounded::<u64>(capacity()).unwrap();
  thread::scope(|scope| {
    scope.spawn(move || while rx.recv_blocking().is_ok() {});
    for _ in 0..producers {
      let tx = tx.clone();
      scope.spawn(move || {
        for item in 0..ITEMS / producers {
          tx.send_blocking(Single, item).unwrap();
        }
      });
    }
    drop(tx);
  });
}

/// The turns of work that the slow subscriber's receiver does for each item it takes. It is a fixed
/// amount of work, not a time.
const WORK: u32 = 64;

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

/// `producers` threads send `ITEMS` in all through one broadcast to four channels, each drained by
/// a thread of its own; the first channel's receiver does `work` for each item it takes. A producer
/// then waits at that subscriber while it holds room in the others.
fn fairlane_fan_out_slow(producers: u64) {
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
        for item in 0..ITEMS / producers {
          broadcast.send_blocking(Single, item).unwrap();
        }
      });
    }
    drop(broadcast);
  });
}

/// One and four producers, to 1, 2, 4, 8 and 16 subscribers, with `item` sent each time.
fn fan_out<T: Clone + Send + Sync>(c: &mut Criterion, name: &str, item: &T) {
  let mut group = c.benchmark_group(name);
  group.throughput(Throughput::Elements(ITEMS));
  for producers in PRODUCERS {
    for subscribers in SUBSCRIBERS {
      let shape = format!("{producers}:{subscribers}");
      group.bench_with_input(BenchmarkId::new("fairlane", &shape), &(), |b, ()| {
        b.iter(|| fairlane_fan_out(subscribers, producers, item))
      });
      group.bench_with_input(BenchmarkId::new("tokio-broadcast", &shape), &(), |b, ()| {
        b.iter(|| tokio_fan_out(subscribers, producers, item))
      });
    }
  }
  group.finish();
}

/// The fan-out of a `u64`.
fn fan_out_u64(c: &mut Criterion) {
  fan_out(c, "fan_out_u64", &0_u64);
}

/// The fan-out of an `Arc<[u8]>` of 64 bytes: each subscriber's copy is an increment of one count,
/// and each receiver's drop of its copy a decrement of it.
fn fan_out_arc(c: &mut Criterion) {
  let item: Arc<[u8]> = Arc::from([0_u8; 64]);
  fan_out(c, "fan_out_arc", &item);
}

/// A send that finds room takes the fan-out's lock once, for its snapshot of the subscribers, and
/// four producers contend for it. Four producers through a broadcast of one subscriber, against
/// the same four straight into a channel: the difference is the fan-out's cost, that lock among
/// it.
fn fan_out_snapshot_lock(c: &mut Criterion) {
  let mut group = c.benchmark_group("fan_out_snapshot_lock");
  group.throughput(Throughput::Elements(ITEMS));
  group.bench_function("broadcast", |b| b.iter(|| fairlane_fan_out(1, 4, &0_u64)));
  group.bench_function("channel", |b| b.iter(|| fairlane_channel(4)));
  group.finish();
}

/// One and four producers through a broadcast of four subscribers, one of which is slow: its
/// receiver does a fixed amount of work for each item. A producer waits at that subscriber while it
/// holds room in the others, the fan-out's regime of a slow consumer.
fn fan_out_slow_subscriber(c: &mut Criterion) {
  let mut group = c.benchmark_group("fan_out_slow_subscriber");
  group.throughput(Throughput::Elements(ITEMS));
  for producers in PRODUCERS {
    let shape = format!("{producers}:4");
    group.bench_with_input(BenchmarkId::new("fairlane", &shape), &(), |b, ()| {
      b.iter(|| fairlane_fan_out_slow(producers))
    });
  }
  group.finish();
}

criterion_group!(
  benches,
  fan_out_u64,
  fan_out_arc,
  fan_out_snapshot_lock,
  fan_out_slow_subscriber
);
criterion_main!(benches);
