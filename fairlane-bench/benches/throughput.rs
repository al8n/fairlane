//! One lane, against flume, crossbeam-channel, async-channel, kanal and tokio's mpsc, each
//! bounded alike; a lone sender that waits on a full lane against a receiver that is slower than
//! it; owned reserves into a small lane; and short-lived channels. No law asserts a time: these
//! inform a release and gate nothing.

use std::{
  future::Future,
  hint::black_box,
  num::NonZeroUsize,
  pin::pin,
  task::{Context, Poll, Waker},
  thread,
};

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use fairlane::{Quota, Single};

const ITEMS: u64 = 100_000;
const CAPACITY: usize = 1024;

fn capacity() -> NonZeroUsize {
  NonZeroUsize::new(CAPACITY).unwrap()
}

fn runtime() -> tokio::runtime::Runtime {
  tokio::runtime::Builder::new_multi_thread()
    .worker_threads(4)
    .build()
    .unwrap()
}

/// `senders` threads send `ITEMS` in all; `receivers` threads take them until the channel ends.
fn fairlane_blocking(senders: u64, receivers: usize, reserve_first: bool) {
  let (tx, rx) = fairlane::bounded::<u64>(capacity()).unwrap();
  thread::scope(|scope| {
    for _ in 0..senders {
      let tx = tx.clone();
      scope.spawn(move || {
        for item in 0..ITEMS / senders {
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

fn crossbeam_blocking(senders: u64, receivers: usize) {
  let (tx, rx) = crossbeam_channel::bounded::<u64>(CAPACITY);
  thread::scope(|scope| {
    for _ in 0..senders {
      let tx = tx.clone();
      scope.spawn(move || {
        for item in 0..ITEMS / senders {
          tx.send(item).unwrap();
        }
      });
    }
    drop(tx);
    for _ in 0..receivers {
      let rx = rx.clone();
      scope.spawn(move || while rx.recv().is_ok() {});
    }
  });
}

fn flume_blocking(senders: u64, receivers: usize) {
  let (tx, rx) = flume::bounded::<u64>(CAPACITY);
  thread::scope(|scope| {
    for _ in 0..senders {
      let tx = tx.clone();
      scope.spawn(move || {
        for item in 0..ITEMS / senders {
          tx.send(item).unwrap();
        }
      });
    }
    drop(tx);
    for _ in 0..receivers {
      let rx = rx.clone();
      scope.spawn(move || while rx.recv().is_ok() {});
    }
  });
}

fn kanal_blocking(senders: u64, receivers: usize) {
  let (tx, rx) = kanal::bounded::<u64>(CAPACITY);
  thread::scope(|scope| {
    for _ in 0..senders {
      let tx = tx.clone();
      scope.spawn(move || {
        for item in 0..ITEMS / senders {
          tx.send(item).unwrap();
        }
      });
    }
    drop(tx);
    for _ in 0..receivers {
      let rx = rx.clone();
      scope.spawn(move || while rx.recv().is_ok() {});
    }
  });
}

async fn fairlane_awaited(senders: u64, receivers: usize) {
  let (tx, rx) = fairlane::bounded::<u64>(capacity()).unwrap();
  let mut tasks = Vec::new();
  for _ in 0..senders {
    let tx = tx.clone();
    tasks.push(tokio::spawn(async move {
      for item in 0..ITEMS / senders {
        tx.send(Single, item).await.unwrap();
      }
    }));
  }
  drop(tx);
  for _ in 0..receivers {
    let rx = rx.clone();
    tasks.push(tokio::spawn(
      async move { while rx.recv().await.is_ok() {} },
    ));
  }
  drop(rx);
  for task in tasks {
    task.await.unwrap();
  }
}

async fn tokio_awaited(senders: u64) {
  let (tx, mut rx) = tokio::sync::mpsc::channel::<u64>(CAPACITY);
  let mut tasks = Vec::new();
  for _ in 0..senders {
    let tx = tx.clone();
    tasks.push(tokio::spawn(async move {
      for item in 0..ITEMS / senders {
        tx.send(item).await.unwrap();
      }
    }));
  }
  drop(tx);
  tasks.push(tokio::spawn(
    async move { while rx.recv().await.is_some() {} },
  ));
  for task in tasks {
    task.await.unwrap();
  }
}

async fn async_channel_awaited(senders: u64, receivers: usize) {
  let (tx, rx) = async_channel::bounded::<u64>(CAPACITY);
  let mut tasks = Vec::new();
  for _ in 0..senders {
    let tx = tx.clone();
    tasks.push(tokio::spawn(async move {
      for item in 0..ITEMS / senders {
        tx.send(item).await.unwrap();
      }
    }));
  }
  drop(tx);
  for _ in 0..receivers {
    let rx = rx.clone();
    tasks.push(tokio::spawn(
      async move { while rx.recv().await.is_ok() {} },
    ));
  }
  drop(rx);
  for task in tasks {
    task.await.unwrap();
  }
}

async fn flume_awaited(senders: u64, receivers: usize) {
  let (tx, rx) = flume::bounded::<u64>(CAPACITY);
  let mut tasks = Vec::new();
  for _ in 0..senders {
    let tx = tx.clone();
    tasks.push(tokio::spawn(async move {
      for item in 0..ITEMS / senders {
        tx.send_async(item).await.unwrap();
      }
    }));
  }
  drop(tx);
  for _ in 0..receivers {
    let rx = rx.clone();
    tasks.push(tokio::spawn(async move {
      while rx.recv_async().await.is_ok() {}
    }));
  }
  drop(rx);
  for task in tasks {
    task.await.unwrap();
  }
}

async fn kanal_awaited(senders: u64, receivers: usize) {
  let (tx, rx) = kanal::bounded_async::<u64>(CAPACITY);
  let mut tasks = Vec::new();
  for _ in 0..senders {
    let tx = tx.clone();
    tasks.push(tokio::spawn(async move {
      for item in 0..ITEMS / senders {
        tx.send(item).await.unwrap();
      }
    }));
  }
  drop(tx);
  for _ in 0..receivers {
    let rx = rx.clone();
    tasks.push(tokio::spawn(
      async move { while rx.recv().await.is_ok() {} },
    ));
  }
  drop(rx);
  for task in tasks {
    task.await.unwrap();
  }
}

/// An awaited sender task into a blocking receiver thread.
fn fairlane_awaited_into_blocking(runtime: &tokio::runtime::Runtime) {
  let (tx, rx) = fairlane::bounded::<u64>(capacity()).unwrap();
  let receiver = thread::spawn(move || while rx.recv_blocking().is_ok() {});
  runtime.block_on(async move {
    for item in 0..ITEMS {
      tx.send(Single, item).await.unwrap();
    }
  });
  receiver.join().unwrap();
}

/// 1:1, one lane.
fn s1(c: &mut Criterion) {
  let runtime = runtime();
  let mut group = c.benchmark_group("s1_one_to_one");
  group.throughput(Throughput::Elements(ITEMS));
  group.bench_function("fairlane/blocking", |b| {
    b.iter(|| fairlane_blocking(1, 1, false))
  });
  group.bench_function("crossbeam-channel/blocking", |b| {
    b.iter(|| crossbeam_blocking(1, 1))
  });
  group.bench_function("flume/blocking", |b| b.iter(|| flume_blocking(1, 1)));
  group.bench_function("kanal/blocking", |b| b.iter(|| kanal_blocking(1, 1)));
  group.bench_function("fairlane/awaited", |b| {
    b.iter(|| runtime.block_on(fairlane_awaited(1, 1)))
  });
  group.bench_function("tokio-mpsc/awaited", |b| {
    b.iter(|| runtime.block_on(tokio_awaited(1)))
  });
  group.bench_function("async-channel/awaited", |b| {
    b.iter(|| runtime.block_on(async_channel_awaited(1, 1)))
  });
  group.bench_function("flume/awaited", |b| {
    b.iter(|| runtime.block_on(flume_awaited(1, 1)))
  });
  group.bench_function("kanal/awaited", |b| {
    b.iter(|| runtime.block_on(kanal_awaited(1, 1)))
  });
  group.bench_function("fairlane/awaited_into_blocking", |b| {
    b.iter(|| fairlane_awaited_into_blocking(&runtime))
  });
  group.finish();
}

/// N:1, one lane, 4 and 16 senders.
fn s2(c: &mut Criterion) {
  let runtime = runtime();
  let mut group = c.benchmark_group("s2_many_to_one");
  group.throughput(Throughput::Elements(ITEMS));
  for senders in [4, 16] {
    group.bench_with_input(BenchmarkId::new("fairlane", senders), &senders, |b, &n| {
      b.iter(|| fairlane_blocking(n, 1, false))
    });
    group.bench_with_input(
      BenchmarkId::new("crossbeam-channel", senders),
      &senders,
      |b, &n| b.iter(|| crossbeam_blocking(n, 1)),
    );
    group.bench_with_input(BenchmarkId::new("flume", senders), &senders, |b, &n| {
      b.iter(|| flume_blocking(n, 1))
    });
    group.bench_with_input(BenchmarkId::new("kanal", senders), &senders, |b, &n| {
      b.iter(|| kanal_blocking(n, 1))
    });
    group.bench_with_input(
      BenchmarkId::new("tokio-mpsc", senders),
      &senders,
      |b, &n| b.iter(|| runtime.block_on(tokio_awaited(n))),
    );
  }
  group.finish();
}

/// 1:N and N:N, one lane.
fn s3(c: &mut Criterion) {
  let runtime = runtime();
  let mut group = c.benchmark_group("s3_many_receivers");
  group.throughput(Throughput::Elements(ITEMS));
  for (senders, receivers) in [(1, 4), (4, 4), (16, 16)] {
    let shape = format!("{senders}:{receivers}");
    group.bench_with_input(BenchmarkId::new("fairlane", &shape), &(), |b, ()| {
      b.iter(|| fairlane_blocking(senders, receivers, false))
    });
    group.bench_with_input(
      BenchmarkId::new("fairlane/awaited", &shape),
      &(),
      |b, ()| b.iter(|| runtime.block_on(fairlane_awaited(senders, receivers))),
    );
    group.bench_with_input(
      BenchmarkId::new("crossbeam-channel", &shape),
      &(),
      |b, ()| b.iter(|| crossbeam_blocking(senders, receivers)),
    );
    group.bench_with_input(BenchmarkId::new("flume", &shape), &(), |b, ()| {
      b.iter(|| flume_blocking(senders, receivers))
    });
    group.bench_with_input(BenchmarkId::new("kanal", &shape), &(), |b, ()| {
      b.iter(|| kanal_blocking(senders, receivers))
    });
    group.bench_with_input(BenchmarkId::new("async-channel", &shape), &(), |b, ()| {
      b.iter(|| runtime.block_on(async_channel_awaited(senders, receivers)))
    });
  }
  group.finish();
}

/// `reserve` then `send`, against `send`.
fn s7(c: &mut Criterion) {
  let mut group = c.benchmark_group("s7_two_steps");
  group.throughput(Throughput::Elements(ITEMS));
  group.bench_function("send", |b| b.iter(|| fairlane_blocking(1, 1, false)));
  group.bench_function("reserve_then_send", |b| {
    b.iter(|| fairlane_blocking(1, 1, true))
  });
  group.finish();
}

/// The turns of work that the slow receiver does for each item it takes. It is a fixed amount of
/// work, not a time.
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

/// One sender thread sends `items` with `send_blocking` into a lane of `room`; one receiver does
/// `work` for each item it takes.
fn fairlane_slow(items: u64, room: usize) {
  let (tx, rx) = fairlane::bounded::<u64>(NonZeroUsize::new(room).unwrap()).unwrap();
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

fn crossbeam_slow(items: u64, room: usize) {
  let (tx, rx) = crossbeam_channel::bounded::<u64>(room);
  let receiver = thread::spawn(move || {
    while let Ok(item) = rx.recv() {
      black_box(item);
      work();
    }
  });
  for item in 0..items {
    tx.send(item).unwrap();
  }
  drop(tx);
  receiver.join().unwrap();
}

/// A lone sender that waits on a full lane: one sender, and a receiver slower than it, at lane
/// capacities 1024 and 1. At 1, every item is a wake.
fn s12(c: &mut Criterion) {
  let mut group = c.benchmark_group("s12_slow_receiver");
  for (room, items) in [(1024, 100_000), (1, 10_000)] {
    group.throughput(Throughput::Elements(items));
    group.bench_with_input(BenchmarkId::new("fairlane", room), &room, |b, &room| {
      b.iter(|| fairlane_slow(items, room))
    });
    group.bench_with_input(
      BenchmarkId::new("crossbeam-channel", room),
      &room,
      |b, &room| b.iter(|| crossbeam_slow(items, room)),
    );
  }
  group.finish();
}

/// One lane of capacity 8, single-threaded: sends `batch` items through `reserve_owned` and
/// `send`, then drains them with `try_recv_many(batch)`, for `ITEMS` items in all.
fn fairlane_owned_batch_single(batch: usize) {
  let (tx, rx) = fairlane::bounded::<u64>(NonZeroUsize::new(8).unwrap()).unwrap();
  let mut into = Vec::with_capacity(batch);
  let mut cx = Context::from_waker(Waker::noop());
  let rounds = ITEMS / batch as u64;
  for round in 0..rounds {
    let base = round * batch as u64;
    for offset in 0..batch as u64 {
      let fut = pin!(tx.reserve_owned(Single));
      let permit = match fut.poll(&mut cx) {
        Poll::Ready(Ok(permit)) => permit,
        Poll::Ready(Err(_)) => panic!("channel closed"),
        Poll::Pending => panic!("lane of 8 had room"),
      };
      permit.send(black_box(base + offset)).unwrap();
    }
    into.clear();
    let took = rx.try_recv_many(&mut into, Quota::up_to(batch)).unwrap();
    assert_eq!(took, batch);
  }
}

/// One lane of capacity 8, 1:1 on the async runtime: one sender reserves owned permits and sends
/// `ITEMS`; one receiver drains with `try_recv_many(batch)` and falls back to
/// `recv_many(batch).await` when empty.
async fn fairlane_owned_batch_concurrent(batch: usize) {
  let (tx, rx) = fairlane::bounded::<u64>(NonZeroUsize::new(8).unwrap()).unwrap();
  let sender = tokio::spawn(async move {
    for item in 0..ITEMS {
      tx.reserve_owned(Single).await.unwrap().send(item).unwrap();
    }
  });
  let receiver = tokio::spawn(async move {
    let mut into = Vec::with_capacity(batch);
    loop {
      into.clear();
      match rx.try_recv_many(&mut into, Quota::up_to(batch)) {
        Ok(0) => {
          if rx.recv_many(&mut into, Quota::up_to(batch)).await.is_err() {
            break;
          }
        }
        Ok(_) => {}
        Err(_) => break,
      }
    }
  });
  sender.await.unwrap();
  receiver.await.unwrap();
}

/// One lane of capacity 8: `reserve_owned` and `send`, then `try_recv_many` of 1 and of 8.
fn s14(c: &mut Criterion) {
  let runtime = runtime();
  let mut group = c.benchmark_group("s14_owned_reserve_batch");
  group.throughput(Throughput::Elements(ITEMS));
  for batch in [1, 8] {
    group.bench_with_input(
      BenchmarkId::new("single_thread", batch),
      &batch,
      |b, &batch| b.iter(|| fairlane_owned_batch_single(batch)),
    );
    group.bench_with_input(BenchmarkId::new("1:1", batch), &batch, |b, &batch| {
      b.iter(|| runtime.block_on(fairlane_owned_batch_concurrent(batch)))
    });
  }
  group.finish();
}

/// Builds a one-lane channel of `room`, moves one item through it, and drops both halves.
fn fairlane_short_lived(room: usize) {
  let (tx, rx) = fairlane::bounded::<u64>(NonZeroUsize::new(room).unwrap()).unwrap();
  tx.try_send(Single, black_box(0)).unwrap();
  let received = rx.try_recv().unwrap().unwrap();
  black_box(received.into_item());
}

/// Build a one-lane channel of capacity 8 or 128, move one item through it, and drop it.
fn s15(c: &mut Criterion) {
  let mut group = c.benchmark_group("s15_short_lived_channel");
  group.throughput(Throughput::Elements(1));
  for room in [8, 128] {
    group.bench_with_input(BenchmarkId::new("fairlane", room), &room, |b, &room| {
      b.iter(|| fairlane_short_lived(room))
    });
  }
  group.finish();
}

criterion_group!(benches, s1, s2, s3, s7, s12, s14, s15);
criterion_main!(benches);
