//! Integration tests covering bounded-channel, permit, handle, timeout, stream, sink, and
//! broadcast edge cases through the crate's public doors.

use core::{
  any::Any,
  future::Future,
  num::NonZeroUsize,
  pin::Pin,
  task::{Context, Poll, Waker},
  time::Duration,
};
use std::{
  panic::{AssertUnwindSafe, catch_unwind},
  sync::{
    Arc, Barrier,
    atomic::{AtomicBool, AtomicUsize, Ordering},
  },
  task::Wake,
  thread::{self, Thread},
  time::Instant,
};

use fairlane::{
  Broadcast, Closed, Ended, Received, Receiver, RecvManyError, RecvManyTimeoutError,
  RecvTimeoutError, ReserveTimeoutError, RouteError, SendError, SendTimeoutError, Single,
  TryReserveError, TrySendError, bounded, broadcast,
};

fn cap(n: usize) -> NonZeroUsize {
  NonZeroUsize::new(n).expect("capacity must be nonzero")
}

fn assert_ended<T>(result: Result<T, Ended>) {
  assert!(result.is_err(), "expected Ended");
}

struct CountWake(AtomicUsize);

impl CountWake {
  fn new() -> (Arc<Self>, Waker) {
    let counter = Arc::new(Self(AtomicUsize::new(0)));
    let waker = Waker::from(Arc::clone(&counter));
    (counter, waker)
  }

  fn count(&self) -> usize {
    self.0.load(Ordering::SeqCst)
  }
}

impl Wake for CountWake {
  fn wake(self: Arc<Self>) {
    self.wake_by_ref();
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.0.fetch_add(1, Ordering::SeqCst);
  }
}

struct PanicWake(AtomicBool);

impl PanicWake {
  fn new() -> (Arc<Self>, Waker) {
    let state = Arc::new(Self(AtomicBool::new(false)));
    let waker = Waker::from(Arc::clone(&state));
    (state, waker)
  }
}

impl Wake for PanicWake {
  fn wake(self: Arc<Self>) {
    self.wake_by_ref();
  }

  fn wake_by_ref(self: &Arc<Self>) {
    if self.0.load(Ordering::SeqCst) {
      panic!("waker panicked");
    }
  }
}

fn poll_once<F: Future + Unpin>(future: &mut F, waker: &Waker) -> Poll<F::Output> {
  let mut cx = Context::from_waker(waker);
  Pin::new(future).poll(&mut cx)
}

struct ThreadWake(Thread);

impl Wake for ThreadWake {
  fn wake(self: Arc<Self>) {
    self.0.unpark();
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.0.unpark();
  }
}

fn block_on<F: Future + Unpin>(mut future: F) -> F::Output {
  let waker = Waker::from(Arc::new(ThreadWake(thread::current())));
  let mut cx = Context::from_waker(&waker);
  loop {
    match Pin::new(&mut future).poll(&mut cx) {
      Poll::Ready(value) => return value,
      Poll::Pending => thread::park(),
    }
  }
}

fn wait_until(mut predicate: impl FnMut() -> bool) {
  let deadline = Instant::now() + Duration::from_secs(5);
  while !predicate() {
    assert!(
      Instant::now() < deadline,
      "timed out waiting for precondition"
    );
    thread::yield_now();
  }
}

/// Racing a non-blocking receive on a filled capacity-1 channel against concurrent sender close
/// and receive always observes either the item or `Ended`, never a spurious empty reading.
#[test]
fn try_recv_racing_close_and_recv_never_reads_empty() {
  let rounds = if cfg!(miri) { 32 } else { 400 };
  for round in 0..rounds {
    let (tx, rx) = bounded::<usize>(cap(1)).unwrap();
    tx.try_send(Single, round).unwrap();
    let rx_other = rx.clone();
    let barrier = Barrier::new(2);

    let (a, b) = thread::scope(|scope| {
      let handle = scope.spawn(|| {
        barrier.wait();
        drop(tx);
        rx.try_recv()
      });
      barrier.wait();
      let second = rx_other.try_recv();
      (handle.join().unwrap(), second)
    });

    match (a, b) {
      (Ok(Some(item)), Err(_)) | (Err(_), Ok(Some(item))) => {
        assert_eq!(item.into_item(), round);
      }
      (Ok(None), _) | (_, Ok(None)) => {
        panic!("observed spurious empty on round {round}");
      }
      (Ok(Some(_)), Ok(Some(_))) => {
        panic!("same item delivered twice on round {round}");
      }
      (Err(_), Err(_)) => {
        panic!("queued item lost on round {round}");
      }
    }
  }
}

/// Bounded channels transfer boxed `Receiver` handles across a long chain of fresh channels
/// without losing ownership or deadlocking.
#[test]
fn receiver_handles_transfer_across_a_chain_of_channels() {
  let hops = if cfg!(miri) { 16 } else { 128 };
  let (initial_tx, initial_rx) = bounded::<Box<dyn Any + Send>>(cap(1)).unwrap();

  let result = thread::scope(|scope| {
    let sender = scope.spawn(move || {
      let mut tx = initial_tx;
      for _ in 0..hops {
        let (next_tx, next_rx) = bounded::<Box<dyn Any + Send>>(cap(1)).unwrap();
        tx.send_blocking(Single, Box::new(next_rx)).unwrap();
        tx = next_tx;
      }
      tx.send_blocking(Single, Box::new(42_u64)).unwrap();
    });

    let mut rx = initial_rx;
    for _ in 0..hops {
      let boxed = rx.recv_blocking().unwrap().into_item();
      rx = *boxed
        .downcast::<Receiver<Box<dyn Any + Send>>>()
        .expect("payload must downcast to Receiver");
    }
    let final_val = *rx
      .recv_blocking()
      .unwrap()
      .into_item()
      .downcast::<u64>()
      .expect("final payload must downcast to u64");
    sender.join().unwrap();
    final_val
  });

  assert_eq!(result, 42);
}

/// A bounded channel of large capacity holding zero-sized items fills completely, rejects an
/// extra non-blocking send as full, and drains every item cleanly through the public doors.
#[test]
fn large_capacity_zero_sized_items_fill_and_drain() {
  let total = if cfg!(miri) { 256 } else { 10_000 };
  let (tx, rx) = bounded::<()>(cap(total)).unwrap();

  for _ in 0..total {
    tx.try_send(Single, ()).unwrap();
  }
  assert_eq!(tx.try_send(Single, ()), Err(TrySendError::Full(())));
  assert_eq!(tx.snapshot().queued(Single), total);
  assert_eq!(tx.snapshot().remaining(Single), 0);

  for expected_ordinal in 0..total {
    let received = rx.try_recv().unwrap().expect("expected queued item");
    assert_eq!(received.ordinal(), expected_ordinal as u64);
  }
  assert!(rx.try_recv().unwrap().is_none());
  assert_eq!(rx.snapshot().queued(Single), 0);
  assert_eq!(rx.snapshot().remaining(Single), total);
}

/// Calling `try_send` on a channel that is both full and closed reports `Closed` carrying the
/// item back rather than `Full`, both after explicit `close()` and after dropping the last
/// receiver.
#[test]
fn try_send_on_full_closed_channel_reports_closed() {
  let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
  tx.try_send(Single, 1).unwrap();
  assert_eq!(tx.try_send(Single, 2), Err(TrySendError::Full(2)));
  assert!(tx.close());
  assert_eq!(tx.try_send(Single, 3), Err(TrySendError::Closed(3)));
  assert_eq!(rx.try_recv().unwrap().unwrap().into_item(), 1);
  assert_ended(rx.try_recv());

  let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
  tx.try_send(Single, 10).unwrap();
  assert_eq!(tx.try_send(Single, 11), Err(TrySendError::Full(11)));
  drop(rx);
  assert_eq!(tx.try_send(Single, 12), Err(TrySendError::Closed(12)));
}

/// Dropping the last receiver wakes a sender waiting in `send_blocking` or `send` on a full
/// bounded channel so it returns `SendError` carrying its exact unsent payload.
#[test]
fn dropping_last_receiver_wakes_blocked_send_with_item() {
  let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
  tx.try_send(Single, 0).unwrap();
  let blocked_result = thread::scope(|scope| {
    let sender = scope.spawn(|| tx.send_blocking(Single, 77));
    wait_until(|| tx.snapshot().senders_waiting(Single) == 1);
    drop(rx);
    sender.join().unwrap()
  });
  assert_eq!(blocked_result, Err(SendError(77)));

  let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
  tx.try_send(Single, 0).unwrap();
  let (wake, waker) = CountWake::new();
  let mut sending = tx.send(Single, 88);
  assert!(poll_once(&mut sending, &waker).is_pending());
  drop(rx);
  assert_eq!(wake.count(), 1);
  assert_eq!(
    poll_once(&mut sending, &waker),
    Poll::Ready(Err(SendError(88)))
  );
}

/// Dropping the last receiver wakes multiple concurrently blocked senders waiting on a full
/// bounded channel so every waiter returns `SendError` with its own payload.
#[test]
fn dropping_last_receiver_wakes_all_blocked_senders() {
  let senders = 4_u32;
  let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
  tx.try_send(Single, 0).unwrap();

  let outcomes: Vec<Result<(), SendError<u32>>> = thread::scope(|scope| {
    let handles: Vec<_> = (1..=senders)
      .map(|id| {
        let tx = tx.clone();
        scope.spawn(move || tx.send_blocking(Single, id))
      })
      .collect();
    wait_until(|| tx.snapshot().senders_waiting(Single) == senders as usize);
    drop(rx);
    handles.into_iter().map(|h| h.join().unwrap()).collect()
  });

  for (idx, outcome) in outcomes.into_iter().enumerate() {
    assert_eq!(outcome, Err(SendError((idx + 1) as u32)));
  }
}

/// Cloning a sender after all receivers drop and dropping the original sender keeps the clone
/// closed, and repeated sends consistently return `Closed` carrying each rejected item.
#[test]
fn sender_cloned_after_disconnect_and_repeated_sends_stay_closed() {
  let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
  drop(rx);
  let clone = tx.clone();
  drop(tx);

  assert!(clone.is_closed());
  for item in 0..5_u32 {
    assert_eq!(
      clone.try_send(Single, item),
      Err(TrySendError::Closed(item))
    );
    assert_eq!(clone.send_blocking(Single, item), Err(SendError(item)));
  }
}

/// Cloning a sender and dropping the original while a receiver is parked keeps the channel open,
/// delivers subsequent sends from the clone, and closes cleanly once the receiver drops.
#[test]
fn cloning_sender_and_dropping_original_while_receiver_waits() {
  let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
  let (clone, received) = thread::scope(|scope| {
    let waiter = scope.spawn(move || {
      let item = rx.recv_blocking().unwrap().into_item();
      drop(rx);
      item
    });
    wait_until(|| tx.snapshot().receivers_waiting(Single) == 1);
    let clone = tx.clone();
    drop(tx);
    assert!(!clone.is_closed());
    clone.try_send(Single, 42).unwrap();
    (clone, waiter.join().unwrap())
  });

  assert_eq!(received, 42);
  assert!(clone.is_closed());
  assert_eq!(clone.try_send(Single, 99), Err(TrySendError::Closed(99)));
}

/// Dropping multiple cloned senders simultaneously across threads wakes a parked receiver with
/// `Ended` once the final sender clone drops.
#[test]
fn dropping_cloned_senders_concurrently_wakes_waiting_receiver() {
  let rounds = if cfg!(miri) { 6 } else { 32 };
  for _ in 0..rounds {
    let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
    let clones: Vec<_> = (0..3).map(|_| tx.clone()).collect();
    let barrier = Barrier::new(4);

    let outcome = thread::scope(|scope| {
      let receiver = scope.spawn(move || rx.recv_blocking());
      wait_until(|| tx.snapshot().receivers_waiting(Single) == 1);

      let mut all_senders = clones;
      all_senders.push(tx);
      let droppers: Vec<_> = all_senders
        .into_iter()
        .map(|sender| {
          let barrier = &barrier;
          scope.spawn(move || {
            barrier.wait();
            drop(sender);
          })
        })
        .collect();

      for dropper in droppers {
        dropper.join().unwrap();
      }
      receiver.join().unwrap()
    });

    assert_ended(outcome);
  }
}

/// Re-polling a pending `Reserve` or `Sending` future with a different waker replaces the stored
/// waker so a subsequent room grant wakes only the latest waker and not the earlier one.
#[test]
fn repoll_reserve_and_send_with_new_waker_wakes_only_latest() {
  let (tx, rx) = bounded::<u32>(cap(1)).unwrap();
  tx.try_send(Single, 0).unwrap();

  let (old_count, old_waker) = CountWake::new();
  let (new_count, new_waker) = CountWake::new();
  let mut reserve = tx.reserve(Single);
  assert!(poll_once(&mut reserve, &old_waker).is_pending());
  assert!(poll_once(&mut reserve, &new_waker).is_pending());

  assert_eq!(rx.try_recv().unwrap().unwrap().into_item(), 0);
  assert_eq!(old_count.count(), 0);
  assert_eq!(new_count.count(), 1);
  let Poll::Ready(Ok(permit)) = poll_once(&mut reserve, &new_waker) else {
    panic!("reserve should be granted");
  };
  permit.send(1).unwrap();
  drop(reserve);

  let (old_count, old_waker) = CountWake::new();
  let (new_count, new_waker) = CountWake::new();
  let mut sending = tx.send(Single, 2);
  assert!(poll_once(&mut sending, &old_waker).is_pending());
  assert!(poll_once(&mut sending, &new_waker).is_pending());

  assert_eq!(rx.try_recv().unwrap().unwrap().into_item(), 1);
  assert_eq!(old_count.count(), 0);
  assert_eq!(new_count.count(), 1);
  assert_eq!(poll_once(&mut sending, &new_waker), Poll::Ready(Ok(())));
  drop(sending);
  assert_eq!(rx.try_recv().unwrap().unwrap().into_item(), 2);
}

/// Keeping a polled `Sending` future alive without polling it again does not prevent a second
/// waiting sender from being granted room and committing once enough slots are freed.
#[test]
fn unpolled_waiting_send_does_not_block_later_sender() {
  let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
  tx.try_send(Single, 1).unwrap();
  tx.try_send(Single, 2).unwrap();

  let (first_wake, first_waker) = CountWake::new();
  let (second_wake, second_waker) = CountWake::new();

  let mut first = tx.send(Single, 10);
  let mut second = tx.send(Single, 20);
  assert!(poll_once(&mut first, &first_waker).is_pending());
  assert!(poll_once(&mut second, &second_waker).is_pending());

  // Free both slots: the first grant goes to `first` (kept alive unpolled), the second to `second`.
  assert_eq!(rx.try_recv().unwrap().unwrap().into_item(), 1);
  assert_eq!(rx.try_recv().unwrap().unwrap().into_item(), 2);
  assert_eq!(first_wake.count(), 1);
  assert_eq!(second_wake.count(), 1);

  assert_eq!(poll_once(&mut second, &second_waker), Poll::Ready(Ok(())));
  drop(second);
  assert_eq!(rx.try_recv().unwrap().unwrap().into_item(), 20);

  drop(first);
  let snap = tx.snapshot();
  assert_eq!(snap.queued(Single), 0);
  assert_eq!(snap.reserved(Single), 0);
  assert_eq!(snap.remaining(Single), 2);
}

/// Dropping a pending or notified `Recv` future immediately releases its registered waker rather
/// than retaining it until senders drop.
#[test]
fn dropping_waiting_recv_releases_registered_waker() {
  let (tx, rx) = bounded::<u32>(cap(2)).unwrap();

  let (counter, waker) = CountWake::new();
  {
    let mut recv = rx.recv();
    assert!(poll_once(&mut recv, &waker).is_pending());
    assert!(Arc::strong_count(&counter) >= 3);
    drop(recv);
  }
  drop(waker);
  assert_eq!(
    Arc::strong_count(&counter),
    1,
    "unnotified recv must release waker immediately on drop"
  );

  let (counter2, waker2) = CountWake::new();
  {
    let mut recv = rx.recv();
    assert!(poll_once(&mut recv, &waker2).is_pending());
    tx.try_send(Single, 7).unwrap();
    drop(recv);
  }
  drop(waker2);
  assert_eq!(
    Arc::strong_count(&counter2),
    1,
    "notified recv must release waker immediately on drop"
  );
  assert_eq!(rx.try_recv().unwrap().unwrap().into_item(), 7);
}

/// If waking a waiting receiver inside `Permit::send` panics, the committed item remains queued
/// with consistent room and counts and can still be received afterwards.
#[test]
fn panicking_receiver_waker_in_permit_send_keeps_item_and_counts() {
  let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
  let (armed, panicking_waker) = PanicWake::new();
  let mut waiting = rx.recv();
  assert!(poll_once(&mut waiting, &panicking_waker).is_pending());

  let permit = tx.try_reserve(Single).unwrap();
  armed.0.store(true, Ordering::SeqCst);
  let unwound = catch_unwind(AssertUnwindSafe(move || permit.send(55)));
  armed.0.store(false, Ordering::SeqCst);
  assert!(unwound.is_err(), "waker panic must propagate out of send");

  let snap = tx.snapshot();
  assert_eq!(snap.queued(Single), 1);
  assert_eq!(snap.reserved(Single), 0);
  assert_eq!(snap.remaining(Single), 1);

  drop(waiting);
  assert_eq!(rx.try_recv().unwrap().unwrap().into_item(), 55);
  let snap = tx.snapshot();
  assert_eq!(snap.queued(Single), 0);
  assert_eq!(snap.remaining(Single), 2);
}

/// Many concurrent async receiver loops awaiting items on a small bounded channel drain every
/// sent item and exit cleanly on sender drop without losing any wakeup.
#[test]
fn many_concurrent_async_receivers_drain_without_lost_wakes() {
  let receivers = if cfg!(miri) { 4 } else { 16 };
  let total_items: usize = if cfg!(miri) { 32 } else { 2_000 };
  let (tx, rx) = bounded::<usize>(cap(4)).unwrap();

  let (received_count, received_sum) = thread::scope(|scope| {
    let handles: Vec<_> = (0..receivers)
      .map(|_| {
        let rx = rx.clone();
        scope.spawn(move || {
          let mut count = 0_usize;
          let mut sum = 0_usize;
          while let Ok(received) = block_on(rx.recv()) {
            count += 1;
            sum += received.into_item();
          }
          (count, sum)
        })
      })
      .collect();
    drop(rx);

    for item in 0..total_items {
      block_on(tx.send(Single, item)).unwrap();
    }
    drop(tx);

    handles
      .into_iter()
      .map(|h| h.join().unwrap())
      .fold((0_usize, 0_usize), |(c, s), (dc, ds)| (c + dc, s + ds))
  });

  let expected_sum = total_items * (total_items - 1) / 2;
  assert_eq!(received_count, total_items);
  assert_eq!(received_sum, expected_sum);
}

/// `recv_timeout_blocking` returns queued items immediately, waits at least its timeout before
/// returning `Timeout` when empty, succeeds when an item arrives in time (for finite timeouts and
/// `Duration::MAX`), and returns `Ended` once closed.
#[test]
fn recv_timeout_blocking_immediate_wait_timeout_and_ended() {
  let (tx, rx) = bounded::<u32>(cap(2)).unwrap();

  tx.try_send(Single, 10).unwrap();
  assert_eq!(
    rx.recv_timeout_blocking(Duration::from_secs(5))
      .map(Received::into_item),
    Ok(10)
  );

  let short = Duration::from_millis(20);
  #[cfg(not(miri))]
  let started = Instant::now();
  assert_eq!(
    rx.recv_timeout_blocking(short).map(Received::into_item),
    Err(RecvTimeoutError::Timeout)
  );
  #[cfg(not(miri))]
  assert!(
    started.elapsed() >= short,
    "recv_timeout_blocking returned Timeout early"
  );

  let arrived = thread::scope(|scope| {
    let waiter = scope.spawn(|| {
      rx.recv_timeout_blocking(Duration::from_secs(5))
        .map(Received::into_item)
    });
    wait_until(|| tx.snapshot().receivers_waiting(Single) == 1);
    tx.try_send(Single, 20).unwrap();
    waiter.join().unwrap()
  });
  assert_eq!(arrived, Ok(20));

  let arrived_max = thread::scope(|scope| {
    let waiter = scope.spawn(|| {
      rx.recv_timeout_blocking(Duration::MAX)
        .map(Received::into_item)
    });
    wait_until(|| tx.snapshot().receivers_waiting(Single) == 1);
    tx.try_send(Single, 30).unwrap();
    waiter.join().unwrap()
  });
  assert_eq!(arrived_max, Ok(30));

  drop(tx);
  assert_eq!(
    rx.recv_timeout_blocking(Duration::from_secs(5))
      .map(Received::into_item),
    Err(RecvTimeoutError::Ended)
  );
  assert_eq!(
    rx.recv_timeout_blocking(Duration::MAX)
      .map(Received::into_item),
    Err(RecvTimeoutError::Ended)
  );
}

/// Concurrent threads retrying `send_timeout_blocking` and `recv_timeout_blocking`, as well as
/// multiple staggered senders drained via timed receive retries until disconnect, transfer all
/// items without loss or reordering.
#[test]
fn concurrent_timed_send_and_recv_retries_preserve_fifo() {
  let count = if cfg!(miri) { 16 } else { 200 };
  let (tx, rx) = bounded::<usize>(cap(2)).unwrap();

  let received = thread::scope(|scope| {
    let producer = scope.spawn(move || {
      for item in 0..count {
        let mut pending = item;
        loop {
          match tx.send_timeout_blocking(Single, pending, Duration::from_millis(1)) {
            Ok(()) => break,
            Err(SendTimeoutError::Timeout(back)) => pending = back,
            Err(SendTimeoutError::Closed(_)) => panic!("closed early"),
          }
        }
      }
    });

    let mut got = Vec::with_capacity(count);
    loop {
      match rx.recv_timeout_blocking(Duration::from_millis(1)) {
        Ok(item) => got.push(item.into_item()),
        Err(RecvTimeoutError::Timeout) => {}
        Err(RecvTimeoutError::Ended) => break,
      }
    }
    producer.join().unwrap();
    got
  });

  let expected: Vec<usize> = (0..count).collect();
  assert_eq!(received, expected);

  let producers = 4_usize;
  let per_producer: usize = if cfg!(miri) { 4 } else { 40 };
  let (tx, rx) = bounded::<usize>(cap(3)).unwrap();
  let got = thread::scope(|scope| {
    for p in 0..producers {
      let tx = tx.clone();
      scope.spawn(move || {
        for i in 0..per_producer {
          if i.is_multiple_of(5) {
            thread::yield_now();
          }
          tx.send_blocking(Single, p * per_producer + i).unwrap();
        }
      });
    }
    drop(tx);

    let mut items = Vec::with_capacity(producers * per_producer);
    loop {
      match rx.recv_timeout_blocking(Duration::from_millis(2)) {
        Ok(item) => items.push(item.into_item()),
        Err(RecvTimeoutError::Timeout) => {}
        Err(RecvTimeoutError::Ended) => break,
      }
    }
    items
  });

  let total = producers * per_producer;
  assert_eq!(got.len(), total);
  let sum: usize = got.into_iter().sum();
  assert_eq!(sum, total * (total - 1) / 2);
}

struct TrackedDrop(Arc<AtomicUsize>);

impl Drop for TrackedDrop {
  fn drop(&mut self) {
    self.0.fetch_add(1, Ordering::SeqCst);
  }
}

/// Every item sent and received through the public doors is dropped once on receipt, and every
/// unreceived buffered item (including across ring laps) is dropped once when the channel tears
/// down.
#[test]
fn public_doors_drop_received_and_buffered_items_exactly_once() {
  let drops = Arc::new(AtomicUsize::new(0));
  let (tx, rx) = bounded::<TrackedDrop>(cap(8)).unwrap();

  for round in 0..20 {
    tx.try_send(Single, TrackedDrop(Arc::clone(&drops)))
      .unwrap();
    if round < 14 {
      let received = rx.try_recv().unwrap().unwrap();
      drop(received);
    }
  }
  assert_eq!(drops.load(Ordering::SeqCst), 14);
  drop(rx);
  assert_eq!(drops.load(Ordering::SeqCst), 20);
  drop(tx);
  assert_eq!(drops.load(Ordering::SeqCst), 20);

  let drops2 = Arc::new(AtomicUsize::new(0));
  let (tx, rx) = bounded::<TrackedDrop>(cap(5)).unwrap();
  for _ in 0..5 {
    tx.try_send(Single, TrackedDrop(Arc::clone(&drops2)))
      .unwrap();
  }
  drop(rx.try_recv().unwrap().unwrap());
  drop(rx.try_recv().unwrap().unwrap());
  assert_eq!(drops2.load(Ordering::SeqCst), 2);
  drop(tx);
  assert_eq!(drops2.load(Ordering::SeqCst), 2);
  drop(rx.try_recv().unwrap().unwrap());
  assert_eq!(drops2.load(Ordering::SeqCst), 3);
  drop(rx);
  assert_eq!(drops2.load(Ordering::SeqCst), 5);
}

/// A payload implementing neither `Debug` nor `Clone`.
struct Bare(u32);

/// Bounded `Sender`, `Receiver`, and `WeakSender` implement `Debug` and `Clone` without
/// requiring `Debug` or `Clone` on the item type, and transfer such values cleanly.
#[test]
fn handles_implement_debug_and_clone_without_item_bounds() {
  let (tx, rx) = bounded::<Bare>(cap(2)).unwrap();
  let weak = tx.downgrade();

  assert!(!format!("{tx:?}").is_empty());
  assert!(!format!("{rx:?}").is_empty());
  assert!(!format!("{weak:?}").is_empty());

  let tx_clone = tx.clone();
  let rx_clone = rx.clone();
  let weak_clone = weak.clone();
  assert!(weak_clone.upgrade().is_some());

  assert!(tx_clone.try_send(Single, Bare(11)).is_ok());
  match rx_clone.try_recv() {
    Ok(Some(received)) => assert_eq!(received.into_item().0, 11),
    _ => panic!("expected queued Bare(11)"),
  }
}

fn assert_error_send_sync<E: std::error::Error + Send + Sync>(err: &E) {
  let dyn_err: &dyn std::error::Error = err;
  assert!(!dyn_err.to_string().is_empty());
  assert!(!format!("{err:?}").is_empty());
}

/// Channel and broadcast error types implement `std::error::Error + Send + Sync` without
/// requiring `Debug` on the payload type.
#[test]
fn error_types_implement_error_send_sync_without_item_debug() {
  let (tx, rx) = bounded::<Bare>(cap(1)).unwrap();
  assert!(tx.try_send(Single, Bare(1)).is_ok());

  let Err(full_err) = tx.try_send(Single, Bare(2)) else {
    panic!("expected Full");
  };
  assert_error_send_sync(&full_err);

  let Err(timeout_send) = tx.send_timeout_blocking(Single, Bare(3), Duration::ZERO) else {
    panic!("expected Timeout");
  };
  assert_error_send_sync(&timeout_send);

  let Err(try_res_full) = tx.try_reserve(Single) else {
    panic!("expected Full");
  };
  assert_error_send_sync(&try_res_full);

  let Err(res_timeout) = tx.reserve_timeout_blocking(Single, Duration::ZERO) else {
    panic!("expected Timeout");
  };
  assert_error_send_sync(&res_timeout);

  assert!(rx.try_recv().is_ok());
  let Err(recv_timeout) = rx.recv_timeout_blocking(Duration::ZERO) else {
    panic!("expected Timeout");
  };
  assert_error_send_sync(&recv_timeout);

  let mut batch = Vec::new();
  let Err(recv_many_timeout) = rx.recv_many_timeout_blocking(&mut batch, 2, Duration::ZERO) else {
    panic!("expected Timeout");
  };
  assert_error_send_sync(&recv_many_timeout);

  let Err(empty_quota) = rx.try_recv_many(&mut batch, 0) else {
    panic!("expected EmptyQuota");
  };
  assert_error_send_sync(&empty_quota);

  assert!(tx.close());
  let Err(closed_err): Result<_, Closed> = tx.reserve_blocking(Single) else {
    panic!("expected Closed");
  };
  assert_error_send_sync(&closed_err);

  let Err(send_err) = tx.send_blocking(Single, Bare(4)) else {
    panic!("expected SendError");
  };
  assert_error_send_sync(&send_err);

  let Err(ended_err): Result<_, Ended> = rx.recv_blocking() else {
    panic!("expected Ended");
  };
  assert_error_send_sync(&ended_err);

  assert_error_send_sync(&RouteError::Closed(Bare(5)));
  assert_error_send_sync(&RouteError::WrongLane(Bare(6)));
  assert_error_send_sync(&TryReserveError::Closed);
  assert_error_send_sync(&ReserveTimeoutError::Closed);
  assert_error_send_sync(&RecvTimeoutError::Ended);
  assert_error_send_sync(&RecvManyError::Ended);
  assert_error_send_sync(&RecvManyTimeoutError::Ended);

  let bcast = Broadcast::<Bare>::new();
  let Err(no_sub) = bcast.reserve_blocking(Single) else {
    panic!("expected NoSubscribers");
  };
  assert_error_send_sync(&no_sub);
  assert_error_send_sync(&broadcast::TryReserveError::NoSubscribers);
  assert_error_send_sync(&broadcast::ReserveTimeoutError::Timeout);
  assert_error_send_sync(&broadcast::SendError(Bare(7)));
  assert_error_send_sync(&broadcast::TrySendError::NoSubscribers(Bare(8)));
  assert_error_send_sync(&broadcast::SendTimeoutError::Timeout(Bare(9)));
  assert_error_send_sync(&broadcast::RouteError::WrongLane(Bare(10)));
}

/// Immediately after a send completes, `snapshot().queued()` is non-zero; and dropping the sole
/// sender while concurrently reading `snapshot().queued()` never perturbs the observed count.
#[test]
fn snapshot_queued_is_nonzero_after_send_and_stable_across_close() {
  let rounds = if cfg!(miri) { 8 } else { 64 };
  for _ in 0..rounds {
    let (tx, rx) = bounded::<u32>(cap(4)).unwrap();
    let tx2 = tx.clone();
    let barrier = Barrier::new(2);

    thread::scope(|scope| {
      let s1 = scope.spawn(|| {
        barrier.wait();
        tx.send_blocking(Single, 1).unwrap();
        assert!(rx.snapshot().queued(Single) >= 1);
      });
      let s2 = scope.spawn(|| {
        barrier.wait();
        tx2.send_blocking(Single, 2).unwrap();
        assert!(rx.snapshot().queued(Single) >= 1);
      });
      s1.join().unwrap();
      s2.join().unwrap();
    });
    assert_eq!(rx.snapshot().queued(Single), 2);
  }

  for prefilled in [0_usize, 1, 4, 8] {
    for _ in 0..rounds {
      let (tx, rx) = bounded::<usize>(cap(8)).unwrap();
      for i in 0..prefilled {
        tx.try_send(Single, i).unwrap();
      }
      let barrier = Barrier::new(2);
      thread::scope(|scope| {
        let dropper = scope.spawn(|| {
          barrier.wait();
          drop(tx);
        });
        barrier.wait();
        while !rx.is_closed() {
          assert_eq!(rx.snapshot().queued(Single), prefilled);
        }
        assert_eq!(rx.snapshot().queued(Single), prefilled);
        dropper.join().unwrap();
      });
    }
  }
}

/// Calling `try_recv_many`, `recv_many_blocking`, or `recv_many` with a pre-populated buffer
/// appends new items without disturbing existing elements, avoids reallocating when capacity
/// suffices, and preserves existing elements on `Ended`.
#[test]
fn recv_many_preserves_existing_buffer_and_avoids_reallocation() {
  let (tx, rx) = bounded::<u32>(cap(8)).unwrap();
  tx.try_send(Single, 1).unwrap();
  tx.try_send(Single, 2).unwrap();
  tx.try_send(Single, 3).unwrap();

  let mut buf = Vec::with_capacity(8);
  assert_eq!(rx.try_recv_many(&mut buf, 1), Ok(1));
  let ptr_before = buf.as_ptr();
  let cap_before = buf.capacity();

  assert_eq!(rx.recv_many_blocking(&mut buf, 4), Ok(cap(2)));
  assert_eq!(buf.as_ptr(), ptr_before, "buffer must not reallocate");
  assert_eq!(buf.capacity(), cap_before);
  let values: Vec<u32> = buf.iter().map(|r| *r.item()).collect();
  assert_eq!(values, [1, 2, 3]);

  assert!(tx.close());
  assert_eq!(rx.try_recv_many(&mut buf, 4), Err(RecvManyError::Ended));
  assert_eq!(
    rx.recv_many_blocking(&mut buf, 4),
    Err(RecvManyError::Ended)
  );
  let (_, waker) = CountWake::new();
  let mut future = rx.recv_many(&mut buf, 4);
  assert_eq!(
    poll_once(&mut future, &waker),
    Poll::Ready(Err(RecvManyError::Ended))
  );
  drop(future);

  let preserved: Vec<u32> = buf.into_iter().map(Received::into_item).collect();
  assert_eq!(preserved, [1, 2, 3]);
}

/// Within subscriber buffer capacity, a fast broadcast subscriber advances independently while a
/// slow subscriber stays behind and later drains all earlier items in FIFO order.
#[test]
fn broadcast_fast_subscriber_advances_while_slow_subscriber_drains_in_order() {
  let bcast = Broadcast::<u32>::new();
  let (fast_tx, fast_rx) = bounded::<u32>(cap(4)).unwrap();
  let (slow_tx, slow_rx) = bounded::<u32>(cap(4)).unwrap();
  bcast.subscribe(fast_tx).unwrap();
  bcast.subscribe(slow_tx).unwrap();

  bcast.try_send(Single, 1).unwrap();
  bcast.try_send(Single, 2).unwrap();
  assert_eq!(fast_rx.try_recv().unwrap().unwrap().into_item(), 1);
  assert_eq!(fast_rx.try_recv().unwrap().unwrap().into_item(), 2);

  bcast.try_send(Single, 3).unwrap();
  bcast.try_send(Single, 4).unwrap();
  assert_eq!(fast_rx.try_recv().unwrap().unwrap().into_item(), 3);
  assert_eq!(fast_rx.try_recv().unwrap().unwrap().into_item(), 4);
  assert!(fast_rx.try_recv().unwrap().is_none());

  let slow_items: Vec<u32> = (0..4)
    .map(|_| slow_rx.try_recv().unwrap().unwrap().into_item())
    .collect();
  assert_eq!(slow_items, [1, 2, 3, 4]);
  assert!(slow_rx.try_recv().unwrap().is_none());
}

/// Dropping one of multiple cloned `Broadcast` handles keeps subscriber channels open, while
/// dropping the final `Broadcast` handle closes every subscriber channel whose sole sender was
/// the broadcast, waking parked receivers and letting queued items drain in order before `Ended`.
#[test]
fn dropping_broadcast_clones_keeps_open_until_last_handle_closes_subscribers() {
  let b1 = Broadcast::<u32>::new();
  let b2 = b1.clone();
  let (tx_a, rx_a) = bounded::<u32>(cap(4)).unwrap();
  let (tx_b, rx_b) = bounded::<u32>(cap(4)).unwrap();
  b1.subscribe(tx_a).unwrap();
  b1.subscribe(tx_b).unwrap();

  b1.send_blocking(Single, 10).unwrap();
  drop(b1);
  assert!(!rx_a.is_closed());
  assert!(!rx_b.is_closed());

  b2.send_blocking(Single, 20).unwrap();
  assert_eq!(rx_b.try_recv().unwrap().unwrap().into_item(), 10);
  assert_eq!(rx_b.try_recv().unwrap().unwrap().into_item(), 20);

  let parked_outcome = thread::scope(|scope| {
    let waiter = scope.spawn(|| rx_b.recv_blocking());
    wait_until(|| rx_b.snapshot().receivers_waiting(Single) == 1);
    drop(b2);
    waiter.join().unwrap()
  });
  assert_ended(parked_outcome);

  assert_eq!(rx_a.recv_blocking().unwrap().into_item(), 10);
  assert_eq!(rx_a.recv_blocking().unwrap().into_item(), 20);
  assert_ended(rx_a.recv_blocking());
}

struct FlakyClone {
  value: u32,
  panic_on_clone: bool,
}

impl Clone for FlakyClone {
  fn clone(&self) -> Self {
    if self.panic_on_clone {
      panic!("clone panicked");
    }
    Self {
      value: self.value,
      panic_on_clone: false,
    }
  }
}

/// After an item's `Clone` panics during a `Broadcast` send and rolls back without committing,
/// the broadcast remains usable and delivers subsequent items to every subscriber.
#[test]
fn broadcast_remains_usable_after_clone_panic() {
  let bcast = Broadcast::<FlakyClone>::new();
  let (tx_a, rx_a) = bounded::<FlakyClone>(cap(2)).unwrap();
  let (tx_b, rx_b) = bounded::<FlakyClone>(cap(2)).unwrap();
  bcast.subscribe(tx_a).unwrap();
  bcast.subscribe(tx_b).unwrap();

  let panicked = catch_unwind(AssertUnwindSafe(|| {
    bcast.send_blocking(
      Single,
      FlakyClone {
        value: 1,
        panic_on_clone: true,
      },
    )
  }));
  assert!(panicked.is_err());
  assert_eq!(rx_a.snapshot().queued(Single), 0);
  assert_eq!(rx_b.snapshot().queued(Single), 0);
  assert_eq!(rx_a.snapshot().remaining(Single), 2);
  assert_eq!(rx_b.snapshot().remaining(Single), 2);

  bcast
    .send_blocking(
      Single,
      FlakyClone {
        value: 99,
        panic_on_clone: false,
      },
    )
    .unwrap();
  assert_eq!(rx_a.try_recv().unwrap().unwrap().into_item().value, 99);
  assert_eq!(rx_b.try_recv().unwrap().unwrap().into_item().value, 99);
}

#[cfg(feature = "futures-core")]
mod stream_tests {
  use core::{
    pin::Pin,
    task::{Context, Poll, Waker},
  };
  use std::{
    sync::{
      Arc,
      atomic::{AtomicUsize, Ordering},
    },
    thread,
  };

  use fairlane::{Single, bounded};
  use futures_core::Stream;

  use super::{CountWake, ThreadWake, block_on, cap};

  fn next_stream<S: Stream + Unpin>(stream: &mut S) -> Option<S::Item> {
    let waker = Waker::from(Arc::new(ThreadWake(thread::current())));
    let mut cx = Context::from_waker(&waker);
    loop {
      match Pin::new(&mut *stream).poll_next(&mut cx) {
        Poll::Ready(item) => return item,
        Poll::Pending => thread::park(),
      }
    }
  }

  /// A `RecvStream` parked on an empty channel invokes its registered waker at most once across
  /// multiple consecutive sends while unpolled.
  #[test]
  fn recv_stream_wakes_at_most_once_across_multiple_sends() {
    let (tx, rx) = bounded::<u32>(cap(4)).unwrap();
    let mut stream = rx.into_stream();
    let (wake, waker) = CountWake::new();
    let mut cx = Context::from_waker(&waker);

    assert!(Pin::new(&mut stream).poll_next(&mut cx).is_pending());
    tx.try_send(Single, 1).unwrap();
    tx.try_send(Single, 2).unwrap();
    tx.try_send(Single, 3).unwrap();
    assert_eq!(wake.count(), 1, "parked stream must be woken at most once");

    for expected in 1..=3_u32 {
      let Poll::Ready(Some(received)) = Pin::new(&mut stream).poll_next(&mut cx) else {
        panic!("expected item {expected}");
      };
      assert_eq!(received.into_item(), expected);
    }
  }

  /// Under concurrent MPMC traffic consuming through both `RecvStream` and async `recv`, every
  /// sent item is received exactly once without lost wakes.
  #[test]
  fn concurrent_mpmc_streams_and_receives_deliver_every_item_once() {
    let producers = 4_usize;
    let per_producer = if cfg!(miri) { 12 } else { 500 };
    let (tx, rx) = bounded::<usize>(cap(4)).unwrap();
    let counts: Vec<AtomicUsize> = (0..per_producer).map(|_| AtomicUsize::new(0)).collect();

    thread::scope(|scope| {
      for producer in 0..producers {
        let tx = tx.clone();
        scope.spawn(move || {
          for value in 0..per_producer {
            if producer.is_multiple_of(2) {
              tx.send_blocking(Single, value).unwrap();
            } else {
              block_on(tx.send(Single, value)).unwrap();
            }
          }
        });
      }
      drop(tx);

      for consumer in 0..4_usize {
        let rx = rx.clone();
        let counts = &counts;
        scope.spawn(move || {
          if consumer.is_multiple_of(2) {
            let mut stream = rx.into_stream();
            while let Some(received) = next_stream(&mut stream) {
              counts[received.into_item()].fetch_add(1, Ordering::SeqCst);
            }
          } else {
            while let Ok(received) = block_on(rx.recv()) {
              counts[received.into_item()].fetch_add(1, Ordering::SeqCst);
            }
          }
        });
      }
      drop(rx);
    });

    for (value, counter) in counts.iter().enumerate() {
      assert_eq!(
        counter.load(Ordering::SeqCst),
        producers,
        "item {value} had wrong delivery count"
      );
    }
  }

  /// Forwarding a sequence of items into `Sender::into_sink` while concurrently draining
  /// `Receiver::into_stream` applies backpressure, flushes, and completes cleanly on close.
  #[cfg(feature = "futures-sink")]
  #[test]
  fn forwarding_into_lane_sink_while_draining_recv_stream() {
    use futures_sink::Sink;

    let total = if cfg!(miri) { 32 } else { 500 };
    let (tx, rx) = bounded::<usize>(cap(8)).unwrap();

    let received = thread::scope(|scope| {
      let producer = scope.spawn(move || {
        let mut sink = tx.into_sink(Single);
        let waker = Waker::from(Arc::new(ThreadWake(thread::current())));
        let mut cx = Context::from_waker(&waker);

        for item in 0..total {
          loop {
            match Pin::new(&mut sink).poll_ready(&mut cx) {
              Poll::Ready(Ok(())) => break,
              Poll::Ready(Err(err)) => panic!("sink poll_ready failed: {err}"),
              Poll::Pending => thread::park(),
            }
          }
          Pin::new(&mut sink)
            .start_send(item)
            .expect("start_send after poll_ready must succeed");
        }

        loop {
          match Pin::new(&mut sink).poll_flush(&mut cx) {
            Poll::Ready(Ok(())) => break,
            Poll::Ready(Err(err)) => panic!("sink poll_flush failed: {err}"),
            Poll::Pending => thread::park(),
          }
        }
        loop {
          match Pin::new(&mut sink).poll_close(&mut cx) {
            Poll::Ready(Ok(())) => break,
            Poll::Ready(Err(err)) => panic!("sink poll_close failed: {err}"),
            Poll::Pending => thread::park(),
          }
        }
        assert!(sink.get_ref().is_none());
      });

      let mut stream = rx.into_stream();
      let mut items = Vec::with_capacity(total);
      while let Some(received) = next_stream(&mut stream) {
        items.push(received.into_item());
      }
      producer.join().unwrap();
      items
    });

    let expected: Vec<usize> = (0..total).collect();
    assert_eq!(received, expected);
  }
}
