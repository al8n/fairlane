//! Laws of fairlane's futures in `tokio::select!`. The future that loses a race is dropped, and
//! loses no unit and no notice: a receive gives its notice again, a reserve passes its grant on,
//! and a broadcast's reserve or send gives back every unit it holds, a send dropping its item once.
//!
//! Each `select!` sits in an `async` block that the test polls by hand, with no runtime, and
//! `biased;` fixes the order of its branches.

use std::{
  future::Future,
  num::NonZeroUsize,
  pin::Pin,
  sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
  },
  task::{Context, Poll, Wake, Waker},
};

use fairlane::Single;

/// A waker that counts its wakes.
#[derive(Default)]
struct Count(AtomicUsize);

impl Wake for Count {
  fn wake(self: Arc<Self>) {
    self.0.fetch_add(1, Ordering::SeqCst);
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.0.fetch_add(1, Ordering::SeqCst);
  }
}

impl Count {
  /// A fresh count, and its waker.
  fn new() -> (Arc<Self>, Waker) {
    let count = Arc::new(Self::default());
    let waker = Waker::from(count.clone());
    (count, waker)
  }

  /// Whether the waker was woken since the last call.
  fn take(&self) -> bool {
    self.0.swap(0, Ordering::SeqCst) > 0
  }
}

/// Polls `future` once, with `waker`.
fn poll<F: Future + ?Sized>(future: Pin<&mut F>, waker: &Waker) -> Poll<F::Output> {
  future.poll(&mut Context::from_waker(waker))
}

fn cap(n: usize) -> NonZeroUsize {
  NonZeroUsize::new(n).unwrap()
}

/// SL-1: two receives race. A `select!` waits on X and on Y, and a receive C waits behind it on Y.
/// One item is committed to each channel, so the `select!`'s receive on Y holds Y's notice. X's
/// receive wins, and Y's is dropped holding that notice: it is given again, C is woken and takes
/// Y's item, and each item is received once.
#[test]
fn a_receive_that_loses_a_select_gives_its_notice_again() {
  let (x_tx, x_rx) = fairlane::bounded::<u32>(cap(2)).unwrap();
  let (y_tx, y_rx) = fairlane::bounded::<u32>(cap(2)).unwrap();
  let (_, waker) = Count::new();
  let mut select = Box::pin(async {
    tokio::select! {
      biased;
      x = x_rx.recv() => ("x", x.map(|received| received.into_item())),
      y = y_rx.recv() => ("y", y.map(|received| received.into_item())),
    }
  });
  assert!(
    poll(select.as_mut(), &waker).is_pending(),
    "both receives join their lines"
  );
  let (c_count, c_waker) = Count::new();
  let mut c = y_rx.recv();
  assert!(
    poll(Pin::new(&mut c), &c_waker).is_pending(),
    "C joins behind on Y"
  );
  x_tx.try_send(Single, 1).unwrap();
  y_tx.try_send(Single, 2).unwrap();
  assert!(
    matches!(poll(select.as_mut(), &waker), Poll::Ready(("x", Ok(1)))),
    "X's receive wins"
  );
  assert!(c_count.take(), "Y's notice was given again, to C");
  assert!(matches!(
    poll(Pin::new(&mut c), &c_waker),
    Poll::Ready(Ok(ref received)) if *received.item() == 2
  ));
  drop(c);
  for snapshot in [x_tx.snapshot(), y_tx.snapshot()] {
    assert_eq!(
      (
        snapshot.queued(Single),
        snapshot.receivers_waiting(Single),
        snapshot.remaining(Single)
      ),
      (0, 0, 2)
    );
  }
}

/// SL-2: a reserve loses. A `select!` waits on a receive of X and a reserve of Z, whose one unit
/// is taken, and a reserve W waits behind it on Z. A receive on Z grants the `select!`'s reserve,
/// and an item is committed to X. X's receive wins, and the granted reserve is dropped: its grant
/// passes on to W, which is woken and granted, and Z keeps its one unit.
#[test]
fn a_reserve_that_loses_a_select_passes_its_grant_on() {
  let (z_tx, z_rx) = fairlane::bounded::<u32>(cap(1)).unwrap();
  z_tx.try_send(Single, 0).unwrap();
  let (x_tx, x_rx) = fairlane::bounded::<u32>(cap(1)).unwrap();
  let (_, waker) = Count::new();
  let mut select = Box::pin(async {
    tokio::select! {
      biased;
      x = x_rx.recv() => ("x", x.is_ok()),
      permit = z_tx.reserve(Single) => ("z", permit.is_ok()),
    }
  });
  assert!(
    poll(select.as_mut(), &waker).is_pending(),
    "the receive and the reserve wait"
  );
  let (w_count, w_waker) = Count::new();
  let mut w = z_tx.reserve(Single);
  assert!(
    poll(Pin::new(&mut w), &w_waker).is_pending(),
    "W joins behind on Z"
  );
  assert!(
    z_rx.try_recv().unwrap().is_some(),
    "a receive on Z grants the select's reserve"
  );
  x_tx.try_send(Single, 1).unwrap();
  assert!(
    matches!(poll(select.as_mut(), &waker), Poll::Ready(("x", true))),
    "X's receive wins"
  );
  assert!(w_count.take(), "the grant passed on, to W");
  assert!(matches!(
    poll(Pin::new(&mut w), &w_waker),
    Poll::Ready(Ok(_))
  ));
  drop(w);
  assert_eq!(z_tx.snapshot().remaining(Single), 1, "Z keeps its one unit");
}

/// A subscriber's two ends: the sender that the broadcast holds a clone of, and the receiver.
type Ends<T> = (fairlane::Sender<T>, fairlane::Receiver<T>);

/// A broadcast over two channels of capacity 1, each full with one of `fill`, and their ends.
fn two_full_subscribers<T>(fill: [T; 2]) -> (fairlane::Broadcast<T>, Ends<T>, Ends<T>) {
  let broadcast = fairlane::Broadcast::<T>::new();
  let [one, two] = fill.map(|item| {
    let (tx, rx) = fairlane::bounded::<T>(cap(1)).unwrap();
    tx.try_send(Single, item).unwrap();
    broadcast.subscribe(tx.clone()).unwrap();
    (tx, rx)
  });
  (broadcast, one, two)
}

/// Polls `select` until the broadcast's future in it, the only send to `one` and `two`, both full,
/// holds the unit of the earlier of the two in the broadcast's order, and waits in the line of the
/// later one. Answers the two, the earlier one first.
///
/// A send reserves in the order of the channels' addresses, which a test outside the crate cannot
/// read. So both start full, and the send waits at the earlier one, holding nothing: that one is
/// the channel a send waits in. A receive there grants the send its unit, and the next poll takes
/// it, and goes on to wait at the later one.
fn hold_the_earlier_and_wait_at_the_later<T, F: Future + ?Sized>(
  mut select: Pin<&mut F>,
  waker: &Waker,
  one: Ends<T>,
  two: Ends<T>,
) -> (Ends<T>, Ends<T>) {
  assert!(
    poll(select.as_mut(), waker).is_pending(),
    "the broadcast's send waits at the earlier subscriber"
  );
  let (earlier, later) = if one.0.snapshot().senders_waiting(Single) == 1 {
    (one, two)
  } else {
    (two, one)
  };
  assert_eq!(
    earlier.0.snapshot().senders_waiting(Single),
    1,
    "the send waits in one subscriber's line"
  );
  assert!(
    earlier.1.try_recv().unwrap().is_some(),
    "a receive at the earlier subscriber grants the send its unit"
  );
  assert!(
    poll(select.as_mut(), waker).is_pending(),
    "the send takes the unit, and waits at the later subscriber"
  );
  assert_eq!(
    (
      earlier.0.snapshot().remaining(Single),
      later.0.snapshot().senders_waiting(Single)
    ),
    (0, 1),
    "the send holds the earlier subscriber's unit, and waits in the later one's line"
  );
  (earlier, later)
}

/// A broadcast's reserve loses. A `select!` waits on a receive of X, and on a reserve of a
/// broadcast over two channels of capacity 1: the reserve holds the unit of the earlier one in the
/// broadcast's order, and waits at the later one, which is full. A reserve W of the earlier one's
/// own channel joins that channel's line, whose one unit the select's reserve holds. An item is
/// committed to X. X's receive wins, and the select's reserve is dropped: it gives its unit back,
/// which goes to W, the oldest reserve in that line, and it leaves the later one's line. W is woken
/// and granted, and once W's permit is dropped, the earlier one has its unit again.
#[test]
fn a_broadcast_reserve_that_loses_a_select_passes_its_unit_on() {
  let (x_tx, x_rx) = fairlane::bounded::<u32>(cap(1)).unwrap();
  let (broadcast, one, two) = two_full_subscribers([0_u32, 0]);
  let (_, waker) = Count::new();
  let mut select = Box::pin(async {
    tokio::select! {
      biased;
      x = x_rx.recv() => ("x", x.is_ok()),
      permit = broadcast.reserve(Single) => ("fan-out", permit.is_ok()),
    }
  });
  let (earlier, later) = hold_the_earlier_and_wait_at_the_later(select.as_mut(), &waker, one, two);
  let (w_count, w_waker) = Count::new();
  let mut w = earlier.0.reserve(Single);
  assert!(
    poll(Pin::new(&mut w), &w_waker).is_pending(),
    "W joins the earlier subscriber's line"
  );
  x_tx.try_send(Single, 1).unwrap();
  assert!(
    matches!(poll(select.as_mut(), &waker), Poll::Ready(("x", true))),
    "X's receive wins"
  );
  assert!(w_count.take(), "the unit the reserve held passed on, to W");
  let Poll::Ready(Ok(permit)) = poll(Pin::new(&mut w), &w_waker) else {
    panic!("W was woken, and is not granted");
  };
  assert_eq!(
    later.0.snapshot().senders_waiting(Single),
    0,
    "the reserve left the later subscriber's line"
  );
  drop(permit);
  assert_eq!(
    earlier.0.snapshot().remaining(Single),
    1,
    "the earlier subscriber has its unit again"
  );
}

/// An item whose copies all count their drops on one counter.
#[derive(Clone, Default)]
struct Counted(Arc<AtomicUsize>);

impl Drop for Counted {
  fn drop(&mut self) {
    self.0.fetch_add(1, Ordering::SeqCst);
  }
}

/// A broadcast's send loses. The race of the law above, with a send of the broadcast in the place
/// of its reserve: the send holds the unit of the earlier subscriber, and waits at the later one,
/// which is full. X's receive wins, and the send is dropped with the `select!`: it gives its unit
/// back and leaves the later one's line, and then drops its item. The item is dropped once, no copy
/// of it is left, in a subscriber or anywhere else, and every unit is back.
#[test]
fn a_broadcast_send_that_loses_a_select_drops_its_item_once() {
  let (x_tx, x_rx) = fairlane::bounded::<u32>(cap(1)).unwrap();
  let (broadcast, one, two) = two_full_subscribers([Counted::default(), Counted::default()]);
  let drops = Arc::new(AtomicUsize::new(0));
  let item = Counted(drops.clone());
  let (_, waker) = Count::new();
  let mut select = Box::pin(async {
    tokio::select! {
      biased;
      x = x_rx.recv() => ("x", x.is_ok()),
      sent = broadcast.send(Single, item) => ("fan-out", sent.is_ok()),
    }
  });
  let (earlier, later) = hold_the_earlier_and_wait_at_the_later(select.as_mut(), &waker, one, two);
  x_tx.try_send(Single, 1).unwrap();
  assert!(
    matches!(poll(select.as_mut(), &waker), Poll::Ready(("x", true))),
    "X's receive wins"
  );
  assert_eq!(drops.load(Ordering::SeqCst), 1, "the item was dropped once");
  assert_eq!(
    Arc::strong_count(&drops),
    1,
    "a copy of the item is left, in a subscriber or elsewhere"
  );
  assert_eq!(
    (
      earlier.0.snapshot().remaining(Single),
      later.0.snapshot().reserved(Single),
      later.0.snapshot().senders_waiting(Single)
    ),
    (1, 0, 0),
    "a unit is lost, or the send is still in a line"
  );
}
