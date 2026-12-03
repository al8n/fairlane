//! Laws of fairlane's futures in `tokio::select!`. The future that loses a race is dropped, and
//! loses no unit and no notice: a receive gives its notice again, and a reserve passes its grant
//! on.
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
