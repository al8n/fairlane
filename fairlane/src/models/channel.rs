//! The channel's waits and closes, for one lane.

use core::{
  num::NonZeroUsize,
  pin::Pin,
  task::{Context, Poll, Waker},
};

use loom::{
  future::block_on,
  sync::{
    Arc,
    atomic::{AtomicBool, Ordering::SeqCst},
  },
  thread,
};

use super::{Fuse, model, model_with_branches};
use crate::{
  Ended, Receiver, RecvTimeoutError, ReserveTimeoutError, SendError, Sender, Single,
  TryReserveError, bounded, error::Closed,
};

fn channel(capacity: usize) -> (Sender<u8>, Receiver<u8>) {
  bounded(NonZeroUsize::new(capacity).unwrap()).unwrap()
}

/// A channel whose one lane has spent its positions, from the start.
fn spent(capacity: usize) -> (Sender<u8>, Receiver<u8>) {
  crate::channel::bounded_from(NonZeroUsize::new(capacity).unwrap(), crate::ring::LAST + 1).unwrap()
}

/// Polls `future` once, with a waker that does nothing: it joins its line, and a later
/// `block_on` polls it again.
fn poll_once<F: core::future::Future + Unpin>(future: &mut F) -> Poll<F::Output> {
  Pin::new(future).poll(&mut Context::from_waker(core::task::Waker::noop()))
}

/// Two senders, one awaited and one blocking, and one receiver, capacity 1: both items arrive. One
/// item each keeps the model within reach at bound 3; the order of one sender's items is checked
/// by the unit laws, the differential tests and the stress test.
#[test]
fn mp1_two_senders_one_receiver() {
  model(|| {
    let (tx, rx) = channel(1);
    let awaited = {
      let tx = tx.clone();
      thread::spawn(move || {
        block_on(tx.send(Single, 0)).unwrap();
      })
    };
    let blocking = thread::spawn(move || {
      tx.send_blocking(Single, 10).unwrap();
    });
    let receiver = thread::spawn(move || {
      (0..2)
        .map(|_| rx.recv_blocking().unwrap().into_item())
        .collect::<Vec<u8>>()
    });
    awaited.join().unwrap();
    blocking.join().unwrap();
    let mut got = receiver.join().unwrap();
    got.sort_unstable();
    assert_eq!(got, [0, 10]);
  });
}

/// A reserve waits; a receive frees room while a third thread tries to reserve. Where the waiter
/// was in line and had not finished, the late `try_reserve` reads `Full`.
#[test]
fn mp2_a_late_try_reserve_never_passes_a_waiter() {
  model(|| {
    let (tx, rx) = channel(1);
    tx.try_send(Single, 0).unwrap();
    let in_line = Arc::new(AtomicBool::new(false));
    let done = Arc::new(AtomicBool::new(false));
    let waiter = {
      let (tx, in_line, done) = (tx.clone(), in_line.clone(), done.clone());
      thread::spawn(move || {
        let mut reserve = tx.reserve(Single);
        // A reserve that resolved at once is not polled again: a resolved future never wakes.
        let permit = match poll_once(&mut reserve) {
          Poll::Ready(permit) => permit,
          Poll::Pending => {
            in_line.store(true, SeqCst);
            block_on(reserve)
          }
        }
        .unwrap();
        done.store(true, SeqCst);
        drop(permit);
      })
    };
    let late = thread::spawn(move || {
      let saw = in_line.load(SeqCst);
      let taken = tx.try_reserve(Single).map(drop);
      let finished = done.load(SeqCst);
      if saw && !finished {
        assert_eq!(
          taken,
          Err(TryReserveError::Full),
          "a late try_reserve passed a waiter"
        );
      }
    });
    let receiver = thread::spawn(move || {
      rx.recv_blocking().unwrap();
      rx
    });
    waiter.join().unwrap();
    late.join().unwrap();
    drop(receiver.join().unwrap());
  });
}

/// A waiting reserve dropped while the receive that grants it runs: afterwards the room is free.
#[test]
fn mp3_a_dropped_waiter_loses_no_room() {
  model(|| {
    let (tx, rx) = channel(1);
    tx.try_send(Single, 0).unwrap();
    let waiter = {
      let tx = tx.clone();
      thread::spawn(move || {
        let mut reserve = tx.reserve(Single);
        let _ = poll_once(&mut reserve);
        drop(reserve);
      })
    };
    let receiver = thread::spawn(move || {
      rx.recv_blocking().unwrap();
      rx
    });
    waiter.join().unwrap();
    let rx = receiver.join().unwrap();
    assert!(tx.try_reserve(Single).is_ok(), "the room was lost");
    drop(rx);
  });
}

/// A permit dropped unsent while a reserve waits: the waiter is granted.
#[test]
fn mp4_a_dropped_permit_grants_the_waiter() {
  model(|| {
    let (tx, rx) = channel(1);
    let permit = block_on(tx.reserve_owned(Single)).unwrap();
    let waiter = thread::spawn(move || {
      drop(block_on(tx.reserve(Single)).unwrap());
    });
    let dropper = thread::spawn(move || drop(permit));
    dropper.join().unwrap();
    waiter.join().unwrap();
    drop(rx);
  });
}

/// A release races a reserve that is about to wait, through the blocking doors: never room beside
/// a sleeping reserve.
#[test]
fn mp5_a_release_and_a_reserve_about_to_wait() {
  model(|| {
    let (tx, rx) = channel(1);
    tx.try_send(Single, 0).unwrap();
    let waiter = thread::spawn(move || {
      drop(tx.reserve_blocking(Single).unwrap());
      tx
    });
    let receiver = thread::spawn(move || {
      rx.recv_blocking().unwrap();
      rx
    });
    let tx = waiter.join().unwrap();
    let rx = receiver.join().unwrap();
    drop((tx, rx));
  });
}

/// A reserve granted and dropped before it was told, a newcomer, and a later waiter. The grant is
/// the dropped reserve's until it passes it on, so the later waiter is granted, and the lane keeps
/// its one unit.
#[test]
fn mp7_a_dropped_grant_passes_on_to_a_later_waiter() {
  model(|| {
    let (tx, rx) = channel(1);
    tx.try_send(Single, 0).unwrap();
    let dropped = {
      let tx = tx.clone();
      thread::spawn(move || {
        let mut reserve = tx.reserve(Single);
        let _ = poll_once(&mut reserve);
        drop(reserve);
      })
    };
    let receiver = thread::spawn(move || {
      rx.recv_blocking().unwrap();
      rx
    });
    let later = {
      let tx = tx.clone();
      thread::spawn(move || match tx.try_reserve(Single) {
        Ok(newcomer) => {
          let mut waiter = tx.reserve(Single);
          let first = poll_once(&mut waiter);
          drop(newcomer);
          let permit = match first {
            Poll::Ready(permit) => permit,
            Poll::Pending => block_on(waiter),
          };
          drop(permit.unwrap());
        }
        Err(_) => drop(tx.reserve_blocking(Single).unwrap()),
      })
    };
    dropped.join().unwrap();
    later.join().unwrap();
    let rx = receiver.join().unwrap();
    assert!(
      tx.try_reserve(Single).is_ok(),
      "the lane keeps its one unit"
    );
    drop(rx);
  });
}

/// Two receivers wait; one item is committed; one receiver's future is dropped at once, maybe
/// holding the notification: the other receives the item.
#[test]
fn ma1_a_dropped_notified_receiver_passes_the_wake_on() {
  model(|| {
    let (tx, rx) = channel(1);
    let other = rx.clone();
    let listening = Arc::new(AtomicBool::new(false));
    let dropper = {
      let listening = listening.clone();
      thread::spawn(move || {
        let mut recv = rx.recv();
        assert!(poll_once(&mut recv).is_pending());
        listening.store(true, SeqCst);
        drop(recv);
        rx
      })
    };
    let receiver = thread::spawn(move || other.recv_blocking().unwrap().into_item());
    let sender = thread::spawn(move || {
      while !listening.load(SeqCst) {
        thread::yield_now();
      }
      tx.try_send(Single, 5).unwrap();
      tx
    });
    let rx = dropper.join().unwrap();
    assert_eq!(receiver.join().unwrap(), 5);
    drop((sender.join().unwrap(), rx));
  });
}

/// Receiver A takes one of two items (a limit of 1) while receiver B is parked: B is woken for the
/// other.
///
/// One execution of it runs past loom's default of 1000 branches: three actors and two waits
/// each, and each wait takes a lane's lock to join its line, is counted, looks again, and takes the
/// lock again to leave. Every wait loop in the crate yields or parks, so the bound is raised, not
/// the model changed.
#[test]
fn ma3_a_receive_that_leaves_items_wakes_the_next() {
  model_with_branches(20_000, || {
    let (tx, rx) = channel(2);
    let other = rx.clone();
    let a = thread::spawn(move || {
      let mut batch = Vec::new();
      rx.recv_many_blocking(&mut batch, 1).unwrap();
      (batch.len(), rx)
    });
    let b = thread::spawn(move || {
      let mut batch = Vec::new();
      other.recv_many_blocking(&mut batch, 1).unwrap();
      (batch.len(), other)
    });
    let sender = thread::spawn(move || {
      tx.try_send(Single, 1).unwrap();
      tx.try_send(Single, 2).unwrap();
      tx
    });
    let (taken_a, rx) = a.join().unwrap();
    let (taken_b, other) = b.join().unwrap();
    assert_eq!(taken_a + taken_b, 2);
    drop((sender.join().unwrap(), rx, other));
  });
}

/// A receive polled once with one waker, then driven with another, against a commit: the waker's
/// refresh looks at the receive's state again once it holds the new waker's clone, so a
/// notification that landed while the lock was let go is not missed, and the item is received.
#[test]
fn ma6_a_refreshed_receive_takes_the_commit() {
  model(|| {
    let (tx, rx) = channel(1);
    let receiver = thread::spawn(move || {
      let mut recv = rx.recv();
      let received = match poll_once(&mut recv) {
        Poll::Ready(received) => received,
        Poll::Pending => block_on(recv),
      };
      received.unwrap().into_item()
    });
    let sender = thread::spawn(move || {
      tx.try_send(Single, 3).unwrap();
      tx
    });
    assert_eq!(receiver.join().unwrap(), 3);
    drop(sender.join().unwrap());
  });
}

/// Receiver A is notified and its task never polls it; receiver B waits; two items are committed:
/// the second commit notifies B, though A's notice is outstanding, so B receives an item.
#[test]
fn ma9_an_outstanding_notice_holds_back_no_other_receiver() {
  model(|| {
    let (tx, rx) = channel(2);
    let other = rx.clone();
    let mut held = rx.recv();
    assert!(poll_once(&mut held).is_pending());
    let waiting = thread::spawn(move || other.recv_blocking().unwrap().into_item());
    let sender = thread::spawn(move || {
      tx.try_send(Single, 1).unwrap();
      tx.try_send(Single, 2).unwrap();
      tx
    });
    let item = waiting.join().unwrap();
    assert!(item == 1 || item == 2);
    drop(held);
    drop((sender.join().unwrap(), rx));
  });
}

/// A commit against a receiver going to sleep: never an item beside a sleeping receiver that
/// nobody told.
#[test]
fn ma4_a_commit_and_a_receiver_going_to_sleep() {
  model(|| {
    let (tx, rx) = channel(1);
    let receiver = thread::spawn(move || rx.recv_blocking().unwrap().into_item());
    let sender = thread::spawn(move || {
      tx.try_send(Single, 9).unwrap();
      tx
    });
    assert_eq!(receiver.join().unwrap(), 9);
    drop(sender.join().unwrap());
  });
}

/// A commit and a receive about to sleep, the receive polled by hand. Capacity 1. R polls a
/// receive once under a flag; S sends one item. Where R's first poll did not take it, R waits until
/// the main thread has joined S, then reads its flag and polls once more. R publishes its place in
/// the count of places queued, then looks; S moves the tail, then reads that count. Where S's read
/// misses R's place, R's look sees S's item. Where it reads the place, S notifies R, and the wake
/// sets the flag. So no item rests beside a receive that sleeps and that nobody woke.
///
/// R polls by hand and parks no thread, so that a wake that never comes fails an assertion. Its
/// bound on branches is `md3`'s, whose shape it has: an actor that waits in a loop that yields,
/// and then polls again.
#[test]
fn ma11_a_commit_and_a_receive_about_to_sleep() {
  model_with_branches(20_000, || {
    let (tx, rx) = channel(1);
    let settled = Arc::new(AtomicBool::new(false));
    let receiver = {
      let (rx, settled) = (rx.clone(), settled.clone());
      thread::spawn(move || {
        let (flag, waker) = flagged();
        let mut recv = rx.recv();
        if let Poll::Ready(received) = poll_with(&mut recv, &waker) {
          return (received.is_ok(), false, false);
        }
        while !settled.load(SeqCst) {
          thread::yield_now();
        }
        let woken = flag.0.load(SeqCst);
        let took = matches!(poll_with(&mut recv, &waker), Poll::Ready(Ok(_)));
        (false, woken, took)
      })
    };
    let sender = {
      let tx = tx.clone();
      thread::spawn(move || tx.try_send(Single, 7).unwrap())
    };
    sender.join().unwrap();
    settled.store(true, SeqCst);
    let (first, woken, took) = receiver.join().unwrap();
    if !first {
      assert!(woken, "a receive sleeps beside an item, and nobody woke it");
      assert!(took, "a receive woken for its item did not take it");
    }
    drop((tx, rx));
  });
}

/// A notified receive whose item another receiver takes. Capacity 1. R and S as `ma11`'s; T tries
/// to receive once. The main thread joins S and T before R polls again. Where T takes the item
/// after S notified R, R's second poll finds its place notified and nothing to take: it leaves,
/// takes once in no line, joins again, looks, and is `Pending`. Where T's try came before the
/// commit, the case is `ma11`'s. So a poll that joins and answers with no lock is safe beside a
/// second receiver: the item is received exactly once, and where T did not take it and R's first
/// poll waited, R was woken for it.
///
/// Its bound on branches is `ma11`'s, with a third actor.
#[test]
fn ma12_a_notified_receive_whose_item_another_takes() {
  model_with_branches(20_000, || {
    let (tx, rx) = channel(1);
    let settled = Arc::new(AtomicBool::new(false));
    let receiver = {
      let (rx, settled) = (rx.clone(), settled.clone());
      thread::spawn(move || {
        let (flag, waker) = flagged();
        let mut recv = rx.recv();
        if let Poll::Ready(received) = poll_with(&mut recv, &waker) {
          return (received.is_ok(), false, false);
        }
        while !settled.load(SeqCst) {
          thread::yield_now();
        }
        let woken = flag.0.load(SeqCst);
        let took = matches!(poll_with(&mut recv, &waker), Poll::Ready(Ok(_)));
        (false, woken, took)
      })
    };
    let sender = {
      let tx = tx.clone();
      thread::spawn(move || tx.try_send(Single, 7).unwrap())
    };
    let taker = {
      let rx = rx.clone();
      thread::spawn(move || matches!(rx.try_recv(), Ok(Some(_))))
    };
    sender.join().unwrap();
    let t_took = taker.join().unwrap();
    settled.store(true, SeqCst);
    let (first, woken, second) = receiver.join().unwrap();
    assert_eq!(
      usize::from(first) + usize::from(second) + usize::from(t_took),
      1,
      "the item was not received exactly once"
    );
    if !t_took && !first {
      assert!(woken, "a receive sleeps beside an item, and nobody woke it");
    }
    drop((tx, rx));
  });
}

/// A receive of one lane, with no identity, dropped with its notice, passes it on. Capacity 1. P
/// makes `a` and then `b`, two receives, and polls each once under a flag of its own; then drops
/// `a`, waits until the main thread has joined S, reads `b`'s flag, and polls `b` once more. S
/// waits until both have joined, and sends one item. Where S commits before `a` is dropped, the
/// notice goes to `a`, the oldest, and `a`'s leave reads its place notified, in the hold of the lock
/// that frees it, and gives the notice again, to `b`. Where `a` is dropped first, it leaves queued,
/// and S's notice goes to `b`. Either way `b` is woken, and takes the item.
///
/// Its bound on branches is `ma11`'s.
#[test]
fn ma13_a_receive_of_one_lane_dropped_with_its_notice_passes_it_on() {
  model_with_branches(20_000, || {
    let (tx, rx) = channel(1);
    let polled = Arc::new(AtomicBool::new(false));
    let settled = Arc::new(AtomicBool::new(false));
    let poller = {
      let (rx, polled, settled) = (rx.clone(), polled.clone(), settled.clone());
      thread::spawn(move || {
        let (_, a_waker) = flagged();
        let (b_flag, b_waker) = flagged();
        let mut a = rx.recv();
        let mut b = rx.recv();
        let a_waited = poll_with(&mut a, &a_waker).is_pending();
        let b_waited = poll_with(&mut b, &b_waker).is_pending();
        polled.store(true, SeqCst);
        drop(a);
        while !settled.load(SeqCst) {
          thread::yield_now();
        }
        let woken = b_flag.0.load(SeqCst);
        let took = matches!(poll_with(&mut b, &b_waker), Poll::Ready(Ok(_)));
        (a_waited && b_waited, woken, took)
      })
    };
    let sender = {
      let tx = tx.clone();
      thread::spawn(move || {
        while !polled.load(SeqCst) {
          thread::yield_now();
        }
        tx.try_send(Single, 7).unwrap();
      })
    };
    sender.join().unwrap();
    settled.store(true, SeqCst);
    let (waited, woken, took) = poller.join().unwrap();
    assert!(waited, "a receive of an open, empty lane did not wait");
    assert!(woken, "a notice dropped with its receive went to nobody");
    assert!(took, "a receive woken for its item did not take it");
    drop((tx, rx));
  });
}

/// `close()` against a parked receiver: it resolves `Ended`.
#[test]
fn mc1_a_close_ends_a_parked_receiver() {
  model(|| {
    let (tx, rx) = channel(1);
    let receiver = thread::spawn(move || matches!(rx.recv_blocking(), Err(Ended(_))));
    let closer = thread::spawn(move || {
      tx.close();
      tx
    });
    assert!(receiver.join().unwrap());
    drop(closer.join().unwrap());
  });
}

/// The last sender's drop against a parked receiver: it resolves `Ended`.
#[test]
fn mc1_the_last_sender_ends_a_parked_receiver() {
  model(|| {
    let (tx, rx) = channel(1);
    let receiver = thread::spawn(move || matches!(rx.recv_blocking(), Err(Ended(_))));
    let dropper = thread::spawn(move || drop(tx));
    dropper.join().unwrap();
    assert!(receiver.join().unwrap());
  });
}

/// `close()` against a parked reserve: it resolves `Closed`.
#[test]
fn mc2_a_close_resolves_a_parked_reserve() {
  model(|| {
    let (tx, rx) = channel(1);
    tx.try_send(Single, 0).unwrap();
    let closer = tx.clone();
    let waiter = thread::spawn(move || matches!(tx.reserve_blocking(Single), Err(Closed(_))));
    let closing = thread::spawn(move || {
      closer.close();
      closer
    });
    assert!(waiter.join().unwrap());
    drop((closing.join().unwrap(), rx));
  });
}

/// The last receiver dropped while a reserve waits: it resolves `Closed`.
#[test]
fn mc3_the_last_receiver_resolves_a_parked_reserve() {
  model(|| {
    let (tx, rx) = channel(1);
    tx.try_send(Single, 0).unwrap();
    let waiter = thread::spawn(move || matches!(tx.reserve_blocking(Single), Err(Closed(_))));
    let dropper = thread::spawn(move || drop(rx));
    dropper.join().unwrap();
    assert!(waiter.join().unwrap());
  });
}

/// A permit's send against a close that then receives to the end: either the send is `Ok` and the
/// receive holds the item, or the item comes back.
#[test]
fn mc4_a_send_and_a_close_meet_on_the_mark() {
  model(|| {
    let (tx, rx) = channel(1);
    let permit = block_on(tx.reserve_owned(Single)).unwrap();
    let sender = thread::spawn(move || permit.send(7));
    let closer = thread::spawn(move || {
      tx.close();
      let mut got = Vec::new();
      while let Ok(received) = rx.recv_blocking() {
        got.push(received.into_item());
      }
      got
    });
    let sent = sender.join().unwrap();
    let got = closer.join().unwrap();
    match sent {
      Ok(()) => assert_eq!(got, [7], "a committed item nobody received"),
      Err(SendError(item)) => {
        assert_eq!(item, 7);
        assert!(got.is_empty());
      }
    }
  });
}

/// A close against a reserve that is dropped, granted or not: afterwards the lane's room is whole.
/// It guards the line's own close and leave: the close settles a grant not taken up, and a dropped
/// reserve that was closed gives nothing back twice. The round-1 line passes it too.
#[test]
fn mc5_a_close_racing_a_dropped_reserve_keeps_the_room() {
  model(|| {
    let (tx, rx) = channel(1);
    tx.try_send(Single, 0).unwrap();
    let dropped = {
      let tx = tx.clone();
      thread::spawn(move || {
        let mut reserve = tx.reserve(Single);
        let _ = poll_once(&mut reserve);
        drop(reserve);
      })
    };
    let receiver = thread::spawn(move || {
      rx.recv_blocking().unwrap();
      rx
    });
    let closer = {
      let tx = tx.clone();
      thread::spawn(move || {
        tx.close();
      })
    };
    dropped.join().unwrap();
    closer.join().unwrap();
    let rx = receiver.join().unwrap();
    let snapshot = tx.snapshot();
    assert_eq!(
      (
        snapshot.remaining(Single),
        snapshot.reserved(Single),
        snapshot.senders_waiting(Single)
      ),
      (1, 0, 0)
    );
    drop(rx);
  });
}

/// A reserve polled once with one waker, then driven with another, against a close: the waker's
/// refresh never misses the close's wake, and the reserve resolves `Closed`.
#[test]
fn mc6_a_refreshed_reserve_resolves_at_a_close() {
  model(|| {
    let (tx, rx) = channel(1);
    tx.try_send(Single, 0).unwrap();
    let closer = tx.clone();
    let waiter = thread::spawn(move || {
      let mut reserve = tx.reserve(Single);
      match poll_once(&mut reserve) {
        Poll::Ready(verdict) => verdict.map(drop),
        Poll::Pending => block_on(reserve).map(drop),
      }
    });
    let closing = thread::spawn(move || {
      closer.close();
      closer
    });
    assert_eq!(waiter.join().unwrap(), Err(Closed::new()));
    drop((closing.join().unwrap(), rx));
  });
}

/// A `closed()` future polled once with one waker, then driven with another, against a close: it
/// resolves, and the channel reads closed.
#[test]
fn mc7_a_refreshed_when_closed_resolves_at_the_close() {
  model(|| {
    let (tx, rx) = channel(1);
    let closer = tx.clone();
    let watcher = thread::spawn(move || {
      {
        let mut closed = tx.closed();
        if poll_once(&mut closed).is_pending() {
          block_on(closed);
        }
      }
      tx
    });
    let closing = thread::spawn(move || {
      closer.close();
      closer
    });
    let tx = watcher.join().unwrap();
    assert!(tx.is_closed());
    drop((tx, closing.join().unwrap(), rx));
  });
}

/// A close against a reserve that never waits and a permit granted before it. Once the reserve
/// reads `Closed`, the lane is closed for every door: the permit's item comes back.
#[test]
fn mc8_a_reserve_told_closed_stops_a_permit_granted_before() {
  model(|| {
    let (tx, rx) = channel(1);
    let permit = block_on(tx.reserve_owned(Single)).unwrap();
    let closer = {
      let tx = tx.clone();
      thread::spawn(move || {
        tx.close();
      })
    };
    let observer = thread::spawn(move || {
      if matches!(tx.try_reserve(Single), Err(TryReserveError::Closed)) {
        assert!(
          permit.send(7).is_err(),
          "a reserve read `Closed`, and a permit of its lane then committed"
        );
      }
      tx
    });
    closer.join().unwrap();
    drop((observer.join().unwrap(), rx));
  });
}

/// The same close against a reserve and a receive: once the reserve reads `Closed`, the empty
/// lane reads `Ended`.
#[test]
fn mc9_a_reserve_told_closed_ends_the_empty_lane() {
  model(|| {
    let (tx, rx) = channel(1);
    let closer = {
      let tx = tx.clone();
      thread::spawn(move || {
        tx.close();
      })
    };
    let observer = thread::spawn(move || {
      if matches!(tx.try_reserve(Single), Err(TryReserveError::Closed)) {
        assert!(
          matches!(rx.try_recv(), Err(Ended(_))),
          "a reserve read `Closed`, and its empty lane did not read `Ended`"
        );
      }
      (tx, rx)
    });
    closer.join().unwrap();
    drop(observer.join().unwrap());
  });
}

/// A reserve in line, polled twice with no wake between, as an executor may: once it reads
/// `Closed`, a permit granted before the close no longer commits.
#[test]
fn mc10_a_waiting_reserve_told_closed_stops_a_permit_granted_before() {
  model(|| {
    let (tx, rx) = channel(1);
    let permit = block_on(tx.reserve_owned(Single)).unwrap();
    let closer = {
      let tx = tx.clone();
      thread::spawn(move || {
        tx.close();
      })
    };
    let waiter = thread::spawn(move || {
      let mut reserve = tx.reserve(Single);
      let closed = (0..2).any(|_| matches!(poll_once(&mut reserve), Poll::Ready(Err(Closed(_)))));
      if closed {
        assert!(
          permit.send(7).is_err(),
          "a reserve read `Closed`, and a permit of its lane then committed"
        );
      }
      drop(reserve);
      tx
    });
    closer.join().unwrap();
    drop((waiter.join().unwrap(), rx));
  });
}

/// A close against a receive and `is_closed`: once the channel's one lane reads `Ended`, the
/// channel reads closed.
#[test]
fn mc11_a_channel_read_ended_reads_closed() {
  model(|| {
    let (tx, rx) = channel(1);
    let closer = thread::spawn(move || {
      tx.close();
      tx
    });
    let observer = thread::spawn(move || {
      if matches!(rx.try_recv(), Err(Ended(_))) {
        assert!(
          rx.is_closed(),
          "the lane read `Ended`, and the channel did not read closed"
        );
      }
      rx
    });
    drop((closer.join().unwrap(), observer.join().unwrap()));
  });
}

/// A lane whose positions are spent, a send that finds it so, and a receive beside it: once the
/// lane reads `Ended`, no reserve of it is granted.
#[test]
fn mc12_a_spent_lane_read_ended_grants_no_reserve() {
  model(|| {
    let (tx, rx) = spent(2);
    let sender = {
      let tx = tx.clone();
      thread::spawn(move || {
        assert!(tx.try_send(Single, 1).is_err());
      })
    };
    let observer = thread::spawn(move || {
      if matches!(rx.try_recv(), Err(Ended(_))) {
        assert!(
          matches!(tx.try_reserve(Single), Err(TryReserveError::Closed)),
          "the lane read `Ended`, and a reserve of it was granted"
        );
      }
      (tx, rx)
    });
    sender.join().unwrap();
    drop(observer.join().unwrap());
  });
}

/// A spent lane wakes the reserve in its line, whoever sealed it. Capacity 2, the positions spent,
/// and both units out in two owned permits. S1 and S2 each send through one: each finds the
/// positions spent, closes the lane and hands its item back, and the send whose close sealed the
/// lane's room wakes the reserves in its line. R polls a reserve once, with a waker that sets a
/// flag. Once all three are joined, R's poll read `Closed`; or it joined the line before the seal,
/// and then its flag is set, and polled again it reads `Closed`. Both units are back, and no
/// reserve is counted as waiting.
///
/// R polls by hand and parks no thread, so that a wake that never comes fails an assertion. A
/// thread parked for ever would end loom's run as a deadlock, and loom 0.7 reports one cleanly
/// only where the thread that finds it holds nothing of the channel: a handle's drop calls into
/// loom again as that panic unwinds, and the second panic aborts the process before libtest
/// prints a verdict.
///
/// Its bound on branches is `md1`'s: three actors, and each send closes the lane, through its
/// locks.
#[test]
fn mc13_a_spent_lane_wakes_the_reserve_in_its_line() {
  model_with_branches(20_000, || {
    let (tx, rx) = spent(2);
    let first = block_on(tx.reserve_owned(Single)).unwrap();
    let second = block_on(tx.reserve_owned(Single)).unwrap();
    let flag = std::sync::Arc::new(Flag(AtomicBool::new(false)));
    let s1 = thread::spawn(move || first.send(1));
    let s2 = thread::spawn(move || second.send(2));
    let waiter = {
      let waker = Waker::from(flag.clone());
      let mut reserve = tx.reserve_owned(Single);
      thread::spawn(move || {
        let polled = Pin::new(&mut reserve)
          .poll(&mut Context::from_waker(&waker))
          .map_ok(drop);
        (polled, reserve)
      })
    };
    assert_eq!(s1.join().unwrap(), Err(SendError(1)));
    assert_eq!(s2.join().unwrap(), Err(SendError(2)));
    let (polled, mut reserve) = waiter.join().unwrap();
    match polled {
      Poll::Ready(verdict) => assert_eq!(
        verdict,
        Err(Closed::new()),
        "a spent lane granted a reserve"
      ),
      Poll::Pending => {
        assert!(
          flag.0.load(SeqCst),
          "a reserve waits in a closed lane, and nobody woke it"
        );
        assert!(
          matches!(poll_once(&mut reserve), Poll::Ready(Err(Closed(_)))),
          "a reserve woken by its lane's close did not read `Closed`"
        );
      }
    }
    let snapshot = tx.snapshot();
    assert_eq!(
      (snapshot.remaining(Single), snapshot.senders_waiting(Single)),
      (2, 0),
      "a refused send's unit is lost, or a reserve is still counted as waiting"
    );
    drop((reserve, tx, rx));
  });
}

/// An `upgrade` racing the last sender's drop. Where the upgrade counts its sender first, the
/// drop closes nothing, and the upgraded sender is one of an open channel: it reads no close, and
/// its `try_send` lands. Where the drop's decrement lands first, `upgrade` answers `None`. The
/// receiver holds what the upgraded sender sent, or nothing.
#[test]
fn mw1_an_upgrade_racing_the_last_senders_drop() {
  model(|| {
    let (tx, rx) = channel(1);
    let weak = tx.downgrade();
    let dropper = thread::spawn(move || drop(tx));
    let upgrader = thread::spawn(move || {
      let Some(tx) = weak.upgrade() else {
        return false;
      };
      assert!(
        !tx.is_closed(),
        "an upgraded sender of a channel that the last sender's drop closed"
      );
      tx.try_send(Single, 1).unwrap();
      true
    });
    let receiver = thread::spawn(move || {
      let mut got = Vec::new();
      while let Ok(received) = rx.recv_blocking() {
        got.push(received.into_item());
      }
      got
    });
    dropper.join().unwrap();
    let sent = upgrader.join().unwrap();
    let got = receiver.join().unwrap();
    if sent {
      assert_eq!(got, [1]);
    } else {
      assert!(got.is_empty());
    }
  });
}

/// A reserve with a limit racing its grant keeps the room. Capacity 1, one item queued: W waits
/// with a fuse as its limit, and drops a permit it gets; R receives the item, which grants W; F
/// fires the fuse. Wherever the firing lands, before W's first poll, between a poll and the sleep,
/// or between the grant and the poll that would take it, the room comes back and no reserve is
/// left in line.
///
/// Its executions run past loom's default of 1000 branches, as `ma3`'s do: three actors, the
/// fuse's lock, and a wait that joins its line and leaves it.
#[test]
fn md1_a_reserve_with_a_limit_racing_its_grant_keeps_the_room() {
  model_with_branches(20_000, || {
    let (tx, rx) = channel(1);
    tx.try_send(Single, 0).unwrap();
    let fuse = Fuse::new();
    let waiter = {
      let (tx, limit) = (tx.clone(), fuse.clone());
      thread::spawn(move || match block_on(tx.reserve_until(Single, limit)) {
        Ok(permit) => drop(permit),
        Err(error) => assert_eq!(error, ReserveTimeoutError::Timeout),
      })
    };
    let receiver = thread::spawn(move || {
      rx.recv_blocking().unwrap();
      rx
    });
    let firer = thread::spawn(move || fuse.fire());
    waiter.join().unwrap();
    firer.join().unwrap();
    let rx = receiver.join().unwrap();
    assert!(tx.try_reserve(Single).is_ok(), "the room was lost");
    assert_eq!(
      tx.snapshot().senders_waiting(Single),
      0,
      "a reserve is left in line"
    );
    drop(rx);
  });
}

/// A reserve that gave up passes its grant to a later waiter. Capacity 1, full: W waits with a
/// fuse as its limit; L waits with no limit, and drops the permit it gets; R receives the item,
/// then fires the fuse. L always returns: where W was granted and then gave up, its grant passed
/// on to L.
#[test]
fn md2_a_reserve_that_gave_up_passes_its_grant_on() {
  md2(false);
}

/// `md2`, with the fuse fired before the receive.
#[test]
fn md2_the_same_with_the_limit_fired_first() {
  md2(true);
}

/// `md2`'s model: R fires the fuse before its receive where `fire_first` is set, after it else.
/// Its branches as `md1`'s.
fn md2(fire_first: bool) {
  model_with_branches(20_000, move || {
    let (tx, rx) = channel(1);
    tx.try_send(Single, 0).unwrap();
    let fuse = Fuse::new();
    let waiter = {
      let (tx, limit) = (tx.clone(), fuse.clone());
      thread::spawn(move || {
        if let Ok(permit) = block_on(tx.reserve_until(Single, limit)) {
          drop(permit);
        }
      })
    };
    let later = {
      let tx = tx.clone();
      thread::spawn(move || drop(tx.reserve_blocking(Single).unwrap()))
    };
    let receiver = thread::spawn(move || {
      if fire_first {
        fuse.fire();
      }
      rx.recv_blocking().unwrap();
      if !fire_first {
        fuse.fire();
      }
      rx
    });
    waiter.join().unwrap();
    later.join().unwrap();
    drop((receiver.join().unwrap(), tx));
  });
}

/// A waker that sets a flag: whether anyone told the wait that holds it.
struct Flag(AtomicBool);

impl std::task::Wake for Flag {
  fn wake(self: std::sync::Arc<Self>) {
    self.0.store(true, SeqCst);
  }

  fn wake_by_ref(self: &std::sync::Arc<Self>) {
    self.0.store(true, SeqCst);
  }
}

/// A receive that gave up gives its notice to the other receiver. A waits with a fuse as its
/// limit; B is a receive polled once, with a waker that sets a flag; S commits one item, then fires
/// the fuse. Once A and S are done, A took the item, or B took it at its one poll, or B's flag is
/// set: no item rests beside a receive that nobody told. B is then polled to its end where the item
/// is still queued, and the item is received exactly once.
///
/// Its branches as `md1`'s, with B's wait for the other two.
#[test]
fn md3_a_receive_that_gave_up_gives_its_notice_to_the_other() {
  model_with_branches(20_000, || {
    let (tx, rx) = channel(1);
    let fuse = Fuse::new();
    let a_took = Arc::new(AtomicBool::new(false));
    let settled = Arc::new(AtomicBool::new(false));
    let a = {
      let (rx, limit, a_took) = (rx.clone(), fuse.clone(), a_took.clone());
      thread::spawn(move || match block_on(rx.recv_until(limit)) {
        Ok(_) => a_took.store(true, SeqCst),
        Err(error) => assert_eq!(error, RecvTimeoutError::Timeout),
      })
    };
    let b = {
      let (rx, a_took, settled) = (rx.clone(), a_took.clone(), settled.clone());
      thread::spawn(move || {
        let flag = std::sync::Arc::new(Flag(AtomicBool::new(false)));
        let waker = Waker::from(flag.clone());
        let mut recv = rx.recv();
        if let Poll::Ready(received) = Pin::new(&mut recv).poll(&mut Context::from_waker(&waker)) {
          received.unwrap();
          return 1_usize;
        }
        while !settled.load(SeqCst) {
          thread::yield_now();
        }
        if a_took.load(SeqCst) {
          return 0;
        }
        assert!(
          flag.0.load(SeqCst),
          "an item rests beside a receive that nobody told"
        );
        block_on(recv).unwrap();
        1
      })
    };
    let sender = {
      let tx = tx.clone();
      thread::spawn(move || {
        tx.try_send(Single, 1).unwrap();
        fuse.fire();
      })
    };
    a.join().unwrap();
    sender.join().unwrap();
    settled.store(true, SeqCst);
    let b_took = b.join().unwrap();
    assert_eq!(
      usize::from(a_took.load(SeqCst)) + b_took,
      1,
      "the item was not received exactly once"
    );
    drop((tx, rx));
  });
}

/// A fresh flag, and a waker that sets it.
fn flagged() -> (std::sync::Arc<Flag>, Waker) {
  let flag = std::sync::Arc::new(Flag(AtomicBool::new(false)));
  let waker = Waker::from(flag.clone());
  (flag, waker)
}

/// Polls `future` once, with `waker`.
fn poll_with<F: core::future::Future + Unpin>(future: &mut F, waker: &Waker) -> Poll<F::Output> {
  Pin::new(future).poll(&mut Context::from_waker(waker))
}

// The room's models: the grant word, the reserve line, and the receives that give room back. Each
// keeps a receiver on the main thread, or has its receiving actor hand its receiver back, until
// the main thread has judged: the last receiver's drop closes the channel, and takes back every
// grant not taken up.

/// A pop and a reserve about to wait. Capacity 1, one item queued. W, an owned reserve, is polled
/// once under a flag; R receives. W's join counts its place before it looks, and the pop loads
/// that count after it moves the head: where W's look missed the pop, the pop reads W's place, and
/// its pass grants W and wakes it.
#[test]
fn mr1_a_pop_and_a_reserve_about_to_wait() {
  model(|| {
    let (tx, rx) = channel(1);
    tx.try_send(Single, 0).unwrap();
    let (flag, waker) = flagged();
    let waiter = {
      let waker = waker.clone();
      let mut reserve = tx.reserve_owned(Single);
      thread::spawn(move || {
        let polled = poll_with(&mut reserve, &waker).map_ok(drop);
        (polled, reserve)
      })
    };
    let receiver = thread::spawn(move || {
      let took = matches!(rx.try_recv(), Ok(Some(_)));
      (took, rx)
    });
    let (took, rx) = receiver.join().unwrap();
    let (polled, mut reserve) = waiter.join().unwrap();
    assert!(took, "the receive took the item");
    if polled.is_pending() {
      assert!(
        flag.0.load(SeqCst),
        "a reserve sleeps beside a free unit, and nobody woke it"
      );
      assert!(
        matches!(poll_with(&mut reserve, &waker), Poll::Ready(Ok(_))),
        "a reserve woken for its unit did not hold it"
      );
    }
    drop((reserve, rx, tx));
  });
}

/// A dropped permit and a reserve about to wait. Capacity 1, the lane's one unit held by an owned
/// permit. W is polled once under a flag; D drops the permit. A unit given back before W's look is
/// in the word it loads; one given back between that load and the step that sets `WAITING` fails
/// that step, and the look runs again; one given back after it reads `WAITING`, and its pass grants
/// W and wakes it.
#[test]
fn mr6_a_dropped_permit_and_a_reserve_about_to_wait() {
  model(|| {
    let (tx, rx) = channel(1);
    let permit = block_on(tx.reserve_owned(Single)).unwrap();
    let (flag, waker) = flagged();
    let waiter = {
      let waker = waker.clone();
      let mut reserve = tx.reserve_owned(Single);
      thread::spawn(move || {
        let polled = poll_with(&mut reserve, &waker).map_ok(drop);
        (polled, reserve)
      })
    };
    let dropper = thread::spawn(move || drop(permit));
    dropper.join().unwrap();
    let (polled, mut reserve) = waiter.join().unwrap();
    if polled.is_pending() {
      assert!(
        flag.0.load(SeqCst),
        "a reserve sleeps beside a free unit, and nobody woke it"
      );
      assert!(
        matches!(poll_with(&mut reserve, &waker), Poll::Ready(Ok(_))),
        "a reserve woken for its unit did not hold it"
      );
    }
    drop((reserve, rx, tx));
  });
}

/// A take and its give-back beside a reserve about to wait. Capacity 2, two items queued. J, an
/// owned reserve, is polled once; R takes a batch of two; S calls `try_reserve`, and drops the
/// permit unsent where it took one. S's take spends room that R's batch made, and its give-back
/// leaves the word as J's look may have read it, so J's step that sets `WAITING` can succeed after
/// both: two units free, and one place queued. The give-back reads the flag clear, then loads the
/// count of places queued; where J's look missed it, that load reads J's place, and its pass
/// grants J before S returns. So where S held a permit and J's poll answered `Pending`, a
/// `try_reserve` made once J and S have returned takes a unit, whether or not R has run its own
/// pass. It is made before R is joined, and judged after the joins.
#[test]
fn mr8_a_take_and_its_give_back_beside_a_reserve_about_to_wait() {
  model(|| {
    let (tx, rx) = channel(2);
    tx.try_send(Single, 0).unwrap();
    tx.try_send(Single, 1).unwrap();
    let mut reserve = tx.reserve_owned(Single);
    let joiner = thread::spawn(move || {
      let polled = poll_once(&mut reserve);
      (polled, reserve)
    });
    let receiver = thread::spawn(move || {
      let mut batch = Vec::new();
      let took = rx.try_recv_many(&mut batch, 2);
      (took, rx)
    });
    let sender = {
      let tx = tx.clone();
      thread::spawn(move || {
        let held = tx.try_reserve(Single).map(drop).is_ok();
        (held, tx)
      })
    };
    let (polled, reserve) = joiner.join().unwrap();
    let (held, s_tx) = sender.join().unwrap();
    // Before R is joined, while its own pass may be owed still.
    let after = (held && polled.is_pending()).then(|| tx.try_reserve(Single).map(drop));
    let (took, rx) = receiver.join().unwrap();
    assert_eq!(took, Ok(2), "the batch took both items");
    if let Some(after) = after {
      assert_eq!(
        after,
        Ok(()),
        "a try_reserve answered `Full` beside a unit that no reserve in line was owed"
      );
    }
    drop((polled, reserve, rx, s_tx, tx));
  });
}

/// A `try_reserve` after two receives. Capacity 2, two items queued. A receives twice, then calls
/// `try_reserve` and drops the permit at once; B, an owned reserve, is polled once by hand. Each of
/// A's receives runs its pass before it returns, so where B counted its place before a receive's
/// load, that pass grants B and clears `WAITING`; and where B counted it after both, B's look comes
/// after both pops, sees the room, and sets no flag. So no flag stands when A calls `try_reserve`,
/// and three units out are fewer than four. Nothing of B is judged: the models of a pop and of a
/// dropped permit judge a reserve that sleeps.
#[test]
fn mr5_a_try_reserve_after_two_receives() {
  model(|| {
    let (tx, rx) = channel(2);
    tx.try_send(Single, 0).unwrap();
    tx.try_send(Single, 1).unwrap();
    let mut reserve = tx.reserve_owned(Single);
    let a = {
      let tx = tx.clone();
      thread::spawn(move || {
        let first = matches!(rx.try_recv(), Ok(Some(_)));
        let second = matches!(rx.try_recv(), Ok(Some(_)));
        let reserved = tx.try_reserve(Single).map(drop);
        (first && second, reserved, rx, tx)
      })
    };
    let b = thread::spawn(move || {
      let polled = poll_once(&mut reserve).map_ok(drop);
      (polled, reserve)
    });
    let (took, reserved, rx, a_tx) = a.join().unwrap();
    let (_, reserve) = b.join().unwrap();
    assert!(took, "both receives took an item");
    assert_eq!(
      reserved,
      Ok(()),
      "a try_reserve after two receives answered `Full`"
    );
    drop((reserve, rx, a_tx, tx));
  });
}

/// A batch of two grants two reserves in line. Capacity 2, two items queued; A and then B are
/// polled once, each under a flag of its own, and both wait. R takes a batch of two; T calls
/// `try_reserve`, and drops the permit at once. Before R's pass `WAITING` refuses T, and after it
/// four units are out of a lane whose `received + capacity` is four. One pass grants A and B: A's
/// waker is taken out, B's wake is left owed, and R delivers both.
#[test]
fn mr2_a_run_grants_two_reserves_in_line() {
  model(|| {
    let (tx, rx) = channel(2);
    tx.try_send(Single, 0).unwrap();
    tx.try_send(Single, 1).unwrap();
    let (a_flag, a_waker) = flagged();
    let (b_flag, b_waker) = flagged();
    let mut a = tx.reserve_owned(Single);
    let mut b = tx.reserve_owned(Single);
    assert!(poll_with(&mut a, &a_waker).is_pending());
    assert!(poll_with(&mut b, &b_waker).is_pending());
    let receiver = thread::spawn(move || {
      let mut batch = Vec::new();
      let took = rx.try_recv_many(&mut batch, 2);
      (took, rx)
    });
    let taker = {
      let tx = tx.clone();
      thread::spawn(move || {
        let taken = tx.try_reserve(Single).map(drop);
        (taken, tx)
      })
    };
    let (took, rx) = receiver.join().unwrap();
    let (taken, t_tx) = taker.join().unwrap();
    assert_eq!(took, Ok(2), "the batch took both items");
    assert_eq!(
      taken,
      Err(TryReserveError::Full),
      "a reserve that never waited passed a reserve in line"
    );
    assert!(
      a_flag.0.load(SeqCst) && b_flag.0.load(SeqCst),
      "a reserve was granted, and nobody woke it"
    );
    assert!(
      matches!(poll_with(&mut a, &a_waker), Poll::Ready(Ok(_))),
      "the older reserve did not hold its unit"
    );
    assert!(
      matches!(poll_with(&mut b, &b_waker), Poll::Ready(Ok(_))),
      "the newer reserve did not hold its unit"
    );
    drop((a, b, rx, t_tx, tx));
  });
}

/// A join behind a line grants nobody. The setup and R are those of the batch that grants two
/// reserves; J is an owned reserve polled once under a flag. J finds `WAITING` set, or no room once
/// A and B are granted: it waits in every schedule, and grants nobody. R's pass grants A and B, in
/// line order. With A's permit dropped, the unit goes to J.
#[test]
fn mr7_a_join_behind_a_line_grants_nobody() {
  model(|| {
    let (tx, rx) = channel(2);
    tx.try_send(Single, 0).unwrap();
    tx.try_send(Single, 1).unwrap();
    let (a_flag, a_waker) = flagged();
    let (b_flag, b_waker) = flagged();
    let mut a = tx.reserve_owned(Single);
    let mut b = tx.reserve_owned(Single);
    assert!(poll_with(&mut a, &a_waker).is_pending());
    assert!(poll_with(&mut b, &b_waker).is_pending());
    let (j_flag, j_waker) = flagged();
    let receiver = thread::spawn(move || {
      let mut batch = Vec::new();
      let took = rx.try_recv_many(&mut batch, 2);
      (took, rx)
    });
    let joiner = {
      let waker = j_waker.clone();
      let mut reserve = tx.reserve_owned(Single);
      thread::spawn(move || {
        let polled = poll_with(&mut reserve, &waker).map_ok(drop);
        (polled, reserve)
      })
    };
    let (took, rx) = receiver.join().unwrap();
    let (polled, mut j) = joiner.join().unwrap();
    assert_eq!(took, Ok(2), "the batch took both items");
    assert!(
      a_flag.0.load(SeqCst) && b_flag.0.load(SeqCst),
      "a reserve in line was granted, and nobody woke it"
    );
    let Poll::Ready(Ok(a_permit)) = poll_with(&mut a, &a_waker) else {
      panic!("the older reserve did not hold its unit");
    };
    let Poll::Ready(Ok(b_permit)) = poll_with(&mut b, &b_waker) else {
      panic!("the newer reserve did not hold its unit");
    };
    assert!(
      polled.is_pending(),
      "a reserve that joined behind others was granted before them"
    );
    assert!(
      poll_with(&mut j, &j_waker).is_pending(),
      "a reserve behind a full lane was granted"
    );
    drop(a_permit);
    assert!(
      j_flag.0.load(SeqCst),
      "a unit given back went to nobody, with a reserve in line"
    );
    assert!(
      matches!(poll_with(&mut j, &j_waker), Poll::Ready(Ok(_))),
      "a reserve woken for its unit did not hold it"
    );
    drop((b_permit, j, a, b, rx, tx));
  });
}

/// Two takers and a popper, through a stale limit. Capacity 1, one item queued, and a flag
/// `popped` that P sets once it has received. T1 and T2 each read the flag, then take a unit,
/// which they keep. A taker that read the flag set has seen the pop, so its load of `received`
/// reads 1, and its limit is 2: it takes where the word still reads one unit out, and is refused
/// only where the other taker's unit is in the word.
///
/// A take holds a handle on the channel, which a refusal hands back. Each taker's is made before
/// any thread runs, and a refused one goes back to the main thread, so that a taker's steps are
/// its read of the flag and its take.
#[test]
fn mr3_two_takers_and_a_popper_through_a_stale_limit() {
  use crate::permit::Unit;

  model(|| {
    let (tx, rx) = channel(1);
    tx.try_send(Single, 0).unwrap();
    let popped = Arc::new(AtomicBool::new(false));
    let handles = (tx.shared_arc().clone(), tx.shared_arc().clone());
    let popper = {
      let popped = popped.clone();
      thread::spawn(move || {
        let _ = rx.try_recv();
        // Stored after the pop: a taker that reads it set has seen the pop.
        popped.store(true, SeqCst);
        rx
      })
    };
    let taker = |tx: Sender<u8>, handle, popped: Arc<AtomicBool>| {
      thread::spawn(move || {
        let saw = popped.load(SeqCst);
        let unit = Unit::try_take(handle, 0, Single);
        (saw, unit, tx)
      })
    };
    let first = taker(tx.clone(), handles.0, popped.clone());
    let second = taker(tx.clone(), handles.1, popped);
    let rx = popper.join().unwrap();
    let (first_saw, first_unit, first_tx) = first.join().unwrap();
    let (second_saw, second_unit, second_tx) = second.join().unwrap();
    assert!(
      first_unit.is_err() || second_unit.is_err(),
      "a lane of capacity 1 held two units"
    );
    if first_saw || second_saw {
      assert!(
        first_unit.is_ok() || second_unit.is_ok(),
        "`Full` was answered of a lane that had room throughout the call"
      );
    }
    drop((first_unit, second_unit, first_tx, second_tx, rx, tx));
  });
}

/// A granted reserve leaves beside a pass. Capacity 1, one item queued; A and then B wait, each
/// under a flag of its own. R receives; D drops A's future. D leaves A queued, and R's pass grants
/// B; or R's pass grants A, and D's leave passes A's unit on to B and clears `WAITING`, B being the
/// last in line. B is woken by the pass, or by the waker the leave answered.
#[test]
fn mr4_a_granted_reserve_leaves_beside_a_pass() {
  model(|| {
    let (tx, rx) = channel(1);
    tx.try_send(Single, 0).unwrap();
    let (_, a_waker) = flagged();
    let (b_flag, b_waker) = flagged();
    let mut a = tx.reserve_owned(Single);
    let mut b = tx.reserve_owned(Single);
    assert!(poll_with(&mut a, &a_waker).is_pending());
    assert!(poll_with(&mut b, &b_waker).is_pending());
    let receiver = thread::spawn(move || {
      let _ = rx.try_recv();
      rx
    });
    let dropper = thread::spawn(move || drop(a));
    let rx = receiver.join().unwrap();
    dropper.join().unwrap();
    assert!(
      b_flag.0.load(SeqCst),
      "the unit of a reserve that left went to nobody"
    );
    let Poll::Ready(Ok(permit)) = poll_with(&mut b, &b_waker) else {
      panic!("a reserve woken for its unit did not hold it");
    };
    assert_eq!(
      tx.try_reserve(Single).map(drop),
      Err(TryReserveError::Full),
      "a unit was passed on, and freed as well"
    );
    drop(permit);
    assert_eq!(
      tx.try_reserve(Single).map(drop),
      Ok(()),
      "the lane lost its unit"
    );
    drop((b, rx, tx));
  });
}

/// A close and a pass settle each grant once. Capacity 1, one item queued; A waits, under a flag.
/// R receives; C closes. The pass and the seal each hold the line's lock. The pass first: A is
/// granted, and the seal closes its place and takes its unit back. The seal first: A's place is
/// closed, and the pass finds nobody queued.
#[test]
fn mc14_a_close_and_a_pass_settle_each_grant_once() {
  model(|| {
    let (tx, rx) = channel(1);
    tx.try_send(Single, 0).unwrap();
    let (flag, waker) = flagged();
    let mut a = tx.reserve_owned(Single);
    assert!(poll_with(&mut a, &waker).is_pending());
    let receiver = thread::spawn(move || {
      let _ = rx.try_recv();
      rx
    });
    let closer = {
      let tx = tx.clone();
      thread::spawn(move || {
        tx.close();
        tx
      })
    };
    let rx = receiver.join().unwrap();
    let c_tx = closer.join().unwrap();
    assert!(
      flag.0.load(SeqCst),
      "a reserve waits in a closed lane, and nobody woke it"
    );
    assert!(
      matches!(poll_with(&mut a, &waker), Poll::Ready(Err(Closed(_)))),
      "a reserve of a closed lane was granted"
    );
    let snapshot = tx.snapshot();
    assert_eq!(
      (
        snapshot.remaining(Single),
        snapshot.reserved(Single),
        snapshot.senders_waiting(Single)
      ),
      (1, 0, 0),
      "a grant not taken up was settled twice, or not at all"
    );
    drop((a, rx, c_tx, tx));
  });
}

/// A reserve about to join beside a close. Capacity 1, one item queued; W, an owned reserve, is
/// polled once under a flag; C closes. A close before W's hold of the line's lock is read there,
/// under the lock, and W joins nothing; one after it closes W's place and wakes it.
#[test]
fn mc15_a_reserve_about_to_join_beside_a_close() {
  model(|| {
    let (tx, rx) = channel(1);
    tx.try_send(Single, 0).unwrap();
    let (flag, waker) = flagged();
    let waiter = {
      let waker = waker.clone();
      let mut reserve = tx.reserve_owned(Single);
      thread::spawn(move || {
        let polled = poll_with(&mut reserve, &waker).map_ok(drop);
        (polled, reserve)
      })
    };
    let closer = {
      let tx = tx.clone();
      thread::spawn(move || {
        tx.close();
        tx
      })
    };
    let (polled, mut reserve) = waiter.join().unwrap();
    let c_tx = closer.join().unwrap();
    match polled {
      Poll::Ready(Err(Closed(_))) => {}
      Poll::Pending => {
        assert!(
          flag.0.load(SeqCst),
          "a reserve waits in a closed lane, and nobody woke it"
        );
        assert!(
          matches!(poll_with(&mut reserve, &waker), Poll::Ready(Err(Closed(_)))),
          "a reserve woken by its lane's close did not read `Closed`"
        );
      }
      Poll::Ready(Ok(())) => panic!("a reserve of a full lane was granted"),
    }
    drop((reserve, c_tx, rx, tx));
  });
}

/// A `closed()` future polled again, and one dropped, between the close's notice and its
/// delivery. Capacity 2: two items queued, whose destructors record, one each, whether A's flag
/// and B's are set; and W, an owned reserve, waiting behind them under a flag of its own. P makes
/// A and B of a sender of its own, and polls each once under its flag; then waits for W's flag;
/// then polls A again and drops B. R drops the last receiver. Its close notifies every future in
/// line and leaves each wake owed in its place; it wakes W before it delivers those wakes, and
/// drops the items last. So P's poll and P's drop come after the notice, as those of a task that a
/// reserve of the same close woke, and race the delivery: each leaves the place, and the wake owed
/// in it, to R. Where A or B joined the line, its flag is set when its item is dropped.
///
/// P's wait yields, a switch that counts no preemption. Its bound on branches is `md1`'s: two
/// futures in the closers' line and a reserve in its own, and one close that delivers to all
/// three.
#[test]
fn mc16_a_closed_future_leaves_the_wake_its_close_owes_it() {
  model_with_branches(20_000, || {
    let (tx, rx) = bounded::<Witness>(NonZeroUsize::new(2).unwrap()).unwrap();
    let (a_flag, a_waker) = flagged();
    let (b_flag, b_waker) = flagged();
    let saw_a = Arc::new(AtomicBool::new(false));
    let saw_b = Arc::new(AtomicBool::new(false));
    let a_item = Witness {
      flag: a_flag,
      saw: saw_a.clone(),
    };
    let b_item = Witness {
      flag: b_flag,
      saw: saw_b.clone(),
    };
    tx.try_send(Single, a_item).unwrap();
    tx.try_send(Single, b_item).unwrap();
    let (w_flag, w_waker) = flagged();
    let mut reserve = tx.reserve_owned(Single);
    assert!(poll_with(&mut reserve, &w_waker).is_pending());
    let poller = {
      let tx = tx.clone();
      thread::spawn(move || {
        let (a_joined, b_joined, answered) = {
          let mut a = tx.closed();
          let mut b = tx.closed();
          let a_joined = poll_with(&mut a, &a_waker).is_pending();
          let b_joined = poll_with(&mut b, &b_waker).is_pending();
          while !w_flag.0.load(SeqCst) {
            thread::yield_now();
          }
          let answered = !a_joined || poll_with(&mut a, &a_waker).is_ready();
          drop(b);
          (a_joined, b_joined, answered)
        };
        (a_joined, b_joined, answered, tx)
      })
    };
    let receiver = thread::spawn(move || drop(rx));
    let (a_joined, b_joined, answered, p_tx) = poller.join().unwrap();
    receiver.join().unwrap();
    assert!(
      answered,
      "a `closed()` future of a closed channel did not answer"
    );
    assert!(
      !a_joined || saw_a.load(SeqCst),
      "a close's wake was dropped by the future it was owed to"
    );
    assert!(
      !b_joined || saw_b.load(SeqCst),
      "a close's wake was dropped by the future it was owed to"
    );
    drop((reserve, p_tx, tx));
  });
}

/// A receive polled again, and one dropped, between a close's notice and its delivery. Capacity
/// 1, its one unit held in an owned permit: the lane is empty, and has no room. W, an owned
/// reserve, waits in the reserve line under a flag of its own. P takes the receiver, and polls A
/// and B, two receives, once each under a flag of its own: both join the arrivals line. Then it
/// waits for W's flag, and polls A again and drops B. C waits for P's two polls, and closes. Its
/// close notifies every receive in line and leaves each wake owed in its place, and it wakes W
/// before it delivers those wakes. So P's poll and P's drop come after the notice, as those of a
/// task that a reserve of the same close woke, and race the delivery: each leaves the line, and
/// leaves its place, with the wake owed in it, to C. Both flags are set by the time C's close
/// returns.
///
/// P's wait and C's each yield, a switch that counts no preemption. Its bound on branches is
/// `md1`'s, as `mc16`'s is: two receives in the arrivals line and a reserve in its own, and one
/// close that delivers to all three.
#[test]
fn mc17_a_receive_leaves_the_wake_its_close_owes_it() {
  model_with_branches(20_000, || {
    let (tx, rx) = channel(1);
    let permit = block_on(tx.reserve_owned(Single)).unwrap();
    let (a_flag, a_waker) = flagged();
    let (b_flag, b_waker) = flagged();
    let (w_flag, w_waker) = flagged();
    let mut reserve = tx.reserve_owned(Single);
    assert!(poll_with(&mut reserve, &w_waker).is_pending());
    let polled = Arc::new(AtomicBool::new(false));
    let poller = {
      let polled = polled.clone();
      thread::spawn(move || {
        let (a_joined, b_joined, ended) = {
          let mut a = rx.recv();
          let mut b = rx.recv();
          let a_joined = poll_with(&mut a, &a_waker).is_pending();
          let b_joined = poll_with(&mut b, &b_waker).is_pending();
          polled.store(true, SeqCst);
          while !w_flag.0.load(SeqCst) {
            thread::yield_now();
          }
          let ended = matches!(poll_with(&mut a, &a_waker), Poll::Ready(Err(Ended(_))));
          drop(b);
          (a_joined, b_joined, ended)
        };
        (a_joined, b_joined, ended, rx)
      })
    };
    let closer = {
      let tx = tx.clone();
      thread::spawn(move || {
        while !polled.load(SeqCst) {
          thread::yield_now();
        }
        tx.close();
        (a_flag.0.load(SeqCst), b_flag.0.load(SeqCst), tx)
      })
    };
    let (a_joined, b_joined, ended, rx) = poller.join().unwrap();
    let (saw_a, saw_b, c_tx) = closer.join().unwrap();
    assert!(
      a_joined && b_joined,
      "a receive of an open, empty lane did not wait"
    );
    assert!(
      ended,
      "a receive of a closed, empty lane did not read `Ended`"
    );
    assert!(
      saw_a,
      "a close's wake was dropped by the receive it was owed to"
    );
    assert!(
      saw_b,
      "a close's wake was dropped by the receive it was owed to"
    );
    drop((reserve, permit, rx, c_tx, tx));
  });
}

/// An item whose destructor records whether a flag was set when it ran.
struct Witness {
  flag: std::sync::Arc<Flag>,
  saw: Arc<AtomicBool>,
}

impl Drop for Witness {
  fn drop(&mut self) {
    self.saw.store(self.flag.0.load(SeqCst), SeqCst);
  }
}

/// A waker that yields the thread it runs on when it is woken: under loom, a switch to another
/// thread that counts no preemption.
struct Yields;

impl std::task::Wake for Yields {
  fn wake(self: std::sync::Arc<Self>) {
    thread::yield_now();
  }
}

/// A give-back beside the last receiver's close. Capacity 3: one item queued, whose destructor
/// records whether C's flag is set, and two units held in owned permits; reserves A, B and C, each
/// polled once, wait in that order, C under a flag. P drops one permit; R drops the other, then the
/// last receiver, which the room's other models keep: its close is what this one judges.
///
/// Where both units are back before P's pass, that pass grants A and B: it takes A's waker out, and
/// leaves B's wake owed. R's drop then seals the lane, which closes C's place and leaves its wake
/// owed in the same line. From the seal on, every wake owed there is R's to deliver: P's dispatch
/// reads the seal under the line's lock before it takes a chunk, and stops. So R wakes C before it
/// drops the item. The units go back on two threads because a give-back runs its own pass before it
/// returns: on one thread, no pass would find two units back.
///
/// A's and B's wakers yield the thread they run on, as a waker may. Under loom a yield is a switch
/// that counts no preemption, so P's two pauses, after A's wake before its dispatch and after B's
/// wake before C's, cost none, and the history fits the bound.
#[test]
fn mr9_a_give_back_beside_the_last_receivers_close() {
  model(|| {
    let (tx, rx) = bounded::<Witness>(NonZeroUsize::new(3).unwrap()).unwrap();
    let (c_flag, c_waker) = flagged();
    let saw = Arc::new(AtomicBool::new(false));
    let item = Witness {
      flag: c_flag,
      saw: saw.clone(),
    };
    tx.try_send(Single, item).unwrap();
    let first = block_on(tx.reserve_owned(Single)).unwrap();
    let second = block_on(tx.reserve_owned(Single)).unwrap();
    let yields = Waker::from(std::sync::Arc::new(Yields));
    let mut a = tx.reserve_owned(Single);
    let mut b = tx.reserve_owned(Single);
    let mut c = tx.reserve_owned(Single);
    assert!(poll_with(&mut a, &yields).is_pending());
    assert!(poll_with(&mut b, &yields).is_pending());
    assert!(poll_with(&mut c, &c_waker).is_pending());
    let dropper = thread::spawn(move || drop(first));
    let receiver = thread::spawn(move || {
      drop(second);
      drop(rx);
    });
    dropper.join().unwrap();
    receiver.join().unwrap();
    assert!(
      saw.load(SeqCst),
      "a close's wake ran after the destructor of an item it dropped"
    );
    drop((a, b, c, tx));
  });
}

/// A reserve polled again beside the last receiver's close. Capacity 1: one item queued, whose
/// destructor records whether W's flag is set; W, an owned reserve, waits behind it under that
/// flag. P polls W again, with the same waker; R drops the last receiver, which seals the lane,
/// closes W's place and leaves its wake owed there. Where P reads the seal clear and takes the
/// line's lock after the seal, it finds W's place closed, and leaves the place, and the wake owed
/// in it, to R. So in every schedule R wakes W before it drops the item, and W is counted as
/// waiting until P's poll ends its wait, and once.
///
/// A reserve dropped in P's place is no law here: one dropped before the seal leaves with its
/// place and its waker, and nobody owes it a wake, so no reading after the fact tells it from a
/// drop that read the seal clear and found its place closed. The reserves' unit laws stand that
/// drop beside a close by hand.
#[test]
fn mr10_a_reserve_polled_again_beside_the_last_receivers_close() {
  model(|| {
    let (tx, rx) = bounded::<Witness>(NonZeroUsize::MIN).unwrap();
    let (flag, waker) = flagged();
    let saw = Arc::new(AtomicBool::new(false));
    let item = Witness {
      flag,
      saw: saw.clone(),
    };
    tx.try_send(Single, item).unwrap();
    let mut reserve = tx.reserve_owned(Single);
    assert!(poll_with(&mut reserve, &waker).is_pending());
    let poller = thread::spawn(move || {
      let polled = poll_with(&mut reserve, &waker).map_ok(drop);
      (polled, reserve)
    });
    let receiver = thread::spawn(move || drop(rx));
    let (polled, reserve) = poller.join().unwrap();
    receiver.join().unwrap();
    assert!(
      saw.load(SeqCst),
      "a close's wake was dropped by the reserve it was owed to"
    );
    assert_eq!(
      tx.snapshot().senders_waiting(Single),
      usize::from(polled.is_pending()),
      "a reserve whose place was closed is counted as waiting, or counted out twice"
    );
    drop((reserve, tx));
  });
}
