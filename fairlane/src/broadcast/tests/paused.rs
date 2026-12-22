//! Laws of a reserve that spans a change of the set paused inside its hold: a change that takes a
//! subscriber out, whose mark can be read, and whose list without that subscriber is not installed
//! yet. On real threads: the reserve stands still on a thread of its own, its snapshot taken, and
//! this thread stands as the change, holding the fan-out's lock, until the reserve has answered or
//! has come to that lock for the present set.

use std::{
  sync::mpsc,
  task::Wake,
  thread,
  time::{Duration, Instant},
};

use super::*;

/// A waker whose first wake stands its thread still: it tells `paused`, and returns once `resume`
/// is told to go on, or is gone.
struct Standstill {
  paused: mpsc::Sender<()>,
  resume: StdMutex<Option<mpsc::Receiver<()>>>,
}

impl Wake for Standstill {
  fn wake(self: StdArc<Self>) {
    self.wake_by_ref();
  }

  fn wake_by_ref(self: &StdArc<Self>) {
    let resume = self.resume.lock().unwrap().take();
    if let Some(resume) = resume {
      let _ = self.paused.send(());
      let _ = resume.recv();
    }
  }
}

/// How X leaves while the reserve stands beside it.
#[derive(Clone, Copy)]
enum Leaving {
  /// A departure, recorded as a send records one that finds a lane of X closed.
  Departure,
  /// An `unsubscribe`.
  Unsubscribe,
}

/// What a history leaves: the broadcast, the reserve's answer, W's id, and X.
struct Spanned {
  broadcast: Broadcast<u32>,
  answer: Result<(), TryReserveError>,
  w: SubscriberId,
  x: Sub<u32>,
}

/// The history. Two channels of capacity 2, W and X in the fan-out's order, X holding `queued`
/// items. X subscribes, and a permit P is granted on it; W, closed, subscribes after, so P's
/// snapshot is X alone. A place whose waker stands its thread still waits in the list of waiting
/// sends.
///
/// - **R reserves without waiting,** on a thread of its own. Its walk meets W first, closed, and
///   records W's departure itself: R's snapshot is then X alone, and the wake that W's departure
///   owes, which R runs after the lock, stands R still.
/// - **X leaves,** paused inside the change's hold, as `leaving` says: X's mark is set, and the
///   list without X is not installed. P's send passes X over, and answers that no subscriber took
///   its item. Then a sender of X's own sends `fills` items to X.
/// - **R goes on,** while this thread still holds the change's lock, until R has answered or has
///   come to the lock for the present set. Then the change ends.
fn spanning(leaving: Leaving, queued: u32, fills: u32) -> Spanned {
  let mut channels = [
    bounded::<u32>(cap(2)).unwrap(),
    bounded::<u32>(cap(2)).unwrap(),
  ];
  channels.sort_by_key(|(tx, _)| tx.shared().address());
  let [(w_tx, w_rx), (x_tx, x_rx)] = channels;
  let broadcast = Broadcast::<u32>::new();
  let x_id = broadcast.subscribe(x_tx.clone()).unwrap();
  for item in 0..queued {
    x_tx.try_send(Single, item).unwrap();
  }
  let permit = broadcast.try_reserve(Single).unwrap();
  assert!(w_rx.close());
  let w_id = broadcast.subscribe(w_tx).unwrap();
  assert_eq!(broadcast.order(), [w_id, x_id]);

  let (told, paused) = mpsc::channel();
  let (resume, resumed) = mpsc::channel::<()>();
  let standstill = StdArc::new(Standstill {
    paused: told,
    resume: StdMutex::new(Some(resumed)),
  });
  broadcast.listen_by_hand(vec![core::task::Waker::from(standstill)]);

  let answer = thread::scope(|scope| {
    let reserving = scope.spawn(|| broadcast.try_reserve(Single).map(drop));
    paused
      .recv_timeout(Duration::from_secs(5))
      .expect("the reserve stood still at the wake of W's departure");
    assert_eq!(
      broadcast.order(),
      [x_id],
      "the reserve recorded W's departure: its snapshot is X alone"
    );
    let before = broadcast.reconciles();
    let during = || {
      assert_eq!(
        permit.send(7),
        Err(SendError(7)),
        "P's send passed X over, and no subscriber took its item"
      );
      for item in 0..fills {
        x_tx.try_send(Single, 10 + item).unwrap();
      }
      drop(resume);
      let deadline = Instant::now() + Duration::from_secs(5);
      while !reserving.is_finished() && broadcast.reconciles() == before {
        assert!(
          Instant::now() < deadline,
          "the reserve neither answered nor came to the lock"
        );
        thread::sleep(Duration::from_millis(1));
      }
    };
    let ended = match leaving {
      Leaving::Departure => broadcast.depart_by_hand(x_id, during),
      Leaving::Unsubscribe => broadcast.unsubscribe_by_hand(x_id, during),
    };
    assert!(ended.is_some(), "X was a subscriber");
    reserving.join().unwrap()
  });
  Spanned {
    broadcast,
    answer,
    w: w_id,
    x: Sub {
      id: x_id,
      tx: x_tx,
      rx: x_rx,
    },
  }
}

/// `Full` is answered of no channel that left. X has room while it is a subscriber: P holds one
/// unit of its two. X departs, P's send passes it over, and X is filled only after that answer.
/// R's snapshot, taken before, held X. X was full at no instant at which it was a subscriber, so
/// no instant of R's call explains `Full`: R answers that the broadcast has no subscriber.
#[cfg_attr(miri, ignore = "real threads and a timeout")]
#[test]
fn a_reserve_that_spans_a_departure_answers_full_of_no_channel_that_left() {
  let spanned = spanning(Leaving::Departure, 0, 2);
  assert_eq!(
    spanned.answer,
    Err(TryReserveError::NoSubscribers),
    "a reserve that never waits answered `Full` of a channel that had left"
  );
  assert_eq!(
    reading(&spanned.x),
    (2, 0, 0, 0),
    "X holds its two items, and no unit of it is held"
  );
  let broadcast = &spanned.broadcast;
  assert_eq!(
    (broadcast.take_departed(), broadcast.take_departed()),
    (Some(spanned.w), Some(spanned.x.id))
  );
  assert_eq!(broadcast.take_departed(), None);
  assert_eq!(broadcast.subscriber_count(), 0);
}

/// No room is granted in a channel that left: the same history, with X full while it is a
/// subscriber, one item queued beside P's unit. X departs, and P's send passes it over and gives
/// its unit back, so X's only room came after its departure. R's snapshot, taken before, held X.
/// No instant of R's call explains a permit over X: R answers that the broadcast has no
/// subscriber, and holds no unit of X.
#[cfg_attr(miri, ignore = "real threads and a timeout")]
#[test]
fn a_reserve_that_spans_a_departure_takes_no_room_in_a_channel_that_left() {
  let spanned = spanning(Leaving::Departure, 1, 0);
  assert_eq!(
    spanned.answer,
    Err(TryReserveError::NoSubscribers),
    "a reserve that never waits was granted room in a channel that had left"
  );
  assert_eq!(
    reading(&spanned.x),
    (1, 0, 1, 0),
    "X holds its item, and P's unit is back"
  );
  let broadcast = &spanned.broadcast;
  assert_eq!(
    (broadcast.take_departed(), broadcast.take_departed()),
    (Some(spanned.w), Some(spanned.x.id))
  );
  assert_eq!(broadcast.take_departed(), None);
  assert_eq!(broadcast.subscriber_count(), 0);
}

/// `Full` is answered of no channel that was taken out: the first law's history, with an
/// `unsubscribe` of X in the place of its departure. P's send, which overlaps the `unsubscribe`,
/// passes X over, so the `unsubscribe` has taken effect by its answer; and X, filled only after
/// that, was full at no instant at which it was a subscriber. R answers that the broadcast has no
/// subscriber, and only W's departure is named.
#[cfg_attr(miri, ignore = "real threads and a timeout")]
#[test]
fn a_reserve_that_spans_an_unsubscribe_answers_full_of_no_channel_that_left() {
  let spanned = spanning(Leaving::Unsubscribe, 0, 2);
  assert_eq!(
    spanned.answer,
    Err(TryReserveError::NoSubscribers),
    "a reserve that never waits answered `Full` of a channel that was taken out"
  );
  assert_eq!(reading(&spanned.x), (2, 0, 0, 0));
  let broadcast = &spanned.broadcast;
  assert_eq!(
    (broadcast.take_departed(), broadcast.take_departed()),
    (Some(spanned.w), None),
    "an `unsubscribe` is no departure"
  );
  assert_eq!(broadcast.subscriber_count(), 0);
}

/// A mark that follows an install of the same hold withdraws the set's version again. Three
/// subscribers. One hold takes the first out, installs the list without it, and takes the second
/// out; inside the hold, after that second mark, the version reads no list's address. Once the
/// hold has ended, the third is the set, the version is a list's, and the lock is free.
#[test]
fn a_mark_after_an_install_withdraws_the_version_again() {
  let (broadcast, subs) = fanout::<u32>(&[1, 1, 1]);
  let between =
    broadcast.leave_twice_by_hand(subs[0].id, subs[1].id, || broadcast.version_is_a_lists());
  assert!(
    !between,
    "the version read a list's address while a subscriber was marked in the hold"
  );
  assert_eq!(broadcast.order(), [subs[2].id]);
  assert!(broadcast.version_is_a_lists());
  assert!(broadcast.lock_is_free());
}
