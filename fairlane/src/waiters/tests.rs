use std::{
  sync::{
    Arc,
    atomic::{AtomicUsize, Ordering::SeqCst},
  },
  task::{Wake, Waker},
};

use super::*;

/// One task's count of wakes.
struct Task(AtomicUsize);

impl Wake for Task {
  fn wake(self: Arc<Self>) {
    self.0.fetch_add(1, SeqCst);
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.0.fetch_add(1, SeqCst);
  }
}

/// Tasks numbered from 0. A waker is told apart by waking it and seeing whose count moved:
/// `Waker::will_wake` is best effort, and under Miri a clone need not `will_wake` its original.
struct Tasks(Vec<Arc<Task>>);

impl Tasks {
  fn new(count: usize) -> Self {
    Self(
      (0..count)
        .map(|_| Arc::new(Task(AtomicUsize::new(0))))
        .collect(),
    )
  }

  fn waker(&self, task: usize) -> Waker {
    Waker::from(self.0[task].clone())
  }

  /// The task `waker` wakes.
  fn which(&self, waker: &Waker) -> usize {
    let before: Vec<usize> = self.0.iter().map(|task| task.0.load(SeqCst)).collect();
    waker.wake_by_ref();
    self
      .0
      .iter()
      .zip(before)
      .position(|(task, before)| task.0.load(SeqCst) != before)
      .expect("the waker belongs to one of the tasks")
  }

  /// The tasks a notice to all left owed, in order, every owed waker taken out.
  fn owed(&self, waiters: &mut Waiters) -> Vec<usize> {
    let mut owed = Vec::new();
    loop {
      let mut chunk: [Option<Waker>; 2] = [None, None];
      let taken = waiters.take_owed(&mut chunk);
      owed.extend(
        chunk[..taken]
          .iter()
          .map(|waker| self.which(waker.as_ref().expect("an owed place holds its waker"))),
      );
      if taken < chunk.len() {
        return owed;
      }
    }
  }

  /// The task of the oldest waiter in line, which `notify_oldest` notifies.
  fn notify(&self, waiters: &mut Waiters) -> usize {
    let woken = waiters
      .notify_oldest()
      .expect("someone is in line")
      .expect("a waiter in line has its waker");
    self.which(&woken)
  }
}

/// Puts `waker` in line as the queues' owners do: room first, then the waiter.
fn insert(waiters: &mut Waiters, waker: Waker) -> Key {
  waiters.make_room();
  waiters.insert(waker, ())
}

#[test]
fn room_is_made_only_where_no_freed_place_is_left() {
  let tasks = Tasks::new(2);
  let mut waiters = Waiters::new();
  let first = insert(&mut waiters, tasks.waker(0));
  let _ = waiters.remove(first);
  let capacity = waiters.slots.capacity();
  waiters.make_room();
  assert_eq!(
    waiters.slots.capacity(),
    capacity,
    "a freed place needs no room"
  );
  let second = insert(&mut waiters, tasks.waker(1));
  assert_eq!(waiters.slots.len(), 1);
  let _ = waiters.remove(second);
}

#[test]
fn notifies_oldest_first() {
  let tasks = Tasks::new(3);
  let mut waiters = Waiters::new();
  let keys: Vec<Key> = (0..3)
    .map(|task| insert(&mut waiters, tasks.waker(task)))
    .collect();
  assert_eq!(waiters.queued(), 3);
  for (task, key) in keys.iter().enumerate() {
    assert_eq!(tasks.notify(&mut waiters), task, "notified in its turn");
    assert_eq!(waiters.state(key), State::Notified);
  }
  assert!(waiters.notify_oldest().is_none());
  assert_eq!((waiters.queued(), waiters.notified()), (0, 3));
  for key in keys {
    assert!(matches!(waiters.remove(key), (State::Notified, None)));
  }
  assert_eq!(waiters.notified(), 0);
}

#[test]
fn a_waiter_leaves_from_the_middle_of_the_line() {
  let tasks = Tasks::new(3);
  let mut waiters = Waiters::new();
  let mut keys: Vec<Option<Key>> = (0..3)
    .map(|task| Some(insert(&mut waiters, tasks.waker(task))))
    .collect();
  let (state, waker) = waiters.remove(keys[1].take().unwrap());
  assert_eq!(state, State::Queued);
  assert_eq!(tasks.which(&waker.unwrap()), 1, "its own waker comes back");
  assert_eq!(waiters.queued(), 2);
  assert_eq!(tasks.notify(&mut waiters), 0);
  assert_eq!(tasks.notify(&mut waiters), 2);
  assert!(waiters.notify_oldest().is_none());
}

#[test]
fn a_freed_place_is_used_again_and_goes_to_the_back() {
  let tasks = Tasks::new(3);
  let mut waiters = Waiters::new();
  let first = insert(&mut waiters, tasks.waker(0));
  let second = insert(&mut waiters, tasks.waker(1));
  let _ = waiters.remove(first);
  let third = insert(&mut waiters, tasks.waker(2));
  assert_eq!(waiters.slots.len(), 2, "the freed place is used again");
  assert_eq!(tasks.notify(&mut waiters), 1);
  assert_eq!(tasks.notify(&mut waiters), 2);
  let _ = (waiters.remove(second), waiters.remove(third));
}

#[test]
fn close_all_closes_every_waiter_and_counts_the_notified() {
  let tasks = Tasks::new(4);
  let mut waiters = Waiters::new();
  let keys: Vec<Key> = (0..4)
    .map(|task| insert(&mut waiters, tasks.waker(task)))
    .collect();
  let _ = waiters.notify_oldest();
  assert_eq!(waiters.close_all(), 1, "one grant to settle");
  assert_eq!(
    tasks.owed(&mut waiters),
    [1, 2, 3],
    "the waiters still in line are owed a wake"
  );
  assert_eq!((waiters.queued(), waiters.notified()), (0, 0));
  assert!(waiters.notify_oldest().is_none());
  for key in keys {
    assert!(matches!(waiters.remove(key), (State::Closed, None)));
  }
}

#[test]
fn notify_all_notifies_the_line_in_order() {
  let tasks = Tasks::new(3);
  let mut waiters = Waiters::new();
  let keys: Vec<Key> = (0..3)
    .map(|task| insert(&mut waiters, tasks.waker(task)))
    .collect();
  waiters.notify_all();
  assert_eq!((waiters.queued(), waiters.notified()), (0, 3));
  assert_eq!(tasks.owed(&mut waiters), [0, 1, 2]);
  for key in keys {
    assert_eq!(waiters.state(&key), State::Notified);
    let _ = waiters.remove(key);
  }
}

#[test]
fn a_stored_waker_is_replaced_and_handed_back() {
  let tasks = Tasks::new(2);
  let mut waiters = Waiters::new();
  let key = insert(&mut waiters, tasks.waker(0));
  assert!(
    !waiters.will_wake(&key, &tasks.waker(1)),
    "another task's waker never will-wakes"
  );
  let replaced = waiters.set_waker(&key, tasks.waker(1)).unwrap();
  assert_eq!(tasks.which(&replaced), 0);
  let (state, stored) = waiters.remove(key);
  assert_eq!(state, State::Queued);
  assert_eq!(tasks.which(&stored.unwrap()), 1);
}

#[test]
fn a_notice_to_all_needs_no_memory_and_dispatch_wakes_every_chunk() {
  let count = 2 * CHUNK + 3;
  let tasks = Tasks::new(count);
  let line = Mutex::new(Waiters::new());
  let keys: Vec<Key> = (0..count)
    .map(|task| insert(&mut lock(&line), tasks.waker(task)))
    .collect();
  let capacity = lock(&line).slots.capacity();
  lock(&line).close_all();
  assert_eq!(
    lock(&line).slots.capacity(),
    capacity,
    "a close allocates nothing"
  );
  let mut wakes = Wakes::new();
  dispatch(&line, None, &mut wakes);
  wakes.finish();
  for (task, woken) in tasks.0.iter().enumerate() {
    assert_eq!(woken.0.load(SeqCst), 1, "task {task} is woken once");
  }
  let mut line = lock(&line);
  for key in keys {
    assert!(matches!(line.remove(key), (State::Closed, None)));
  }
}

#[test]
fn a_waiter_that_leaves_before_its_owed_wake_takes_its_waker_and_the_rest_stay_owed() {
  let tasks = Tasks::new(3);
  let mut waiters = Waiters::new();
  let mut keys: Vec<Key> = (0..3)
    .map(|task| insert(&mut waiters, tasks.waker(task)))
    .collect();
  waiters.notify_all();
  let (state, waker) = waiters.remove(keys.remove(1));
  assert_eq!(state, State::Notified);
  assert_eq!(tasks.which(&waker.expect("its own waker comes back")), 1);
  assert_eq!(waiters.notified(), 2);
  assert_eq!(tasks.owed(&mut waiters), [0, 2]);
  // A close after the notice to all settles the grants without owing a second wake.
  assert_eq!(waiters.close_all(), 2);
  assert!(tasks.owed(&mut waiters).is_empty());
  for key in keys {
    assert!(matches!(waiters.remove(key), (State::Closed, None)));
  }
}

/// A notice to the oldest waiter that leaves its wake owed: the waiter is out of the line and
/// `Notified`, counted as notified, and its waker comes out through `take_owed` once.
#[test]
fn an_owed_notice_wakes_through_take_owed_once() {
  let tasks = Tasks::new(2);
  let mut waiters = Waiters::new();
  let first = insert(&mut waiters, tasks.waker(0));
  let second = insert(&mut waiters, tasks.waker(1));
  assert!(waiters.notify_oldest_owed());
  assert_eq!(waiters.state(&first), State::Notified);
  assert_eq!((waiters.queued(), waiters.notified()), (1, 1));
  assert_eq!(
    tasks.owed(&mut waiters),
    [0],
    "the oldest waiter's wake is owed"
  );
  assert!(tasks.owed(&mut waiters).is_empty(), "and comes out once");
  assert!(matches!(waiters.remove(first), (State::Notified, None)));
  assert_eq!(waiters.notified(), 0);
  assert!(matches!(waiters.remove(second), (State::Queued, Some(_))));
}

/// A holder polled before its owed wake reaches it takes its place off the owed list, and its
/// waker is answered, to be dropped: nothing is owed after it.
#[test]
fn a_holder_that_collects_first_takes_its_owed_wake_with_it() {
  let tasks = Tasks::new(2);
  let mut waiters = Waiters::new();
  let first = insert(&mut waiters, tasks.waker(0));
  let second = insert(&mut waiters, tasks.waker(1));
  assert!(waiters.notify_oldest_owed());
  let (state, waker) = waiters.remove(first);
  assert_eq!(state, State::Notified);
  assert_eq!(tasks.which(&waker.expect("its own waker comes back")), 0);
  assert_eq!(waiters.notified(), 0);
  assert!(
    tasks.owed(&mut waiters).is_empty(),
    "nothing is owed once its holder took it"
  );
  let _ = waiters.remove(second);
}

/// A close turns a notified waiter whose wake is owed `Closed`, counts it among the grants not
/// taken up, and leaves its wake owed: every wake then comes out once, that one first.
#[test]
fn a_close_turns_an_owed_notice_closed_and_leaves_its_wake_owed() {
  let tasks = Tasks::new(2);
  let mut waiters = Waiters::new();
  let keys: Vec<Key> = (0..2)
    .map(|task| insert(&mut waiters, tasks.waker(task)))
    .collect();
  assert!(waiters.notify_oldest_owed());
  assert_eq!(waiters.close_all(), 1, "one grant to settle");
  assert_eq!(waiters.state(&keys[0]), State::Closed);
  assert_eq!(
    tasks.owed(&mut waiters),
    [0, 1],
    "the owed notice's wake, then the line's"
  );
  for key in keys {
    assert!(matches!(waiters.remove(key), (State::Closed, None)));
  }
}

/// A waiter that leaves while a notice to all owes its wake leaves the place and the waker where
/// they are, for the dispatch: it answers no waker, and counts as notified no more. A waiter that
/// joins meanwhile takes another place. The dispatch takes the wake out once, and frees the place,
/// which the next waiter to join takes.
#[test]
fn a_waiter_that_leaves_while_its_wake_is_owed_leaves_it_to_the_dispatch() {
  let tasks = Tasks::new(3);
  let mut waiters = Waiters::new();
  let first = insert(&mut waiters, tasks.waker(0));
  waiters.notify_all();
  assert!(
    waiters.leave(first).is_none(),
    "a wake owed in its place was taken out by its holder"
  );
  assert_eq!((waiters.queued(), waiters.notified()), (0, 0));
  let second = insert(&mut waiters, tasks.waker(1));
  assert_eq!(
    waiters.slots.len(),
    2,
    "a waiter took a place whose wake is owed"
  );
  assert_eq!(
    tasks.owed(&mut waiters),
    [0],
    "the wake owed in the place that was left"
  );
  assert!(tasks.owed(&mut waiters).is_empty(), "and it comes out once");
  let third = insert(&mut waiters, tasks.waker(2));
  assert_eq!(
    waiters.slots.len(),
    2,
    "a place left owed was not freed once its wake was out"
  );
  let _ = (waiters.remove(second), waiters.remove(third));
}

/// A waiter that leaves with no wake owed in its place frees it at once, as `remove` does, and
/// answers the waker it still held: none, where a notice to it took the waker out, and its own,
/// where it is in line.
#[test]
fn a_waiter_that_leaves_with_no_wake_owed_frees_its_place() {
  let tasks = Tasks::new(2);
  let mut waiters = Waiters::new();
  let first = insert(&mut waiters, tasks.waker(0));
  let second = insert(&mut waiters, tasks.waker(1));
  assert_eq!(tasks.notify(&mut waiters), 0);
  assert!(
    waiters.leave(first).is_none(),
    "the notice took the waker out"
  );
  let waker = waiters
    .leave(second)
    .expect("a waiter in line holds its waker");
  assert_eq!(tasks.which(&waker), 1, "its own waker comes back");
  assert_eq!((waiters.queued(), waiters.notified()), (0, 0));
  let third = insert(&mut waiters, tasks.waker(0));
  assert_eq!(waiters.slots.len(), 2, "both places were freed");
  let _ = waiters.remove(third);
}

/// The count of the owed list follows the list: a notice that leaves its wake owed adds its place,
/// a notice to all and a close add the line, a holder that collects first takes its place off, a
/// holder that leaves while its wake is owed leaves the place counted, and each waker taken out
/// takes its place off.
#[test]
fn the_owed_count_follows_the_owed_list() {
  let tasks = Tasks::new(5);
  let mut waiters = Waiters::new();
  let mut keys: Vec<Option<Key>> = (0..4)
    .map(|task| Some(insert(&mut waiters, tasks.waker(task))))
    .collect();
  assert_eq!(waiters.owed(), 0);
  assert!(waiters.notify_oldest_owed());
  assert_eq!(waiters.owed(), 1, "a notice that leaves its wake owed");
  let _ = waiters.remove(keys[1].take().unwrap());
  assert_eq!(waiters.owed(), 1, "a place that leaves the line");
  waiters.notify_all();
  assert_eq!(waiters.owed(), 3, "a notice to all");
  let _ = waiters.remove(keys[0].take().unwrap());
  assert_eq!(waiters.owed(), 2, "a holder that collects first");
  assert!(waiters.leave(keys[2].take().unwrap()).is_none());
  assert_eq!(
    waiters.owed(),
    2,
    "a holder that leaves while its wake is owed"
  );
  let mut chunk: [Option<Waker>; 1] = [None];
  assert_eq!(waiters.take_owed(&mut chunk), 1);
  assert_eq!(tasks.which(chunk[0].as_ref().unwrap()), 2);
  assert_eq!(waiters.owed(), 1, "a waker taken out");
  let fifth = insert(&mut waiters, tasks.waker(4));
  assert_eq!(
    waiters.close_all(),
    1,
    "the owed notice is a grant to settle"
  );
  assert_eq!(waiters.owed(), 2, "a close");
  assert_eq!(tasks.owed(&mut waiters), [3, 4]);
  assert_eq!(waiters.owed(), 0);
  for key in keys.into_iter().flatten().chain([fifth]) {
    assert!(matches!(waiters.remove(key), (State::Closed, None)));
  }
}

/// A drain that reaches what it saw takes no more places than its first look found owed, over as
/// many chunks as they fill: the places left owed after that look stay owed here, where no other
/// drain took any. Here `each` leaves a chunk more places owed when it is handed the first waker,
/// as a later pass would; a drain that reaches all takes them too.
#[test]
fn a_drain_that_reaches_what_it_saw_takes_no_place_left_owed_after_its_look() {
  for (reach, reached) in [(Reach::Seen, CHUNK + 1), (Reach::All, 2 * CHUNK + 1)] {
    let tasks = Tasks::new(2 * CHUNK + 1);
    let line = Mutex::new(Waiters::new());
    let mut keys: Vec<Key> = (0..=CHUNK)
      .map(|task| insert(&mut lock(&line), tasks.waker(task)))
      .collect();
    lock(&line).notify_all();
    let mut woken = Vec::new();
    drain_owed(
      &line,
      None,
      || false,
      reach,
      |waker| {
        if woken.is_empty() {
          let mut waiters = lock(&line);
          for task in CHUNK + 1..2 * CHUNK + 1 {
            keys.push(insert(&mut waiters, tasks.waker(task)));
          }
          waiters.notify_all();
        }
        woken.push(tasks.which(&waker));
      },
    );
    assert_eq!(
      woken,
      (0..reached).collect::<Vec<_>>(),
      "the drain took the places owed, oldest first, up to its reach"
    );
    let mut waiters = lock(&line);
    assert_eq!(
      waiters.owed(),
      2 * CHUNK + 1 - reached,
      "the places left owed after the first look stay owed"
    );
    assert_eq!(
      tasks.owed(&mut waiters),
      (reached..2 * CHUNK + 1).collect::<Vec<_>>()
    );
    for key in keys {
      assert!(matches!(waiters.remove(key), (State::Notified, None)));
    }
  }
}
