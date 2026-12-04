use core::panic::AssertUnwindSafe;
use std::{
  panic::catch_unwind,
  sync::{Arc, atomic::Ordering::SeqCst},
};

use super::*;
use crate::testing::Faults;

/// P-4: `wake_into` runs every waker kept through the caller's `Wakes`, and raises nothing. Three
/// wakers are kept, and the second's `wake` panics: the call returns, each waker was woken once,
/// and the panic is the caller's to raise, by its `finish`.
#[test]
fn wake_into_runs_every_waker_and_raises_nothing() {
  let tasks: [Arc<Faults>; 3] = core::array::from_fn(|_| Arc::new(Faults::default()));
  let mut staged = Staged::new();
  for task in &tasks {
    staged.keep(Some(task.waker()));
  }
  tasks[1].wake_panics.store(true, SeqCst);

  let mut wakes = Wakes::new();
  let returned = catch_unwind(AssertUnwindSafe(|| staged.wake_into(&mut wakes)));
  tasks[1].wake_panics.store(false, SeqCst);
  assert!(
    returned.is_ok(),
    "`wake_into` raised a waker's panic itself"
  );
  for (task, woken) in tasks.iter().enumerate() {
    assert_eq!(woken.wakes.load(SeqCst), 1, "waker {task} is woken once");
  }
  let raised = catch_unwind(AssertUnwindSafe(move || wakes.finish()));
  assert!(
    raised.is_err(),
    "the caller's `finish` raises the waker's panic"
  );
}
