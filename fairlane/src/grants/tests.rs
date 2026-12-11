use super::*;

/// Each pair of flags.
const FLAGS: [u64; 4] = [0, WAITING, SEALED, WAITING | SEALED];

/// Every word of 0 to 4 units with each pair of flags, and every limit of 0 to 5.
#[test]
fn every_word() {
  for units in 0..=4 {
    for flags in FLAGS {
      let current = word(units, flags);
      for limit in 0..=5 {
        let expected = if flags & SEALED != 0 {
          Err(Refusal::Sealed)
        } else if flags & WAITING != 0 {
          Err(Refusal::Waiting)
        } else if units >= limit {
          Err(Refusal::Full)
        } else {
          Ok(word(units + 1, 0))
        };
        assert_eq!(
          take(current, limit),
          expected,
          "a take of {current:#b} where {limit} units may be out"
        );
        assert_eq!(room(current, limit), units < limit);
      }
      for last in [false, true] {
        let next = grant(current, last);
        assert_eq!(granted(next), units + 1, "a grant adds one unit");
        let kept = if last { flags & !WAITING } else { flags };
        assert_eq!(
          next & (WAITING | SEALED),
          kept,
          "a grant clears `WAITING` exactly where it is the last, and sets no flag: {current:#b}"
        );
      }
      for settled in 0..=units {
        let next = sealed(current, settled);
        assert_eq!(
          granted(next),
          units - settled,
          "a seal takes off what it settles"
        );
        assert_eq!(next & (WAITING | SEALED), SEALED);
      }
    }
  }
}

/// From a word that is not sealed, no transition but the seal sets `SEALED`, and the seal clears
/// `WAITING`: the two flags never stand together.
#[test]
fn no_transition_sets_both_flags() {
  for units in 0..=4 {
    for flags in [0, WAITING] {
      let current = word(units, flags);
      let mut nexts = vec![
        waiting(current),
        emptied(current),
        grant(current, false),
        grant(current, true),
      ];
      nexts.extend((0..=5).filter_map(|limit| take(current, limit).ok()));
      for next in nexts {
        assert_eq!(
          next & SEALED,
          0,
          "a transition of {current:#b} set `SEALED`"
        );
      }
      for settled in 0..=units {
        assert_eq!(
          sealed(current, settled) & (WAITING | SEALED),
          SEALED,
          "the seal of {current:#b} left `WAITING` beside `SEALED`"
        );
      }
    }
  }
}

/// The line's invariant: on a lane that is not sealed, `WAITING` exactly while a place is queued;
/// on a sealed lane, no `WAITING` and nobody queued.
fn holds(word: u64, queued: usize) -> bool {
  if word & SEALED != 0 {
    word & WAITING == 0 && queued == 0
  } else {
    (word & WAITING != 0) == (queued > 0)
  }
}

/// Every line state that keeps the invariant, over 0 to 4 units and 0 to 3 places queued.
fn states() -> impl Iterator<Item = (u64, usize)> {
  (0..=4).flat_map(|units| {
    FLAGS
      .into_iter()
      .flat_map(move |flags| (0..=3).map(move |queued| (word(units, flags), queued)))
      .filter(|&(word, queued)| holds(word, queued))
  })
}

/// Each transition of the line, from every state of a lane that is not sealed that keeps the
/// invariant, leads to a state that keeps it, and moves only the units it says it moves. A unit
/// may read free beside `WAITING`: the invariant is about the queue, not the count.
#[test]
fn the_line_transitions_keep_its_invariant() {
  for (current, queued) in states() {
    if current & SEALED != 0 {
      continue;
    }
    // A join that waits: its place goes in, and the flag is set on the word that its look read.
    let joined = waiting(current);
    assert_eq!(granted(joined), granted(current), "a join moves no unit");
    assert!(holds(joined, queued + 1), "join: {current:#b}, {queued}");
    if queued > 0 {
      // A grant to the oldest place queued.
      let given = grant(current, queued == 1);
      assert_eq!(
        granted(given),
        granted(current) + 1,
        "a grant is a unit taken"
      );
      assert!(holds(given, queued - 1), "grant: {current:#b}, {queued}");
      // A leave of a place queued.
      let left = if queued == 1 {
        emptied(current)
      } else {
        current
      };
      assert_eq!(granted(left), granted(current), "a leave moves no unit");
      assert!(holds(left, queued - 1), "leave: {current:#b}, {queued}");
    }
    for settled in 0..=granted(current) {
      assert!(
        holds(sealed(current, settled), 0),
        "seal: {current:#b}, {settled}"
      );
    }
  }
}

/// The atomic word on one thread: takes up to the limit, a refusal by the count, a give-back, a
/// refusal by the flag, and a refusal by the seal.
#[test]
fn the_atomic_word_takes_and_gives() {
  let grants = Grants::new(2);
  let received = || 0;
  assert_eq!(grants.try_take(received), Ok(()));
  assert_eq!(grants.try_take(received), Ok(()));
  assert_eq!(grants.try_take(received), Err(Refusal::Full));
  assert_eq!(grants.give_back(), 0, "nobody is in line");
  assert_eq!(granted(grants.load()), 1);
  assert!(grants.wait(grants.load()), "the word did not move");
  assert_eq!(grants.try_take(received), Err(Refusal::Waiting));
  assert_eq!(grants.give_back(), WAITING, "the give-back read the flag");
  assert!(
    !grants.grant(word(9, 0), false),
    "a grant from a word that moved"
  );
  grants.clear_waiting();
  assert_eq!(grants.load(), word(0, 0));
  let _sealed = grants.seal(0);
  assert_eq!(grants.try_take(received), Err(Refusal::Sealed));
  assert!(grants.sealed().is_some());
}

/// A give-back answers the flags its own step read: none on an open word with nobody in line,
/// `WAITING` beside a reserve in line, and `SEALED` once the room is sealed, which cleared
/// `WAITING`. Each gives its unit back.
#[test]
fn a_give_back_answers_the_flags_its_step_read() {
  let grants = Grants::new(3);
  let received = || 0;
  for _ in 0..3 {
    assert_eq!(grants.try_take(received), Ok(()));
  }
  assert_eq!(grants.give_back(), 0, "an open word, nobody in line");
  assert!(grants.wait(grants.load()), "the word did not move");
  assert_eq!(grants.give_back(), WAITING, "a reserve in line");
  let _sealed = grants.seal(0);
  assert_eq!(
    grants.give_back(),
    SEALED,
    "a sealed word, its `WAITING` cleared by the seal"
  );
  assert_eq!(grants.load(), word(0, SEALED), "each gave its unit back");
}

/// The flag is set only on the word a look read: one compare-and-swap from it. On a word that a
/// take or a give-back moved since, the step answers false and leaves the word as it is. A word
/// that moved and moved back is the word the look read, and the flag is set on it.
#[test]
fn the_flag_is_set_only_on_the_word_a_look_read() {
  let grants = Grants::new(2);
  let received = || 0;
  let read = grants.load();
  assert_eq!(grants.try_take(received), Ok(()));
  assert!(
    !grants.wait(read),
    "the flag was set on a word that a take moved"
  );
  assert_eq!(
    grants.load(),
    word(1, 0),
    "a step that failed moved the word"
  );
  let read = grants.load();
  assert_eq!(grants.give_back(), 0, "nobody is in line");
  assert!(
    !grants.wait(read),
    "the flag was set on a word that a give-back moved"
  );
  assert_eq!(
    grants.load(),
    word(0, 0),
    "a step that failed moved the word"
  );
  let read = grants.load();
  assert_eq!(grants.try_take(received), Ok(()));
  assert_eq!(grants.give_back(), 0, "nobody is in line");
  assert!(
    grants.wait(read),
    "a word that moved and moved back is the word the look read"
  );
  assert_eq!(grants.load(), word(0, WAITING));
}

/// A take refused by a flag reads the word alone: with `WAITING` set, and with the room sealed,
/// it answers its refusal and never loads `received`.
#[test]
fn a_take_refused_by_a_reserve_in_line_reads_no_received() {
  let read = core::cell::Cell::new(false);
  let received = || {
    read.set(true);
    0
  };
  let waiting = Grants::new(2);
  assert!(waiting.wait(waiting.load()));
  assert_eq!(waiting.try_take(received), Err(Refusal::Waiting));
  assert!(
    !read.get(),
    "a take refused by a reserve in line loaded `received`"
  );
  let sealed = Grants::new(2);
  let _sealed = sealed.seal(0);
  assert_eq!(sealed.try_take(received), Err(Refusal::Sealed));
  assert!(!read.get(), "a take refused by the seal loaded `received`");
}
