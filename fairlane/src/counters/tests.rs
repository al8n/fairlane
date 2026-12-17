use super::*;

#[test]
fn names_are_distinct_and_one_for_each_event() {
  assert_eq!(NAMES.len(), COUNT);
  assert_eq!(Event::LookaheadPop as usize + 1, COUNT);
  for (index, name) in NAMES.iter().enumerate() {
    assert!(!name.is_empty());
    for other in &NAMES[index + 1..] {
      assert_ne!(name, other);
    }
  }
}

#[test]
fn hits_are_counted() {
  // The crate's tests run side by side and hit the same counters, so this asks for at least.
  let before = totals()[Event::PopSpin as usize];
  for _ in 0..1000 {
    hit(Event::PopSpin);
  }
  assert!(totals()[Event::PopSpin as usize] >= before + 1000);
}
