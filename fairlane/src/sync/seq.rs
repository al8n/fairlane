//! The fan-out's answer words: cells whose every access is `SeqCst`.
//!
//! A door of the fan-out answers from five words: the set's version, a subscriber's mark, the
//! count of the departures that can be taken, the count of those dropped untaken, and the
//! departures' setting. Each answer is decided by a `SeqCst` step of one of them, or confirmed by
//! one, at that step's place in `S`, the one total order of the `SeqCst` operations: so the call
//! that follows an answer, through a step on any channel, sees what the answer saw. A weaker
//! access of one of these words would let a caller observe an answer out of that order.
//!
//! So each of the five is a cell of this module. The atomic inside a cell is private here, and no
//! door takes an ordering: outside this module no access of such a word can be weaker than
//! `SeqCst`, not even in the module of the fan-out's hold, which writes them. The ordering is
//! written once, at each door below, and a reader checks these doors rather than every access.
//!
//! Under loom a cell wraps loom's atomic, as every atomic of the crate does there. loom's `new` is
//! no `const fn`, so a cell's is none either.

use super::{AtomicBool, AtomicU64, AtomicUsize, Ordering::SeqCst};

/// A `usize` whose every access is `SeqCst`.
pub(crate) struct SeqUsize(AtomicUsize);

impl SeqUsize {
  #[inline]
  pub(crate) fn new(value: usize) -> Self {
    Self(AtomicUsize::new(value))
  }

  #[inline]
  pub(crate) fn load(&self) -> usize {
    self.0.load(SeqCst)
  }

  #[inline]
  pub(crate) fn store(&self, value: usize) {
    self.0.store(value, SeqCst);
  }

  #[inline]
  pub(crate) fn add(&self, more: usize) {
    self.0.fetch_add(more, SeqCst);
  }

  #[inline]
  pub(crate) fn sub(&self, fewer: usize) {
    self.0.fetch_sub(fewer, SeqCst);
  }
}

/// A `u64` whose every access is `SeqCst`.
pub(crate) struct SeqU64(AtomicU64);

impl SeqU64 {
  #[inline]
  pub(crate) fn new(value: u64) -> Self {
    Self(AtomicU64::new(value))
  }

  #[inline]
  pub(crate) fn load(&self) -> u64 {
    self.0.load(SeqCst)
  }

  #[inline]
  pub(crate) fn add(&self, more: u64) {
    self.0.fetch_add(more, SeqCst);
  }
}

/// A `bool` whose every access is `SeqCst`.
pub(crate) struct SeqBool(AtomicBool);

impl SeqBool {
  #[inline]
  pub(crate) fn new(value: bool) -> Self {
    Self(AtomicBool::new(value))
  }

  #[inline]
  pub(crate) fn load(&self) -> bool {
    self.0.load(SeqCst)
  }

  #[inline]
  pub(crate) fn store(&self, value: bool) {
    self.0.store(value, SeqCst);
  }
}
