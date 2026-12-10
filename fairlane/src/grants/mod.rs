//! A lane's grant word: the units taken out of the lane's room, and the two flags that decide who
//! may take one, in one word.
//!
//! The word is `granted << 2 | WAITING | SEALED`.
//!
//! - **`granted`** counts every unit ever taken out of the lane's room, less every unit given back
//!   with no item. The lane's other count, `received`, is every item ever taken out of it. So the
//!   lane holds `granted − received` units, in items queued and in units held, and its free room is
//!   its capacity less that: the sending side moves the first count, and the receiving side the
//!   second.
//! - **`WAITING`** is set while a reserve waits in the lane's line. No take succeeds while it is
//!   set: a unit that comes back is granted to the oldest reserve in line.
//! - **`SEALED`** seals the lane's room: once set it stays set, and nothing is granted from then on.
//!   It is a step of the lane's close, not the close itself, which is the mark on the lane's ring.
//!
//! The flags change only under the lane's reserve lock.
//!
//! `granted` has 62 bits. It is at most every item ever committed to the lane, plus the lane's
//! capacity: the items committed are below 2^61, so `granted` fits its bits wherever the capacity
//! is below 2^61 too.

/// A reserve waits in the lane's line: no take succeeds.
pub(crate) const WAITING: u64 = 0b01;
/// The lane's room is sealed: nothing is granted from now on.
pub(crate) const SEALED: u64 = 0b10;
/// One unit of `granted`.
pub(crate) const UNIT: u64 = 0b100;

/// Why a take could not.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Refusal {
  /// The lane's room is sealed.
  Sealed,
  /// A reserve waits in the lane's line.
  Waiting,
  /// Every unit of the lane's room is out.
  Full,
}

/// The units a word counts as taken out.
#[inline]
pub(crate) const fn granted(word: u64) -> u64 {
  word >> 2
}

/// A word of `granted` units and the given flags.
#[inline]
pub(crate) const fn word(granted: u64, flags: u64) -> u64 {
  granted << 2 | flags
}

/// The word after one unit is taken where `limit` units may be out, or why it cannot be.
///
/// The refusals are read in this order, and the order is part of the contract: `SEALED` first,
/// then `WAITING`, then the count. A refusal by a flag never looks at the limit.
#[inline]
pub(crate) const fn take(word: u64, limit: u64) -> Result<u64, Refusal> {
  if word & SEALED != 0 {
    Err(Refusal::Sealed)
  } else if word & WAITING != 0 {
    Err(Refusal::Waiting)
  } else if granted(word) >= limit {
    Err(Refusal::Full)
  } else {
    Ok(word + UNIT)
  }
}

/// The word after a grant to the oldest reserve in line: one more unit, and `WAITING` cleared where
/// that reserve is the `last` one in line.
#[inline]
pub(crate) const fn grant(word: u64, last: bool) -> u64 {
  let next = word + UNIT;
  if last { emptied(next) } else { next }
}

/// The word with `WAITING` set.
#[inline]
pub(crate) const fn waiting(word: u64) -> u64 {
  word | WAITING
}

/// The word with `WAITING` cleared: no reserve is left in line.
#[inline]
pub(crate) const fn emptied(word: u64) -> u64 {
  word & !WAITING
}

/// The word a seal leaves: the `settled` units of grants that no reserve took up given back,
/// `WAITING` cleared, `SEALED` set.
#[inline]
pub(crate) const fn sealed(word: u64, settled: u64) -> u64 {
  self::word(granted(word) - settled, SEALED)
}

/// Whether a word leaves room for one more unit where `limit` units may be out.
#[inline]
pub(crate) const fn room(word: u64, limit: u64) -> bool {
  granted(word) < limit
}

#[cfg(test)]
mod tests;
