//! One lane's queue: a bounded FIFO for many pushers and many poppers, which takes no lock.
//!
//! It is Vyukov's bounded queue with two additions: the close mark is the top bit of the tail, and
//! each cell may carry a stamp beside its item.
//!
//! - **Positions.** `tail` counts every position ever claimed by a push and `head` every position
//!   ever claimed by a pop. Position `p` lives in cell `p & mask`. Positions run to `LAST`,
//!   2^61 − 2, so a ring takes 2^61 − 1 pushes in its life, and the tail stays far below the mark:
//!   a push that finds every position spent claims none and gets its item back. It marks nothing:
//!   its lane then closes, which seals the lane's room before it marks the ring.
//! - **A cell's sequence** says whose turn it is at that cell: `p` while it is free for the push of
//!   position `p`; `p + 1` once that push has written it; `p + len` once the pop of `p` has read
//!   it, which frees it for the push of the next lap.
//! - **A ring has at least two cells.** Then the three values `p`, `p + 1` and `p + len` differ, so
//!   a sequence names one turn of one position, and the cells alone keep every push and pop of a
//!   cell apart, with or without the caller's room. With one cell, `p + 1` would both publish
//!   position `p` and free the cell for position `p + 1`: a push that held no room could write the
//!   cell while the pop of `p` still read it.
//! - **A push** claims its position first, with one compare-and-swap on the tail; that instant
//!   commits the item, and the position is its ordinal. The caller holds room for it (a permit),
//!   so the position's cell has been popped, or is being popped, and the push waits only for that
//!   pop's last instructions before it writes.
//! - **A pop** reads the cell at the head first. Where that cell is published, one
//!   compare-and-swap of the head claims its position, and the pop takes the item. Only a cell that
//!   is not published leads it to the head and the tail, and decides "empty" from them alone.
//!   Where the tail is past the head, a pusher has committed that position, and the pop waits for
//!   its last instructions.
//! - **A run** is a pop of several positions in one step. It reads the cells from the head, in
//!   order, while they are published, up to its limit, and one compare-and-swap of the head claims
//!   every position it read so. It loads no tail: it stops at the first position that is not
//!   published, whether a push has claimed it or not. Only a run whose first cell is not published
//!   looks at the head and the tail, as a pop does. It hands its items over in position order, and
//!   frees each cell as it reads it. `published` reads the same cells and claims nothing: a hint
//!   of how many positions a run would take.
//! - **Orderings.** Every modification of the head and of the tail is a `SeqCst` read-modify-write,
//!   and every head or tail read that decides an answer is a `SeqCst` load: the two of "empty" and
//!   of "ended", head first, and the one of a push's refusal. So each such load reads the last
//!   modification before it in the single total order `S`, and the two loads of one decision sit
//!   in `S` in program order.
//!
//!   Head never passes tail at any point of `S`. A pop moves the head past `h` only after it read
//!   cell `h` published, with `Acquire`, and the push of `h` moved the tail above `h` before the
//!   `Release` that published it. So that move of the tail strongly happens before the move of the
//!   head, and `S`, in which an operation that strongly happens before another comes first, places
//!   it first. A run that moves the head from `h` to `h + k` read each of the cells `h` to
//!   `h + k - 1` published before its claim, so the same holds for each of them: the tail was at
//!   `h + k` or above, in `S`, before the head was.
//!
//!   A decision that reads `h` and then `t` with `h >= t` therefore saw head and tail meet at the
//!   tail read's place in `S`: the ring was empty at that instant. A pop's first load of the head
//!   is `Relaxed`, and decides nothing: it only names the cell to read, and a head that is stale by
//!   then costs one failed compare-and-swap, or one look at the head and the tail, and reaches no
//!   item. A `Relaxed` head read would not do for the decision: a `SeqCst` load keeps later
//!   accesses after it but not an earlier relaxed one before it, so the head read could return a
//!   head written by a pop after the tail read (head 5, tail 6; A reads tail 6; a push moves it to
//!   7; a pop moves head to 6; A reads head 6 and answers empty over a ring that held {5}, then
//!   {5, 6}, then {6}). Neither loom 0.7 nor miri can show that reordering: neither lets a load
//!   read a write that comes later in its interleaving.
//!
//!   A push's first load of the tail, and the tail that its failed compare-and-swap answers, are
//!   `Relaxed` too, and decide nothing: each names the position to claim, and a stale one costs one
//!   failed compare-and-swap. Where either reads the tail past `LAST`, the push loads the tail
//!   again, `SeqCst`, and refuses on what that load reads ([`Ring::push`]). A `Relaxed` read could
//!   return a mark that `S` places after the caller's own later steps, on this lane or on another.
//! - **The close** sets the mark with one `fetch_or`. A push's compare-and-swap expects an unmarked
//!   tail, so no push is committed after the mark; one that loses to it gets its item back. The
//!   mark is its lane's one close instant, and it asks for proof that the lane's room is sealed
//!   ([`Sealed`]): a ring cannot be marked first, and the ring alone cannot mark itself.
//! - **Progress.** No operation takes a lock, and none is lock-free in the formal sense: a push or
//!   a pop descheduled after it claims its position, and before it publishes the cell, holds up
//!   the pop of that position, or the next lap's push into that cell. A run holds each of its cells
//!   until it reads it, so a receiver descheduled inside a run holds up the next lap's pushes into
//!   as many cells as the run has positions left. The one held up spins, then yields its thread,
//!   until the claimer runs again. A run never waits once it holds a position.

use core::{alloc::Layout, mem::MaybeUninit, num::NonZeroUsize};

use crossbeam_utils::CachePadded;

use crate::{
  counters::{self, Event},
  grants::Sealed,
  sync::{AtomicU64, HintBackoff, Ordering, Spin, UnsafeCell},
};

/// The close mark: the top bit of the tail.
const MARK: u64 = 1 << 63;

/// The last position a push claims: 2^61 − 2. A push that reads the tail past it claims nothing.
///
/// Positions stay below 2^61, so that a count of positions and one capacity, each below 2^61, add
/// up to less than 2^62: their sum fits in 62 bits, beside two bits of flags in one `u64`.
pub(crate) const LAST: u64 = (1 << 61) - 2;

// The tail, at most one past the last position, stays below 2^61, a quarter of the mark. No later
// edit can raise the last position past that bound and still compile.
const _: () = assert!(LAST + 1 < MARK >> 2);

/// The fewest cells a ring has (see the module's sequences).
const MIN_CELLS: usize = 2;

struct Cell<T> {
  sequence: AtomicU64,
  value: UnsafeCell<MaybeUninit<T>>,
}

impl<T> Cell<T> {
  #[inline(always)]
  fn new(sequence: u64) -> Self {
    Self {
      sequence: AtomicU64::new(sequence),
      value: UnsafeCell::new(MaybeUninit::uninit()),
    }
  }
}

/// Why a push committed nothing: its item comes back in either case.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Refused<T> {
  /// The ring is closed.
  Closed(T),
  /// Every position of the ring is spent. The push marks nothing: its lane closes for it, sealing
  /// its room before it marks the ring.
  Exhausted(T),
}

/// One item as it left the ring.
#[derive(Debug)]
pub(crate) struct Popped<T, S> {
  pub(crate) ordinal: u64,
  pub(crate) item: T,
  /// `None` for a ring made without stamps.
  pub(crate) stamp: Option<S>,
}

/// The outcome of one pass up to a compare-and-swap of the head.
enum Claim<T> {
  Taken(T),
  Empty,
  Lost,
}

/// A run: consecutive positions that one compare-and-swap of the head claimed, each of them
/// published before the claim. [`Ring::pop_run`] answers it.
///
/// It hands its items over in position order, each with its ordinal and its stamp, and frees each
/// cell as it reads it. Until then it holds the cell: a push of the next lap into that cell waits
/// for the read.
///
/// Dropped before its end, it reads out and drops the items it has not handed over, in order, and
/// frees their cells, even where an item's own drop panics. Those drops run while its later cells
/// are still claimed.
#[must_use = "a run that is dropped drops the items it has not handed over"]
pub(crate) struct Run<'a, T, S: Copy> {
  ring: &'a Ring<T, S>,
  /// The next position to hand over.
  next: u64,
  /// One past the run's last position.
  end: u64,
}

pub(crate) struct Ring<T, S> {
  head: CachePadded<AtomicU64>,
  tail: CachePadded<AtomicU64>,
  cells: Box<[Cell<T>]>,
  /// One stamp beside each cell, written and read in the same windows as its item.
  stamps: Option<Box<[UnsafeCell<MaybeUninit<S>>]>>,
  /// The number of cells, a power of two, less one.
  mask: u64,
}

// SAFETY: a cell's item and stamp are reached only by the thread whose position owns the cell, in
// the window the cell's sequence grants it (see `push` and `read_out`); every other field is
// atomic. Items and stamps move between threads, so both must be `Send`.
unsafe impl<T: Send, S: Send> Sync for Ring<T, S> {}

impl<T, S: Copy> Ring<T, S> {
  /// Whether a ring of `capacity` items, with stamps where `stamped`, can be laid out: its power
  /// of two, its positions, and the layouts of its cells and its stamps. Allocates nothing.
  pub(crate) fn fits(capacity: usize, stamped: bool) -> bool {
    Self::cells(capacity, stamped).is_some()
  }

  /// The number of cells of a ring of `capacity` items, where it can be laid out.
  fn cells(capacity: usize, stamped: bool) -> Option<usize> {
    let len = capacity.max(MIN_CELLS).checked_next_power_of_two()?;
    if u64::try_from(len).ok()? > MARK {
      return None;
    }
    Layout::array::<Cell<T>>(len).ok()?;
    if stamped {
      Layout::array::<UnsafeCell<MaybeUninit<S>>>(len).ok()?;
    }
    Some(len)
  }

  /// A ring that holds `capacity` items, with a stamp beside each where `stamped`. `None` where it
  /// cannot be laid out ([`fits`](Self::fits)), or where the system refuses its memory.
  pub(crate) fn new(capacity: usize, stamped: bool) -> Option<Self> {
    // Both layouts first, so that one past `isize::MAX` is refused before anything is allocated.
    // `try_reserve_exact` then refuses an allocation the system cannot give, so neither case
    // panics or aborts.
    let len = Self::cells(capacity, stamped)?;
    let mask = len as u64 - 1;
    let mut cells = Vec::new();
    cells.try_reserve_exact(len).ok()?;
    cells.extend((0..=mask).map(Cell::new));
    let stamps = if stamped {
      let mut stamps = Vec::new();
      stamps.try_reserve_exact(len).ok()?;
      stamps.extend((0..=mask).map(|_| UnsafeCell::new(MaybeUninit::uninit())));
      Some(stamps.into_boxed_slice())
    } else {
      None
    };
    Some(Self {
      head: CachePadded::new(AtomicU64::new(0)),
      tail: CachePadded::new(AtomicU64::new(0)),
      cells: cells.into_boxed_slice(),
      stamps,
      mask,
    })
  }

  /// Commits `item` at the next position, and answers the position: its ordinal. Where the ring is
  /// closed, or its positions are spent, nothing is committed and the item comes back.
  ///
  /// A stamped ring calls `stamp` once, just before the commit; an unstamped ring never calls it.
  /// A ring closed before the push began never calls it: the mark is read first, and a close that
  /// happens before the push is seen by that read, by coherence.
  ///
  /// A refusal is answered by a `SeqCst` load of the tail, which [`refuse`](Self::refuse) makes.
  ///
  /// The caller holds room for the item. Without it the push would still be sound, since a ring has
  /// at least two cells, and would wait for a pop to free its cell.
  pub(crate) fn push(&self, item: T, stamp: impl FnOnce() -> S) -> Result<u64, Refused<T>> {
    // `Relaxed`, as the tail that a failed compare-and-swap below answers: neither decides a
    // refusal. Each names the position to claim; a tail past `LAST` leads to the refusal, which
    // loads the tail again before it answers.
    let mut tail = self.tail.load(Ordering::Relaxed);
    // One comparison covers both refusals: a marked tail is above every position.
    if tail > LAST {
      return Err(self.refuse(item));
    }
    let stamp = self.stamps.is_some().then(stamp);
    let position = loop {
      if tail > LAST {
        return Err(self.refuse(item));
      }
      // `SeqCst` on success: a receiver going to sleep counts itself before it reads the tail, and
      // this push reads that count after it moves the tail. One of the two sees the other.
      match self
        .tail
        .compare_exchange_weak(tail, tail + 1, Ordering::SeqCst, Ordering::Relaxed)
      {
        Ok(_) => break tail,
        Err(seen) => {
          counters::hit(Event::PushCasFail);
          tail = seen
        }
      }
    };

    let index = (position & self.mask) as usize;
    let cell = &self.cells[index];
    // The pop of the previous lap may still be reading the cell. `Acquire` pairs with its
    // `Release`, so its read happens before the write below.
    let spin = Spin::new();
    loop {
      let sequence = cell.sequence.load(Ordering::Acquire);
      if sequence == position {
        break;
      }
      counters::hit(Event::PushSpin);
      spin.wait([position, sequence, 0]);
    }
    cell.value.with_mut(|value| {
      // SAFETY: the compare-and-swap above made this thread the one owner of `position`, and the
      // cell's sequence reads `position`: no pop of `position` can begin before the store below,
      // and the pop of the previous lap has finished with the cell. So nothing else reaches the
      // cell's value now, and writing a whole `MaybeUninit` over it is sound.
      unsafe { value.write(MaybeUninit::new(item)) }
    });
    if let (Some(stamps), Some(stamp)) = (&self.stamps, stamp) {
      stamps[index].with_mut(|slot| {
        // SAFETY: the same window as the item's: this thread owns `position`, and the stamp beside
        // the cell is reached only by the owner of the cell's position.
        unsafe { slot.write(MaybeUninit::new(stamp)) }
      });
    }
    // `Release` publishes the item and its stamp to the pop that reads `position + 1`.
    cell.sequence.store(position + 1, Ordering::Release);
    Ok(position)
  }

  /// Whether a push now would take a stamp: the ring keeps stamps, and its positions are open. A
  /// push that comes after an answer of `false` calls no `stamp`: the mark is permanent, and the
  /// push's own read of the tail sees at least as far as this one.
  ///
  /// A hint, `Relaxed` as the push's first load: it decides whether a commit reads a stamp, and no
  /// answer. A refusal is the push's, on its own `SeqCst` load ([`refuse`](Self::refuse)).
  #[inline]
  pub(crate) fn takes_stamp(&self) -> bool {
    self.stamps.is_some() && self.tail.load(Ordering::Relaxed) <= LAST
  }

  /// Why a push that read the tail past `LAST` claims nothing: the answer of one `SeqCst` load of
  /// the tail, made here. A tail at `LAST + 1`, marked or not, has spent every position. The push
  /// sets no mark: it holds no proof that the lane's room is sealed, so its lane closes for it, and
  /// every later push finds the positions spent as this one did.
  ///
  /// - **The load is the refusal's step in `S`,** the one total order of the `SeqCst` operations.
  ///   Every step of the tail is a `SeqCst` read-modify-write, so the step that wrote what the load
  ///   reads, the mark or the push of the last position, comes before it in `S`; and the load comes
  ///   before every `SeqCst` step that the caller makes after the refusal, on this lane and on any
  ///   other. The push's own reads are `Relaxed`, and could return a mark that `S` places after the
  ///   caller's later steps. With two permits out on a lane that a close marks, one send could then
  ///   answer "closed" and find a second lane empty, while the other permit's caller had sent to
  ///   the second lane, and only then committed its permit's item, before the mark.
  /// - **It answers the refusal that the push's read found.** A later load of the tail returns no
  ///   older value, and past `LAST` the tail's positions no longer move: no push claims one there,
  ///   and the mark is all that is ever added.
  /// - **Only a refusal pays for the load,** rather than every read of the push. The reads on the
  ///   way to a commit decide no answer: a commit is its compare-and-swap, a `SeqCst`
  ///   read-modify-write, which reads the tail's last value, and a stale read before it costs one
  ///   failed compare-and-swap. So the push keeps its `Relaxed` load, and the refusal, which is
  ///   cold, makes its own.
  #[cold]
  fn refuse(&self, item: T) -> Refused<T> {
    let tail = self.tail.load(Ordering::SeqCst);
    if tail & !MARK > LAST {
      Refused::Exhausted(item)
    } else {
      Refused::Closed(item)
    }
  }

  /// Takes the oldest item, or answers `None` where the ring is empty: head and tail meet.
  ///
  /// It reads the cell at the head first. Where that cell is published, one compare-and-swap of
  /// the head takes its item. Only a cell that is not published leads to the look at the head and
  /// the tail, which decides "empty", or waits for a push that has claimed the position and not
  /// yet published it.
  ///
  /// A receive that goes on to wait counts itself before it looks again, and a push reads that
  /// count after it moves the tail, so a push that an empty answer here missed wakes it.
  pub(crate) fn pop(&self) -> Option<Popped<T, S>> {
    counters::hit(Event::PopCalls);
    // One for the whole call, lent to each look: a second wait backs off further than the first.
    let spin = Spin::new();
    match self.try_pop(&spin) {
      Claim::Taken(popped) => Some(popped),
      Claim::Empty => None,
      Claim::Lost => self.pop_after_loss(&spin),
    }
  }

  /// One pass of [`pop`](Self::pop) up to its claim: answers [`Claim::Taken`] on a won claim,
  /// [`Claim::Empty`] where the ring is empty, and [`Claim::Lost`] where the compare-and-swap of
  /// the head lost to another pop.
  #[inline(always)]
  fn try_pop(&self, spin: &Spin) -> Claim<Popped<T, S>> {
    // `Relaxed`: this load decides nothing. It only names the cell to read; a head that is stale
    // by then fails the compare-and-swap below, or is read again by the look's `SeqCst` load, and
    // reaches no cell's item.
    let mut head = self.head.load(Ordering::Relaxed);
    loop {
      let cell = &self.cells[(head & self.mask) as usize];
      // `Acquire` pairs with the `Release` of the push that publishes the cell. Where it reads
      // `head + 1`, that push's writes of the item and the stamp happen before this thread's reads
      // of them, and its move of the tail past `head` comes before this pop's move of the head in
      // `S` (see the module's orderings).
      let sequence = cell.sequence.load(Ordering::Acquire);
      if sequence != head + 1 {
        let Some(next) = self.look(head, sequence, spin) else {
          return Claim::Empty;
        };
        head = next;
        continue;
      }
      // `SeqCst`, as every modification of the head: the look's `SeqCst` loads read the last of
      // them in `S`, and the move of the tail past `head` comes before this one there.
      match self
        .head
        .compare_exchange_weak(head, head + 1, Ordering::SeqCst, Ordering::SeqCst)
      {
        Ok(_) => {
          // SAFETY: this compare-and-swap moved the head from `head`, so this thread owns
          // `head`: until it succeeded the head read `head`, so no pop had claimed it, and none
          // can now. Just before it, this thread read the cell's sequence as `head + 1`, with
          // `Acquire`. It frees the cell only below, after this one read.
          let popped = unsafe { self.read_out(head) };
          // `Release`: the push of the next lap reads this with `Acquire` before it writes the
          // cell, so the reads above happen before that write.
          cell.sequence.store(head + self.mask + 1, Ordering::Release);
          return Claim::Taken(popped);
        }
        Err(_) => {
          counters::hit(Event::PopCasFail);
          return Claim::Lost;
        }
      }
    }
  }

  /// Retries [`pop`](Self::pop) after a lost claim of the head, backing off with spin hints alone
  /// before each reload so the winner keeps the cache line and uncontended calls pay nothing.
  #[cold]
  #[inline(never)]
  fn pop_after_loss(&self, spin: &Spin) -> Option<Popped<T, S>> {
    let mut lost = HintBackoff::new();
    loop {
      lost.wait();
      match self.try_pop(spin) {
        Claim::Taken(popped) => return Some(popped),
        Claim::Empty => return None,
        Claim::Lost => {}
      }
    }
  }

  /// The look, where the cell of `head` read `sequence`, which does not publish `head`: whether
  /// the ring is empty, and where it is not, the head to read from again.
  ///
  /// `None` is "empty": a `SeqCst` load of the head that still reads `head`, then a `SeqCst` load
  /// of the tail at or below it, so head and tail met at the tail load's place in `S`. Otherwise
  /// the answer is a head that has moved, or the head as it reads after one wait for the push
  /// that has claimed `head` and not yet published it. `spin` is the caller's, made once for its
  /// call, so that its waits back off in turn.
  ///
  /// It is the only place in `pop` and `pop_run` that loads the tail.
  fn look(&self, head: u64, sequence: u64, spin: &Spin) -> Option<u64> {
    // `SeqCst`, the head and then the tail: the two loads of the "empty" decision (see the
    // module's orderings). A head that moved is the answer. Where `sequence` is above
    // `head + 1`, the pop of `head` has freed the cell, after its compare-and-swap moved the head:
    // that store, or a later one of the cell, was read with `Acquire`, so this load reads a head
    // above `head`.
    let now = self.head.load(Ordering::SeqCst);
    if now != head {
      return Some(now);
    }
    let observed = self.tail.load(Ordering::SeqCst);
    if head >= observed & !MARK {
      counters::hit(Event::PopEmpty);
      return None;
    }
    if sequence < head + 1 {
      // The tail is past `head`, so a push owns `head` and has not published it yet, or the pop
      // of the previous lap has not handed the cell over. Either is a few instructions away.
      counters::hit(Event::PopSpin);
      spin.wait([head, observed, sequence]);
    }
    // This load decides nothing: the cell is read again, and only the look answers "empty".
    Some(self.head.load(Ordering::SeqCst))
  }

  /// Moves the item and its stamp out of the cell of `position`, as the pop of `position`. The
  /// cell holds nothing from here on: its owner frees it next, with the `Release` store of
  /// `position + len`.
  ///
  /// # Safety
  ///
  /// The caller owns `position`: its compare-and-swap of the head moved the head over it. Before
  /// that compare-and-swap, it read the cell's sequence as `position + 1`, with `Acquire`. It has
  /// not freed the cell, and it reads `position` out this once.
  #[inline(always)]
  unsafe fn read_out(&self, position: u64) -> Popped<T, S> {
    let index = (position & self.mask) as usize;
    let item = self.cells[index].value.with(|value| {
      // SAFETY: the `Acquire` read of `position + 1` pairs with the `Release` that the push of
      // `position` stored after it wrote the item, so the item is initialized, and that write
      // happens before this read. Only the owner of `position` stores the cell's next sequence,
      // and the owner is the caller, which has not: so the cell still holds what that push wrote.
      // No other pop reaches it, and the push of the next lap waits for that store before it
      // writes. The caller reads `position` out once, so the item is moved out once; the cell is
      // treated as uninitialized from here on.
      unsafe { value.read().assume_init() }
    });
    let stamp = self.stamps.as_ref().map(|stamps| {
      stamps[index].with(|slot| {
        // SAFETY: the push of `position` wrote the stamp in the same window as the item, before
        // its `Release`, and the caller owns that window now. `S` is `Copy`, so the read moves
        // nothing out.
        unsafe { slot.read().assume_init() }
      })
    });
    Popped {
      ordinal: position,
      item,
      stamp,
    }
  }

  /// Claims a run: the positions from the head that read published, in order, up to `max` and no
  /// more than the ring has cells, with one compare-and-swap of the head. `None` is what `pop`'s
  /// `None` is: head and tail met at an instant.
  ///
  /// A run stops at the first position that is not published, whether a push has claimed it or
  /// not, and never waits for one once it holds a position. Where its first position is claimed
  /// and not yet published, `pop_run` waits for it, as `pop` does. It loads no tail but in that
  /// look: it finds its length from its own cells.
  pub(crate) fn pop_run(&self, max: NonZeroUsize) -> Option<Run<'_, T, S>> {
    counters::hit(Event::RunCalls);
    // One for the whole call, lent to each look, as in `pop`.
    let spin = Spin::new();
    // Each position of a run holds its cell until the run reads it, so a run takes no more
    // positions than the ring has cells: one more than its mask.
    let limit = max.min(NonZeroUsize::MIN.saturating_add(self.mask as usize));
    match self.try_pop_run(limit, &spin) {
      Claim::Taken(run) => Some(run),
      Claim::Empty => None,
      Claim::Lost => self.pop_run_after_loss(limit, &spin),
    }
  }

  /// One pass of [`pop_run`](Self::pop_run) up to its claim: answers [`Claim::Taken`] on a won
  /// claim, [`Claim::Empty`] where the ring is empty, and [`Claim::Lost`] where the
  /// compare-and-swap of the head lost to another pop.
  #[inline(always)]
  fn try_pop_run(&self, limit: NonZeroUsize, spin: &Spin) -> Claim<Run<'_, T, S>> {
    // `Relaxed`, as `pop`'s first load: it decides nothing. A head that is stale by then fails the
    // claim below, or is read again by the look's `SeqCst` load, and reaches no cell's item.
    let mut head = self.head.load(Ordering::Relaxed);
    loop {
      let (count, sequence) = self.scan(head, limit);
      if count == 0 {
        let Some(next) = self.look(head, sequence, spin) else {
          return Claim::Empty;
        };
        head = next;
        continue;
      }
      let end = head + count as u64;
      // `SeqCst`, as every modification of the head, and strong: a failure that is spurious would
      // scan again for nothing. It is the claim that makes the run the owner of its positions, and
      // not the scan: a cell that the scan read published may since have been claimed by another
      // pop, which then moved the head, and this compare-and-swap fails.
      match self
        .head
        .compare_exchange(head, end, Ordering::SeqCst, Ordering::SeqCst)
      {
        Ok(_) => {
          counters::hit(Event::RunClaims);
          return Claim::Taken(Run {
            ring: self,
            next: head,
            end,
          });
        }
        Err(_) => {
          counters::hit(Event::RunCasFail);
          return Claim::Lost;
        }
      }
    }
  }

  /// Retries [`pop_run`](Self::pop_run) after a lost claim of the head, backing off with spin
  /// hints alone before each reload so the winner keeps the cache line and uncontended calls pay
  /// nothing.
  #[cold]
  #[inline(never)]
  fn pop_run_after_loss(&self, limit: NonZeroUsize, spin: &Spin) -> Option<Run<'_, T, S>> {
    let mut lost = HintBackoff::new();
    loop {
      lost.wait();
      match self.try_pop_run(limit, spin) {
        Claim::Taken(run) => return Some(run),
        Claim::Empty => return None,
        Claim::Lost => {}
      }
    }
  }

  /// How many positions from `head`, up to `limit`, read published, in order: the count stops at
  /// the first cell whose sequence does not publish its position. It reads at most `limit` cells.
  /// With the count comes the last sequence it read: where the count is zero, the sequence of the
  /// cell of `head`, which the look takes.
  ///
  /// It claims nothing: a position it counts may meanwhile be claimed by another pop.
  #[inline]
  fn scan(&self, head: u64, limit: NonZeroUsize) -> (usize, u64) {
    let mut count = 0;
    loop {
      let position = head + count as u64;
      // `Acquire`, as `pop`'s read of its cell: where it reads `position + 1`, the push's writes
      // of the item and the stamp happen before the run's reads of them, and its move of the tail
      // past `position` comes before the run's claim in `S`.
      let sequence = self.cells[(position & self.mask) as usize]
        .sequence
        .load(Ordering::Acquire);
      if sequence != position + 1 {
        return (count, sequence);
      }
      count += 1;
      if count == limit.get() {
        return (count, sequence);
      }
    }
  }

  /// How many positions from the head read published, up to `max` and no more than the ring has
  /// cells; zero for a `max` of zero. A hint, which claims nothing: its answer can be stale by the
  /// time it returns, in either direction, and no answer of "empty" may rest on it. A caller uses
  /// it to make room before it asks for a run, and to answer "an item is there" without the tail.
  pub(crate) fn published(&self, max: usize) -> usize {
    let Some(max) = NonZeroUsize::new(max) else {
      return 0;
    };
    let limit = max.min(NonZeroUsize::MIN.saturating_add(self.mask as usize));
    // `Relaxed`: it decides nothing. A stale head only makes the hint stale, and the scan reads
    // the cells' sequences alone, never an item.
    let head = self.head.load(Ordering::Relaxed);
    self.scan(head, limit).0
  }

  /// Sets the close mark: its lane's one close instant. True where this call set it.
  ///
  /// It takes the proof that the lane's room is sealed, so the mark never comes first: no reserve
  /// is granted on a lane whose ring is marked.
  #[inline]
  pub(crate) fn close(&self, _sealed: &Sealed) -> bool {
    self.tail.fetch_or(MARK, Ordering::SeqCst) & MARK == 0
  }

  /// Whether the close mark is set. Once true it stays true.
  #[inline]
  pub(crate) fn is_closed(&self) -> bool {
    self.tail.load(Ordering::SeqCst) & MARK != 0
  }

  /// Whether head and tail meet: no item is committed and untaken. Both reads are `SeqCst`, head
  /// first, as `pop`'s (see the module's orderings).
  #[inline]
  pub(crate) fn is_empty(&self) -> bool {
    let head = self.head.load(Ordering::SeqCst);
    head >= self.tail.load(Ordering::SeqCst) & !MARK
  }

  /// Closed and empty. Once true it stays true: no push is committed after the mark.
  ///
  /// Both reads are `SeqCst`, head first, as `is_empty`'s. An answer of "ended" is a step in `S`,
  /// the one total order of the `SeqCst` operations, so a receive that answers it is ordered
  /// against every other `SeqCst` step, on this lane and on any other. A `Relaxed` head read could
  /// see a pop that `S` places after the receive's own later steps: the receive would answer
  /// "ended" for a lane whose last item another call took only after it sent to a lane that the
  /// same receive then reads empty.
  #[inline]
  pub(crate) fn is_ended(&self) -> bool {
    let head = self.head.load(Ordering::SeqCst);
    let tail = self.tail.load(Ordering::SeqCst);
    tail & MARK != 0 && head >= tail & !MARK
  }

  /// Every push ever committed. A reading for the snapshot: no decision rests on it.
  #[inline]
  pub(crate) fn committed(&self) -> u64 {
    self.tail.load(Ordering::SeqCst) & !MARK
  }

  /// Every pop ever claimed. A `SeqCst` load: every modification of the head is a `SeqCst`
  /// read-modify-write, so this load reads the last of them before it in `S`, the one total order
  /// of the `SeqCst` operations, and a caller may order it against its own `SeqCst` steps.
  #[inline]
  pub(crate) fn received(&self) -> u64 {
    self.head.load(Ordering::SeqCst)
  }

  /// Whether the pop of `position` has finished: one load of the sequence of its cell, and whether
  /// it reads `position` plus the ring's cells, or more. The pop of `position` stores that value
  /// once it has read the cell, after its compare-and-swap moved the head past `position`.
  ///
  /// A hint, on which no decision rests. A cell's sequence only rises, so a position a lap or more
  /// behind reads true, and one not yet committed, or committed and not yet popped, reads false.
  #[inline]
  pub(crate) fn freed(&self, position: u64) -> bool {
    let cell = &self.cells[(position & self.mask) as usize];
    // `Acquire`, against the `Release` of that pop's store, or of a later store into the cell,
    // each of which acquired the one before it. Where it reads one, the pop's move of the head
    // happens before this thread's next steps, so a `SeqCst` load of the head after this one reads
    // the head past `position`.
    cell.sequence.load(Ordering::Acquire) > position + self.mask
  }

  /// Moves an empty, unshared ring's positions on to `start`, as if `start` items had passed:
  /// how a test reaches the end of a ring's positions.
  ///
  /// It takes the ring by `&mut`: a run that still holds cells borrows the ring, so no run can be
  /// under way. Head and tail meet under such a run while its cells hold items unread, and moving
  /// the positions on would free those cells for a push.
  #[cfg(test)]
  pub(crate) fn skip_to(&mut self, start: u64) {
    assert!(self.is_empty() && start <= LAST + 1);
    let len = self.mask + 1;
    for (index, cell) in (0_u64..).zip(self.cells.iter()) {
      // The first position at or after `start` that lives in this cell: its sequence is free
      // for that position's push.
      let position = start + (index + len - start % len) % len;
      cell.sequence.store(position, Ordering::Relaxed);
    }
    self.head.store(start, Ordering::SeqCst);
    self.tail.store(start, Ordering::SeqCst);
  }
}

impl<T, S> Drop for Ring<T, S> {
  fn drop(&mut self) {
    let head = self.head.load(Ordering::Relaxed);
    let tail = self.tail.load(Ordering::Relaxed) & !MARK;
    for position in head..tail {
      let cell = &self.cells[(position & self.mask) as usize];
      if cell.sequence.load(Ordering::Relaxed) == position + 1 {
        cell.value.with_mut(|value| {
          // SAFETY: `&mut self`: no push or pop runs. A cell whose sequence reads `position + 1`
          // holds the item committed at `position`, written and never popped, so it is initialized
          // and dropped here once.
          unsafe { (*value).assume_init_drop() }
        });
      }
    }
  }
}

impl<T, S: Copy> Iterator for Run<'_, T, S> {
  type Item = Popped<T, S>;

  /// The run's next item, in position order. It reads the cell and frees it for the next lap
  /// before it hands the item over, and no other code runs between the two.
  fn next(&mut self) -> Option<Popped<T, S>> {
    if self.next == self.end {
      return None;
    }
    let position = self.next;
    // Past `position` before its read, so that no path reads it twice.
    self.next = position + 1;
    let ring = self.ring;
    // SAFETY: the run's claim, a compare-and-swap of the head from its first position to `end`,
    // moved the head over `position`, so the run owns it: until the claim succeeded the head read
    // the run's first position, so no pop had claimed any position at or above it, and none can
    // now. Before the claim, the scan read the cell's sequence as `position + 1`, with `Acquire`.
    // The claim, not the scan, is what this read rests on: a pop that claimed `position` after the
    // scan read it would have moved the head, and the claim would have failed. The run frees the
    // cell only below, after this one read, and `next` is already past it.
    let popped = unsafe { ring.read_out(position) };
    // `Release`, as `pop`'s: the push of the next lap reads it with `Acquire` before it writes the
    // cell, so the reads above happen before that write. A run that holds every cell of the ring
    // frees each as it reads it, so no item is written over before it is read.
    ring.cells[(position & ring.mask) as usize]
      .sequence
      .store(position + ring.mask + 1, Ordering::Release);
    Some(popped)
  }

  fn size_hint(&self) -> (usize, Option<usize>) {
    // At most the ring's cells, so it fits in a `usize`.
    let left = (self.end - self.next) as usize;
    (left, Some(left))
  }
}

impl<T, S: Copy> ExactSizeIterator for Run<'_, T, S> {}

impl<T, S: Copy> Drop for Run<'_, T, S> {
  /// Reads out and drops what the run has not handed over, and frees those cells: a claimed cell
  /// that is never read would hold the next lap's push into it for ever.
  fn drop(&mut self) {
    /// Goes on with the rest of the run as an item's drop unwinds, as std's `Vec::drain` does.
    struct Rest<'r, 'a, T, S: Copy>(&'r mut Run<'a, T, S>);

    impl<T, S: Copy> Drop for Rest<'_, '_, T, S> {
      fn drop(&mut self) {
        // A second item's drop that panics here, during the unwind, aborts the process, as it
        // does in std's collections.
        self.0.by_ref().for_each(drop);
      }
    }

    // `next` reads each item out, and frees its cell, before the item is dropped.
    let rest = Rest(self);
    rest.0.by_ref().for_each(drop);
  }
}

#[cfg(test)]
mod tests;
