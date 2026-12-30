//! Single-thread workloads for instruction counts, allocations and single-thread wall clock.
//!
//! Every workload runs on one thread, checks every call's answer, and leaves the channel at the
//! end of each iteration in the state it started from. Except for the short-lived channel
//! workloads (which measure channel creation, one item, and drop inside the region), each
//! workload builds its channel and buffers once outside the measured region. No call spins, parks
//! or waits, and no workload reads a machine clock, so two runs of one binary execute the same
//! instructions.

use core::{
  future::Future,
  hint::black_box,
  num::NonZeroUsize,
  pin::pin,
  task::{Context, Poll, Waker},
};

use fairlane::{
  Broadcast, Clock, DEFAULT_MAX_WAIT, Elapsed, FirstOf, Lane, LaneOptions, Moment, Options,
  PassLimit, Quota, Received, Receiver, Sender, Single, Strict, channel_with,
};

/// A closure the runner wraps around a workload's measured loop.
pub type Region<'a> = dyn FnMut(&mut dyn FnMut()) + 'a;

/// What a workload exercises.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Family {
  /// One-lane non-waiting doors (`try_send`, `try_reserve`, `try_recv`, `try_recv_many`).
  Single,
  /// Multi-lane choice under `PassLimit` + `Elapsed` (on a still clock) and under `Strict`.
  Lanes,
  /// One `Broadcast` feeding four subscribers, or eight.
  Broadcast,
  /// Awaited doors (`send`, `recv`) driven on one thread with a no-op waker.
  Async,
}

impl Family {
  pub fn as_str(self) -> &'static str {
    match self {
      Self::Single => "single",
      Self::Lanes => "lanes",
      Self::Broadcast => "broadcast",
      Self::Async => "async",
    }
  }
}

pub struct Workload {
  pub name: &'static str,
  pub family: Family,
  /// Small iteration item count.
  pub lo: usize,
  /// Large iteration item count, always `2 * lo`.
  pub hi: usize,
  pub run: fn(usize, &mut Region<'_>),
}

pub const WORKLOADS: &[Workload] = &[
  Workload {
    name: "fill_drain",
    family: Family::Single,
    lo: 1024,
    hi: 2048,
    run: fill_drain,
  },
  Workload {
    name: "reserve_send",
    family: Family::Single,
    lo: 1024,
    hi: 2048,
    run: reserve_send,
  },
  Workload {
    name: "recv_many",
    family: Family::Single,
    lo: 1024,
    hi: 2048,
    run: recv_many,
  },
  Workload {
    name: "owned_reserve_batch_1",
    family: Family::Single,
    lo: 1024,
    hi: 2048,
    run: owned_reserve_batch_1,
  },
  Workload {
    name: "owned_reserve_batch_8",
    family: Family::Single,
    lo: 1024,
    hi: 2048,
    run: owned_reserve_batch_8,
  },
  Workload {
    name: "short_lived_channel_8",
    family: Family::Single,
    lo: 64,
    hi: 128,
    run: short_lived_channel_8,
  },
  Workload {
    name: "short_lived_channel_128",
    family: Family::Single,
    lo: 64,
    hi: 128,
    run: short_lived_channel_128,
  },
  Workload {
    name: "three_lanes_default",
    family: Family::Lanes,
    lo: 1023,
    hi: 2046,
    run: three_lanes_default,
  },
  Workload {
    name: "three_lanes_strict",
    family: Family::Lanes,
    lo: 1023,
    hi: 2046,
    run: three_lanes_strict,
  },
  Workload {
    name: "express_and_one",
    family: Family::Lanes,
    lo: 1024,
    hi: 2048,
    run: express_and_one,
  },
  Workload {
    name: "two_express_owned_batch",
    family: Family::Lanes,
    lo: 1024,
    hi: 2048,
    run: two_express_owned_batch,
  },
  Workload {
    name: "broadcast_1_4",
    family: Family::Broadcast,
    lo: 1024,
    hi: 2048,
    run: broadcast_1_4,
  },
  Workload {
    name: "broadcast_1_8",
    family: Family::Broadcast,
    lo: 1024,
    hi: 2048,
    run: broadcast_1_8,
  },
  Workload {
    name: "awaited_fill_drain",
    family: Family::Async,
    lo: 1024,
    hi: 2048,
    run: awaited_fill_drain,
  },
  Workload {
    name: "handoff_recv",
    family: Family::Async,
    lo: 1024,
    hi: 2048,
    run: handoff_recv,
  },
  Workload {
    name: "handoff_reserve",
    family: Family::Async,
    lo: 1024,
    hi: 2048,
    run: handoff_reserve,
  },
];

/// A clock that stands still at zero, so multi-lane workloads under the default policy's shape
/// read no machine clock and never branch on wall time.
#[derive(Debug, Clone, Copy)]
struct Still;

impl Clock for Still {
  #[inline]
  fn now(&self) -> Moment {
    Moment::from_nanos(0)
  }
}

type StillPolicy<L> = FirstOf<PassLimit<L>, Elapsed<L, Still>>;
type SingleSender = Sender<u64, Single, StillPolicy<Single>>;
type SingleReceiver = Receiver<u64, Single, StillPolicy<Single>>;

fn still_policy<L: Lane>() -> StillPolicy<L> {
  FirstOf::new(
    PassLimit::default(),
    Elapsed::with_clock(DEFAULT_MAX_WAIT, Still),
  )
}

/// Builds a one-lane channel of `capacity` under `DefaultPolicy`'s rules and stamp type, on the
/// still clock.
fn single_channel(capacity: usize) -> (SingleSender, SingleReceiver) {
  let capacity = NonZeroUsize::new(capacity).expect("workload capacity is non-zero");
  let options = Options::<Single>::from_fn(|Single| LaneOptions::new(capacity));
  channel_with(options, still_policy()).expect("workload capacity fits")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Lane)]
enum Three {
  High,
  Mid,
  Low,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Lane)]
enum ExpressAndOne {
  #[fairlane(express)]
  Express,
  Data,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Lane)]
enum TwoExpressAndOne {
  #[fairlane(express)]
  First,
  #[fairlane(express)]
  Second,
  Plain,
}

/// One lane with room for `n` items: `try_send` all `n`, then `try_recv` them all.
fn fill_drain(n: usize, region: &mut Region<'_>) {
  let (tx, rx) = single_channel(n);
  region(&mut || {
    for i in 0..n as u64 {
      tx.try_send(Single, black_box(i)).expect("channel has room");
    }
    for expected in 0..n as u64 {
      let received = rx
        .try_recv()
        .expect("channel is open")
        .expect("channel holds an item");
      assert_eq!(black_box(received.into_item()), expected);
    }
  });
}

/// As `fill_drain`, each send made through `try_reserve` and its permit's `send`.
fn reserve_send(n: usize, region: &mut Region<'_>) {
  let (tx, rx) = single_channel(n);
  region(&mut || {
    for i in 0..n as u64 {
      let permit = tx.try_reserve(Single).expect("channel has room");
      permit.send(black_box(i)).expect("channel is open");
    }
    for expected in 0..n as u64 {
      let received = rx
        .try_recv()
        .expect("channel is open")
        .expect("channel holds an item");
      assert_eq!(black_box(received.into_item()), expected);
    }
  });
}

/// Fill one lane as `fill_drain`, then drain with `try_recv_many` in batches of 32 into a buffer
/// allocated once outside the region.
fn recv_many(n: usize, region: &mut Region<'_>) {
  const BATCH: usize = 32;
  assert_eq!(n % BATCH, 0, "recv_many size must be a multiple of 32");
  let (tx, rx) = single_channel(n);
  let mut batch: Vec<Received<u64, Single>> = Vec::with_capacity(BATCH);
  region(&mut || {
    for i in 0..n as u64 {
      tx.try_send(Single, black_box(i)).expect("channel has room");
    }
    let mut seen = 0usize;
    while seen < n {
      let took = rx
        .try_recv_many(&mut batch, Quota::up_to(BATCH))
        .expect("channel is open and quota admits Single");
      assert_eq!(took, BATCH);
      assert_eq!(batch.len(), BATCH);
      for received in batch.drain(..) {
        assert_eq!(black_box(received.into_item()), seen as u64);
        seen += 1;
      }
    }
  });
}

/// One lane of capacity 8: `reserve_owned` and `send`, then `try_recv_many` of 1.
fn owned_reserve_batch_1(n: usize, region: &mut Region<'_>) {
  owned_reserve_batch::<1>(n, region);
}

/// One lane of capacity 8: `reserve_owned` and `send`, then `try_recv_many` of 8.
fn owned_reserve_batch_8(n: usize, region: &mut Region<'_>) {
  owned_reserve_batch::<8>(n, region);
}

/// One lane of capacity 8: send `BATCH` items through `reserve_owned` and `send`, then drain them
/// with `try_recv_many(BATCH)`, repeated until `n` items have passed through.
fn owned_reserve_batch<const BATCH: usize>(n: usize, region: &mut Region<'_>) {
  assert!(
    n.is_multiple_of(BATCH),
    "owned_reserve_batch size must be a multiple of its batch"
  );
  let (tx, rx) = single_channel(8);
  let mut batch: Vec<Received<u64, Single>> = Vec::with_capacity(BATCH);
  region(&mut || {
    let mut cx = Context::from_waker(Waker::noop());
    let mut seen = 0usize;
    while seen < n {
      for offset in 0..BATCH {
        let fut = pin!(tx.reserve_owned(Single));
        let permit = match fut.poll(&mut cx) {
          Poll::Ready(Ok(permit)) => permit,
          Poll::Ready(Err(_)) => panic!("channel closed during reserve_owned"),
          Poll::Pending => panic!("reserve_owned returned Pending when lane had room"),
        };
        permit
          .send(black_box((seen + offset) as u64))
          .expect("channel is open");
      }
      let took = rx
        .try_recv_many(&mut batch, Quota::up_to(BATCH))
        .expect("channel is open and quota admits Single");
      assert_eq!(took, BATCH);
      assert_eq!(batch.len(), BATCH);
      for received in batch.drain(..) {
        assert_eq!(black_box(received.into_item()), seen as u64);
        seen += 1;
      }
    }
  });
}

/// Build a one-lane channel of capacity 8, move one item through it, and drop it, `n` times.
fn short_lived_channel_8(n: usize, region: &mut Region<'_>) {
  short_lived_channel::<8>(n, region);
}

/// Build a one-lane channel of capacity 128, move one item through it, and drop it, `n` times.
fn short_lived_channel_128(n: usize, region: &mut Region<'_>) {
  short_lived_channel::<128>(n, region);
}

/// Build a one-lane channel of `CAP`, move one item through it, and drop both halves, `n` times.
fn short_lived_channel<const CAP: usize>(n: usize, region: &mut Region<'_>) {
  region(&mut || {
    for i in 0..n as u64 {
      let (tx, rx) = single_channel(CAP);
      tx.try_send(Single, black_box(i)).expect("channel has room");
      let received = rx
        .try_recv()
        .expect("channel is open")
        .expect("channel holds an item");
      assert_eq!(black_box(received.into_item()), i);
    }
  });
}

/// Three lanes under `FirstOf<PassLimit, Elapsed<Still>>`: 341 items per lane at `lo` (1023) and
/// 682 at `hi` (2046), drained through the policy's choice.
///
/// The real policy's machine clock reads lie outside this single-thread workload and inside the
/// criterion benchmarks `s5_lanes_saturated/*/default`.
fn three_lanes_default(n: usize, region: &mut Region<'_>) {
  assert_eq!(n % 3, 0, "three_lanes_default size must divide by 3");
  let per_lane = n / 3;
  let cap = NonZeroUsize::new(per_lane).expect("per-lane capacity is non-zero");
  let options = Options::<Three>::from_fn(|_| LaneOptions::new(cap));
  let (tx, rx) = channel_with::<u64, Three, _>(options, still_policy()).expect("capacity fits");
  region(&mut || {
    for lane in [Three::High, Three::Mid, Three::Low] {
      for i in 0..per_lane as u64 {
        tx.try_send(lane, black_box(i)).expect("lane has room");
      }
    }
    for _ in 0..n {
      let received = rx
        .try_recv()
        .expect("channel is open")
        .expect("channel holds an item");
      black_box(received.into_item());
    }
  });
}

/// Three lanes under `Strict`: 341 items per lane at `lo` (1023) and 682 at `hi` (2046), drained
/// in strict priority order.
fn three_lanes_strict(n: usize, region: &mut Region<'_>) {
  assert_eq!(n % 3, 0, "three_lanes_strict size must divide by 3");
  let per_lane = n / 3;
  let cap = NonZeroUsize::new(per_lane).expect("per-lane capacity is non-zero");
  let options = Options::<Three>::from_fn(|_| LaneOptions::new(cap));
  let (tx, rx) = channel_with::<u64, Three, _>(options, Strict).expect("capacity fits");
  region(&mut || {
    for lane in [Three::High, Three::Mid, Three::Low] {
      for i in 0..per_lane as u64 {
        tx.try_send(lane, black_box(i)).expect("lane has room");
      }
    }
    for expected_lane in [Three::High, Three::Mid, Three::Low] {
      for expected in 0..per_lane as u64 {
        let received = rx
          .try_recv()
          .expect("channel is open")
          .expect("channel holds an item");
        assert_eq!(received.lane(), expected_lane);
        assert_eq!(black_box(received.into_item()), expected);
      }
    }
  });
}

/// One express lane beside one data lane, under `FirstOf<PassLimit, Elapsed<Still>>`, each taking
/// half of `n`: fill both, then drain all `n`.
///
/// The real policy's machine clock reads lie outside this single-thread workload and inside the
/// criterion benchmarks `s5_lanes_saturated/*/default`.
fn express_and_one(n: usize, region: &mut Region<'_>) {
  assert_eq!(n % 2, 0, "express_and_one size must divide by 2");
  let half = n / 2;
  let cap = NonZeroUsize::new(half).expect("half capacity is non-zero");
  let options = Options::<ExpressAndOne>::from_fn(|_| LaneOptions::new(cap));
  let (tx, rx) =
    channel_with::<u64, ExpressAndOne, _>(options, still_policy()).expect("capacity fits");
  region(&mut || {
    for i in 0..half as u64 {
      tx.try_send(ExpressAndOne::Express, black_box(i))
        .expect("express lane has room");
      tx.try_send(ExpressAndOne::Data, black_box(i))
        .expect("data lane has room");
    }
    for expected in 0..half as u64 {
      let received = rx
        .try_recv()
        .expect("channel is open")
        .expect("express item is queued");
      assert_eq!(received.lane(), ExpressAndOne::Express);
      assert_eq!(black_box(received.into_item()), expected);
    }
    for expected in 0..half as u64 {
      let received = rx
        .try_recv()
        .expect("channel is open")
        .expect("data item is queued");
      assert_eq!(received.lane(), ExpressAndOne::Data);
      assert_eq!(black_box(received.into_item()), expected);
    }
  });
}

/// Two idle express lanes beside one plain lane, under `FirstOf<PassLimit, Elapsed<Still>>`:
/// fill `n` items on the plain lane through `reserve_owned` and `send`, then drain in batches of
/// 8 through `try_recv_many`.
fn two_express_owned_batch(n: usize, region: &mut Region<'_>) {
  const BATCH: usize = 8;
  assert!(
    n.is_multiple_of(BATCH),
    "two_express_owned_batch size must be a multiple of 8"
  );
  let cap = NonZeroUsize::new(n).expect("workload capacity is non-zero");
  let options = Options::<TwoExpressAndOne>::from_fn(|_| LaneOptions::new(cap));
  let (tx, rx) =
    channel_with::<u64, TwoExpressAndOne, _>(options, still_policy()).expect("capacity fits");
  let mut batch: Vec<Received<u64, TwoExpressAndOne>> = Vec::with_capacity(BATCH);
  region(&mut || {
    let mut cx = Context::from_waker(Waker::noop());
    for i in 0..n as u64 {
      let fut = pin!(tx.reserve_owned(TwoExpressAndOne::Plain));
      let permit = match fut.poll(&mut cx) {
        Poll::Ready(Ok(permit)) => permit,
        Poll::Ready(Err(_)) => panic!("channel closed during reserve_owned"),
        Poll::Pending => panic!("reserve_owned returned Pending when lane had room"),
      };
      permit.send(black_box(i)).expect("channel is open");
    }
    let mut seen = 0usize;
    while seen < n {
      let took = rx
        .try_recv_many(&mut batch, Quota::up_to(BATCH))
        .expect("channel is open and quota admits Plain");
      assert_eq!(took, BATCH);
      assert_eq!(batch.len(), BATCH);
      for received in batch.drain(..) {
        assert_eq!(received.lane(), TwoExpressAndOne::Plain);
        assert_eq!(black_box(received.into_item()), seen as u64);
        seen += 1;
      }
    }
  });
}

/// One `Broadcast` feeding four subscribers: fill `n` items through `try_send`, then let each
/// subscriber drain all `n`.
fn broadcast_1_4(n: usize, region: &mut Region<'_>) {
  broadcast_1::<4>(n, region);
}

/// As `broadcast_1_4`, through eight subscribers: more than a commit keeps slots for inline.
fn broadcast_1_8(n: usize, region: &mut Region<'_>) {
  broadcast_1::<8>(n, region);
}

/// One `Broadcast` feeding `N` subscribers: fill `n` items through `try_send`, then let each
/// subscriber drain all `n`.
fn broadcast_1<const N: usize>(n: usize, region: &mut Region<'_>) {
  let broadcast = Broadcast::<u64, Single, StillPolicy<Single>>::new();
  let receivers: [SingleReceiver; N] = std::array::from_fn(|_| {
    let (tx, rx) = single_channel(n);
    broadcast.subscribe(tx).expect("fresh channel subscribes");
    rx
  });
  region(&mut || {
    for i in 0..n as u64 {
      broadcast
        .try_send(Single, black_box(i))
        .expect("every subscriber has room");
    }
    for rx in &receivers {
      for expected in 0..n as u64 {
        let received = rx
          .try_recv()
          .expect("subscriber is open")
          .expect("subscriber holds an item");
        assert_eq!(black_box(received.into_item()), expected);
      }
    }
  });
}

/// As `fill_drain`, through the awaited doors (`send` and `recv`), each polled once on this thread
/// with a no-op waker. Every poll completes at once because room or an item is already there, so no
/// waker is stored or woken.
fn awaited_fill_drain(n: usize, region: &mut Region<'_>) {
  let (tx, rx) = single_channel(n);
  region(&mut || {
    let mut cx = Context::from_waker(Waker::noop());
    for i in 0..n as u64 {
      let fut = pin!(tx.send(Single, black_box(i)));
      match fut.poll(&mut cx) {
        Poll::Ready(Ok(())) => {}
        Poll::Ready(Err(_)) => panic!("channel closed during send"),
        Poll::Pending => panic!("send returned Pending when channel had room"),
      }
    }
    for expected in 0..n as u64 {
      let fut = pin!(rx.recv());
      match fut.poll(&mut cx) {
        Poll::Ready(Ok(received)) => assert_eq!(black_box(received.into_item()), expected),
        Poll::Ready(Err(_)) => panic!("channel ended during recv"),
        Poll::Pending => panic!("recv returned Pending when channel held an item"),
      }
    }
  });
}

/// An empty one-lane channel: for each of `n` items, poll `recv()` once (`Pending`, joining the
/// lane's arrivals line), `try_send` one item (giving the receive its notice and waking the no-op
/// waker), then poll the same future again (`Ready`).
fn handoff_recv(n: usize, region: &mut Region<'_>) {
  let (tx, rx) = single_channel(1);
  region(&mut || {
    let mut cx = Context::from_waker(Waker::noop());
    for i in 0..n as u64 {
      let mut fut = pin!(rx.recv());
      match fut.as_mut().poll(&mut cx) {
        Poll::Pending => {}
        Poll::Ready(Ok(_)) => panic!("recv completed on an empty channel"),
        Poll::Ready(Err(_)) => panic!("channel ended during handoff_recv"),
      }
      tx.try_send(Single, black_box(i)).expect("channel has room");
      match fut.as_mut().poll(&mut cx) {
        Poll::Ready(Ok(received)) => assert_eq!(black_box(received.into_item()), i),
        Poll::Ready(Err(_)) => panic!("channel ended after notice"),
        Poll::Pending => panic!("notified recv stayed Pending"),
      }
    }
  });
}

/// A full one-lane channel: for each of `n` items, poll `send(..)` once (`Pending`, joining the
/// lane's reserve line), `try_recv` one item (granting its room to the waiting reserve), then poll
/// the same future again (`Ready`, committing the item and leaving the channel full).
fn handoff_reserve(n: usize, region: &mut Region<'_>) {
  let (tx, rx) = single_channel(1);
  tx.try_send(Single, 0)
    .expect("empty channel takes initial item");
  let mut in_ring = 0_u64;
  region(&mut || {
    let mut cx = Context::from_waker(Waker::noop());
    for i in 0..n as u64 {
      let next = i + 1;
      let mut fut = pin!(tx.send(Single, black_box(next)));
      match fut.as_mut().poll(&mut cx) {
        Poll::Pending => {}
        Poll::Ready(Ok(())) => panic!("send completed on a full channel"),
        Poll::Ready(Err(_)) => panic!("channel closed during handoff_reserve"),
      }
      let received = rx
        .try_recv()
        .expect("channel is open")
        .expect("channel was full");
      assert_eq!(black_box(received.into_item()), in_ring);
      in_ring = next;
      match fut.as_mut().poll(&mut cx) {
        Poll::Ready(Ok(())) => {}
        Poll::Ready(Err(_)) => panic!("channel closed after grant"),
        Poll::Pending => panic!("granted send stayed Pending"),
      }
    }
  });
}
