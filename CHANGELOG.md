# Changelog

All notable changes to this crate are documented here. The project follows semantic versioning;
before 1.0, a minor bump (0.x to 0.y) signals a breaking change.

New entries go under `## Unreleased`. A release renames that section to `## X.Y.Z (YYYY-MM-DD)` and
opens a new, empty `## Unreleased` above it. `ci/changelog.sh` checks this structure on every pull
request, and `release.yml` publishes the released section as the GitHub Release notes.

## Unreleased

## 0.2.0 (2026-12-26)

- `sink::SinkError` and `broadcast::SinkError` gain `SinkClosed(Option<T>)` (final, after
  `poll_close`; renamed from `broadcast::SinkError::Closed`) and `Held(T)` (the message
  a routed sink held was refused by `poll_ready`, `poll_flush` or `poll_close`; not final, unless
  `poll_close` answered it). `sink::SinkError::Closed` now means the lane is closed alone.
- A door's future panics by its name where it is polled after it has answered `Ready`, as an
  `async fn` does, and implements `FusedFuture` behind `futures-core`. `RecvStream` still answers
  `None` once ended, and a closed sink still answers its error.
- In a human-readable serde format, `LaneOptions` refuses sequences and `express: null`, and
  writes a present `express` as a plain `bool` (leave `express` out to keep the lane's own
  declaration). Read through serde's buffer (a flattened field, an untagged or internally tagged
  enum), every format reads as human-readable, so a format that is neither human-readable nor
  read by position alone does not read back, through such a buffer, what it wrote.
- The `serde` feature depends on `serde` (with no default features) in the place of `serde_core`:
  an older locked `serde` has traits of its own, so the impls did not exist for its users and
  nothing said why, whereas now Cargo's resolver answers it.
- Both `#[derive(Lane)]` and `#[derive(Routed)]` refuse a relative `crate = "…"` path beginning
  with the derived enum's own name (and `#[derive(Routed)]` still refuses one beginning with the
  lane enum's name).
- A lane's life is 2^61 − 1 items, where 0.1 took 2^63 − 1: an item's ordinal stays below that
  number.
- A lane's largest capacity is the smaller of 2^61 − 1 and `usize::MAX`, where 0.1 took
  `usize::MAX >> 2`: a larger one is refused as `Malformed::Capacity`.
- `Snapshot::remaining` is derived from two readings, where 0.1 read one word: while a reserve
  waits, it can show free units for an instant. Before the call that gave them back returns, they
  go to the waiting reserves, oldest first, and what is left once none waits is free.
- The MSRV is 1.95, where 0.1 took 1.85.
- A new feature, `parking_lot`, on by default: the crate's locks are `parking_lot`'s, and std's
  without it. On `wasm32-unknown-unknown` they are std's whatever it reads.
- `#[derive(Routed)]` accepts `#[fairlane(lane(type = "…", derive(…)))]` to append extra derives
  to the generated lane enum.
- `TrySendError`, `RouteError`, `broadcast::TrySendError` and `broadcast::RouteError` gain
  `into_inner`.
- Deserializing `PerLane` or `Options` checks the lane vocabulary before reading the map, so a
  hand-written `Lane` with two lanes of one name or a missing `from_index` is refused by the
  vocabulary's fault on read as well as on write.
- A blocking send or reserve, `route_blocking` and the timed forms among them, may spin for a few
  microseconds where other reserves are in line, or where its lane is nearly full, before it
  parks. So may a broadcast's blocking doors: their walk, once at most at each subscriber in one
  call, holding meanwhile the room they took in the subscribers before; and their wait, before
  each park, while it stands behind other reserves in a subscriber's line.
- Each of these answers is ordered against the caller's other calls, on the same channel and on
  any other, on every machine: a receive that reads its lanes ended, a send refused because its
  lane closed, `take_departed`'s `None`, a `WeakSender::upgrade` that answers `None`, and
  `sender_count`, `receiver_count` and `subscriber_count`. On a machine with a weak memory order,
  such as Arm, 0.1 could give any of them out of that order.
- A broadcast's commit makes a copy of its item, and reads a `stamp`, only for the subscribers
  that have not left by the time it begins, where 0.1 copied the item for every subscriber but the
  last, and read every subscriber's stamp.
- A broadcast's blocking doors, its doors with a limit and its timed doors keep the room their
  first walk took where a subscriber has none, and wait there, as `reserve` does. 0.1 tried once,
  gave that room back, and took it again in its wait.
- A broadcast's send that waits goes back for the set of subscribers once at most in each poll,
  besides the subscribers it finds closed: where the set changes again while a poll runs, that poll
  wakes its own waker and answers `Pending`, holding what it holds. So no stream of changes of the
  set holds a poll, or keeps a door with a deadline or a limit from it.
- A send through a broadcast begins with the set of subscribers its handle last saw, and takes the
  broadcast's lock to begin only where the set has changed since, where 0.1 took it at the start
  of every send. Each handle has a small lock of its own for that: producers that share one handle
  by reference meet there, so each should keep a clone. A send that is just beginning can hold, for
  an instant, a set that an `unsubscribe` or a departure has replaced: it takes no room in the
  subscriber that left, and delivers nothing to it.
- A broadcast keeps the departures that nobody has taken as the caller sets them: `Departures`,
  with `All`, `Latest(n)` and `Discard`, and `Broadcast::with_departures`, `set_departures`,
  `departures` and `missed_departures`. `Broadcast::new()` keeps the latest 1024 departures that
  nobody has taken, where 0.1 kept every one: a departure past them drops the oldest, and counts
  it in `missed_departures`.
- A send through a broadcast's handle to more than five subscribers leaves the slots of the
  subscribers beyond the fifth in that handle, for its next send, where 0.1 allocated them at each
  send; and it keeps the wakers it takes out in those slots, where 0.1 allocated above eight. So a
  handle keeps the room of its largest send while it is idle.
- `Policy::needs_stamp`, new: whether a choice of the policy may read its stamps. A channel asks it
  once, when it is built. The default answers `true` for a stamp that has a size, and a policy that
  wraps another answers the other's.
- A commit takes a policy's `stamp` only where a choice can read it: in a lane that is not express,
  beside another that is not, under a policy that needs stamps. 0.1 took one at every commit to a
  lane that is not express, in a channel of two lanes or more. Where none is recorded, a view shows
  its `now` as each lane's oldest, whatever the stamp's size.
- Every `Monotonic` counts from one start, the first reading of any of them in the process, so the
  moments of any two compare; 0.1 started each at its `new`. `Monotonic::new` is `const`, and reads
  no clock. So on a target with no clock, such as `wasm32-unknown-unknown`, `channel` builds a
  channel, whose first commit to a lane that takes stamps (or receive that reads the clock) panics,
  where 0.1 panicked in `channel`.
- `Stamps::new`, for a view built by hand in a test of a `FirstOf`.

## 0.1.1 (2026-12-04)

0.1.0 was published the same day; 0.1.1 is the release to use.

- The first release: `fairlane`, a bounded MPMC channel of several lanes, and `fairlane-derive`,
  its `#[derive(Lane)]` and `#[derive(Routed)]`.
  - A message that names its own lane: `Routed`, and `#[derive(Routed)]`, which writes the
    message's lane enum beside it. A sender's `route`, `try_route` and `route_blocking` send it to
    that lane, and a permit's `route` refuses one of another lane as `RouteError::WrongLane`.
  - A bound per lane, express lanes, and a policy against starvation: `Strict`, `PassLimit`,
    `Elapsed`, `FirstOf`, and `DefaultPolicy` (a count and a time, whichever comes first).
  - `recv_many` with a `Quota`: a limit, a limit per lane, and a range of lanes.
  - Every wait awaited, blocking, or not at all; permits, borrowed and owned; per-lane ordinals; a
    `Snapshot` of the queues.
  - A wait with a limit: `reserve`, `send`, `route`, `recv` and `recv_many` each with an `_until`
    form, which gives up when a future completes, and `_timeout_blocking` and `_deadline_blocking`
    forms. A send that gives up hands its item back. Their errors are `ReserveTimeoutError`,
    `SendTimeoutError`, `RecvTimeoutError` and `RecvManyTimeoutError`.
  - `WeakSender`, from `Sender::downgrade`, and each handle's `sender_count`, `receiver_count` and
    `same_channel`.
  - `Receiver::into_stream`, a `Stream`, behind `futures-core`; and `Sender::into_sink` and
    `Sender::into_routed_sink`, two `Sink`s, behind `futures-sink`.
  - `Broadcast`, a fan-out: an item sent through it is committed to every subscriber that is
    alive, or to none, and each subscriber is a fairlane channel of the caller's own. It has
    `subscribe`, `unsubscribe`, `subscriber_count` and `take_departed`; the sender's doors,
    `reserve`, `send` and `route`, in each of their forms; a permit, `broadcast::Permit`; and
    `Broadcast::into_sink` and `Broadcast::into_routed_sink`, behind `futures-sink`. Its errors, in
    `fairlane::broadcast`, answer `NoSubscribers` where a channel's answer `Closed`.
  - Each awaited door's documentation says what its future leaves behind when it is dropped while
    it waits, as the loser of a `select!` is.
