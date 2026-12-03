# Changelog

All notable changes to this crate are documented here. The project follows semantic versioning;
before 1.0, a minor bump (0.x to 0.y) signals a breaking change.

New entries go under `## Unreleased`. A release renames that section to `## X.Y.Z (YYYY-MM-DD)` and
opens a new, empty `## Unreleased` above it. `ci/changelog.sh` checks this structure on every pull
request, and `release.yml` publishes the released section as the GitHub Release notes.

## Unreleased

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
  - Each awaited door's documentation says what its future leaves behind when it is dropped while
    it waits, as the loser of a `select!` is.
