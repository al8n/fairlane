<div align="center">
<h1>fairlane</h1>
</div>
<div align="center">

A bounded multi-lane MPMC channel: messages that name their own lane, a bound per lane, an
anti-starvation policy, batched receives, and both awaited and blocking doors.

[<img alt="github" src="https://img.shields.io/badge/github-al8n/fairlane-8da0cb?style=for-the-badge&logo=Github" height="22">][Github-url]
[<img alt="Build" src="https://img.shields.io/github/actions/workflow/status/al8n/fairlane/ci.yml?logo=Github-Actions&style=for-the-badge" height="22">][CI-url]
[<img alt="codecov" src="https://img.shields.io/codecov/c/gh/al8n/fairlane?style=for-the-badge&logo=codecov" height="22">][codecov-url]

[<img alt="docs.rs" src="https://img.shields.io/badge/docs.rs-fairlane-66c2a5?style=for-the-badge&labelColor=555555&logo=data:image/svg+xml;base64,PHN2ZyByb2xlPSJpbWciIHhtbG5zPSJodHRwOi8vd3d3LnczLm9yZy8yMDAwL3N2ZyIgdmlld0JveD0iMCAwIDUxMiA1MTIiPjxwYXRoIGZpbGw9IiNmNWY1ZjUiIGQ9Ik00ODguNiAyNTAuMkwzOTIgMjE0VjEwNS41YzAtMTUtOS4zLTI4LjQtMjMuNC0zMy43bC0xMDAtMzcuNWMtOC4xLTMuMS0xNy4xLTMuMS0yNS4zIDBsLTEwMCAzNy41Yy0xNC4xIDUuMy0yMy40IDE4LjctMjMuNCAzMy43VjIxNGwtOTYuNiAzNi4yQzkuMyAyNTUuNSAwIDI2OC45IDAgMjgzLjlWMzk0YzAgMTMuNiA3LjcgMjYuMSAxOS45IDMyLjJsMTAwIDUwYzEwLjEgNS4xIDIyLjEgNS4xIDMyLjIgMGwxMDMuOS01MiAxMDMuOSA1MmMxMC4xIDUuMSAyMi4xIDUuMSAzMi4yIDBsMTAwLTUwYzEyLjItNi4xIDE5LjktMTguNiAxOS45LTMyLjJWMjgzLjljMC0xNS05LjMtMjguNC0yMy40LTMzLjd6TTM1OCAyMTQuOGwtODUgMzEuOXYtNjguMmw4NS0zN3Y3My4zek0xNTQgMTA0LjFsMTAyLTM4LjIgMTAyIDM4LjJ2LjZsLTEwMiA0MS40LTEwMi00MS40di0uNnptODQgMjkxLjFsLTg1IDQyLjV2LTc5LjFsODUtMzguOHY3NS40em0wLTExMmwtMTAyIDQxLjQtMTAyLTQxLjR2LS42bDEwMi0zOC4yIDEwMiAzOC4ydi42em0yNDAgMTEybC04NSA0Mi41di03OS4xbDg1LTM4Ljh2NzUuNHptMC0xMTJsLTEwMiA0MS40LTEwMi00MS40di0uNmwxMDItMzguMiAxMDIgMzguMnYuNnoiPjwvcGF0aD48L3N2Zz4K" height="20">][doc-url]
[<img alt="crates.io" src="https://img.shields.io/crates/v/fairlane?style=for-the-badge&logo=data:image/svg+xml;base64,PD94bWwgdmVyc2lvbj0iMS4wIiBlbmNvZGluZz0iaXNvLTg4NTktMSI/Pg0KPCEtLSBHZW5lcmF0b3I6IEFkb2JlIElsbHVzdHJhdG9yIDE5LjAuMCwgU1ZHIEV4cG9ydCBQbHVnLUluIC4gU1ZHIFZlcnNpb246IDYuMDAgQnVpbGQgMCkgIC0tPg0KPHN2ZyB2ZXJzaW9uPSIxLjEiIGlkPSJMYXllcl8xIiB4bWxucz0iaHR0cDovL3d3dy53My5vcmcvMjAwMC9zdmciIHhtbG5zOnhsaW5rPSJodHRwOi8vd3d3LnczLm9yZy8xOTk5L3hsaW5rIiB4PSIwcHgiIHk9IjBweCINCgkgdmlld0JveD0iMCAwIDUxMiA1MTIiIHhtbDpzcGFjZT0icHJlc2VydmUiPg0KPGc+DQoJPGc+DQoJCTxwYXRoIGQ9Ik0yNTYsMEwzMS41MjgsMTEyLjIzNnYyODcuNTI4TDI1Niw1MTJsMjI0LjQ3Mi0xMTIuMjM2VjExMi4yMzZMMjU2LDB6IE0yMzQuMjc3LDQ1Mi41NjRMNzQuOTc0LDM3Mi45MTNWMTYwLjgxDQoJCQlsMTU5LjMwMyw3OS42NTFWNDUyLjU2NHogTTEwMS44MjYsMTI1LjY2MkwyNTYsNDguNTc2bDE1NC4xNzQsNzcuMDg3TDI1NiwyMDIuNzQ5TDEwMS44MjYsMTI1LjY2MnogTTQzNy4wMjYsMzcyLjkxMw0KCQkJbC0xNTkuMzAzLDc5LjY1MVYyNDAuNDYxbDE1OS4zMDMtNzkuNjUxVjM3Mi45MTN6IiBmaWxsPSIjRkZGIi8+DQoJPC9nPg0KPC9nPg0KPGc+DQo8L2c+DQo8Zz4NCjwvZz4NCjxnPg0KPC9nPg0KPGc+DQo8L2c+DQo8Zz4NCjwvZz4NCjxnPg0KPC9nPg0KPGc+DQo8L2c+DQo8Zz4NCjwvZz4NCjxnPg0KPC9nPg0KPGc+DQo8L2c+DQo8Zz4NCjwvZz4NCjxnPg0KPC9nPg0KPGc+DQo8L2c+DQo8Zz4NCjwvZz4NCjxnPg0KPC9nPg0KPC9zdmc+DQo=" height="22">][crates-url]
[<img alt="crates.io" src="https://img.shields.io/crates/d/fairlane?color=critical&logo=data:image/svg+xml;base64,PD94bWwgdmVyc2lvbj0iMS4wIiBzdGFuZGFsb25lPSJubyI/PjwhRE9DVFlQRSBzdmcgUFVCTElDICItLy9XM0MvL0RURCBTVkcgMS4xLy9FTiIgImh0dHA6Ly93d3cudzMub3JnL0dyYXBoaWNzL1NWRy8xLjEvRFREL3N2ZzExLmR0ZCI+PHN2ZyB0PSIxNjQ1MTE3MzMyOTU5IiBjbGFzcz0iaWNvbiIgdmlld0JveD0iMCAwIDEwMjQgMTAyNCIgdmVyc2lvbj0iMS4xIiB4bWxucz0iaHR0cDovL3d3dy53My5vcmcvMjAwMC9zdmciIHAtaWQ9IjM0MjEiIGRhdGEtc3BtLWFuY2hvci1pZD0iYTMxM3guNzc4MTA2OS4wLmkzIiB3aWR0aD0iNDgiIGhlaWdodD0iNDgiIHhtbG5zOnhsaW5rPSJodHRwOi8vd3d3LnczLm9yZy8xOTk5L3hsaW5rIj48ZGVmcz48c3R5bGUgdHlwZT0idGV4dC9jc3MiPjwvc3R5bGU+PC9kZWZzPjxwYXRoIGQ9Ik00NjkuMzEyIDU3MC4yNHYtMjU2aDg1LjM3NnYyNTZoMTI4TDUxMiA3NTYuMjg4IDM0MS4zMTIgNTcwLjI0aDEyOHpNMTAyNCA2NDAuMTI4QzEwMjQgNzgyLjkxMiA5MTkuODcyIDg5NiA3ODcuNjQ4IDg5NmgtNTEyQzEyMy45MDQgODk2IDAgNzYxLjYgMCA1OTcuNTA0IDAgNDUxLjk2OCA5NC42NTYgMzMxLjUyIDIyNi40MzIgMzAyLjk3NiAyODQuMTYgMTk1LjQ1NiAzOTEuODA4IDEyOCA1MTIgMTI4YzE1Mi4zMiAwIDI4Mi4xMTIgMTA4LjQxNiAzMjMuMzkyIDI2MS4xMkM5NDEuODg4IDQxMy40NCAxMDI0IDUxOS4wNCAxMDI0IDY0MC4xOTJ6IG0tMjU5LjItMjA1LjMxMmMtMjQuNDQ4LTEyOS4wMjQtMTI4Ljg5Ni0yMjIuNzItMjUyLjgtMjIyLjcyLTk3LjI4IDAtMTgzLjA0IDU3LjM0NC0yMjQuNjQgMTQ3LjQ1NmwtOS4yOCAyMC4yMjQtMjAuOTI4IDIuOTQ0Yy0xMDMuMzYgMTQuNC0xNzguMzY4IDEwNC4zMi0xNzguMzY4IDIxNC43MiAwIDExNy45NTIgODguODMyIDIxNC40IDE5Ni45MjggMjE0LjRoNTEyYzg4LjMyIDAgMTU3LjUwNC03NS4xMzYgMTU3LjUwNC0xNzEuNzEyIDAtODguMDY0LTY1LjkyLTE2NC45MjgtMTQ0Ljk2LTE3MS43NzZsLTI5LjUwNC0yLjU2LTUuODg4LTMwLjk3NnoiIGZpbGw9IiNmZmZmZmYiIHAtaWQ9IjM0MjIiIGRhdGEtc3BtLWFuY2hvci1pZD0iYTMxM3guNzc4MTA2OS4wLmkwIiBjbGFzcz0iIj48L3BhdGg+PC9zdmc+&style=for-the-badge" height="22">][crates-url]
<img alt="license" src="https://img.shields.io/badge/License-Apache%202.0/MIT-blue.svg?style=for-the-badge&fontColor=white&logoColor=f5c076&logo=data:image/svg+xml;base64,PCFET0NUWVBFIHN2ZyBQVUJMSUMgIi0vL1czQy8vRFREIFNWRyAxLjEvL0VOIiAiaHR0cDovL3d3dy53My5vcmcvR3JhcGhpY3MvU1ZHLzEuMS9EVEQvc3ZnMTEuZHRkIj4KDTwhLS0gVXBsb2FkZWQgdG86IFNWRyBSZXBvLCB3d3cuc3ZncmVwby5jb20sIFRyYW5zZm9ybWVkIGJ5OiBTVkcgUmVwbyBNaXhlciBUb29scyAtLT4KPHN2ZyBmaWxsPSIjZmZmZmZmIiBoZWlnaHQ9IjgwMHB4IiB3aWR0aD0iODAwcHgiIHZlcnNpb249IjEuMSIgaWQ9IkNhcGFfMSIgeG1sbnM9Imh0dHA6Ly93d3cudzMub3JnLzIwMDAvc3ZnIiB4bWxuczp4bGluaz0iaHR0cDovL3d3dy53My5vcmcvMTk5OS94bGluayIgdmlld0JveD0iMCAwIDI3Ni43MTUgMjc2LjcxNSIgeG1sOnNwYWNlPSJwcmVzZXJ2ZSIgc3Ryb2tlPSIjZmZmZmZmIj4KDTxnIGlkPSJTVkdSZXBvX2JnQ2FycmllciIgc3Ryb2tlLXdpZHRoPSIwIi8+Cg08ZyBpZD0iU1ZHUmVwb190cmFjZXJDYXJyaWVyIiBzdHJva2UtbGluZWNhcD0icm91bmQiIHN0cm9rZS1saW5lam9pbj0icm91bmQiLz4KDTxnIGlkPSJTVkdSZXBvX2ljb25DYXJyaWVyIj4gPGc+IDxwYXRoIGQ9Ik0xMzguMzU3LDBDNjIuMDY2LDAsMCw2Mi4wNjYsMCwxMzguMzU3czYyLjA2NiwxMzguMzU3LDEzOC4zNTcsMTM4LjM1N3MxMzguMzU3LTYyLjA2NiwxMzguMzU3LTEzOC4zNTcgUzIxNC42NDgsMCwxMzguMzU3LDB6IE0xMzguMzU3LDI1OC43MTVDNzEuOTkyLDI1OC43MTUsMTgsMjA0LjcyMywxOCwxMzguMzU3UzcxLjk5MiwxOCwxMzguMzU3LDE4IHMxMjAuMzU3LDUzLjk5MiwxMjAuMzU3LDEyMC4zNTdTMjA0LjcyMywyNTguNzE1LDEzOC4zNTcsMjU4LjcxNXoiLz4gPHBhdGggZD0iTTE5NC43OTgsMTYwLjkwM2MtNC4xODgtMi42NzctOS43NTMtMS40NTQtMTIuNDMyLDIuNzMyYy04LjY5NCwxMy41OTMtMjMuNTAzLDIxLjcwOC0zOS42MTQsMjEuNzA4IGMtMjUuOTA4LDAtNDYuOTg1LTIxLjA3OC00Ni45ODUtNDYuOTg2czIxLjA3Ny00Ni45ODYsNDYuOTg1LTQ2Ljk4NmMxNS42MzMsMCwzMC4yLDcuNzQ3LDM4Ljk2OCwyMC43MjMgYzIuNzgyLDQuMTE3LDguMzc1LDUuMjAxLDEyLjQ5NiwyLjQxOGM0LjExOC0yLjc4Miw1LjIwMS04LjM3NywyLjQxOC0xMi40OTZjLTEyLjExOC0xNy45MzctMzIuMjYyLTI4LjY0NS01My44ODItMjguNjQ1IGMtMzUuODMzLDAtNjQuOTg1LDI5LjE1Mi02NC45ODUsNjQuOTg2czI5LjE1Miw2NC45ODYsNjQuOTg1LDY0Ljk4NmMyMi4yODEsMCw0Mi43NTktMTEuMjE4LDU0Ljc3OC0zMC4wMDkgQzIwMC4yMDgsMTY5LjE0NywxOTguOTg1LDE2My41ODIsMTk0Ljc5OCwxNjAuOTAzeiIvPiA8L2c+IDwvZz4KDTwvc3ZnPg==" height="22">

</div>

## Introduction

`fairlane` is a bounded MPMC channel whose capacity is divided into lanes. A lane is a priority
class with its own queue and its own bound, so a full lane never holds a sender of another lane.

- **A message can name its own lane.** `#[derive(Routed)]` on a payload enum writes its lanes, one
  for each variant, and `tx.route(Job::Batch(rows))` sends each message to its own. Through the
  routed doors (`route`, its `try_` and `_blocking` forms, and a permit's `route`), a lane receives
  only its own variant. The plain doors take the lane they are given.
- **Lanes are your own enum.** `#[derive(Lane)]` numbers them in declaration order; lane 0 is
  served first.
- **Every lane has a bound,** and a capacity has no default: it is a required decision.
- **Express lanes** come first in the enum and are always served first; the policy never sees
  them.
- **A policy against starvation.** The default owes a lane service once it has been passed over 8
  times, or once its oldest item has waited 2 seconds, whichever comes first. Both numbers can be
  changed per lane while the channel runs.
- **Batched receives.** `recv_many` takes up to a limit in one call, choosing lane by lane for
  each item, with an optional limit per lane and a range of lanes it admits.
- **Every wait has three forms:** awaited (`send`, `reserve`, `recv`, `recv_many`), blocking
  (`send_blocking`, …), and one that never waits for room or an item (`try_send`, …). Any
  runtime will do, or none.
- **A wait can end at a limit:** awaited, until a future you give completes
  (`send_until`, …); blocking, at a timeout or a deadline (`send_timeout_blocking`, …). A send
  that gives up hands its item back.
- **Two steps where they help.** `reserve` waits for room and hands back a permit; the item is
  built and committed only once the room is there.
- **Handles you can count and weaken:** `sender_count`, `receiver_count`, `same_channel`, and a
  `WeakSender` that does not hold the channel open.
- **A `Stream` and two `Sink`s,** behind the `futures-core` and `futures-sink` features.

## Installation

```toml
[dependencies]
fairlane = { version = "0.1", features = ["derive"] }
```

## Quick start

```rust
use core::num::NonZeroUsize;

use fairlane::{LaneOptions, Options, Quota, Routed};

#[derive(Debug, Routed)]
enum Job {
  #[fairlane(express)]
  Control(&'static str),
  Interactive(u32),
  Batch(Vec<u8>),
}

let options = Options::from_fn(|lane| match lane {
  JobLane::Control => LaneOptions::new(NonZeroUsize::new(8).unwrap()),
  JobLane::Interactive => LaneOptions::new(NonZeroUsize::new(64).unwrap()),
  JobLane::Batch => LaneOptions::new(NonZeroUsize::new(1024).unwrap()),
});
let (tx, rx) = fairlane::channel::<Job, JobLane>(options).unwrap();

tx.route_blocking(Job::Batch(vec![1, 2, 3])).unwrap();
tx.route_blocking(Job::Interactive(7)).unwrap();
tx.route_blocking(Job::Control("pause")).unwrap();

let mut batch = Vec::new();
rx.recv_many_blocking(&mut batch, Quota::up_to(8)).unwrap();
let lanes: Vec<JobLane> = batch.iter().map(|received| received.lane()).collect();
assert_eq!(lanes, [JobLane::Control, JobLane::Interactive, JobLane::Batch]);
```

The options name the lane type through `from_fn`'s `match`, so `fairlane::channel::<Job, _>`
usually suffices; with `Options::from_fn(|_| …)`, name both.

### One item type, any lane

Any item goes to the lane its send names:

```rust
use core::num::NonZeroUsize;

use fairlane::{Lane, LaneOptions, Options, Quota};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Lane)]
enum Urgency {
  #[fairlane(express)]
  Control,
  Interactive,
  Batch,
}

let options = Options::from_fn(|lane| match lane {
  Urgency::Control => LaneOptions::new(NonZeroUsize::new(8).unwrap()),
  Urgency::Interactive => LaneOptions::new(NonZeroUsize::new(64).unwrap()),
  Urgency::Batch => LaneOptions::new(NonZeroUsize::new(1024).unwrap()),
});
let (tx, rx) = fairlane::channel::<&str, Urgency>(options).unwrap();

tx.send_blocking(Urgency::Batch, "reindex").unwrap();
tx.send_blocking(Urgency::Interactive, "search").unwrap();
tx.send_blocking(Urgency::Control, "pause").unwrap();

let mut batch = Vec::new();
rx.recv_many_blocking(&mut batch, Quota::up_to(8)).unwrap();
let items: Vec<&str> = batch.into_iter().map(|received| received.into_item()).collect();
assert_eq!(items, ["pause", "search", "reindex"]);
```

A channel of routed messages takes this form too: the lane given is used as it is.

A channel of one lane is `bounded`. The awaited forms, and a permit:

```rust
use fairlane::{Receiver, Sender, Single};

async fn produce(tx: Sender<u64>) {
  for item in 0..100 {
    // Waits for room; the item is committed only once a unit of room is held.
    let Ok(permit) = tx.reserve(Single).await else { return };
    if permit.send(item).is_err() {
      return;
    }
  }
}

async fn consume(rx: Receiver<u64>) -> u64 {
  let mut batch = Vec::new();
  let mut sum = 0;
  while rx.recv_many(&mut batch, 32).await.is_ok() {
    sum += batch.drain(..).map(|received| received.into_item()).sum::<u64>();
  }
  sum
}
```

Each received item carries its lane and its ordinal, its place in that lane: 0, 1, 2 and on, with
no gap.

## Waiting with a limit

Five doors that wait have a form with a limit, in both shapes:

| Door | Awaited, until the future `limit` completes | Blocking, with a time limit | Its error |
| --- | --- | --- | --- |
| `reserve` | `reserve_until(lane, limit)` | `reserve_timeout_blocking`, `reserve_deadline_blocking` | `ReserveTimeoutError` |
| `send` | `send_until(lane, item, limit)` | `send_timeout_blocking`, `send_deadline_blocking` | `SendTimeoutError<T>` |
| `route` | `route_until(msg, limit)` | `route_timeout_blocking`, `route_deadline_blocking` | `SendTimeoutError<T>` |
| `recv` | `recv_until(limit)` | `recv_timeout_blocking`, `recv_deadline_blocking` | `RecvTimeoutError` |
| `recv_many` | `recv_many_until(into, quota, limit)` | `recv_many_timeout_blocking`, `recv_many_deadline_blocking` | `RecvManyTimeoutError` |

Each answers what its door answers, or `Timeout`, and a send's `Timeout` carries its item back.
Each poll looks at the wait before the limit, and answers `Timeout` only where the limit is then
complete. A grant, an item or a close that came before that look at the wait wins; one that comes
after it goes on as it does after a dropped wait: a grant passes to the next in line, and an item
or a notice stays. No unit or notice is lost. A limit that has come already, or a zero timeout,
makes the door its `try_` form, answering `Timeout` where that finds no room or no item. A zero
timeout takes no deadline, so the door reads no clock for one; a policy may still read its own, as
`Elapsed` does. A timeout too large to add to now is no limit.

The limit of an awaited door is any future, so the clock is your runtime's, and fairlane names
none:

```rust
use core::future::Future;

use fairlane::{SendTimeoutError, Single};

/// Sends `job`, or hands it back where the lane is closed or the send gives up at `limit`. With
/// tokio, `limit` is `pin!(tokio::time::sleep(d))`: `Sleep` is not `Unpin`.
async fn send_or_shed(
  tx: &fairlane::Sender<String>,
  job: String,
  limit: impl Future + Unpin,
) -> Option<String> {
  match tx.send_until(Single, job, limit).await {
    Ok(()) => None,
    Err(SendTimeoutError::Timeout(job) | SendTimeoutError::Closed(job)) => Some(job),
  }
}
```

A limit that has not completed can bound the next door too, given by `limit.as_mut()`. fairlane
cannot tell that a limit completed in an earlier door, and timers do not promise to answer `Ready`
again once they have: tokio's `Sleep` may answer `Pending` for a turn where its task's budget is
spent, futures-timer's `Delay` throws under wasm-bindgen, and async-io's `Timer` never answers
again. To share one deadline across doors, give each door its own timer to that deadline, as
tokio's `sleep_until(deadline)` or async-io's `Timer::at(deadline)`.

## Handles

- **`sender_count` and `receiver_count`** are one reading each, true at one instant during the
  call. Never decide liveness by a count: `is_closed`, `closed()` and a send's answer are the doors
  for that. The senders counted include those held by an `OwnedPermit`, by a pending
  `reserve_owned`, and by a sink until its `poll_close`.
- **`same_channel`** tells whether two senders, or two receivers, are of one channel: an identity,
  true for as long as both live.
- **`tx.downgrade()`** gives a `WeakSender`, which is not counted as a sender and does not hold the
  channel open: the channel closes when its last `Sender` goes, whatever weak senders exist.
  `upgrade()` gives a `Sender` while one is alive, and `None` once the last has gone, for ever
  after.

## Streams and sinks

Three adapters, each owning its handle and giving it back by reference with `get_ref`:

- **`rx.into_stream()`** (`futures-core`): a `RecvStream`, which is `recv` again and again, and
  ends once every lane is closed and empty.
- **`tx.into_sink(lane)`** (`futures-sink`): a `LaneSink`, whose `poll_ready` reserves one unit of
  room in its lane and whose `start_send` commits through it.
- **`tx.into_routed_sink()`** (`futures-sink`): a `RoutedSink`, which sends each message to the
  lane it names, holding one message at most while that lane is full.

A sink's `poll_close` lets go of its own sender. It does not close the channel, which closes where
that sender was the last.

A sink holds what a reserve holds: a place in its lane's line, and, once granted, a unit of that
lane's room, which other senders of the lane find taken until the sink sends through it, is
dropped, or lets it go at `poll_close`. A close of the lane also settles a grant the sink's wait has
not collected. A routed sink reserves in no other lane, so it holds back no sender of another lane.
An item given to a sink's `send` or `feed` future is that future's until `start_send` takes it, and
a future dropped before then drops it. Once a routed sink holds the message, a dropped `send`
future leaves it in the sink, and a later flush delivers it, or hands it back in `Closed` where its
lane has closed.

**Cancel safety.** Every awaited door's documentation says what its future leaves behind when it is
dropped while it waits, as the loser of a `select!` is: no unit and no notice is lost, and only a
send's item goes with its future, which you keep by reserving first or by giving the other branch
to `send_until` as its limit.

## Policies

| Policy | A lane is owed service |
| --- | --- |
| `Strict` | never: strict priority |
| `PassLimit` | once it has been passed over a number of times |
| `Elapsed` | once its oldest item has waited longer than a duration, by the policy's clock |
| `FirstOf<A, B>` | once either `A` or `B` says so |
| `DefaultPolicy` | `FirstOf<PassLimit, Elapsed>`, with `DEFAULT_PASS_LIMIT` (8) and `DEFAULT_MAX_WAIT` (2 s) |

`channel_with(options, policy)` takes any of them, or your own `Policy`. A policy is pure: it reads
a view of the waiting lanes and names the one owed, or none.

## Wakers, policies and items

A channel runs five kinds of your code while it works: the `Waker`s of the tasks that wait on it,
its `Policy`, a routed message's `lane`, the limit given to an `_until` door, and the destructors of
its items. It has no executor of its own, so all of it runs on the thread of the call that set it
off.

- **A `Waker` must not panic, must not block on the channel or wait for another party's progress
  through it, and must not call a fairlane channel operation,** from `wake`, `wake_by_ref`, `clone`
  or `drop`: no send, receive or close, and no drop of a fairlane handle, permit, future, stream or
  sink. A wake should be prompt and only schedule its task, as executors expect. A channel runs
  every waker outside its locks, once the state changes the wake stands for are made.
  - Fairlane's own waker, for its blocking calls, is std's `Thread::unpark`. On some targets
    (Windows 7's keyed events, the pthread parker) an unpark waits for the parked thread to reach
    its wait.
  - That thread needs no channel lock to get there: every queue guard is let go before it parks.
    So the unpark can delay the wakes after it, but never stop them.
- **A receive that is woken must be polled promptly, or dropped.** A commit's notice goes to one
  waiting receive, and a receive holds at most one. One woken and left unpolled keeps its notice,
  so it can hold back other receives of the same lanes until it is polled or dropped. It delays
  them; it never loses an item or a unit of capacity. The blocking calls poll as soon as they are
  woken, so they keep this by themselves. A `RecvStream` is a receive that stays, and the same holds
  of it.
- **A `Policy` must not block, and must not call any channel operation, on any channel.** Its
  `stamp` and `owed`, and the clock they read, run while a channel holds its choice lock, or while
  a send holds room it has not committed. A call into a channel there may deadlock, as any callback
  run under a lock may. Where it is cheap to tell, the call is refused by name instead: a receive,
  or a reserve that must wait, made on the same thread inside the choice of the same channel,
  panics with the cause.
- **A routed message's `lane` must not block, and must not call into fairlane.** It runs once at a
  routed door's entry, and inside a permit's `route`, while that permit holds its unit.
- **A limit must not block, and must not call into the channel it limits.** The future given to an
  `_until` door is polled inside that door's poll: at the first poll before its wait joins a line,
  and after that while the wait holds its place. A limit that panics, in its poll or in its
  output's drop, unwinds out of the poll; the door's future leaves its line when it is dropped,
  and never polls a limit that has completed. Given to a second door after it has completed, a
  limit must answer `Ready` again: fairlane cannot tell that it completed in an earlier door.
- **An item's `Drop` must not block on anyone who waits on the same channel.** A disconnect drops
  the items it lets go, and a refund can run beside an item's drop; a destructor that waits for a
  sender or a receiver of the channel may deadlock. A close runs the wakes it resolves before the
  destructors of the items it drops, but a wake that a concurrent close is delivering may run
  later, so the order is no promise a destructor can wait on. The last receiver drops the queued
  items as a `Vec` does: if an item's destructor panics, the rest are still dropped, and their room
  given back, while it unwinds, and a second panic aborts the process.
- **A `Policy::Stamp` should be small,** a few words: a receive's view of the lanes holds one
  reading per lane, each with a stamp, on the stack.

**What a breach still guarantees.** There is no undefined behaviour, and no unit of capacity is
lost. Others are not promised a prompt wake: a notification or a grant given to a task whose waker
panicked stays with that task's future until the future is polled or dropped. A panic unwinds out of
the call that ran the code. The value that call was handing back on that thread may be dropped by
the unwind: the item of a single receive (`try_recv`, `recv` in each of its forms, and a stream's),
or a send's item, which it was given by value. A send with a limit joins them: where a waker panics
as it gives up, the item it was handing back goes with the unwind. A batched receive keeps every
item it took in its `Vec`. The panic is not swallowed: that would hide a bug in the executor or the
policy.

**Fairlane allocates as std does.** During a call, an allocation failure aborts the process, as
`Vec::push` does. At construction, a capacity that cannot be laid out or allocated is refused as
`Malformed::Capacity`, since it comes from your options.

## Features

| Feature | Default | What it adds |
| --- | --- | --- |
| `derive` | no | `#[derive(Lane)]` and `#[derive(Routed)]`, each re-exported beside its trait. Identifiers beginning with `__fairlane` are reserved for them, and `#[derive(Routed)]` refuses a type parameter named like the message, and a const parameter named like its lane enum. Each reports, in one pass, a refusal for every word it can read; a refused word may hide the checks that depend on it; they read words in their own attributes alone; and an input that syn cannot parse gets syn's own error. They support editions 2018 and later, and stable Rust's syntax. Their code reaches `core` by its absolute path: a crate that renames `core` in its extern prelude, or shadows a built-in attribute they write (`derive`, `inline`, `doc`, `automatically_derived` or a lint level), is outside their contract. Neither overrides a lint, so a crate's `forbid` holds over their code |
| `serde` | no | `Serialize` and `Deserialize` for `LaneOptions`, `Options` and `PerLane`: a map keyed by each lane's name, every lane required |
| `either` | no | `Policy` for `either::Either`: one policy of two, chosen at run time |
| `futures-core` | no | `Stream` for a receiver: `Receiver::into_stream`, and `fairlane::stream::RecvStream` |
| `futures-sink` | no | `Sink` for a sender: `Sender::into_sink`, `Sender::into_routed_sink`, and `fairlane::sink` |
| `test-util` | no | `ManualClock`, a clock a test sets |

The crate needs the standard library: it parks threads. It needs 64-bit atomics. Rust 1.85 is the
MSRV.

## Verification

- Every law is checked against a sequential model of the channel: the unit laws, and random
  walks that compare the channel with the model step by step.
- Concurrent histories on real threads are checked for linearizability against the same model.
- The waits and wakes are modelled under [loom](https://crates.io/crates/loom), every actor its
  own thread.
- The ring, the only `unsafe` code, runs under Miri with both Tree Borrows and Stacked Borrows.
- The derives' refusals are compile-fail tests.

## Benchmarks

`fairlane-bench`, a member of the workspace that is never published, compares fairlane with
flume, crossbeam-channel, async-channel, kanal and tokio's mpsc:

```bash
cargo bench -p fairlane-bench
```

#### License

`fairlane` is under the terms of both the MIT license and the
Apache License (Version 2.0).

See [LICENSE-APACHE](LICENSE-APACHE), [LICENSE-MIT](LICENSE-MIT) for details.

Copyright (c) 2026 Al Liu.

[Github-url]: https://github.com/al8n/fairlane/
[CI-url]: https://github.com/al8n/fairlane/actions/workflows/ci.yml
[doc-url]: https://docs.rs/fairlane
[crates-url]: https://crates.io/crates/fairlane
[codecov-url]: https://app.codecov.io/gh/al8n/fairlane/
