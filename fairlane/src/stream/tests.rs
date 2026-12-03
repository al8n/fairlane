//! Laws of the stream adapter: it is `recv`, again and again; a pending stream is in line; and a
//! dropped stream gives its notice again.

use core::{num::NonZeroUsize, pin::Pin, task::Poll};

use futures_core::{FusedStream, Stream};

use crate::{
  LaneOptions, Options, Strict, bounded, channel_with,
  testing::{Probe, Three, poll_with},
};

fn cap(n: usize) -> NonZeroUsize {
  NonZeroUsize::new(n).unwrap()
}

/// Polls `stream` once with `waker`.
fn next<S: Stream + Unpin>(stream: &mut S, waker: &core::task::Waker) -> Poll<Option<S::Item>> {
  Pin::new(stream).poll_next(&mut core::task::Context::from_waker(waker))
}

/// S-1: a stream is `recv`, again and again. Items come as a receive takes them, express first,
/// each with its lane and its ordinal; an open channel that is only empty answers `Pending`. After
/// the close and the drain the stream answers `None`, and `None` again, and `is_terminated` is
/// then true.
#[test]
fn a_stream_is_recv_again_and_again() {
  let options = Options::from_fn(|lane| {
    let options = LaneOptions::new(cap(4));
    if lane == Three::A {
      options.with_express(true)
    } else {
      options
    }
  });
  let (tx, rx) = channel_with::<u32, Three, _>(options, Strict).unwrap();
  tx.try_send(Three::B, 20).unwrap();
  tx.try_send(Three::B, 21).unwrap();
  tx.try_send(Three::A, 10).unwrap();
  let mut stream = rx.into_stream();
  let (_, waker) = Probe::new();

  let mut got = Vec::new();
  for _ in 0..3 {
    let Poll::Ready(Some(received)) = next(&mut stream, &waker) else {
      panic!("three items are queued");
    };
    got.push((received.lane(), received.ordinal(), received.into_item()));
  }
  assert_eq!(
    got,
    [(Three::A, 0, 10), (Three::B, 0, 20), (Three::B, 1, 21)],
    "express first, then each lane in its order, with its ordinals"
  );
  assert!(
    next(&mut stream, &waker).is_pending(),
    "an open channel that is only empty is no end"
  );
  assert!(!stream.is_terminated());

  tx.try_send(Three::C, 30).unwrap();
  assert!(tx.close());
  assert!(matches!(
    next(&mut stream, &waker),
    Poll::Ready(Some(ref received)) if *received.item() == 30
  ));
  assert!(matches!(next(&mut stream, &waker), Poll::Ready(None)));
  assert!(matches!(next(&mut stream, &waker), Poll::Ready(None)));
  assert!(stream.is_terminated());
}

/// S-2: a pending stream is in line. It is counted as a waiting receiver on every lane; a commit
/// wakes its waker; and its next poll yields the item.
#[test]
fn a_pending_stream_is_in_line() {
  let options = Options::from_fn(|_| LaneOptions::new(cap(2)));
  let (tx, rx) = channel_with::<u32, Three, _>(options, Strict).unwrap();
  let mut stream = rx.into_stream();
  let (probe, waker) = Probe::new();
  assert!(next(&mut stream, &waker).is_pending());
  let snapshot = tx.snapshot();
  for lane in Three::ALL {
    assert_eq!(
      snapshot.receivers_waiting(lane),
      1,
      "the stream is in the line of {lane:?}"
    );
  }
  tx.try_send(Three::C, 7).unwrap();
  assert!(probe.take(), "the commit woke the stream");
  assert!(matches!(
    next(&mut stream, &waker),
    Poll::Ready(Some(ref received)) if *received.item() == 7
  ));
  assert_eq!(tx.snapshot().receivers_waiting(Three::A), 0);
}

/// S-3: a dropped stream gives its notice again. Two receives in line, the stream first; a
/// commit's notice goes to the stream; the stream is dropped; the other receive is woken, and
/// takes the item.
#[test]
fn a_dropped_stream_gives_its_notice_again() {
  let (tx, rx) = bounded::<u32>(cap(2)).unwrap();
  let other = rx.clone();
  let mut stream = rx.into_stream();
  let (_, waker) = Probe::new();
  assert!(
    next(&mut stream, &waker).is_pending(),
    "the stream joins first"
  );
  let (other_probe, other_waker) = Probe::new();
  let mut recv = other.recv();
  assert!(
    poll_with(&mut recv, &other_waker).is_pending(),
    "the other receive joins behind"
  );
  tx.try_send(crate::Single, 3).unwrap();
  drop(stream);
  assert!(other_probe.take(), "the notice was given again");
  assert!(matches!(
    poll_with(&mut recv, &other_waker),
    Poll::Ready(Ok(ref received)) if *received.item() == 3
  ));
}
