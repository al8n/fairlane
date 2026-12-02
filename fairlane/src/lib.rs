// The README's examples use `#[derive(Routed)]` and `#[derive(Lane)]`, so it is the crate's page
// with `derive` on, as on docs.rs.
#![cfg_attr(feature = "derive", doc = include_str!("../README.md"))]
#![cfg_attr(
  not(feature = "derive"),
  doc = "A bounded multi-lane MPMC channel: messages that name their own lane, a bound per lane, \
         an anti-starvation policy, batched receives, and both awaited and blocking doors. Built \
         with the `derive` feature, as on docs.rs, this page is the README, with its examples and \
         the contracts your code keeps inside a channel (\"Wakers, policies and items\"): a \
         `Waker` must not panic, block on a channel or wait for another party's progress through \
         it, or call into a channel; a receive that is woken must be polled promptly, or dropped, \
         since one left unpolled keeps its notice and can delay the others, though it loses no \
         item and no unit; a `Policy` must not block or call into any channel; a routed \
         message's `lane` must not block or call into fairlane; an item's `Drop` must not block \
         on anyone who waits on the same channel. The last receiver drops the queued items as a \
         `Vec` does: if an item's destructor panics, the rest are still dropped and their room \
         given back while it unwinds, and a second panic aborts the process. Fairlane allocates \
         as std does: during a call, an allocation failure aborts the process, as `Vec::push` \
         does; at construction, a capacity that cannot be laid out or allocated is refused as \
         `Malformed::Capacity`."
)]
#![cfg_attr(docsrs, feature(doc_cfg))]
#![cfg_attr(docsrs, allow(unused_attributes))]
#![deny(missing_docs)]
#![deny(unsafe_code)]

#[cfg(all(loom, not(feature = "loom")))]
compile_error!("`--cfg loom` builds fairlane on loom, which needs fairlane's `loom` feature");

#[cfg(not(target_has_atomic = "64"))]
compile_error!(
  "fairlane needs 64-bit atomics: a ring position, which is an item's ordinal, is an `AtomicU64`"
);

pub use channel::{bounded, channel, channel_with};
#[cfg(feature = "test-util")]
#[cfg_attr(docsrs, doc(cfg(feature = "test-util")))]
pub use clock::ManualClock;
pub use clock::{Clock, Moment, Monotonic};
pub use error::{Closed, Ended, RouteError, SendError, TryReserveError, TrySendError};
pub use lane::{Lane, PerLane, Single};
pub use options::{LaneOptions, Malformed, Options};
pub use permit::{OwnedPermit, Permit};
pub use policy::{
  DEFAULT_MAX_WAIT, DEFAULT_PASS_LIMIT, DefaultPolicy, Elapsed, FirstOf, LaneView, PassLimit,
  Policy, Stamps, Strict,
};
pub use quota::Quota;
pub use receiver::{Received, Receiver, Recv, RecvMany, RecvManyError};
pub use routed::Routed;
pub use sender::{Reserve, ReserveOwned, Sender, Sending, WhenClosed};
pub use snapshot::Snapshot;

/// `#[derive(Lane)]` for a fieldless enum: the lanes in declaration order, index 0 first.
///
/// ```
/// #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, fairlane::Lane)]
/// enum Urgency {
///   #[fairlane(express)]
///   Wake,
///   Interactive,
///   #[fairlane(name = "bulk")]
///   Batch,
/// }
///
/// use fairlane::Lane as _;
/// assert_eq!(Urgency::Batch.index(), 2);
/// assert_eq!(Urgency::Batch.as_str(), "bulk");
/// assert!(Urgency::Wake.is_express());
/// ```
///
/// The words, all in one `#[fairlane(…)]` attribute:
///
/// - on a variant, `express`: the lane is express unless its options say otherwise. Express lanes
///   come first;
/// - on a variant, `name = "…"`: the lane's [`as_str`](Lane::as_str), where the snake-case name of
///   the variant will not do;
/// - on the enum, `crate = "…"`: the path to this crate, for a crate that re-exports it.
///
/// It refuses, each by name, at compile time: an item that is not an enum; generic parameters; an
/// enum with no variant, or with more than 256; a variant with fields; a variant with a
/// discriminant; an express lane behind one that is not; two lanes of one name; an unknown word; a
/// word given twice; `express` given a value; `name` or `crate` given no string, or a string with a
/// suffix; a `crate` that is not a module's path, that has a path keyword where Rust takes none, or
/// a keyword of any edition not written raw (`r#async`); a word on a generic parameter, on a
/// field, or inside a type, a bound or an expression; any attribute inside the where clause, which
/// the derive copies onto its impl; a name beginning with `__fairlane`, wherever the enum carries
/// one.
///
/// It reports, in one pass, a refusal for every word it can read. A refused word may hide the
/// checks that depend on it: those across the variants, of a variant with a refused word; the
/// limit of 256 lanes, beside another refusal; and the words on an item that is not an enum. A
/// macro's arguments and an attribute's are opaque: it reads no word in them, and refuses no name
/// there. An input that syn's derive parser cannot read, such as edition 2015's `enum Job<async>`,
/// is refused by syn's own error, outside this contract.
///
/// Identifiers beginning with `__fairlane` are reserved for fairlane's derives: every private name
/// a derive binds or writes begins with `__fairlane_`. The enum may not take one or name one
/// anywhere, and an item of yours beside a derived enum must not take one either. In public, this
/// derive writes only the enum's `Lane` impl. The code it writes reaches `core` by its absolute
/// path, `::core`: a crate that renames `core` in its extern prelude is outside the derives'
/// contract. It overrides no lint, so a crate's `forbid` holds over it, and its impl takes the
/// enum's lint levels, `expect` as `allow`.
#[cfg(feature = "derive")]
#[cfg_attr(docsrs, doc(cfg(feature = "derive")))]
pub use fairlane_derive::Lane;

/// `#[derive(Routed)]` for a message enum: it writes the enum of the message's lanes beside it, one
/// lane for each variant in their order, and implements [`Routed`](trait@Routed) for the message,
/// each variant naming the lane of its own name.
///
/// ```
/// use fairlane::{Lane, Routed};
///
/// #[derive(Debug, Routed)]
/// enum Job {
///   #[fairlane(express)]
///   Control(&'static str),
///   Interactive { query: u32 },
///   #[fairlane(name = "bulk")]
///   Batch(Vec<u8>),
///   Tick,
/// }
///
/// // Written beside `Job`: `JobLane`, with one lane for each variant.
/// assert_eq!(Job::Batch(vec![1, 2]).lane(), JobLane::Batch);
/// assert_eq!(JobLane::Batch.index(), 2);
/// assert_eq!(JobLane::Batch.as_str(), "bulk");
/// assert!(JobLane::Control.is_express());
/// ```
///
/// Through the routed doors, a sender's [`route`](Sender::route) with its forms and a permit's
/// [`route`](Permit::route), a lane receives only its own variant. The plain doors take the lane
/// they are given.
///
/// The lane enum:
///
/// - is named `<Message>Lane`, unless `lane = "…"` names it, and has the message's visibility, in
///   the message's module. An item of that name already there is a clash that `lane = "…"`
///   resolves;
/// - derives `Clone`, `Copy`, `PartialEq`, `Eq`, `Hash` and `Debug`, and has a doc line on itself
///   and on each lane;
/// - has no generic parameter, whatever the message has: `Job<u8>` and `Job<String>` share
///   `JobLane`;
/// - takes `#[non_exhaustive]` and `#[doc(hidden)]` from the message, and its lint levels, and no
///   other attribute. Its names, and the impl's parameters, keep the caller's spans and so the
///   caller's edition; every item the derive writes takes the message's `allow`, `warn`, `deny`,
///   `forbid` and `expect` (as `allow`), so an allowance on the message covers them.
///
/// A lane's index is its variant's place in the declaration, whatever the variant's discriminant.
/// A variant whose `cfg` is false is not in the message, so it has no lane: each lane after it
/// moves up one place, and `Lane::N` is one less.
///
/// The words, all in one `#[fairlane(…)]` attribute:
///
/// - on the enum, `lane = "…"`, or its long form `lane(type = "…")`: the lane enum's name, one
///   identifier;
/// - on the enum, `crate = "…"`: the path to this crate, for a crate that re-exports it;
/// - on a variant, `express`: its lane is express unless its options say otherwise. Express lanes
///   come first;
/// - on a variant, `name = "…"`: its lane's [`as_str`](Lane::as_str), where the snake-case name of
///   the variant will not do.
///
/// It refuses, each by name, at compile time: an item that is not an enum; an enum with no
/// variant, or with more than 256; a `lane` that is not one identifier in a string, that is the
/// message's own name, or that is a Rust keyword in any edition, since the derive cannot know the
/// caller's (a keyword's raw form, such as `r#gen`, names the lane enum); an express lane behind
/// one that is not; two lanes of one name; an unknown word; a word given twice; `express` given a
/// value; `name` or `crate` given no string; a string with a suffix, for any word; a `crate` that
/// is not a module's path, that has a path keyword where Rust takes none, or a keyword of any
/// edition not written raw (`r#async`); a word on a field, on a generic parameter, or inside a
/// type, a bound or an expression; any attribute inside the generics, which the derive copies onto
/// its impl, where a derive helper's attribute would be out of scope; a name beginning with
/// `__fairlane`, wherever the message carries one; a type parameter named like the message; a
/// const parameter named like the lane enum.
///
/// It reports, in one pass, a refusal for every word it can read. A refused word may hide the
/// checks that depend on it: the value of a `lane` or `type` given twice, against the message's
/// name; those across the variants, of a variant with a refused word; the limit of 256 lanes,
/// beside another refusal; and the words on an item that is not an enum. A macro's arguments and an
/// attribute's are opaque: it reads no word in them, and refuses no name there. An input that syn's
/// derive parser cannot read, such as edition 2015's `enum Job<async>`, is refused by syn's own
/// error, outside this contract.
///
/// The impl names every lifetime of the message as written, bounds and all, and elides none, so a
/// bound may name one through a macro.
///
/// Three names are not yours to give:
///
/// - identifiers beginning with `__fairlane` are reserved for fairlane's derives: every private
///   name a derive binds or writes begins with `__fairlane_`. The public names this derive writes
///   are the lane enum, named by `lane = "…"` or `<Message>Lane`, with its variants, and the trait
///   impls: `Routed` for the message, and for the lane enum `Lane` and the six it derives. The
///   message, its generic parameters, its variants, their fields and the lane enum may not take a
///   name beginning with `__fairlane`, nor may the message name one anywhere, and an item of yours
///   beside a derived message must not take one either;
/// - a type parameter of the message may not take the message's own name: the impl's header names
///   the message inside the message's generics, where the parameter would hide it. Everything else
///   the impl reaches, the trait and the lane enum, is bound outside those generics, so a type
///   parameter may take the lane enum's name, or that of a `crate = "…"` path's first segment;
/// - a const parameter of the message may not take the lane enum's name: written beside the
///   message, the lane enum would be read in its place wherever a type argument names it bare, as
///   in `Slot<JobLane>`. Rename the parameter, or name the lane enum with `lane = "…"`.
///
/// The code it writes reaches `core` by its absolute path, `::core`, and calls the built-in
/// `derive` attribute by its name: a crate that renames `core` in its extern prelude, or shadows
/// `derive`, is outside the derives' contract. It overrides no lint, so a crate's `forbid` holds
/// over it.
#[cfg(feature = "derive")]
#[cfg_attr(docsrs, doc(cfg(feature = "derive")))]
pub use fairlane_derive::Routed;

/// The names `#[derive(Routed)]` writes keep the message's spans, and so its edition: in edition
/// 2021, `gen` is no keyword, and a lane can take a variant's name `gen`.
///
/// ```edition2021
/// #[allow(non_camel_case_types)]
/// #[derive(fairlane::Routed)]
/// enum Job {
///   gen,
/// }
///
/// use fairlane::Routed as _;
/// assert_eq!(Job::gen.lane(), JobLane::gen);
/// ```
#[cfg(all(doctest, feature = "derive"))]
pub struct CallerEdition;

pub mod choice;

mod arrivals;
mod channel;
mod clock;
mod error;
mod lane;
mod options;
mod park;
mod permit;
mod policy;
mod quota;
mod receiver;
mod reentry;
mod remaining;
mod reserves;
#[allow(unsafe_code)]
mod ring;
mod routed;
mod sender;
mod snapshot;
mod sync;
mod waiters;
mod wake;

#[cfg(test)]
mod model;
#[cfg(all(test, loom))]
mod models;
#[cfg(test)]
mod testing;

/// Paths the derive's output names. Not public API.
#[doc(hidden)]
pub mod __private {
  pub use typenum;

  pub use crate::{lane::Lane, routed::Routed};

  /// The most lanes a vocabulary has: `Lane::N` is at most 256. The derive asserts it at compile
  /// time, and `Options::check` refuses a hand-written vocabulary past it.
  pub const MAX_LANES: usize = 256;
}
