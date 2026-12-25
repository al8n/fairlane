// The README's examples use `#[derive(Routed)]` and `#[derive(Lane)]`, so it is the crate's page
// with `derive` on, as on docs.rs.
#![cfg_attr(feature = "derive", doc = include_str!("../README.md"))]
#![cfg_attr(
  not(feature = "derive"),
  doc = "A bounded multi-lane MPMC channel: messages that name their own lane, a bound per lane, \
         an anti-starvation policy, batched receives, both awaited and blocking doors, and a \
         broadcast that commits an item to every subscriber that is alive, or to none. Built with \
         the `derive` feature, as on docs.rs, this page is the README, with its examples and the \
         contracts your code keeps inside a channel or a broadcast (\"Wakers, policies and \
         items\"): a `Waker` must not panic, block on a channel or wait for another party's \
         progress through it, or call into a channel or a broadcast; a receive that is woken must \
         be polled promptly, or dropped, since one left unpolled keeps its notice and can delay \
         the others, though it loses no item and no unit; a `Policy` must not block or call into \
         fairlane; a hand-written `Lane`'s methods must be pure, never panic, never block and \
         never call into fairlane; a routed message's `lane` must not block or call into fairlane; \
         the limit given to an `_until` door must not block or call into the channel or broadcast \
         it limits, nor a channel of its subscribers, and given to a second door after it \
         completed it must answer `Ready` again; an item's `Drop` must not block on anyone who \
         waits on the same channel, nor its `Clone`, through a broadcast, on anyone who waits for \
         the room its send holds, and a routed item's `Clone` must answer the original's lane; and \
         while a send \
         through a broadcast waits, it holds room in the subscribers before it, so a task on which \
         a subscriber's progress depends must not wait for room in a lane that a broadcast feeds. \
         The last receiver drops the queued items as a `Vec` does: if an item's destructor panics, \
         the rest are still dropped and their room given back while it unwinds, and a second panic \
         aborts the process; a broadcast drops the copies it did not deliver as a `Vec` does too. \
         Fairlane allocates as std does: during a call, an allocation failure aborts the process, \
         as `Vec::push` does; at construction, a capacity that cannot be laid out or allocated is \
         refused as `Malformed::Capacity`."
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

pub use broadcast::shared::Broadcast;
pub use channel::{bounded, channel, channel_with};
#[cfg(feature = "test-util")]
#[cfg_attr(docsrs, doc(cfg(feature = "test-util")))]
pub use clock::ManualClock;
pub use clock::{Clock, Moment, Monotonic};
pub use error::{
  Closed, Ended, RecvManyTimeoutError, RecvTimeoutError, ReserveTimeoutError, RouteError,
  SendError, SendTimeoutError, TryReserveError, TrySendError,
};
pub use lane::{Lane, PerLane, Single};
pub use options::{LaneOptions, Malformed, Options};
pub use permit::{OwnedPermit, Permit};
pub use policy::{
  DEFAULT_MAX_WAIT, DEFAULT_PASS_LIMIT, DefaultPolicy, Elapsed, FirstOf, LaneView, PassLimit,
  Policy, Stamps, Strict,
};
pub use quota::Quota;
pub use receiver::{Received, Receiver, Recv, RecvMany, RecvManyError, RecvManyUntil, RecvUntil};
pub use routed::Routed;
pub use sender::{
  Reserve, ReserveOwned, ReserveUntil, Sender, Sending, SendingUntil, WeakSender, WhenClosed,
};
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
/// discriminant; an express lane behind one that is not; an empty `name`; two lanes of one name;
/// an unknown word; a word given twice; `express` given a value; `name` or `crate` given no
/// string, or a string with a suffix; a `crate` that is not a module's path, that has a path
/// keyword where Rust takes none, a keyword of any edition not written raw (`r#async`), or a
/// relative path that begins with the enum's own name; a word on a generic parameter or on a
/// field; an attribute inside the where clause, which the derive copies onto its impl; a name
/// beginning with `__fairlane` where the derive declares a name from the enum.
///
/// It reports, in one pass, a refusal for every word it can read. A refused word may hide the
/// checks that depend on it: those across the variants, of a variant with a refused word; the
/// limit of 256 lanes, beside another refusal; and the words on an item that is not an enum. It
/// reads words in its own attributes alone, on the enum, its variants, fields and parameters: none
/// inside a type, an expression, a macro or another attribute. An input that syn's derive parser
/// cannot read is refused by syn's own error, outside this contract. The derives support editions
/// 2018 and later, and stable Rust's syntax: what syn reads only as `Verbatim`, such as a nightly
/// type, is opaque to them, as a macro's arguments are.
///
/// Identifiers beginning with `__fairlane` are reserved for fairlane's derives: every private name
/// a derive binds or writes begins with `__fairlane_`. The enum, its parameters, variants and
/// fields, and the segments of `crate = "…"`, where the derive declares a name from the input, may
/// not take one; one anywhere else in the enum is outside the contract, and not read. An item of
/// yours beside a derived enum must not take one either. In public, this derive writes only the
/// enum's `Lane` impl. The code it writes reaches `core` by its absolute path, `::core`, and
/// calls the built-in attributes it writes by their names: `inline`, `automatically_derived` and
/// the lint levels. A crate that renames `core` in its extern prelude, or shadows a built-in
/// attribute the derives write, `derive`, `inline`, `doc`, `automatically_derived`, `allow`,
/// `warn`, `deny`, `forbid` or `expect`, is outside the derives' contract. It overrides no lint,
/// so a crate's `forbid` holds over it, and its impl takes the enum's lint levels, `expect` as
/// `allow`.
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
/// Through the routed doors, a lane receives only its own variant: a sender's
/// [`route`](Sender::route) with its forms, a permit's [`route`](Permit::route) and
/// `Sender::into_routed_sink`; and a broadcast's [`route`](Broadcast::route) with its forms, its
/// permit's [`route`](crate::broadcast::Permit::route) and `Broadcast::into_routed_sink`, where the
/// message's `Clone` keeps its variant, since every copy goes to the lane read from the original.
/// The plain doors take the lane they are given.
///
/// The lane enum:
///
/// - is named `<Message>Lane`, unless `lane = "…"` names it, and has the message's visibility, in
///   the message's module. An item of that name already there is a clash that `lane = "…"`
///   resolves; an item of that name that came in by a glob import is hidden without a word, so a
///   field written `JobLane` then means the derive's enum — name the enum with `lane = "…"` to
///   avoid hiding it;
/// - derives `Clone`, `Copy`, `PartialEq`, `Eq`, `Hash` and `Debug`, plus any derives listed in
///   `lane(type = "…", derive(…))`, and has a doc line on itself and on each lane;
/// - has no generic parameter, whatever the message has: `Job<u8>` and `Job<String>` share
///   `JobLane`;
/// - takes `#[non_exhaustive]` and `#[doc(hidden)]` from the message, and its lint levels, and no
///   other attribute. Its names, and the impl's parameters, keep the caller's spans and so the
///   caller's edition; every item the derive writes takes the message's `allow`, `warn`, `deny`,
///   `forbid` and `expect` (as `allow`), each lane its variant's, and each of the impl's parameters
///   its own, so a declaration's allowance covers what the derive writes from it.
///
/// A lane's index is its variant's place in the declaration, whatever the variant's discriminant.
/// A variant whose `cfg` is false is not in the message, so it has no lane: each lane after it
/// moves up one place, and `Lane::N` is one less.
///
/// The words, all in one `#[fairlane(…)]` attribute:
///
/// - on the enum, `lane = "…"`, or its long form `lane(type = "…", derive(…))`: the lane enum's
///   name, one identifier (`type` is required in the long form), and optionally a comma-separated
///   list of extra derive paths appended to the lane enum's `#[derive(…)]` (in any order). No
///   attribute can be added on the lane enum or on its variants (such as `#[default]` or
///   `#[serde(rename_all = "…")]`): a derived `serde::Serialize` writes the variants' names and
///   not their [`as_str`](Lane::as_str);
/// - on the enum, `crate = "…"`: the path to this crate, for a crate that re-exports it;
/// - on a variant, `express`: its lane is express unless its options say otherwise. Express lanes
///   come first;
/// - on a variant, `name = "…"`: its lane's [`as_str`](Lane::as_str), where the snake-case name of
///   the variant will not do.
///
/// It refuses, each by name, at compile time: an item that is not an enum; an enum with no
/// variant, or with more than 256; a `lane` that is not one identifier in a string, that is the
/// message's own name, or that is a Rust keyword in any edition, since the derive cannot know the
/// caller's (a keyword's raw form, such as `r#gen`, names the lane enum); `derive` in `lane(…)`
/// given twice, with no parentheses or with a value, empty, with an item that is not a path, or
/// naming `Lane` or one of the six derives already written on the lane enum by its last segment;
/// an express lane behind one that is not; an empty `name`; two lanes of one name; an unknown
/// word; a word given twice; `express` given a value; `name` or `crate` given no string; a string
/// with a suffix, for any word; a `crate` that is not a module's path, that has a path keyword
/// where Rust takes none, or a keyword of any edition not written raw (`r#async`); a word on a
/// field or on a generic parameter; an attribute inside a bound or the where clause, which the
/// derive copies onto its impl, where a derive helper's attribute would be out of scope (an
/// expression there is copied as written, and not read); a name beginning with `__fairlane` where
/// the derive declares a name from the message; a type parameter named like the message; a const
/// parameter named like the lane enum; a relative `crate` path that begins with the message's own
/// name or the lane enum's name.
///
/// It reports, in one pass, a refusal for every word it can read. A refused word may hide the
/// checks that depend on it: the value of a `lane` or `type` given twice, against the message's
/// name; those across the variants, of a variant with a refused word; the limit of 256 lanes,
/// beside another refusal; and the words on an item that is not an enum. It reads words in its own
/// attributes alone, on the message, its variants, fields and parameters: none inside a type, an
/// expression, a macro or another attribute. An input that syn's derive parser cannot read is
/// refused by syn's own error, outside this contract. The derives support editions 2018 and later,
/// and stable Rust's syntax: what syn reads only as `Verbatim`, such as a nightly type, is opaque
/// to them, as a macro's arguments are. In edition 2015, a `crate = "…"` that names a module's
/// local alias is outside the contract.
///
/// The impl names every lifetime of the message as written, bounds and all, and elides none, so a
/// bound may name one through a macro.
///
/// Four names are not yours to give:
///
/// - identifiers beginning with `__fairlane` are reserved for fairlane's derives: every private
///   name a derive binds or writes begins with `__fairlane_`. The public names this derive writes
///   are the lane enum, named by `lane = "…"` or `<Message>Lane`, with its variants, and the trait
///   impls: `Routed` for the message, and for the lane enum `Lane`, the six it derives, and any
///   extra derives listed in `lane(type = "…", derive(…))`. Where
///   the derive declares a name from the input, the message, its generic parameters, variants and
///   fields, `lane`, `type` and the segments of `crate = "…"`, none may begin with `__fairlane`. A
///   reserved name anywhere else in the message, in a type, an expression, an attribute or a macro,
///   is outside the contract, and not read. An item of yours beside a derived message must not
///   take one either;
/// - a type parameter of the message may not take the message's own name: the impl's header names
///   the message inside the message's generics, where the parameter would hide it. Everything else
///   the impl reaches, fairlane's private module and the lane enum, is bound outside those generics
///   under reserved names, so a type parameter may take the lane enum's name, or that of a
///   `crate = "…"` path's first segment;
/// - a const parameter of the message may not take the lane enum's name: written beside the
///   message, the lane enum would be read in its place wherever a type argument names it bare, as
///   in `Slot<JobLane>`, and change what the message's own types mean. The derive does not read
///   those types, so it refuses the name even where each use reads the const, as in
///   `[u8; JobLane]`. Rename the parameter, or name the lane enum with `lane = "…"`;
/// - a relative `crate = "…"` path may not begin with the message's own name or the lane enum's
///   name: in the message's module, that enum would be read in the path's place. Write the path
///   from the crate root, as `crate = "::Job"` or `crate = "::JobLane"`.
///
/// The code it writes reaches `core` by its absolute path, `::core`, and calls the built-in
/// attributes it writes by their names: `derive`, `inline`, `doc`, `automatically_derived` and the
/// lint levels, `allow`, `warn`, `deny`, `forbid` and `expect`. A crate that renames `core` in its
/// extern prelude, or shadows one of those attributes, is outside the derives' contract. It
/// imports no trait: it binds fairlane's private module under a reserved name and names the trait
/// through it, so no trait's methods enter scope over the code it copies but `Routed`'s own, which
/// Rust counts in scope over any impl of `Routed`. A where clause that names `lane` by the path of
/// a type that also implements `Routed`, as `Probe::lane`, must therefore name its trait, as
/// `<Probe as Local>::lane`. And it overrides no lint, so a crate's `forbid` holds over it.
#[cfg(feature = "derive")]
#[cfg_attr(docsrs, doc(cfg(feature = "derive")))]
pub use fairlane_derive::Routed;

/// The names `#[derive(Routed)]` writes keep the message's spans, and so its edition: in edition
/// 2021, `gen` is no keyword, and a lane can take a variant's name `gen`. The test writes its own
/// `main`, which rustdoc cannot write for it: it reads the test in the crate's edition, where `gen`
/// is a keyword.
///
/// ```edition2021
/// use fairlane::Routed as _;
///
/// #[allow(non_camel_case_types)]
/// #[derive(fairlane::Routed)]
/// enum Job {
///   gen,
/// }
///
/// fn main() {
///   assert_eq!(Job::gen.lane(), JobLane::gen);
/// }
/// ```
#[cfg(all(doctest, feature = "derive"))]
pub struct CallerEdition;

pub mod broadcast;
pub mod choice;
#[cfg(fairlane_counters)]
#[doc(hidden)]
pub mod counters;
#[cfg(feature = "futures-sink")]
#[cfg_attr(docsrs, doc(cfg(feature = "futures-sink")))]
pub mod sink;
#[cfg(feature = "futures-core")]
#[cfg_attr(docsrs, doc(cfg(feature = "futures-core")))]
pub mod stream;

mod arrivals;
mod channel;
mod clock;
#[cfg(not(fairlane_counters))]
mod counters;
mod error;
#[cfg(feature = "futures-core")]
mod fused;
mod grants;
mod lane;
mod options;
mod park;
mod permit;
mod policy;
mod quota;
mod receiver;
mod reentry;
mod reserves;
#[allow(unsafe_code)]
mod ring;
mod routed;
mod sender;
mod snapshot;
mod sync;
mod until;
mod waiters;
mod wake;

#[cfg(test)]
mod model;
#[cfg(all(test, loom))]
mod models;
#[cfg(test)]
mod testing;

/// Paths the derive's output names. Not public API.
///
/// No 0.2.x release changes what the derive's output names here, so `fairlane` pins
/// `fairlane-derive` at `"0.2"` rather than an exact patch.
#[doc(hidden)]
pub mod __private {
  pub use typenum;

  pub use crate::{lane::Lane, routed::Routed};

  /// The most lanes a vocabulary has: `Lane::N` is at most 256. The derive asserts it at compile
  /// time, and `Options::check` refuses a hand-written vocabulary past it.
  pub const MAX_LANES: usize = 256;
}
