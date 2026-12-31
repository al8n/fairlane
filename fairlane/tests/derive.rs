use core::{fmt::Debug, hash::Hash, num::NonZeroUsize};

use fairlane::{Lane, LaneOptions, Options, PerLane, Quota, Routed};
use jobs::{Job, JobLane};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Lane)]
enum Urgency {
  #[fairlane(express)]
  Wake,
  Interactive,
  #[fairlane(name = "bulk")]
  BatchJob,
}

mod reexport {
  pub use fairlane;
}

/// The paths of the output are rooted at `crate = "…"`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Lane)]
#[fairlane(crate = "crate::reexport::fairlane")]
enum Band {
  One,
  Two,
}

/// A where clause with no generic parameter is kept on the impl.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Lane)]
enum Bounded
where
  u8: Copy,
{
  Only,
}

#[test]
fn derived_lanes_round_trip() {
  let lanes = [Urgency::Wake, Urgency::Interactive, Urgency::BatchJob];
  for (index, lane) in lanes.into_iter().enumerate() {
    assert_eq!(lane.index(), index);
    assert_eq!(Urgency::from_index(index), Some(lane));
  }
  assert_eq!(Urgency::from_index(3), None);
  assert_eq!(Urgency::Interactive.as_str(), "interactive");
  assert_eq!(Urgency::BatchJob.as_str(), "bulk");
  assert!(Urgency::Wake.is_express());
  assert!(!Urgency::Interactive.is_express());
  assert_eq!(Band::Two.index(), 1);
  assert_eq!(Band::from_index(1), Some(Band::Two));
  assert_eq!(Bounded::from_index(0), Some(Bounded::Only));
}

#[test]
fn derived_lanes_size_their_tables() {
  let table = PerLane::<u8, Urgency>::from_fn(|lane| match lane {
    Urgency::Wake => 1,
    Urgency::Interactive => 2,
    Urgency::BatchJob => 3,
  });
  assert_eq!(table.iter().count(), 3);
  assert_eq!(*table.get(Urgency::BatchJob), 3);
}

/// A message in a module of its own: the parent names its lane enum, which has the message's
/// visibility.
mod jobs {
  #[derive(Debug, fairlane::Routed)]
  pub(crate) enum Job {
    #[fairlane(express)]
    Control(&'static str),
    Interactive {
      query: u32,
    },
    #[fairlane(name = "bulk")]
    Batch(Vec<u8>),
    Tick,
  }
}

/// The traits the lane enum derives.
fn ruled<L: Clone + Copy + PartialEq + Eq + Hash + Debug>(_: L) {}

/// The lane enum is written to this shape: a lane for each variant, of a tuple, a struct or a unit
/// variant alike, named after it and numbered by its place, with the variants' words.
#[test]
fn the_lane_enum_is_written_as_ruled() {
  ruled(JobLane::Control);
  let jobs = [
    Job::Control("pause"),
    Job::Interactive { query: 7 },
    Job::Batch(vec![1, 2]),
    Job::Tick,
  ];
  let lanes = [
    JobLane::Control,
    JobLane::Interactive,
    JobLane::Batch,
    JobLane::Tick,
  ];
  for (index, (job, lane)) in jobs.iter().zip(lanes).enumerate() {
    assert_eq!(job.lane(), lane, "{job:?}");
    assert_eq!(lane.index(), index);
    assert_eq!(JobLane::from_index(index), Some(lane));
  }
  assert_eq!(JobLane::from_index(4), None);
  let names: Vec<&str> = lanes.iter().map(|lane| lane.as_str()).collect();
  assert_eq!(names, ["control", "interactive", "bulk", "tick"]);
  let express: Vec<bool> = lanes.iter().map(|lane| lane.is_express()).collect();
  assert_eq!(express, [true, false, false, false]);
}

#[derive(Routed)]
#[fairlane(lane = "Prio")]
enum Short {
  One,
  Two,
}

/// The long form, beside `crate = "…"`: the emitted paths go through the re-export.
#[derive(Routed)]
#[fairlane(lane(type = "Tier"), crate = "crate::reexport::fairlane")]
enum Long {
  One,
  Two,
}

/// Both forms of `lane` name the lane enum.
#[test]
fn both_forms_of_lane_name_the_lane_enum() {
  assert_eq!(
    [Short::One.lane(), Short::Two.lane()],
    [Prio::One, Prio::Two]
  );
  assert_eq!([Long::One.lane(), Long::Two.lane()], [Tier::One, Tier::Two]);
}

/// A message with every kind of generic parameter, and a where clause.
#[derive(Routed)]
enum Generic<'a, T, const N: usize>
where
  T: Clone,
{
  Borrowed(&'a str),
  Data([T; N]),
  Empty,
}

/// The message's generics are carried onto its `impl Routed`, and the lane enum has none: every
/// instance of the message shares it.
#[test]
fn generics_are_carried_and_the_lane_enum_has_none() {
  let bytes: Generic<'_, u8, 2> = Generic::Data([1, 2]);
  let text: Generic<'_, String, 1> = Generic::Borrowed("x");
  let empty: Generic<'_, u8, 0> = Generic::Empty;
  let lanes: [GenericLane; 3] = [bytes.lane(), text.lane(), empty.lane()];
  assert_eq!(
    lanes,
    [GenericLane::Data, GenericLane::Borrowed, GenericLane::Empty]
  );
  assert!(matches!(bytes, Generic::Data([1, 2])));
  assert!(matches!(text, Generic::Borrowed("x")));
}

/// A derived message and its lane enum run a channel: each message comes out of the lane of its
/// own variant, and the express lane's first.
#[test]
fn a_derived_message_runs_a_channel() {
  let options = Options::from_fn(|_| LaneOptions::new(NonZeroUsize::new(4).unwrap()));
  let (tx, rx) = fairlane::channel::<Job, JobLane>(options).unwrap();
  tx.route_blocking(Job::Tick).unwrap();
  tx.route_blocking(Job::Batch(vec![1, 2])).unwrap();
  tx.route_blocking(Job::Interactive { query: 7 }).unwrap();
  tx.route_blocking(Job::Control("pause")).unwrap();
  let mut batch = Vec::new();
  rx.recv_many_blocking(&mut batch, Quota::up_to(8)).unwrap();
  assert_eq!(batch.len(), 4);
  assert_eq!(batch[0].lane(), JobLane::Control, "the express lane first");
  for received in batch {
    let lane = received.lane();
    match received.into_item() {
      Job::Control(command) => assert_eq!((lane, command), (JobLane::Control, "pause")),
      Job::Interactive { query } => assert_eq!((lane, query), (JobLane::Interactive, 7)),
      Job::Batch(rows) => assert_eq!((lane, rows), (JobLane::Batch, vec![1, 2])),
      Job::Tick => assert_eq!(lane, JobLane::Tick),
    }
  }
}

/// A message whose type parameter takes the name of the lane enum the derive writes beside it.
mod shadowed {
  #[derive(fairlane::Routed)]
  pub(crate) enum Job<JobLane> {
    Work(JobLane),
  }
}

/// A type parameter of the message may take the lane enum's own name: the derive's impl reaches
/// the lane enum through a name bound outside the message's generics.
#[test]
fn a_type_parameter_may_take_the_lane_enums_name() {
  let job = shadowed::Job::Work(7_u8);
  assert_eq!(job.lane(), shadowed::JobLane::Work);
  assert!(matches!(job, shadowed::Job::Work(7)));
}

// The crate under a name that a type parameter can take, for `crate = "Api"`.
use fairlane as Api;

/// A message whose type parameter takes the name its `crate = "…"` path begins with.
#[derive(Routed)]
#[fairlane(crate = "Api")]
enum Remote<Api> {
  Work(Api),
}

/// A type parameter of the message may take the name a relative `crate = "…"` path begins with:
/// the derive's impl reaches fairlane's private module through a name bound outside the message's
/// generics.
#[test]
fn a_type_parameter_may_take_the_crate_paths_first_name() {
  let remote: Remote<u8> = Remote::Work(5);
  assert_eq!(remote.lane(), RemoteLane::Work);
  assert!(matches!(remote, Remote::Work(5)));
}

/// A message whose const parameter takes the name of a type of the caller's, in scope beside it.
#[allow(non_upper_case_globals)]
mod constant {
  /// The caller's own type, named like the const parameter below.
  pub(crate) struct Width {}

  #[derive(fairlane::Routed)]
  pub(crate) enum Job<const Width: usize> {
    Work([u8; Width]),
  }
}

/// A const parameter named like a type in scope stays the const: the impl passes it in braces.
#[test]
fn a_const_parameter_named_like_a_type_stays_the_const() {
  let _width = constant::Width {};
  let job: constant::Job<2> = constant::Job::Work([1, 2]);
  assert_eq!(job.lane(), constant::JobLane::Work);
  assert!(matches!(job, constant::Job::Work([1, 2])));
}

/// A message whose helper attribute, its words and the attribute its lane enum takes are written
/// raw.
mod raw {
  #[derive(fairlane::Routed)]
  #[r#fairlane(r#lane = "Spelled")]
  #[r#non_exhaustive]
  pub(crate) enum Message {
    #[r#fairlane(r#express)]
    Wake,
    Work(u8),
  }
}

/// rustc reads a raw identifier as its word, and so does the derive.
#[test]
fn a_raw_identifier_reads_as_its_word() {
  let work = raw::Message::Work(3);
  assert_eq!(raw::Message::Wake.lane(), raw::Spelled::Wake);
  assert_eq!(work.lane(), raw::Spelled::Work);
  assert!(raw::Spelled::Wake.is_express());
  assert!(!raw::Spelled::Work.is_express());
  assert!(matches!(work, raw::Message::Work(3)));
}

/// A lane enum named by a keyword's raw form: edition 2024, this crate's, reserves `gen`.
#[allow(non_camel_case_types)]
mod keyword {
  #[derive(fairlane::Routed)]
  #[fairlane(lane = "r#gen")]
  pub(crate) enum Job {
    Work(u8),
  }
}

/// A keyword's raw form names the lane enum in every edition.
#[test]
fn a_keywords_raw_form_names_the_lane_enum() {
  let job = keyword::Job::Work(4);
  assert_eq!(job.lane(), keyword::r#gen::Work);
  assert!(matches!(job, keyword::Job::Work(4)));
}

/// A type that names the lifetime `'a` of wherever it is expanded.
macro_rules! byte_ref {
  () => {
    &'a u8
  };
}

/// A message whose bound names its lifetime through a macro, where a derive cannot see it.
#[derive(Routed)]
enum Through<'a, T: Into<byte_ref!()>> {
  Item(&'a T),
}

/// The impl declares every lifetime as written, so a bound that names one through a macro holds
/// there too.
#[test]
fn a_lifetime_named_through_a_macro_stays_declared() {
  let byte = 7_u8;
  let reference = &byte;
  let item = Through::Item(&reference);
  assert_eq!(item.lane(), ThroughLane::Item);
  assert!(matches!(item, Through::Item(&&7)));
}

/// A message whose `crate = "…"` path is a keyword's raw form: the crate under a name that edition
/// 2024 reserves.
mod raw_path {
  use fairlane as r#async;

  #[derive(fairlane::Routed)]
  #[fairlane(crate = "r#async")]
  pub(crate) enum Task {
    Work(u8),
  }
}

/// A `crate` path takes a keyword's raw form, and the derive emits it raw.
#[test]
fn a_crate_path_takes_a_keywords_raw_form() {
  let task = raw_path::Task::Work(1);
  assert_eq!(task.lane(), raw_path::TaskLane::Work);
  assert!(matches!(task, raw_path::Task::Work(1)));
}

/// Messages whose names break the naming lints their module denies, each allowed on the message
/// alone. The names the derive declares from them, the lane enum's, its lanes' and the impl's
/// parameters', lifetimes among them, take the message's lint levels with them.
#[deny(non_camel_case_types, non_upper_case_globals, non_snake_case)]
mod lints {
  #[allow(non_camel_case_types, non_upper_case_globals)]
  #[derive(fairlane::Routed)]
  pub(crate) enum job<t, const n: usize> {
    work([t; n]),
  }

  #[allow(non_snake_case)]
  #[derive(fairlane::Routed)]
  pub(crate) enum Borrow<'A> {
    Text(&'A str),
  }

  /// A lane and a parameter that each allow their own name, the message nothing.
  #[derive(fairlane::Routed)]
  pub(crate) enum Mixed<#[allow(non_camel_case_types)] t> {
    #[allow(non_camel_case_types)]
    low(t),
    High,
  }
}

/// A lint the caller allows on a message does not fire on the names the derive writes from it.
#[test]
fn a_lint_allowed_on_the_message_stays_off_the_derives_names() {
  let job: lints::job<u8, 2> = lints::job::work([1, 2]);
  assert_eq!(job.lane(), lints::jobLane::work);
  assert!(matches!(job, lints::job::work([1, 2])));
  let text = lints::Borrow::Text("x");
  assert_eq!(text.lane(), lints::BorrowLane::Text);
  assert!(matches!(text, lints::Borrow::Text("x")));
  let low = lints::Mixed::low(1_u8);
  assert_eq!(low.lane(), lints::MixedLane::low);
  assert_eq!(lints::Mixed::<u8>::High.lane(), lints::MixedLane::High);
  assert!(matches!(low, lints::Mixed::low(1)));
}

/// Derived enums in a module that forbids each lint a derive once allowed in its output: a `forbid`
/// refuses an `allow` beneath it, so the derives emit none. The routed impl names every lifetime as
/// written, with a `'a: 'a` predicate for each, so it names each one at least twice.
#[forbid(
  single_use_lifetimes,
  non_camel_case_types,
  clippy::assertions_on_constants
)]
mod forbidden {
  #[derive(fairlane::Routed)]
  pub(crate) enum Plain {
    Work,
  }

  #[derive(fairlane::Routed)]
  pub(crate) enum Borrowed<'a> {
    Text(&'a str),
  }

  /// `'a` has a bound of its own, a parameter's bound names it, and the where clause names `'b`.
  #[derive(fairlane::Routed)]
  pub(crate) enum Bounded<'a: 'b, 'b, T: PartialEq<&'a str>>
  where
    &'b str: Copy,
  {
    Pair(&'a str, &'b str, T),
  }

  #[derive(Debug, Clone, Copy, PartialEq, Eq, fairlane::Lane)]
  pub(crate) enum Band {
    One,
  }
}

/// A module that forbids the lints a derive once allowed takes both derives.
#[test]
fn a_module_that_forbids_the_lints_takes_the_derives() {
  let text = String::from("x");
  let borrowed = forbidden::Borrowed::Text(&text);
  let pair = forbidden::Bounded::Pair("x", "y", "z");
  assert_eq!(forbidden::Plain::Work.lane(), forbidden::PlainLane::Work);
  assert_eq!(borrowed.lane(), forbidden::BorrowedLane::Text);
  assert_eq!(pair.lane(), forbidden::BoundedLane::Pair);
  assert_eq!(forbidden::Band::One.index(), 0);
  assert!(matches!(borrowed, forbidden::Borrowed::Text("x")));
  assert!(matches!(pair, forbidden::Bounded::Pair("x", "y", "z")));
}

/// A message whose where clause names, by a type's path, a method of the caller's trait that
/// `Lane` also has for that type, with only the caller's trait in scope. The derive's block binds
/// fairlane's private module, never a trait, so the clause it copies onto the impl names one method
/// there too.
///
/// `Routed`'s own methods are another matter: Rust counts the trait an impl implements in scope
/// over that impl, its where clause included. A clause that names `lane` by the path of a type
/// that also implements `Routed` is ambiguous there, as it is in an impl of `Routed` written by
/// hand, and must name its trait: `<Probe as Local>::lane`, not `Probe::lane`.
mod probe {
  pub(crate) trait Local {
    fn index(&self) -> usize;
  }

  #[derive(Debug, Clone, Copy, PartialEq, Eq, fairlane::Lane)]
  pub(crate) enum Band {
    One,
  }

  impl Local for Band {
    fn index(&self) -> usize {
      7
    }
  }

  pub(crate) const fn width(_: fn(&Band) -> usize) -> usize {
    1
  }

  #[derive(fairlane::Routed)]
  pub(crate) enum Job
  where
    [(); width(Band::index)]: Sized,
  {
    A,
  }
}

/// The derive brings no trait into scope over the where clause it copies: the clause reads the
/// caller's traits, and the one the impl implements, as any impl does.
#[test]
fn a_copied_where_clause_reads_the_callers_traits_alone() {
  assert_eq!(probe::Job::A.lane(), probe::JobLane::A);
  assert_eq!(probe::Local::index(&probe::Band::One), 7);
  assert_eq!(fairlane::Lane::index(probe::Band::One), 0);
}

/// An enum whose where clause holds for `'static` alone, so for no lane outside its impls: rustc
/// takes the declaration, as the clause is higher-ranked, and a derive must name the enum nowhere
/// but in its impl, where the clause is assumed. Nothing can name the enum, so its module's
/// compiling is the law.
#[allow(dead_code)]
mod unholdable {
  pub(crate) trait Mark {}

  impl Mark for &'static () {}

  #[derive(Debug, Clone, Copy, PartialEq, Eq, fairlane::Lane)]
  pub(crate) enum Lonely
  where
    for<'a> &'a (): Mark,
  {
    A,
  }
}

/// A caller's constants beside derived enums, named like a binding a derive could make: every name
/// a derive binds begins with `__fairlane_`, so neither constant turns a binding into a pattern.
#[allow(non_upper_case_globals)]
mod constants {
  pub(crate) const index: usize = 7;
  pub(crate) const __x: usize = 9;

  #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, fairlane::Lane)]
  pub(crate) enum Band {
    Low,
    High,
  }

  #[derive(fairlane::Routed)]
  pub(crate) enum Task {
    Light,
    Heavy(u8),
  }
}

#[test]
fn a_callers_constants_take_no_name_of_the_derives() {
  assert_eq!((constants::index, constants::__x), (7, 9));
  assert_eq!(constants::Band::from_index(1), Some(constants::Band::High));
  assert_eq!(constants::Task::Light.lane(), constants::TaskLane::Light);
  let heavy = constants::Task::Heavy(3);
  assert_eq!(heavy.lane(), constants::TaskLane::Heavy);
  assert!(matches!(heavy, constants::Task::Heavy(3)));
}

/// A message whose parameters take names the derive's impl uses in other roles: its associated
/// type's, and its trait's. Neither is reserved, and neither hides a name the impl reaches.
#[derive(Routed)]
enum Carrier<Lane, Routed> {
  Work(Lane, Routed),
}

#[test]
fn a_parameter_may_take_a_name_the_impl_uses_otherwise() {
  let carrier: Carrier<u8, u16> = Carrier::Work(1, 2);
  assert_eq!(carrier.lane(), CarrierLane::Work);
  assert!(matches!(carrier, Carrier::Work(1, 2)));
}

/// A message whose variants carry discriminants.
#[derive(Routed)]
enum Coded {
  A = 5,
  B = 9,
}

/// A lane's index is its variant's place, not the variant's discriminant.
#[test]
fn a_lane_is_numbered_by_its_variants_place() {
  assert_eq!([Coded::A.lane().index(), Coded::B.lane().index()], [0, 1]);
}

/// A message whose variants take the names that the impls the derive writes use for their own
/// associated types: `Lane`, the routed impl's, and `N`, the lane impl's. Each impl names a variant
/// as `Self::Lane` or `Self::N` only in a pattern or an expression, where rustc reads the variant
/// before an associated type.
#[derive(Debug, PartialEq, Routed)]
enum Named {
  Lane(u8),
  N,
}

/// A variant may take a name that the derive's impls use for an associated type: each message
/// names its own lane, and a channel carries it there.
#[test]
fn a_variant_may_take_a_name_the_impls_use_for_a_type() {
  assert_eq!(Named::Lane(1).lane(), NamedLane::Lane);
  assert_eq!(Named::N.lane(), NamedLane::N);
  let options = Options::from_fn(|_| LaneOptions::new(NonZeroUsize::new(2).unwrap()));
  let (tx, rx) = fairlane::channel::<Named, NamedLane>(options).unwrap();
  for message in [Named::Lane(1), Named::N] {
    let lane = message.lane();
    tx.route_blocking(message).unwrap();
    let received = rx.recv_blocking().unwrap();
    assert_eq!(received.lane(), lane);
  }
  tx.route_blocking(Named::N).unwrap();
  assert_eq!(rx.recv_blocking().unwrap().into_item(), Named::N);
}

/// Extra derives listed in `lane(type = "…", derive(…))` are appended to the lane enum, in any
/// order of `type` and `derive`.
#[derive(Routed)]
#[fairlane(lane(derive(PartialOrd, Ord,), type = "Priority"))]
enum OrderedJob {
  High,
  Mid(u8),
  Low,
}

#[test]
fn lane_derive_supports_sorting_by_derived_ord() {
  let mut lanes = [Priority::Low, Priority::High, Priority::Mid];
  lanes.sort();
  assert_eq!(lanes, [Priority::High, Priority::Mid, Priority::Low]);
  let [high, mid, low] = [OrderedJob::High, OrderedJob::Mid(1), OrderedJob::Low];
  assert_eq!(
    [high.lane(), mid.lane(), low.lane()],
    [Priority::High, Priority::Mid, Priority::Low],
  );
  assert!(matches!(mid, OrderedJob::Mid(1)));
}

macro_rules! with_256_variants {
  ($mac:ident) => {
    $mac!(
      V0, V1, V2, V3, V4, V5, V6, V7, V8, V9, V10, V11, V12, V13, V14, V15, V16, V17, V18, V19,
      V20, V21, V22, V23, V24, V25, V26, V27, V28, V29, V30, V31, V32, V33, V34, V35, V36, V37,
      V38, V39, V40, V41, V42, V43, V44, V45, V46, V47, V48, V49, V50, V51, V52, V53, V54, V55,
      V56, V57, V58, V59, V60, V61, V62, V63, V64, V65, V66, V67, V68, V69, V70, V71, V72, V73,
      V74, V75, V76, V77, V78, V79, V80, V81, V82, V83, V84, V85, V86, V87, V88, V89, V90, V91,
      V92, V93, V94, V95, V96, V97, V98, V99, V100, V101, V102, V103, V104, V105, V106, V107, V108,
      V109, V110, V111, V112, V113, V114, V115, V116, V117, V118, V119, V120, V121, V122, V123,
      V124, V125, V126, V127, V128, V129, V130, V131, V132, V133, V134, V135, V136, V137, V138,
      V139, V140, V141, V142, V143, V144, V145, V146, V147, V148, V149, V150, V151, V152, V153,
      V154, V155, V156, V157, V158, V159, V160, V161, V162, V163, V164, V165, V166, V167, V168,
      V169, V170, V171, V172, V173, V174, V175, V176, V177, V178, V179, V180, V181, V182, V183,
      V184, V185, V186, V187, V188, V189, V190, V191, V192, V193, V194, V195, V196, V197, V198,
      V199, V200, V201, V202, V203, V204, V205, V206, V207, V208, V209, V210, V211, V212, V213,
      V214, V215, V216, V217, V218, V219, V220, V221, V222, V223, V224, V225, V226, V227, V228,
      V229, V230, V231, V232, V233, V234, V235, V236, V237, V238, V239, V240, V241, V242, V243,
      V244, V245, V246, V247, V248, V249, V250, V251, V252, V253, V254, V255
    );
  };
}

macro_rules! define_max_enums {
  ($($variant:ident),* $(,)?) => {
    #[allow(dead_code)]
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Lane)]
    enum MaxLanes {
      $($variant,)*
    }

    #[allow(dead_code)]
    #[derive(Routed)]
    enum MaxRouted {
      $($variant,)*
    }
  };
}

with_256_variants!(define_max_enums);

/// Both derives accept the maximum of 256 variants.
#[test]
fn both_derives_accept_256_variants() {
  assert_eq!(MaxLanes::V0.index(), 0);
  assert_eq!(MaxLanes::V255.index(), 255);
  assert_eq!(MaxLanes::from_index(0), Some(MaxLanes::V0));
  assert_eq!(MaxLanes::from_index(255), Some(MaxLanes::V255));
  assert_eq!(MaxLanes::from_index(256), None);
  assert_eq!(PerLane::<u8, MaxLanes>::from_fn(|_| 1).iter().count(), 256);

  assert_eq!(MaxRouted::V0.lane(), MaxRoutedLane::V0);
  assert_eq!(MaxRouted::V255.lane(), MaxRoutedLane::V255);
  assert_eq!(MaxRoutedLane::V0.index(), 0);
  assert_eq!(MaxRoutedLane::V255.index(), 255);
  assert_eq!(MaxRoutedLane::from_index(0), Some(MaxRoutedLane::V0));
  assert_eq!(MaxRoutedLane::from_index(255), Some(MaxRoutedLane::V255));
  assert_eq!(MaxRoutedLane::from_index(256), None);
  assert_eq!(
    PerLane::<u8, MaxRoutedLane>::from_fn(|_| 1).iter().count(),
    256
  );
}
