use syn::parse_quote;

use super::*;
use crate::read::snake_case;

/// Every refusal of a derive, one to a line.
fn refused(expanded: syn::Result<TokenStream>) -> String {
  match expanded {
    Ok(tokens) => panic!("expected a refusal, got: {tokens}"),
    Err(error) => error
      .into_iter()
      .map(|error| error.to_string())
      .collect::<Vec<_>>()
      .join("\n"),
  }
}

fn refusal(input: DeriveInput) -> String {
  refused(lane(&input))
}

fn expansion(input: DeriveInput) -> String {
  lane(&input).unwrap().to_string()
}

fn routed_refusal(input: DeriveInput) -> String {
  refused(routed(&input))
}

fn routed_expansion(input: DeriveInput) -> String {
  routed(&input).unwrap().to_string()
}

#[test]
fn expands_a_plain_enum() {
  let out = expansion(parse_quote! {
    enum Urgency { #[fairlane(express)] Wake, Interactive, #[fairlane(name = "bulk")] Batch }
  });
  assert!(
    out.contains(":: fairlane :: __private :: Lane for Urgency"),
    "{out}"
  );
  assert!(
    out.contains("type N = :: fairlane :: __private :: typenum :: U < 3 >"),
    "{out}"
  );
  assert!(out.contains("Self :: Wake => \"wake\""), "{out}");
  assert!(out.contains("Self :: Batch => \"bulk\""), "{out}");
  assert!(out.contains("Self :: Wake => true"), "{out}");
  assert!(out.contains("Self :: Interactive => false"), "{out}");
  assert!(
    out.contains("2 => :: core :: option :: Option :: Some (Self :: Batch)"),
    "{out}"
  );
  assert!(
    out.contains("\"`Urgency::Batch` must have discriminant 2\""),
    "{out}"
  );
}

#[test]
fn asserts_the_lane_count_against_the_crates_limit() {
  let out = expansion(parse_quote! { enum Urgency { One, Two } });
  assert!(
    out.contains(":: core :: assert ! (2 <= :: fairlane :: __private :: MAX_LANES"),
    "{out}"
  );
  assert!(
    out.contains("\"`Urgency` has 2 lanes, more than a fairlane channel holds (see `Lane::N`)\""),
    "{out}"
  );
}

#[test]
fn roots_paths_at_the_crate_word() {
  let out = expansion(parse_quote! {
    #[fairlane(crate = "resident::fairlane")]
    enum Band { One }
  });
  assert!(
    out.contains("resident :: fairlane :: __private :: Lane for Band"),
    "{out}"
  );
  assert!(
    out.contains("resident :: fairlane :: __private :: typenum :: U < 1 >"),
    "{out}"
  );
}

#[test]
fn refuses_a_struct() {
  let message = refusal(parse_quote! { struct Urgency; });
  assert_eq!(message, "`Lane` can only be derived for an enum");
}

#[test]
fn refuses_generics() {
  let message = refusal(parse_quote! { enum Urgency<T> { One(T) } });
  assert!(
    message.contains("`Lane` cannot be derived for an enum with generic parameters"),
    "{message}"
  );
}

#[test]
fn keeps_a_where_clause_without_parameters() {
  let out = expansion(parse_quote! { enum Urgency where u8: Copy { One } });
  assert!(
    out.contains(":: fairlane :: __private :: Lane for Urgency where u8 : Copy"),
    "{out}"
  );
}

#[test]
fn refuses_an_empty_enum() {
  let message = refusal(parse_quote! { enum Urgency {} });
  assert!(
    message.contains("`Lane` needs at least one variant"),
    "{message}"
  );
}

#[test]
fn refuses_fields() {
  let message = refusal(parse_quote! { enum Urgency { One, Two(u8) } });
  assert_eq!(message, "a lane is a unit variant: it cannot carry fields");
}

#[test]
fn refuses_a_discriminant() {
  let message = refusal(parse_quote! { enum Urgency { One = 1, Two } });
  assert_eq!(
    message,
    "a lane takes its index from its place in the declaration: remove the discriminant"
  );
}

#[test]
fn refuses_express_behind_plain() {
  let message = refusal(parse_quote! {
    enum Urgency { #[fairlane(express)] Wake, Interactive, #[fairlane(express)] Late }
  });
  assert_eq!(
    message,
    "an express lane must come before every lane that is not express"
  );
}

#[test]
fn refuses_a_name_given_twice() {
  let message = refusal(parse_quote! {
    enum Urgency { #[fairlane(name = "x")] One, #[fairlane(name = "x")] Two }
  });
  assert_eq!(message, "the lane name \"x\" is given to `One` already");
  let message = refusal(parse_quote! {
    enum Urgency { BatchJob, #[fairlane(name = "batch_job")] Other }
  });
  assert_eq!(
    message,
    "the lane name \"batch_job\" is given to `BatchJob` already"
  );
}

#[test]
fn refuses_an_empty_name() {
  let message = refusal(parse_quote! { enum Urgency { #[fairlane(name = "")] One } });
  assert_eq!(message, "a lane's name cannot be empty");
}

#[test]
fn refuses_unknown_words() {
  let message = refusal(parse_quote! { enum Urgency { #[fairlane(urgent)] One } });
  assert_eq!(
    message,
    "unknown word `urgent` on a variant: a variant takes `express` and `name = \"…\"`"
  );
  let message = refusal(parse_quote! { #[fairlane(express)] enum Urgency { One } });
  assert_eq!(
    message,
    "unknown word `express` on the enum: the enum takes `crate = \"…\"`"
  );
  let message = refusal(parse_quote! { enum Urgency { #[fairlane(crate = "x")] One } });
  assert!(
    message.starts_with("unknown word `crate` on a variant"),
    "{message}"
  );
}

#[test]
fn refuses_a_word_given_twice() {
  let message = refusal(parse_quote! { enum Urgency { #[fairlane(express, express)] One } });
  assert_eq!(message, "`express` is given twice");
  let message = refusal(parse_quote! {
    enum Urgency { #[fairlane(name = "a")] #[fairlane(name = "b")] One }
  });
  assert_eq!(message, "`name` is given twice");
  let message = refusal(parse_quote! {
    #[fairlane(crate = "a")] #[fairlane(crate = "b")] enum Urgency { One }
  });
  assert_eq!(message, "`crate` is given twice");
}

#[test]
fn refuses_a_crate_that_is_not_a_path() {
  let message = refusal(parse_quote! { #[fairlane(crate = "not a path")] enum Urgency { One } });
  assert_eq!(
    message,
    "`crate` takes a path to fairlane, such as \"my_crate::fairlane\""
  );
}

#[test]
fn reports_every_refusal_at_once() {
  let message = refusal(parse_quote! { enum Urgency { One(u8), Two = 2 } });
  assert_eq!(message.lines().count(), 2, "{message}");
}

#[test]
fn snake_case_names() {
  assert_eq!(snake_case("Interactive"), "interactive");
  assert_eq!(snake_case("BatchJob"), "batch_job");
  assert_eq!(snake_case("HTTPServer"), "http_server");
  assert_eq!(snake_case("V2Lane"), "v2_lane");
  assert_eq!(snake_case("Already_Snake"), "already_snake");
  assert_eq!(snake_case("A"), "a");
}

/// `express` is a bare word, for both derives, which read it with one reader.
#[test]
fn refuses_a_valued_express() {
  let message = refusal(parse_quote! { enum Urgency { #[fairlane(express = true)] One } });
  assert_eq!(message, "`express` takes no value");
  let message = routed_refusal(parse_quote! { enum Job { #[fairlane(express = true)] One(u8) } });
  assert_eq!(message, "`express` takes no value");
}

/// The lane enum is written with the ruled derives, each by its full path, with the message's
/// visibility, a doc line on the enum and on each variant, and no generic parameter. Its
/// `impl Lane` has no where clause, whatever the message's says.
#[test]
fn writes_the_lane_enum_as_ruled() {
  let out = routed_expansion(parse_quote! {
    pub(crate) enum Job<T> where T: Send {
      #[fairlane(express)]
      Control(T),
      Interactive { query: u32 },
      Tick,
    }
  });
  assert!(
    out.contains(
      "# [derive (:: core :: clone :: Clone , :: core :: marker :: Copy , :: core :: cmp :: \
       PartialEq , :: core :: cmp :: Eq , :: core :: hash :: Hash , :: core :: fmt :: Debug)]"
    ),
    "{out}"
  );
  assert!(out.contains("pub (crate) enum JobLane {"), "{out}");
  assert!(
    out.contains(
      "# [doc = \"The lanes of [`Job`]: one for each of its variants, in their order. Written by \
       `#[derive(Routed)]` on [`Job`].\"]"
    ),
    "{out}"
  );
  assert!(
    out.contains("# [doc = \"The lane of [`Job::Control`]. Express.\"] Control ,"),
    "{out}"
  );
  assert!(
    out.contains("# [doc = \"The lane of [`Job::Interactive`].\"] Interactive ,"),
    "{out}"
  );
  assert!(
    out.contains("# [doc = \"The lane of [`Job::Tick`].\"] Tick ,"),
    "{out}"
  );
  assert!(
    out.contains(":: fairlane :: __private :: Lane for JobLane {"),
    "{out}"
  );
}

/// The lane enum's `impl Lane` is the `Lane` derive's emission for a hand-written enum with the
/// same words, but for the over-the-limit text, which each derive words its own way.
#[test]
fn the_lane_impl_is_the_lane_derives() {
  let routed = routed_expansion(parse_quote! {
    enum Job {
      #[fairlane(express)]
      Control(&'static str),
      Interactive { query: u32 },
      #[fairlane(name = "bulk")]
      Batch(Vec<u8>),
      Tick,
    }
  });
  let lane = expansion(parse_quote! {
    enum JobLane {
      #[fairlane(express)]
      Control,
      Interactive,
      #[fairlane(name = "bulk")]
      Batch,
      Tick,
    }
  })
  .replace(
    "`JobLane` has 4 lanes, more than a fairlane channel holds (see `Lane::N`)",
    "`Job` has 4 variants, so `JobLane` would have 4 lanes, more than a fairlane channel holds \
     (see `Lane::N`)",
  );
  assert!(routed.contains(&lane), "{lane}\n\n{routed}");
}

/// The message's `impl Routed` names the lane enum, has one arm for each variant, which goes to
/// the lane of its name, and no other arm, and carries the message's generics and where clause.
#[test]
fn routes_each_variant_to_the_lane_of_its_name() {
  let out = routed_expansion(parse_quote! {
    enum Job<'a, T: Clone, const N: usize> where T: Send {
      Borrowed(&'a str),
      Data([T; N]),
      Tick,
    }
  });
  assert!(
    out.contains(
      "impl < 'a , T : Clone , const N : usize > :: fairlane :: __private :: Routed for Job < 'a \
       , T , N > where T : Send {"
    ),
    "{out}"
  );
  assert!(out.contains("type Lane = JobLane ;"), "{out}");
  assert!(
    out.contains(
      "match self { Self :: Borrowed { .. } => JobLane :: Borrowed , Self :: Data { .. } => \
       JobLane :: Data , Self :: Tick { .. } => JobLane :: Tick , }"
    ),
    "{out}"
  );
  assert!(
    out.contains("enum JobLane {"),
    "the lane enum has no generic parameter: {out}"
  );
}

/// Every path of fairlane's that a derive emits is under `__private`, and rooted at
/// `crate = "…"` where it is given.
#[test]
fn names_every_path_through_private() {
  for (out, root) in [
    (
      routed_expansion(parse_quote! { enum Job { One(u8) } }),
      ":: fairlane",
    ),
    (
      routed_expansion(parse_quote! { #[fairlane(crate = "a::b")] enum Job { One(u8) } }),
      "a :: b",
    ),
    (
      expansion(parse_quote! { #[fairlane(crate = "a::b")] enum Band { One } }),
      "a :: b",
    ),
  ] {
    let paths = out.matches(&format!("{root} ::")).count();
    let private = out.matches(&format!("{root} :: __private ::")).count();
    assert!(paths > 0 && paths == private, "{out}");
  }
}

/// The lane enum takes `#[non_exhaustive]` and `#[doc(hidden)]` from the message, and no other
/// attribute; a variant's attributes stay with the variant.
#[test]
fn takes_two_attributes_from_the_message() {
  let out = routed_expansion(parse_quote! {
    #[non_exhaustive]
    #[doc(hidden)]
    #[repr(u8)]
    #[allow(dead_code)]
    pub enum Job {
      #[non_exhaustive]
      One { count: u8 },
      Two,
    }
  });
  let lanes = &out[..out.find("# [automatically_derived]").unwrap()];
  assert!(lanes.contains("# [non_exhaustive]"), "{lanes}");
  assert!(lanes.contains("# [doc (hidden)]"), "{lanes}");
  assert_eq!(lanes.matches("non_exhaustive").count(), 1, "{lanes}");
  assert!(!lanes.contains("repr"), "{lanes}");
  assert!(!lanes.contains("dead_code"), "{lanes}");
}

/// The lane enum is named after the message, with no raw prefix.
#[test]
fn names_the_lane_enum_after_the_message() {
  let out = routed_expansion(parse_quote! { enum Job { One } });
  assert!(out.contains("enum JobLane {"), "{out}");
  let out = routed_expansion(parse_quote! { enum r#Type { One } });
  assert!(out.contains("enum TypeLane {"), "{out}");
}

/// Both forms of `lane` name the lane enum, a raw identifier among them.
#[test]
fn names_the_lane_enum_by_the_lane_word() {
  let out = routed_expansion(parse_quote! { #[fairlane(lane = "Prio")] enum Job { One } });
  assert!(out.contains("enum Prio {"), "{out}");
  let out = routed_expansion(parse_quote! { #[fairlane(lane(type = "Prio"))] enum Job { One } });
  assert!(out.contains("enum Prio {"), "{out}");
  let out = routed_expansion(parse_quote! { #[fairlane(lane = "r#Prio")] enum Job { One } });
  assert!(out.contains("enum r#Prio {"), "{out}");
}

#[test]
fn refuses_what_is_no_message() {
  assert_eq!(
    routed_refusal(parse_quote! { struct Job; }),
    "`Routed` can only be derived for an enum"
  );
  assert_eq!(
    routed_refusal(parse_quote! { enum Job {} }),
    "`Routed` needs at least one variant: a message with no variant goes to no lane"
  );
}

#[test]
fn refuses_a_lane_word_that_names_no_lane_enum() {
  const SHORT: &str = "`lane = \"…\"` names the lane enum this derive writes: it takes one \
                       identifier, such as `lane = \"Urgency\"`";
  const LONG: &str = "`lane(type = \"…\")` names the lane enum this derive writes: it takes one \
                      identifier, such as `lane(type = \"Urgency\")`";
  let cases: [(DeriveInput, &str); 9] = [
    (
      parse_quote! { #[fairlane(lane = "jobs::Prio")] enum Job { One } },
      SHORT,
    ),
    (
      parse_quote! { #[fairlane(lane = "Prio<u8>")] enum Job { One } },
      SHORT,
    ),
    (
      parse_quote! { #[fairlane(lane = "match")] enum Job { One } },
      SHORT,
    ),
    (
      parse_quote! { #[fairlane(lane = "")] enum Job { One } },
      SHORT,
    ),
    (parse_quote! { #[fairlane(lane)] enum Job { One } }, SHORT),
    (
      parse_quote! { #[fairlane(lane(type = "jobs::Prio"))] enum Job { One } },
      LONG,
    ),
    (
      parse_quote! { #[fairlane(lane())] enum Job { One } },
      "`lane(…)` takes `type = \"…\"`",
    ),
    (
      parse_quote! { #[fairlane(lane(name = "Prio"))] enum Job { One } },
      "unknown word `name` in `lane(…)`: it takes `type = \"…\"`",
    ),
    (
      parse_quote! { #[fairlane(lane = "Job")] enum Job { One } },
      "`lane` names the lane enum, which cannot take the message's own name `Job`",
    ),
  ];
  for (input, expected) in cases {
    assert_eq!(routed_refusal(input), expected);
  }
}

#[test]
fn refuses_an_enum_word_given_twice_or_unknown() {
  let message = routed_refusal(parse_quote! {
    #[fairlane(lane = "Prio", lane(type = "Band"))] enum Job { One }
  });
  assert_eq!(message, "`lane` is given twice");
  let message = routed_refusal(parse_quote! {
    #[fairlane(lane(type = "Prio"))] #[fairlane(lane = "Band")] enum Job { One }
  });
  assert_eq!(message, "`lane` is given twice");
  let message = routed_refusal(parse_quote! {
    #[fairlane(lane(type = "Prio", type = "Band"))] enum Job { One }
  });
  assert_eq!(message, "`type` is given twice");
  let message = routed_refusal(parse_quote! {
    #[fairlane(crate = "a")] #[fairlane(crate = "b")] enum Job { One }
  });
  assert_eq!(message, "`crate` is given twice");
  let message = routed_refusal(parse_quote! { #[fairlane(crate = "not a path")] enum Job { One } });
  assert_eq!(
    message,
    "`crate` takes a path to fairlane, such as \"my_crate::fairlane\""
  );
  let message = routed_refusal(parse_quote! { #[fairlane(express)] enum Job { One } });
  assert_eq!(
    message,
    "unknown word `express` on the enum: the enum takes `lane = \"…\"` and `crate = \"…\"`"
  );
}

/// A message's variants take the `Lane` derive's words, and are refused the same.
#[test]
fn refuses_variant_words_as_the_lane_derive_does() {
  let cases: [(DeriveInput, &str); 6] = [
    (
      parse_quote! { enum Job { #[fairlane(urgent)] One(u8) } },
      "unknown word `urgent` on a variant: a variant takes `express` and `name = \"…\"`",
    ),
    (
      parse_quote! { enum Job { #[fairlane(express, express)] One(u8) } },
      "`express` is given twice",
    ),
    (
      parse_quote! { enum Job { #[fairlane(name = "a")] #[fairlane(name = "b")] One(u8) } },
      "`name` is given twice",
    ),
    (
      parse_quote! { enum Job { #[fairlane(name = "")] One(u8) } },
      "a lane's name cannot be empty",
    ),
    (
      parse_quote! { enum Job { #[fairlane(name = "x")] One(u8), #[fairlane(name = "x")] Two } },
      "the lane name \"x\" is given to `One` already",
    ),
    (
      parse_quote! { enum Job { One(u8), #[fairlane(express)] Two } },
      "an express lane must come before every lane that is not express",
    ),
  ];
  for (input, expected) in cases {
    assert_eq!(routed_refusal(input), expected);
  }
}

/// A word on a field or on a generic parameter would be inert, so it is refused.
#[test]
fn refuses_a_word_on_a_field_or_a_generic_parameter() {
  let message = routed_refusal(parse_quote! {
    enum Job { One(#[fairlane(express)] u8), Two { #[fairlane(name = "x")] count: u32 } }
  });
  assert_eq!(
    message,
    "a field takes no word: `express` and `name = \"…\"` go on the variant\n\
     a field takes no word: `express` and `name = \"…\"` go on the variant"
  );
  let message = routed_refusal(parse_quote! {
    enum Job<#[fairlane(x)] 'a, #[fairlane(express)] T, #[fairlane(y)] const N: usize> {
      One(&'a [T; N]),
    }
  });
  assert_eq!(
    message,
    "a generic parameter takes no word\na generic parameter takes no word\na generic parameter \
     takes no word"
  );
}

/// The over-the-limit text of the routed derive names the message and the lane enum.
#[test]
fn asserts_the_variant_count_against_the_crates_limit() {
  let out = routed_expansion(parse_quote! { enum Job { One(u8), Two } });
  assert!(
    out.contains(":: core :: assert ! (2 <= :: fairlane :: __private :: MAX_LANES"),
    "{out}"
  );
  assert!(
    out.contains(
      "\"`Job` has 2 variants, so `JobLane` would have 2 lanes, more than a fairlane channel \
       holds (see `Lane::N`)\""
    ),
    "{out}"
  );
}

#[test]
fn reports_every_routed_refusal_at_once() {
  let message = routed_refusal(parse_quote! {
    #[fairlane(urgent)]
    enum Job<#[fairlane(x)] T> { #[fairlane(unknown)] One(#[fairlane(y)] T) }
  });
  assert_eq!(message.lines().count(), 4, "{message}");
}
