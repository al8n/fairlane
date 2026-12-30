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
  // A variant's discriminant is its index by construction: no assertion names a variant.
  assert!(
    !out.contains("as :: core :: primitive :: usize =="),
    "{out}"
  );
  // The one binding, in the reserved namespace: a caller's constant cannot take it.
  assert!(
    out.contains(
      "fn from_index (__fairlane_index : :: core :: primitive :: usize) -> :: core :: option :: \
       Option < Self > { match __fairlane_index {"
    ),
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
fn refuses_a_union() {
  let lane_message = refusal(parse_quote! { union Urgency { a: u8 } });
  assert_eq!(lane_message, "`Lane` can only be derived for an enum");
  let routed_message = routed_refusal(parse_quote! { union Job { a: u8 } });
  assert_eq!(routed_message, "`Routed` can only be derived for an enum");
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

/// The lane enum is written with `Clone`, `Copy`, `PartialEq`, `Eq`, `Hash` and `Debug` derived,
/// each by its full path, with the message's visibility, a doc line on the enum and on each
/// variant, and no generic parameter. Its `impl Lane` has no where clause, whatever the message's
/// says.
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

/// The message's `impl Routed` reaches the trait and the lane enum through names bound outside the
/// message's generics, in the reserved namespace, which no parameter of the message can take. It
/// has one arm for each variant, which goes to the lane of its name, and no other arm, and carries
/// the message's generics and where clause.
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
      "const _ : () = { use :: fairlane :: __private as __fairlane_private ; type \
       __fairlane_Lane = JobLane ;"
    ),
    "{out}"
  );
  assert!(
    out.contains(
      "impl < 'a , T : Clone , const N : usize > __fairlane_private :: Routed for Job < 'a , T , \
       { N } > where T : Send , 'a : 'a {"
    ),
    "{out}"
  );
  assert!(out.contains("type Lane = __fairlane_Lane ;"), "{out}");
  assert!(
    out.contains(
      "match self { Self :: Borrowed { .. } => __fairlane_Lane :: Borrowed , Self :: Data { .. } \
       => __fairlane_Lane :: Data , Self :: Tick { .. } => __fairlane_Lane :: Tick , }"
    ),
    "{out}"
  );
  assert!(
    out.contains("enum JobLane {"),
    "the lane enum has no generic parameter: {out}"
  );
}

/// A const parameter of the message goes into the impl's header as a const, in braces: bare, a
/// type of its name in scope would be read in its place.
#[test]
fn passes_a_const_parameter_as_a_const() {
  let out = routed_expansion(parse_quote! {
    enum Job<const Width: usize> { Work([u8; Width]) }
  });
  assert!(
    out.contains("__fairlane_private :: Routed for Job < { Width } > {"),
    "{out}"
  );
}

/// The routed impl's header names every lifetime as the message declares it, bounds and all, and
/// elides none; a `'a: 'a` predicate for each names it twice more. `single_use_lifetimes` has
/// nothing to report, and neither derive emits a lint override, which a caller's `forbid` would
/// refuse.
#[test]
fn names_every_lifetime_as_written_and_overrides_no_lint() {
  let out = routed_expansion(parse_quote! { enum Job<'a> { Text(&'a str) } });
  assert!(
    out.contains("impl < 'a > __fairlane_private :: Routed for Job < 'a > where 'a : 'a {"),
    "{out}"
  );
  let out = routed_expansion(parse_quote! {
    enum Job<'a: 'b, 'b, 'c, T: 'c> where T: Send { Pair(&'a T, &'b T, &'c T) }
  });
  assert!(
    out.contains(
      "impl < 'a : 'b , 'b , 'c , T : 'c > __fairlane_private :: Routed for Job < 'a , 'b , 'c , \
       T > where T : Send , 'a : 'a , 'b : 'b , 'c : 'c {"
    ),
    "{out}"
  );
  let out = routed_expansion(parse_quote! { enum Job { Work } });
  assert!(
    out.contains("impl __fairlane_private :: Routed for Job {"),
    "{out}"
  );
  assert!(!out.contains("allow"), "{out}");
  let out = expansion(parse_quote! { enum Urgency { One } });
  assert!(!out.contains("allow"), "{out}");
}

/// A `crate` segment written raw, as a keyword of some edition must be, is emitted raw, by both
/// derives.
#[test]
fn emits_a_raw_crate_segment_raw() {
  let out = routed_expansion(parse_quote! { #[fairlane(crate = "r#async")] enum Job { One } });
  assert!(
    out.contains("use r#async :: __private as __fairlane_private ;"),
    "{out}"
  );
  let out = expansion(parse_quote! { #[fairlane(crate = "r#async")] enum Urgency { One } });
  assert!(
    out.contains("impl r#async :: __private :: Lane for Urgency"),
    "{out}"
  );
}

/// Every item the routed derive writes takes the message's lint levels: the lane enum, its `Lane`
/// impl and assertions, and the `Routed` impl, so an allowance on the message covers the names
/// they declare from its own. `expect` is copied as `allow`, which an item where the lint does not
/// fire leaves unreported. The lane derive's impl and assertions take their enum's.
#[test]
fn copies_the_messages_lint_levels() {
  let out = routed_expansion(parse_quote! {
    #[allow(non_camel_case_types)]
    #[r#warn(unused)]
    #[deny(missing_docs)]
    #[expect(dead_code, reason = "unused")]
    #[doc = "A message."]
    enum job { work }
  });
  for level in [
    "# [allow (non_camel_case_types)]",
    "# [r#warn (unused)]",
    "# [deny (missing_docs)]",
    "# [allow (dead_code , reason = \"unused\")]",
  ] {
    assert_eq!(out.matches(level).count(), 4, "{level}: {out}");
  }
  assert!(!out.contains("expect"), "{out}");
  let out = expansion(parse_quote! { #[allow(non_camel_case_types)] enum urgency { one } });
  assert_eq!(
    out.matches("# [allow (non_camel_case_types)]").count(),
    2,
    "{out}"
  );
}

/// Each lane takes its variant's own lint levels, and each of the impl's parameters the message
/// parameter's, `expect` as `allow`; the message's go on the block that holds the routed impl, so
/// the import and the alias in it take them too.
#[test]
fn copies_each_declarations_lint_levels() {
  let out = routed_expansion(parse_quote! {
    #[allow(dead_code)]
    enum Job<#[allow(non_camel_case_types)] t, #[expect(non_upper_case_globals)] const n: usize> {
      #[allow(non_camel_case_types)]
      low([t; n]),
      High,
    }
  });
  assert!(
    out.contains("# [doc = \"The lane of [`Job::low`].\"] # [allow (non_camel_case_types)] low ,"),
    "{out}"
  );
  assert!(
    out.contains("# [doc = \"The lane of [`Job::High`].\"] High ,"),
    "{out}"
  );
  assert!(
    out.contains(
      "impl < # [allow (non_camel_case_types)] t , # [allow (non_upper_case_globals)] const n : \
       usize > __fairlane_private :: Routed for Job < t , { n } >"
    ),
    "{out}"
  );
  assert!(
    out.contains(
      "# [allow (dead_code)] const _ : () = { use :: fairlane :: __private as __fairlane_private \
       ; type __fairlane_Lane = JobLane ; # [automatically_derived] impl"
    ),
    "{out}"
  );
}

/// The block that holds the routed impl imports fairlane's private module and nothing else: never a
/// trait, whose methods would enter scope over the where clause the impl copies. The impl names the
/// trait through the module.
#[test]
fn imports_no_trait_into_the_block() {
  for (out, module) in [
    (
      routed_expansion(parse_quote! { enum Job where u8: Copy { One } }),
      "use :: fairlane :: __private as __fairlane_private ;",
    ),
    (
      routed_expansion(parse_quote! { #[fairlane(crate = "api")] enum Job<api> { One(api) } }),
      "use api :: __private as __fairlane_private ;",
    ),
  ] {
    assert_eq!(out.matches("use ").count(), 1, "{out}");
    assert!(out.contains(module), "{out}");
    assert!(!out.contains("Routed as"), "{out}");
    assert!(
      out.contains("__fairlane_private :: Routed for Job"),
      "{out}"
    );
  }
}

/// The routed impl takes no attribute from the message's parameters: each is the message's, and a
/// derive helper's would stand outside its derive's scope in the impl. Their bounds stay.
#[test]
fn leaves_the_parameters_attributes_out_of_the_impl() {
  let out = routed_expansion(parse_quote! {
    enum Job<#[mark] 'a, #[mark] T: Clone, #[mark] const N: usize> { Work(&'a [T; N]) }
  });
  // Every expansion names `::core::marker::Copy`, so the attribute is looked for whole.
  assert!(!out.contains("# [mark]"), "{out}");
  assert!(out.contains("T : Clone"), "{out}");
  assert!(out.contains("const N : usize"), "{out}");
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
    let private = out.matches(&format!("{root} :: __private")).count();
    assert!(paths > 0 && paths == private, "{out}");
  }
}

/// The lane enum takes `#[non_exhaustive]`, `#[doc(hidden)]` and the lint levels from the message,
/// and no other attribute; a variant's attributes stay with the variant.
#[test]
fn takes_only_some_attributes_from_the_message() {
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
  assert!(
    lanes.contains("# [allow (dead_code)] # [derive ("),
    "{lanes}"
  );
}

/// rustc reads a raw identifier as its word, and so do the derives: the helper attribute and its
/// words, and the two attributes the lane enum takes from the message.
#[test]
fn reads_a_raw_identifier_as_its_word() {
  let out = routed_expansion(parse_quote! {
    #[r#fairlane(r#lane = "Priority")]
    #[r#non_exhaustive]
    #[r#doc(r#hidden)]
    pub enum Job {
      #[r#fairlane(r#express, r#name = "wake_up")]
      Wake,
      Work,
    }
  });
  let lanes = &out[..out.find("# [automatically_derived]").unwrap()];
  assert!(lanes.contains("enum Priority {"), "{lanes}");
  assert!(lanes.contains("# [non_exhaustive]"), "{lanes}");
  assert!(lanes.contains("# [doc (hidden)]"), "{lanes}");
  assert!(out.contains("Self :: Wake => \"wake_up\""), "{out}");
  assert!(out.contains("Self :: Wake => true"), "{out}");
  let out = expansion(parse_quote! {
    #[r#fairlane(crate = "api")]
    enum Urgency { #[r#fairlane(r#express)] Wake, Batch }
  });
  assert!(
    out.contains("api :: __private :: Lane for Urgency"),
    "{out}"
  );
  assert!(out.contains("Self :: Wake => true"), "{out}");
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

/// Every keyword of every edition is refused by its name as the lane enum's name, in either form:
/// the derive cannot know the caller's edition. Its raw form names the lane enum, where the keyword
/// has one.
#[test]
fn refuses_every_keyword_as_the_lane_enums_name() {
  let keywords = [
    "abstract", "as", "async", "await", "become", "box", "break", "const", "continue", "crate",
    "do", "dyn", "else", "enum", "extern", "false", "final", "fn", "for", "gen", "if", "impl",
    "in", "let", "loop", "macro", "match", "mod", "move", "mut", "override", "priv", "pub", "ref",
    "return", "self", "Self", "static", "struct", "super", "trait", "true", "try", "type",
    "typeof", "unsafe", "unsized", "use", "virtual", "where", "while", "yield",
  ];
  for word in keywords {
    for form in [
      format!("lane = \"{word}\""),
      format!("lane(type = \"{word}\")"),
    ] {
      let input: DeriveInput =
        syn::parse_str(&format!("#[fairlane({form})] enum Job {{ One }}")).unwrap();
      assert_eq!(routed_refusal(input), keyword(word), "{form}");
    }
    // `crate`, `self`, `super` and `Self` have no raw form.
    if !["crate", "self", "super", "Self"].contains(&word) {
      let input: DeriveInput = syn::parse_str(&format!(
        "#[fairlane(lane = \"r#{word}\")] enum Job {{ One }}"
      ))
      .unwrap();
      let out = routed_expansion(input);
      assert!(out.contains(&format!("enum r#{word} {{")), "{out}");
    }
  }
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
  let a_keyword = keyword("match");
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
      &a_keyword,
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
      "`lane(…)` takes `type = \"…\"` and optionally `derive(…)`",
    ),
    (
      parse_quote! { #[fairlane(lane(name = "Prio"))] enum Job { One } },
      "unknown word `name` in `lane(…)`: it takes `type = \"…\"` and `derive(…)`\n`lane(…)` takes `type = \"…\"` and optionally `derive(…)`",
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

/// A word given something other than a string is refused by its own text, which names the word:
/// both forms of `lane`, `crate` and `name`, in both derives.
#[test]
fn refuses_a_value_that_is_no_string_by_its_word() {
  const SHORT: &str = "`lane = \"…\"` names the lane enum this derive writes: it takes one \
                       identifier, such as `lane = \"Urgency\"`";
  const LONG: &str = "`lane(type = \"…\")` names the lane enum this derive writes: it takes one \
                      identifier, such as `lane(type = \"Urgency\")`";
  const CRATE: &str = "`crate` takes a path to fairlane, such as \"my_crate::fairlane\"";
  const NAME: &str = "`name = \"…\"` is the lane's name: it takes a string, such as \
                      `name = \"bulk\"`";
  let routed: [(DeriveInput, &str); 6] = [
    (
      parse_quote! { #[fairlane(lane = 7)] enum Job { One } },
      SHORT,
    ),
    (
      parse_quote! { #[fairlane(lane(type = 7))] enum Job { One } },
      LONG,
    ),
    (
      parse_quote! { #[fairlane(lane(type))] enum Job { One } },
      LONG,
    ),
    (
      parse_quote! { #[fairlane(crate = 7)] enum Job { One } },
      CRATE,
    ),
    (
      parse_quote! { enum Job { #[fairlane(name = 7)] One(u8) } },
      NAME,
    ),
    (
      parse_quote! { enum Job { #[fairlane(name)] One(u8) } },
      NAME,
    ),
  ];
  for (input, expected) in routed {
    assert_eq!(routed_refusal(input), expected);
  }
  let lane: [(DeriveInput, &str); 3] = [
    (
      parse_quote! { #[fairlane(crate)] enum Urgency { One } },
      CRATE,
    ),
    (
      parse_quote! { enum Urgency { #[fairlane(name = 7)] One } },
      NAME,
    ),
    (
      parse_quote! { enum Urgency { #[fairlane(name = b"x")] One } },
      NAME,
    ),
  ];
  for (input, expected) in lane {
    assert_eq!(refusal(input), expected);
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

/// A word on a field or on a generic parameter would be inert, so it is refused by its name.
#[test]
fn refuses_a_word_on_a_field_or_a_generic_parameter() {
  let message = routed_refusal(parse_quote! {
    enum Job { One(#[fairlane(express)] u8), Two { #[fairlane(name = "x")] count: u32 } }
  });
  assert_eq!(
    message,
    "`express` on a field: a field takes no word, and `express` and `name = \"…\"` go on the \
     variant\n`name` on a field: a field takes no word, and `express` and `name = \"…\"` go on \
     the variant"
  );
  let message = routed_refusal(parse_quote! {
    enum Job<#[fairlane(x)] 'a, #[fairlane(express)] T, #[fairlane(y)] const N: usize> {
      One(&'a [T; N]),
    }
  });
  assert_eq!(
    message,
    "`x` on a generic parameter: a generic parameter takes no word\n`express` on a generic \
     parameter: a generic parameter takes no word\n`y` on a generic parameter: a generic \
     parameter takes no word"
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

/// Every word an attribute refuses is reported, not only the first: on the enum, on a variant and
/// inside `lane(…)`, for both derives. A word read between two refused ones is read.
#[test]
fn reports_every_refused_word_of_an_attribute() {
  let on_the_enum = "on the enum: the enum takes `lane = \"…\"` and `crate = \"…\"`";
  assert_eq!(
    routed_refusal(parse_quote! { #[fairlane(urgent, lane = "Prio", early)] enum Job { One } }),
    format!("unknown word `urgent` {on_the_enum}\nunknown word `early` {on_the_enum}")
  );
  let on_a_variant = "on a variant: a variant takes `express` and `name = \"…\"`";
  assert_eq!(
    routed_refusal(parse_quote! {
      enum Job { #[fairlane(soon, express = true, late)] One(u8) }
    }),
    format!(
      "unknown word `soon` {on_a_variant}\n`express` takes no value\nunknown word `late` \
       {on_a_variant}"
    )
  );
  let in_lane = "in `lane(…)`: it takes `type = \"…\"` and `derive(…)`";
  assert_eq!(
    routed_refusal(parse_quote! { #[fairlane(lane(x, type = "Prio", y))] enum Job { One } }),
    format!("unknown word `x` {in_lane}\nunknown word `y` {in_lane}")
  );
  assert_eq!(
    refusal(parse_quote! { enum Urgency { #[fairlane(soon, late)] One } }),
    format!("unknown word `soon` {on_a_variant}\nunknown word `late` {on_a_variant}")
  );
}

// The texts of the refusals, as the table below expects them.

const CRATE: &str = "`crate` takes a path to fairlane, such as \"my_crate::fairlane\"";
const NAME: &str = "`name = \"…\"` is the lane's name: it takes a string, such as \
                    `name = \"bulk\"`";
const SHORT: &str = "`lane = \"…\"` names the lane enum this derive writes: it takes one \
                     identifier, such as `lane = \"Urgency\"`";
const LONG: &str = "`lane(type = \"…\")` names the lane enum this derive writes: it takes one \
                    identifier, such as `lane(type = \"Urgency\")`";
const LANE_LIST: &str = "`lane(…)` takes `type = \"…\"` and optionally `derive(…)`";
const DERIVE_LIST: &str =
  "`derive` takes a list of derives in parentheses: `derive(PartialOrd, Ord)`";
const EMPTY_DERIVES: &str = "`derive(…)` needs at least one derive: `derive(PartialOrd, Ord)`";
const DERIVE_PATH: &str =
  "`derive(…)` takes paths to derive macros, such as `PartialOrd` or `serde::Serialize`";
const NO_VALUE: &str = "`express` takes no value";
const EMPTY_NAME: &str = "a lane's name cannot be empty";
const NOT_A_LIST: &str = "`#[fairlane]` takes its words in parentheses: `#[fairlane(…)]`";
const NO_WORD: &str = "a word goes here";
const MISSING_WORD: &str = "a word is missing before this comma";
const BARE_FIELD: &str = "a field takes no word: `express` and `name = \"…\"` go on the variant";
const BARE_PARAMETER: &str = "a generic parameter takes no word";
const LANE_GENERICS: &str = "`Lane` cannot be derived for an enum with generic parameters";
const UNIT_VARIANT: &str = "a lane is a unit variant: it cannot carry fields";

fn twice(word: &str) -> String {
  format!("`{word}` is given twice")
}

fn on_the_enum(word: &str) -> String {
  format!("unknown word `{word}` on the enum: the enum takes `lane = \"…\"` and `crate = \"…\"`")
}

fn on_the_lanes(word: &str) -> String {
  format!("unknown word `{word}` on the enum: the enum takes `crate = \"…\"`")
}

fn on_a_variant(word: &str) -> String {
  format!("unknown word `{word}` on a variant: a variant takes `express` and `name = \"…\"`")
}

fn in_lane(word: &str) -> String {
  format!("unknown word `{word}` in `lane(…)`: it takes `type = \"…\"` and `derive(…)`")
}

fn already_on_lane(name: &str) -> String {
  format!("`{name}` is on the lane enum already")
}

fn on_a_field(word: &str) -> String {
  format!(
    "`{word}` on a field: a field takes no word, and `express` and `name = \"…\"` go on the \
     variant"
  )
}

fn in_the_generics(path: &str) -> String {
  format!(
    "`#[{path}]` inside the generics: a derive copies them onto its impl, where an attribute would \
     stand outside the item it is written on; remove it"
  )
}

fn on_a_parameter(word: &str) -> String {
  format!("`{word}` on a generic parameter: a generic parameter takes no word")
}

fn reserved(name: &str) -> String {
  format!(
    "`{name}` begins with `__fairlane`: identifiers beginning with `__fairlane` are reserved for \
     fairlane's derives"
  )
}

fn misplaced_keyword(keyword: &str) -> String {
  match keyword {
    "super" => {
      "in `crate = \"…\"`, `super` can only begin the path, or follow `self` or `super` there"
        .to_owned()
    }
    "Self" => "in `crate = \"…\"`, `Self` cannot stand: it names no path to fairlane".to_owned(),
    _ => format!("in `crate = \"…\"`, `{keyword}` can only begin the path, with no `::` before it"),
  }
}

fn raw_segment(keyword: &str) -> String {
  format!(
    "in `crate = \"…\"`, `{keyword}` is a Rust keyword in at least one edition: write it raw, \
     `r#{keyword}`"
  )
}

fn crate_like_the_lane_enum(path: &str, lane: &str) -> String {
  format!(
    "`crate = \"{path}\"` begins with `{lane}`, the name of the lane enum this derive writes, \
     which would be read in its place: write `crate = \"::{path}\"`"
  )
}

fn crate_like_the_message(path: &str, message: &str) -> String {
  format!(
    "`crate = \"{path}\"` begins with `{message}`, the name of the message this derive is on, \
     which would be read in its place: write `crate = \"::{path}\"`"
  )
}

fn crate_like_the_enum(path: &str, name: &str) -> String {
  format!(
    "`crate = \"{path}\"` begins with `{name}`, the name of the enum this derive is on, \
     which would be read in its place: write `crate = \"::{path}\"`"
  )
}

fn named_like_the_lane_enum(name: &str) -> String {
  format!(
    "a const parameter cannot take the lane enum's name `{name}`: beside the message, the lane \
     enum would be read in its place where a type argument names it bare, as in `Slot<{name}>`. \
     Rename the parameter, or name the lane enum with `lane = \"…\"`"
  )
}

fn keyword(word: &str) -> String {
  format!(
    "`{word}` is a Rust keyword in at least one edition: the lane enum cannot take it as its \
     name"
  )
}

fn suffixed(word: &str, suffix: &str) -> String {
  format!("`{word}` takes a string with no suffix: remove `{suffix}`")
}

fn hides_the_message(name: &str) -> String {
  format!(
    "a generic parameter cannot take the message's own name `{name}`: the derive's impl names \
     the message by it"
  )
}

/// A derive's refusals of `input`, sorted: exactly the set of them, whatever their order. A derive
/// that refuses nothing gives none.
fn refusal_set(derive: Derive, input: &DeriveInput) -> Vec<String> {
  let expanded = match derive {
    Derive::Lane => lane(input),
    Derive::Routed => routed(input),
  };
  let mut set: Vec<String> = match expanded {
    Ok(_) => Vec::new(),
    Err(error) => error.into_iter().map(|error| error.to_string()).collect(),
  };
  set.sort();
  set
}

/// One row of the table: a derive, its input, and exactly the refusals expected.
type Row = (Derive, DeriveInput, Vec<String>);

/// The routed derive's row.
fn routed_row(input: DeriveInput, expected: &[&str]) -> Row {
  let expected = expected.iter().map(|text| (*text).to_owned()).collect();
  (Derive::Routed, input, expected)
}

/// The lane derive's row.
fn lane_row(input: DeriveInput, expected: &[&str]) -> Row {
  let expected = expected.iter().map(|text| (*text).to_owned()).collect();
  (Derive::Lane, input, expected)
}

/// The reader reads each word alone, and reports exactly every refusal: for every word, each form
/// of a wrong value; a word given twice, its first value valid or not, and its second still read;
/// every word inside `lane(…)`; every word of a misplaced attribute, by its name; a list that is
/// not one; a name of the reserved namespace, wherever a derive declares a name; and a type
/// parameter named like the message, while one named like the lane enum or a relative crate path's
/// first segment is accepted. A word or helper attribute written raw reads as its word; a
/// string with a suffix is refused, and so is a keyword as the lane enum's name, while its raw form
/// is accepted.
#[test]
fn every_refusal_is_reported_word_by_word() {
  let rows: Vec<Row> = vec![
    // Two words in one attribute, each refused by its name; then a wrong value of `lane`, in its
    // short form and in its long one.
    routed_row(
      parse_quote! { #[fairlane(first, second)] enum Job { One } },
      &[&on_the_enum("first"), &on_the_enum("second")],
    ),
    routed_row(
      parse_quote! { enum Job { #[fairlane(first, second)] One } },
      &[&on_a_variant("first"), &on_a_variant("second")],
    ),
    routed_row(
      parse_quote! { #[fairlane(lane = 7)] enum Job { One } },
      &[SHORT],
    ),
    routed_row(
      parse_quote! { #[fairlane(lane(type = 7))] enum Job { One } },
      &[LONG],
    ),
    // A value with tokens after its string, then a word.
    routed_row(
      parse_quote! { #[fairlane(lane = "Tier".len(), later)] enum Job { One } },
      &[SHORT, &on_the_enum("later")],
    ),
    // A word given twice, its first value refused.
    routed_row(
      parse_quote! { #[fairlane(lane = 7, lane = "Tier")] enum Job { One } },
      &[SHORT, &twice("lane")],
    ),
    // A word given twice, its second value read all the same.
    routed_row(
      parse_quote! { #[fairlane(lane = "Tier", lane(first, second))] enum Job { One } },
      &[
        &twice("lane"),
        &in_lane("first"),
        &in_lane("second"),
        LANE_LIST,
      ],
    ),
    // `type` checked as it is read, then the next word.
    routed_row(
      parse_quote! { #[fairlane(lane(type = "a::b", typo))] enum Job { One } },
      &[LONG, &in_lane("typo")],
    ),
    // Misplaced words, each by its name.
    routed_row(
      parse_quote! { enum Job { One(#[fairlane(first, second)] u8) } },
      &[&on_a_field("first"), &on_a_field("second")],
    ),
    routed_row(
      parse_quote! { enum Job<#[fairlane(first, second)] T> { One(T) } },
      &[&on_a_parameter("first"), &on_a_parameter("second")],
    ),
    // `crate`, each wrong form of its value.
    routed_row(
      parse_quote! { #[fairlane(crate)] enum Job { One } },
      &[CRATE],
    ),
    routed_row(
      parse_quote! { #[fairlane(crate =)] enum Job { One } },
      &[CRATE],
    ),
    routed_row(
      parse_quote! { #[fairlane(crate = 7)] enum Job { One } },
      &[CRATE],
    ),
    routed_row(
      parse_quote! { #[fairlane(crate = "a".len())] enum Job { One } },
      &[CRATE],
    ),
    routed_row(
      parse_quote! { #[fairlane(crate("a"))] enum Job { One } },
      &[CRATE],
    ),
    routed_row(
      parse_quote! { #[fairlane(crate = "not a path")] enum Job { One } },
      &[CRATE],
    ),
    // A path with generic arguments, which no `use` takes; then a word.
    routed_row(
      parse_quote! { #[fairlane(crate = "api::<u8>", later)] enum Job { One } },
      &[CRATE, &on_the_enum("later")],
    ),
    routed_row(
      parse_quote! { #[fairlane(crate = "api<u8>::fairlane")] enum Job { One } },
      &[CRATE],
    ),
    // A path keyword where Rust takes none, then a word; and each place Rust takes one.
    routed_row(
      parse_quote! { #[fairlane(crate = "api::crate", later)] enum Job { One } },
      &[&misplaced_keyword("crate"), &on_the_enum("later")],
    ),
    routed_row(
      parse_quote! { #[fairlane(crate = "::crate::api")] enum Job { One } },
      &[&misplaced_keyword("crate")],
    ),
    routed_row(
      parse_quote! { #[fairlane(crate = "api::self")] enum Job { One } },
      &[&misplaced_keyword("self")],
    ),
    routed_row(
      parse_quote! { #[fairlane(crate = "crate::super::api")] enum Job { One } },
      &[&misplaced_keyword("super")],
    ),
    routed_row(
      parse_quote! { #[fairlane(crate = "::super::api")] enum Job { One } },
      &[&misplaced_keyword("super")],
    ),
    routed_row(
      parse_quote! { #[fairlane(crate = "Self::api")] enum Job { One } },
      &[&misplaced_keyword("Self")],
    ),
    routed_row(
      parse_quote! { #[fairlane(crate = "api::self::Self")] enum Job { One } },
      &[&misplaced_keyword("self"), &misplaced_keyword("Self")],
    ),
    routed_row(
      parse_quote! { #[fairlane(crate = "crate::api")] enum Job { One } },
      &[],
    ),
    routed_row(
      parse_quote! { #[fairlane(crate = "self::super::api")] enum Job { One } },
      &[],
    ),
    routed_row(
      parse_quote! { #[fairlane(crate = "super::super::api")] enum Job { One } },
      &[],
    ),
    // Any other keyword, by its name with its raw form, then a word; the raw form; `_`;
    // and a segment of the reserved namespace, wherever it stands.
    routed_row(
      parse_quote! { #[fairlane(crate = "async")] enum Job { One } },
      &[&raw_segment("async")],
    ),
    routed_row(
      parse_quote! { #[fairlane(crate = "api::gen::fairlane", later)] enum Job { One } },
      &[&raw_segment("gen"), &on_the_enum("later")],
    ),
    routed_row(
      parse_quote! { #[fairlane(crate = "r#async")] enum Job { One } },
      &[],
    ),
    routed_row(
      parse_quote! { #[fairlane(crate = "r#fn::api")] enum Job { One } },
      &[],
    ),
    routed_row(
      parse_quote! { #[fairlane(crate = "_")] enum Job { One } },
      &[CRATE],
    ),
    routed_row(
      parse_quote! { #[fairlane(crate = "__fairlane_api")] enum Job { One } },
      &[&reserved("__fairlane_api")],
    ),
    routed_row(
      parse_quote! { #[fairlane(crate = "api::__fairlane::fairlane")] enum Job { One } },
      &[&reserved("__fairlane")],
    ),
    // A relative path that begins with the lane enum's name, by default or by `lane`,
    // would read the lane enum in its place; from the crate root, `::JobLane`, it is accepted.
    routed_row(
      parse_quote! { #[fairlane(crate = "JobLane")] enum Job { A } },
      &[&crate_like_the_lane_enum("JobLane", "JobLane")],
    ),
    routed_row(
      parse_quote! { #[fairlane(crate = "JobLane::fairlane")] enum Job { A } },
      &[&crate_like_the_lane_enum("JobLane::fairlane", "JobLane")],
    ),
    routed_row(
      parse_quote! { #[fairlane(lane = "Tier", crate = "Tier")] enum Job { A } },
      &[&crate_like_the_lane_enum("Tier", "Tier")],
    ),
    // The suggestion keeps a raw segment raw, so that it parses.
    routed_row(
      parse_quote! { #[fairlane(crate = "JobLane::r#type")] enum Job { A } },
      &[&crate_like_the_lane_enum("JobLane::r#type", "JobLane")],
    ),
    routed_row(
      parse_quote! { #[fairlane(crate = "::JobLane")] enum Job { A } },
      &[],
    ),
    routed_row(
      parse_quote! { #[fairlane(lane = "Tier", crate = "JobLane")] enum Job { A } },
      &[],
    ),
    // Each reserved segment is refused by its own name.
    routed_row(
      parse_quote! { #[fairlane(crate = "__fairlane_one::__fairlane_two")] enum Job { One } },
      &[&reserved("__fairlane_one"), &reserved("__fairlane_two")],
    ),
    // `lane = …`, each wrong form of its value.
    routed_row(
      parse_quote! { #[fairlane(lane)] enum Job { One } },
      &[SHORT],
    ),
    routed_row(
      parse_quote! { #[fairlane(lane "A")] enum Job { One } },
      &[SHORT],
    ),
    routed_row(
      parse_quote! { #[fairlane(lane = "A" "B")] enum Job { One } },
      &[SHORT],
    ),
    routed_row(
      parse_quote! { #[fairlane(lane = "a::b")] enum Job { One } },
      &[SHORT],
    ),
    // A keyword of any edition, refused by its name in either form, then a word; `_`,
    // which is no identifier; and a keyword's raw form, which names a type in every edition.
    routed_row(
      parse_quote! { #[fairlane(lane = "gen")] enum Job { One } },
      &[&keyword("gen")],
    ),
    routed_row(
      parse_quote! { #[fairlane(lane(type = "async"), later)] enum Job { One } },
      &[&keyword("async"), &on_the_enum("later")],
    ),
    routed_row(
      parse_quote! { #[fairlane(lane = "_")] enum Job { One } },
      &[SHORT],
    ),
    routed_row(
      parse_quote! { #[fairlane(lane = "r#gen")] enum Job { One } },
      &[],
    ),
    // `lane(…)`, each wrong form of its `type`.
    routed_row(
      parse_quote! { #[fairlane(lane())] enum Job { One } },
      &[LANE_LIST],
    ),
    routed_row(
      parse_quote! { #[fairlane(lane(type))] enum Job { One } },
      &[LONG],
    ),
    routed_row(
      parse_quote! { #[fairlane(lane(type = "A".len()))] enum Job { One } },
      &[LONG],
    ),
    routed_row(
      parse_quote! { #[fairlane(lane(type("A")))] enum Job { One } },
      &[LONG],
    ),
    // `express` and `name`, each wrong form of a value.
    routed_row(
      parse_quote! { enum Job { #[fairlane(express = true)] One } },
      &[NO_VALUE],
    ),
    routed_row(
      parse_quote! { enum Job { #[fairlane(express("x"))] One } },
      &[NO_VALUE],
    ),
    routed_row(parse_quote! { enum Job { #[fairlane(name)] One } }, &[NAME]),
    routed_row(
      parse_quote! { enum Job { #[fairlane(name = 7)] One } },
      &[NAME],
    ),
    routed_row(
      parse_quote! { enum Job { #[fairlane(name = "x".len())] One } },
      &[NAME],
    ),
    routed_row(
      parse_quote! { enum Job { #[fairlane(name("x"))] One } },
      &[NAME],
    ),
    routed_row(
      parse_quote! { enum Job { #[fairlane(name = "")] One } },
      &[EMPTY_NAME],
    ),
    // A string with a suffix, for every word that takes a string; then a word.
    routed_row(
      parse_quote! { enum Job { #[fairlane(name = "bulk"suffix)] One } },
      &[&suffixed("name", "suffix")],
    ),
    routed_row(
      parse_quote! { #[fairlane(lane = "Tier"x, later)] enum Job { One } },
      &[&suffixed("lane", "x"), &on_the_enum("later")],
    ),
    routed_row(
      parse_quote! { #[fairlane(lane(type = "Tier"x))] enum Job { One } },
      &[&suffixed("type", "x")],
    ),
    routed_row(
      parse_quote! { #[fairlane(crate = "api"x)] enum Job { One } },
      &[&suffixed("crate", "x")],
    ),
    lane_row(
      parse_quote! { enum Urgency { #[fairlane(name = "bulk"suffix)] One } },
      &[&suffixed("name", "suffix")],
    ),
    // Every word given twice: the first value valid, then refused; the second valid, then refused.
    routed_row(
      parse_quote! { #[fairlane(crate = "a", crate = "b")] enum Job { One } },
      &[&twice("crate")],
    ),
    routed_row(
      parse_quote! { #[fairlane(crate = 7, crate = "b")] enum Job { One } },
      &[CRATE, &twice("crate")],
    ),
    routed_row(
      parse_quote! { #[fairlane(crate = "a", crate = 7)] enum Job { One } },
      &[&twice("crate"), CRATE],
    ),
    routed_row(
      parse_quote! { #[fairlane(lane = "A", lane = "B")] enum Job { One } },
      &[&twice("lane")],
    ),
    routed_row(
      parse_quote! { #[fairlane(lane = "A", lane = 7)] enum Job { One } },
      &[&twice("lane"), SHORT],
    ),
    routed_row(
      parse_quote! { #[fairlane(lane = "A")] #[fairlane(lane(type = "B"))] enum Job { One } },
      &[&twice("lane")],
    ),
    routed_row(
      parse_quote! { #[fairlane(lane(type = "A", type = "B"))] enum Job { One } },
      &[&twice("type")],
    ),
    routed_row(
      parse_quote! { #[fairlane(lane(type = 7, type = "B"))] enum Job { One } },
      &[LONG, &twice("type")],
    ),
    routed_row(
      parse_quote! { #[fairlane(lane(type = "A", type = 7))] enum Job { One } },
      &[&twice("type"), LONG],
    ),
    routed_row(
      parse_quote! { enum Job { #[fairlane(express, express)] One } },
      &[&twice("express")],
    ),
    routed_row(
      parse_quote! { enum Job { #[fairlane(express = 1, express)] One } },
      &[NO_VALUE, &twice("express")],
    ),
    routed_row(
      parse_quote! { enum Job { #[fairlane(name = "a", name = "b")] One } },
      &[&twice("name")],
    ),
    routed_row(
      parse_quote! { enum Job { #[fairlane(name = 7, name = "b")] One } },
      &[NAME, &twice("name")],
    ),
    routed_row(
      parse_quote! { enum Job { #[fairlane(name = "a", name = 7)] One } },
      &[&twice("name"), NAME],
    ),
    // A misplaced attribute that holds no word.
    routed_row(
      parse_quote! { enum Job { One(#[fairlane] u8) } },
      &[BARE_FIELD],
    ),
    routed_row(
      parse_quote! { enum Job { One(#[fairlane()] u8) } },
      &[BARE_FIELD],
    ),
    routed_row(
      parse_quote! { enum Job<#[fairlane] T> { One(T) } },
      &[BARE_PARAMETER],
    ),
    // The list itself.
    routed_row(parse_quote! { #[fairlane] enum Job { One } }, &[NOT_A_LIST]),
    routed_row(
      parse_quote! { #[fairlane(lane = "A",, crate = "b")] enum Job { One } },
      &[MISSING_WORD],
    ),
    routed_row(
      parse_quote! { #[fairlane("x", lane = "A")] enum Job { One } },
      &[NO_WORD],
    ),
    routed_row(
      parse_quote! { #[fairlane(lane = "A",)] enum Job { One } },
      &[],
    ),
    // A parameter, or the lane word, in the reserved namespace of the derive's names.
    routed_row(
      parse_quote! { enum Job<__fairlane_Lane> { Work(__fairlane_Lane) } },
      &[&reserved("__fairlane_Lane")],
    ),
    routed_row(
      parse_quote! { #[fairlane(lane = "__fairlane_Lane")] enum Job { One } },
      &[&reserved("__fairlane_Lane")],
    ),
    routed_row(
      parse_quote! { #[fairlane(lane(type = "__fairlane_Lane"))] enum Job { One } },
      &[&reserved("__fairlane_Lane")],
    ),
    // The reserved namespace, wherever else a derive declares a name from the input.
    routed_row(
      parse_quote! { enum __fairlane_Job { One } },
      &[&reserved("__fairlane_Job")],
    ),
    routed_row(
      parse_quote! { enum Job { __fairlane_One } },
      &[&reserved("__fairlane_One")],
    ),
    routed_row(
      parse_quote! { enum Job<'__fairlane_a> { One(&'__fairlane_a str) } },
      &[&reserved("__fairlane_a")],
    ),
    routed_row(
      parse_quote! { enum Job<const __fairlane_N: usize> { One([u8; __fairlane_N]) } },
      &[&reserved("__fairlane_N")],
    ),
    // A field's name, raw or not.
    routed_row(
      parse_quote! { enum Job { Work { __fairlane_value: u8 } } },
      &[&reserved("__fairlane_value")],
    ),
    routed_row(
      parse_quote! { enum Job { Work { value: u8, r#__fairlane_x: u8 } } },
      &[&reserved("__fairlane_x")],
    ),
    // The reserved prefix is read only where a derive declares a name from the input. A
    // reserved name elsewhere, in a type or an expression, breaches the contract and is not read.
    routed_row(
      parse_quote! { enum Job<T: __fairlane_Bound> { Work(crate::__fairlane_Type) } },
      &[],
    ),
    routed_row(parse_quote! { enum Job { Work = __fairlane_ONE } }, &[]),
    routed_row(
      parse_quote! { enum Job<T> where T: Into<fn(#[fairlane(first)] u8)> { Work(T) } },
      &[&in_the_generics("fairlane")],
    ),
    // An attribute inside what a derive copies onto its impl, a bound or the where
    // clause, is refused by name. A default is not copied, and in a field's type it stays the
    // caller's own. The copied syntax is read as syn parses it.
    routed_row(
      parse_quote! { enum Job<T: From<fn(#[tag] u8)>> { A(T) } },
      &[&in_the_generics("tag")],
    ),
    routed_row(parse_quote! { enum Job<T = fn(#[tag] u8)> { A(T) } }, &[]),
    routed_row(
      parse_quote! { enum Job<T> where T: From<fn(#[tag] u8)> { A(T) } },
      &[&in_the_generics("tag")],
    ),
    routed_row(parse_quote! { enum Job { A(fn(#[tag] u8)) } }, &[]),
    // A binding's own arguments, of an associated type, an associated const and a
    // constraint, are copied too, and syn's visitor reads them. An expression is copied verbatim
    // and not read, an attribute in a block in an array's length among it.
    routed_row(
      parse_quote! { enum M<X: G<A<fn(#[allow(dead_code)] u8)> = ()>> { V(X) } },
      &[&in_the_generics("allow")],
    ),
    routed_row(
      parse_quote! { enum M<X: G<C<fn(#[tag] u8)> = 1>> { V(X) } },
      &[&in_the_generics("tag")],
    ),
    routed_row(
      parse_quote! { enum M<X: G<A<fn(#[tag] u8)>: Copy>> { V(X) } },
      &[&in_the_generics("tag")],
    ),
    routed_row(
      parse_quote! { enum M<T: From<[u8; { size_of::<fn(#[tag] u8)>() }]>> { V(T) } },
      &[],
    ),
    // A macro's arguments are its own, and an attribute's: a copied attribute is refused by its
    // name alone.
    routed_row(
      parse_quote! { enum Job<T: Into<m!(#[tag] __fairlane_x)>> { A(T) } },
      &[],
    ),
    routed_row(
      parse_quote! { enum Job<T: From<fn(#[allow(__fairlane_probe)] u8)>> { A(T) } },
      &[&in_the_generics("allow")],
    ),
    // A parameter named like the message, which the impl's header names inside the
    // message's generics.
    routed_row(
      parse_quote! { enum Job<Job> { Work(Job) } },
      &[&hides_the_message("Job")],
    ),
    // A parameter named like the lane enum, or like a relative path's first segment, is
    // accepted: the impl reaches the lane enum and fairlane's private module through names bound
    // outside the message's generics.
    routed_row(parse_quote! { enum Job<JobLane> { Work(JobLane) } }, &[]),
    routed_row(
      parse_quote! { #[fairlane(lane = "Tier")] enum Job<Tier> { Work(Tier) } },
      &[],
    ),
    routed_row(
      parse_quote! { #[fairlane(crate = "api")] enum Job<api> { Work(api) } },
      &[],
    ),
    routed_row(
      parse_quote! { #[fairlane(crate = "api::fairlane")] enum Job<api> { Work(api) } },
      &[],
    ),
    routed_row(
      parse_quote! { #[fairlane(crate = "::api")] enum Job<api> { Work(api) } },
      &[],
    ),
    routed_row(
      parse_quote! { #[fairlane(crate = "self::api")] enum Job<api> { Work(api) } },
      &[],
    ),
    routed_row(
      parse_quote! { enum Job<Lane, Routed> { Work(Lane, Routed) } },
      &[],
    ),
    // A const parameter named like the lane enum, by default or by `lane`, which the
    // lane enum would replace where a type argument names it bare; one named otherwise; and a
    // refused `lane`, which leaves no name to check against.
    routed_row(
      parse_quote! { enum Job<const JobLane: usize> { Work([u8; JobLane]) } },
      &[&named_like_the_lane_enum("JobLane")],
    ),
    routed_row(
      parse_quote! { #[fairlane(lane = "Tier")] enum Job<const Tier: usize> { Work([u8; Tier]) } },
      &[&named_like_the_lane_enum("Tier")],
    ),
    routed_row(
      parse_quote! {
        #[fairlane(lane = "Tier")] enum Job<const JobLane: usize> { Work([u8; JobLane]) }
      },
      &[],
    ),
    routed_row(
      parse_quote! { #[fairlane(lane = 7)] enum Job<const JobLane: usize> { Work([u8; JobLane]) } },
      &[SHORT],
    ),
    // The helper attribute and its words, each written raw, read as their words.
    routed_row(
      parse_quote! { #[r#fairlane(first, second)] enum Job { One } },
      &[&on_the_enum("first"), &on_the_enum("second")],
    ),
    routed_row(
      parse_quote! { #[fairlane(r#lane = 7)] enum Job { One } },
      &[SHORT],
    ),
    routed_row(
      parse_quote! { #[fairlane(lane(r#type = 7))] enum Job { One } },
      &[LONG],
    ),
    // A word's path ends where no identifier follows `::`, so a suffix after it is
    // refused by the word's own name.
    routed_row(
      parse_quote! { enum Job { #[fairlane(express::<u8>)] One } },
      &[NO_VALUE],
    ),
    routed_row(
      parse_quote! { #[fairlane(crate::<u8> = "a")] enum Job { One } },
      &[CRATE],
    ),
    // A refused path keeps its leading `::`, so `::express` is not called `express`.
    routed_row(
      parse_quote! { enum Job { #[fairlane(::express)] One } },
      &[&on_a_variant("::express")],
    ),
    routed_row(
      parse_quote! { enum Job { #[r#fairlane(r#express = 1, r#name = 7)] One } },
      &[NO_VALUE, NAME],
    ),
    routed_row(
      parse_quote! { enum Job { One(#[r#fairlane(first)] u8) } },
      &[&on_a_field("first")],
    ),
    lane_row(
      parse_quote! { #[r#fairlane(r#lane = "X")] enum Urgency { One } },
      &[&on_the_lanes("lane")],
    ),
    // The lane derive reads with the same reader.
    lane_row(
      parse_quote! { #[fairlane(first, second)] enum Urgency { One } },
      &[&on_the_lanes("first"), &on_the_lanes("second")],
    ),
    lane_row(
      parse_quote! { enum Urgency { #[fairlane(first, express = 1, second)] One } },
      &[&on_a_variant("first"), NO_VALUE, &on_a_variant("second")],
    ),
    lane_row(
      parse_quote! { #[fairlane(lane = "X")] enum Urgency { One } },
      &[&on_the_lanes("lane")],
    ),
    // The lane derive reads a parameter's and a field's words beside its refusal of
    // parameters and of fields, each word by its name, and a parameter's name.
    lane_row(
      parse_quote! { enum Urgency<#[fairlane(first)] T> { One(#[fairlane(second)] T) } },
      &[
        LANE_GENERICS,
        &on_a_parameter("first"),
        UNIT_VARIANT,
        &on_a_field("second"),
      ],
    ),
    lane_row(
      parse_quote! { enum Urgency<#[fairlane(a)] 'x, #[fairlane(b)] const N: usize> { One } },
      &[LANE_GENERICS, &on_a_parameter("a"), &on_a_parameter("b")],
    ),
    lane_row(
      parse_quote! { enum Urgency<#[fairlane] T> { One } },
      &[LANE_GENERICS, BARE_PARAMETER],
    ),
    lane_row(
      parse_quote! { enum Urgency { One { #[fairlane(express)] count: u8 } } },
      &[UNIT_VARIANT, &on_a_field("express")],
    ),
    lane_row(
      parse_quote! { enum Urgency<__fairlane_T> { One } },
      &[LANE_GENERICS, &reserved("__fairlane_T")],
    ),
    lane_row(
      parse_quote! { enum Urgency { One { __fairlane_value: u8 } } },
      &[UNIT_VARIANT, &reserved("__fairlane_value")],
    ),
    lane_row(
      parse_quote! { enum Urgency where u8: From<fn(#[tag] u8)> { One } },
      &[&in_the_generics("tag")],
    ),
    lane_row(
      parse_quote! { #[fairlane(crate = 7, crate = "a")] enum Urgency { One } },
      &[CRATE, &twice("crate")],
    ),
    lane_row(
      parse_quote! { #[fairlane(crate = "api::<u8>")] enum Urgency { One } },
      &[CRATE],
    ),
    lane_row(
      parse_quote! { #[fairlane(crate = "api::crate")] enum Urgency { One } },
      &[&misplaced_keyword("crate")],
    ),
    lane_row(
      parse_quote! { #[fairlane(crate = "try")] enum Urgency { One } },
      &[&raw_segment("try")],
    ),
    lane_row(
      parse_quote! { enum __fairlane_Urgency { One } },
      &[&reserved("__fairlane_Urgency")],
    ),
    lane_row(
      parse_quote! { enum Urgency { __fairlane_One } },
      &[&reserved("__fairlane_One")],
    ),
    // `lane(type = "…", derive(…))`: order free, trailing comma allowed, duplicate user derive
    // left to rustc; missing `type`, `derive` twice, empty list, non-list, non-path, and the six
    // already-present derives plus `Lane` (by last segment) are refused.
    routed_row(
      parse_quote! { #[fairlane(lane(type = "Prio", derive(PartialOrd, Ord)))] enum Job { One } },
      &[],
    ),
    routed_row(
      parse_quote! { #[fairlane(lane(derive(PartialOrd, ::core::cmp::Ord,), type = "Prio"))] enum Job { One } },
      &[],
    ),
    routed_row(
      parse_quote! { #[fairlane(lane(type = "Prio", derive(Ord, Ord)))] enum Job { One } },
      &[],
    ),
    routed_row(
      parse_quote! { #[fairlane(lane(derive(PartialOrd, Ord)))] enum Job { One } },
      &[LANE_LIST],
    ),
    routed_row(
      parse_quote! { #[fairlane(lane(type = "Prio", derive(PartialOrd), derive(Ord)))] enum Job { One } },
      &[&twice("derive")],
    ),
    routed_row(
      parse_quote! { #[fairlane(lane(type = "Prio", derive()))] enum Job { One } },
      &[EMPTY_DERIVES],
    ),
    routed_row(
      parse_quote! { #[fairlane(lane(type = "Prio", derive))] enum Job { One } },
      &[DERIVE_LIST],
    ),
    routed_row(
      parse_quote! { #[fairlane(lane(type = "Prio", derive = "Ord"))] enum Job { One } },
      &[DERIVE_LIST],
    ),
    routed_row(
      parse_quote! { #[fairlane(lane(type = "Prio", derive::<u8>))] enum Job { One } },
      &[DERIVE_LIST],
    ),
    routed_row(
      parse_quote! { #[fairlane(lane(type = "Prio", derive(7, "Ord", Ord<u8>)))] enum Job { One } },
      &[DERIVE_PATH, DERIVE_PATH, DERIVE_PATH],
    ),
    routed_row(
      parse_quote! {
        #[fairlane(lane(type = "Prio", derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Lane)))]
        enum Job { One }
      },
      &[
        &already_on_lane("Clone"),
        &already_on_lane("Copy"),
        &already_on_lane("PartialEq"),
        &already_on_lane("Eq"),
        &already_on_lane("Hash"),
        &already_on_lane("Debug"),
        &already_on_lane("Lane"),
      ],
    ),
    routed_row(
      parse_quote! {
        #[fairlane(lane(type = "Prio", derive(::core::fmt::Debug, fairlane::Lane)))]
        enum Job { One }
      },
      &[&already_on_lane("Debug"), &already_on_lane("Lane")],
    ),
    // Relative `crate = "…"` beginning with the derived enum's own name is refused in both derives.
    routed_row(
      parse_quote! { #[fairlane(crate = "Job::fairlane")] enum Job { One } },
      &[&crate_like_the_message("Job::fairlane", "Job")],
    ),
    routed_row(
      parse_quote! { #[fairlane(crate = "::Job::fairlane")] enum Job { One } },
      &[],
    ),
    routed_row(
      parse_quote! { #[fairlane(lane = "Job", crate = "Job::fairlane")] enum Job { One } },
      &[
        "`lane` names the lane enum, which cannot take the message's own name `Job`",
        &crate_like_the_message("Job::fairlane", "Job"),
      ],
    ),
    lane_row(
      parse_quote! { #[fairlane(crate = "Urgency::fairlane")] enum Urgency { One } },
      &[&crate_like_the_enum("Urgency::fairlane", "Urgency")],
    ),
    lane_row(
      parse_quote! { #[fairlane(crate = "::Urgency::fairlane")] enum Urgency { One } },
      &[],
    ),
  ];
  for (derive, input, expected) in rows {
    let mut expected = expected;
    expected.sort();
    assert_eq!(
      refusal_set(derive, &input),
      expected,
      "{}",
      quote::ToTokens::to_token_stream(&input)
    );
  }
}

#[test]
fn lane_derive_appends_extra_derives_to_the_lane_enum() {
  let out = routed_expansion(parse_quote! {
    #[fairlane(lane(derive(PartialOrd, ::core::cmp::Ord,), type = "Prio"))]
    enum Job {
      One(u8),
      Two,
    }
  });
  assert!(
    out.contains(":: core :: fmt :: Debug , PartialOrd , :: core :: cmp :: Ord"),
    "{out}"
  );
  assert!(out.contains("enum Prio"), "{out}");
}
