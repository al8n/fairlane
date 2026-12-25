//! Configuration documents for [`Options`] over a derived three-lane vocabulary in JSON, TOML and
//! YAML: round-trip with `express` set and unset, and every grammar refusal in each format.

use std::num::NonZeroUsize;

use fairlane::{Lane, LaneOptions, Options};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Lane)]
enum Tier {
  #[fairlane(express)]
  Wake,
  Interactive,
  Batch,
}

fn cap(n: usize) -> NonZeroUsize {
  NonZeroUsize::new(n).unwrap()
}

fn sample_options() -> Options<Tier> {
  Options::from_fn(|lane| match lane {
    Tier::Wake => LaneOptions::new(cap(4)),
    Tier::Interactive => LaneOptions::new(cap(64)).with_express(true),
    Tier::Batch => LaneOptions::new(cap(1024)).with_express(false),
  })
}

#[test]
fn json_round_trips_options() {
  let options = sample_options();
  let written = serde_json::to_string(&options).unwrap();
  assert_eq!(
    serde_json::from_str::<Options<Tier>>(&written).unwrap(),
    options
  );
}

#[test]
fn json_refuses_malformed_documents() {
  let unknown_lane = serde_json::from_str::<Options<Tier>>(
    r#"{"wake":{"capacity":4},"interactive":{"capacity":64},"batch":{"capacity":1024},"urgent":{"capacity":1}}"#,
  )
  .unwrap_err();
  assert!(
    unknown_lane
      .to_string()
      .contains("unknown lane `urgent`, expected one of `wake`, `interactive`, `batch`"),
    "{unknown_lane}"
  );

  let missing_lane = serde_json::from_str::<Options<Tier>>(
    r#"{"wake":{"capacity":4},"interactive":{"capacity":64}}"#,
  )
  .unwrap_err();
  assert!(
    missing_lane.to_string().contains("missing field `batch`"),
    "{missing_lane}"
  );

  let duplicate_lane = serde_json::from_str::<Options<Tier>>(
    r#"{"wake":{"capacity":4},"interactive":{"capacity":64},"batch":{"capacity":1024},"batch":{"capacity":2}}"#,
  )
  .unwrap_err();
  assert!(
    duplicate_lane
      .to_string()
      .contains("duplicate lane `batch`"),
    "{duplicate_lane}"
  );

  let unknown_field = serde_json::from_str::<Options<Tier>>(
    r#"{"wake":{"capacity":4,"priority":1},"interactive":{"capacity":64},"batch":{"capacity":1024}}"#,
  )
  .unwrap_err();
  assert!(
    unknown_field
      .to_string()
      .contains("unknown field `priority`, expected `capacity` or `express`"),
    "{unknown_field}"
  );

  let sequence = serde_json::from_str::<Options<Tier>>(
    r#"{"wake":[4,true],"interactive":{"capacity":64},"batch":{"capacity":1024}}"#,
  )
  .unwrap_err();
  assert!(
    sequence
      .to_string()
      .contains("a lane's options: `capacity`, and optionally `express`"),
    "{sequence}"
  );

  let null_express = serde_json::from_str::<Options<Tier>>(
    r#"{"wake":{"capacity":4,"express":null},"interactive":{"capacity":64},"batch":{"capacity":1024}}"#,
  )
  .unwrap_err();
  assert!(
    null_express
      .to_string()
      .contains("`express` as `true` or `false`; leave it out to keep the lane's own declaration"),
    "{null_express}"
  );
}

#[test]
fn toml_round_trips_options() {
  let options = sample_options();
  let written = toml::to_string(&options).unwrap();
  assert_eq!(toml::from_str::<Options<Tier>>(&written).unwrap(), options);
}

#[test]
fn toml_refuses_malformed_documents() {
  let unknown_lane = toml::from_str::<Options<Tier>>(
    r#"
[wake]
capacity = 4

[interactive]
capacity = 64

[batch]
capacity = 1024

[urgent]
capacity = 1
"#,
  )
  .unwrap_err();
  assert!(
    unknown_lane.to_string().contains("urgent"),
    "{unknown_lane}"
  );

  let missing_lane = toml::from_str::<Options<Tier>>(
    r#"
[wake]
capacity = 4

[interactive]
capacity = 64
"#,
  )
  .unwrap_err();
  assert!(missing_lane.to_string().contains("batch"), "{missing_lane}");

  let duplicate_lane = toml::from_str::<Options<Tier>>(
    r#"
[wake]
capacity = 4

[interactive]
capacity = 64

[batch]
capacity = 1024

[batch]
capacity = 2
"#,
  )
  .unwrap_err();
  assert!(
    duplicate_lane.to_string().contains("batch"),
    "{duplicate_lane}"
  );

  let unknown_field = toml::from_str::<Options<Tier>>(
    r#"
[wake]
capacity = 4
priority = 1

[interactive]
capacity = 64

[batch]
capacity = 1024
"#,
  )
  .unwrap_err();
  assert!(
    unknown_field.to_string().contains("priority"),
    "{unknown_field}"
  );

  let sequence = toml::from_str::<Options<Tier>>(
    r#"
wake = [8, true]

[interactive]
capacity = 64

[batch]
capacity = 1024
"#,
  )
  .unwrap_err();
  assert!(
    sequence.to_string().contains("a lane's options"),
    "{sequence}"
  );

  // TOML's array deserializer does not check that a visitor consumed every element, so a trailing
  // element is caught only because `LaneOptions` refuses sequences in human-readable formats.
  let long_sequence = toml::from_str::<Options<Tier>>(
    r#"
wake = [8, true, "x", 64]

[interactive]
capacity = 64

[batch]
capacity = 1024
"#,
  )
  .unwrap_err();
  assert!(
    long_sequence.to_string().contains("a lane's options"),
    "{long_sequence}"
  );
}

#[test]
fn yaml_round_trips_options() {
  let options = sample_options();
  let written = serde_saphyr::to_string(&options).unwrap();
  assert_eq!(
    serde_saphyr::from_str::<Options<Tier>>(&written).unwrap(),
    options
  );
}

#[test]
fn yaml_refuses_malformed_documents() {
  let unknown_lane = serde_saphyr::from_str::<Options<Tier>>(
    r#"
wake:
  capacity: 4
interactive:
  capacity: 64
batch:
  capacity: 1024
urgent:
  capacity: 1
"#,
  )
  .unwrap_err();
  assert!(
    unknown_lane.to_string().contains("urgent"),
    "{unknown_lane}"
  );

  let missing_lane = serde_saphyr::from_str::<Options<Tier>>(
    r#"
wake:
  capacity: 4
interactive:
  capacity: 64
"#,
  )
  .unwrap_err();
  assert!(missing_lane.to_string().contains("batch"), "{missing_lane}");

  let duplicate_lane = serde_saphyr::from_str::<Options<Tier>>(
    r#"
wake:
  capacity: 4
interactive:
  capacity: 64
batch:
  capacity: 1024
batch:
  capacity: 2
"#,
  )
  .unwrap_err();
  assert!(
    duplicate_lane.to_string().contains("batch"),
    "{duplicate_lane}"
  );

  let unknown_field = serde_saphyr::from_str::<Options<Tier>>(
    r#"
wake:
  capacity: 4
  priority: 1
interactive:
  capacity: 64
batch:
  capacity: 1024
"#,
  )
  .unwrap_err();
  assert!(
    unknown_field.to_string().contains("priority"),
    "{unknown_field}"
  );

  let sequence = serde_saphyr::from_str::<Options<Tier>>(
    r#"
wake: [8, true]
interactive:
  capacity: 64
batch:
  capacity: 1024
"#,
  )
  .unwrap_err();
  assert!(sequence.to_string().contains("wake"), "{sequence}");

  let null_express = serde_saphyr::from_str::<Options<Tier>>(
    r#"
wake:
  capacity: 4
  express: null
interactive:
  capacity: 64
batch:
  capacity: 1024
"#,
  )
  .unwrap_err();
  assert!(
    null_express.to_string().contains("express"),
    "{null_express}"
  );
}
