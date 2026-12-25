//! Command-line parsing, table printing and JSON output for `solo`.

use std::fmt::Write as _;

use crate::workloads::{Family, Workload};

/// One workload's pair of readings, in whatever unit the stage measures.
pub struct Reading {
  pub name: &'static str,
  pub family: Family,
  pub lo_size: usize,
  pub hi_size: usize,
  pub lo: f64,
  pub hi: f64,
}

impl Reading {
  /// `hi / lo`, the per-doubling ratio. A zero `lo` has no ratio.
  pub fn ratio(&self) -> Option<f64> {
    (self.lo > 0.0).then_some(self.hi / self.lo)
  }
}

/// One of a workload's two declared sizes.
#[derive(Clone, Copy)]
pub enum Size {
  Lo,
  Hi,
}

impl Size {
  pub fn as_str(self) -> &'static str {
    match self {
      Self::Lo => "lo",
      Self::Hi => "hi",
    }
  }

  pub fn of(self, workload: &Workload) -> usize {
    match self {
      Self::Lo => workload.lo,
      Self::Hi => workload.hi,
    }
  }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
  Alloc,
  Wall,
}

/// What one invocation of `solo` was asked to do.
pub enum Request {
  /// `--list`: print `<name> <family> <lo> <hi>` for each workload.
  List,
  /// `--test`: run each workload once at `lo`, timing nothing, for `bench (smoke)`.
  Test,
  /// `--only <name> --size lo|hi --iterations <n>`: run one workload's region `n` times untimed.
  Count {
    workload: &'static Workload,
    size: Size,
    iterations: u64,
  },
  /// `--mode alloc`: read allocation events and bytes asked for per iteration.
  Alloc {
    events_json: Option<String>,
    bytes_json: Option<String>,
  },
  /// `--mode wall` (or default `cargo bench --bench solo`): read single-thread wall clock.
  Wall { json: Option<String>, rounds: usize },
}

/// Parses `solo`'s arguments and refuses any unknown or conflicting flag.
pub fn request(args: &[String], workloads: &'static [Workload]) -> Request {
  let mut list = false;
  let mut test = false;
  let mut mode = None;
  let mut json = None;
  let mut events_json = None;
  let mut bytes_json = None;
  let mut rounds = None;
  let mut only = None;
  let mut size = None;
  let mut iterations = None;

  let mut index = 0;
  while index < args.len() {
    let flag = args[index].as_str();
    match flag {
      "--bench" | "--nocapture" => {}
      "--list" => list = true,
      "--test" => test = true,
      "--mode" => {
        mode = Some(match value(args, &mut index, flag) {
          "alloc" => Mode::Alloc,
          "wall" => Mode::Wall,
          other => panic!("--mode takes `alloc` or `wall`, not `{other}`"),
        });
      }
      "--json" => json = Some(value(args, &mut index, flag).to_owned()),
      "--events-json" => events_json = Some(value(args, &mut index, flag).to_owned()),
      "--bytes-json" => bytes_json = Some(value(args, &mut index, flag).to_owned()),
      "--rounds" => {
        rounds = Some(
          value(args, &mut index, flag)
            .parse::<usize>()
            .ok()
            .filter(|&r| r > 0)
            .unwrap_or_else(|| panic!("--rounds needs a positive integer")),
        );
      }
      "--only" => only = Some(value(args, &mut index, flag)),
      "--size" => {
        size = Some(match value(args, &mut index, flag) {
          "lo" => Size::Lo,
          "hi" => Size::Hi,
          other => panic!("--size takes `lo` or `hi`, not `{other}`"),
        });
      }
      "--iterations" => {
        iterations = Some(
          value(args, &mut index, flag)
            .parse::<u64>()
            .ok()
            .filter(|&n| n > 0)
            .unwrap_or_else(|| panic!("--iterations needs a positive integer")),
        );
      }
      other => panic!("unrecognised argument: {other}"),
    }
    index += 1;
  }

  let has_measure_flags = mode.is_some()
    || json.is_some()
    || events_json.is_some()
    || bytes_json.is_some()
    || rounds.is_some();
  let has_count_flags = only.is_some() || size.is_some() || iterations.is_some();

  if list {
    assert!(
      !test && !has_measure_flags && !has_count_flags,
      "--list takes no other mode argument"
    );
    return Request::List;
  }

  if test {
    assert!(
      !has_measure_flags && !has_count_flags,
      "--test takes no other mode argument"
    );
    return Request::Test;
  }

  if let Some(name) = only {
    assert!(
      !has_measure_flags,
      "--only belongs to count mode and cannot be combined with measuring flags"
    );
    let workload = workloads
      .iter()
      .find(|workload| workload.name == name)
      .unwrap_or_else(|| panic!("--only: no workload is named `{name}`; --list names them"));
    return Request::Count {
      workload,
      size: size.unwrap_or_else(|| panic!("--only needs --size lo|hi")),
      iterations: iterations.unwrap_or_else(|| panic!("--only needs --iterations <n>")),
    };
  }

  assert!(
    !has_count_flags,
    "--size and --iterations require --only <name>"
  );

  match mode.unwrap_or(Mode::Wall) {
    Mode::Alloc => {
      assert!(
        json.is_none() && rounds.is_none(),
        "--mode alloc uses --events-json and --bytes-json, not --json or --rounds"
      );
      Request::Alloc {
        events_json,
        bytes_json,
      }
    }
    Mode::Wall => {
      assert!(
        events_json.is_none() && bytes_json.is_none(),
        "--events-json and --bytes-json require --mode alloc"
      );
      Request::Wall {
        json,
        rounds: rounds.unwrap_or(5),
      }
    }
  }
}

fn value<'a>(args: &'a [String], index: &mut usize, flag: &str) -> &'a str {
  *index += 1;
  match args.get(*index) {
    Some(val) => val.as_str(),
    None => panic!("{flag} needs a value"),
  }
}

/// Asserts that `workload.hi == 2 * workload.lo`, so `hi / lo` is a per-doubling ratio.
pub fn assert_doubling(workload: &Workload) {
  assert_eq!(
    workload.hi,
    workload.lo * 2,
    "`{}` declares sizes ({}, {}) that are not a doubling",
    workload.name,
    workload.lo,
    workload.hi
  );
}

/// Prints every workload for `--list`: `<name> <family> <lo> <hi>`.
pub fn list(workloads: &[Workload]) {
  for workload in workloads {
    assert_doubling(workload);
    println!(
      "{} {} {} {}",
      workload.name,
      workload.family.as_str(),
      workload.lo,
      workload.hi
    );
  }
}

/// Hand-writes the readings as JSON for `ci/perf/compare.py`, pulling in no serialization crate.
pub fn emit_json(instrument: &str, unit: &str, rounds: usize, readings: &[Reading]) -> String {
  let mut out = String::with_capacity(readings.len() * 160 + 128);
  let _ = writeln!(
    out,
    "{{\n  \"instrument\": \"{instrument}\",\n  \"unit\": \"{unit}\",\n  \"rounds\": {rounds},\n  \"workloads\": {{"
  );
  for (index, reading) in readings.iter().enumerate() {
    let comma = if index + 1 == readings.len() { "" } else { "," };
    let _ = writeln!(
      out,
      "    \"{name}\": {{ \"family\": \"{family}\", \"lo_size\": {lo_size}, \"hi_size\": {hi_size}, \"lo\": {lo:.6}, \"hi\": {hi:.6} }}{comma}",
      name = reading.name,
      family = reading.family.as_str(),
      lo_size = reading.lo_size,
      hi_size = reading.hi_size,
      lo = reading.lo,
      hi = reading.hi,
    );
  }
  out.push_str("  }\n}\n");
  out
}

/// Prints readings as a human-readable table for local inspection and CI logs.
pub fn print_table(title: &str, unit: &str, readings: &[Reading]) {
  let width = readings
    .iter()
    .map(|r| r.name.len())
    .max()
    .unwrap_or(8)
    .max(title.len());
  println!(
    "\n{:<width$}  {:>10}  {:>18}  {:>18}  {:>7}",
    title,
    "family",
    format!("lo ({unit})"),
    format!("hi ({unit})"),
    "hi/lo",
    width = width
  );
  println!("{}", "-".repeat(width + 61));
  for reading in readings {
    let ratio = match reading.ratio() {
      Some(val) => format!("{val:.3}"),
      None => "-".to_owned(),
    };
    println!(
      "{:<width$}  {:>10}  {:>18.2}  {:>18.2}  {:>7}",
      reading.name,
      reading.family.as_str(),
      reading.lo,
      reading.hi,
      ratio,
      width = width
    );
  }
  println!();
}
