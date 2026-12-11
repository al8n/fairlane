#!/usr/bin/env bash
#
# Fairlane's performance comparison runner: allocations, single-thread wall clock, instruction
# counts and concurrent throughput against a base revision in one run.
#
# ── ONE RUN, TWO TREES, NO COMMITTED BASELINE ───────────────────────────────────────────────
#
# Both sides are built and measured here, in one invocation, on one runner, with one toolchain.
# Nothing is compared against a committed baseline file: a rustc update, an allocator layout shift
# or a dependency release moves numbers across runs even when fairlane's own code is untouched.
# Building and measuring both trees inside one run cancels toolchain and runner drift, and starting
# both dependency resolutions from one lock isolates dependency changes to those the two revisions'
# manifests ask for.
#
# ── WHAT EACH SIDE IS, AND WHY `fairlane-bench` IS LAID OVER WHOLE ──────────────────────────
#
# The HEAD side is `HEAD`'s tree. The BASE side is the base revision's own tree — its root
# workspace manifest, `fairlane/` and `fairlane-derive/` manifests and sources — with the head's
# `fairlane-bench` member laid over it in full (manifest, `solo` and the four criterion benches).
#
# That departs from `smear`, which lays over only bench source files because its benches live inside
# the library crate itself. Here `fairlane-bench` is an unpublished workspace member of its own, and
# neither `fairlane` nor `fairlane-derive` depends on it (`ci/perf/sides.py instrument` checks that
# on every run, and verifies that no bench source reaches outside `fairlane-bench/` at compile
# time). So the base library still resolves its own features and dependencies under its own
# manifests, while any base revision whose library API compiles the head's benches can be measured,
# revisions from before `solo` existed included. Every file laid over `fairlane-bench/` is logged
# alongside whether the base's copy was added, identical, replaced or removed.
#
# WHEN IT DECLINES. The run measures nothing, exits 1, and states in its outcome line that the two
# revisions are not comparable when:
#   * the base workspace does not declare the standalone `fairlane-bench` member at the same path;
#   * the two trees declare a build-profile key that the pinned environment variables cannot reach;
#   * the base side fails to compile against the laid-over `fairlane-bench` (for example, when the
#     head's benches call a public API that the base library did not yet have); or
#   * cargo treats any workspace package or requested bench target as fresh from cache instead of
#     compiling the extracted sources (`sides.py compiled`).
#
# ── STAGES AND THRESHOLDS ───────────────────────────────────────────────────────────────────
#
#   * `alloc`:      `solo --mode alloc`, reading allocation events per iteration (`alloc-events`)
#                   and bytes asked for per iteration (`alloc-bytes`) over 16 iterations after one
#                   unmeasured warm-up iteration, each in its own table. Threshold +1%, per-doubling
#                   ratio tolerance +0.15; 0 -> 0 is ok, 0 -> >0 fails with no ratio read.
#   * `wall`:       `solo --mode wall`, interleaved across `PERF_ROUNDS` invocations. Threshold
#                   +12%, ratio tolerance +0.40, advisory.
#   * `icount`:     `solo` count mode under callgrind (`ci/perf/icount.py`), `(Ir(3n) - Ir(n)) / 2n`
#                   with repeat-at-n determinism and half-baseline spread bounds. Threshold +1%,
#                   ratio tolerance +0.15.
#   * `concurrent`: the four criterion benches (`throughput`, `lanes`, `latency`, `broadcast`),
#                   interleaved one criterion group at a time across `PERF_CONCURRENT_ROUNDS`
#                   rounds (`ci/perf/criterion_ab.py`), advisory only, with competitor reference
#                   floors and head-against-reference tables.
#
# No commit trailer is read. While every perf job is advisory, an accepted trade is stated in the
# pull request body.
#
# ── USAGE ───────────────────────────────────────────────────────────────────────────────────
#
#     ci/perf/run.sh <base-ref>         # compare HEAD against its merge-base with <base-ref>
#     ci/perf/run.sh --against <rev>    # compare HEAD against <rev> itself, not a merge-base
#     ci/perf/run.sh --self             # compare HEAD against itself (calibration & determinism)
#
# Environment: PERF_ALLOC_THRESHOLD, PERF_ALLOC_RATIO, PERF_WALL_THRESHOLD, PERF_WALL_RATIO,
# PERF_ICOUNT_THRESHOLD, PERF_ICOUNT_RATIO, PERF_ICOUNT_SPREAD, PERF_ICOUNT_N,
# PERF_ICOUNT_TIMEOUT, PERF_ICOUNT_JOBS, PERF_ICOUNT_DATA, PERF_CONCURRENT_ROUNDS,
# PERF_CONCURRENT_SAMPLE_SIZE, PERF_CONCURRENT_WARM_UP, PERF_CONCURRENT_MEASUREMENT,
# PERF_CONCURRENT_GROUP_TIMEOUT, PERF_RUNNER_IMAGE, PERF_ROUNDS, PERF_INNER_ROUNDS, PERF_WORK,
# PERF_ONLY, PERF_LOCK.

set -euo pipefail

: "${PERF_ALLOC_THRESHOLD:=1.0}"
: "${PERF_ALLOC_RATIO:=0.15}"

: "${PERF_WALL_THRESHOLD:=12.0}"
: "${PERF_WALL_RATIO:=0.40}"

: "${PERF_ICOUNT_THRESHOLD:=1.0}"
: "${PERF_ICOUNT_RATIO:=0.15}"
: "${PERF_ICOUNT_SPREAD:=0.25}"
: "${PERF_ICOUNT_N:=10}"
: "${PERF_ICOUNT_TIMEOUT:=600}"
: "${PERF_ICOUNT_JOBS:=}"
: "${PERF_ICOUNT_DATA:=yes}"

: "${PERF_ROUNDS:=4}"
: "${PERF_INNER_ROUNDS:=5}"

: "${PERF_CONCURRENT_ROUNDS:=4}"
: "${PERF_CONCURRENT_SAMPLE_SIZE:=10}"
: "${PERF_CONCURRENT_WARM_UP:=1}"
: "${PERF_CONCURRENT_MEASUREMENT:=1}"
: "${PERF_CONCURRENT_GROUP_TIMEOUT:=300}"

: "${PERF_WORK:=${RUNNER_TEMP:-/tmp}/fairlane-perf}"
: "${PERF_ONLY:=alloc,wall}"

perf_package=fairlane-bench
criterion_targets=(throughput lanes latency broadcast)

# Pinned to match `main`'s `[profile.bench]` across every stage and both sides.
profile_pin=(
  opt-level=3
  codegen-units=1
  lto=thin
  debug=false
  debug-assertions=false
  overflow-checks=false
  incremental=false
)

perf_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo="$(git rev-parse --show-toplevel)"
cd "$repo"

pin_env=(CARGO_INCREMENTAL=0)
pin_keys=()
for setting in "${profile_pin[@]}"; do
  key="${setting%%=*}"
  pin_keys+=("$key")
  key="${key//-/_}"
  pin_env+=("CARGO_PROFILE_BENCH_$(printf '%s' "$key" | tr '[:lower:]' '[:upper:]')=${setting#*=}")
done

outcome="NOT MEASURED: the run stopped before it compared anything; the log above says where"

headline() {
  local code=$?
  echo
  if [ "$code" -eq 0 ]; then
    echo "perf: $outcome"
  else
    echo "::error::perf: $outcome"
  fi
  if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
    {
      printf '**perf: %s**\n\n' "$outcome"
      if [ -s "$PERF_WORK/summary.md" ]; then
        cat "$PERF_WORK/summary.md"
      fi
    } >> "$GITHUB_STEP_SUMMARY"
  fi
}

not_comparable() {
  outcome="NOT MEASURED: the two revisions are not comparable by this instrument: $1"
  exit 1
}

stop() {
  outcome="NOT MEASURED: $1"
  exit 1
}

materialise() {
  local head_sha="$1" base_sha="$2" side file note status=0

  rm -rf "$PERF_WORK/head" "$PERF_WORK/base"
  mkdir -p "$PERF_WORK/head" "$PERF_WORK/base"

  # `tar -m` stamps extracted files with current wall time so cached dependency artifacts cannot
  # make cargo treat either side's workspace members as fresh.
  git archive "$head_sha" | tar -x -m -C "$PERF_WORK/head"
  git archive "$base_sha" | tar -x -m -C "$PERF_WORK/base"

  for side in head base; do
    if ! ( cd "$PERF_WORK/$side" && cargo metadata --no-deps --format-version 1 ) \
      > "$PERF_WORK/$side.metadata.json"; then
      if [ "$side" = base ]; then
        not_comparable "cargo cannot read the base revision's manifests"
      fi
      stop "cargo cannot read the head's manifests"
    fi
  done

  python3 -I "$perf_dir/sides.py" instrument \
    "$PERF_WORK/head" "$PERF_WORK/head.metadata.json" \
    "$PERF_WORK/base" "$PERF_WORK/base.metadata.json" \
    "$perf_package" "${perf_targets[@]}" > "$PERF_WORK/instrument.txt" || status=$?
  if [ "$status" -ne 0 ]; then
    cat "$PERF_WORK/instrument.txt"
    if [ "$status" -eq 3 ]; then
      not_comparable "the base workspace does not hold an isolated $perf_package member"
    fi
    stop "the instrument's files could not be verified in the head's $perf_package member"
  fi

  echo "perf: the base side is the base revision's own tree, with $perf_package laid over from the head:"
  # Note any files present in the base's `fairlane-bench/` that the head removed, then remove them.
  if [ -d "$PERF_WORK/base/$perf_package" ]; then
    while IFS= read -r base_file; do
      rel="${base_file#"$PERF_WORK/base/"}"
      if [ ! -e "$PERF_WORK/head/$rel" ]; then
        rm -f "$base_file"
        echo "perf:   removed    $rel"
      fi
    done < <(find "$PERF_WORK/base/$perf_package" -type f | LC_ALL=C sort)
  fi

  while IFS= read -r file; do
    if [ ! -e "$PERF_WORK/base/$file" ]; then
      note="added    "
    elif cmp -s "$PERF_WORK/head/$file" "$PERF_WORK/base/$file"; then
      note="identical"
    else
      note="replaced "
    fi
    mkdir -p "$PERF_WORK/base/$(dirname "$file")"
    cp "$PERF_WORK/head/$file" "$PERF_WORK/base/$file"
    echo "perf:   $note  $file"
  done < "$PERF_WORK/instrument.txt"

  status=0
  python3 -I "$perf_dir/sides.py" profile "$PERF_WORK/base" "$PERF_WORK/head" "${pin_keys[@]}" \
    || status=$?
  if [ "$status" -eq 3 ]; then
    not_comparable "the two trees declare a build-profile setting the pin cannot override"
  elif [ "$status" -ne 0 ]; then
    stop "the two trees' profile declarations could not be read"
  fi
}

resolve_locks() {
  local host
  host="$(rustc -vV | sed -n 's/^host: //p')"
  if [ -n "${PERF_LOCK:-}" ] && [ -r "${PERF_LOCK}" ]; then
    echo "perf: using the caller's lock: $PERF_LOCK"
    cp "$PERF_LOCK" "$PERF_WORK/head/Cargo.lock"
  elif [ -r "$repo/Cargo.lock" ]; then
    echo "perf: using the working tree's already-resolved Cargo.lock"
    cp "$repo/Cargo.lock" "$PERF_WORK/head/Cargo.lock"
  else
    echo "perf: no lock to start from; resolving one"
    ( cd "$PERF_WORK/head" && cargo generate-lockfile --quiet ) \
      || stop "no lock could be resolved for the head's manifests"
  fi
  ( cd "$PERF_WORK/head" \
    && cargo metadata --format-version 1 --filter-platform "$host" > /dev/null ) \
    || stop "the head's dependencies could not be resolved"
  cp "$PERF_WORK/head/Cargo.lock" "$PERF_WORK/base/Cargo.lock"
  ( cd "$PERF_WORK/base" \
    && cargo metadata --format-version 1 --filter-platform "$host" > /dev/null ) \
    || stop "the base's dependencies could not be resolved from the head's lock"
  python3 -I "$perf_dir/sides.py" lock "$PERF_WORK/base/Cargo.lock" "$PERF_WORK/head/Cargo.lock"
}

build_side() {
  local dir="$PERF_WORK/$1"
  ( cd "$dir" \
    && env CARGO_TARGET_DIR="$PERF_WORK/target-$1" \
       RUSTFLAGS="${RUSTFLAGS:-} --remap-path-prefix=$dir=/fairlane" \
       "${pin_env[@]}" \
       cargo build --locked -p "$perf_package" "${bench_args[@]}" \
         --profile bench --message-format=json-render-diagnostics \
         > "$PERF_WORK/$1.build.json" )
}

compiled() {
  local status=0
  python3 -I "$perf_dir/sides.py" compiled "$1" "$PERF_WORK/$1" "$PERF_WORK/$1.build.json" \
    "${perf_targets[@]}" || status=$?
  if [ "$status" -eq 3 ]; then
    stop "the $1 side did not compile its own packages, so nothing was measured"
  elif [ "$status" -ne 0 ]; then
    stop "the $1 side's build messages could not be read"
  fi
}

resolve_against() {
  case "$1" in
    '' | -* | *[!A-Za-z0-9._/@^~{}+-]*)
      stop "--against takes a revision (hash, tag or branch), and this is not spelled like one"
      ;;
  esac
  base="$(git rev-parse --verify --quiet "$1^{commit}" \
    || git rev-parse --verify --quiet "refs/remotes/origin/$1^{commit}" || true)"
  if [ -z "$base" ]; then
    stop "\`$1\` names no commit in this checkout, as given or as origin/$1"
  fi
}

if [ "${BASH_SOURCE[0]}" != "$0" ]; then
  return 0
fi

if [ "${1:-}" = "--against" ]; then
  arguments=2
else
  arguments=1
fi
if [ "$#" -ne "$arguments" ]; then
  sed -n '/^# ── USAGE/,/^# PERF_ONLY/p' "$0" | sed 's/^# \{0,1\}//'
  exit 2
fi

mkdir -p "$PERF_WORK"
rm -f "$PERF_WORK/summary.md" \
  "$PERF_WORK/alloc.outcome" "$PERF_WORK/alloc_events.outcome" "$PERF_WORK/alloc_bytes.outcome" \
  "$PERF_WORK/wall.outcome" "$PERF_WORK/icount.outcome" "$PERF_WORK/concurrent.outcome"
trap headline EXIT

want_alloc=0
want_wall=0
want_icount=0
want_concurrent=0
if [ "$PERF_ONLY" = both ]; then
  PERF_ONLY=alloc,wall
fi
stages_left="$PERF_ONLY,"
while [ -n "$stages_left" ]; do
  stage="${stages_left%%,*}"
  stages_left="${stages_left#*,}"
  case "$stage" in
    alloc) want_alloc=1 ;;
    wall) want_wall=1 ;;
    icount) want_icount=1 ;;
    concurrent) want_concurrent=1 ;;
    *) stop "PERF_ONLY=$PERF_ONLY is not a list of alloc, wall, icount and concurrent" ;;
  esac
done

perf_targets=()
if [ "$want_alloc" -eq 1 ] || [ "$want_wall" -eq 1 ] || [ "$want_icount" -eq 1 ]; then
  perf_targets+=(solo)
fi
if [ "$want_concurrent" -eq 1 ]; then
  perf_targets+=("${criterion_targets[@]}")
fi

bench_args=()
for target in "${perf_targets[@]}"; do
  bench_args+=(--bench "$target")
done

stages_asked=""
for stage in alloc wall icount concurrent; do
  case "$stage" in
    alloc) wanted="$want_alloc" ;;
    wall) wanted="$want_wall" ;;
    icount) wanted="$want_icount" ;;
    concurrent) wanted="$want_concurrent" ;;
  esac
  if [ "$wanted" -eq 1 ]; then
    stages_asked="${stages_asked:+$stages_asked, }$stage"
  fi
done
echo "perf: stages: $stages_asked"
echo "perf: named bench targets: ${perf_targets[*]}"

icount_unavailable=""
if [ "$want_icount" -eq 1 ] && ! command -v valgrind > /dev/null 2>&1; then
  icount_unavailable="valgrind is not installed on this host"
  if [ "$want_alloc" -eq 0 ] && [ "$want_wall" -eq 0 ] && [ "$want_concurrent" -eq 0 ]; then
    stop "the count stage was the only one asked for, and $icount_unavailable"
  fi
  echo "::warning::perf: the count stage will read NOT MEASURED: $icount_unavailable"
fi

if [ "$1" = "--self" ]; then
  base="$(git rev-parse HEAD)"
  mode="self-comparison"
elif [ "$1" = "--against" ]; then
  resolve_against "$2"
  mode="against $2 itself, not a merge-base"
else
  base="$(git merge-base HEAD "$(git rev-parse "$1")")"
  mode="vs merge-base"
fi

head_sha="$(git rev-parse HEAD)"
echo "perf: head $head_sha"
echo "perf: base $base ($mode)"

materialise "$head_sha" "$base"
echo "perf: the build profile, pinned for both sides: ${pin_env[*]}"
resolve_locks

outcome="NOT MEASURED: the head side did not build"
build_side head || {
  echo "::error::the head side did not build."
  echo "::error::The branch itself failed to compile, so nothing can be measured."
  exit 1
}
compiled head

outcome="NOT MEASURED: the base side did not build, so the two revisions are not comparable by this instrument"
build_side base || {
  echo "::error::the base side did not build."
  echo "::error::It is the base revision's library with this branch's $perf_package laid over"
  echo "::error::it, so the head's bench targets do not compile against the base's library API"
  echo "::error::and the two revisions are not comparable by this instrument."
  exit 1
}
compiled base

python3 -I "$perf_dir/sides.py" features \
  "$PERF_WORK/base" "$PERF_WORK/base.build.json" "$PERF_WORK/head" "$PERF_WORK/head.build.json"

outcome="NOT MEASURED: both sides built, but a binary was not found or did not run to completion"

if [ "$want_alloc" -eq 1 ] || [ "$want_wall" -eq 1 ] || [ "$want_icount" -eq 1 ]; then
  solo_head="$(python3 -I "$perf_dir/exe_path.py" "$PERF_WORK/head.build.json" solo)"
  solo_base="$(python3 -I "$perf_dir/exe_path.py" "$PERF_WORK/base.build.json" solo)"
fi

status=0

if [ "$want_alloc" -eq 1 ]; then
  echo
  echo "perf: === allocations (events and bytes per iteration) ==="

  "$solo_head" --mode alloc \
    --events-json "$PERF_WORK/head.alloc_events.json" \
    --bytes-json "$PERF_WORK/head.alloc_bytes.json" > "$PERF_WORK/head.alloc.log"
  "$solo_head" --mode alloc \
    --events-json "$PERF_WORK/head.alloc_events.repeat.json" \
    --bytes-json "$PERF_WORK/head.alloc_bytes.repeat.json" > /dev/null

  if cmp -s "$PERF_WORK/head.alloc_events.json" "$PERF_WORK/head.alloc_events.repeat.json" \
    && cmp -s "$PERF_WORK/head.alloc_bytes.json" "$PERF_WORK/head.alloc_bytes.repeat.json"; then
    echo "perf: allocation readings are bit-reproducible on this host (two readings, identical)"
  else
    echo "::warning::allocation readings differed across two runs of the head binary:"
    diff -u "$PERF_WORK/head.alloc_events.json" "$PERF_WORK/head.alloc_events.repeat.json" \
      | sed 's/^/perf:   /' || true
    diff -u "$PERF_WORK/head.alloc_bytes.json" "$PERF_WORK/head.alloc_bytes.repeat.json" \
      | sed 's/^/perf:   /' || true
  fi

  "$solo_base" --mode alloc \
    --events-json "$PERF_WORK/base.alloc_events.json" \
    --bytes-json "$PERF_WORK/base.alloc_bytes.json" > "$PERF_WORK/base.alloc.log"

  alloc_ev_rc=0
  alloc_by_rc=0
  python3 -I "$perf_dir/compare.py" \
    --kind alloc-events \
    --base "$PERF_WORK/base.alloc_events.json" \
    --head "$PERF_WORK/head.alloc_events.json" \
    --threshold "$PERF_ALLOC_THRESHOLD" \
    --ratio-tolerance "$PERF_ALLOC_RATIO" \
    --summary "$PERF_WORK/summary.md" \
    --outcome "$PERF_WORK/alloc_events.outcome" || alloc_ev_rc=1

  python3 -I "$perf_dir/compare.py" \
    --kind alloc-bytes \
    --base "$PERF_WORK/base.alloc_bytes.json" \
    --head "$PERF_WORK/head.alloc_bytes.json" \
    --threshold "$PERF_ALLOC_THRESHOLD" \
    --ratio-tolerance "$PERF_ALLOC_RATIO" \
    --summary "$PERF_WORK/summary.md" \
    --outcome "$PERF_WORK/alloc_bytes.outcome" || alloc_by_rc=1

  ev_said="$(head -n 1 "$PERF_WORK/alloc_events.outcome" 2>/dev/null || echo 'NOT MEASURED')"
  by_said="$(head -n 1 "$PERF_WORK/alloc_bytes.outcome" 2>/dev/null || echo 'NOT MEASURED')"
  if [ "$ev_said" = "no workload over its threshold" ] \
    && [ "$by_said" = "no workload over its threshold" ]; then
    echo "no workload over its threshold (events and bytes)" > "$PERF_WORK/alloc.outcome"
  else
    echo "events ($ev_said), bytes ($by_said)" > "$PERF_WORK/alloc.outcome"
  fi
  if [ "$alloc_ev_rc" -ne 0 ] || [ "$alloc_by_rc" -ne 0 ]; then
    status=1
  fi
fi

if [ "$want_wall" -eq 1 ]; then
  echo
  echo "perf: === single-thread wall clock (advisory) ==="

  base_files=""
  head_files=""
  for round in $(seq 1 "$PERF_ROUNDS"); do
    "$solo_base" --mode wall --rounds "$PERF_INNER_ROUNDS" \
      --json "$PERF_WORK/base.wall.$round.json" > /dev/null
    "$solo_head" --mode wall --rounds "$PERF_INNER_ROUNDS" \
      --json "$PERF_WORK/head.wall.$round.json" > /dev/null
    base_files="${base_files:+$base_files,}$PERF_WORK/base.wall.$round.json"
    head_files="${head_files:+$head_files,}$PERF_WORK/head.wall.$round.json"
  done

  python3 -I "$perf_dir/compare.py" \
    --kind wall \
    --base "$base_files" \
    --head "$head_files" \
    --threshold "$PERF_WALL_THRESHOLD" \
    --ratio-tolerance "$PERF_WALL_RATIO" \
    --summary "$PERF_WORK/summary.md" \
    --outcome "$PERF_WORK/wall.outcome" || status=1
fi

if [ "$want_concurrent" -eq 1 ]; then
  echo
  echo "perf: === concurrent throughput (interleaved criterion A/B, advisory) ==="

  rm -rf "$PERF_WORK/concurrent"
  conc_status=0
  python3 -I "$perf_dir/criterion_ab.py" measure \
    --base-build "$PERF_WORK/base.build.json" \
    --head-build "$PERF_WORK/head.build.json" \
    --targets "throughput,lanes,latency,broadcast" \
    --out "$PERF_WORK/concurrent" \
    --rounds "$PERF_CONCURRENT_ROUNDS" \
    --sample-size "$PERF_CONCURRENT_SAMPLE_SIZE" \
    --warm-up-time "$PERF_CONCURRENT_WARM_UP" \
    --measurement-time "$PERF_CONCURRENT_MEASUREMENT" \
    --group-timeout "$PERF_CONCURRENT_GROUP_TIMEOUT" \
    --outcome "$PERF_WORK/concurrent.outcome" || conc_status=$?
  if [ "$conc_status" -eq 0 ]; then
    python3 -I "$perf_dir/criterion_ab.py" compare \
      --readings "$PERF_WORK/concurrent/readings.json" \
      --summary "$PERF_WORK/summary.md" \
      --outcome "$PERF_WORK/concurrent.outcome" || status=1
  else
    if [ ! -s "$PERF_WORK/concurrent.outcome" ]; then
      echo "NOT MEASURED: criterion_ab.py stopped with status $conc_status" \
        > "$PERF_WORK/concurrent.outcome"
    fi
    status=1
  fi
fi

if [ "$want_icount" -eq 1 ]; then
  echo
  echo "perf: === instruction counts ==="

  if [ -n "$icount_unavailable" ]; then
    echo "::error::perf: the count stage did not run: $icount_unavailable"
    echo "NOT MEASURED: $icount_unavailable" > "$PERF_WORK/icount.outcome"
    status=1
  else
    rm -rf "$PERF_WORK/icount"
    icount_status=0
    python3 -I "$perf_dir/icount.py" \
      --head "$solo_head" \
      --base "$solo_base" \
      --out "$PERF_WORK/icount" \
      --outcome "$PERF_WORK/icount.outcome" \
      --iterations "$PERF_ICOUNT_N" \
      --timeout "$PERF_ICOUNT_TIMEOUT" \
      --jobs "${PERF_ICOUNT_JOBS:-0}" \
      --data "$PERF_ICOUNT_DATA" \
      --threshold "$PERF_ICOUNT_THRESHOLD" \
      --spread-share "$PERF_ICOUNT_SPREAD" || icount_status=$?
    if [ "$icount_status" -eq 0 ]; then
      python3 -I "$perf_dir/compare.py" \
        --kind icount \
        --base "$PERF_WORK/icount/base.json" \
        --head "$PERF_WORK/icount/head.json" \
        --threshold "$PERF_ICOUNT_THRESHOLD" \
        --ratio-tolerance "$PERF_ICOUNT_RATIO" \
        --spread-share "$PERF_ICOUNT_SPREAD" \
        --summary "$PERF_WORK/summary.md" \
        --outcome "$PERF_WORK/icount.outcome" || status=1
    else
      if [ ! -s "$PERF_WORK/icount.outcome" ]; then
        echo "NOT MEASURED: icount.py stopped with status $icount_status" \
          > "$PERF_WORK/icount.outcome"
      fi
      status=1
    fi
  fi
fi

stages_said=""
measured_any=0
for stage in alloc wall concurrent icount; do
  case "$stage" in
    alloc) wanted="$want_alloc" ;;
    wall) wanted="$want_wall" ;;
    concurrent) wanted="$want_concurrent" ;;
    icount) wanted="$want_icount" ;;
  esac
  if [ "$wanted" -ne 1 ]; then
    continue
  fi
  said="NOT MEASURED: its comparison stopped before it decided; the log above says why"
  if [ -s "$PERF_WORK/$stage.outcome" ]; then
    said="$(head -n 1 "$PERF_WORK/$stage.outcome")"
  fi
  case "$said" in
    "NOT MEASURED"*) ;;
    *) measured_any=1 ;;
  esac
  stages_said="${stages_said:+$stages_said; }$stage: $said"
done
if [ "$measured_any" -eq 1 ]; then
  outcome="measured ${head_sha:0:12} against ${base:0:12} ($mode); $stages_said"
else
  outcome="NOT MEASURED: ${head_sha:0:12} against ${base:0:12} ($mode); $stages_said"
fi
exit "$status"
