#!/bin/bash
#
# Runs each plant of `ci/plants`: one deliberate defect, applied alone, and the one law it must
# turn red.
#
#   ci/plants.sh [MANIFEST...]   by default ci/plants/manifest, ci/plants/manifest-bench,
#                                ci/plants/manifest-hook, ci/plants/manifest-alloc, then
#                                ci/plants/manifest-loom
#
# Each line of a manifest names a patch of `ci/plants`, and the full path of one test. The lines of
# `manifest` name unit tests of the `fairlane` crate, run with every feature but `loom`; the lines
# of `manifest-bench` name tests of `fairlane-bench`'s `select` target, the laws of fairlane's
# futures in `tokio::select!`; the lines of `manifest-hook` name cases of `fairlane`'s `panic_hook`
# target, which has no test harness, and prints libtest's line for each case it runs; the lines of
# `manifest-loom` name loom models of the `fairlane` crate, run under `--cfg loom`, in release, as
# `loom.yml` runs its groups. For each line the patch is applied to a clean tree, that one test is
# run, and the patch is taken back out. The line passes only where the output holds the line
# `test <path> ... FAILED`: a law that never ran was not seen red. A patch that no longer applies,
# or that does not compile, fails its line, and any failed line fails the run. A plant that must
# turn two laws red stands on two lines. Blank lines and lines that start with `#` are skipped.
#
# A line of `manifest-loom` or of `manifest-hook` goes on after the test's path, to its end, with
# the panic that its plant predicts, and passes only where the output holds that text too. Each
# fails a test for more than its plant. loom prints a model that runs past its branch limit as
# `FAILED` as well. And a case of the hook's target fails where any of its assertions does, while
# its plant turns one of them red.
#
# No warning is denied here: a plant may leave a name unused, and that must not keep its law from
# running.
#
# Each hunk of a patch must name one place. `git apply` puts a hunk where its old text, its context
# and the lines it removes, stands nearest its line numbers; where that text stands twice in the
# file, a change above it can move the hunk to the other place, and the plant then lands in code its
# law never reads. So before a patch is applied, every hunk's old text must stand exactly once in
# its file at the head, or its line fails: "ambiguous hunk" or "hunk not found".

set -uo pipefail

# Prints each hunk of the patch `$1` whose old text does not stand exactly once in its file at the
# head, and fails where there is one.
hunks_name_one_place() {
  awk '
    function load(path,    line, count) {
      count = 0
      while ((getline line < path) > 0) {
        count++
        text[path, count] = line
      }
      close(path)
      size[path] = count
      loaded[path] = 1
    }
    function check(    i, k, places, same) {
      if (taken == 0 || target == "") {
        taken = 0
        return
      }
      if (!(target in loaded)) {
        load(target)
      }
      places = 0
      for (i = 1; i + taken - 1 <= size[target]; i++) {
        same = 1
        for (k = 1; k <= taken; k++) {
          if (text[target, i + k - 1] != old[k]) {
            same = 0
            break
          }
        }
        if (same) {
          places++
        }
      }
      if (places == 0) {
        print "hunk not found: " target ", " hunk
        bad = 1
      } else if (places > 1) {
        print "ambiguous hunk: " target ", " hunk ", whose old text stands at " places " places"
        bad = 1
      }
      taken = 0
    }
    /^diff --git / { check(); target = ""; inhunk = 0; next }
    /^@@/ { check(); hunk = $0; inhunk = 1; next }
    !inhunk && /^\+\+\+ / { target = substr($0, 5); sub(/^b\//, "", target); next }
    !inhunk { next }
    /^[ -]/ { old[++taken] = substr($0, 2); next }
    /^$/ { old[++taken] = ""; next }
    END { check(); exit bad }
  ' "$1"
}

# Every feature of `fairlane` but `loom`, which the test powersets of `ci.yml` leave out too: it
# builds the crate on loom, and only under `--cfg loom`. A feature added to the crate is added
# here; a law behind a feature this list lacks never runs, and its line fails.
features=derive,either,futures-core,futures-sink,parking_lot,serde,test-util

manifests=("$@")
if [ "${#manifests[@]}" -eq 0 ]; then
  manifests=(
    ci/plants/manifest ci/plants/manifest-bench ci/plants/manifest-hook
    ci/plants/manifest-alloc ci/plants/manifest-loom
  )
fi

# Runs the one test `$2` of the manifest `$1`, with libtest's output on stdout.
run_law() {
  case "$1" in
    *manifest-bench)
      cargo test -p fairlane-bench --test select -- "$2" --exact --color never < /dev/null 2>&1
      ;;
    *manifest-hook)
      # The case's name, and nothing after it: the target takes every argument that is no flag as
      # a name, and runs each case whose name holds one of them.
      cargo test -p fairlane --test panic_hook --features "$features" -- "$2" < /dev/null 2>&1
      ;;
    *manifest-alloc)
      # The case's name, and nothing after it: as `panic_hook`, the target runs each case whose
      # name holds an argument.
      cargo test -p fairlane --test alloc_refusal --features "$features" -- "$2" < /dev/null 2>&1
      ;;
    *manifest-loom)
      RUSTFLAGS="--cfg loom" LOOM_MAX_PREEMPTIONS=3 \
        cargo test -p fairlane --features loom,test-util --release --lib \
        -- "$2" --exact --color never < /dev/null 2>&1
      ;;
    *)
      cargo test -p fairlane --lib --features "$features" -- "$2" --exact --color never \
        < /dev/null 2>&1
      ;;
  esac
}

if ! git diff --quiet; then
  echo "::error::the tree has changes of its own: each plant must be applied to a clean one"
  exit 1
fi

total=0
failed=0
for manifest in "${manifests[@]}"; do
  if [ ! -s "$manifest" ]; then
    echo "::error::$manifest is missing or empty"
    exit 1
  fi
  lines=0
  while read -r patch test rest || [ -n "${patch:-}" ]; do
    case "$patch" in
      '' | '#'*) continue ;;
    esac
    lines=$((lines + 1))
    # A line of a loom model, or of a case of the hook or alloc targets, goes on with the text that
    # its plant predicts: the rest of the line.
    predicted=""
    case "$manifest" in
      *manifest-loom | *manifest-hook | *manifest-alloc)
        predicted=${rest:-}
        rest=""
        if [ -z "${test:-}" ] || [ -z "$predicted" ]; then
          echo "::error::$manifest: \`$patch\` must be followed by one test path, and then" \
            "by the text its plant predicts"
          failed=1
          continue
        fi
        ;;
    esac
    if [ -z "${test:-}" ] || [ -n "${rest:-}" ]; then
      echo "::error::$manifest: \`$patch\` must be followed by exactly one test path"
      failed=1
      continue
    fi
    file="ci/plants/$patch"
    echo "::group::$patch: $test"
    if ! places=$(hunks_name_one_place "$file"); then
      while IFS= read -r place; do
        echo "::error::$patch: $place"
      done <<<"$places"
      failed=1
      echo "::endgroup::"
      continue
    fi
    if ! git apply --check "$file"; then
      echo "::error::$patch no longer applies"
      failed=1
      echo "::endgroup::"
      continue
    fi
    git apply "$file"
    output=$(run_law "$manifest" "$test")
    status=$?
    printf '%s\n' "$output"
    if ! git apply -R "$file"; then
      echo "::error::$patch could not be taken back out"
      exit 1
    fi
    case "$manifest" in
      *manifest-alloc)
        # An allocation refusal that aborts kills the process before it can print `FAILED`, so the
        # case announces `test <case> ... ` before running and the line passes where cargo exited
        # non-zero, that case started and did not print `ok`, and the output holds the predicted
        # text.
        if [ "$status" -eq 0 ] \
          || ! grep -qF -- "test $test ... " <<<"$output" \
          || grep -qxF "test $test ... ok" <<<"$output"; then
          echo "::error::$patch: \`$test\` did not fail (cargo exited $status)"
          failed=1
        elif ! grep -qF -- "$predicted" <<<"$output"; then
          echo "::error::$patch: \`$test\` failed, and not with the text its line predicts:" \
            "$predicted"
          failed=1
        else
          echo "$patch: \`$test\` was seen red"
        fi
        ;;
      *)
        if ! grep -qxF "test $test ... FAILED" <<<"$output"; then
          echo "::error::$patch: the run did not print \`test $test ... FAILED\` (cargo exited $status)"
          failed=1
        elif [ -n "$predicted" ] && ! grep -qF -- "$predicted" <<<"$output"; then
          echo "::error::$patch: \`$test\` failed, and not with the panic its line predicts:" \
            "$predicted"
          failed=1
        else
          echo "$patch: \`$test\` was seen red"
        fi
        ;;
    esac
    echo "::endgroup::"
  done < "$manifest"
  if [ "$lines" -eq 0 ]; then
    echo "::error::$manifest names no plant"
    exit 1
  fi
  total=$((total + lines))
done

if [ "$failed" -ne 0 ]; then
  exit 1
fi
echo "every plant turned its law red: $total of $total"
