#!/usr/bin/env python3
"""Count the instructions every `solo` workload executes on both sides of one comparison.

`ci/perf/run.sh` builds the head's `solo` and the base's `solo`, and this script runs each in its
count mode (`--only <name> --size lo|hi --iterations <n>`) under callgrind. Each reading is the
difference of two whole-process totals of one binary:

    (Ir(3n) - Ir(n)) / 2n  =  the measured region's cost per iteration, over iterations n+1 to 3n

Every once-per-process cost (loader, `main`, constructing the channel and buffers, and the first
`n` warm-up iterations) appears in both totals and cancels.

Each `(side, workload, size)` is run at `n`, `2n`, `3n`, and at `n` again. Every `--iterations`
argument is zero-padded to one fixed width so `argv` and the initial stack layout stay identical
across runs. A workload reads NOT MEASURED, with the side and reason recorded, when:

  * a run exits non-zero, exceeds `--timeout`, or fails to print `<name> <lo|hi> <n>` last;
  * callgrind's output file is missing `events:`, `summary:` or `totals:`, or `totals:` stands
    more than `TOTALS_SLACK` away from `summary:`;
  * the two runs at `n` differ in any event (non-deterministic binary path);
  * `Ir` fails to grow from `n` to `2n` or from `2n` to `3n`.

Where a reading's two halves disagree by more than `--spread-share` of `--threshold`, the workload
is read again on both sides at `ESCALATION * n` (`4n`, `8n`, `12n`). Compatible with Python 3.9+.
"""

import argparse
import concurrent.futures
import json
import os
import platform
import shutil
import subprocess
import sys
import time

sys.dont_write_bytecode = True
_HERE = os.path.dirname(os.path.abspath(__file__))
if _HERE not in sys.path:
  sys.path.insert(0, _HERE)
from compare import collect_host_facts, spread_bound  # noqa: E402

NOT_MEASURED = 3

GATED = "Ir"
ADVISORY = ("Dr", "Dw")

# On aarch64, load-exclusive/store-exclusive loops run natively on the host exclusive monitor by
# default under valgrind, so host interrupts can occasionally add one retry iteration. Emulating
# LL/SC via `fallback-llsc` makes two runs of one binary deterministic on ARM as on x86-64.
HOST_OPTIONS = ["--sim-hints=fallback-llsc"] if platform.machine() in ("aarch64", "arm64") else []

TOTALS_SLACK = 64
ESCALATION = 4


def fail(outcome, message):
  print(f"::error::icount: {message}")
  with open(outcome, "w", encoding="utf-8") as handle:
    handle.write(f"NOT MEASURED: {message}\n")
  sys.exit(NOT_MEASURED)


def host_facts():
  return collect_host_facts(HOST_OPTIONS)


def list_workloads(binary, side, outcome):
  try:
    done = subprocess.run([binary, "--list"], capture_output=True, text=True, timeout=120)
  except (OSError, subprocess.SubprocessError) as error:
    fail(outcome, f"the {side} side's solo could not list its workloads: {error}")
  if done.returncode != 0:
    tail = done.stderr.strip().splitlines()[-1:] or ["(no output)"]
    fail(
      outcome,
      f"the {side} side's solo could not list its workloads: exit {done.returncode}, {tail[0]}",
    )
  workloads = {}
  for line in done.stdout.splitlines():
    fields = line.split()
    if len(fields) != 4 or not fields[2].isdigit() or not fields[3].isdigit():
      fail(outcome, f"the {side} side's solo listed an unreadable line: `{line}`")
    workloads[fields[0]] = (fields[1], int(fields[2]), int(fields[3]))
  if not workloads:
    fail(outcome, f"the {side} side's solo listed no workloads")
  return workloads


def parse_callgrind(path):
  events, lines = None, {"summary": [], "totals": []}
  with open(path, encoding="utf-8", errors="replace") as handle:
    for line in handle:
      key = line.split(":", 1)[0]
      if key == "events":
        if events is not None:
          raise ValueError("more than one `events:` line")
        events = line.split(":", 1)[1].split()
      elif key in lines:
        lines[key].append([int(field) for field in line.split(":", 1)[1].split()])
  if events is None:
    raise ValueError("no `events:` line; callgrind's output format has changed")
  for key, found in lines.items():
    if len(found) != 1:
      cut = " — callgrind writes it last, so the file was cut short" if key == "totals" else ""
      raise ValueError(f"{len(found)} `{key}:` lines, not one{cut}")
    if len(found[0]) > len(events):
      raise ValueError(f"`{key}:` has {len(found[0])} numbers for {len(events)} events")

  def by_event(numbers):
    return dict(zip(events, numbers + [0] * (len(events) - len(numbers))))

  summary, totals = by_event(lines["summary"][0]), by_event(lines["totals"][0])
  apart = {
    event: totals[event] - summary[event]
    for event in events
    if abs(totals[event] - summary[event]) > TOTALS_SLACK
  }
  if apart:
    raise ValueError(
      f"`totals:` stands from `summary:` by {apart}, past {TOTALS_SLACK} an event: summary "
      f"{[summary[event] for event in events]}, totals {[totals[event] for event in events]}"
    )
  if GATED not in summary:
    raise ValueError(f"`events: {' '.join(events)}` has no {GATED}")
  return summary


def run_once(task, scratch, timeout, data, width):
  side, binary, name, size, n, take = task
  iterations = f"{n:0{width}d}"
  out = os.path.join(scratch, f"{side}-{size}-{iterations}-{take}.{name}.out")
  command = [
    "valgrind",
    "--tool=callgrind",
    f"--callgrind-out-file={out}",
    f"--cache-sim={'yes' if data else 'no'}",
    "--branch-sim=no",
    "--collect-systime=no",
    *HOST_OPTIONS,
    binary,
    "--only", name,
    "--size", size,
    "--iterations", iterations,
  ]
  started = time.monotonic()
  try:
    done = subprocess.run(command, capture_output=True, text=True, timeout=timeout)
  except subprocess.TimeoutExpired:
    return {"error": f"callgrind did not finish inside {timeout:g} s at n={n}"}, timeout
  except OSError as error:
    return {"error": f"callgrind could not start at n={n}: {error}"}, 0.0
  elapsed = time.monotonic() - started
  try:
    if done.returncode != 0:
      tail = done.stderr.strip().splitlines()[-3:] or ["(no output)"]
      return {
        "error": f"callgrind exited {done.returncode} at n={n}: {' | '.join(tail)}"
      }, elapsed
    lines = done.stdout.strip().splitlines()
    said = lines[-1] if lines else ""
    if said != f"{name} {size} {n}":
      return {"error": f"the run at n={n} said `{said}`, not `{name} {size} {n}`"}, elapsed
    try:
      return {"totals": parse_callgrind(out)}, elapsed
    except (OSError, ValueError) as error:
      return {"error": f"callgrind's output at n={n} could not be read: {error}"}, elapsed
  finally:
    if os.path.exists(out):
      os.remove(out)


def per_iteration(event, runs, n):
  first, double, triple = (run[event] for run in runs[:3])
  again = runs[3][event] if len(runs) > 3 else first
  if first != again:
    return None, None, (
      f"two runs at n={n} read {first:,} and {again:,} {event}: the count is not deterministic"
    )
  early, late = double - first, triple - double
  if early <= 0 or late <= 0:
    return None, None, (
      f"{event} did not grow with n: {first:,}/{double:,}/{triple:,} at n={n}/{2 * n}/{3 * n}"
    )
  half = (triple - first) / 2
  return (triple - first) / (2 * n), abs(late - early) / half * 100.0, None


def run_all(tasks, scratch, timeout, data, width, jobs, label):
  tasks = sorted(tasks, key=lambda task: (-task[4], task[3] != "hi"))
  results = {}
  started = time.monotonic()
  with concurrent.futures.ThreadPoolExecutor(max_workers=jobs) as pool:
    futures = {
      pool.submit(run_once, task, scratch, timeout, data, width): task for task in tasks
    }
    for done, future in enumerate(concurrent.futures.as_completed(futures), 1):
      task = futures[future]
      result, elapsed = future.result()
      results[task] = result
      side, _, name, size, point, _ = task
      state = "failed" if "error" in result else "ok"
      print(
        f"icount: {label}[{done}/{len(tasks)}] {side} {name} {size} n={point}: {state} in "
        f"{elapsed:.1f} s"
      )
  minutes, seconds = divmod(int(time.monotonic() - started), 60)
  print(f"icount: {label}{len(tasks)} callgrind runs in {minutes}m{seconds:02d}s, {jobs} at a time")
  print()
  return results


def read_workload(results, side, binary, name, entry, points, data, label):
  n = points[0]
  problems = []
  for size in ("lo", "hi"):
    runs = [results[(side, binary, name, size, point, take)] for take, point in enumerate(points)]
    broken = [run["error"] for run in runs if "error" in run]
    reading, spread, problem = (None, None, broken[0]) if broken else per_iteration(
      GATED, [run["totals"] for run in runs], n
    )
    entry[size] = reading
    entry[f"{size}_spread"] = spread
    if problem:
      problems.append(f"{side} side, {size}: {problem}")
    shown = "NOT MEASURED" if reading is None else f"{reading:,.1f} Ir/iter ({spread:.4f}%)"
    for event in ADVISORY:
      key = f"{size}_{event.lower()}"
      value, apart, note = None, None, None
      if not broken and data:
        if all(event in run["totals"] for run in runs):
          value, apart, note = per_iteration(event, [run["totals"] for run in runs], n)
        else:
          note = f"callgrind recorded no {event}"
      entry[key] = value
      entry[f"{key}_spread"] = apart
      entry.pop(f"{key}_note", None)
      if note:
        entry[f"{key}_note"] = note
        if problem is None:
          print(f"::warning::icount {side} side: {name} at {size}, {event} not shown: {note}")
      elif value is not None:
        shown += f"  {event} {value:,.1f} ({apart:.4f}%)"
    entry.pop(f"{size}_totals", None)
    if not broken:
      entry[f"{size}_totals"] = {
        event: [run["totals"].get(event) for run in runs]
        for event in (GATED,) + ADVISORY
        if event in runs[0]["totals"]
      }
    print(f"icount {side}: {label}{name:<24} {size} n={n}  {shown}")
    if problem:
      print(f"::error::icount {side} side: {name} at {size} is NOT MEASURED: {problem}")
  entry["n"] = n
  entry["not_measured"] = "; ".join(problems) or None
  return entry


def escalations(workloads, bound_of):
  again = []
  for name in workloads["head"]:
    sides = [workloads[side][name] for side in ("head", "base")]
    if any(entry["not_measured"] for entry in sides):
      continue
    if any(
      (entry.get(f"{size}_spread") or 0.0) > bound_of(name)
      for entry in sides
      for size in ("lo", "hi")
    ):
      again.append(name)
  return again


def main():
  parser = argparse.ArgumentParser()
  parser.add_argument("--head", required=True, help="the head side's solo executable")
  parser.add_argument("--base", required=True, help="the base side's solo executable")
  parser.add_argument("--out", required=True, help="directory for head.json and base.json")
  parser.add_argument("--outcome", required=True, help="where a reason to stop is written")
  parser.add_argument("--iterations", type=int, default=10)
  parser.add_argument("--timeout", type=float, default=600.0, help="seconds, per callgrind run")
  parser.add_argument("--jobs", type=int, default=0, help="parallel runs; 0 is one per CPU")
  parser.add_argument("--data", choices=("yes", "no"), default="yes")
  parser.add_argument("--threshold", type=float, help="the count threshold, in per cent")
  parser.add_argument(
    "--spread-share", type=float, help="fraction of the threshold a reading may spread"
  )
  args = parser.parse_args()

  n = args.iterations
  if n < 8:
    parser.error(f"--iterations {n}: n must be at least 8")
  if args.timeout <= 0:
    parser.error("--timeout must be positive")
  if args.spread_share is not None and args.threshold is None:
    parser.error("--spread-share needs --threshold")
  data = args.data == "yes"
  jobs = args.jobs if args.jobs > 0 else (os.cpu_count() or 1)
  width = len(str(3 * n * ESCALATION))

  if shutil.which("valgrind") is None:
    fail(args.outcome, "valgrind is not installed on this host")
  resolved = {
    side: os.path.realpath(path) for side, path in (("head", args.head), ("base", args.base))
  }
  print(f"icount: head solo {resolved['head']}")
  print(f"icount: base solo {resolved['base']}")

  same = resolved["head"] == resolved["base"]
  if not same:
    try:
      same = os.path.samefile(args.head, args.base)
    except OSError:
      pass
  if same:
    fail(
      args.outcome,
      f"the head's and the base's solo are one file, {resolved['head']}: comparing a file "
      "against itself measures nothing",
    )

  lengths = [len(os.fsencode(path)) for path in (args.head, args.base)]
  if lengths[0] != lengths[1]:
    fail(
      args.outcome,
      f"the two sides' solo paths have different byte lengths ({lengths[0]} and {lengths[1]}), "
      "which would shift their initial stack layouts",
    )

  host = host_facts()
  print(
    f"icount: {host['image']}: {host['os']}, {host['arch']}, CPU {host['cpu']}, "
    f"{host['valgrind']}"
  )
  print(
    f"icount: each workload and size on each side at n = {n}, {2 * n} and {3 * n}, and at {n} "
    "again; "
    + ("Ir checked, Dr and Dw read beside it" if data else "instructions only")
    + f"; {jobs} runs at a time"
  )

  binaries = {"head": args.head, "base": args.base}
  listed = {side: list_workloads(binary, side, args.outcome) for side, binary in binaries.items()}
  if listed["head"] != listed["base"]:
    only = sorted(set(listed["head"].items()) ^ set(listed["base"].items()))
    fail(args.outcome, f"the two sides' solo list different workloads: {only}")
  listed = listed["head"]

  os.makedirs(args.out, exist_ok=True)
  scratch = os.path.join(args.out, "runs")
  os.makedirs(scratch, exist_ok=True)

  points = (n, 2 * n, 3 * n, n)
  results = run_all(
    [
      (side, binaries[side], name, size, point, take)
      for side in binaries
      for name in listed
      for size in ("lo", "hi")
      for take, point in enumerate(points)
    ],
    scratch, args.timeout, data, width, jobs, "",
  )
  workloads = {
    side: {
      name: read_workload(
        results, side, binary, name,
        {"family": family, "lo_size": lo_size, "hi_size": hi_size}, points, data, "",
      )
      for name, (family, lo_size, hi_size) in listed.items()
    }
    for side, binary in binaries.items()
  }

  again = []
  if args.spread_share is not None:
    bound = spread_bound(args.threshold, args.spread_share)[0]
    again = escalations(workloads, lambda _name: bound)
  if again:
    longer = ESCALATION * n
    print(
      f"icount: read again at n = {longer}, {2 * longer} and {3 * longer}, on both sides, for "
      f"spreads past their bound: {', '.join(again)}"
    )
    results = run_all(
      [
        (side, binaries[side], name, size, point, take)
        for side in binaries
        for name in again
        for size in ("lo", "hi")
        for take, point in enumerate((longer, 2 * longer, 3 * longer))
      ],
      scratch, args.timeout * ESCALATION, data, width, jobs, "again ",
    )
    for side, binary in binaries.items():
      for name in again:
        first = workloads[side][name]
        updated = read_workload(
          results, side, binary, name, dict(first), (longer, 2 * longer, 3 * longer), data,
          "again ",
        )
        updated["first"] = {
          "n": n,
          "spread": max(first["lo_spread"], first["hi_spread"]),
          "lo_spread": first["lo_spread"],
          "hi_spread": first["hi_spread"],
          "lo_totals": first.get("lo_totals"),
          "hi_totals": first.get("hi_totals"),
        }
        workloads[side][name] = updated
  shutil.rmtree(scratch, ignore_errors=True)

  for side in binaries:
    document = {
      "instrument": "icount",
      "unit": "Ir/iter",
      "iterations": n,
      "points": [n, 2 * n, 3 * n],
      "escalation": ESCALATION,
      "data": data,
      "host": host,
      "workloads": workloads[side],
    }
    with open(os.path.join(args.out, f"{side}.json"), "w", encoding="utf-8") as handle:
      json.dump(document, handle, indent=2)
      handle.write("\n")
  return 0


if __name__ == "__main__":
  sys.exit(main())
