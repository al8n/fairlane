#!/usr/bin/env python3
"""Compare two single-thread perf readings (`solo`) and decide whether the head regressed.

Both readings come from the same CI run, runner and toolchain (`ci/perf/run.sh`). Two properties
are checked for each workload:

  * the absolute reading at `lo` and at `hi`, which catches constant-factor regressions;
  * the per-doubling ratio `hi / lo`, which catches complexity changes while absolutes are small.
    Where `lo` is zero on the base side, 0 -> 0 is no change, 0 -> >0 is a regression, and no
    ratio delta is read.

Four single-thread instruments are supported:
  * `alloc-events`: allocation requests per iteration (`alloc/iter`);
  * `alloc-bytes`:  bytes asked for per iteration (`bytes/iter`);
  * `wall`:         nanoseconds per iteration (`ns/iter`, advisory);
  * `icount`:       instructions per iteration (`Ir/iter`) from `ci/perf/icount.py`, with spread
                    bounds, escalation tracking, and advisory `Dr`/`Dw` data-access tables.

No commit trailer is read. While every perf job is advisory, an accepted regression is stated in
the pull request body. Compatible with Python 3.9+.
"""

import argparse
import json
import os
import platform
import subprocess
import sys

sys.dont_write_bytecode = True

UNITS = {
  "alloc-events": "alloc/iter",
  "alloc-bytes": "bytes/iter",
  "wall": "ns/iter",
  "icount": "Ir/iter",
}

TITLES = {
  "alloc-events": "allocation events",
  "alloc-bytes": "allocation bytes",
  "wall": "single-thread wall clock (advisory)",
  "icount": "instruction counts",
}

DATA_COLUMNS = (("Dr", ("dr",)), ("Dw", ("dw",)), ("Dr+Dw", ("dr", "dw")))

OUTCOME = None


def first_line(command, prefix):
  try:
    done = subprocess.run(command, capture_output=True, text=True, timeout=30)
  except (OSError, subprocess.SubprocessError):
    return None
  if done.returncode != 0 and not done.stdout:
    return None
  for line in done.stdout.splitlines():
    line = line.strip()
    if line.startswith(prefix):
      return line[len(prefix):].strip()
  return None


def collect_host_facts(host_options=None):
  cpu = first_line(["lscpu"], "Model name:")
  if not cpu:
    try:
      with open("/proc/cpuinfo", encoding="utf-8") as handle:
        for line in handle:
          if line.lower().startswith("model name"):
            cpu = line.split(":", 1)[1].strip()
            break
    except OSError:
      pass
  if not cpu:
    cpu = first_line(["sysctl", "-n", "machdep.cpu.brand_string"], "")
  release = None
  try:
    with open("/etc/os-release", encoding="utf-8") as handle:
      for line in handle:
        if line.startswith("PRETTY_NAME="):
          release = line.split("=", 1)[1].strip().strip('"')
  except OSError:
    pass
  image = os.environ.get("PERF_RUNNER_IMAGE") or "local"
  if os.environ.get("ImageVersion"):
    image = f"{image} (image {os.environ['ImageVersion']})"
  vg = first_line(["valgrind", "--version"], "")
  if vg and host_options:
    vg = " ".join([vg] + list(host_options))
  elif not vg:
    vg = "valgrind not installed"
  return {
    "image": image,
    "os": release or platform.platform(),
    "arch": platform.machine(),
    "cpu": cpu or "unknown",
    "valgrind": vg,
  }


def write_outcome(text):
  if OUTCOME:
    with open(OUTCOME, "w", encoding="utf-8") as handle:
      handle.write(text + "\n")


def refuse(message):
  write_outcome(f"NOT MEASURED: {message.splitlines()[0]}")
  sys.exit(f"::error::{message}")


def load_min(paths):
  merged = None
  for path in paths:
    with open(path, encoding="utf-8") as handle:
      document = json.load(handle)
    if merged is None:
      merged = document
      continue
    if set(merged["workloads"]) != set(document["workloads"]):
      refuse(f"{path} measured a different workload set from the first file on its side")
    for name, entry in document["workloads"].items():
      into = merged["workloads"][name]
      for field in ("lo", "hi"):
        into[field] = min(into[field], entry[field])
  return merged


def percent(base, head):
  if base == 0:
    return 0.0 if head == 0 else float("inf")
  return (head - base) / base * 100.0


def ratio(entry):
  return entry["hi"] / entry["lo"] if entry["lo"] else None


def data_delta(base, head, size, keys, bound):
  values = []
  for entry in (base, head):
    parts = [entry.get(f"{size}_{key}") for key in keys]
    if any(part is None for part in parts):
      return None
    if bound is not None and any(
      (entry.get(f"{size}_{key}_spread") or 0.0) > bound for key in keys
    ):
      return None
    values.append(sum(parts))
  return percent(values[0], values[1])


def cell(value, spec):
  return "-" if value is None else format(value, spec)


def fmt_num(value):
  if value is None:
    return "-"
  if abs(value - round(value)) < 1e-6:
    return format(value, ",.0f")
  return format(value, ",.2f")


def signed(value):
  return "-" if value is None else f"{value:+.3f}%"


def share(value):
  return "-" if value is None else f"{value:.3f}%"


def spread_bound(threshold, spread_share):
  return threshold * spread_share, threshold


def host_line(host):
  return (
    f"{host.get('os', '?')}, {host.get('arch', '?')}, CPU {host.get('cpu', '?')}, "
    f"{host.get('valgrind', '?')}."
  )


def table_heading(kind, head, args):
  host = head.get("host") or collect_host_facts()
  title = TITLES[kind]
  image = host.get("image", "unknown image")
  if kind != "icount":
    return (
      f"### {title}, {image}\n\n"
      f"{host_line(host)}\n\n"
    )

  n = head["iterations"]
  collected = (
    "Ir is checked against the threshold, and data reads and writes are shown below with no verdict."
    if head.get("data")
    else "**Instructions only**: data reads and writes were not collected."
  )
  lines = [
    f"### {title}, {image}",
    "",
    f"{host_line(host)} Every workload and size was read at n = {n}, {2 * n} and {3 * n} "
    f"iterations on both sides, and at {n} again, and each reading is the cost over iterations "
    f"{n + 1} to {3 * n}. {collected}",
    "",
  ]
  if args.spread_share is not None:
    bound, _ = spread_bound(args.threshold, args.spread_share)
    longer = head.get("escalation")
    again = (
      f" A workload past that on either side, at either size, is read again on both sides at "
      f"n = {longer * n}, {2 * longer * n} and {3 * longer * n}, and that reading is used; the "
      "column `n` says which a workload was read at."
      if longer
      else ""
    )
    lines.append(
      f"A reading's **spread** is how far apart the two halves of those iterations read. It may "
      f"be at most {args.spread_share:.0%} of the +{args.threshold:g}% threshold ({bound:g}%)."
      f"{again} A reading past it still is NOT MEASURED."
    )
    lines.append("")
  return "\n".join(lines) + "\n"


def main():
  global OUTCOME
  parser = argparse.ArgumentParser()
  parser.add_argument("--kind", choices=sorted(UNITS), required=True)
  parser.add_argument("--base", required=True, help="comma-separated JSON readings")
  parser.add_argument("--head", required=True, help="comma-separated JSON readings")
  parser.add_argument("--threshold", type=float, required=True)
  parser.add_argument("--ratio-tolerance", type=float, required=True)
  parser.add_argument("--summary", help="append markdown tables here (GITHUB_STEP_SUMMARY)")
  parser.add_argument("--outcome", help="write this stage's outcome summary line here")
  parser.add_argument(
    "--spread-share", type=float, help="fraction of the threshold a count reading may spread"
  )
  args = parser.parse_args()
  OUTCOME = args.outcome
  counting = args.kind == "icount"

  if args.spread_share is not None and not (counting and 0 < args.spread_share <= 1):
    parser.error("--spread-share is a fraction in (0, 1], and belongs to icount alone")
  data_bound = args.threshold * args.spread_share if args.spread_share is not None else None

  if counting and ("," in args.base or "," in args.head):
    refuse("a count is read once on each side, and there is nothing to reduce")
  base = load_min(args.base.split(","))
  head = load_min(args.head.split(","))
  unit = UNITS[args.kind]

  if base["instrument"] != head["instrument"]:
    refuse(
      f"the two sides were produced by different instruments "
      f"({base['instrument']} vs {head['instrument']})"
    )
  if counting:
    for field in ("iterations", "points"):
      if base.get(field) != head.get(field):
        refuse(
          f"the two sides were read at different {field} ({base.get(field)} vs "
          f"{head.get(field)}), so their counts are not comparable"
        )
  if set(base["workloads"]) != set(head["workloads"]):
    only_base = sorted(set(base["workloads"]) - set(head["workloads"]))
    only_head = sorted(set(head["workloads"]) - set(base["workloads"]))
    refuse(
      "the two sides measured different workloads — the instrument is not the same on "
      f"both.\n  only in base: {only_base}\n  only in head: {only_head}"
    )
  for name in head["workloads"]:
    for field in ("lo_size", "hi_size"):
      if base["workloads"][name][field] != head["workloads"][name][field]:
        refuse(
          f"`{name}` was read at different {field} on the two sides "
          f"({base['workloads'][name][field]} vs {head['workloads'][name][field]})"
        )

  data = counting and bool(base.get("data")) and bool(head.get("data"))

  entries = []
  for name, h in head["workloads"].items():
    b = base["workloads"][name]
    unmeasured = "; ".join(why for why in (b.get("not_measured"), h.get("not_measured")) if why)
    if not unmeasured and None in (b["lo"], b["hi"], h["lo"], h["hi"]):
      unmeasured = "a side's readings hold no number for it"
    spreads = [
      (side, size, item[f"{size}_spread"])
      for side, item in (("base", b), ("head", h))
      for size in ("lo", "hi")
      if item.get(f"{size}_spread") is not None
    ]
    spread = max((val for _, _, val in spreads), default=None)
    entry_n = h.get("n", head.get("iterations"))
    if not unmeasured and counting and b.get("n") != h.get("n"):
      unmeasured = f"the two sides read it at different n ({b.get('n')} and {h.get('n')})"
    if not unmeasured and args.spread_share is not None:
      bound, line = spread_bound(args.threshold, args.spread_share)
      first = h.get("first")
      before = f", after {first['spread']:.3f}% at n={first['n']}" if first else ""
      unmeasured = "; ".join(
        f"{side} side, {size}: its halves read {val:.3f}% apart at n={entry_n}{before}, past the "
        f"{bound:g}% a reading against the +{line:g}% line may spread"
        for side, size, val in spreads
        if val > bound
      )
    if unmeasured:
      entries.append(
        {
          "name": name, "family": h["family"], "measured": False,
          "base_lo": None, "head_lo": None, "lo_pct": None,
          "base_hi": None, "head_hi": None, "hi_pct": None,
          "worst": None, "base_ratio": None, "head_ratio": None, "ratio_delta": None,
          "verdict": "NOT MEASURED", "reason": unmeasured, "data": {},
          "spread": spread, "n": entry_n,
        }
      )
      continue

    lo_pct, hi_pct = percent(b["lo"], h["lo"]), percent(b["hi"], h["hi"])
    worst = max(lo_pct, hi_pct)
    base_ratio, head_ratio = ratio(b), ratio(h)
    ratio_delta = (
      head_ratio - base_ratio if base_ratio is not None and head_ratio is not None else None
    )

    over_abs = worst > args.threshold
    over_ratio = ratio_delta is not None and ratio_delta > args.ratio_tolerance

    if not over_abs and not over_ratio:
      verdict = "ok"
    elif over_ratio:
      verdict = "LAW CHANGED"
    else:
      verdict = "REGRESSION"

    entries.append(
      {
        "name": name,
        "family": h["family"],
        "measured": True,
        "base_lo": b["lo"], "head_lo": h["lo"], "lo_pct": lo_pct,
        "base_hi": b["hi"], "head_hi": h["hi"], "hi_pct": hi_pct,
        "worst": worst,
        "base_ratio": base_ratio, "head_ratio": head_ratio, "ratio_delta": ratio_delta,
        "verdict": verdict, "reason": None,
        "data": {
          (label, size): data_delta(b, h, size, keys, data_bound)
          for label, keys in DATA_COLUMNS
          for size in ("lo", "hi")
        } if data else {},
        "spread": spread, "n": entry_n,
      }
    )

  entries.sort(key=lambda item: (item["measured"], -item["worst"] if item["measured"] else 0.0))

  host = head.get("host") or collect_host_facts()
  width = max(len(item["name"]) for item in entries)
  spread_title = f"  {'n':>4}  {'spread':>8}" if counting else ""
  print()
  print(f"{TITLES[args.kind]} ({host.get('image', 'local')}): {host_line(host)}")
  print(
    f"{'workload':<{width}}  {'lo delta':>9}  {'hi delta':>9}  "
    f"{'base hi/lo':>10}  {'head hi/lo':>10}{spread_title}  verdict"
  )
  print("-" * (width + 60 + len(spread_title)))
  for item in entries:
    spread_cell = f"  {cell(item['n'], 'd'):>4}  {share(item['spread']):>8}" if counting else ""
    print(
      f"{item['name']:<{width}}  {signed(item['lo_pct']):>9}  {signed(item['hi_pct']):>9}  "
      f"{cell(item['base_ratio'], '.3f'):>10}  {cell(item['head_ratio'], '.3f'):>10}{spread_cell}  "
      f"{item['verdict']}"
    )
    if item["reason"] and not item["measured"]:
      print(f"{'':<{width}}  reason: {item['reason']}")
  print()
  print(
    f"unit {unit}; a workload fails above +{args.threshold:g}% at either size, or on a "
    f"per-doubling ratio more than {args.ratio_tolerance:g} above the base's. Both sides were "
    "built and measured in this run, on this runner, with this toolchain."
  )
  columns = [(label, size) for label, _ in DATA_COLUMNS for size in ("lo", "hi")]
  if data:
    wide = max(width, len("reads and writes"))
    print()
    print(
      f"{'reads and writes':<{wide}}  "
      + "  ".join(f"{label + ' ' + size:>10}" for label, size in columns)
      + "  (advisory, no verdict)"
    )
    for item in entries:
      values = [item["data"].get(column) for column in columns]
      print(f"{item['name']:<{wide}}  " + "  ".join(f"{signed(val):>10}" for val in values))

  failed = [item for item in entries if item["verdict"] in ("REGRESSION", "LAW CHANGED")]
  unmeasured = [item for item in entries if not item["measured"]]

  for item in entries:
    if item["verdict"] == "LAW CHANGED":
      print(
        f"\nnote: `{item['name']}` changed its per-doubling ratio from {item['base_ratio']:.3f} "
        f"to {item['head_ratio']:.3f}. ~2 is linear and ~4 is quadratic, so doubling the size "
        "again compounds the difference."
      )

  if args.summary:
    with open(args.summary, "a", encoding="utf-8") as handle:
      handle.write(table_heading(args.kind, head, args))
      handle.write(
        f"| workload | family | base lo | head lo | base hi | head hi | "
        f"lo delta | hi delta | base hi/lo | head hi/lo |{' n | spread |' if counting else ''} verdict |\n"
      )
      handle.write(
        "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"
        + (" ---: | ---: |" if counting else "") + " --- |\n"
      )
      for item in entries:
        note = f" — {item['reason']}" if (item["reason"] and not item["measured"]) else ""
        spread_cell = f"{cell(item['n'], 'd')} | {share(item['spread'])} | " if counting else ""
        handle.write(
          f"| `{item['name']}` | {item['family']} | {fmt_num(item['base_lo'])} | "
          f"{fmt_num(item['head_lo'])} | {fmt_num(item['base_hi'])} | "
          f"{fmt_num(item['head_hi'])} | {signed(item['lo_pct'])} | {signed(item['hi_pct'])} | "
          f"{cell(item['base_ratio'], '.3f')} | {cell(item['head_ratio'], '.3f')} | "
          f"{spread_cell}{item['verdict']}{note} |\n"
        )
      handle.write(
        f"\nUnit **{unit}**. Threshold **+{args.threshold:g}%** at either size, ratio tolerance "
        f"**{args.ratio_tolerance:g}**; both sides built and measured in this run on this runner.\n\n"
      )
      if data:
        handle.write(
          "#### Reads and writes, advisory\n\nPer iteration, head against base: Dr is data "
          "reads, Dw data writes. No verdict reads this table.\n\n"
        )
        handle.write(
          "| workload | " + " | ".join(f"{label} {size}" for label, size in columns) + " |\n"
        )
        handle.write("| --- |" + " ---: |" * len(columns) + "\n")
        for item in entries:
          values = [signed(item["data"].get(column)) for column in columns]
          handle.write(f"| `{item['name']}` | " + " | ".join(values) + " |\n")
        handle.write("\n")

  if not failed and not unmeasured:
    outcome = "no workload over its threshold"
  else:
    pieces = []
    if failed:
      named = ", ".join(f"{item['name']} ({item['verdict']})" for item in failed)
      pieces.append(f"{len(failed)} over the threshold: {named}")
    if unmeasured:
      named = ", ".join(f"{item['name']} ({clip(item['reason'])})" for item in unmeasured)
      pieces.append(f"{len(unmeasured)} of {len(entries)} NOT MEASURED: {named}")
    outcome = "; ".join(pieces)
    if len(unmeasured) == len(entries):
      outcome = f"NOT MEASURED: no workload could be read; {outcome}"
  write_outcome(outcome)

  if not failed and not unmeasured:
    print(f"perf: no workload regressed ({args.kind}).")
    return 0

  print()
  for item in unmeasured:
    print(
      f"::error::{item['name']} ({args.kind}): NOT MEASURED, so not compared: {item['reason']}"
    )
  for item in failed:
    if item["base_ratio"] is None or item["head_ratio"] is None:
      shape = "ratio unavailable (the small size read zero)"
    else:
      shape = f"ratio {item['base_ratio']:.3f} -> {item['head_ratio']:.3f}"
    print(
      f"::error::{item['name']} ({args.kind}): {fmt_num(item['base_lo'])} -> "
      f"{fmt_num(item['head_lo'])} at n={workload_size(head, item, 'lo')} "
      f"({item['lo_pct']:+.3f}%), {fmt_num(item['base_hi'])} -> {fmt_num(item['head_hi'])} at "
      f"n={workload_size(head, item, 'hi')} ({item['hi_pct']:+.3f}%) {unit}; {shape}."
    )

  if failed:
    print(
      "\nWhile every perf job is advisory, an accepted regression and its rationale belong in "
      "the pull request body (no commit trailer is used)."
    )
  return 1


def workload_size(document, item, size):
  return document["workloads"][item["name"]][f"{size}_size"]


def clip(text, limit=120):
  return text if len(text) <= limit else text[: limit - 1] + "…"


if __name__ == "__main__":
  sys.exit(main())
