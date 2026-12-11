#!/usr/bin/env python3
"""Interleaved concurrent criterion A/B runner and advisory comparator with reference floors.

Subcommands:
  measure  run both sides' four criterion executables (`throughput`, `lanes`, `latency`,
           `broadcast`) one criterion group at a time, base then head, each under a timeout,
           with `CRITERION_HOME` isolated per side and round, and write `readings.json`.
  compare  read `readings.json`, compute per-round head/base ratios and medians, derive each
           criterion group's floor from non-oversubscribed competitor references, mark fairlane
           entries that exceed their group's floor on the same side in every round, and emit
           three tables:
             1. the interleaved A/B table (with group floors and notes);
             2. fairlane's head against each competitor reference for non-oversubscribed shapes;
             3. oversubscribed shapes (`threads > nproc`), explicitly marked as oversubscribed.

This stage is advisory and decides no pass/fail verdict on performance movements: its tables go
to the job log and `$GITHUB_STEP_SUMMARY`, and the raw criterion JSON files go up as an artifact.
Compatible with Python 3.9+.
"""

import argparse
import json
import os
import re
import statistics
import subprocess
import sys
import time

sys.dont_write_bytecode = True
_HERE = os.path.dirname(os.path.abspath(__file__))
if _HERE not in sys.path:
  sys.path.insert(0, _HERE)
from compare import collect_host_facts  # noqa: E402
from exe_path import find_executable  # noqa: E402

REFERENCE_NAMES = {
  "crossbeam-channel": "crossbeam-channel",
  "flume": "flume",
  "kanal": "kanal",
  "async-channel": "async-channel",
  "tokio-mpsc": "tokio-mpsc",
  "tokio-broadcast": "tokio-broadcast",
}

ALL_SUBJECTS = {"fairlane"} | set(REFERENCE_NAMES)


def classify_entry(full_id):
  """Returns metadata dict for `full_id`:
  `{group, subject, shape, threads, is_fairlane, is_reference}`.

  `threads` is `None` when the benchmark's shape is not in this table, ensuring any newly added
  benchmark is still shown in the A/B table while never entering a group floor or receiving a
  spurious note.
  """
  if "/" not in full_id:
    return {
      "group": full_id,
      "subject": "unknown",
      "shape": full_id,
      "threads": None,
      "is_fairlane": False,
      "is_reference": False,
    }
  group, rest = full_id.split("/", 1)

  if group == "s1_one_to_one":
    if rest == "fairlane/awaited_into_blocking":
      return _info(group, "fairlane", "awaited_into_blocking", 2)
    parts = rest.split("/")
    if len(parts) == 2 and parts[0] in ALL_SUBJECTS and parts[1] == "blocking":
      return _info(group, parts[0], "blocking", 2)
    if len(parts) == 2 and parts[0] in ALL_SUBJECTS and parts[1] == "awaited":
      return _info(group, parts[0], "awaited", 4)

  elif group == "s2_many_to_one":
    parts = rest.split("/")
    if len(parts) == 2 and parts[0] in ALL_SUBJECTS and parts[1] in ("4", "16"):
      senders = int(parts[1])
      return _info(group, parts[0], f"{senders}:1", senders + 1)

  elif group == "s3_many_receivers":
    parts = rest.split("/")
    if len(parts) == 2 and parts[0] in ALL_SUBJECTS and parts[1] in ("1:4", "4:4", "16:16"):
      s_cnt, r_cnt = (int(x) for x in parts[1].split(":"))
      return _info(group, parts[0], parts[1], s_cnt + r_cnt)

  elif group == "s4_ping_pong":
    if rest in ALL_SUBJECTS:
      return _info(group, rest, "1:1", 2)

  elif group == "s5_lanes_saturated":
    parts = rest.split("/")
    if (
      len(parts) == 3
      and parts[0] in ("two", "three")
      and parts[1] in ("strict", "default")
      and parts[2] in ("4:1", "4:4")
    ):
      s_cnt, r_cnt = (int(x) for x in parts[2].split(":"))
      return _info(group, "fairlane", rest, s_cnt + r_cnt)

  elif group == "s6_batches":
    if rest in ("recv_many_32", "recv"):
      return _info(group, "fairlane", rest, 2)

  elif group == "s7_two_steps":
    if rest in ("send", "reserve_then_send"):
      return _info(group, "fairlane", rest, 2)

  elif group == "s8_urgent_behind_a_flood":
    mapping = {
      "fairlane/express": "fairlane",
      "flume/selector": "flume",
      "async-channel/biased_or": "async-channel",
    }
    if rest in mapping:
      return _info(group, mapping[rest], "4+1:1", 6)

  elif group in ("fan_out_u64", "fan_out_arc"):
    parts = rest.split("/")
    if len(parts) == 2 and parts[0] in ("fairlane", "tokio-broadcast") and ":" in parts[1]:
      pair = parts[1].split(":")
      if len(pair) == 2 and pair[0] in ("1", "4") and pair[1] in ("1", "2", "4", "8", "16"):
        return _info(group, parts[0], parts[1], int(pair[0]) + int(pair[1]))

  elif group == "fan_out_snapshot_lock":
    if rest in ("broadcast", "channel"):
      return _info(group, "fairlane", rest, 5)

  head_seg = rest.split("/", 1)[0]
  if head_seg in REFERENCE_NAMES:
    subject = head_seg
  else:
    subject = "fairlane"
  return _info(group, subject, rest, None)


def _info(group, subject, shape, threads):
  is_ref = subject in REFERENCE_NAMES
  return {
    "group": group,
    "subject": subject,
    "shape": shape,
    "threads": threads,
    "is_fairlane": subject == "fairlane",
    "is_reference": is_ref,
  }


def list_criterion_entries(exe):
  done = subprocess.run([exe, "--list"], capture_output=True, text=True, timeout=120)
  if done.returncode != 0:
    tail = (done.stderr or done.stdout).strip().splitlines()[-3:] or ["(no output)"]
    raise RuntimeError(f"`{exe} --list` exited {done.returncode}: {' | '.join(tail)}")
  suffix = ": benchmark"
  entries = []
  for line in done.stdout.splitlines():
    line = line.strip()
    if line.endswith(suffix):
      full_id = line[: -len(suffix)].strip()
      if full_id:
        entries.append(full_id)
  return entries


def harvest_group_estimates(criterion_home, group):
  """Returns `{full_id: median_point_estimate_ns}` found under `criterion_home` for `group`."""
  found = {}
  if not os.path.isdir(criterion_home):
    return found
  for dirpath, _dirnames, filenames in os.walk(criterion_home):
    if os.path.basename(dirpath) != "new":
      continue
    if "benchmark.json" not in filenames or "estimates.json" not in filenames:
      continue
    try:
      with open(os.path.join(dirpath, "benchmark.json"), encoding="utf-8") as b_handle:
        bench = json.load(b_handle)
      with open(os.path.join(dirpath, "estimates.json"), encoding="utf-8") as e_handle:
        est = json.load(e_handle)
      full_id = bench.get("full_id")
      point = est.get("median", {}).get("point_estimate")
      if (
        full_id
        and full_id.split("/", 1)[0] == group
        and isinstance(point, (int, float))
        and point > 0
      ):
        found[full_id] = float(point)
    except (OSError, ValueError, KeyError, TypeError):
      continue
  return found


def write_outcome(path, text):
  if path:
    with open(path, "w", encoding="utf-8") as handle:
      handle.write(text + "\n")


def cmd_measure(args):
  targets = [t.strip() for t in args.targets.split(",") if t.strip()]
  exes = {"base": {}, "head": {}}
  for side, stream in (("base", args.base_build), ("head", args.head_build)):
    for target in targets:
      exe = find_executable(stream, target)
      if not exe:
        msg = f"no executable for criterion target `{target}` on {side} side"
        write_outcome(args.outcome, f"NOT MEASURED: {msg}")
        sys.exit(f"::error::concurrent: {msg}")
      exes[side][target] = exe

  groups_order = []
  group_target = {}
  entries_order = []
  seen_entries = set()
  side_entries = {"base": set(), "head": set()}

  for target in targets:
    for side in ("head", "base"):
      try:
        listed = list_criterion_entries(exes[side][target])
      except RuntimeError as err:
        write_outcome(args.outcome, f"NOT MEASURED: {err}")
        sys.exit(f"::error::concurrent: {err}")
      for full_id in listed:
        side_entries[side].add(full_id)
        group = full_id.split("/", 1)[0]
        if group not in group_target:
          group_target[group] = target
          groups_order.append(group)
        if full_id not in seen_entries:
          seen_entries.add(full_id)
          entries_order.append(full_id)

  if side_entries["base"] != side_entries["head"]:
    only_b = sorted(side_entries["base"] - side_entries["head"])
    only_h = sorted(side_entries["head"] - side_entries["base"])
    print(f"concurrent: benchmark IDs differ (base only: {only_b}; head only: {only_h})")

  host = collect_host_facts()
  host["nproc"] = os.cpu_count() or 1
  print(
    f"concurrent: {host['image']}: {host['os']}, {host['arch']}, CPU {host['cpu']}, "
    f"{host['nproc']} vCPUs, {host['valgrind']}"
  )
  print(
    f"concurrent: {len(entries_order)} entries across {len(groups_order)} groups; "
    f"{args.rounds} interleaved rounds (--sample-size {args.sample_size} "
    f"--warm-up-time {args.warm_up_time:g} --measurement-time {args.measurement_time:g}, "
    f"group timeout {args.group_timeout:g} s)"
  )

  os.makedirs(args.out, exist_ok=True)
  readings = {
    full_id: {"base": [None] * args.rounds, "head": [None] * args.rounds, "errors": []}
    for full_id in entries_order
  }
  round_seconds = []

  for round_idx in range(args.rounds):
    round_num = round_idx + 1
    round_started = time.monotonic()
    for group in groups_order:
      target = group_target[group]
      group_entries = [fid for fid in entries_order if fid.split("/", 1)[0] == group]
      pattern = f"^{re.escape(group)}/"
      for side in ("base", "head"):
        criterion_home = os.path.join(args.out, f"round-{round_num}", side)
        os.makedirs(criterion_home, exist_ok=True)
        env = dict(os.environ)
        env["CRITERION_HOME"] = criterion_home
        command = [
          exes[side][target],
          "--bench",
          "--noplot",
          "--sample-size", str(args.sample_size),
          "--warm-up-time", f"{args.warm_up_time:g}",
          "--measurement-time", f"{args.measurement_time:g}",
          pattern,
        ]
        step_started = time.monotonic()
        err_msg = None
        try:
          done = subprocess.run(
            command, env=env, capture_output=True, text=True, timeout=args.group_timeout
          )
          if done.returncode != 0:
            tail = (done.stderr or done.stdout).strip().splitlines()[-2:] or ["(no output)"]
            err_msg = f"round {round_num} {side} exited {done.returncode}: {' | '.join(tail)}"
        except subprocess.TimeoutExpired:
          err_msg = f"round {round_num} {side} timed out after {args.group_timeout:g} s"
        except OSError as err:
          err_msg = f"round {round_num} {side} failed to start: {err}"

        step_elapsed = time.monotonic() - step_started
        if err_msg:
          print(f"::warning::concurrent: {group} ({err_msg})")
          for fid in group_entries:
            readings[fid]["errors"].append(err_msg)
        else:
          harvested = harvest_group_estimates(criterion_home, group)
          print(
            f"concurrent: round {round_num}/{args.rounds} {side:<4} {group:<26} "
            f"{len(harvested)}/{len(group_entries)} entries in {step_elapsed:.1f} s"
          )
          for fid in group_entries:
            if fid in harvested:
              readings[fid][side][round_idx] = harvested[fid]
            elif fid in side_entries[side]:
              readings[fid]["errors"].append(
                f"round {round_num} {side} produced no estimates.json"
              )

    elapsed = time.monotonic() - round_started
    round_seconds.append(round(elapsed, 2))
    print(f"concurrent: round {round_num}/{args.rounds} completed in {elapsed:.1f} s")

  document = {
    "instrument": "concurrent",
    "unit": "ns/iter",
    "host": host,
    "config": {
      "rounds": args.rounds,
      "sample_size": args.sample_size,
      "warm_up_time": args.warm_up_time,
      "measurement_time": args.measurement_time,
      "group_timeout": args.group_timeout,
      "round_seconds": round_seconds,
    },
    "groups": groups_order,
    "entries_order": entries_order,
    "side_only": {
      "base": sorted(side_entries["base"] - side_entries["head"]),
      "head": sorted(side_entries["head"] - side_entries["base"]),
    },
    "readings": readings,
  }
  out_file = os.path.join(args.out, "readings.json")
  with open(out_file, "w", encoding="utf-8") as handle:
    json.dump(document, handle, indent=2)
    handle.write("\n")
  print(f"concurrent: wrote {out_file}")
  return 0


def fmt_time(ns):
  if ns is None:
    return "-"
  if ns >= 1e9:
    return f"{ns / 1e9:.3f} s"
  if ns >= 1e6:
    return f"{ns / 1e6:.2f} ms"
  if ns >= 1e3:
    return f"{ns / 1e3:.2f} us"
  return f"{ns:.1f} ns"


def fmt_ratio(val):
  return "-" if val is None else f"{val:.3f}x"


def fmt_pct(ratio_val):
  return "-" if ratio_val is None else f"{(ratio_val - 1.0) * 100.0:+.2f}%"


def cmd_compare(args):
  with open(args.readings, encoding="utf-8") as handle:
    doc = json.load(handle)

  host = doc.get("host") or collect_host_facts()
  nproc = args.nproc if args.nproc is not None else int(host.get("nproc") or os.cpu_count() or 1)
  config = doc.get("config", {})
  rounds = int(config.get("rounds", 4))
  entries_order = doc.get("entries_order") or list(doc["readings"].keys())
  groups_order = doc.get("groups") or []
  if not groups_order:
    for fid in entries_order:
      g = fid.split("/", 1)[0]
      if g not in groups_order:
        groups_order.append(g)

  only_base = set(doc.get("side_only", {}).get("base", []))
  only_head = set(doc.get("side_only", {}).get("head", []))

  analyzed = {}
  for fid in entries_order:
    meta = classify_entry(fid)
    raw = doc["readings"][fid]
    base_vals = raw.get("base", [])
    head_vals = raw.get("head", [])
    errors = raw.get("errors", [])

    round_ratios = []
    valid_base = []
    valid_head = []
    for idx in range(rounds):
      b_val = base_vals[idx] if idx < len(base_vals) else None
      h_val = head_vals[idx] if idx < len(head_vals) else None
      if isinstance(b_val, (int, float)) and b_val > 0:
        valid_base.append(float(b_val))
      if isinstance(h_val, (int, float)) and h_val > 0:
        valid_head.append(float(h_val))
      if (
        isinstance(b_val, (int, float)) and b_val > 0
        and isinstance(h_val, (int, float)) and h_val > 0
      ):
        round_ratios.append(float(h_val) / float(b_val))
      else:
        round_ratios.append(None)

    present_ratios = [r for r in round_ratios if r is not None]
    complete = len(present_ratios) == rounds and rounds > 0
    any_measured = len(present_ratios) > 0

    analyzed[fid] = {
      "id": fid,
      "meta": meta,
      "round_ratios": round_ratios,
      "present_ratios": present_ratios,
      "complete": complete,
      "any_measured": any_measured,
      "median_ratio": statistics.median(present_ratios) if any_measured else None,
      "base_median": statistics.median(valid_base) if valid_base else None,
      "head_median": statistics.median(valid_head) if valid_head else None,
      "only_side": "base" if fid in only_base else ("head" if fid in only_head else None),
      "errors": errors,
    }

  group_floors = {}
  group_ref_counts = {}
  for group in groups_order:
    ref_devs = []
    ref_cnt = 0
    for fid in entries_order:
      item = analyzed[fid]
      meta = item["meta"]
      if meta["group"] != group or not meta["is_reference"]:
        continue
      threads = meta["threads"]
      if threads is None or threads > nproc:
        continue
      if item["only_side"] is not None or not item["present_ratios"]:
        continue
      ref_cnt += 1
      for r in item["present_ratios"]:
        ref_devs.append(abs(r - 1.0))
    group_ref_counts[group] = ref_cnt
    group_floors[group] = max(ref_devs) if ref_devs else None

  noted_entries = []
  unmeasured_entries = []
  measured_count = 0

  for fid in entries_order:
    item = analyzed[fid]
    meta = item["meta"]
    threads = meta["threads"]
    floor = group_floors.get(meta["group"])
    noted = False

    if item["only_side"] is not None:
      status = f"{item['only_side']} side only (not compared)"
    elif not item["any_measured"]:
      why = item["errors"][0] if item["errors"] else "no round completed"
      status = f"NOT MEASURED ({why})"
      unmeasured_entries.append(fid)
    else:
      measured_count += 1
      if meta["is_reference"]:
        if not item["complete"]:
          status = f"reference (missed {rounds - len(item['present_ratios'])}/{rounds} rounds)"
        elif threads is None:
          status = "reference (unknown threads)"
        elif threads > nproc:
          status = f"reference (oversubscribed: {threads} > {nproc} vCPUs)"
        else:
          status = "reference (in group floor)"
      else:
        if not item["complete"]:
          status = f"missed {rounds - len(item['present_ratios'])}/{rounds} rounds (not noted)"
        elif threads is None:
          status = "unknown thread count (not noted)"
        elif threads > nproc:
          status = f"oversubscribed ({threads} > {nproc} vCPUs, not noted)"
        elif floor is None:
          status = "no non-oversubscribed reference in group"
        elif all((r - 1.0) > floor for r in item["round_ratios"]):
          noted = True
          status = f"NOTE: slower than group floor (±{floor * 100.0:.2f}%) in all {rounds} rounds"
        elif all((1.0 - r) > floor for r in item["round_ratios"]):
          noted = True
          status = f"NOTE: faster than group floor (±{floor * 100.0:.2f}%) in all {rounds} rounds"
        else:
          status = "within group floor"

    item["noted"] = noted
    item["status"] = status
    item["floor"] = floor
    if noted:
      noted_entries.append(fid)

  shapes_order = []
  shapes_map = {}
  for fid in entries_order:
    item = analyzed[fid]
    meta = item["meta"]
    key = (meta["group"], meta["shape"])
    if key not in shapes_map:
      shapes_order.append(key)
      shapes_map[key] = {"threads": meta["threads"], "fairlane": None, "refs": []}
    if meta["is_fairlane"] and shapes_map[key]["fairlane"] is None:
      shapes_map[key]["fairlane"] = item
    elif meta["is_reference"]:
      shapes_map[key]["refs"].append(item)

  within_vcpu_rows = []
  oversubscribed_rows = []
  for group, shape in shapes_order:
    bucket = shapes_map[(group, shape)]
    threads = bucket["threads"]
    fl = bucket["fairlane"]
    refs = bucket["refs"]
    if threads is not None and threads <= nproc:
      if fl is not None and refs:
        for ref in refs:
          fl_h = fl["head_median"]
          ref_h = ref["head_median"]
          rel = (fl_h / ref_h) if (fl_h and ref_h) else None
          within_vcpu_rows.append(
            (group, shape, threads, fl_h, ref["meta"]["subject"], ref_h, rel)
          )
    elif threads is not None and threads > nproc:
      fl_h = fl["head_median"] if fl is not None else None
      if refs:
        for ref in refs:
          ref_h = ref["head_median"]
          rel = (fl_h / ref_h) if (fl_h and ref_h) else None
          oversubscribed_rows.append(
            (group, shape, threads, fl_h, ref["meta"]["subject"], ref_h, rel)
          )
      elif fl is not None:
        oversubscribed_rows.append((group, shape, threads, fl_h, "-", None, None))

  round_secs = config.get("round_seconds") or []
  secs_note = (
    " Round durations: " + ", ".join(f"r{i + 1}={s:.1f}s" for i, s in enumerate(round_secs)) + "."
    if round_secs
    else ""
  )
  host_desc = (
    f"{host.get('os', '?')}, {host.get('arch', '?')}, CPU {host.get('cpu', '?')}, "
    f"{nproc} vCPUs, {host.get('valgrind', 'valgrind not installed')}."
  )

  print()
  print(f"concurrent throughput ({host.get('image', 'local')}): {host_desc}{secs_note}")
  print()
  print("Group reference floors (non-oversubscribed competitor entries only):")
  for group in groups_order:
    flr = group_floors[group]
    flr_str = "-" if flr is None else f"±{flr * 100.0:.2f}% (|ratio - 1| <= {flr:.4f})"
    g_notes = [
      fid for fid in noted_entries if analyzed[fid]["meta"]["group"] == group
    ]
    note_str = ", ".join(g_notes) if g_notes else "none"
    print(f"  {group:<26} refs={group_ref_counts[group]:<2d} floor={flr_str:<34} notes={note_str}")

  width = max((len(fid) for fid in entries_order), default=12)
  print()
  print(
    f"{'benchmark':<{width}}  {'thr':>3}  {'base med':>10}  {'head med':>10}  "
    f"{'head/base':>9}  {'delta':>8}  {'floor':>8}  status"
  )
  print("-" * (width + 72))
  for fid in entries_order:
    item = analyzed[fid]
    thr = "-" if item["meta"]["threads"] is None else str(item["meta"]["threads"])
    flr = "-" if item["floor"] is None else f"±{item['floor'] * 100.0:.2f}%"
    print(
      f"{fid:<{width}}  {thr:>3}  {fmt_time(item['base_median']):>10}  "
      f"{fmt_time(item['head_median']):>10}  {fmt_ratio(item['median_ratio']):>9}  "
      f"{fmt_pct(item['median_ratio']):>8}  {flr:>8}  {item['status']}"
    )

  print()
  print(f"Head against references (shapes within {nproc} vCPUs):")
  if within_vcpu_rows:
    for group, shape, thr, fl_h, ref_name, ref_h, rel in within_vcpu_rows:
      print(
        f"  {group:<24} {shape:<12} {thr:>2}t  fairlane={fmt_time(fl_h):>10}  "
        f"{ref_name:<18}={fmt_time(ref_h):>10}  fairlane/ref={fmt_ratio(rel)}"
      )
  else:
    print("  (none)")

  print()
  print(f"Oversubscribed shapes (threads > {nproc} vCPUs, OVERSUBSCRIBED, advisory only):")
  if oversubscribed_rows:
    for group, shape, thr, fl_h, ref_name, ref_h, rel in oversubscribed_rows:
      print(
        f"  OVERSUBSCRIBED ({thr}>{nproc}t)  {group:<24} {shape:<18} "
        f"fairlane={fmt_time(fl_h):>10}  ref({ref_name})={fmt_time(ref_h):>10}  "
        f"fairlane/ref={fmt_ratio(rel)}"
      )
  else:
    print("  (none)")

  if args.summary:
    with open(args.summary, "a", encoding="utf-8") as handle:
      handle.write(f"### concurrent throughput, {host.get('image', 'local')} (advisory)\n\n")
      handle.write(
        f"{host_desc} Interleaved base then head by criterion group across {rounds} rounds "
        f"(`--sample-size {config.get('sample_size', '?')} "
        f"--warm-up-time {config.get('warm_up_time', '?')} "
        f"--measurement-time {config.get('measurement_time', '?')}`).{secs_note}\n\n"
      )
      handle.write("#### Group reference floors\n\n")
      handle.write(
        "| group | non-oversubscribed refs | floor (`max |ratio - 1|`) | noted fairlane entries |\n"
      )
      handle.write("| --- | ---: | ---: | --- |\n")
      for group in groups_order:
        flr = group_floors[group]
        flr_cell = "-" if flr is None else f"±{flr * 100.0:.2f}%"
        g_notes = [
          f"`{fid}`" for fid in noted_entries if analyzed[fid]["meta"]["group"] == group
        ]
        handle.write(
          f"| `{group}` | {group_ref_counts[group]} | {flr_cell} | "
          f"{', '.join(g_notes) if g_notes else 'none'} |\n"
        )
      handle.write("\n#### Interleaved head vs base\n\n")
      handle.write(
        "| benchmark | role | threads | base median | head median | median head/base | "
        "delta | group floor | status |\n"
      )
      handle.write("| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |\n")
      for fid in entries_order:
        item = analyzed[fid]
        meta = item["meta"]
        role = "fairlane" if meta["is_fairlane"] else f"ref ({meta['subject']})"
        thr = "?" if meta["threads"] is None else str(meta["threads"])
        flr = "-" if item["floor"] is None else f"±{item['floor'] * 100.0:.2f}%"
        handle.write(
          f"| `{fid}` | {role} | {thr} | {fmt_time(item['base_median'])} | "
          f"{fmt_time(item['head_median'])} | {fmt_ratio(item['median_ratio'])} | "
          f"{fmt_pct(item['median_ratio'])} | {flr} | {item['status']} |\n"
        )

      handle.write(f"\n#### Fairlane head against references (within {nproc} vCPUs)\n\n")
      handle.write(
        "| group | shape | threads | fairlane head | reference | reference head | "
        "fairlane / reference (time) |\n"
      )
      handle.write("| --- | --- | ---: | ---: | --- | ---: | ---: |\n")
      for group, shape, thr, fl_h, ref_name, ref_h, rel in within_vcpu_rows:
        handle.write(
          f"| `{group}` | `{shape}` | {thr} | {fmt_time(fl_h)} | `{ref_name}` | "
          f"{fmt_time(ref_h)} | {fmt_ratio(rel)} |\n"
        )

      handle.write(
        f"\n#### Oversubscribed shapes (threads > {nproc} vCPUs, marked OVERSUBSCRIBED)\n\n"
      )
      handle.write(
        "| mark | group | shape | threads | fairlane head | reference | reference head | "
        "fairlane / reference (time) |\n"
      )
      handle.write("| --- | --- | --- | ---: | ---: | --- | ---: | ---: |\n")
      for group, shape, thr, fl_h, ref_name, ref_h, rel in oversubscribed_rows:
        ref_cell = "-" if ref_name == "-" else f"`{ref_name}`"
        handle.write(
          f"| OVERSUBSCRIBED ({thr} > {nproc} vCPUs) | `{group}` | `{shape}` | {thr} | "
          f"{fmt_time(fl_h)} | {ref_cell} | {fmt_time(ref_h)} | {fmt_ratio(rel)} |\n"
        )
      handle.write("\n")

  if measured_count == 0:
    write_outcome(args.outcome, "NOT MEASURED: no criterion entry completed a round")
    return 1

  pieces = [f"{measured_count}/{len(entries_order)} entries read"]
  if noted_entries:
    pieces.append(f"{len(noted_entries)} noted: {', '.join(noted_entries)}")
  else:
    pieces.append("no entry noted")
  if unmeasured_entries:
    pieces.append(f"{len(unmeasured_entries)} NOT MEASURED: {', '.join(unmeasured_entries)}")
  write_outcome(args.outcome, ", ".join(pieces))
  return 0


def main():
  parser = argparse.ArgumentParser()
  sub = parser.add_subparsers(dest="subcommand")

  p_meas = sub.add_parser("measure")
  p_meas.add_argument("--base-build", required=True)
  p_meas.add_argument("--head-build", required=True)
  p_meas.add_argument("--targets", default="throughput,lanes,latency,broadcast")
  p_meas.add_argument("--out", required=True)
  p_meas.add_argument("--rounds", type=int, default=4)
  p_meas.add_argument("--sample-size", type=int, default=10)
  p_meas.add_argument("--warm-up-time", type=float, default=1.0)
  p_meas.add_argument("--measurement-time", type=float, default=1.0)
  p_meas.add_argument("--group-timeout", type=float, default=300.0)
  p_meas.add_argument("--outcome")

  p_cmp = sub.add_parser("compare")
  p_cmp.add_argument("--readings", required=True)
  p_cmp.add_argument("--nproc", type=int)
  p_cmp.add_argument("--summary")
  p_cmp.add_argument("--outcome")

  args = parser.parse_args()
  if args.subcommand == "measure":
    return cmd_measure(args)
  if args.subcommand == "compare":
    return cmd_compare(args)
  parser.print_help(sys.stderr)
  return 2


if __name__ == "__main__":
  sys.exit(main())
