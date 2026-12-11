#!/usr/bin/env bash
#
# Self-test for `ci/perf/compare.py`, `ci/perf/icount.py` and `ci/perf/criterion_ab.py` over
# synthetic readings, run before anything is built.
#
# Three parts are checked from both sides (present where required, absent where forbidden):
#   1. `compare.py`: count, allocation (events and bytes, including the zero-base rule) and
#      wall-clock verdicts, spread bounds, `4n` escalations, `NOT MEASURED` refusals and host
#      headings.
#   2. `icount.py`: the callgrind output reader (`parse_callgrind`), per-iteration cost and spread
#      extraction (`per_iteration`), and escalation selection (`escalations`).
#   3. `criterion_ab.py`: group reference floors, the every-round same-side note rule, all four
#      never-noted exclusions (no non-oversubscribed reference in group, oversubscribed entry,
#      unknown thread count, missed round), and the head-vs-reference and oversubscribed tables.
#
#     ci/perf/compare_selftest.sh            # PYTHON=/usr/bin/python3 to test another interpreter

set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
python="${PYTHON:-python3}"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
failures=0

# `reading <file> [setting...]`: synthetic reading over five fairlane workloads.
reading() {
  "$python" -I -B - "$@" <<'PY'
import json, sys
path, settings = sys.argv[1], sys.argv[2:]
entries = {
    "fill_drain": ("single", 1024, 2048),
    "recv_many": ("single", 1024, 2048),
    "three_lanes_default": ("lanes", 1023, 2046),
    "broadcast_1_4": ("broadcast", 1024, 2048),
    "handoff_recv": ("async", 1024, 2048),
}
options = {"n": "10", "arch": "x86_64", "data": "1", "kind": "icount", "drop": "", "zeros": "0"}
scale, scale_hi, scale_dr, broken, spread, drspread, entry_n = {}, {}, {}, {}, {}, {}, {}
set_lo, set_hi = {}, {}
for setting in settings:
    key, value = setting.split("=", 1)
    if key in options:
        options[key] = value
    elif key.endswith("!"):
        broken[key[:-1]] = value
    elif key.endswith(".set_lo"):
        set_lo[key[:-7]] = float(value)
    elif key.endswith(".set_hi"):
        set_hi[key[:-7]] = float(value)
    elif key.endswith(".hi"):
        scale_hi[key[:-3]] = float(value)
    elif key.endswith(".dr"):
        scale_dr[key[:-3]] = float(value)
    elif key.endswith(".spread"):
        spread[key[:-7]] = float(value)
    elif key.endswith(".n"):
        entry_n[key[:-2]] = int(value)
    elif key.endswith(".drspread"):
        drspread[key[:-9]] = float(value)
    else:
        scale[key] = float(value)
n, data, zeros = int(options["n"]), options["data"] == "1", options["zeros"] == "1"
workloads = {}
for name, (family, lo_sz, hi_sz) in entries.items():
    if name == options["drop"]:
        continue
    k = scale.get(name, 1.0)
    if zeros and name != "handoff_recv":
        base_lo, base_hi = 0.0, 0.0
    else:
        base_lo, base_hi = 1024.0 if zeros else 100000.0, 2048.0 if zeros else 200000.0
    lo_val = set_lo.get(name, base_lo * k)
    hi_val = set_hi.get(name, base_hi * k * scale_hi.get(name, 1.0))
    item = {
        "family": family,
        "lo_size": lo_sz,
        "hi_size": hi_sz,
        "lo": lo_val,
        "hi": hi_val,
        "not_measured": None,
    }
    if options["kind"] == "icount":
        item.update({"lo_spread": 0.0, "hi_spread": spread.get(name, 0.0), "n": entry_n.get(name, n)})
        if name in entry_n:
            item["first"] = {"n": n, "spread": 0.4496}
        for size, ir in (("lo", 100000.0), ("hi", 200000.0)):
            item[f"{size}_dr"] = ir / 3 * k * scale_dr.get(name, 1.0) if data else None
            item[f"{size}_dw"] = ir / 5 * k if data else None
            item[f"{size}_dr_spread"] = drspread.get(name, 0.0) if size == "hi" else 0.0
            item[f"{size}_dw_spread"] = 0.0
        if name in broken:
            item.update({"lo": None, "lo_spread": None, "not_measured": broken[name]})
    workloads[name] = item

kind = options["kind"]
if kind == "icount":
    document = {
        "instrument": "icount", "unit": "Ir/iter", "iterations": n,
        "points": [n, 2 * n, 3 * n], "escalation": 4, "data": data,
        "host": {
            "image": "ubuntu-26.04", "os": "Ubuntu 26.04.1 LTS",
            "arch": options["arch"], "cpu": "AMD EPYC 7763", "valgrind": "valgrind-3.26.0",
        },
        "workloads": workloads,
    }
elif kind == "alloc-events":
    document = {"instrument": "alloc_events", "unit": "alloc/iter", "rounds": 16, "workloads": workloads}
elif kind == "alloc-bytes":
    document = {"instrument": "alloc_bytes", "unit": "bytes/iter", "rounds": 16, "workloads": workloads}
else:
    document = {"instrument": "wall_clock", "unit": "ns/iter", "rounds": 5, "workloads": workloads}

with open(path, "w", encoding="utf-8") as handle:
    json.dump(document, handle, indent=1)
PY
}

run_compare() {
  rm -f "$tmp/summary.md" "$tmp/outcome"
  set +e
  out="$("$python" -I -B "$here/compare.py" "$@" --summary "$tmp/summary.md" --outcome "$tmp/outcome" 2>&1)"
  rc=$?
  set -e
  if [ -f "$tmp/summary.md" ]; then out="$out"$'\n'"$(cat "$tmp/summary.md")"; fi
  if [ -f "$tmp/outcome" ]; then out="$out"$'\n'"outcome: $(cat "$tmp/outcome")"; fi
}

verdict() {
  local name="$1" want_exit="$2"
  if [ "$rc" -ne "$want_exit" ]; then
    echo "FAIL $name: exit $rc, expected $want_exit"
    printf '%s\n' "$out" | sed 's/^/    /'
    failures=$((failures + 1))
    return 1
  fi
}

check() {
  local name="$1" want_exit="$2" want_text="$3"
  shift 4
  run_compare "$@"
  verdict "$name" "$want_exit" || return 0
  case "$out" in
    *"$want_text"*) echo "ok   $name" ;;
    *)
      echo "FAIL $name: does not say: $want_text"
      printf '%s\n' "$out" | sed 's/^/    /'
      failures=$((failures + 1))
      ;;
  esac
}

check_absent() {
  local name="$1" want_exit="$2" forbidden="$3"
  shift 4
  run_compare "$@"
  verdict "$name" "$want_exit" || return 0
  case "$out" in
    *"$forbidden"*)
      echo "FAIL $name: says what it must not: $forbidden"
      printf '%s\n' "$out" | sed 's/^/    /'
      failures=$((failures + 1))
      ;;
    *) echo "ok   $name" ;;
  esac
}

count_args() {
  local base="$1" head="$2"
  shift 2
  printf '%s\n' --kind icount --base "$tmp/$base.json" --head "$tmp/$head.json" \
    --threshold 1.0 --ratio-tolerance 0.15 --spread-share 0.25 "$@"
}

# ── Part 1: `compare.py` ──────────────────────────────────────────────────────────────────────

reading "$tmp/base.json"
reading "$tmp/same.json"
reading "$tmp/down.json" fill_drain=0.9
reading "$tmp/up2.json" fill_drain=1.02
reading "$tmp/up08.json" fill_drain=1.008
reading "$tmp/law.json" fill_drain.hi=1.2
reading "$tmp/broken.json" "recv_many!=head side, lo: callgrind exited 101 at n=20"
reading "$tmp/n16.json" n=16
reading "$tmp/short.json" drop=fill_drain
reading "$tmp/dr.json" recv_many.dr=1.05
reading "$tmp/ironly.json" data=0
reading "$tmp/arm.json" arch=aarch64
reading "$tmp/arm_base.json" arch=aarch64
reading "$tmp/spread_wide.json" fill_drain.spread=0.44958345
reading "$tmp/spread_ok.json" fill_drain.spread=0.18051854
reading "$tmp/drspread.json" recv_many.dr=1.05 recv_many.drspread=0.3
reading "$tmp/again_base.json" fill_drain.n=40
reading "$tmp/again_ok.json" fill_drain.n=40 fill_drain.spread=0.1124
reading "$tmp/again_wide.json" fill_drain.n=40 fill_drain.spread=0.3

# Allocation readings with zero-base workloads (`fill_drain`, `recv_many`, `three_lanes_default`,
# `broadcast_1_4` at 0; `handoff_recv` at 1024 / 2048).
reading "$tmp/alloc_base.json" kind=alloc-events zeros=1
reading "$tmp/alloc_same.json" kind=alloc-events zeros=1
reading "$tmp/alloc_zero_to_pos.json" kind=alloc-events zeros=1 recv_many.set_lo=32 recv_many.set_hi=64
reading "$tmp/alloc_zero_hi_only.json" kind=alloc-events zeros=1 recv_many.set_hi=64
reading "$tmp/alloc_pos_to_zero.json" kind=alloc-events zeros=1 handoff_recv.set_lo=0 handoff_recv.set_hi=0
reading "$tmp/bytes_base.json" kind=alloc-bytes zeros=1
reading "$tmp/bytes_up.json" kind=alloc-bytes zeros=1 handoff_recv=1.05

check "identical counts pass" 0 "no workload over its threshold" -- $(count_args base same)
check "an improvement passes and is reported" 0 "-10.000%" -- $(count_args base down)
check "a regression over +1% fails" 1 "::error::fill_drain (icount)" -- $(count_args base up2)
check "the failure names Ir/iter" 1 "Ir/iter" -- $(count_args base up2)
check_absent "no Perf-accept trailer is suggested" 1 "Perf-accept:" -- $(count_args base up2)
check "a regression under +1% passes" 0 "no workload over its threshold" -- $(count_args base up08)
check "a per-doubling ratio jump fails as LAW CHANGED" 1 "LAW CHANGED" -- $(count_args base law)

# Zero-base allocation rule.
check "alloc 0 -> 0 passes with no ratio read" 0 "no workload over its threshold" -- \
  --kind alloc-events --base "$tmp/alloc_base.json" --head "$tmp/alloc_same.json" \
  --threshold 1.0 --ratio-tolerance 0.15
check "alloc 0 -> 0 prints - for ratios" 0 '| `recv_many` | single | 0 | 0 | 0 | 0 | +0.000% | +0.000% | - | - | ok |' -- \
  --kind alloc-events --base "$tmp/alloc_base.json" --head "$tmp/alloc_same.json" \
  --threshold 1.0 --ratio-tolerance 0.15
check "alloc 0 -> nonzero fails as REGRESSION" 1 "::error::recv_many (alloc-events)" -- \
  --kind alloc-events --base "$tmp/alloc_base.json" --head "$tmp/alloc_zero_to_pos.json" \
  --threshold 1.0 --ratio-tolerance 0.15
check "alloc 0 -> nonzero does not read a ratio delta" 1 "ratio unavailable (the small size read zero)" -- \
  --kind alloc-events --base "$tmp/alloc_base.json" --head "$tmp/alloc_zero_to_pos.json" \
  --threshold 1.0 --ratio-tolerance 0.15
check_absent "alloc 0 -> nonzero is not called LAW CHANGED" 1 "LAW CHANGED" -- \
  --kind alloc-events --base "$tmp/alloc_base.json" --head "$tmp/alloc_zero_to_pos.json" \
  --threshold 1.0 --ratio-tolerance 0.15
check "alloc 0 -> nonzero at hi alone fails" 1 "::error::recv_many (alloc-events)" -- \
  --kind alloc-events --base "$tmp/alloc_base.json" --head "$tmp/alloc_zero_hi_only.json" \
  --threshold 1.0 --ratio-tolerance 0.15
check "alloc nonzero -> 0 improvement passes" 0 "-100.000%" -- \
  --kind alloc-events --base "$tmp/alloc_base.json" --head "$tmp/alloc_pos_to_zero.json" \
  --threshold 1.0 --ratio-tolerance 0.15
check "alloc-bytes regression fails with bytes/iter" 1 "bytes/iter" -- \
  --kind alloc-bytes --base "$tmp/bytes_base.json" --head "$tmp/bytes_up.json" \
  --threshold 1.0 --ratio-tolerance 0.15

# NOT MEASURED and comparability refusals.
check "a workload NOT MEASURED fails" 1 "::error::recv_many (icount): NOT MEASURED" -- \
  $(count_args base broken)
check "and names its side" 1 "head side, lo: callgrind exited 101" -- $(count_args base broken)
check "and stays in the table" 1 '| `recv_many` | single | - |' -- $(count_args base broken)
check "and is in the outcome" 1 "outcome: 1 of 5 NOT MEASURED: recv_many" -- \
  $(count_args base broken)
check "two sides read at different iterations are refused" 1 \
  "outcome: NOT MEASURED: the two sides were read at different iterations (10 vs 16)" -- \
  $(count_args base n16)
check "a workload set mismatch is refused" 1 "outcome: NOT MEASURED: the two sides measured" -- \
  $(count_args base short)
check "a count refuses multiple files on one side" 1 "a count is read once on each side" -- \
  --kind icount --base "$tmp/base.json,$tmp/same.json" --head "$tmp/same.json" \
  --threshold 1.0 --ratio-tolerance 0.15

# Spread bounds and `4n` escalations.
check "a reading spread past 0.25% is NOT MEASURED" 1 \
  "::error::fill_drain (icount): NOT MEASURED" -- $(count_args base spread_wide)
check "and explains the spread bound" 1 \
  "head side, hi: its halves read 0.450% apart at n=10, past the 0.25% a reading against the +1% line may spread" \
  -- $(count_args base spread_wide)
check "a spread under 0.25% passes" 0 "no workload over its threshold" -- \
  $(count_args base spread_ok)
check "and the table shows n and spread" 0 '| 2.000 | 2.000 | 10 | 0.181% | ok |' -- \
  $(count_args base spread_ok)
check "a Dr reading spread past the bound is hidden" 0 \
  '| `recv_many` | +5.000% | - | +0.000% | +0.000% | +3.125% | - |' -- $(count_args base drspread)
check "an escalated reading under its bound at n=40 passes" 0 "no workload over its threshold" -- \
  $(count_args again_base again_ok)
check "and prints n = 40" 0 '| 2.000 | 2.000 | 40 | 0.112% | ok |' -- \
  $(count_args again_base again_ok)
check "an escalated reading still past its bound is NOT MEASURED" 1 \
  "head side, hi: its halves read 0.300% apart at n=40, after 0.450% at n=10, past the 0.25%" -- \
  $(count_args again_base again_wide)
check "two sides at different per-workload n are refused" 1 \
  "the two sides read it at different n (10 and 40)" -- $(count_args base again_ok)

# Advisory reads & writes and table headings.
check "reads and writes table is shown" 0 "#### Reads and writes, advisory" -- $(count_args base dr)
check "instructions-only run says so" 0 "**Instructions only**" -- $(count_args ironly ironly)
check_absent "and omits the reads and writes table" 0 "Reads and writes, advisory" -- \
  $(count_args ironly ironly)
check "heading names image, OS, arch, CPU and valgrind" 0 \
  "Ubuntu 26.04.1 LTS, x86_64, CPU AMD EPYC 7763, valgrind-3.26.0" -- $(count_args base same)
check "ARM heading names aarch64" 0 \
  "Ubuntu 26.04.1 LTS, aarch64, CPU AMD EPYC 7763, valgrind-3.26.0" -- $(count_args arm_base arm)

# ── Part 2: `icount.py` callgrind reader, `per_iteration`, and `escalations` ─────────────────

callgrind_file() {
  {
    printf '# callgrind format\nversion: 1\ncreator: callgrind-3.26.0\n'
    printf 'events: Ir Dr Dw I1mr D1mr D1mw ILmr DLmr DLmw\n'
    printf 'summary: %s\n\n\nfn=(1) main\n16 %s\n' "$2" "$2"
    if [ "$3" != none ]; then
      printf 'totals: %s\n' "$3"
    fi
  } > "$1"
}

read_check() {
  local name="$1" want="$2" got
  set +e
  got="$("$python" -I -B -c '
import sys
sys.path.insert(0, sys.argv[1])
import icount
try:
    print(icount.parse_callgrind(sys.argv[2])["Ir"])
except ValueError as error:
    print(f"refused: {error}")
' "$here" "$3" 2>&1)"
  set -e
  case "$want:$got" in
    "refused:refused: "* | "$got:$got") echo "ok   $name" ;;
    *)
      echo "FAIL $name: read $got, expected $want"
      failures=$((failures + 1))
      ;;
  esac
}

x86_small="63499790 17351860 10981110 247175 477544 123896 5647 2729 25054"
x86_large="63499792 17351860 10981110 247175 477544 123896 5647 2729 25054"
arm_small="58698820 15700261 10322629 625841 605466 175858 21029 418552 109501"
arm_large="58698830 15700262 10322631 625843 605466 175858 21031 418552 109501"
callgrind_file "$tmp/x86.out" "$x86_small" "$x86_large"
callgrind_file "$tmp/arm.out" "$arm_small" "$arm_large"
callgrind_file "$tmp/x86_reversed.out" "$x86_large" "$x86_small"
callgrind_file "$tmp/arm_reversed.out" "$arm_large" "$arm_small"
callgrind_file "$tmp/cut.out" "$x86_small" none
callgrind_file "$tmp/far.out" "$x86_small" \
  "63500790 17351860 10981110 247175 477544 123896 5647 2729 25054"
callgrind_file "$tmp/edge.out" "$x86_small" \
  "63499854 17351924 10981174 247239 477608 123960 5711 2793 25118"
callgrind_file "$tmp/garbled.out" "$x86_small" \
  "6349x792 17351860 10981110 247175 477544 123896 5647 2729 25054"
callgrind_file "$tmp/long.out" "$x86_small" "$x86_large 7"
callgrind_file "$tmp/short.out" "63499790 17351860" "63499792 17351860"
{ cat "$tmp/x86.out"; printf 'summary: %s\n' "$x86_small"; } > "$tmp/twice.out"
printf 'events: Ir\ntotals: 5\n' > "$tmp/nosummary.out"

read_check "x86 callgrind lines, 2 Ir apart, read summary:" 63499790 "$tmp/x86.out"
read_check "aarch64 callgrind lines read summary:" 58698820 "$tmp/arm.out"
read_check "x86 reversed summary/totals read too" 63499792 "$tmp/x86_reversed.out"
read_check "aarch64 reversed summary/totals read too" 58698830 "$tmp/arm_reversed.out"
read_check "gap of TOTALS_SLACK exactly is accepted" 63499790 "$tmp/edge.out"
read_check "trailing events omitted read as zero" 63499790 "$tmp/short.out"
read_check "file without totals: was cut short and is refused" refused "$tmp/cut.out"
read_check "totals: far from summary: is refused" refused "$tmp/far.out"
read_check "garbled integer is refused" refused "$tmp/garbled.out"
read_check "more numbers than events are refused" refused "$tmp/long.out"
read_check "duplicate summary: line is refused" refused "$tmp/twice.out"
read_check "missing summary: line is refused" refused "$tmp/nosummary.out"

iteration_check() {
  local name="$1" want="$2" got
  shift 2
  set +e
  got="$("$python" -I -B -c '
import sys
sys.path.insert(0, sys.argv[1])
import icount
cost, spread, why = icount.per_iteration("Ir", [{"Ir": int(total)} for total in sys.argv[2:]], 10)
print(f"refused: {why}" if why else f"{cost:.2f} {spread:.4f}")
' "$here" "$@" 2>&1)"
  set -e
  case "$want:$got" in
    "refused:refused: "* | "$got:$got") echo "ok   $name" ;;
    *)
      echo "FAIL $name: read $got, expected $want"
      failures=$((failures + 1))
      ;;
  esac
}

iteration_check "straight line has 0.0000 spread" "3634726.00 0.0000" \
  40610022 76957282 113304542 40610022
iteration_check "longest baseline with slight spread" "5499546.05 0.1805" \
  63499811 118445633 173490732 63499811
iteration_check "repeat at n differing by 4 Ir is refused" refused \
  263104785 520308970 777520635 263104789
iteration_check "count not growing from 2n to 3n is refused" refused 100 200 200 100
iteration_check "escalated 3-point reading without repeat succeeds" "20.00 0.0000" 100 300 500

escalation_check() {
  local name="$1" want="$2" got
  shift 2
  set +e
  got="$("$python" -I -B -c '
import sys
sys.path.insert(0, sys.argv[1])
import icount
from compare import spread_bound
head = {}
for spec in sys.argv[2:]:
    name, lo, hi, *refused = spec.split(":")
    head[name] = {"lo_spread": float(lo), "hi_spread": float(hi),
                  "not_measured": "refused" if refused else None}
base = {name: dict(entry, not_measured=None) for name, entry in head.items()}
bound = spread_bound(1.0, 0.25)[0]
again = icount.escalations({"head": head, "base": base}, lambda _n: bound)
print(",".join(again) or "none")
' "$here" "$@" 2>&1)"
  set -e
  if [ "$got" = "$want" ]; then
    echo "ok   $name"
  else
    echo "FAIL $name: read again $got, expected $want"
    failures=$((failures + 1))
  fi
}

escalation_check "spread > 0.25% is escalated, <= 0.25% is not" \
  "handoff_recv" handoff_recv:0.4496:0.1449 fill_drain:0.1805:0.0824 broadcast_1_4:0.0054:0.2113
escalation_check "already NOT MEASURED entry is not escalated" "none" \
  handoff_recv:0.9:0.9:refused

# ── Part 3: `criterion_ab.py` floor and note rule, checked from both sides ───────────────────
#
# Builds synthetic 4-round `readings.json` covering:
#   - `s1_one_to_one` (refs at ±5.00% floor: crossbeam 1.05 in r1, flume 0.96 in r2);
#   - `s4_ping_pong` (refs at ±3.00% floor);
#   - `s7_two_steps` (no competitor reference at all);
#   - `s8_urgent_behind_a_flood` (competitor references exist, all 6 threads -> oversubscribed at 4 vCPUs);
#   - `fan_out_u64` (1:1 at 2 threads, 1:4 at 5 threads -> oversubscribed at 4 vCPUs, not at 8 vCPUs);
#   - `s1_one_to_one/fairlane/mystery_shape` (unknown shape thread count).

concurrent_reading() {
  "$python" -I -B - "$@" <<'PY'
import json, sys
path = sys.argv[1]
overrides = {}
for arg in sys.argv[2:]:
    k, v = arg.split("=", 1)
    overrides[k] = [None if x == "none" else float(x) for x in v.split(",")]

base_ns = 1000000.0
defaults = {
    "s1_one_to_one/fairlane/blocking": [1.00, 1.00, 1.00, 1.00],
    "s1_one_to_one/crossbeam-channel/blocking": [1.05, 1.01, 0.99, 1.00],
    "s1_one_to_one/flume/blocking": [1.00, 0.96, 1.02, 1.01],
    "s1_one_to_one/fairlane/mystery_shape": [1.00, 1.00, 1.00, 1.00],
    "s4_ping_pong/fairlane": [1.00, 1.00, 1.00, 1.00],
    "s4_ping_pong/crossbeam-channel": [1.03, 0.98, 1.01, 1.00],
    "s7_two_steps/send": [1.00, 1.00, 1.00, 1.00],
    "s8_urgent_behind_a_flood/fairlane/express": [1.00, 1.00, 1.00, 1.00],
    "s8_urgent_behind_a_flood/flume/selector": [1.02, 1.01, 0.99, 1.00],
    "fan_out_u64/fairlane/1:1": [1.00, 1.00, 1.00, 1.00],
    "fan_out_u64/tokio-broadcast/1:1": [1.03, 0.99, 1.01, 1.00],
    "fan_out_u64/fairlane/1:4": [1.00, 1.00, 1.00, 1.00],
    "fan_out_u64/tokio-broadcast/1:4": [1.20, 1.00, 1.00, 1.00],
}
defaults.update(overrides)

entries_order = list(defaults.keys())
groups = []
for fid in entries_order:
    g = fid.split("/", 1)[0]
    if g not in groups:
        groups.append(g)

readings = {}
for fid, ratios in defaults.items():
    b_list, h_list, errs = [], [], []
    for idx, r in enumerate(ratios):
        if r is None:
            b_list.append(base_ns)
            h_list.append(None)
            errs.append(f"round {idx + 1} head timed out")
        else:
            b_list.append(base_ns)
            h_list.append(base_ns * r)
    readings[fid] = {"base": b_list, "head": h_list, "errors": errs}

doc = {
    "instrument": "concurrent",
    "unit": "ns/iter",
    "host": {
        "image": "ubuntu-latest",
        "os": "Ubuntu 24.04 LTS",
        "arch": "x86_64",
        "cpu": "AMD EPYC 7763",
        "valgrind": "valgrind not installed",
        "nproc": 4,
    },
    "config": {
        "rounds": 4,
        "sample_size": 10,
        "warm_up_time": 1.0,
        "measurement_time": 1.0,
        "group_timeout": 300.0,
        "round_seconds": [12.3, 12.1, 12.4, 12.2],
    },
    "groups": groups,
    "entries_order": entries_order,
    "side_only": {"base": [], "head": []},
    "readings": readings,
}
with open(path, "w", encoding="utf-8") as handle:
    json.dump(doc, handle, indent=1)
PY
}

run_concurrent() {
  rm -f "$tmp/c_summary.md" "$tmp/c_outcome"
  set +e
  out="$("$python" -I -B "$here/criterion_ab.py" compare "$@" \
    --summary "$tmp/c_summary.md" --outcome "$tmp/c_outcome" 2>&1)"
  rc=$?
  set -e
  if [ -f "$tmp/c_summary.md" ]; then out="$out"$'\n'"$(cat "$tmp/c_summary.md")"; fi
  if [ -f "$tmp/c_outcome" ]; then out="$out"$'\n'"outcome: $(cat "$tmp/c_outcome")"; fi
}

ccheck() {
  local name="$1" want_exit="$2" want_text="$3"
  shift 4
  run_concurrent "$@"
  verdict "$name" "$want_exit" || return 0
  case "$out" in
    *"$want_text"*) echo "ok   $name" ;;
    *)
      echo "FAIL $name: does not say: $want_text"
      printf '%s\n' "$out" | sed 's/^/    /'
      failures=$((failures + 1))
      ;;
  esac
}

ccheck_absent() {
  local name="$1" want_exit="$2" forbidden="$3"
  shift 4
  run_concurrent "$@"
  verdict "$name" "$want_exit" || return 0
  case "$out" in
    *"$forbidden"*)
      echo "FAIL $name: says what it must not: $forbidden"
      printf '%s\n' "$out" | sed 's/^/    /'
      failures=$((failures + 1))
      ;;
    *) echo "ok   $name" ;;
  esac
}

# 1. Baseline: no entry beyond floor -> no note, and oversubscribed ref (`fan_out_u64/tokio-broadcast/1:4`
#    at 1.20 on 5 threads > 4 vCPUs) is excluded from `fan_out_u64`'s floor (which stays ±3.00% from 1:1).
concurrent_reading "$tmp/c_clean.json"
ccheck "concurrent clean run notes nothing" 0 "no entry noted" -- \
  --readings "$tmp/c_clean.json" --nproc 4
ccheck_absent "concurrent clean run emits no NOTE:" 0 "NOTE:" -- \
  --readings "$tmp/c_clean.json" --nproc 4
ccheck "oversubscribed reference does not inflate group floor" 0 "| \`fan_out_u64\` | 1 | ±3.00% |" -- \
  --readings "$tmp/c_clean.json" --nproc 4
ccheck "head against references table is emitted" 0 "#### Fairlane head against references (within 4 vCPUs)" -- \
  --readings "$tmp/c_clean.json" --nproc 4
ccheck "oversubscribed shapes table marks OVERSUBSCRIBED" 0 "| OVERSUBSCRIBED (5 > 4 vCPUs) | \`fan_out_u64\` | \`1:4\` |" -- \
  --readings "$tmp/c_clean.json" --nproc 4

# 2. Every round beyond floor on the slower side -> NOTED.
concurrent_reading "$tmp/c_slower_all.json" "s1_one_to_one/fairlane/blocking=1.08,1.07,1.09,1.06"
ccheck "every round slower than floor is noted" 0 \
  "NOTE: slower than group floor (±5.00%) in all 4 rounds" -- \
  --readings "$tmp/c_slower_all.json" --nproc 4
ccheck "and named in outcome" 0 "1 noted: s1_one_to_one/fairlane/blocking" -- \
  --readings "$tmp/c_slower_all.json" --nproc 4

# 3. Every round beyond floor on the faster side -> NOTED.
concurrent_reading "$tmp/c_faster_all.json" "s1_one_to_one/fairlane/blocking=0.92,0.93,0.91,0.94"
ccheck "every round faster than floor is noted" 0 \
  "NOTE: faster than group floor (±5.00%) in all 4 rounds" -- \
  --readings "$tmp/c_faster_all.json" --nproc 4

# 4. Three rounds beyond floor, one round within floor -> NOT noted.
concurrent_reading "$tmp/c_one_inside.json" "s1_one_to_one/fairlane/blocking=1.08,1.07,1.04,1.09"
ccheck_absent "one round inside floor prevents a note" 0 "NOTE:" -- \
  --readings "$tmp/c_one_inside.json" --nproc 4
ccheck "outcome reports no entry noted when one round is inside" 0 "no entry noted" -- \
  --readings "$tmp/c_one_inside.json" --nproc 4

# 5. Every round beyond floor, but on opposite sides (3 slower, 1 faster) -> NOT noted.
concurrent_reading "$tmp/c_mixed_sign.json" "s1_one_to_one/fairlane/blocking=1.08,1.07,0.92,1.09"
ccheck_absent "opposite-side rounds beyond floor are not noted" 0 "NOTE:" -- \
  --readings "$tmp/c_mixed_sign.json" --nproc 4

# 6. Never noted: group with no reference (`s7_two_steps`), or group whose only references are
#    oversubscribed (`s8_urgent_behind_a_flood` on 4 vCPUs, 6 threads).
concurrent_reading "$tmp/c_noref.json" \
  "s7_two_steps/send=1.50,1.50,1.50,1.50" \
  "s8_urgent_behind_a_flood/fairlane/express=1.50,1.50,1.50,1.50"
ccheck_absent "group without non-oversubscribed reference is never noted" 0 "NOTE:" -- \
  --readings "$tmp/c_noref.json" --nproc 4

# 7. Never noted: oversubscribed fairlane entry (`fan_out_u64/fairlane/1:4`, 5 threads > 4 vCPUs)
#    inside a group that DOES have a floor (`±3.00%` from `1:1`). On 8 vCPUs, it IS noted.
concurrent_reading "$tmp/c_oversub.json" "fan_out_u64/fairlane/1:4=1.35,1.35,1.35,1.35"
ccheck_absent "oversubscribed fairlane entry is never noted on 4 vCPUs" 0 "NOTE:" -- \
  --readings "$tmp/c_oversub.json" --nproc 4
ccheck "same entry IS noted when runner has 8 vCPUs (not oversubscribed)" 0 \
  "1 noted: fan_out_u64/fairlane/1:4" -- \
  --readings "$tmp/c_oversub.json" --nproc 8

# 8. Never noted: unknown shape thread count (`s1_one_to_one/fairlane/mystery_shape`), while still
#    kept in the table.
concurrent_reading "$tmp/c_unknown_thr.json" "s1_one_to_one/fairlane/mystery_shape=1.40,1.40,1.40,1.40"
ccheck_absent "unknown thread-count entry is never noted" 0 "NOTE:" -- \
  --readings "$tmp/c_unknown_thr.json" --nproc 4
ccheck "unknown thread-count entry stays in table" 0 \
  "| \`s1_one_to_one/fairlane/mystery_shape\` | fairlane | ? |" -- \
  --readings "$tmp/c_unknown_thr.json" --nproc 4

# 9. Never noted: entry that missed a round (`s4_ping_pong/fairlane` timed out in round 4).
concurrent_reading "$tmp/c_missed_round.json" "s4_ping_pong/fairlane=1.40,1.40,1.40,none"
ccheck_absent "entry that missed a round is never noted" 0 "NOTE:" -- \
  --readings "$tmp/c_missed_round.json" --nproc 4
ccheck "missed round is shown in table status" 0 "missed 1/4 rounds (not noted)" -- \
  --readings "$tmp/c_missed_round.json" --nproc 4

# 10. Verify all 97 benchmark IDs of `fairlane-bench` at `main` have known thread counts, and that
#     on 4 vCPUs (`nproc = 4`) exactly 12 of the 44 fairlane entries are non-oversubscribed.
set +e
shape_audit="$("$python" -I -B - "$here" <<'PY' 2>&1
import sys
sys.path.insert(0, sys.argv[1])
import criterion_ab as conc

ids = []
# throughput.rs (37)
for sub in ("fairlane", "crossbeam-channel", "flume", "kanal"):
    ids.append(f"s1_one_to_one/{sub}/blocking")
for sub in ("fairlane", "tokio-mpsc", "async-channel", "flume", "kanal"):
    ids.append(f"s1_one_to_one/{sub}/awaited")
ids.append("s1_one_to_one/fairlane/awaited_into_blocking")
for n in (4, 16):
    for sub in ("fairlane", "crossbeam-channel", "flume", "kanal", "tokio-mpsc"):
        ids.append(f"s2_many_to_one/{sub}/{n}")
for shape in ("1:4", "4:4", "16:16"):
    for sub in ("fairlane", "crossbeam-channel", "flume", "kanal", "async-channel"):
        ids.append(f"s3_many_receivers/{sub}/{shape}")
ids.extend(["s7_two_steps/send", "s7_two_steps/reserve_then_send"])
# lanes.rs (13)
for shape in ("4:1", "4:4"):
    for kind in ("two/strict", "two/default", "three/strict", "three/default"):
        ids.append(f"s5_lanes_saturated/{kind}/{shape}")
ids.extend(["s6_batches/recv_many_32", "s6_batches/recv"])
ids.extend([
    "s8_urgent_behind_a_flood/fairlane/express",
    "s8_urgent_behind_a_flood/flume/selector",
    "s8_urgent_behind_a_flood/async-channel/biased_or",
])
# latency.rs (5)
for sub in ("fairlane", "async-channel", "crossbeam-channel", "kanal", "flume"):
    ids.append(f"s4_ping_pong/{sub}")
# broadcast.rs (42)
for grp in ("fan_out_u64", "fan_out_arc"):
    for p in (1, 4):
        for s in (1, 2, 4, 8, 16):
            ids.append(f"{grp}/fairlane/{p}:{s}")
            ids.append(f"{grp}/tokio-broadcast/{p}:{s}")
ids.extend(["fan_out_snapshot_lock/broadcast", "fan_out_snapshot_lock/channel"])

assert len(ids) == 97, f"expected 97 ids, got {len(ids)}"
unknown = [i for i in ids if conc.classify_entry(i)["threads"] is None]
assert not unknown, f"unknown thread counts: {unknown}"
fl = [i for i in ids if conc.classify_entry(i)["is_fairlane"]]
assert len(fl) == 44, f"expected 44 fairlane ids, got {len(fl)}"
fl_within_4 = [i for i in fl if conc.classify_entry(i)["threads"] <= 4]
assert len(fl_within_4) == 12, f"expected 12 non-oversubscribed fairlane ids on 4 vCPUs, got {len(fl_within_4)}: {fl_within_4}"
print("ok")
PY
)"
rc=$?
set -e
if [ "$rc" -eq 0 ] && [ "$shape_audit" = "ok" ]; then
  echo "ok   all 97 main criterion IDs classify with 44 fairlane entries and 12 within 4 vCPUs"
else
  echo "FAIL criterion shape table audit: $shape_audit"
  failures=$((failures + 1))
fi

if [ "$failures" -ne 0 ]; then
  echo "::error::perf self-test: $failures case(s) failed"
  exit 1
fi
echo "perf self-test: all cases behaved as required"
