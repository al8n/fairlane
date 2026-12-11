#!/usr/bin/env python3
"""Print the executable a named cargo target was built to, out of a JSON message stream.

Cargo emits a `compiler-artifact` JSON message for every target it builds or checks freshness on,
and the `executable` field of that message is the contract that locates a `harness = false` bench
binary without guessing Cargo's internal `target/` subdirectories.

Usage:
    exe_path.py <build.json> <target-name>
"""

import json
import sys


def find_executable(stream, wanted):
  found = []
  with open(stream, encoding="utf-8") as handle:
    for line in handle:
      line = line.strip()
      if not line.startswith("{"):
        continue
      try:
        message = json.loads(line)
      except json.JSONDecodeError:
        continue
      if message.get("reason") != "compiler-artifact":
        continue
      if not message.get("executable"):
        continue
      if message.get("target", {}).get("name") == wanted:
        found.append(message["executable"])
  return found[-1] if found else None


def main():
  if len(sys.argv) != 3:
    sys.exit("usage: exe_path.py <build.json> <target-name>")
  stream, wanted = sys.argv[1], sys.argv[2]
  exe = find_executable(stream, wanted)
  if not exe:
    sys.exit(
      f"::error::no executable for target '{wanted}' in {stream}. An unsatisfied "
      "`required-features` entry makes cargo skip a target silently, so a missing artifact here "
      "means the target was never built."
    )
  print(exe)


if __name__ == "__main__":
  main()
