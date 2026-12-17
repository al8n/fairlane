#!/usr/bin/env python3
"""Inspect and verify the two trees of a perf comparison.

`ci/perf/run.sh` builds two trees: the head's, and the base revision's own tree with the head's
`fairlane-bench` workspace member laid over it. This script checks the five properties that come
before and beside a measurement:

  instrument  verify `fairlane-bench` is an isolated member on both sides, verify no bench target
              reaches outside that member at compile time, and list every file of the member
  profile     check whether the two trees declare a build-profile key the script's pin cannot reach
  lock        report which packages the two sides resolved differently
  compiled    verify that a side's build compiled its own workspace packages and named bench targets
  features    report which features each side compiled its workspace packages with

Usage:
    sides.py instrument <head-root> <head-metadata> <base-root> <base-metadata> <package>
                        <target>...
    sides.py profile <base-root> <head-root> <pinned-key>...
    sides.py lock <base-lock> <head-lock>
    sides.py compiled <side> <root> <build.json> <bench-target>...
    sides.py features <base-root> <base-build.json> <head-root> <head-build.json>

Exit status 3 means the two revisions are not comparable (or for `compiled`, that a package was
taken from cache as fresh rather than compiled); 1 is any other refusal; 2 is a usage error.
Compatible with Python 3.9+.
"""

import json
import os
import re
import sys

NOT_COMPARABLE = 3


class Refusal(Exception):
  """A hard error in the head tree or build inputs."""


# ── instrument ───────────────────────────────────────────────────────────────────────────────
#
# Unlike `smear`, whose bench targets live inside the library package itself, `fairlane-bench` is a
# standalone workspace member (`publish = false`) and no library package depends on it. Laying the
# whole `fairlane-bench` member over the base tree therefore leaves the base's library manifests
# (`Cargo.toml`, `fairlane/Cargo.toml` and `fairlane-derive/Cargo.toml`) and library sources
# untouched, while letting any base revision whose library API compiles the head's benches serve as
# a base — even revisions written before `solo` existed.
#
# Two invariants keep that sound and are checked on every run rather than assumed:
#   1. both trees declare `<package>` at the same member directory, and no other workspace package
#      in either tree depends on `<package>`;
#   2. every bench target declared in `<package>` at the head reaches only files inside that member
#      directory at compile time (no `include!`, and no `#[path]` or `include_str!`/`include_bytes!`
#      escaping `<package>/`).

TOKEN = re.compile(
  r"""
    (?P<newline>\n)
  | (?P<space>[^\S\n]+)
  | (?P<line_comment>//[^\n]*)
  | (?P<block_comment>/\*)
  | (?P<raw_string>[bc]?r(?P<hashes>\#*)")
  | (?P<string>[bc]?")
  | (?P<char>'(?:[^'\\\n]|\\(?:x[0-9a-fA-F]{2}|u\{[0-9a-fA-F_]{1,8}\}|.))')
  | (?P<lifetime>'[A-Za-z_][A-Za-z0-9_]*)
  | (?P<ident>[A-Za-z_][A-Za-z0-9_]*)
  | (?P<number>[0-9][A-Za-z0-9_]*)
  | (?P<punct>.)
  """,
  re.VERBOSE | re.DOTALL,
)
STRING_BODY = re.compile(r'(?:[^"\\]|\\.)*"', re.DOTALL)
INCLUDES = ("include_str", "include_bytes")


def lex(where, text):
  tokens, i, line = [], 0, 1
  while i < len(text):
    match = TOKEN.match(text, i)
    kind = match.lastgroup
    if kind == "hashes":
      kind = "raw_string"
    if kind == "newline":
      line += 1
      i = match.end()
    elif kind in ("space", "line_comment"):
      i = match.end()
    elif kind == "block_comment":
      depth, j = 1, match.end()
      while depth:
        if j >= len(text):
          raise Refusal(f"{where}:{line}: unterminated block comment")
        if text.startswith("/*", j):
          depth, j = depth + 1, j + 2
        elif text.startswith("*/", j):
          depth, j = depth - 1, j + 2
        else:
          j += 1
      line += text.count("\n", i, j)
      i = j
    elif kind == "raw_string":
      close = '"' + match.group("hashes")
      end = text.find(close, match.end())
      if end < 0:
        raise Refusal(f"{where}:{line}: unterminated raw string")
      tokens.append(("string", text[match.end():end], line))
      line += text.count("\n", i, end)
      i = end + len(close)
    elif kind == "string":
      body = STRING_BODY.match(text, match.end())
      if not body:
        raise Refusal(f"{where}:{line}: unterminated string")
      tokens.append(("string", text[match.end():body.end() - 1], line))
      line += text.count("\n", i, body.end())
      i = body.end()
    else:
      tokens.append((kind, match.group(), line))
      i = match.end()
  return tokens


def _is(token, kind, value=None):
  return token is not None and token[0] == kind and (value is None or token[1] == value)


def _at(tokens, i):
  return tokens[i] if 0 <= i < len(tokens) else None


def _closing(tokens, i, opening, closing):
  depth = 0
  for j in range(i, len(tokens)):
    if _is(tokens[j], "punct", opening):
      depth += 1
    elif _is(tokens[j], "punct", closing):
      depth -= 1
      if depth == 0:
        return j
  raise Refusal(f"line {tokens[i][2]}: unbalanced `{opening}`")


def _attribute(tokens, i):
  if not _is(_at(tokens, i), "punct", "#"):
    return None
  inner = _is(_at(tokens, i + 1), "punct", "!")
  start = i + 2 if inner else i + 1
  if not _is(_at(tokens, start), "punct", "["):
    return None
  return inner, start, _closing(tokens, start, "[", "]")


def scan(where, text):
  tokens = lex(where, text)
  found, consumed, depth, i = [], set(), 0, 0
  while i < len(tokens):
    kind, value, line = tokens[i]
    here = f"{where}:{line}"
    attribute = _attribute(tokens, i)
    if kind == "punct" and value in "{}":
      depth += 1 if value == "{" else -1
    elif attribute is not None:
      inner, start, end = attribute
      body = tokens[start + 1:end]
      names_path = any(
        _is(token, "ident", "path") and _is(_at(body, k + 1), "punct", "=")
        for k, token in enumerate(body)
      )
      if names_path:
        exact = (
          not inner and len(body) == 3 and _is(body[0], "ident", "path")
          and _is(body[1], "punct", "=") and _is(body[2], "string")
        )
        if not exact:
          raise Refusal(f"{here}: a `path` attribute in a form this scanner does not follow")
        k = end + 1
        while _attribute(tokens, k) is not None:
          k = _attribute(tokens, k)[2] + 1
        if _is(_at(tokens, k), "ident", "pub"):
          k += 1
          if _is(_at(tokens, k), "punct", "("):
            k = _closing(tokens, k, "(", ")") + 1
        if not (
          _is(_at(tokens, k), "ident", "mod") and _is(_at(tokens, k + 1), "ident")
          and _is(_at(tokens, k + 2), "punct", ";") and depth == 0
        ):
          raise Refusal(f"{here}: `#[path]` on something other than a top-level out-of-line `mod`")
        found.append(("mod", tokens[k + 1][1], body[2][1], line))
        consumed.add(k)
    elif kind == "ident" and value == "include" and _is(_at(tokens, i + 1), "punct", "!"):
      raise Refusal(f"{here}: `include!` splices a file this scanner does not follow")
    elif kind == "ident" and value in INCLUDES:
      opening = _at(tokens, i + 2)
      closing = {"(": ")", "[": "]", "{": "}"}.get(opening[1]) if _is(opening, "punct") else None
      literal = _at(tokens, i + 3)
      after = i + 5 if _is(_at(tokens, i + 4), "punct", ",") else i + 4
      if not (
        _is(_at(tokens, i + 1), "punct", "!") and closing and _is(literal, "string")
        and "\\" not in literal[1] and _is(_at(tokens, after), "punct", closing)
      ):
        raise Refusal(
          f"{here}: `{value}` in a form this scanner does not follow; use a plain string literal"
        )
      found.append(("include", literal[1], line))
    elif kind == "ident" and value == "mod" and i not in consumed:
      if _is(_at(tokens, i + 1), "ident") and _is(_at(tokens, i + 2), "punct", ";"):
        if depth:
          raise Refusal(f"{here}: an out-of-line `mod` inside a block")
        found.append(("mod", tokens[i + 1][1], None, line))
    i += 1
  return found


def _contained_in_member(root, member_rel, here, literal, where):
  if os.path.isabs(literal):
    raise Refusal(f"{where}: reads `{literal}`, an absolute path outside `{member_rel}`")
  relative = os.path.normpath(os.path.join(here, literal))
  prefix = member_rel + os.sep
  if relative != member_rel and not relative.startswith(prefix):
    raise Refusal(
      f"{where}: reads `{literal}` ({relative}), outside the `{member_rel}` member directory"
    )
  if not os.path.isfile(os.path.join(root, relative)):
    raise Refusal(f"{where}: reads `{literal}`, which does not exist at the head")
  return relative


def verify_reach_stays_in_member(root, member_rel, entry_points):
  visited = set()
  queue = [(entry, True) for entry in entry_points]
  while queue:
    relative, mod_rs = queue.pop()
    if relative in visited:
      continue
    visited.add(relative)
    with open(os.path.join(root, relative), encoding="utf-8") as handle:
      text = handle.read()
    here = os.path.dirname(relative)
    for item in scan(relative, text):
      where = f"{relative}:{item[-1]}"
      if item[0] == "include":
        _contained_in_member(root, member_rel, here, item[1], where)
        continue
      _, name, attribute, _ = item
      if attribute is not None:
        queue.append((_contained_in_member(root, member_rel, here, attribute, where), True))
        continue
      stem = os.path.splitext(os.path.basename(relative))[0]
      owner = here if mod_rs else os.path.join(here, stem)
      candidates = [os.path.join(owner, name + ".rs"), os.path.join(owner, name, "mod.rs")]
      present = [c for c in candidates if os.path.isfile(os.path.join(root, c))]
      if len(present) != 1:
        raise Refusal(f"{where}: `mod {name};` resolves to {len(present)} of {candidates}")
      target_rel = os.path.normpath(present[0])
      if not target_rel.startswith(member_rel + os.sep):
        raise Refusal(f"{where}: `mod {name};` escapes `{member_rel}` ({target_rel})")
      queue.append((target_rel, os.path.basename(target_rel) == "mod.rs"))


def inspect_member(metadata_path, root, package):
  """Returns `(member_rel_dir, {bench_name: bench_rel_src}, [dependents])`, or `(None, {}, [])`."""
  with open(metadata_path, encoding="utf-8") as handle:
    metadata = json.load(handle)
  real_root = os.path.realpath(root)
  member_dir = None
  benches = {}
  dependents = []
  for candidate in metadata.get("packages", []):
    name = candidate.get("name")
    if name == package:
      manifest = os.path.realpath(candidate["manifest_path"])
      member_dir = os.path.normpath(os.path.relpath(os.path.dirname(manifest), real_root))
      for target in candidate.get("targets", []):
        if "bench" in target.get("kind", []):
          src_rel = os.path.normpath(os.path.relpath(os.path.realpath(target["src_path"]), real_root))
          benches[target["name"]] = src_rel
    else:
      for dep in candidate.get("dependencies", []):
        if dep.get("name") == package:
          dependents.append(name)
  return member_dir, benches, sorted(dependents)


def member_files(root, member_rel):
  collected = []
  base_dir = os.path.join(root, member_rel)
  for dirpath, dirnames, filenames in os.walk(base_dir):
    dirnames.sort()
    for filename in sorted(filenames):
      full = os.path.join(dirpath, filename)
      collected.append(os.path.normpath(os.path.relpath(full, root)))
  return sorted(collected)


def cmd_instrument(args):
  head_root, head_metadata, base_root, base_metadata, package = args[:5]
  names = args[5:]
  head_dir, head_benches, head_deps = inspect_member(head_metadata, head_root, package)
  base_dir, _, base_deps = inspect_member(base_metadata, base_root, package)

  if head_dir is None or head_dir in (".", "") or head_dir.startswith(os.pardir):
    raise Refusal(f"the head workspace declares no standalone member directory for `{package}`")
  if head_deps:
    raise Refusal(
      f"workspace package(s) {', '.join(head_deps)} depend on `{package}`, so laying `{package}` "
      "over the base would alter the library build"
    )
  absent = [name for name in names if name not in head_benches]
  if absent:
    raise Refusal(f"the head's `{package}` declares no bench target named {', '.join(absent)}")

  if base_dir is None:
    print(
      f"::error::the base workspace declares no member `{package}`, so the head's `{package}` "
      "member cannot be laid over it without editing the base's root workspace manifest"
    )
    return NOT_COMPARABLE
  if base_dir != head_dir:
    print(
      f"::error::`{package}` lives at `{base_dir}` in the base workspace and `{head_dir}` at the "
      "head, so laying it over would leave two copies"
    )
    return NOT_COMPARABLE
  if base_deps:
    print(
      f"::error::in the base workspace, {', '.join(base_deps)} depended on `{package}`, so "
      "replacing `{package}` would alter the base library"
    )
    return NOT_COMPARABLE

  verify_reach_stays_in_member(head_root, head_dir, sorted(head_benches.values()))

  for relative in member_files(head_root, head_dir):
    print(relative)
  return 0


# ── profile ──────────────────────────────────────────────────────────────────────────────────

PROFILE_FILES = (
  "Cargo.toml",
  os.path.join(".cargo", "config.toml"),
  os.path.join(".cargo", "config"),
)


def _dotted(key):
  return ".".join(part.strip().strip("\"'") for part in key.split("."))


def profile_settings(root):
  settings = {}
  for name in PROFILE_FILES:
    path = os.path.join(root, name)
    if not os.path.isfile(path):
      continue
    table = ""
    with open(path, encoding="utf-8") as handle:
      for raw in handle:
        line = raw.split("#", 1)[0].strip()
        if not line:
          continue
        if line.startswith("["):
          table = _dotted(line.strip("[] \t"))
          continue
        key, equals, value = line.partition("=")
        full = _dotted(f"{table}.{key}" if table else key) if equals else _dotted(f"{table}.{line}")
        if full == "profile" or full.startswith("profile."):
          settings[(name, full)] = value.strip()
  return settings


def _reach(full, pinned):
  parts = full.split(".")
  if len(parts) >= 2 and parts[1] not in ("bench", "release"):
    return "unused"
  if len(parts) == 3 and parts[2] == "panic":
    return "unused"
  if len(parts) == 3 and parts[2] in pinned:
    return "pinned"
  return "unreached"


VERDICTS = {
  "pinned": "overridden by the pin on both sides",
  "unused": "not read by a `--profile bench` build",
  "unreached": "NOT reached by the pin",
}


def cmd_profile(args):
  base_root, head_root, pinned = args[0], args[1], set(args[2:])
  base, head = profile_settings(base_root), profile_settings(head_root)
  diffs = [
    (name, full, base.get((name, full)), head.get((name, full)), _reach(full, pinned))
    for name, full in sorted(set(base) | set(head))
    if base.get((name, full)) != head.get((name, full))
  ]
  if not diffs:
    return 0
  print("perf: the two trees declare the build profile differently:")
  for name, full, b, h, verdict in diffs:
    unset = "(unset)"
    print(
      f"perf:   {name}: {full}: base {b if b is not None else unset}, "
      f"head {h if h is not None else unset} — {VERDICTS[verdict]}"
    )
  if any(item[4] == "unreached" for item in diffs):
    print(
      "::error::a profile setting differs between the two trees and the pin cannot override it, so "
      "the two sides would be compiled differently"
    )
    return NOT_COMPARABLE
  return 0


# ── lock ─────────────────────────────────────────────────────────────────────────────────────

LOCK_FIELD = re.compile(r'^(name|version|source) = "([^"]*)"\s*$')
CRATES_IO = "registry+https://github.com/rust-lang/crates.io-index"


def lock_packages(path):
  packages, current = set(), {}

  def flush():
    if "name" in current:
      packages.add((current["name"], current.get("version", "?"), current.get("source", "")))
    current.clear()

  with open(path, encoding="utf-8") as handle:
    for line in handle:
      if line.startswith("["):
        flush()
        continue
      match = LOCK_FIELD.match(line)
      if match:
        current[match.group(1)] = match.group(2)
  flush()
  return packages


def cmd_lock(args):
  base_path, head_path = args
  base, head = lock_packages(base_path), lock_packages(head_path)
  if base == head:
    with open(base_path, "rb") as b, open(head_path, "rb") as h:
      edges = "" if b.read() == h.read() else (
        "; the dependency edges between them differ, which is a manifest change, not a version one"
      )
    print(f"perf: lock parity: both sides resolved the same {len(head)} packages{edges}")
    return 0
  print("perf: the two sides resolved different packages (- base only, + head only):")
  diffs = [(name, "-", version, source) for name, version, source in base - head]
  diffs += [(name, "+", version, source) for name, version, source in head - base]
  for name, sign, version, source in sorted(diffs, key=lambda item: (item[0], item[1] == "+", item[2])):
    origin = f" ({source})" if source and source != CRATES_IO else ""
    print(f"perf:   {sign} {name} {version}{origin}")
  return 0


# ── features ─────────────────────────────────────────────────────────────────────────────────


def _package_name(message):
  package_id = message.get("package_id", "")
  if "#" in package_id:
    url, fragment = package_id.rsplit("#", 1)
    if "@" in fragment:
      return fragment.split("@", 1)[0]
    return url.rstrip("/").rsplit("/", 1)[-1]
  return package_id.split(" ", 1)[0]


def _artifacts(root, stream):
  root = os.path.realpath(root) + os.sep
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
      if os.path.realpath(message.get("manifest_path", "")).startswith(root):
        yield message


def compiled_features(root, stream):
  found = {}
  for message in _artifacts(root, stream):
    features = tuple(sorted(message.get("features", [])))
    kinds = "/".join(message.get("target", {}).get("kind", []))
    found.setdefault(_package_name(message), {}).setdefault(features, set()).add(kinds)
  return found


def cmd_features(args):
  sides = (
    ("base", compiled_features(args[0], args[1])),
    ("head", compiled_features(args[2], args[3])),
  )
  names = sorted(set(sides[0][1]) | set(sides[1][1]))
  width = max([len(name) for name in names] + [8])
  print("perf: features each side compiled its workspace packages with:")
  for name in names:
    for side, found in sides:
      sets = found.get(name, {})
      if not sets:
        print(f"perf:   {name:<{width}}  {side}  (not compiled)")
      for features, kinds in sorted(sets.items()):
        listed = ", ".join(features) or "(none)"
        targets = f"   [{', '.join(sorted(kinds))}]" if len(sets) > 1 else ""
        print(f"perf:   {name:<{width}}  {side}  {listed}{targets}")

  differing = []
  for name in names:
    base = set().union(*sides[0][1].get(name, {}).keys())
    head = set().union(*sides[1][1].get(name, {}).keys())
    if base != head:
      differing.append((name, sorted(base - head), sorted(head - base)))
  if not differing:
    print("perf: both sides compiled every workspace package with the same features")
    return 0
  print("perf: the two sides compiled these workspace packages with different features:")
  for name, only_base, only_head in differing:
    print(
      f"perf:   {name:<{width}}  base only: {', '.join(only_base) or '-'};  "
      f"head only: {', '.join(only_head) or '-'}"
    )
  return 0


# ── compiled ─────────────────────────────────────────────────────────────────────────────────


def _unit(message):
  target = message.get("target", {})
  kind = "/".join(target.get("kind", [])) or "?"
  return "lib" if kind == "lib" else f"{kind} {target.get('name', '?')}"


def cmd_compiled(args):
  side, root, stream, targets = args[0], args[1], args[2], args[3:]
  compiled, stale, built = set(), {}, set()
  for message in _artifacts(root, stream):
    name, target = _package_name(message), message.get("target", {})
    if message.get("fresh") is False:
      compiled.add(name)
      if "bench" in target.get("kind", []):
        built.add(target.get("name"))
    else:
      stale.setdefault(name, set()).add(_unit(message))
  listed = set().union(*stale.values()) if stale else set()
  unseen = [t for t in targets if t not in built and f"bench {t}" not in listed]
  if not stale and not unseen:
    print(
      f"perf: the {side} side compiled its own packages in this run "
      f"({', '.join(sorted(compiled))}), bench target(s) {', '.join(targets)} included"
    )
    return 0
  print(
    f"::error::the {side} side did not compile its own packages: cargo took these for fresh and "
    "reused cached artifacts instead of compiling the extracted sources"
  )
  for name in sorted(stale):
    print(f"::error::  not compiled: {name} ({', '.join(sorted(stale[name]))})")
  for target in unseen:
    print(f"::error::  no artifact at all: bench target `{target}`")
  print(
    f"::error::so the {side} side's executables are not built from its extracted sources, and "
    "nothing was measured"
  )
  return NOT_COMPARABLE


COMMANDS = {
  "instrument": (cmd_instrument, 6, None),
  "profile": (cmd_profile, 2, None),
  "lock": (cmd_lock, 2, 2),
  "compiled": (cmd_compiled, 4, None),
  "features": (cmd_features, 4, 4),
}


def main():
  if len(sys.argv) < 2 or sys.argv[1] not in COMMANDS:
    print(__doc__, file=sys.stderr)
    return 2
  command, least, most = COMMANDS[sys.argv[1]]
  args = sys.argv[2:]
  if len(args) < least or (most is not None and len(args) > most):
    print(__doc__, file=sys.stderr)
    return 2
  try:
    return command(args)
  except Refusal as refusal:
    print(f"::error::{refusal}")
    return 1


if __name__ == "__main__":
  sys.exit(main())
