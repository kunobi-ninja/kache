"""Compare the read sets clang-cl reports through each mechanism."""

import os
import re
import sys

out = sys.argv[1]


def norm(path):
    return os.path.normcase(os.path.normpath(os.path.join(out, path.strip())))


def depfile(name):
    path = os.path.join(out, name)
    if not os.path.exists(path):
        print(f"{name}: missing")
        return set()
    text = open(path, encoding="utf-8", errors="replace").read()
    print(f"--- {name}: first 6 lines")
    for line in text.splitlines()[:6]:
        print("   ", line[:200])
    text = text.replace("\\\r\n", " ").replace("\\\n", " ")
    found = set()
    for line in text.splitlines():
        if ":" not in line:
            continue
        # The target ends at the first ": " (a drive letter's colon has no space after it).
        _, _, deps = line.partition(": ")
        for token in re.split(r"(?<!\\) +", deps.strip()):
            token = token.replace("\\ ", " ").strip()
            if token:
                found.add(norm(token))
        target = line.split(": ")[0]
        if line.rstrip().endswith(":") and target:
            found.add(norm(line.rstrip()[:-1]))
    return found


def lines(name, strip_prefix=None):
    path = os.path.join(out, name)
    if not os.path.exists(path):
        print(f"{name}: missing")
        return set()
    text = open(path, encoding="utf-8", errors="replace").read()
    print(f"--- {name}: first 6 lines")
    for line in text.splitlines()[:6]:
        print("   ", line[:200])
    found = set()
    for line in text.splitlines():
        if strip_prefix:
            if not line.startswith(strip_prefix):
                continue
            line = line[len(strip_prefix):]
        if line.strip():
            found.add(norm(line.lstrip(". ")))
    return found


caller = depfile("caller.pp")
union_dep = depfile("union.pp")
hif = lines("union.hif")
full = depfile("full.pp")
ep = depfile("ep.pp")
show = lines("show.log", "Note: including file:")
twice_a = depfile("twice-a.pp")
twice_b = depfile("twice-b.pp")

obj = {p for p in caller | full | ep if p.endswith((".obj", ".o"))}
for name, value in [
    ("caller", caller),
    ("union.pp", union_dep),
    ("hif", hif),
    ("full", full),
    ("ep", ep),
    ("showIncludes", show),
    ("twice-a", twice_a),
    ("twice-b", twice_b),
]:
    print(f"{name}: {len(value - obj)} files")

union = (union_dep | hif) - obj


def diff(a_name, a, b_name, b):
    only_a = sorted(a - b - obj)
    only_b = sorted(b - a - obj)
    print(f"== only in {a_name} ({len(only_a)}):")
    for p in only_a[:25]:
        print("   ", p)
    print(f"== only in {b_name} ({len(only_b)}):")
    for p in only_b[:25]:
        print("   ", p)


diff("full", full, "caller+hif", union)
diff("full", full, "ep", ep)
diff("full", full, "showIncludes", show)
diff("hif", hif, "showIncludes", show)
print("caller (user-only depfile) entries:")
for p in sorted(caller - obj):
    print("   ", p)
