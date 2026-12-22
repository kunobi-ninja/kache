#!/usr/bin/env python3
"""The slowest rustc passes of each logged compile.

    passes.py <log written by diag.sh> [how many passes]

Scratch branch only, never merge.
"""
import re
import sys

blocks = []
cur = None
for line in open(sys.argv[1], errors="replace"):
    line = line.rstrip("\n")
    if line.startswith("@@ "):
        blocks.append({"mark": line[3:]})
        cur = None
    elif line.startswith("=== "):
        cur = {"head": line[4:], "times": [], "exit": "?"}
        blocks.append(cur)
    elif cur is None:
        continue
    elif line.startswith("EXIT"):
        cur["exit"] = line[5:]
    elif line.startswith("time:"):
        found = re.match(r"time:\s+([0-9.]+);.*?\t(.*)$", line)
        if found:
            cur["times"].append((float(found.group(1)), found.group(2)))


def field(head, name):
    found = re.search(name + r"=(\S+)", head)
    return found.group(1) if found else "?"


top = int(sys.argv[2]) if len(sys.argv) > 2 else 12
for block in blocks:
    if "mark" in block:
        print(f"\n{block['mark']}")
        continue
    head = block["head"]
    where = field(head, "cwd").rsplit("/", 1)[-1]
    times = dict((name, seconds) for seconds, name in block["times"])
    slowest = sorted(block["times"], reverse=True)[:top]
    print(f"  {head[:8]} {where} {field(head, 'kind'):5} {field(head, 'mode'):11} exit {block['exit']}"
          f" total {times.get('total', 0):.2f}s: "
          + "; ".join(f"{name} {seconds:.2f}" for seconds, name in slowest if name != "total"))
