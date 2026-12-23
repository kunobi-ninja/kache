#!/usr/bin/env python3
"""Summarize first-edit runs: one line per phase, then medians per variant.

    summary.py <out dir holding one directory per run>

Scratch branch only, never merge.
"""

import json
import statistics
import sys
from pathlib import Path

PHASES = ("cold", "new_wt", "edit1", "edit2", "new_wt_edited", "edit3", "edit4",
          "wt_same", "wt_same_noop", "edit5", "wt_other")
ROOT = {"cold": "w1", "new_wt": "w2", "edit1": "w2", "edit2": "w2",
        "new_wt_edited": "w3", "edit3": "w3", "edit4": "w3",
        "wt_same": "w4", "wt_same_noop": "w4", "edit5": "w4", "wt_other": "w5"}


def counters(report):
    summary, bypass = report.get("summary") or {}, report.get("bypass") or {}
    cur = {"hits": summary.get("local_hits", 0),
           "miss": summary.get("misses", 0) + summary.get("dups", 0),
           "skipped": summary.get("skipped", 0),
           "errors": summary.get("errors", 0),
           "compile_ms": (report.get("timing") or {}).get("miss_compile_time_ms", 0)}
    cur.update({"seed_" + k: v for k, v in (bypass.get("seeds") or {}).items()})
    for reason in bypass.get("reasons") or []:
        key = reason["reason"].split(":")[0][:44]
        if not key.startswith("not-a-compile"):
            cur["why " + key] = cur.get("why " + key, 0) + reason["count"]
    return cur


def main():
    out = Path(sys.argv[1])
    walls = {}
    for run in sorted(p for p in out.iterdir() if (p / "result.json").exists()):
        res = json.loads((run / "result.json").read_text())
        variant = res["label"].rsplit("-r", 1)[0]
        print(res["label"], res.get("variant_env") or "defaults")
        prev = {}
        for name in PHASES:
            phase = res.get(name)
            if not phase:
                continue
            walls.setdefault(variant, {}).setdefault(name, []).append(phase["wall_s"])
            try:
                cur = counters(json.loads((run / f"{name}.report.json").read_text()))
            except (OSError, ValueError):
                cur = {}
            before = prev.get(ROOT[name], {})
            delta = {k: v - before.get(k, 0) for k, v in cur.items() if v - before.get(k, 0)}
            prev[ROOT[name]] = cur
            incr = sum(phase["incremental_kib"].values()) / 1024
            print(f"  {name:14} {phase['wall_s']:7.1f}s load {phase['load1_before']:4.1f}"
                  f" units {phase['compiling']:3} incr {incr:5.0f}M"
                  f" target {phase['target_kib'] / 1048576:4.2f}G"
                  f" store {phase['store_kib'] / 1048576:4.2f}G"
                  f" seeds {phase['seeds_kib'] / 1024:4.0f}M | {delta}")
    print("\nwall seconds: median [min-max] (runs)")
    for name in PHASES:
        cells = []
        for variant, phases in sorted(walls.items()):
            values = phases.get(name)
            if values:
                cells.append(f"{variant}: {statistics.median(values):.1f}"
                             f" [{min(values):.1f}-{max(values):.1f}] ({len(values)})")
        print(f"  {name:14} " + "   ".join(cells))


if __name__ == "__main__":
    main()
