"""Summarize one lab phase (measurement only, never merge).

usage: summary.py <label> <report.json> <start unix ms> <end unix ms> <phase trace dir>
"""
import collections
import json
import os
import sys

label, report, start, end, traces = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4]), sys.argv[5]
print(f"=== {label}: wall {(end - start) / 1000:.1f} s")
try:
    events = json.load(open(report, encoding="utf-8")).get("all_events") or []
except Exception as error:  # a broken report still leaves the traces
    print("  report unreadable:", error)
    events = []
events = [e for e in events if start <= (e.get("start_unix_ms") or 0) <= end]
by_result = collections.Counter(e.get("result") for e in events)
print("  events:", len(events), dict(by_result))
fields = ["elapsed_ms", "startup_ms", "key_ms", "lookup_ms", "restore_ms", "store_ms", "compile_time_ms",
          "wait_ms", "unattributed_ms", "probe_runs", "preprocessor_runs", "compiler_runs"]
for result in sorted(by_result, key=str):
    rows = [e for e in events if e.get("result") == result]
    sums = {f: sum(e.get(f) or 0 for e in rows) for f in fields}
    n = len(rows)
    print(f"  {result} x{n}: " + ", ".join(f"{f}={v}" for f, v in sums.items() if v))
    if n:
        elapsed = sorted(e.get("elapsed_ms") or 0 for e in rows)
        keys = sorted(e.get("key_ms") or 0 for e in rows)
        print(f"    per unit: elapsed median {elapsed[n // 2]} p90 {elapsed[n * 9 // 10]} max {elapsed[-1]} ms;"
              f" key median {keys[n // 2]} p90 {keys[n * 9 // 10]} max {keys[-1]} ms")

incl = collections.Counter()
self_wall = collections.Counter()
calls = collections.Counter()
roots = 0
root_wall = 0
if os.path.isdir(traces):
    for name in os.listdir(traces):
        try:
            trace = json.load(open(os.path.join(traces, name), encoding="utf-8"))
        except Exception:
            continue
        xs = [e for e in trace.get("traceEvents", []) if e.get("ph") == "X"]
        if not xs:
            continue
        xs.sort(key=lambda e: (e["ts"], -e["dur"]))
        root = xs[0]
        roots += 1
        root_wall += root["dur"]
        stack = []
        for e in xs[1:]:
            finish = e["ts"] + e["dur"]
            while stack and stack[-1][0] <= e["ts"]:
                stack.pop()
            if stack and finish <= stack[-1][0] + 1:
                self_wall[stack[-1][1]] -= e["dur"]
            self_wall[e["name"]] += e["dur"]
            incl[e["name"]] += e["dur"]
            calls[e["name"]] += 1
            stack.append((finish, e["name"]))
print(f"  traced invocations: {roots}, summed wall {root_wall / 1e6:.1f} s"
      + (f", {root_wall / roots / 1000:.1f} ms each" if roots else ""))
covered = sum(v for v in self_wall.values())
print(f"  outside phases: {(root_wall - covered) / 1e6:.1f} s")
print("  phase                          calls   self s   incl s   self ms/invocation")
for name, value in sorted(self_wall.items(), key=lambda kv: -kv[1])[:28]:
    print(f"  {name:30s} {calls[name]:6d} {value / 1e6:8.2f} {incl[name] / 1e6:8.2f} {value / max(roots, 1) / 1000:10.2f}")
