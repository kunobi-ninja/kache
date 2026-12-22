#!/usr/bin/env python3
"""Rebuild one kept worktree of a finished fe.py run after one more edit.

    fediag.py <label> <worktree> <project> <edit> <edit number> <kache binary> [NAME=VALUE ...]

Scratch branch only, never merge.
"""
import os
import signal
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).parent))
import fe  # noqa: E402

label, worktree, project, edit, number, kache = sys.argv[1:7]
args = SimpleNamespace(kache=Path(kache), env=dict(item.split("=", 1) for item in sys.argv[7:]))
root = fe.SCRATCH / "runs" / label
rt = fe.SHORT / label
rt.mkdir(parents=True, exist_ok=True)
checkout = root / worktree
env = fe.build_env(args, root, rt, checkout)
sock = rt / "k.sock"
if sock.exists():
    sock.unlink()
with (root / "daemon-diag.log").open("ab") as out:
    daemon = subprocess.Popen([kache, "daemon", "run"], cwd=checkout, env=env,
                              stdout=out, stderr=subprocess.STDOUT, start_new_session=True)
try:
    deadline = time.monotonic() + 30
    while not sock.exists():
        if daemon.poll() is not None or time.monotonic() > deadline:
            raise RuntimeError("the isolated daemon did not become ready")
        time.sleep(0.05)
    fe.apply_edit(checkout, fe.PROJECTS[project]["edits"][edit], int(number))
    start = time.monotonic()
    proc = subprocess.run(["cargo", "build", "--locked", "--offline"], cwd=checkout, env=env,
                          text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    wall = time.monotonic() - start
    print(f"  exit {proc.returncode}, {wall:.2f}s", flush=True)
    if proc.returncode != 0:
        sys.stderr.write(proc.stdout[-3000:])
        sys.exit(1)
finally:
    if daemon.poll() is None:
        os.killpg(daemon.pid, signal.SIGTERM)
        try:
            daemon.wait(timeout=20)
        except subprocess.TimeoutExpired:
            os.killpg(daemon.pid, signal.SIGKILL)
