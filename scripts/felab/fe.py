#!/usr/bin/env python3
"""First-edit measurement for kache. Scratch branch only, never merge.

One run = one project, one variant, one repetition, with its own store, daemon
and checkouts:

  cold      w1 at the pinned commit, empty store, empty target
  new_wt    w2 (git worktree of w1, same commit), empty target, warm store
  edit1     first edit in w2
  edit2     next edit in w2
  (--extended) new_wt_edited: w3 holding w2's edited sources, empty target
               edit3, edit4: first and next edit in w3
               wt_same: w4 holding the sources w3 was first built from
               wt_same_noop: w4 again, nothing changed
               edit5: first edit in w4
               wt_other: w5 holding an edit no checkout has compiled

Every kache command gets its own cache, runtime directory, socket and config.
"""

import argparse
import json
import os
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path

SCRATCH = Path(os.environ["FE_ROOT"]).resolve()
SHORT = Path(os.environ.get("FE_SHORT", str(SCRATCH / "rt")))  # keeps socket paths short
TOOLCHAIN = Path(os.environ["FE_TOOLCHAIN_BIN"])
FLOOR_GIB = float(os.environ.get("FE_FLOOR_GIB", "4"))

MARK = "let _kfe{n} = std::hint::black_box({n}_u64);"

PROJECTS = {
    "hk": {
        "ref": "fc29ead1456ba7c1f62826c284126410a4014b00",
        "edits": {"main": ("src/env.rs", "fn var_true(name: &str) -> bool {")},
    },
    "aube": {
        "ref": "e9a36ebef471af5acd13e5b5ace31fd94751215f",
        "edits": {
            "low": ("crates/aube-util/src/diag.rs", "pub fn init() {"),
            "top": ("crates/aube/src/main.rs", "fn is_usage_invocation() -> bool {"),
        },
    },
}
# A local three-crate workspace, for trying the script out.
if (SCRATCH / "src" / "toy").is_dir():
    PROJECTS["toy"] = {
        "ref": "HEAD",
        "edits": {
            "low": ("core_lib/src/lib.rs", "pub fn base() -> u64 {"),
            "top": ("app/src/main.rs", "fn helper() -> u64 {"),
        },
    }


def sh(*cmd, cwd=None, env=None, check=True):
    return subprocess.run(cmd, cwd=cwd, env=env, check=check, text=True,
                          stdout=subprocess.PIPE, stderr=subprocess.STDOUT).stdout


def git(*args, cwd=None):
    return sh("git", "-c", "core.hooksPath=/dev/null", *args, cwd=cwd)


def free_gib():
    st = os.statvfs(SCRATCH)
    return st.f_bavail * st.f_frsize / 2**30


def du_kib(path):
    if not Path(path).exists():
        return 0
    out = subprocess.run(["du", "-sk", str(path)], text=True, stdout=subprocess.PIPE,
                         stderr=subprocess.DEVNULL).stdout.split()
    return int(out[0]) if out else 0


def apply_edit(checkout, spec, n):
    """Edit n adds one more statement to the function: lines after it shift each time."""
    rel, anchor = spec
    path = checkout / rel
    lines = path.read_text().split("\n")
    hits = [i for i, line in enumerate(lines) if line.strip() == anchor]
    if len(hits) != 1:
        raise RuntimeError(f"{rel}: anchor found {len(hits)} times")
    indent = lines[hits[0]][: len(lines[hits[0]]) - len(lines[hits[0]].lstrip())] + "    "
    lines.insert(hits[0] + 1, indent + MARK.format(n=n))
    path.write_text("\n".join(lines))


def build_env(args, root, rt, checkout):
    kache = str(args.kache)
    repo = str(checkout.resolve())
    prefix = f"-ffile-prefix-map={repo}=. -fdebug-prefix-map={repo}=. -fmacro-prefix-map={repo}=."
    env = {
        "PATH": f"{TOOLCHAIN}:{SCRATCH / 'bin'}:/usr/bin:/bin:/usr/sbin:/sbin",
        "HOME": str(SCRATCH / "home"),
        "CARGO_HOME": str(SCRATCH / "cargo-home"),
        "TMPDIR": os.environ.get("TMPDIR", "/tmp"),
        "LANG": "en_US.UTF-8",
        "TERM": "dumb",
        "CARGO_TERM_COLOR": "never",
        "RUSTC_WRAPPER": kache,
        "RUSTC_WORKSPACE_WRAPPER": "",
        "HOST_CC": f"{kache} cc",
        "HOST_CXX": f"{kache} c++",
        "CC_KNOWN_WRAPPER_CUSTOM": "kache",
        "KACHE_CONFIG": str(root / "kache.toml"),
        "KACHE_HOST_CONFIG": "",
        "KACHE_CACHE_DIR": str(root / "cache"),
        "KACHE_RUNTIME_DIR": str(rt),
        "KACHE_SOCKET_PATH": str(rt / "k.sock"),
        "KACHE_DAEMON_IDLE_TIMEOUT": "0",
        "SOURCE_DATE_EPOCH": "1735689600",
        "ZERO_AR_DATE": "1",
        "CFLAGS": prefix,
        "CXXFLAGS": prefix,
        "KACHE_BASE_DIR": repo,
    }
    env.update(args.env)
    return env


def timed_build(args, root, rt, checkout, name, result):
    if free_gib() < FLOOR_GIB:
        raise RuntimeError(f"free disk below {FLOOR_GIB} GiB, stopping")
    env = build_env(args, root, rt, checkout)
    log = root / f"{name}.log"
    load = os.getloadavg()[0]
    start_ms = int(time.time() * 1000)
    start = time.monotonic()
    with log.open("wb") as out:
        code = subprocess.run(["cargo", "build", "--locked", "--offline"], cwd=checkout,
                              env=env, stdout=out, stderr=subprocess.STDOUT).returncode
    wall = time.monotonic() - start
    text = log.read_text(errors="replace")
    if code != 0:
        sys.stderr.write(text[-3000:])
        raise RuntimeError(f"{name}: cargo exited {code}")
    end_ms = int(time.time() * 1000)
    report = subprocess.run(
        [str(args.kache), "stats", "--since", "2h", "--root", str(checkout.resolve()), "--format", "json"],
        env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL).stdout
    (root / f"{name}.report.json").write_text(report)
    target = checkout / "target"
    debug = target / "debug"
    incr = {p.name: du_kib(p) for p in debug.glob("incremental*")} if debug.exists() else {}
    result[name] = {
        "wall_s": round(wall, 2),
        "start_unix_ms": start_ms,
        "end_unix_ms": end_ms,
        "load1_before": round(load, 2),
        "compiling": sum(1 for line in text.splitlines() if line.lstrip().startswith("Compiling ")),
        "target_kib": du_kib(target),
        "incremental_kib": incr,
        "store_kib": du_kib(root / "cache"),
        "seeds_kib": du_kib(root / "cache" / "incremental-seeds"),
    }
    print(f"  {name:14} {wall:7.1f}s  compiling={result[name]['compiling']:4}"
          f"  target={result[name]['target_kib'] / 1048576:5.2f}G"
          f"  incr={sum(incr.values()) / 1024:6.0f}M  store={result[name]['store_kib'] / 1048576:5.2f}G",
          flush=True)


def run(args):
    project = PROJECTS[args.project]
    spec = project["edits"][args.edit]
    root = SCRATCH / "runs" / args.label
    rt = SHORT / args.label
    SHORT.mkdir(parents=True, exist_ok=True)
    assert SCRATCH / "runs" in root.parents
    for path in (root, rt):
        if path.exists():
            shutil.rmtree(path)
    root.mkdir(parents=True)
    rt.mkdir(parents=True)
    (SCRATCH / "home").mkdir(exist_ok=True)
    (root / "kache.toml").write_text("[cache]\nlocal_only = true\n")
    w1, w2, w3, w4, w5 = (root / name for name in ("w1", "w2", "w3", "w4", "w5"))

    def worktree(path, *edits):
        git("worktree", "add", "--quiet", "--detach", str(path), "HEAD", cwd=w1)
        for n in edits:
            apply_edit(path, spec, n)
    git("clone", "--quiet", "--shared", "--no-checkout", str(SCRATCH / "src" / args.project), str(w1))
    git("checkout", "--quiet", "--detach", project["ref"], cwd=w1)

    result = {"label": args.label, "project": args.project, "edit": args.edit,
              "variant_env": args.env, "kache": sh(str(args.kache), "--version").strip(),
              "free_gib_start": round(free_gib(), 1)}
    daemon = None
    try:
        env = build_env(args, root, rt, w1)
        with (root / "daemon.log").open("wb") as out:
            daemon = subprocess.Popen([str(args.kache), "daemon", "run"], cwd=w1, env=env,
                                      stdout=out, stderr=subprocess.STDOUT, start_new_session=True)
        deadline = time.monotonic() + 30
        while not (rt / "k.sock").exists():
            if daemon.poll() is not None or time.monotonic() > deadline:
                raise RuntimeError("the isolated daemon did not become ready")
            time.sleep(0.05)

        timed_build(args, root, rt, w1, "cold", result)
        git("worktree", "add", "--quiet", "--detach", str(w2), "HEAD", cwd=w1)
        timed_build(args, root, rt, w2, "new_wt", result)
        apply_edit(w2, spec, 1)
        timed_build(args, root, rt, w2, "edit1", result)
        apply_edit(w2, spec, 2)
        timed_build(args, root, rt, w2, "edit2", result)
        if args.extended:
            shutil.rmtree(w1 / "target")
            worktree(w3, 1, 2)
            timed_build(args, root, rt, w3, "new_wt_edited", result)
            apply_edit(w3, spec, 3)
            timed_build(args, root, rt, w3, "edit3", result)
            apply_edit(w3, spec, 4)
            timed_build(args, root, rt, w3, "edit4", result)
            # From here on w3 is the checkout with incremental state.
            shutil.rmtree(w2 / "target")
            worktree(w4, 1, 2)
            timed_build(args, root, rt, w4, "wt_same", result)
            timed_build(args, root, rt, w4, "wt_same_noop", result)
            apply_edit(w4, spec, 5)
            timed_build(args, root, rt, w4, "edit5", result)
            shutil.rmtree(w4 / "target")
            worktree(w5, 1, 2, 6)
            timed_build(args, root, rt, w5, "wt_other", result)
        if daemon.poll() is not None:
            raise RuntimeError("the isolated daemon exited during the run")
    finally:
        if daemon is not None and daemon.poll() is None:
            os.killpg(daemon.pid, signal.SIGTERM)
            try:
                daemon.wait(timeout=20)
            except subprocess.TimeoutExpired:
                os.killpg(daemon.pid, signal.SIGKILL)
        keep = SCRATCH / "out" / args.label
        keep.mkdir(parents=True, exist_ok=True)
        for item in root.glob("*.log"):
            shutil.copy(item, keep)
        for item in root.glob("*.report.json"):
            shutil.copy(item, keep)
        (keep / "result.json").write_text(json.dumps(result, indent=1))
        if not args.keep:
            shutil.rmtree(root, ignore_errors=True)
            shutil.rmtree(rt, ignore_errors=True)
    return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--project", required=True, choices=sorted(PROJECTS))
    parser.add_argument("--edit", required=True)
    parser.add_argument("--label", required=True)
    parser.add_argument("--kache", required=True, type=Path)
    parser.add_argument("--env", action="append", default=[], help="NAME=VALUE for this variant")
    parser.add_argument("--extended", action="store_true")
    parser.add_argument("--keep", action="store_true", help="leave checkouts and store in place")
    args = parser.parse_args()
    args.env = dict(item.split("=", 1) for item in args.env)
    print(f"{args.label}: {args.env or 'defaults'}", flush=True)
    run(args)


if __name__ == "__main__":
    main()
