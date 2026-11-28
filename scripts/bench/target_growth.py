"""How big a target directory gets while a project's history moves forward.

Replays a repository's last N first-parent commits, oldest first, in three
worktrees with their own target directories: one built with plain Cargo, one
through kache, and one through kache followed by `kache clean --units --yes`.
The middle one separates what kache's caching changes in a target directory
from what its cleanup removes. After each build it
records the profile directory's allocated size, kache's store size, and the
units each Cargo compiled. Every arm builds the same commit with the same
Cargo, so a unit only the cleaning arm compiled is one its cleanup removed
too early. A kache cache hit still counts as compiled: Cargo ran the compiler
for it.

Kache runs against its own cache, config, runtime directory and socket under
the work directory, so the run never touches the caller's daemon or store.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path

ARMS = ("plain", "kache-keep", "kache")


@dataclass
class Step:
    """One arm's build of one commit."""

    commit: str
    arm: str
    exit_code: int
    wall_s: float
    profile_kib: int
    incremental_kib: int
    store_kib: int
    compiled: list[str] = field(default_factory=list)
    lockfile_changed: bool = False


def run(cmd: list[str], cwd: Path, env: dict[str, str] | None = None) -> str:
    return subprocess.run(
        cmd, cwd=cwd, env=env, check=True, capture_output=True, text=True
    ).stdout


def allocated_kib(path: Path) -> int:
    """Allocated size under `path` in KiB, as `du -sk` reports it; 0 if absent."""
    if not path.exists():
        return 0
    out = subprocess.run(
        ["du", "-sk", str(path)], capture_output=True, text=True, check=False
    ).stdout
    return int(out.split()[0]) if out.strip() else 0


def select_commits(repo: Path, count: int, which: str) -> list[str]:
    """The last `count` first-parent commits, oldest first. With `which`
    set to `lockfile`, only those that changed `Cargo.lock`."""
    args = ["git", "log", "--first-parent", "--format=%H"]
    if which == "lockfile":
        args += ["--", "Cargo.lock"]
    commits = run(args, repo).split()
    return list(reversed(commits[:count]))


def compiled_units(stream: str) -> list[str]:
    """The units Cargo did not find fresh, from its JSON message stream, as
    `<package_id> <target kind>:<target name>` strings, sorted."""
    units = set()
    for line in stream.splitlines():
        try:
            message = json.loads(line)
        except json.JSONDecodeError:
            continue
        if message.get("reason") != "compiler-artifact" or message.get("fresh"):
            continue
        target = message.get("target", {})
        kind = ",".join(target.get("kind", []))
        units.add(f"{portable_package(message.get('package_id', ''))} {kind}:{target.get('name')}")
    return sorted(units)


def portable_package(package_id: str) -> str:
    """A package id without the checkout path a path package's id carries:
    `path+file:///a/fd#fd-find@10.5.0` is `path+fd-find@10.5.0`."""
    if package_id.startswith("path+") and "#" in package_id:
        return "path+" + package_id.rsplit("#", 1)[1]
    return package_id


def kache_env(base: dict[str, str], work: Path, kache: Path) -> dict[str, str]:
    """An environment whose kache uses only state under `work`."""
    root = work / "kache-state"
    runtime = root / "run"
    runtime.mkdir(parents=True, exist_ok=True)
    config = root / "kache.toml"
    config.touch()
    return dict(
        base,
        RUSTC_WRAPPER=str(kache),
        CARGO_BUILD_RUSTC_WRAPPER=str(kache),
        KACHE_HOST_CONFIG="",
        KACHE_CONFIG=str(config),
        KACHE_CACHE_DIR=str(root / "cache"),
        KACHE_RUNTIME_DIR=str(runtime),
        KACHE_SOCKET_PATH=str(runtime / "daemon.sock"),
        KACHE_LOCAL_ONLY="1",
    )


def plain_env(base: dict[str, str]) -> dict[str, str]:
    """An environment where Cargo runs rustc directly, whatever wrapper the
    caller's Cargo config names."""
    return dict(base, RUSTC_WRAPPER="", CARGO_BUILD_RUSTC_WRAPPER="")


def build(
    tree: Path, env: dict[str, str], cargo_args: list[str]
) -> tuple[int, float, list[str]]:
    start = time.monotonic()
    proc = subprocess.run(
        ["cargo", *cargo_args, "--message-format=json-render-diagnostics"],
        cwd=tree,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    wall = time.monotonic() - start
    if proc.returncode != 0:
        sys.stderr.write(proc.stderr[-4000:])
    return proc.returncode, wall, compiled_units(proc.stdout)


def summarize(steps: list[Step]) -> dict:
    """The last size of each arm, its peak, and the commits where the kache
    arm compiled a unit plain Cargo did not."""
    by_commit: dict[str, dict[str, Step]] = {}
    for step in steps:
        by_commit.setdefault(step.commit, {})[step.arm] = step
    extra = {}
    for commit, arms in by_commit.items():
        if "plain" in arms and "kache" in arms:
            only_kache = sorted(set(arms["kache"].compiled) - set(arms["plain"].compiled))
            if only_kache:
                extra[commit] = only_kache
    summary: dict = {"commits": len(by_commit), "extra_compiles": extra}
    for arm in ARMS:
        sizes = [s.profile_kib for s in steps if s.arm == arm]
        if sizes:
            summary[arm] = {"final_kib": sizes[-1], "peak_kib": max(sizes)}
    return summary


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("repo", help="Git URL or local path of a Cargo project")
    parser.add_argument("--commits", type=int, default=20)
    parser.add_argument(
        "--which",
        choices=["lockfile", "all"],
        default="lockfile",
        help="replay commits that changed Cargo.lock (default) or every commit",
    )
    parser.add_argument("--kache", type=Path, required=True, help="kache binary to test")
    parser.add_argument("--work-dir", type=Path, default=Path("tmp/bench/target-growth"))
    parser.add_argument("--profile", default="debug", help="profile directory to measure")
    parser.add_argument(
        "cargo_args",
        nargs="*",
        default=["build", "--locked"],
        help="Cargo command to run at each commit (default: build --locked)",
    )
    args = parser.parse_args(argv)

    kache = args.kache.resolve()
    work = args.work_dir.resolve()
    if work.exists():
        shutil.rmtree(work)
    work.mkdir(parents=True)
    source = work / "source"
    run(["git", "clone", "--quiet", args.repo, str(source)], work)
    commits = select_commits(source, args.commits, args.which)
    if not commits:
        print("no commits selected", file=sys.stderr)
        return 1
    trees = {arm: work / arm for arm in ARMS}
    for arm, tree in trees.items():
        run(["git", "worktree", "add", "--quiet", "--detach", str(tree), commits[0]], source)
    base = dict(os.environ)
    cached = kache_env(base, work, kache)
    envs = {"plain": plain_env(base), "kache-keep": cached, "kache": cached}

    results = work / "steps.jsonl"
    steps: list[Step] = []
    previous_lock: bytes | None = None
    try:
        for index, commit in enumerate(commits, 1):
            lock = subprocess.run(
                ["git", "show", f"{commit}:Cargo.lock"],
                cwd=source,
                capture_output=True,
                check=False,
            ).stdout
            changed = previous_lock is not None and lock != previous_lock
            previous_lock = lock
            for arm in ARMS:
                tree = trees[arm]
                run(["git", "checkout", "--quiet", "--force", commit], tree)
                code, wall, compiled = build(tree, envs[arm], args.cargo_args)
                if arm == "kache":
                    subprocess.run(
                        [str(kache), "clean", "--units", "--yes"],
                        cwd=tree,
                        env=envs[arm],
                        capture_output=True,
                        check=False,
                    )
                profile = tree / "target" / args.profile
                step = Step(
                    commit=commit,
                    arm=arm,
                    exit_code=code,
                    wall_s=round(wall, 2),
                    profile_kib=allocated_kib(profile),
                    incremental_kib=allocated_kib(profile / "incremental")
                    + allocated_kib(profile / "incremental.kache-auto"),
                    store_kib=allocated_kib(work / "kache-state" / "cache") if arm != "plain" else 0,
                    compiled=compiled,
                    lockfile_changed=changed,
                )
                steps.append(step)
                with results.open("a") as out:
                    out.write(json.dumps(asdict(step)) + "\n")
                print(
                    f"[{index}/{len(commits)}] {commit[:10]} {arm:10} exit={code} "
                    f"compiled={len(compiled)} target={step.profile_kib // 1024} MiB",
                    flush=True,
                )
    finally:
        subprocess.run(
            [str(kache), "daemon", "stop"],
            env=envs["kache"],
            capture_output=True,
            check=False,
        )
    summary = summarize(steps)
    (work / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary, indent=2))
    return 1 if summary["extra_compiles"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
