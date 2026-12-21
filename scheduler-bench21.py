"""Paired Linux scheduler experiment. Inputs are distinct absolute paths BASE_BIN and HEAD_BIN."""
import json
import os
import shutil
import signal
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

clock = time.monotonic
deadline = clock() + 465
bins = {label: Path(os.environ[label + "_BIN"]).resolve(strict=True) for label in ("BASE", "HEAD")}
assert bins["BASE"] != bins["HEAD"]
cpus = sorted(os.sched_getaffinity(0))
env0 = {k:v for k,v in os.environ.items() if not k.startswith(("KACHE_", "RUSTC_", "CARGO_", "SCCACHE_")) and k not in ("RUSTFLAGS","RUSTDOCFLAGS")}
for key in ("CARGO_HOME","RUSTUP_HOME","RUSTUP_TOOLCHAIN"):
    if key in os.environ:
        env0[key] = os.environ[key]

def emit(**record):
    print(json.dumps(record, sort_keys=True), flush=True)

def remaining():
    secs = deadline - clock()
    if secs < 1:
        raise TimeoutError("benchmark budget exhausted")
    return min(45, secs)

def run(command, directory, env):
    return subprocess.check_output(command, cwd=directory, env=env, timeout=remaining())

def fixture(root, label):
    location = root / label
    cache = location / "cache"
    cache.mkdir(parents=True)
    env = dict(env0, KACHE_CACHE_DIR=str(cache), KACHE_RUNTIME_DIR=str(cache),
               KACHE_CONFIG=str(location / "missing.toml"), KACHE_HOST_CONFIG="",
               KACHE_LOCAL_ONLY="1", KACHE_SCHEDULER="1", KACHE_ADAPTIVE_INCREMENTAL="1",
               KACHE_NATIVE_RUNTIME_WARMUP="0", CARGO_INCREMENTAL="1",
               CARGO_BUILD_JOBS="1", RUSTC_WRAPPER=str(bins[label]))
    for lane in ("a","b"):
        repo = location / lane
        (repo / "src").mkdir(parents=True)
        (repo / "Cargo.toml").write_text('[package]\nname="adaptive-fixture"\nversion="0.1.0"\nedition="2024"\n[workspace]\n')
    return location, env

def events(location):
    path = location / "cache/events.jsonl"
    rows = []
    if path.exists():
        for line in path.read_text().splitlines():
            try:
                event = json.loads(line)
            except ValueError:
                continue
            if event.get("crate_name") == "adaptive_fixture":
                rows.append(event)
    return rows

def sample(location):
    pss = []
    for proc in Path("/proc").glob("[0-9]*"):
        try:
            if (proc/"comm").read_bytes().strip() != b"rustc":
                continue
            args = (proc/"cmdline").read_bytes().split(b"\0")
            if b"adaptive_fixture" not in args or not any(os.fsencode(location) in arg for arg in args):
                continue
            for line in (proc/"smaps_rollup").read_bytes().splitlines():
                if line.startswith(b"Pss:"):
                    pss.append(int(line.split()[1]))
                    break
        except OSError:
            pass
    return len(pss), sum(pss)

def build(location, env, step):
    jobs = []
    for offset, lane in enumerate(("a","b")):
        repo = location / lane
        target = repo / "target"
        source = repo / "src/lib.rs"
        answer = step + offset * 100
        # Force rustc to revisit a moderate public API on each local source edit.
        code = f"pub fn answer() -> u64 {{ {answer} }}\n"
        code += "".join(f"pub fn f{i}(x:u64)->u64 {{ x.wrapping_add({answer+i}) }}\n" for i in range(900))
        source.write_text(code)
        ts = int(time.time()) - 3600 + step
        os.utime(source, (ts, ts))
        fingerprints = list((target/"debug/.fingerprint").glob("adaptive-fixture-*"))
        fingerprints.extend((target/"debug/build/adaptive-fixture").glob("*/fingerprint"))
        if step > 1 and not fingerprints:
            raise RuntimeError(f"no fingerprint found for {repo}")
        for folder in fingerprints:
            if folder.is_dir():
                shutil.rmtree(folder)
        jobs.append((repo, answer, dict(env, CARGO_TARGET_DIR=str(target), CARGO_BUILD_BUILD_DIR=str(target))))
    before = len(events(location))
    procs = []
    start = clock()
    limit = start + remaining()
    overlap = peak = samples = 0
    try:
        for repo, _, jobenv in jobs:
            procs.append(subprocess.Popen(["cargo","build","--offline","--quiet","--lib"],
                                          cwd=repo, env=jobenv, start_new_session=True))
        while any(p.poll() is None for p in procs):
            if clock() > limit:
                raise TimeoutError("pair stalled")
            n, kb = sample(location)
            overlap, peak = max(overlap,n), max(peak,kb)
            samples += int(n > 0)
            time.sleep(.01)
        wall = clock() - start
        if any(p.returncode for p in procs):
            raise RuntimeError("Cargo failed")
    finally:
        for p in procs:
            if p.poll() is None:
                try:
                    os.killpg(p.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                p.wait(timeout=2)
    for repo, answer, _ in jobs:
        src = location/"consumer.rs"
        src.write_text('extern crate adaptive_fixture; fn main(){ print!("{}", adaptive_fixture::answer()); }')
        lib = repo/"target/debug/libadaptive_fixture.rlib"
        exe = location/"consumer"
        run(["rustc",str(src),"--edition=2024","--extern",f"adaptive_fixture={lib}","-o",str(exe)],location,env0)
        actual = run([str(exe)], location, env0)
        if actual != str(answer).encode():
            rows = events(location)[before:]
            emit(version=location.name, step=step, lane=repo.name, expected=answer,
                 actual=actual.decode(), routes=[r.get('result') for r in rows])
            raise RuntimeError("stale output")
    rows = events(location)[before:]
    valid = len(rows)==2 and samples and all(
        row.get("result")=="passthrough" and "adaptive active" in (row.get("passthrough_reason") or "")
        and row.get("compiler_runs")==1 and row.get("key_ms")==0 for row in rows)
    result = dict(wall_s=round(wall,4), peak_rustc_pss_kib=peak, overlap=overlap,
                  valid=bool(valid), samples=samples,
                  routes=[r.get("passthrough_reason") or r.get("result") for r in rows])
    emit(version=location.name, step=step, **result)
    return result

def scenario(root, slots):
    os.sched_setaffinity(0,cpus[:slots])
    emit(slots=slots, affinity=sorted(os.sched_getaffinity(0)))
    fixtures = {label: fixture(root,label) for label in bins}
    pairs=[]
    try:
        for step in range(1,10):
            order = list(bins) if step%2==0 else list(reversed(bins))
            row = {label:build(*fixtures[label],step) for label in order}
            if step > 3 and all(r["valid"] for r in row.values()):
                pairs.append(row)
        for label in bins:
            emit(slots=slots, version=label, valid_pairs=len(pairs),
                 medians={field:statistics.median(r[label][field] for r in pairs)
                          for field in ("wall_s","peak_rustc_pss_kib","overlap")} if pairs else None)
        return len(pairs)==6
    finally:
        for label,(location, env) in fixtures.items():
            try:
                subprocess.run([str(bins[label]),"daemon","stop"],cwd=location,env=env,
                               timeout=3,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
            except subprocess.TimeoutExpired:
                pass

def main():
    states=[]
    for slots in (1,2):
        if len(cpus)<slots:
            emit(slots=slots,status="INSUFFICIENT_CPU")
            continue
        with tempfile.TemporaryDirectory(prefix="ks21-",dir="/tmp") as root:
            states.append(scenario(Path(root),slots))
    return len(states)==2 and all(states)

try:
    ok=main()
except (TimeoutError, subprocess.TimeoutExpired) as error:
    emit(status="INCONCLUSIVE",reason=str(error))
    sys.exit(2)
except Exception as error:
    emit(status="ERROR",reason=str(error))
    raise
emit(status="MEASURED" if ok else "INCONCLUSIVE")
sys.exit(0 if ok else 2)
