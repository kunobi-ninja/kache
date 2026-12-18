#!/usr/bin/env bash
# Measurement only, never merge: a Firefox-shaped clang-cl build through two
# kache builds, with a phase trace for every compiler call.
set -euo pipefail
here=$(cygpath -m "$(cd "$(dirname "$0")" && pwd)")
temp=$(cygpath -m "$RUNNER_TEMP")
# Git's sh rewrites `-FID:/a/...` into a path list on the way to a native
# program. Every path below is already in drive-letter form.
export MSYS_NO_PATHCONV=1 MSYS2_ARG_CONV_EXCL='*' 
lab="$temp/lab"
out="$temp/lab-out"
units=${LAB_UNITS:-400}
jobs=$(nproc 2> /dev/null || echo "${NUMBER_OF_PROCESSORS:-4}")
mkdir -p "$lab" "$out"
trap 'cd "$temp" && tar -czf lab-out.tar.gz lab-out || true' EXIT
: > "$temp/kache-empty.toml"
export KACHE_CONFIG="$temp/kache-empty.toml"

echo "cores: $jobs"
make --version | head -1
clang-cl --version | head -2
df -h "$temp" | tail -1
powershell -NoProfile -Command "(Get-MpComputerStatus).RealTimeProtectionEnabled" 2>/dev/null |
  sed 's/^/Defender real-time protection: /' || true

# The runner's STL can be newer than its clang. Take the STL's own escape
# hatch, and drop the STL from the units when that is not enough.
direct() { (cd "$lab/pre/obj" && make -j2 CC=clang-cl ROOT="$lab/pre" FLAGS="$1") > "$out/direct.log" 2>&1; }
python3 "$here/gen.py" "$lab/pre" 2 12 5
defs="-D_ALLOW_COMPILER_AND_STL_VERSION_MISMATCH"
if ! direct "$defs"; then
  grep -m3 'error' "$out/direct.log" || true
  defs=""
  export LAB_NO_STL=1
  rm -rf "$lab/pre"
  python3 "$here/gen.py" "$lab/pre" 2 12 5
  direct "" || { tail -20 "$out/direct.log"; exit 1; }
fi
echo "extra defines: [$defs]"
python3 "$here/gen.py" "$lab/a" "$units" 220 170
python3 "$here/gen.py" "$lab/b" "$units" 220 170
(cd "$lab/a/obj" && make -j"$jobs" show-env && make -j"$jobs" show-env) || true

# The same tree with no cache in front of the compiler, for scale.
start=$(date +%s%3N)
(cd "$lab/a/obj" && make -j"$jobs" CC=clang-cl ROOT="$lab/a" FLAGS="-O1 -MD $defs") > "$out/no-kache.log" 2>&1 ||
  { tail -20 "$out/no-kache.log"; exit 1; }
echo "no kache, $units units at -j$jobs: $(($(date +%s%3N) - start)) ms"

clean() { find "$1/obj" \( -name '*.obj' -o -name '*.pp' \) -delete; }
build() { # tree, jobs, log
  (cd "$1/obj" && make -j"$2" CC="$kache clang-cl" ROOT="${LAB_ROOT:-$1}" FLAGS="$flags" ${deps:+DEPS=1}) > "$3" 2>&1
}

# Pick the richest flag set this kache caches, so a refused flag cannot turn
# the whole run into passthroughs.
kache="$temp/bin-pr/kache.exe"
hits=0
for candidate in "-O1 -MD -ffile-reproducible -Xclang -fansi-escape-codes|1" "-ffile-reproducible|1" "|"; do
  flags="${candidate%|*} $defs"
  deps=${candidate#*|}
  export KACHE_CACHE_DIR="$temp/kc-pre"
  rm -rf "$temp/kc-pre"
  "$kache" daemon start > /dev/null 2>&1 || true
  clean "$lab/pre"
  if build "$lab/pre" 2 "$out/pre-cold.log"; then
    clean "$lab/pre"
    build "$lab/pre" 2 "$out/pre-warm.log" || true
  else
    tail -20 "$out/pre-cold.log"
  fi
  "$kache" report --format json --since 1h > "$out/pre-report.json" 2> /dev/null || true
  "$kache" daemon stop > /dev/null 2>&1 || true
  hits=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1], encoding="utf-8"))["summary"]["local_hits"])' "$out/pre-report.json" 2> /dev/null || echo 0)
  echo "flags [$flags] deps [$deps]: $hits hits"
  python3 -c 'import json,sys; [print("  ", r.get("count"), r.get("reason")) for r in (json.load(open(sys.argv[1], encoding="utf-8")).get("bypass") or {}).get("reasons") or []]' "$out/pre-report.json" 2> /dev/null || true
  [ "$hits" -ge 2 ] && break
done
[ "$hits" -ge 2 ] || { echo "no flag set is cached"; exit 1; }

phase() { # variant, name, tree
  local dir="$out/$1/$2"
  mkdir -p "$dir/phases"
  export KACHE_PHASE_TRACE_DIR="$dir/phases"
  local start end
  start=$(date +%s%3N)
  build "$3" "$jobs" "$dir/make.log" || { tail -30 "$dir/make.log"; exit 1; }
  end=$(date +%s%3N)
  unset KACHE_PHASE_TRACE_DIR
  sleep 2
  "$kache" report --format json --since 2h > "$dir/report.json" 2> "$dir/report.err" || true
  python3 "$here/summary.py" "$1 $2" "$dir/report.json" "$start" "$end" "$dir/phases" | tee "$dir/summary.txt"
}

for variant in base pr; do
  kache="$temp/bin-$variant/kache.exe"
  export KACHE_CACHE_DIR="$temp/kc-$variant"
  mkdir -p "$out/$variant"
  "$kache" --version
  "$kache" daemon start
  "$kache" doctor > "$out/$variant/doctor.txt" 2>&1 || true
  clean "$lab/a"
  clean "$lab/b"
  phase "$variant" 1-cold-a "$lab/a"
  clean "$lab/a"
  phase "$variant" 2-same-checkout "$lab/a"
  clean "$lab/a"
  phase "$variant" 3-same-checkout-again "$lab/a"
  phase "$variant" 4-new-checkout "$lab/b"
  clean "$lab/b"
  phase "$variant" 5-new-checkout-again "$lab/b"
  "$kache" stats > "$out/$variant/stats.txt" 2>&1 || true
  "$kache" daemon stop || true
  find "$KACHE_CACHE_DIR" -maxdepth 3 -name '*.log' -size -20M -exec cp {} "$out/$variant/" \; 2> /dev/null || true
done
echo "lab finished"
