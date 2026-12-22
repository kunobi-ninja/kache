#!/usr/bin/env bash
# First-edit lab: where the time of the edited crate's compile goes in each
# phase. Scratch branch only, never merge.
#
#   diag.sh <kache binary> <project> <edit> <crate name>
#
# A wrapper around rustc adds -Ztime-passes to every compile of that crate and
# keeps the report out of the compiler's stderr.
set -euo pipefail

kache=$1 project=$2 edit=$3 crate=$4
here=$(cd "$(dirname "$0")" && pwd)
export FE_ROOT=${FE_ROOT:-$RUNNER_TEMP/fe}
export FE_SHORT=${FE_SHORT:-/tmp/kfe}
FE_SETUP_ONLY=1 bash "$here/run.sh" "$kache" "$project" "$edit" 1
export FE_TOOLCHAIN_BIN=$(dirname "$(rustup which cargo)")

wrap=$FE_ROOT/wrap
log=$FE_ROOT/out/rustc-passes.txt
mkdir -p "$wrap"
: >"$log"
{
  echo '#!/bin/sh'
  echo "real=$FE_TOOLCHAIN_BIN/rustc"
  echo "log=$log"
  echo "tmpdir=$wrap"
  echo "crate=$crate"
  cat "$here/rustc-passes.sh"
} >"$wrap/rustc"
chmod +x "$wrap/rustc"

mark() { echo "@@ $*" | tee -a "$log"; }
label=$project-$edit-diag

# Without debug info a leaf crate gets no .debug_gdb_scripts section. Does a
# compile from another checkout's state then reuse its codegen units?
mark "C without debug info: cold (w1), new worktree (w2), two edits (w2), new worktree with the edits (w3), an edit there"
python3 "$here/fe.py" --project "$project" --edit "$edit" --extended --label "$label-C0" \
  --kache "$kache" --env "RUSTC=$wrap/rustc" --env "KACHE_INCREMENTAL_CRATES=$crate" \
  --env CARGO_PROFILE_DEV_DEBUG=0
mark "C: cold (w1), new worktree (w2), two edits (w2), new worktree with the edits (w3), an edit there"
python3 "$here/fe.py" --project "$project" --edit "$edit" --extended --keep --label "$label-C" \
  --kache "$kache" --env "RUSTC=$wrap/rustc" --env "KACHE_INCREMENTAL_CRATES=$crate"

# How the restored files reached the new worktree: link count and inode.
w1=$FE_ROOT/runs/$label-C/w1 w2=$FE_ROOT/runs/$label-C/w2
libs() {
  local root=$1
  shift
  find "$root/target/debug" -path '*incremental*' -prune -o -type f \( "$@" \) -print
}
first=$(libs "$w2" -name '*.so' -o -name '*.dylib' | sort | sed -n 1p)
for f in "$first" "$w1${first#"$w2"}"; do
  stat -c '%h links, inode %i, %s bytes: %n' "$f" 2>/dev/null ||
    stat -f '%l links, inode %i, %z bytes: %N' "$f" || true
done | tee "$FE_ROOT/out/restored-files.txt"

# The same bytes in new files: does the next compile slow down again?
recopy() {
  libs "$w2" "$@" | while read -r f; do cp -p "$f" "$f.kfe" && mv "$f.kfe" "$f"; done
}
rebuild() {
  mark "$2"
  python3 "$here/fediag.py" "$label-C" w2 "$project" "$edit" "$1" "$kache" \
    "RUSTC=$wrap/rustc" "KACHE_INCREMENTAL_CRATES=$crate"
}
rebuild 11 "w2 again, nothing replaced"
recopy -name '*.so' -o -name '*.dylib'
rebuild 12 "w2 after its proc-macro libraries were replaced by copies"
recopy -name '*.rlib' -o -name '*.rmeta'
rebuild 13 "w2 after its rlib and rmeta files were replaced by copies"
rebuild 14 "w2 again, nothing replaced"

python3 "$here/passes.py" "$log" 12 | tee "$FE_ROOT/out/passes-summary.txt"
