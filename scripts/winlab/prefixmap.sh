#!/bin/bash
# Scratch only. Which spellings of a prefix map does clang-cl honour, and what
# does the object still say about the checkout afterwards?
set -u
export MSYS_NO_PATHCONV=1 MSYS2_ARG_CONV_EXCL='*'
here=$(cygpath -m "$(cd "$(dirname "$0")" && pwd)")
work="$(cygpath -m "$RUNNER_TEMP")/pm"
workw="$(cygpath -w "$RUNNER_TEMP")\\pm"
rm -rf "$work"
mkdir -p "$work/src" "$work/inc" "$work/out"
cat > "$work/inc/h.h" <<'EOF'
static const char *where_h(void) { return __FILE__; }
EOF
cat > "$work/src/t.c" <<'EOF'
#include "h.h"
const char *where(void) { return __FILE__; }
const char *where2(void) { return where_h(); }
int line(void) { return __LINE__; }
EOF
clang-cl --version
echo "work=$work workw=$workw"

try() {
  label=$1
  src=$2
  shift 2
  echo
  echo "=== $label: clang-cl $* /c $src"
  (cd "$work/out" && clang-cl "$@" /c "$src" "/Fo$label.obj") > "$work/out/$label.log" 2>&1
  echo "exit=$?"
  head -12 "$work/out/$label.log"
  [ -f "$work/out/$label.obj" ] && python3 -I "$here/objpaths.py" "$work/out/$label.obj"
}

fwd="$work/src/t.c"
bck="$workw\\src\\t.c"
ifwd="-I$work/inc"
ibck="-I$workw\\inc"
to="Z:/kache-root"

try plain "$fwd" "$ifwd"
try z7-fwd "$fwd" "$ifwd" -Z7
try z7-bck "$bck" "$ibck" -Z7
try direct-fwd "$fwd" "$ifwd" -Z7 "-ffile-prefix-map=$work=$to"
try escape-fwd "$fwd" "$ifwd" -Z7 "/clang:-ffile-prefix-map=$work=$to"
try escape-bck "$bck" "$ibck" -Z7 "/clang:-ffile-prefix-map=$workw=$to"
try escape-both "$bck" "$ifwd" -Z7 "/clang:-ffile-prefix-map=$workw=$to" "/clang:-ffile-prefix-map=$work=$to"
try escape-both-nocmd "$bck" "$ifwd" -Z7 "/clang:-ffile-prefix-map=$workw=$to" "/clang:-ffile-prefix-map=$work=$to" -gno-codeview-command-line
try escape-nodebug "$fwd" "$ifwd" "/clang:-ffile-prefix-map=$work=$to"
try xclang-fwd "$fwd" "$ifwd" -Z7 -Xclang "-fdebug-prefix-map=$work=$to" -Xclang "-fmacro-prefix-map=$work=$to"
try debug-only-fwd "$fwd" "$ifwd" -Z7 "-fdebug-prefix-map=$work=$to"
try macro-only-fwd "$fwd" "$ifwd" "-fmacro-prefix-map=$work=$to"
try compdir "$fwd" "$ifwd" -Z7 "-fdebug-compilation-dir=." -gno-codeview-command-line
try reproducible "$fwd" "$ifwd" -Z7 -ffile-reproducible "/clang:-ffile-prefix-map=$work=$to" -gno-codeview-command-line
