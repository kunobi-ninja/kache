#!/bin/bash
# Scratch only. What does each way of asking clang-cl for its read set list?
set -u
export MSYS_NO_PATHCONV=1 MSYS2_ARG_CONV_EXCL='*'
here=$(cygpath -m "$(cd "$(dirname "$0")" && pwd)")
work="$(cygpath -m "$RUNNER_TEMP")/rs"
rm -rf "$work"
mkdir -p "$work/src" "$work/inc" "$work/out"
cat > "$work/inc/h.h" <<'EOF'
#pragma once
#if __has_include("only_probed.h")
#define USER_PROBE 1
#endif
inline int from_h() { return 1; }
EOF
echo "#define NEVER_INCLUDED 1" > "$work/inc/only_probed.h"
echo "#define FORCED 1" > "$work/inc/forced.h"
cat > "$work/src/t.cpp" <<'EOF'
#include <vector>
#include <string>
#include "h.h"
#if __has_include(<coroutine>)
#define HAVE_CORO 1
#endif
#if __has_include(<no_such_header_anywhere.h>)
#define HAVE_NONE 1
#endif
int f() { std::vector<std::string> v; return (int)v.size() + from_h(); }
EOF
clang-cl --version | head -1
defs="-D_ALLOW_COMPILER_AND_STL_VERSION_MISMATCH"
cd "$work/out"

run() {
  label=$1
  shift
  start=$(date +%s%N)
  clang-cl "$@" > "$label.log" 2>&1
  code=$?
  end=$(date +%s%N)
  echo "$label: exit=$code $(( (end - start) / 1000000 )) ms"
  head -5 "$label.log"
}

common=(-O1 -MD $defs "-I$work/inc" "-FI$work/inc/forced.h")
# What a Firefox rule passes: its own depfile, no system headers.
run caller "${common[@]}" -Xclang -MP -Xclang -dependency-file -Xclang caller.pp -Xclang -MT -Xclang t.obj \
  /c "$work/src/t.cpp" /Focaller.obj
# The same, plus a private list of every header entered.
run union "${common[@]}" -Xclang -MP -Xclang -dependency-file -Xclang union.pp -Xclang -MT -Xclang t.obj \
  -Xclang -header-include-file -Xclang "$work/out/union.hif" \
  /c "$work/src/t.cpp" /Founion.obj
# A depfile with system headers, as the /EP capture asks for.
run full "${common[@]}" -Xclang -dependency-file -Xclang full.pp -Xclang -MT -Xclang t.obj -Xclang -sys-header-deps \
  /c "$work/src/t.cpp" /Fofull.obj
run ep "${common[@]}" -Xclang -dependency-file -Xclang ep.pp -Xclang -MT -Xclang t.obj -Xclang -sys-header-deps \
  /EP "$work/src/t.cpp"
run show "${common[@]}" /showIncludes /c "$work/src/t.cpp" /Foshow.obj
# Two dependency files in one compile: which one does cc1 write?
run twice "${common[@]}" -Xclang -dependency-file -Xclang twice-a.pp -Xclang -MT -Xclang t.obj \
  -Xclang -dependency-file -Xclang twice-b.pp -Xclang -sys-header-deps \
  /c "$work/src/t.cpp" /Fotwice.obj
ls -la "$work/out" | head -40
cmp caller.obj union.obj && echo "caller.obj == union.obj"
cmp caller.pp union.pp; echo "caller.pp vs union.pp (target names differ only if listed above): $?"
python3 -I "$here/readset.py" "$work/out"
