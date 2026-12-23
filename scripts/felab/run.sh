#!/usr/bin/env bash
# First-edit lab: one project, several variants, alternating order.
# Scratch branch only, never merge.
#
#   run.sh <kache binary> <project> <edit> <reps> name=ENV[;ENV] ...   (name=- is the defaults)
set -euo pipefail

kache=$1 project=$2 edit=$3 reps=$4
shift 4
here=$(cd "$(dirname "$0")" && pwd)

export FE_ROOT=${FE_ROOT:-$RUNNER_TEMP/fe}
export FE_SHORT=${FE_SHORT:-/tmp/kfe}
mkdir -p "$FE_ROOT/src" "$FE_ROOT/bin" "$FE_ROOT/home" "$FE_ROOT/cargo-home" "$FE_ROOT/out"

# The subjects build with the toolchain this repository pins.
export FE_TOOLCHAIN_BIN=$(dirname "$(rustup which cargo)")
"$FE_TOOLCHAIN_BIN/rustc" --version
ln -sf "$(command -v cmake)" "$FE_ROOT/bin/cmake"

# The subject and its commit come from the benchmark scenario of the same name.
scenario="$here/../../scenarios/bench-$project/scenario.toml"
repo=$(sed -n 's/^repo *= *"\(https:[^"]*\)"/\1/p' "$scenario" | head -1)
ref=$(sed -n 's/^ref *= *"\(.*\)"/\1/p' "$scenario" | head -1)
[ -n "$repo" ] && [ -n "$ref" ] || { echo "no source in $scenario" >&2; exit 2; }
if [ ! -d "$FE_ROOT/src/$project/.git" ]; then
  git -c core.hooksPath=/dev/null clone --quiet "$repo" "$FE_ROOT/src/$project"
fi
git -C "$FE_ROOT/src/$project" -c core.hooksPath=/dev/null checkout --quiet --detach "$ref"
(cd "$FE_ROOT/src/$project" && env -i PATH="$FE_TOOLCHAIN_BIN:/usr/bin:/bin" HOME="$FE_ROOT/home" \
  CARGO_HOME="$FE_ROOT/cargo-home" cargo fetch --locked)

[ -z "${FE_SETUP_ONLY:-}" ] || exit 0

variants=("$@")
for rep in $(seq 1 "$reps"); do
  # Rotate the order so each variant takes each position in turn.
  order=()
  for ((i = 0; i < ${#variants[@]}; i++)); do
    order+=("${variants[(i + rep - 1) % ${#variants[@]}]}")
  done
  for variant in "${order[@]}"; do
    name=${variant%%=*} envs=${variant#*=}
    args=()
    if [ "$envs" != "-" ]; then
      IFS=';' read -ra pairs <<<"$envs"
      for pair in "${pairs[@]}"; do args+=(--env "$pair"); done
    fi
    python3 "$here/fe.py" --project "$project" --edit "$edit" --extended \
      --label "$project-$edit-$name-r$rep" --kache "$kache" ${args[@]+"${args[@]}"} ||
      echo "RUN FAILED: $project-$edit-$name-r$rep"
  done
done
python3 "$here/summary.py" "$FE_ROOT/out" | tee "$FE_ROOT/out/summary.txt"
