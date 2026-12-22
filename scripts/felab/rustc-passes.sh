# Body of the rustc wrapper diag.sh writes. It sets real, log, tmpdir and
# crate above this text. Scratch branch only, never merge.
case " $* " in
  *" --crate-name $crate "*) ;;
  *) exec "$real" "$@" ;;
esac
case " $* " in
  *incremental=*) mode=incremental ;;
  *) mode=plain ;;
esac
kind=$(echo " $* " | sed -n 's/.* --crate-type \([a-z-]*\) .*/\1/p')
case " $* " in
  *" --test "*) kind=test ;;
esac
tmp=$(mktemp "$tmpdir/err.XXXXXX")
RUSTC_BOOTSTRAP=1 "$real" "$@" -Zincremental-info -Ztime-passes 2>"$tmp"
code=$?
# One block per compile, written at once: compiles of one crate name overlap.
{
  echo "=== $(date +%H:%M:%S) cwd=$(pwd) mode=$mode kind=${kind:-unknown}"
  grep -E '^(time:|\[incremental\])' "$tmp"
  echo "EXIT $code"
} >>"$log"
grep -v -E '^(time:|\[incremental\])' "$tmp" >&2
rm -f "$tmp"
exit $code
