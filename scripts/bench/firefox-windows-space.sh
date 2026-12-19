#!/usr/bin/env bash
# Both Firefox jobs build under RUNNER_TEMP, which can be on a different
# volume from the checkout. Keep the floor per job.
set -eu
scratch=${RUNNER_TEMP:?}
scratch=${scratch//\\//}
available=$(df -Pk "$scratch" | awk 'NR == 2 {print $4}')
if ! [[ $available =~ ^[0-9]+$ ]]; then
    echo "::error::Could not measure free space on the Firefox scratch volume"
    exit 1
fi
echo "Firefox scratch volume: $((available / 1048576)) GiB free (need 120 GiB)"
if (( available >= 120 * 1048576 )); then
    exit 0
fi

echo "::error::Insufficient free space for Firefox on Windows"
# These directories may contain other jobs' files. Report totals only.
usage() {
    local size
    [[ -d $2 ]] || return 0
    if size=$(du -sk "$2" 2>/dev/null); then
        echo "$1: ${size%%[[:space:]]*} KiB"
    else
        echo "$1: size unavailable"
    fi
}
usage 'Runner scratch' "$scratch"
usage 'Checkout' .
usage 'Shared Mozilla tools' 'C:/mozbuild-shared'
if [[ -n ${LOCALAPPDATA:-} ]]; then
    local_data=${LOCALAPPDATA//\\//}
    usage 'Service account temp' "$local_data/Temp"
    usage 'Service account Kache' "$local_data/kache"
fi
exit 1
