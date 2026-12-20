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
    [[ -d $2 ]] || return 0
    # Node is already on PATH in both jobs. Windows timeout.exe sleeps
    # instead of limiting a command. Keep five scans below the five-minute cap.
    node - "$1" "$2" <<'JS'
const { spawnSync } = require('node:child_process')
const [label, directory] = process.argv.slice(2)
const result = spawnSync('du', ['-sk', directory], {
    encoding: 'utf8', timeout: 40000, killSignal: 'SIGKILL'
})
const size = result.status === 0 && result.stdout.match(/^([0-9]+)\s/)
if (size) console.log(label + ': ' + size[1] + ' KiB')
else if (result.error?.code === 'ETIMEDOUT') console.log(label + ': scan timed out')
else console.log(label + ': size unavailable')
JS
}
usage 'Runner scratch' "$scratch"
usage 'Checkout' .
if [[ -n ${LOCALAPPDATA:-} ]]; then
    local_data=${LOCALAPPDATA//\\//}
    usage 'Service account temp' "$local_data/Temp"
    usage 'Service account Kache' "$local_data/kache"
fi
usage 'Shared Mozilla tools' 'C:/mozbuild-shared'
exit 1
