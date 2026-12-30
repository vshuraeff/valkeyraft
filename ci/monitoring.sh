#!/usr/bin/env bash
# the alert rules and their series in deploy/monitoring, checked by promtool.
#   bash ci/monitoring.sh                  check
#   bash ci/monitoring.sh install <dir>    put promtool there, out of the image of prometheus (linux)
set -euo pipefail
cd "$(dirname "$0")/.."

image=prom/prometheus:v3.17.0@sha256:a6f2ddb4d32d78318cb4b13444db5bc15121785be19b74599ae1067a9a20761c
releases=https://github.com/prometheus/prometheus/releases/tag/v3.17.0

case ${1:-} in
    '') ;;
    install)
        dir=${2:?a directory of PATH}
        id=$(docker create "$image")
        trap 'docker rm "$id" >/dev/null' EXIT
        docker cp "$id:/bin/promtool" "$dir/promtool"
        # no exec: the trap has to run
        "$dir/promtool" --version
        exit 0
        ;;
    *)
        printf 'Usage: bash ci/monitoring.sh [install <dir>]\n' >&2
        exit 2
        ;;
esac

if ! command -v promtool >/dev/null; then
    {
        echo 'promtool is not in PATH. Get it:'
        echo '  on linux:  bash ci/monitoring.sh install ~/.local/bin'
        echo "  elsewhere: from the archive for your system at $releases"
    } >&2
    exit 1
fi
cd deploy/monitoring
promtool --version
promtool check rules --lint=all --lint-fatal alerts.yaml
exec promtool test rules alerts.test.yaml
