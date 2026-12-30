#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

cargo fetch --locked
cargo gate --base HEAD --full --quick
exec bash ci/deps.sh
