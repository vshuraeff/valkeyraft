#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

cargo fetch --locked
exec cargo gate --base HEAD --full --slow scenarios measurements
