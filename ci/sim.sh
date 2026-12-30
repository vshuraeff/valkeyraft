#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

export RUST_TEST_THREADS="${RUST_TEST_THREADS:-4}"
cargo fetch --locked
case ${1:-} in
    '')
        exec cargo gate --base HEAD --full sim
        ;;
    nightly)
        unset VR_SIM_SEED VR_SIM_AFTER
        export VR_SIM_SEEDS="${VR_SIM_SEEDS:-100000}"
        printf 'Simulation starts at seed 0 (N=3 and N=5 budget %s, test threads %s)\n' "$VR_SIM_SEEDS" "$RUST_TEST_THREADS"
        exec cargo test --offline --locked --release --package valkeyraft-core --test sim -- --show-output
        ;;
    *)
        printf 'Usage: bash ci/sim.sh [nightly]\n' >&2
        exit 2
        ;;
esac
