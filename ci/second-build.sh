#!/usr/bin/env bash
# a second build of the node for the scenarios of a rolling upgrade: the same source with another commit in its
# version text, in target/release/valkeyraft-second. it shares the cache of the first build, so only one crate is
# compiled, and nothing else may start a node from target/release meanwhile. a release cannot get this text: it
# is built from a clean tree in deploy/Dockerfile, and ci/image.sh compares its commit
set -euo pipefail
cd "$(dirname "$0")/.."

build=(cargo build --offline --locked --release --package valkeyraft-server)
first=target/release/valkeyraft
VR_COMMIT=second-build "${build[@]}"
cp "$first" "$first-second"
# cargo gives both the same name. when the next build fails, no program of the wrong text is left under it
rm "$first"
env -u VR_COMMIT "${build[@]}"
"$first" --version
"$first-second" --version
