#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

# both take deny.toml from here
cargo deny --locked check "$@"
exec cargo deny --manifest-path bench/raft/Cargo.toml --locked check "$@"
