#!/usr/bin/env bash
# starts the nodes of deploy/compose.n5.yaml, then those of deploy/compose.dual.yaml, and checks that they are one
# cluster each:
#   bash ci/compose-files.sh [image]    without an image it builds one
# a write on each node with data is read on each other one, every such node names the same members, and the backends hold
# the same data. the last check is that the project leaves nothing behind
set -euo pipefail
cd "$(dirname "$0")/.."
[[ $# -le 1 ]] || exit 2

run="$(date +%s)-$$"
export VR_IMAGE=${1:-vr-compose-$run:check}
VR_COMMIT=$(git rev-parse HEAD)
export VR_COMMIT
# the cluster of one file: sets project and compose
use() {
    project="vr-$1-$run"
    compose=(docker compose --project-name "$project" --file "deploy/compose.$1.yaml")
}
use n5
started=false
built=false
cleanup() {
    local result=$?
    trap - EXIT
    if "$started"; then
        if ((result != 0)); then "${compose[@]}" logs --tail 30 || true; fi
        "${compose[@]}" down --volumes || result=1
    fi
    if "$built"; then
        docker image rm "$VR_IMAGE" || result=1
    fi
    exit "$result"
}
trap cleanup EXIT
trap 'exit 143' TERM
trap 'exit 130' INT

if [[ $# == 0 ]]; then
    "${compose[@]}" build valkeyraft-0
    built=true
fi
# the file of a node that joins has no cluster here, so only its form is checked
docker run --rm --name "$project-config" --platform linux/amd64 --network none \
    -v "$PWD/deploy/node-join.toml:/node.toml:ro" "$VR_IMAGE" check-config --config /node.toml

# how many containers, volumes and networks this project has. a query that fails is no 0: it ends the check
parts() {
    local ids filter="label=com.docker.compose.project=$project"
    ids=$(docker ps --all --quiet --filter "$filter" &&
        docker volume ls --quiet --filter "$filter" &&
        docker network ls --quiet --filter "$filter") || return
    wc -w <<<"$ids"
}
client() {
    local node=$1
    shift
    "${compose[@]}" exec -T "valkey-$node" valkey-cli --raw -e -h "valkeyraft-$node" -p 7000 "$@"
}

# check <file> <containers, volumes and networks> <id of the arbiter or nothing> <ids of the nodes with data...>
check() {
    local made=$2 arbiter=$3 count from to node first want owners voters members table digests reply try
    use "$1"
    shift 3
    local nodes=("$@")
    started=true
    "${compose[@]}" up --no-build --wait --wait-timeout 120
    # the count sees them, so its 0 at the end means something
    count=$(parts)
    ((count == made))

    for from in "${nodes[@]}"; do
        [[ $(client "$from" SET "from-$from" "value-$from") == OK ]]
    done
    for to in "${nodes[@]}"; do
        client "$to" RING SYNC
        for from in "${nodes[@]}"; do
            [[ $(client "$to" GET "from-$from") == "value-$from" ]]
        done
        echo "node $to read the write of each node"
    done

    # an address is left out, because each node shows those of its own file until a command names one, and so is
    # what moves: cursor, applied, durable, lag
    want=$(printf 'id=%s kind=data state=voter\n' "${nodes[@]}")
    owners=$(IFS=,; echo "${nodes[*]}")
    voters=$owners
    if [[ -n $arbiter ]]; then
        want+=$'\n'"id=$arbiter kind=arbiter state=voter"
        voters+=",$arbiter"
    fi
    first=
    for node in "${nodes[@]}"; do
        members=$(client "$node" RING MEMBERS)
        table=${members%%$'\n'*}
        echo "node $node: $table"
        [[ $table == *" voters=$voters owners=$owners "* && $table == "${first:=$table}" ]]
        [[ $(awk 'NR > 1 { print $1, $3, $4 }' <<<"$members") == "$want" ]]
    done

    # on a flagged connection, which also sees a key past its deadline. the marker is a part of the digest, so the
    # nodes agree when each one has applied the last barrier
    for ((try = 1; ; try++)); do
        digests=
        for node in "${nodes[@]}"; do
            reply=$(printf 'CLIENT IMPORT-SOURCE ON\nDEBUG DIGEST\n' |
                "${compose[@]}" exec -T "valkey-$node" valkey-cli -e -s /run/valkeyraft/valkey.sock)
            [[ $reply =~ ^OK.([0-9a-f]{40})$ ]]
            digests+="${BASH_REMATCH[1]}"$'\n'
        done
        if (($(sort -u <<<"${digests%$'\n'}" | wc -l) == 1)); then break; fi
        if ((try == 20)); then
            printf 'the backends differ:\n%s' "$digests" >&2
            exit 1
        fi
        sleep 0.5
    done
    echo "digest of each backend: ${digests%%$'\n'*}"

    "${compose[@]}" down --volumes
    started=false
    count=$(parts)
    ((count == 0))
    echo "nothing is left of $project, after $SECONDS s"
}

check n5 26 "" 0 1 2 3 4
# five containers, five volumes and three networks. its arbiter is ready, because `up` waits for each probe
check dual 13 2 0 1
