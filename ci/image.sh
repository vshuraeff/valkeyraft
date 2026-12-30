#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

# the release tests the exact digest it just built
project="vr-image-$(date +%s)-$$"
commit=$(git rev-parse HEAD)
export VR_IMAGE=${1:-$project:check}
next=$project:next
compose=(docker compose --project-name "$project" --file deploy/compose.yaml)
[[ $# -le 1 ]] || exit 2
started=false
built=false
tagged=false
doc=$(mktemp -d "${TMPDIR:-/tmp}/vr-image-doc.XXXXXXXX")
cleanup() {
    local result=$?
    trap - EXIT
    rm -rf "$doc"
    if "$started"; then
        if ((result != 0)); then "${compose[@]}" logs --tail 30 || true; fi
        "${compose[@]}" down --volumes || result=1
    fi
    if "$tagged"; then
        docker image rm "$next" || result=1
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
    docker buildx build --platform linux/amd64 --load -f deploy/Dockerfile \
        --build-arg "VR_COMMIT=$commit" -t "$VR_IMAGE" .
    built=true
fi
version=$(docker run --rm --name "$project-version" --platform linux/amd64 "$VR_IMAGE" --version)
echo "$version"
[[ $version == *"(commit $commit,"* ]]
license='MIT AND BSD-3-Clause'
label='{{index .Config.Labels "org.opencontainers.image.licenses"}}'
[[ $(docker image inspect --format "$label" "$VR_IMAGE") == "$license" ]]
cargo metadata --offline --locked --no-deps --format-version 1 |
    jq -e --arg license "$license" 'all(.packages[]; .license == $license)'
docker run --rm --name "$project-doc" --platform linux/amd64 --entrypoint tar "$VR_IMAGE" \
    -C /usr/share/doc/valkeyraft -cf - . | tar -xf - -C "$doc"
for file in LICENSE NOTICE licenses/LICENSE-VALKEY licenses/LICENSE-LUA; do
    cmp "$file" "$doc/$file"
done
bash ci/notices.sh --check "$doc/LICENSE-CRATES"
# the runbook trusts the exit status of sync, and the one of busybox hides the errors of a disk
sync=$(docker run --rm --name "$project-sync" --platform linux/amd64 --entrypoint sh "$VR_IMAGE" -c 'sync --version')
[[ $sync == *coreutils* ]]
if [[ -f crates/server/src/client/input.rs ]]; then
    # keep the glibc limit with the request memory budget, also after a change of base image
    limit='{{range .Config.Env}}{{if eq . "MALLOC_MMAP_THRESHOLD_=131072"}}yes{{end}}{{end}}'
    [[ $(docker image inspect --format "$limit" "$VR_IMAGE") == yes ]]
fi
docker run --rm --name "$project-config" --platform linux/amd64 \
    -v "$PWD/deploy/node0.toml:/node.toml:ro" "$VR_IMAGE" check-config --config /node.toml

started=true
"${compose[@]}" up --no-build --wait --wait-timeout 120
# each backend shares a private network with its node
client() {
    local node=$1
    shift
    "${compose[@]}" exec -T "valkey-$node" valkey-cli --raw -e -h "valkeyraft-$node" -p 7000 "$@"
}

for from in 0 1 2; do
    key="$project-$from"
    reply=$(client "$from" SET "$key" "value-$from")
    [[ $reply == OK ]]
    for to in 0 1 2; do
        client "$to" RING SYNC
        value=$(client "$to" GET "$key")
        [[ $value == "value-$from" ]]
        echo "node $to read the write of node $from"
    done
done
client 2 RING INFO

# the script of the operator on containers. a second name of the image is enough for that: what two builds do
# with one cluster is the subject of the scenarios in upgrade.rs
docker image tag "$VR_IMAGE" "$next"
tagged=true
export COMPOSE_PROJECT_NAME=$project COMPOSE_FILE=deploy/compose.yaml
nodes=(valkeyraft-0 valkeyraft-1 valkeyraft-2)
bash ci/upgrade.sh --dry-run "$next" "${nodes[@]}"
bash ci/upgrade.sh "$next" "${nodes[@]}"
for node in 0 1 2; do
    id=$("${compose[@]}" ps --quiet "valkeyraft-$node")
    [[ $(docker inspect -f '{{.Config.Image}}' "$id") == "$next" ]]
    client "$node" RING SYNC
    [[ $(client "$node" GET "$project-$node") == "value-$node" ]]
    echo "node $node runs the next image and has its write"
done
"${compose[@]}" stop

for node in 0 1 2; do
    id=$("${compose[@]}" ps --all --quiet "valkeyraft-$node")
    code=$(docker inspect -f '{{.State.ExitCode}}' "$id")
    echo "node $node stopped with $code"
    # a build before the drain handler exits on the signal itself
    [[ $code == 0 || ( $code == 143 && ! -f crates/server/src/drain.rs ) ]]
done

# A9: hold a reply, then remove the backend from the network while its kernel still has the connection.
"${compose[@]}" down --volumes
compose+=(-f ci/backend-ends.yaml)
"${compose[@]}" up --no-build --wait --wait-timeout 120
backend=$("${compose[@]}" ps --quiet valkey-0)
node=$("${compose[@]}" ps --quiet valkeyraft-0)
network=${project}_pair-0
wait_status() {
    local start=${3:-$SECONDS} status
    while true; do
        status=$(docker exec "$node" valkeyraft probe status --config /tcp-node)
        if (( SECONDS - start >= $2 )); then
            echo "missing $1 in $status" >&2
            return 1
        fi
        if [[ $status =~ $1 ]]; then
            echo "node 0 reported $1 after $((SECONDS - start)) s"
            return
        fi
        sleep 0.2
    done
}
[[ $(client 0 INCR counter) == 1 ]]
# Let the backend finish the command while disconnected. It must answer the first reopen.
paused=$SECONDS
docker exec "$backend" valkey-cli -e -s /run/valkeyraft/valkey.sock CLIENT PAUSE 10000 ALL
[[ $(client 1 INCR counter) == 2 ]]
wait_status '"queue":[1-9]' 5
cut=$SECONDS
docker network disconnect "$network" "$backend"
(( SECONDS - paused < 10 ))
wait_status '"reason":"backend_down"' 30 "$cut"
docker network connect --alias valkey-0 "$network" "$backend"
wait_status '"reason":null' 20
client 0 RING SYNC
[[ $(client 0 GET counter) == 2 ]]
[[ $(client 0 INCR counter) == 3 ]]
client 1 RING SYNC
[[ $(client 1 GET counter) == 3 ]]
echo "the node applied each increment once across a network cut"
