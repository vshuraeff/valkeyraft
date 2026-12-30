#!/usr/bin/env bash
# moves the nodes of a cluster to another image, one after another, while the cluster serves.
# the way back is the same command with the image from before.
#
#   bash ci/upgrade.sh [--dry-run] <image> <node>...
#   bash ci/upgrade.sh valkeyraft:1.0.1 valkeyraft-0 valkeyraft-1 valkeyraft-2
#
# a node is stopped only after `valkeyraft probe rollout` said yes on it, and the next one is touched only after
# it said yes again on the node before. else the script ends with code 1 and with what the node said. a command
# that failed says nothing of the node: when it is not known that a node has ended, nothing is started in its
# place, and the script ends. it does not hold back another operator: run one at a time.
#
#   COMPOSE_FILE     as for docker compose, deploy/compose.yaml of this tree by default. a node is a service there,
#                    and its image is ${VR_IMAGE}
#   UPGRADE_WAIT_S   how long a node may take to come back, 300 by default. it replays its log after a restart
#   UPGRADE_DRIVER   a bash script for nodes that do not run under compose. it is called with `probe`, `stop` or
#                    `start`, the node and the image, and ends with 0 when its own work went through.
#                    probe: runs `valkeyraft probe rollout` and passes on its output and its code.
#                    stop: sends SIGTERM, waits, and when it has seen that the node is gone it prints
#                    `exited <code of the node>` as its last line and ends with 0, whatever that code is. without
#                    this line, or with another code of its own, the node counts as one that can still run.
#                    start: does not wait until the node is ready
set -euo pipefail

dry=false
if [[ ${1:-} == --dry-run ]]; then
    dry=true
    shift
fi
wait_s=${UPGRADE_WAIT_S:-300}
if (($# < 2)) || [[ $1 == -* || ! $wait_s =~ ^[1-9][0-9]*$ ]]; then
    echo "usage: [UPGRADE_WAIT_S=<seconds>] $0 [--dry-run] <image> <node>..." >&2
    exit 2
fi
image=$1
shift
export COMPOSE_FILE=${COMPOSE_FILE:-$(dirname "$0")/../deploy/compose.yaml}
driver=${UPGRADE_DRIVER:-}

# one command within a limit in seconds. a dry run prints it
run() {
    local limit=$1
    shift
    if "$dry"; then
        printf '   '
        printf ' %q' "$@"
        echo
    else
        timeout -k 5 "$limit" "$@"
    fi
}

probe() {
    if [[ -n $driver ]]; then
        run 10 bash "$driver" probe "$1" "$image"
    else
        run 10 docker compose exec -T "$1" valkeyraft probe rollout --config /etc/valkeyraft/node.toml
    fi
}

# the container that a stop is for. a later look at this id cannot take another one for it
find_container() {
    id=
    if [[ -n $driver ]]; then return; fi
    if "$dry"; then
        run 30 docker compose ps --all --quiet "$1"
        id=CONTAINER
        return
    fi
    id=$(run 30 docker compose ps --all --quiet "$1") && [[ $id =~ ^[0-9a-f]+$ ]]
}

# the last line is `exited <code>` when the node is known to have ended. drain_delay_ms and drain_timeout_ms are
# 20 minutes together at most, and the node ends by itself then. a shorter stop_grace_period would kill it in
# its drain
stop() {
    if [[ -n $driver ]]; then
        run 1230 bash "$driver" stop "$1" "$image"
        return
    fi
    # the state of the container decides, and not whether this command went through
    run 1230 docker compose stop --timeout 1210 "$1" || echo "$1: the stop command gave code $?" >&2
    run 30 docker inspect --format '{{.State.Status}} {{.State.ExitCode}}' "$id"
}

start() {
    if [[ -n $driver ]]; then
        run 120 bash "$driver" start "$1" "$image"
    else
        run 120 env VR_IMAGE="$image" docker compose up --detach --no-build --no-deps "$1"
    fi
}

# returns when the node says yes, or fails with what the last probe gave. a command that ends with 0 and does not
# print the word has not asked the node
wait_rollout() {
    local node=$1 limit=$2 said code end=$((SECONDS + $2))
    echo "$node: probe rollout has to say yes within $limit s"
    if "$dry"; then
        probe "$node"
        return
    fi
    while true; do
        code=0
        said=$(probe "$node" 2>&1) || code=$?
        if ((code == 0)) && [[ ${said##*$'\n'} == yes ]]; then return; fi
        if ((SECONDS >= end)); then
            echo "the last probe of $node gave code $code: $said" >&2
            return 1
        fi
        sleep 0.5
    done
}

give_up() {
    echo "ended at $1: $2. no further node was touched" >&2
    exit 1
}

# a node must not wait for a download while it is down
if [[ -z $driver ]] && ! run 30 docker image inspect --format '{{.Id}}' "$image"; then
    echo "docker does not show $image on this host. pull it first. no node was touched" >&2
    exit 1
fi
for node in "$@"; do
    # nothing has to come back here. the limit is for a heartbeat that is late
    wait_rollout "$node" 10 || give_up "$node" "it was not stopped"
    find_container "$node" || give_up "$node" "its container is not known, so it was not stopped"
    if [[ -n $driver ]]; then
        look="bash $driver probe $node $image"
    else
        look="COMPOSE_FILE=$COMPOSE_FILE docker compose ps --all $node"
    fi
    echo "$node: stop"
    if "$dry"; then
        stop "$node"
        said="exited 0"
    else
        # what is added to the last line of a failed command keeps it from being read as an exit of the node
        said=$(stop "$node") || said+=" (a command failed with code $?)"
    fi
    if [[ ! ${said##*$'\n'} =~ ^exited\ ([0-9]+)$ ]]; then
        give_up "$node" "it is not known to have stopped:${said:+ $said}. it can still run or be in its drain, so
nothing was started in its place. look at it with \`$look\`, and start it when it has ended"
    fi
    code=${BASH_REMATCH[1]}
    [[ $code == 0 ]] || echo "$node: its stop gave code $code, so a write in async mode can be lost" >&2
    echo "$node: start with $image"
    start "$node" || give_up "$node" "the start command failed. look with \`$look\` whether it runs with $image"
    wait_rollout "$node" "$wait_s" || give_up "$node" "it has $image and is not back"
    [[ $code == 0 ]] || give_up "$node" "it is back, but its stop gave code $code"
done
"$dry" || echo "all of $* have $image"
[[ -n $driver ]] || echo "set VR_IMAGE=$image where compose reads it, or its next \`up\` brings the image from before"
