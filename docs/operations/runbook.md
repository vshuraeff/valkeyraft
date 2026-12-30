# Runbook

For the operator who gets an alert at night. Each entry says what the alert means, what is still safe, what to do and what never to do.

The guide around it: [installation](install.md), [configuration](configure.md), [security](security.md), [monitoring](monitoring.md), [upgrade](upgrade.md).

## Three rules

Read them before you change anything. Most data loss comes from a repair and not from the fault.

1. **One id, one log.** A node id belongs to one `wal_dir` for ever. Never start a node with an empty directory under an id that was in use. Never put back a copy of the directory of one node. Never run two processes with one id. If the directory of a node is gone, that node stays stopped: go to [Lost log, one node](#lost-log-one-node).
2. **One node at a time, and a command decides.** Before you stop a node, also one that is not ready, a probe must say `yes`: [Before you stop a node](#before-you-stop-a-node). After the node is back, wait until it says `yes` again. Only then touch the next node. If a cluster has no majority already, stop nothing more.
3. **Stop first, prove it, delete nothing.** Before you move, copy or empty something of a node, stop its process and prove that it has stopped. Move a directory aside, do not remove it. When you do not know which copy is the good one, keep all of them. A save of a backend that a node still writes to is no save.

**When a step asks for a proof that you do not have, the step is over:** [Stop here and ask](#stop-here-and-ask).

## The commands of this page

The entries use short names. There are two installations in this guide, and one block for each. Paste the block into a shell (bash or zsh) and correct the lines at its top. Paste the commands of an entry line by line, and read each answer. The short names are the same in both, and they act on **one** node.

The programs run in containers, and so do these commands. **A path that you give to them is a path inside the container**, unless an entry says otherwise.

A host as in [Installation](install.md), as root:

```sh
IMAGE=valkeyraft:1                  # the image in valkeyraft.service
SAVES=/var/backups/valkeyraft       # on the host, with room for a whole dataset, not on the volume of wal_dir
probe()        { docker exec valkeyraft valkeyraft probe "$@" --config /etc/valkeyraft/node.toml; }
recover()      { docker exec valkeyraft valkeyraft recover-access "$@" --config /etc/valkeyraft/node.toml; }
check_config() { docker run --rm --network none -v /etc/valkeyraft:/etc/valkeyraft:ro -v "$(realpath "$1"):/new.toml:ro" "$IMAGE" check-config --config /new.toml; }
wal_info()     { docker run --rm --network none --mount type=bind,src=/var/lib/valkeyraft,dst=/var/lib/valkeyraft,readonly "$IMAGE" wal-info /var/lib/valkeyraft/wal; }
recover_one()  { docker run --rm --network none --user 10001:10001 -v /etc/valkeyraft:/etc/valkeyraft:ro -v /var/lib/valkeyraft:/var/lib/valkeyraft:rw "$IMAGE" recover-one --config /etc/valkeyraft/node.toml "$@"; }
begin_again()  { docker run --rm --network none --user 0:0 --mount type=bind,src="$(realpath "$CHECK")",dst=/check,readonly "$IMAGE" wal-info --begin-again "$@"; }
wal_disk()     { df -h /var/lib/valkeyraft && du -sh /var/lib/valkeyraft/wal; }
node_stop()    { systemctl stop valkeyraft; }
node_signal()  { docker kill --signal TERM valkeyraft; }
node_exit()    { docker inspect -f '{{.State.Status}} {{.State.ExitCode}}' valkeyraft; }
node_start()   { systemctl start valkeyraft; }
node_off()     { systemctl disable --now valkeyraft; }
node_log()     { journalctl -u valkeyraft --since=-1h --no-pager; }
backend()      { docker exec valkeyraft-backend valkey-cli -s /run/valkeyraft/valkey.sock "$@"; }
backend_new()  { systemctl restart valkeyraft-backend; }
data_tool()    { docker run --rm --network none --user 0:0 -v /var/lib/valkeyraft:/data -v "$KEEP:/keep" --entrypoint sh "$IMAGE" -euc "$1"; }
save_tool()    { docker run --rm --network none --user 0:0 -v /run/valkeyraft:/run/valkeyraft -v "$SAVE:/save" "$(docker inspect -f '{{.Image}}' valkeyraft-backend)" "$@"; }
client()       { docker exec -it valkeyraft-backend valkey-cli -h 127.0.0.1 -p 7000 --askpass "$@"; }
backup_verify() { docker run --rm --network none --user 0:0 -v "$(realpath "$1"):/file:ro" "$IMAGE" backup-verify /file; }
wal_verify()   { docker run --rm --network none --user 0:0 -v /var/lib/valkeyraft:/var/lib/valkeyraft:ro -v "$(realpath "$1"):/file:ro" "$IMAGE" backup-verify /file --wal /var/lib/valkeyraft/wal; }
prepare_restore() { docker run --rm --network none --user 0:0 --mount type=bind,src=/var/lib/valkeyraft,dst=/data --entrypoint sh "$IMAGE" -eu -c '
    cd /data
    if test -e wal || test -L wal; then
        test -d wal && test ! -L wal || exit 1
        keep=$(mktemp -d ./before-restore.XXXXXXXX)
        echo "Keep $keep/wal"
        mv -T wal "$keep/wal"
    fi
    install -d -m 0700 -o 10001 -g 10001 wal wal/bases
    sync -f .
'; }
restore_node() { local source=$1; shift; docker run --rm --network host --user 10001:10001 -v /etc/valkeyraft:/etc/valkeyraft:ro -v /run/valkeyraft:/run/valkeyraft -v /var/lib/valkeyraft:/var/lib/valkeyraft -v "$(realpath "$source"):/file:ro" "$IMAGE" restore --config /etc/valkeyraft/node.toml "$1" /file "${@:2}"; }
bases_list()   { ls -l /var/lib/valkeyraft/wal/bases; }
base_verify()  { docker run --rm --network none --user 0:0 -v /var/lib/valkeyraft:/var/lib/valkeyraft:ro "$IMAGE" backup-verify "/var/lib/valkeyraft/wal/bases/$1"; }
```

The Compose file of this repository, from its root. `N` is the node:

```sh
export COMPOSE_FILE=deploy/compose.yaml
N=0
SAVES=$HOME/valkeyraft-saves        # on the host, with room for a whole dataset, not on the disk of Docker
box()          { docker compose ps --all --quiet "$1-$N"; }
image()        { docker inspect -f '{{.Image}}' "$(box "$1")"; }
probe()        { docker compose exec -T "valkeyraft-$N" valkeyraft probe "$@" --config /etc/valkeyraft/node.toml < /dev/null; }
recover()      { docker compose exec -T "valkeyraft-$N" valkeyraft recover-access "$@" --config /etc/valkeyraft/node.toml < /dev/null; }
check_config() { docker run --rm --network none --volumes-from "$(box valkeyraft)" -v "$(realpath "$1"):/new.toml:ro" "$(image valkeyraft)" check-config --config /new.toml; }
wal_info()     { docker run --rm --network none --volumes-from "$(box valkeyraft):ro" "$(image valkeyraft)" wal-info /data/wal; }
recover_one()  { docker run --rm --network none --user 10001:10001 --volumes-from "$(box valkeyraft)" "$(image valkeyraft)" recover-one --config /etc/valkeyraft/node.toml "$@"; }
begin_again()  { docker run --rm --network none --user 0:0 --mount type=bind,src="$(realpath "$CHECK")",dst=/check,readonly "$(image valkeyraft)" wal-info --begin-again "$@"; }
wal_disk()     { docker run --rm --network none --volumes-from "$(box valkeyraft):ro" --entrypoint sh "$(image valkeyraft)" -c 'df -h /data && du -sh /data/wal'; }
node_stop()    { docker compose stop --timeout 1210 "valkeyraft-$N"; }
node_signal()  { docker compose kill --signal SIGTERM "valkeyraft-$N"; }
node_exit()    { docker inspect -f '{{.State.Status}} {{.State.ExitCode}}' "$(box valkeyraft)"; }
node_start()   { docker compose start "valkeyraft-$N"; }
node_off()     { docker update --restart no "$(box valkeyraft)" && node_stop; }
node_log()     { docker compose logs --no-log-prefix --since 1h "valkeyraft-$N"; }
backend()      { docker compose exec -T "valkey-$N" valkey-cli -s /run/valkeyraft/valkey.sock "$@" < /dev/null; }
backend_new()  { docker compose up -d --no-deps --force-recreate --renew-anon-volumes "valkey-$N"; }
data_tool()    { docker run --rm --network none --user 0:0 --volumes-from "$(box valkeyraft)" -v "$KEEP:/keep" --entrypoint sh "$(image valkeyraft)" -euc "$1"; }
save_tool()    { docker run --rm --network none --user 0:0 --volumes-from "$(box valkey)" -v "$SAVE:/save" "$(image valkey)" "$@"; }
client()       { docker compose exec "valkey-$N" valkey-cli -h "valkeyraft-$N" -p 7000 "$@"; }
backup_verify() { docker run --rm --network none --user 0:0 -v "$(realpath "$1"):/file:ro" "$(image valkeyraft)" backup-verify /file; }
wal_verify()   { docker run --rm --network none --user 0:0 --volumes-from "$(box valkeyraft):ro" -v "$(realpath "$1"):/file:ro" "$(image valkeyraft)" backup-verify /file --wal /data/wal; }
prepare_restore() { docker run --rm --network none --user 0:0 --volumes-from "$(box valkeyraft)" --entrypoint sh "$(image valkeyraft)" -eu -c '
    cd /data
    if test -e wal || test -L wal; then
        test -d wal && test ! -L wal || exit 1
        keep=$(mktemp -d ./before-restore.XXXXXXXX)
        echo "Keep $keep/wal"
        mv -T wal "$keep/wal"
    fi
    install -d -m 0700 -o 10001 -g 10001 wal wal/bases
    sync -f .
'; }
restore_node() { local source=$1; shift; docker compose run --rm -T --no-deps --use-aliases --user 10001:10001 -v "$(realpath "$source"):/file:ro" "valkeyraft-$N" restore --config /etc/valkeyraft/node.toml "$1" /file "${@:2}"; }
bases_list()   { docker run --rm --network none --volumes-from "$(box valkeyraft):ro" --entrypoint ls "$(image valkeyraft)" -l /data/wal/bases; }
base_verify()  { docker run --rm --network none --user 0:0 --volumes-from "$(box valkeyraft):ro" "$(image valkeyraft)" backup-verify "/data/wal/bases/$1"; }
```

`probe` needs `admin_addr` in the node file. `client` asks for the password of `default` on a host. With Compose add `--askpass` when `default` has a password.

`check_config` needs the same mounts as the node. It checks write access to `backup_dir` even though it writes no backup. With Compose, keep the access modes of the running or stopped container. On a host, add the same writable mount for `backup_dir` to the service and to `check_config`.

With Compose, the check reads the file you give it. The next start reads the mounted file. After you change a node file, compare these sums on the stopped node before you start it. If they differ, check the mount and wait for the new file. Keep the node stopped until the sums agree.

```sh
sha256sum "deploy/node$N.toml"   # use your actual file
docker run --rm --network none --volumes-from "$(box valkeyraft):ro" --entrypoint sha256sum "$(image valkeyraft)" /etc/valkeyraft/node.toml
```

**Am I on the right node?** `probe status` shows `node_id` and `cluster_name` of a running node. `wal_info` shows them for a stopped one. Look before each step that stops or empties something.

| Command | What it answers |
|---|---|
| `probe ready` | `ready` when clients can use this node, otherwise a reason word |
| `probe rollout` | May any one node be stopped now? If not, one line for each thing that is missing |
| `probe rollout --without 2` | Node 2 is lost or shall stop: do the others go on without it? All of them must be ready and linked to the node that you ask, and be a majority. Ask on a node that is not in the list. The answer is never a permission to start a node with an empty directory |
| `probe live` | `alive` while the process is live. After 60 seconds without progress the check fails |
| `probe status` | Everything that the node knows about itself, as JSON |
| `wal_info` | What the log of this node says, and whether it can open. It changes nothing. It reads the whole log, so it can take as long as a start |
| `begin_again DIR…` | Check the stopped directories together before a second attempt at the first start |
| `recover_one --recovery-id NAME` | Show the loss on this voter. With `--accept-loss` it writes the recovery to the log |
| `check_config FILE` | Is this node file valid? `FILE` is a path on the host. It runs as the user of the node |
| `node_exit` | Has the container of the node ended, and with which code? Ask before the next start: that removes the old answer |
| `backup_verify FILE` | Is this [backup](#backup) whole, and can this version load it? `FILE` is a path on the host. It changes nothing |
| `bases_list`, `base_verify NAME` | The base files of the node, and the same check for one of them. They assume the default `base_dir` |
| `node_off` | Stops the node and switches off its automatic start. A start by hand still works, so tell the others too. To switch it on again: `systemctl enable valkeyraft`, with Compose `docker update --restart on-failure "$(box valkeyraft)"` |
| `backend_new` | Puts a new and empty Valkey in place of the one that runs. **What the old one holds is gone** |

`probe` ends with 0 for yes, 1 for no or no answer, and 2 for a wrong file or a wrong command. `check_config` ends with 0 or 2, and `wal_info` with 0 when `can_open` says yes, else with 1. Read the text too: when Docker cannot run a command, you also get a code (1, or 125 to 127), and that is no answer of the node.

### Before you stop a node

**Not ready does not mean not needed.** A node that is not ready can still vote, and in its drain it can still take writes. Another node can be ready only because of it. So ask **another** node, with the id of the one that you want to stop:

```sh
probe rollout --without 2           # on the host of node 0 or 1
(N=0; probe rollout --without 2)    # with Compose. N stays as it was, because of the ( )
```

- `yes`: you may stop node 2, and no other one.
- Anything else, also no answer: do not stop it. [Stop here and ask](#stop-here-and-ask).

The answer trusts the others: that a node is ready is its own word, up to `lease_ms` old. So ask `probe ready` on each node that is to go on, too.

For a planned stop of a healthy node, `probe rollout` on every node answers the same question for any one node. A node whose process is gone needs no question.

### Prove that a node has stopped

```sh
node_stop
wal_info
node_exit
```

The first line of `wal_info` decides:

| Line | Meaning |
|---|---|
| `node: none runs here` | No process holds this log. Go on |
| `node: runs and writes this log` | It still runs, or something started it again. Do not go on. Look for a supervisor that restarts it |
| `node: none runs here, and the log has no lock file` | No node has ever run on this path. The path is wrong, or a volume is not mounted. Do not go on |
| `node: unknown, …` | You cannot read the lock. Treat it as a node that runs. Try again as the user of the node or as root |

A wrong answer here is expensive. If the process still runs, it writes into the directory or the backend that you change.

`node_exit` prints `exited` and the exit code of the node. The code says what the stop cost:

| Code | Meaning |
|---|---|
| 0 | No write that the node acknowledged since its start is lost |
| 3 | The stop was not complete in time, or the node still read its log: a write that was acknowledged in mode `async` can be lost. Or such a write was lost before the stop, when the node was [removed](#remove-a-node-that-runs), or its end is unknown, because the node went on from a base file. `lost_writes` in the line `event="stopped"` counts both kinds |
| 143, 130 | A second signal ended the node at once. As 3 |
| 137 | It was killed: the supervisor did not wait long enough, or the host had no memory left. As 3 |
| 1 | An error at the start or while running. The line with `fatal` in the log names it |
| 2 | A wrong command line or a wrong node file |

Judge a stop by the exit code and not by the log. The last line, `event="stopped"`, can be missing. A code speaks of one run: 0 after a restart takes no earlier code back. After a code other than 0, look at the log before the next start: [Node down](#node-down), steps 4 to 6.

### Stop here and ask

Some steps need a proof that no command can give. A wrong guess there can lose the only copy of the data. So:

1. **Change nothing more.** No stop, no start, no restart of a node or a Valkey, nothing emptied, moved or deleted. Tell everybody who could do it.
2. **Keep everything:** each directory, volume and snapshot of this id, each Valkey with what it holds, each save.
3. Collect, on every node. This only reads.

   ```sh
   mkdir -p -m 0700 "$SAVES"
   ASK=$(mktemp -d "$SAVES/ask-XXXXXX") && echo "$ASK"
   probe status  > "$ASK/status.json"  2>&1
   wal_info      > "$ASK/wal-info.txt" 2>&1
   node_exit     > "$ASK/exit.txt"     2>&1
   node_log      > "$ASK/node.log"     2>&1
   ```

   If it began more than an hour ago, use a longer time in `node_log`.
4. Write down: the first sign and its time, what was done since then and by whom, and for each directory and copy where it comes from, how old it is, and which processes have run on it.
5. Ask. **The owner of the data** decides about a stop of the service and about any loss. The developers of ValkeyRaft can say what the files mean. Read the files before you send them: they have the names and addresses of your hosts.

## Not ready

**Sign.** `ValkeyRaftNodeNotReady`, `ValkeyRaftDrainStuck`, `ValkeyRaftRestarts`, or `probe ready` prints a reason word.

**What it means.** The process runs, but clients cannot use this node. The word says why. There is one word at a time, the first one that applies.

**What is still safe.** The data on the disks. As long as a majority of the nodes is ready, the service goes on through them. But a node that is not ready can still be needed: [Before you stop a node](#before-you-stop-a-node).

**Steps.**

1. Read the word on each node.

   ```sh
   probe ready
   ```

2. Find it in the table.

| Word | What it means | What to do |
|---|---|---|
| `starting` | The node reads its log. A long log takes long | In `probe status` look at `log.read_bytes` and `log.start_bytes`. As long as the first one grows, wait. A restart begins from zero |
| `stalled` | The node has done nothing for longer than `lease_ms` | [Stalled node](#stalled-node) |
| `draining` | Somebody told the node to stop | Wait. The settings allow at most 20 minutes. After that see the next section |
| `lost_log` | The id of this node belongs to another log than the one in its directory. The directory is empty or a wrong one | [Lost log](#lost-log) |
| `rolled_back` | The log of this node is older than what another node remembers | [Rolled back](#rolled-back) |
| `removed` | This node is no member of the cluster any more. Its clients get `CLUSTERDOWN` | Send its clients to other nodes. Stop it when `removed.safe_to_stop` in `probe status` is `true`, or when another node answers `yes` to [Before you stop a node](#before-you-stop-a-node). Its id and its directory never come back. `removed.lost_writes` counts the writes of mode `async` that it acknowledged and that are lost |
| `leaving` | The node gives its last writes to the log before it leaves the cluster | Wait. It ends with `removed`, or the node serves again |
| `peer_refused` | This node and another one refuse the link between them | [Peer refused](#peer-refused) |
| `backend_down` | Valkey does not answer, or it loads a dataset | [Backend restart](#backend-restart) |
| `not_added` | Its file says `join = true`, and no member knows of an addition of this node | Check its id and that the members can reach its `peer_addr` |
| `log_cut` | The node misses positions that every other log has lost, and no other node has a base file for it yet | [Log cut](#log-cut). An arbiter needs no file: wait, and when a master is lost, see [An arbiter waits while a master is lost](#an-arbiter-waits-while-a-master-is-lost) |
| `joining` | The first start of the cluster has not ended for this node: `born` in `probe status` is `false`. The node has not voted yet. `detail` names the nodes that it waits for: "not joined: …" or "joined and not born: …". With "the first start is bound to uid …", this directory is not the one with which the first start began | In the first start of a cluster: start the nodes that it names. With "bound to uid": [First start again](#first-start-again). **On a node that has served before** it means an empty or a wrong directory, and no node that knows its log has answered yet. No other node needs this process, because it has never voted: stop it with `node_off`, and go to [Node down](#node-down), step 4 |
| `no_quorum` | Too few nodes hear each other | [Quorum lost](#quorum-lost) |
| `too_few_witnesses` | Too few other nodes can say what was acknowledged | [Too few witnesses](#too-few-witnesses) |
| `foreign_data` | The backend holds data, and nothing proves that this node put it there | [Foreign data](#foreign-data) |
| `no_base_file` | The log begins above its first position, and the file for the part below is not there | [No base file](#no-base-file) |
| `no_base_t_eff` | The log has the slot of the marker but lacks the time below its base | [No base t_eff](#no-base-t-eff) |
| `backend_kept` | The backend holds more than the log of this node can prove, or something else | [Backend kept](#backend-kept) |
| `rebuilding` | The node fills its backend from the log | Wait while `backend.rebuild_progress_age_s` stays small. If it goes above 600: [Hung backend](#hung-backend) |
| `learner` | The node was added and has no vote. It follows the log and serves nobody | Nothing. It serves when it is a voter |
| `backend_ahead` | The backend holds later writes than the logs, and the log of this node has not moved for 30 seconds | Restart nothing, neither Valkey nor a node. [Backend ahead](#backend-ahead) |
| `catching_up` | The node applies what it missed | Wait while `applied` moves towards `target`. If `backend.marker` is not null, do not restart Valkey: it is ahead of the log. When it stands still beside an arbiter: [An arbiter missed a change](#an-arbiter-missed-a-change) |
| `backend_hung` | The oldest write has waited for Valkey for more than 30 seconds | [Hung backend](#hung-backend) |
| `sign_in` | The majority has just come back. The node first applies all changes of users | Wait. If it stays for minutes, look at `apply.queue` and at [Slow node](#slow-node) |
| `behind` | The node hears a majority, and it is far behind it | [Behind](#behind) |

**A stop that does not end** (`ValkeyRaftDrainStuck`, 21 minutes). Look at `drain` in `probe status`, and at the disk as in [Stalled node](#stalled-node). If it does not move, [ask another node](#before-you-stop-a-node). Only after its `yes` end this one with a second signal:

```sh
node_signal
```

The exit code is then 143, and a write that this node acknowledged in mode `async` can be lost.

**A node that starts again and again** (`ValkeyRaftRestarts`, more than 3 starts in 30 minutes). Each start writes why the one before ended:

```sh
node_log | grep -E 'fatal|stopped|panic' | tail -n 20
```

| Text in the line | Go to |
|---|---|
| `the table of members has an address` | The address in the log can differ from the file. `check_config` checks only the file. For a peer on this host, set its loopback address in `peer_addrs`. For other hosts, follow [TLS between nodes, on and off](#tls-between-nodes-on-and-off) |
| a setting, a file or an address in the node file | [Configuration](configure.md). Run `check_config` with the path of the node file |
| `valkey_version is …, required 9.2.2` | [Valkey of another version](#valkey-of-another-version) |
| another setting of the backend, `required …` | Correct the configuration of Valkey. [Installation](install.md#the-backend) has the list |
| no answer from the backend | [Backend restart](#backend-restart) |
| free space for `wal_dir` | [Full disk](#full-disk) |

**How to check the end.** `probe ready` prints `ready` on each node, then `probe rollout` says `yes`.

**Never** restart a node only because it is not ready. No reason word goes away through a restart alone, and each start reads the whole log again.

## Stalled node

**Sign.** `ValkeyRaftStalled`, or the reason word `stalled`. After 60 seconds `probe live` says no.

**What it means.** The main loop of the node stands still. In most cases a write or a sync of its log does not return, so the disk hangs. Lines with `event="slow_turn"` show it earlier: when `sync_ms` and `write_ms` together are close to `elapsed_ms`, it is the disk. Otherwise it is the processor.

**What is still safe.** Everything that is on the disk. The other nodes go on without this one if they are a majority.

**Steps.**

1. Can the others do without this one? Ask **another** node, with the id of the stalled one.

   ```sh
   probe rollout --without 2
   ```

   If the answer is not `yes`, read the lines. Repair the storage, but do not do steps 4 and 5.
2. On the host of the stalled node, look at the disk and at the load.

   ```sh
   dmesg | tail -n 50
   df -h
   iostat -x 1 5
   uptime
   ```

3. Repair the storage. When the disk answers again, the node goes on by itself.
4. If it does not, and step 1 said `yes`: a stop here often needs a restart of the host, and that also ends the Valkey on it. So first look whether that Valkey can hold the only copy: step 3 of [Hung backend](#hung-backend). Without a good answer there, do not go on: [Stop here and ask](#stop-here-and-ask).
5. Stop the node. A process that waits for a dead disk can ignore every signal. Only then restart the host.

   ```sh
   node_stop
   ```

6. Before the start look at the log. The disk can have lost something.

   ```sh
   wal_info
   ```

   Start the node only when all of [Node down](#node-down), steps 4 to 6, is good. "A start cuts the last … bytes" alone is normal after a loss of power. A whole record behind the damage, or `can_open: no`, means that the log has lost something: do not start it, and go to [Lost log, one node](#lost-log-one-node).

**How to check the end.** `probe ready` prints `ready` on this node. `probe rollout` says `yes`.

**Never** copy the directory from a disk that reports errors and start the node with the copy. A copy with holes is an older log.

## Quorum lost

**Sign.** `ValkeyRaftNoQuorum`, the reason word `no_quorum`. Clients get `-CLUSTERDOWN`.

**What it means.** This node does not hear enough other nodes to be a majority. It refuses reads and writes. If all nodes say so, the service is down.

**What is still safe.** All data on all disks. A write that a client sent in the last moment can have been applied or not.

**Steps.**

1. On each node, look at `quorum` and `peers`.

   ```sh
   probe status
   ```

   | What you see | What it is |
   |---|---|
   | No answer | The node is down: [Node down](#node-down) |
   | `link_up: false` for a node that runs | The network or a refusal. Go to step 2 |
   | `refused` is not null | [Peer refused](#peer-refused) |
   | On an arbiter: `arbiter.behind_base_s` is a number that grows | [An arbiter missed a change](#an-arbiter-missed-a-change) |
   | `quorum.heard` is enough and `quorum.votes` is not | A node is there but does not count yet. Read its reason word |
   | `quorum.held: false`, and `quorum.votes` is enough | A change of the members is on its way, and the members before it need a majority too. `quorum.margin` below 0 says how many votes are missing. The node that is to leave still has one: start it too, if it is down |
   | `quorum.held: false`, and `quorum.margin` is 0 or more | The node does not get a change of the members that others know, or its log has ended. Look at its links, step 2, and at its reason word |

2. Test the network from each host to each other one, with the addresses of `members` in the node file.

   ```sh
   nc -vz node-1.example 7100
   ```

3. With TLS between the nodes, look for an expired certificate: [Certificates](#certificates).
4. Start each stopped node **with its own directory**: [Node down](#node-down), steps 4 to 7. A majority is enough for the service: 2 of 3, 3 of 5.

**How to check the end.** `probe ready` prints `ready`. Then bring back the rest until `probe rollout` says `yes`.

**Never** change `members`, or start an empty node, to get a majority. Such a node knows nothing of the acknowledged writes. Never restart the nodes that still run: they are the ones that you need.

## Node down

**Sign.** `ValkeyRaftDown`, `ValkeyRaftMemberMissing` or `ValkeyRaftNoMargin`.

**What it means.** One node is missing. With `ValkeyRaftNoMargin` the rest is just a majority: one more fault ends the service.

**What is still safe.** The service and the data, as long as nobody stops another node.

**Steps.**

1. Leave the other nodes alone. No upgrade, no restart, no change of files there.
2. Is the node down, or only the way to it? On its host:

   ```sh
   probe live
   ```

   If it answers, ask `probe ready` too. With `lost_log` or `rolled_back`, or with `joining` on a node that has served before, the node runs with a wrong directory: go to the row of the word in [Not ready](#not-ready). Otherwise the network between the hosts or the scrape is broken. See [Quorum lost](#quorum-lost), step 2.
3. If the process is gone, read why, and with which exit code it ended.

   ```sh
   node_log | tail -n 50
   node_exit
   ```

4. **Before the start, look at the directory.** A volume that is not mounted looks like an empty directory, and the node would begin a new log there.

   ```sh
   node_stop      # so that no supervisor starts it while you look
   wal_info
   ```

   - `can_open: yes`, and `cluster_name` and `node_id` are those of this node: go on. **But not** when the same line says that a whole record comes after the bytes that a start cuts. `can_open` says yes there too, and the log has lost something in its middle. Do not start it. Same entry as below.
   - `lost` or `rolled_back` is not `none`: this log has ended. A start with it serves nothing. Do not start it, and go to [Lost log](#lost-log) or [Rolled back](#rolled-back). "Unknown, …" there is no answer.
   - `born: no` on a node that has served before: a wrong directory, or a copy from before the first start had ended. Do not start it.
   - `segments: 0, 0 bytes`, whatever `can_open` says ("No such file or directory", or "there is no log. a start makes a new one"): the directory is empty. **Do not start the node.** Mount the right volume and ask again. If the disk is really lost: [Lost log, one node](#lost-log-one-node).
   - `can_open: no` with a segment and a record: the log is damaged. Do not start it. Same entry.
   - `can_open: no` with `Permission denied`: ask as the user of the node or as root, or correct the owner, and ask again.
5. Compare the log with what the others know. `uid` of `wal_info` must be the same text as `named_uid` of this node, under `peers` in `probe status` of **another** node. The field `uid` beside it is something else: it shows which log is at the other end of the link at this moment.

   - The same on each other node that answers: go on. It is a log of this id. It does not say that it is the newest one: **an old copy has the same `uid`.**
   - Another number: this is not the log of this id. Do not start it. Look for the right directory.
   - `null` on one other node: ask the next one. It says nothing about this log.
   - No other node runs: `wal_info` on another host has a line `voters` with the `uid` of each id, such as `0=…, 1=…, 2=…`. "Not named" or "unknown" there is no answer.
6. **Is it the original?** No command can show this: a copy and a snapshot have the same `uid`, and an old copy opens without an error. The other nodes refuse some old copies with `rolled_back`, but not every one, so a start is no test. Go on only when you know all three:

   - It is the volume that this node used last. On a host, `findmnt /var/lib/valkeyraft` shows the device.
   - Nobody has put back a copy or a snapshot of it, also not of the whole machine.
   - No process has run on a copy of it.

   After a crash or a restart of the host, when nobody has touched the storage, this is so. If you do not know it, do not start the node: [Stop here and ask](#stop-here-and-ask).
7. Start the node.

   ```sh
   node_start
   ```

**The disk of the node is dead.** Leave the node stopped, and switch off its automatic start with `node_off`, so that a new and empty disk does not begin a new log. Then [Lost log, one node](#lost-log-one-node).

**A move to another host or disk** is possible while the old directory is whole: [Full disk](#full-disk) has the steps.

**How to check the end.** `probe ready` prints `ready` on this node, then `probe rollout` says `yes`.

**Never** start the node to see what happens when step 4, 5 or 6 gave another answer.

## Hung backend

**Sign.** `ValkeyRaftApplyStuck`, `ValkeyRaftRebuildStuck`, or the reason word `backend_hung`.

**What it means.** The node has given writes to Valkey, and Valkey has not answered for more than 30 seconds. Or a rebuild has made no progress for 600 seconds. A long command, a Valkey that swaps, and a broken connection all look the same from here.

**What is still safe.** The log. When it is the original one, the backend is only a copy, and the node can build it again. `backend.state` = `open` does not prove that: also then the backend can hold the only copy of writes that the log lacks. See step 3 before you restart anything.

**Steps.**

1. Does Valkey answer, and does it work?

   ```sh
   backend PING
   top -b -n 1 | head -n 15
   free -m
   ```

   | What you see | What to do |
   |---|---|
   | No answer, and `valkey-server` uses a whole processor | It works. A long script or the clearing of a large dataset does this. Wait. A restart makes it longer: the log brings the same command again |
   | No answer and no load | Valkey hangs. Go to step 2 |
   | Answers at once | The connection is broken, or it was one slow command. Look at `apply.oldest_s` in `probe status`. If it falls, it is over |
   | The host swaps | Valkey needs more memory. Give it more, then step 2 |

2. If the backend has a TCP address, wait 30 seconds first. The node finds a connection that was cut after about 26 seconds. On Linux it can take about 15 minutes when bytes were under way that nobody acknowledged.
3. **Can this Valkey hold the only copy of something?** Has anybody put back an older directory or snapshot, of this node or of another one? If yes, or if you do not know it, do not restart Valkey: [Stop here and ask](#stop-here-and-ask). No command can answer this for you. Otherwise look on this node before you ask for a restart.

   ```sh
   probe status       # node_id, backend.state, backend.log_at_marker, backend.foreign
   ```

   Go on only when `node_id` is the right one, `backend.state` is `open`, and `log_at_marker` and `foreign` are null. These fields can forbid a restart, but alone they never permit it. `log_at_marker` is `missing` while the log is below the marker of the backend. It becomes null when the log passes the marker, which can be before the node has compared the two. Do not go by the reason word: `no_quorum`, for example, comes first and can hide a kept backend. With another state, or without an answer, nothing proves that the log has what this Valkey has. Do not restart it: [Stop here and ask](#stop-here-and-ask).
4. A restart takes this node away for as long as it needs to read the log into the new Valkey. [Ask another node](#before-you-stop-a-node) whether the others can do without it, and go on only after `yes`.
5. Does the log still begin at slot 0? If `base_files.log_first_slot` in `probe status` is above 0, the new Valkey is filled from a base file, so prove that there is a good one of this log:

   ```sh
   wal_info                                    # the lines cluster_name, lineage and cursor
   bases_list                                  # take the newest name that ends with .vrbase
   base_verify 00000000000000000000.vrbase     # that name
   ```

   Go on only when all of this is true:

   - `base_verify` ends with code 0 and says `checksum: ok` and `import: yes`;
   - its `cluster` is the `cluster_name` of `wal_info`, and its `lineage` is the same text as the `lineage` there;
   - its `slot` is not below `log_first_slot` and not above the `cursor` of `wal_info`;
   - the name of the file is that `slot`, written with 20 digits, and then `.vrbase`.

   Else, also when `wal_info` says `unknown` in one of these lines, [stop here and ask](#stop-here-and-ask). A file of another lineage, such as one from before a recovery, or one above the cursor is no source for this node. The check reads everything but the marker in the dataset, which only a load proves.
6. Look at step 3 once more, then replace Valkey. Leave the node running.

   ```sh
   backend INFO persistence     # loading:1 means that it reads a dataset: wait
   backend_new; echo "backend_new gave $?"
   ```

   The node opens it again and builds it from the log. If Valkey stays away for about 10 seconds, the node ends with code 1, and its supervisor starts it again. That is normal.

**How to check the end.** `backend.state` in `probe status` is `open`, and `probe ready` prints `ready`.

**Never** empty the backend for this. The node does that by itself when it is needed. Never restart Valkey while `backend.state` is `kept` or `log_at_marker` is not null, whatever the reason word is: it can hold the only copy, and a restart loses it.

## Slow node

**Sign.** `ValkeyRaftApplyLag`, `ValkeyRaftSlowSync`, or slow writes on all nodes.

**What it means.** The slowest live node sets the speed of all writes. One slow disk or one slow backend is felt everywhere.

**What is still safe.** All data.

**Steps.**

1. Find the node. In the dashboard compare the sync time of the log, the apply queue and the applied slots of all nodes. Without it, on each node:

   ```sh
   probe status       # apply.queue, apply.oldest_s, applied
   iostat -x 1 5
   uptime
   ```

2. Is it the disk? `ValkeyRaftSlowSync` means that one of 100 syncs takes 0.1 s or more. Find who else uses this disk, and move it away.
3. Is it the backend? Look for slow commands.

   ```sh
   backend SLOWLOG GET 10
   ```

   **One slow read is enough.** A read of a very large value, such as an `MGET` of 32 MiB, holds up the writes of its node, and with them those of all nodes. Find the program that sends it.
4. Is it a node that was away? Then the queue shrinks. Wait.
5. If the node stays slow and cannot be repaired now, the cluster is faster without it. Ask on **another** node. Example for node 2:

   ```sh
   probe rollout --without 2
   ```

   Only after a yes stop node 2 with `node_stop`. From then on the cluster has less margin, or none with three nodes. Repair the node and start it again with its own directory.

**How to check the end.** `apply.queue` stays near 0, and the alert goes.

**Never** stop two nodes for this.

## Behind

**Sign.** `ValkeyRaftBehind`, the reason word `behind`. Clients of this node get `-CLUSTERDOWN this node is … slots behind the cluster`.

**What it means.** The node hears a majority, but it learns what the others decide more slowly than they decide it. For longer than `lease_ms` it has been more than 16,384 positions behind. In most cases its links cannot carry the writes of the other nodes, or the link to one of them is cut and the way through a third node is too narrow.

**What is still safe.** All data. The other nodes go on, with two limits. A write in mode `full` waits for this node while the writer has it in its own data view. This node starts no new removal of expired keys, and another node does it only when it has the lowest id in its own data view, without the nodes that give way. A write that waited on this node when it fell behind can still be applied.

**Steps.**

1. Send its clients to the other nodes. A load balancer that asks `/readyz` does this by itself. An arbiter has no clients: begin with step 2.
2. Look at `valkeyraft_cursor_lag_slots`. If it falls, wait: the node gets ready again by itself.
3. If it stays or grows, find the link. On this node `quorum.heard` in `probe status` tells whether it hears all others. Repair the link, or write less on the other nodes.

Do not restart the node. That gives it no link that is faster, and it then has to catch up all the same.

## Claim too short

**Sign.** `ValkeyRaftGiveWayShort` on a node with `give_way = true`: `valkeyraft_ahead_short_total` rises by more than one a second for 10 minutes.

**What it means.** The node cannot claim as many positions ahead as the writes of the others ask for. So a part of their writes waits for this node again, for up to one round trip, as without the setting. There are two reasons:

- `ahead_tokens` in `RING INFO` of this node is near 0, and `ahead_passed_total` rises: this node writes too much for its `give_way_budget`.
- `ahead_tokens` is high: the others write more in `give_way_ms` than a claim can cover. That limit is 4096 positions, about 1,365 writes in a cluster of three.

**The limit of this alert is a start value. It was not measured on a real network.**

**What is still safe.** All data, and each node serves its clients. Only the time of the writes is longer.

**Steps.**

1. Read `client RING INFO` on this node and find the reason above.
2. With few tokens: send its writers to a node near the others. Or raise `give_way_budget`, which makes each write of this node cost more memory on every node. Or remove `give_way` when the node has to write much.
3. With many tokens: nothing is broken. Write less, or live with the time.

**What this alert does not see.** A `give_way_ms` that is shorter than the round trip to the farthest writer. The number of this node stays at 0 then. Look at the nodes that write: `valkeyraft_waits_for_seconds_total` with this node as `peer` rises there by a large part of a second each second. Set `give_way_ms` to two round trips.

## Clock skew

**Sign.** `ValkeyRaftClockOffset`, a rising `valkeyraft_clock_refused_writes_total`, or clients that get `-ERR local clock is behind applied log time` or `-ERR local clock is ahead of the cluster`.

**What it means.** The clocks of two hosts differ by more than 0.5 s. When the difference is above `max_skew_ms` (2 s by default), nodes refuse writes.

**What is still safe.** All data. Reads go on. But deadlines of keys depend on the clock: a clock that is ahead can expire keys too early, and that cannot be undone.

**Steps.**

1. Find the host that is wrong. `valkeyraft_peer_clock_offset_seconds` is the clock of the other node minus the own one. The node that differs from all others is the wrong one. On each host:

   ```sh
   date -u +%s.%N
   timedatectl
   chronyc tracking
   ```

2. Repair the time service on that host.
3. Correct one clock at a time. If you set a clock forward, wait until the offset is normal on every node before you set the next one.
4. If writes are refused with "behind applied log time" although the clocks are right, a clock was ahead before, and the time of the log is ahead now. It never goes back. In Prometheus, this many seconds are left:

   ```promql
   valkeyraft_log_time_seconds - time()
   ```

   Wait. The writes come back by themselves.

**How to check the end.** All offsets are below 0.5 s, and `valkeyraft_clock_refused_writes_total` does not rise.

**Never** set the clocks forward to end the wait. Never raise `max_skew_ms` for this: keys would expire by a wrong clock.

## Full disk

**Sign.** `ValkeyRaftDiskWillFill`: less than 2 GB are free on the volume of `wal_dir`, or it can be full in 6 hours. Or a node ends with a disk error.

**What it means.** The log grows with every write, and the node cuts it after each new base file. So a volume that fills has too little room for the log and three base files, or the node makes no files or cannot cut: `log_not_cut`, `base_takes_failed_in_row` and `base_dir_free_files` of `base_files` in `probe status` tell. When the volume is full, the node ends with code 1. A start needs 64 MiB of free space. The other nodes write the same log, so they are close to it too.

**What is still safe.** All data in the log and in the base files, also on a full disk. Delete none of them: the log does not have what is below the older file.

**Steps.**

1. Look at all nodes, not only at this one.

   ```sh
   wal_disk
   ```

2. Win time. Stop programs that write a lot, or delete files on this volume that do **not** belong to the node.
3. Make the volume larger. The node can go on running if the system can do this online. This is the best way.
4. If that is not possible, move the directory to a larger volume, and mount that volume at the old path. So the node file and the service stay as they are. One node at a time, and only when `probe rollout` says `yes`. If a full disk has already ended this node, ask another one with `--without` and go on after a yes.

   This example is for a host as in [Installation](install.md#prepare-a-host), as root. With Compose, the volume lies on the disk of Docker: make that one larger, and do not copy the volume. `DIR` is the directory that holds `wal_dir`, and `/dev/sdX1` is the new volume with an empty file system.

   A copy is only as good as its source. So [Node down](#node-down), steps 4 to 6, must be good for the old directory, or you do not move it.

   ```sh
   node_stop
   node_exit
   wal_info > /root/wal-before.txt
   cat /root/wal-before.txt      # must say: node: none runs here, can_open: yes, and no whole record after a cut
   DIR=/var/lib/valkeyraft
   mkdir -p /mnt/new
   mount /dev/sdX1 /mnt/new
   cp -a "$DIR/." /mnt/new/
   diff -r -x lost+found "$DIR" /mnt/new && echo same
   ```

   It must print `same`. If not, unmount the new volume, start the node as it was, and begin again later.

5. Change the volumes. The old directory must not be reachable at its old path any more.

   ```sh
   umount /mnt/new
   umount "$DIR"                                                  # when the old one is a volume of its own
   # mv "$DIR" "$DIR.moved-do-not-start" && mkdir "$DIR"          # when it is not: this line in place of the one above
   mount /dev/sdX1 "$DIR"
   ```

   Write the new volume into `/etc/fstab` in place of the old one, or the next restart of the host brings the old directory back. If the old directory was no volume of its own, also put the line with `mountpoint` into the service: [Installation](install.md#the-services).

6. **Before the start, ask what the node will see.**

   ```sh
   wal_info | diff /root/wal-before.txt - && echo same
   ```

   Start the node only after `same`. If it shows `segments: 0`, the node would see an empty directory and begin a new log, which the others refuse with `lost_log`: do not start it, and look at the mount.

   ```sh
   node_start
   ```

   This copy is allowed because the node was stopped the whole time and the old directory never runs again. Once the node has started on the new one, the old one is an older copy. Remove it only when `probe rollout` says `yes` on every node and `findmnt "$DIR"` shows the new volume. When in doubt, keep it.

**How to check the end.** `valkeyraft_wal_free_bytes` is high enough for the growth of some weeks on **every** node.

**Never** delete a file below `wal_dir`. Never start the old directory again after the new one has run.

## Backend restart

**Sign.** `ValkeyRaftRebuilds` (more than two rebuilds in an hour), or the reason word `backend_down`.

**What it means.** Valkey restarts, or the node cannot reach it. After each restart Valkey is empty, and the node fills it from its newest base file and the log above, or from the whole log while there is no file. Until then this node answers `-LOADING`.

**What is still safe.** The log. When the node was working before, the log has everything that Valkey had. When it had kept its backend (`backend_kept`, `backend_ahead`, `foreign_data`), the restart can have cost the only copy: leave the node and every other Valkey as they are, and [stop here and ask](#stop-here-and-ask).

**Steps.**

1. Why did Valkey end? The usual reason is memory: it holds the whole dataset, and it must not have a limit of its own.

   ```sh
   dmesg | grep -iE 'out of memory|oom' | tail
   free -m
   systemctl status valkeyraft-backend                     # on a host
   journalctl -u valkeyraft-backend -n 50 --no-pager
   docker compose ps --all                                 # with Compose
   docker compose logs --tail 50 "valkey-$N"
   ```

2. Read what the node says: `backend.state` and `backend.error_class` in `probe status`.

   | `error_class` | Meaning |
   |---|---|
   | `connect` | Nobody listens there, or the connection was closed |
   | `timeout` | No answer in 5 seconds |
   | `config` | A setting or the version of Valkey is wrong. The node ends with code 1 and names it |
   | `loading` | Valkey reads a dataset from its disk. It should have none, see [Foreign data](#foreign-data) |
   | `other` | Read the log of the node |

3. Give Valkey the memory that it needs, and see that a supervisor starts it again. Do not restart a Valkey that still runs. As long as the node cannot reach it, `backend.state` is `down`, and nothing proves that it is only a copy: [Stop here and ask](#stop-here-and-ask). The node also needs one: after about 10 seconds without a backend it ends with code 1.
4. Wait for the rebuild. `backend.rebuild_progress_age_s` stays small while it works.

**How to check the end.** `probe ready` prints `ready`, and `valkeyraft_backend_rebuilds_total` does not rise any more.

**Never** set `maxmemory` or switch on saving in Valkey. The node refuses a backend with such settings.

## No base t eff

**Sign.** `ValkeyRaftOperatorNeeded` with `no_base_t_eff`. The log line says `backend_kept`.

The node has the slot of the marker. It cannot check its time because the log lacks the time below its base. A checked file with this marker or a new log base can supply the proof. This does not prove a contradiction. Keep the backend. Do only step 1 of [Backend kept](#backend-kept). If the word stays, [stop here and ask](#stop-here-and-ask) with the answers. Never empty this backend on this evidence.

## Backend kept

**Sign.** `ValkeyRaftOperatorNeeded` with `backend_kept`. The log line has `event="backend_kept"`.

**After a return to older logs**, the word is [`backend_ahead`](#backend-ahead) while the log stands still below the marker. It becomes `backend_kept` when the log gets there with something else.

**What it means.** The backend says that it holds writes up to a certain position, and the log of this node does not show the same. In most cases the log was lost or is an older copy. The node leaves the backend as it is, because it can hold the last copy of the data.

**One cause is mostly harmless, but only the owner of the data can say so.** The log of this node lost its end right after a write, and its Valkey kept running. A failure of the log's disk can do this, also with both on one machine, and so can a loss of power when Valkey runs on another machine. The node came back only after the others had cut their logs. The end of the node process alone, also by a kill, is not this cause. The others may still have all the writes that this log lacks. These are the signs. The time that counts begins with the last line in the log of this node that has `event="ready"`, and it ends now, however many starts of this node lie between.

- Only this node has the word, and its `log_at_marker` is `unproved`.
- Every other node ran without a stop for all of this time. Its log is complete for it and has no `event="start"` in it.
- The log of this node is complete for all of this time. It has `event="base_installed"`, and then the word.
- The line with `event="backend_kept"` shows the same id in `run_id` and in `recorded`. With another id, or with `recorded=None`, it can be another Valkey, and its data can exist nowhere else.
- No line with `event="backend_kept"` says `the log of this node holds … there` or `before, it held … there`. Such a line means that the log had something else at this position.

**The signs do not prove it.** When another node was ever started from an older copy of its log, also long before this time, this backend can hold the last copy of a write that a client got an answer for. No log shows that for certain. So the signs do not permit an operator to empty the backend. Write them down for the owner of the data, who knows or finds out whether that ever happened, and who decides.

**What is still safe.** The data in this backend, as long as nobody restarts or empties it. It has no copy on its disk.

**Steps.**

1. Ask **each** node, and write the answers down.

   ```sh
   probe ready
   probe status       # backend.marker, backend.log_at_marker, first_open_slot
   ```

2. | What you see | What to do |
   |---|---|
   | `log_at_marker` is `no_base_t_eff` | [No base t_eff](#no-base-t-eff). Stop before step 3 |
   | The word is `backend_ahead` on a node | [Backend ahead](#backend-ahead). Stop before step 3 |
   | `log_at_marker` is `missing`, and `first_open_slot` grows | The node gets the missing part from the others. Wait |
   | Only this node has the word, the others are ready, and it does not go away | Steps 3 to 5, then the owner of the data decides |
   | Several nodes have it, or no node is ready | **Stop here for tonight.** Stop and restart nothing, no node and no Valkey: other nodes can still vote and serve. [Stop here and ask](#stop-here-and-ask), with the answers of step 1. The logs of several nodes are gone or old, and the backends can hold the only copy of the data. The end of this entry says what the owner can decide |

3. [Ask another node](#before-you-stop-a-node). After its `yes`, stop this node and prove it, as in [Prove that a node has stopped](#prove-that-a-node-has-stopped). Do **not** stop Valkey.
4. [Save the backend](#save-a-backend).
5. Look at the directory: why does the log not have what the backend has? All of [Node down](#node-down), steps 4 to 6, must be good. When a volume is missing, mount it. Whatever reason you find, the backend can be the last copy: leave the node stopped, and [stop here and ask](#stop-here-and-ask). Write down the reason, and for the mostly harmless cause above its signs.
6. Only after the owner of the data has decided for it, when the log is the original one of this node, and the save is good: [Empty a backend](#empty-a-backend), then `node_start`. The node builds the backend from its own base file and log. Keep the save until the owner of the data says that it can go.

**When several nodes have it.** There are two ways out. Both lose something, and the first one stops the whole service. **The owner of the data decides, and says so before the first step.** It is not a decision of the operator at night.

*Go back to copies of the logs.* Writes after the copies are lost. It is possible only when copies of **all** nodes exist that were made together, while every node was stopped. Each one is the whole `wal_dir` with every file in it, also `backend.run_id`, and `base_dir` when that is another directory.

1. Stop **every** node with `node_off`, and prove it on each one.
2. [Save every backend](#save-a-backend).
3. On every node, move the present `wal_dir` and `base_dir` aside, and keep them. Put the copies in their place, with the same owner and rights. `wal_info` must say `can_open: yes`, without a whole record after a cut, and the `node_id` of this node. Its `uid` must be the one that `wal_info` of the other copies shows for this id in the line `voters`. **Do this on all nodes before step 4.** If one copy is missing or not good, empty nothing: put the directories back that you moved aside, and [stop here and ask](#stop-here-and-ask).
4. [Empty every backend](#empty-a-backend), with its check. That entry names this return as its one exception for a copy. **Start no node yet.**
5. Only when the last check on the last node is good, start all nodes, and switch their automatic start on again.

*Give up what only the backends have.* One node after another:

1. Stop the node and prove it. The `yes` of another node cannot be had here, so this is part of what the owner decides.
2. [Save its backend](#save-a-backend).
3. All of [Node down](#node-down), steps 4 to 6, must be good for its log.
4. [Empty its backend](#empty-a-backend), with its check, then `node_start`.
5. Go to the next node when `backend.state` of this one is `open`.

**How to check the end.** `probe ready` prints `ready` on each node.

**Never** restart Valkey in this state. Never put back the directory of one node alone.

## Backend ahead

**Restart no Valkey, empty no Valkey, and start or restart no node, before a step of this entry says so. First every backend is saved and every directory is copied.** This Valkey can hold the only copy of the latest writes, and only in memory. Tell everybody who could do it.

**Sign.** `ValkeyRaftOperatorNeeded` with `backend_ahead`. The log line `not_ready` has this `reason` and the `marker`, every 30 seconds.

**What it means.** The backend holds writes up to `backend.marker`, and the log of this node ends before that. The nodes that this one asked at its start had reported no write there, and its log has not moved for 30 seconds. In most cases somebody put back older logs and left the backends as they were. The answers are from the start of this node: they do not say what a node knows now, or what a node knows that did not answer.

**What is still safe.** The data in this backend, as long as its Valkey runs. `backend.state` says `open` all the same.

**Steps.** Do them in this order, on every node, learners too. With Compose set `N` first. When an answer is another one than the step names, the step is over: [Stop here and ask](#stop-here-and-ask).

1. **Write down what each node says.** Ask twice, one minute apart.

   ```sh
   probe ready
   probe status       # node_id, first_open_slot, backend.state, backend.marker, detail
   ```

   - `first_open_slot` of a node with this word grows, and no node is `ready`: its log still gets slots. Go on asking, and do nothing else, until it stands still or the word changes.
   - It stands still, or another node is `ready`: go on with step 2.
   - A node does not answer: write that down, do **not** start it, and go on. Its log can hold the missing writes.

2. **Ask the owner of the data for a stop of the whole service.** Say which nodes are `ready`. They take new writes on top of the older logs, and step 7 loses those writes. **Without a clear yes, stop here.**

3. **Stop every node, and prove it on each one.**

   ```sh
   node_off
   wal_info           # the first line
   node_exit
   ```

   It must show `node: none runs here`, and `exited`. A node that was down before can have no container any more: then the first line alone decides. For a machine that you cannot reach you have no proof: [stop here and ask](#stop-here-and-ask).

4. **Save every backend.** Also the one of a node that was `ready`. Do not stop Valkey.

   ```sh
   backend -n 16 MGET __vr:applied __vr:verified
   backend_save       # from "Save a backend"
   backend INFO keyspace
   ```

   - The first command must print the same two numbers twice. The first number is the marker. On a node with this word it must be the `backend.marker` of step 1. Anything else, also an empty answer, means that somebody restarted or changed this Valkey: [stop here and ask](#stop-here-and-ask).
   - The save must be good by the three points of [Save a backend](#save-a-backend).

   Write down for each node: its id, the two numbers, the path of the save. **M** is the highest marker of the nodes that had a `backend.marker` in step 1. A node that did not answer there can have a higher one here. Write it down too, and tell the owner: that backend can hold later writes, and no command says of which history they are. M is then this higher number, unless the owner decides to give those writes up.

5. **Copy every directory.** Paste this once. It works for both installations and changes nothing in the directory of the node.

   ```sh
   dir_save() {
     mkdir -p -m 0700 "$SAVES" || return
     KEEP=$(mktemp -d "$SAVES/dir${N:+-node$N}-XXXXXX") || return
     data_tool 'cp -a /data/. /keep/ && diff -r /data /keep && sync -f /keep' && echo "SAVED: $KEEP"
   }
   ```

   ```sh
   dir_save
   ```

   The last line must begin with `SAVED:`. Write the path down, with the id of the node. If `base_dir` in the node file is outside of this directory, copy it too, and compare the copy with `diff -r`.

6. **Put the original directory back on every node.** The original is the one that this node used last before somebody put back the older logs. Somebody has moved it aside, or it is on the volume that was there before. Only the person who changed the directories can say which one it is, and that no process has run on it or on a copy of it since. **You do not know it for each node, or one is missing: change nothing more, and go to "The originals are not there" below.**

   A node whose directory nobody has changed keeps it, but only when this node has not run since the others got the older logs. For such a node skip `dir_put`, and ask only `wal_info`.

   Paste this once. It moves the directory of now aside, and copies the original to its place. The original itself stays where it is, and nobody starts it any more.

   ```sh
   dir_put() {
     KEEP=$(realpath "$1") || return
     data_tool 'test -d /keep/wal
       aside=$(mktemp -d /data/aside.XXXXXX)
       mv /data/wal "$aside/wal"
       cp -a /keep/wal /data/wal
       diff -r /keep/wal /data/wal
       sync -f /data
       echo "PUT: the log of before is in $aside"'
   }
   ```

   ```sh
   dir_put /path/of/the/original      # on the host. the directory that holds wal
   wal_info
   ```

   The last line of `dir_put` must begin with `PUT:`. When `base_dir` is outside of this directory, put its original back too. When this is done on every node, ask `wal_info` on each one again. It must show all of this, on **every** node, before you go on:

   | Line | It must show |
   |---|---|
   | `node` | `none runs here` |
   | `cluster_name`, `node_id` | Those of this node |
   | `uid` | The text that `wal_info` of each **other** node has for this id in its line `voters`. For a learner compare it with `named_uid` from the `probe status` of another node in step 1 |
   | `rolled_back`, `lost` | `none` |
   | `born` | `yes` |
   | `cursor` | A number **above M** of step 4. Else this log may lack writes that a backend has |
   | `base` | `0`. With another number, `bases_list` must show a file whose number is not below `base` and not above `cursor`, and `base_verify` of it must say `checksum: ok` and `import: yes` |
   | `can_open` | `yes`, without a whole record after a cut |

   Another answer on one node: empty nothing, start nothing, and [stop here and ask](#stop-here-and-ask). Steps 4 and 5 have a copy of everything.

7. **Empty every backend,** also one that seems to fit. No command shows which history a backend holds: a node can have served or replayed the older logs for a moment that nobody saw. The logs of step 6 hold everything up to M, and the nodes build the backends from them. The way is [Empty a backend](#empty-a-backend), with its whole check. Its conditions are what steps 3, 4 and 6 have proved. The copy that `dir_put` made counts there as the original, because the original never runs again. **Start no node yet.**

   The check must be good on every node. If it is not, do that entry again on this node.

8. **Start all nodes,** and switch their automatic start on again.

   ```sh
   systemctl enable valkeyraft                                    # on a host
   docker update --restart on-failure "$(box valkeyraft)"         # with Compose, in place of the line above
   node_start
   ```

**How to check the end.** `probe ready` prints `ready` on each node, `probe rollout` says `yes`, and the owner finds the latest writes. Keep the saves and the copies until then. If a node still has another word after its rebuild, [stop here and ask](#stop-here-and-ask).

**The originals are not there.** Steps 1 to 5 are done, all nodes are stopped, and nothing is lost yet. [Stop here and ask](#stop-here-and-ask). The owner has two ways, and each one loses something:

- *Keep the later writes.* A save of step 4 becomes a new cluster, with the whole of [Restore](#restore) from its step 1, and its part *From a saved backend*. Take only the save of a node that had this word in step 1. When the two numbers of step 4 are not the same on all these nodes, a higher marker does not say which save is the right one: ask before you choose.
- *Give the later writes up.* This needs untouched copies of the logs of **all** nodes that were made together, while every node was stopped. A directory on which a node has run since is no such copy. Do the whole list *Go back to copies of the logs* in [Backend kept](#backend-kept), from its step 1. Without such copies this way does not exist.

**Never** write through a node that is `ready` to move the log up to the marker. The others then have `backend_kept` or, when the entry there has the same time by chance, two histories in one cluster.

## Foreign data

**Sign.** `ValkeyRaftOperatorNeeded` with `foreign_data`. The log and `backend.foreign` in `probe status` show the number of keys and the names of function libraries.

**What it means.** The backend holds data, and the node cannot prove that it put them there. It changes nothing. The usual causes:

- `backend_addr` names the wrong Valkey, perhaps one of another program;
- `wal_dir` is empty or a wrong one, while the backend went on;
- somebody saved the backend by hand, and it loaded that file at a restart;
- the Valkey was used for something else before.

**What is still safe.** The data in the backend, as long as nobody empties or restarts it.

**Steps.**

1. Whose data are these? Look, and change nothing.

   ```sh
   backend INFO server keyspace
   backend CLIENT LIST
   backend SCAN 0 COUNT 20
   backend CONFIG GET dir dbfilename
   ```

2. [Ask another node](#before-you-stop-a-node). After its `yes`, stop this node and prove it.
3. **Look at the log, also when you already know that `backend_addr` is wrong.** All of [Node down](#node-down), steps 4 to 6, must be good. An empty or wrong directory is the more serious fault, and the backend can then be the last copy of the data of this node. If you do not know, [stop here and ask](#stop-here-and-ask). Only a node that has never served has no log yet.
4. If another program uses this Valkey, correct `backend_addr`, ask `check_config`, and start the node. That is all. Do not empty this Valkey.
5. [Save the backend](#save-a-backend), also when you think that nobody needs it.
6. [Empty a backend](#empty-a-backend), then `node_start`.

**How to check the end.** `probe ready` prints `ready`.

**Never** empty it because the number of keys looks small. A function library alone is data too.

## Save a backend

This writes a copy of the dataset to the disk of the host and changes nothing in Valkey. **The node must be stopped, and you have proved it.** There is no exception: while the node writes, you save a moment that nobody can name. The copy holds all data in clear text.

Paste this once. It works for both installations. Each call makes a new directory that only you can enter, so it never writes over an older save. The file goes to the host at once and never lies inside a container that a restart removes.

```sh
backend_save() {
  mkdir -p -m 0700 "$SAVES" || return
  SAVE=$(mktemp -d "$SAVES/backend${N:+-node$N}-XXXXXX") || return
  save_tool valkey-cli -s /run/valkeyraft/valkey.sock --rdb /save/backend.rdb || return
  save_tool valkey-check-rdb /save/backend.rdb || return
  ls -l "$SAVE/backend.rdb" && echo "SAVED: $SAVE/backend.rdb"
}
```

Then:

```sh
backend_save
backend INFO keyspace
```

The save is good only when all of this is true:

- The last line of `backend_save` begins with `SAVED:`. It comes only when every step before it has succeeded.
- `valkey-check-rdb`, which reads the file on the host again, says that the RDB looks OK.
- Its number of `keys read` is the sum of all `keys=` of `INFO keyspace`.

If not, look for free space in `SAVES` and do it again. **Do not go on without a good save.** Write down the path that it prints, with the id of the node.

To look at the saved data later, load the file into **another** Valkey, never into the backend of a node.

## Empty a backend

This is the only procedure for it. Every other entry points here.

**This deletes the dataset of one Valkey for ever.** Before you begin, all four must be true:

- The node is stopped, and you have proved it. If it still runs, it writes into the backend while you empty it, and the two then differ without a sign.
- The backend is saved, the save is good, and its file is there. Use the path that you wrote down **for this node**, after **this** stop, with `ls -l`. `$SAVE` is only the last save of this shell, and it can be the one of another node.
- You know that the log of this node is the original one, and whole: all of [Node down](#node-down), steps 4 to 6. The same `uid` alone is not enough. If you are wrong here, you delete the last copy. If you do not know, [stop here and ask](#stop-here-and-ask).

  **One exception** is the return of **all** nodes to copies, in [Backend kept](#backend-kept), after the decision of the owner. There the log is a copy, so step 6 of Node down cannot be good. In its place all of this must be true: every node is stopped at this moment, the copies of all nodes were made together while every node was stopped, they are all in place, and `wal_info` was good on every node as step 3 there says. A copy for one node alone is never enough.

  **For a [restore](#restore)** the last two conditions change. All nodes must be stopped. The owner must have chosen the input file and accepted the loss. Check every backend save and preserve all old directories separately. Use only the new process procedure below. The new file supplies the data.

- You know where the first part of the data comes from. `wal_info` of the stopped node says it in the line `base`. With `base: 0` it comes from the log. With another number it comes from a base file: `base_dir` (`bases` in `wal_dir` without that line) must hold a file that ends with `.vrbase` and whose number is not below `base` and not above `cursor`. Without one, or with `unknown`, empty nothing, and go to [No base file](#no-base-file). A name does not prove that the file is good, so keep the save until `probe ready` prints `ready` on this node.

This entry does not start the node. The entry that sent you here says when.

**First choice: a new Valkey process with an empty data directory.** It holds nothing of the old one. It is the only choice when somebody used `DEBUG` on this Valkey.

```sh
backend_new && backend PING          # ask again until it answers PONG
```

If `backend_new` fails, the old Valkey can still be there and answer. Keep the node stopped and do the replacement again until it succeeds. The check below then only helps you to see what is there: it does not make up for a replacement that failed. When somebody used `DEBUG`, nothing but a replacement that succeeds will do. In an installation of another kind, stop Valkey, move its data directory aside, make a new and empty one with the same owner, and start Valkey.

**Second choice: the process stays.** Do all steps in this order.

1. If `INFO replication` shows `role:slave`, somebody made it a replica. Only when it is yours:

   ```sh
   backend REPLICAOF NO ONE
   ```

2. Switch off its saving, and move its old dump file away. Otherwise the next restart loads the old data again.

   ```sh
   backend CONFIG SET save ""
   backend CONFIG GET dir dbfilename     # move this file out of this directory, if it is there
   ```

3. Send all of these, one after another. Each one must answer `OK`.

   ```sh
   backend FLUSHALL SYNC
   backend FUNCTION FLUSH SYNC
   backend SCRIPT FLUSH SYNC
   backend SLOWLOG RESET
   backend COMMANDLOG RESET large-request
   backend COMMANDLOG RESET large-reply
   backend HOTKEYS RESET
   ```

   Never use `FLUSHDB` for one database after another. Never change the order. Never stop after the first command.

**The check, also for a new process.**

```sh
backend INFO persistence replication memory keyspace | grep -E '^(loading|role|number_of_libraries|db)'
backend CONFIG GET acl-pubsub-default hll-sparse-max-bytes notify-keyspace-events cluster-enabled
backend MODULE LIST
backend CLIENT LIST
```

The first command must print at least the three lines `loading`, `role` and `number_of_libraries`. No line is no answer, and it does not mean empty. The other three must answer too: `CLIENT LIST` shows at least your own connection.

| It must show | If not |
|---|---|
| `loading:0`, `role:master`, `number_of_libraries:0`, and no line that begins with `db` | Begin again at step 1 of the second choice |
| `acl-pubsub-default` is `resetchannels`, `hll-sparse-max-bytes` is `3000`, `notify-keyspace-events` is empty, `cluster-enabled` is `no` | Correct it in the process and in its file. `cluster-enabled` needs a new process |
| `lua` and no other module | Take a new process |
| No connection but your own | Stop the program behind it, and begin again at step 1 of the second choice. It can still write |

**The backend is empty** only when the check is good and nothing stopped you on the way. If you stopped in the middle, the node stays stopped, and you begin again at step 1 of the second choice, whatever the check shows: the check cannot see everything that the commands remove. Then go back to the entry that sent you here.

## Backup

**What it is.** One file, made by one node, holds the whole dataset of the cluster at one position of the log, its slot, with the table that `WATCH` needs. The node writes while it serves. See [Restore](#restore) to load it into a new cluster.

The node needs [`backup_dir`](configure.md#backups), and on a host or with Compose that is a path inside its container: mount a directory there that the user of the node can write.

**Make one.** As a user that may run every command:

```sh
client RING BACKUP nightly-1        # a label of 1 to 64 letters, digits, _ and -
```

The answer has `name`, `slot`, `t_eff` (the time of the log there, in milliseconds), `size` and `sha256`. The file is `<cluster>-<slot>-<label>.vrbackup` in `backup_dir`. A name in the answer means a complete file that is on the disk. No file is ever replaced.

| Answer | Meaning |
|---|---|
| `a take runs` | A backup or a base file is being made. One at a time: try again |
| `no room: …` | Less than `backup_reserve_mb` would stay free, or a base file cannot be made for lack of room. The answer names the key, and the log of the node the path. Move old backups away |
| `… is not what this node wrote …` | Somebody else can write in `backup_dir` and did. Both named files are still there: do not use them. Find out who, and give the directory mode 0700 |
| `… is there already` | This label was used at this slot |
| `there is no backup: set backup_dir …` | The node file has no such key |
| No answer, or a broken connection | Unknown. Look into `backup_dir` and check what you find. A file that ends with `.part` is not finished, and the node takes it away when it starts |

A node that has lost the majority still makes a backup of what it has applied. Look at `slot` and `t_eff`: it can be old.

**Copy it away, then check the copy.** A backup on the machine of the node is lost with that machine. It holds all data in clear text, and beside them the SHA-256 hashes of the passwords and the rules of all users, with the log of all changes of users (`ACL SETUSER`), old ones too. Who has the file can guess passwords offline. So keep it where only administrators read.

```sh
backup_verify /path/to/the/copy.vrbackup
```

The copy is good only when the command ends with code 0 and its `sha256` is that of the answer. It is not the value that `sha256sum` prints: it leaves out the last 56 bytes of the file, which hold it. The check reads the checksums, the table and whether this version can load the file. It does not prove the marker in the dataset; only a load does.

**Delete old ones yourself.** The node never deletes a finished backup. Delete an old one only after a newer one is checked where you keep it. `last_backup` in `/status` and the metrics `valkeyraft_last_backup_success` and `valkeyraft_last_backup_timestamp_seconds` say how the last one went: an alert on a backup that is too old is yours to set.

**`valkey-cli --rdb` on a busy backend is no backup.** It takes the dataset while the node writes, so the copy can say that a batch is half applied, and nobody knows which position it holds. In a test under load, 83 of 100 such copies were unfit.

## No base file

**Sign.** `ValkeyRaftOperatorNeeded` with `no_base_file`.

**What it means.** The log of this node does not begin at its first position, and the file that replaces the missing part is not in `base_dir`. The node asks the others for one, and goes on by itself when it has it. The word stays only when none of them has a file, or when none can be stored here. A node cuts its log only to a file that it has just read, so files were deleted, are damaged (their names end with `.bad`), or lie on a volume that is not mounted.

**What is still safe.** The log, the backend, and the other nodes.

**Steps.**

1. Wait for a few minutes. `base_files` in `probe status` shows the attempts, as in [Log cut](#log-cut), and the lines with `fetch_failed` in the log say why no file came. When the other nodes show the same word, they have lost their files too: change nothing, and go on with step 2 on each node.
2. [Ask another node](#before-you-stop-a-node). After its `yes`, stop this node and prove it. When all nodes wait, no `yes` can come: do this on one node at a time. Keep `wal_dir`, `base_dir` and the backend as they are.
3. Check `base_dir` in the node file. Without that line it is the directory `bases` in `wal_dir`. Is a volume missing? If the files are only in another place, correct the path. Start the node when all of [Node down](#node-down), steps 4 to 6, is good.
4. Otherwise start the node again, so that it asks on, and [stop here and ask](#stop-here-and-ask).

**How to check the end.** `probe ready` prints `ready`.

**Never** empty the backend for this. It can be the only place that has the first part of the data on this node.

## No own base files

Check `base_files` in `probe status`. The node needs two checked files before it can cut at the older one. `log_first_slot` gives the start of the log. `log_not_cut` gives the reason for a skipped cut.

| Alert | What it means |
|---|---|
| `ValkeyRaftTakesFail` | At least three attempts in a row failed |
| `ValkeyRaftForeignBaseFiles` | This node fetched a file in the past hour because it could not make one |
| `ValkeyRaftBaseLogGrowing` | For ten minutes the log has exceeded twice the expected slot peak or twice the byte threshold |
| `ValkeyRaftFeedUnproved` | For ten minutes there has been no proof of a load with these settings |
| `ValkeyRaftBaseSpace` | For five minutes there has been a tight take in the past day or too little room for the next file |
| `ValkeyRaftBaseSetAside` | The node took a damaged file out of use in the past day |

**What is still safe.** Everything. A node that serves goes on serving.

**Steps.**

1. `ValkeyRaftOperatorNeeded` fires for the same node: go to the entry of its word first. The node makes its own files again after that.
2. For `ValkeyRaftBaseSpace`, check the volume of `base_dir`. Add space for the next file beside the two kept files. Never remove a kept file by hand. A positive `base_tight_total` records an earlier shortage and stays positive until the process ends. Check `base_dir_free_files` and whether the counter still grows. While another node fetches the older file, or a check reads it, a third file can stay for some minutes: the alert can then come from that alone, and it ends when the file is removed.
3. For `ValkeyRaftFeedUnproved`, compare `backend_addr`, `feed_listen` and `feed_advertise` with the settings at the last successful load. A change can leave the node without proof. Check that Valkey can reach the advertised address. Do not edit `feed.proof` or empty the backend. If the settings are correct and only the proof is missing, plan a new load on one node. [Ask another node](#before-you-stop-a-node). Only after its `yes`, stop this node and [prove the stop](#prove-that-a-node-has-stopped). Keep Valkey running. [Save the backend](#save-a-backend) and verify the save. Follow [Empty a backend](#empty-a-backend) only if all its checks pass, then run `node_start`. Otherwise [stop here and ask](#stop-here-and-ask).
4. For `ValkeyRaftBaseLogGrowing`, compare `base_log_slots` with twice the larger of `base_log_slots_threshold` and `base_log_slots_peak`. Use the threshold alone before the first take ends. Also compare `base_log_bytes` with twice `base_log_bytes_threshold`: with large values one long take can bring the log there, and the alert ends after it. Check `log_not_cut`, the free space and the proof. Check for a [slow node](#slow-node) if the backend falls behind.
5. For `ValkeyRaftBaseSetAside`, check for disk errors. After a restart look at `base_set_aside_total` in `probe status` yourself, because the alert can miss a file that was found bad at the start. Keep the damaged file for inspection and verify the next take.
6. Read the log of the node. The lines with `take_failed` say why. Usually it is [its disk](#full-disk).

**How to check the end.** `base_takes_failed_in_row` in `base_files` of `probe status` is 0, and `base_newest` grows. Check that `feed_proven` is true, that there is room for the next file and that `base_tight_total` has stopped growing. `ValkeyRaftForeignBaseFiles` ends an hour after the last file of another node.

## Log cut

**Sign.** `log_cut` in `probe ready`, after 10 minutes also `ValkeyRaftNodeNotReady`.

**What it means.** This node was away while the others cut their logs. It asks them for a base file, and it goes on by itself as soon as one of them has it. A node that is asked makes a file at once, at most one in each `base_min_interval_s`. A new node (`join = true`) asks for a file in the same way when no member has the beginning of the log any more. `detail` then begins with "without a table of members". Its node file must name the members in `peer_addrs`, or no transfer begins: [Add a node](#add-a-node).

One case needs you. When the disk of the log failed or the machine of this node lost its power right after a write, and Valkey kept running, also on the same machine, Valkey can have that write and the log not. If the new log begins after that write and no base file confirms it, the word becomes `backend_kept`: go on with [Backend kept](#backend-kept).

**What is still safe.** Everything. The other nodes serve.

**Steps.**

1. Wait for a few minutes. `base_files` in `probe status` shows the attempts: `base_fetch` is the step, `base_fetch_from` the node, `base_fetch_bytes` of `base_fetch_size` how far it is. While a file comes, the reason is `catching_up`, and `rebuilding` while Valkey loads it.
2. If it stays `log_cut`, read the log of this node. The lines with `fetch_failed` say why no file came. `no room` means the disk of `base_dir`: give it room for two more files of the size in `base_fetch_size`.
3. Look at the other nodes: `base_takes_failed_in_row` above 0 in `base_files` of `probe status` means that they cannot make a file. Their logs say why. Usually it is [their disk](#full-disk) or the address in `feed_advertise`.
4. Still no file: [stop here and ask](#stop-here-and-ask).

**How to check the end.** `probe ready` prints `ready`.

**Afterwards.** The clients of this node were disconnected once. `valkeyraft_writes_unknown_total` counts their writes of which this node will never know whether they are in the log. If one of them had its `OK` in mode `async`, the next stop of this node ends with code 3. The other nodes have each acknowledged `quorum` write.

**Never** empty `wal_dir` or `base_dir` for this.

## Too few witnesses

**Sign.** `ValkeyRaftOperatorNeeded` with `too_few_witnesses`.

**What it means.** After a start the node asks a majority of the nodes, itself included, what was acknowledged. Only a node with a log that has joined can answer. There are not enough of them yet. The node stays closed, so that it does not hide a loss.

**What is still safe.** Everything that is on the disks.

**Steps.**

1. On each node, look at `reason`, `witness` and at `peers` with their `witness`.

   ```sh
   probe status
   ```

2. Do other nodes start at this moment? Then wait. The word goes away when enough of them have read their logs.
3. Is a node down? Start it with its own directory: [Node down](#node-down), steps 4 to 7.
4. If all nodes run and the word stays for minutes, some of them have a new or a wrong log. Look at `wal_info` on each host, and stop and restart nothing. Then go to [Lost logs, fewer than a majority](#lost-logs-fewer-than-a-majority) or [Lost logs, a majority](#lost-logs-a-majority).

**How to check the end.** `probe ready` prints `ready` on each node.

**Never** start one more empty node to help. It has nothing to say, and the closed state protects your data.

## Lost log

**Sign.** `ValkeyRaftOperatorNeeded` with `lost_log`. The log has a line `event="log_ended"`. `lost` in `probe status` names the node that said so (`peer`, which can be this node itself) and the log to which the id belongs (`named_uid`). `uid` at the top is the one of the present directory.

**What it means.** The node runs with a directory that is not the one of its id. In most cases a volume is not mounted, or the directory is empty. The node has written this into that directory. It opens no link, votes on nothing and serves nothing with it, also after a restart, and it leaves its Valkey alone.

**What is still safe.** The other nodes and their data, as long as they are a majority. The right log, if its directory still exists. What this Valkey holds, as long as nobody restarts or empties it.

**Steps.**

1. Stop the node with `node_off`, and prove it. No other node needs this process: it has no link and no vote. Do **not** stop Valkey.
2. Find the right directory. Is the volume mounted? `uid` in `wal_info` must be the `named_uid` from above. An old copy has the same `uid`, so this alone is not enough: all of [Node down](#node-down), steps 4 to 6, must be good.
3. When you have the latest directory of this node: move the wrong one aside and keep it, mount or put back the right one, ask `wal_info` again, and `node_start`. Then switch the automatic start on again.
4. When it is gone, or you do not know which one is the latest, do not guess. Leave the node stopped: [Lost log, one node](#lost-log-one-node). When several nodes show this word: [Lost logs, fewer than a majority](#lost-logs-fewer-than-a-majority) or [Lost logs, a majority](#lost-logs-a-majority).

**How to check the end.** `probe ready` prints `ready`, `uid` in `probe status` is the `named_uid` of before, and `probe rollout` says `yes`.

**Never** empty the directory and start again: the id belongs to the old log, and the answer stays the same. Never put an older copy in its place. The others do not notice every old copy, and one that goes on can cost acknowledged writes. Never empty the backend for this.

## Rolled back

**Sign.** `ValkeyRaftOperatorNeeded` with `rolled_back`. The log has a line `event="log_ended"`. `rolled_back` in `probe status` names the other node (`peer`) and the reason (`why`). When it is about votes, `had` is what this log has and `seen` what the other one remembers.

**What it means.** The log of this node is older than what this node did before: it has fewer votes than another node has heard of, it says less about its first start than before, or it has not joined a cluster that has long begun. In most cases somebody put back a copy, a snapshot of the volume or an old virtual machine. The node has written this into its log. It opens no link, votes on nothing and serves nothing with it, also after a restart. That protects the data. **The other nodes do not notice every old copy.** So a node without this word can still run on one.

**What is still safe.** The other nodes and their data, as long as they are a majority.

**Steps.**

1. [Ask another node](#before-you-stop-a-node). After its `yes`, stop this node with `node_off` and prove it. Without a yes, leave it running: it does not vote. Then stop here, because step 2 needs the proof of a stop. Repair the other nodes first, and ask again.
2. Never start this directory again. Move it aside and keep it. Keep every other directory that this id ever had.
3. Find out what was put back, and whether the same happened on another host. Do it before another node restarts: a node that has just started remembers less.
4. Leave the other nodes running, and go to [Lost log, one node](#lost-log-one-node).

**Two values.** A line `event="two_values"` on a node that works is a related fault, found later. It names a `peer` that has proposed two different values for one position, so one of its two logs is an older copy. Nodes can have different data now. **The contract of ValkeyRaft names no repair for this.** So:

1. Stop the programs that write to the cluster. Each new write can build on a wrong value.
2. Change nothing else before step 4 permits it. Do not empty a backend, do not move a directory, do not restart a node or a Valkey.
3. [Stop here and ask](#stop-here-and-ask): collect on both nodes, and on the others too. Add the line itself.
4. Can both nodes be stopped? Ask a node that is none of the two, with both ids:

   ```sh
   probe rollout --without 0,2         # on the host of node 1. With Compose: (N=1; probe rollout --without 0,2)
   ```

   With three nodes the answer is no. Then leave both running, and wait for the answer to your question. Only after a `yes`: `node_off` on both, prove it, and [save both backends](#save-a-backend). Do not save the backend of a node that runs: nobody could say later which moment the file shows.

**How to check the end.** The node that was rolled back is stopped and replaced, and the others are ready.

**Never** start with an empty `wal_dir`: the node then shows `lost_log`. Never start the newer directory either, if you find it: a process has already run on the copy, and nobody can say what it promised.

## Peer refused

**Sign.** `ValkeyRaftPeerRefused`, or the reason word `peer_refused`. A node that is ready shows a refusal only in `probe status`.

**What it means.** Two nodes reach each other, and one of them says no to the link. It is nearly always a difference between two node files or two builds.

**What is still safe.** The data on the disks. A refused link is like a cut cable. But with `duplicate_id`, `lost_log`, `rolled_back` or `lineage`, a node can run on a wrong directory, and a wrong start or stop can still cost data.

**Steps.**

1. Find the pair and the word. A refusal that was not repeated for 5 seconds is no longer shown.

   ```sh
   probe status                      # peers[].refused
   node_log | grep peer_refused | tail
   ```

2. Find the word.

| Word | What it means | What to do |
|---|---|---|
| `wrong_target` | The address of one id leads to another node | Correct `addr` in `members`, or `peer_addrs` |
| `unknown_id` | The other node does not accept this id | Compare the member lists. After [recovery of one voter](#lost-logs-a-majority), keep the old nodes stopped |
| `removed` | The other node says that this id has left the cluster | Check the member list on the other nodes. Keep the log and stop here and ask before starting another process |
| `members` | The lists differ | Compare the initial voter lists and check `first_state` below. Keep the original logs |
| `first_state` | The initial states of the two logs differ | Compare `first` and `lineage` in `wal_info` on both hosts. After [recovery of one voter](#lost-logs-a-majority), keep the old nodes stopped. Otherwise check the original `members` lists. If the node refuses to start and its last line speaks of the `WAL Identity` and `genesis`, keep the directory intact and [stop here and ask](#stop-here-and-ask) |
| `cluster` | The names differ | Check the address first. It can lead to another cluster. Compare `cluster_name` in the node file with `wal_info` before you change the file |
| `lineage` | The two logs have different histories | One of them belongs to another cluster, or a directory was mixed up. Look with `wal_info` on both hosts at `cluster_name`, `node_id` and `lineage`, and change nothing. If you cannot say for certain which one is wrong: [Stop here and ask](#stop-here-and-ask) |
| `role` | The node says that it is an arbiter, and the table of the other one does not name it so, or the other way round. A node that waits as `not_added` can have the wrong `role` in its file | Compare `role` in its file with `kind` in `RING MEMBERS`. Two nodes can have changed places: compare `node_id` too. Without `peer_tls`, a node that was down while the arbiter came refuses it as well, until another member that both know is back: start that one |
| `initial_users` | The passwords in the node files differ, or one file has none. Also: the table names the refusing node an arbiter, and its file does not | The same password in the file of every node. A password that was set with `ACL SETUSER` has nothing to do with it |
| `protocol` | The builds speak different versions of the peer protocol | `version` and `commit` in `probe status` on each node, and `peers[].build`. Go back to the build that the others run: [Upgrade](upgrade.md) |
| `level` | One build is too old for what the log can hold | As `protocol` |
| `profile` | The builds expect a different backend | As `protocol` |
| `duplicate_id` | Another process with this id has the link. It can be the wrong one. Just after a crash the old link of the same node can still be there: then it goes away | See below, before you stop anything |
| `have_link` | Two connections were opened at once | Nothing. It goes away |
| `lost_log` | The id of the refused node belongs to another log. `named_uid` under `peers` has the right one. In a first start the refused node says "bound to uid …" and waits; later it shows the reason word `lost_log` | On the refused node: [Lost log](#lost-log), in a first start [First start again](#first-start-again) |
| `rolled_back` | The log of the refused node is an older copy | On the refused node: [Rolled back](#rolled-back) |
| `other` | A word that this build does not know | Read the line in the log, and compare the builds |

3. **Check the log identity before you edit a file.** A failed first start can already have written a log. `check_config` can accept a file that the node then refuses with `WAL Identity`. The log fixes the cluster name, node id and first voter set. `wal_info` shows them as `cluster_name`, `node_id` and `first members`. To keep the log, use its original identity. If the first start failed and those identities do not fit together, follow [First start again](#first-start-again). If the cluster has served clients, [stop here and ask](#stop-here-and-ask).

   For an address or initial password correction, check the file and restart this node only. [Ask another node](#before-you-stop-a-node) first. Only a cluster that has never been ready needs no question.

   ```sh
   check_config /etc/valkeyraft/node.toml     # with Compose: deploy/node0.toml
   node_stop
   node_exit
   node_start
   ```

**Two processes with one id.** One of them can run on an older copy, and nothing in the program tells you which one. The link does not: the older copy can connect first, the right one then gets `duplicate_id`, and two other nodes can have their links with different ones. The `uid` does not either: a copy has the same one.

1. Find both processes and their directories.
2. [Ask another node](#before-you-stop-a-node) with this id. After its `yes`, stop **both** with `node_off`, and prove it for both. The cluster then runs without this id, and that is right. Without a yes, stopping both ends the service, and letting both run can cost data. Ask the owner of the data at once, and do not decide it alone.
3. Keep both directories and both Valkeys with what they hold.
4. Look at both with `wal_info`. A directory whose `uid` is not the `named_uid` of this id on the other nodes never runs again under this id.
5. The other one may start only when all of [Node down](#node-down), steps 4 to 6, is good. When both have the same `uid`, a process has run on a copy, so it is not good. Start none of them: [Stop here and ask](#stop-here-and-ask), and add what you know about the origin of each.

**A handshake that fails without a word** counts in `valkeyraft_peer_handshakes_failed_total`. The reason `tls` means a certificate, or TLS on one side only: [Certificates](#certificates), [TLS between nodes, on and off](#tls-between-nodes-on-and-off).

**How to check the end.** `refused` is null and `link_up` is true for every peer. `probe rollout` says `yes`.

**Never** solve a refusal with an empty directory.

## Certificates

**Sign.** `ValkeyRaftCertificateExpiry` (less than 14 days left) or `ValkeyRaftTlsReload` (a change waits for 15 minutes).

**What it means.** The node reads the files of `peer_tls` again every 60 seconds. It takes a new certificate only when enough other nodes accept it. Open connections go on after a certificate has expired, but no new one can be opened. So the first restart or network fault after that date hurts.

**What is still safe.** All data and the open links.

**Steps to renew a certificate from the same authority.** No restart is needed.

1. Make the new certificate. Its name is `node-<id>.<cluster_name>.valkeyraft.internal`, for server and client use. [Security](security.md#certificates-for-the-nodes) has all the rules.
2. Check it before it goes to the node.

   ```sh
   openssl x509 -in new.pem -noout -enddate -ext subjectAltName,extendedKeyUsage
   openssl verify -CAfile ca.pem new.pem
   ```

3. Put each file in place on the host, with a rename in the same directory, so that the node never reads half a file. First the key, then the certificate. The paths are those of [Installation](install.md#the-node-file). The user 10001 is the one of the node. Keep a copy of the old files first: the way back needs them.

   ```sh
   install -m 0600 -o 10001 -g 10001 new.key /etc/valkeyraft/node-0.key.next && mv /etc/valkeyraft/node-0.key.next /etc/valkeyraft/node-0.key
   install -m 0644 -o 10001 -g 10001 new.pem /etc/valkeyraft/node-0.pem.next && mv /etc/valkeyraft/node-0.pem.next /etc/valkeyraft/node-0.pem
   sha256sum /etc/valkeyraft/node-0.pem
   ```

   The container must have the **directory** mounted, as in the example of the service. When a single file is mounted, the container keeps the old one after a rename.
   Between the two the files do not fit. The node then keeps the old pair and tries again.
4. Wait up to two minutes. `cert_sha256` in `probe status` must be the sum of the new file.
5. Go to the next node.

**Steps to change the authority.** On **every** node finish one step before the next one begins.

1. Put the old and the new authority together into the file `ca`. Wait until `ca_sha256` on each node is the sum of that file.
2. Change `cert` and `key` as above. Wait until `cert_sha256` is new, and `valkeyraft_tls_reload_pending` is 0 on each node.
3. Take the old authority out of the file `ca`. Wait until `ca_sha256` is new on each node.

**A change that waits** (`ValkeyRaftTlsReload`). The log says why:

```sh
node_log | grep tls_reload | tail
```

It names the peer that refused the certificate or did not answer. Usually a node does not trust the new authority yet, or a node is down. To go back, put the old files in place and wait for their sums.

**All certificates have expired, and nothing connects.** Renew them on all nodes. A node whose own certificate has expired takes a good new one at once, without the others.

**How to check the end.** `valkeyraft_tls_reload_pending` is 0. The end date in `valkeyraft_tls_certificate_expiry_timestamp_seconds` is the new one. `probe rollout` says `yes`.

**Never** restart a node while the others do not trust its authority: it would not get a link again. Never use `deploy/make-certs.sh` for real data.

### The certificate for clients

With `client_tls` a node has a second certificate, for its clients. In the alert it has the label `use="client"`.

1. Put the new key and then the new certificate in place with a rename, as above. Within about a minute new connections get the new one. The node asks no other node for this, and the key with its certificate and the file `client_ca` are taken one without the other. Open connections go on.
2. Check what a client sees, and until when it is valid:

   ```sh
   openssl s_client -connect node-0.example:7443 -servername node-0.example </dev/null | openssl x509 -noout -enddate -fingerprint -sha256
   ```

3. If the certificate or the file is wrong, the node keeps the old one. The log has a line `event="tls_reload"`, and `valkeyraft_tls_reload_pending` is 1.
4. To shut out clients with certificates of an old authority, take it out of the file `client_ca`. Wait until `client_ca_sha256` in `probe status` is the sum of the new file. Clients that are connected stay. Only a restart ends them: restart one node after another, each after `probe rollout` has said `yes`. At the end each node must show the new `client_ca_sha256` and `ca_since_start: true`.

## Stolen key

**Sign.** Somebody else can have the key of a node, or controls its host.

**What it means.** Who has the key can speak as this node, write into the log and read all data. There is no list of revoked certificates. Only a new authority shuts the thief out.

**What is still safe.** Nothing is lost by the change of keys. But it does not undo what the thief wrote.

**Steps.**

1. If somebody else controls a host, cut it from the network. First ask another node with `probe rollout --without` and its id. Without a yes, the cut also ends the service: the owner of the data decides, at once.
2. Make a **new authority with a new key**. A new certificate for the old key of the authority does not help.
3. Change the authority on all other nodes, all three steps of [Certificates](#certificates). Leave the host that was cut off out of the count.
4. Restart all these nodes, one after another. A connection that was opened with the old certificate lives until then. Before each restart:

   ```sh
   probe rollout                 # no host is cut off
   probe rollout --without 2,0   # node 2 is cut off, and node 0 is the one to restart
   ```

   Ask the second question on a node that is not in its list, and name **both** nodes. After each restart wait for `probe ready` on that node.

   With three nodes and one cut off, no node can be spared, and the answer stays no. Each restart then stops the service until the node is back. The owner of the service must agree to that first, and to the time. Each stop must end with `exited 0`, and `probe ready` must print `ready` before the next one.
5. On each node, `probe status` must show the new `ca_sha256` and `ca_since_start: true`. If it shows `false`, restart that node again, with the question of step 4 before it.
6. If the thief could reach a client port, or read a log or a backend, change the passwords of the users too.

**How to check the end.** Step 5 holds on every node.

**Never** start the host again that somebody else controlled. Its directory cannot be trusted. The id stays out: [Lost log, one node](#lost-log-one-node).

## TLS between nodes, on and off

**Sign.** You want to set or remove `peer_tls`. Or only some nodes have it, and the log says "local TLS, remote plain protocol" or the reverse.

**What it means.** A node with TLS and a node without it cannot speak. There is no mixed state, so the whole cluster stops for this. It is a planned step: agree on the time with the owner of the service. It is no step for the night.

**What is still safe.** All data, if every node ends with code 0.

**Steps.**

1. Put the certificates on all hosts, and prepare all node files. [Security](security.md#certificates-for-the-nodes) has the lines. To switch TLS on, also remove `"peers"` from `allow_insecure`.
2. Check every new file.

   ```sh
   check_config new-node.toml
   ```

3. Stop the programs that write. The last nodes have no majority while they stop, so they cannot finish open writes.
4. Stop **all** nodes, and prove it on each one, with `node_exit` too. If one ended with code 3, an `async` write can be lost.
5. Put the new files in place on all hosts, and start all nodes.

**How to check the end.** `probe rollout` says `yes` on each node.

**Never** change one node after another. The first one gets no link, and the second one ends the service.

## Nobody can sign in

**Sign.** No administrator can sign in: the password is lost, or the rights of the users are wrong.

**What it means.** The users live in the log. Another password in the node file and a restart do not help, because all changes of users are applied again on top of it.

**What is still safe.** All data and all other users.

**Steps.**

1. You need `control_socket` in the node file of one node, and this node must be ready. If the setting is missing, add it on one node, for example `/run/valkeyraft-control/control.sock`, and restart that node after `probe rollout` has said `yes`. No sign-in is needed for this. The directory must belong to the user of the node, with mode 0700, and must not be the one of the backend socket.
2. If the node file sets a password, run this command on that host. It gives `default` every right and that password. Without a password in the node file, use the `--password-file` procedure below.

   ```sh
   recover; echo "recover gave $?"
   ```

   Or another password. The command runs in the container, so the file must be there, and the user of the node must be able to read it. On a host:

   ```sh
   install -m 0600 -o 10001 -g 10001 new-password /etc/valkeyraft/new-password \
     && recover --password-file /etc/valkeyraft/new-password; code=$?
   rm /etc/valkeyraft/new-password
   echo "recover gave $code"
   ```

   With Compose:

   ```sh
   docker compose exec -T "valkeyraft-$N" sh -c 'umask 077 && cat > /run/valkeyraft-control/new-password' < new-password \
     && recover --password-file /run/valkeyraft-control/new-password; code=$?
   docker compose exec -T "valkeyraft-$N" rm /run/valkeyraft-control/new-password
   echo "recover gave $code"
   ```
3. Read the code in the last line. 0: this node has applied it, the others follow. 1: refused, or the result is not known. Run it again, the effect is the same. 2: the file or the command is wrong.
4. Sign in as `default` and repair the other users with `ACL SETUSER`. Leave the node files as they are.

**How to check the end.** You can sign in on every node. The log has a line `event="access_recovered"`. If you did not do this, somebody else on that host did.

**Never** use `--nopass` on a port that others can reach. It lets everybody in with every right. Never empty a backend for this: the users come back from the log.

## Audit finding

**Sign.** On a node with `apply_reaps = "audit"`, `apply_audit_findings_total` in `probe status` is above 0, and the log has an error line `a reap that the rules leave out deleted a key`. `ValkeyRaftAuditFinding` fires even for one finding. This counter stays positive for the life of the process. A restart ends the alert. That proves nothing about the data. A missing `valkeyraft_apply_needed_from` sample can mean an offline backend. Check `apply_needed_from` on each online node. The alert does not identify which datasets need repair.

**What it means.** A rule by which `"needed"` leaves work out is wrong for some command. Data that a node built in the mode `"needed"` can differ from the data of the others, also when that node runs in another mode today. The finding itself has changed nothing.

**What is still safe.** The log. And each dataset that shows `apply_needed_from:none`: only these are trusted.

**Steps.**

1. Keep the lines. Each has the position (`slot`), the database, which look it was, the first position of its window and the names of the commands. Any of these commands can be the cause.

   ```sh
   node_log | grep 'the rules leave out'
   ```

2. On **every** data node, find out which data are suspect, and write it down. This also needs the node to be ready. An arbiter has no backend and no base files: leave it out in each step of this entry.

   ```sh
   client RING INFO       # apply_needed_from
   ```

   | `apply_needed_from` | Meaning |
   |---|---|
   | `none` | This dataset is trusted. Leave it alone |
   | a number | Suspect from this position on, also when the mode is another one now |
   | no such line | The node runs no backend at the moment. This is **not** `none`. Ask again later |

3. Set `apply_reaps = "always"` in the node file of **all** data nodes, and restart one after another as in [Configuration](configure.md#change-a-setting). From then on no new error is added. **What is wrong already stays wrong**, so go on.
4. **Look at every copy of the data again.** The answers of step 2 are old: a node can have fetched a file since. Nothing is changed here.

   Paste this once. It works for both installations, for the default `base_dir`. With another `base_dir`, mount it, use its path in place of `/data/wal/bases`, and give `backup-verify` the option `--base-dir` with it.

   ```sh
   fact() { sed -n "s/^$1: //p"; }
   bases_say() {
     local name
     for name in $(bases_list | grep -o '[0-9]*\.vrbase$'); do
       echo "$name $(base_verify "$name" | grep -E '^(needed_from|sha256|checksum|import): ' | cut -d , -f 1 | xargs)"
     done
   }
   trusted_save() {
     local sum
     sum=$(base_verify "$1" | fact sha256)
     mkdir -p -m 0700 "$SAVES" || return
     KEEP=$(mktemp -d "$SAVES/trusted${N:+-node$N}-XXXXXX") || return
     data_tool "cp /data/wal/bases/$1 /keep/ && sync -f /keep" || return
     if [ -z "$sum" ] || [ "$(backup_verify "$KEEP/$1" | fact sha256)" != "$sum" ]; then
       echo "NOT SAVED: the copy is not the file"; return 1
     fi
     echo "SAVED: $KEEP/$1 sha256 $sum"
   }
   base_proof() {
     local file=
     KEEP=$(realpath "$SAVES") || return
     if [ $# -gt 0 ]; then KEEP=$(dirname "$(realpath "$1")"); file="'/keep/$(basename "$1")'"; fi
     data_tool "valkeyraft backup-verify $file --wal /data/wal" | grep -E '^(base|sha256):'
   }
   bases_aside() {
     KEEP=$(realpath "$SAVES") || return
     data_tool 'aside=$(mktemp -d /data/bases-aside.XXXXXX)
       find /data/wal/bases -maxdepth 1 -name "*.vrbase" -exec mv -t "$aside" {} +
       test -z "$(find /data/wal/bases -maxdepth 1 -name "*.vrbase")"
       sync -f /data
       echo "ASIDE: $aside"'
   }
   trusted_put() {
     local said sum name
     said=$(backup_verify "$1") || return
     sum=$(fact sha256 <<< "$said"); name=$(printf '%020d.vrbase' "$(fact slot <<< "$said")") || return
     KEEP=$(dirname "$(realpath "$1")") || return
     data_tool "test -z \"\$(find /data/wal/bases -maxdepth 1 -name '*.vrbase')\" && install -m 0600 -o 10001 -g 10001 '/keep/$(basename "$1")' /data/wal/bases/$name && sync -f /data" || return
     if [ -z "$sum" ] || [ "$(base_verify "$name" | fact sha256)" != "$sum" ]; then
       echo "NOT PLACED: the copy is not the file"; return 1
     fi
     echo "PLACED: $name sha256 $sum"
   }
   ```

   On **each** data node. The second command prints one line for each base file, and nothing when there is none:

   ```sh
   client RING INFO       # apply_needed_from, log_first_slot, cursor
   bases_say
   ```

   Do the same for each base file and [backup](#backup) that you have saved before, wherever it is:

   ```sh
   backup_verify /path/to/the/file
   ```

   **A file is trusted only when it says so itself:** `needed_from: none`, `checksum: ok` and `import: yes`. Look at all of them. An older file can be trusted beside a newer one that is not. A node that shows `none` can keep a fetched file with a number, and a node that shows a number can keep a trusted file from before. The number in the name of a base file is its position, and a backup shows it as `slot`. It is the first slot that the file does not hold, so a file fits up to `cursor` itself.
5. **Choose one node and its source.** When no node shows a number, go to step 15. Otherwise the first line that fits decides:

   | What step 4 shows | What to do |
   |---|---|
   | A suspect node with `log_first_slot:0` | Repair this node, before any other. The source is **its own log**, and no file is needed: leave out steps 6 and 12 |
   | A trusted file whose position is not below `log_first_slot` and not above `cursor` of a suspect node | Repair this node. The source is **this file**. When several fit, take the one with the highest position |
   | A trusted file whose position is above `cursor` of a suspect node | The file is not lost: the node is only behind it. Wait until its `cursor` has reached the file, and do step 4 again, because `log_first_slot` can have moved too. No new write is needed for that. If the node has not caught up after a few minutes, keep the file, empty nothing and [stop here and ask](#stop-here-and-ask) |
   | No trusted file fits, but a node shows `none` | Let that node make a file, as below. Then do step 4 again |
   | None of these | Stop and empty nothing. Go to [No trusted source](#no-trusted-source) |

   **A node that shows `none` makes a file** while it runs. Do not stop it for this. When it has a `backup_dir`, ask for a [backup](#backup), and copy it away as that entry says. A backup is as good as a base file here:

   ```sh
   client RING BACKUP trusted-1
   ```

   Without a `backup_dir`, wait for its next base file. It comes by itself while clients write, after `base_every_slots` positions or `base_every_bytes` of log.
6. **Copy the base file out**, on the node that has it. A file that you have saved already, or a backup, needs only the comparison below.

   ```sh
   trusted_save 00000000000001234567.vrbase     # a name from bases_say
   ```

   The last line must begin with `SAVED:`. If not, the node can have removed the file meanwhile: do step 4 again.

   This is the one exception to the third [rule](#three-rules). A base file does not change after it has its name, and the copy is compared with it, so the node may run. **Only copy.** Never move, change or delete a base file of a node that runs.

   The file must lie on the host of the suspect node. After a copy to another host, `backup_verify` there must show the same `sha256`. If not, copy again. The file holds all data in clear text: keep it where only root reads.
7. **Is the node still suspect?** Ask it now.

   ```sh
   client RING INFO       # apply_needed_from, log_first_slot, cursor
   ```

   It must show a number. With `none`, do not touch this node, and do step 4 again. `cursor` must not be below the position of the file. If it is, wait. And `log_first_slot` must not be above it. If it is, do step 4 again.
8. [Ask another node](#before-you-stop-a-node). After its `yes`, stop the suspect one and [prove it](#prove-that-a-node-has-stopped). Without a `yes`, wait.
9. [Save the backend](#save-a-backend), and check the directory: all of [Node down](#node-down), steps 4 to 6, must be good. If one of them is not, go no further here, and do what that entry says.
10. **The proof, before anything is moved or emptied.** The node is stopped, so the answer stays true.

    ```sh
    base_proof                      # the source is the own log
    ```

    ```sh
    base_proof /path/of/the/file    # the source is a file
    ```

    The line that begins with `base:` decides. It says what a start of this node would say of the source. What the node showed while it ran is no proof: it can have cut its log after that.

    | The answer | What to do |
    |---|---|
    | `base: yes, the whole log` | Go on with the own log |
    | `base: yes, trusted`, and the `sha256` is that of step 6 | Go on with this file |
    | `base: yes, not trusted from slot …` | The file can bring wrong data back. `node_start`, wait until `probe rollout` says `yes`, and do step 4 again without this file |
    | `base: no, the log begins at slot …` | The log has been cut above this source. `node_start`, wait for `yes`, and do step 4 again. The node needs a file with a position that is not below this slot |
    | `base: no, the log ends at slot …` | The log has not reached the file. `node_start`, wait for `yes`, and begin again at step 7. Wait there until `cursor` has reached the file |
    | `base: no, this file: …` or `base: no, this node refused it before` | The file is damaged, or of another cluster or another history, or a load of it has failed here. Never use it for this node. `node_start`, wait for `yes`, and do step 4 again without this file |
    | `base: no, the log: …`, `base: no, the list of refused files …`, any other answer, or none | Keep the node stopped, and [stop here and ask](#stop-here-and-ask) |

11. Move the base files of this node out of the way. They can hold the wrong data. The list `refused` stays where it is: it keeps the node from taking a bad file again.

    ```sh
    bases_aside
    ```

    The last line must begin with `ASIDE:`. Write the path down. If not, empty nothing, keep the node stopped, and [stop here and ask](#stop-here-and-ask).
12. Only with a file: put it in their place.

    ```sh
    trusted_put /path/of/the/file
    ```

    The last line must begin with `PLACED:` and show the same `sha256`. If not, empty nothing, keep the node stopped, and [stop here and ask](#stop-here-and-ask).
13. [Empty the backend](#empty-a-backend), with its check, then `node_start`.
14. Wait until `probe rollout` says `yes`. Then ask what the data rest on.

    ```sh
    client RING INFO                                # apply_needed_from
    node_log | grep 'the store begins' | tail -n 1  # next
    ```

    `apply_needed_from:none`: this node is repaired. It can be a source for the others now. Do step 4 again for the next one. `next` is `0` after a repair from the own log, or else the position of the file.

    A number: the node did not build from your source. Repair no other node, keep the save of step 9, and [stop here and ask](#stop-here-and-ask).
15. Report the lines to the developers. A program can have read a wrong value and written it back. That is an ordinary write now, and nothing finds it. The owner of the data has to know.

**How to check the end.** `apply_needed_from:none` on every node (after the second way of [No trusted source](#no-trusted-source) a number stays), `apply_reaps` is `always` on every node, and `probe rollout` says `yes`. Keep the directories `bases-aside.…` and the copies in `SAVES` until the developers say that they do not need them.

**Never** empty the backend of a node that shows `none`: it can be the only trusted one. The one exception is [A replay in audit](#a-replay-in-audit), with its proofs. Never take a change of the mode for a repair. A counter of 0 on one node proves nothing for another.

### No trusted source

You are here only when step 4 of [Audit finding](#audit-finding) has shown all of this, on every data node:

- No node shows `apply_needed_from:none`. A node that gave no such line has not answered yet.
- No suspect node has `log_first_slot:0`.
- No trusted file reaches the log of a suspect node: no kept base file, also not the older ones, and none of the files and backups that you have saved. A file above `cursor` is no such case: step 5 says to wait for it.

Empty nothing. There are two ways, and both are a [restore](#restore) of one file on all voters. **The owner of the data decides.** This page does not choose.

- *The newest backup that is trusted*: `backup_verify` shows `needed_from: none` for it. All writes after it are lost.
- *A backup of one node of now.* The nodes are then equal, but a wrong value can stay, and nobody knows which. `backup_verify` shows a number for this backup, and after the restore each node shows a number in `apply_needed_from`.

### A replay in audit

A planned check after a new release, for the node with `apply_reaps = "audit"`. [Configuration](configure.md#durability-and-time) says what it proves and what not. It empties a backend that is trusted, so each proof comes first. **When one of them fails, there is no replay.**

1. All of this must be true: `apply_audit_findings_total` is 0 on every data node, and no finding from before is still open. A restart sets the counter back to 0. This node shows `apply_reaps:audit` and `apply_needed_from:none`.

   ```sh
   client RING INFO       # apply_reaps, apply_needed_from, apply_audit_findings_total, log_first_slot
   ```

2. Paste the commands of [Audit finding](#audit-finding), step 4. With `log_first_slot:0` the log is the source, and no file is needed. With another number choose a file of this node:

   ```sh
   bases_say
   ```

   Take the trusted one with the **lowest** position that is not below `log_first_slot`, because the replay begins there. A file below it does not reach the log. Copy it out with `trusted_save`, as in step 6 there. Without a trusted file, skip the replay.
3. Do steps 8 to 10 there: ask another node, stop, prove, save, check the directory, and prove the source. When a proof fails, do what its step says. **Where that is to keep the node stopped, it stays stopped here too.** Only where the step says `node_start`, start the node, and skip the replay instead of going on there.
4. `bases_aside`, as in step 11 there, also when the log is the source: otherwise the node builds from its newest file and not from the log. With a file go on with `trusted_put`, as in step 12.
5. [Empty the backend](#empty-a-backend), with its check, then `node_start`.
6. Wait until `probe rollout` says `yes`. Before that a counter of 0 says nothing.

   ```sh
   client RING INFO
   node_log | grep 'the store begins' | tail -n 1
   ```

   Read the table from the top. The first line that is not good decides:

   | It must show | If not |
   |---|---|
   | `apply_audit_findings_total:0` | A rule is wrong, whatever the lines below show: [Audit finding](#audit-finding), from step 1 |
   | `apply_needed_from:none` | The data are suspect now. Stop nothing, and keep the answers and `node_log`. Then [Audit finding](#audit-finding), steps 2 and 3, so that no node adds new errors, and only then step 4 |
   | `next` is `0`, or the position of your file. `base_fetched_total:0` | The node built from another source, and the replay proves nothing. Do not repeat it before you know why |
   | `apply_reaps:audit`, and `apply_windows_left_out_total` above 0 | The node compared nothing, and the replay proves nothing |

## ACL log

**Sign.** `ValkeyRaftAclLog`: the list of user changes had 100,000 entries or more for 15 minutes. The node warns once with `event="acl_log_long"`.

**What it means.** The backend keeps every change of users for ever, and the node reads all of it each time it opens the backend. 100,000 entries cost about one second at each open. No write is refused for it.

**What is still safe.** Everything. You can wait until the morning.

**Steps.**

1. Find the program that sends `ACL SETUSER` again and again. In most cases a deployment sets all users every few minutes, also when nothing has changed.
2. Let it read `ACL GETUSER` first, and write only when something differs.

**How to check the end.** `valkeyraft_acl_log_entries` does not grow any more. It does not shrink: this version has no command for that. So silence the alert for this cluster, and set a higher limit in the rule.

**Never** delete keys in the backend by hand. The node would have other users than the others, or none.

## Valkey of another version

**Sign.** The node ends with code 1, and the log says `valkey_version is "…", required 9.2.2`.

**What it means.** Somebody changed the image or the package of Valkey. This version of ValkeyRaft works with 9.2.2 only, and it looks at the version each time it opens the backend.

**What is still safe.** The log, and with it all data when this node was working before. Nothing was written to that Valkey.

**Steps.**

1. Stop the node with `node_off`, and prove it. It ends by itself, but its supervisor starts it again and again, and it must not open a Valkey while you look at it or replace it.
2. Is this the Valkey of this node, and is the log the right one? `backend_addr` in the node file must be the socket that `backend` uses. All of [Node down](#node-down), steps 4 to 6, must be good.
3. **Can this Valkey hold data?** The new one in step 4 deletes them.

   ```sh
   backend INFO server
   backend CONFIG GET dir dbfilename     # is this file there?
   ```

   Then the whole check of [Empty a backend](#empty-a-backend). Here it only looks. No keys is not enough: a function library alone is data too, and a command without an answer shows no keys either. Go on only when every command has answered, the first one shows `loading:0` and `number_of_libraries:0` and no line that begins with `db`, nobody else is connected, and there is no dump file. In every other case:

   - It answers and holds something: [Foreign data](#foreign-data), with its save, before you replace it.
   - It does not answer, or you are not sure: [Stop here and ask](#stop-here-and-ask).
4. Put back the image that [deploy/compose.yaml](../../deploy/compose.yaml) names, with its digest: on a host in `valkeyraft-backend.service`, then `systemctl daemon-reload`. Then:

   ```sh
   backend_new && backend INFO server     # again until it answers. valkey_version must be 9.2.2
   ```

5. Do the whole check of [Empty a backend](#empty-a-backend) again, on the new one.
6. Start the node with `node_start`, and switch its automatic start on again. It fills the empty backend from its log.

**How to check the end.** `probe ready` prints `ready`.

**What the node cannot see.** It compares the version, the settings and the results of some calculations. Another build of 9.2.2 can pass all of that and still calculate differently in a rare case. Then the data of the nodes differ without a sign. So use the image with that digest and no other one.

**Never** update Valkey alone, also not for a security repair. That needs a new version of ValkeyRaft.

## Upgrade

A planned change of the version is no entry of this page: [Upgrade](upgrade.md). If an upgrade has stopped half way, begin with [An upgrade that stopped](upgrade.md#an-upgrade-that-stopped).

## First start again

**Sign.** The reason word is `joining` or `peer_refused`. The `detail` in `probe status` says "the first start is bound to uid …". This process has a different directory from the one that took part in the first start.

1. If the latest directory of this node still exists, put it back. Do all of [Node down](#node-down), steps 4 to 6 (`born: no` is possible here). Never use an older copy. It has the same `uid`.
2. If the directory is lost, keep all the other directories and backends. A node with `joined` and without `born` cannot tell you if the others answered writes. If the cluster has served clients, go to [Lost log](#lost-log).
3. For a failed first start, stop **all** nodes with `node_off`. Prove the stop and prevent automatic restarts. Check the directory that each node file names now. Include every second directory from this attempt. After the stop, bring the whole directories together under a fresh directory on one host, including each lock file and all segments. If you use copies, no node may run between the copy and your decision. Here `CHECK` is the host directory with the logs of nodes 0 and 1 of three.

   ```sh
   CHECK=/mnt/stopped
   begin_again /check/node0/wal /check/node1/wal
   ```

4. Read the answer. The command holds the locks of the supplied logs and writes nothing. It cannot see a running node elsewhere.
   - **No, check incomplete** (exit 1). Keep everything. Correct the error and run the check again. A running node, a missing lock or a damaged file gives no answer about a first start.
   - **No** after a complete check (exit 1). Keep everything. Too few logs or two first starts side by side can give this answer even if no client got an answer. If you know that no client got an answer, start a new cluster with empty directories. Else [restore a backup](#restore) into a new cluster, or use the [offline command](#lost-logs-a-majority) on one directory. Writes that this directory does not hold are lost.
   - **Yes** (exit 0). Compare each id, uid and path with the stopped originals. Check the ids without a directory. A yes can be wrong if second processes took part and their directories are missing for two ids of three, or even one id of a pair. It can also be wrong if someone put an older copy back, or if you checked other directories, such as copies made before the last run. If you cannot rule these out, [stop here and ask](#stop-here-and-ask).
5. If step 4 permits a new cluster with empty directories, keep the old directories apart and start **all** nodes with empty `wal_dir`, `base_dir` and backends. An `async` write that got `+OK` on one node can be lost. Keep old processes stopped.

If a corrected member list gives a WAL Identity error about genesis, keep the original logs intact. Do not edit an Identity or replace one log to make the check pass. To continue with the same logs, use their original first voter set. The error names each id that differs, and `wal_info` shows the whole set as `first members`. To change that set after a failed first start, do the check above with the original logs first.

## Lost logs, a majority

**Count the voter ids whose original directory still exists. Go on only if they cannot form a majority.** Examples of permanent loss are one log of two, two of three or two of four. During `ADD`, `PROMOTE` or `REMOVE`, count by the table before the change and by the new one. `pending_start` in `RING MEMBERS` is the slot where the new one starts. Until a running node has reached it, go on when **one** of the two tables has no majority. After it, only the new one counts.

If the original logs can come back, bring them back with their original node files. A network fault alone is never a reason to recover one voter. If you cannot tell, [stop here and ask](#stop-here-and-ask).

If you have a checked backup or a dump from a stopped node, you can [restore](#restore) that file instead. A dump's marker tells you how far that backend applied the log. It cannot show which later writes other nodes held.

**What you lose with recover-one.** One data voter will decide alone. It keeps its decisions and the accepted writes in its log, including writes for which the client saw no answer. It can lose even acknowledged writes that only the other nodes held. A local write can also be lost if the node answered before the record reached disk. A surviving old cluster can still serve other data. A different lineage prevents a link between clusters. It cannot stop a client from writing to both.

1. Get the decision of the owner of the data. Stop clients and all nodes, disable restarts and isolate any unreachable machine. Prove that no old node can start or serve clients. [Save every backend](#save-a-backend) before you change anything.
2. Keep all original directories. **Copy a stopped `wal_dir` whole or do not copy it at all.** Keep the lock file and every segment, even when `wal-info` shows a base above zero. A partial copy can look complete. Keep the matching `base_dir` and backend. Never run a copy beside the original or put an older copy back.
3. On **each surviving data voter**, use the original node file, first voter list and paths. Give the operation a name. With Compose set `N` for each voter. Keep the data mount writable for uid 10001.

   ```sh
   wal_info
   recover_one --recovery-id loss-1
   ```

   Expect exit 1 and “nothing written”. If `base` is above zero, run `bases_list` and `base_verify NAME` before you accept any loss. Require a file with the right cluster and lineage, a slot from `base` through `cursor`, `checksum: ok` and `import: yes`. Use the actual `base_dir` if different. Without a good file the voter can stay in `LOADING` with no donor left. Exclude that log if you cannot verify its file.
4. Compare the last held slot, missing slots and ids to remove on all survivors. When the last held slot is “below the base”, only the base file holds it. Compare the number as you do for the other logs, but count it only if that file passed step 3. “none” means that the log holds no slot at all. **No number proves that one log has all the writes of another.** Tell the owner which log you propose to keep and what can be lost. The range includes the first slot and excludes the last. It can be long even without gaps. The command takes a known decision, else the value accepted at the highest ballot, else an empty slot. It removes every other member and waits in empty slots until each change takes effect.
5. **Only with agreement to that log and loss**, keep the other machines isolated and run once on the chosen voter.

   ```sh
   recover_one --recovery-id loss-1 --accept-loss
   wal_info
   ```

6. Check the new lineage, recovery slot and sole member. After an interruption, read `wal-info` first. If the new lineage is there, continue with it. If the old log is intact, start at step 3. If you cannot tell which one you have, stop. A repeat on a copy makes a different cluster even with the same recovery id.
7. Start only that voter, with its original file. The log now gives the current membership. Check readiness and the data before you let clients return. Take a new backup. A single voter has no spare. Keep the old nodes stopped permanently. A new node that you add can reach an old one first and take the old history. Then it never joins the recovered cluster. Stop it, stop the old node, and start the new one again with an empty `wal_dir` and an empty backend.

If an old node tries to connect, the recovered voter can refuse its id with `unknown_id` before the nodes compare their initial states. If they reach that comparison, `first_state` means the two logs begin with different states. Recovery changes both the initial state and the lineage. Stop and isolate the old node. Do not edit the member lists to make the link work.

**Refusals.** Check a lock error against the running processes and the mount. Never create or delete the lock file to pass the check. Only if the error says to start once for an incomplete tail, start that voter normally in isolation, stop it again and repeat step 3. If the log has damage before a whole record, do not start it. A lost or rolled back log, an incomplete birth or a removed voter cannot supply this recovery. Keep all copies for [restore](#restore) or salvage from a saved backend. For eight prior lineages, let the node make its own base files and advance the base before another recovery.

**To get a spare again,** [add two nodes](#add-a-node) with new ids. Promote the first and check that it is ready before adding the second. For two masters and an arbiter the second one is a new arbiter, as in [The arbiter is lost](#the-arbiter-is-lost), steps 3 to 5. With two voters, both must stay up until the third has a vote. Check the three ids in `RING MEMBERS` and run `probe ready` on each node. Never edit the first list or start the old nodes.

In two local drills with four writers and 128 counter updates, three voters were ready 3.5 s and 11.3 s after the start of `recover-one --accept-loss`. Two drills from a backup took 13.2 s and 14.1 s from the start of `restore`. All times include the checks of old nodes and the two promotions. They exclude preparation and isolation. Measure with your own data and links before planning downtime.

## Restore

A restore starts a **new cluster** at the slot of one file. Writes outside that file are lost. A second cluster can still serve from an old directory even though the two clusters refuse each other's links.

1. For a planned restore, stop the clients and [make a backup](#backup). Stop every node with `node_off`, prove the stop and keep the old directories and backends. For a loss of logs, do **only steps 1 and 2** of [Lost logs, a majority](#lost-logs-a-majority) for the decision, stop, isolation and copies. **Do not run `recover-one`.** The restore takes its place. Keep clients stopped. Keep every machine that is left out stopped.
2. Check the same copy on every host with `backup_verify` and the target build. Read the source cluster name and slot. Stop if either is unexpected. For a planned change of build, also run the following command with the old build on **each stopped WAL**. Mount the backup and the old directory read-only.

   ```sh
   wal_verify "$SAVES/nightly.vrbackup"
   ```

   Require exit code 0 everywhere. `wal_writes` counts distinct slots from the backup slot on, including accepts that never became decisions. Reaps and barriers have separate counts and do not block the change. An unreadable, lost or rolled back log, a different lineage or a base above the backup slot leaves the result unknown. If any check fails, keep the old deployment. Find the writer or the cause of the failed check before taking another backup.
3. [Save every backend](#save-a-backend) and verify each save. Keep all nodes stopped. Check for space for the input in `base_dir` and 64 MiB in `wal_dir`. Add these amounts if they share a file system. Leave room for the file header and the log too.

   For the default paths on each selected voter, run the following **once, before the first attempt**. With Compose set `N` first. It moves the stopped log and its bases aside on the same volume. Record the printed name. Never run this step to retry an interrupted restore. With other paths, preserve both directories separately and provide empty directories owned by uid 10001.

   ```sh
   prepare_restore
   ```

   On each selected voter use `backend_new` and the checks for a new process in [Empty a backend](#empty-a-backend). This destroys the old backend. Keep the client ports closed. Make a separate input copy readable by uid 10001, for example with `install -m 0400 -o 10001 -g 10001` as root on Linux. Keep the original save private. Choose a new restore id once. Use the same file, id and voter list everywhere.
4. Run this on each voter with the host path of that input copy. For Compose, set `N` on each host command. `--use-aliases` gives the stopped service’s feed address to the temporary container.

   ```sh
   restore_node "$SAVES/nightly.vrbackup" --backup --restore-id incident-42
   ```

   The default is every voter of the backup. To restore only voters 0 and 2, append `--voters 0,2` on both. A single voter always needs an explicit list such as `--voters 0`. Confirm every other machine is stopped first. Learners and omitted voters stay out. Their ids remain used.

   **With two voters, a majority is two.** After the start, keep both running until you [add a third node](#add-a-node), promote it and check that it is ready. If you restored one voter, add and promote two nodes, one at a time.
5. Require success on every selected voter before starting any node. Check the source name for a backup. Compare `restore identity` on all voters. It must be identical. This is the origin of the first state, distinct from the lineage. Start the selected voters together. Check `probe ready`, the voter list, `born` and the common lineage with `probe status` on each. Check the data, key deadlines and `ACL LIST` against the chosen copy. Restore automatic starts on these voters as described under `node_off`. Only then reopen client access. Clients must reconnect, discard cached values and start transactions again.

**From a saved backend.** Use the build that wrote the data and a separate empty backend for each new voter. The dump cannot prove membership. Give every node file the same intended `members` with ids, roles and addresses, without `join = true`. Replace step 4 with the following command, using the same voter rule.

```sh
restore_node "$SAVES/backend.rdb" --rdb --restore-id incident-43 --level 1
```

The command loads the dump and requires a verified marker. Check its slot before proceeding. The first node start loads the file again. The dump has no history of expiry handling, so `RING INFO` reports `apply_needed_from:0`. To move to another build, first make a new backup on the running cluster.

**After an interruption.** Keep the nodes stopped. Run `wal_info`. If there is no segment, retry only on the original directories and only if this node never served after that restore. Never retry on a copy. Use the same build, command, input and node file. Never remove `restore.pending`. A salvage can clear the backend process named by its unfinished record.

If the mark is damaged or you cannot repeat the command, keep both directories aside. Preserve any failed load, including one without a verified marker. Follow the rule below for a lost directory before birth. For a fresh restore use new directories and new empty backend processes. Never reuse a process that the old record can clear.

If a retry says “base_dir is in use without a matching restore in wal_dir”, “wal_dir is in use” or “its log is not empty”, check `wal_info` again. A stop after the last rename can leave a complete log. Require `can_open: yes`, the expected cluster and node, slot, first origin and voter list, and a valid matching base file. Count that voter as complete only with these checks. Otherwise [stop here and ask](#stop-here-and-ask).

**A lost directory before birth.** Stop every process and collect every surviving directory, including those of second processes. Each must show `born: no`. For N voters and majority M, the birth lists must name available directories for at least N − M + 1 distinct ids. For **each** list, match both id and uid. You need one directory that the list names without `Joined`, or N − M + 1 directories that it names with `born: no`. Use the offline check in [First start again](#first-start-again) on all surviving logs. If it does not give a complete yes, stop. A missing second directory or an older copy can invalidate the proof. If a directory is missing and you cannot prove every condition, [stop here and ask](#stop-here-and-ask). A single unmarked log proves nothing. Only after proof, start the restore again on all voters with fresh directories and a new restore id. After birth a lost voter needs a new id. Never restore one voter to rejoin a running cluster.

## Change the members

Any node that is ready takes these commands, from a user with every right (`+@all`). Give them through `client`, one after another: a new change waits for the one before it.

Allow for a pause during a change. In release tests that started with seven voters, the longest turn of a node took 0.46 s and removal of a stopped voter took 0.63 to 4.54 s. These are observations on one iMac19,1 (Core i9-9900K, 128 GiB, macOS 15.8.3) with memory backends and no `fsync`. Other jobs ran beside the tests. A client can wait longer.

On the same iMac, three clients wrote during one `PROMOTE` of a second voter: none was refused, and the longest wait was 0.06 s with all nodes in one host and 0.43 s with links of 200 ms one way, about one round trip. This is no bound: when the new voter does not answer, writes are refused until it does. In one change beside a dead voter none was refused either, and the longest wait was 0.69 s and 18.3 s.

**On a slow disk plan for minutes.** The slower the disk of the log, the longer writes can wait while a dead voter is removed. The waits above were measured without `fsync`, so they say nothing about this one.

With `fsync = "always"` a change of the voters in a quiet cluster can take one second more, until another voter has the end of the log of before on its disk: beside an arbiter the answer waits for that, and without one only the first `yes` of `probe rollout`.

| Command | What it does |
|---|---|
| `RING MEMBERS` | Shows the table: one line for the cluster, then one for each node. `epoch` in the line of a node is the newest state of the table that this node has heard of, and `first_slot` is where its log begins. It changes nothing and needs no majority. A node that is not ready answers it only on a connection that signed in before. Else ask another node |
| `RING ADD 3 node-3.example:7100` | Adds a new node as a learner. It gets all data, and has no vote and no clients |
| `RING PROMOTE 3` | Gives the learner its vote |
| `RING REMOVE 2` | Takes a node out. Its id never comes back |
| `RING ADDR 1 node-1b.example:7100` | Another address for the other nodes to reach node 1 |

Read the answer:

- `OK epoch … start …`: the change is in effect. A `warning` behind it names a voter that is not heard: remove that one if it is dead. A `warning` about an arbiter: do not take the next step before `RING MEMBERS` shows for it the `epoch` that the warning names. A `warning` that the loss of a node is not covered: this change is in effect, but the ring lacks something, and the loss of one node can still lose a write or stop the cluster. Do what the next line says. Without an arbiter `OK` says only that the change is in effect on this node: before you stop a node, go on when `probe rollout` says `yes`. With two voters it never does, because both are needed.
- `NOTCOVERED`, an answer to `RING PROMOTE` beside an arbiter only: the change **is** in effect, but the loss of one node can still lose a write or stop the cluster. The answer names what is missing. `node 0 is the only one that is known to have the log below the start of the ring` ends when another voter has written that log to its disk, which takes about a second while the voters hear each other. Do not give the order again, and stop no node. Give no other change before the [ring is covered](#is-the-ring-covered), except the `RING REMOVE` of a dead node: each answer until then has the same as a `warning`, and `probe rollout` says no.
- An error with `no result`, a `CLUSTERDOWN` with `can still take effect`, or a connection that closed: the end is not known. It comes when this node has seen no start of the change 30 seconds after the decision, when it loses its quorum, and when a node that was asked to leave says nothing for 10 seconds. Nothing takes the order back. Read `RING MEMBERS` on another node. Give the order again only when the change is not there and `pending_ring` is `none`.
- Every other error: nothing has changed, and nothing will. The text says why, and no option overrides it. `valkeyraft_member_changes_refused_total` counts them: `closed` (this node is not ready or has no quorum), `pending` (another change), `id`, `address`, `arbiter`, `limit`, `unreachable` and `not_candidate` (what is at the address of `ADD`), `not_learner` (also one that is too far behind), `not_member`, `last_member`, `no_majority` (too few voters would be alive; right after another change the last word of the others can still be too far behind: repeat the command. With `can pass now` it names a dead voter whose removal [goes first](#two-masters-are-lost)), `dead_voter` (beside an arbiter, a `PROMOTE` while a master is not alive: [remove it first](#replace-a-dead-node), or bring it back), `cannot_leave`, `void` (another change came first).

An even number of voters is safe for any time, but four survive the loss of one only, like three.

### What RING MEMBERS shows

The answer is what the node that you ask knows. The first line is about the cluster, and each other line about one node. The table is the same on all nodes that are up to date. `addr`, `view`, `state` and the seven values after `view` can differ from node to node.

| Field or word | Meaning |
|---|---|
| `epoch` | Number of the table. Each change makes it larger |
| `ring`, `ring_start` | Number of the present set of voters, and the first log position where it is in effect |
| `pending_ring`, `pending_start` | The same for a change of the voters that is decided and not in effect yet. `none` without one |
| `majority`, `voters`, `owners` | How many votes a write needs, the ids that vote, and those of them that take writes. An arbiter votes and takes none |
| `next_node_id` | Lowest id that an `ADD` can still take. It is above each id that was ever added: after `ADD 9` to nodes 0, 1 and 2 it is 10, and 3 to 8 are gone |
| `id` | The `node_id` of the node of this line |
| `addr` | Where the others reach the node: the address of the table. While the table has none, a node shows what its own file says (of itself its `peer_addr`, for example `0.0.0.0:7100`), so the addresses can differ until a command names one (`RING ADD`, `RING ADDR`). `-`: no address is known |
| `kind` | `data` or `arbiter`. `-`: the present table no longer has the node |
| `state=voter` | It votes. A voter that is not heard has this word too, so look at `view` |
| `state=unjoined` | The table gives it a vote, but it says that it cannot use it yet. So it is in a first start until all voters have joined. After a `PROMOTE` it is so while the node is too far behind to know of it. If it stays, look at `probe ready` on that node |
| `state=learner` | It gets the log and the data, and has no vote and no clients. After a `PROMOTE` it stays so until `pending_start` is reached |
| `state=leaving` | It settles its open writes before its own removal. Only the node itself shows this, and the others still show `voter` |
| `state=retiring` | Its removal is decided, and the others still need its log. Do not stop it |
| `state=retired` | Each voter that is left has on its disk all that this node voted on. It can stop. The line goes away later |
| `state=retired(unsynced)` | Its part is over, but a voter is not heard or has `fsync = "never"`, so nothing proves that its disk has everything |
| `view` | 1: the node that you ask counts this one as alive. 0: it has not heard it for `suspect_ms`, or the node said that it stops |
| `cursor` | First log position that the node has not passed yet. All positions strictly below it are decided there |
| `applied` | Last position that its backend has. `-1`: none, as always on an arbiter |
| `durable` | All log positions strictly below it are on the disk of the node with `fsync=always`. With `fsync=never` they are only written, and a crash of the host can lose them |
| `fsync` | `always` or `never`, from its file |
| `lag` | For a data node: max(0, `cursor` of the node that you ask - (`applied` of this one + 1)). So it counts what is decided and not applied yet, and it can be above 0 when both have applied the same, also for the node that you ask itself. For an arbiter: the difference of the two values of `cursor`. Never below 0. `-` for a removed voter that the table no longer has (`kind=-`): nothing tells then which of the two it was |
| `epoch` of a node | Newest state of the table that this node has said it has |
| `first_slot` | Where the log of this node begins |
| `gives_way` | 1 when the node file has [`give_way = true`](configure.md#a-far-node) |
| `cursor=- … gives_way=-` | The node that you ask has no open link to this one, or no heartbeat has come on it yet. It says nothing about the log of that node |

### Is the ring covered?

Only beside an arbiter. The check needs nothing from an answer, so it also holds when the answer was lost, or came for a later change. Repeat `RING MEMBERS` until all of this is so:

- In the first line `pending_ring` is `none`.
- Each id in `voters` of the first line has a line with `state=voter` and `view=1`, and with an `epoch` at or above the one in the first line.
- Of these voters, each with `kind=data` has a `durable` at or above the `first_slot` of the arbiter. A learner does not count.
- The `durable` of the arbiter is at or above `ring_start` in the first line.

A `-` proves nothing, and with `view=0` the numbers prove nothing either: they are the last ones that the node said. A dead node never gets `view=1`. Remove it with `RING REMOVE`, and then do the check with the voters that are left.

### Add a node

1. `next_node_id` in `RING MEMBERS` is the lowest id that `RING ADD` can still take. If you take a higher id, you can never use the ids you skip. Write a node file with this `node_id`, the `cluster_name` and settings of the others, `join = true` and **no** `members`. Give it an empty `wal_dir`, an empty backend and, with `peer_tls`, a certificate for its id. **Name the members in `peer_addrs`**, for example `peer_addrs = { 0 = "node-0.example:7100", 1 = "node-1.example:7100" }`: the members call the new node without it, but the new node must call them for a base file, and without the addresses no transfer begins. [deploy/node-join.toml](../../deploy/node-join.toml) is such a file for the demo. See [Configuration](configure.md#the-members).
2. Start it. `probe ready` must say `not_added`.
3. On a ready member: `client RING ADD 3 node-3.example:7100`. The member first asks this address for a new node with this id. `cannot reach` comes after 5 seconds and also means a certificate that does not fit. `answers as` says what else is there: check the address, `node_id` and `cluster_name`. Never empty a directory because of this answer, since it can come from a member.
4. Repeat `client RING MEMBERS` until the line `id=3` has a `lag` near 0. From 8192 on the next step is refused. When the `lag` does not fall, the node can be cut off from a member: a learner that hears only one of two members gets the writes of that one at 1,280 slots a second at most, when the link takes 200 ms one way, and the log can grow faster. Repair the link or slow the writers before the next step.
5. Without `peer_tls`, make sure that no other host has taken the id: `uid` of node 3 under `peers` in `probe status` of a member must be the `uid` in `probe status` of node 3. Then `client RING PROMOTE 3`. Then `probe ready` on the new node says yes, and clients may come.

### Remove a node that runs

1. Move its clients to other nodes. Then `client RING REMOVE 2` **on node 2 itself**. It gives its open writes to the log first, so no acknowledged write is lost. What still comes to it gets `CLUSTERDOWN`. A learner takes no commands: order its removal on a ready member.
2. Read `client RING MEMBERS` on another node: `voters` no longer has 2. After an error whose end is not known, this decides, and not node 2.
3. **A voter:** repeat it until the line `id=2` says `state=retired`. While it says `retiring`, the others still need the log of node 2. `retired(unsynced)` means that a voter is not heard or runs with `fsync = "never"`, so nothing proves that its disk has everything: bring a voter that is not heard back first.

   The line goes away some time after `retired`, when this node cuts its log. If you missed it, compare the lines of all voters: each needs `fsync=always` and `durable` at or above `ring_start` in the first line. With `fsync = "never"` there is no such proof, and `safe_to_stop` in `probe status` of node 2 is none either: make a [backup](#backup) on another node before you go on.

   **A learner** has no such line. It can stop when `probe status` of it says `safe_to_stop`, or when its line is gone on a member that is up to date: `epoch` in the first line there is at least the one of the answer to `RING REMOVE`. Without that answer, ask a member that showed the line before.
4. `node_off` on node 2. Never start this directory or this id again.
5. Node 2 still holds all data and the password hashes, and its certificate stays valid. Delete its directories and its key, but not before step 3 has its proof. If somebody else can have the key: [Stolen key](#stolen-key).

**Node 2 is alive, and you cannot reach it or it has no quorum.** Another member can remove it. If that member does not hear node 2, it does not ask it. Then the `async` writes that only node 2 has are **lost** although they were acknowledged, and its open writes have an unknown end. Bring its links back first if you can. Else `client RING REMOVE 2` on another member, and go on with step 2. Its stop ends with code 3 if there is one of either. The answer `2 is not connected here, but 1 hears it` is a refusal: node 2 lives, and only a link is down. Repair that link, or give the order on node 1, which asks node 2 to leave. After a stop of node 2 the same answer can come for some seconds: repeat the command.

What node 2 shows when it hears of its removal later (`removed` in its `probe status`):

- `lost_writes` and `open_writes` are numbers: it has counted both. `null` means that it has not counted, and not that there are none: its log does not go up to the end of its ring, or it has started again since its removal.
- `safe_to_stop` can stay `false` for ever, with numbers and with `null`, because the other nodes answer it no more. Do not wait for it. In both cases step 3 decides, on another member: a voter can stop at `state=retired`.
- During its stop, `drain` in `probe status` has `open_slots` and `lost_writes`, also when `removed` has `null`. The line `event="stopped"` repeats them, but it can be missing. Do not add `lost_writes` of `drain` to the numbers of `removed`: the same write can be in both.

### Replace a dead node

Nodes 0, 1 and 2, and node 2 is gone with its disk. No step needs node 2. Beside a dead node a change takes some seconds, and writes can wait for one or two of them. Give the commands with a client that waits so long.

Do not leave a dead node in the ring for weeks, also when the others serve everything. While it is there, the others use up the rounds of a counter. A restart does not give them back, so all such times add up. With one of three data nodes dead the counter can run out after about 150 days at 1,000 log positions per second, and after about 15 days at 10,000. It can be sooner when the nodes compete for a round. Writes can stall then. No metric shows how much is left. On a data node that keeps up, `deriv(valkeyraft_applied_slot[5m])` over a steady time shows the positions per second.

1. [Add node 3](#add-a-node), but stop before the `PROMOTE`.
2. When its `lag` is near 0: `client RING REMOVE 2` on node 0. Right after the end of node 2 it can say `but 1 hears it`: repeat it after some seconds. When it goes on, node 2 is not dead. Until step 3 is done, nodes 0 and 1 are both needed: stop neither.
3. `client RING PROMOTE 3` on node 0. Right after step 2 it can say `slots behind`: repeat it when the `lag` is near 0 again. `voters` in `RING MEMBERS` must be `0,1,3`.

Beside an arbiter do not take the ids from here, because 2 can be the arbiter there. Its steps are in [A master is lost](#a-master-is-lost), [The arbiter is lost](#the-arbiter-is-lost) and [Two masters are lost](#two-masters-are-lost). The `REMOVE` must come before the `PROMOTE`, also when the new node is an arbiter. Else the `PROMOTE` is refused, and the answer names the dead node. A refused `REMOVE` with `RING REMOVE 4 can pass now` names the one of two dead masters that goes first. Without an arbiter the `PROMOTE` before the `REMOVE` works too, and answers with a warning: until the `REMOVE` the dead node counts as a voter, and no second one may fail.

### New addresses

- **One node.** An entry in `peer_addrs` goes before the address of the table, and `RING MEMBERS` does not show that. So look into the files of all nodes first:
  1. `client RING ADDR 1 node-1b.example:7100` on a member.
  2. In each file whose `peer_addrs` has an entry for node 1, take it out, or write the new address if this node needs its own one. Restart nothing yet.
  3. Stop node 1 and start it at the new address. If it was down for long and finds nobody, name one member in `seeds` in its file.
  4. When it is ready, restart the nodes of step 2 [as after any change of a file](configure.md#change-a-setting), one after another.
  5. On each node, `probe status` must show `link_up: true` for each peer. Only then change the next address.
- **All nodes.** Stop them all. Write the new addresses of the other nodes to `peer_addrs` in every file, and start them. Then `RING ADDR` for each id. Take the entries out of `peer_addrs` at a later restart.
- **The start says** "the table of members has an address of node … that is not on loopback" and ends with code 1: another node accepted this address without `peer_tls`, and this one does not. Configure `peer_tls`, or do what the text says.

**A node that was down while members were replaced.** Start it with its old file and its latest directory. The present members call it, and it takes the new table from them.

### Lost log, one node

First make sure that the log is really lost, and not only its volume not mounted: [Lost log](#lost-log). If the remaining voters have no majority, as in a pair, go to [Lost logs, a majority](#lost-logs-a-majority). Otherwise leave this node stopped with `node_off`, keep whatever is left of its directory, and [replace it](#replace-a-dead-node) by a node with a new id. Do not stop or restart any other node before that is done, because each one can be needed.

An empty directory under the same id does **not** bring the node back: it shows `lost_log`. If the disk itself can still be read without errors, the **original** directory may move to another disk, with the checks of [Full disk](#full-disk), as long as no process has run on a copy of it.

### Lost logs, fewer than a majority

Do for each lost node what [Lost log, one node](#lost-log-one-node) says, one node after another. This is for losses that leave a majority. Two of four do not: [Lost logs, a majority](#lost-logs-a-majority).

## Beside an arbiter

These entries are for two data nodes, the masters, and an arbiter. In the commands 0 and 1 are the masters, and 2 is the arbiter. After a node was replaced, the ids are others: `client RING MEMBERS` shows the `kind` of each id, so put yours in each command and list. The arbiter votes and keeps the newest part of the log. It has no dataset, so nothing can be recovered or restored from it.

**Never,** while one of the three is down or not ready:

- Never restart a master that runs. It can be the only one that knows what the disk of the lost one held, and it forgets that with a restart.
- Never stop the arbiter because it "has no data". While a master is away, each write needs its vote.
- Never start a node with an empty directory under its old id, and never empty a directory. A new node gets a new id.
- Never remove a node only because you cannot reach it. First look whether another node hears it.

| What you see first | Go to |
|---|---|
| `ValkeyRaftArbiterWaits`, or `probe ready` on the arbiter says `log_cut` | [The arbiter waits](#the-arbiter-waits) |
| `ValkeyRaftArbiterOldEpoch` | [The arbiter lacks a change](#the-arbiter-lacks-a-change) |
| `catching_up` on a master that does not end, and its clients get `LOADING` | [The arbiter waits](#the-arbiter-waits) |
| `ValkeyRaftArbiterLogFills`, `ValkeyRaftWritesHeld`, or clients get `-CLUSTERDOWN the arbiter log is full` | [The log of the arbiter fills](#the-log-of-the-arbiter-fills) |
| `ValkeyRaftApart` | [Two nodes do not hear each other](#two-nodes-do-not-hear-each-other) |
| `ValkeyRaftDown` or `ValkeyRaftNoMargin`, and `probe live` of a master gives no answer | [A master is lost](#a-master-is-lost) |
| The same for the arbiter | [The arbiter is lost](#the-arbiter-is-lost) |
| `ValkeyRaftNoQuorum`, or `probe ready` says `no_quorum` on a master | [Quorum lost](#quorum-lost). When the logs of a master and of the arbiter are gone for good, and one master is left: [Lost logs, a majority](#lost-logs-a-majority). When two masters are lost: [Two masters are lost](#two-masters-are-lost) |
| `RING REMOVE` says `no majority: … voters would be alive` | [Two masters are lost](#two-masters-are-lost) |
| `RING PROMOTE` says `beside an arbiter each other master must be alive` | [A master is lost](#a-master-is-lost), step 1 or 2 |

### The arbiter waits

The arbiter needs a part of the log that no other node has any more. With all masters there it gets over that within seconds. So a master is lost.

1. Restart nothing.
2. Ask the master that is left: `probe ready`.

   - `ready`: clients are served. [An arbiter waits while a master is lost](#an-arbiter-waits-while-a-master-is-lost).
   - `catching_up`: nobody is served. [An arbiter missed a change](#an-arbiter-missed-a-change).
   - No master is lost, and the arbiter waits all the same: look for `link_up: false` on the arbiter and on each master, and repair that link: [Two nodes do not hear each other](#two-nodes-do-not-hear-each-other).

### The arbiter lacks a change

**Sign.** `ValkeyRaftArbiterOldEpoch`. A master hears the arbiter, and for more than a minute `epoch` in the line of the arbiter in `RING MEMBERS` has been below the `epoch` in the first line. `quorum_arbiter_lag_epochs` in `probe status` of the master says how many changes it lacks. A refused `RING REMOVE` can end with `arbiter 2 does not know the present ring`.

**What it means.** The arbiter gets a change with the log, in most cases within a second. When the voters changed, it has no vote among the new ones before that, so the loss of one master can stop the cluster. With a master lost and its log cut, it can become [An arbiter missed a change](#an-arbiter-missed-a-change).

1. Stop and restart no node, and give no other change. A master that you removed counts too: its log can still show the arbiter the change.
2. Ask the arbiter with `probe status`. When `arbiter.behind_base_s` is a number: [The arbiter waits](#the-arbiter-waits).
3. Look at `link_up` and `refused` for each master there. With `false` or a refusal: [Two nodes do not hear each other](#two-nodes-do-not-hear-each-other), steps 2 and 3.
4. When `quorum_arbiter_lag_slots` on the master falls, wait. When it stays or grows, the link is too slow or the arbiter stands still: [Behind](#behind), step 3, and [Slow node](#slow-node).

**How to check the end.** Do the check of [Is the ring covered](#is-the-ring-covered).

### An arbiter missed a change

Only beside an arbiter. The voters changed while the arbiter was down. Then a master was lost, and the master that is left has started again.

**Sign.** No client is served, and it does not get better by itself. `RING MEMBERS` cannot show it, because the master answers `LOADING`. Look at both nodes:

| Where | What you see |
|---|---|
| `probe status` on the arbiter | `reason` is `no_quorum`, and `arbiter.behind_base_s` is a number that grows. In `/metrics`: `valkeyraft_arbiter_behind_base` is 1. With `log_cut` in place of `no_quorum`, and the same `epoch` in the next row, it is [the state below](#an-arbiter-waits-while-a-master-is-lost) |
| The logs of the two nodes | The last line with `event="members"`: `epoch` is lower on the arbiter than on the master. This is the proof |
| `probe status` on the master | `reason` is `catching_up`, `first_open_slot` stands still below `target`, and `quorum_arbiter_lag_slots` does not fall. `quorum.held` can be `true`: it counts the nodes that are heard, also an arbiter that cannot vote here |
| A client on the master | `LOADING`, also for `RING MEMBERS`, `RING INFO` and each change of the members |

**When you cannot reach the arbiter,** ask the master with `probe status`, and look in `peers` at the entry with the id of the arbiter:

- `link_up` is `true`: the master hears it. Its `first_open_slot` is below `base_files.log_first_slot` of the master, and its `first_open_slot_moved_s` grows. Then the arbiter needs a part of the log that the master has cut off. When the master also stays `catching_up` as in the table above, do these steps. A master that serves its clients has the vote of the arbiter, and then it is [the state below](#an-arbiter-waits-while-a-master-is-lost).
- `link_up` is `false`: the master does not hear it either. Its reason word is `no_quorum`, and `RING MEMBERS` gets `CLUSTERDOWN`. Then nobody can tell whether the arbiter missed a change: its `first_open_slot` is the last one that the master heard, or `null` when the master has started again since. This is [Quorum lost](#quorum-lost) with two nodes away. Do not restart the master. Bring back the arbiter and the lost master, each with its own log.

**What it means.** The arbiter gives no vote among voters that it does not know, and the part of the log with the change is cut off. It can pass over that part only when a node knows how far the disk of the lost master was. The master that is left lost this knowledge when it started again. `LOADING` means here that this master has its data, but the last positions of its log need a majority. The lost master can hold a write that no other node has, so nobody goes on without it.

1. Leave both nodes running and wait. **Do not start the master again**: a restart brings nothing back. Empty no directory. No change of the members is possible now, also no `RING REMOVE` of the lost master.
2. **Bring the lost master back with its own log** and its old file: [Node down](#node-down). The arbiter then gets over the gap by itself.
3. Repeat `probe ready` on all three nodes until each one prints `ready`. On the arbiter `arbiter.behind_base_s` is then `null`. The master that came back can be ready first, while the other one still says `LOADING`: wait, and do not start it again. Then do the check of [Is the ring covered](#is-the-ring-covered) on a master that is ready.

**The log of the lost master is gone for good.** Then only the master that is left can go on, alone, and the owner of the data decides. Follow [Lost logs, a majority](#lost-logs-a-majority) with two differences:

- Count the arbiter as lost, although its directory exists. Its log does not have the change, so it completes no majority. Never recover from it.
- After its step 2, take a copy of the newest base file of the master to the host of the arbiter, and run `wal_verify FILE` there. Exit code 0 and `wal_writes: 0`: the arbiter holds no write from that file on. Exit code 1 and `wal_writes: … first … last …`: compare `last` with `cursor` in `wal_info` of the stopped master. When `last` is at or above it, the arbiter can hold a write that the master does not have, so tell the owner. Do not skip this check: a test in another state, where the last master and the arbiter were killed together under load, did find such a write. Without the check the master that goes on alone would drop a write that a client can have an answer for, and no log would show that later. The `cursor` in `wal_info` of the arbiter does not show this. Without a `wal_writes` line, or when `backup-verify` names another reason, the result is unknown. No check shows what the lost master alone had.

**How it does not come this far.** Change no voters while the arbiter is down: start it first. After a change, read the answer, and wait when it warns about the arbiter. A master that you removed stays `state=retiring` while the arbiter is away. Do not stop it, because its log can still show the arbiter the change.

When the master that is left has **not** started again since the loss, do not restart it. It can still know enough, and then the two go on by themselves.

With more masters the same can come without a restart: a change was ordered while all were alive, and before the arbiter had it, the arbiter was away, a master was lost, and the others cut their logs. The way out is the same: the lost master with its own log.

### An arbiter waits while a master is lost

Only beside an arbiter. The voters did not change, but the arbiter was away until each master that runs had cut its log. Then a master was lost, and nobody can say what its disk held.

**Sign.** The arbiter says `log_cut` in `probe ready`, and `arbiter.behind_base_s` in its `probe status` grows. The other master shows the lost one with `link_up: false`. `ValkeyRaftArbiterWaits` fires after a minute, and `ValkeyRaftNoMargin` and `ValkeyRaftMemberMissing` tell of the lost master after 5. When no master is lost, the arbiter waits for a short time only, and there is nothing to do.

**What it means.** The arbiter knows the voters, so it votes, and the master that is left takes writes. That can go on for long, but it does not last: the arbiter can cut nothing from its log. When `arbiter.retained_bytes` reaches `arbiter.limit_bytes`, no new write is taken ([The log of the arbiter fills](#the-log-of-the-arbiter-fills)). And the loss of one more node stops the cluster.

1. **Bring the lost master back with its own log now**: [Node down](#node-down). Do not restart the other master, because it can still know something of the lost one. Change no voters before the arbiter says `ready`, except as in step 2.
2. When the log of the lost master is gone for good, go to [A master is lost](#a-master-is-lost), step 2. The `RING REMOVE` there ends the wait of the arbiter too.
3. The arbiter prints `ready` in `probe ready`, and `arbiter.behind_base_s` is `null`. Then do the check of [Is the ring covered](#is-the-ring-covered).

### The log of the arbiter fills

**Sign.** `ValkeyRaftArbiterLogFills` at half of the limit. At the limit `ValkeyRaftWritesHeld`: each write gets `-CLUSTERDOWN the arbiter log is full: no new write is taken`, and `write_hold` in `probe status` of a master is `arbiter_log_full`. Reads go on, and `probe ready` still says `ready`.

**What it means.** A master is away or far behind, and the arbiter keeps the log for it. How long that can last: [The arbiter](configure.md#the-arbiter).

**What is still safe.** All data. A write that got this answer is not in the log.

1. Which master is it? `client RING MEMBERS` on the one that answers: a voter with `view=0`, or the one with the lowest `durable`.
2. **Bring it back with its own log**: [Node down](#node-down). When it has caught up, writes are taken again without a further step.
3. If it cannot be back in time, or its log is gone for good: `client RING REMOVE` with its id on the master that lives. The cluster takes this command also while the log is full. Then the data are on one disk, and that master and the arbiter are both needed. Go on with [A master is lost](#a-master-is-lost), step 3.

A larger `arbiter_backlog_max_mb` needs a restart of the arbiter, and nobody is served until it is back. So raise it when all three are ready, and not now.

**How to check the end.** `write_hold` is `null` on each master, and `arbiter.retained_bytes` on the arbiter falls.

### A master is lost

1. Does its directory still exist? Then start it with that and with its old file: [Node down](#node-down). The other master and the arbiter serve all clients meanwhile.
2. If the log is gone for good: `client RING REMOVE 1` on master 0. **This always goes before the `PROMOTE` of a new node:** the arbiter can miss that change, and then it needs the word of each master that the cluster still counts, and a lost one never gives it, so nobody would be served. The other order is refused. From the `REMOVE` on the arbiter also keeps no log for the lost one. Right after the loss it can say `but 2 hears it`: repeat it after some seconds.
3. Give the cluster a new master. Its id is `next_node_id` in `client RING MEMBERS`, and the `ADD` raises that number, so note it now: `NEW=3` with your number. Do steps 1 to 4 of [Add a node](#add-a-node) with this id. Without `peer_tls` compare the `uid` too, as in its step 5.
4. `client RING PROMOTE $NEW` on master 0. When it says `slots behind`, repeat it when the `lag` is near 0 again. `voters` in `RING MEMBERS` must then be the master that lives, the arbiter and the new one: `0,2,3` here. Until the check of step 5 is good, also after an answer `NOTCOVERED`, the loss of master 0 can end the cluster: do not stop it or the arbiter.
5. Do the check of [Is the ring covered](#is-the-ring-covered).

What is lost: writes in mode `async` that only the lost master had.

### The arbiter is lost

No client notices it. But from now on both masters are needed: the loss of one stops the other one. So repair it now.

1. Does its directory still exist? Then start it with that and with its old file.
2. If not: `client RING REMOVE 2` on a master. It comes first, because a cluster takes no second arbiter.
3. Note `next_node_id` in `client RING MEMBERS` now, because the `ADD` raises it: `NEW=3` with your number. Start a new arbiter with this id, an empty `wal_dir`, `role = "arbiter"`, `join = true` and `peer_addrs`, as in [Add a node](#add-a-node). It has no backend and no `client_addr`. `probe ready` says `not_added`.
4. `client RING ADD $NEW arbiter-b.example:7100 ARBITER` on a master. Repeat `RING MEMBERS` until its `lag` is near 0. Without `peer_tls`, make sure that no other host has taken the id: its `uid` under `peers` in `probe status` of the master must be the `uid` in `probe status` of the new arbiter. Then `client RING PROMOTE $NEW`. All masters must be alive for it. `voters` must then be all masters and this id.
5. Do the check of [Is the ring covered](#is-the-ring-covered). After `NOTCOVERED` the change is in effect: do not repeat it, only this check.

### From two masters and an arbiter to three masters, and back

All links must be up, and all nodes ready: ask `probe rollout` before each step. Clients can go on.

**To three.** [Add the third master](#add-a-node), with its `PROMOTE`. Then `client RING REMOVE 2`, the arbiter. When its line in `RING MEMBERS` says `state=retired`, stop it with `node_off`.

**Back.** Start a new arbiter with a new id and give it its vote, as in [The arbiter is lost](#the-arbiter-is-lost), steps 3 to 5. The id of the old one never comes back. Then move the clients of the master that goes, and [remove it](#remove-a-node-that-runs) with the command on that master itself, and with its id in place of the 2 there.

In the other order, with the `REMOVE` first, there are two voters for a time, and the loss of one stops the other.

### Two nodes do not hear each other

This entry is also for clusters without an arbiter.

**Sign.** `ValkeyRaftApart`. `quorum_apart` in `probe status` names the node that this one does not hear and another one does. So it lives, and a link is down.

**What it means.** The cluster goes on. Beside an arbiter each write goes over the arbiter then and takes longer, and one more loss, also of the arbiter, stops both masters. A write in mode `full` does not wait for the node that is not heard: whoever needs the newest value there sends `RING SYNC` first.

1. Stop and remove nothing. `RING REMOVE` of the other node is refused with `is not connected here, but … hears it`.
2. Look at `refused` under `peers` in `probe status` of both nodes. If it is not `null`: [Peer refused](#peer-refused).
3. Test the way in both directions, from each host to the address of the other one: `nc -vz node-1.example 7100`. Then look at the firewall, the route and the [certificates](#certificates).
4. If one of the two places must be given up for long, give `client RING REMOVE 1` **on node 1 itself**: [Remove a node that runs](#remove-a-node-that-runs), with 1 in place of the 2 there.

**How to check the end.** `link_up` is `true` for each peer on both nodes, and `quorum_apart` is empty.

### Two masters are lost

Only with three masters or more beside an arbiter, as on the way between the two forms. When there were only two, no node that lives has the data: bring one back with its own log. When both logs are gone for good, only a [backup](#backup) has data, and [Restore](#restore) begins a new cluster from it.

**Never** restart or stop a node that lives, and never delete a log, also not that of the arbiter. **Do not use `recover-one` here**, and do not follow [Lost logs, a majority](#lost-logs-a-majority): the log of the arbiter counts, and it can hold a write that no living master has.

**First count the logs that live**, with the arbiter. It counts when it knows these voters: its `epoch` in `RING MEMBERS` is at or above the one in the first line. When `RING MEMBERS` gives no answer, compare `epoch` in the last line with `event="members"` in the logs of the arbiter and of a master.

| Masters before the loss | Logs that live | What you see |
|---|---|---|
| Three | Two of four, no majority | `no_quorum`. Nobody is served, and no `RING REMOVE` is possible |
| Four | Three of five, a majority | Clients are served. While the arbiter waits, a `RING REMOVE` can be refused with `no majority: … voters would be alive` |
| Four, and the arbiter does not know the voters | Two of five, no majority | As with three |
| Five | Four of six, a majority | Clients are served. Each `RING REMOVE` is taken, because the three masters are then enough without the arbiter: give both |

**What a refusal means.** It is right, and changes nothing. The voters after the removal would still name the other lost master, the arbiter could not get over its gap, and the cluster would stop at once. The arbiter counts for a removal only when the nodes that live know how far the disk of each other master was. They can know it of one lost master and not of the other one: then the removal of the unknown one goes first. Writes go on until [the log of the arbiter is full](#the-log-of-the-arbiter-fills).

1. **Bring back one of the two with its own log**: [Node down](#node-down). One is enough.
2. Then `client RING REMOVE` with the id of the one that is still lost. An arbiter that waited gets over its gap, and `probe ready` on it says `ready`. Here the path ends.
3. Both logs are gone for good, and a majority lives: take the lost ones in turn. Do not put it off, because each cut of the logs of the masters can make a known disk an unknown one.

   - Give `client RING REMOVE` for one of them. When the refusal says `RING REMOVE 4 can pass now`, give that one, with the id that it names. When it names none, try the other lost one, and then both on each other master that lives: the masters can know different things. No drill has walked these two removals with both logs gone.
   - After the first one that took effect, read `voters` in `RING MEMBERS` and give `RING REMOVE` for the other lost one, **also while the arbiter still waits**. Do not wait for its `ready`, which may never come before that. The two masters that live are then a majority of three without it.
   - Do the check of [Is the ring covered](#is-the-ring-covered). Here the path ends.
4. **Both are refused on each master, or no majority lives. No test has walked a way out of this state,** so do not try one:

   - Keep all logs, also that of the arbiter, and let the nodes run.
   - Stop the clients that write. Each write goes on filling the log of the arbiter.
   - Save the data: [make a backup](#backup) on a master that lives, and copy it away. Without a majority it can lack the last writes.
   - [Stop here and ask](#stop-here-and-ask).

When no client is served although a majority lives, a `RING REMOVE` that got a slot before does not help either: it counts only when all slots before it are decided, and one of them can belong to a lost master. The steps are the same.
