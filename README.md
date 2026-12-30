<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/logo-dark.svg">
  <img src="assets/logo.svg" alt="ValkeyRaft" width="440">
</picture>

# ValkeyRaft

[![CI](https://github.com/vshuraeff/valkeyraft/actions/workflows/ci.yaml/badge.svg?branch=master)](https://github.com/vshuraeff/valkeyraft/actions/workflows/ci.yaml?query=branch%3Amaster)
[![Licence: MIT](https://img.shields.io/badge/licence-MIT-blue.svg)](LICENSE)

[Русский](README.ru.md)

ValkeyRaft is a replicated server that speaks the Redis protocol (RESP2 and RESP3). Every data node of a cluster takes reads and writes from clients. No node forwards a write to a leader. Each data node keeps all the data in its own local [Valkey](https://github.com/valkey-io/valkey) 9.2.2 process, which is called the backend.

**Status.** 0.1.0 is the first version. Do not use it for data that you cannot lose. A later version can refuse the files that this one writes. [Limits of this version](#limits-of-this-version) says what is missing.

## How it works

- Each write gets one position in a single order for the whole cluster. Every data node applies the writes to its own backend in that order.
- The client gets the reply that the backend of its node gave to the write at that position. [Principle P2](docs/decisions.md#1-settled-principles) lists the exceptions.
- A data node answers a read outside of a transaction from its own backend, without a question to another node.

## Why the name

The name does not describe the protocol. In Raft one leader takes all writes. ValkeyRaft does not use Raft for writes, because every data node must take them. The positions are divided among the data nodes in advance, and a Paxos instance decides each position. The design is close to Mencius. The [decision record](docs/adr/0001-ordering-protocol.md) (in Russian) compares the protocols.

## What it guarantees

The guarantees hold under these conditions:

- `fsync = "always"`, which is the default, and a disk that keeps what it has confirmed;
- nodes that stop or lose their connection, but do not lie;
- clocks that differ by at most `max_skew_ms` (2000 by default);
- a backend that only its own node can reach.

A client selects the mode of its connection with `RING MODE quorum|full|async`. The node file sets the default.

| Mode | When the client gets the reply | What an acknowledged write survives |
|---|---|---|
| `quorum` (default) | A majority has the write on disk, and the node of the client has applied it | The crash of any one node, and restarts |
| `full` | As `quorum`, and each data node that is in the view of this node has applied the write | The same |
| `async` | For a command whose reply is always `OK`, such as a plain `SET`: the node has the write in its own log. For every other command: as `quorum` | Nothing is promised for the early `OK`. A node that restarts within `suspect_ms` (500 by default) normally sends the write again. The write can still be lost, for example when the other nodes settled its position before the restart, or when the node lost its log |

Also:

- All data nodes apply the same writes in the same order. There are no conflicts to merge.
- A node that was ready and then hears from no majority for `lease_ms` (1500 by default) refuses new writes and reads with `-CLUSTERDOWN`. When other nodes said that they stop, it does not wait for `lease_ms`. A node that hears a majority but has fallen far behind it refuses them with `-CLUSTERDOWN this node is … slots behind the cluster`. A node that has not been ready since its start, or whose backend is away, refuses them with `-LOADING`.
- After `RING SYNC` has answered `OK`, a read on that node sees every write that any node acknowledged in `quorum` or `full` before the `RING SYNC` began.
- Expired keys are deleted by the time in the log, on every data node at the same position. A backend does not delete them by itself, but a read hides a key when the clock of its host is past the deadline.
- `SIGTERM` starts a planned stop. When the node then ends with exit code 0, no write that it acknowledged since its start is lost, not even in `async`. Code 3 says that an `async` write can be lost, for example because the stop ran out of time, the node was removed before the write had a place in the log, or the node went on from a base file and does not know the end of the write.

## What it does not guarantee

- **Fresh reads.** A read can miss a write that another node has acknowledged. Use `RING SYNC` first when that matters. A node that has just lost the majority can still answer reads until `lease_ms` is over.
- **A known result after an error.** After `-CLUSTERDOWN` or a broken connection, a write that was sent can still be applied. Treat its result as unknown.
- **Exact expiry.** A key can expire too early or too late by the difference between the clocks of the nodes. A read and a write can judge a deadline that has just passed in different ways.
- **All messages of a channel.** A subscriber whose connection ends misses the messages until it subscribes again.
- **Protection from a hostile node.** [SECURITY.md](SECURITY.md) says who trusts whom.
- **Anything with `fsync = "never"`.** Acknowledged writes can then be lost in every mode.

## Two masters and an arbiter

Two data nodes, the masters, are not enough for a cluster that goes on after a failure: each decision needs both. A third small process, the arbiter, gives the third vote. It keeps the newest part of the log. It has no Valkey, no clients and no copy of the data.

**What it gives.** The loss of one of the three, or of one link between them, stops neither the reads nor the writes of the masters that are left. No write that was acknowledged in `quorum` or `full` is lost by it. For this, put the arbiter at a third place, on a machine and a network of its own. Clients of a master that is lost have to connect to the other one, and writes pause once, as after each failure.

**What it does not give:**

- **Work after the loss of two of the three.** A master that is left answers `-CLUSTERDOWN`, and goes on when one of the others is back with its own log. The arbiter answers no clients. When both logs are gone for good, an operator can [go on from the master that is left](docs/operations/runbook.md#lost-logs-a-majority) and can lose acknowledged writes by that. When both masters are gone, only a backup has data. The arbiter can restore nothing.
- **A master that goes on alone by itself.** It cannot tell a lost partner from a cut link, and two halves that both go on would make two histories.
- **Endless time with one master.** Meanwhile the log of the arbiter grows. When it is full, the other master takes no new writes and still answers reads, until the lost one is back or an operator removes it. [Choose the size](docs/operations/configure.md#the-host-of-the-arbiter) before you need it.
- **A sign to clients that the arbiter is lost.** Nothing changes for them, but from then on both masters are needed. [Monitoring](docs/operations/monitoring.md) must tell you.
- **More from `full` while the link between the masters is cut.** It then gives what `quorum` gives. Use `RING SYNC` on the master that you read.

[The arbiter](docs/operations/configure.md#the-arbiter) has its settings, and [Beside an arbiter](docs/operations/runbook.md#beside-an-arbiter) says what to do when one of the three fails. To try it on one machine, use [deploy/compose.dual.yaml](deploy/compose.dual.yaml) in the commands of the [quick start](#quick-start). The masters listen on `127.0.0.1:7020` and `7021`.

## Limits of this version

- **Members change one at a time.** Begin with three nodes or a larger odd number, at most 63, or with [two data nodes and an arbiter](#two-masters-and-an-arbiter). Later `RING ADD`, `RING PROMOTE` and `RING REMOVE` change the members while the cluster serves: [the steps](docs/operations/runbook.md#change-the-members). An id is never used twice.
- **A new cluster starts only when all its nodes are up.**
- **A node that lost its log does not come back.** With an empty `wal_dir` it serves nothing and leaves its backend alone, and it reports `lost_log` once a node that knows its old log answers it. The other nodes go on as long as they are a majority. It works again only with its own last directory. Never put back an older copy: the other nodes cannot always tell that it is one, and an old copy that goes on can cost acknowledged writes. When they can, the node reports `rolled_back` and stays stopped, also after a restart. [A node with a new id](docs/operations/runbook.md#replace-a-dead-node) takes its place.
- **A data node that was down for long gets all data again.** Each data node keeps two files with all its data and cuts its log below the older one. This happens after 262,144 log positions or 256 MiB of log above the newest file, and later with large data. A node that needs an earlier part of the log gets such a file from another node and answers `LOADING` until it has loaded it. If a node loses its base files but still has its log, it can fetch a base file from a peer and keep its log.
- **A data node can need a person when its log loses its end while its Valkey keeps running.** A failure of the log's disk right after a write can do this, also when both run on one machine. A loss of power can do it when Valkey runs on another machine. The backend can then have the last writes while the log of the node does not. Under load these can be hundreds. When the node comes back, the others can have cut their logs above these writes. If then no base file confirms the last write in the backend, the node keeps the backend, serves no client and waits until the owner of the data decides: [Backend kept](docs/operations/runbook.md#backend-kept). A majority of the other nodes still serves, but writes in the mode `full` wait while this node is in the view. A stop or a kill of the node process alone does not cause this. When Valkey stopped too and starts empty, the node builds its data again.
- **A restore starts a new cluster.** `RING BACKUP <label>` writes one file for the cluster. Check it with `valkeyraft backup-verify`. Stop every old node before using `valkeyraft restore` on each selected voter. Writes after the backup are lost. See [Backup](docs/operations/runbook.md#backup) and [Restore](docs/operations/runbook.md#restore).
- **The slowest live node sets the speed of all writes.** When a node fails, writes stop until the others suspect it (`suspect_ms`, 500 by default) and have settled its open positions. After a planned stop they normally do not wait for `suspect_ms`. Without a majority writes stop until enough nodes are back. An arbiter does not slow down the writes while both masters run and the direct link between them works. A far node that rarely writes can [give way](docs/operations/configure.md#a-far-node), so that the others do not wait for it.
- **TLS for clients is off unless you set it.** The listener at `client_addr` speaks in clear text, passwords included. The listener of `[client_tls]` speaks TLS 1.2 and 1.3.
- **Only one backend is supported:** Valkey 9.2.2 for `linux/amd64`, with the settings in [deploy/valkey.conf](deploy/valkey.conf) and the variable in [deploy/valkey.env](deploy/valkey.env). Use the image that [deploy/compose.yaml](deploy/compose.yaml) names by its digest. Calculations were checked for that image only, and a node cannot notice every other one. On another processor Docker has to emulate `amd64`.
- **Every data node holds all the data.** There is no sharding and no eviction.
- **Some commands are refused.** Among them are consumer groups of streams, `FUNCTION` and `FCALL`, deadlines of hash fields, `CONFIG SET` and the cluster protocol. A command that the node does not know is refused too. The [command lists](docs/ARCHITECTURE.md#14-списки-команд) (in Russian) are complete.
- **Some commands have limits that Valkey does not have.** A request takes at most 16 MiB, and a transaction at most 4096 commands. `SELECT` is refused inside `MULTI`. `EXEC` after `WATCH` can also abort when a command named the key and did not change it. [Lua scripts](docs/scripts.md) can use only the keys that they declare, and they have a budget.
- **Lua scripts are for users whom you trust.** Their limits of time and memory, and the check of the rights of the user who runs one, have tests, but no independent review yet. Until then, give scripts only to users whom you trust. A node runs a script only for a user with every right (`+@all`, `~*`, `&*` and all databases) and without roles and selectors. So give each program a user with only the rights that it needs, as in [Users and passwords](docs/operations/security.md#users-and-passwords). The ACL rule `-@scripting` takes `EVAL`, `EVALSHA`, their `_RO` forms and `SCRIPT` from a user with every right. See also [SECURITY.md](SECURITY.md#clients).

## Quick start

You need Git, and Docker with Compose. Get the source first:

```sh
git clone https://github.com/vshuraeff/valkeyraft.git valkeyraft
cd valkeyraft
```

The demo starts three nodes, each with its own backend.

```sh
docker compose -f deploy/compose.yaml up --build --wait
```

The first call builds the node from source, which takes some minutes. The command returns when all nodes are ready. The nodes listen on `127.0.0.1:7000`, `7001` and `7002`. Use any client for Redis or Valkey:

```sh
valkey-cli -p 7001 SET k v
valkey-cli -p 7001 GET k
# another node: wait until it has applied what was acknowledged before
valkey-cli -p 7002 RING SYNC
valkey-cli -p 7002 GET k
# the state of a node
valkey-cli -p 7002 RING INFO
```

Without a client on the host, use the one in the container of a backend:

```sh
docker compose -f deploy/compose.yaml exec valkey-1 valkey-cli -h valkeyraft-1 -p 7000 GET k
```

A node does not take commands at all times. What a client can get then:

- `-LOADING`: the node does not take the command now, for example because it starts, its backend is away, or it is about to end. Nothing of the command was run. Send it again later, or to another node.
- `-CLUSTERDOWN`: the node has no contact with a majority, or it does not know the result of the write. The write can still be applied. Look at the data before you send it again.
- `-CLUSTERDOWN the arbiter log is full: no new write is taken`: only beside an arbiter, while a master is away or far behind. This attempt is not in the log. Reads go on. Send the write again when that master has caught up or is removed.
- `-NOTCOVERED`: only for the operator who gives `RING PROMOTE` beside an arbiter. The change is in effect, so do not repeat it. But the loss of one node can still stop the cluster or lose a write: stop no node before [the ring is covered](docs/operations/runbook.md#is-the-ring-covered).
- A closed connection, for example because the node stops or has failed. In a planned stop the node takes no new connection, and a client normally gets the reply to the command in hand first. Without that reply the result is unknown. Use another node.

To stop the demo:

```sh
docker compose -f deploy/compose.yaml down      # keeps the logs of the nodes, and so the data
docker compose -f deploy/compose.yaml down -v   # deletes them
```

The demo is for one host. Its nodes speak without TLS, and clients need no password. The backends have no network port.

## Settings that decide safety

Each node has one TOML file. [deploy/node0.toml](deploy/node0.toml), [deploy/node1.toml](deploy/node1.toml) and [deploy/node2.toml](deploy/node2.toml) are the files of the demo, with a comment at each setting.

| Setting | What to do |
|---|---|
| `cluster_name` | The same name on every node, and another name for each cluster. Nodes with different names refuse each other |
| `[[members]]` | The same list on every node, with the node itself in it. The ids are different numbers from 0 to 65534. `addr` is the address at which the other nodes reach this one |
| `node_id`, `wal_dir` | One id and one directory for each node. Never start two processes with one id, and never put back an old copy of the directory of one node |
| `peer_addr`, `peer_tls` | Where the node listens for other nodes. Outside of loopback, set `peer_tls` on all nodes. To turn it on or off, stop all nodes together |
| `client_addr`, `password_file` or `password_env` | Where the node listens for clients. Outside of loopback, set a password for the user `default`, the same on every node. Changes made with `ACL SETUSER` are applied on top of it, also after a restart. At `client_addr` the password is not encrypted on its way |
| `[client_tls]` | A listener for clients with TLS: `addr`, `cert`, `key` and, when only clients with a certificate may connect, `client_ca`. Leave out `client_addr` when nobody may connect without TLS. A certificate does not sign a client in: the ACL rules still decide what it may do |
| `backend_addr` | Use a Unix socket that only the node can open, as the demo does. Whoever reaches the backend can write around the log, and no node sees it. A password does not prevent this |
| `allow_insecure` | Empty by default. A node does not start with an open listener for `"peers"` or `"clients"`, and does not use a reachable `"backend"`, unless this list names that part. The demo names `peers` and `clients` |
| `fsync` | Leave it at `"always"` |
| `admin_addr` | Health, state and metrics over HTTP, without a sign-in. Keep it on a private network |
| `debug_faults` | Leave it at `false`. It lets a client with all rights cut links between nodes and end this node |

Synchronise the clocks of the hosts. Check a file before you use it:

```sh
valkeyraft check-config --config node.toml
```

It makes the checks of a start that open nothing. The backend is checked when the node opens it.

## Running a node

The [operator guide](docs/operations/install.md) covers installation, [every setting](docs/operations/configure.md), [security](docs/operations/security.md), [monitoring](docs/operations/monitoring.md), [upgrades](docs/operations/upgrade.md), and what to do when something fails: the [runbook](docs/operations/runbook.md).

- `valkeyraft probe ready --config node.toml` asks the running node whether clients may come. `probe rollout` asks whether any one node may be stopped now. Both need `admin_addr`.
- `valkeyraft wal-info <wal_dir>` shows what the log of a node says, and whether it opens.
- `valkeyraft recover-access --config node.toml` gives the user `default` every right and the password of the node file, or another one, or none, when nobody can sign in. It needs `control_socket`, and a node that is ready and has contact with a majority.
- [ci/upgrade.sh](ci/upgrade.sh) moves the nodes to another image, one after another.
- [deploy/monitoring](deploy/monitoring) has alert rules for Prometheus and a dashboard for Grafana. Each alert names an entry of the [runbook](docs/operations/runbook.md).

Exit codes of a node:

| Code | Meaning |
|---|---|
| 0 | Stopped on request. No acknowledged write is lost |
| 1 | An error at the start or while running |
| 2 | A wrong command line or a wrong node file |
| 3 | Stopped on request, but the stop was not complete in time, or it came while the node still read its log |
| 143, 130 | A second `SIGTERM` or `SIGINT` ended it at once |

After every code but 0 and 2, an acknowledged `async` write can be lost, as in a crash.

To start one backend without Compose, for a node on the same host with `backend_addr = "127.0.0.1:6379"`, `feed_advertise = "host.docker.internal"` and `"backend"` in `allow_insecure`:

```sh
docker run -d --platform linux/amd64 --env-file deploy/valkey.env \
  -v "$PWD/deploy/valkey.conf:/etc/valkey/valkey.conf:ro" -p 127.0.0.1:6379:6379 \
  --add-host=host.docker.internal:host-gateway \
  valkey/valkey:9.2.2@sha256:1789cb9924bde095461d6d1f4543deefa5929aaff7808a86f4b8f0f275a60b91 \
  valkey-server /etc/valkey/valkey.conf --port 6379 --unixsocket "" --bind 0.0.0.0 \
  --protected-mode no --enable-debug-command yes
```

Every process on that host can then write to the backend. On Linux the node also needs `feed_listen` with the address of the Docker bridge, `"172.17.0.1:0"` unless it was changed.

## Documents

| Document | Content | Language |
|---|---|---|
| [docs/decisions.md](docs/decisions.md) | The contract of the implementation. Where another text differs, this one is right | English |
| [docs/operations](docs/operations/runbook.md) | The guide for operators: installation, settings, security, monitoring, upgrades and the runbook | English |
| [docs/scripts.md](docs/scripts.md), [docs/transaction-replies.md](docs/transaction-replies.md) | Lua scripts and their limits; replies of ordered commands | English |
| [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) | The design, the failures and the command lists | Russian |
| [docs/E2E.md](docs/E2E.md) | The demo in detail, settings, TLS between nodes, monitoring | Russian |
| [docs/TESTING.md](docs/TESTING.md) | The tests and `cargo gate` | Russian |
| [docs/PLAN.md](docs/PLAN.md), [docs/research.md](docs/research.md) | The plan of the work, and the research before it | Russian |
| [docs/adr](docs/adr/0001-ordering-protocol.md) | Why: [the order of writes](docs/adr/0001-ordering-protocol.md), [the members in the log](docs/adr/0002-membership-through-the-log.md), [far nodes](docs/adr/0003-far-nodes-give-way.md), [two masters and an arbiter](docs/adr/0004-two-masters-and-an-arbiter.md) | Russian |
| [CHANGELOG.md](CHANGELOG.md), [CONTRIBUTING.md](CONTRIBUTING.md), [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md), [SECURITY.md](SECURITY.md) | Changes, how to work on the code, how to treat each other, the trust model and private reports | English |

## Licence

ValkeyRaft is under the [MIT licence](LICENSE). Some code is ported from Valkey and Lua and stays under their licences, [LICENSE-VALKEY](licenses/LICENSE-VALKEY) and [LICENSE-LUA](licenses/LICENSE-LUA). ValkeyRaft is not affiliated with the Valkey project, see [NOTICE](NOTICE), which also names the ported code.
