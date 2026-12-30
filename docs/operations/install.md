# Installation

For a cluster on real hosts. For a trial on one machine, the [quick start](../../README.md#quick-start) is enough.

**0.1.0 is the first version.** A later version can refuse the log that this one writes. Read the [limits](../../README.md#limits-of-this-version) before you put data into it that you need.

## What you need

- **Three hosts or more, an odd number**, each with its own disk and power. Three nodes survive the loss of one, five the loss of two. The tests of the project run three. With only two such hosts, take a third one for an arbiter, which runs no Valkey: [The host of an arbiter](#the-host-of-an-arbiter).
- **Linux on amd64.** The backend exists for this processor only.
- **Docker** or another container runtime, at least for Valkey.
- **A disk that keeps what it has confirmed**, and room for the log and the base files. A base file has the whole dataset and is about as large as an RDB file of it. The node makes one after 256 MiB of log, or after half the size of the last file when that is more, keeps two of them, and cuts the log below the older one. Plan for at least 3.2 times the expected size of the next file, and for a log of three times that distance, in memory too: the node keeps the log in memory as well. While a node cannot make files, its log grows with every write.
- **Memory** for the whole dataset in Valkey, on every data node.
- **A time service** on every host, such as chrony. At a difference of more than 2 seconds, nodes refuse writes.
- **A network** in which each node reaches each other node. The way between two nodes is part of each write.
- **Certificates** for the nodes: [the rules](security.md#certificates-for-the-nodes).

## The program

All nodes run the same build. Each release has an image for `linux/amd64`. It is in two registries, with the same digest: `ghcr.io/vshuraeff/valkeyraft` and `docker.io/vshuraeff/valkeyraft`. On each host:

```sh
docker pull --platform linux/amd64 ghcr.io/vshuraeff/valkeyraft:0.1.0
docker tag ghcr.io/vshuraeff/valkeyraft:0.1.0 valkeyraft:1
docker run --rm --platform linux/amd64 valkeyraft:1 --version
```

Or build the image from the source, once, and copy it to all hosts:

```sh
docker build --platform linux/amd64 -f deploy/Dockerfile --build-arg VR_COMMIT="$(git rev-parse HEAD)" -t valkeyraft:1 .
docker run --rm --platform linux/amd64 valkeyraft:1 --version
docker save -o valkeyraft-1.tar valkeyraft:1
```

On each host, `docker load -i valkeyraft-1.tar`, and then the same `--version` again.

`--version` shows the commit, the format of the log and the version of the peer protocol. Write them down.

## The backend

Each data node needs a Valkey of its own. The node looks at it at each open, and refuses another version or other settings. Use:

- the image that [deploy/compose.yaml](../../deploy/compose.yaml) names, **with its digest**;
- the settings of [deploy/valkey.conf](../../deploy/valkey.conf), all of them;
- the environment of [deploy/valkey.env](../../deploy/valkey.env). Without it, some calculations differ between processors.

Valkey saves nothing on its disk. After a restart it is empty, and the node fills it from the log. Do not switch on `save` or `appendonly`, and do not set `maxmemory`.

## Prepare a host

As root on each host. The user with the number 10001 is the one of the image. Node and Valkey both run as this user.

If `/var/lib/valkeyraft` is a volume of its own, as it should be, mount it first, and make the mount permanent. For example in `/etc/fstab`:

```
UUID=1111-2222  /var/lib/valkeyraft  ext4  defaults  0  2
```

**The service must not start without this mount.** A node that finds an empty directory begins a new log. The other nodes then refuse it, and it serves nothing: [Lost log](runbook.md#lost-log).

```sh
mkdir -p /var/lib/valkeyraft
mount /var/lib/valkeyraft && findmnt /var/lib/valkeyraft     # only with a volume of its own. it must show the volume, or stop here
useradd --system --uid 10001 --no-create-home valkeyraft
install -d -m 0700 -o 10001 -g 10001 /var/lib/valkeyraft
install -d -m 0755 /etc/valkeyraft
install -d -m 0700 /var/backups/valkeyraft
printf 'd %s 0700 10001 10001 -\n' /run/valkeyraft /run/valkeyraft-control > /etc/tmpfiles.d/valkeyraft.conf
systemd-tmpfiles --create /etc/tmpfiles.d/valkeyraft.conf
```

Copy `deploy/valkey.conf` and `deploy/valkey.env` to `/etc/valkeyraft/`.

## The node file

`/etc/valkeyraft/node.toml` for node 0. The other files differ in `node_id` and in the names of the certificate and the key.

```toml
cluster_name = "shop"
node_id = 0
client_addr = "0.0.0.0:7000"
peer_addr = "0.0.0.0:7100"
admin_addr = "127.0.0.1:7200"
backend_addr = "unix:/run/valkeyraft/valkey.sock"
wal_dir = "/var/lib/valkeyraft/wal"
control_socket = "/run/valkeyraft-control/control.sock"
password_file = "/etc/valkeyraft/password"
peer_tls = {cert = "/etc/valkeyraft/node-0.pem", key = "/etc/valkeyraft/node-0.key", ca = "/etc/valkeyraft/ca.pem"}

[[members]]
id = 0
addr = "node-0.example:7100"

[[members]]
id = 1
addr = "node-1.example:7100"

[[members]]
id = 2
addr = "node-2.example:7100"
```

[Configuration](configure.md) has every key. In this file, clients connect without encryption: add [TLS for clients](security.md#tls-for-clients), or keep port 7000 in a private network. If Prometheus runs on another host, `admin_addr` needs an address that it can reach.

Create `/etc/valkeyraft/password` with the [same initial password](security.md#users-and-passwords) on every node. Protect it from other users as you create it. Install the certificate, private key and CA file for this node. Set the owner and permissions, then check the node file.

```sh
chown 10001:10001 /etc/valkeyraft/password /etc/valkeyraft/node-0.key
chmod 0600 /etc/valkeyraft/password /etc/valkeyraft/node-0.key
docker run --rm --network none -v /etc/valkeyraft:/etc/valkeyraft:ro valkeyraft:1 check-config --config /etc/valkeyraft/node.toml
```

## The services

Two services for systemd, as an example. With another supervisor keep the same points, which are listed below.

We checked the unit files with `systemd-analyze verify`. We did not start the services on a live host.

`/etc/systemd/system/valkeyraft-backend.service`:

```ini
[Unit]
Description=Valkey of the ValkeyRaft node
Requires=docker.service
After=docker.service

[Service]
ExecStartPre=-/usr/bin/docker rm -f -v valkeyraft-backend
ExecStart=/usr/bin/docker run --name valkeyraft-backend --user 10001:10001 --network host \
  --env-file /etc/valkeyraft/valkey.env \
  -v /etc/valkeyraft/valkey.conf:/etc/valkey/valkey.conf:ro \
  -v /run/valkeyraft:/run/valkeyraft \
  valkey/valkey:9.2.2@sha256:1789cb9924bde095461d6d1f4543deefa5929aaff7808a86f4b8f0f275a60b91 \
  valkey-server /etc/valkey/valkey.conf
ExecStop=/usr/bin/docker stop valkeyraft-backend
Restart=always

[Install]
WantedBy=multi-user.target
```

`/etc/systemd/system/valkeyraft.service`:

```ini
[Unit]
Description=ValkeyRaft node
Requires=docker.service
After=docker.service valkeyraft-backend.service network-online.target
Wants=valkeyraft-backend.service network-online.target
RequiresMountsFor=/var/lib/valkeyraft

[Service]
# only with a volume of its own. it stops the start when nothing is mounted there
ExecStartPre=/usr/bin/mountpoint -q /var/lib/valkeyraft
ExecStartPre=-/usr/bin/docker rm valkeyraft
ExecStart=/usr/bin/docker run --name valkeyraft --init --network host \
  --ulimit nofile=65536:65536 \
  -v /etc/valkeyraft:/etc/valkeyraft:ro \
  -v /run/valkeyraft:/run/valkeyraft \
  -v /run/valkeyraft-control:/run/valkeyraft-control \
  -v /var/lib/valkeyraft:/var/lib/valkeyraft \
  valkeyraft:1
ExecStop=/usr/bin/docker stop --time 60 valkeyraft
TimeoutStopSec=70
Restart=on-failure
RestartSec=2
RestartPreventExitStatus=2

[Install]
WantedBy=multi-user.target
```

The points that matter:

- **Both have a supervisor.** The node ends when its Valkey is away for about 10 seconds, and has to be started again.
- **A stop gets enough time.** Longer than `drain_delay_ms` and `drain_timeout_ms` together, which is 8 seconds without a setting. `docker stop --time` must be longer than that sum, and `TimeoutStopSec` longer than `--time`. If you raise only `TimeoutStopSec`, Docker still kills the node after 60 seconds. A node that is killed earlier can lose acknowledged `async` writes.
- **The start depends on the mount** of `wal_dir`. `RequiresMountsFor` waits for a mount that systemd knows, from `/etc/fstab` or from a mount unit. Without one it is content with the root file system, and says nothing. The line with `mountpoint` is the check. Without a volume of its own, remove that line: then nothing here notices a wrong directory.
- **One process for each id.** The start of a second one with the same directory fails, because the first one holds the lock. With another directory it does not fail.
- **A new container of Valkey begins empty.** `docker rm -v` removes what a save by hand has left. If the runbook tells you to keep a backend, do not restart this service.
- **A program outside of the image** needs `MALLOC_MMAP_THRESHOLD_=131072` in its environment, and the command is `valkeyraft --config /etc/valkeyraft/node.toml`.

The commands of this guide are short names, such as `probe` or `backend`. Paste the first block of [The commands of this page](runbook.md#the-commands-of-this-page) into the shell. It fits the two services above, and there is no second list of them here, so that both pages always mean the same.

## The host of an arbiter

Only for two data nodes and an arbiter. [The arbiter](configure.md#the-arbiter) says what this form gives and how large the host must be. [Prepare the host](#prepare-a-host) as the others, but copy no `valkey.conf` and no `valkey.env`.

In the files of all three nodes the entry of the arbiter in `members` has `role = "arbiter"`. Its own `/etc/valkeyraft/node.toml` has no clients, no backend and no password, and a key for one of them is refused:

```toml
cluster_name = "shop"
node_id = 2
role = "arbiter"
peer_addr = "0.0.0.0:7100"
admin_addr = "127.0.0.1:7200"
wal_dir = "/var/lib/valkeyraft/wal"
peer_tls = {cert = "/etc/valkeyraft/node-2.pem", key = "/etc/valkeyraft/node-2.key", ca = "/etc/valkeyraft/ca.pem"}

[[members]]
id = 0
addr = "node-0.example:7100"

[[members]]
id = 1
addr = "node-1.example:7100"

[[members]]
id = 2
addr = "node-2.example:7100"
role = "arbiter"
```

Set the owner and mode of the key, and check the file, as [above](#the-node-file). There is no password file.

Install `valkeyraft.service` as it is, and do not install `valkeyraft-backend.service`. The first one names the second one only in `After` and `Wants`, and systemd passes over a service there that does not exist. Do not make a `Requires` of it: then the arbiter would not start. For [the first start](#the-first-start) the command is:

```sh
systemctl daemon-reload
systemctl enable --now valkeyraft
probe ready
```

Of the short names, `backend`, `backend_new`, `save_tool` and `client` need the container of Valkey, so they do not work here. Give the commands for the cluster on a master.

## The first start

**All nodes must be up** for the first start of a cluster, the arbiter too. After that a majority is enough.

```sh
systemctl daemon-reload
systemctl enable --now valkeyraft-backend valkeyraft
probe ready          # a short name, see above
```

Until the last node is there, the answer is `joining`, and `detail` in `probe status` names the nodes that are missing. If it is `peer_refused`, two files differ in most cases: [Peer refused](runbook.md#peer-refused). If `detail` says "the first start is bound to uid …", the directory of this node is not the one of before: [First start again](runbook.md#first-start-again).

If a node loses its directory before the cluster was ever ready, do not try again by yourself: [First start again](runbook.md#first-start-again).

## Check the cluster

On each node:

```sh
probe ready
probe rollout
```

Expect `ready` from the first command and `yes` from the second. Then write on node 0 and read on node 1. `client` asks for the password of `default`.

```sh
client SET install:check 1     # on the host of node 0
client                         # on the host of node 1
# in the prompt of node 1: RING SYNC, then GET install:check, then DEL install:check
```

## Before real data come in

- [ ] [Monitoring](monitoring.md) is there, and a test alert reaches a person.
- [ ] You have stopped and started each node once, with `probe rollout` before and after.
- [ ] The host was restarted once, and both services came back with the right volume. With the volume unmounted, `valkeyraft.service` does not start.
- [ ] The users have their passwords, and one administrator can sign in: [Security](security.md#users-and-passwords).
- [ ] You know how long a restart takes with your log, and how fast the log grows.
- [ ] The people on call have read the [three rules](runbook.md#three-rules).
