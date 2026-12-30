# Configuration

Each node reads one TOML file. The files of the demo, [deploy/node0.toml](../../deploy/node0.toml) and its two neighbours, are a good start. This page has every key.

## Change a setting

A node reads its file only at the start. Check the new file first:

```sh
check_config /etc/valkeyraft/node.toml     # with Compose: deploy/node0.toml
```

This and `probe` are [short names of the runbook](runbook.md#the-commands-of-this-page). It runs on the host of the node, as the user of the node: it also reads the password file and the certificates. Exit code 0: the file is valid. It prints `warning:` lines for what is allowed but open. Exit code 2: the message names the key, and never the value. The check opens no port, no log and no backend, so it does not see a port in use, a full disk or a wrong Valkey. The start does.

Then restart one node after another, each time after `probe rollout` has said `yes`. These need a stop of **all** nodes instead, at a time that the owner of the service has agreed to:

- `peer_tls`, on or off: [the steps](runbook.md#tls-between-nodes-on-and-off);
- `password_file` and `password_env`, when the password itself changes, or when the file had none before. To change the password of a running cluster, use `ACL SETUSER` and leave the file as it is;
- `cluster_name`, the ids in `members` and `node_id` belong to the log. Do not change them at all.

A key that the program does not know is an error, so a typing mistake cannot stay unseen.

## Identity and addresses

"Required" in the column of defaults means that a file without the key is refused.

| Key | Meaning | Default | What goes wrong |
|---|---|---|---|
| `cluster_name` | The name of the cluster, the same on every node: 1 to 40 lowercase letters, digits and hyphens, no hyphen first or last | Required | With another name the nodes refuse each other (`cluster`). Two clusters with one name can mix when an address is wrong |
| `node_id` | The id of this node, one of those in `members` | Required | Two processes with one id: one of them gets no link (`duplicate_id`). **An id belongs to one `wal_dir` for ever** |
| `client_addr` | Where the node listens for clients in clear text, `host:port`. With `client_tls` it may be left out, and then nobody connects without TLS | Required | Outside of loopback the node does not start without a password or `"clients"` in `allow_insecure` |
| `peer_addr` | Where the node listens for other nodes, `host:port` | Required | Outside of loopback the node does not start without `peer_tls` or `"peers"` in `allow_insecure` |
| `backend_addr` | Its own Valkey: `unix:` and an absolute path, or `host:port` | Required | **Two nodes with one backend destroy the data of both.** A path on Linux has at most 107 bytes. A Valkey that others can reach over the network is refused without `"backend"` in `allow_insecure` |
| `wal_dir` | The directory of the log. New directories get mode 0700 and new files 0600, subject to the umask. Check [existing permissions](security.md#files) | Required | **On a volume that is not mounted, the node begins a new and empty log.** Make the service check the mount before the start: [Installation](install.md#the-services). Never share a directory, never put back a copy |
| `admin_addr` | Health, state and metrics over HTTP, `host:port` | Off | Without it there is no `probe`, no metric and no `ci/upgrade.sh`. It has no sign-in, so keep it on a private network |
| `control_socket` | An absolute path of at most 100 bytes for `valkeyraft recover-access` | Off | Without it nobody can bring back lost access until this node was restarted with it. The directory must belong to the user of the node with mode 0700, and must not be the one of the backend socket or below it |

## The members

| Key | Meaning | Default | What goes wrong |
|---|---|---|---|
| `members` | One `[[members]]` table for each node, this one too. The same list on every node: 3 to 63 nodes, or two nodes and [an arbiter](#the-arbiter). Without an arbiter take an odd number: four nodes survive no more losses than three. Two survive none, so a new cluster of two does not start, and `check-config` warns of such a list | Required, and absent with `join` | With another list the nodes refuse each other (`members`) |
| `members.id` | 0 to 65534, gaps are allowed | Required | The same id twice is refused |
| `members.addr` | `host:port` where the other nodes reach this one, at most 255 bytes | Required | An address that leads to another node gives `wrong_target` |
| `members.role` | `"member"` or `"arbiter"`. At most one arbiter, as the third node beside two members: [The arbiter](#the-arbiter) | `"member"` | With another role than on the other nodes they refuse each other (`first_state`) |
| `role` | The role of this node, as in its entry in `members`. With `join`, the one with which it is to be added. An arbiter keeps the log and votes. It has no Valkey and no clients: [The arbiter](#the-arbiter) | `"member"` | When the table of the cluster names the node with another role, it does not start. A new node waits as `not_added` while the members refuse it with `role`, or ends when it gets that table. Nothing of the table is written, so correct the file and start again |
| `join` | `true` for a node that is added to a running cluster | `false` | The node waits (`not_added`) until a member adds it: [Add a node](runbook.md#add-a-node). Name the members in `peer_addrs`. The node fetches a base file from them when their logs do not begin at the first position any more, and the first list of members in the log has no addresses. Also, from an address that it does not know, the node believes no word that its log is an old copy (`rolled_back`) |
| `peer_addrs` | Other addresses for some nodes, only as this node sees them: `peer_addrs = { 2 = "node-2.example:7100" }` | Empty | An entry for an unknown id has no effect, so a typing mistake in the id stays unseen |
| `seeds` | A list of up to 64 peer addresses to try while this node has no quorum, for example `seeds = ["node-2.example:7100"]` | Empty | An address must reach a peer in the same cluster. Outside of literal loopback, use `peer_tls` or explicitly allow insecure peers |
| `peers` | The name of the list in older files | | Refused. Rename each table to `[[members]]` and add this node |

The list in the file makes the first table of a new cluster. Later the table in the log counts, and [commands](runbook.md#change-the-members) change it: never add, remove or renumber a node in the files. An address changes with `RING ADDR`. As long as no command has named the address of a node, the one in the files counts for it. The name of the cluster cannot change.

If neither side has a current address for the other, set `seeds` on the node that needs to reconnect. It learns a peer id from the address and opens a regular link to that id at the same address. With peer TLS it checks that the certificate belongs to that peer in this cluster. Seed discovery leaves `peer_addrs` and the member addresses in the log as they are.

## Protection

[Security](security.md) says when each of these is needed.

| Key | Meaning | Default | What goes wrong |
|---|---|---|---|
| `client_tls` | A table with the four keys below: a port for clients with TLS 1.2 and 1.3, beside `client_addr` or in place of it | Off | Without it, passwords and data of clients travel in clear text |
| `client_tls.addr` | Where the node listens for clients with TLS, `host:port`. It must be another port than `client_addr` | Required with `client_tls` | Outside of loopback the node does not start without a password, `"clients"` in `allow_insecure`, or `client_ca` with no `client_addr` in the file |
| `client_tls.cert` | The certificate of the server, then those between it and the authority, PEM | Required with `client_tls` | The clients check the name and the chain. With a wrong name they do not connect, and the node cannot see that. A wrong date or use is refused at the start |
| `client_tls.key` | Its private key, PEM | Required with `client_tls` | A key that does not fit is refused at the start. Later the node keeps the old pair and warns |
| `client_tls.client_ca` | The authorities of the clients, PEM. With it, each client must show a certificate of one of them | None | A client without such a certificate gets no connection. **The certificate itself gives no rights.** Each client begins as the user `default` and has the rights of that user. Without a password in the file these are all rights, as long as no change of users in the log restricts `default` |
| `peer_tls` | A table with the three files below. The same decision on all nodes | Off | With TLS on one side only, no link opens |
| `peer_tls.cert` | The certificate of this node, then those between it and the authority, PEM | Required with `peer_tls` | A wrong name or a wrong use is refused at the start. Later the node keeps the old certificate and warns |
| `peer_tls.key` | Its private key, PEM, mode 0600 | Required with `peer_tls` | Other rights give a warning |
| `peer_tls.ca` | The authorities that this node trusts, PEM | Required with `peer_tls` | An authority is missing: no link to the nodes whose certificates it signed |
| `allow_insecure` | A list of `"peers"`, `"clients"` and `"backend"`: the parts that may be open without protection | Empty | Each part gives a warning at the start and the alert `ValkeyRaftInsecure`. A name that is there twice is refused |
| `password_file` | A file with the first password of the user `default`. One newline at its end does not count | None | The same password on every node, or they refuse each other (`initial_users`). The changes of users in the log apply on top of it, at each start too: it does not bring back lost access, and a `nopass` there stays |
| `password_env` | The name of an environment variable with this password | None | As above. Set only one of the two |
| `debug_faults` | Commands for tests that cut links and end the node | `false` | Leave it. With `true`, a user with every right can stop the node |

## Durability and time

| Key | Meaning | Default | What goes wrong |
|---|---|---|---|
| `fsync` | `"always"`: a write is on the disk before the node says so. `"never"`: it is not | `"always"` | **With `"never"`, a loss of power can lose acknowledged writes in every mode** |
| `apply_reaps` | `"always"`: before and after each write the node looks for expired keys that the write names. `"needed"` leaves out those looks that cannot find one. `"audit"` makes them and counts each one that found something against the rules | `"always"` | **Leave it at `"always"`.** `"needed"` saves work, but if one of its rules is wrong, the data of this node can differ from the others. The node does not notice it. No command repairs the data: [Audit finding](runbook.md#audit-finding) has the steps, and they need data that no node built in the mode `"needed"` |
| `default_mode` | What a client waits for: `"async"`, `"quorum"` or `"full"`. A client can change it with `RING MODE` | `"quorum"` | With `"async"`, an answered write can be lost when the node crashes. With `"full"`, each write waits for every node in the view |
| `heartbeat_ms` | How often a node says that it is there, 1 to 1200000 | `50` | Three times this must not be more than `suspect_ms` |
| `suspect_ms` | After this silence a node is left out, 1 to 3600000 | `500` | Too low: healthy nodes are left out after a short pause. Too high: writes wait that long when a node dies |
| `lease_ms` | After this time without a majority a node refuses reads and writes, 1 to 3600000 | `1500` | Not below `suspect_ms`. Higher means that a node that is cut off answers old data for longer |
| `max_skew_ms` | The largest difference of clocks at which nodes still take writes, 0 to 86400000 | `2000` | Too low: writes are refused for small differences. Too high: a wrong clock expires keys too early |

Keep the three times and `max_skew_ms` the same on all nodes. `apply_reaps` may differ between nodes.

Before you reduce `suspect_ms`, check `slow_turn` and `wal_rotation` in the log under load. A slow turn is reported at half of `suspect_ms`. Compare `sync_ms` and `write_ms` with `elapsed_ms` to see how much of the pause was disk work. No safe log length has been measured for a shorter timeout.

In one release build on macOS, with three voters and a million retained slots, the longest batch of 256 slots copied for a store restart took 0.163 ms. Making a checkpoint with no open votes or gaps took less than 0.01 ms. With 16,384 open promises, making the checkpoint and rotating the segment took 24 ms including two syncs. Filling a gap before 16,383 empty slots took 3.1 ms in the core alone. With 999,999 empty slots behind the gap it took 157 ms.

Count retained configuration changes separately. In a synthetic history of 100,000 address changes, copying the table and encoding it took 28 ms before disk work. At a million changes this took 266 ms and dropping the old states at a cut took 165 ms. These single measurements are not upper bounds.

`probe status` shows `apply_reaps` and its counters. `apply_audit_findings_total` above 0 on a node with `"audit"` means that a rule of `"needed"` is wrong: [Audit finding](runbook.md#audit-finding). `RING INFO` shows `apply_needed_from`, which belongs to the data and not to the mode. A number means that the data rest on the rules from that position on, and another mode later does not change it. The line is missing while the node runs no backend, and that does not mean `none`.

**What `"needed"` gives.** One series on one machine, on 29 December 2026: a node applied a log of 1,000,000 commands again, into an empty backend. The table has the medians of three runs, in seconds. Reading the log at the start and loading a base file are not in them.

| Log | `"always"` | `"needed"` |
|---|---:|---:|
| Only `SET` | 20.2 | 13.7 |
| Only `INCR` | 19.9 | 13.4 |
| Mostly `SET`, one `INCREX` in 64 commands | 66.0 | 63.7 |

The speed under live load has not been measured on a quiet machine, so there is no number for it.

**When a cluster uses `"needed"`, keep one node out of it.** That node runs `"audit"` or `"always"` from its first start, or from a rebuild out of a trusted source. Its data and the base files that it makes are then trusted, and the repair of the others needs them. This ends when it takes a file of another node: that file brings its own number. So look at `apply_needed_from` of this node, and not at its mode. A later change of the mode makes no data trusted. When all nodes run `"needed"` and their logs are cut, no node has trusted data any more. Then only a trusted file that you have saved can still help, and only while it reaches one of the logs.

**A stronger check after a new release.** An audit node sees a wrong rule only when both the cause and the damage fall into one group of entries, and on a healthy node the groups are small. A replay has large ones. So do it once on the node with `"audit"`: [A replay in audit](runbook.md#a-replay-in-audit) has the steps and the proofs that come before them. A result without a finding proves nothing for another node, whose groups end at other places. When the log is cut, the replay covers only what lies above the base file that it begins with. It does not check the groups whose replies the node leaves out, because `"needed"` makes every look there.

## A far node

A write waits until every node has claimed its earlier positions in the log, so a node at a far site adds its round trip to the writes of the near ones. **`give_way` on the far node helps when one site writes and the other is far and rarely writes.** The price: the own writes of that node stand behind those that the others make at the same time, and each of them uses up positions, which cost some memory and disk on every node.

| Key | Meaning | Default | What goes wrong |
|---|---|---|---|
| `give_way` | `true`: this node claims its positions before the others need them | `false` | On a node that writes much: the budget is soon used up, and the others wait as before ([Claim too short](runbook.md#claim-too-short)). On every node: nobody gains, and the log says `all_give_way` |
| `give_way_ms` | The time over which the node counts the writes of the others, 50 to 2000. At least one round trip to the farthest writer, better two | `200` | Shorter than a round trip: only a part of the writes gains. Longer: each write of this node uses up more positions |
| `give_way_budget` | Positions each second that the writes of this node may use up, beside those that the writes of the others pay for, 1 to 65536 | `512` | Small: few writes of this node, then the others wait again. Large: more memory on every node |

Set it on the nodes outside of the group that is near each other and has a majority together. With two sites, two nodes and one, that is the single node. Beside an arbiter it is the data node that is far from the arbiter. With two voters it has no effect, because each write needs both. A file that has one of the two numbers has to have `give_way` too. The values may differ between nodes, and a change needs a restart of this node only.

Several nodes can give way, for example the two far ones of five. Each one keeps its own budget. The positions that they pass cost a node that comes back after an outage little, because it asks for writes and not for positions. This is how long a node of a cluster of five needs to reach the others again after 30 seconds without a link, in a simulation with `give_way_ms` at the time of a round trip, the default budget and no other work. The times are rounded up to 5 seconds:

| Writes each second, all nodes together | Longest way, one direction | No node gives way | One or two do | Four do |
|---|---|---|---|---|
| 100 | 50 ms | 5 s | 5 s | 5 s |
| 100 | 200 ms | 5 s | 10 s | 20 s |
| 1000 | 50 ms | 10 s | 10 s | 10 s |
| 1000 | 200 ms | 50 s | 40 to 60 s | 60 s |

A node catches up only while the others write less than 512 times, and use less than 4,096 positions, in each round trip, and while its link has room. The last row is near that limit. Above it such a node stays behind, with `give_way` and without it.

While another voter is down, a write of the node with `give_way` waits longer. In a simulated cluster of three with ways of 10 and 40 ms it took 240 ms and not 160 ms, and a write of the near node 150 to 160 ms and not 150 ms.

The same is true while the link between two voters is cut and a third one carries their words. When only one of the two has `give_way`, its write waits for the whole way over the third one to the other and back. In the simulation that took 160 ms and not 80 ms, with 40 ms to the third one from each of them. When both had it, with the same settings and as many writes each, their writes took no longer than without it. Other rates were not measured.

The node with `give_way` leaves the search for expired keys to another node.

## Clients and memory

| Key | Meaning | Default | What goes wrong |
|---|---|---|---|
| `max_clients` | Connections of clients at a time, 1 to 65000 | `1024` | One more gets an error. The node needs an open file for each and some hundred more, and does not start when the system gives it fewer |
| `read_pool` | Pairs of connections to the backend for reads, 1 to 1024 | `8` | Too few: reads wait for each other |
| `request_memory_mb` | MiB for all requests that have not run yet, 64 to 1048576 | `512` | At the limit the client that asks for more gets an error and is closed |
| `subscriber_memory_mb` | MiB of output for all subscribers, 0 to 1048576. 0 is no limit | `1024` | At the limit the subscriber that holds most is closed. Without a limit slow subscribers can fill the memory |
| `reap_interval_ms` | How often expired keys are looked for, 0 to 86400000. 0 is never | `1000` | With 0, expired keys stay in memory until somebody writes to them. The same on every node |
| `reap_batch` | Expired keys that one entry of the log deletes, 1 to 4096 | `256` | The same on every node |

These limits do not cover the memory of the whole process, and not that of Valkey. A node that does not run from the image needs `MALLOC_MMAP_THRESHOLD_=131072` in its environment on Linux. Without it, it gives freed memory back late.

## Stop and log

| Key | Meaning | Default | What goes wrong |
|---|---|---|---|
| `drain_delay_ms` | How long the node still serves after the signal, while `/readyz` already says no. For a load balancer. 0 to 600000 | `0` | It is added to the time of a stop |
| `drain_timeout_ms` | The longest time of a stop after that, 4000 to 600000 | `8000` | Too short: the stop ends with code 3 |
| `log_format` | `"text"` or `"json"`, on stderr | `"text"` | `RUST_LOG` sets the level. With `RUST_LOG=off` also the line with the reason of an end is missing |

**The supervisor must wait longer than both together.** If it kills the node earlier, that is a crash, and an acknowledged `async` write can be lost. In Compose the key is `stop_grace_period`, which is 10 s in the demo. With the service of [Installation](install.md#the-services) there are two: `docker stop --time` must be longer than the sum, and `TimeoutStopSec` longer than that. With only the second one raised, Docker still kills the node at the first. If you raise `drain_delay_ms` or `drain_timeout_ms`, raise the times of the supervisor first.

## The arbiter

A cluster can have two data nodes, the masters, and an arbiter in place of three full nodes. The [README](../../README.md#two-masters-and-an-arbiter) says what this form gives and what it does not. When one of the three fails: [Beside an arbiter](runbook.md#beside-an-arbiter).

A node with `role = "arbiter"` has only these keys: those of the members, `cluster_name`, `node_id`, `peer_addr`, `wal_dir`, `admin_addr`, `peer_tls`, `fsync`, the four times, `debug_faults`, the three keys of [Stop and log](#stop-and-log) and the one below. Each other key is refused, because it would have no effect. In `allow_insecure` it may have `"peers"` only.

| Key | Meaning | Default | What goes wrong |
|---|---|---|---|
| `arbiter_backlog_max_mb` | MiB of the log that the arbiter keeps in memory for a node that is away or behind, 64 to 1048576. On another node the key is refused | `1024` | At the limit it holds the writes of the other nodes back until it can cut its log. Small: soon. Larger than the memory of its host: the system ends it |

The log of an arbiter holds recent writes and the ACL changes with their password hashes. So protect its host and its `wal_dir` like those of a data node.

An arbiter with `fsync = "never"` does not start, except with `debug_faults`: a vote that it forgets can cost an answered write.

### The host of the arbiter

While both masters run, the log of the arbiter stays short. While one is away, the arbiter keeps each write of the other one, and that sets the size of its host. This was measured with one master away, 10,000 `SET` for each size:

| Value of a write | Memory of the log for each write | Disk for each write | Writes until 1024 MiB are full | At 1,000 writes each second |
|---|---|---|---|---|
| 100 bytes | 950 bytes | 480 bytes | 1,130,000 | 18 minutes |
| 1,000 bytes | 1,850 bytes | 2,290 bytes | 580,000 | 9 minutes |

So one write takes its data and about 850 bytes in memory, and two times its data and about 300 bytes on the disk. For another load:

1. Take the writes of the whole cluster each second at the busiest time, and the longest time that a master may be away. A restart of a host takes minutes, a new machine takes hours.
2. `arbiter_backlog_max_mb` = writes each second x seconds x (bytes of a value + 850) / 1,048,576. Take two times the result: the alert `ValkeyRaftArbiterLogFills` comes at half of the limit, and what is left is your time to act.
3. Memory of the host: more than this limit. The limit counts the log only, not the rest of the process and not the system.
4. Free space on the volume of `wal_dir`: two times the limit and 1 GiB.

When the log is full, the other master takes no writes and still answers reads: [The log of the arbiter fills](runbook.md#the-log-of-the-arbiter-fills). A higher limit needs a restart of the arbiter, so choose it before.

**The arbiter needs a time service like the masters.** A new write needs a majority of voters whose clocks are at most `max_skew_ms` behind that of its master. While both masters run, their two clocks are enough, and nobody sees that the clock of the arbiter is wrong. When one master is lost, the clock of the arbiter counts. If it is too far behind, the other master refuses writes, although the arbiter votes.

## Load of the backend

When a backend is empty, the node gives it its first dataset through a connection that Valkey opens to the node.

| Key | Meaning | Default | What goes wrong |
|---|---|---|---|
| `feed_listen` | Where the node listens for this connection, `host:port`. Port 0 takes a free one | `127.0.0.1:0` | When Valkey is in another container or network, it cannot reach this address, and the open fails |
| `feed_advertise` | The name or address that Valkey dials, without a port | The host of `feed_listen` | As above. The error names both keys |
| `base_dir` | The directory for base files. Use mode 0700 and 0600 for files | `bases` in `wal_dir` | If it is on another volume, that one must be mounted too |
| `take_hold_ms` | The longest pause of the writes while a base file begins, 10 to 2000 | `250` | Too short for a slow backend: the files fail, and the log grows |
| `base_every_slots` | A base file after this many positions, 1 to 4294967296 | `262144` | Small: much work for the disk. Large: a long log in memory and long starts |
| `base_every_bytes` | Or after this many bytes of log, 1 to 1099511627776 | `268435456` | As above |
| `base_size_ratio` | Both grow with the size of the last file: at least this part of it, 0 to 100 | `0.5` | As above |
| `base_max_slots` | The largest distance in positions, 1 to 4294967296 | `2097152` | As above |
| `base_min_interval_s` | The shortest time between two files, 0 to 86400 | `60` | Large: the log grows meanwhile |

**Never delete a file in `base_dir`.** The log below the older file is gone. Without the files the node cannot fill an empty backend until another node gives it one, and when all nodes have lost theirs nobody can.

## Backups

[RING BACKUP](runbook.md#backup) writes a file of the whole dataset. Both keys belong to a data node; an arbiter has none.

| Key | Meaning | Default | What goes wrong |
|---|---|---|---|
| `backup_dir` | An existing directory on a local volume for backup files that the node can write, with mode 0700 for the user of the node. `check-config` and the start refuse one that is missing or cannot be written, and warn about group or other access. New backups use mode 0600 | Absent: there is no backup | A backup holds all data, the password hashes and the rules of all users. On a network volume that does not answer a backup hangs, no base file is made meanwhile, the log grows ([`take_late`](monitoring.md)), and a start waits for it too. On the volume of `wal_dir` a full volume ends the node: `check-config` and the start warn. The file system must support hard links, or every backup fails |
| `backup_reserve_mb` | The free space in MiB that a backup leaves on that volume, 0 to 1073741824 | `2048` | Too small: a nightly job fills the volume. Too large: backups are refused |

The node never deletes a finished backup.

## Files between nodes

A node that was away for too long misses positions which every other log has lost. It then gets a base file from another node.

| Key | Meaning | Default | What goes wrong |
|---|---|---|---|
| `transfer_rate_mb_s` | MiB per second that this node sends to another one, 0 to 1048576. 0 is no limit | `0` | Without a limit a transfer can fill the link that the writes need. Too low: the other node waits for hours |
| `transfer_hold_s` | Seconds without a word of the other node, after its connection ended, until this node may cut the log that the other one needs, 1 to 86400 | `60` | Too short: the other node begins again with a newer file |
| `transfer_hold_slots` | Positions above the sent file after which it cuts the log all the same, 0 to 4294967296. 0 is twice the distance of its two files | `0` | Small: as above. Large: a long log |
| `transfer_part_keep_s` | Seconds for which a part of a file is kept, so that the transfer can go on, 0 to 2592000 | `3600` | Short: a broken transfer begins at its first byte |
