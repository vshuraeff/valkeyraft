# Monitoring

What to watch, and what each number means. For what to do at an alert, go to the [runbook](runbook.md).

## Questions for a node

These need `admin_addr` in the node file. They change nothing and need no sign-in.

| Path | Command | Answer |
|---|---|---|
| `/livez` | `probe live` | 503 when the node has done nothing for 60 seconds |
| `/readyz` | `probe ready` | 200 when clients may use the node, else 503 and one [reason word](runbook.md#not-ready). For a load balancer |
| `/rollout` | `probe rollout` | 200 when any one node may be stopped now, else 503 and one line for each thing that is missing |
| `/status` | `probe status` | Everything that the node knows about itself, as JSON |
| `/metrics` | | The metrics below, for Prometheus |

The commands are [short names of the runbook](runbook.md#the-commands-of-this-page), which run the program in the container of the node.

**Do not restart a node by `/readyz`.** A supervisor or an orchestrator that kills nodes that are not ready makes a slow start endless. Use `/livez` for that, and give a node time.

## Set up Prometheus and Grafana

1. Set `admin_addr` to an address that Prometheus can reach on a private network.
2. Add the rules of [deploy/monitoring/alerts.yaml](../../deploy/monitoring/alerts.yaml) and the nodes. **The job must have the name `valkeyraft`**, or `ValkeyRaftDown` finds nothing. The label `cluster` keeps two clusters apart.

   ```yaml
   rule_files: [alerts.yaml]
   scrape_configs:
     - job_name: valkeyraft
       scrape_interval: 15s
       static_configs:
         - targets: ["node-0.example:7200", "node-1.example:7200", "node-2.example:7200"]
           labels: {cluster: demo}
   ```

3. Import [deploy/monitoring/grafana-dashboard.json](../../deploy/monitoring/grafana-dashboard.json) into Grafana.
4. The annotation `runbook` of each alert is a page and a heading below this directory.

Watch the hosts too: memory, disk errors, and the time service. A node says nothing about the memory of its Valkey.

## Alerts

**The limits in the rules are start values and no measured limits.** Look at your own cluster for some weeks and correct them. When you change the time after which something fires, keep it above the reason that is given here.

| Alert | It fires when | Level | Entry |
|---|---|---|---|
| `ValkeyRaftNoQuorum` | `valkeyraft_quorum` is 0 for 15 s: the node has no majority and refuses clients | critical | [Quorum lost](runbook.md#quorum-lost) |
| `ValkeyRaftNoMargin` | There is just a majority for 5 min, and a voter is missing. Silent while the majority is lost | critical | [Node down](runbook.md#node-down) |
| `ValkeyRaftMemberMissing` | A node hears fewer than all members for 5 min | warning | [Node down](runbook.md#node-down) |
| `ValkeyRaftDown` | The scrape gets no answer for 1 min | warning | [Node down](runbook.md#node-down) |
| `ValkeyRaftNodeNotReady` | A node is not ready for 10 min, and it is not a planned stop. A start with a long log does this too | warning | [Not ready](runbook.md#not-ready) |
| `ValkeyRaftDrainStuck` | A planned stop takes more than 21 min. The settings allow 20 | warning | [Not ready](runbook.md#not-ready) |
| `ValkeyRaftRestarts` | More than 3 starts in 30 min | warning | [Not ready](runbook.md#not-ready) |
| `ValkeyRaftStalled` | The main loop stands still for more than 10 s, for 1 min | critical | [Stalled node](runbook.md#stalled-node) |
| `ValkeyRaftOperatorNeeded` | The reason word is one that does not go away without a person | critical | The entry with the name of the word: [Backend kept](runbook.md#backend-kept), [Backend ahead](runbook.md#backend-ahead), [Foreign data](runbook.md#foreign-data), [No base file](runbook.md#no-base-file), [No base t_eff](runbook.md#no-base-t-eff), [Too few witnesses](runbook.md#too-few-witnesses), [Lost log](runbook.md#lost-log), [Rolled back](runbook.md#rolled-back) |
| `ValkeyRaftPeerRefused` | A refusal keeps a node from its work for 5 min | critical | [Peer refused](runbook.md#peer-refused) |
| `ValkeyRaftApplyStuck` | A write waits for the backend for more than 30 s | critical | [Hung backend](runbook.md#hung-backend) |
| `ValkeyRaftRebuildStuck` | A rebuild makes no progress for 600 s. The clearing of the old data shows no progress while it runs, so this limit must be above its time for your largest dataset | critical | [Hung backend](runbook.md#hung-backend) |
| `ValkeyRaftApplyLag` | More than 50,000 positions wait for the backend for 5 min | warning | [Slow node](runbook.md#slow-node) |
| `ValkeyRaftBehind` | The node is so far behind the others that it is not ready, for 1 min. A data node then refuses its clients. The other nodes go on | warning | [Behind](runbook.md#behind) |
| `ValkeyRaftGiveWayShort` | A node with `give_way` cannot claim as far ahead as the others write, more than once a second for 10 min | warning | [Claim too short](runbook.md#claim-too-short) |
| `ValkeyRaftArbiterLogFills` | The log that an arbiter keeps for a node that is away has been above half of its limit for 5 min | warning | [The log of the arbiter fills](runbook.md#the-log-of-the-arbiter-fills) |
| `ValkeyRaftWritesHeld` | That log has been full for 15 s, and the node takes no writes. Reads go on | critical | [The log of the arbiter fills](runbook.md#the-log-of-the-arbiter-fills) |
| `ValkeyRaftArbiterWaits` | An arbiter has needed a part of the log that no other node has for more than 60 s. With all other nodes there this takes seconds, so one is lost. Clients can be served or not | critical | [The arbiter waits](runbook.md#the-arbiter-waits) |
| `ValkeyRaftArbiterOldEpoch` | A node hears an arbiter that has lacked a change of the members for 1 min, however short the rest of its lag is. It gets a change with the log, in most cases within a second. It has no vote among voters that it does not know | critical | [The arbiter lacks a change](runbook.md#the-arbiter-lacks-a-change) |
| `ValkeyRaftApart` | A node has not heard another one for more than 60 s that a third one hears | warning | [Two nodes do not hear each other](runbook.md#two-nodes-do-not-hear-each-other) |
| `ValkeyRaftSlowSync` | One of 100 syncs of the log takes 0.1 s or more, for 10 min | warning | [Slow node](runbook.md#slow-node) |
| `ValkeyRaftDiskWillFill` | Less than 2 GB are free for the log, or it can be full in 6 h | critical | [Full disk](runbook.md#full-disk) |
| `ValkeyRaftBaseLogGrowing` | For 10 min the log exceeds twice the expected slot peak or twice the byte threshold. Before the first measurement use the slot threshold | warning | [No own base files](runbook.md#no-own-base-files) |
| `ValkeyRaftFeedUnproved` | For 10 min there is no proof that Valkey can load a file with the present settings | warning | [No own base files](runbook.md#no-own-base-files) |
| `ValkeyRaftBaseSpace` | For 5 min there has been less room than the next file needs, or a tight take in the past day | warning | [No own base files](runbook.md#no-own-base-files) |
| `ValkeyRaftBaseSetAside` | The node took a damaged file out of use in the past day | warning | [No own base files](runbook.md#no-own-base-files) |
| `ValkeyRaftAuditFinding` | An audit reap deleted a key. A restart ends the alert without proving that the data is good | critical | [Audit finding](runbook.md#audit-finding) |
| `ValkeyRaftTakesFail` | Three attempts in a row to make a base file have failed | warning | [No own base files](runbook.md#no-own-base-files) |
| `ValkeyRaftForeignBaseFiles` | In the last hour the node fetched a base file of another node, because it cannot make any | warning | [No own base files](runbook.md#no-own-base-files) |
| `ValkeyRaftClockOffset` | Two clocks differ by more than 0.5 s for 2 min | warning | [Clock skew](runbook.md#clock-skew) |
| `ValkeyRaftRebuilds` | More than two rebuilds of a backend in an hour | warning | [Backend restart](runbook.md#backend-restart) |
| `ValkeyRaftAclLog` | 100,000 changes of users or more, for 15 min | warning | [ACL log](runbook.md#acl-log) |
| `ValkeyRaftTlsReload` | A change of a certificate waits for 15 min | critical | [Certificates](runbook.md#certificates) |
| `ValkeyRaftCertificateExpiry` | A certificate ends in less than 14 days | warning | [Certificates](runbook.md#certificates) |
| `ValkeyRaftInsecure` | A part of the node runs without protection for 1 h | info | [Security](security.md) |

A long start gives `ValkeyRaftNodeNotReady` on the node and `ValkeyRaftNoMargin` on the others. While `log.read_bytes` in `/status` grows, leave it alone.

## Metrics

Each name begins with `valkeyraft_`. A counter (its name ends with `_total`) only rises, and begins at 0 with each start. A histogram has the three names `_bucket`, `_sum` and `_count` behind its own, and its times are in seconds. A metric with the mark "later" is absent until the node has read its log.

### The process

| Metric | Labels | Meaning |
|---|---|---|
| `valkeyraft_build_info` | `version`, `commit`, `max_level` | Always 1. The build is in the labels. During an upgrade two of them are there |
| `valkeyraft_process_start_time_seconds` | | When the process started |
| `valkeyraft_process_resident_memory_bytes` | | Memory of the node, on Linux only. Not that of Valkey |
| `valkeyraft_process_open_fds` | | Open files and connections, on Linux only |
| `valkeyraft_log_lines_suppressed_total` | `cause` | Log lines that were not written: `limit` is the same line too often, `queue` is a reader that is too slow |
| `valkeyraft_insecure` | `part` | 1 for each part that the node file leaves open |

### Ready or not

| Metric | Labels | Meaning |
|---|---|---|
| `valkeyraft_ready` | `role` | 1 when clients may use the node |
| `valkeyraft_not_ready` | `role`, `reason` | 1 for the present [reason word](runbook.md#not-ready), 0 for the others |
| `valkeyraft_actor_turn_age_seconds` | | Later. Time since the main loop last finished a turn. Near 0 on a healthy node |

### Majority and members

| Metric | Labels | Meaning |
|---|---|---|
| `valkeyraft_quorum` | | Later. 1 while the node has a majority behind it, 0 while it refuses clients without one. While a change of the voters is on its way it needs a majority of the voters before it and of those after it. A node without a vote does not have this metric and the next two |
| `valkeyraft_quorum_margin` | | Later. Votes above the ones that a decision needs, below 0 for too few. Of the voters before and after a change: the smaller number |
| `valkeyraft_quorum_missing` | | Later. Voters that do not count now. Of the voters before and after a change: the larger number |
| `valkeyraft_cluster_nodes` | | Later. Members that vote. While a change of the voters is on its way: those after it |
| `valkeyraft_quorum_size` | | Later. Votes that a decision needs, of these members |
| `valkeyraft_quorum_heard` | | Later. Those of these members that this node hears, itself included |
| `valkeyraft_quorum_votes` | | Later. Those of them that count. It tells nothing of the voters before a change that is on its way, so enough of them are no proof of a majority: `valkeyraft_quorum` is. A node without a vote does not have this metric |
| `valkeyraft_quorum_apart` | | Later. Members with data that this node does not hear and another member that votes does. A link is down and the member lives |
| `valkeyraft_quorum_apart_seconds` | | Later. How long there has been one. Absent while there is none |
| `valkeyraft_quorum_arbiter_lag_slots` | | Later. Positions of the log of this node that the arbiter does not have yet. Absent when no arbiter is heard |
| `valkeyraft_quorum_arbiter_lag_epochs` | | Later. Changes of the members that are in effect on this node and that the arbiter does not have yet. Absent when no arbiter is heard |
| `valkeyraft_view_nodes` | | Later. Nodes that this node works with now |
| `valkeyraft_view_changes_total` | | Later. Rises when a node is left out or comes back. Many changes mean a bad network or pauses |
| `valkeyraft_revocations_total` | | Later. How often this node settled open positions of a node that was silent |
| `valkeyraft_waits_for_seconds_total` | `peer` | Later. Time in which a write waited here for an earlier position of the node in the label, which can be this one. A far node has the largest number |
| `valkeyraft_give_way` | | Later. 1 when the node file has `give_way = true`. A node without it has none of the next six |
| `valkeyraft_ahead_size_slots` | | Later. How many positions the node claimed ahead the last time. 0 while a condition does not hold |
| `valkeyraft_ahead_tokens_slots` | | Later. Positions that its own writes can still pass. Near 0 for long: it writes too much |
| `valkeyraft_ahead_claimed_slots_total` | | Later. Positions that it claimed ahead |
| `valkeyraft_ahead_passed_slots_total` | | Later. Positions that its own writes passed, and that nobody can use |
| `valkeyraft_ahead_credit_slots_total` | | Later. Tokens that the writes of the others gave it |
| `valkeyraft_ahead_short_total` | | Later. Heartbeats at which the claim was shorter than the writes of the others ask for |

### Links between nodes

| Metric | Labels | Meaning |
|---|---|---|
| `valkeyraft_peer_link_up` | `peer` | Later. 1 while the link is open |
| `valkeyraft_peer_last_contact_seconds` | `peer` | Later. Time since the last message |
| `valkeyraft_peer_clock_offset_seconds` | `peer` | The clock of the other node minus the own one |
| `valkeyraft_peer_applied_slot` | `peer` | Later. How far the other node has applied the log |
| `valkeyraft_peer_queue_bytes` | `peer` | Later. Bytes that wait for this link. High for long: a slow network or a slow node |
| `valkeyraft_peer_sent_bytes_total` | `peer` | Bytes sent |
| `valkeyraft_peer_received_bytes_total` | `peer` | Bytes received |
| `valkeyraft_peer_handshakes_failed_total` | `reason` | Connections that ended before the other side was known: `limit`, `timeout`, `protocol`, `tls` |
| `valkeyraft_peer_refused_total` | `peer`, `reason` | Refused links, by the [word](runbook.md#peer-refused). Only members of the current table appear here. For a removed node, check the log |

### Certificates

| Metric | Labels | Meaning |
|---|---|---|
| `valkeyraft_tls_certificate_expiry_timestamp_seconds` | `use` | When a certificate of the node ends: `peer` is for the links between nodes, `client` for the port with TLS for clients. Each is absent without its TLS, or when the date cannot be read |
| `valkeyraft_tls_reload_pending` | | 1 while a change of the files waits, a file for clients is not valid, or a check with another node fails |
| `valkeyraft_tls_reload_failures_total` | | Attempts that did not finish |

### The log

| Metric | Labels | Meaning |
|---|---|---|
| `valkeyraft_wal_bytes` | | Later. Size of the log on the disk. It falls when the node cuts the log after a new base file. When it only grows, see [Full disk](runbook.md#full-disk) |
| `valkeyraft_wal_free_bytes` | | Free space on its volume, looked at every 10 s. Absent when the disk does not answer |
| `valkeyraft_wal_written_bytes_total` | | Later. Bytes written |
| `valkeyraft_wal_syncs_total` | | Later. Syncs |
| `valkeyraft_wal_sync_seconds` | | Later. Histogram: time of one sync. The first number to look at when writes are slow |
| `valkeyraft_arbiter_retained_bytes` | | Later. On an arbiter only: bytes of the log that it keeps in memory for the other nodes. Absent before the first count |
| `valkeyraft_arbiter_limit_bytes` | | Later. On an arbiter only: the limit of these bytes, `arbiter_backlog_max_mb` |
| `valkeyraft_arbiter_hold` | | Later. On an arbiter only: 1 while its log is full, so that the other nodes take no writes |
| `valkeyraft_arbiter_behind_base` | | Later. On an arbiter only: 1 while it needs positions that the others have cut off. It then votes for new writes alone, and cannot replace a member in a change of the voters |
| `valkeyraft_arbiter_behind_base_seconds` | | Later. On an arbiter only: how long that has been so. Absent while it needs none. It begins again after a restart and when the links to the others are lost |
| `valkeyraft_cursor_slot` | | Later. First position that is not decided |
| `valkeyraft_cursor_lag_slots` | | Later. How many positions the furthest voter was ahead of this node in its last heartbeat. A few are normal, as many as the cluster decides in one way of a link. Above 16,384 for longer than `lease_ms` the node is not ready, and a data node refuses its clients ([Behind](runbook.md#behind)) |
| `valkeyraft_write_hold` | | Later. 1 while this node takes no new writes because the log of the arbiter is full. It still answers reads, so `/readyz` stays 200. A command that needs a position in the log hears `-CLUSTERDOWN the arbiter log is full: no new write is taken`. This refused attempt is not in the log. When the command runs a script, an earlier attempt of it can be there, without an effect. The nodes hear of the full log one after the other, so they do not show this at the same moment |
| `valkeyraft_write_hold_seconds` | | Later. How long that has been so. Absent while it takes writes |
| `valkeyraft_write_hold_refused_total` | | Commands of clients refused for that. A client that waits in a command like `BLPOP` waits on and is not counted |
| `valkeyraft_proposed_total` | | Later. Writes that this node has put into the log |
| `valkeyraft_chosen_total` | | Later. Those of them that were decided |
| `valkeyraft_commit_seconds` | | Histogram: from the first to the second of these two |
| `valkeyraft_log_time_seconds` | | Later. Time of the log at the applied position. It never goes back |
| `valkeyraft_clock_refused_writes_total` | `side` | Writes refused because the own clock is `behind` or `ahead` |

### The backend

| Metric | Labels | Meaning |
|---|---|---|
| `valkeyraft_apply_audit_findings_total` | | Reaps that would have been omitted but deleted a key. |
| `valkeyraft_apply_needed_from` | | The first slot from which this dataset could have been built in the mode `needed`. Absent when there is none, and also while the backend is not connected: read it with `valkeyraft_backend_up` |
| `valkeyraft_apply_reaps_total` | `result` | How often the node looked for expired keys that an entry names: `run`, with the looks that the mode `audit` makes only to check the rules, and `left_out`, the looks that the mode `needed` did not make |
| `valkeyraft_apply_windows_total` | `first` | Groups of entries that went to the backend together in the mode `needed` or `audit`, by what the rules say of the first look of each entry. `left_out`: none is needed. `command`: a command of the group can give a key a deadline that ends inside the group, or the node does not know what it does to deadlines. `not_asked`: the group has fewer than two entries with such a look, or too many keys, or the question to Valkey failed. `due`: a key was past its deadline. Always 0 in the mode `always` |
| `valkeyraft_apply_look_errors_total` | | How often Valkey answered the question for keys past their deadline with an error. The node then makes every first look of that group |
| `valkeyraft_backend_up` | | Later. 1 while the node uses its backend |
| `valkeyraft_applied_slot` | | Later. Last applied position, -1 for none. Compare it between nodes |
| `valkeyraft_apply_queue_slots` | | Later. Positions that wait for the backend |
| `valkeyraft_apply_oldest_seconds` | | Later. How long the oldest of them waits |
| `valkeyraft_apply_batch_seconds` | | Histogram: time of one batch in the backend |
| `valkeyraft_apply_entries_total` | `kind` | Applied entries: `cmd`, `txn`, `barrier` (from `RING SYNC`), `reap` (expired keys) |
| `valkeyraft_backend_batch_fallback` | | Later. 1 while the node applies entries one by one after a batch failed |
| `valkeyraft_backend_recoveries_total` | | How often the node began to open the backend again |
| `valkeyraft_backend_rebuilds_total` | | How often it emptied and filled it again |
| `valkeyraft_rebuild_progress_age_seconds` | | Time since the last progress of a rebuild. Absent when none runs |
| `valkeyraft_acl_log_entries` | | Changes of users that the backend keeps |
| `valkeyraft_reaped_keys_total` | | Later. Expired keys that this node deleted |
| `valkeyraft_reap_failed_passes` | | Later. Failed searches for expired keys in a row. Above 0 for long: read the log |

### Base files

A node makes a base file by itself, keeps the two newest and cuts its log below the older one. `base_files` in `/status` says where the log begins (`log_first_slot`), and `log_not_cut` why the last file did not cut it. A node that misses positions which every other log has lost gets a file from one of them, and goes on from it by itself, unless its backend is ahead of its log, for example after a failure of the log's disk ([Backend kept](runbook.md#backend-kept)). So does a node that lost its own files, or that cannot make any while it waits for you or after three failed attempts. `base_files` shows this too, with the names below without `valkeyraft_`. For each reason, RING INFO and `/status` give the count as `base_fetched_behind_total`, `base_fetched_no_file_total` or `base_fetched_cannot_take_total`. Read the last reason and the size of the transfer in `base_fetched_reason` and `base_fetch_size` there. The slot count is absent until the first check of the files. The byte count is absent until the node can estimate it. The log growth and feed alerts do not fire while `ValkeyRaftOperatorNeeded` applies.

| Metric | Labels | Meaning |
|---|---|---|
| `valkeyraft_snapshots_total` | `result` | Attempts: `kept`, `failed`, `given_up` |
| `valkeyraft_snapshots_late_total` | | Attempts that ran longer than 2 minutes, 4 times `take_hold_ms` and one second for each 8 MiB of data, counted once each while they still run. The log has `take_late`. No other attempt begins before such a one ends: look whether the volumes of `base_dir` and `backup_dir` answer |
| `valkeyraft_snapshot_hold_seconds` | | Histogram: how long an attempt held up the writes |
| `valkeyraft_last_snapshot_timestamp_seconds` | | When the last one ended. Absent before the first one |
| `valkeyraft_last_snapshot_duration_seconds` | | How long it took |
| `valkeyraft_last_snapshot_bytes` | | Its size |
| `valkeyraft_base_fetch` | `peer`, `step` | 1 while this node gets a file from another one. Step: `pause`, `ask`, `download`, `name`, `install`. Absent otherwise |
| `valkeyraft_base_log_slots` | | Later. Slots above the newest kept base file. |
| `valkeyraft_base_log_bytes` | | Later. WAL bytes above the newest kept base file. |
| `valkeyraft_base_log_slots_threshold` | | Later. Slots that make a take due. |
| `valkeyraft_base_log_bytes_threshold` | | Later. WAL bytes that make a take due. |
| `valkeyraft_base_log_slots_peak` | | Later. Expected peak in slots before the next take ends. Absent until measured. |
| `valkeyraft_feed_proven` | | Later. 1 after a load has proved the current feed settings. |
| `valkeyraft_base_tight_total` | | Later. Takes that needed the space of the older file. |
| `valkeyraft_base_set_aside_total` | | Later. Local base files taken out of use. |
| `valkeyraft_base_dir_free_files` | | Later. Free space in expected sizes of the next base file. Absent until known. |
| `valkeyraft_base_fetch_bytes` | | Bytes of that file, or of the last one, that are here |
| `valkeyraft_base_takes_failed_in_row` | | Attempts that failed since the last file. From 3 on the node takes files of other nodes |
| `valkeyraft_base_fetched_total` | `reason` | Files of other nodes that this node fetched, checked and put beside its own or began with: `behind`, all other logs had lost what it misses; `no_file`, its own files were lost; `cannot_take`, it cannot make files, and its log would grow |
| `valkeyraft_base_fetch_refused_total` | | Files of other nodes that failed a check here |
| `valkeyraft_writes_unknown_total` | | Writes of clients of this node of which it will never learn whether they are in the log, because it went on from a file. `async` ones had their `OK` already |
| `valkeyraft_last_backup_timestamp_seconds` | | When the last [backup](runbook.md#backup) of this process ended. Absent before the first one |
| `valkeyraft_last_backup_success` | | 1: it made its file. 0: it failed |
| `valkeyraft_last_backup_slot` | | Its slot. Absent after a failure |
| `valkeyraft_last_backup_bytes` | | Its size. Absent after a failure |

`last_backup` in `/status` has the same: `time`, `result` (`ok` or `failed`), `slot`, `bytes`. It is `null` before the first backup.

### Clients

| Metric | Labels | Meaning |
|---|---|---|
| `valkeyraft_clients` | | Open connections |
| `valkeyraft_clients_max` | | The limit from `max_clients` |
| `valkeyraft_clients_refused_total` | `reason` | Connections turned away: `limit` is `max_clients`, `handshake` is one that failed before the first command. A TLS handshake that failed, took more than 5 s or gave way to a new one counts there |
| `valkeyraft_requests_total` | `route`, `result` | Answered requests. Route: `read`, `write`, `local`. Result: `ok`, `error`, `loading`, `fenced` (no majority), `denied` (rights), `unknown` |
| `valkeyraft_member_changes_refused_total` | `reason` | `RING ADD`, `PROMOTE`, `REMOVE` and `ADDR` that changed nothing, by the reason in [Change the members](runbook.md#change-the-members). An answer that the end is not known counts nowhere |
| `valkeyraft_write_seconds` | `mode` | Histogram: time of a write as the client sees it, for `async`, `quorum`, `full` |
| `valkeyraft_auth_failures_total` | | Failed sign-ins. A sudden rise: somebody guesses passwords, or a program has an old one |
| `valkeyraft_access_recoveries_total` | | Uses of `recover-access` on this node. Each one should be known to you |
| `valkeyraft_subscribers` | | Clients with a subscription, counted each second |
| `valkeyraft_subscriber_bytes` | | Memory for their output |
| `valkeyraft_subscribers_closed_total` | `reason` | Subscribers that the node closed: `slow`, `memory` (the limit of all), `revoked` (rights), `recovery` (of the backend, or the end of the service of this node) |

## Log lines

The log goes to stderr. Each line that a program should look for has a field `event`. The text of a line can change, the event should not. Useful ones: `start`, `ready`, `not_ready` (again every 30 seconds, with `reason`, and with `marker` while the backend is ahead of the log), `members` (the voters and the peers by the table, at the start and after a change), `peer_up`, `peer_down`, `peer_refused`, `view`, `slow_turn`, `give_way` (this node gives way, and the numbers), `all_give_way` (every node does, so none gains), `backend_rebuild`, `backend_kept`, `foreign_data`, `joining` (what a first start waits for), `birth` (the `uid` of each id, nothing to do), `log_ended` (an error: `lost_log` or `rolled_back`), `change` (the members change), `change_asked` (who orders a change, and which address), `change_ended` (how the order ended; it can be missing when the connection of the user closed first, and the change can still come), `probe` (no new node is at the address of `RING ADD`), `removed` (this node is no member any more), `other_table` (an error: a peer has another list), `two_values`, `tls_reload`, `access_recovered`, `acl_log_long`, `drain`, `stopped`, `fatal`.

The same line from the same place comes at most every 10 seconds, and `suppressed` says how many were left out. The last line of a stop can be missing: the exit code is the proof, not the line.
