# Changelog

This file has the form of [Keep a Changelog](https://keepachangelog.com/en/1.1.0/). The versions follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html). For ValkeyRaft this means:

- **major**: another backend profile, a cluster level that is no longer supported, or a setting that is gone;
- **minor**: a new cluster level or a new feature;
- **patch**: none of these.

Each version begins with the same three fields:

- **Cluster levels**: the first and the last level that this build can run. Nodes can work together only on a level that all of them can run.
- **Backend profile**: the name of the profile and the version of Valkey. Nodes with different profiles refuse each other, and a node refuses a backend that does not pass its checks.
- **Upgrade notes**: what to do before, while and after the nodes change, and from which versions this is possible. "None" when there is nothing to do.

After them come the changes, under Added, Changed, Deprecated, Removed, Fixed and Security.

## [Unreleased]

## [0.1.0] - 2026-12-30

- **Cluster levels**: 1 to 1.
- **Backend profile**: `amd64-nofma v1`, with Valkey 9.2.2.
- **Upgrade notes**: this is the first version, so there is none to upgrade from. A node does not read the log of a build with another log format, and nothing converts one.

### Added

- A cluster of 3 to 63 data nodes. Each one takes reads and writes, and all apply the writes in one order.
- Two data nodes and an arbiter as a cluster: the loss of one of the three stops neither reads nor writes of the others.
- `RING ADD`, `RING PROMOTE`, `RING REMOVE` and `RING ADDR` change the members while the cluster serves.
- `give_way` for a node that is far from the others and rarely writes: their writes do not wait for its round trip.
- The write modes `quorum`, `full` and `async` for each connection, and `RING SYNC` for reads that see earlier writes of other nodes.
- Transactions with `WATCH`, blocking commands, Lua scripts with limits, pub/sub, client tracking, `MONITOR`, users and ACL rules.
- Mutual TLS between nodes, and TLS for clients with or without client certificates. Certificates change while a node runs.
- A planned stop that loses no acknowledged write when it ends with exit code 0.
- Each data node takes files of its data by itself and cuts its log to them, so the log does not grow for ever.
- An image for `linux/amd64` with each release, the same one in the GitHub Container Registry and on Docker Hub.
- Health, state and metrics over HTTP, alert rules for Prometheus and a dashboard for Grafana.
- The commands `check-config`, `probe`, `wal-info` and `recover-access`.
- A demo cluster for Docker Compose, and a script that moves the nodes of a cluster to another image one after another.

### Security

- The limits of Lua scripts, and the check of the rights of the user who runs one, have tests, but no independent review yet. Until then, give scripts only to [users whom you trust](SECURITY.md#clients).
