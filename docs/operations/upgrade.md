# Upgrade

To another build of ValkeyRaft, one node after another, while the cluster serves clients. The way back is the same procedure with the old image.

## Before you begin

1. **Compare the two builds.**

   ```sh
   docker run --rm --platform linux/amd64 valkeyraft:1 --version
   docker run --rm --platform linux/amd64 valkeyraft:2 --version
   ```

   The format of the log and the version of the peer protocol must be **the same**. If one of them differs, nodes of the two builds do not speak with each other, or the new one refuses the log. This procedure does not work then, and this guide has none for that case. Do not begin.
2. Read [CHANGELOG.md](../../CHANGELOG.md). Look for changes of the node file and of the backend.
3. Check the node file with the new build. It opens no log and no backend. On a host, if you set `backup_dir`, add its writable mount to this command as in the service.

   ```sh
   docker run --rm --network none -v /etc/valkeyraft:/etc/valkeyraft:ro valkeyraft:2 check-config --config /etc/valkeyraft/node.toml
   ```

   With Compose, use the [short names](runbook.md#the-commands-of-this-page). Set `N` for each node. Check the file in the container with its mounted certificates and backup directory.

   ```sh
   docker run --rm --network none --volumes-from "$(box valkeyraft)" valkeyraft:2 check-config --config /etc/valkeyraft/node.toml
   ```

4. Both images are on every host, the new one and the old one. Without the new one, a node is stopped and cannot start.

   ```sh
   docker image inspect -f '{{.Id}}' valkeyraft:1 valkeyraft:2
   ```

5. No alert is active, and `probe rollout` says `yes` on every node. A cluster that already misses a node is not upgraded.
6. Take a quiet hour. **One person does it.** Nothing holds back a second one who stops another node at the same time.
7. You know how long a node needs to read its log. It is away for that time, and with three nodes there is no margin meanwhile.

The Valkey is not part of this. Its image changes only when the new version of ValkeyRaft names another one. Then follow the notes of that version.

## With Compose

[ci/upgrade.sh](../../ci/upgrade.sh) does the whole procedure. First look at what it would do:

```sh
bash ci/upgrade.sh --dry-run valkeyraft:2 valkeyraft-0 valkeyraft-1 valkeyraft-2
bash ci/upgrade.sh valkeyraft:2 valkeyraft-0 valkeyraft-1 valkeyraft-2
```

For each node it asks `probe rollout`, stops the node, sees that it has ended, starts it with the new image, and waits for a `yes` before it goes to the next one. At the first thing that is not right it ends with code 1 and says why.

| Variable | Meaning | Default |
|---|---|---|
| `COMPOSE_FILE` | The Compose file. The image of a node must be `${VR_IMAGE}` there | `deploy/compose.yaml` |
| `UPGRADE_WAIT_S` | How many seconds a node may take to come back. Set it above the time that a node needs to read its log | `300` |
| `UPGRADE_DRIVER` | A script for nodes that do not run under Compose. The head of `ci/upgrade.sh` says what it must do | None |

**Afterwards, also after an upgrade by hand, set `VR_IMAGE`** where your Compose file reads it, for example in `.env`. Otherwise the next `docker compose up` brings the old image back on all nodes at once.

## By hand

For each node, one after another, with the [short names of the runbook](runbook.md#the-commands-of-this-page):

1. Ask, and go on only after `yes`.

   ```sh
   probe rollout
   ```
2. Stop the node, and prove it.

   ```sh
   node_stop
   wal_info
   node_exit
   ```

   The first line of `wal_info` must be `node: none runs here`, and `node_exit` must say `exited 0`. Look now: the next step removes the old container and its exit code. With 3, 137 or 143, an acknowledged `async` write can be lost. Then find out why before the next node.
3. Put the new image in place and start the node with it.

   On a host, write the new image into `/etc/systemd/system/valkeyraft.service`, in place of `valkeyraft:1`. Then:

   ```sh
   IMAGE=valkeyraft:2
   systemctl daemon-reload
   node_start
   docker inspect -f '{{.Config.Image}}' valkeyraft
   ```

   With Compose, `node_start` is wrong here: it starts the old container with the old image. This makes a new one:

   ```sh
   VR_IMAGE=valkeyraft:2 docker compose up -d --no-build --no-deps "valkeyraft-$N"
   docker inspect -f '{{.Config.Image}}' "$(box valkeyraft)"
   ```

   The last command must print the new image. On a host it can need a second. If it does not, the node is still down: bring the image to this host, and do this step again.
4. Ask until the node is back.

   ```sh
   probe rollout
   ```

   Repeat the question until it says `yes`. As long as it does not, do not touch the next node.
5. Look at `version` and `commit` in `probe status`.

## An upgrade that stopped

The script has ended with code 1, or a node does not come back. The cluster still serves with the others.

1. **Stop nothing more.**
2. Which build runs where? `probe status` shows `commit` of the node, and `peers[].build` of the others.
3. Read the lines of `probe rollout` and the reason word of the node that is not ready: [Not ready](runbook.md#not-ready).

   | What you see | What to do |
   |---|---|
   | `starting`, and the read bytes grow | Wait. The limit of the script was too short |
   | The node ends again and again | Read the line with `fatal`. Then go back for this node |
   | `peer_refused` with `protocol`, `level` or `profile` | The builds do not fit. Go back for this node |

4. **Go back.** The same procedure with the old image, for the nodes that have the new one:

   ```sh
   bash ci/upgrade.sh valkeyraft:1 valkeyraft-0
   ```

   The script asks `probe rollout` first. If the node is down or not ready, the answer is no, and the script ends. Then do it by hand: ask **another** node with `probe rollout --without` and the id of this one, and after a yes continue at step 2 of [By hand](#by-hand) with the old image. After a no, do not stop it: [Stop here and ask](runbook.md#stop-here-and-ask). The directory stays as it is.

## Never

- Never upgrade two nodes at once.
- Never go on after a no, because "it is only a warning". Two nodes away of three is no service.
- Never empty a directory or a backend for an upgrade.
