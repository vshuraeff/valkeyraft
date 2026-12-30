# Security

How to run a cluster so that only the right people reach it. Who trusts whom, and why, stands in [SECURITY.md](../../SECURITY.md). Read it first.

## In short

1. Put each node and its Valkey on one host, with a Unix socket between them.
2. Set `peer_tls` on all nodes.
3. Set a password for `default`, and make a user of its own for each program.
4. Give the clients a port with TLS and leave out `client_addr`, see [TLS for clients](#tls-for-clients). A port without TLS belongs into a private network or a tunnel.
5. Keep `admin_addr` on a private network.
6. Leave `allow_insecure` empty and `debug_faults` at `false`.
7. Encrypt the volume of `wal_dir` if the data need it. The log holds every write in clear text.

## The alert ValkeyRaftInsecure

The node runs with a protection switched off. The label `part` says which one. It looks at the node file, not at the network: the part can still be protected in another way that the node does not see.

| `part` | What is open | How to close it |
|---|---|---|
| `peers` | Whoever reaches `peer_addr` can speak as a node and change all data. Without `peer_tls` one seed can claim several ids and give a node a false majority | Set `peer_tls`. This needs a stop of all nodes: [the steps](runbook.md#tls-between-nodes-on-and-off) |
| `clients` | Clients may come from outside without a password in the node file | Set `password_file` on all nodes, and remove the part. A new first password needs a stop of all nodes, because nodes with different ones refuse each other. A port with `client_ca` and no `client_addr` also permits the start, but the certificate itself gives no rights and takes none away: see [TLS for clients](#tls-for-clients) |
| `backend` | Whoever reaches Valkey can change the data of this node, and no node sees it | Use a Unix socket, remove the part and restart this node |
| `debug_faults` | A user with every right can cut links and end the node | Set it to `false` and restart this node |

Before each change ask `check_config`. For `backend` and `debug_faults`, restart one node after another as in [Configuration](configure.md#change-a-setting). For `peer_tls` and for a new `password_file`, all nodes stop together, at a time that the owner of the service has agreed to. When the password is there already and only the part has to go, one node after another is enough. If you accept the risk, for example in a closed test network, silence the alert for this part only.

## Ports

| Port | Who must reach it | Protection |
|---|---|---|
| `client_addr` | Your programs, in a private network | Password and rights, all in clear text |
| `client_tls.addr` | Your programs | TLS, password and rights |
| `peer_addr` | The other nodes, nobody else | `peer_tls`, and a firewall |
| `admin_addr` | Prometheus, the load balancer, the operator | None. It shows no key, value or user |
| `feed_listen` | Only the own Valkey, during a load | Loopback, or a network for these two alone |
| Valkey | Only its own node | No port at all, a Unix socket |

## Users and passwords

- `password_file` gives the user `default` its first password. It is the same on every node. Make the file readable for the user of the node only. The file is only the beginning: each node applies all changes of users from the log on top of it, at each start too. `ACL SETUSER default nopass` takes the password away on every node, although the file still has one.
- After the first start, make your own users. A change goes to all nodes by itself.

  ```sh
  client
  ```

  `client` is a [short name of the runbook](runbook.md#the-commands-of-this-page). Type the command in its prompt, and not in the shell, so that the password does not get into the history of the shell. For a program that uses the keys `shop:…`:

  ```
  ACL SETUSER shop on >a-long-random-password ~shop:* &shop:* +@read +@write
  ```

- Keep one administrator with `+@all`, and keep its password in a safe place.
- A change takes effect on each node when that node has applied it. A node that is behind still knows the old rights.
- The log and the backend keep passwords as SHA-256 without a salt. So use long random ones.
- If nobody can sign in any more: [Nobody can sign in](runbook.md#nobody-can-sign-in). Prepare `control_socket` before you need it.
- Whoever is root on a host, or the user of the node, can use `control_socket` to become administrator.

## TLS for clients

It is off unless you set it. Without it, passwords, commands and replies travel in clear text. This port takes clients with TLS 1.2 or 1.3:

```toml
[client_tls]
addr = "0.0.0.0:7443"
cert = "/etc/valkeyraft/server.pem"
key = "/etc/valkeyraft/server.key"
client_ca = "/etc/valkeyraft/client-ca.pem"
```

This table stands below all plain keys of the file, for example at its end.

- **Move without a stop.** Add the table on one node after another and leave `client_addr` in the file. Move the programs to the new port. Then remove `client_addr`, again on one node after another. From then on there is no port without TLS.
- The certificate needs the name that the clients use, and the use as a server. The clients check it against the authorities that they trust.
- With `client_ca`, a client without a certificate of these authorities is turned away. **The certificate itself gives no rights.** It names no user. Each client begins as `default`, with the rights that this user has at that moment, and signs in for others. Without a password in the file these are all rights, as long as no change of users in the log restricts `default` or switches it off. So set `password_file` too, although the node also starts without it when `client_ca` is set and `client_addr` is not.
- At most 128 clients can be in the middle of their handshake. One that does not finish in 5 seconds is turned away. When all 128 places are taken, new clients wait. The oldest handshake gives way to them when it is a second old. `valkeyraft_clients_refused_total{reason="handshake"}` counts the failures. A few come from scanners. A sudden rise means a wrong certificate, or clients that trust another authority.
- It costs memory outside of the other limits: plan about 80 MiB more for 1024 clients.
- Renew it as in [the certificate for clients](runbook.md#the-certificate-for-clients).

## Certificates for the nodes

Each node has a certificate, its key and the file with the authorities that it trusts:

```toml
peer_tls = {cert = "/etc/valkeyraft/node-0.pem", key = "/etc/valkeyraft/node-0.key", ca = "/etc/valkeyraft/ca.pem"}
```

This line belongs above the first `[[members]]` in the file. The rules:

- The DNS name in the certificate is `node-<id>.<cluster_name>.valkeyraft.internal`, for example `node-0.shop.valkeyraft.internal`. It does not have to exist in DNS.
- It is for server **and** client use (`serverAuth`, `clientAuth`).
- The files are PEM. The key has mode 0600 and belongs to the user of the node.
- A certificate for `*.<cluster_name>.valkeyraft.internal` works on every node. But who steals it can speak as every node. Use one certificate for each node.
- The key of the authority stays off the hosts of the nodes.
- Use an authority for this cluster alone. Every certificate that it signs with such a name is a node.

`deploy/make-certs.sh` makes files for a trial. They end after 30 days. Do not use them for real data.

Renew, change the authority, or react to a stolen key: [Certificates](runbook.md#certificates), [Stolen key](runbook.md#stolen-key). There is no list of revoked certificates. Only a change of the authority shuts a key out.

## The backend

- Valkey listens on a Unix socket only (`port 0`), in a directory that only the user of the node can enter. Both processes run as the same user.
- A password in Valkey does not protect it, because the node makes the users there.
- When the node finds a Valkey that others can reach over the network, it ends with an error. It cannot see who uses the port on its own host.
- Never write to Valkey directly. No node sees such a write, and the data of the nodes then differ. Reading is allowed, but one large read makes all writes slow.

## Files

The node and offline commands request mode 0600 for new data files and 0700 for new directories. This includes temporary files, locks, segments, backend records, base files and backups. A umask can remove more rights. Run the commands as the node user.

The start and `check-config` warn about group or other access on `wal_dir`, its `log` directory, `base_dir`, `backup_dir` and regular files directly in them. The check can miss files it cannot inspect. It leaves existing modes and ownership unchanged so it can work with mounted volumes. Check old files, volume access and any additional permissions on the host before use.

| File | Rights |
|---|---|
| `wal_dir`, `base_dir` | Mode 0700 for the node user. Keep files inside at 0600 |
| The node file | It holds no password. Readable for the user of the node |
| `password_file`, the key of `peer_tls` | Mode 0600, the user of the node |
| The directory of `control_socket` | Mode 0700, the user of the node, not shared with Valkey |
| `backup_dir` | A directory with mode 0700 for the user of the node. The node warns when others can write there |
| Backups and their copies, base files, saved backends and copies of `wal_dir` | They hold all data in clear text, the password hashes and rules of all users, and the log of the changes of users. Protect them like the cluster |
