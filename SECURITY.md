# Security

## Report a vulnerability

Please report a vulnerability in private, with [this form](https://github.com/vshuraeff/valkeyraft/security/advisories/new). It is also on the page of this repository on GitHub: open the tab **Security** and choose **Report a vulnerability**. Only you and the maintainers can read such a report. Do not open an issue or a pull request for it.

Say which version or commit you used, how the nodes were configured, and what an attacker needs and gets. Steps that show the problem help most. Leave passwords and real data out.

If the form is not there, open an issue that only asks for a private contact, without details. It does not matter which of the forms for issues you use for that.

## Supported versions

0.1.0 is the first version. Repairs go to the branch `master` and into the next version. Older versions get none.

ValkeyRaft accepts one version of Valkey, 9.2.2. So a security update of Valkey needs a new version of ValkeyRaft.

## Who trusts whom

How to set up what this section asks for stands in the [operator guide](docs/operations/security.md).

The nodes of a cluster protect the data against nodes that stop and links that fail. They do not protect it against a node that lies.

### Other nodes

**A node trusts every other node of its cluster fully.** Another node can put any command into the log, and every node then runs it on its data. So who controls one node, or its key, controls the data of all nodes.

- **Without `peer_tls`**, a node does not prove who it is. Whoever reaches `peer_addr` can speak as a node. One seed can claim several node ids and give a node a false majority. The first host that reaches a new node (`join = true`) can give it a false cluster. The node keeps that cluster in its log, and the right one then refuses it: only a start with an empty `wal_dir` helps. Strangers can also take all 64 places that a node without a majority, or a new one, has for nodes that it does not know, and so keep a new node out. Use `peer_tls` to verify each id. A node refuses to start in this state outside of loopback, unless `allow_insecure` names `"peers"`. Do that only on a network where you trust every host.
- **With `peer_tls`**, both sides show a certificate before they exchange anything else (TLS 1.3). The name in the certificate holds the name of the cluster and the id of the node. A wildcard certificate is accepted as well. Its owner can speak as every node.
- **When a key is stolen**, make a new certificate authority with a new key, give every node a new certificate, remove the old authority everywhere, and then restart the nodes one after another. A connection that was opened with the old certificate can stay open until a restart. The [runbook](docs/operations/runbook.md#stolen-key) has the steps. This does not undo what was written with the stolen key. To remove the node from the cluster is not enough: a removal does not take its certificate away, and with it a thief can still speak to a new node, and to a node without a majority whose old table does not know the id of the certificate yet. The password in the node file is no barrier there. A removed voter also keeps all rights of a node until every voter that stays has the log up to the end of the last ring of the removed one. While one of them is down, this has no limit. Until then a thief can read all data, write, and end the log of another node for good. Only the new authority and the restarts shut the thief out.

### The backend

**A node trusts its backend, and the backend trusts whoever reaches it.** A write that goes to the backend directly is not in the log. No node notices it, and the data of the nodes then differ.

- A password on the backend does not help, because the node creates the users of the clients there.
- Use a Unix socket in a directory that only the node and its backend can enter. The demo in `deploy/` does this.
- When the node opens a backend that others can reach over a network, it ends with an error, unless `allow_insecure` names `"backend"`. It does not see who can open the port on its own host.

### Clients

A client can do what the ACL rules of its user permit.

- **Without a password in the node file the user `default` begins with no password and every right.** A node refuses to start with such a file outside of loopback, unless `allow_insecure` names `"clients"`, or `[client_tls]` with `client_ca` is the only listener for clients. Then a client with a certificate from that authority has every right, as long as no ACL change in the log restricts the user `default`. The certificate itself gives no rights. It checks the file, and not what `ACL SETUSER` has changed since: `nopass` takes the password away on every node, and no start is refused for it.
- **The node file does not undo a change of the user `default`.** Each node begins with the user of the file and applies all ACL changes in the log on top, at each start too. So do not count on another password in the file, or on none, to bring lost access back. Use `valkeyraft recover-access`, see [The host](#the-host). It needs `control_socket`, and a node that is ready and has contact with a majority.
- **At `client_addr` passwords, commands and replies travel in clear text.** Use `[client_tls]` instead, or a private network. A node starts with a password and an open `client_addr`, and only warns.
- **At `[client_tls]`** the node shows its certificate, and clients check it against their own roots. With `client_ca` a client has to show a certificate from that authority before it can send a command. The certificate does not name a user, so `AUTH` and the ACL rules stay as they are. About once a minute the node looks for changed files. It takes a valid pair, and a valid `client_ca`, for new connections. When a new file is not valid, the one before it stays in use, and the log says so. A change closes no open connection: to end the access of a certificate that you no longer trust, restart the node after the change.
- **A user with every right** can read, change and delete all data on all nodes, change users and their rights, and watch the commands of other clients with `MONITOR`. Such a user can also change the members with `RING ADD`, `PROMOTE`, `REMOVE` and `ADDR`: a node that is added gets all data, and `REMOVE` can take the voters away one after another down to the last. **Without `peer_tls` such a user can make any host a node.** From `RING ADD` on, or when `RING ADDR` gives it the address of a voter, that host can get all data, write any command and end the logs of the other nodes for good. It stays a node when the rights of the user are gone. `RING ADD` makes the node open one connection at a time to an address that the user chooses. The answer only says whether a peer of ValkeyRaft is there, and `cannot reach` always takes 5 seconds, so its delay does not show why. `RING ADDR` asks nothing first, and then every node dials the address again and again. With a host that answers for it, such a user can also use up all ids with `RING ADD` and `REMOVE`, and then no node can be added any more. When `debug_faults` is true in the node file, such a user can cut links between nodes and end the node too. Keep it false.
- **Lua scripts are for users whom you trust.** The limits of time and memory of a script, and the check of the rights of the user who runs it, have tests, but no independent review yet. A node runs a script only for a user with every right, because the backend does not run it with the rights of that user. The user `default` is such a user until you change it. Give each program a user with only the rights that it needs. `-@scripting` takes the script commands from a user with every right, but a user who may still use `ACL SETUSER` can give them back to itself. A report about scripts is welcome like any other: see [Report a vulnerability](#report-a-vulnerability).
- **Rights do not limit load.** A user who may write can fill the disk and the memory of every node, because there is no limit for the data. The log is cut, but only up to a file with all the data. One slow command delays the writes on every node. The settings `max_clients`, `request_memory_mb` and `subscriber_memory_mb` limit what the clients of one node hold, and not all of the memory of the process.
- **A change of rights needs time.** It holds on a node when that node has applied it. A node that is behind still uses the old rights. A client that is not signed in cannot sign in at a node that is not ready or has no majority.


### The admin port

`admin_addr` is off unless you set it. It has no sign-in and no TLS, and it changes nothing. It shows the state and the counters of the node, the ids of the nodes and the name of the cluster. It shows no key, no value, no user and no address of a client. When a backend holds data that are not from this node, it also shows their number of keys and the names of their function libraries. Keep it on a private network.

### The host

- **Nothing on the disk is encrypted.** The log holds every write in clear text. Use an encrypted volume if you need one.
- **An arbiter has no backend and no clients, but its log holds recent writes and the ACL changes.** Protect its host and its `wal_dir` like those of a data node.
- **Passwords of users** are in the log, in the backend, in the base files and in each backup as SHA-256 hashes without a salt, with the rules of all users and the log of their changes. So a copy of a backup gives them away too. Choose long random passwords. A password that was typed in the wrong place of `ACL SETUSER`, for example as the name of the user or as a pattern, can be stored in clear text. Change such a password.
- **Keep the data private to the node user.** The node and offline commands create data files with mode 0600 and directories with mode 0700. The umask can restrict these modes further. They leave existing permissions unchanged. Check old files and mounted directories before you start. See [Files](docs/operations/security.md#files).
- **`control_socket`** is off unless you set it. The user of the node and root can use it to give the user `default` every right, and a new password or none. The node refuses a socket directory that others can enter, or that is the directory of the backend socket.
- **`deploy/make-certs.sh`** makes certificates for a trial. Do not use them for real data.
