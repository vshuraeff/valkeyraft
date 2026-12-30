//! whom an ACL write closes (decisions B6): the rule of valkey 9.2.2, case by case, on a valkey container
//! and on a node.

use valkeyraft_check::cluster::ClusterOpts;

use super::auth::Native;
use super::pubsub::{F, Raw};
use super::start;
use super::subscribers::closed;

/// before each case: user `u` has the channel a, user `w` the channel c, role `r` has a, role `q` has
/// c and nobody has a role
const FRESH: [&str; 6] = [
    "ACL DELUSER u w",
    "ACL DELROLE r q",
    "ACL SETUSER u on >fixture-pw +@all ~* resetchannels &a",
    "ACL SETUSER w on >fixture-pw +@all ~* resetchannels &c",
    "ACL SETROLE r +@all ~* resetchannels &a",
    "ACL SETROLE q +@all ~* resetchannels &c",
];

const AS_U: &str = "AUTH u fixture-pw";
const AS_W: &str = "AUTH w fixture-pw";

/// what the administrator does first, what the subscriber does, and the writes that follow, each in a case
/// of its own. commands are separated by " ; "
type Cases = (
    &'static str,
    &'static [&'static str],
    &'static [&'static str],
);

/// in RESP2 and RESP3
const OWN: &[Cases] = &[
    (
        "",
        &[AS_W, "SUBSCRIBE c"],
        &[
            "ACL SETUSER w",
            "ACL SETUSER w +get",
            "ACL SETUSER w &c",
            "ACL SETUSER w &d",
            "ACL SETUSER w resetchannels &c",
            "ACL SETUSER w resetchannels &c*",
            "ACL SETUSER w resetchannels &[a-c]",
            "ACL SETUSER w resetchannels &[^a-c]",
            "ACL SETUSER w resetchannels &C",
            "ACL SETUSER w resetchannels",
            "ACL SETUSER w resetchannels ; ACL SETUSER w &c",
            "ACL SETUSER w allchannels",
            "ACL SETUSER w allchannels ; ACL SETUSER w resetchannels &d",
            "ACL SETUSER w reset",
            "ACL SETUSER w reset on >fixture-pw +@all ~* &c",
            "ACL SETUSER w off",
            "ACL SETUSER w -@all",
            "ACL SETUSER w resetkeys resetpass",
            "ACL SETUSER w resetchannels (+get ~x &c)",
            "ACL SETUSER w resetchannels (+get ~x &d)",
            "ACL SETUSER w (+get ~x &z) ; ACL SETUSER w clearselectors",
            "ACL SETUSER w resetchannels nonsense",
            "ACL SETUSER w resetchannels role=q",
            "ACL SETUSER w resetchannels role=r",
            "ACL SETUSER w resetchannels role=none",
            "ACL SETUSER u resetchannels",
            "ACL SETROLE q resetchannels",
            "ACL DELROLE q",
            "ACL DELUSER u",
            "ACL DELUSER none",
            "ACL DELUSER w",
            "ACL DELUSER u none w",
            "MULTI ; ACL SETUSER w resetchannels ; EXEC",
            "MULTI ; ACL SETUSER w resetchannels nonsense ; EXEC",
            "MULTI ; ACL DELUSER w ; EXEC",
            "MULTI ; ACL SETUSER w resetchannels ; DISCARD",
            "WATCH k ; SET k v ; MULTI ; ACL SETUSER w resetchannels ; EXEC",
        ],
    ),
    (
        "ACL SETUSER w &p* &[ab]?",
        &[AS_W, "PSUBSCRIBE c p* [ab]?"],
        &[
            "ACL SETUSER w +get",
            "ACL SETUSER w resetchannels &c &p* &[ab]?",
            "ACL SETUSER w resetchannels &c* &p* &[ab]?",
            "ACL SETUSER w resetchannels &c &p** &[ab]?",
            "ACL SETUSER w resetchannels &c &p* &[ba]?",
            "ACL SETUSER w resetchannels &c &p* ; ACL SETUSER w &[ab]?",
            "ACL SETUSER w allchannels",
        ],
    ),
    (
        "ACL SETUSER w &p* &[ab]? &\\*\\",
        &[AS_W, "SUBSCRIBE p1 a1 *\\", "SSUBSCRIBE p2 c"],
        &[
            "ACL SETUSER w +get",
            "ACL SETUSER w resetchannels &p? &c &a1 &\\*\\",
            "ACL SETUSER w resetchannels &p1 &c &a1 &\\*\\",
            "ACL SETUSER w resetchannels &p* &c &a1 &\\*",
            "ACL SETUSER w resetchannels &p* &c &a[^1 &\\*\\",
            "ACL SETUSER w resetchannels &p* &c &a[1 &\\*\\",
        ],
    ),
    // valkey compares a subscribed pattern with strcmp
    (
        "",
        &[AS_W, "PSUBSCRIBE c\0x"],
        &["ACL SETUSER w +get", "ACL SETUSER w resetchannels &c*"],
    ),
    (
        "ACL SETUSER w &c*",
        &[AS_W, "SUBSCRIBE c\0x", "SSUBSCRIBE c\0\n"],
        &["ACL SETUSER w +get", "ACL SETUSER w resetchannels &c &d*"],
    ),
    // what is left after an UNSUBSCRIBE is judged, and nothing else
    (
        "ACL SETUSER w &d",
        &[AS_W, "SUBSCRIBE c d", "PSUBSCRIBE d", "UNSUBSCRIBE c"],
        &[
            "ACL SETUSER w resetchannels &d",
            "ACL SETUSER w resetchannels &d*",
            "ACL SETUSER w resetchannels &c",
        ],
    ),
    (
        "",
        &[AS_U, "SUBSCRIBE a", "RESET", AS_W, "SUBSCRIBE c"],
        &["ACL SETUSER w resetchannels", "ACL SETUSER u resetchannels"],
    ),
    (
        "",
        &[AS_W, "SUBSCRIBE c", "UNSUBSCRIBE"],
        &["ACL SETUSER w resetchannels", "ACL DELUSER w"],
    ),
    // signed in as another user when nothing is left
    (
        "",
        &[AS_U, "SUBSCRIBE a", "UNSUBSCRIBE a", AS_W],
        &["ACL SETUSER w &d", "ACL SETUSER u resetchannels"],
    ),
    (
        "",
        &[AS_U, "SUBSCRIBE a", "UNSUBSCRIBE a", AS_W, "SSUBSCRIBE c"],
        &["ACL SETUSER w &d", "ACL SETUSER w resetchannels &a"],
    ),
    // everything comes from roles
    (
        "ACL SETUSER w resetchannels role=q",
        &[AS_W, "SUBSCRIBE c"],
        &[
            "ACL SETUSER w",
            "ACL SETUSER w &d",
            "ACL SETUSER w role=r",
            "ACL SETUSER w resetroles",
            "ACL SETUSER w resetroles &c",
            "ACL SETUSER w resetroles role=r",
            "ACL SETROLE q",
            "ACL SETROLE q &d",
            "ACL SETROLE q resetchannels &c*",
            "ACL SETROLE q resetchannels &d",
            "ACL SETROLE q resetchannels (+get ~x &c)",
            "ACL SETROLE q resetchannels nonsense",
            "ACL SETROLE q allchannels",
            "ACL SETROLE q -@all",
            "ACL SETROLE r resetchannels",
            "ACL DELROLE q",
            "ACL DELROLE r",
            "MULTI ; ACL SETROLE q resetchannels ; EXEC",
        ],
    ),
    (
        "ACL SETUSER w role=q ; ACL SETROLE q allchannels",
        &[AS_W, "SUBSCRIBE c zz", "PSUBSCRIBE z*"],
        &[
            "ACL SETUSER w +get",
            "ACL SETUSER w resetchannels",
            "ACL SETUSER w resetroles",
            "ACL SETROLE q resetchannels &c",
            "ACL SETROLE q resetchannels &zz &z*",
        ],
    ),
];

/// subscribed as one user and signed in as another, which RESP2 does not allow
const SWITCHED: &[Cases] = &[
    (
        "",
        &[AS_U, "SUBSCRIBE a", AS_W],
        &[
            "ACL SETUSER w",
            "ACL SETUSER w +get",
            "ACL SETUSER w off",
            "ACL SETUSER w &c",
            "ACL SETUSER w &d",
            "ACL SETUSER w &a",
            "ACL SETUSER w resetchannels",
            "ACL SETUSER w resetchannels &a",
            "ACL SETUSER w allchannels",
            "ACL SETUSER w (+get ~x &z)",
            "ACL SETUSER w (+get ~x &a)",
            "ACL SETUSER w clearselectors",
            "ACL SETUSER w nonsense",
            "ACL SETUSER w role=r",
            "ACL SETUSER w role=q",
            "ACL SETUSER u resetchannels",
            "ACL SETROLE q +get",
            "ACL DELUSER u",
            "ACL DELUSER w",
            "MULTI ; ACL SETUSER w ; EXEC",
            "WATCH k ; SET k v ; MULTI ; ACL SETUSER w ; EXEC",
        ],
    ),
    (
        "",
        &[AS_U, "PSUBSCRIBE a", AS_W],
        &["ACL SETUSER w", "ACL SETUSER w &a*", "ACL SETUSER w &a"],
    ),
    (
        "",
        &[AS_U, "SSUBSCRIBE a", AS_W],
        &["ACL SETUSER w", "ACL SETUSER w &a*"],
    ),
    (
        "",
        &[AS_U, "SUBSCRIBE a", "HELLO 3 AUTH w fixture-pw"],
        &["ACL SETUSER w", "ACL SETUSER u resetchannels"],
    ),
    (
        "",
        &[AS_U, "SUBSCRIBE a", AS_W, AS_U],
        &[
            "ACL SETUSER w",
            "ACL SETUSER u",
            "ACL SETUSER u resetchannels",
        ],
    ),
    (
        "",
        &[AS_U, "SUBSCRIBE a", AS_W, "SUBSCRIBE c", "UNSUBSCRIBE a"],
        &["ACL SETUSER w", "ACL SETUSER w resetchannels &a"],
    ),
    (
        "",
        &[AS_U, "SUBSCRIBE a", "MULTI", AS_W, "EXEC"],
        &["ACL SETUSER w", "ACL SETUSER u resetchannels"],
    ),
    // a user without any channel pattern has none to lose
    (
        "ACL SETUSER w resetchannels",
        &[AS_U, "SUBSCRIBE a", AS_W],
        &[
            "ACL SETUSER w",
            "ACL SETUSER w &d",
            "ACL SETUSER w &d ; ACL SETUSER w",
        ],
    ),
    // nor has one whose patterns are all those of a role it keeps
    (
        "ACL SETUSER w resetchannels role=q",
        &[AS_U, "SUBSCRIBE a", AS_W],
        &[
            "ACL SETUSER w",
            "ACL SETUSER w &d",
            "ACL SETUSER w role=r",
            "ACL SETUSER w resetroles",
            "ACL SETUSER w resetroles role=q",
            "ACL SETUSER w resetroles role=r",
            "ACL SETROLE q",
            "ACL SETROLE q nonsense",
            "ACL SETROLE q &a",
            "ACL SETROLE r",
            "ACL DELROLE q",
            "ACL DELROLE r",
        ],
    ),
    (
        "ACL SETROLE q resetchannels ; ACL SETUSER w resetchannels role=q",
        &[AS_U, "SUBSCRIBE a", AS_W],
        &[
            "ACL SETUSER w resetroles",
            "ACL SETROLE q",
            "ACL SETROLE q &a",
        ],
    ),
];

/// how many clients go through the cases at once, each with users and roles of its own
const WORKERS: usize = 16;

/// the words of a command with the users and roles of `worker`
fn words(command: &str, worker: usize) -> Vec<String> {
    let own = |word: &str| match word {
        "u" | "w" | "r" | "q" | "role=r" | "role=q" => format!("{word}{worker}"),
        word => word.into(),
    };
    command.split(' ').map(own).collect()
}

async fn send(raw: &mut Raw, command: &str, worker: usize) {
    let words = words(command, worker);
    raw.send(&words.iter().map(String::as_str).collect::<Vec<_>>())
        .await;
}

async fn call(raw: &mut Raw, command: &str, worker: usize) -> F {
    send(raw, command, worker).await;
    raw.frame().await
}

/// each case: the replies to its writes, which go to `writer`, and whether the subscriber at `addr` is
/// still there
async fn rows(writer: &str, addr: &str) -> Vec<(String, Vec<F>)> {
    let share = |worker| rows_of(writer.to_string(), addr.to_string(), worker);
    let workers: Vec<_> = (0..WORKERS)
        .map(|worker| tokio::spawn(share(worker)))
        .collect();
    let mut rows = Vec::new();
    for worker in workers {
        rows.extend(worker.await.expect("worker"));
    }
    // a subscriber that signs in inside a transaction is closed when any ACL write is applied
    // meanwhile (B6), so these cases have no others beside them
    rows.extend(share(WORKERS).await);
    rows
}

/// the share of `worker`: every case whose number is `worker` modulo WORKERS, and for WORKERS itself
/// those with a transaction of the subscriber
async fn rows_of(writer: String, addr: String, worker: usize) -> Vec<(String, Vec<F>)> {
    let mut admin = Raw::open(&writer, false).await;
    let mut beside = Raw::open(&addr, false).await;
    // an answer after the last write is done with the subscribers at `addr`
    let last: &[&str] = match writer == addr {
        true => &["GET", "k"],
        false => &["RING", "SYNC"],
    };
    let mut rows = Vec::new();
    let mut number = 0;
    for (resp3, cases) in [(false, OWN), (true, OWN), (true, SWITCHED)] {
        for (first, subscriber, writes) in cases {
            for write in *writes {
                number += 1;
                let share = if subscriber.contains(&"MULTI") {
                    WORKERS
                } else {
                    number % WORKERS
                };
                if share != worker {
                    continue;
                }
                let first = first.split(" ; ").filter(|command| !command.is_empty());
                for command in FRESH.into_iter().chain(first) {
                    let reply = call(&mut admin, command, worker).await;
                    assert!(!matches!(reply, F::Error(_)), "{command}: {reply:?}");
                }
                beside.call(last).await;
                let mut client = Raw::open(&addr, resp3).await;
                for command in *subscriber {
                    send(&mut client, command, worker).await;
                }
                assert!(!closed(&mut client).await, "{subscriber:?}");
                let mut replies = Vec::new();
                for command in write.split(" ; ") {
                    replies.push(call(&mut admin, command, worker).await);
                }
                let done = beside.call(last).await;
                assert!(!matches!(done, F::Error(_)), "{done:?}");
                let state = if closed(&mut client).await {
                    "closed"
                } else {
                    "open"
                };
                replies.push(F::Simple(state.into()));
                let title = format!("RESP3 {resp3}, {}: {write}", subscriber.join(", "));
                rows.push((title, replies));
            }
        }
    }
    rows
}

/// writes through node 0 close the subscribers of node `subscribers` that valkey closes, and no other
async fn closes_as_valkey(subscribers: usize) {
    let cluster = start(ClusterOpts::default()).await;
    let valkey = {
        let native = Native::start(cluster.run_lock()).await;
        rows(&native.addr(), &native.addr()).await
    };
    let node = rows(&cluster.addr(0), &cluster.addr(subscribers)).await;
    assert_eq!(valkey.len(), node.len());
    let mut differ = Vec::new();
    for ((case, valkey), (_, node)) in valkey.iter().zip(&node) {
        println!("{case}: {valkey:?}");
        if valkey != node {
            differ.push(format!("{case}: valkey {valkey:?}, node {node:?}"));
        }
    }
    assert!(differ.is_empty(), "{}", differ.join("\n"));
}

/// B6: SETUSER, SETROLE, DELUSER and DELROLE, also refused ones and in a transaction, close the
/// subscribers that valkey closes and no other
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b6_acl_writes_close_the_subscribers_valkey_closes() {
    closes_as_valkey(0).await;
}

/// the same on a node where no client waits for the outcome of the write
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b6_acl_writes_close_the_same_subscribers_on_another_node() {
    closes_as_valkey(1).await;
}
