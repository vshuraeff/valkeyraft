//! nodes that come and go, on the real actor and over memory backends

use serde_json::Value as Json;
use valkeyraft_core::ConfigRefusal;
use valkeyraft_proto::{Kind, Op};

use super::*;
use crate::api::{ChangeEnd, REMOVED};
use crate::wal::tests::until_free;

/// for one step of a cluster. a ring change takes 16384 slots, and the nodes share the host with other tests
pub(super) const LONG: Duration = Duration::from_secs(120);
/// a node that serves may give up the slot of an order when a lease runs out just then. so often at least it gets the
/// order again, also when that takes more than LONG
const GIVEN_UP: usize = 50;

impl Cluster {
    /// a node with this id that nobody has added yet. its place
    pub(super) async fn comes(&mut self, id: u16) -> usize {
        self.comes_as(id, false).await
    }

    pub(super) async fn comes_as(&mut self, id: u16, arbiter: bool) -> usize {
        let (mut config, wal) = config(id, String::new()).await;
        (config.join, config.arbiter) = (true, arbiter);
        let first = &self.nodes[0].config;
        (config.suspect_ms, config.lease_ms) = (first.suspect_ms, first.lease_ms);
        // without an address of its own table it believes no refusal
        let members = self.nodes.iter().map(|node| &node.config);
        config.peer_addrs = members
            .map(|member| (member.node_id.to_string(), member.peer_addr.clone()))
            .collect();
        self.nodes.push(Node::start(config, wal).await);
        self.nodes.len() - 1
    }

    /// the process of the node ends as in a crash, and its directory stays
    pub(super) async fn stops(&mut self, node: usize) {
        self.nodes[node]._tasks.shutdown().await;
        let config = &self.nodes[node].config;
        until_free(&config.wal_dir);
        // its transport only tells its own tasks to stop, and one of them holds the listener
        let until = Instant::now() + LONG;
        while let Err(error) = TcpListener::bind(&config.peer_addr).await {
            assert!(Instant::now() < until, "{}: {error}", config.peer_addr);
            sleep(Duration::from_millis(1)).await;
        }
    }

    pub(super) async fn starts(&mut self, node: usize) {
        let old = self.nodes.remove(node);
        let new = Node::start(old.config, old.wal).await;
        self.nodes.insert(node, new);
    }

    /// a node whose disk holds a write to the log for longer than its lease has to refuse, and to do what it is told
    /// once the disk is fast enough again. so an order goes to a node that serves, and only an order that such a node
    /// gave up counts. a disk that is that slow for good shows as a node that does not serve
    async fn order(&self, node: usize, op: Op) -> ChangeEnd {
        let until = Instant::now() + LONG;
        let (mut open, mut given_up, mut pending) = (false, 0, None);
        let status = &self.nodes[node].status;
        let again = |given_up| given_up < GIVEN_UP || Instant::now() < until;
        loop {
            self.until(node, "a node that serves", |shown| {
                shown["reason"].is_null()
            })
            .await;
            let (reply, end) = oneshot::channel();
            let op = op.clone();
            let order = Request::Change { op, reply };
            assert!(self.nodes[node].requests.send(order).await.is_ok());
            let end = gets(status, "the end of the order", end).await;
            match end.expect("an actor") {
                // it is not in the log, so it can be ordered again. a debug build can need seconds for one step up to
                // the new ring, and then a lease runs out or a slot is revoked
                ChangeEnd::Closed(_) | ChangeEnd::Void(_) if again(given_up) => given_up += 1,
                // by the last heartbeats of the voters. one that lives can be late with its own, or still hear a node
                // that has just stopped
                ChangeEnd::Refused(
                    ConfigRefusal::HeardBy { .. } | ConfigRefusal::NoMajority(_),
                ) if again(given_up) => {
                    given_up += 1;
                }
                // the change before it has its way to go
                ChangeEnd::Wrong("pending", _)
                    if Instant::now()
                        < pending
                            .get_or_insert_with(|| Patience::new(status, LEAD, LONG))
                            .until() => {}
                // the lease of the node ran out while the change was open
                ChangeEnd::Unknown if again(given_up) => {
                    (open, given_up, pending) = (true, given_up + 1, None);
                }
                ChangeEnd::Wrong("id" | "not_member", _)
                | ChangeEnd::Refused(ConfigRefusal::NotLearner)
                    if open =>
                {
                    return ChangeEnd::Done {
                        epoch: 0,
                        start: 0,
                        unheard: Vec::new(),
                        arbiter: None,
                        uncovered: None,
                    };
                }
                end => return end,
            }
            sleep(Duration::from_millis(20)).await;
        }
    }

    async fn adds(&self, by: usize, node: usize) {
        let Config {
            node_id, peer_addr, ..
        } = &self.nodes[node].config;
        let add = Op::Add {
            id: *node_id,
            addr: peer_addr.clone(),
            kind: Kind::Data,
        };
        let end = self.order(by, add).await;
        assert!(matches!(end, ChangeEnd::Done { .. }), "{end:?}");
    }

    /// gives a node its vote as soon as it is near enough
    async fn promotes(&self, by: usize, node: usize) {
        let named = |shown: &Json| shown["uid"].is_string();
        let uid = self.until(node, "its uid", named).await["uid"].take();
        let uid = uid.as_str().unwrap();
        let promote = Op::Promote {
            id: self.nodes[node].config.node_id,
            uid: u64::from_str_radix(uid, 16).unwrap(),
        };
        let until = Instant::now() + LONG;
        loop {
            match self.order(by, promote.clone()).await {
                ChangeEnd::Done { .. } => return,
                end => assert!(Instant::now() < until, "{end:?}"),
            }
            sleep(Duration::from_millis(50)).await;
        }
    }

    fn shown(&self, node: usize) -> Json {
        serde_json::from_str(&self.nodes[node].status.json()).unwrap()
    }

    /// waits until the node shows this, and gives what it shows then
    async fn until(&self, node: usize, what: &str, shows: impl Fn(&Json) -> bool) -> Json {
        let until = Instant::now() + LONG;
        loop {
            let shown = self.shown(node);
            if shows(&shown) {
                return shown;
            }
            assert!(Instant::now() < until, "not in time, {what}: {shown:#}");
            sleep(Duration::from_millis(10)).await;
        }
    }

    pub(super) async fn says(&self, node: usize, reason: &str) -> Json {
        self.until(node, reason, |shown| shown["reason"] == reason)
            .await
    }

    /// the node has applied all that the first one has now
    async fn follows(&self, node: usize, first: usize) {
        let there = self.shown(first)["applied"].as_u64();
        let all = |shown: &Json| shown["applied"].as_u64() >= there;
        self.until(node, "the slots of the others", all).await;
    }
}

/// the last write of this client gets to so many others and to no more. one in a long step comes later
async fn has_replicas(client: &mut Client, count: usize) {
    let until = Instant::now() + LONG;
    loop {
        let answer = client.call("WAIT 3 200").await;
        let there: usize = str::from_utf8(&answer[1..2]).unwrap().parse().unwrap();
        assert!(
            there <= count && Instant::now() < until,
            "{there} of {count}"
        );
        if there == count {
            return;
        }
    }
}

fn voters(info: &Bytes) -> Vec<u16> {
    let info = str::from_utf8(info).unwrap();
    let ids = info.lines().find_map(|line| line.strip_prefix("voters:"));
    ids.unwrap()
        .split(',')
        .map(|id| id.parse().unwrap())
        .collect()
}

/// an arbiter carries the writes of one master alone, also after a start of its own, and gives no client an answer
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_arbiter_carries_the_writes_while_a_master_is_stopped() {
    let mut cluster = Cluster::dual().await;
    for master in [0, 1] {
        cluster.is_ready(master).await;
    }
    let ready = |shown: &Json| shown["ready"] == true;
    let shown = cluster.until(2, "ready", ready).await;
    assert_eq!(
        (&shown["role"], &shown["applied"]),
        (&"arbiter".into(), &Json::Null)
    );
    let mut client = cluster.client(0).await;
    client.write("RPUSH list a").await;
    let until = Instant::now() + LONG;
    loop {
        let members = client.call("RING MEMBERS").await;
        let members = String::from_utf8_lossy(&members);
        let line = members.lines().find(|line| line.starts_with("id=2 "));
        let line = line.expect("a line of the arbiter");
        assert!(line.contains("kind=arbiter state=voter"), "{line}");
        assert!(line.contains(" applied=-1 "), "{line}");
        if line.contains(" lag=0 ") {
            break;
        }
        assert!(Instant::now() < until, "{line}");
        sleep(Duration::from_millis(20)).await;
    }

    cluster.stops(2).await;
    cluster.starts(2).await;
    cluster.until(2, "ready again", ready).await;
    cluster.stops(1).await;
    client.write("RPUSH list b").await;
    // what was answered before both ends is there
    assert_eq!(
        client.call("LPOP list").await,
        b"*2\r\n$4\r\nlist\r\n$1\r\na\r\n".as_slice()
    );
    let arbiter = &cluster.nodes[2];
    for request in [Request::Info, Request::Check] {
        let (reply, answer) = oneshot::channel();
        assert!(arbiter.requests.send(request(reply)).await.is_ok());
        let answer = answer.await.unwrap();
        assert!(answer == LOADING || answer.starts_with(b"$"), "{answer:?}");
    }
    cluster.until(2, "it still runs", ready).await;

    for node in [0, 2] {
        cluster.stops(node).await;
    }
    for node in &cluster.nodes {
        offline_tools_read(&node.config);
    }
}

/// the tools have no node file, so the log has to say that one of the first members is an arbiter. a backup counts for
/// the log of a master alone
fn offline_tools_read(config: &Config) {
    let (opens, info) = crate::wal_info(&config.wal_dir);
    let line = |name: &str| {
        let mut lines = info.lines().filter_map(|line| line.split_once(": "));
        let found = lines.find(|(said, _)| *said == name);
        found.unwrap_or_else(|| panic!("no {name}: {info}")).1
    };
    assert!(opens, "{info}");
    assert_eq!(line("first members"), "0, 1, 2 (arbiter)");
    if config.arbiter {
        return;
    }
    let lineage = u128::from_str_radix(line("lineage"), 16).unwrap();
    let dir = tempfile::tempdir().unwrap();
    // a backup of slot 0 alone, and one of all that this node knows
    for (next, whole) in [(1, false), (line("cursor").parse().unwrap(), true)] {
        let mut meta = crate::basefile::tests::meta(next);
        meta.cluster_name.clone_from(&config.cluster_name);
        meta.lineage = lineage.to_be_bytes();
        meta.profile = valkeyraft_backend::PROFILE.into();
        let backup = dir.path().join(next.to_string());
        std::fs::write(&backup, crate::basefile::tests::encode_meta(&meta)).unwrap();
        let (text, covered) = crate::backup_verify(&backup, Some((&config.wal_dir, None)));
        assert_eq!(covered, whole, "{text}");
        assert_eq!(text.contains("\nwal_writes: 0\n"), whole, "{text}");
    }
}

/// while each master has the log on its disk, the arbiter cuts its own, and it starts again above slot 0. a master that
/// is away keeps it there, up to the limit: then the other one takes no writes until that one is back
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_log_of_an_arbiter_is_cut_and_has_a_limit() {
    let mut cluster = Cluster::dual().await;
    for master in [0, 1] {
        cluster.is_ready(master).await;
    }
    let ready = |shown: &Json| shown["ready"] == true;
    cluster.until(2, "ready", ready).await;
    cluster.stops(2).await;
    cluster.nodes[2].config.arbiter_backlog_max_mb = 3;
    cluster.starts(2).await;
    let first = |shown: &Json| shown["arbiter"]["first_slot"].as_u64().unwrap();
    let mut client = cluster.client(0).await;
    let write = format!("SET key {}", "x".repeat(4096));
    for _ in 0..600 {
        client.write(&write).await;
    }
    let cut = cluster.until(2, "a cut", |shown| first(shown) > 0).await;
    cluster.stops(2).await;
    cluster.starts(2).await;
    let again = cluster.until(2, "ready again", ready).await;
    assert!(first(&again) >= first(&cut), "{again:#}");

    cluster.stops(1).await;
    let (mut popper, mut waiter) = (cluster.client(0).await, cluster.client(0).await);
    popper.send("BLPOP list 0").await;
    waiter.write("SET its:own 1").await;
    waiter.send("WAIT 1 0").await;
    let holds = |shown: &Json| shown["arbiter"]["hold"] == true;
    let mut writes = 0;
    while !holds(&cluster.shown(2)) {
        client.call(&write).await;
        writes += 1;
        assert!(writes < 2000, "{:#}", cluster.shown(2));
    }
    assert!(writes > 300, "{writes}");
    let braked = |shown: &Json| shown["write_hold"] == "arbiter_log_full";
    let shown = cluster.until(0, "the brake", braked).await;
    assert_eq!(shown["ready"], true, "it still serves reads: {shown:#}");

    let full = crate::api::LOG_FULL;
    for line in [
        "SET key 1",
        "PFCOUNT hll",
        "RING SYNC",
        "BLPOP queue 1",
        "PUBLISH channel x",
    ] {
        assert_eq!(client.call(line).await, full, "{line}");
    }
    for line in [
        "GET key",
        "TYPE key",
        "PING",
        "RING MODE quorum",
        "WAIT 0 10",
    ] {
        assert!(!client.call(line).await.starts_with(b"-"), "{line}");
    }
    client.call("MULTI").await;
    assert_eq!(client.call("GET key").await, b"+QUEUED\r\n".as_slice());
    assert_eq!(client.call("EXEC").await, full);
    client.call("MULTI").await;
    assert_eq!(client.call("EXEC").await, b"*0\r\n".as_slice());
    let info = client.call("RING INFO").await;
    let info = String::from_utf8_lossy(&info);
    for line in [
        "write_hold:arbiter_log_full\r\n",
        "quorum_arbiter_lag_slots:",
    ] {
        assert!(info.contains(line), "{line} {info}");
    }
    assert!(client.call("RING MEMBERS").await.starts_with(b"*"));

    // those that wait since before the hold wait on
    assert!(popper.waits().await && waiter.waits().await);
    cluster.starts(1).await;
    let goes = |shown: &Json| shown["write_hold"].is_null();
    cluster.until(0, "the end of the brake", goes).await;
    client.write("RPUSH list a").await;
    assert_eq!(popper.popped().await, ("list".into(), "a".into()));
    let there = timeout(LONG, waiter.reply()).await.unwrap();
    assert_eq!(there.unwrap(), b":1\r\n".as_slice());
}

/// with ids that are no places: a new node waits, follows the log from slot 0 without a client, and holds nobody up.
/// its vote and its clients come with its ring
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_that_is_added_serves_when_its_ring_is_in_effect() {
    let mut cluster = Cluster::of(&[0, 7, 300], None).await;
    for node in 0..3 {
        cluster.is_ready(node).await;
    }
    let mut member = cluster.client(0).await;
    member.write("RPUSH early a").await;
    let new = cluster.comes(301).await;
    let why = "without a table of members: no member knows of an addition of this node";
    let waits = |shown: &Json| shown["reason"] == "not_added" && shown["detail"] == why;
    cluster.until(new, "why it waits", waits).await;
    let mut client = cluster.client(new).await;
    assert_eq!(client.call("TYPE early").await, LOADING);

    cluster.adds(0, new).await;
    cluster.says(new, "learner").await;
    cluster.follows(new, 0).await;
    assert_eq!(client.call("TYPE early").await, LOADING);
    // nobody waits for its applies, and it is no replica
    cluster.nodes[new].memory.stall(true);
    assert_eq!(member.call("RING MODE full").await, b"+OK\r\n".as_slice());
    member.write("SET held 1").await;
    has_replicas(&mut member, 2).await;
    cluster.nodes[new].memory.stall(false);

    let served = async {
        let until = Instant::now() + LONG;
        loop {
            let answer = client.call("TYPE early").await;
            let info = client.call("RING INFO").await;
            if !refused(&answer) {
                return (answer, voters(&info));
            }
            assert!(Instant::now() < until, "it never serves");
        }
    };
    let ((), (answer, voters)) = tokio::join!(cluster.promotes(0, new), served);
    assert_eq!(answer, b"+list\r\n".as_slice());
    assert_eq!(voters, [0, 7, 300, 301]);
    client.write("SET its:own 1").await;
    has_replicas(&mut client, 3).await;
}

/// a reply is lost alone, and the writes of others go on. they move the log of the node past the way of a ring change,
/// and behind it they are no reason to wait
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_writes_of_others_do_not_hold_up_the_end_of_a_wait() {
    let cluster = Cluster::start().await;
    cluster.is_ready(0).await;
    let status = &cluster.nodes[0].status;
    let mut writer = cluster.client(0).await;
    let writes = async {
        loop {
            writer.write("SET other 1").await;
        }
    };
    let waits = async {
        let began = Instant::now();
        loop {
            let from = open_slot(status);
            let wait = Patience::new(status, 30, Duration::from_millis(300));
            let lost = wait.gets(std::future::pending::<()>());
            let end = timeout(WAIT, lost).await;
            assert_eq!(end.expect("others hold it up"), None);
            // a busy host can end it on the way, with no slot in that time
            if open_slot(status) > from + 30 {
                break;
            }
            assert!(began.elapsed() < WAIT, "the writes do not go on");
        }
    };
    tokio::select! {
        () = writes => {}
        () = waits => {}
    }
}

/// the members go on without a dead one, also in `full` while it retires, and forget it. it learns of its removal
/// from them, also when it starts once more
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dead_first_voter_is_removed() {
    // a node whose write to the log takes longer than its lease serves nobody and orders nothing, and on a busy disk
    // one write can take many seconds. so can the heartbeat of a node that lives, and the end of node 0 shows by
    // suspect_ms
    let mut cluster = Cluster::with_times(&[0, 1, 2], None, (5_000, 60_000)).await;
    for node in 0..3 {
        cluster.is_ready(node).await;
    }
    cluster.stops(0).await;
    let mut client = cluster.client(1).await;
    assert_eq!(client.call("RING MODE full").await, b"+OK\r\n".as_slice());
    // when this is through, node 0 is out of the view
    client.write("SET alone 1").await;
    let ended = std::cell::Cell::new(false);
    let removal = async {
        let end = cluster.order(1, Op::Remove { id: 0 }).await;
        ended.set(true);
        end
    };
    let writes = async {
        let mut writes = 0;
        while !ended.get() {
            let reply = client.call_beside_a_change("SET meanwhile 1").await;
            writes += usize::from(!refused(&reply));
            sleep(Duration::from_millis(20)).await;
        }
        writes
    };
    let (end, writes) = tokio::join!(removal, writes);
    assert!(
        matches!(end, ChangeEnd::Done { .. }) && writes > 0,
        "{end:?}"
    );
    for node in [1, 2] {
        let peers = |shown: &Json| shown["peers"].as_array().unwrap().len() == 1;
        cluster.until(node, "one peer is left", peers).await;
    }
    for _ in 0..2 {
        cluster.starts(0).await;
        let shown = cluster.says(0, "removed").await;
        assert_eq!(shown["removed"]["safe_to_stop"], false, "it has no proof");
        let mut client = cluster.client(0).await;
        assert_eq!(client.call("TYPE alone").await, REMOVED);
        cluster.stops(0).await;
    }
    client.write("SET after 1").await;
}

/// a live member is asked and leaves by itself. each write with an answer is in the log, whoever waits there gets
/// an end, and it says when nobody needs it any more
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_that_leaves_strands_no_write() {
    let mut cluster = Cluster::start().await;
    let mut waiter = cluster.client(2).await;
    cluster.block(2, &mut waiter, "BLPOP nothing 0").await;
    // more nodes than there are, for ever and for a long time
    let mut counters = [cluster.client(2).await, cluster.client(2).await];
    for (counter, line) in counters.iter_mut().zip(["WAIT 3 0", "WAIT 3 600000"]) {
        counter.send(line).await;
    }
    let mut writer = cluster.client(2).await;
    assert_eq!(writer.call("RING MODE async").await, b"+OK\r\n".as_slice());
    let mut syncer = cluster.client(2).await;
    let ended = std::cell::Cell::new(false);
    let syncs = async {
        loop {
            assert!(!ended.get(), "it still serves");
            syncer.send("RING SYNC").await;
            let answer = timeout(WAIT, syncer.reply()).await.expect("an end");
            if answer.as_deref() != Some(b"+OK\r\n") {
                return;
            }
        }
    };
    let writes = async {
        let mut kept = 0;
        loop {
            assert!(!ended.get(), "it still serves");
            let write = format!("SET async:{kept} 1");
            writer.send(&write).await;
            let answer = timeout(WAIT, writer.reply()).await.expect("an end");
            // `Pending::rejected`: a +OK that the node can no longer confirm costs the connection
            let answer = match answer {
                Some(answer) => answer,
                None => cluster.client(2).await.call(&write).await,
            };
            if answer != b"+OK\r\n".as_slice() {
                return (kept, answer);
            }
            kept += 1;
        }
    };
    let removal = async {
        sleep(Duration::from_millis(100)).await;
        let end = cluster.order(0, Op::Remove { id: 2 }).await;
        assert!(matches!(end, ChangeEnd::Done { .. }), "{end:?}");
        ended.set(true);
    };
    let ((kept, answer), (), ()) = tokio::join!(writes, syncs, removal);
    assert!(
        kept > 0 && answer.starts_with(b"-CLUSTERDOWN this node "),
        "{answer:?}"
    );
    let gone = timeout(WAIT, waiter.reply()).await.expect("an end");
    assert_eq!(gone.unwrap(), REMOVED);
    for counter in &mut counters {
        let gone = timeout(WAIT, counter.reply()).await.expect("an end");
        let gone = gone.expect("a refusal");
        assert!(gone.starts_with(b"-CLUSTERDOWN this node "), "{gone:?}");
    }
    cluster.follows(1, 0).await;
    let mut member = cluster.client(1).await;
    let until = Instant::now() + LONG;
    for write in 0..kept {
        let command = format!("TYPE async:{write}");
        let mut there = member.call(&command).await;
        // on a busy host one of the two that are left can be late for the lease of the other
        while refused(&there) && Instant::now() < until {
            sleep(Duration::from_millis(20)).await;
            there = member.call(&command).await;
        }
        assert_eq!(there, b"+string\r\n".as_slice(), "{write} of {kept}");
    }

    let safe = |shown: &Json| shown["removed"]["safe_to_stop"] == true;
    let shown = cluster.until(2, "safe to stop", safe).await;
    assert_eq!(
        (&shown["reason"], &shown["removed"]["lost_writes"]),
        (&"removed".into(), &0.into())
    );
    cluster.stops(2).await;
    cluster.starts(2).await;
    let shown = cluster.says(2, "removed").await;
    assert_eq!(
        shown["removed"]["lost_writes"],
        Json::Null,
        "an earlier life had them"
    );
    member.write("SET after 1").await;

    // a learner has no slots, so its end is that of its membership
    let new = cluster.comes(3).await;
    cluster.adds(0, new).await;
    cluster.follows(new, 0).await;
    let end = cluster.order(1, Op::Remove { id: 3 }).await;
    assert!(matches!(end, ChangeEnd::Done { .. }), "{end:?}");
    cluster.until(new, "safe to stop", safe).await;
    cluster.says(new, "removed").await;
}

/// the file of node 0 names three voters and the table five: with one other it has no quorum, although that is a
/// majority of three. and a node that comes finds a member that was away when it was added
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restart_goes_by_the_table_and_not_by_the_file() {
    let mut cluster = Cluster::start().await;
    let new = cluster.comes(3).await;
    cluster.adds(0, new).await;
    cluster.promotes(0, new).await;
    cluster.stops(1).await;
    let last = cluster.comes(4).await;
    cluster.adds(0, last).await;
    cluster.starts(1).await;
    cluster.is_ready(1).await;
    cluster.promotes(1, last).await;
    for node in 0..5 {
        cluster.is_ready(node).await;
    }

    for node in [0, 2, 3, 4] {
        cluster.stops(node).await;
    }
    cluster.starts(0).await;
    let linked = |shown: &Json| shown["quorum"]["votes"] == 2;
    let shown = cluster.until(0, "the word of node 1", linked).await;
    assert_eq!(
        (&shown["quorum"]["size"], &shown["ready"]),
        (&3.into(), &false.into())
    );
    sleep(Duration::from_millis(500)).await;
    let mut client = cluster.client(0).await;
    assert_eq!(client.call("TYPE ready").await, LOADING);
    cluster.starts(3).await;
    cluster.is_ready(0).await;
}

/// a crash of a new node behind each record of its log: it is the same learner again. a log that is older than its votes
/// says so
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_node_goes_on_from_each_record_of_its_log() {
    let mut cluster = Cluster::start().await;
    let new = cluster.comes(3).await;
    cluster.adds(0, new).await;
    cluster.follows(new, 0).await;
    let log = |cluster: &Cluster| cluster.nodes[new].config.wal_dir.join(crate::wal::WAL_NAME);
    cluster.says(new, "learner").await;
    cluster.stops(new).await;
    let whole = std::fs::read(log(&cluster)).unwrap();
    let ends = crate::node::wal::tests::ends_of(&whole);
    for name in ["Lineage", "Birth", "Base", "Epoch", "Born"] {
        let end = ends.iter().find(|(record, _)| record == name);
        let end = end.unwrap_or_else(|| panic!("{name}: {ends:?}")).1;
        std::fs::write(log(&cluster), &whole[..end]).unwrap();
        cluster.starts(new).await;
        cluster.says(new, "learner").await;
        cluster.follows(new, 0).await;
        cluster.stops(new).await;
    }
    cluster.starts(new).await;
    cluster.promotes(0, new).await;
    cluster.is_ready(new).await;
    cluster.stops(new).await;
    let whole = std::fs::read(log(&cluster)).unwrap();
    let ends = crate::node::wal::tests::ends_of(&whole);
    let joined = ends
        .iter()
        .find(|(record, _)| record == "Joined")
        .unwrap()
        .1;
    std::fs::write(log(&cluster), &whole[..joined]).unwrap();
    cluster.starts(new).await;
    let shown = cluster.says(new, "rolled_back").await;
    assert_eq!(shown["ready"], false);
}
