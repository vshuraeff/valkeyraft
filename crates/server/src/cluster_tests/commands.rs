//! what an operator hears who changes the members (section 12), on the real actor and over memory
//! backends

use super::members::LONG;
use super::*;

impl Cluster {
    /// three nodes with a lease that a slow step of a debug build does not end, or an answer would tell of that, and a
    /// node that waits for its addition
    async fn with_a_new_node() -> (Cluster, usize) {
        let mut cluster = Self::with_times(&[0, 1, 2], None, (5_000, 60_000)).await;
        for node in 0..3 {
            cluster.is_ready(node).await;
        }
        let new = cluster.comes(3).await;
        cluster.says(new, "not_added").await;
        (cluster, new)
    }
}

/// the text of the answer. a refusal that a busy host makes by itself is asked again: a lease
/// that ran out, a slot that was revoked
async fn told(client: &mut Client, line: &str) -> String {
    let mut until = None;
    loop {
        let answer = client.call_beside_a_change(line).await;
        let until = *until.get_or_insert_with(|| Instant::now() + LONG);
        let text = String::from_utf8(answer.to_vec()).unwrap();
        let again = refused(&answer) || text.trim_end().ends_with("repeat the command");
        if !again || Instant::now() >= until {
            return text.trim_end().to_owned();
        }
        sleep(Duration::from_millis(50)).await;
    }
}

async fn refuses(client: &mut Client, line: &str, why: &str) {
    let sub = line.split(' ').nth(1).unwrap();
    assert_eq!(
        told(client, line).await,
        format!("-ERR RING {sub}: {why}"),
        "{line}"
    );
}

async fn adds(client: &mut Client, there: &str) {
    let text = told(client, &format!("RING ADD 3 {there}")).await;
    assert!(text.starts_with("+OK epoch 1 start "), "{text}");
}

async fn members(client: &mut Client) -> Vec<String> {
    let answer = client.call("RING MEMBERS").await;
    let lines = split_array(&answer).unwrap().into_iter();
    lines
        .map(|line| String::from_utf8(parse_bulk(line).unwrap().to_vec()).unwrap())
        .collect()
}

/// waits until the line of the id has all of these words
async fn shows(client: &mut Client, id: u16, words: &str) -> String {
    let until = Instant::now() + LONG;
    loop {
        let lines = members(client).await;
        let line = lines
            .iter()
            .find(|line| line.starts_with(&format!("id={id} ")));
        let has = |line: &&String| {
            words
                .split(' ')
                .all(|word| line.split(' ').any(|w| w == word))
        };
        if let Some(line) = line.filter(has) {
            return line.clone();
        }
        assert!(Instant::now() < until, "{id} {words}: {lines:#?}");
        sleep(Duration::from_millis(20)).await;
    }
}

/// a node comes by commands alone, and each refusal that needs no lost voter comes with its text.
/// its vote and its way back are for real nodes: an actor of a debug build can stand still for half a minute in a change
/// of the ring
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_operator_adds_a_node() {
    let (cluster, new) = Cluster::with_a_new_node().await;
    let addr = |node: usize| cluster.nodes[node].config.peer_addr.clone();
    let (there, member) = (addr(new), addr(1));
    let mut client = cluster.client(0).await;
    let lines = members(&mut client).await;
    let head = "epoch=0 ring=0 ring_start=0 pending_ring=none pending_start=none majority=2 voters=0,1,2 owners=0,1,2 \
                next_node_id=3";
    assert_eq!((lines.len(), lines[0].as_str()), (4, head));
    let line = shows(&mut client, 1, "kind=data state=voter view=1 fsync=never").await;
    assert!(
        line.starts_with(&format!("id=1 addr={member} ")) && !line.contains('?'),
        "{line}"
    );

    let other = "a node with another id. Check the address and the node there first";
    for (line, why) in [
        (
            format!("RING ADD 2 {there}"),
            "node id 2 was used before, use 3 or higher".into(),
        ),
        (
            format!("RING ADD 2000 {there}"),
            "the id must be from 3 to 1003".into(),
        ),
        (
            format!("RING ADD 3 {there} ARBITER"),
            format!("{there} answers, but its file does not have role = \"arbiter\""),
        ),
        (
            "RING ADD 3 127.0.0.1:1".into(),
            "cannot reach 127.0.0.1:1".into(),
        ),
        (
            format!("RING ADD 4 {there}"),
            format!("{there} answers as {other}"),
        ),
        (
            format!("RING ADD 3 {member}"),
            format!("{member} answers as {other}"),
        ),
        ("RING PROMOTE 3".into(), "3 is not a learner".into()),
        ("RING PROMOTE 1".into(), "1 is not a learner".into()),
        ("RING REMOVE 9".into(), "9 is not a member".into()),
        ("RING ADDR 9 127.0.0.1:1".into(), "9 is not a member".into()),
    ] {
        refuses(&mut client, &line, &why).await;
    }
    assert_eq!(told(&mut client, "RING ADDED 3").await, "-ERR syntax error");
    assert_eq!(
        members(&mut client).await[0],
        head,
        "nothing came into the log"
    );

    adds(&mut client, &there).await;
    assert!(members(&mut client).await[4].contains(" state=learner "));
}

/// a voter that the others need does not go, and a learner gets its vote beside a dead voter, because it counts.
/// its answer comes with the ring, so this ends at the order
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_majority_of_the_new_ring_has_to_live() {
    let (mut cluster, new) = Cluster::with_a_new_node().await;
    let there = cluster.nodes[new].config.peer_addr.clone();
    let mut client = cluster.client(0).await;
    adds(&mut client, &there).await;
    cluster.stops(2).await;
    shows(&mut client, 2, "state=voter view=0 cursor=- lag=-").await;
    shows(&mut client, 3, "view=1").await;
    // a voter that this node does not hear counts as long as another one says that it hears it
    let until = Instant::now() + LONG;
    loop {
        let info = client.call("RING INFO").await;
        let info = String::from_utf8_lossy(&info);
        if info.contains("\r\npeer_heard_by_2:none\r\n") {
            break;
        }
        assert!(Instant::now() < until, "2 is still heard: {info}");
        sleep(Duration::from_millis(20)).await;
    }
    let why = "no majority: 1 of 2 voters would be alive, 2 are needed. 2 is not alive here: if its log is lost for good, RING REMOVE 2 can pass now";
    refuses(&mut client, "RING REMOVE 1", why).await;
    client.send("RING PROMOTE 3").await;
    let mut other = cluster.client(0).await;
    let until = Instant::now() + LONG;
    while members(&mut other).await[0].contains(" pending_ring=none ") {
        assert!(
            Instant::now() < until && client.waits().await,
            "no change is ordered"
        );
    }
}

/// the change is in effect, and its shape with it. a learner can need time before its vote. right after a change the last
/// word of the others can be a whole lead behind, and then they count as away. on a busy host a log or the word of the
/// arbiter can come later than an answer waits
async fn takes(client: &mut Client, line: &str, epoch: u32, shape: &str) {
    let mut text = told(client, line).await;
    let until = Instant::now() + LONG;
    let not_yet = ["is not connected", "slots behind", "no majority: "];
    while not_yet.iter().any(|why| text.contains(why)) && Instant::now() < until {
        sleep(Duration::from_millis(50)).await;
        text = told(client, line).await;
    }
    let sub = line.split(' ').nth(1).unwrap();
    let uncovered = sub == "PROMOTE" && text.starts_with("-NOTCOVERED RING PROMOTE: in effect ");
    let done = text.starts_with(&format!("+OK epoch {epoch} start "));
    assert!(done || uncovered, "{line}: {text}");
    let info = client.call("RING INFO").await;
    let info = String::from_utf8_lossy(&info);
    for part in [format!("epoch:{epoch}\r\n"), format!("shape:{shape}\r\n")] {
        assert!(info.contains(&part), "{line}: {info}");
    }
    is_covered(client).await;
}

/// the check of the guide before the next step, after `-NOTCOVERED` and after a lost answer
async fn is_covered(client: &mut Client) {
    let until = Instant::now() + LONG;
    loop {
        let lines = members(client).await;
        if shows_covered(&lines) {
            return;
        }
        assert!(Instant::now() < until, "{lines:#?}");
        sleep(Duration::from_millis(20)).await;
    }
}

fn shows_covered(lines: &[String]) -> bool {
    let field = |line: &str, name| {
        let mut words = line.split(' ');
        let word = words.find_map(|word| word.strip_prefix(name));
        word.and_then(|word| word.parse::<u64>().ok())
    };
    let (head, voters) = (&lines[0], lines[1..].iter());
    let voters = Vec::from_iter(voters.filter(|line| line.contains(" state=voter ")));
    let named = head
        .split(' ')
        .find_map(|word| word.strip_prefix("voters="));
    let all = named.unwrap().split(',').count() == voters.len();
    // the numbers of a silent one stay as long as its link is open
    let there = |line: &&String| {
        line.contains(" view=1 ") && field(line, "epoch=") >= field(head, "epoch=")
    };
    let arbiter = voters.iter().find(|line| line.contains(" kind=arbiter "));
    let logs = arbiter.is_none_or(|arbiter| {
        let mut masters = voters.iter().filter(|line| line.contains(" kind=data "));
        let first = field(arbiter, "first_slot=");
        first.is_some()
            && masters.all(|line| field(line, "durable=") >= first)
            && field(arbiter, "durable=") >= field(head, "ring_start=")
    });
    head.contains(" pending_ring=none ") && all && voters.iter().all(there) && logs
}

/// each line of the guide can say no alone
#[test]
fn a_ring_is_covered_only_by_what_is_heard() {
    let good = "epoch=3 ring=3 ring_start=40 pending_ring=none voters=0,1,2
id=0 kind=data state=voter view=1 durable=50 epoch=3 first_slot=30
id=1 kind=data state=voter view=1 durable=45 epoch=3 first_slot=30
id=2 kind=arbiter state=voter view=1 durable=40 epoch=3 first_slot=45
id=4 kind=data state=learner view=1 durable=0 epoch=3 first_slot=0";
    let covers = |text: &str| shows_covered(&Vec::from_iter(text.lines().map(String::from)));
    assert!(covers(good));
    for (right, wrong) in [
        ("arbiter state=voter view=1", "arbiter state=voter view=0"),
        ("view=1 durable=45", "view=0 durable=45"),
        ("pending_ring=none", "pending_ring=4"),
        ("voters=0,1,2", "voters=0,1,2,4"),
        ("durable=45 epoch=3", "durable=45 epoch=2"),
        ("durable=45", "durable=44"),
        ("durable=45", "durable=-"),
        ("durable=40", "durable=39"),
        ("first_slot=45", "first_slot=-"),
    ] {
        let text = good.replacen(right, wrong, 1);
        assert!(text != good && !covers(&text), "{wrong}");
    }
}

/// from three masters to two and an arbiter, and back, by commands alone and while writes go on. two masters without an
/// arbiter are never in between
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_arbiter_takes_the_place_of_a_master_and_gives_it_back() {
    let mut cluster = Cluster::with_times(&[0, 1, 2], None, (5_000, 60_000)).await;
    for node in 0..3 {
        cluster.is_ready(node).await;
    }
    let (arbiter, master) = (cluster.comes_as(3, true).await, cluster.comes(4).await);
    for new in [arbiter, master] {
        cluster.says(new, "not_added").await;
    }
    let addr = |node: usize| cluster.nodes[node].config.peer_addr.clone();
    let (arbiter, there) = (addr(arbiter), addr(master));
    let mut client = cluster.client(0).await;
    let mut writer = cluster.client(0).await;
    let (stop, mut stopped) = oneshot::channel::<()>();
    let writes = tokio::spawn(async move {
        let mut answered = Vec::new();
        for write in 0.. {
            if stopped.try_recv().is_ok() {
                break;
            }
            let line = format!("SET write:{write} 1");
            let answer = writer.call_beside_a_change(&line).await;
            if !refused(&answer) {
                assert_eq!(answer, b"+OK\r\n".as_slice());
                answered.push(write);
            }
            sleep(Duration::from_millis(20)).await;
        }
        answered
    });

    let why = "answers, but its file has role = \"arbiter\": repeat the command with ARBITER, or correct the file";
    let line = format!("RING ADD 3 {arbiter}");
    refuses(&mut client, &line, &format!("{arbiter} {why}")).await;
    takes(&mut client, &format!("{line} ARBITER"), 1, "ring").await;
    let line = format!("RING ADD 4 {there} ARBITER");
    let why = "arbiter 3 is there already, and a cluster has one";
    refuses(&mut client, &line, why).await;
    takes(&mut client, "RING PROMOTE 3", 2, "ring").await;
    takes(&mut client, "RING REMOVE 2", 3, "dual").await;
    shows(&mut client, 3, "kind=arbiter state=voter epoch=3").await;

    cluster.stops(1).await;
    shows(&mut client, 1, "view=0 epoch=- first_slot=-").await;
    client.write("SET beside:the:arbiter 1").await;
    cluster.starts(1).await;
    cluster.is_ready(1).await;

    takes(&mut client, &format!("RING ADD 4 {there}"), 4, "dual").await;
    takes(&mut client, "RING PROMOTE 4", 5, "ring").await;
    takes(&mut client, "RING REMOVE 3", 6, "ring").await;
    shows(&mut client, 4, "kind=data state=voter epoch=6").await;

    stop.send(()).unwrap();
    let answered = writes.await.unwrap();
    assert!(!answered.is_empty());
    cluster.is_ready(master).await;
    let mut client = cluster.client(master).await;
    for write in answered {
        let there = told(&mut client, &format!("TYPE write:{write}")).await;
        assert_eq!(there, "+string", "{write}");
    }
}
