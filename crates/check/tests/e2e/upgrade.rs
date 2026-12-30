//! under load a cluster goes to another build and back, node by node, by the script
//! that an operator runs. here the nodes are processes, and the script reaches them through a driver of
//! its own. ci/image.sh runs it on containers

use std::{
    path::{Path, PathBuf},
    process::Stdio,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    task::JoinHandle,
    time::{sleep, timeout},
};
use valkeyraft_check::{
    check,
    client::Mode,
    cluster::{Cluster, ClusterOpts, NODES, READY_TIMEOUT},
    history::Recorder,
    workload,
};

use super::{
    assert_converged,
    drain::{Counts, none_lost, under_load, writers},
    drivers, finals, join, report,
    rollout::{binary, status, wait_rollout},
    start, until_stopped,
};

/// more than one way of the script takes on a busy host
const LIMIT: Duration = Duration::from_secs(300);
/// how long the script waits for a node that cannot come back
const SHORT_WAIT: &str = "15";
/// one way from a node to its peers from just before its stop on, in ms. so async writes that a client saw
/// as done are open when the stop begins, and only the drain keeps them
const DELAY_MS: u64 = 60;
const PAUSE: Duration = Duration::from_millis(5);
const COUNTER: &str = "upgrade:c";

struct Build {
    program: PathBuf,
    /// what /status shows of it
    shows: [String; 2],
}

impl Build {
    /// asks the program: `valkeyraft 0.1.0 (commit unknown, levels ...`
    fn of(program: PathBuf) -> Build {
        let said = std::process::Command::new(&program)
            .arg("--version")
            .output()
            .unwrap_or_else(|e| panic!("{}: {e}, see docs/E2E.md", program.display()));
        let said = String::from_utf8(said.stdout).expect("text");
        println!("{}: {said}", program.display());
        let mut words = said.split([' ', ',']);
        let (version, commit) = (
            words.nth(1).expect("version"),
            words.nth(1).expect("commit"),
        );
        Build {
            shows: [
                format!("\"version\":\"{version}\""),
                format!("\"commit\":\"{commit}\""),
            ],
            program,
        }
    }

    /// the build that the cluster begins with, and the other one. VR_BIN_PREVIOUS is the place for the
    /// program out of the image of release n-1, from 1.0.1 on
    fn both() -> [Build; 2] {
        let this = binary();
        let builds = match std::env::var_os("VR_BIN_PREVIOUS") {
            Some(previous) => [previous.into(), this],
            None => [this.clone(), this.with_file_name("valkeyraft-second")],
        }
        .map(Build::of);
        assert_ne!(builds[0].shows, builds[1].shows);
        builds
    }
}

async fn cluster(build: &Build) -> Cluster {
    let cluster = start(ClusterOpts {
        debug_faults: true,
        program: Some(build.program.clone()),
        ..ClusterOpts::default()
    })
    .await;
    all_say_yes(&cluster).await;
    show(&cluster, [build; NODES]).await;
    cluster
}

async fn all_say_yes(cluster: &Cluster) {
    for node in 0..NODES {
        wait_rollout(cluster, node, "", "yes").await;
    }
}

/// each node runs, and shows the text of its build
async fn show(cluster: &Cluster, builds: [&Build; NODES]) {
    for (node, build) in builds.into_iter().enumerate() {
        assert!(cluster.is_running(node), "node {node} is down");
        let status = status(cluster, node).await;
        let shows = build.shows.iter().all(|text| status.contains(text));
        assert!(shows, "node {node} is not {:?}: {status}", build.shows);
    }
}

/// what the script did, how it ended and what it said
struct Run {
    steps: Vec<String>,
    code: Option<i32>,
    said: String,
}

/// runs the script for all nodes. `before` sees each stop and start of a node before it happens
async fn upgrade(
    cluster: &mut Cluster,
    to: &Build,
    wait_s: &str,
    mut before: impl AsyncFnMut(&Cluster, &str),
) -> Run {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("address").port();
    let dir = cluster.dir().to_owned();
    let (driver, log) = (dir.join("driver.sh"), dir.join("upgrade.log"));
    let text = format!(
        "[[ $1 != probe ]] || exec {:?} probe rollout --config {:?}/node$2.toml\n\
         exec 3<>/dev/tcp/127.0.0.1/{port}\necho \"$1 $2\" >&3\nread -r reply <&3 && echo \"$reply\"\n",
        binary(),
        dir,
    );
    std::fs::write(&driver, text).expect("driver");
    let out = std::fs::File::create(&log).expect("log");
    let mut script = tokio::process::Command::new("bash")
        .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../ci/upgrade.sh"))
        .args(["next", "0", "1", "2"])
        .env("UPGRADE_DRIVER", &driver)
        .env("UPGRADE_WAIT_S", wait_s)
        .stdin(Stdio::null())
        .stdout(out.try_clone().expect("log"))
        .stderr(out)
        .kill_on_drop(true)
        .spawn()
        .expect("bash");
    let mut steps = Vec::new();
    let serve = async {
        loop {
            let mut stream = tokio::select! {
                ended = script.wait() => break ended.expect("the script").code(),
                asked = listener.accept() => BufReader::new(asked.expect("accept").0),
            };
            let mut step = String::new();
            stream.read_line(&mut step).await.expect("a step");
            let step = step.trim_end();
            before(cluster, step).await;
            let answer = match step.split_once(' ').expect("a step and a node") {
                ("stop", node) => {
                    let node = node.parse().expect("a node");
                    cluster.terminate(node).expect("SIGTERM");
                    let ended = cluster.wait_exit(node, READY_TIMEOUT).await;
                    let code = ended.expect("the end of the node").code();
                    format!("exited {}\n", code.unwrap_or(1))
                }
                ("start", node) => {
                    cluster.opts.program = Some(to.program.clone());
                    cluster
                        .start_node(node.parse().expect("a node"))
                        .expect("start");
                    "started\n".into()
                }
                other => panic!("{other:?}"),
            };
            steps.push(step.to_owned());
            stream.write_all(answer.as_bytes()).await.expect("answer");
        }
    };
    let code = timeout(LIMIT, serve).await;
    let said = std::fs::read_to_string(&log).expect("log");
    println!("{said}");
    let code = code.unwrap_or_else(|_| panic!("the script hangs after {steps:?}"));
    Run { steps, code, said }
}

/// one client of each node that reads the counter there without a barrier. it never goes back on one node,
/// whatever build answers
fn readers(cluster: &Cluster, done: &Arc<AtomicBool>, counts: &Counts) -> Vec<JoinHandle<()>> {
    let reader = |node| {
        let (done, counts) = (done.clone(), counts.clone());
        let mut client = cluster.client(node);
        let mut get = redis::cmd("GET");
        get.arg(COUNTER);
        tokio::spawn(async move {
            let mut last = 0;
            while !done.load(Ordering::Relaxed) {
                if let Ok(read) = client.query_as::<Option<i64>>(&get).await {
                    let read = read.unwrap_or(0);
                    assert!(read >= last, "node {node} went from {last} back to {read}");
                    last = read;
                    counts[node].fetch_add(1, Ordering::Relaxed);
                }
                sleep(PAUSE).await;
            }
        })
    };
    (0..NODES).map(reader).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn ops16_two_builds_change_places_under_load() {
    let [a, b] = &Build::both();
    let mut cluster = cluster(a).await;

    let done = Arc::new(AtomicBool::new(false));
    let counts: [Counts; 3] = Default::default();
    let mut writing = Vec::new();
    for (mode, counts) in [Mode::Quorum, Mode::Async].into_iter().zip(&counts) {
        writing.extend(writers(&cluster, mode, &done, counts));
    }
    let reading = readers(&cluster, &done, &counts[2]);
    let rec = Arc::new(Recorder::default());
    let until = Instant::now() + 2 * LIMIT;
    let counting = drivers(&cluster, &rec, 1, 0, Mode::Quorum, until, |_| {
        until_stopped(&done, workload::incr(COUNTER))
    });

    for (from, to) in [(a, b), (b, a)] {
        let run = upgrade(&mut cluster, to, "120", async |cluster, step| {
            let Some(node) = step.strip_prefix("stop ") else {
                return;
            };
            let node = node.parse().expect("a node");
            // whatever the script knows: all nodes are up and serve reads and writes of both modes
            for counts in &counts {
                under_load(counts).await;
            }
            show(
                cluster,
                std::array::from_fn(|n| if n < node { to } else { from }),
            )
            .await;
            let mut client = cluster.client(node);
            for peer in (0..NODES).filter(|peer| *peer != node) {
                client.delay(peer, DELAY_MS).await.expect("delay");
            }
            sleep(Duration::from_millis(DELAY_MS)).await;
        })
        .await;
        assert_eq!(run.code, Some(0), "{}", run.said);
        let steps = [
            "stop 0", "start 0", "stop 1", "start 1", "stop 2", "start 2",
        ];
        assert_eq!(run.steps, steps);
        show(&cluster, [to; NODES]).await;
    }
    for counts in &counts {
        under_load(counts).await;
    }
    done.store(true, Ordering::Relaxed);
    join(reading).await;
    join(counting).await;
    none_lost(&cluster, writing).await;
    let counters: Vec<i64> = finals(&cluster, redis::cmd("GET").arg(COUNTER)).await;
    report("upgrade", check::counter(&rec.ops(), COUNTER, &counters));
    assert_converged(&cluster).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn ops16_a_cut_link_stops_the_script() {
    let [a, b] = &Build::both();
    let mut cluster = cluster(a).await;
    let mut client = cluster.client(0);
    client.isolate(1).await.expect("isolate");
    let cut = "node 1 is without a link to this node";
    wait_rollout(&cluster, 0, "", cut).await;
    let run = upgrade(&mut cluster, b, SHORT_WAIT, async |_, _| {}).await;
    assert_eq!(run.code, Some(1));
    assert!(run.steps.is_empty(), "{:?}", run.steps);
    assert!(
        run.said
            .contains(&format!("the last probe of 0 gave code 1: {cut}"))
    );
    assert!(run.said.contains("ended at 0: it was not stopped"));
    show(&cluster, [a; NODES]).await;

    client.heal(None).await.expect("heal");
    all_say_yes(&cluster).await;
    // the first node has both of its links when it is back, and hears of the cut from the other two
    let run = upgrade(&mut cluster, b, SHORT_WAIT, async |cluster, step| {
        if step == "start 0" {
            cluster.client(1).isolate(2).await.expect("isolate");
            // they see it after a lease, and node 0 could be back before that
            wait_rollout(cluster, 1, "", "node 2 is ").await;
            wait_rollout(cluster, 2, "", "node 1 is ").await;
        }
    })
    .await;
    assert_eq!(run.code, Some(1));
    assert_eq!(run.steps, ["stop 0", "start 0"]);
    // the word of the first node ends it, and not that of the next one
    assert!(run.said.contains("ended at 0: it has next and is not back"));
    for node in [1, 2] {
        let line = format!("node {node} is without a word from some other voter");
        assert!(run.said.contains(&line), "{line}");
    }
    show(&cluster, [b, a, a]).await;
    cluster.client(1).heal(None).await.expect("heal");
    assert_converged(&cluster).await;
}
