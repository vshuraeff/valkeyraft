//! the backends that stay (crate testbed): whatever a lease leaves behind, the next process is new and
//! empty, and a lease lasts as long as somebody uses its backend

use std::path::Path;

use redis::{Value, cmd};
use valkeyraft_check::cluster::{self, IMAGE, PROFILE_OPTS, Turn, valkey_flags};
use valkeyraft_testbed::{IDENTITY, Kept, LABEL, LastWill, Profile};

use super::{Occupant, SAVE_LIMIT, container_id};

fn lease() -> Kept {
    let conf = concat!(env!("CARGO_MANIFEST_DIR"), "/../../deploy/valkey.conf");
    let [_, platform, _, env_file] = PROFILE_OPTS;
    Kept::lease(&Profile {
        image: IMAGE,
        platform,
        env_file: Path::new(env_file),
        flags: valkey_flags(&std::fs::read_to_string(conf).unwrap()),
    })
    .expect("a kept backend")
}

/// the id of its container, read together with the label. none without one
fn own_id(kept: &Kept) -> Option<String> {
    let name = format!("name=^{}$", kept.container());
    let label = format!("label={LABEL}");
    let ps = ["ps", "-aq", "--no-trunc", "--filter", &name];
    let ids = cluster::docker(&[&ps[..], &["--filter", &label]].concat()).expect("docker ps");
    ids.lines().next().map(String::from)
}

fn remove(id: Option<String>) {
    cluster::docker(&["rm", "-f", "-v", &id.expect("a container")]).unwrap();
}

/// its keys, a setting, and the user that `spoil` creates
fn state(kept: &Kept) -> (String, Vec<String>, Vec<String>) {
    let mut c = kept.connect().expect("connect to a kept backend");
    let keyspace: String = cmd("INFO").arg("keyspace").query(&mut c).unwrap();
    let maxmemory = cmd("CONFIG").arg("GET").arg("maxmemory").query(&mut c);
    let users = cmd("ACL").arg("USERS").query(&mut c);
    (
        keyspace.trim().into(),
        maxmemory.unwrap(),
        users.expect("ACL USERS"),
    )
}

fn spoil(kept: &Kept) {
    let mut c = kept.connect().expect("connect to a kept backend");
    // SAVE can wait for a busy disk: it has a connection of its own, with a limit of its own
    let mut saver = kept.connect().expect("connect to a kept backend");
    saver
        .set_read_timeout(Some(SAVE_LIMIT))
        .expect("the limit of SAVE");
    for args in [
        &["SELECT", "16"][..],
        &["SET", "left", "behind"],
        &["SAVE"],
        &["CONFIG", "SET", "maxmemory", "100mb"],
        &["ACL", "SETUSER", "left", "on"],
    ] {
        let on = if args == ["SAVE"] { &mut saver } else { &mut c };
        let reply: Value = cmd(args[0])
            .arg(&args[1..])
            .query(on)
            .unwrap_or_else(|e| panic!("{args:?}: {e}"));
        assert_eq!(reply, Value::Okay, "{args:?}");
    }
    let renamed = cmd("CONFIG").arg("SET").arg(IDENTITY).arg("x").exec(&mut c);
    assert!(renamed.unwrap_err().to_string().contains("immutable"));
    assert!(state(kept).0.contains("db16"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "e2e: needs docker, VR_E2E=1 (docs/E2E.md)"]
async fn harness_a_kept_backend_starts_empty_whatever_happened_to_it() {
    let _lane = cluster::acquire(Turn::Any).await.expect("run lock");
    let kept = lease();
    let new = (
        "# Keyspace".to_string(),
        vec!["maxmemory".to_string(), "0".into()],
        vec!["default".to_string()],
    );
    let container = || own_id(&kept);
    assert_eq!(state(&kept), new);
    let first = container();

    // data in the last database and on disk, a setting and a user
    spoil(&kept);
    kept.restart().expect("restart");
    assert_eq!(state(&kept), new);
    assert_eq!(container(), first, "docker was not needed");

    // a process that hangs
    spoil(&kept);
    let mut hung = kept.connect().unwrap();
    hung.send_packed_command(&cmd("DEBUG").arg("SLEEP").arg(60).get_packed_command())
        .unwrap();
    kept.restart().expect("restart a process that hangs");
    assert_eq!(state(&kept), new);
    let second = container();
    assert_ne!(second, first);

    // a container that somebody removed
    remove(second.clone());
    kept.restart().expect("restart without a container");
    assert_eq!(state(&kept), new);
    assert_ne!(container(), second);

    // the port is somebody else's. docker need not notice: OrbStack starts the container and leaves
    // the port to the other server
    remove(container());
    let listener = std::net::TcpListener::bind(kept.addr()).unwrap();
    let error = format!("{:#}", kept.restart().unwrap_err());
    assert!(
        error.contains(&format!("{} is taken", kept.addr())),
        "{error}"
    );
    assert_eq!(container(), None);
    drop(listener);

    // the name is somebody else's: that container stays
    let will = LastWill::new([(); 2].map(|()| kept.share().unwrap()));
    let occupant = Occupant::create(will, kept.container(), &[]);
    let error = format!("{:#}", kept.restart().unwrap_err());
    assert!(error.contains("without the label"), "{error}");
    let found = container_id(kept.container());
    assert_eq!(found.as_deref(), Some(occupant.id.as_str()));
    drop(occupant);
    kept.restart().expect("restart when the name is free");
    assert_eq!(state(&kept), new);
}

/// a node that outlives a killed run would write to the backend of the next one
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "e2e: needs docker, VR_E2E=1 (docs/E2E.md)"]
async fn harness_a_lease_lasts_as_long_as_a_process_that_shares_it() {
    let _lane = cluster::acquire(Turn::Any).await.expect("run lock");
    let kept = lease();
    let addr = kept.addr();
    let mut node = std::process::Command::new("sleep")
        .arg("60")
        .stdin(kept.share().unwrap())
        .spawn()
        .unwrap();
    drop(kept);
    let other = lease();
    assert_ne!(other.addr(), addr, "leased while a process uses it");
    node.kill().unwrap();
    node.wait().unwrap();
}
