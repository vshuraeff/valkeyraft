//! what ci/upgrade.sh does after a command that failed. docker and the driver are small scripts here that write
//! down what they are asked to do, so no node and no container is touched

use std::{
    fs,
    os::unix::fs::{PermissionsExt, symlink},
    path::PathBuf,
    process::Command,
    sync::atomic::{AtomicUsize, Ordering},
};

/// each case has a line for a part of it. `$node` is the last word of a command
const DOCKER: &str = r#"
node=${!#}
stop() { :; }
look() { echo "exited 0"; }
up() { :; }
find() { echo 0a1b; }
CASE
case "$*" in
"image inspect "*) ;;
"compose exec "*) echo yes ;;
"compose ps "*) find ;;
"compose stop "*) echo "stop $node" >> "$CALLS"; stop ;;
"inspect "*) echo "look $node" >> "$CALLS"; look ;;
"compose up "*) echo "up $node $VR_IMAGE" >> "$CALLS"; up ;;
*) echo "unknown: $*" >> "$CALLS" ;;
esac
"#;

const DRIVER: &str = r#"
probe() { echo yes; }
stop() { echo "exited 0"; }
start() { :; }
CASE
[[ $1 == probe ]] || echo "$1 $2" >> "$CALLS"
"$1"
"#;

struct Run {
    calls: Vec<String>,
    code: Option<i32>,
    said: String,
}

/// moves the nodes a and b to the image `next`
fn run(driver: bool, case: &str) -> Run {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let next = NEXT.fetch_add(1, Ordering::Relaxed);
    let name = format!("vr-upgrade-script-{}-{next}", std::process::id());
    let dir = std::env::temp_dir().join(name);
    fs::create_dir(&dir).unwrap();
    for (name, text) in [("docker", DOCKER), ("driver", DRIVER)] {
        let path = dir.join(name);
        let text = text.replace("CASE", case);
        fs::write(&path, format!("#!/usr/bin/env bash{text}")).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
    }
    let root = env!("CARGO_MANIFEST_DIR").to_owned();
    // macOS checks each new program for half a second, so this one is not written anew
    symlink(
        root.clone() + "/tests/upgrade_script/timeout",
        dir.join("timeout"),
    )
    .unwrap();
    let calls = dir.join("calls");
    fs::write(&calls, "").unwrap();
    let mut path = vec![dir.clone()];
    path.extend(std::env::split_paths(&std::env::var_os("PATH").unwrap()));
    let mut script = Command::new("bash");
    script
        .arg(PathBuf::from(root + "/../../ci/upgrade.sh"))
        .args(["next", "a", "b"])
        .env("PATH", std::env::join_paths(path).unwrap())
        .env("CALLS", &calls)
        .env("CASE", case)
        .env("UPGRADE_WAIT_S", "1")
        .env_remove("COMPOSE_FILE")
        .env_remove("UPGRADE_DRIVER");
    if driver {
        script.env("UPGRADE_DRIVER", dir.join("driver"));
    }
    let output = script.output().unwrap();
    let calls = fs::read_to_string(calls).unwrap();
    fs::remove_dir_all(dir).unwrap();
    Run {
        calls: calls.lines().map(Into::into).collect(),
        code: output.status.code(),
        said: String::from_utf8_lossy(&output.stderr).into_owned(),
    }
}

const NOT_KNOWN: &str = "ended at a: it is not known to have stopped";

#[test]
fn only_a_container_that_has_ended_is_replaced() {
    let all = [
        "stop a",
        "look 0a1b",
        "up a next",
        "stop b",
        "look 0a1b",
        "up b next",
    ];
    let cases: &[(&str, &[&str], i32, &str)] = &[
        ("", &all, 0, ""),
        // the state decides, also when the command did not go through
        (
            "stop() { return 1; }",
            &all,
            0,
            "the stop command gave code 1",
        ),
        // docker fails before SIGTERM went out
        (
            "stop() { return 1; }; look() { echo running 0; }",
            &all[..2],
            1,
            "docker compose ps --all a",
        ),
        // the limit of the script ends the command, and the node is in its drain
        (
            "late=1; look() { echo running 0; }",
            &all[..2],
            1,
            "the stop command gave code 124",
        ),
        // docker starts it again by itself
        ("look() { echo restarting 1; }", &all[..2], 1, NOT_KNOWN),
        // the read of the state fails, without a word and after one
        ("look() { return 1; }", &all[..2], 1, NOT_KNOWN),
        (
            "look() { echo exited 0; return 1; }",
            &all[..2],
            1,
            NOT_KNOWN,
        ),
        ("look() { :; }", &all[..2], 1, NOT_KNOWN),
        // a forced stop: the node comes back once
        (
            "look() { echo exited 3; }",
            &all[..3],
            1,
            "it is back, but its stop gave code 3",
        ),
        (
            "up() { return 1; }",
            &all[..3],
            1,
            "ended at a: the start command failed",
        ),
        ("find() { return 1; }", &[], 1, "so it was not stopped"),
        ("find() { :; }", &[], 1, "so it was not stopped"),
        (
            "find() { echo 0a1b; echo 0a1c; }",
            &[],
            1,
            "so it was not stopped",
        ),
    ];
    check(false, cases);
}

#[test]
fn a_driver_that_fails_is_not_a_node_that_ended() {
    let all = ["stop a", "start a", "stop b", "start b"];
    let cases: &[(&str, &[&str], i32, &str)] = &[
        ("", &all, 0, ""),
        ("stop() { :; }", &all[..1], 1, NOT_KNOWN),
        ("stop() { return 3; }", &all[..1], 1, NOT_KNOWN),
        (
            "stop() { echo exited 0; return 1; }",
            &all[..1],
            1,
            NOT_KNOWN,
        ),
        ("stop() { echo exited; }", &all[..1], 1, "`bash "),
        (
            "late=1; stop() { :; }",
            &all[..1],
            1,
            "ended at a: it is not known to have stopped:  (a command failed with code 124)",
        ),
        (
            "stop() { echo exited 3; }",
            &all[..2],
            1,
            "it is back, but its stop gave code 3",
        ),
        (
            "start() { return 1; }",
            &all[..2],
            1,
            "ended at a: the start command failed",
        ),
        // it does not know the word, and ends with 0
        ("probe() { :; }", &[], 1, "ended at a: it was not stopped"),
    ];
    check(true, cases);
}

/// the calls in their order, the exit code, and what is in the text
fn check(driver: bool, cases: &[(&str, &[&str], i32, &str)]) {
    for (case, calls, code, text) in cases {
        let run = run(driver, case);
        assert_eq!(run.calls, *calls, "{case}: {}", run.said);
        assert_eq!(run.code, Some(*code), "{case}: {}", run.said);
        assert!(run.said.contains(text), "{case}: {}", run.said);
    }
}
