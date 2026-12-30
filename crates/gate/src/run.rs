//! runs stages, and keeps which of them were green on which inputs

use std::collections::BTreeSet;
use std::fs::File;
use std::io::{ErrorKind, Read, Seek, SeekFrom};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail, ensure};
use rustix::fs::{FlockOperation, flock};
use serde::{Deserialize, Serialize};

use crate::rules::{Env, Rules, Stage, git};

#[derive(Clone, Serialize, Deserialize)]
pub struct Record {
    pub worktree: String,
    pub unix_s: u64,
    pub took_s: f64,
}

/// green results by key, below the common git directory, so that all worktrees share them
pub struct Store {
    dir: PathBuf,
}

impl Store {
    pub fn of(root: &Path) -> Result<Store> {
        let common = git(
            root,
            &["rev-parse", "--path-format=absolute", "--git-common-dir"],
        )?;
        Ok(Store {
            dir: Path::new(common.trim_end()).join("gate"),
        })
    }

    /// a record that cannot be read is none: the stage runs
    pub fn get(&self, key: &str) -> Option<Record> {
        toml::from_str(&std::fs::read_to_string(self.dir.join(key)).ok()?).ok()
    }

    pub fn put(&self, keys: &[String], record: &Record) -> Result<()> {
        std::fs::create_dir_all(&self.dir)?;
        for key in keys {
            let new = self.dir.join(format!(".{key}.{}", std::process::id()));
            std::fs::write(&new, toml::to_string(record)?)?;
            std::fs::rename(&new, self.dir.join(key)).context("store a record")?;
        }
        Ok(())
    }

    pub fn forget(&self, keys: &[String]) -> Result<()> {
        for key in keys {
            match std::fs::remove_file(self.dir.join(key)) {
                Err(e) if e.kind() != ErrorKind::NotFound => {
                    return Err(e).context("remove the record of an older run");
                }
                _ => {}
            }
        }
        Ok(())
    }
}

const LOGS: &str = "target/gate";

/// held as long as this gate runs: a second one in the same tree would write the same logs
pub struct OnlyRun(File);

impl Drop for OnlyRun {
    fn drop(&mut self) {
        // closing is not enough while a process that another thread just forked has a copy
        let _ = flock(&self.0, FlockOperation::Unlock);
    }
}

pub fn only_run(root: &Path) -> Result<OnlyRun> {
    std::fs::create_dir_all(root.join(LOGS))?;
    let file = File::create(root.join(LOGS).join("lock"))?;
    flock(&file, FlockOperation::NonBlockingLockExclusive)
        .context("another cargo gate runs in this tree")?;
    Ok(OnlyRun(file))
}

/// the processes of a stage, all in the group of a shell. they end with it: when the stage is over,
/// at its limit, and when the gate itself is killed, because then the shell reads the end of its input
struct Group(Child);

impl Group {
    fn start() -> Result<Group> {
        let mut shell = Command::new("sh");
        shell.args(["-c", "read _; kill -KILL 0"]).process_group(0);
        shell.stdin(Stdio::piped()).stdout(Stdio::null());
        Ok(Group(shell.stderr(Stdio::null()).spawn().context("sh")?))
    }

    /// closes the input of the shell, and waits for it
    fn end(&mut self) {
        // an error says that it is gone already
        let _ = self.0.wait();
    }
}

impl Drop for Group {
    fn drop(&mut self) {
        self.end();
    }
}

pub struct Outcome {
    pub took_s: f64,
    /// relative to the root
    pub log: String,
    /// why it is red
    pub red: Option<String>,
}

/// one run of a stage
struct Run<'a> {
    root: &'a Path,
    rules: &'a Rules,
    stage: &'a Stage,
    env: Env,
    log: PathBuf,
    out: File,
    end: Instant,
    group: Group,
}

pub fn run(root: &Path, rules: &Rules, env: &Env, stage: &Stage) -> Result<Outcome> {
    let log = format!("{LOGS}/{}.log", stage.name.replace(':', "-"));
    let mut env = env.clone();
    env.extend(stage.env.iter().map(|(n, v)| (n.into(), v.into())));
    if stage.by_name {
        // it moves the turn for a lane and no result, so it is not in the key
        env.insert((&rules.scenarios.by_name).into(), "1".into());
    }
    let start = Instant::now();
    let mut run = Run {
        root,
        rules,
        stage,
        env,
        log: root.join(&log),
        out: File::create(root.join(&log))?,
        end: start + Duration::from_secs(stage.limit_s),
        group: Group::start()?,
    };
    let red = run.commands().err().map(|e| format!("{e:#}"));
    Ok(Outcome {
        took_s: start.elapsed().as_secs_f64(),
        log,
        red,
    })
}

impl Run<'_> {
    /// one after another until one fails
    fn commands(&mut self) -> Result<()> {
        let stage = self.stage;
        for (i, line) in stage.run.iter().enumerate() {
            let last = i + 1 == stage.run.len();
            for before in stage.before.iter().filter(|_| last) {
                if stage.names.iter().any(|n| n.contains(&before.scenario)) {
                    self.exec(&before.run.split_whitespace().collect::<Vec<_>>())?;
                }
            }
            let mut words: Vec<&str> = line.split_whitespace().collect();
            let mut expected = None;
            // the tests of the documentation have no list that tells what runs
            if line.starts_with("cargo test ") && !words.contains(&"--doc") {
                expected = Some(self.inventory(&words)?);
            }
            if last && !stage.names.is_empty() {
                words.extend(stage.names.iter().map(String::as_str));
                expected = Some(stage.names.len());
            }
            let output = self.exec(&words)?;
            if let Some(expected) = expected {
                let passed = passed(&output);
                ensure!(passed == expected, "{passed} of {expected} tests passed");
            }
            if i == 0
                && let Some(variable) = &stage.program
            {
                self.env.insert(variable.into(), built(&output)?.into());
            }
        }
        Ok(())
    }

    /// runs one command until it ends or the limit of the stage does, and gives what it printed
    fn exec(&mut self, words: &[&str]) -> Result<String> {
        let from = self.out.metadata()?.len();
        let mut child = Command::new(words[0])
            .args(&words[1..])
            .env_clear()
            .envs(&self.env)
            .current_dir(self.root)
            .process_group(self.group.0.id() as i32)
            .stdin(Stdio::null())
            .stdout(self.out.try_clone()?)
            .stderr(self.out.try_clone()?)
            .spawn()
            .with_context(|| words[0].to_string())?;
        let status = loop {
            if let Some(status) = child.try_wait()? {
                break status;
            }
            if Instant::now() > self.end {
                self.group.end();
                child.wait()?;
                bail!("stopped at its limit of {} s", self.stage.limit_s);
            }
            std::thread::sleep(Duration::from_millis(20));
        };
        let few = words.len().min(12);
        ensure!(status.success(), "{}: {status}", words[..few].join(" "));
        let mut log = File::open(&self.log)?;
        log.seek(SeekFrom::Start(from))?;
        let mut output = Vec::new();
        log.read_to_end(&mut output)?;
        Ok(String::from_utf8_lossy(&output).into_owned())
    }

    /// what the test binaries themselves say that they hold, against what the plan and the rules
    /// believe. gives the number of tests that this command has to run
    fn inventory(&mut self, words: &[&str]) -> Result<usize> {
        let ignored = self.list(words, true)?;
        let names = |tests: &BTreeSet<(String, String)>| -> BTreeSet<String> {
            tests.iter().map(|(_, name)| name.clone()).collect()
        };
        if !self.stage.known.is_empty() {
            same(&names(&ignored), &self.stage.known, "the sources")?;
        }
        if words.contains(&"--ignored") {
            ensure!(!ignored.is_empty(), "the test binary has no ignored test");
            return Ok(ignored.len());
        }
        // all tests of a crate: those that it leaves out have a stage, or stand in `opt_in`
        if words.contains(&"--tests") {
            let mut left_out = ignored.clone();
            left_out.retain(|(target, name)| !self.has_stage(target, name));
            let opt_in = self.stage.opt_in.iter().cloned().collect();
            same(&names(&left_out), &opt_in, "opt_in, and no stage runs them")?;
        }
        Ok(self.list(words, false)?.len() - ignored.len())
    }

    /// does a stage run this ignored test of the crate
    fn has_stage(&self, target: &str, name: &str) -> bool {
        self.rules.stage.iter().flat_map(|s| &s.run).any(|line| {
            let words: Vec<&str> = line.split_whitespace().collect();
            let has = |option: &str, is: &dyn Fn(&str) -> bool| {
                words.windows(2).any(|w| w[0] == option && is(w[1]))
            };
            words.contains(&"--ignored")
                && has("--package", &|p| self.stage.crates.iter().any(|c| c == p))
                && (has("--test", &|t| target == format!("tests/{t}.rs"))
                    || (target == "unittests src/lib.rs"
                        && has("--lib", &|filter| {
                            !filter.starts_with('-') && name.contains(filter)
                        })
                        && words.ends_with(&["--", "--ignored"])))
        })
    }

    /// target and name of each test
    fn list(&mut self, words: &[&str], ignored: bool) -> Result<BTreeSet<(String, String)>> {
        let mut words = words.to_vec();
        if !words.contains(&"--") {
            words.push("--");
        }
        if ignored && !words.contains(&"--ignored") {
            words.push("--ignored");
        }
        words.push("--list");
        let output = self.exec(&words)?;
        let mut tests = BTreeSet::new();
        let mut target = None;
        for line in output.lines() {
            // `Running tests/e2e.rs (target/...)` or `Running unittests src/lib.rs (target/...)`
            if let Some(running) = line.trim_start().strip_prefix("Running ") {
                target = running.split_once(" (").map(|(target, _)| target);
            } else if let Some(name) = line.strip_suffix(": test") {
                let target = target.with_context(|| format!("{name} is of no target"))?;
                tests.insert((target.to_string(), name.to_string()));
            }
        }
        Ok(tests)
    }
}

fn same(binary: &BTreeSet<String>, other: &BTreeSet<String>, what: &str) -> Result<()> {
    let only = |a: &BTreeSet<String>, b| {
        let names: Vec<_> = a.difference(b).map(String::as_str).collect();
        names.join(" ")
    };
    ensure!(
        binary == other,
        "only in the test binary: [{}], only in {what}: [{}]",
        only(binary, other),
        only(other, binary)
    );
    Ok(())
}

/// the program in the messages of `cargo build --message-format json-render-diagnostics`: wherever the
/// configuration of cargo and the variables of the caller put it
fn built(output: &str) -> Result<&str> {
    let mut programs = output
        .lines()
        .filter_map(|l| l.split_once("\"executable\":\"")?.1.split_once('"'));
    match (programs.next(), programs.next()) {
        (Some((path, _)), None) if !path.contains('\\') => Ok(path),
        _ => bail!("cargo does not name exactly one program that it built"),
    }
}

/// the sum of the `N passed` of every `test result:` line
fn passed(output: &str) -> usize {
    output
        .lines()
        .filter_map(|l| l.strip_prefix("test result: ")?.split_once(" passed"))
        .filter_map(|(head, _)| head.rsplit(' ').next()?.parse::<usize>().ok())
        .sum()
}

pub fn now_s() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}
