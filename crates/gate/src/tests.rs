mod tree;

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};

use clap::Parser;

use crate::inputs::Snapshot;
use crate::plan::{Ask, Planned, changed, plan};
use crate::rules::{Env, Rules, Tree, git, glob, output};
use crate::run::only_run;
use crate::{Cli, gate};

#[test]
fn globs() {
    for (pattern, path, matches) in [
        ("docs/**", "docs/adr/1.md", true),
        ("docs/**", "docs.md", false),
        ("crates/*/src/*.rs", "crates/a/src/lib.rs", true),
        ("crates/*/src/*.rs", "crates/a/src/b/c.rs", false),
        ("crates/*/src/**/tests.rs", "crates/a/src/tests.rs", true),
        (
            "crates/*/src/**/tests.rs",
            "crates/a/src/b/c/tests.rs",
            true,
        ),
        (
            "crates/*/src/**/tests.rs",
            "crates/a/src/b/mytests.rs",
            false,
        ),
        ("**/*.rs", "a/b.rs", true),
        ("a", "ab", false),
    ] {
        assert_eq!(glob(pattern, path), matches, "{pattern} {path}");
    }
}

fn read(root: &Path) -> anyhow::Result<(Rules, Tree)> {
    let rules = Rules::read(root)?;
    let env = rules.passed_on(std::env::vars_os().collect());
    let files = Snapshot::take(root, &env)?.files();
    Ok((rules, Tree::read(root, &env, files)?))
}

// a small workspace: b depends on a by an alias of the workspace, c depends on b only for its tests, d on
// nothing; e holds the scenarios and drives the program b

struct Repo(PathBuf);

impl Drop for Repo {
    fn drop(&mut self) {
        // best effort
        let _ = std::fs::remove_dir_all(self.0.parent().unwrap());
    }
}

const RULES: &str = r#"
base = "main"
everything = ["Cargo.lock", "Cargo.toml"]
nothing = ["docs/**", "gate.toml", ".gitignore"]
tests = ["crates/*/tests/**"]
env = ["AMBIENT", "CARGO_TARGET_*", "DOCKER_*", "RUSTUP_*"]
unset = ["CARGO*", "RUST*", "VR_*"]
[[stage]]
name = "unit"
limit_s = 60
each_crate = true
run = ["cargo test --offline --locked --package {crate} --tests"]
[[stage]]
name = "seeds"
limit_s = 60
crates = ["a"]
run = ["true"]
env = { SEEDS = "10" }
[[stage]]
name = "scenarios"
limit_s = 60
program = "VR_BIN"
crates = ["e"]
uses = ["b"]
paths = ["deploy/x.conf"]
run = [
    "cargo build --offline --locked --package b --message-format json-render-diagnostics",
    "cargo test --offline --locked --package e --test e2e -- --ignored --exact",
]
[crate.d]
paths = ["deploy/x.conf"]
[scenarios]
root = "crates/e/tests/e2e.rs"
smoke = ["g1"]
slow = ["m::slow"]
harness = ["harness_h"]
harness_paths = ["crates/e/**"]
opt_in = ["m::bench"]
measurements = ["m::slow"]
by_name = "VR_FILTERED"
[[area]]
name = "one"
paths = ["crates/a/src/one.rs"]
scenarios = ["m::"]
[[area]]
name = "two"
paths = ["crates/a/src/two.rs"]
scenarios = ["*"]
"#;

const MODULE: &str = "#[path = \"e2e/m.rs\"]\nmod m;\n";

impl Repo {
    fn new() -> Repo {
        static SEQ: AtomicUsize = AtomicUsize::new(0);
        let n = SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("vr-gate-{}-{n}/tree", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let repo = Repo(dir.canonicalize().unwrap());
        for (path, text) in [
            (".gitignore", "/target\n"),
            (
                "Cargo.toml",
                "[workspace]\nresolver = \"2\"\nmembers = [\"crates/*\"]\n[workspace.dependencies]\nalias = { package = \"a\", path = \"crates/a\" }\n",
            ),
            ("gate.toml", RULES),
            ("docs/a.md", "a"),
            ("deploy/x.conf", "x"),
            ("crates/a/src/lib.rs", ""),
            ("crates/a/src/one.rs", "1"),
            ("crates/a/src/two.rs", "2"),
            ("crates/a/tests/t.rs", ""),
            ("crates/b/src/main.rs", "fn main() {}\n"),
            ("crates/c/src/lib.rs", ""),
            ("crates/d/src/lib.rs", ""),
            ("crates/d/src/gone.rs", ""),
            ("crates/e/src/lib.rs", ""),
            (
                "crates/e/tests/e2e.rs",
                &(scenarios(&["g1", "g2", "harness_h"]) + MODULE),
            ),
            (
                "crates/e/tests/e2e/m.rs",
                &scenarios(&["s1", "slow", "bench"]),
            ),
        ] {
            repo.write(path, text);
        }
        for (name, deps) in [
            ("a", ""),
            ("b", "[dependencies]\nalias.workspace = true"),
            ("c", "[dev-dependencies]\nb = { path = \"../b\" }"),
            ("d", ""),
            ("e", ""),
        ] {
            repo.manifest(name, deps);
        }
        for args in [
            &["init", "-q", "-b", "main"][..],
            &["add", "."],
            &["commit", "-qm", "base"],
        ] {
            repo.git(args);
        }
        repo
    }

    fn manifest(&self, name: &str, deps: &str) {
        let package = format!("[package]\nname = \"{name}\"\nedition = \"2021\"\n{deps}\n");
        self.write(&format!("crates/{name}/Cargo.toml"), &package);
        if ('a'..='e').all(|c| self.0.join(format!("crates/{c}/Cargo.toml")).exists()) {
            let args = ["generate-lockfile", "--offline"];
            let cargo = &mut Command::new("cargo");
            output(cargo.args(args).current_dir(&self.0)).unwrap();
        }
    }

    fn write(&self, path: &str, text: &str) {
        let path = self.0.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }

    /// puts a program in front of those of the host, and gives the PATH for it
    fn program(&self, name: &str, text: &str) -> String {
        self.write(&format!("../bin/{name}"), &format!("#!/bin/sh\n{text}\n"));
        let bin = self.0.with_file_name("bin");
        output(Command::new("chmod").arg("+x").arg(bin.join(name))).unwrap();
        format!("{}:{}", bin.display(), std::env::var("PATH").unwrap())
    }

    fn remove(&self, path: &str) {
        std::fs::remove_file(self.0.join(path)).unwrap();
    }

    fn git(&self, args: &[&str]) {
        let config = [
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@t",
            "-c",
            "commit.gpgsign=false",
        ];
        git(&self.0, &[&config, args].concat()).unwrap();
    }

    fn rule(&self, old: &str, new: &str) {
        let rules = std::fs::read_to_string(self.0.join("gate.toml")).unwrap();
        assert!(rules.contains(old), "{old}");
        self.write("gate.toml", &rules.replace(old, new));
    }

    /// the command line, with one more variable: the exit, and what it printed or the error
    fn gate_in(&self, args: &str, variable: (&str, &str)) -> (Option<bool>, String) {
        let cli = std::iter::once("gate").chain(args.split_whitespace());
        let mut env: Env = std::env::vars_os().collect();
        env.insert(variable.0.into(), variable.1.into());
        let mut out = Vec::new();
        let result = gate(&Cli::try_parse_from(cli).unwrap(), &self.0, env, &mut out);
        match result {
            Ok(green) => (Some(green), String::from_utf8(out).unwrap()),
            Err(e) => (None, format!("{e:#}")),
        }
    }

    fn gate(&self, args: &str) -> (Option<bool>, String) {
        self.gate_in(args, ("AMBIENT", ""))
    }

    /// what ran, was reused and was red, from the last line
    fn counts(&self, args: &str) -> [usize; 3] {
        let out = self.gate(args).1;
        let last = out.lines().last().unwrap();
        ["ran", "reused", "red"].map(|what| {
            let words: Vec<&str> = last.split([' ', ',']).collect();
            let at = words.iter().position(|w| *w == what);
            let at = at.unwrap_or_else(|| panic!("{out}"));
            words[at - 1].parse().unwrap()
        })
    }

    fn plan(&self, ask: Ask) -> anyhow::Result<Vec<Planned>> {
        let (rules, tree) = read(&self.0)?;
        let files = changed(&self.0, "HEAD")?;
        plan(
            &rules,
            &tree,
            &files,
            &Ask {
                base: "HEAD",
                ..ask
            },
        )
    }

    /// what runs for the change: the names of the stages, and of the scenarios
    fn selected(&self, ask: Ask) -> String {
        let mut out = Vec::new();
        for p in self.plan(ask).unwrap().iter().filter(|p| p.selected) {
            let short = p.stage.name.replace("unit:", "");
            if p.stage.names.is_empty() {
                out.push(short);
            } else {
                out.push(p.stage.names.join("+"));
            }
        }
        out.join(" ")
    }

    fn after(&self, change: impl FnOnce(&Repo)) -> String {
        change(self);
        let out = self.selected(Ask::default());
        self.git(&["add", "."]);
        self.git(&["commit", "-qm", "next"]);
        out
    }
}

fn scenarios(names: &[&str]) -> String {
    let one = |n: &&str| format!("#[test]\n#[ignore]\nfn {n}() {{\n    let _ = 1;\n}}\n");
    names.iter().map(one).collect()
}

#[test]
fn the_change_holds_every_kind_of_difference() {
    let repo = Repo::new();
    repo.write("crates/d/src/committed.rs", "");
    repo.git(&["add", "."]);
    repo.git(&["commit", "-qm", "next"]);
    repo.write("crates/d/src/staged.rs", "");
    repo.git(&["add", "."]);
    repo.git(&["mv", "crates/a/src/one.rs", "crates/a/src/renamed.rs"]);
    repo.write("crates/a/src/two.rs", "unstaged");
    repo.write("crates/d/src/untracked é.rs", "");
    repo.remove("crates/d/src/gone.rs");
    let files = changed(&repo.0, "HEAD~1").unwrap();
    let files: Vec<&str> = files.iter().map(String::as_str).collect();
    assert_eq!(
        files,
        [
            "crates/a/src/one.rs",
            "crates/a/src/renamed.rs",
            "crates/a/src/two.rs",
            "crates/d/src/committed.rs",
            "crates/d/src/gone.rs",
            "crates/d/src/staged.rs",
            "crates/d/src/untracked é.rs",
        ]
    );
}

#[test]
fn a_change_selects_its_crate_and_all_that_depend_on_it() {
    let repo = Repo::new();
    // c depends on a over b, and on b only in its tests. the scenarios use b, and an area names one.rs
    let out = repo.after(|r| r.write("crates/a/src/one.rs", "new"));
    assert_eq!(out, "a b c seeds g1+m::s1 m::slow");
    // the tests of a crate are compiled by nobody else
    let out = repo.after(|r| r.write("crates/a/tests/t.rs", "// new"));
    assert_eq!(out, "a seeds");
    let out = repo.after(|r| r.write("crates/d/src/lib.rs", "new"));
    assert_eq!(out, "d");
    let out = repo.after(|r| r.remove("crates/d/src/gone.rs"));
    assert_eq!(out, "d");
    // a path that a rule adds to a crate; no area names it
    let out = repo.after(|r| r.write("deploy/x.conf", "new"));
    assert_eq!(out, "d g1+g2+m::s1");
}

#[test]
fn an_unknown_file_selects_everything_and_documents_nothing() {
    let repo = Repo::new();
    let all = "a b c d e seeds g1+g2+m::s1";
    assert_eq!(repo.after(|r| r.write("strange", "")), all);
    let lock = std::fs::read_to_string(repo.0.join("Cargo.lock")).unwrap();
    let out = repo.after(|r| r.write("Cargo.lock", &(lock + "# new\n")));
    assert_eq!(out, all);
    // a file of a known crate that no area names
    let out = repo.after(|r| r.write("crates/a/src/three.rs", ""));
    assert_eq!(out, "a b c seeds g1+g2+m::s1");
    assert_eq!(repo.after(|r| r.write("docs/a.md", "new")), "");
    // a stage that a rule forgot: the change is code, and nothing would run
    let rules = RULES.replace("each_crate = true", "crates = [\"b\"]");
    repo.write("gate.toml", &rules);
    repo.write("crates/d/src/new.rs", "");
    assert!(repo.plan(Ask::default()).is_err());
}

#[test]
fn a_changed_scenario_selects_itself_and_the_harness() {
    let repo = Repo::new();
    let m = "crates/e/tests/e2e/m.rs";
    let text = scenarios(&["s1", "slow", "bench"]);
    let out = repo.after(|r| r.write(m, &text.replacen("= 1", "= 2", 1)));
    assert_eq!(out, "e harness_h+m::s1");
    let out = repo.after(|r| r.write(m, &("use a;\n".to_string() + &text)));
    assert_eq!(out, "e harness_h+m::s1 m::slow");
    // the second scenario would be lost in the text of the first
    let odd = "#[test]\n#[ignore]\nfn one() {}\n#[test]\n#[ignore]\nfn two(\n) {\n}\n";
    repo.write(m, odd);
    let error = repo.plan(Ask::default()).err().unwrap().to_string();
    assert!(error.contains("cannot read"), "{error}");
    repo.write(m, &("use a;\n".to_string() + &text));
    let root = scenarios(&["g1", "g2", "harness_h"]) + MODULE + "fn helper() {}\n";
    let out = repo.after(|r| r.write("crates/e/tests/e2e.rs", &root));
    assert_eq!(out, "e g1+g2+harness_h+m::s1");
    // a slow one of the root can use the helper too
    let out = repo.after(|r| {
        r.rule("slow = [\"m::slow\"]", "slow = [\"m::slow\", \"g2\"]");
        r.write("crates/e/tests/e2e.rs", &(root + "fn other() {}\n"));
    });
    assert_eq!(out, "e g1+g2+harness_h+m::s1");
}

#[test]
fn the_command_line_names_tiers_stages_and_scenarios() {
    let repo = Repo::new();
    let full = Ask {
        full: true,
        ..Ask::default()
    };
    assert_eq!(repo.selected(full), "a b c d e seeds g1+g2+m::s1");
    let slow = Ask {
        full: true,
        slow: true,
        ..Ask::default()
    };
    let all = "a b c d e seeds g1+g2+harness_h+m::s1 m::slow";
    assert_eq!(repo.selected(slow), all);
    let named = |filters: &str| {
        let filters: Vec<String> = filters.split(' ').map(String::from).collect();
        repo.plan(Ask {
            filters: &filters,
            ..Ask::default()
        })
        .map(|stages| {
            let run = stages.into_iter().filter(|p| p.selected);
            run.map(|p| p.stage.name + "/" + &p.stage.names.join("+"))
                .collect::<Vec<_>>()
        })
    };
    assert_eq!(named("unit:d").unwrap(), ["unit:d/"]);
    assert!(named("scenarios").is_err());
    assert!(named("scenarios g1").is_err());
    assert_eq!(named("measurements").unwrap(), ["measurements/m::slow"]);
    // the scenarios that a part of a name finds do not stand for the stage that has it too
    assert_eq!(
        named("s").unwrap(),
        [
            "seeds/",
            "scenarios/harness_h+m::s1",
            "measurements/m::slow"
        ]
    );
    // with a change a filter picks from what it selects, unless it names nothing of that
    repo.write("crates/c/src/lib.rs", "new");
    assert_eq!(named("unit").unwrap(), ["unit:c/"]);
    assert_eq!(named("unit:d").unwrap(), ["unit:d/"]);
    repo.write("crates/a/src/one.rs", "new");
    assert_eq!(named("scenarios").unwrap(), ["scenarios/g1+m::s1"]);
    assert_eq!(named("scenarios g2").unwrap(), ["scenarios/g1+g2+m::s1"]);
    assert_eq!(named("measurements").unwrap(), ["measurements/m::slow"]);
    let both = ["scenarios/m::s1", "measurements/m::slow"];
    assert_eq!(named("m::s").unwrap(), both);
    assert!(named("nonsense").is_err());
    assert!(named("m::bench").is_err());
    let cli = Cli::try_parse_from(["gate", "--full", "unit"]).unwrap();
    assert_eq!(
        repo.selected(Ask {
            full: cli.full,
            filters: &cli.filters,
            ..Ask::default()
        }),
        "a b c d e"
    );
}

#[test]
fn every_kind_of_dependency_is_seen() {
    let repo = Repo::new();
    for deps in [
        "[dependencies]\nx = { package = \"a\", path = \"../a\" }",
        "[dependencies]\na = { path = \"../a\", optional = true }",
        "[target.'cfg(windows)'.dependencies]\na = { path = \"../a\" }",
        "[build-dependencies]\na = { path = \"../a\" }",
        "[dev-dependencies]\nalias.workspace = true",
    ] {
        repo.manifest("d", deps);
        let (_, tree) = read(&repo.0).unwrap();
        assert!(tree.depends(&["d".into()], "a"), "{deps}");
        assert!(!tree.depends(&["d".into()], "b"), "{deps}");
    }
    // over a crate that comes later in the list
    repo.manifest("e", "[dependencies]\nalias.workspace = true");
    repo.manifest("d", "[dependencies]\ne = { path = \"../e\" }");
    let (_, tree) = read(&repo.0).unwrap();
    assert!(tree.depends(&["d".into()], "a"));
    // nothing sees a change of a crate outside of the tree
    let package = "[package]\nname = \"out\"\n[workspace]\n";
    repo.write("../out/Cargo.toml", package);
    repo.write("../out/src/lib.rs", "");
    repo.manifest("d", "[dependencies]\nout = { path = \"../../../out\" }");
    let error = read(&repo.0).err().unwrap().to_string();
    assert!(error.contains("not in a directory below"), "{error}");
}

fn keys(repo: &Repo, stage: &str, names: &[&str], variable: (&str, &str)) -> Vec<String> {
    let rules = Rules::read(&repo.0).unwrap();
    let mut env: Env = std::env::vars_os().collect();
    env.insert(variable.0.into(), variable.1.into());
    let env = rules.passed_on(env);
    let snapshot = Snapshot::take(&repo.0, &env).unwrap();
    let tree = Tree::read(&repo.0, &env, snapshot.files()).unwrap();
    let mut stages = rules.stages(&tree).unwrap().into_iter();
    let mut stage = stages.find(|s| s.name == stage).unwrap();
    stage.names = names.iter().map(|n| n.to_string()).collect();
    snapshot.keys(&rules, &tree, &env, &stage)
}

/// each part of the key alone changes it, and a file that is no input does not
#[test]
fn the_key_holds_every_input() {
    let repo = Repo::new();
    let none = ("VR_REMOVED", "1");
    let (c, seeds, scenarios) = ("unit:c", "seeds", "scenarios");
    let changed = |what: &str, stage: &str, change: &dyn Fn()| {
        let before = keys(&repo, stage, &[], none);
        change();
        assert_ne!(keys(&repo, stage, &[], none), before, "{what}");
    };
    let mut seen = BTreeSet::from([keys(&repo, c, &[], none)]);
    for variable in [
        ("AMBIENT", ""),
        ("AMBIENT", "x"),
        ("DOCKER_HOST", "x"),
        ("DOCKER_CONTEXT", "x"),
        ("CARGO_TARGET_DIR", "x"),
    ] {
        assert!(seen.insert(keys(&repo, c, &[], variable)), "{variable:?}");
    }
    // programs that say something else than those of the host
    let sysroot = output(Command::new("rustc").args(["--print", "sysroot"])).unwrap();
    let other_rustc = format!(
        "[ $1 = -Vv ] && echo other\nexec {}/bin/rustc \"$@\"",
        sysroot.trim_end()
    );
    for (program, text) in [
        ("docker", "echo one"),
        ("docker", "echo two"),
        ("rustc", &other_rustc),
    ] {
        let path = repo.program(program, text);
        assert!(seen.insert(keys(&repo, c, &[], ("PATH", &path))), "{text}");
    }

    changed("configuration above the tree", c, &|| {
        repo.write("../.cargo/config.toml", "[profile.dev]\ndebug = false\n");
    });
    for (old, new, stage) in [
        ("--tests", "--lib", c),
        ("unset = [", "unset = [\"SOME_*\", ", c),
        ("env = [\"AMBIENT\"", "env = [\"AMBIENT\", \"NOT_SET\"", c),
        ("SEEDS = \"10\"", "SEEDS = \"20\"", seeds),
        ("program = \"VR_BIN\"", "program = \"VR_OTHER\"", scenarios),
        ("[crate.d]", "[crate.c]\nopt_in = [\"x\"]\n[crate.d]", c),
    ] {
        changed(new, stage, &|| repo.rule(old, new));
    }
    for (stage, file) in [
        (c, "crates/c/Cargo.toml"),
        (c, "crates/b/Cargo.toml"),
        (c, "crates/a/src/one.rs"),
        (c, "Cargo.lock"),
        (c, "crates/a/src/untracked.rs"),
        (seeds, "crates/a/tests/t.rs"),
        (scenarios, "deploy/x.conf"),
        (scenarios, "crates/a/src/two.rs"),
        (scenarios, "crates/e/tests/e2e/m.rs"),
        // no rule names it, so it selects every stage
        (c, "strange"),
    ] {
        let old = std::fs::read_to_string(repo.0.join(file)).unwrap_or_default();
        let text = format!("{old}\n# changed\n");
        changed(file, stage, &|| repo.write(file, &text));
    }

    let before = keys(&repo, c, &[], none);
    repo.write("crates/d/src/lib.rs", "changed");
    repo.write("crates/a/tests/t.rs", "changed again");
    repo.write("docs/a.md", "changed");
    assert_eq!(keys(&repo, c, &[], none), before);
}

#[test]
fn two_worktrees_and_two_runs_share_the_keys_of_a_scenario() {
    let (one, two) = (Repo::new(), Repo::new());
    let none = ("VR_REMOVED", "1");
    let both = keys(&one, "scenarios", &["g1", "g2"], none);
    assert_eq!(both, keys(&two, "scenarios", &["g1", "g2"], none));
    assert_eq!(both[1..], keys(&two, "scenarios", &["g2"], none));
    assert_ne!(both[0], both[1]);
}

const SEEDS: &str = "run = [\"true\"]";

#[test]
fn a_red_run_takes_back_an_older_green() {
    let repo = Repo::new();
    repo.rule(SEEDS, "run = [\"test ! -e .git/red\"]");
    assert_eq!(repo.counts("seeds"), [1, 0, 0]);
    let record = std::fs::read_dir(repo.0.join(".git/gate"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let text = std::fs::read_to_string(&record).unwrap();
    assert!(!text.contains("stage ="), "{text}");
    assert_eq!(repo.counts("seeds"), [0, 1, 0]);
    std::fs::write(record, format!("stage = \"seeds\"\n{text}")).unwrap();
    assert_eq!(repo.counts("seeds"), [0, 1, 0]);
    for forced in ["seeds --again", "--full"] {
        repo.write(".git/red", "");
        assert_eq!(repo.gate(forced).0, Some(false));
        assert_eq!(repo.counts("seeds"), [1, 0, 1], "after {forced}");
        repo.remove(".git/red");
        assert_eq!(repo.counts("seeds"), [1, 0, 0]);
        assert_eq!(repo.counts("seeds"), [0, 1, 0]);
    }
    // a run that is killed says nothing either: the older record is gone before the stage starts
    repo.write(".git/look.sh", "test -z \"$(ls .git/gate)\"");
    repo.remove("gate.toml");
    repo.write(
        "gate.toml",
        &RULES.replace(SEEDS, "run = [\"sh .git/look.sh\"]"),
    );
    for key in std::fs::read_dir(repo.0.join(".git/gate")).unwrap() {
        std::fs::remove_file(key.unwrap().path()).unwrap();
    }
    assert_eq!(repo.counts("seeds"), [1, 0, 0]);
    assert_eq!(repo.counts("seeds --again"), [1, 0, 0]);
    // another worktree stores a green while this run is on its way to red
    repo.write(".git/look.sh", "true");
    assert_eq!(repo.counts("seeds"), [0, 1, 0]);
    let (gate, kept) = (repo.0.join(".git/gate"), repo.0.join(".git/kept"));
    output(Command::new("cp").arg("-R").args([gate, kept])).unwrap();
    repo.write(".git/look.sh", "cp .git/kept/* .git/gate; false");
    assert_eq!(repo.counts("seeds --again"), [1, 0, 1]);
    assert_eq!(repo.counts("seeds"), [1, 0, 1]);
}

#[test]
fn inputs_that_change_during_a_run_make_it_inconclusive() {
    let repo = Repo::new();
    // no input of the stage that runs, but of one that the plan has left out
    repo.rule(SEEDS, "run = [\"touch crates/d/src/new.rs docs/new.md\"]");
    let (green, out) = repo.gate("seeds unit:a");
    assert_eq!(green, Some(false), "{out}");
    let last = out.lines().last().unwrap();
    assert!(last.starts_with("INCONCLUSIVE, changed during the run: crates/d/src/new.rs:"));
    // now it is there from the start, and nothing was stored. a document may change
    repo.remove("docs/new.md");
    assert_eq!(repo.counts("seeds"), [1, 0, 0]);
    repo.remove("crates/d/src/new.rs");
    // every result is reused, and the change comes right after the first look at the files
    repo.rule("run = [\"touch crates/d/src/new.rs docs/new.md\"]", SEEDS);
    let path = repo.program("docker", "echo one");
    assert_eq!(repo.gate_in("seeds", ("PATH", &path)).0, Some(true));
    let path = repo.program("docker", "echo one; touch crates/d/src/new.rs");
    let (green, out) = repo.gate_in("seeds", ("PATH", &path));
    assert_eq!(green, Some(false), "{out}");
    assert!(
        out.contains("reused") && out.contains("INCONCLUSIVE"),
        "{out}"
    );

    std::os::unix::fs::symlink("nowhere", repo.0.join("crates/d/src/link.rs")).unwrap();
    let (green, error) = repo.gate("seeds");
    assert!(green.is_none() && error.contains("read the input crates/d/src/link.rs"));
    repo.remove("crates/d/src/link.rs");
    repo.write(".gitignore", "/target\n*.gen.rs\n");
    repo.write("crates/d/src/x.gen.rs", "");
    let (green, error) = repo.gate("seeds");
    assert!(green.is_none() && error.contains("git ignores"), "{error}");
}

#[test]
fn a_stage_ends_at_its_limit_with_all_its_processes() {
    let repo = Repo::new();
    repo.rule("\"seeds\"\nlimit_s = 60", "\"seeds\"\nlimit_s = 1");
    repo.rule(SEEDS, "run = [\"sh .git/long.sh\"]");
    repo.write(".git/long.sh", "sleep 60 &\necho $! > .git/pid\nwait\n");
    let (green, out) = repo.gate("seeds");
    assert_eq!(green, Some(false));
    assert!(
        out.contains("RED") && out.contains("stopped at its limit of 1 s"),
        "{out}"
    );
    let pid = std::fs::read_to_string(repo.0.join(".git/pid")).unwrap();
    let process = Command::new("ps")
        .args(["-o", "stat=", "-p", pid.trim()])
        .output()
        .unwrap();
    // a killed grandchild can still have a pid until init reaps it
    let state = std::str::from_utf8(&process.stdout).unwrap().trim();
    let gone = process.status.code() == Some(1) && state.is_empty() && process.stderr.is_empty();
    let zombie = process.status.success() && state.starts_with('Z');
    assert!(
        gone || zombie,
        "ps for child {pid}: {} ({state}) {}",
        process.status,
        String::from_utf8_lossy(&process.stderr)
    );
}

#[test]
fn a_second_gate_in_one_tree_is_refused() {
    let repo = Repo::new();
    let first = only_run(&repo.0).unwrap();
    let (green, error) = repo.gate("seeds");
    assert!(
        green.is_none() && error.contains("another cargo gate"),
        "{error}"
    );
    assert_eq!(repo.gate("seeds --plan").0, Some(true));
    drop(first);
    assert_eq!(repo.gate("seeds").0, Some(true));
}

/// scenarios that say what they were given, and one that fails while .git/red is there
fn telling(repo: &Repo) {
    let g1 = r#"#[test]
#[ignore]
fn g1() {
    let program = std::process::Command::new(std::env::var("VR_BIN").unwrap()).output().unwrap();
    std::fs::write("../../.git/program", program.stdout).unwrap();
    let filtered = std::env::var("VR_FILTERED").unwrap_or_default();
    std::fs::write("../../.git/filtered", filtered).unwrap();
}
"#;
    let root = g1.to_string() + &scenarios(&["g2", "harness_h"]) + MODULE;
    repo.write("crates/e/tests/e2e.rs", &root);
    let red = "assert!(!std::path::Path::new(\"../../.git/red\").exists())";
    let module = scenarios(&["s1", "slow", "bench"]).replacen("let _ = 1", red, 1);
    repo.write("crates/e/tests/e2e/m.rs", &module);
    repo.write("crates/b/src/main.rs", "fn main() { print!(\"one\") }\n");
    repo.git(&["add", "."]);
    repo.git(&["commit", "-qm", "next"]);
}

#[test]
fn the_scenarios_get_the_program_that_this_run_built() {
    let repo = Repo::new();
    telling(&repo);
    let said = |what: &str| std::fs::read_to_string(repo.0.join(".git").join(what)).unwrap();
    assert_eq!(repo.counts("g1"), [1, 0, 0]);
    assert_eq!((&*said("program"), &*said("filtered")), ("one", "1"));
    // the old one stays where a harness would look for it
    let version = output(Command::new("rustc").arg("-vV")).unwrap();
    let host = version.lines().find_map(|l| l.strip_prefix("host: "));
    let config = format!(
        "[build]\ntarget-dir = \"elsewhere\"\ntarget = \"{}\"\n",
        host.unwrap()
    );
    repo.write("../.cargo/config.toml", &config);
    repo.write("crates/b/src/main.rs", "fn main() { print!(\"two\") }\n");
    // the change selects it, and nobody named it. a value of the caller does not reach it
    let (green, out) = repo.gate_in("", ("VR_FILTERED", "1"));
    assert_eq!(green, Some(true), "{out}");
    assert_eq!((&*said("program"), &*said("filtered")), ("two", ""));
    assert!(repo.0.join("target/debug/b").exists());
}

#[test]
fn a_command_of_some_scenarios_runs_for_them_alone_and_is_in_their_key() {
    let repo = Repo::new();
    let program = "program = \"VR_BIN\"\n";
    let before = "before = [{ scenario = \"m::\", run = \"echo second build\" }]\n";
    repo.rule(program, &format!("{program}{before}"));
    let ran = |args: &str| {
        assert_eq!(repo.counts(args), [1, 0, 0]);
        let log = std::fs::read_to_string(repo.0.join("target/gate/scenarios.log")).unwrap();
        log.matches("second build\n").count()
    };
    assert_eq!(ran("g1"), 0);
    assert_eq!(ran("m::s1 g2"), 1);
    assert_eq!(repo.counts("m::s1"), [0, 1, 0]);
    repo.rule("echo second", "echo another second");
    assert_eq!(ran("m::s1"), 1);
}

#[test]
fn a_scenario_that_turns_red_alone_is_red_in_every_later_run() {
    let repo = Repo::new();
    telling(&repo);
    assert_eq!(repo.counts("g1 m::s1"), [1, 0, 0]);
    assert_eq!(repo.counts("g1 m::s1"), [0, 1, 0]);
    repo.write(".git/red", "");
    assert_eq!(repo.counts("m::s1 --again"), [1, 0, 1]);
    let (green, out) = repo.gate("g1 m::s1");
    assert_eq!(green, Some(false));
    // the other one is green still, and does not run again
    assert!(out.contains("1 of 2 green"), "{out}");
    let log = std::fs::read_to_string(repo.0.join("target/gate/scenarios.log")).unwrap();
    assert!(
        log.contains("test m::s1 ... FAILED") && !log.contains("test g1 ..."),
        "{log}"
    );
    // a green measurement is not kept
    let kept = || std::fs::read_dir(repo.0.join(".git/gate")).unwrap().count();
    let before = kept();
    assert_eq!(repo.counts("m::slow"), [1, 0, 0]);
    assert_eq!(kept(), before);
}

#[test]
fn a_plan_prints_what_a_run_runs() {
    let repo = Repo::new();
    repo.rule(
        r#"    "cargo test --offline --locked --package e"#,
        r#"    "echo test result: ok. 100 passed",
    "cargo test --offline --locked --package e"#,
    );
    repo.write("crates/a/src/two.rs", "new");
    let stages = |out: &str, state: &str| -> Vec<String> {
        let lines = out.lines().filter(|l| l.starts_with(state));
        lines
            .map(|l| l[19..].split(' ').next().unwrap().to_string())
            .collect()
    };
    let plan = repo.gate("--plan").1;
    let (green, out) = repo.gate("");
    assert_eq!(green, Some(true), "{out}");
    let run = stages(&out, "ran ");
    assert_eq!(stages(&plan, "run "), run);
    assert_eq!(run.len(), 5);
    let last = out.lines().last().unwrap();
    assert!(
        last.starts_with("GREEN: 5 ran, 0 reused") && last.matches(" s;").count() == 2,
        "{last}"
    );
    let log = std::fs::read_to_string(repo.0.join("target/gate/scenarios.log")).unwrap();
    assert!(log.contains("test result: ok. 100 passed\n"), "{log}");
    let ran = log
        .lines()
        .filter_map(|l| l.strip_prefix("test ")?.strip_suffix(" ... ok"));
    let planned = plan
        .lines()
        .filter(|l| l.starts_with("          "))
        .map(str::trim);
    assert_eq!(ran.collect::<BTreeSet<_>>(), planned.collect());
}

#[test]
fn the_test_binary_says_which_tests_there_are() {
    let repo = Repo::new();
    let red = |args: &str, why: &str| {
        let (green, out) = repo.gate(args);
        assert!(green == Some(false) && out.contains(why), "{why}: {out}");
    };
    let root = std::fs::read_to_string(repo.0.join("crates/e/tests/e2e.rs")).unwrap();
    let hidden = root.clone() + "#[test]\n#[cfg_attr(all(), ignore)]\nfn hidden() {}\n";
    repo.write("crates/e/tests/e2e.rs", &hidden);
    red("g1", "only in the test binary: [hidden]");
    let gone = root.replacen("#[test]", "#[cfg(any())]\n#[test]", 1);
    repo.write("crates/e/tests/e2e.rs", &gone);
    red("g2", "only in the sources: [g1]");

    // an ignored test in a file that is the target of no stage
    repo.write("crates/d/tests/x.rs", "#[test]\n#[ignore]\nfn lost() {}\n");
    red("unit:d", "only in the test binary: [lost]");
    repo.rule("[crate.d]", "[crate.d]\nopt_in = [\"lost\"]");
    assert_eq!(repo.counts("unit:d"), [1, 0, 0]);
    repo.remove("crates/d/tests/x.rs");
    red("unit:d", "no stage runs them: [lost]");
    repo.rule("opt_in = [\"lost\"]", "");

    repo.rule(
        "[crate.d]",
        r#"[[stage]]
name = "docker:d"
limit_s = 60
crates = ["d"]
run = ["cargo test --offline --locked --package d --lib native_ -- --ignored"]

[crate.d]"#,
    );
    repo.write(
        "crates/d/src/lib.rs",
        "#[test]\n#[ignore]\nfn native_one() {}\n#[test]\n#[ignore]\nfn uncovered() {}\n",
    );
    red("unit:d", "only in the test binary: [uncovered]");
    assert_eq!(repo.counts("docker:d"), [1, 0, 0]);

    // a test that ends the program takes the others with it, and cargo sees a success
    let quits = "#[test]\nfn a() {}\n#[test]\nfn quits() { std::process::exit(0) }\n";
    repo.write("crates/d/src/lib.rs", quits);
    red("unit:d", "of 2 tests passed");
}
