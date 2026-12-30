//! gate.toml, and the files and crates of the working tree that its rules speak about

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{Context, Result, ensure};
use serde::Deserialize;

/// the variables of the caller, or those that a child gets
pub type Env = BTreeMap<OsString, OsString>;

/// see the comments in gate.toml
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Rules {
    pub base: String,
    #[serde(default)]
    pub quick: Vec<String>,
    pub everything: Vec<String>,
    pub nothing: Vec<String>,
    pub tests: Vec<String>,
    pub env: Vec<String>,
    pub unset: Vec<String>,
    pub stage: Vec<Stage>,
    #[serde(default, rename = "crate")]
    pub crates: BTreeMap<String, CrateRule>,
    pub scenarios: ScenarioRules,
    pub area: Vec<Area>,
}

#[derive(Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Stage {
    pub name: String,
    pub run: Vec<String>,
    #[serde(default)]
    pub each_crate: bool,
    /// read every file without making an unknown path a known one
    #[serde(default)]
    pub all_files: bool,
    #[serde(default)]
    pub slow: bool,
    #[serde(default)]
    pub crates: Vec<String>,
    #[serde(default)]
    pub uses: Vec<String>,
    #[serde(default)]
    pub paths: Vec<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    pub limit_s: u64,
    #[serde(default)]
    pub program: Option<String>,
    #[serde(default)]
    pub before: Vec<Before>,
    /// tests that the stage leaves out, shown in its line
    #[serde(skip)]
    pub opt_in: Vec<String>,
    /// scenarios: added to the last command, and each has to pass
    #[serde(skip)]
    pub names: Vec<String>,
    /// every scenario that the plan found in the sources: the test binary has to have the same
    #[serde(skip)]
    pub known: BTreeSet<String>,
    /// a person asked for the scenarios by name
    #[serde(skip)]
    pub by_name: bool,
}

/// a command in front of the last one of a stage, when one of its scenarios has this in its name
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Before {
    pub scenario: String,
    pub run: String,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CrateRule {
    #[serde(default)]
    pub paths: Vec<String>,
    #[serde(default)]
    pub opt_in: Vec<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScenarioRules {
    pub root: String,
    pub smoke: Vec<String>,
    pub slow: Vec<String>,
    pub harness: Vec<String>,
    pub harness_paths: Vec<String>,
    pub opt_in: Vec<String>,
    pub measurements: Vec<String>,
    pub by_name: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Area {
    pub name: String,
    pub paths: Vec<String>,
    pub scenarios: Vec<String>,
}

/// `*` is a part of one path element, `**` any number of elements or characters
pub fn glob(pattern: &str, path: &str) -> bool {
    fn at(p: &[u8], s: &[u8]) -> bool {
        match p {
            [] => s.is_empty(),
            [b'*', b'*', rest @ ..] => {
                // `a/**/b` is also `a/b`
                rest.strip_prefix(b"/").is_some_and(|r| at(r, s))
                    || (0..=s.len()).any(|i| at(rest, &s[i..]))
            }
            [b'*', rest @ ..] => (0..=s.len())
                .take_while(|&i| i == 0 || s[i - 1] != b'/')
                .any(|i| at(rest, &s[i..])),
            [c, rest @ ..] => s.first() == Some(c) && at(rest, &s[1..]),
        }
    }
    at(pattern.as_bytes(), path.as_bytes())
}

pub fn any(patterns: &[String], path: &str) -> bool {
    patterns.iter().any(|p| glob(p, path))
}

pub struct Package {
    dir: String,
    /// direct dependencies inside the workspace, those of tests and build scripts included
    deps: BTreeSet<String>,
}

/// the working tree: what git tracks or would add
pub struct Tree {
    pub root: PathBuf,
    pub files: BTreeSet<String>,
    pub packages: BTreeMap<String, Package>,
}

/// what a command prints, when it succeeds
pub fn output(command: &mut Command) -> Result<String> {
    let out = command.output();
    let out = out.with_context(|| format!("run {command:?}"))?;
    ensure!(
        out.status.success(),
        "{:?} {:?}: {}",
        command.get_program(),
        command.get_args().collect::<Vec<_>>(),
        String::from_utf8_lossy(&out.stderr).trim()
    );
    String::from_utf8(out.stdout).context("output that is not UTF-8")
}

pub fn git(root: &Path, args: &[&str]) -> Result<String> {
    output(Command::new("git").arg("-C").arg(root).args(args))
}

/// the paths in the output of a git command with -z
pub fn git_paths(root: &Path, args: &[&str]) -> Result<BTreeSet<String>> {
    let out = git(root, args)?;
    Ok(out
        .split('\0')
        .filter(|p| !p.is_empty())
        .map(String::from)
        .collect())
}

impl Tree {
    /// `cargo tree` knows aliases, renames, platforms and optional dependencies, and its text needs no
    /// parser of JSON. each crate of the workspace is at depth 0, and what it names itself follows at 1
    pub fn read(root: &Path, env: &Env, files: BTreeSet<String>) -> Result<Tree> {
        let args = "tree --offline --locked --workspace --target all --all-features \
            -e normal,build,dev --depth 1 --no-dedupe --prefix depth --format {p}";
        let mut cargo = Command::new("cargo");
        cargo.args(args.split_whitespace()).current_dir(root);
        let text = output(cargo.env_clear().envs(env))?;
        let mut packages: BTreeMap<String, Package> = BTreeMap::new();
        let mut current = String::new();
        for line in text.lines() {
            // `1name v0.1.0 (/its/directory)`; without a directory it comes from a registry
            let Some((package, dir)) = line.split_once(" (/") else {
                continue;
            };
            let dir = format!("/{}", dir.trim_end_matches(" (proc-macro)"));
            let dir = Path::new(dir.trim_end_matches(')'));
            let dir = dir.strip_prefix(root).ok().and_then(Path::to_str);
            let dir = dir
                .filter(|d| !d.is_empty())
                .with_context(|| format!("{line}: not in a directory below {}", root.display()))?;
            let (depth, package) = package.split_at(1);
            let name = package.split(' ').next().unwrap_or_default();
            if depth == "0" {
                current = name.to_string();
                let (dir, deps) = (dir.to_string(), BTreeSet::new());
                packages.insert(current.clone(), Package { dir, deps });
            } else if let Some(package) = packages.get_mut(&current) {
                package.deps.insert(name.to_string());
            }
        }
        ensure!(!packages.is_empty(), "cargo tree names no crate");

        let mut args = vec!["ls-files", "-oi", "--exclude-standard", "-z", "--"];
        let sources: Vec<String> = packages
            .values()
            .flat_map(|p| [format!("{}/*.rs", p.dir), format!("{}/*.toml", p.dir)])
            .collect();
        args.extend(sources.iter().map(String::as_str));
        let hidden = git_paths(root, &args)?;
        ensure!(
            hidden.is_empty(),
            "git ignores {hidden:?}, but a build can read them"
        );
        Ok(Tree {
            root: root.to_path_buf(),
            files,
            packages,
        })
    }

    /// the crate that a file belongs to
    pub fn owner(&self, file: &str) -> Option<&str> {
        self.packages
            .iter()
            .filter(|(_, p)| {
                file.strip_prefix(&p.dir)
                    .is_some_and(|rest| rest.starts_with('/'))
            })
            .max_by_key(|(_, p)| p.dir.len())
            .map(|(name, _)| name.as_str())
    }

    /// is `dep` one of `crates`, or does one of them depend on it
    pub fn depends(&self, crates: &[String], dep: &str) -> bool {
        let mut seen: BTreeSet<&str> = BTreeSet::new();
        let mut next: Vec<&str> = crates.iter().map(String::as_str).collect();
        while let Some(name) = next.pop() {
            if seen.insert(name)
                && let Some(package) = self.packages.get(name)
            {
                next.extend(package.deps.iter().map(String::as_str));
            }
        }
        seen.contains(dep)
    }
}

impl Rules {
    pub fn read(root: &Path) -> Result<Rules> {
        let text = std::fs::read_to_string(root.join("gate.toml")).context("gate.toml")?;
        toml::from_str(&text).context("gate.toml")
    }

    /// what a child gets of the variables of the caller. the key holds those that `env` names, and
    /// nothing of the families in `unset` acts without being in it
    pub fn passed_on(&self, mut env: Env) -> Env {
        env.retain(|name, _| {
            let name = name.to_string_lossy();
            any(&self.env, &name) || !any(&self.unset, &name)
        });
        env
    }

    /// the stages, with one for each crate where the rule says so
    pub fn stages(&self, tree: &Tree) -> Result<Vec<Stage>> {
        let mut out = Vec::new();
        for rule in &self.stage {
            ensure!(!rule.run.is_empty(), "stage {} runs nothing", rule.name);
            for name in rule.crates.iter().chain(&rule.uses) {
                ensure!(
                    tree.packages.contains_key(name),
                    "stage {} names {name}, which is no crate",
                    rule.name
                );
            }
            if !rule.each_crate {
                out.push(rule.clone());
                continue;
            }
            for name in tree.packages.keys() {
                let mut stage = rule.clone();
                stage.name = format!("{}:{name}", rule.name);
                stage.crates = vec![name.clone()];
                stage.run = rule
                    .run
                    .iter()
                    .map(|r| r.replace("{crate}", name))
                    .collect();
                if let Some(extra) = self.crates.get(name) {
                    stage.paths.extend(extra.paths.iter().cloned());
                    stage.opt_in = extra.opt_in.clone();
                }
                out.push(stage);
            }
        }
        Ok(out)
    }

    /// a file that no rule names and that belongs to no crate: every stage can depend on it
    pub fn unknown(&self, tree: &Tree, file: &str) -> bool {
        let paths = self.stage.iter().map(|s| &s.paths);
        let mut named = paths
            .chain(self.crates.values().map(|c| &c.paths))
            .chain([&self.everything, &self.nothing]);
        tree.owner(file).is_none() && !named.any(|p| any(p, file))
    }

    /// does the result of a stage depend on this file. selection and the key both ask here, so a file
    /// that selects a stage is in its key too
    pub fn is_input(&self, tree: &Tree, stage: &Stage, file: &str) -> bool {
        if stage.all_files
            || any(&self.everything, file)
            || any(&stage.paths, file)
            || self.unknown(tree, file)
        {
            return true;
        }
        let Some(owner) = tree.owner(file) else {
            return false;
        };
        stage.crates.iter().any(|c| c == owner)
            || (!any(&self.tests, file)
                && (tree.depends(&stage.crates, owner) || tree.depends(&stage.uses, owner)))
    }
}
