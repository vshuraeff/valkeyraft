//! what a result depends on: the files of the tree, what lies outside of it, and the key made of both

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{Context, Result};
use sha2::{Digest, Sha256};

use crate::rules::{Env, Rules, Stage, Tree, any, git_paths, output};

/// a new one makes every older record unreadable: when the gate itself judges a run in another way
const FORMAT: &[u8] = b"gate 2";

/// the content of everything that a result can depend on, at one moment
pub struct Snapshot {
    files: BTreeMap<String, Vec<u8>>,
    /// the toolchain, the docker context, and the configuration of cargo above the tree. the key has no
    /// use for their names, so the worktrees below one directory share their results
    outside: Vec<(String, Vec<u8>)>,
}

impl Snapshot {
    pub fn take(root: &Path, env: &Env) -> Result<Snapshot> {
        let digest = |bytes: &[u8]| Sha256::digest(bytes).to_vec();
        let mut files = BTreeMap::new();
        for file in git_paths(root, &["ls-files", "-co", "--exclude-standard", "-z"])? {
            let path = root.join(&file);
            // git still lists a file that was deleted. any other one that cannot be read is an error
            if let Err(e) = path.symlink_metadata()
                && matches!(e.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory)
            {
                continue;
            }
            let bytes = std::fs::read(&path).with_context(|| format!("read the input {file}"))?;
            files.insert(file, digest(&bytes));
        }

        let says = |program: &str, args: &[&str]| {
            let mut command = Command::new(program);
            output(command.args(args).env_clear().envs(env).current_dir(root))
        };
        let toolchain = says("rustc", &["-Vv"])? + &says("cargo", &["-V"])?;
        // without docker the stages that need it are red by themselves
        let context = says("docker", &["context", "show"]).unwrap_or_default();
        let mut outside = vec![
            ("the toolchain".to_string(), digest(toolchain.as_bytes())),
            ("the docker context".to_string(), digest(context.as_bytes())),
        ];
        let home = env.get(OsStr::new("CARGO_HOME")).map(PathBuf::from);
        let home = home.or_else(|| Some(Path::new(env.get(OsStr::new("HOME"))?).join(".cargo")));
        for dir in home
            .into_iter()
            .chain(root.ancestors().map(|d| d.join(".cargo")))
        {
            for path in [dir.join("config"), dir.join("config.toml")] {
                match std::fs::read(&path) {
                    Ok(bytes) => outside.push((path.display().to_string(), digest(&bytes))),
                    Err(e) if e.kind() == ErrorKind::NotFound => {}
                    Err(e) => return Err(e).with_context(|| path.display().to_string()),
                }
            }
        }
        Ok(Snapshot { files, outside })
    }

    pub fn files(&self) -> BTreeSet<String> {
        self.files.keys().cloned().collect()
    }

    /// the names of what is not the same in the other one
    pub fn changed(&self, other: &Snapshot) -> BTreeSet<String> {
        let all = |s: &Snapshot| -> BTreeSet<(String, Vec<u8>)> {
            let files = s.files.iter().map(|(name, d)| (name.clone(), d.clone()));
            files.chain(s.outside.iter().cloned()).collect()
        };
        let (a, b) = (all(self), all(other));
        a.symmetric_difference(&b).map(|(n, _)| n.clone()).collect()
    }

    /// the key of a stage, or one for each of its scenarios: so a scenario that turns red alone takes
    /// back its green of a larger run. images need no field of their own: each is pinned by its
    /// digest in a source file, which is an input
    pub fn keys(&self, rules: &Rules, tree: &Tree, env: &Env, stage: &Stage) -> Vec<String> {
        let mut hash = Sha256::new();
        // with its length, so that no two lists of parts read the same
        let part = |hash: &mut Sha256, bytes: &[u8]| {
            hash.update((bytes.len() as u64).to_le_bytes());
            hash.update(bytes);
        };
        let mut list = |what: &str, parts: &mut dyn Iterator<Item = &[u8]>| {
            part(&mut hash, what.as_bytes());
            parts.for_each(|p| part(&mut hash, p));
        };
        list("format", &mut [FORMAT].into_iter());
        list("outside", &mut self.outside.iter().map(|(_, d)| &d[..]));
        for (what, texts) in [
            ("run", &stage.run),
            ("opt_in", &stage.opt_in),
            ("env", &rules.env),
            ("unset", &rules.unset),
        ] {
            list(what, &mut texts.iter().map(String::as_bytes));
        }
        list("program", &mut stage.program.iter().map(String::as_bytes));
        for before in &stage.before {
            let texts = [&before.scenario, &before.run];
            list("before", &mut texts.into_iter().map(String::as_bytes));
        }
        let set = stage.env.iter().flat_map(|(n, v)| [n, v]);
        list("set", &mut set.map(String::as_bytes));
        let of_caller = env
            .iter()
            .filter(|(n, _)| any(&rules.env, &n.to_string_lossy()));
        let of_caller = of_caller.flat_map(|(n, v)| [n, v]);
        list("caller", &mut of_caller.map(|t| t.as_encoded_bytes()));
        let files = self
            .files
            .iter()
            .filter(|(f, _)| rules.is_input(tree, stage, f));
        list("files", &mut files.flat_map(|(f, d)| [f.as_bytes(), d]));

        let hex = |hash: Sha256| hash.finalize().iter().map(|b| format!("{b:02x}")).collect();
        if stage.names.is_empty() {
            return vec![hex(hash)];
        }
        let one = |name: &String| {
            let mut hash = hash.clone();
            part(&mut hash, name.as_bytes());
            hex(hash)
        };
        stage.names.iter().map(one).collect()
    }
}
