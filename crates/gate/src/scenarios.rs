//! the end-to-end scenarios: which exist, and which a change selects

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Result, ensure};

use crate::rules::{Rules, Stage, Tree, any, git};

/// one source file with scenarios: the text of each by its full test name, and the text of the rest
#[derive(Default)]
struct Source {
    scenarios: BTreeMap<String, String>,
    rest: String,
}

/// for the plan alone: a stage that runs asks the test binary for its names.
/// a scenario begins at its attributes, one of them `#[ignore`, and ends at the first `}` in column 0.
/// doc comments and the list of modules are left out of the rest: they change no other scenario
fn split(prefix: &str, text: &str) -> Source {
    let mut source = Source::default();
    let mut attributes = String::new();
    let mut lines = text.split_inclusive('\n');
    while let Some(line) = lines.next() {
        if line.starts_with("#[") {
            attributes.push_str(line);
            continue;
        }
        let name = line
            .strip_prefix("async ")
            .unwrap_or(line)
            .strip_prefix("fn ")
            .and_then(|l| l.split('(').next());
        match name {
            Some(name) if attributes.contains("#[ignore") => {
                let mut body = std::mem::take(&mut attributes) + line;
                for line in lines.by_ref() {
                    body.push_str(line);
                    if line.trim_end() == "}" {
                        break;
                    }
                }
                source.scenarios.insert(format!("{prefix}{name}"), body);
            }
            _ if line.starts_with("mod ") || line.starts_with("//") => {
                // the `#[path]` of a module, or an attribute in front of a comment
                if line.starts_with("mod ") {
                    attributes.clear();
                }
            }
            _ => {
                source.rest.push_str(&std::mem::take(&mut attributes));
                source.rest.push_str(line);
            }
        }
    }
    source
}

/// the module of a scenario file: "" for the root, "auth::" for `<root without .rs>/auth.rs`
fn prefix(root: &str, file: &str) -> Option<String> {
    if file == root {
        return Some(String::new());
    }
    let module = file
        .strip_prefix(root.strip_suffix(".rs")?)?
        .strip_prefix('/')?
        .strip_suffix(".rs")?;
    Some(module.replace('/', "::") + "::")
}

/// every scenario of the working tree, by the file that holds it
pub struct Scenarios {
    files: BTreeMap<String, (String, String)>,
    pub names: BTreeSet<String>,
}

impl Scenarios {
    pub fn read(rules: &Rules, tree: &Tree) -> Result<Scenarios> {
        let mut files = BTreeMap::new();
        let mut names = BTreeSet::new();
        for file in &tree.files {
            if let Some(prefix) = prefix(&rules.scenarios.root, file) {
                let text = std::fs::read_to_string(tree.root.join(file))?;
                let found = split(&prefix, &text).scenarios;
                // a list that is short would shrink a run without a word
                ensure!(
                    found.len() == text.matches("#[ignore").count(),
                    "{file}: a scenario is written in a shape that the plan cannot read"
                );
                names.extend(found.into_keys());
                files.insert(file.clone(), (prefix, text));
            }
        }
        Ok(Scenarios { files, names })
    }

    /// the tier `gate`: what no list of gate.toml names
    pub fn gate<'a>(&'a self, rules: &'a Rules) -> impl Iterator<Item = &'a String> {
        let s = &rules.scenarios;
        self.names.iter().filter(|&n| {
            ![&s.slow, &s.harness, &s.opt_in]
                .iter()
                .any(|l| l.contains(n))
        })
    }

    /// what the filters of an area name. `*` is the whole tier `gate`; a slow scenario runs only for
    /// an area that names it
    pub fn matching<'a>(&'a self, rules: &'a Rules, filters: &[String]) -> BTreeSet<&'a String> {
        let mut out = BTreeSet::new();
        for filter in filters {
            if filter == "*" {
                out.extend(self.gate(rules));
            } else {
                out.extend(
                    self.names
                        .iter()
                        .filter(|n| n.contains(filter) && !rules.scenarios.opt_in.contains(n)),
                );
            }
        }
        out
    }

    /// the scenarios that a changed scenario file can affect: those whose own text changed and, when
    /// anything else in the file did, all of the file and of the files that use it. of the slow ones
    /// only those that changed or whose module did
    fn of_file(&self, slow: &[String], file: &str, before: &str) -> BTreeSet<&String> {
        let Some((prefix, text)) = self.files.get(file) else {
            return BTreeSet::new();
        };
        let (old, new) = (split(prefix, before), split(prefix, text));
        let own = |n: &String| new.scenarios.get(n) != old.scenarios.get(n);
        if old.rest == new.rest {
            return self.names.iter().filter(|&n| own(n)).collect();
        }
        let mut modules = BTreeSet::from([prefix.as_str()]);
        loop {
            let users: Vec<&str> = self
                .files
                .values()
                .filter(|(user, text)| {
                    !modules.contains(user.as_str())
                        // every module uses the root
                        && modules.iter().any(|&m| m.is_empty() || text.contains(m))
                })
                .map(|(user, _)| user.as_str())
                .collect();
            if users.is_empty() {
                break;
            }
            modules.extend(users);
        }
        self.names
            .iter()
            .filter(|&n| {
                let module = n.rfind("::").map_or("", |i| &n[..i + 2]);
                own(n) || module == prefix || (modules.contains(module) && !slow.contains(n))
            })
            .collect()
    }

    /// the scenarios that a change selects, each with the first reason found
    pub fn select(
        &self,
        rules: &Rules,
        tree: &Tree,
        stage: &Stage,
        base: &str,
        changed: &BTreeSet<String>,
    ) -> BTreeMap<String, String> {
        let lists = &rules.scenarios;
        let mut out: BTreeMap<String, String> = BTreeMap::new();
        let mut add = |names: BTreeSet<&String>, reason: &str| {
            for name in names {
                if !lists.opt_in.contains(name) {
                    out.entry(name.clone()).or_insert_with(|| reason.into());
                }
            }
        };
        let mut product = false;
        for file in changed {
            if any(&lists.harness_paths, file) {
                add(lists.harness.iter().collect(), &format!("harness: {file}"));
            }
            if !rules.is_input(tree, stage, file) {
                continue;
            }
            if prefix(&lists.root, file).is_some() {
                // a file that the base does not have is new as a whole
                let before = git(&tree.root, &["show", &format!("{base}:{file}")]);
                add(
                    self.of_file(&lists.slow, file, &before.unwrap_or_default()),
                    file,
                );
                continue;
            }
            product |= !stage
                .crates
                .iter()
                .any(|c| Some(c.as_str()) == tree.owner(file));
            let areas: Vec<_> = rules.area.iter().filter(|a| any(&a.paths, file)).collect();
            for area in &areas {
                add(
                    self.matching(rules, &area.scenarios),
                    &format!("{}: {file}", area.name),
                );
            }
            if areas.is_empty() {
                let why = if any(&rules.everything, file) {
                    format!("everything depends on {file}")
                } else {
                    format!("UNKNOWN, no area names {file}")
                };
                add(self.matching(rules, &["*".into()]), &why);
            }
        }
        if product {
            add(self.matching(rules, &lists.smoke), "smoke");
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const BEFORE: &str = "use a;\n#[path = \"e2e/x.rs\"]\nmod x;\n\n/// doc\n#[tokio::test]\n#[ignore = \"e2e\"]\nasync fn one() {\n    a();\n}\n\n#[test]\nfn not_a_scenario() {\n}\n#[test]\n#[ignore]\nfn two() {\n    b();\n}\n";

    #[test]
    fn a_file_is_split_into_its_scenarios_and_the_rest() {
        let before = split("m::", BEFORE);
        let names: Vec<_> = before.scenarios.keys().collect();
        assert_eq!(names, ["m::one", "m::two"]);
        assert!(before.rest.contains("not_a_scenario"));
        // a new module and a comment are no change of the rest, a changed scenario is one of its own
        let after = BEFORE
            .replace(
                "mod x;\n",
                "mod x;\n#[path = \"e2e/y.rs\"]\nmod y;\n// why\n",
            )
            .replace("b();", "c();");
        let after = split("m::", &after);
        assert_eq!(after.rest, before.rest);
        assert_eq!(after.scenarios["m::one"], before.scenarios["m::one"]);
        assert_ne!(after.scenarios["m::two"], before.scenarios["m::two"]);
        assert_ne!(
            split("m::", &BEFORE.replace("use a;", "use b;")).rest,
            before.rest
        );
    }
}
