//! what a change selects, and why

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use anyhow::{Result, ensure};

use crate::rules::{Rules, Stage, Tree, any, git_paths};
use crate::scenarios::Scenarios;

/// the difference between the base and the working tree: committed, staged, unstaged and untracked.
/// without the detection of renames both names of a renamed file are in it
pub fn changed(root: &Path, base: &str) -> Result<BTreeSet<String>> {
    let mut files = git_paths(
        root,
        &["diff", "--name-only", "--no-renames", "-z", base, "--"],
    )?;
    files.extend(git_paths(
        root,
        &["ls-files", "-o", "--exclude-standard", "-z"],
    )?);
    Ok(files)
}

pub struct Planned {
    pub stage: Stage,
    pub selected: bool,
    /// a measurement: a green result of it is not kept
    pub fresh: bool,
    pub reason: String,
}

/// what the command line asks for
#[derive(Default)]
pub struct Ask<'a> {
    pub base: &'a str,
    pub full: bool,
    pub slow: bool,
    pub filters: &'a [String],
}

pub fn plan(
    rules: &Rules,
    tree: &Tree,
    files: &BTreeSet<String>,
    ask: &Ask,
) -> Result<Vec<Planned>> {
    let scenarios = Scenarios::read(rules, tree)?;
    let stages = rules.stages(tree)?;
    let named = |name: &str| ask.filters.iter().any(|f| name.contains(f.as_str()));

    let mut out = Vec::new();
    // of the two stages of scenarios those that the change selects, without what the command line adds
    let mut by_change = Vec::new();
    for mut stage in stages {
        let (selected, reason) = if ask.full && (!stage.slow || ask.slow) {
            (true, "--full".to_string())
        } else if stage.slow && !named(&stage.name) {
            (false, "slow".into())
        } else {
            because(rules, tree, &stage, files)
        };
        if stage.name != "scenarios" {
            out.push(Planned {
                stage,
                selected,
                fresh: false,
                reason,
            });
            continue;
        }

        let lists = &rules.scenarios;
        let mut names: BTreeMap<String, String> = if ask.full {
            let all = scenarios.gate(rules);
            let more = lists.slow.iter().chain(&lists.harness);
            let more = more.filter(|_| ask.slow);
            all.chain(more)
                .map(|n| (n.clone(), reason.clone()))
                .collect()
        } else {
            scenarios.select(rules, tree, &stage, ask.base, files)
        };
        if !ask.filters.is_empty() {
            let measures = |n: &String| lists.measurements.contains(n);
            names.retain(|n, _| match measures(n) {
                true => named("measurements"),
                false => named("scenarios"),
            });
            by_change.extend(names.keys().map(|n| match measures(n) {
                true => "measurements",
                false => "scenarios",
            }));
            if !ask.full {
                // no change has to select them for a person who wants the numbers
                let measure = named("measurements") && !by_change.contains(&"measurements");
                let wanted = |n: &&String| named(n) || (measure && measures(n));
                for name in scenarios.names.iter().filter(wanted) {
                    if !lists.opt_in.contains(name) {
                        names.insert(name.clone(), "named on the command line".into());
                    }
                }
            }
        }
        // the measurements are a stage of their own, so that the others can be used again
        let (measured, checked): (BTreeMap<_, _>, BTreeMap<_, _>) = names
            .into_iter()
            .partition(|(n, _)| lists.measurements.contains(n));
        for (name, names, fresh) in [
            ("scenarios", checked, false),
            ("measurements", measured, true),
        ] {
            stage.name = name.into();
            stage.opt_in = if fresh { vec![] } else { lists.opt_in.clone() };
            stage.names = names.keys().cloned().collect();
            stage.known = scenarios.names.clone();
            stage.by_name = !ask.full && !ask.filters.is_empty();
            let reasons: BTreeSet<_> = names.values().cloned().collect();
            out.push(Planned {
                stage: stage.clone(),
                selected: !names.is_empty(),
                fresh,
                reason: match reasons.len() {
                    0 => "no scenario selected".into(),
                    _ => format!(
                        "{} of {}; {}",
                        names.len(),
                        scenarios.names.len(),
                        reasons.into_iter().collect::<Vec<_>>().join("; ")
                    ),
                },
            });
        }
    }

    // a filter picks from the stages that the change selects. only one that finds none there runs what it
    // names: `unit` is what the change needs, `unit:valkeyraft-core` is that stage in any case
    let plain = |name: &str| !["scenarios", "measurements"].contains(&name);
    let finds = |f: &&String| {
        out.iter().any(|p| {
            let name = p.stage.name.as_str();
            p.selected && name.contains(f.as_str()) && (plain(name) || by_change.contains(&name))
        })
    };
    let (narrow, force): (Vec<&String>, Vec<&String>) = ask.filters.iter().partition(finds);
    // the scenarios have been named above, one by one
    for p in out
        .iter_mut()
        .filter(|p| plain(&p.stage.name) && !ask.filters.is_empty())
    {
        let named = |by: &[&String]| by.iter().any(|f| p.stage.name.contains(f.as_str()));
        if p.selected && !named(&narrow) {
            p.selected = false;
            p.reason = "not named".into();
        } else if !p.stage.slow && named(&force) {
            p.selected = true;
            p.reason = "named on the command line".into();
        }
    }

    for filter in ask.filters {
        let found = |p: &Planned| {
            let name = p.stage.name.as_str();
            // a scenario that another filter names is not what `scenarios` asks for
            let stage = name.contains(filter) && (name != "scenarios" || by_change.contains(&name));
            (stage && (p.selected || p.stage.slow))
                || (p.selected && !ask.full && p.stage.names.iter().any(|n| n.contains(filter)))
        };
        ensure!(
            out.iter().any(found),
            "{filter} names no stage or scenario that would run"
        );
    }
    ensure!(
        out.iter()
            .any(|p| p.selected || (p.stage.slow && named(&p.stage.name)))
            || files.iter().all(|f| any(&rules.nothing, f)),
        "the change selects nothing, but it is more than documentation: {files:?}"
    );
    Ok(out)
}

fn because(rules: &Rules, tree: &Tree, stage: &Stage, files: &BTreeSet<String>) -> (bool, String) {
    let inputs: Vec<&String> = files
        .iter()
        .filter(|f| rules.is_input(tree, stage, f))
        .collect();
    let Some(first) = inputs.first() else {
        return (false, "no input changed".into());
    };
    if let Some(file) = inputs.iter().find(|f| rules.unknown(tree, f)) {
        return (true, format!("UNKNOWN, no rule names {file}"));
    }
    let mut reason = match tree.owner(first) {
        Some(owner) if stage.paths.is_empty() && !stage.crates.iter().any(|c| c == owner) => {
            format!("depends on {owner}: {first}")
        }
        _ => first.to_string(),
    };
    if inputs.len() > 1 {
        reason += &format!(" and {} more", inputs.len() - 1);
    }
    (true, reason)
}
