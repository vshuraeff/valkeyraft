//! gate.toml against the tree of this repository

use std::collections::BTreeSet;
use std::path::Path;

use clap::Parser;

use super::read;
use crate::Cli;
use crate::plan::{Ask, plan};
use crate::rules::{Rules, Stage, Tree, any, git, glob};
use crate::scenarios::Scenarios;

/// the workspace of this test at run time: the path at compile time is that of the first worktree
/// that shared the build cache
fn here() -> (Rules, Tree) {
    let dir = std::env::var("CARGO_MANIFEST_DIR").expect("run by cargo");
    let root = git(Path::new(&dir), &["rev-parse", "--show-toplevel"]).unwrap();
    read(Path::new(root.trim_end())).unwrap()
}

#[test]
fn every_file_has_a_rule_and_every_product_file_an_area() {
    let (rules, tree) = here();
    let stages = rules.stages(&tree).unwrap();
    let scenarios = stages.iter().find(|s| s.name == "scenarios").unwrap();
    let scenario_dir = rules.scenarios.root.strip_suffix(".rs").unwrap();
    let mut without = Vec::new();
    for file in &tree.files {
        let needs_area = rules.is_input(&tree, scenarios, file)
            && !any(&rules.everything, file)
            && !file.starts_with(scenario_dir);
        let has_area = rules.area.iter().any(|a| any(&a.paths, file));
        if rules.unknown(&tree, file) || (needs_area && !has_area) {
            without.push(file);
        }
    }
    assert!(without.is_empty(), "gate.toml names none of {without:#?}");
}

#[test]
fn every_filter_names_a_scenario_and_every_scenario_has_an_area() {
    let (rules, tree) = here();
    let scenarios = Scenarios::read(&rules, &tree).unwrap();
    let mut reached = BTreeSet::new();
    for area in &rules.area {
        for filter in &area.scenarios {
            let names = scenarios.matching(&rules, std::slice::from_ref(filter));
            assert!(
                !names.is_empty(),
                "{}: {filter} names no scenario",
                area.name
            );
            if filter != "*" {
                reached.extend(names);
            }
        }
    }
    for filter in &rules.scenarios.smoke {
        let names = scenarios.matching(&rules, std::slice::from_ref(filter));
        assert_eq!(names.len(), 1, "smoke: {filter}");
        reached.extend(names);
    }
    let lists = &rules.scenarios;
    for name in &scenarios.names {
        assert!(
            reached.contains(name) || lists.harness.contains(name) || lists.opt_in.contains(name),
            "{name} runs for no area"
        );
    }
}

#[test]
fn every_name_in_a_list_exists_and_stands_in_one_list() {
    let (rules, tree) = here();
    let scenarios = Scenarios::read(&rules, &tree).unwrap();
    let lists = &rules.scenarios;
    let mut seen = BTreeSet::new();
    for name in lists.slow.iter().chain(&lists.harness).chain(&lists.opt_in) {
        assert!(scenarios.names.contains(name), "no scenario {name}");
        assert!(seen.insert(name), "{name} is listed twice");
    }
    for name in &lists.measurements {
        assert!(scenarios.names.contains(name), "no scenario {name}");
    }
}

#[test]
fn remaining_seeds_need_a_named_change_or_the_slow_run() {
    let (rules, tree) = here();
    let core = "crates/core/src/lib.rs";
    let server = "crates/server/src/lib.rs";
    for (file, full, slow, filter, expected) in [
        (core, false, false, None, false),
        (core, false, false, Some("seeds"), true),
        (core, false, false, Some("sim"), false),
        (core, true, false, None, false),
        (core, true, false, Some("seeds"), true),
        (core, true, true, None, true),
        ("README.md", false, false, Some("seeds"), false),
        (server, false, false, Some("seeds"), false),
    ] {
        let ask = Ask {
            base: "HEAD",
            full,
            slow,
            filters: &filter.into_iter().map(String::from).collect::<Vec<_>>(),
        };
        let stages = plan(&rules, &tree, &BTreeSet::from([file.into()]), &ask).unwrap();
        let seeds = stages.iter().find(|p| p.stage.name == "seeds").unwrap();
        assert_eq!(seeds.selected, expected, "{file} {full} {slow} {filter:?}");
        if filter.is_none() && !expected {
            assert_eq!(seeds.reason, "slow");
        }
    }
}

#[test]
fn public_reads_every_file_without_hiding_an_unknown_path() {
    let (rules, tree) = here();
    let public = rules.stage.iter().find(|s| s.name == "public").unwrap();
    for file in &tree.files {
        assert!(rules.is_input(&tree, public, file), "{file}");
    }
    assert!(rules.unknown(&tree, "new-directory/new-file"));
}

#[test]
fn the_quick_ci_job_names_real_stages_and_checks_release_files() {
    let (rules, tree) = here();
    let script = std::fs::read_to_string(tree.root.join("ci/check.sh")).unwrap();
    let args = script
        .lines()
        .find_map(|line| line.strip_prefix("cargo gate "))
        .unwrap();
    let cli = Cli::try_parse_from(std::iter::once("gate").chain(args.split_whitespace())).unwrap();
    assert!(cli.full && cli.quick && !cli.plan);
    for name in &rules.quick {
        assert!(rules.stage.iter().any(|s| s.name == *name && !s.slow));
    }
    for name in ["public", "release-files"] {
        assert!(rules.quick.iter().any(|s| s == name));
    }
}

#[test]
fn the_full_ci_scenario_job_runs_every_automatic_scenario() {
    let (rules, tree) = here();
    let inventory = Scenarios::read(&rules, &tree).unwrap();
    let script = std::fs::read_to_string(tree.root.join("ci/scenarios.sh")).unwrap();
    let args = script
        .lines()
        .find_map(|line| line.strip_prefix("exec cargo gate "))
        .expect("the scenario job invokes cargo gate");
    let cli = Cli::try_parse_from(std::iter::once("gate").chain(args.split_whitespace())).unwrap();
    assert!(!cli.plan);
    let stages = plan(
        &rules,
        &tree,
        &BTreeSet::new(),
        &Ask {
            full: cli.full,
            slow: cli.slow,
            filters: &cli.filters,
            ..Ask::default()
        },
    )
    .unwrap();
    let mut selected = BTreeSet::new();
    for stage in stages.iter().filter(|p| p.selected).map(|p| &p.stage) {
        assert!(!stage.names.is_empty(), "unexpected stage {}", stage.name);
        for name in &stage.names {
            assert!(selected.insert(name), "CI runs {name} twice");
        }
    }
    let expected = inventory
        .names
        .iter()
        .filter(|name| !rules.scenarios.opt_in.contains(name))
        .collect();
    assert_eq!(selected, expected);
}

/// a test can read a file outside its crate when it runs. the file has a name in a literal of its own,
/// which no message has: that makes it an input of the unit stage
#[test]
fn a_file_that_a_literal_names_is_an_input_of_the_unit_stage() {
    let (rules, tree) = here();
    let stages = rules.stages(&tree).unwrap();
    let mut seen = 0;
    for file in tree.files.iter().filter(|f| glob("crates/**/*.rs", f)) {
        let text = std::fs::read_to_string(tree.root.join(file)).unwrap();
        let owner = tree.owner(file).unwrap();
        // the literals here name files of small workspaces, and the tests of this tree have gate-rules
        if owner == "valkeyraft-gate" {
            continue;
        }
        let unit = format!("unit:{owner}");
        let stage = stages.iter().find(|s| s.name == unit).unwrap();
        for literal in text.lines().flat_map(|l| l.split('"').skip(1).step_by(2)) {
            let named = literal.trim_start_matches("/../..").trim_start_matches('/');
            if tree.files.contains(named) {
                let has = rules.is_input(&tree, stage, named);
                assert!(has, "{unit}: {file} names {named}");
                seen += 1;
            }
        }
    }
    assert!(seen > 0);
}

/// a source can read a file beside the sources of its crate: it has to be an input wherever the source is
#[test]
fn a_file_that_a_source_names_is_an_input_too() {
    let (rules, tree) = here();
    let stages = rules.stages(&tree).unwrap();
    let mut seen = 0;
    for file in tree.files.iter().filter(|f| glob("crates/**/*.rs", f)) {
        let text = std::fs::read_to_string(tree.root.join(file)).unwrap();
        let lines = text.lines().filter(|l| !l.contains("e2e/"));
        for line in lines.filter(|l| l.contains("include_") || l.starts_with("#[path = ")) {
            let Some(name) = line.split('"').nth(1).filter(|n| n.contains('.')) else {
                continue;
            };
            let path = tree.root.join(file).with_file_name(name);
            let path = path.canonicalize().unwrap();
            let named = path.strip_prefix(&tree.root).unwrap().to_str().unwrap();
            let unit = format!("unit:{}", tree.owner(file).unwrap());
            let compile = |s: &&Stage| s.name == unit || s.name == "clippy";
            for stage in stages.iter().filter(compile) {
                let has = rules.is_input(&tree, stage, named);
                assert!(has, "{}: {file} reads {named}", stage.name);
            }
            seen += 1;
        }
    }
    assert!(seen > 0);
}
