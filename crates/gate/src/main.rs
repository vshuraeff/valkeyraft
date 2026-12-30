//! `cargo gate`: runs what a change can affect, says why, and does not run again what already passed on
//! the same inputs. the rules are in gate.toml at the root of the workspace.

mod inputs;
mod plan;
mod rules;
mod run;
mod scenarios;
#[cfg(test)]
mod tests;

use std::collections::BTreeSet;
use std::io::Write;
use std::path::Path;
use std::process::ExitCode;
use std::time::Instant;

use anyhow::{Context, Result};
use clap::Parser;

use crate::inputs::Snapshot;
use crate::plan::{Ask, changed, plan};
use crate::rules::{Env, Rules, Tree, git};
use crate::run::{Record, Store, now_s, only_run, run};

/// runs the tests that the change can affect: the difference between the base and the working tree
#[derive(Parser)]
#[command(name = "cargo gate")]
struct Cli {
    /// [default: the merge base with the branch that gate.toml names]
    #[arg(long)]
    base: Option<String>,
    /// say what would run and why, and run nothing
    #[arg(long)]
    plan: bool,
    /// run every stage and every scenario of the tier `gate`, also what is green already
    #[arg(long)]
    full: bool,
    /// with --full: include slow stages, slow scenarios and harness scenarios
    #[arg(long, requires = "full")]
    slow: bool,
    /// with --full: only the stages of the quick CI job in gate.toml
    #[arg(long, requires = "full", conflicts_with_all = ["slow", "filters"])]
    quick: bool,
    /// run also what is green already
    #[arg(long)]
    again: bool,
    /// narrow the selected stages, or run what a filter names when the change selects none of it;
    /// with --full, select complete stages by name
    filters: Vec<String>,
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    let root = git(Path::new("."), &["rev-parse", "--show-toplevel"]);
    let env = std::env::vars_os().collect();
    match root.and_then(|r| gate(&cli, Path::new(r.trim_end()), env, &mut std::io::stdout())) {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::FAILURE,
        Err(e) => {
            eprintln!("gate: {e:#}");
            ExitCode::from(2)
        }
    }
}

/// true says: each selected test passed on exactly these inputs, now or in the last run on them
fn gate(cli: &Cli, root: &Path, env: Env, out: &mut dyn Write) -> Result<bool> {
    let start = Instant::now();
    let rules = Rules::read(root)?;
    let env = rules.passed_on(env);
    let _lock = match cli.plan {
        true => None,
        false => Some(only_run(root)?),
    };
    // everything below reads the tree after this, so a change in between is seen at the end
    let before = Snapshot::take(root, &env)?;
    let tree = Tree::read(root, &env, before.files())?;
    let base = match &cli.base {
        Some(base) => git(
            root,
            &["rev-parse", "--verify", &format!("{base}^{{commit}}")],
        ),
        None => git(root, &["merge-base", "HEAD", &rules.base]),
    }
    .context("no base, name one with --base")?;
    let base = base.trim_end();
    let files = changed(root, base)?;
    let ask = Ask {
        base,
        full: cli.full,
        slow: cli.slow,
        filters: if cli.quick {
            anyhow::ensure!(!rules.quick.is_empty(), "no quick stages in gate.toml");
            &rules.quick
        } else {
            &cli.filters
        },
    };
    let stages = plan(&rules, &tree, &files, &ask)?;
    writeln!(
        out,
        "{} files changed since {}; what is left out stands on that commit",
        files.len(),
        &base[..12]
    )?;
    if stages.iter().all(|p| !p.selected) {
        writeln!(out, "nothing to run: no selected test reads what changed")?;
        return Ok(true);
    }

    let moved = || -> Result<BTreeSet<String>> {
        let mut moved = before.changed(&Snapshot::take(root, &env)?);
        moved.retain(|f| stages.iter().any(|p| rules.is_input(&tree, &p.stage, f)));
        Ok(moved)
    };
    let store = Store::of(root)?;
    let mut inconclusive = BTreeSet::new();
    let (mut reused, mut left_out, mut red) = (0, 0, 0);
    let mut ran: Vec<(f64, &str)> = Vec::new();
    for p in &stages {
        let mut stage = p.stage.clone();
        let mut line = |state: &str, took: String, reason: &str| {
            writeln!(out, "{state:<8} {took:>8}  {:<24} {reason}", p.stage.name)
        };
        if !p.selected {
            left_out += 1;
            line("left out", String::new(), &p.reason)?;
            continue;
        }
        let mut reason = p.reason.clone();
        if !stage.opt_in.is_empty() {
            reason += &format!("; skipped, opt-in: {}", stage.opt_in.join(" "));
        }
        let mut keys = before.keys(&rules, &tree, &env, &stage);
        let fresh = cli.again || cli.full || p.fresh;
        let records: Vec<Option<Record>> = keys
            .iter()
            .map(|key| if fresh { None } else { store.get(key) })
            .collect();
        let green = records.iter().flatten();
        if let Some(oldest) = green.clone().min_by_key(|r| r.unix_s) {
            let age = now_s().saturating_sub(oldest.unix_s) / 60;
            let of = match stage.names.len() {
                0 => String::new(),
                all => format!("{} of {all} ", green.count()),
            };
            reason = format!("{of}green {age} min ago in {}; {reason}", oldest.worktree);
            if records.iter().all(Option::is_some) {
                reused += 1;
                line("reused", format!("{:.1} s", oldest.took_s), &reason)?;
                keys.clear();
            }
        }
        if !stage.names.is_empty() {
            // a scenario that is green already does not run again beside the others
            let all = keys.into_iter().zip(stage.names).zip(&records);
            let missing = all.filter(|(_, record)| record.is_none());
            (keys, stage.names) = missing.map(|(one, _)| one).unzip();
        }
        if cli.plan {
            if !keys.is_empty() {
                ran.push((0.0, &p.stage.name));
                line("run", String::new(), &reason)?;
            }
            for name in &p.stage.names {
                let state = match stage.names.contains(name) {
                    true => "",
                    false => "  (green)",
                };
                writeln!(out, "{:20}{name}{state}", "")?;
            }
            continue;
        }
        if keys.is_empty() {
            continue;
        }

        // a run that is stopped leaves no green of an older one
        store.forget(&keys)?;
        let outcome = run(root, &rules, &env, &stage)?;
        inconclusive = moved()?;
        reason = format!("{reason}; log {}", outcome.log);
        let mut state = "ran";
        if let Some(why) = &outcome.red {
            red += 1;
            state = "RED";
            reason = format!("{why}; {reason}");
            // another worktree can have stored one meanwhile
            store.forget(&keys)?;
        } else if inconclusive.is_empty() && !p.fresh {
            let record = Record {
                worktree: root.display().to_string(),
                unix_s: now_s(),
                took_s: outcome.took_s,
            };
            store.put(&keys, &record)?;
        }
        line(state, format!("{:.1} s", outcome.took_s), &reason)?;
        ran.push((outcome.took_s, &p.stage.name));
        if !inconclusive.is_empty() {
            break;
        }
    }
    if inconclusive.is_empty() {
        inconclusive = moved()?;
    }

    let mut verdict = match (cli.plan, red) {
        (true, _) => "PLAN".to_string(),
        (_, 0) => "GREEN".to_string(),
        _ => "RED".to_string(),
    };
    if !inconclusive.is_empty() {
        let names: Vec<_> = inconclusive.iter().map(String::as_str).collect();
        verdict = format!("INCONCLUSIVE, changed during the run: {}", names.join(" "));
    }
    let count = ran.len();
    ran.sort_by(|a, b| b.0.total_cmp(&a.0));
    let slowest: String = ran
        .iter()
        .filter(|_| !cli.plan)
        .take(3)
        .map(|(took, name)| format!("; {name} {took:.1} s"))
        .collect();
    writeln!(
        out,
        "{verdict}: {count} {}, {reused} reused, {left_out} left out, {red} red, {:.1} s in all{}",
        if cli.plan { "to run" } else { "ran" },
        start.elapsed().as_secs_f64(),
        slowest
    )?;
    Ok(red == 0 && inconclusive.is_empty())
}
