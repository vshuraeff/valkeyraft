//! history checkers: pure functions over recorded operations and final states

use std::collections::{BTreeMap, HashMap, HashSet};

use crate::history::{Call, Op, Outcome, Ret};

/// the most errors a verdict lists
const MAX_ERRORS: usize = 20;
/// the most operations per key the register search accepts
pub const MAX_REGISTER_OPS: usize = 200;
pub const DEFAULT_BUDGET: u64 = 2_000_000;

pub type Verdict = Result<(), Vec<String>>;

fn verdict(mut errs: Vec<String>) -> Verdict {
    if errs.is_empty() {
        return Ok(());
    }
    if errs.len() > MAX_ERRORS {
        let more = errs.len() - MAX_ERRORS;
        errs.truncate(MAX_ERRORS);
        errs.push(format!("... and {more} more"));
    }
    Err(errs)
}

/// every verdict of `verdicts` merged: Ok when all are
pub fn all(verdicts: impl IntoIterator<Item = Verdict>) -> Verdict {
    verdict(
        verdicts
            .into_iter()
            .filter_map(Result::err)
            .flatten()
            .collect(),
    )
}

/// a workload made progress: of the ops selected by `keep`, at least `min_ok` (and one) and
/// at least half succeeded, so a history of refusals cannot pass for lack of violations
pub fn require(ops: &[Op], what: &str, keep: impl Fn(&Op) -> bool, min_ok: usize) -> Verdict {
    let selected = ops.iter().filter(|o| keep(o));
    let (ok, total) = selected.fold((0, 0), |(ok, total), o| {
        (
            ok + usize::from(matches!(o.outcome, Outcome::Ok(_))),
            total + 1,
        )
    });
    if ok >= min_ok.max(1) && ok * 2 >= total {
        return Ok(());
    }
    Err(vec![format!(
        "{what}: {ok} of {total} operations succeeded, need at least {min_ok} and half"
    )])
}

/// `require` over all nodes together (`min_total`) and over each of `nodes` nodes (`min_node`)
pub fn require_each_node(
    ops: &[Op],
    what: &str,
    nodes: usize,
    keep: impl Fn(&Op) -> bool,
    min_total: usize,
    min_node: usize,
) -> Verdict {
    let mut vs = vec![require(ops, what, &keep, min_total)];
    vs.extend((0..nodes).map(|n| {
        require(
            ops,
            &format!("{what} on node {n}"),
            |o| o.node == n && keep(o),
            min_node,
        )
    }));
    all(vs)
}

/// the view that one node reported
#[derive(Debug, Clone)]
pub struct ViewSample {
    pub node: usize,
    /// the node was asked and answered while what the samples are to observe was going on
    pub pending: bool,
    pub view: Vec<usize>,
}

/// every sample holds all of `nodes` nodes, and every node gave one while the observed was pending, so
/// that samples taken too late, or none, prove nothing
pub fn full_views(samples: &[ViewSample], nodes: usize) -> Verdict {
    let mut errs = Vec::new();
    for node in 0..nodes {
        if !samples.iter().any(|s| s.node == node && s.pending) {
            errs.push(format!("no pending sample of node {node}"));
        }
    }
    for s in samples {
        if !(0..nodes).all(|n| s.view.contains(&n)) {
            errs.push(format!("node {} reported the view {:?}", s.node, s.view));
        }
    }
    verdict(errs)
}

/// INCR on `key`: replies unique and within [1, final], final between the acked count and
/// acked + indeterminate, replies increasing in real-time order, finals equal on all nodes
pub fn counter(ops: &[Op], key: &str, finals: &[i64]) -> Verdict {
    let Some(&fin) = finals.first() else {
        return Err(vec!["no final value".into()]);
    };
    let mut errs = Vec::new();
    if finals.iter().any(|&f| f != fin) {
        errs.push(format!("final values differ across nodes: {finals:?}"));
    }
    let mut acked = Vec::new();
    let mut unknown = 0i64;
    for op in ops {
        if !matches!(&op.call, Call::Incr { key: k } if k == key) {
            continue;
        }
        match &op.outcome {
            Outcome::Ok(Ret::Int(r)) => acked.push((op.invoke_us, op.complete_us, *r)),
            Outcome::Ok(other) => errs.push(format!("INCR replied {other:?}")),
            Outcome::Unknown(_) => unknown += 1,
            Outcome::Fail(_) => {}
        }
    }
    if acked.is_empty() {
        errs.push(format!("no acknowledged INCR on {key}"));
    }
    let n = acked.len() as i64;
    if fin < n || fin > n + unknown {
        errs.push(format!(
            "final {fin} outside [{n}, {}] (acked {n}, indeterminate {unknown})",
            n + unknown
        ));
    }
    let mut replies: Vec<i64> = acked.iter().map(|a| a.2).collect();
    replies.sort_unstable();
    for w in replies.windows(2).filter(|w| w[0] == w[1]) {
        errs.push(format!("reply {} returned twice", w[0]));
    }
    if let (Some(&lo), Some(&hi)) = (replies.first(), replies.last())
        && (lo < 1 || hi > fin)
    {
        errs.push(format!("replies span [{lo}, {hi}], outside [1, {fin}]"));
    }
    // an op that completed before another was invoked must have the smaller reply
    let mut by_complete = acked.clone();
    by_complete.sort_unstable_by_key(|a| a.1);
    acked.sort_unstable_by_key(|a| a.0);
    let (mut j, mut max) = (0, i64::MIN);
    for &(invoke, _, r) in &acked {
        while j < by_complete.len() && by_complete[j].1 < invoke {
            max = max.max(by_complete[j].2);
            j += 1;
        }
        if max >= r {
            errs.push(format!(
                "reply {r} (invoked at {invoke}us) is not above {max}, returned earlier"
            ));
        }
    }
    verdict(errs)
}

/// RPUSH of unique elements to `key`: finals identical on all nodes, every acked element
/// exactly once at the position its reply named, other elements only from indeterminate ops
pub fn list(ops: &[Op], key: &str, finals: &[Vec<String>]) -> Verdict {
    let Some(fin) = finals.first() else {
        return Err(vec!["no final list".into()]);
    };
    let mut errs = Vec::new();
    if finals.iter().any(|f| f != fin) {
        let lens: Vec<usize> = finals.iter().map(Vec::len).collect();
        errs.push(format!(
            "final lists differ across nodes (lengths {lens:?})"
        ));
    }
    let mut pos = HashMap::new();
    for (i, e) in fin.iter().enumerate() {
        if pos.insert(e.as_str(), i + 1).is_some() {
            errs.push(format!("element {e} appears more than once"));
        }
    }
    if !ops.iter().any(|o| {
        matches!(&o.call, Call::Rpush { key: k, .. } if k == key)
            && matches!(o.outcome, Outcome::Ok(_))
    }) {
        errs.push(format!("no acknowledged RPUSH on {key}"));
    }
    let mut pushed = HashSet::new();
    for op in ops {
        let Call::Rpush { key: k, elem } = &op.call else {
            continue;
        };
        if k != key {
            continue;
        }
        let at = pos.get(elem.as_str()).copied();
        match (&op.outcome, at) {
            (Outcome::Ok(Ret::Int(r)), Some(p)) if *r != p as i64 => errs.push(format!(
                "RPUSH {elem} replied {r} but the element is at {p}"
            )),
            (Outcome::Ok(Ret::Int(_)), Some(_)) => {}
            (Outcome::Ok(_), None) => errs.push(format!("acked element {elem} is missing")),
            (Outcome::Ok(other), Some(_)) => errs.push(format!("RPUSH {elem} replied {other:?}")),
            (Outcome::Fail(m), Some(_)) => {
                errs.push(format!("element {elem} of a failed RPUSH ({m}) is present"))
            }
            _ => {}
        }
        if !matches!(op.outcome, Outcome::Fail(_)) {
            pushed.insert(elem.as_str());
        }
    }
    for e in fin.iter().filter(|e| !pushed.contains(e.as_str())) {
        errs.push(format!("element {e} was never pushed"));
    }
    verdict(errs)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Lin {
    Ok,
    Violation(String),
    /// the search was not attempted or ran out of its step budget
    Inconclusive(String),
}

/// SET (unique values) and RING SYNC + GET histories, checked per key for linearizability
/// of a register that starts empty (Wing-Gong search with the Lowe cache)
pub fn register(ops: &[Op], budget: u64) -> BTreeMap<String, Lin> {
    let mut by_key: BTreeMap<&str, Vec<&Op>> = BTreeMap::new();
    for op in ops {
        if let Call::Set { key, .. } | Call::Get { key } = &op.call {
            by_key.entry(key).or_default().push(op);
        }
    }
    by_key
        .into_iter()
        .map(|(k, ops)| (k.to_string(), register_key(&ops, budget)))
        .collect()
}

struct RegOp {
    call: u64,
    ret: u64,
    write: bool,
    /// interned value, 0 = nil
    val: u32,
}

fn register_key(ops: &[&Op], budget: u64) -> Lin {
    // a key whose every attempt failed or is indeterminate proves nothing
    if !ops.iter().any(|o| matches!(o.outcome, Outcome::Ok(_))) {
        return Lin::Violation(format!(
            "no successful operation among {} attempts",
            ops.len()
        ));
    }
    let mut values: HashMap<String, u32> = HashMap::new();
    let mut intern = |v: Option<&str>| -> u32 {
        let next = values.len() as u32 + 1;
        v.map_or(0, |v| *values.entry(v.to_string()).or_insert(next))
    };
    let mut reg = Vec::new();
    for op in ops {
        let (write, val, ret) = match (&op.call, &op.outcome) {
            (Call::Set { value, .. }, Outcome::Ok(_)) => {
                (true, Some(value.as_str()), op.complete_us)
            }
            // an indeterminate write may take effect at any time after its invocation
            (Call::Set { value, .. }, Outcome::Unknown(_)) => {
                (true, Some(value.as_str()), u64::MAX)
            }
            (Call::Get { .. }, Outcome::Ok(Ret::Bulk(v))) => (false, v.as_deref(), op.complete_us),
            // failed writes never happened, reads without a value constrain nothing
            _ => continue,
        };
        reg.push(RegOp {
            call: op.invoke_us,
            ret,
            write,
            val: intern(val),
        });
    }
    if reg.len() > MAX_REGISTER_OPS {
        return Lin::Inconclusive(format!(
            "{} ops exceed the limit of {MAX_REGISTER_OPS}",
            reg.len()
        ));
    }
    wgl(&reg, budget)
}

/// the per-key results of `register` as one verdict: no violation, fewer than half of the
/// keys inconclusive, and at least `min_keys` keys with successful operations
pub fn register_verdict(lin: &BTreeMap<String, Lin>, min_keys: usize) -> Verdict {
    let mut errs = Vec::new();
    if lin.len() < min_keys {
        errs.push(format!(
            "only {} register keys had operations, need {min_keys}",
            lin.len()
        ));
    }
    for (key, l) in lin {
        if let Lin::Violation(m) = l {
            errs.push(format!("register {key}: {m}"));
        }
    }
    let inconclusive = lin
        .values()
        .filter(|l| matches!(l, Lin::Inconclusive(_)))
        .count();
    if inconclusive * 2 >= lin.len().max(1) {
        errs.push(format!(
            "{inconclusive} of {} register keys inconclusive",
            lin.len()
        ));
    }
    verdict(errs)
}

fn wgl(ops: &[RegOp], budget: u64) -> Lin {
    let n = ops.len();
    // doubly linked list of call and return events between a head (0) and a tail sentinel
    let mut events: Vec<(u64, bool, usize)> = ops
        .iter()
        .enumerate()
        .flat_map(|(i, o)| [(o.call, false, i), (o.ret, true, i)])
        .collect();
    // calls sort before returns at equal times: touching ops count as concurrent
    events.sort_unstable();
    let tail = 2 * n + 1;
    let mut next: Vec<usize> = (1..=tail + 1).collect();
    let mut prev: Vec<usize> = (0..=tail).map(|i| i.saturating_sub(1)).collect();
    let mut op_of = vec![0; tail + 1];
    let mut is_call = vec![false; tail + 1];
    let mut ret_node = vec![0; n];
    for (pos, &(_, is_ret, i)) in events.iter().enumerate() {
        op_of[pos + 1] = i;
        is_call[pos + 1] = !is_ret;
        if is_ret {
            ret_node[i] = pos + 1;
        }
    }
    let unlink = |next: &mut Vec<usize>, prev: &mut Vec<usize>, x: usize| {
        next[prev[x]] = next[x];
        prev[next[x]] = prev[x];
    };
    let relink = |next: &mut Vec<usize>, prev: &mut Vec<usize>, x: usize| {
        next[prev[x]] = x;
        prev[next[x]] = x;
    };

    let mut linearized = vec![0u64; n.div_ceil(64)];
    let mut state = 0u32;
    let mut stack: Vec<(usize, u32)> = Vec::new();
    let mut cache: HashSet<(Vec<u64>, u32)> = HashSet::new();
    let mut cur = next[0];
    let mut steps = 0u64;
    while next[0] != tail {
        steps += 1;
        if steps > budget {
            return Lin::Inconclusive(format!("step budget {budget} exhausted on {n} ops"));
        }
        let i = op_of[cur];
        if is_call[cur] {
            let o = &ops[i];
            let (ok, new_state) = if o.write {
                (true, o.val)
            } else {
                (state == o.val, state)
            };
            if ok {
                let mut lin = linearized.clone();
                lin[i / 64] |= 1 << (i % 64);
                if cache.insert((lin.clone(), new_state)) {
                    stack.push((cur, state));
                    state = new_state;
                    linearized = lin;
                    unlink(&mut next, &mut prev, cur);
                    unlink(&mut next, &mut prev, ret_node[i]);
                    cur = next[0];
                    continue;
                }
            }
            cur = next[cur];
        } else {
            // a pending op's return was reached without linearizing it: backtrack
            let Some((call, s)) = stack.pop() else {
                return Lin::Violation(format!("no linearization of {n} ops"));
            };
            let i = op_of[call];
            state = s;
            linearized[i / 64] &= !(1 << (i % 64));
            relink(&mut next, &mut prev, ret_node[i]);
            relink(&mut next, &mut prev, call);
            cur = next[call];
        }
    }
    Lin::Ok
}

#[cfg(test)]
mod tests {
    use super::*;

    fn op(call: Call, invoke_us: u64, complete_us: u64, outcome: Outcome) -> Op {
        Op {
            client: 0,
            node: 0,
            call,
            invoke_us,
            complete_us,
            outcome,
        }
    }

    fn incr(t0: u64, t1: u64, r: i64) -> Op {
        op(
            Call::Incr { key: "c".into() },
            t0,
            t1,
            Outcome::Ok(Ret::Int(r)),
        )
    }

    fn incr_unknown(t0: u64) -> Op {
        op(
            Call::Incr { key: "c".into() },
            t0,
            t0 + 1,
            Outcome::Unknown("timeout".into()),
        )
    }

    #[test]
    fn full_views_need_a_pending_sample_of_every_node() {
        let sample = |node, pending, view: &[usize]| ViewSample {
            node,
            pending,
            view: view.to_vec(),
        };
        let pending: Vec<_> = (0..3).map(|node| sample(node, true, &[0, 1, 2])).collect();
        let late: Vec<_> = (0..3).map(|node| sample(node, false, &[0, 1, 2])).collect();
        assert_eq!(full_views(&pending, 3), Ok(()));
        assert_eq!(full_views(&[&late[..], &pending].concat(), 3), Ok(()));
        assert!(full_views(&[], 3).is_err(), "no sample");
        assert!(full_views(&late, 3).is_err(), "no pending sample");
        assert!(
            full_views(&[&pending[..2], &late].concat(), 3).is_err(),
            "node 2 was asked too late"
        );
        for reduced in [true, false] {
            let reduced = sample(1, reduced, &[0, 1]);
            let errs = full_views(&[&pending[..], &[reduced]].concat(), 3).unwrap_err();
            assert_eq!(errs, ["node 1 reported the view [0, 1]"]);
        }
    }

    #[test]
    fn counter_good() {
        // sequential, then two concurrent ops whose replies may come in either order
        let ops = vec![
            incr(0, 10, 1),
            incr(20, 30, 2),
            incr(40, 60, 4),
            incr(45, 55, 3),
            incr_unknown(70),
            op(
                Call::Incr { key: "c".into() },
                80,
                81,
                Outcome::Fail("LOADING".into()),
            ),
            incr(90, 95, 6),
        ];
        assert_eq!(counter(&ops, "c", &[6, 6, 6]), Ok(()));
        assert!(
            counter(&ops, "c", &[5]).is_err(),
            "reply 6 implies the indeterminate op applied"
        );
        let lost = vec![incr(0, 10, 1), incr_unknown(20), incr(30, 40, 2)];
        assert_eq!(
            counter(&lost, "c", &[2, 2, 2]),
            Ok(()),
            "indeterminate op lost"
        );
        assert_eq!(
            counter(&lost, "c", &[3, 3, 3]),
            Ok(()),
            "indeterminate op applied last"
        );
        let none = counter(&[], "c", &[0]).unwrap_err();
        assert!(none[0].contains("no acknowledged INCR"), "{none:?}");
    }

    fn refused(call: Call, node: usize) -> Op {
        let mut o = op(call, 0, 1, Outcome::Fail("LOADING".into()));
        o.node = node;
        o
    }

    #[test]
    fn all_refused_history_is_rejected() {
        let incr = || Call::Incr { key: "c".into() };
        let ops: Vec<Op> = (0..100).map(|i| refused(incr(), i % 3)).collect();
        let errs = counter(&ops, "c", &[0, 0, 0]).unwrap_err();
        assert!(
            errs.iter().any(|e| e.contains("no acknowledged INCR")),
            "{errs:?}"
        );
        assert!(require(&ops, "INCR", |_| true, 1).is_err());
        assert!(require_each_node(&ops, "INCR", 3, |_| true, 1, 1).is_err());
        let push = |i: usize| Call::Rpush {
            key: "l".into(),
            elem: i.to_string(),
        };
        let ops: Vec<Op> = (0..100).map(|i| refused(push(i), i % 3)).collect();
        let errs = list(&ops, "l", &[vec![], vec![], vec![]]).unwrap_err();
        assert!(
            errs.iter().any(|e| e.contains("no acknowledged RPUSH")),
            "{errs:?}"
        );
        let unknown = |i: usize| {
            let mut o = incr_unknown(i as u64);
            o.node = i % 3;
            o
        };
        let ops: Vec<Op> = (0..100).map(unknown).collect();
        assert!(
            counter(&ops, "c", &[0, 0, 0]).is_err(),
            "indeterminate only"
        );
        assert!(require(&ops, "INCR", |_| true, 1).is_err());
    }

    #[test]
    fn require_floors() {
        let ok = |node| {
            let mut o = incr(0, 1, 1);
            o.node = node;
            o
        };
        let mut ops: Vec<Op> = (0..10).map(|_| ok(0)).collect();
        assert_eq!(require(&ops, "x", |_| true, 10), Ok(()));
        assert!(require(&ops, "x", |_| true, 11).is_err(), "absolute floor");
        ops.extend((0..10).map(|_| refused(Call::Incr { key: "c".into() }, 0)));
        assert_eq!(require(&ops, "x", |_| true, 10), Ok(()), "exactly half");
        ops.push(refused(Call::Incr { key: "c".into() }, 0));
        assert!(require(&ops, "x", |_| true, 10).is_err(), "under half");
        let errs = require_each_node(&ops, "x", 3, |_| true, 1, 1).unwrap_err();
        assert!(errs.iter().any(|e| e.contains("on node 1")), "{errs:?}");
        assert!(require(&[], "x", |_| true, 0).is_err(), "empty history");
    }

    #[test]
    fn counter_bad() {
        let dup = vec![incr(0, 10, 1), incr(5, 15, 1)];
        assert!(
            counter(&dup, "c", &[2])
                .unwrap_err()
                .iter()
                .any(|e| e.contains("twice"))
        );

        let seq = vec![incr(0, 10, 2), incr(20, 30, 1)];
        assert!(
            counter(&seq, "c", &[2])
                .unwrap_err()
                .iter()
                .any(|e| e.contains("returned earlier"))
        );

        let ops = vec![incr(0, 10, 1), incr(20, 30, 2), incr_unknown(40)];
        assert!(counter(&ops, "c", &[4]).unwrap_err()[0].contains("outside [2, 3]"));
        assert!(counter(&ops, "c", &[1]).is_err(), "acked increment lost");
        assert!(counter(&ops, "c", &[3, 3, 2]).is_err(), "nodes disagree");
        assert!(
            counter(&[incr(0, 1, 7)], "c", &[1]).is_err(),
            "reply above final"
        );
    }

    fn rpush(elem: &str, outcome: Outcome) -> Op {
        op(
            Call::Rpush {
                key: "l".into(),
                elem: elem.into(),
            },
            0,
            1,
            outcome,
        )
    }

    fn strings(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn list_good() {
        let ops = vec![
            rpush("a", Outcome::Ok(Ret::Int(1))),
            rpush("b", Outcome::Unknown("timeout".into())),
            rpush("c", Outcome::Ok(Ret::Int(3))),
            rpush("d", Outcome::Unknown("reset".into())),
            rpush("e", Outcome::Fail("CLUSTERDOWN".into())),
        ];
        let fin = strings(&["a", "b", "c"]);
        assert_eq!(list(&ops, "l", &[fin.clone(), fin.clone(), fin]), Ok(()));
    }

    #[test]
    fn list_bad() {
        let ops = vec![
            rpush("a", Outcome::Ok(Ret::Int(1))),
            rpush("b", Outcome::Ok(Ret::Int(2))),
            rpush("e", Outcome::Fail("ERR".into())),
        ];
        let cases: [(&[&str], &str); 5] = [
            (&["a"], "missing"),
            (&["b", "a"], "replied"),
            (&["a", "b", "a"], "more than once"),
            (&["a", "b", "e"], "failed RPUSH"),
            (&["a", "b", "z"], "never pushed"),
        ];
        for (fin, needle) in cases {
            let errs = list(&ops, "l", &[strings(fin)]).unwrap_err();
            assert!(errs.iter().any(|e| e.contains(needle)), "{fin:?}: {errs:?}");
        }
        let errs = list(&ops, "l", &[strings(&["a", "b"]), strings(&["a"])]).unwrap_err();
        assert!(errs[0].contains("differ"), "{errs:?}");
        let errs = list(&[], "l", &[vec![], vec![]]).unwrap_err();
        assert!(errs[0].contains("no acknowledged"), "{errs:?}");
    }

    fn set(v: &str, t0: u64, t1: u64) -> Op {
        op(
            Call::Set {
                key: "r".into(),
                value: v.into(),
            },
            t0,
            t1,
            Outcome::Ok(Ret::Ok),
        )
    }

    fn get(v: Option<&str>, t0: u64, t1: u64) -> Op {
        op(
            Call::Get { key: "r".into() },
            t0,
            t1,
            Outcome::Ok(Ret::Bulk(v.map(str::to_string))),
        )
    }

    fn check(ops: &[Op]) -> Lin {
        register(ops, DEFAULT_BUDGET).remove("r").expect("key r")
    }

    #[test]
    fn register_good() {
        // sequential
        assert_eq!(
            check(&[
                get(None, 0, 1),
                set("a", 2, 3),
                get(Some("a"), 4, 5),
                set("b", 6, 7),
                get(Some("b"), 8, 9)
            ]),
            Lin::Ok
        );
        // concurrent writes: reads may see either order as long as they agree with one
        assert_eq!(
            check(&[
                set("a", 0, 10),
                set("b", 1, 11),
                get(Some("a"), 12, 13),
                get(Some("a"), 14, 15)
            ]),
            Lin::Ok
        );
        // a read concurrent with a write may see the old value
        assert_eq!(
            check(&[set("a", 0, 2), set("b", 3, 10), get(Some("a"), 4, 5)]),
            Lin::Ok
        );
        // an indeterminate write may be observed late, or never
        let mut unknown = set("x", 0, 1);
        unknown.outcome = Outcome::Unknown("timeout".into());
        assert_eq!(
            check(&[unknown.clone(), get(None, 5, 6), get(Some("x"), 100, 101)]),
            Lin::Ok
        );
        assert_eq!(check(&[unknown, get(None, 5, 6)]), Lin::Ok);
        // reads that failed constrain nothing
        let mut failed_read = get(Some("zzz"), 0, 1);
        failed_read.outcome = Outcome::Fail("LOADING".into());
        assert_eq!(check(&[failed_read, set("a", 2, 3)]), Lin::Ok);
    }

    #[test]
    fn register_bad() {
        let stale = [set("a", 0, 1), set("b", 2, 3), get(Some("a"), 4, 5)];
        assert!(matches!(check(&stale), Lin::Violation(_)));
        // flip-flop between two concurrent writes
        let flip = [
            set("a", 0, 10),
            set("b", 0, 10),
            get(Some("a"), 11, 12),
            get(Some("b"), 13, 14),
            get(Some("a"), 15, 16),
        ];
        assert!(matches!(check(&flip), Lin::Violation(_)));
        assert!(matches!(
            check(&[get(Some("ghost"), 0, 1)]),
            Lin::Violation(_)
        ));
        let mut failed = set("f", 0, 1);
        failed.outcome = Outcome::Fail("CLUSTERDOWN".into());
        assert!(matches!(
            check(&[failed, get(Some("f"), 2, 3)]),
            Lin::Violation(_)
        ));
        // a read that returns before the write is invoked cannot see it
        assert!(matches!(
            check(&[get(Some("a"), 0, 1), set("a", 2, 3)]),
            Lin::Violation(_)
        ));
    }

    #[test]
    fn register_key_without_success_is_rejected() {
        let mut failed_set = set("a", 0, 1);
        failed_set.outcome = Outcome::Fail("CLUSTERDOWN".into());
        let mut failed_get = get(None, 2, 3);
        failed_get.outcome = Outcome::Fail("LOADING".into());
        let mut lin = register(&[failed_set, failed_get], DEFAULT_BUDGET);
        let verdict = lin.remove("r").unwrap();
        assert!(matches!(&verdict, Lin::Violation(m) if m.contains("no successful")));
        let map = BTreeMap::from([("r".to_string(), verdict)]);
        assert!(register_verdict(&map, 1).is_err());
        assert!(
            register_verdict(&BTreeMap::new(), 1).is_err(),
            "no keys at all"
        );
        let ok = BTreeMap::from([("r".to_string(), Lin::Ok)]);
        assert_eq!(register_verdict(&ok, 1), Ok(()));
        assert!(register_verdict(&ok, 2).is_err(), "too few keys");
        let slow = BTreeMap::from([
            ("a".to_string(), Lin::Ok),
            ("b".to_string(), Lin::Inconclusive("budget".into())),
        ]);
        assert!(register_verdict(&slow, 1).is_err(), "half inconclusive");
    }

    #[test]
    fn register_limits() {
        let ops: Vec<Op> = (0..30).map(|i| set(&i.to_string(), 0, 100)).collect();
        assert!(matches!(
            register(&ops, 5).remove("r"),
            Some(Lin::Inconclusive(_))
        ));
        let many: Vec<Op> = (0..MAX_REGISTER_OPS as u64 + 1)
            .map(|i| set(&i.to_string(), 2 * i, 2 * i + 1))
            .collect();
        assert!(matches!(check(&many), Lin::Inconclusive(_)));
        assert_eq!(check(&many[..MAX_REGISTER_OPS]), Lin::Ok);
    }

    #[test]
    fn register_keys_are_independent() {
        let mut other = get(Some("b"), 4, 5);
        other.call = Call::Get { key: "s".into() };
        let res = register(
            &[set("a", 0, 1), get(Some("a"), 2, 3), other],
            DEFAULT_BUDGET,
        );
        assert_eq!(res["r"], Lin::Ok);
        assert!(matches!(res["s"], Lin::Violation(_)));
    }
}
