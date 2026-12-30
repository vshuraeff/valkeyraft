//! the commands that change the members of the cluster: RING ADD, PROMOTE, REMOVE and ADDR.
//! their caller hears +OK for a change that is in effect and a refusal for one that never will be. each other end says
//! that nobody knows

use valkeyraft_core::arbiter::{PromoteRefusal, Uncovered};
use valkeyraft_core::config::{NoMajority, Void};
use valkeyraft_core::{ConfigRefusal, LeaveRefusal, RejectReason};
use valkeyraft_proto::{Kind, NodeId, Op};

use super::*;
use crate::api::{ChangeEnd, FENCED, LOADING};
use crate::config::member_address;
use crate::rollout::ONLY_LOG;

pub(super) fn is_change(sub: &[u8]) -> bool {
    let changes: [&[u8]; 4] = [b"add", b"promote", b"remove", b"addr"];
    changes
        .iter()
        .any(|change| sub.eq_ignore_ascii_case(change))
}

/// the change and the id in it. none for another form of the command. the node that orders a vote puts in the uid
fn change(argv: &[Bytes]) -> Option<(NodeId, Op)> {
    let text = |arg: &Bytes| std::str::from_utf8(arg).ok().map(str::to_owned);
    let [_, sub, id, rest @ ..] = argv else {
        return None;
    };
    let id = text(id)?.parse().ok()?;
    let op = match (sub.to_ascii_lowercase().as_slice(), rest) {
        (b"add", [addr]) => Op::Add {
            id,
            addr: text(addr)?,
            kind: Kind::Data,
        },
        (b"add", [addr, kind]) if kind.eq_ignore_ascii_case(b"arbiter") => Op::Add {
            id,
            addr: text(addr)?,
            kind: Kind::Arbiter,
        },
        (b"promote", []) => Op::Promote { id, uid: 0 },
        (b"remove", []) => Op::Remove { id },
        (b"addr", [addr]) => Op::SetAddr {
            id,
            addr: text(addr)?,
        },
        _ => return None,
    };
    Some((id, op))
}

/// the address for the log, where nothing else gets in: a password can stand in its place by mistake
fn logged(op: &Op) -> &str {
    match op {
        Op::Add { addr, .. } | Op::SetAddr { addr, .. } if member_address(addr) => addr,
        _ => "",
    }
}

fn cannot_leave(id: NodeId, reason: LeaveRefusal) -> (&'static str, String) {
    let reason = match reason {
        LeaveRefusal::NoQuorum => "it has no quorum",
        LeaveRefusal::NotJoined => "it does not vote yet",
        LeaveRefusal::Leaving => "it leaves already by another order",
        LeaveRefusal::Pending => "a configuration change is in progress",
        LeaveRefusal::Superseded => "another change came first",
        LeaveRefusal::NotMember => "it does not know this node as a member",
    };
    ("cannot_leave", format!("{id} cannot leave: {reason}"))
}

/// the word of the end, which `metrics::CHANGE_REFUSED` has when nothing changed, and the answer to the client
fn told(sub: &str, id: NodeId, end: ChangeEnd) -> (&'static str, Bytes) {
    let (word, why) = match end {
        ChangeEnd::Done {
            epoch,
            start,
            unheard,
            arbiter,
            uncovered,
        } => {
            let unheard = unheard.into_iter().map(|voter| {
                format!("voter {voter} is not heard. RING REMOVE {voter} first keeps a majority if the new voter fails.")
            });
            let arbiter = arbiter.map(|(arbiter, heard)| {
                let lags = match heard {
                    true => format!("has not reached epoch {epoch}"),
                    false => "is not heard".into(),
                };
                format!("arbiter {arbiter} {lags}. Do not take the next step before RING MEMBERS shows epoch={epoch} for it.")
            });
            let uncovered = uncovered.map(|(voter, missing)| {
                let lacks = lacks(voter, missing);
                format!("the loss of a node is not covered: {lacks}. Stop no node until that is no longer so.")
            });
            let mut text = format!("+OK epoch {epoch} start {start}");
            for (n, warning) in unheard.chain(arbiter).chain(uncovered).enumerate() {
                text += if n == 0 { ", warning: " } else { " " };
                text += &warning;
            }
            return ("done", Bytes::from(text + "\r\n"));
        }
        // no -ERR: that one says that nothing has changed
        ChangeEnd::NotCovered(start, missing) => {
            let lacks = lacks(id, missing);
            let text = format!(
                "NOTCOVERED RING {sub}: in effect from slot {start}, but {lacks}. Stop no node until that is no longer so"
            );
            return ("not_covered", error(&text));
        }
        ChangeEnd::Unknown => {
            let text = "-CLUSTERDOWN the end of the change is not known here and it can still take effect. \
                        Read RING MEMBERS on a member before you order it again\r\n";
            return ("unknown", Bytes::from_static(text.as_bytes()));
        }
        ChangeEnd::NoAnswer => (
            "unknown",
            format!(
                "no result in 10 s. {id} can still leave, read RING MEMBERS before you order it again"
            ),
        ),
        ChangeEnd::Closed(answer) => return ("closed", answer),
        ChangeEnd::Wrong(word, why) => (word, why),
        ChangeEnd::CannotLeave(reason) => cannot_leave(id, reason),
        ChangeEnd::Void(Void::Superseded) => ("void", "superseded by another change".into()),
        ChangeEnd::Void(Void::Revoked) => ("void", "not decided, repeat the command".into()),
        ChangeEnd::Void(Void::Invalid) => {
            let why = "it does not fit the table that was in effect when it was decided";
            ("void", why.into())
        }
        ChangeEnd::Void(Void::Removed) => (
            "void",
            "this node was removed before it ordered the change".into(),
        ),
        ChangeEnd::Refused(refusal) => match refusal {
            ConfigRefusal::Rejected(RejectReason::Fenced) => {
                return ("closed", Bytes::from_static(FENCED));
            }
            ConfigRefusal::Rejected(_) => return ("closed", Bytes::from_static(LOADING)),
            ConfigRefusal::Leave(reason) => cannot_leave(id, reason),
            ConfigRefusal::NotLearner => ("not_learner", format!("{id} is not a learner")),
            ConfigRefusal::NotConnected => ("not_learner", format!("{id} is not connected")),
            ConfigRefusal::Behind(lag) => ("not_learner", format!("{id} is {lag} slots behind")),
            ConfigRefusal::Promote(_) => (
                "not_learner",
                format!("the logs of the voters do not meet that of {id} yet, repeat the command"),
            ),
            ConfigRefusal::DeadMaster(dead) => (
                "dead_voter",
                format!(
                    "beside an arbiter each other master must be alive, and {dead} is not: remove it first with RING REMOVE {dead}, or repeat the command when it is back"
                ),
            ),
            ConfigRefusal::HeardBy { target, by } => (
                "cannot_leave",
                format!(
                    "{target} is not connected here, but {by} hears it: repair the link, or order the removal on {target} itself. If {target} has just stopped, repeat the command"
                ),
            ),
            ConfigRefusal::Limit => ("limit", "limit: voters".into()),
            ConfigRefusal::NoMajority(few) => ("no_majority", no_majority(few)),
        },
        ChangeEnd::Unaware(few, arbiter) => {
            let few = no_majority(few);
            let why = format!("{few}, arbiter {arbiter} does not know the present ring");
            ("no_majority", why)
        }
        ChangeEnd::OtherFirst(few, other) => {
            let few = no_majority(few);
            let why = format!(
                "{few}. {other} is not alive here: if its log is lost for good, RING REMOVE {other} can pass now"
            );
            ("no_majority", why)
        }
    };
    (word, error(&format!("ERR RING {sub}: {why}")))
}

fn no_majority(few: NoMajority) -> String {
    let NoMajority {
        alive,
        voters,
        needed,
    } = few;
    format!("no majority: {alive} of {voters} voters would be alive, {needed} are needed")
}

/// what the ring lacks for the voter `id`, as far as this node knows
fn lacks(id: NodeId, missing: Uncovered) -> String {
    let holds = |disk: String, durable: Option<Slot>| match durable {
        Some(slot) => format!("the disk of {disk} holds the log only below slot {slot}"),
        None => format!("it is not known how far the disk of {disk} holds the log"),
    };
    match missing {
        Uncovered::NotStarted => "this node has not reached that slot".into(),
        Uncovered::Leaves => format!("another change takes {id} away"),
        Uncovered::NotHeard => format!("{id} is not heard"),
        Uncovered::NotJoined => format!("{id} has not joined"),
        Uncovered::Below(durable) => holds(format!("arbiter {id}"), durable),
        Uncovered::Logs(PromoteRefusal::NotHeard(arbiter) | PromoteRefusal::NoBase(arbiter)) => {
            format!("arbiter {arbiter} is not heard")
        }
        Uncovered::Logs(PromoteRefusal::StartsAbove {
            arbiter,
            base,
            member,
            durable,
        }) => {
            let holds = holds(member.to_string(), durable);
            format!("the log of arbiter {arbiter} begins at slot {base}, and {holds}")
        }
        Uncovered::OnlyLog(origin) => format!("node {origin} {ONLY_LOG}"),
    }
}

impl Session {
    pub(super) async fn change_members(&mut self, argv: Vec<Bytes>) -> Result<Response> {
        let sub = String::from_utf8_lossy(&argv[1]).to_ascii_uppercase();
        if self.txn.is_some() {
            let text = format!("ERR RING {sub} is not allowed in a transaction");
            return Ok(Response::Reply(error(&text)));
        }
        let Some((id, op)) = change(&argv) else {
            return Ok(Response::Reply(error("ERR syntax error")));
        };
        let user = String::from_utf8_lossy(&self.auth.user).into_owned();
        // before the first wait: the session can end in it, and the order goes on
        tracing::info!(event = "change_asked", ?user, client = %self.peer, command = sub, id, member_addr = logged(&op), "a user orders a change of the members");
        let mut end = None;
        if matches!(op, Op::Add { .. }) {
            let op = op.clone();
            end = match self.request(|reply| Request::Probe { op, reply }).await? {
                Ok(asked) => asked.await,
                Err(end) => Some(end),
            };
            // that took seconds, and the user can have lost its rights
            self.goes_on()?;
            if let auth::Gate::Done(response) = self.authorize(argv).await? {
                return Ok(response);
            }
        }
        let end = match end {
            Some(end) => end,
            // it goes on without this client, which hears the end also when the session ends meanwhile
            None => self.ask(|reply| Request::Change { op, reply }).await?,
        };
        let (word, reply) = told(&sub, id, end);
        self.auth.acl().metrics.change_ends(word);
        tracing::info!(event = "change_ended", ?user, client = %self.peer, command = sub, id, end = word, "the order of a change ended");
        Ok(Response::Reply(reply))
    }
}

#[cfg(test)]
mod tests;
