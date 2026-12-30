//! whether one member may be stopped now, and whether the others can go on without lost ones. the
//! verdict is a function of the facts of one moment. what is not known, and what is old, is a no

use std::collections::BTreeSet;
use std::time::Duration;

use valkeyraft_core::config::LEAD;
use valkeyraft_proto::{NO_NODE, NodeId, Slot};

/// what the last heartbeat of a peer said, on the link that is open now. the flags of a life end with its
/// link, or a node that was killed would still vouch for itself
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Beat {
    /// it came after this moment, in microseconds since the start of this node, and can have waited since
    pub(crate) at: u64,
    pub(crate) ready: bool,
    /// it has an open link to each voter and heard it inside its lease
    pub(crate) hears_all: bool,
    pub(crate) joined: bool,
    pub(crate) born: bool,
    /// every slot below it is decided on its disk, or only written without `fsync`
    pub(crate) durable: Slot,
    pub(crate) fsync: bool,
    /// it claims its slots ahead (decisions R17)
    pub(crate) gives_way: bool,
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum Link {
    /// and the word of the refusal, if one is why
    Down(Option<&'static str>),
    /// open, and no heartbeat came on it yet
    Silent,
    Heard {
        age: Duration,
        beat: Beat,
    },
}

#[derive(Clone, Debug)]
pub(crate) struct Facts {
    pub(crate) me: NodeId,
    /// the word of /readyz, none for ready
    pub(crate) not_ready: Option<&'static str>,
    pub(crate) lease: Duration,
    /// how far the furthest voter was ahead in its last word, also when its link has ended since. `Core::lag` forgets
    /// a voter that leaves the view
    pub(crate) lag: Slot,
    /// the voters of each open ring. the second one is empty unless a change of the members is on its way
    pub(crate) rings: [BTreeSet<NodeId>; 2],
    pub(crate) peers: Vec<(NodeId, Link)>,
    /// the voting arbiter
    pub(crate) arbiter: Option<NodeId>,
    /// `Core::unproved`: beside an arbiter a yes needs a proof for each voter, and silence is none
    pub(crate) unproved: BTreeSet<NodeId>,
    /// `Core::only_log`
    pub(crate) only_log: bool,
}

/// behind the name of a node
pub(crate) const ONLY_LOG: &str =
    "is the only one that is known to have the log below the start of the ring";

/// without a set: may any one voter be stopped. with one: these voters are lost, and are the others a majority
/// of each open ring, ready and linked. that is the answer before their replacement. an error has a line for each member and what is missing
pub(crate) fn verdict(facts: &Facts, without: Option<&BTreeSet<NodeId>>) -> Result<(), String> {
    let me = facts.me;
    let voters = &facts.rings[0] | &facts.rings[1];
    let none = BTreeSet::new();
    let lost = without.unwrap_or(&none);
    let mut missing = Vec::new();
    if facts.rings[0].is_empty() {
        missing.push("this node does not know the voters yet".into());
    }
    if let Some(word) = facts.not_ready {
        missing.push(format!("this node is not ready: {word}"));
    }
    if facts.lag > LEAD {
        missing.push(format!(
            "this node is {} slots behind the last word of another voter",
            facts.lag
        ));
    }
    if lost.contains(&me) {
        missing.push("this node is in the list: ask another one".into());
    }
    for id in lost.difference(&voters).filter(|id| **id != me) {
        missing.push(format!(
            "node {id} is in the list and votes in no open ring"
        ));
    }
    for id in voters.difference(lost).filter(|id| **id != me) {
        let link = facts.peers.iter().find(|(peer, _)| peer == id);
        let what = match link.map(|(_, link)| *link) {
            None => vec!["not known here".into()],
            Some(Link::Down(None)) => vec!["without a link to this node".into()],
            Some(Link::Down(Some(word))) => vec![format!("without a link to this node: {word}")],
            Some(Link::Silent) => vec!["silent since its link opened".into()],
            Some(Link::Heard { age, .. }) if age > facts.lease => {
                vec![format!("silent for {:.1} s", age.as_secs_f64())]
            }
            Some(Link::Heard { beat, .. }) => {
                let mut what: Vec<String> = Vec::new();
                if !beat.ready {
                    what.push("not ready".into());
                }
                if without.is_none() && !beat.hears_all {
                    what.push("without a word from some other voter".into());
                }
                what
            }
        };
        missing.extend(what.iter().map(|what| format!("node {id} is {what}")));
    }
    // what the log of a lost arbiter begins above does not matter to the others
    let beside = facts.arbiter.is_some_and(|id| !lost.contains(&id));
    for id in facts.unproved.difference(lost).filter(|_| beside) {
        let what = match facts.arbiter == Some(*id) {
            true => "the log up to the start of its vote",
            false => "all that the log of the arbiter begins above",
        };
        missing.push(format!("node {id} is not proved to hold {what}"));
    }
    // without the lost ones this node serves that log itself
    if without.is_none() && facts.only_log {
        missing.push(format!("node {me} {ONLY_LOG}"));
    }
    for ring in facts.rings.iter().filter(|ring| !ring.is_empty()) {
        let all = ring.len();
        let left = match without {
            None => all - 1,
            Some(lost) => ring.difference(lost).count(),
        };
        let majority = all / 2 + 1;
        if left < majority {
            missing.push(format!(
                "{left} voters would be left of {all}, and a majority is {majority}"
            ));
        }
    }
    if missing.is_empty() {
        Ok(())
    } else {
        Err(missing.join("\n"))
    }
}

/// `without=1,3` as a set. none for another query
pub(crate) fn list(query: &str) -> Option<BTreeSet<NodeId>> {
    let ids = query.strip_prefix("without=")?.split(',');
    ids.map(|id| id.parse().ok().filter(|id| *id != NO_NODE))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    const LEASE: Duration = Duration::from_millis(1500);
    const GOOD: Beat = Beat {
        at: 1,
        ready: true,
        hears_all: true,
        joined: true,
        born: true,
        durable: 0,
        fsync: true,
        gives_way: false,
    };

    fn heard(beat: Beat) -> Link {
        Link::Heard { age: LEASE, beat }
    }

    fn set(ids: &[NodeId]) -> BTreeSet<NodeId> {
        ids.iter().copied().collect()
    }

    /// node 0, to which every other voter is good
    fn facts(rings: [&[NodeId]; 2]) -> Facts {
        let rings = rings.map(set);
        let voters = &rings[0] | &rings[1];
        let others = voters.into_iter().filter(|id| *id != 0);
        Facts {
            me: 0,
            not_ready: None,
            lease: LEASE,
            lag: LEAD,
            peers: others.map(|id| (id, heard(GOOD))).collect(),
            arbiter: None,
            unproved: BTreeSet::new(),
            only_log: false,
            rings,
        }
    }

    fn with(rings: [&[NodeId]; 2], peer: NodeId, link: Link) -> Facts {
        let mut facts = facts(rings);
        let place = facts.peers.iter_mut().find(|(id, _)| *id == peer);
        place.expect("a peer").1 = link;
        facts
    }

    /// the facts, the list, and the lines of a no: each has these words and no line is more
    type Case<'a> = (&'a str, Facts, Option<&'a [NodeId]>, &'a [&'a str]);

    #[test]
    fn the_verdict_has_a_line_for_each_thing_that_is_missing() {
        const THREE: [&[NodeId]; 2] = [&[0, 1, 2], &[]];
        const FIVE: [&[NodeId]; 2] = [&[0, 1, 2, 3, 4], &[]];
        // 4 is an arbiter of the next ring, which has lost voter 1
        const CHANGE: [&[NodeId]; 2] = [&[0, 1, 2], &[0, 2, 4]];
        let not = |change: fn(&mut Beat)| {
            let mut beat = GOOD;
            change(&mut beat);
            heard(beat)
        };
        let not_ready = || not(|beat| beat.ready = false);
        let deaf = || not(|beat| beat.hears_all = false);
        let late = Link::Heard {
            age: LEASE + Duration::from_millis(1),
            beat: GOOD,
        };
        let own = |change: fn(&mut Facts)| {
            let mut own = facts(THREE);
            change(&mut own);
            own
        };
        // 2 is the arbiter
        let beside = |unproved: &[NodeId]| Facts {
            arbiter: Some(2),
            unproved: set(unproved),
            ..facts(THREE)
        };
        let cases: &[Case] = &[
            ("three", facts(THREE), None, &[]),
            (
                "a pair",
                facts([&[0, 1], &[]]),
                None,
                &["1 voters would be left of 2"],
            ),
            (
                "alone",
                facts([&[0], &[]]),
                None,
                &["0 voters would be left of 1"],
            ),
            (
                "the link has just ended",
                with(THREE, 2, Link::Down(None)),
                None,
                &["node 2 is without a link"],
            ),
            (
                "refused",
                with(THREE, 2, Link::Down(Some("lost_log"))),
                None,
                &["node 2 is without a link to this node: lost_log"],
            ),
            (
                "a new link",
                with(THREE, 2, Link::Silent),
                None,
                &["node 2 is silent since"],
            ),
            (
                "an old word",
                with(THREE, 2, late),
                None,
                &["node 2 is silent for 1.5 s"],
            ),
            (
                "not ready",
                with(THREE, 2, not_ready()),
                None,
                &["node 2 is not ready"],
            ),
            (
                "a cut link between two others",
                with(THREE, 2, deaf()),
                None,
                &["node 2 is without a word from some other voter"],
            ),
            (
                "a peer that says nothing good",
                with(THREE, 1, heard(Beat::default())),
                None,
                &["node 1 is not ready", "node 1 is without a word"],
            ),
            (
                "a voter without facts",
                own(|f| f.peers.truncate(1)),
                None,
                &["node 2 is not known here"],
            ),
            (
                "before the first turn",
                own(|f| (f.rings, f.not_ready) = (Default::default(), Some("starting"))),
                None,
                &["does not know the voters", "not ready: starting"],
            ),
            (
                "draining",
                own(|f| f.not_ready = Some("draining")),
                None,
                &["this node is not ready: draining"],
            ),
            // both rings have to go on, and both ask their voters
            ("two rings", facts(CHANGE), None, &[]),
            (
                "the voter of the old ring only",
                with(CHANGE, 1, Link::Down(None)),
                None,
                &["node 1 is"],
            ),
            (
                "the arbiter of the new ring",
                with(CHANGE, 4, not_ready()),
                None,
                &["node 4 is not ready"],
            ),
            (
                "a new ring that is a pair",
                facts([&[0, 1, 2], &[0, 1]]),
                None,
                &["1 voters would be left of 2"],
            ),
            (
                "this node votes in the old ring only",
                facts([&[0, 1, 2], &[1, 2, 3]]),
                None,
                &[],
            ),
            (
                "one lost",
                with(THREE, 1, Link::Down(None)),
                Some(&[1]),
                &[],
            ),
            (
                "one lost, and the other one cannot hear it",
                with(THREE, 2, deaf()),
                Some(&[1]),
                &[],
            ),
            (
                "one lost of a pair",
                facts([&[0, 1], &[]]),
                Some(&[1]),
                &["1 voters would be left of 2"],
            ),
            (
                "the other one is not ready",
                with(THREE, 2, not_ready()),
                Some(&[1]),
                &["node 2 is not ready"],
            ),
            ("two lost of five", facts(FIVE), Some(&[1, 3]), &[]),
            (
                "the second one is not named",
                with(FIVE, 3, Link::Down(None)),
                Some(&[1]),
                &["node 3 is without a link"],
            ),
            (
                "three lost of five",
                facts(FIVE),
                Some(&[1, 2, 3]),
                &["2 voters would be left of 5"],
            ),
            (
                "lost in the old ring, whole in the new one",
                facts([&[0, 1, 2], &[0, 3, 4]]),
                Some(&[1, 2]),
                &["1 voters would be left of 3"],
            ),
            ("the lost arbiter", facts(CHANGE), Some(&[4]), &[]),
            (
                "more than a window behind, also behind a lost one",
                Facts {
                    lag: LEAD + 1,
                    ..facts(THREE)
                },
                Some(&[1]),
                &["this node is 16385 slots behind"],
            ),
            (
                "a master without a proof beside the arbiter",
                beside(&[1]),
                None,
                &["node 1 is not proved to hold all that"],
            ),
            (
                "another one is lost",
                beside(&[0, 1]),
                Some(&[1]),
                &["node 0 is not proved to hold all that"],
            ),
            ("it is the lost one", beside(&[1]), Some(&[1]), &[]),
            (
                "the arbiter without a proof",
                beside(&[2]),
                Some(&[1]),
                &["node 2 is not proved to hold the log up to"],
            ),
            (
                "nobody else has the end of the ring before",
                own(|f| f.only_log = true),
                None,
                &[
                    "node 0 is the only one that is known to have the log below the start of the ring",
                ],
            ),
            (
                "one is lost, and this node has that end",
                own(|f| f.only_log = true),
                Some(&[1]),
                &[],
            ),
            (
                "the arbiter is the lost one, and nobody has a proof",
                beside(&[0, 1, 2]),
                Some(&[2]),
                &[],
            ),
            (
                "ids with gaps",
                facts([&[0, 63, 64, 300, 65534], &[]]),
                Some(&[63, 300]),
                &[],
            ),
            (
                "ids that a set of 64 bits would mix up",
                with([&[0, 1, 65], &[]], 65, Link::Silent),
                Some(&[1]),
                &["node 65 is silent since"],
            ),
            (
                "this node",
                facts(THREE),
                Some(&[0]),
                &["this node is in the list"],
            ),
            (
                "a wrong id",
                facts(THREE),
                Some(&[6]),
                &["node 6 is in the list and votes in no open ring"],
            ),
            (
                "this node is not ready",
                own(|f| f.not_ready = Some("joining")),
                Some(&[1]),
                &["this node is not ready: joining"],
            ),
        ];
        for (case, facts, without, lines) in cases {
            let without = without.map(set);
            let told = verdict(facts, without.as_ref()).err();
            let told = told.unwrap_or_default();
            let told: Vec<_> = told.lines().collect();
            assert_eq!(told.len(), lines.len(), "{case}: {told:?}");
            for (told, line) in told.iter().zip(*lines) {
                assert!(told.contains(line), "{case}: {told}");
            }
        }
    }

    /// every combination of the facts of one peer: it is good in one of them only
    #[test]
    fn no_fact_of_a_peer_can_be_left_out() {
        for bits in 0..8 {
            let beat = Beat {
                ready: bits & 1 != 0,
                hears_all: bits & 2 != 0,
                ..GOOD
            };
            let age = if bits & 4 != 0 { LEASE } else { LEASE * 2 };
            let facts = with([&[0, 1, 2], &[]], 1, Link::Heard { age, beat });
            assert_eq!(verdict(&facts, None).is_ok(), bits == 7, "{bits:b}");
            let whole = bits & 5 == 5;
            assert_eq!(verdict(&facts, Some(&set(&[2]))).is_ok(), whole, "{bits:b}");
        }
    }

    #[test]
    fn a_list_that_is_not_one_is_refused() {
        assert_eq!(list("without=1"), Some(set(&[1])));
        assert_eq!(list("without=0,65534,0"), Some(set(&[0, 65534])));
        for query in [
            "",
            "without",
            "without=",
            "without=1,",
            "without=x",
            "without=-1",
            "without=65535",
            "without=65536",
            "without=1%2C2",
            "without=1&without=2",
            "Without=1",
            "with=1",
        ] {
            assert_eq!(list(query), None, "{query}");
        }
    }
}
