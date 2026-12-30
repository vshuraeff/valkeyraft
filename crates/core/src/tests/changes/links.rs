//! r6: what the link of a node is worth, in every order of what can happen to it and to the list of the nodes

use super::learner::{VOTES, add, asking, base, base_asked, table};
use super::*;
use crate::peers::Refusal;

/// the node whose link it is
const PEER: NodeId = 902;

/// one node and its peer, and what the contract says of the two. each event is a letter:
/// `u` a link without a hello, `h` one with a hello, `x` a hello of another history, `d` the end of the link,
/// `g` the goodbye, `w` a heartbeat that waited, `l` the next list, which names the peer when the last one did
/// not, `n` a list that names it as a voter with another wal than the one of its hello, `r` the removal of the
/// own node
struct Pair {
    said: String,
    core: Core,
    now: u64,
    /// a list comes with a base file here, and else with an answer to a new node
    installs: bool,
    lists: u32,
    with: ConfigState,
    without: ConfigState,

    named: bool,
    /// its link alone brings it here
    guest: bool,
    /// a list gave it a vote and named its wal. a voter keeps its place until its last ring is closed
    voter: bool,
    /// it gets no place by its link any more
    closed: bool,
    /// what comes from it counts: no refusal and no goodbye since the last link came. the end of a link is
    /// neither, and what came before it can wait
    counts: bool,
    /// the link is open and came with a hello
    hello: bool,
    /// a goodbye was its last word
    left: bool,
    /// a heartbeat of it came on this link, since it has its place
    heard: bool,
}

impl Pair {
    fn new(installs: bool) -> Pair {
        let mut core = match installs {
            true => small(70, &[]),
            false => asking(Some(history())),
        };
        core.cfg.lineage = Some(history());
        // silence puts nobody out of the view here
        (core.cfg.suspect_ms, core.cfg.lease_ms) = (u64::MAX, u64::MAX);
        let mut with = match installs {
            true => core.cfg.first_state(),
            false => state(&IDS, &[]),
        };
        for (epoch, id) in [901, PEER].into_iter().enumerate() {
            let change = change(0, epoch as u32, add(id));
            with = with.change(epoch as Slot, &change).expect("it fits");
        }
        let without = with.change(2, &change(0, 2, remove(PEER)));
        Pair {
            said: String::new(),
            core,
            now: 1_000,
            installs,
            lists: 0,
            with,
            without: without.expect("it fits"),
            named: false,
            guest: false,
            voter: false,
            closed: false,
            counts: true,
            hello: false,
            left: false,
            heard: false,
        }
    }

    fn has_a_place(&self) -> bool {
        self.named || self.guest || self.voter
    }

    /// the next list. an answer comes from node 200, after a question to each node that can answer
    fn list(&mut self, names_a_wal: bool) {
        self.lists += 1;
        let named = if self.named {
            &self.with
        } else {
            &self.without
        };
        let mut current = ConfigState {
            epoch: self.lists,
            start: self.lists.into(),
            ..named.clone()
        };
        if names_a_wal {
            let member = current.members.last_mut().expect("the peer");
            (member.voting, member.uid) = (true, Some(5));
        }
        let now = ConfigBase {
            at: self.lists.into(),
            current,
            pending: None,
        };
        if self.installs {
            self.core.install(self.now, now, Some(0));
            return;
        }
        let mut asked = Vec::new();
        // one round goes to node 200, to the peer and to node 70
        for _ in 0..3 {
            if !asked.contains(&200) {
                self.now += 10_000_000;
                self.core.tick(self.now);
                asked.extend(base_asked(&self.core.drain()));
            }
        }
        // the first question of the test went to node 70
        let able = self.lists > 1 && self.heard;
        let found = (asked.contains(&200), asked.contains(&PEER));
        assert_eq!(found, (true, able), "{asked:?} after {}", self.last());
        let first = state(&IDS, &[]);
        let answer = Base {
            log: ConfigBase {
                at: 20,
                current: first.clone(),
                pending: None,
            },
            now,
            birth: Some(birth(&first)),
            lineage: Some(history()),
        };
        base(&mut self.core, self.now, 200, answer);
    }

    /// the last events, for a message
    fn last(&self) -> &str {
        &self.said[self.said.len().saturating_sub(12)..]
    }

    fn step(&mut self, event: char) {
        self.said.push(event);
        self.now += 1;
        let life = |lineage| Life { lineage, ..VOTES };
        let mut verdict = Ok(());
        let heard = self.heard && self.has_a_place();
        match event {
            'l' => {
                self.named ^= true;
                self.list(false);
            }
            'n' => {
                self.named = true;
                self.list(true);
            }
            'r' => self.core.on_removed(self.now),
            'u' => self.core.on_link_up(self.now, PEER),
            'h' => verdict = self.core.on_hello(self.now, PEER, life(Some(history()))),
            'x' => verdict = self.core.on_hello(self.now, PEER, life(Some([9; 16]))),
            'd' => self.core.on_link_down(PEER),
            'g' => self.core.on_message(self.now, PEER, Msg::Leaving),
            _ => {
                let beat = Msg::Heartbeat(beat(0, Some(0)));
                self.core.on_message_at(self.now, self.now - 1, PEER, beat);
            }
        }
        // the view is that of the last call with a time
        self.core.enter(self.now);
        let out = self.core.drain();
        let refused = |out: &Output| matches!(out, Output::Refused { peer: PEER, .. });

        // from here on the contract alone
        self.heard = heard;
        let enters = self.has_a_place() || !self.closed;
        let lost = Refusal::LostLog {
            named: 5,
            born: Some(history()),
        };
        let expected = match event {
            'h' | 'x' if !enters => Err(Refusal::UnknownId),
            'x' => Err(Refusal::Lineage),
            'h' if self.voter => Err(lost),
            _ => Ok(()),
        };
        assert_eq!(verdict, expected, "{}", self.last());
        let ends = match event {
            'n' => self.hello,
            'w' => self.counts && self.voter,
            _ => false,
        };
        assert_eq!(out.iter().any(refused), ends, "{}", self.last());
        match event {
            'l' | 'n' => {
                // the table of a file knows that this id was used
                self.closed |= self.installs;
                self.guest &= !self.installs;
                self.voter |= event == 'n';
                self.heard &= event == 'l';
            }
            'r' => self.closed = true,
            'u' | 'h' if expected.is_ok() => {
                (self.counts, self.hello, self.heard) = (true, event == 'h', false);
                self.guest |= enters && !self.named && !self.voter;
            }
            'w' if self.counts => (self.left, self.heard) = (false, true),
            'w' => {}
            'd' => self.end(),
            _ => {
                self.left |= event == 'g' && self.counts;
                self.counts = false;
                self.end();
            }
        }
        if ends {
            self.counts = false;
            self.end();
        }
        self.heard &= self.has_a_place();
        let expected = (self.has_a_place() && !self.left, self.heard);
        let installs = self.installs;
        assert_eq!(
            self.found(),
            expected,
            "{}, installs: {installs}",
            self.last()
        );
    }

    fn end(&mut self) {
        (self.hello, self.guest, self.heard) = (false, false, false);
    }

    /// whether the peer is in the view, and whether its heartbeat counts
    fn found(&self) -> (bool, bool) {
        let view = self.core.view().contains(&PEER);
        (view, self.core.progress(PEER).is_some())
    }
}

/// each order of so many events, on a node that knows nothing of the peer
fn each_order(installs: bool, events: &str, length: u32) {
    let count = events.len();
    for order in 0..count.pow(length) {
        let mut pair = Pair::new(installs);
        for i in 0..length {
            pair.step(events.as_bytes()[order / count.pow(i) % count].into());
        }
    }
}

/// each order of six events, one after the other on one node: an event follows that ends an order that was not
/// there yet
fn each_order_of_six(installs: bool, events: &str) {
    let mut pair = Pair::new(installs);
    let event = |order: usize| char::from(events.as_bytes()[order % events.len()]);
    let mut met = vec![false; events.len().pow(6)];
    let mut last = 0;
    // the first order begins with these
    (0..5).for_each(|_| pair.step(event(last)));
    let next = |last: usize, met: &[bool]| {
        let orders = (0..events.len()).map(|event| (last * events.len() + event) % met.len());
        orders.rev().find(|order| !met[*order])
    };
    while let Some(order) = next(last, &met) {
        (met[order], last) = (true, order);
        pair.step(event(order));
        // the states of the files before stay until a trim
        pair.core.table.cut(pair.core.cursor());
    }
    assert!(met.iter().all(|met| *met));
}

/// the goodbye behind the list that drops the peer, before that list, and before a new link that the list finds
/// without a word. each time a list names the peer again, and then something comes from it
#[test]
fn a_list_that_drops_a_node_and_names_it_again_changes_nothing_of_its_link() {
    for (events, found) in [
        ("lhwlglw", (false, false)),
        ("lhwgllw", (false, false)),
        ("lhwghllw", (true, true)),
        ("lhwghll", (false, false)),
        // the link is refused or ends while the peer has no place, and before that. only a refusal takes the
        // worth from what still comes
        ("lhwlxlw", (true, false)),
        ("lhwxllw", (true, false)),
        ("lhwldlw", (true, true)),
        ("lhwdllw", (true, true)),
        // a goodbye that waited until after the end of its link, and one of a refused link
        ("lhwdg", (false, false)),
        ("lhwldgl", (false, false)),
        ("lhwxg", (true, false)),
    ] {
        for installs in [false, true] {
            let mut pair = Pair::new(installs);
            events.chars().for_each(|event| pair.step(event));
            assert_eq!(pair.found(), found, "{events} {installs}");
        }
    }
}

#[test]
fn a_link_is_worth_the_same_whatever_an_answer_names() {
    each_order(false, "luhxdgw", 4);
    each_order_of_six(false, "luhxdgw");
}

/// after the first file of the long walk the id is used, so its link alone gives the peer no place any more
#[test]
fn a_link_is_worth_the_same_whatever_a_file_names() {
    each_order(true, "lnuhxdgwr", 4);
    each_order_of_six(true, "luhxdgw");
}

/// the hello stays known while no list names the node, so a list that names another wal for it ends the link
#[test]
fn a_file_that_names_another_wal_ends_the_link() {
    each_order(true, "lnhgw", 6);
}

/// the answer with the first table has the birth list, which names the wals of the first voters. the node with
/// another one keeps its place, and nothing of its link counts any more
#[test]
fn a_first_table_that_names_another_wal_ends_the_link() {
    let mut core = asking(Some(history()));
    let life = |uid| Life {
        uid,
        lineage: Some(history()),
        ..VOTES
    };
    let says = |uid| Heartbeat {
        uid,
        ..beat(1, Some(0))
    };
    core.on_hello(60, 70, life(71)).expect("no name yet");
    core.tick(10_000);
    assert_eq!(base_asked(&core.drain()), [200]);
    let refusal = Refusal::LostLog {
        named: 70,
        born: Some(history()),
    };
    let out = base(&mut core, 10_000, 200, table());
    assert!(out.contains(&Output::Refused { peer: 70, refusal }));
    hear(&mut core, 10_001, 70, says(71));
    assert!(core.peers.contains_key(&70) && core.progress(70).is_none());
    core.on_hello(10_002, 70, life(70)).expect("the named one");
    hear(&mut core, 10_002, 70, says(70));
    assert!(core.progress(70).is_some());
}

/// a node votes for the proposal of node 70 and for the round that it has begun. the hello of its link names no history,
/// or another one, which ends the link. no vote is kept
#[test]
fn a_vote_of_another_history_is_not_counted() {
    let mut core = small(70, &[]);
    for id in [200, 900] {
        hear(&mut core, 0, id, beat(0, Some(0)));
    }
    core.propose(0, numbered(70, 1));
    // node 900 falls silent, and its slots are revoked
    for now in [400, 800] {
        hear(&mut core, now, 200, beat(0, Some(0)));
        core.tick(now);
    }
    core.cfg.lineage = Some(history());
    // a majority of promises ends the first phase, and the count begins again
    let votes = |core: &Core| {
        let slots = core.slots.iter().map(|(slot, state)| (*slot, state.votes));
        let ranges = core.revocations.iter().map(|(at, r)| (*at, r.got, r.phase));
        (slots.collect::<Vec<_>>(), ranges.collect::<Vec<_>>())
    };
    let before = votes(&core);
    let (slot, _) = core.pending.first_key_value().expect("a proposal");
    assert_eq!(core.slots[slot].votes.count_ones(), 1);
    let mut said = vec![Msg::Accepted {
        slot: *slot,
        ballot: Ballot::implicit(70),
        skip: Skip::default(),
    }];
    let ranges = core.revocations.iter();
    said.extend(ranges.map(|((owner, from), r)| Msg::Promise {
        ballot: r.ballot,
        owner: *owner,
        from: *from,
        to: r.to,
        accepted: Vec::new(),
        decided: Vec::new(),
        noops: Vec::new(),
    }));
    let open = |phase, got: u64| phase == Phase::Prepare && got.count_ones() == 1;
    assert!(said.len() > 1 && before.1.iter().all(|(_, got, phase)| open(*phase, *got)));
    let refused = Err(Refusal::Lineage);
    for (lineage, verdict) in [(None, Ok(())), (Some([9; 16]), refused)] {
        let life = Life { lineage, ..VOTES };
        assert_eq!(core.on_hello(800, 200, life), verdict);
        for msg in &said {
            core.on_message(800, 200, msg.clone());
            assert!(votes(&core) == before, "{lineage:?}: {msg:?}");
        }
    }
}
