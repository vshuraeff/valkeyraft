//! r15: whom a majority hears and who revokes, by what the nodes said last

use super::*;

/// voters that said to each other whom they hear, over the links of a graph, until nothing new comes
struct Graph {
    cores: Vec<Core>,
    /// bit i of entry j: the link between them is there
    links: Vec<u32>,
}

impl Graph {
    fn new(n: u8, links: Vec<u32>) -> Graph {
        let start = |me| {
            let mut core = Core::rebuild(
                CoreConfig::new(me, n),
                None,
                [WalRecord::joined(0, 0), WalRecord::Born],
            );
            core.tick(0);
            core
        };
        let mut cores: Vec<Core> = (0..NodeId::from(n)).map(start).collect();
        // a node that is not heard leaves the view by 800, a list says so at 1200, and a run of them at 2000
        for now in (0..=2400).step_by(400) {
            let lists: Vec<_> = cores.iter().map(Core::hears).collect();
            for (at, core) in cores.iter_mut().enumerate() {
                for (from, hears) in lists.iter().enumerate() {
                    if links[at] & 1 << from != 0 {
                        let hears = hears.clone();
                        let word = Heartbeat {
                            hears,
                            ..beat(0, Some(0))
                        };
                        core.on_message(now, from as NodeId, Msg::Heartbeat(word));
                    }
                }
                core.tick(now);
                core.drain();
            }
        }
        Graph { cores, links }
    }

    fn served(&self, node: usize) -> bool {
        1 + self.links[node].count_ones() as usize > self.cores.len() / 2
    }
}

/// in each graph of links: a node with a majority is right about each owner. nobody with the duty revokes the slots of
/// an owner that a majority hears. those of each other owner somebody does, as long as any voter hears a majority, and
/// whoever has the duty then hears one
#[test]
fn every_graph_of_links_revokes_what_nobody_can_choose() {
    for n in 3..=5_u8 {
        let nodes = 0..usize::from(n);
        let pairs: Vec<_> = nodes
            .clone()
            .flat_map(|a| (0..a).map(move |b| (a, b)))
            .collect();
        for cut in 0..1_u32 << pairs.len() {
            let mut links = vec![0; nodes.len()];
            for (_, &(a, b)) in pairs.iter().enumerate().filter(|(k, _)| cut & 1 << k == 0) {
                links[a] |= 1 << b;
                links[b] |= 1 << a;
            }
            let graph = Graph::new(n, links);
            let duty: Vec<usize> = nodes
                .clone()
                .filter(|&i| graph.cores[i].has_duty())
                .collect();
            assert!(duty.iter().all(|&i| graph.served(i)), "{:?}", graph.links);
            for owner in nodes.clone() {
                let served = graph.served(owner);
                for i in nodes.clone().filter(|&i| graph.served(i)) {
                    let says = graph.cores[i].can_choose(owner as NodeId);
                    assert_eq!(says, served, "{:?}: {i} on {owner}", graph.links);
                }
                let starts = duty
                    .iter()
                    .any(|&i| graph.cores[i].is_lost(owner as NodeId));
                let due = !served && nodes.clone().any(|i| graph.served(i));
                assert_eq!(starts, due, "{:?}: {owner} is revoked", graph.links);
            }
        }
    }
}

/// what a node does not know yet, and what is old, revokes nothing and holds nothing up
#[test]
fn only_a_present_list_tells_of_an_unheard_owner() {
    let list = |ids: &[NodeId]| {
        let hears = ids.iter().map(|id| (*id, peers::hears::NEUTRAL)).collect();
        let word = Heartbeat {
            hears,
            ..beat(0, Some(0))
        };
        Msg::Heartbeat(word)
    };
    let start = || {
        let mut core = Core::rebuild(
            CoreConfig::new(0, 5),
            None,
            [WalRecord::joined(0, 0), WalRecord::Born],
        );
        core.tick(0);
        core
    };
    // it has just started, and nobody said a word
    let mut core = start();
    assert!((1..5).all(|p| !core.is_lost(p)));
    // the others are there, but without a list
    for p in 1..4 {
        core.on_link_up(600, p);
        core.on_message(600, p, Msg::Fetch { from: 0 });
    }
    core.tick(600);
    assert_eq!(core.view(), &BTreeSet::from([0, 1, 2, 3]));
    assert!(!core.is_lost(4) && !core.has_quorum(600));
    // one of them hears it, and then none
    for (hears, lost) in [([0, 1, 4], false), ([0, 1, 2], true)] {
        for p in 1..4 {
            core.on_message(601, p, list(&hears));
        }
        assert_eq!(core.is_lost(4), lost);
    }

    // 3 and 4 stop at the same time. their last lists name each other
    let mut core = start();
    for p in 1..5 {
        core.on_message(0, p, list(&[0, 1, 2, 3, 4]));
    }
    for now in [400, 800] {
        for p in [1, 2] {
            core.on_message(now, p, list(&[0, 1, 2]));
        }
        core.tick(now);
        assert!(
            [3, 4].iter().all(|&p| core.is_lost(p) == (now == 800)),
            "{now}"
        );
    }
}
