//! r17: how long a write takes from its proposal to its delivery at the origin, in virtual time without faults. a load is
//! node:cN (N clients, each with one write open), node:oN (N writes each second) or node:bN/M (N writes at once each
//! M ms)

use crate::common::Sim;
use std::collections::BTreeMap;
use valkeyraft_core::Ahead;
use valkeyraft_proto::NodeId;

const FAR: &str = "0-1:10,0-2:40,1-2:40";
const TWO_FAR: &str = "0-1:10,0-2:40";
const SITES: &str = "0-1:1,2-3:1,0-2:20,0-3:20,1-2:20,1-3:20,0-4:40,1-4:40,2-4:40,3-4:40";
const LINE: &str = "0-1:10,0-2:20,0-3:30,0-4:40,1-2:10,1-3:20,1-4:30,2-3:10,2-4:20,3-4:10";
const WIDE: &str = "0-1:1,2-3:1,0-2:10,0-3:10,1-2:10,1-3:10,0-4:100,1-4:100,2-4:100,3-4:100";

struct La {
    n: u8,
    map: &'static str,
    gives: &'static [NodeId],
    set: Ahead,
    /// ms before the first write that counts, and after it
    warm: u64,
    time: u64,
    /// node 2 is cut off at 5 s for so long
    cut: u64,
}

const N3: La = La {
    n: 3,
    map: FAR,
    gives: &[2],
    set: Ahead {
        span_ms: 200,
        budget_per_s: 512,
    },
    warm: 3_000,
    time: 10_000,
    cut: 0,
};
const LATE: La = La {
    warm: 30_000,
    time: 20_000,
    ..N3
};
/// under thousands of writes each second
const HEAVY: La = La {
    warm: 500,
    time: 500,
    ..N3
};
const RICH: Ahead = Ahead {
    span_ms: 200,
    budget_per_s: 16_384,
};

const fn span(span_ms: u64) -> Ahead {
    Ahead {
        span_ms,
        budget_per_s: 512,
    }
}

/// p50, p90, p99 and the longest of a node
type Times = BTreeMap<NodeId, [u64; 4]>;

fn run(name: &str, la: &La, load: &str) -> Times {
    let mut sim = Sim::cluster(1, la.n, |c| {
        c.ahead = la.gives.contains(&c.me).then_some(la.set);
    });
    sim.tick_every = 1;
    (sim.faults.min_delay, sim.faults.max_delay) = (0, 0);
    for pair in la.map.split(',') {
        let mut numbers = pair.split(['-', ':']).map(|x| x.parse::<u64>().unwrap());
        let mut next = || numbers.next().unwrap();
        let (a, b, ms) = (next() as NodeId, next() as NodeId, next());
        sim.slow.extend([((a, b), ms), ((b, a), ms)]);
    }
    sim.run_for(1_000);
    let start = sim.now;
    let loads: Vec<(NodeId, char, u64, u64)> = load
        .split(',')
        .map(|load| {
            let (node, kind) = load.split_once(':').unwrap();
            let (count, every) = kind[1..].split_once('/').unwrap_or((&kind[1..], "0"));
            let kind = kind.chars().next().unwrap();
            let [count, every] = [count, every].map(|x| x.parse().unwrap());
            (node.parse().unwrap(), kind, count, every)
        })
        .collect();
    let mut open: Vec<Vec<_>> = loads.iter().map(|_| Vec::new()).collect();
    let mut all = Vec::new();
    sim.run_until(start + la.warm + la.time, |sim| {
        let t = sim.now - start;
        if la.cut > 0 && t == 5_000 {
            sim.partition(&[2]);
        } else if la.cut > 0 && t == 5_000 + la.cut {
            sim.clear_cut();
        }
        for (&(node, kind, count, every), open) in loads.iter().zip(&mut open) {
            let now = match kind {
                'c' => {
                    open.retain(|id| !sim.delivered_at.contains_key(&(node, *id)));
                    count - open.len() as u64
                }
                'o' => (t + 1) * count / 1000 - t * count / 1000,
                _ => count * u64::from(t.is_multiple_of(every)),
            };
            for _ in 0..now {
                let id = sim.propose(node).expect("up");
                open.push(id);
                all.push((node, id, sim.now));
            }
        }
    });
    sim.run_for(500);
    let mut times = BTreeMap::<NodeId, Vec<u64>>::new();
    for (node, id, at) in all.into_iter().filter(|(.., at)| *at >= start + la.warm) {
        let end = sim.delivered_at.get(&(node, id)).expect("within 500 ms");
        times.entry(node).or_default().push(end - at);
    }
    let of = |mut times: Vec<u64>| {
        times.sort();
        [50, 90, 99, 100].map(|p| times[(times.len() - 1) * p / 100])
    };
    let times: Times = times
        .into_iter()
        .map(|(node, times)| (node, of(times)))
        .collect();
    let info = la
        .gives
        .iter()
        .map(|&i| sim.core(i).claims_ahead().unwrap());
    println!(
        "{name} {load}: {times:?}, longest {}, {:?}",
        sim.claims.longest,
        info.collect::<Vec<_>>()
    );
    times
}

macro_rules! scenarios {
    ($($name:ident: $la:expr, $load:expr, $ok:expr;)*) => {
        $(#[test]
        fn $name() {
            let times = run(stringify!($name), &$la, $load);
            let ok: fn(&Times) -> bool = $ok;
            assert!(ok(&times), "above its bound: {times:?}");
        })*
    };
}

const P50: usize = 0;
const P90: usize = 1;
const P99: usize = 2;
const MAX: usize = 3;

scenarios! {
    one_writer_without_the_setting: La { gives: &[], ..N3 }, "0:c1", |t| t[&0][P50] == 80;
    one_writer: N3, "0:c1", |t| t[&0][P50] <= 25;
    three_writes_at_once: N3, "0:b3/300", |t| t[&0][MAX] <= 25;
    all_write: N3, "0:c1,1:c1,2:c1", |t| t[&0][P50].max(t[&1][P50]) <= 25 && t[&2][P50] <= 85;
    all_write_after_30_s: LATE, "0:c1,1:c1,2:c1", |t| t[&0][P50].max(t[&1][P50]) <= 25 && t[&2][P50] <= 85;
    the_far_node_is_near_the_second: La { map: TWO_FAR, ..N3 }, "0:c1", |t| t[&0][P50] <= 25;
    two_sites_and_a_far_node: La { n: 5, map: SITES, gives: &[4], ..N3 }, "0:c1,1:c1,2:c1,3:c1,4:c1", |t| (0..4).all(|i| t[&i][P50] <= 45);
    a_cut_of_100_ms: La { cut: 100, ..N3 }, "0:b1/21", |t| t[&0][MAX] <= 25;
    many_clients: N3, "0:c8,1:c8,2:c4", |t| t[&0][MAX].max(t[&1][MAX]) <= 85;
    many_clients_and_a_large_budget: La { set: RICH, time: 3_000, ..N3 }, "0:c8,1:c8,2:c4", |t| t[&0][P50].max(t[&1][P50]) <= 25;
    a_line_of_five: La { n: 5, map: LINE, gives: &[0, 4], ..N3 }, "0:c1,1:c1,2:c1,3:c1,4:c1", |t| (1..4).all(|i| t[&i][MAX] <= 85);
    a_line_of_five_and_a_large_budget: La { n: 5, map: LINE, gives: &[0, 4], set: RICH, ..N3 }, "0:c1,1:c1,2:c1,3:c1,4:c1", |t| (1..4).all(|i| t[&i][P50] <= 25) && t[&0][P50].max(t[&4][P50]) <= 65;
    five_thousand_a_second: HEAVY, "0:o5000", |t| t[&0][P50] <= 25 && t[&0][P99] <= 30;
    ten_thousand_a_second: La { time: 200, ..HEAVY }, "0:o10000", |t| t[&0][P50] <= 25 && t[&0][P99] <= 30;
    a_span_of_two_round_trips: La { n: 5, map: WIDE, gives: &[4], set: span(400), warm: 1_500, ..HEAVY }, "0:c40", |t| t[&0][P99] <= 25;
    a_span_of_one_round_trip: La { n: 5, map: WIDE, gives: &[4], warm: 1_500, ..HEAVY }, "0:c40", |t| t[&0][P99] <= 25;
    a_span_of_half_a_round_trip: La { n: 5, map: WIDE, gives: &[4], set: span(100), warm: 1_500, ..HEAVY }, "0:c40", |t| t[&0][P99] > 25;
    bursts_and_a_long_span: La { set: span(2_000), ..N3 }, "0:b1/100,0:b100/1000", |t| t[&0][MAX] <= 25;
    one_far_write_beside_5000: HEAVY, "0:o5000,2:o1", |t| t[&0][P90] <= 25 && t[&0][P99] <= 30 && t[&2][MAX] <= 85;
    two_far_writes_beside_1000: La { time: 3_000, ..N3 }, "0:o1000,2:o2", |t| t[&0][P50] <= 25 && t[&0][P99] <= 30;
    ten_far_writes_beside_1000: N3, "0:o500,1:o500,2:o10", |t| [0, 1].iter().all(|i| t[i][MAX] <= 85 && t[i][P50] <= 45);
    ten_far_writes_and_a_large_budget: La { set: RICH, time: 3_000, ..N3 }, "0:o500,1:o500,2:o10", |t| [0, 1].iter().all(|i| t[i][P50] <= 25 && t[i][P99] <= 30);
    three_far_writes_beside_5000: HEAVY, "0:o5000,2:o3", |t| t[&0][P50] <= 25 && t[&0][P99] <= 30;
}
