use std::collections::{BTreeMap, VecDeque};

use valkeyraft_core::config::ConfigState;
use valkeyraft_proto::NodeId;

const WINDOW: usize = 20;

#[derive(Clone, Copy)]
pub(crate) struct Sample {
    pub(crate) wall_ms: u64,
    pub(crate) received_ms: u64,
}

impl Sample {
    pub(crate) fn at(self, now_ms: u64) -> i128 {
        i128::from(self.wall_ms) + i128::from(now_ms) - i128::from(self.received_ms)
    }
}

#[derive(Default)]
pub(crate) struct Samples(BTreeMap<NodeId, VecDeque<Sample>>);

impl Samples {
    pub(crate) fn add(&mut self, peer: NodeId, wall_ms: u64, received_ms: u64) -> Option<Sample> {
        if wall_ms == 0 {
            return None;
        }
        let samples = self.0.entry(peer).or_default();
        if samples.len() == WINDOW {
            samples.pop_front();
        }
        samples.push_back(Sample {
            wall_ms,
            received_ms,
        });
        self.best(peer)
    }

    pub(crate) fn forget(&mut self, peer: NodeId) {
        self.0.remove(&peer);
    }

    fn best(&self, peer: NodeId) -> Option<Sample> {
        self.0.get(&peer)?.iter().copied().max_by_key(|s| s.at(0))
    }

    pub(crate) fn agrees(
        &self,
        local: NodeId,
        wall_ms: u64,
        now_ms: u64,
        max_skew_ms: u64,
        rings: (&ConfigState, Option<&ConfigState>),
        heard: impl Fn(NodeId) -> bool,
    ) -> bool {
        let min = i128::from(wall_ms) - i128::from(max_skew_ms);
        Some(rings.0).into_iter().chain(rings.1).all(|ring| {
            let mut voters = 0;
            let mut agreeing = 0;
            for voter in ring.voters() {
                voters += 1;
                if voter.id == local
                    || (heard(voter.id) && self.best(voter.id).is_some_and(|s| s.at(now_ms) >= min))
                {
                    agreeing += 1;
                }
            }
            agreeing > voters / 2
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_open_ring_needs_a_majority_with_fresh_contacts_and_samples() {
        let ring = ConfigState::genesis(3);
        let pair = ConfigState::genesis(2);
        let mut pending = ring.clone();
        pending.members[2].id = 3;
        let mut samples = Samples::default();
        samples.add(1, 980, 0);
        samples.add(2, 1_000, 0);
        samples.add(3, 0, 0);
        for (label, wall, now, heard, current, other, expected) in [
            ("nobody heard", 1_000, 0, &[][..], &ring, None, false),
            ("pair at the limit", 1_000, 0, &[1], &pair, None, true),
            ("pair over the limit", 1_001, 0, &[1], &pair, None, false),
            ("pair without a peer", 1_000, 0, &[], &pair, None, false),
            ("both behind", 1_021, 0, &[1, 2], &ring, None, false),
            ("no sample", 1_000, 0, &[2, 3], &ring, Some(&pending), false),
            (
                "first ring only",
                1_000,
                0,
                &[2],
                &ring,
                Some(&pending),
                false,
            ),
            ("both rings", 1_000, 0, &[1], &ring, Some(&pending), true),
            (
                "a paused monotonic clock",
                2_000,
                100,
                &[1, 2],
                &ring,
                None,
                false,
            ),
        ] {
            assert_eq!(
                samples.agrees(0, wall, now, 20, (current, other), |id| heard.contains(&id)),
                expected,
                "{label}"
            );
        }
        samples.add(1, 2_000, 100);
        assert!(samples.agrees(0, 2_005, 105, 20, (&ring, None), |id| id == 1));
    }

    #[test]
    fn a_majority_step_back_replaces_the_old_maximum_after_twenty_samples() {
        let ring = ConfigState::genesis(3);
        let mut samples = Samples::default();
        for peer in [1, 2] {
            samples.add(peer, 20_000, 0);
        }
        for beat in 1..=20 {
            let sent = beat * 50;
            let received = sent + 20;
            for peer in [1, 2] {
                samples.add(peer, 10_000 + sent, received);
            }
            assert_eq!(
                samples.agrees(0, 20_000 + received, received, 2_000, (&ring, None), |_| {
                    true
                }),
                beat < 20,
                "heartbeat {beat}"
            );
        }
    }

    #[test]
    fn random_heartbeat_arrivals_cannot_admit_the_first_write_after_a_jump() {
        const START: u64 = 1_800_000_000_000;
        let ring = ConfigState::genesis(3);
        for seed in 0..1_000 {
            let mut state: u64 = seed;
            let mut draw = |below| {
                state = state
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1);
                (state >> 33) % below
            };
            for jump in [10_000, 86_400_000] {
                let step_at = 100 + draw(1_000);
                let mut arrivals = Vec::new();
                for sent in (0..2_100).step_by(50) {
                    for peer in [1, 2] {
                        arrivals.push((sent + 1 + draw(20), peer, START + sent));
                    }
                }
                arrivals.sort_unstable();
                let mut arrivals = arrivals.into_iter().peekable();
                let mut samples = Samples::default();
                for now in 20..step_at + 1_000 {
                    while let Some((at, peer, wall)) = arrivals.next_if(|&(at, ..)| at <= now) {
                        samples.add(peer, wall, at);
                    }
                    let jumped = now >= step_at;
                    let wall = START + now + if jumped { jump } else { 0 };
                    assert_eq!(
                        samples.agrees(0, wall, now, 2_000, (&ring, None), |_| true),
                        !jumped,
                        "seed {seed}, jump {jump}, first jump at {step_at}, now {now}"
                    );
                }
            }
        }
    }
}
