//! schedules of a ring that grows, shrinks or is replaced as a whole
use super::*;

impl World {
    /// each of these has every write of its history that was ever answered
    fn have_all(&mut self, who: &[usize]) {
        let ids: Vec<EntryId> = self.answered.keys().copied().collect();
        self.until("an answered write is missing", |w| {
            who.iter().all(|i| ids.iter().all(|id| w.has(*i, *id)))
        });
    }

    fn let_go(&mut self, i: usize, who: &[usize]) {
        let id = self.id(i);
        self.order(who[0], remove(id), who);
        self.until("it has not retired", |w| {
            let gone = |v: &usize| w.procs[*v].core.retiring().contains(&(id, true));
            who.iter().all(gone)
        });
        self.stop(i);
    }
}

/// s1: 0 is away while 3 and 4 are promoted, and 2, 3 and 4 alone choose the last writes. 1 was cut off before them.
/// what 1 says fixes a target for the ring that 0 knows, and the changes below it open it again. so 0 waits for one
/// of the others. first 0 was down and starts, and then it was cut off and has to open its sign-ins again. there it has
/// the lease in the new ring too, by a word that 2 said before the target was made
#[test]
fn s1_a_target_waits_for_the_rings_that_came_meanwhile() {
    for down in [true, false] {
        let mut w = cluster(3);
        w.serving.sign_ins = true;
        let (d, e) = (w.process(3), w.process(4));
        w.write(0, &[0, 1, 2]);
        w.until("0 does not serve", |w| w.signs_in(0));
        if down {
            w.stop(0);
        } else {
            w.part_all(0, &[1, 2, d, e]);
            w.run(300);
            assert!(!w.signs_in(0) && !w.has_quorum(0));
        }
        w.add(1, d, &[1, 2]);
        w.promote(1, d, &[1, 2, d]);
        w.add(1, e, &[1, 2, d]);
        w.promote(1, e, &[1, 2, d, e]);
        w.part_all(1, &[2, d, e]);
        w.part_all(0, &[2, d, e]);
        let last = [2, d, e].map(|i| w.write(i, &[2, d, e]))[2];
        assert!(w.procs[1].next < last);
        if down {
            w.together(0, &[1]);
            w.start(0);
        } else {
            w.mute.extend([1, 2].map(|i| (i, 0, NO_WORD)));
            w.together(0, &[1, 2]);
            w.until("no target", |w| w.sign_in_target(0).is_some());
            w.part(0, 2);
            w.until("it is open", |w| {
                w.sign_in_target(0).is_some_and(|t| t.fixed().is_some())
            });
            w.mute.clear();
        }
        w.until("0 is behind", |w| w.procs[0].next == w.procs[1].next);
        let target = if down {
            w.start_target(0)
        } else {
            assert!(w.has_quorum(0));
            w.sign_in_target(0)
        };
        let target = target.expect("it does not serve");
        assert_eq!((target.opened, target.fixed()), (1, None));
        w.run(300);
        assert!(!w.has_quorum(0) && !w.signs_in(0));
        w.together(0, &[d]);
        w.until("0 does not serve", |w| w.signs_in(0));
        assert!(w.procs[0].next > last);
    }
}

/// s15: the first table names nobody who lives. a new node still finds the others, by the whole log and by a file, and
/// all of them start again
#[test]
fn s15_a_ring_of_which_no_first_voter_is_left() {
    for cut in [false, true] {
        let mut w = cluster(3);
        let mut ring = vec![0, 1, 2];
        for old in 0..3 {
            let new = w.process(3 + old as NodeId);
            w.add(ring[0], new, &ring);
            w.promote(ring[1], new, &ring);
            ring.push(new);
            w.write(new, &ring);
            ring.retain(|i| *i != old);
            w.let_go(old, &ring);
            w.write(ring[0], &ring);
        }
        for i in ring.iter().copied().filter(|_| cut) {
            w.take(i);
            w.cut_log(i);
            assert!(w.procs[i].core.base() > 0);
        }
        let last = w.process(6);
        w.add(ring[0], last, &ring);
        let live = ring.iter().map(|i| w.id(*i)).collect::<BTreeSet<_>>();
        assert!(w.procs[last].list.is_superset(&live), "{}", w.describe());
        w.promote(ring[0], last, &ring);
        ring.push(last);
        w.write(last, &ring);
        for i in &ring {
            w.stop(*i);
        }
        for i in &ring {
            w.start(*i);
        }
        for i in &ring {
            w.write(*i, &ring);
        }
        w.have_all(&ring);
        w.check_rings();
    }
}

/// the promotion of this learner. in each step until its first write is answered the origin has its lease, and no write
/// that the origin takes meanwhile is refused
fn grows(w: &mut World, new: usize, live: &mut Vec<usize>) {
    w.add(0, new, live);
    w.until("it is behind", |w| w.procs[new].next + 1 >= w.procs[0].next);
    w.try_order(0, w.promotion(new)).unwrap();
    live.push(new);
    let mut ids = Vec::new();
    let end = w.now + 3_000;
    let mut first = None;
    while first.is_none_or(|id| !w.answered.contains_key(&id)) {
        assert!(w.now < end, "no write of {new}\n{}", w.describe());
        if ids.len() < 40 {
            ids.push(w.send(0));
        }
        w.step();
        assert!(w.has_quorum(0), "no lease\n{}", w.describe());
        if first.is_none() && w.procs[new].serves() && w.has_quorum(new) {
            first = Some(w.send(new));
        }
    }
    w.until("a write has no answer", |w| {
        ids.iter().all(|id| w.answered.contains_key(id))
    });
    assert!(ids.iter().chain(&first).all(|id| !w.rejected.contains(id)));
    w.have_all(live);
}

/// s25: two voters get a third one, and three with a dead one get a fourth, whose vote they need
#[test]
fn s25_the_origin_of_a_promotion_keeps_its_lease() {
    let mut w = cluster(2);
    let new = w.process(2);
    grows(&mut w, new, &mut vec![0, 1]);

    let mut w = cluster(3);
    w.write(2, &[0, 1, 2]);
    w.stop(2);
    // the last word of the dead one no longer counts
    w.run(w.procs[0].cfg.lease_ms + 50);
    let mut live = vec![0, 1];
    let new = w.process(3);
    grows(&mut w, new, &mut live);
    w.start(2);
    w.have_all(&[0, 1, 2, new]);
}
