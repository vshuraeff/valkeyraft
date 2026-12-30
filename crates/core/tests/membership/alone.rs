//! a voter that is alone gets a second one. its own ring goes on until that one has said that it votes, for lease_ms
//! at most
use super::*;

/// a voter that is alone, and a learner that has its whole log. a change of the voters has its start so many slots on
fn alone(lead: u64) -> (World, usize) {
    let mut w = World::new(2);
    for i in [0, 1] {
        w.stop(i);
        w.procs[i].cfg.lead_override = Some(lead);
        w.start(i);
    }
    w.born(&[0, 1]);
    w.order(0, remove(1), &[0]);
    w.until("it has not retired", |w| {
        w.procs[0].core.retiring().contains(&(1, true))
    });
    w.stop(1);
    let new = w.process(2);
    w.add(0, new, &[0]);
    w.write(0, &[0, new]);
    (w, new)
}

/// orders the promotion, until it is delivered. where its ring begins
fn ordered(w: &mut World, new: usize) -> Slot {
    w.try_order(0, w.promotion(new)).expect("an order");
    w.until("no promotion", |w| w.table(0).voters().count() == 2);
    w.table(0).ring_start
}

/// the first voter has its lease in each step of this time, and it takes a write each 20 ms
fn serves_on(w: &mut World, ms: u64) -> Vec<EntryId> {
    let end = w.now + ms;
    let mut ids = Vec::new();
    while w.now < end {
        if (end - w.now).is_multiple_of(20) {
            ids.push(w.send(0));
        }
        w.step();
        assert!(w.has_quorum(0), "no lease\n{}", w.describe());
    }
    ids
}

fn all_answered(w: &mut World, ids: &[EntryId]) {
    w.until("a write has no answer", |w| {
        ids.iter().all(|id| w.answered.contains_key(id))
    });
    assert!(ids.iter().all(|id| !w.rejected.contains(id)));
}

/// the word of the new one comes late, and later than the grace of a seal. until then the ring stays pending
#[test]
fn a_second_voter_takes_no_lease_away() {
    let (mut w, new) = alone(16);
    w.mute.push((new, 0, WORD));
    let start = ordered(&mut w, new);
    let mut ids = serves_on(&mut w, 100);
    assert!(w.procs[new].joined && w.procs[0].core.cursor() < start);
    w.mute.clear();
    ids.extend(serves_on(&mut w, 100));
    assert!(w.procs[0].core.cursor() >= start);
    all_answered(&mut w, &ids);
    w.write(new, &[0, new]);
}

/// the word that ends the wait closes the ring in the same call, also when nobody writes
#[test]
fn an_idle_ring_closes_with_the_first_word() {
    let (mut w, new) = alone(16);
    let start = ordered(&mut w, new);
    w.until("no word", |w| {
        let word = w.procs[0].words.get(&2);
        word.is_some_and(|word| word.beat.joined && word.beat.born)
    });
    assert!(w.procs[0].core.cursor() == start && w.has_quorum(0));
}

/// the new one dies before it hears of its vote, and another process with its id comes with an empty directory. the
/// wait ends with the lease, as it does without the wait, and the right one brings everything back
#[test]
fn the_wait_for_a_second_voter_ends_with_the_lease() {
    for other_comes in [false, true] {
        let (mut w, new) = alone(16);
        let start = ordered(&mut w, new);
        w.stop(new);
        assert!(!w.procs[new].joined);
        let other = other_comes.then(|| w.process(2));
        let ids = serves_on(&mut w, 100);
        assert!(w.procs[0].core.cursor() < start);
        w.run(130);
        assert!(w.procs[0].core.cursor() == start && !w.has_quorum(0));
        if let Some(other) = other {
            assert!(!w.procs[other].joined);
            w.stop(other);
        }
        w.start(new);
        w.write(new, &[0, new]);
        all_answered(&mut w, &ids);
    }
}

/// a start knows no time of the delivery, so nothing waits after it. the ring is longer than what a voter reserves for
/// itself, because each start closes that part
#[test]
fn a_restart_ends_the_wait_for_a_second_voter() {
    let (mut w, new) = alone(256);
    w.mute.push((new, 0, WORD));
    let start = ordered(&mut w, new);
    let ids = serves_on(&mut w, 20);
    assert!(w.procs[0].core.cursor() < start);
    w.restart(0);
    w.run(60);
    assert!(w.procs[0].core.cursor() == start && !w.has_quorum(0));
    w.mute.clear();
    w.write(new, &[0, new]);
    all_answered(&mut w, &ids);
}

/// three voters are a majority of four without the new one, so they close their ring at once
#[test]
fn a_ring_of_three_waits_for_nobody() {
    let mut w = cluster(3);
    let new = w.process(3);
    w.add(0, new, &[0, 1, 2]);
    w.write(0, &[0, 1, 2, new]);
    w.mute.extend([0, 1, 2].map(|to| (new, to, WORD)));
    let begun = w.now;
    w.try_order(0, w.promotion(new)).expect("an order");
    w.until("the ring does not close", |w| {
        w.table(0).voters().count() == 4 && w.procs[0].core.table().1.is_none()
    });
    assert!(w.now - begun < 100, "{} ms", w.now - begun);
}
