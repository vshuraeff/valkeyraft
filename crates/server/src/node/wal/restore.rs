use super::*;
use valkeyraft_core::config::Birth;

/// build and read back the initial segment before a restore changes the target
pub(crate) fn first_segment(
    config: &Config,
    state: &ConfigState,
    origin: Lineage,
    uid: u64,
    level: u16,
    t_eff: u64,
) -> Result<Vec<Vec<u8>>> {
    let mut header = Header {
        uid,
        first: Some((state.clone(), origin)),
        level: Some(level),
        incarnation: random_u64()? & (u64::MAX >> 1),
        last_issued: t_eff,
        ..Header::default()
    };
    let cfg = core_config(config, uid);
    let restored = header.first_config(cfg.clone());
    restored.check().map_err(anyhow::Error::msg)?;
    let mut core = Core::new(restored);
    core.drain();
    let (mut head, states, mut opens) = core.checkpoint();
    let next = state.start;
    head.base_t_eff = Some(t_eff);
    if state.members.len() == 1 {
        let birth = Birth {
            first: First::of(state, Some(origin)),
            uids: vec![(config.node_id, uid)],
        };
        header.lineage = Some(birth.lineage(&config.cluster_name));
        header.mark(PeerRecord::Birth(birth));
        opens.push(WalRecord::Joined {
            fence: next,
            round: 0,
        });
        head.born = true;
        head.max_seen = next.checked_sub(1);
    }
    let frames = header.encode(config, 0, (head, states, opens))?;
    let mut replay = Replay::default();
    for frame in &frames {
        replay.frame(config, &cfg, 0, Some(frame))?;
    }
    replay.frame(config, &cfg, 0, None)?;
    replay.recover(config)?;
    Ok(frames)
}
