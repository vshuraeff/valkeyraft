use valkeyraft_proto::NodeId;
use valkeyraft_server::hello::{Head, LINK, Link, Progress, Reap};

pub fn head(from: NodeId, to: NodeId) -> Head {
    Head {
        from,
        to,
        cluster_name: "transport-test".into(),
        channel: LINK.into(),
        epoch: Some(0),
        digest: Some(9),
        role: "member".into(),
        uid: u64::from(from),
        joined: true,
        born: true,
        first: None,
        progress: Progress {
            fence: Some(None),
            applied: None,
        },
        link: Some(Link {
            run: 1,
            dial: 1,
            votes: 0,
        }),
        lineage: None,
        profile: "test".into(),
        min_level: 1,
        max_level: 1,
        active_level: 1,
        wal_level: 1,
        initial_users: None,
        reap: Reap {
            interval_ms: 1000,
            batch: 16,
        },
        build: "test".into(),
    }
}
