//! the step of an install that belongs to the actor (docs/decisions.md C12, steps 3 and 5): the store has read the
//! file and emptied its backend, and nothing is applied or admitted before it has loaded the file

use tokio::sync::oneshot;
use valkeyraft_core::config::ConfigBase;
use valkeyraft_proto::Slot;

use super::Node;
use crate::api::StoreRequest;

/// what the store asks for, by the file that it has read
pub(super) struct Install {
    pub(super) config: Box<ConfigBase>,
    pub(super) t_eff: u64,
    pub(super) reply: oneshot::Sender<bool>,
}

/// the base has moved there. the answer comes when the record is synced and nobody has a session of before
pub(super) struct Installed {
    next: Slot,
    reply: oneshot::Sender<bool>,
}

impl Node {
    /// before the records of a batch are written: that of the new base goes with them
    pub(super) fn install_base(&mut self) -> Option<Installed> {
        let Install {
            config,
            t_eff,
            reply,
        } = self.install.take()?;
        let next = config.at;
        // the log went on while the file was read
        if let Err(why) = self.takes(&config, t_eff) {
            tracing::warn!(next, ?why, "the base file is not installed");
            let _ = reply.send(false);
            return None;
        }
        let below = self.core.install(self.now_ms(), *config, Some(t_eff));
        tokio::task::spawn_blocking(move || drop(below));
        self.collect_outputs();
        self.startup.installs(self.core.table());
        Some(Installed { next, reply })
    }

    /// after the effects of that batch, which can have given a write its slot
    pub(super) fn installed(&mut self, Installed { next, reply }: Installed) {
        // what became of them stands in slots that this node will never see
        self.lose_writes(Some(next));
        self.give_up_orders();
        let unknown = self.own.passed(next);
        self.status.writes_unknown.add(unknown as u64);
        // the same slots can have deleted a user, also one that is there again
        self.acl.sessions_end();
        // a store that has ended says so by itself
        let _ = self.to_store.send(StoreRequest::SessionsEnded);
        self.lose_sign_in("base file installed");
        self.acl.sign_in_lost();
        self.blocking.wake_all();
        tracing::info!(
            event = "base_installed",
            next,
            unknown,
            "the log begins at a base file of a peer"
        );
        // a store that ends does not wait
        let _ = reply.send(true);
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use tokio::net::TcpListener;
    use valkeyraft_cmd::Command;
    use valkeyraft_core::Output;
    use valkeyraft_core::peers::{PeerRecord, Why};
    use valkeyraft_core::startup::Startup;
    use valkeyraft_proto::{EntryKind, Kind, Mode, Op, Value};

    use super::super::tests::{change, serving_node, set_request};
    use super::super::{REPLY_LOST, wal};
    use super::*;
    use crate::api::{AppliedReplies, Request, Sent, StoreEvent};
    use crate::status::Status;

    fn asks(node: &mut Node, config: ConfigBase, t_eff: u64) -> oneshot::Receiver<bool> {
        let (reply, answer) = oneshot::channel();
        let config = Box::new(config);
        node.store(StoreEvent::Install {
            config,
            t_eff,
            reply,
        })
        .unwrap();
        answer
    }

    fn table(node: &Node, at: Slot) -> ConfigBase {
        ConfigBase {
            at,
            ..node.core.config_at(node.core.base())
        }
    }

    /// C12, step 3 and step 5: a client that waits hears that nobody knows, also when the write was chosen, and one
    /// whose `async` write gets its slot in the turn of the install hears that too, and no `OK`; a stop waits for
    /// none of these writes; no session, sign-in or waiter of before goes on
    #[tokio::test]
    async fn nobody_waits_for_a_slot_below_an_install() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = serving_node(&dir, &peer).await;
        let mut writes = Vec::new();
        for mode in [Mode::Quorum, Mode::Quorum, Mode::Async] {
            let (mut request, response, applied) = set_request();
            if let Request::Submit { mode: of, .. } = &mut request {
                *of = mode;
            }
            node.client(request).unwrap();
            writes.push((response, applied));
        }
        node.flush().unwrap();
        assert_eq!(writes[2].0.try_recv().unwrap(), super::super::OK);
        let slots: Vec<_> = node.pending.iter().map(|(id, p)| (*id, p.slot)).collect();
        let slot = slots[1].1.expect("proposed");
        node.take_outputs(vec![Output::Chosen {
            id: slots[1].0,
            slot,
            early: false,
        }]);
        node.flush().unwrap();

        let last = slots.iter().filter_map(|(_, slot)| *slot).max().unwrap();
        let (life, changes) = (node.acl.life(), node.acl.subscribe());
        let reopens = node.acl.reopens();
        node.store(StoreEvent::Recovering).unwrap();
        node.sign_in.ready = true;
        let (mut request, response, _applied) = set_request();
        if let Request::Submit { mode, .. } = &mut request {
            *mode = Mode::Async;
        }
        node.submit(request, None, None).unwrap();
        writes.push((response, _applied));
        // the next slot of this node
        let last = last + 3;
        // and one whose slot is not below the file: it is answered by its apply, also when it only reads
        let (mut request, mut ordered, _applied) = set_request();
        if let Request::Submit { kind, commands, .. } = &mut request {
            *kind = EntryKind::Txn;
            *commands = vec![Command::Plain(["GET", "k"].map(Bytes::from).to_vec())];
        }
        node.submit(request, None, None).unwrap();
        // two requests that wait for the end of the pass: of a session, and of the node itself
        let [session, itself] = [Some(node.acl.life()), None].map(|life| {
            let (reply, answer) = oneshot::channel();
            let request = Request::Info(reply);
            (Sent { life, request }, answer)
        });
        let mut controls = vec![session.0, itself.0];
        let config = table(&node, last + 1);
        let mut answer = asks(&mut node, config, 1 << 60);
        assert_eq!(answer.try_recv(), Err(oneshot::error::TryRecvError::Empty));
        assert!(writes[0].0.try_recv().is_err());
        node.finish_pass(&mut controls).unwrap();
        assert!(answer.try_recv().unwrap());
        let (mut session, mut itself) = (session.1, itself.1);
        assert_eq!(
            session.try_recv(),
            Err(oneshot::error::TryRecvError::Closed)
        );
        assert!(itself.try_recv().is_ok());

        assert_eq!((node.core.base(), node.core.cursor()), (last + 1, last + 1));
        for at in [0, 1, 3] {
            assert_eq!(writes[at].0.try_recv().unwrap(), REPLY_LOST, "{at}");
        }
        assert!(
            writes[2]
                .1
                .try_recv()
                .is_err_and(|e| e == oneshot::error::TryRecvError::Closed)
        );
        assert_eq!(node.pending.len(), 1);
        // the chosen one is known to be in the log of the others
        assert_eq!(node.status.writes_unknown.get(), 3);
        assert_eq!(node.own.passed(Slot::MAX), 1);
        assert!(life.is_over() && changes.has_changed().unwrap());
        assert!(!node.acl.life().is_over());
        assert!(!node.sign_in.ready && node.acl.reopens() > reopens);
        assert!(node.admission().is_some(), "the file is not loaded yet");

        assert_eq!(ordered.try_recv(), Err(oneshot::error::TryRecvError::Empty));
        let (&id, pending) = node.pending.first_key_value().unwrap();
        let slot = pending.slot.expect("proposed");
        assert!(slot > last);
        let read = vec![Bytes::from_static(b"$3\r\nnew\r\n")];
        // the log has it, and the file is loaded
        node.pending.get_mut(&id).unwrap().chosen = true;
        node.backend_online = true;
        node.applied_entry(id, slot, Some(AppliedReplies::Backend(read)));
        node.finish_waiters(false);
        assert_eq!(ordered.try_recv().unwrap(), b"*1\r\n$3\r\nnew\r\n"[..]);

        let config = node.config.clone();
        drop(node);
        crate::wal::tests::until_free(&config.wal_dir);
        let (_, core, _) = wal::open(&config, &Status::new(&config)).unwrap();
        assert_eq!((core.base(), core.base_t_eff()), (last + 1, Some(1 << 60)));
    }

    /// the slots that an install passes can hold changes of the members. this node works from here on with the
    /// table of the file, also after a restart, and nothing is left of a peer that it does not name
    #[tokio::test]
    async fn an_install_brings_the_table_of_its_file() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = serving_node(&dir, &peer).await;
        let (to_store, mut store) = tokio::sync::mpsc::unbounded_channel();
        node.to_store = to_store;
        let mut current = node.core.table().0.clone();
        let ops = [
            Op::Remove { id: 1 },
            Op::Add {
                id: 300,
                addr: "127.0.0.1:1".into(),
                kind: Kind::Data,
            },
        ];
        for op in ops {
            let Value::Config(change) = change(current.epoch, op) else {
                unreachable!()
            };
            current = current.change(current.start + 5, &change).unwrap();
        }
        let config = ConfigBase {
            at: current.start + 100,
            current,
            pending: None,
        };
        node.startup = Startup::new(0, Some(9), node.core.table());
        node.startup.heartbeat(1, true, 9, None);
        assert_eq!(node.startup.target(), Some(9));

        node.store(StoreEvent::Recovering).unwrap();
        let mut answer = asks(&mut node, config.clone(), 1 << 60);
        node.flush().unwrap();
        assert!(answer.try_recv().unwrap());
        assert!(matches!(store.try_recv(), Ok(StoreRequest::SessionsEnded)));
        assert_eq!(node.core.table(), (&config.current, None));
        let peers = |node: &Node| Vec::from_iter(node.peers.borrow().iter().map(|p| p.id));
        // a voter that goes stays a peer until the ends of its slots are known
        assert_eq!(peers(&node), [1, 2, 300]);
        assert_eq!(node.head.borrow().digest, Some(config.current.digest()));
        assert_eq!(node.status.bases.read().others, 3);
        assert!(node.transport.dial_transfer(300).is_some());
        node.publish();
        let shown: serde_json::Value = serde_json::from_str(&node.status.json()).unwrap();
        assert_eq!(
            (&shown["nodes"], &shown["quorum"]["size"]),
            (&2.into(), &2.into())
        );
        // 1 was one of the majority, and it is none any more
        assert_eq!(node.startup.target(), None);
        node.startup.heartbeat(2, true, 700, None);
        assert_eq!(node.startup.target(), Some(700));

        let of_file = node.config.clone();
        drop(node);
        crate::wal::tests::until_free(&of_file.wal_dir);
        let (_, core, _) = wal::open(&of_file, &Status::new(&of_file)).unwrap();
        assert_eq!(core.table(), (&config.current, None));
        assert_eq!(core.base(), config.at);
    }

    /// `Core::install` panics on some of these, and each would give up a log for nothing
    #[tokio::test]
    async fn a_file_that_the_log_does_not_take_changes_nothing() {
        type Change = fn(&mut Node, &mut ConfigBase);
        let cases: [(&str, u64, Change); 4] = [
            ("at the cursor", 9, |node, config| {
                config.at = node.core.cursor()
            }),
            ("another table", 9, |_, config| {
                config.current.members[1].addr = "elsewhere:1".into();
            }),
            ("a table without a start", 9, |_, config| {
                config.current.start = 99
            }),
            ("a log that has ended", 9, |node, _| {
                let why = Why::Votes { had: 4, seen: 8 };
                node.stop_voting(PeerRecord::RolledBack { peer: 1, why });
            }),
        ];
        for (case, t_eff, change) in cases {
            let dir = tempfile::tempdir().unwrap();
            let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut node = serving_node(&dir, &peer).await;
            let (epoch, before) = (node.acl.deletion_epoch(), node.core.cursor());
            let mut config = table(&node, before + 20);
            change(&mut node, &mut config);
            let mut answer = asks(&mut node, config, t_eff);
            node.flush().unwrap();
            assert!(!answer.try_recv().unwrap_or(false), "{case}");
            assert_eq!(
                (node.core.base(), node.core.cursor()),
                (0, before),
                "{case}"
            );
            assert!(!node.acl.deleted_since(b"u", epoch), "{case}");
        }
    }
}
