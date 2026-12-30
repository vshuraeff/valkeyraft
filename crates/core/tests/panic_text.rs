//! the text of the assert of i1 goes to the log of the node, so it must not show what clients wrote

mod common;

use std::panic::{AssertUnwindSafe, catch_unwind};

use common::entry;
use valkeyraft_core::{Core, CoreConfig, Msg};
use valkeyraft_proto::{EntryId, Value};

#[test]
fn the_assert_of_i1_names_the_values_without_their_content() {
    let mut core = Core::new(CoreConfig::new(0, 3));
    // an answer has no slot twice, so the other value for slot 1 comes in one of its own
    let answers = [7, 7, 8].map(|seq| {
        let id = EntryId {
            origin: 1,
            incarnation: 1,
            seq,
        };
        let mut entry = entry(id);
        entry.cmds[0][1] = "content-of-a-client".into();
        entry.keys[0] = "content-of-a-client".into();
        Msg::Entries {
            entries: vec![(1, Value::Entry(entry.into()))],
            noops: Vec::new(),
        }
    });
    let decide = || answers.map(|answer| core.on_message(0, 1, answer));
    let panic = catch_unwind(AssertUnwindSafe(decide)).unwrap_err();
    let text = panic.downcast_ref::<String>().unwrap();
    assert!(
        text.starts_with("i1 violated on node 0: slot 1 decided as "),
        "{text}"
    );
    assert!(text.contains("seq: 7") && text.contains("seq: 8"), "{text}");
    assert_eq!(text.matches("(hash ").count(), 2, "{text}");
    assert!(!text.contains("content"), "{text}");
}
