//! operation history recorded by workload clients

use std::{sync::Mutex, time::Instant};

use crate::client::Client;

/// one logical client operation
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Call {
    Incr {
        key: String,
    },
    Rpush {
        key: String,
        elem: String,
    },
    Set {
        key: String,
        value: String,
    },
    /// RING SYNC followed by GET on the same connection
    Get {
        key: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Ret {
    Int(i64),
    Ok,
    Bulk(Option<String>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    Ok(Ret),
    /// definitely not applied: an error reply, or the connection could not be opened
    Fail(String),
    /// indeterminate: timeout, connection loss after sending, or CLUSTERDOWN
    Unknown(String),
}

#[derive(Clone, Debug)]
pub struct Op {
    pub client: usize,
    pub node: usize,
    pub call: Call,
    /// microseconds since the recorder started (monotonic clock)
    pub invoke_us: u64,
    pub complete_us: u64,
    pub outcome: Outcome,
}

pub struct Recorder {
    start: Instant,
    ops: Mutex<Vec<Op>>,
}

impl Default for Recorder {
    fn default() -> Self {
        Self {
            start: Instant::now(),
            ops: Mutex::new(Vec::new()),
        }
    }
}

impl Recorder {
    pub fn now_us(&self) -> u64 {
        self.start.elapsed().as_micros() as u64
    }

    fn push(&self, op: Op) {
        self.ops.lock().expect("recorder lock").push(op);
    }

    /// all operations ordered by invoke time
    pub fn ops(&self) -> Vec<Op> {
        let mut ops = self.ops.lock().expect("recorder lock").clone();
        ops.sort_by_key(|o| o.invoke_us);
        ops
    }

    /// runs one call on `c` and records it with its invoke and complete times
    pub async fn record(&self, client: usize, c: &mut Client, call: Call) -> Outcome {
        let invoke_us = self.now_us();
        let outcome = c.call(&call).await;
        self.push(Op {
            client,
            node: c.node(),
            call,
            invoke_us,
            complete_us: self.now_us(),
            outcome: outcome.clone(),
        });
        outcome
    }
}
