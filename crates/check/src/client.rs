//! RESP client of one node (redis crate) with the RING command helpers

use std::{
    collections::{BTreeMap, HashMap},
    fmt,
    time::Duration,
};

use redis::{
    AsyncConnectionConfig, Cmd, ErrorKind, FromRedisValue, IntoConnectionInfo, Pipeline,
    RedisError, RedisFuture, ServerErrorKind, Value,
    aio::{ConnectionLike, MultiplexedConnection},
};
use valkeyraft_testbed::IDENTITY;

use crate::cluster::Secret;
use crate::history::{Call, Outcome, Ret};

pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Mode {
    Async,
    Quorum,
    Full,
}

impl Mode {
    pub const ALL: [Mode; 3] = [Mode::Async, Mode::Quorum, Mode::Full];

    pub fn as_str(self) -> &'static str {
        match self {
            Mode::Async => "async",
            Mode::Quorum => "quorum",
            Mode::Full => "full",
        }
    }
}

impl fmt::Display for Mode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CallError {
    /// not applied: the connection could not be opened or the node answered with an error
    Failed(String),
    /// may have been applied: timeout, connection loss after sending, or CLUSTERDOWN
    Unknown(String),
}

impl fmt::Display for CallError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CallError::Failed(m) => write!(f, "failed: {m}"),
            CallError::Unknown(m) => write!(f, "indeterminate: {m}"),
        }
    }
}

impl std::error::Error for CallError {}

/// one client connection to one node; connects lazily and reconnects after a lost
/// connection, re-sending RING MODE (the mode is per connection)
pub struct Client {
    node: usize,
    addr: String,
    mode: Option<Mode>,
    db: u8,
    resp3: bool,
    timeout: Duration,
    /// user and password sent when connecting (AUTH, or HELLO 3 AUTH over RESP3)
    auth: Option<(String, Secret)>,
    /// of a backend: what a new connection has to show before anything else is sent
    identity: Option<String>,
    conn: Option<MultiplexedConnection>,
}

impl Client {
    pub fn new(node: usize, addr: impl Into<String>) -> Self {
        Self {
            node,
            addr: addr.into(),
            mode: None,
            db: 0,
            resp3: false,
            timeout: DEFAULT_TIMEOUT,
            auth: None,
            identity: None,
            conn: None,
        }
    }

    pub fn with_auth(mut self, user: impl Into<String>, password: impl Into<String>) -> Self {
        self.auth = Some((user.into(), Secret(password.into())));
        self
    }

    pub fn with_identity(mut self, identity: impl Into<String>) -> Self {
        self.identity = Some(identity.into());
        self
    }

    pub fn with_mode(mut self, mode: Mode) -> Self {
        self.mode = Some(mode);
        self
    }

    pub fn with_db(mut self, db: u8) -> Self {
        self.db = db;
        self
    }

    pub fn with_resp3(mut self) -> Self {
        self.resp3 = true;
        self
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub fn node(&self) -> usize {
        self.node
    }

    async fn conn(&mut self) -> Result<&mut MultiplexedConnection, CallError> {
        if self.conn.is_none() {
            let failed = |e: RedisError| CallError::Failed(format!("connect {}: {e}", self.addr));
            let proto = if self.resp3 { "?protocol=resp3" } else { "" };
            let mut info = format!("redis://{}/{}{proto}", self.addr, self.db)
                .into_connection_info()
                .map_err(failed)?;
            if let Some((user, password)) = &self.auth {
                let settings = info
                    .redis_settings()
                    .clone()
                    .set_username(user)
                    .set_password(&password.0);
                info = info.set_redis_settings(settings);
            }
            let client = redis::Client::open(info).map_err(failed)?;
            let cfg = AsyncConnectionConfig::new()
                .set_connection_timeout(Some(self.timeout))
                .set_response_timeout(Some(self.timeout));
            let mut conn = client
                .get_multiplexed_async_connection_with_config(&cfg)
                .await
                .map_err(failed)?;
            if let Some(identity) = &self.identity {
                let found: HashMap<String, String> = redis::cmd("CONFIG")
                    .arg("GET")
                    .arg(IDENTITY)
                    .query_async(&mut conn)
                    .await
                    .map_err(failed)?;
                if found.get(IDENTITY) != Some(identity) {
                    let addr = &self.addr;
                    let message = format!("{addr} is not the backend {identity}: {found:?}");
                    return Err(CallError::Failed(message));
                }
            }
            if let Some(mode) = self.mode {
                redis::cmd("RING")
                    .arg("MODE")
                    .arg(mode.as_str())
                    .query_async::<()>(&mut conn)
                    .await
                    .map_err(failed)?;
            }
            self.conn = Some(conn);
        }
        Ok(self.conn.as_mut().expect("connection was just opened"))
    }

    fn classify(&mut self, e: RedisError) -> CallError {
        // the wire code, not redis-rs's display name of its error kind
        let msg = match (e.code(), e.detail()) {
            (Some(code), Some(detail)) => format!("{code} {detail}"),
            _ => e.to_string(),
        };
        if e.is_io_error() || e.kind() == ErrorKind::Parse {
            self.conn = None;
            return CallError::Unknown(msg);
        }
        match e.code() {
            // a fenced node may refuse a write it has already proposed, so the outcome is unknown
            Some("CLUSTERDOWN") => CallError::Unknown(msg),
            // an error reply; inside EXEC the other commands of the transaction did run
            _ => CallError::Failed(msg),
        }
    }

    pub async fn query(&mut self, cmd: &Cmd) -> Result<Value, CallError> {
        let res = cmd.query_async(self.conn().await?).await;
        res.map_err(|e| self.classify(e))
    }

    /// for a command that ends the server: only the end of this connection says that it did
    pub async fn query_ends(&mut self, cmd: &Cmd) -> Result<(), CallError> {
        match cmd.query_async::<Value>(self.conn().await?).await {
            Ok(reply) => Err(CallError::Failed(format!("answered {reply:?}"))),
            Err(e) if e.is_connection_dropped() && !e.is_timeout() => {
                self.conn = None;
                Ok(())
            }
            Err(e) => Err(self.classify(e)),
        }
    }

    /// a refused EXEC is classified as the same reply to a single command: redis-rs reports
    /// it as "Invalid response when parsing multi response" and drops the server's error
    pub async fn query_pipe(&mut self, pipe: &Pipeline) -> Result<Value, CallError> {
        let mut tap = ExecTap {
            conn: self.conn().await?,
            refused: None,
        };
        let res = pipe.query_async(&mut tap).await;
        let refused = tap.refused;
        res.map_err(|e| self.classify(refused.unwrap_or_else(|| first_server_error(e))))
    }

    pub async fn query_as<T: FromRedisValue>(&mut self, cmd: &Cmd) -> anyhow::Result<T> {
        Ok(redis::from_redis_value(self.query(cmd).await?)?)
    }

    async fn ring(&mut self, args: &[&str]) -> Result<(), CallError> {
        let mut cmd = redis::cmd("RING");
        for a in args {
            cmd.arg(*a);
        }
        self.query(&cmd).await.map(drop)
    }

    /// causal-read barrier: returns once a barrier entry of this connection is applied locally
    pub async fn sync(&mut self) -> Result<(), CallError> {
        self.ring(&["SYNC"]).await
    }

    pub async fn info(&mut self) -> anyhow::Result<RingInfo> {
        let text: String = self.query_as(redis::cmd("RING").arg("INFO")).await?;
        Ok(RingInfo::parse(&text))
    }

    pub async fn isolate(&mut self, peer: usize) -> Result<(), CallError> {
        self.ring(&["DEBUG", "ISOLATE", &peer.to_string()]).await
    }

    /// removes isolation from `peer`, or from all peers
    pub async fn heal(&mut self, peer: Option<usize>) -> Result<(), CallError> {
        match peer {
            Some(p) => self.ring(&["DEBUG", "HEAL", &p.to_string()]).await,
            None => self.ring(&["DEBUG", "HEAL"]).await,
        }
    }

    /// arms a one-shot crash failpoint: the node aborts on the `count`-th hit
    pub async fn failpoint(&mut self, name: &str, count: u64) -> Result<(), CallError> {
        self.ring(&["DEBUG", "FAILPOINT", name, &count.to_string()])
            .await
    }

    /// one-way delay on frames this node sends to `peer` (0 removes it)
    pub async fn delay(&mut self, peer: usize, ms: u64) -> Result<(), CallError> {
        self.ring(&["DEBUG", "DELAY", &peer.to_string(), &ms.to_string()])
            .await
    }

    pub async fn ping(&mut self) -> bool {
        matches!(self.query(&redis::cmd("PING")).await, Ok(Value::SimpleString(s)) if s == "PONG")
    }

    pub async fn call(&mut self, call: &Call) -> Outcome {
        let res = match call {
            Call::Incr { key } => self.query(redis::cmd("INCR").arg(key)).await,
            Call::Rpush { key, elem } => self.query(redis::cmd("RPUSH").arg(key).arg(elem)).await,
            Call::Set { key, value } => self.query(redis::cmd("SET").arg(key).arg(value)).await,
            Call::Get { key } => match self.sync().await {
                Ok(()) => self.query(redis::cmd("GET").arg(key)).await,
                Err(e) => Err(e),
            },
        };
        match res {
            Ok(v) => match ret(&v) {
                Some(r) => Outcome::Ok(r),
                None => Outcome::Fail(format!("unexpected reply {v:?}")),
            },
            Err(CallError::Failed(m)) => Outcome::Fail(m),
            Err(CallError::Unknown(m)) => Outcome::Unknown(m),
        }
    }
}

/// forwards to the connection and keeps an error reply to EXEC, which the pipeline of redis-rs
/// replaces with a fixed text
struct ExecTap<'c> {
    conn: &'c mut MultiplexedConnection,
    refused: Option<RedisError>,
}

impl ConnectionLike for ExecTap<'_> {
    fn req_packed_command<'a>(&'a mut self, cmd: &'a Cmd) -> RedisFuture<'a, Value> {
        self.conn.req_packed_command(cmd)
    }

    fn req_packed_commands<'a>(
        &'a mut self,
        pipeline: &'a Pipeline,
        offset: usize,
        count: usize,
    ) -> RedisFuture<'a, Vec<Value>> {
        Box::pin(async move {
            let replies = self
                .conn
                .req_packed_commands(pipeline, offset, count)
                .await?;
            if let (true, Some(Value::ServerError(e))) = (pipeline.is_transaction(), replies.last())
            {
                self.refused = Some(e.clone().into());
            }
            Ok(replies)
        })
    }

    fn get_db(&self) -> i64 {
        self.conn.get_db()
    }
}

/// an EXEC aborted by a refusal at queue time carries the refusals, which are the reason of
/// the EXECABORT: the first one stands for the error
fn first_server_error(e: RedisError) -> RedisError {
    if e.kind() != ErrorKind::Server(ServerErrorKind::ExecAbort) {
        return e;
    }
    match e.clone().into_server_errors().as_deref() {
        Some([(_, first), ..]) => first.clone().into(),
        _ => e,
    }
}

fn ret(v: &Value) -> Option<Ret> {
    match v {
        Value::Int(i) => Some(Ret::Int(*i)),
        Value::Okay => Some(Ret::Ok),
        Value::SimpleString(s) if s == "OK" => Some(Ret::Ok),
        Value::Nil => Some(Ret::Bulk(None)),
        Value::BulkString(b) => Some(Ret::Bulk(Some(String::from_utf8_lossy(b).into_owned()))),
        _ => None,
    }
}

/// RING INFO: `key:value` lines
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RingInfo(pub BTreeMap<String, String>);

impl RingInfo {
    pub fn parse(text: &str) -> Self {
        Self(
            text.lines()
                .filter_map(|l| l.split_once(':'))
                .map(|(k, v)| (k.trim().to_string(), v.trim().to_string()))
                .collect(),
        )
    }

    pub fn num(&self, key: &str) -> Option<i64> {
        self.0.get(key)?.parse().ok()
    }

    pub fn view(&self) -> Vec<usize> {
        self.0
            .get("view")
            .map(|v| v.split(',').filter_map(|n| n.trim().parse().ok()).collect())
            .unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ring_info_parse() {
        let info = RingInfo::parse(
            "node_id:1\r\nnodes:3\r\nready:1\r\nview:0,1,2\r\napplied:42\r\npeer_applied_0:-1\r\ndefault_mode:quorum\r\n",
        );
        assert_eq!(info.num("node_id"), Some(1));
        assert_eq!(info.num("applied"), Some(42));
        assert_eq!(info.num("peer_applied_0"), Some(-1));
        assert_eq!(info.num("default_mode"), None);
        assert_eq!(info.num("missing"), None);
        assert_eq!(info.view(), vec![0, 1, 2]);
        assert_eq!(RingInfo::parse("view:\r\n").view(), Vec::<usize>::new());
    }

    fn classify(reply: &[u8]) -> CallError {
        let err = redis::parse_redis_value(reply)
            .unwrap()
            .extract_error()
            .unwrap_err();
        Client::new(0, "127.0.0.1:1").classify(err)
    }

    #[test]
    fn error_classes() {
        assert_eq!(
            classify(b"-CLUSTERDOWN ValkeyRaft has no quorum\r\n"),
            CallError::Unknown("CLUSTERDOWN ValkeyRaft has no quorum".into())
        );
        assert_eq!(
            classify(b"-LOADING ValkeyRaft is catching up\r\n"),
            CallError::Failed("LOADING ValkeyRaft is catching up".into())
        );
        assert_eq!(
            classify(b"-ERR RING DEBUG is disabled\r\n"),
            CallError::Failed("ERR RING DEBUG is disabled".into())
        );
        assert!(matches!(
            classify(b"-WRONGTYPE Operation against a key\r\n"),
            CallError::Failed(m) if m.starts_with("WRONGTYPE")
        ));
        let timeout = RedisError::from(std::io::Error::from(std::io::ErrorKind::TimedOut));
        assert!(matches!(
            Client::new(0, "127.0.0.1:1").classify(timeout),
            CallError::Unknown(_)
        ));
    }

    /// a node that answers one scripted reply to each command it reads, on loopback. an empty reply
    /// closes the connection
    async fn scripted(replies: &'static [&'static [u8]]) -> Client {
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            let mut sock = BufReader::new(sock);
            let mut line = String::new();
            let mut next = 0;
            while next < replies.len() {
                line.clear();
                sock.read_line(&mut line).await.unwrap();
                let args: usize = line.trim()[1..].parse().unwrap();
                let mut name = String::new();
                for i in 0..args {
                    line.clear();
                    sock.read_line(&mut line).await.unwrap();
                    let len: usize = line.trim()[1..].parse().unwrap();
                    let mut arg = vec![0; len + 2];
                    sock.read_exact(&mut arg).await.unwrap();
                    if i == 0 {
                        name = String::from_utf8_lossy(&arg).trim().to_uppercase();
                    }
                }
                // the handshake of redis-rs is not part of the script
                if name == "CLIENT" {
                    sock.get_mut().write_all(b"+OK\r\n").await.unwrap();
                    continue;
                }
                if replies[next].is_empty() {
                    return;
                }
                sock.get_mut().write_all(replies[next]).await.unwrap();
                next += 1;
            }
            drop(sock.read_to_end(&mut Vec::new()).await);
        });
        Client::new(0, addr)
    }

    #[tokio::test]
    async fn only_the_end_of_the_connection_is_the_end_of_the_server() {
        let crash = redis::cmd("DEBUG");
        let ended = scripted(&[b""]).await.query_ends(&crash).await;
        assert_eq!(ended, Ok(()));
        // the last one never comes to its end
        let others: [&'static [&'static [u8]]; 4] = [
            &[b"+OK\r\n"],
            &[b"-ERR failed to restart the server\r\n"],
            &[b"-CLUSTERDOWN no quorum\r\n"],
            &[b"*1\r\n"],
        ];
        for replies in others {
            let client = scripted(replies).await;
            let mut client = client.with_timeout(Duration::from_millis(200));
            assert!(client.query_ends(&crash).await.is_err(), "{replies:?}");
        }
    }

    fn transaction() -> Pipeline {
        let mut pipe = redis::pipe();
        pipe.atomic().cmd("SET").arg("k").arg("v");
        pipe
    }

    #[tokio::test]
    async fn refused_exec_keeps_the_server_error() {
        const OK: &[u8] = b"+OK\r\n";
        const QUEUED: &[u8] = b"+QUEUED\r\n";
        let cases: [(&'static [&'static [u8]], CallError); 5] = [
            (
                &[OK, QUEUED, b"-LOADING ValkeyRaft is catching up\r\n"],
                CallError::Failed("LOADING ValkeyRaft is catching up".into()),
            ),
            (
                &[OK, QUEUED, b"-CLUSTERDOWN ValkeyRaft has no quorum\r\n"],
                CallError::Unknown("CLUSTERDOWN ValkeyRaft has no quorum".into()),
            ),
            (
                &[
                    OK,
                    QUEUED,
                    b"-EXECABORT Transaction discarded because of: NOAUTH x\r\n",
                ],
                CallError::Failed("EXECABORT Transaction discarded because of: NOAUTH x".into()),
            ),
            // refused at queue time: the refusal is the reason of the EXECABORT
            (
                &[
                    OK,
                    b"-LOADING ValkeyRaft is catching up\r\n",
                    b"-EXECABORT Transaction discarded because of previous errors.\r\n",
                ],
                CallError::Failed("LOADING ValkeyRaft is catching up".into()),
            ),
            (
                &[
                    OK,
                    b"-CLUSTERDOWN ValkeyRaft has no quorum\r\n",
                    b"-EXECABORT Transaction discarded because of previous errors.\r\n",
                ],
                CallError::Unknown("CLUSTERDOWN ValkeyRaft has no quorum".into()),
            ),
        ];
        for (replies, want) in cases {
            let mut client = scripted(replies).await;
            let got = client.query_pipe(&transaction()).await;
            assert_eq!(got, Err(want));
        }
    }

    #[tokio::test]
    async fn exec_replies_are_unchanged() {
        const HEAD: [&[u8]; 2] = [b"+OK\r\n", b"+QUEUED\r\n"];
        let mut client = scripted(&[HEAD[0], HEAD[1], b"*-1\r\n"]).await;
        assert_eq!(client.query_pipe(&transaction()).await, Ok(Value::Nil));

        let mut client = scripted(&[HEAD[0], HEAD[1], b"*1\r\n:7\r\n"]).await;
        assert_eq!(
            client.query_pipe(&transaction()).await,
            Ok(Value::Array(vec![Value::Int(7)]))
        );

        // an error element of a successful EXEC: the other commands did run
        let mut client = scripted(&[
            HEAD[0],
            HEAD[1],
            b"*1\r\n-WRONGTYPE Operation against a key\r\n",
        ])
        .await;
        assert!(matches!(
            client.query_pipe(&transaction()).await,
            Err(CallError::Failed(m)) if m.contains("WRONGTYPE")
        ));

        let mut pipe = redis::pipe();
        pipe.cmd("INCR").arg("a").cmd("INCR").arg("b");
        let mut client = scripted(&[b":1\r\n", b":2\r\n"]).await;
        assert_eq!(
            client.query_pipe(&pipe).await,
            Ok(Value::Array(vec![Value::Int(1), Value::Int(2)]))
        );
    }

    #[test]
    fn reply_mapping() {
        assert_eq!(ret(&Value::Int(3)), Some(Ret::Int(3)));
        assert_eq!(ret(&Value::Okay), Some(Ret::Ok));
        assert_eq!(ret(&Value::Nil), Some(Ret::Bulk(None)));
        assert_eq!(
            ret(&Value::BulkString(b"v".to_vec())),
            Some(Ret::Bulk(Some("v".into())))
        );
        assert_eq!(ret(&Value::Array(vec![])), None);
    }
}
