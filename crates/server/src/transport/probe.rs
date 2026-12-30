//! RING ADD asks the address who is there, before the id is used up (section 12). whoever gives the
//! order chooses the address, so nothing that comes from there gets out of here but one of the words below

use super::*;

const PROBE_TIME: Duration = Duration::from_secs(5);
/// nobody answers there, or something that is no node of any version: it is not told which of the two
pub(crate) const NOBODY: &str = "unreachable";
/// `peer_tls` finds no node with this id there
pub(crate) const TLS: &str = "tls";

impl PeerTransport {
    /// what is there, and none for a new node with this id that fits: `NOBODY`, `TLS` or a word of `REFUSED`. it
    /// changes no route and no count of a peer
    pub(crate) fn probe(
        &self,
        id: NodeId,
        kind: Kind,
        addr: String,
    ) -> impl Future<Output = Option<&'static str>> + Send + use<> {
        let worker = self.members.worker.as_ref();
        let from = worker.map(|worker| {
            let tls = worker.settings.tls.as_ref();
            let tls = tls.map(|rx| rx.borrow().clone());
            (worker.local.borrow().clone(), tls)
        });
        async move {
            let (head, tls) = from?;
            let until = Instant::now() + PROBE_TIME;
            let found = timeout(PROBE_TIME, ask(id, kind, &addr, head, tls.as_deref())).await;
            let word = found.unwrap_or(Err(NOBODY)).err();
            if matches!(word, Some(NOBODY | TLS)) {
                // the time tells no more than the word: a port that is closed, silent or filtered
                sleep_until(until).await;
            }
            word
        }
    }
}

async fn ask(
    id: NodeId,
    kind: Kind,
    addr: &str,
    mut head: Head,
    tls: Option<&tls::PeerTls>,
) -> Result<(), &'static str> {
    let closed = |_: io::Error| NOBODY;
    (head.to, head.channel, head.link) = (id, hello::CHECK.into(), None);
    if kind == Kind::Arbiter {
        head.initial_users = None;
    }
    let tcp = TcpStream::connect(addr).await.map_err(closed)?;
    let (mut stream, _, _) = tls::open(tcp, tls, Some(id))
        .await
        .map_err(|error| match error {
            HandshakeError::Tls(_) => TLS,
            _ => NOBODY,
        })?;
    let hello = Hello::Hello(head.clone());
    hello::write(&mut stream, &hello).await.map_err(closed)?;
    let mut magic = [0; 4];
    stream.read_exact(&mut magic).await.map_err(closed)?;
    if magic != MAGIC {
        return Err(if magic[..3] == MAGIC[..3] {
            "protocol"
        } else {
            NOBODY
        });
    }
    match hello::read_body(&mut stream)
        .await
        .map_err(|_| "protocol")?
    {
        Hello::Welcome { head: there, state } => {
            head.check_identity(id, &there).map_err(|(word, _)| word)?;
            head.check_features(id, Some(kind), &there)
                .map_err(|(word, _)| word)?;
            let new = state == CANDIDATE && there.channel == hello::CHECK;
            if new { Ok(()) } else { Err("members") }
        }
        // a new node takes this one for a member with data. who names it an arbiter has a table
        Hello::Refused { reason, .. } if reason == "role" => Err("members"),
        Hello::Refused { reason, .. } => {
            let known = REFUSED.into_iter().find(|word| *word == reason);
            Err(known.unwrap_or("other"))
        }
        _ => Err("protocol"),
    }
}
