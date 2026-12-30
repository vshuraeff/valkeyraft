//! the channel of a base file (docs/decisions.md C11): a connection of its own beside the link of the same two
//! nodes. it has no number, no vote and no share in the queues of the link

use std::fmt;

use anyhow::bail;

use super::*;

/// a connection for one file, after the checks of the hello. the peer is a member of this cluster
pub struct Transfer {
    pub(crate) peer: NodeId,
    stream: Box<dyn Duplex>,
    faults: watch::Receiver<Fault>,
}

impl fmt::Debug for Transfer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Transfer({})", self.peer)
    }
}

impl Transfer {
    pub(super) fn new(
        peer: NodeId,
        stream: Box<dyn Duplex>,
        faults: watch::Receiver<Fault>,
    ) -> Self {
        Self {
            peer,
            stream,
            faults,
        }
    }

    /// what cuts the peer off ends the work too: RING DEBUG ISOLATE, a table without the peer, also while it hears the
    /// last words, or the end of the transport
    pub(crate) async fn with<T, F: Future<Output = Result<T>>>(
        self,
        work: impl FnOnce(Box<dyn Duplex>) -> F,
    ) -> Result<T> {
        let Self {
            peer,
            stream,
            mut faults,
        } = self;
        let cut_off = async { drop(faults.wait_for(|fault| fault.isolated || fault.parts).await) };
        tokio::select! {
            biased;
            () = cut_off => bail!("node {peer} is cut off"),
            done = work(stream) => done,
        }
    }
}

impl PeerTransport {
    /// what the own table names a peer, for a check beside the transport
    pub(crate) fn kinds(&self) -> impl Fn(NodeId) -> Option<Kind> + Send + Sync + use<> {
        let refusals = self.refusals.clone();
        move |id| refusals.kind(id)
    }

    /// none: no address of the peer is known, or this node dials nobody any more
    pub(crate) fn dial_transfer(
        &self,
        peer: NodeId,
    ) -> Option<impl Future<Output = Result<Transfer>> + Send + use<>> {
        let worker = self.members.worker.as_ref()?;
        let routes = self.members.routes.lock();
        let addr = routes.targets.get(&peer)?.borrow().clone();
        let faults = routes.peers.get(&peer)?.faults.subscribe();
        let fault = *faults.borrow();
        let arbiter = self.refusals.kind(peer) == Some(Kind::Arbiter);
        if addr.is_empty() || fault.isolated || fault.parts || arbiter {
            return None;
        }
        let mut head = worker.local.borrow().clone();
        let tls = worker.settings.tls.as_ref().map(|rx| rx.borrow().clone());
        let refusals = self.refusals.clone();
        Some(async move {
            let peer = Peer { id: peer, addr };
            let opened = timed_handshake(async {
                let kind = Some(Kind::Data);
                let asked = ask(&peer, kind, &mut head, hello::TRANSFER, tls.as_deref()).await;
                let (stream, remote, _) = asked?;
                let uid = refusals.check_uid(&head, &remote);
                uid.map_err(|refusal| {
                    HandshakeError::Refused(refusal.word(), hello::words(&refusal))
                })?;
                Ok(stream)
            });
            let stream = opened.await.map_err(|error| anyhow::anyhow!(told(error)))?;
            Ok(Transfer::new(peer.id, stream, faults))
        })
    }
}

/// a hello of another channel than that of the link, and the answer of a member. `head` becomes that hello
pub(super) async fn ask(
    peer: &Peer,
    kind: Option<Kind>,
    head: &mut Head,
    channel: &str,
    tls: Option<&tls::PeerTls>,
) -> Result<
    (
        Box<dyn Duplex>,
        Head,
        Vec<rustls::pki_types::CertificateDer<'static>>,
    ),
    HandshakeError,
> {
    head.to = peer.id;
    head.channel = channel.into();
    head.link = None;
    if kind == Some(Kind::Arbiter) {
        head.initial_users = None;
    }
    let tcp = TcpStream::connect(&peer.addr).await?;
    let (mut stream, _, chain) = tls::open(tcp, tls, Some(peer.id)).await?;
    let remote = exchange(&mut stream, head, Some(peer.id), |_| kind).await?;
    Ok((stream, remote, chain))
}

pub(super) async fn exchange(
    stream: &mut impl Duplex,
    head: &Head,
    target: Option<NodeId>,
    kind: impl Fn(NodeId) -> Option<Kind>,
) -> Result<Head, HandshakeError> {
    let channel = &head.channel;
    hello::write(stream, &Hello::Hello(head.clone())).await?;
    let Hello::Welcome {
        head: remote,
        state,
    } = answer(stream, head).await?
    else {
        let detail = "expected Welcome".into();
        return Err(HandshakeError::Refused("protocol", detail));
    };
    if &remote.channel != channel || state != MEMBER {
        let detail = format!("expected {channel} from member");
        return Err(HandshakeError::Refused("protocol", detail));
    }
    let id = target.unwrap_or(remote.from);
    if target.is_none() && (id == NO_NODE || id == head.from) {
        return Err(HandshakeError::Refused(
            "unknown_id",
            "invalid seed id".into(),
        ));
    }
    head.check_identity(id, &remote)
        .and_then(|()| head.check_features(id, kind(id), &remote))
        .map_err(|(word, detail)| HandshakeError::Refused(word, detail.into()))?;
    Ok(remote)
}

/// the failure of `ask` in words
pub(super) fn told(error: HandshakeError) -> String {
    match error {
        HandshakeError::Io(error) => error.to_string(),
        HandshakeError::Tls(detail) => detail,
        HandshakeError::Refused(word, detail) => format!("{word}: {detail}"),
        HandshakeError::Told(..) => unreachable!("such a hello has no stamp"),
    }
}
