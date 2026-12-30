//! One task owns both halves. Blocking commands also need the socket to notice a
//! hangup after the input budget runs out. Retirement reads that socket without TLS.
use super::*;
use crate::tls::Duplex;
use std::collections::VecDeque;
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, ReadBuf, ReadHalf, WriteHalf};
use tokio::time::Instant;
use tokio_rustls::TlsAcceptor;

pub(crate) const HANDSHAKES: usize = 128;
pub(crate) struct Listeners {
    pub plain: Option<TcpListener>,
    pub tls: Option<(TcpListener, watch::Receiver<TlsAcceptor>)>,
}

#[cfg(test)]
impl From<TcpListener> for Listeners {
    fn from(plain: TcpListener) -> Self {
        Self {
            plain: Some(plain),
            tls: None,
        }
    }
}

type Arrived = (ClientIo, SocketAddr);
#[derive(Default)]
pub(super) struct Handshakes {
    tasks: JoinSet<io::Result<Arrived>>,
    order: VecDeque<(Instant, tokio::task::AbortHandle)>,
    // abort is asynchronous. keep the new socket across cancellations of next()
    // until a task has actually ended, without starting a 129th handshake.
    waiting: Option<(TcpStream, SocketAddr, TlsAcceptor)>,
}

impl Handshakes {
    fn spawn(&mut self, task: impl Future<Output = io::Result<Arrived>> + Send + 'static) {
        self.order
            .push_back((Instant::now(), self.tasks.spawn(task)));
    }

    fn start(&mut self, (stream, peer, tls): (TcpStream, SocketAddr, TlsAcceptor)) {
        self.spawn(async move {
            stream.set_nodelay(true)?;
            let raw = Raw::new(stream);
            let tls = timeout(Duration::from_secs(5), tls.accept(raw.clone())).await??;
            Ok((
                ClientIo {
                    raw,
                    io: Box::new(tls),
                    tls: true,
                },
                peer,
            ))
        });
    }
}

impl Listeners {
    pub(super) async fn next(
        &self,
        pending: &mut Handshakes,
        failed: &crate::metrics::Counter,
    ) -> Arrived {
        loop {
            let full = pending.order.len() == HANDSHAKES;
            let oldest = full.then(|| pending.order[0].0);
            tokio::select! {
                biased;
                Some(done) = pending.tasks.join_next_with_id() => {
                    let id = match &done {
                        Ok((id, _)) => *id,
                        Err(error) => error.id(),
                    };
                    pending.order.retain(|(_, task)| task.id() != id);
                    if let Some(next) = pending.waiting.take() {
                        pending.start(next);
                    }
                    match done {
                        Ok((_, Ok(client))) => return client,
                        Ok((_, Err(error))) => tracing::debug!(%error, "client TLS handshake failed"),
                        Err(error) if error.is_panic() => {
                            crate::log::limited!(warn, None, %error, "client TLS task failed");
                        }
                        Err(_) => {} // eviction
                    }
                    failed.add(1);
                }
                (stream, peer, tls) = self.accept(pending.waiting.is_none(), oldest) => {
                    let Some(tls) = tls else { return (stream.into(), peer) };
                    if full {
                        pending.order[0].1.abort();
                        pending.waiting = Some((stream, peer, tls));
                    } else {
                        pending.start((stream, peer, tls));
                    }
                }
            }
        }
    }

    async fn accept(
        &self,
        room: bool,
        oldest: Option<Instant>,
    ) -> (TcpStream, SocketAddr, Option<TlsAcceptor>) {
        tokio::select! {
            (stream, peer) = accept_client(|| self.plain.as_ref().unwrap().accept()), if self.plain.is_some() => {
                (stream, peer, None)
            }
            (stream, peer) = async {
                if let Some(since) = oldest {
                    tokio::time::sleep_until(since + Duration::from_secs(1)).await;
                }
                accept_client(|| self.tls.as_ref().unwrap().0.accept()).await
            }, if room && self.tls.is_some() => {
                (stream, peer, Some(self.tls.as_ref().unwrap().1.borrow().clone()))
            }
            else => std::future::pending().await,
        }
    }
}

pub(super) async fn notify(stream: &mut (impl AsyncWrite + Unpin)) {
    // A peer may already have gone. Retirement must still get the raw socket.
    if !matches!(
        timeout(Duration::from_millis(200), stream.shutdown()).await,
        Ok(Ok(()))
    ) {
        tracing::debug!("could not send TLS close_notify");
    }
}

#[derive(Clone)]
struct Raw {
    stream: Arc<TcpStream>,
    // A TLS flush may write several times and return Pending. Measure it below rustls.
    progress: Arc<Mutex<Option<Instant>>>,
}

impl Raw {
    fn new(stream: TcpStream) -> Self {
        Self {
            stream: Arc::new(stream),
            progress: Arc::default(),
        }
    }
}

impl AsyncRead for Raw {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        loop {
            ready!(self.stream.poll_read_ready(cx))?;
            match self.stream.try_read_buf(buf) {
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
                result => return Poll::Ready(result.map(|_| ())),
            }
        }
    }
}

impl AsyncWrite for Raw {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        loop {
            ready!(self.stream.poll_write_ready(cx))?;
            match self.stream.try_write(buf) {
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
                result => {
                    if matches!(result, Ok(n) if n > 0) {
                        *self.progress.lock().unwrap() = Some(Instant::now());
                    }
                    return Poll::Ready(result);
                }
            }
        }
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(
            rustix::net::shutdown(&*self.stream, rustix::net::Shutdown::Write).map_err(Into::into),
        )
    }
}

pub(super) struct ClientIo {
    raw: Raw,
    io: Box<dyn Duplex + Sync>,
    pub tls: bool,
}

impl From<TcpStream> for ClientIo {
    fn from(stream: TcpStream) -> Self {
        let raw = Raw::new(stream);
        Self {
            io: Box::new(raw.clone()),
            raw,
            tls: false,
        }
    }
}

pub(super) struct Reader {
    pub input: ReadHalf<Box<dyn Duplex + Sync>>,
    pub tcp: Arc<TcpStream>,
}

pub(super) struct Writer {
    pub stream: WriteHalf<Box<dyn Duplex + Sync>>,
    pub progress: Arc<Mutex<Option<Instant>>>,
    pub stall: Duration,
    pub tls: bool,
}

impl ClientIo {
    pub fn tcp(&self) -> &TcpStream {
        &self.raw.stream
    }

    pub fn split(self, stall: Duration) -> (Reader, Writer) {
        let (input, stream) = tokio::io::split(self.io);
        (
            Reader {
                input,
                tcp: self.raw.stream,
            },
            Writer {
                stream,
                progress: self.raw.progress,
                tls: self.tls,
                stall,
            },
        )
    }

    pub async fn refuse(mut self) {
        if self.io.write_all(PINNED_FULL).await.is_ok() && self.io.flush().await.is_ok() {
            if self.tls {
                notify(&mut self.io).await;
            }
            drop(self.io);
            if let Some(stream) = Arc::into_inner(self.raw.stream) {
                retire(stream.into_split().0).await;
            }
        }
    }
}

#[tokio::test]
async fn a_burst_waits_but_the_oldest_silent_handshake_eventually_gives_way() {
    use crate::transport::tests::certificates::{load, trial};
    use tokio::io::AsyncReadExt;
    let dir = trial();
    let server = load(&dir, 0);
    let client = load(&dir, 1);
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = socket.local_addr().unwrap();
    let listeners = Listeners {
        plain: None,
        tls: Some((socket, watch::channel(server.acceptor.clone()).1)),
    };
    let failed = crate::metrics::Counter::default();
    let mut pending = Handshakes::default();
    let mut silent = Vec::new();
    for _ in 0..HANDSHAKES {
        let tcp = TcpStream::connect(addr).await.unwrap();
        let (stream, peer, tls) = listeners.accept(true, None).await;
        pending.start((stream, peer, tls.unwrap()));
        silent.push(tcp);
    }
    let since = pending.order[0].0;
    let tcp = TcpStream::connect(addr).await.unwrap();
    let ((stream, peer), connected) = timeout(Duration::from_secs(2), async {
        tokio::join!(
            listeners.next(&mut pending, &failed),
            client.connector.connect(server.name(0), tcp)
        )
    })
    .await
    .unwrap();
    assert!(since.elapsed() >= Duration::from_secs(1));
    assert_eq!(connected.unwrap().get_ref().0.local_addr().unwrap(), peer);
    assert!(stream.tcp().nodelay().unwrap());
    assert_eq!(pending.order.len(), HANDSHAKES - 1);
    assert_eq!(failed.get(), 1);
    assert_eq!(
        timeout(crate::testing::WAIT, silent[0].read(&mut [0]))
            .await
            .unwrap()
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn a_failed_or_panicking_handshake_does_not_stop_the_listener() {
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = socket.local_addr().unwrap();
    let listeners = Listeners::from(socket);
    let failed = crate::metrics::Counter::default();
    let mut pending = Handshakes::default();
    pending.spawn(async { panic!("scripted panic") });
    pending.spawn(async { Err(io::ErrorKind::TimedOut.into()) });
    let next = listeners.next(&mut pending, &failed);
    let client = async {
        while failed.get() != 2 {
            tokio::task::yield_now().await;
        }
        TcpStream::connect(addr).await.unwrap()
    };
    let ((stream, peer), tcp) = timeout(crate::testing::WAIT, async { tokio::join!(next, client) })
        .await
        .unwrap();
    assert_eq!(tcp.local_addr().unwrap(), peer);
    assert!(!stream.tls);
    assert!(pending.order.is_empty());
}

#[tokio::test]
async fn a_burst_of_clients_can_connect_before_their_handshakes() {
    use crate::transport::tests::certificates::{load, trial};
    const BURST: usize = 300;
    let dir = trial();
    let server = load(&dir, 0);
    let client = load(&dir, 1);
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = socket.local_addr().unwrap();
    let listeners = Listeners {
        plain: None,
        tls: Some((socket, watch::channel(server.acceptor.clone()).1)),
    };
    let failed = crate::metrics::Counter::default();
    let mut pending = Default::default();
    let mut clients = JoinSet::new();
    let (start, wait) = watch::channel(false);
    let connected = Arc::new(tokio::sync::Semaphore::new(0));
    for _ in 0..BURST {
        let mut wait = wait.clone();
        let client = client.clone();
        let name = server.name(0);
        let connected = connected.clone();
        clients.spawn(async move {
            let tcp = TcpStream::connect(addr).await.unwrap();
            connected.add_permits(1);
            wait.wait_for(|go| *go).await.unwrap();
            client.connector.connect(name, tcp).await.unwrap()
        });
    }
    // leave the first batch silent until more than a full queue has connected.
    // the kernel backlog can be smaller than the rest of the burst.
    let connect = async {
        connected
            .acquire_many(HANDSHAKES as u32 + 1)
            .await
            .unwrap()
            .forget();
        tokio::task::yield_now().await;
        start.send(true).unwrap();
        while let Some(result) = clients.join_next().await {
            result.unwrap();
        }
    };
    let accept = async {
        let mut accepted = Vec::new();
        for _ in 0..BURST {
            accepted.push(listeners.next(&mut pending, &failed).await);
            assert_eq!(failed.get(), 0, "after {} admissions", accepted.len());
        }
    };
    // this burst reaches a full set before its oldest handshake can age out.
    // a client can finish tls before the server has read its last flight.
    crate::testing::without_timers(async {
        tokio::join!(biased; accept, connect);
    })
    .await;
}
