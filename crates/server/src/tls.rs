//! TLS before the peer hello or client commands. No early data, tickets or resumptions.
use std::io;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context as Task, Poll};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, ensure};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::client::{Resumption, WebPkiServerVerifier};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime, pem::PemObject};
use rustls::server::{NoServerSessionStorage, WebPkiClientVerifier, danger::ClientCertVerifier};
use rustls::{ClientConfig, RootCertStore, ServerConfig, version::TLS13};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio::time::Instant;
use tokio_rustls::{TlsAcceptor, TlsConnector};
use valkeyraft_proto::{NO_NODE, NodeId};
use x509_cert::{Certificate, der::Decode, ext::pkix::ExtendedKeyUsage};

use crate::config;
use crate::transport::{Arrivals, HandshakeError};

pub(crate) mod reload;

#[expect(
    deprecated,
    reason = "ring builds with the image C compiler and has no post-quantum groups"
)]
pub(crate) fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

pub(crate) trait Duplex: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> Duplex for T {}

/// what a record of TLS 1.3 has beside its content: the header, the type and the tag
pub(crate) const RECORD: u64 = 5 + 1 + 16;

// the reader observes the socket below rustls, even while a frame waits for the actor.
#[derive(Clone)]
pub(crate) struct Socket(Arc<Mutex<Arrivals<TcpStream>>>);

impl Socket {
    pub fn lock(&self) -> MutexGuard<'_, Arrivals<TcpStream>> {
        self.0.lock().unwrap()
    }
}

impl AsyncRead for Socket {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Task<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.lock()).poll_read(cx, buf)
    }
}

impl AsyncWrite for Socket {
    fn poll_write(self: Pin<&mut Self>, cx: &mut Task<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.lock().reader).poll_write(cx, buf)
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Task<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.lock().reader).poll_flush(cx)
    }
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Task<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.lock().reader).poll_shutdown(cx)
    }
}

pub(crate) fn plain(tcp: TcpStream, since: Instant) -> (Box<dyn Duplex>, Socket) {
    let raw = Arrivals::new(tcp, |s| Ok(rustix::io::ioctl_fionread(s)?), since);
    let socket = Socket(Arc::new(Mutex::new(raw)));
    (Box::new(socket.clone()), socket)
}

pub(crate) async fn open(
    tcp: TcpStream,
    tls: Option<&PeerTls>,
    target: Option<NodeId>,
) -> Result<(Box<dyn Duplex>, Socket, Vec<CertificateDer<'static>>), HandshakeError> {
    tcp.set_nodelay(true)?;
    if target.is_none() {
        let mut first = [0];
        if tcp.peek(&mut first).await? != 0 {
            match (tls.is_some(), first[0]) {
                (true, b'V') => {
                    return Err(HandshakeError::Tls(
                        "local TLS, remote plain protocol".into(),
                    ));
                }
                (false, 0x16) => {
                    return Err(HandshakeError::Tls(
                        "local plain protocol, remote TLS".into(),
                    ));
                }
                _ => {}
            }
        }
    }
    let (plain, socket) = plain(tcp, Instant::now());
    let Some(tls) = tls else {
        return Ok((plain, socket, vec![]));
    };
    let failed =
        |e: io::Error| HandshakeError::Tls(format!("local TLS, check remote peer_tls: {e}"));
    if let Some(id) = target {
        let (stream, chain) = tls.connect(plain, &tls.connector, id).await?;
        Ok((stream, socket, chain))
    } else {
        let stream = tls.acceptor.accept(plain).await.map_err(failed)?;
        let chain = stream
            .get_ref()
            .1
            .peer_certificates()
            .unwrap_or_default()
            .to_vec();
        Ok((Box::new(stream), socket, chain))
    }
}

pub(crate) struct PeerTls {
    cluster: String,
    pub acceptor: TlsAcceptor,
    pub connector: TlsConnector,
    seed_connector: TlsConnector,
    trust: Arc<Trust>,
    identity: Arc<Identity>,
}

struct Identity {
    chain: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
    hash: String,
    expiry: Option<u64>,
}

struct Trust {
    anchors: Vec<CertificateDer<'static>>,
    hash: Option<String>,
    roots: Arc<RootCertStore>,
    clients: Arc<dyn ClientCertVerifier>,
    servers: Arc<WebPkiServerVerifier>,
}

fn name(cluster: &str, id: NodeId) -> ServerName<'static> {
    ServerName::try_from(format!("node-{id}.{cluster}.valkeyraft.internal"))
        .expect("checked cluster name")
}

// A seed has no known id yet. Pick a possible node name in our own cluster
// from the SANs. WebPKI must verify that name before we send even a check.
// The caller verifies the exact id of the Welcome against the same chain.
#[derive(Debug)]
struct SeedVerifier {
    cluster: String,
    servers: Arc<WebPkiServerVerifier>,
}

impl ServerCertVerifier for SeedVerifier {
    fn verify_server_cert(
        &self,
        leaf: &CertificateDer<'_>,
        rest: &[CertificateDer<'_>],
        _sni: &ServerName<'_>,
        ocsp: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        let cert = webpki::EndEntityCert::try_from(leaf).map_err(|_| {
            rustls::Error::InvalidCertificate(rustls::CertificateError::BadEncoding)
        })?;
        let candidate = cert.valid_dns_names().find_map(|dns| {
            let (label, _) = dns.split_once('.')?;
            let id = label
                .to_ascii_lowercase()
                .strip_prefix("node-")?
                .parse::<NodeId>()
                .ok()?;
            let candidate = name(&self.cluster, id);
            (id != NO_NODE && dns.eq_ignore_ascii_case(&candidate.to_str())).then_some(candidate)
        });
        // For a wildcard, require that the certificate covers node 0 here.
        let subject = candidate.unwrap_or_else(|| name(&self.cluster, 0));
        self.servers
            .verify_server_cert(leaf, rest, &subject, ocsp, now)
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        sig: &rustls::DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.servers.verify_tls12_signature(message, cert, sig)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        sig: &rustls::DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.servers.verify_tls13_signature(message, cert, sig)
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.servers.supported_verify_schemes()
    }
}

// reject a truncated bundle, including non-pem text after a complete certificate.
fn certificates(path: &Path) -> Result<(Vec<CertificateDer<'static>>, String)> {
    let text = std::fs::read_to_string(path)?;
    let mut rest = text.trim();
    let mut certs = Vec::new();
    while !rest.is_empty() {
        ensure!(
            rest.starts_with("-----BEGIN CERTIFICATE-----"),
            "expected a PEM certificate"
        );
        let end = "-----END CERTIFICATE-----";
        let at = rest.find(end).context("incomplete PEM certificate")? + end.len();
        let cert = CertificateDer::from_pem_slice(&rest.as_bytes()[..at])?;
        webpki::EndEntityCert::try_from(&cert)?;
        certs.push(cert);
        rest = rest[at..].trim_start();
    }
    ensure!(!certs.is_empty(), "expected at least one certificate");
    Ok((certs, format!("{:x}", Sha256::digest(text.as_bytes()))))
}

impl Trust {
    fn read(path: &Path) -> Result<Arc<Self>> {
        let (anchors, hash) = certificates(path)
            .with_context(|| format!("peer_tls.ca {}: invalid CA bundle", path.display()))?;
        Self::new(anchors, Some(hash))
            .with_context(|| format!("peer_tls.ca {}: invalid trust anchor", path.display()))
    }

    fn new(anchors: Vec<CertificateDer<'static>>, hash: Option<String>) -> Result<Arc<Self>> {
        let mut roots = RootCertStore::empty();
        for root in &anchors {
            roots.add(root.clone())?;
        }
        let roots = Arc::new(roots);
        let provider = provider();
        let clients =
            WebPkiClientVerifier::builder_with_provider(roots.clone(), provider.clone()).build()?;
        let servers =
            WebPkiServerVerifier::builder_with_provider(roots.clone(), provider.clone()).build()?;
        Ok(Arc::new(Self {
            anchors,
            hash,
            roots,
            clients,
            servers,
        }))
    }
}

impl Identity {
    fn load(
        part: &str,
        key_path: &Path,
        cert_path: &Path,
        chain: Vec<CertificateDer<'static>>,
        hash: String,
        warnings: &mut Vec<String>,
    ) -> Result<Arc<Self>> {
        let cert = cert_path.display();
        let key = key_path.display();
        let expiry = expiry(&chain[0]);
        match expiry {
            None => warnings.push(format!("{part}.cert {cert}: cannot read expiry")),
            Some(at) if near_expiry(at) => warnings.push(format!(
                "{part}.cert {cert} expires within 14 days (Unix time {at})"
            )),
            _ => {}
        }
        let private = PrivateKeyDer::from_pem_file(key_path)
            .map_err(|_| anyhow!("{part}.key {key}: cannot read a PEM private key"))?;
        if std::fs::metadata(key_path)
            .with_context(|| format!("{part}.key {key}: cannot check permissions"))?
            .permissions()
            .mode()
            & 0o077
            != 0
        {
            warnings.push(format!("{part}.key {key}: use mode 0600"));
        }

        Ok(Arc::new(Self {
            chain,
            key: private,
            hash,
            expiry,
        }))
    }
}

pub(crate) struct ClientTls {
    pub acceptor: TlsAcceptor,
    trust: Option<Arc<Trust>>,
    identity: Arc<Identity>,
}

impl ClientTls {
    fn trust(files: &config::ClientTls) -> Result<Option<Arc<Trust>>> {
        files
            .client_ca
            .as_ref()
            .map(|path| {
                let (anchors, hash) = certificates(path)?;
                Trust::new(anchors, Some(hash))
            })
            .transpose()
            .context("client_tls.client_ca: invalid CA bundle")
    }

    fn identity(files: &config::ClientTls, warnings: &mut Vec<String>) -> Result<Arc<Identity>> {
        let (chain, hash) =
            certificates(&files.cert).context("client_tls.cert: invalid certificate chain")?;
        // Only clients know their roots and the service name. With no anchors webpki
        // checks the leaf's validity, constraints and EKU before looking for its issuer.
        for pair in chain.windows(2) {
            let child = webpki::EndEntityCert::try_from(&pair[0])?;
            let parent = webpki::EndEntityCert::try_from(&pair[1])?;
            if child.issuer() != parent.subject() {
                warnings.push(
                    "client_tls.cert: issuer does not match the next subject in the chain".into(),
                );
                break;
            }
        }
        let leaf = webpki::EndEntityCert::try_from(&chain[0])?;
        match leaf.verify_for_usage(
            &[],
            &[],
            &[],
            UnixTime::now(),
            webpki::KeyUsage::server_auth(),
            None,
            None,
        ) {
            Err(webpki::Error::UnknownIssuer) => {}
            // A local self-issued certificate can also be a CA. webpki checked
            // its dates but stopped before checking its extended key usage.
            Err(webpki::Error::CaUsedAsEndEntity) if leaf.issuer() == leaf.subject() => {
                use x509_cert::der::oid::db::rfc5280::ID_KP_SERVER_AUTH;
                let cert = Certificate::from_der(&chain[0])
                    .ok()
                    .context("client_tls.cert: invalid leaf")?;
                if let Some((_, usage)) = cert
                    .tbs_certificate
                    .get::<ExtendedKeyUsage>()
                    .ok()
                    .context("client_tls.cert: invalid extended key usage")?
                {
                    ensure!(
                        usage.0.contains(&ID_KP_SERVER_AUTH),
                        "client_tls.cert: need serverAuth"
                    );
                }
            }
            Err(error) => {
                return Err(error).context("client_tls.cert: need serverAuth and valid dates");
            }
            Ok(_) => unreachable!("no trust anchors"),
        }
        Identity::load("client_tls", &files.key, &files.cert, chain, hash, warnings)
    }

    fn build(trust: Option<Arc<Trust>>, identity: Arc<Identity>) -> Result<Self> {
        let builder = ServerConfig::builder_with_provider(provider())
            .with_protocol_versions(&[&TLS13, &rustls::version::TLS12])?;
        let builder = match &trust {
            Some(ca) => builder.with_client_cert_verifier(ca.clients.clone()),
            None => builder.with_no_client_auth(),
        };
        let mut server = builder
            .with_single_cert(identity.chain.clone(), identity.key.clone_key())
            .map_err(|_| {
                anyhow!("client_tls.key: need a supported key matching client_tls.cert")
            })?;
        server.session_storage = Arc::new(NoServerSessionStorage {});
        server.send_tls13_tickets = 0;
        Ok(Self {
            acceptor: Arc::new(server).into(),
            trust,
            identity,
        })
    }

    pub fn load(files: &config::ClientTls, warnings: &mut Vec<String>) -> Result<Self> {
        Self::build(Self::trust(files)?, Self::identity(files, warnings)?)
    }
}

impl PeerTls {
    pub fn load(
        files: &config::PeerTls,
        cluster: &str,
        id: NodeId,
        warnings: &mut Vec<String>,
    ) -> Result<Arc<Self>> {
        Self::read(files, cluster, id, Trust::read(&files.ca)?, warnings)
    }

    fn read(
        files: &config::PeerTls,
        cluster: &str,
        id: NodeId,
        trust: Arc<Trust>,
        warnings: &mut Vec<String>,
    ) -> Result<Arc<Self>> {
        let ca = files.ca.display();
        let cert = files.cert.display();
        let key = files.key.display();
        let (chain, hash) = certificates(&files.cert)
            .with_context(|| format!("peer_tls.cert {cert}: invalid certificate chain"))?;
        let now = UnixTime::now();
        let subject = name(cluster, id);
        let check = |role: &str| {
            format!(
                "peer_tls.cert {cert} against peer_tls.ca {ca}: expected {role} for {} with valid dates and usage",
                subject.to_str()
            )
        };
        trust
            .servers
            .verify_server_cert(&chain[0], &chain[1..], &subject, &[], now)
            .with_context(|| check("serverAuth"))?;
        trust
            .clients
            .verify_client_cert(&chain[0], &chain[1..], now)
            .with_context(|| check("clientAuth"))?;
        let identity = Identity::load("peer_tls", &files.key, &files.cert, chain, hash, warnings)?;
        Self::build(cluster, trust, identity).map_err(|_| {
            anyhow!("peer_tls.key {key}: need a supported key matching peer_tls.cert {cert}")
        })
    }

    fn build(cluster: &str, trust: Arc<Trust>, identity: Arc<Identity>) -> Result<Arc<Self>> {
        let provider = provider();
        let mut server = ServerConfig::builder_with_provider(provider.clone())
            .with_protocol_versions(&[&TLS13])?
            .with_client_cert_verifier(trust.clients.clone())
            .with_single_cert(identity.chain.clone(), identity.key.clone_key())?;
        server.session_storage = Arc::new(NoServerSessionStorage {});
        server.send_tls13_tickets = 0;
        let mut client = ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&TLS13])?
            .with_root_certificates(trust.roots.clone())
            .with_client_auth_cert(identity.chain.clone(), identity.key.clone_key())?;
        client.resumption = Resumption::disabled();
        let mut seed = client.clone();
        seed.dangerous()
            .set_certificate_verifier(Arc::new(SeedVerifier {
                cluster: cluster.into(),
                servers: trust.servers.clone(),
            }));
        Ok(Arc::new(Self {
            cluster: cluster.into(),
            acceptor: Arc::new(server).into(),
            connector: Arc::new(client).into(),
            seed_connector: Arc::new(seed).into(),
            trust,
            identity,
        }))
    }

    pub(crate) fn expiry(&self) -> Option<u64> {
        self.identity.expiry
    }

    pub fn name(&self, id: NodeId) -> ServerName<'static> {
        name(&self.cluster, id)
    }

    async fn connect(
        &self,
        plain: Box<dyn Duplex>,
        connector: &TlsConnector,
        id: NodeId,
    ) -> Result<(Box<dyn Duplex>, Vec<CertificateDer<'static>>), HandshakeError> {
        let stream = connector
            .connect(self.name(id), plain)
            .await
            .map_err(|e| HandshakeError::Tls(format!("local TLS, check remote peer_tls: {e}")))?;
        let chain = stream.get_ref().1.peer_certificates().unwrap_or_default();
        self.verify(chain, id, true)
            .map_err(|e| HandshakeError::Tls(format!("server certificate of node-{id}: {e}")))?;
        let chain = chain.to_vec();
        Ok((Box::new(stream), chain))
    }

    pub(crate) async fn open_seed(
        &self,
        tcp: TcpStream,
    ) -> Result<(Box<dyn Duplex>, Vec<CertificateDer<'static>>), HandshakeError> {
        tcp.set_nodelay(true)?;
        self.connect(plain(tcp, Instant::now()).0, &self.seed_connector, NO_NODE)
            .await
    }

    // rustls checked the other role in the handshake. on accept only the hello gives us the id.
    pub fn verify(&self, chain: &[CertificateDer<'_>], id: NodeId, dialed: bool) -> Result<()> {
        let (leaf, rest) = chain.split_first().context("missing peer certificate")?;
        let now = UnixTime::now();
        if dialed {
            self.trust.clients.verify_client_cert(leaf, rest, now)?;
        } else {
            self.trust
                .servers
                .verify_server_cert(leaf, rest, &self.name(id), &[], now)?;
        }
        Ok(())
    }
}

// expiry of the active leaf for renewal and monitoring. rustls checks every replacement.
fn expiry(cert: &[u8]) -> Option<u64> {
    let validity = Certificate::from_der(cert).ok()?.tbs_certificate.validity;
    Some(validity.not_after.to_unix_duration().as_secs())
}

fn near_expiry(end: u64) -> bool {
    end < UnixTime::now().as_secs() + 14 * 86400
}
