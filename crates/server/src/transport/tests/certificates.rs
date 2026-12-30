use super::*;
use crate::config::PeerTls;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
use std::process::Command;
use tempfile::TempDir;
use tokio_rustls::TlsConnector;

pub(crate) fn trial() -> TempDir {
    let dir = tempfile::tempdir().unwrap();
    let made = Command::new("bash")
        .args(["../../deploy/make-certs.sh", "transport-test", "3"])
        .arg(dir.path().join("keys"))
        .output()
        .unwrap();
    assert!(
        made.status.success(),
        "{}",
        String::from_utf8_lossy(&made.stderr)
    );
    dir
}

fn files(dir: &TempDir, node: &str) -> PeerTls {
    let path = dir.path().join("keys");
    PeerTls {
        cert: path.join(format!("{node}.pem")),
        key: path.join(format!("{node}.key")),
        ca: path.join("ca.pem"),
    }
}

pub(crate) fn load(dir: &TempDir, id: NodeId) -> Arc<tls::PeerTls> {
    let files = files(dir, &format!("node-{id}"));
    let mut warnings = vec![];
    let tls = tls::PeerTls::load(&files, "transport-test", id, &mut warnings).unwrap();
    assert!(tls.expiry().is_some() && warnings.is_empty());
    tls
}

// use the same trial CA and key so only the name, lifetime or usage changes
fn issue(dir: &TempDir, name: &str, days: &str, usage: &str) -> PeerTls {
    let run = |args: &[&str]| {
        let made = Command::new("openssl")
            .current_dir(dir.path().join("keys"))
            .args(args)
            .output()
            .unwrap();
        assert!(
            made.status.success(),
            "{}",
            String::from_utf8_lossy(&made.stderr)
        );
    };
    run(&[
        "req",
        "-new",
        "-key",
        "node-0.key",
        "-subj",
        "/CN=test",
        "-addext",
        &format!("subjectAltName=DNS:{name}.valkeyraft.internal"),
        "-addext",
        &format!("extendedKeyUsage={usage}"),
        "-out",
        "request.pem",
    ]);
    let path = dir.path().join("keys");
    std::fs::write(path.join("index"), "").unwrap();
    if !path.join("serial").exists() {
        std::fs::write(path.join("serial"), "10\n").unwrap();
    }
    std::fs::write(
        path.join("ca.conf"),
        "[ca]\ndefault_ca=trial\n[trial]\ndatabase=index\nserial=serial\nnew_certs_dir=.\n\
         certificate=ca.pem\nprivate_key=ca.key\ncopy_extensions=copy\n\
         default_md=sha256\npolicy=names\n[names]\ncommonName=supplied\n",
    )
    .unwrap();
    let mut args = vec![
        "ca",
        "-config",
        "ca.conf",
        "-batch",
        "-notext",
        "-in",
        "request.pem",
        "-out",
        "extra.pem",
    ];
    if days == "expired" {
        args.extend([
            "-startdate",
            "20000101000000Z",
            "-enddate",
            "20000102000000Z",
        ]);
    } else {
        args.extend(["-days", days]);
    }
    run(&args);
    PeerTls {
        cert: files(dir, "extra").cert,
        ..files(dir, "node-0")
    }
}

/// beside the three of `trial`
pub(crate) fn fourth(dir: &TempDir) -> Arc<tls::PeerTls> {
    let files = issue(dir, "node-3.transport-test", "30", "serverAuth,clientAuth");
    tls::PeerTls::load(&files, "transport-test", 3, &mut vec![]).unwrap()
}

#[test]
fn the_listener_needs_a_server_certificate_but_no_cluster_name_or_client_issuer() {
    let dir = trial();
    let other = trial();
    let mut files = crate::config::ClientTls {
        addr: "127.0.0.1:1".into(),
        cert: files(&dir, "node-0").cert,
        key: files(&dir, "node-0").key,
        client_ca: Some(files(&other, "node-0").ca),
    };
    let load = |f: &crate::config::ClientTls| tls::ClientTls::load(f, &mut Vec::new());
    let listener = load(&files).unwrap();
    let config = listener.acceptor.config();
    assert_eq!(config.send_tls13_tickets, 0);
    assert!(!config.ticketer.enabled() && !config.session_storage.can_cache());
    for (days, usage, ok) in [
        ("expired", "serverAuth", false),
        ("40", "clientAuth", false),
        ("40", "serverAuth", true),
    ] {
        files.cert = issue(&dir, &format!("{days}-{usage}"), days, usage).cert;
        assert_eq!(load(&files).is_ok(), ok);
    }
    files.key = dir.path().join("keys/unreadable.key");
    assert!(load(&files).is_err());
    files.key = dir.path().join("keys/node-1.key");
    assert!(load(&files).is_err());
}

#[test]
fn a_self_issued_listener_still_checks_usage() {
    let dir = trial();
    let files = crate::config::ClientTls {
        addr: "127.0.0.1:1".into(),
        cert: dir.path().join("listener.pem"),
        key: dir.path().join("keys/node-0.key"),
        client_ca: None,
    };
    for (ca, usage, self_issued, ok) in [
        ("FALSE", None, true, true),
        ("TRUE", None, true, true),
        ("TRUE", Some("serverAuth"), true, true),
        ("TRUE", Some("clientAuth"), true, false),
        ("TRUE", Some("serverAuth"), false, false),
    ] {
        let mut cmd = Command::new("openssl");
        cmd.args(["req", "-new", "-x509", "-subj", "/CN=test", "-key"])
            .arg(&files.key)
            .arg("-out")
            .arg(&files.cert)
            .args(["-addext", &format!("basicConstraints=CA:{ca}")]);
        if !self_issued {
            cmd.arg("-CA")
                .arg(dir.path().join("keys/ca.pem"))
                .arg("-CAkey")
                .arg(dir.path().join("keys/ca.key"));
        }
        if let Some(usage) = usage {
            cmd.args(["-addext", &format!("extendedKeyUsage={usage}")]);
        }
        assert!(cmd.output().unwrap().status.success());
        let result = tls::ClientTls::load(&files, &mut Vec::new());
        assert_eq!(result.is_ok(), ok, "{ca} {usage:?} {self_issued}");
    }
}

// an independent client that can present a certificate the node itself would reject at startup
fn client(dir: &TempDir, identity: Option<PeerTls>) -> TlsConnector {
    with_version(dir, identity, &rustls::version::TLS13)
}

fn with_version(
    dir: &TempDir,
    identity: Option<PeerTls>,
    version: &'static rustls::SupportedProtocolVersion,
) -> TlsConnector {
    let mut ca = rustls::RootCertStore::empty();
    ca.add(CertificateDer::from_pem_file(files(dir, "node-0").ca).unwrap())
        .unwrap();
    let config = rustls::ClientConfig::builder_with_provider(tls::provider())
        .with_protocol_versions(&[version])
        .unwrap()
        .with_root_certificates(ca);
    let config = match identity {
        Some(id) => config
            .with_client_auth_cert(
                vec![CertificateDer::from_pem_file(id.cert).unwrap()],
                PrivateKeyDer::from_pem_file(id.key).unwrap(),
            )
            .unwrap(),
        None => config.with_no_client_auth(),
    };
    Arc::new(config).into()
}

#[tokio::test]
async fn a_peer_refuses_tls12_even_with_a_valid_certificate() {
    let dir = trial();
    let server = load(&dir, 0);
    for version in [&rustls::version::TLS12, &rustls::version::TLS13] {
        let client = with_version(&dir, Some(files(&dir, "node-1")), version);
        let (a, b) = tokio::io::duplex(8192);
        let (accepted, connected) =
            tokio::join!(server.acceptor.accept(a), client.connect(server.name(0), b));
        let expected = version.version == rustls::ProtocolVersion::TLSv1_3;
        assert_eq!(accepted.is_ok(), expected);
        assert_eq!(connected.is_ok(), expected);
    }
}

async fn listen(
    tls: Option<Arc<tls::PeerTls>>,
) -> (SocketAddr, PeerTransport, Arc<HandshakeFailures>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let peer = Peer {
        id: 0,
        // the connection comes from a different address
        addr: "127.0.0.2:1".into(),
    };
    let failures = Arc::new(HandshakeFailures::new(std::slice::from_ref(&peer)));
    let transport = PeerTransport::open(
        Some(listener),
        local(1),
        &[peer],
        false,
        LinkSettings {
            tls: tls.map(|t| watch::channel(t).1),
            ..Default::default()
        },
        failures.clone(),
    )
    .unwrap();
    (addr, transport, failures)
}

const VOTES: Why = Why::Votes { had: 0, seen: 4 };

#[tokio::test]
async fn a_seed_check_needs_a_known_peer_and_never_reports_removal() {
    let dir = trial();
    for secure in [false, true] {
        let tls = |id| secure.then(|| load(&dir, id));
        let (addr, mut peer, _) = listen(tls(1)).await;
        let addr = addr.to_string();
        let me = tls(0);
        let (refusals, _told) = Refusals::new(Default::default());
        let mut wrong = fixture::head(0, 0);
        wrong.cluster_name = "other".into();
        for head in [wrong, fixture::head(1, 1), fixture::head(2, 2)] {
            let client = tls(head.from);
            assert!(matches!(
                seeds::discover(&addr, head, client.as_deref(), &refusals).await,
                Err(HandshakeError::Refused("wrong_target", _))
            ));
        }
        let discover = || seeds::discover(&addr, fixture::head(0, 0), me.as_deref(), &refusals);
        assert!(matches!(discover().await, Ok(1)));
        peer.stop_dialing();
        assert!(matches!(
            discover().await,
            Err(HandshakeError::Refused("wrong_target", _))
        ));
        assert!(peer.try_next_event().is_none());
        assert!(peer.take_removed().is_empty());
    }
}

#[tokio::test]
async fn a_seed_accepts_a_matching_wildcard_or_second_name() {
    let dir = trial();
    let me = load(&dir, 0);
    let (refusals, _told) = Refusals::new(Default::default());
    for name in [
        "*.transport-test",
        "node-2.transport-test.valkeyraft.internal,DNS:node-1.transport-test",
    ] {
        let cert = issue(&dir, name, "30", "serverAuth,clientAuth");
        let server = tls::PeerTls::load(&cert, "transport-test", 1, &mut vec![]).unwrap();
        let (addr, _peer, _) = listen(Some(server)).await;
        let found =
            seeds::discover(&addr.to_string(), fixture::head(0, 0), Some(&me), &refusals).await;
        assert!(matches!(found, Ok(1)));
    }
}

#[tokio::test]
async fn a_seed_verifies_both_names_before_the_id_can_be_used() {
    let dir = trial();
    let me = load(&dir, 0);
    let other = trial();
    let (refusals, _told) = Refusals::new(Default::default());
    let wrong_cluster = issue(&dir, "node-1.other", "30", "serverAuth,clientAuth");
    let wrong = tls::PeerTls::load(&wrong_cluster, "other", 1, &mut vec![]).unwrap();
    for server in [load(&dir, 2), load(&other, 1), wrong] {
        let (addr, mut peer, _) = listen(Some(server)).await;
        assert!(matches!(
            seeds::discover(&addr.to_string(), fixture::head(0, 0), Some(&me), &refusals).await,
            Err(HandshakeError::Tls(_))
        ));
        assert!(peer.try_next_event().is_none());
    }

    let server = load(&dir, 1);
    let (addr, mut peer, _) = listen(Some(server.clone())).await;
    for identity in [None, Some(files(&dir, "node-2")), Some(wrong_cluster)] {
        let connector = client(&dir, identity);
        let tcp = TcpStream::connect(addr).await.unwrap();
        if let Ok(mut stream) = connector.connect(server.name(1), tcp).await {
            let Hello::Hello(mut head) = request(hello::CHECK) else {
                unreachable!()
            };
            head.to = NO_NODE;
            // The alert can reach either the write or the read in TLS 1.3.
            drop(hello::write(&mut stream, &Hello::Hello(head)).await);
            assert!(hello::read(&mut stream).await.is_err());
        }
    }
    assert!(peer.try_next_event().is_none());
}

fn request(channel: &str) -> Hello {
    let mut head = fixture::head(0, 1);
    head.channel = channel.into();
    if channel != hello::LINK {
        head.link = None;
    }
    Hello::Hello(head)
}

#[tokio::test]
async fn a_check_has_no_link_stamp_and_cannot_report_a_rollback() {
    let dir = trial();
    let client = load(&dir, 0);
    let server = load(&dir, 1);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let peer = Peer {
        id: 1,
        addr: listener.local_addr().unwrap().to_string(),
    };
    for refuse in [false, true] {
        let check = check_certificate(
            peer.clone(),
            None,
            fixture::head(0, 1),
            client.clone(),
            client.clone(),
        );
        let answer = async {
            let (tcp, _) = listener.accept().await.unwrap();
            let (mut stream, _, _) = tls::open(tcp, Some(&server), None).await.ok().unwrap();
            assert_eq!(
                hello::read(&mut stream).await.unwrap(),
                request(hello::CHECK)
            );
            let mut head = fixture::head(1, 0);
            head.channel = hello::CHECK.into();
            head.link = None;
            if refuse {
                refuse_link(&mut stream, LinkRefusal::RolledBack(VOTES)).await;
            } else {
                send_welcome(&mut stream, head, &fixture::head(0, 1))
                    .await
                    .unwrap();
            }
        };
        let (result, ()) = timeout(WAIT, async { tokio::join!(check, answer) })
            .await
            .unwrap();
        if refuse {
            assert!(result.unwrap_err().starts_with("rolled_back:"));
        } else {
            assert_eq!(result, Ok(true));
        }
    }
}

#[tokio::test]
async fn a_verified_peer_can_report_a_rollback_from_another_address() {
    let dir = trial();
    timeout(WAIT, async {
        let (addr, mut transport, _) = listen(Some(load(&dir, 1))).await;
        let tcp = TcpStream::connect(addr).await.unwrap();
        let (mut stream, _, _) = tls::open(tcp, Some(&load(&dir, 0)), Some(1))
            .await
            .ok()
            .unwrap();
        hello::write(&mut stream, &request(hello::LINK))
            .await
            .unwrap();
        let Hello::Welcome { head, .. } = hello::read(&mut stream).await.unwrap() else {
            panic!("expected welcome");
        };
        let had = head.link.unwrap().votes;
        assert_eq!(had, 0);
        let told = LinkRefusal::RolledBack(VOTES);
        hello::write(&mut stream, &Hello::refused(&told))
            .await
            .unwrap();
        assert!(matches!(
            transport.next_event().await,
            Some(PeerEvent::Refused { peer: 0, refusal }) if refusal == told
        ));
    })
    .await
    .unwrap();
}

#[test]
fn a_late_alert_is_a_tls_error_and_the_log_bounds_escaped_text() {
    let alert = rustls::Error::AlertReceived(rustls::AlertDescription::CertificateExpired);
    let error = io::Error::new(io::ErrorKind::InvalidData, alert);
    assert!(matches!(
        HandshakeError::from(error),
        HandshakeError::Tls(_)
    ));
    let (logs, _capture) = capture_log();
    HandshakeError::Tls("\n".repeat(300)).log(&HandshakeFailures::default(), None, false);
    let line: serde_json::Value = serde_json::from_reader(logs.reopen().unwrap()).unwrap();
    assert_eq!(line["fields"]["detail"], "\\n".repeat(100));
}

#[tokio::test]
async fn only_the_certificate_of_the_claimed_node_opens_any_channel() {
    let dir = trial();
    let server = load(&dir, 1);
    let (addr, mut transport, failures) = listen(Some(server.clone())).await;
    let refused = async |identity, channel: &str| {
        let connector = client(&dir, identity);
        let before = failures.tls.get();
        let tcp = TcpStream::connect(addr).await.unwrap();
        // in TLS 1.3 the server can refuse the client after connect returns
        if let Ok(mut stream) = connector.connect(server.name(1), tcp).await {
            drop(hello::write(&mut stream, &request(channel)).await);
            assert!(hello::read(&mut stream).await.is_err());
        }
        while failures.tls.get() == before {
            tokio::task::yield_now().await;
        }
        assert_eq!(failures.tls.get(), before + 1);
    };
    timeout(WAIT, async {
        let both = "serverAuth,clientAuth";
        let name = "node-0.transport-test";
        let wrong = issue(&dir, "node-2.transport-test", "30", both);
        for channel in [hello::LINK, hello::CHECK, "transfer"] {
            refused(Some(wrong.clone()), channel).await;
        }
        refused(None, hello::LINK).await;
        for (subject, days, usage) in [
            ("node-0.other", "30", both),
            (name, "expired", both),
            (name, "30", "clientAuth"),
            (name, "30", "serverAuth"),
        ] {
            let id = issue(&dir, subject, days, usage);
            assert!(tls::PeerTls::load(&id, "transport-test", 0, &mut vec![]).is_err());
            refused(Some(id), hello::LINK).await;
        }
        let valid = client(&dir, Some(issue(&dir, name, "30", both)));
        for channel in [hello::LINK, hello::CHECK, "transfer"] {
            let tcp = TcpStream::connect(addr).await.unwrap();
            let mut stream = valid.connect(server.name(1), tcp).await.unwrap();
            hello::write(&mut stream, &request(channel)).await.unwrap();
            let reply = hello::read(&mut stream).await.unwrap();
            assert!(matches!(reply, Hello::Welcome { .. }));
        }
        let short = issue(&dir, name, "1", both);
        let mut warnings = vec![];
        let local = tls::PeerTls::load(&short, "transport-test", 0, &mut warnings).unwrap();
        assert!(warnings.iter().any(|w| w.contains("14 days")));
        let tcp = TcpStream::connect(addr).await.unwrap();
        assert!(matches!(
            tls::open(tcp, Some(&local), Some(2)).await,
            Err(HandshakeError::Tls(_))
        ));
        let tcp = TcpStream::connect(addr).await.unwrap();
        let (mut stream, _, _) = tls::open(tcp, Some(&local), Some(1)).await.ok().unwrap();
        hello::write(&mut stream, &request(hello::CHECK))
            .await
            .unwrap();
        assert!(matches!(
            hello::read(&mut stream).await.unwrap(),
            Hello::Welcome { .. }
        ));
        let event = transport.try_next_event();
        assert!(matches!(event, Some(PeerEvent::Transfer(transfer)) if transfer.peer == 0));
        assert!(transport.try_next_event().is_none());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn plain_and_tls_never_fall_back_to_each_other() {
    let dir = trial();
    let (logs, _capture) = capture_log();
    timeout(WAIT, async {
        let (addr, mut transport, failures) = listen(Some(load(&dir, 1))).await;
        let mut tcp = TcpStream::connect(addr).await.unwrap();
        hello::write(&mut tcp, &request(hello::LINK)).await.unwrap();
        assert!(hello::read(&mut tcp).await.is_err());
        assert_eq!(failures.tls.get(), 1);
        assert!(transport.try_next_event().is_none());
        let local = load(&dir, 0);
        let tcp = TcpStream::connect(addr).await.unwrap();
        let (mut tls_link, _, _) = tls::open(tcp, Some(&local), Some(1)).await.ok().unwrap();
        hello::write(&mut tls_link, &request(hello::LINK))
            .await
            .unwrap();
        assert!(matches!(
            hello::read(&mut tls_link).await.unwrap(),
            Hello::Welcome { .. }
        ));
        let (addr, mut transport, failures) = listen(None).await;
        let tcp = TcpStream::connect(addr).await.unwrap();
        assert!(matches!(
            tls::open(tcp, Some(&local), Some(1)).await,
            Err(HandshakeError::Tls(_))
        ));
        assert_eq!(failures.tls.get(), 1);
        assert!(transport.try_next_event().is_none());
        let mut plain = TcpStream::connect(addr).await.unwrap();
        hello::write(&mut plain, &request(hello::LINK))
            .await
            .unwrap();
        assert!(matches!(
            hello::read(&mut plain).await.unwrap(),
            Hello::Welcome { .. }
        ));
        let log = std::fs::read_to_string(logs.path()).unwrap();
        assert!(
            log.contains("local TLS, remote plain")
                && log.contains("local plain protocol, remote TLS")
        );
    })
    .await
    .unwrap();
}
