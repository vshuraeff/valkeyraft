use std::{
    fs, io,
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};

use tokio::net::TcpStream;
use tokio_rustls::{
    TlsConnector,
    client::TlsStream,
    rustls::{
        ClientConfig, RootCertStore, SupportedProtocolVersion,
        pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
        version,
    },
};

use super::{
    Cluster, ClusterOpts, Mode, NODES, Turn, g5_check, g5_delays, latency,
    pubsub::{F, Raw, query, subscribe},
    sleep, start,
    subscribers::own_message_rows_on,
    timeout, valkey_cli, valkey_cli_command_on,
};
use valkeyraft_check::cluster::{ClientTls, Secret, make_trial_certs};

fn connector(
    keys: &Path,
    identity: Option<&Path>,
    version: &'static SupportedProtocolVersion,
) -> TlsConnector {
    let mut roots = RootCertStore::empty();
    roots
        .add(CertificateDer::from_pem_file(keys.join("ca.pem")).unwrap())
        .unwrap();
    #[expect(deprecated, reason = "use the same ring provider as the server")]
    let provider = tokio_rustls::rustls::crypto::ring::default_provider();
    let cfg = ClientConfig::builder_with_provider(Arc::new(provider))
        .with_protocol_versions(&[version])
        .unwrap()
        .with_root_certificates(roots);
    let cfg = match identity {
        Some(dir) => cfg
            .with_client_auth_cert(
                vec![CertificateDer::from_pem_file(dir.join("node-1.pem")).unwrap()],
                PrivateKeyDer::from_pem_file(dir.join("node-1.key")).unwrap(),
            )
            .unwrap(),
        None => cfg.with_no_client_auth(),
    };
    TlsConnector::from(Arc::new(cfg))
}

async fn connect(
    cluster: &Cluster,
    node: usize,
    tls: &TlsConnector,
) -> io::Result<TlsStream<TcpStream>> {
    let port = cluster.lane().client_tls_port(node);
    let tcp = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let name = format!("node-{node}.stand.valkeyraft.internal")
        .try_into()
        .unwrap();
    timeout(Duration::from_secs(8), tls.connect(name, tcp))
        .await
        .expect("TLS handshake deadline")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker, openssl and the node binary"]
async fn client_tls_matches_plain_subscribers_and_cli() {
    let cluster = start(ClusterOpts {
        client_tls: Some(ClientTls::ServerAuth),
        ..Default::default()
    })
    .await;
    let keys = cluster.dir().join("certs");
    let mut idle = TcpStream::connect(("127.0.0.1", cluster.lane().client_tls_port(0)))
        .await
        .unwrap();
    let tls = connector(&keys, None, &version::TLS13);
    timeout(Duration::from_secs(4), async {
        let mut client = Raw::over(connect(&cluster, 0, &tls).await.unwrap(), false).await;
        assert_eq!(client.call(&["PING"]).await.text(), "PONG");
        assert_eq!(
            Raw::connect(&cluster, 0, false)
                .await
                .call(&["PING"])
                .await
                .text(),
            "PONG"
        );
    })
    .await
    .expect("both listeners admit clients during a silent handshake");
    let out = valkey_cli_command_on(&cluster, 0, Some(&keys.join("ca.pem")))
        .arg("PING")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&out.stdout).trim(),
        valkey_cli(&cluster, 0, &["PING"])
    );
    let (_, metrics) = cluster.admin(0, "/metrics").await.unwrap();
    assert!(
        metrics.contains("valkeyraft_tls_certificate_expiry_timestamp_seconds{use=\"client\"} ")
    );
    for (resp3, version) in [(false, &version::TLS12), (true, &version::TLS13)] {
        let plain = own_message_rows_on(
            Raw::connect(&cluster, 0, resp3).await,
            Raw::connect(&cluster, 0, false).await,
            resp3,
            Some("quorum"),
        )
        .await;
        let tls = connector(&keys, None, version);
        let encrypted = own_message_rows_on(
            Raw::over(connect(&cluster, 0, &tls).await.unwrap(), resp3).await,
            Raw::over(connect(&cluster, 0, &tls).await.unwrap(), false).await,
            resp3,
            Some("quorum"),
        )
        .await;
        assert_eq!(plain, encrypted, "{version:?}");
    }
    use tokio::io::AsyncReadExt;
    assert_eq!(
        timeout(Duration::from_secs(7), idle.read(&mut [0]))
            .await
            .unwrap()
            .unwrap(),
        0
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker, openssl and the node binary"]
async fn client_tls_closes_a_stalled_subscriber() {
    use tokio::io::AsyncReadExt;
    const STALL_MS: u64 = 1500;
    // the kernel of linux takes up to 4 MiB for a client that does not read, and a node that got rid of all it has
    // does not wait for the client. so this is more, and less than the 32 MiB that end a subscriber by size
    const MESSAGES: usize = 8;
    let cluster = start(ClusterOpts {
        debug_faults: true,
        client_tls: Some(ClientTls::ServerAuth),
        client_write_stall_ms: Some(STALL_MS),
        ..Default::default()
    })
    .await;
    let tls = connector(&cluster.dir().join("certs"), None, &version::TLS13);
    let stream = connect(&cluster, 0, &tls).await.unwrap();
    rustix::net::sockopt::set_socket_recv_buffer_size(stream.get_ref().0, 16 * 1024).unwrap();
    let mut stalled = Raw::over(stream, true).await;
    subscribe(&mut stalled, true, "SUBSCRIBE", "stalled", 1).await;
    let mut healthy = Raw::over(connect(&cluster, 0, &tls).await.unwrap(), true).await;
    subscribe(&mut healthy, true, "SUBSCRIBE", "healthy", 1).await;
    let mut writer = cluster.client(0);
    let publishing = Instant::now();
    let message = "x".repeat(3 * 1024 * 1024);
    for sent in 0..MESSAGES {
        let receivers = query(&mut writer, &["PUBLISH", "stalled", &message]).await;
        // on a slow disk it can be gone before the last one, but never before its time
        let gone = sent > 0 && publishing.elapsed() >= Duration::from_millis(STALL_MS);
        assert!(gone || receivers == redis::Value::Int(1), "message {sent}");
    }
    timeout(Duration::from_secs(12), async {
        let mut cmd = redis::cmd("PUBSUB");
        cmd.arg("NUMSUB").arg("stalled");
        loop {
            let (_, n): (String, usize) = writer.query_as(&cmd).await.unwrap();
            if n == 0 {
                break;
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the pin was released without reading");
    assert!(publishing.elapsed() >= Duration::from_millis(STALL_MS));
    // the kernel of linux still sends what it took from the node, megabytes through the small buffer of this
    // client. so the time counts from the last byte
    let mut rest = vec![0; 64 * 1024];
    let end = loop {
        let read = timeout(Duration::from_secs(10), stalled.stream.read(&mut rest));
        match read.await.expect("the client socket closed") {
            Ok(1..) => {}
            end => break end,
        }
    };
    if let Err(err) = end {
        assert!(
            matches!(
                err.kind(),
                io::ErrorKind::ConnectionReset | io::ErrorKind::UnexpectedEof
            ),
            "{err}"
        );
    }
    query(&mut writer, &["PUBLISH", "healthy", "ready"]).await;
    assert_eq!(healthy.messages(1).await[0].2, "ready");
}

impl latency::Connection for Raw {
    async fn send(&mut self, cmd: &redis::Cmd) -> anyhow::Result<()> {
        self.send_packed(&cmd.get_packed_command()).await;
        match self.frame().await {
            F::Simple(s) if s == "OK" => Ok(()),
            F::Int(_) => Ok(()),
            reply => anyhow::bail!("unexpected G5 reply {reply:?}"),
        }
    }
}

async fn ca_status(cluster: &Cluster, digest: &str, since: bool) {
    let ca = format!("\"client_ca_sha256\":\"{digest}\"");
    let started = Instant::now();
    loop {
        let (status, body) = cluster.admin(0, "/status").await.unwrap();
        if status == 200
            && body.contains(&ca)
            && body.contains(&format!("\"ca_since_start\":{since}"))
        {
            return;
        }
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "expected {ca}, since={since}: {body}"
        );
        sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker, openssl and the node binary"]
async fn client_tls_removes_a_client_ca_for_new_connections() {
    const PASSWORD: &str = "fixture-client-tls";
    let mut cluster = start(ClusterOpts {
        client_tls: Some(ClientTls::Mutual),
        fast_tls_reload: true,
        debug_faults: true,
        password: Some(Secret(PASSWORD.into())),
        ..Default::default()
    })
    .await;
    let b = cluster.dir().join("certs");
    let a = cluster.dir().join("old");
    make_trial_certs("old", &a).unwrap();
    let ab = b.join("ab.pem");
    let active = b.join("node-0.client-ca");
    let ca_b = b.join("ca.pem");
    fs::write(
        &ab,
        [
            fs::read(a.join("ca.pem")).unwrap(),
            fs::read(&ca_b).unwrap(),
        ]
        .concat(),
    )
    .unwrap();
    let set_ca = |ca: &Path| {
        let stage = b.join("stage.pem");
        fs::copy(ca, &stage).unwrap();
        fs::rename(stage, &active).unwrap();
    };
    let b_digest = super::drain::hash(&ca_b);
    ca_status(&cluster, &b_digest, true).await;
    let good = connector(&b, Some(&b), &version::TLS12);
    let old = connector(&b, Some(&a), &version::TLS12);
    assert!(
        connect(&cluster, 0, &old).await.is_err(),
        "trusted A at start"
    );
    set_ca(&ab);
    ca_status(&cluster, &super::drain::hash(&ab), false).await;
    let mut client = Raw::over(connect(&cluster, 0, &old).await.unwrap(), false).await;
    assert!(client.call(&["PING"]).await.text().starts_with("NOAUTH"));
    assert_eq!(client.call(&["AUTH", PASSWORD]).await.text(), "OK");
    set_ca(&ca_b);
    ca_status(&cluster, &b_digest, false).await;
    assert_eq!(client.call(&["PING"]).await.text(), "PONG");
    assert!(
        connect(&cluster, 0, &old).await.is_err(),
        "trusted removed A"
    );
    cluster.restart(0).await.unwrap();
    ca_status(&cluster, &b_digest, true).await;
    assert_eq!(client.next().await, None);
    assert!(
        connect(&cluster, 0, &old).await.is_err(),
        "trusted A after restart"
    );
    let mut fresh = Raw::over(connect(&cluster, 0, &good).await.unwrap(), false).await;
    assert_eq!(fresh.call(&["AUTH", PASSWORD]).await.text(), "OK");
    assert_eq!(fresh.call(&["PING"]).await.text(), "PONG");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker, openssl and the node binary"]
async fn client_tls_requires_client_certificates() {
    use tokio::io::AsyncReadExt;

    let cluster = start(ClusterOpts {
        client_tls: Some(ClientTls::Mutual),
        ..Default::default()
    })
    .await;
    let keys = cluster.dir().join("certs");
    for version in [&version::TLS12, &version::TLS13] {
        let absent = connector(&keys, None, version);
        if let Ok(mut stream) = connect(&cluster, 0, &absent).await {
            // tls 1.3 can complete the client handshake before the server checks its certificate.
            let end = timeout(Duration::from_secs(4), stream.read(&mut [0]))
                .await
                .expect("a connection without a client certificate stayed open");
            assert!(matches!(end, Ok(0) | Err(_)), "{version:?}: {end:?}");
        }
        let good = connector(&keys, Some(&keys), version);
        let mut client = Raw::over(connect(&cluster, 0, &good).await.unwrap(), false).await;
        assert_eq!(client.call(&["PING"]).await.text(), "PONG");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker, openssl and the node binary"]
async fn client_tls_reloads_the_pair_and_ca_independently() {
    const WAIT: Duration = Duration::from_secs(10);
    let cluster = start(ClusterOpts {
        client_tls: Some(ClientTls::Mutual),
        debug_faults: true,
        fast_tls_reload: true,
        log_filter: Some("info".into()),
        ..Default::default()
    })
    .await;
    let keys = cluster.dir().join("certs");
    let new = cluster.dir().join("replacement");
    make_trial_certs("stand", &new).unwrap();
    let active = keys.join("node-0.client-ca");
    let new_ca = new.join("ca.pem");
    let new_cert = new.join("node-0.pem");
    let old_leaf = CertificateDer::from_pem_file(keys.join("node-0.pem")).unwrap();
    let new_leaf = CertificateDer::from_pem_file(&new_cert).unwrap();
    let replace = |from: &Path, to: &Path| {
        let stage = to.with_extension("stage");
        fs::copy(from, &stage).unwrap();
        fs::rename(stage, to).unwrap();
    };

    // a valid new ca takes effect beside a mismatched key and certificate.
    replace(&new_cert, &keys.join("node-0.pem"));
    replace(&new_ca, &active);
    let hash = super::drain::hash(&new_ca);
    ca_status(&cluster, &hash, false).await;
    let old_server = connector(&keys, Some(&new), &version::TLS13);
    let stream = connect(&cluster, 0, &old_server).await.unwrap();
    assert_eq!(stream.get_ref().1.peer_certificates().unwrap()[0], old_leaf);
    let mut held = Raw::over(stream, false).await;
    assert_eq!(held.call(&["PING"]).await.text(), "PONG");

    // the corrected pair is installed with an empty ca file on disk.
    let invalid = new.join("invalid.pem");
    let before = cluster.log_len(0);
    fs::write(&invalid, []).unwrap();
    replace(&invalid, &active);
    cluster
        .wait_log_since(0, before, "expected at least one certificate", WAIT)
        .await
        .unwrap();
    replace(&new.join("node-0.key"), &keys.join("node-0.key"));
    let new_server = connector(&new, Some(&new), &version::TLS13);
    let stream = timeout(WAIT, async {
        loop {
            if let Ok(stream) = connect(&cluster, 0, &new_server).await {
                break stream;
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("valid listener pair must reload with an invalid CA");
    assert_eq!(stream.get_ref().1.peer_certificates().unwrap()[0], new_leaf);
    let mut fresh = Raw::over(stream, false).await;
    assert_eq!(fresh.call(&["PING"]).await.text(), "PONG");
    assert_eq!(held.call(&["PING"]).await.text(), "PONG");
    ca_status(&cluster, &hash, false).await;

    // accepting only the complete prefix would bring back the old ca.
    let mut cut = fs::read(keys.join("ca.pem")).unwrap();
    cut.extend_from_slice(b"-----BEGIN CERTIFICATE-----\n");
    let before = cluster.log_len(0);
    fs::write(&invalid, cut).unwrap();
    replace(&invalid, &active);
    cluster
        .wait_log_since(0, before, "incomplete PEM certificate", WAIT)
        .await
        .unwrap();
    ca_status(&cluster, &hash, false).await;
    let stream = connect(&cluster, 0, &new_server).await.unwrap();
    let mut client = Raw::over(stream, false).await;
    assert_eq!(client.call(&["PING"]).await.text(), "PONG");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker, openssl and the node binary"]
async fn client_tls_quit_sends_close_notify() {
    use tokio::io::AsyncReadExt;

    let cluster = start(ClusterOpts {
        client_tls: Some(ClientTls::ServerAuth),
        ..Default::default()
    })
    .await;
    let tls = connector(&cluster.dir().join("certs"), None, &version::TLS13);
    let mut client = Raw::over(connect(&cluster, 0, &tls).await.unwrap(), false).await;
    assert_eq!(client.call(&["QUIT"]).await.text(), "OK");
    assert_eq!(
        timeout(Duration::from_secs(4), client.stream.read(&mut [0]))
            .await
            .expect("QUIT left the TLS connection open")
            .expect("QUIT closed the socket without close_notify"),
        0
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker, openssl and the node binary"]
async fn g5_latency_client_tls() {
    let cluster = start(ClusterOpts {
        client_tls: Some(ClientTls::ServerAuth),
        debug_faults: true,
        turn: Turn::Alone,
        ..Default::default()
    })
    .await;
    let rtt = g5_delays(&cluster).await;
    let tls = connector(&cluster.dir().join("certs"), None, &version::TLS13);
    for encrypted in [false, true] {
        let mut report = latency::Report {
            rtt: Some(rtt),
            rows: Vec::new(),
        };
        for mode in Mode::ALL {
            let mut tasks = Vec::new();
            for node in 0..NODES {
                let mut raw = if encrypted {
                    Raw::over(connect(&cluster, node, &tls).await.unwrap(), false).await
                } else {
                    Raw::connect(&cluster, node, false).await
                };
                assert_eq!(
                    raw.call(&["RING", "MODE", mode.as_str()]).await.text(),
                    "OK"
                );
                tasks.push(tokio::spawn(latency::sample_node(node, mode, 100, raw)));
            }
            for task in tasks {
                report.rows.extend(task.await.unwrap().unwrap());
            }
        }
        println!("g5 client_tls={encrypted}\n{report}");
        g5_check(&report, rtt);
    }
}
