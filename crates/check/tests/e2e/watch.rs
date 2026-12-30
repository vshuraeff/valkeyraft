use redis::Value;

use super::{Cluster, ClusterOpts, Mode, NODES, assert_converged, converge, finals, start};

const COUNTER: &str = "watch:counter";
const HISTORY: &str = "watch:history";
const ROUNDS: usize = 6;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b1_watch_cas_history() {
    let mut cluster = start(ClusterOpts {
        default_mode: Mode::Full,
        ..ClusterOpts::default()
    })
    .await;
    let mut clients = std::array::from_fn::<_, NODES, _>(|node| cluster.client(node));
    let mut empty_clients: Vec<_> = (0..NODES).map(|node| cluster.client(node)).collect();
    assert_eq!(
        clients[0]
            .query(redis::cmd("SET").arg(COUNTER).arg(0))
            .await
            .expect("initialize CAS counter"),
        Value::Okay
    );

    let mut watch = redis::cmd("WATCH");
    watch.arg(COUNTER);
    let mut get = redis::cmd("GET");
    get.arg(COUNTER);
    let multi = redis::cmd("MULTI");
    let exec = redis::cmd("EXEC");
    let queued = Value::SimpleString("QUEUED".into());
    let mut history = Vec::new();
    let mut cas_aborts = [0; NODES];
    let mut empty_aborts = [0; NODES];

    for round in 0..ROUNDS {
        let attempts: [String; NODES] = std::array::from_fn(|node| format!("{round}:{node}"));
        // stage every candidate before any write so they all watch the same value
        for (node, client) in clients.iter_mut().enumerate() {
            assert_eq!(client.query(&watch).await.expect("WATCH"), Value::Okay);
            let seen: usize = client.query_as(&get).await.expect("read watched counter");
            assert_eq!(seen, round, "counter read on node {node}");
            assert_eq!(client.query(&multi).await.expect("MULTI"), Value::Okay);
            assert_eq!(
                client
                    .query(redis::cmd("SET").arg(COUNTER).arg(seen + 1))
                    .await
                    .expect("queue counter write"),
                queued
            );
            assert_eq!(
                client
                    .query(redis::cmd("RPUSH").arg(HISTORY).arg(&attempts[node]))
                    .await
                    .expect("queue attempt marker"),
                queued
            );
        }
        for client in &mut empty_clients {
            assert_eq!(client.query(&watch).await.expect("WATCH"), Value::Okay);
            assert_eq!(client.query(&multi).await.expect("MULTI"), Value::Okay);
        }

        let [first, second, third] = &mut clients;
        let (first, second, third) =
            tokio::join!(first.query(&exec), second.query(&exec), third.query(&exec));
        for (node, reply) in [first, second, third].into_iter().enumerate() {
            match reply.unwrap_or_else(|e| panic!("round {round} CAS EXEC on node {node}: {e}")) {
                Value::Nil => cas_aborts[node] += 1,
                Value::Array(values) => {
                    assert_eq!(
                        values,
                        [Value::Okay, Value::Int(round as i64 + 1)],
                        "round {round} CAS EXEC on node {node}"
                    );
                    history.push(attempts[node].clone());
                }
                other => panic!("round {round} CAS EXEC on node {node}: {other:?}"),
            }
        }
        assert_eq!(
            history.len(),
            round + 1,
            "CAS winners through round {round}"
        );
        for (node, client) in empty_clients.iter_mut().enumerate() {
            assert_eq!(
                client.query(&exec).await.expect("conflicting empty EXEC"),
                Value::Nil,
                "round {round} empty EXEC on node {node}"
            );
            empty_aborts[node] += 1;
        }
    }

    for client in &mut empty_clients {
        assert_eq!(client.query(&watch).await.expect("WATCH"), Value::Okay);
        assert_eq!(client.query(&multi).await.expect("MULTI"), Value::Okay);
        assert_eq!(
            client.query(&exec).await.expect("unchanged empty EXEC"),
            Value::Array(vec![])
        );
    }

    println!(
        "WATCH CAS commits={} cas_aborts={cas_aborts:?} empty_aborts={empty_aborts:?}",
        history.len()
    );
    assert_history(&cluster, &history).await;

    let victim = 0;
    cluster.kill(victim);
    cluster
        .restart_backend(victim)
        .await
        .expect("restart nonpersistent backend");
    let backend = converge::snapshot(&cluster.backend_addrs()[victim])
        .await
        .expect("inspect restarted backend before replay");
    assert_eq!(backend.marker, None);
    assert_eq!(backend.keys, 0);
    cluster.restart(victim).await.expect("replay with its WAL");
    cluster.settled([victim]).await.expect("settled");
    assert_history(&cluster, &history).await;
}

async fn assert_history(cluster: &Cluster, history: &[String]) {
    let counters = finals::<usize>(cluster, redis::cmd("GET").arg(COUNTER)).await;
    assert_eq!(counters, [ROUNDS; NODES]);
    let histories =
        finals::<Vec<String>>(cluster, redis::cmd("LRANGE").arg(HISTORY).arg(0).arg(-1)).await;
    for (node, stored) in histories.into_iter().enumerate() {
        assert_eq!(stored, history, "committed attempt history on node {node}");
    }
    assert_converged(cluster).await;
}
