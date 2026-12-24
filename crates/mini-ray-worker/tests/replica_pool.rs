#![cfg(unix)]
//! Milestone 2: a fixed pool of persistent replicas across several workers, discovered
//! through the head's registry and routed round-robin by `ReplicaPool`.

use mini_ray_client::{Client, PoolConfig, PoolError, ReplicaPool};
use mini_ray_core::serving::{GenerateRequest, ReplicaStatus};
use mini_ray_core::ActorId;
use mini_ray_runtime::{ActorRegistry, TaskRegistry};
use mini_ray_worker::replica_actor::{register_replica_actor, ReplicaHostConfig};
use mini_ray_worker::{ReplicaBoard, Worker, WorkerConfig};
use std::collections::HashSet;
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};
use tempfile::TempDir;

struct Cluster {
    client: Client,
    _directory: TempDir,
}

async fn cluster(workers: usize, script_args: &[&str]) -> Cluster {
    let directory = tempfile::Builder::new()
        .prefix("mr-pool-")
        .tempdir()
        .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    tokio::spawn(async move { mini_ray_head::serve(address).await.unwrap() });
    let client = connect(address).await;
    for _ in 0..workers {
        let worker = replica_worker(address, directory.path(), script_args).await;
        tokio::spawn(worker.run());
    }
    Cluster {
        client,
        _directory: directory,
    }
}

async fn connect(address: SocketAddr) -> Client {
    for _ in 0..100 {
        if let Ok(client) = Client::connect(format!("http://{address}")).await {
            return client;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("head did not start");
}

async fn replica_worker(address: SocketAddr, output: &Path, script_args: &[&str]) -> Worker {
    let python = std::env::var_os("MINIRAY_TEST_PYTHON").unwrap_or_else(|| "python3".into());
    let script = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../python/mini_ray_worker/replica_worker.py");
    let mut host = ReplicaHostConfig::new(python, script, output.join("replicas"));
    host.runtime_root = Some(output.to_path_buf());
    host.script_args = script_args.iter().map(Into::into).collect();
    host.startup_timeout = Duration::from_secs(10);
    host.request_timeout = Duration::from_secs(5);
    let board = ReplicaBoard::new();
    let mut actors = ActorRegistry::new();
    register_replica_actor(&mut actors, host, board.clone()).unwrap();
    let mut config = WorkerConfig::new(format!("http://{address}"), 1);
    config.poll_interval = Duration::from_millis(10);
    config.heartbeat_interval = Duration::from_millis(50);
    Worker::connect_with_actors(config, TaskRegistry::new(), actors)
        .await
        .unwrap()
        .with_replica_board(board)
}

fn pool_config() -> PoolConfig {
    PoolConfig {
        ready_timeout: Duration::from_secs(20),
        request_timeout: Duration::from_secs(10),
        max_attempts: 3,
        poll_interval: Duration::from_millis(20),
    }
}

fn request(prompt: &str) -> GenerateRequest {
    GenerateRequest {
        prompt: prompt.to_string(),
        max_tokens: 16,
    }
}

async fn wait_for_status(client: &Client, actor_id: ActorId, status: ReplicaStatus) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let replicas = client.list_replicas("fixture-echo").await.unwrap();
        if replicas
            .iter()
            .any(|replica| replica.actor_id == actor_id && replica.status == status)
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "registry never showed {status:?}: {replicas:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn pool_discovers_ready_replicas_and_routes_round_robin() {
    let cluster = cluster(3, &[]).await;
    let pool = ReplicaPool::create(&cluster.client, "fixture-echo", 3, pool_config())
        .await
        .unwrap();
    assert_eq!(pool.ready().len(), 3);

    let registry = cluster.client.list_replicas("fixture-echo").await.unwrap();
    assert_eq!(registry.len(), 3);
    assert!(registry
        .iter()
        .all(|replica| replica.status == ReplicaStatus::Ready));
    let pids: HashSet<u32> = registry.iter().map(|replica| replica.pid).collect();
    assert_eq!(pids.len(), 3, "one process per replica");

    let mut order = Vec::new();
    for index in 0..9 {
        let routed = pool
            .generate(request(&format!("request {index}")))
            .await
            .unwrap();
        assert_eq!(routed.response.text, format!("request {index}"));
        assert_eq!(routed.attempts, 1);
        order.push(routed.actor_id);
    }
    // Strict rotation: every window of three requests covers all three replicas.
    for window in order.chunks(3) {
        assert_eq!(window.iter().collect::<HashSet<_>>().len(), 3, "{order:?}");
    }
    assert!(pool.routed_counts().values().all(|count| *count == 3));

    // Another client can find the same replicas without creating any.
    let discovered = ReplicaPool::discover(&cluster.client, "fixture-echo", pool_config())
        .await
        .unwrap();
    assert_eq!(
        discovered.members().iter().collect::<HashSet<_>>(),
        pool.members().iter().collect::<HashSet<_>>()
    );
    discovered
        .generate(request("from discovery"))
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn dead_replica_is_skipped_and_request_retried_elsewhere() {
    let cluster = cluster(2, &[]).await;
    let pool = ReplicaPool::create(&cluster.client, "fixture-echo", 2, pool_config())
        .await
        .unwrap();
    let registry = cluster.client.list_replicas("fixture-echo").await.unwrap();
    let victim = registry[0].clone();
    let survivor = registry[1].actor_id;
    Command::new("kill")
        .args(["-9", &victim.pid.to_string()])
        .status()
        .unwrap();

    let mut retried = 0;
    for index in 0..6 {
        let routed = pool
            .generate(request(&format!("after kill {index}")))
            .await
            .unwrap();
        assert_eq!(routed.actor_id, survivor);
        if routed.attempts > 1 {
            retried += 1;
        }
    }
    assert_eq!(
        retried, 1,
        "exactly one request hit the dead replica and failed over"
    );
    assert_eq!(pool.ready(), vec![survivor]);
    wait_for_status(&cluster.client, victim.actor_id, ReplicaStatus::Failed).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn request_failures_are_returned_without_failover() {
    let cluster = cluster(2, &[]).await;
    let pool = ReplicaPool::create(&cluster.client, "fixture-echo", 2, pool_config())
        .await
        .unwrap();
    let error = pool
        .generate(request("!fail bad request"))
        .await
        .unwrap_err();
    assert!(
        matches!(error, PoolError::Request { ref code, .. } if code == "fixture_request_failure"),
        "{error:?}"
    );
    assert!(!error.is_retryable());
    assert_eq!(
        pool.ready().len(),
        2,
        "a rejected request does not fail a replica"
    );
    pool.generate(request("next one works")).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn pool_reports_when_no_replica_can_load() {
    let cluster = cluster(1, &["--scenario", "load_failure"]).await;
    let error = ReplicaPool::create(&cluster.client, "fixture-echo", 2, pool_config())
        .await
        .unwrap_err();
    assert!(
        matches!(error, PoolError::NoReadyReplica { .. }),
        "{error:?}"
    );
    let registry = cluster.client.list_replicas("fixture-echo").await.unwrap();
    assert_eq!(registry.len(), 2);
    assert!(registry
        .iter()
        .all(|replica| replica.status == ReplicaStatus::Failed));
}

async fn drive(w: &mut Worker) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while w.poll_and_execute_once().await.unwrap() == 0 {
            // Keep the resource snapshot fresh while idle, as Worker::run does.
            w.heartbeat().await.unwrap();
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        w.heartbeat().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lost_worker_at_submission_retries_on_survivor() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    tokio::spawn(mini_ray_head::serve(address));
    let c = connect(address).await;
    let tmp = tempfile::tempdir().unwrap();
    let mut a = replica_worker(address, tmp.path(), &[]).await;
    let mut b = replica_worker(address, tmp.path(), &[]).await;
    a.register().await.unwrap();
    b.register().await.unwrap();
    let config = pool_config();
    let (pool, ()) = tokio::join!(ReplicaPool::create(&c, "fixture-echo", 2, config), async {
        drive(&mut a).await;
        drive(&mut b).await;
    });
    let pool = pool.unwrap();
    let ready = pool.ready();
    let registry = c.list_replicas("fixture-echo").await.unwrap();
    assert!(registry
        .iter()
        .any(|r| r.actor_id == ready[0] && r.worker_id == a.worker_id().to_string()));
    a.unregister().await.unwrap();
    assert_eq!(c.list_replicas("fixture-echo").await.unwrap().len(), 1);
    let (result, ()) = tokio::join!(pool.generate(request("test")), drive(&mut b));
    let response = result.unwrap();
    assert_eq!((response.actor_id, response.attempts), (ready[1], 2));
    assert_eq!(pool.ready(), vec![ready[1]]);
    assert_eq!(pool.refresh().await.unwrap(), 1);
    assert_eq!(pool.ready(), vec![ready[1]]);
}
