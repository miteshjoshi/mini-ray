use mini_ray_client::{Client, PoolConfig, PoolError, ReplicaPool};
use mini_ray_core::{serving::GenerateRequest, MiniRayError};
use mini_ray_runtime::{ActorRegistry, TaskRegistry};
use mini_ray_worker::{
    replica_actor::{register_replica_actor, ReplicaHostConfig},
    ReplicaBoard, Worker, WorkerConfig,
};
use std::{net::TcpListener, path::Path, time::Duration};

async fn head() -> (String, Client) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    tokio::spawn(mini_ray_head::serve(addr));
    let url = format!("http://{addr}");
    for _ in 0..100 {
        if let Ok(c) = Client::connect(&url).await {
            return (url, c);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("head unavailable")
}

async fn counter(url: &str) -> Worker {
    let mut actors = ActorRegistry::new();
    actors
        .register_constructor_unary("Counter", |x: u64| x)
        .unwrap();
    actors
        .register_method_unary("Counter", "increment", |x: &mut u64, n: u64| {
            *x += n;
            *x
        })
        .unwrap();
    let mut w = Worker::connect_with_actors(WorkerConfig::new(url, 1), TaskRegistry::new(), actors)
        .await
        .unwrap();
    w.register().await.unwrap();
    w
}

#[tokio::test]
async fn queued_calls_split_actor_state() {
    let (url, c) = head().await;
    let (mut a, mut b) = (counter(&url).await, counter(&url).await);
    let actor = c
        .create_actor::<u64, _>("Counter", vec![c.put(10u64).await.unwrap()])
        .await
        .unwrap();
    let mut outputs = Vec::new();
    for n in [2u64, 5] {
        outputs.push(
            c.call_actor::<_, _, u64>(actor, "increment", vec![c.put(n).await.unwrap()])
                .await
                .unwrap(),
        );
    }
    assert_eq!(a.poll_and_execute_once().await.unwrap(), 1);
    assert_eq!(c.get(outputs[0]).await.unwrap(), 12);
    assert_eq!(b.poll_and_execute_once().await.unwrap(), 1);
    assert_eq!(c.get(outputs[1]).await.unwrap(), 15);
    let third = c
        .call_actor::<_, _, u64>(actor, "increment", vec![c.put(1u64).await.unwrap()])
        .await
        .unwrap();
    assert_eq!(b.poll_and_execute_once().await.unwrap(), 0);
    assert_eq!(a.poll_and_execute_once().await.unwrap(), 1);
    assert_eq!(c.get(third).await.unwrap(), 13);
    println!("Counter(10) +2,+5,+1 returned 12,15,13 on A,B,A (expected 12,17,18)");
}

async fn replica(url: &str, dir: &Path, slow: bool) -> Worker {
    let script = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../python/mini_ray_worker/replica_worker.py");
    let mut host = ReplicaHostConfig::new("python3", script, dir.join("out"));
    host.runtime_root = Some(dir.into());
    if slow {
        host.script_args = vec!["--engine-arg".into(), "token_delay=13".into()];
    }
    let board = ReplicaBoard::new();
    let mut actors = ActorRegistry::new();
    register_replica_actor(&mut actors, host, board.clone()).unwrap();
    let mut w = Worker::connect_with_actors(WorkerConfig::new(url, 1), TaskRegistry::new(), actors)
        .await
        .unwrap()
        .with_replica_board(board);
    w.register().await.unwrap();
    w
}

async fn drive(w: &mut Worker) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while w.poll_and_execute_once().await.unwrap() == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        w.heartbeat().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lost_worker_stays_in_cached_pool() {
    let (url, c) = head().await;
    let tmp = tempfile::tempdir_in("/tmp").unwrap();
    let mut a = replica(&url, tmp.path(), false).await;
    let mut b = replica(&url, tmp.path(), false).await;
    let config = PoolConfig {
        max_attempts: 2,
        ready_timeout: Duration::from_secs(5),
        request_timeout: Duration::from_secs(3),
        ..Default::default()
    };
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
    let request = || GenerateRequest {
        prompt: "test".into(),
        max_tokens: 8,
    };
    let err = pool.generate(request()).await.unwrap_err();
    assert!(
        matches!(err, PoolError::MiniRay(MiniRayError::TaskFailed(_))),
        "{err:?}"
    );
    assert_eq!(pool.ready(), ready);
    let (ok, ()) = tokio::join!(pool.generate(request()), drive(&mut b));
    assert_eq!(ok.unwrap().actor_id, ready[1]);
    println!("Head has one live replica. First submission returned {err}, both remained cached. Next call succeeded on B.");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn expiry_after_submission_retries_on_survivor() {
    let (url, c) = head().await;
    let tmp = tempfile::tempdir_in("/tmp").unwrap();
    let mut a = replica(&url, tmp.path(), true).await;
    let mut b = replica(&url, tmp.path(), false).await;
    let config = PoolConfig {
        max_attempts: 2,
        ready_timeout: Duration::from_secs(5),
        request_timeout: Duration::from_secs(20),
        ..Default::default()
    };
    let (pool, ()) = tokio::join!(ReplicaPool::create(&c, "fixture-echo", 2, config), async {
        drive(&mut a).await;
        drive(&mut b).await;
    });
    let pool = pool.unwrap();
    let survivor = pool.ready()[1];
    // Let A go silent while its fixture spends 13 seconds on the first token.
    // The unmodified head expires A after 10 seconds. Only B sends heartbeats.
    let request = GenerateRequest {
        prompt: "slow".into(),
        max_tokens: 1,
    };
    let runtime = tokio::runtime::Handle::current();
    let slow_worker = tokio::task::spawn_blocking(move || {
        runtime.block_on(async move {
            let late = tokio::time::timeout(Duration::from_secs(18), async {
                loop {
                    match a.poll_and_execute_once().await {
                        Ok(0) => tokio::time::sleep(Duration::from_millis(10)).await,
                        other => break other,
                    }
                }
            })
            .await
            .unwrap();
            (a, late)
        })
    });
    let (result, ()) = tokio::join!(pool.generate(request), async {
        tokio::time::timeout(Duration::from_secs(18), async {
            loop {
                b.heartbeat().await.unwrap();
                if b.poll_and_execute_once().await.unwrap() == 1 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        })
        .await
        .unwrap();
    });
    let (mut a, late) = slow_worker.await.unwrap();
    let response = result.unwrap();
    assert_eq!((response.actor_id, response.attempts), (survivor, 2));
    assert_eq!(response.response.text, "slow");
    assert_eq!(pool.ready(), vec![survivor]);
    assert!(late.unwrap_err().to_string().contains("not owned"));
    a.heartbeat().await.unwrap();
    assert_eq!(c.list_replicas("fixture-echo").await.unwrap().len(), 1);
    println!("Heartbeat loss after submission: B succeeded on attempt 2, A's late report rejected, stale heartbeat ignored");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn running_work_can_be_stolen() {
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };
    let (url, c) = head().await;
    let starts = Arc::new(AtomicUsize::new(0));
    let mut registry = TaskRegistry::new();
    let (tx, rx) = std::sync::mpsc::channel::<()>();
    let rx = std::sync::Mutex::new(rx);
    let observed = starts.clone();
    registry
        .register_nullary("run", move || {
            observed.fetch_add(1, Ordering::SeqCst);
            rx.lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(5))
                .unwrap();
            1u64
        })
        .unwrap();
    let mut a = Worker::connect(WorkerConfig::new(&url, 2), registry)
        .await
        .unwrap();
    let mut registry = TaskRegistry::new();
    registry.register_nullary("run", || 2u64).unwrap();
    let mut b = Worker::connect(WorkerConfig::new(&url, 1), registry)
        .await
        .unwrap();
    a.register().await.unwrap();
    b.register().await.unwrap();
    let first = c.submit_refs::<u64>("run", vec![]).await.unwrap();
    let second = c.submit_refs::<u64>("run", vec![]).await.unwrap();
    let (old, ()) = tokio::join!(a.poll_and_execute_once(), async {
        tokio::time::timeout(Duration::from_secs(3), async {
            while starts.load(Ordering::SeqCst) < 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(b.poll_and_execute_once().await.unwrap(), 1);
        tx.send(()).unwrap();
        tx.send(()).unwrap();
    });
    assert!(old.is_err());
    let mut values = [c.get(first).await.unwrap(), c.get(second).await.unwrap()];
    values.sort();
    assert_eq!(values, [1, 2]);
    println!("Two tasks began on A. B executed one again and A received a completion error.");
}
