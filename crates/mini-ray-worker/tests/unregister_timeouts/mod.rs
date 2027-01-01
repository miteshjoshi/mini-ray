use super::*;

fn assert_single_attempt(seen: &Observed) {
    assert_eq!(seen.lost_unregisters.load(Ordering::SeqCst), 1);
    let before = *seen.heartbeats_at_unregister.get().unwrap();
    assert!(before > 0);
    assert_eq!(
        seen.heartbeats.load(Ordering::SeqCst),
        before,
        "heartbeats continued during shutdown"
    );
}

async fn after_run_error(delivery: Delivery) {
    let mut cluster = Cluster::start(ReplyFault::Unavailable, Unregister::Stall(delivery)).await;
    let (_, retryable) = cluster.submit(1).await;
    let (task, exhausted) = cluster.submit(0).await;

    // run_victim also checks that the original start error wins over cleanup.
    let started = tokio::time::Instant::now();
    let runs = timeout(
        Duration::from_secs(8),
        cluster.run_victim(&[retryable, exhausted]),
    )
    .await
    .expect("worker stuck in unregister");
    assert!(started.elapsed() >= Duration::from_secs(5));
    assert_single_attempt(&cluster.seen);

    // Inspect the zero-retry output before any replacement poll can trigger cleanup.
    let reason = match delivery {
        Delivery::BeforeHead => {
            assert!(cluster.seen.unregistered.lock().unwrap().is_empty());
            let status = cluster
                .rpc
                .get_object(GetObjectRequest {
                    object_id: exhausted.id().to_string(),
                })
                .await
                .unwrap_err();
            assert_eq!(status.code(), tonic::Code::NotFound);
            "worker heartbeat expired"
        }
        Delivery::AfterHead => {
            assert_eq!(
                *cluster.seen.unregistered.lock().unwrap(),
                [cluster.seen.victim.get().unwrap().clone()]
            );
            "worker unregistered"
        }
    };
    let error = cluster.client.wait(exhausted, LIMIT).await.unwrap_err();
    assert!(
        matches!(&error, MiniRayError::TaskFailed(s)
        if s.contains(reason) && s.contains(&task)),
        "{error}"
    );
    cluster.run_replacement(Some(retryable)).await;
    assert_eq!(runs.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn stalled_request_leaves_recovery_to_expiry() {
    timeout(
        Duration::from_secs(35),
        after_run_error(Delivery::BeforeHead),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn stalled_reply_preserves_head_cleanup() {
    timeout(LIMIT, after_run_error(Delivery::AfterHead))
        .await
        .unwrap();
}

#[tokio::test]
async fn direct_unregister_returns_a_transport_error() {
    timeout(LIMIT, async {
        let cluster =
            Cluster::start(ReplyFault::None, Unregister::Stall(Delivery::AfterHead)).await;
        let mut config = WorkerConfig::new(&cluster.url, 1);
        assert_eq!(config.unregister_timeout, Duration::from_secs(5));
        config.unregister_timeout = Duration::from_millis(500);
        let mut worker = Worker::connect(config, TaskRegistry::new()).await.unwrap();
        worker.register().await.unwrap();
        worker.heartbeat().await.unwrap();
        let id = worker.worker_id().to_string();
        let started = tokio::time::Instant::now();
        let error = timeout(Duration::from_secs(3), worker.unregister())
            .await
            .expect("unregister ignored the override")
            .unwrap_err();
        assert!(started.elapsed() >= Duration::from_millis(500));
        assert!(
            matches!(&error, MiniRayError::Transport(s)
            if s.contains("UnregisterWorker timed out after 500ms") && s.contains(&id)),
            "{error}"
        );
        assert_single_attempt(&cluster.seen);
        assert_eq!(*cluster.seen.unregistered.lock().unwrap(), [id]);
    })
    .await
    .unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn ctrl_c_exits_with_the_configured_unregister_timeout() {
    use std::process::{Child, Command};

    struct WorkerProcess(Child);
    impl Drop for WorkerProcess {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    timeout(LIMIT, async {
        let cluster =
            Cluster::start(ReplyFault::None, Unregister::Stall(Delivery::BeforeHead)).await;
        let log = tempfile::NamedTempFile::new().unwrap();
        let mut worker = WorkerProcess(
            Command::new(env!("CARGO_BIN_EXE_mini-ray-worker"))
                .args(["--head", &cluster.url, "--unregister-timeout-ms", "1500"])
                .env("RUST_LOG", "mini_ray::lifecycle=info")
                .stderr(log.reopen().unwrap())
                .spawn()
                .unwrap(),
        );
        // Wait until the child is in its run loop before signaling only that process.
        cluster.seen.heartbeat_ack.notified().await;
        cluster.seen.heartbeat_ack.notified().await;
        let started = tokio::time::Instant::now();
        assert!(Command::new("kill")
            .arg("-INT")
            .arg(worker.0.id().to_string())
            .status()
            .unwrap()
            .success());
        let status = timeout(Duration::from_secs(4), async {
            loop {
                if let Some(status) = worker.0.try_wait().unwrap() {
                    return status;
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("worker did not exit at the configured deadline");
        let log = std::fs::read_to_string(log.path()).unwrap();
        assert!(started.elapsed() >= Duration::from_millis(1500));
        assert_eq!(status.code(), Some(1), "{log}");
        assert_single_attempt(&cluster.seen);
        let id = cluster.seen.victim.get().unwrap();
        assert!(
            log.contains("UnregisterWorker timed out after 1.5s") && log.contains(id),
            "{log}"
        );
        assert!(
            log.lines()
                .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
                .any(|entry| entry["fields"]["event"] == "unregister_timeout"
                    && entry["fields"]["worker_id"] == id.as_str()),
            "{log}"
        );
    })
    .await
    .unwrap();
}
