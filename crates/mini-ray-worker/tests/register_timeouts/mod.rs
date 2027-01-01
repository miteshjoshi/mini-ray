use super::*;

async fn run_exits_without_taking_work(delivery: Delivery) {
    let mut cluster =
        Cluster::start(ReplyFault::StallRegister(delivery), Unregister::Forward).await;
    // Zero retries: a lease granted to the stalled worker would lose the task.
    let (_, output) = cluster.submit(0).await;
    let (worker, runs) = counting_worker(&cluster.url, 1).await;
    let id = worker.worker_id().to_string();

    let started = tokio::time::Instant::now();
    let error = timeout(Duration::from_secs(8), worker.run())
        .await
        .expect("worker stuck in register")
        .unwrap_err();
    assert!(started.elapsed() >= Duration::from_secs(5));
    assert!(
        matches!(&error, MiniRayError::Transport(s)
        if s.contains("RegisterWorker timed out after 5s") && s.contains(&id)),
        "{error}"
    );

    let seen = &cluster.seen;
    assert_eq!(seen.victim.get(), Some(&id));
    assert_eq!(seen.lost_replies.load(Ordering::SeqCst), 1);
    assert_eq!(seen.heartbeats.load(Ordering::SeqCst), 0);
    assert!(seen.leases.lock().unwrap().is_empty());
    assert!(seen.unregistered.lock().unwrap().is_empty());
    assert_eq!(runs.load(Ordering::SeqCst), 0);

    let (mut healthy, healthy_runs) = counting_worker(&cluster.url, 1).await;
    healthy.register().await.unwrap();
    assert_eq!(healthy.poll_and_execute_once().await.unwrap(), 1);
    assert_eq!(healthy_runs.load(Ordering::SeqCst), 1);
    assert_eq!(cluster.client.get(output).await.unwrap(), 41);
}

#[tokio::test]
async fn stalled_request_exits_without_taking_work() {
    timeout(LIMIT, run_exits_without_taking_work(Delivery::BeforeHead))
        .await
        .unwrap();
}

#[tokio::test]
async fn stalled_reply_exits_without_taking_work() {
    timeout(LIMIT, run_exits_without_taking_work(Delivery::AfterHead))
        .await
        .unwrap();
}

#[tokio::test]
async fn direct_register_can_be_repeated_after_a_timeout() {
    timeout(LIMIT, async {
        let mut cluster = Cluster::start(
            ReplyFault::StallRegister(Delivery::AfterHead),
            Unregister::Forward,
        )
        .await;
        let (_, output) = cluster.submit(0).await;
        let mut config = WorkerConfig::new(&cluster.url, 1);
        assert_eq!(config.register_timeout, Duration::from_secs(5));
        config.register_timeout = Duration::from_millis(500);
        let mut registry = TaskRegistry::new();
        registry.register_nullary("work", || 41u64).unwrap();
        let mut worker = Worker::connect(config, registry).await.unwrap();

        let error = timeout(Duration::from_secs(3), worker.register())
            .await
            .expect("register ignored the override")
            .unwrap_err();
        assert!(
            matches!(&error, MiniRayError::Transport(s)
            if s.contains("RegisterWorker timed out after 500ms")),
            "{error}"
        );

        // The head already knows this worker ID, and registering again is safe.
        worker.register().await.unwrap();
        assert_eq!(worker.poll_and_execute_once().await.unwrap(), 1);
        assert_eq!(cluster.client.get(output).await.unwrap(), 41);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cli_exits_when_the_head_never_answers() {
    use std::process::{Child, Command};

    struct WorkerProcess(Child);
    impl Drop for WorkerProcess {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    // The kernel completes connections to this listener, but nothing reads them.
    let silent = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", silent.local_addr().unwrap());
    let log = tempfile::NamedTempFile::new().unwrap();
    let started = tokio::time::Instant::now();
    let mut worker = WorkerProcess(
        Command::new(env!("CARGO_BIN_EXE_mini-ray-worker"))
            .args(["--head", &url, "--register-timeout-ms", "1500"])
            .env("RUST_LOG", "mini_ray::lifecycle=info")
            .stderr(log.reopen().unwrap())
            .spawn()
            .unwrap(),
    );
    // A worker ignoring the flag would still be waiting at four seconds.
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
    assert!(log.contains("RegisterWorker timed out after 1.5s"), "{log}");
    assert!(
        log.lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .any(|entry| entry["fields"]["event"] == "register_timeout"
                && entry["fields"]["worker_id"].is_string()),
        "{log}"
    );
}
