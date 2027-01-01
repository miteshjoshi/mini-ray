use super::*;

#[derive(Clone, Copy)]
enum Report {
    Completion,
    Failure,
}

async fn exercise(report: Report, delivery: Delivery) {
    let block_unregister = delivery == Delivery::BeforeHead;
    let unregister = if block_unregister {
        Unregister::Reject
    } else {
        Unregister::Forward
    };
    let mut cluster = Cluster::start(ReplyFault::StallReport(delivery), unregister).await;
    let (retry_id, retryable) = cluster.submit(1).await;
    let (zero_id, zero) = cluster.submit(0).await;
    let rpc = match report {
        Report::Completion => "CompleteTask",
        Report::Failure => "FailTask",
    };
    let mut registry = TaskRegistry::new();
    registry
        .register_raw("work", move |_| match report {
            Report::Completion => mini_ray_core::encode(&17u64),
            Report::Failure => Err(MiniRayError::TaskFailed("original handler failed".into())),
        })
        .unwrap();
    let mut config = WorkerConfig::new(&cluster.url, 2);
    // Exercise the default and an override on both stateless report paths.
    let limit = if block_unregister {
        assert_eq!(config.task_report_timeout, Duration::from_secs(5));
        Duration::from_secs(12)
    } else {
        config.task_report_timeout = Duration::from_secs(1);
        config.heartbeat_interval = Duration::from_millis(100);
        Duration::from_secs(4)
    };
    let deadline = config.task_report_timeout;
    let worker = Worker::connect(config, registry).await.unwrap();
    let id = worker.worker_id().to_string();
    let seen = &cluster.seen;
    let started = tokio::time::Instant::now();
    let error = timeout(limit, worker.run())
        .await
        .unwrap_or_else(|_| {
            panic!(
                "{rpc} still pending after {limit:?} with {} reports and {} heartbeats",
                seen.reports.lock().unwrap().len(),
                seen.heartbeats.load(Ordering::SeqCst)
            )
        })
        .unwrap_err();
    assert!(started.elapsed() >= deadline);
    let expected = format!("{rpc} timed out after {deadline:?}");
    assert!(
        matches!(&error, MiniRayError::Transport(s) if s.contains(&expected)),
        "{error}"
    );
    assert!(seen.heartbeats.load(Ordering::SeqCst) >= 2);
    assert_eq!(seen.lost_replies.load(Ordering::SeqCst), 2);
    // A timeout must never send a second report, even of the opposite kind.
    {
        let reports = seen.reports.lock().unwrap();
        assert_eq!(reports.len(), 2);
        assert!(reports.contains(&(rpc, retry_id)));
        assert!(reports.contains(&(rpc, zero_id.clone())));
    }
    if block_unregister {
        assert_eq!(seen.lost_unregisters.load(Ordering::SeqCst), 1);
        assert!(seen.unregistered.lock().unwrap().is_empty());
        // PollTask also triggers cleanup. Observe background expiry first.
        let error = cluster.client.wait(zero, LIMIT).await.unwrap_err();
        assert!(
            matches!(&error, MiniRayError::TaskFailed(s)
            if s.contains("worker heartbeat expired") && s.contains(&zero_id)),
            "{error}"
        );
        cluster.run_replacement(Some(retryable)).await;
    } else {
        assert_eq!(*seen.unregistered.lock().unwrap(), [id]);
        match report {
            Report::Completion => {
                cluster.run_replacement(None).await;
                assert_eq!(cluster.client.get(retryable).await.unwrap(), 17);
                assert_eq!(cluster.client.get(zero).await.unwrap(), 17);
            }
            Report::Failure => {
                let error = cluster.client.get(zero).await.unwrap_err();
                assert!(
                    matches!(&error, MiniRayError::TaskFailed(s)
                    if s.contains("original handler failed") && s.contains(&zero_id)),
                    "{error}"
                );
                cluster.run_replacement(Some(retryable)).await;
            }
        }
    }
}

#[tokio::test]
async fn stalled_completion_recovers_on_expiry() {
    timeout(
        Duration::from_secs(35),
        exercise(Report::Completion, Delivery::BeforeHead),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn stalled_failure_recovers_on_expiry() {
    timeout(
        Duration::from_secs(35),
        exercise(Report::Failure, Delivery::BeforeHead),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn stalled_completion_reply_preserves_outputs() {
    timeout(LIMIT, exercise(Report::Completion, Delivery::AfterHead))
        .await
        .unwrap();
}

#[tokio::test]
async fn stalled_failure_reply_preserves_terminal_error_and_one_retry() {
    timeout(LIMIT, exercise(Report::Failure, Delivery::AfterHead))
        .await
        .unwrap();
}

#[tokio::test]
async fn cli_deadline_applies_to_actor_reports() {
    use std::process::{Command, Stdio};

    let cluster = timeout(
        LIMIT,
        Cluster::start(
            ReplyFault::StallReport(Delivery::AfterHead),
            Unregister::Forward,
        ),
    )
    .await
    .unwrap();
    let client = &cluster.client;
    let initial = client.put(10u64).await.unwrap();
    let actor = client
        .create_actor::<u64, _>("Counter", vec![initial])
        .await
        .unwrap();
    let increment = client.put(3u64).await.unwrap();
    let output = client
        .call_actor::<_, _, u64>(actor, "increment", vec![increment])
        .await
        .unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_mini-ray-worker"))
        .args(["--head", &cluster.url, "--task-report-timeout-ms", "1000"])
        .env("RUST_LOG", "mini_ray::lifecycle=info")
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    // A worker ignoring the flag would still be waiting at four seconds.
    let exited = timeout(Duration::from_secs(4), async {
        while child.try_wait().unwrap().is_none() {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    if exited.is_err() {
        let _ = child.kill();
    }
    let result = child.wait_with_output().unwrap();
    let log = String::from_utf8_lossy(&result.stderr);
    assert!(exited.is_ok() && !result.status.success(), "{log}");
    assert!(log.contains("CompleteTask timed out after 1s"), "{log}");
    assert!(
        log.lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .any(|entry| entry["fields"]["event"] == "report_timeout"
                && entry["fields"]["actor_id"] == actor.id().to_string()),
        "{log}"
    );
    assert_eq!(cluster.seen.unregistered.lock().unwrap().len(), 1);
    assert_eq!(client.get(output).await.unwrap(), 13);
}
