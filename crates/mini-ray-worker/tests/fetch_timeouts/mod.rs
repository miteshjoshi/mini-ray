use super::*;
use mini_ray_runtime::ActorRegistry;

struct Counter(u64);

/// Workers under test fetch through the proxy. `cluster.client` talks to the
/// head directly, so reading results never touches the stalled fetch.
async fn start_cluster() -> Cluster {
    Cluster::start(ReplyFault::StallFetch, Unregister::Forward).await
}

fn stall_first_fetch(cluster: &Cluster, input: ObjectRef<u64>) {
    let id = input.id().to_string();
    cluster.seen.stalled_object.set(id).unwrap();
}

async fn submit_add_one(
    cluster: &mut Cluster,
    input: ObjectRef<u64>,
    max_retries: u32,
) -> ObjectRef<u64> {
    let output = ObjectRef::<u64>::new(ObjectId::new());
    cluster
        .rpc
        .submit_task(SubmitTaskRequest {
            function_id: "add_one".into(),
            dependencies: vec![input.id().to_string()],
            output_id: output.id().to_string(),
            max_retries,
        })
        .await
        .unwrap();
    output
}

/// A worker running in the background, with the inputs its handler received.
async fn spawn_worker(
    config: WorkerConfig,
) -> (JoinSet<mini_ray_core::Result<()>>, Arc<Mutex<Vec<u64>>>) {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let entered = calls.clone();
    let mut tasks = TaskRegistry::new();
    tasks
        .register_unary("add_one", move |value: u64| {
            entered.lock().unwrap().push(value);
            value + 1
        })
        .unwrap();
    let mut actors = ActorRegistry::new();
    actors
        .register_constructor_unary("Counter", |initial: u64| Counter(initial))
        .unwrap();
    actors
        .register_method_unary("Counter", "increment", |counter: &mut Counter, by: u64| {
            counter.0 += by;
            counter.0
        })
        .unwrap();
    let worker = Worker::connect_with_actors(config, tasks, actors)
        .await
        .unwrap();
    let mut running = JoinSet::new();
    running.spawn(worker.run());
    (running, calls)
}

/// A fetch timeout must not cost the worker its registration or its actors.
fn assert_still_serving(
    cluster: &Cluster,
    running: &mut JoinSet<mini_ray_core::Result<()>>,
    fetches: usize,
) {
    let exit = running.try_join_next();
    assert!(exit.is_none(), "worker exited: {exit:?}");
    assert!(cluster.seen.unregistered.lock().unwrap().is_empty());
    assert_eq!(cluster.seen.lost_replies.load(Ordering::SeqCst), fetches);
}

#[tokio::test]
async fn stalled_fetch_fails_only_its_own_task() {
    timeout(LIMIT, async {
        let mut cluster = start_cluster().await;
        let stalled = cluster.client.put(1u64).await.unwrap();
        let ready = cluster.client.put(20u64).await.unwrap();
        stall_first_fetch(&cluster, stalled);
        let lost = submit_add_one(&mut cluster, stalled, 0).await;
        let sibling = submit_add_one(&mut cluster, ready, 0).await;

        let config = WorkerConfig::new(&cluster.url, 2);
        assert_eq!(config.input_fetch_timeout, Duration::from_secs(5));
        let started = tokio::time::Instant::now();
        let (mut running, calls) = spawn_worker(config).await;

        let limit = Duration::from_secs(9);
        let error = cluster.client.wait(lost, limit).await.unwrap_err();
        assert!(started.elapsed() >= Duration::from_secs(5));
        let expected = format!("GetObject timed out after 5s for input {}", stalled.id());
        assert!(
            matches!(&error, MiniRayError::TaskFailed(s) if s.contains(&expected)),
            "{error}"
        );
        assert_eq!(cluster.client.get(sibling).await.unwrap(), 21);

        // The same worker must still accept work, including the input that stalled.
        let later = submit_add_one(&mut cluster, stalled, 0).await;
        assert_eq!(cluster.client.wait(later, limit).await.unwrap(), 2);
        assert_eq!(*calls.lock().unwrap(), [20, 1]);
        assert_still_serving(&cluster, &mut running, 2);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn stalled_fetch_uses_one_retry_and_runs_the_handler_once() {
    timeout(LIMIT, async {
        let mut cluster = start_cluster().await;
        let input = cluster.client.put(1u64).await.unwrap();
        stall_first_fetch(&cluster, input);
        let output = submit_add_one(&mut cluster, input, 1).await;
        let mut config = WorkerConfig::new(&cluster.url, 1);
        config.input_fetch_timeout = Duration::from_secs(1);
        let (mut running, calls) = spawn_worker(config).await;

        // The default five-second limit would be too slow here.
        let limit = Duration::from_secs(4);
        assert_eq!(cluster.client.wait(output, limit).await.unwrap(), 2);
        assert_eq!(*calls.lock().unwrap(), [1]);
        {
            let leases = cluster.seen.leases.lock().unwrap();
            let attempts: Vec<_> = leases.iter().map(|(_, lease)| lease.attempt).collect();
            assert_eq!(attempts, [0, 1]);
            assert_ne!(leases[0].1.assignment_id, leases[1].1.assignment_id);
        }
        assert_still_serving(&cluster, &mut running, 2);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn stalled_actor_argument_keeps_the_actor_state() {
    timeout(LIMIT, async {
        let cluster = start_cluster().await;
        let client = &cluster.client;
        let initial = client.put(10u64).await.unwrap();
        // No restart budget: losing the worker would fail the actor for good.
        let actor = client
            .create_actor::<Counter, _>("Counter", vec![initial])
            .await
            .unwrap();
        let mut config = WorkerConfig::new(&cluster.url, 1);
        config.input_fetch_timeout = Duration::from_secs(1);
        let (mut running, _) = spawn_worker(config).await;
        let limit = Duration::from_secs(4);

        let mut outputs = Vec::new();
        for (by, stall) in [(3u64, false), (100, true), (5, false)] {
            let by = client.put(by).await.unwrap();
            if stall {
                stall_first_fetch(&cluster, by);
            }
            let output = client
                .call_actor_refs_with_retries::<u64>(
                    actor.erase(),
                    "increment",
                    vec![by.erase()],
                    0,
                )
                .await
                .unwrap();
            outputs.push(output);
        }
        assert_eq!(client.wait(outputs[0], limit).await.unwrap(), 13);
        let error = client.wait(outputs[1], limit).await.unwrap_err();
        assert!(
            matches!(&error, MiniRayError::TaskFailed(s)
            if s.contains("GetObject timed out after 1s")),
            "{error}"
        );
        // 18 shows that the state survived and the stalled call never ran.
        assert_eq!(client.wait(outputs[2], limit).await.unwrap(), 18);
        assert_still_serving(&cluster, &mut running, 1);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cli_deadline_applies_to_constructor_inputs() {
    use std::process::{Child, Command, Stdio};

    struct Killed(Child);
    impl Drop for Killed {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    timeout(LIMIT, async {
        let cluster = start_cluster().await;
        let client = &cluster.client;
        let initial = client.put(10u64).await.unwrap();
        stall_first_fetch(&cluster, initial);
        let actor = client
            .create_actor::<Counter, _>("Counter", vec![initial])
            .await
            .unwrap();
        let by = client.put(3u64).await.unwrap();
        let output = client
            .call_actor::<_, _, u64>(actor, "increment", vec![by])
            .await
            .unwrap();
        let log = tempfile::NamedTempFile::new().unwrap();
        let mut worker = Killed(
            Command::new(env!("CARGO_BIN_EXE_mini-ray-worker"))
                .args(["--head", &cluster.url, "--input-fetch-timeout-ms", "1000"])
                .env("RUST_LOG", "mini_ray::lifecycle=info")
                .stdout(Stdio::null())
                .stderr(log.reopen().unwrap())
                .spawn()
                .unwrap(),
        );
        // A worker ignoring the flag would still be waiting at four seconds.
        let result = client.wait(output, Duration::from_secs(4)).await;
        let log = std::fs::read_to_string(log.path()).unwrap();
        assert_eq!(result.unwrap_or_else(|error| panic!("{error}\n{log}")), 13);
        assert!(worker.0.try_wait().unwrap().is_none(), "{log}");
        assert!(
            log.lines()
                .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
                .any(|entry| entry["fields"]["event"] == "fetch_timeout"
                    && entry["fields"]["actor_id"] == actor.id().to_string()
                    && entry["fields"]["object_id"] == initial.id().to_string()),
            "{log}"
        );
        assert!(cluster.seen.unregistered.lock().unwrap().is_empty());
    })
    .await
    .unwrap();
}
