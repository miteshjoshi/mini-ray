//! Keep each gRPC server and its clients on one Tokio thread so each test
//! captures its own tracing subscriber. Stateless handlers run on blocking threads.
use mini_ray_client::Client;
use mini_ray_core::{MiniRayError, ObjectId, WorkerId};
use mini_ray_proto::miniray::v1::{
    head_client::HeadClient, FailTaskRequest, HeartbeatRequest, PollTaskRequest,
    RegisterWorkerRequest, SubmitTaskRequest,
};
use mini_ray_runtime::{ActorRegistry, TaskRegistry};
use mini_ray_worker::{Worker, WorkerConfig};
use serde_json::Value;
use std::net::TcpListener;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc, Arc, Mutex,
};
use std::time::Duration;
use tokio::sync::Notify;
use tokio::task::JoinSet;
use tokio::time::{sleep, timeout};
use tonic::transport::Channel;

const LIMIT: Duration = Duration::from_secs(45);

struct Cluster {
    url: String,
    client: Client,
    rpc: HeadClient<Channel>,
    _server: JoinSet<()>,
    _subscriber: tracing::subscriber::DefaultGuard,
    log: Option<tempfile::NamedTempFile>,
}

impl Cluster {
    async fn start() -> Self {
        let log = tempfile::Builder::new()
            .prefix("mini-ray-lifecycle-")
            .suffix(".jsonl")
            .tempfile()
            .unwrap();
        let subscriber = tracing_subscriber::fmt()
            .json()
            .with_env_filter("mini_ray::lifecycle=info")
            .with_writer(Mutex::new(log.reopen().unwrap()))
            .finish();
        let guard = tracing::subscriber::set_default(subscriber);
        let addr = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap();
        let url = format!("http://{addr}");
        let mut server = JoinSet::new();
        server.spawn(async move { mini_ray_head::serve(addr).await.unwrap() });
        let client = timeout(Duration::from_secs(5), async {
            loop {
                if let Ok(client) = Client::connect(&url).await {
                    break client;
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("head readiness");
        let rpc = timeout(Duration::from_secs(5), HeadClient::connect(url.clone()))
            .await
            .expect("RPC readiness")
            .unwrap();
        Self {
            url,
            client,
            rpc,
            _server: server,
            _subscriber: guard,
            log: Some(log),
        }
    }

    fn raw_log(&self) -> String {
        std::fs::read_to_string(self.log.as_ref().unwrap().path()).unwrap()
    }

    fn events(&self) -> Vec<Value> {
        self.raw_log()
            .lines()
            .map(|line| {
                let mut entry: Value = serde_json::from_str(line).unwrap();
                entry["fields"].take()
            })
            .collect()
    }

    fn event(&self, name: &str, worker: &str) -> Value {
        self.events()
            .into_iter()
            .find(|e| e["event"] == name && e["worker_id"] == worker)
            .unwrap_or_else(|| panic!("missing {name} for {worker}"))
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        if std::thread::panicking() {
            if let Some(log) = self.log.take() {
                match log.keep() {
                    Ok((_, path)) => eprintln!("Lifecycle trace saved to {}", path.display()),
                    Err(error) => eprintln!("Could not retain lifecycle trace: {error}"),
                }
            }
        }
    }
}

struct Gate {
    entered: Arc<Notify>,
    release: mpsc::Sender<()>,
}

async fn blocked_worker(
    url: &str,
    effects: Arc<AtomicUsize>,
    result: &'static str,
) -> (Worker, Gate) {
    let (release, wait) = mpsc::channel();
    let wait = Mutex::new(wait);
    let entered = Arc::new(Notify::new());
    let signal = entered.clone();
    let mut registry = TaskRegistry::new();
    registry
        .register_unary("effect", move |input: String| {
            assert_eq!(input, "private input");
            effects.fetch_add(1, Ordering::SeqCst);
            signal.notify_one();
            wait.lock()
                .unwrap()
                .recv_timeout(LIMIT)
                .expect("handler release");
            result.to_owned()
        })
        .unwrap();
    let mut worker = Worker::connect(WorkerConfig::new(url, 1), registry)
        .await
        .unwrap();
    worker.register().await.unwrap();
    (worker, Gate { entered, release })
}

#[tokio::test]
async fn live_worker_loses_heartbeats() {
    let mut cluster = Cluster::start().await;
    timeout(LIMIT, async {
        let effects = Arc::new(AtomicUsize::new(0));
        let (mut old, a) = blocked_worker(&cluster.url, effects.clone(), "stale output").await;
        let old_id = old.worker_id().to_string();
        let input = cluster
            .client
            .put("private input".to_owned())
            .await
            .unwrap();
        let output = cluster
            .client
            .submit::<_, String>("effect", vec![input])
            .await
            .unwrap();

        let (late, (first, second)) = tokio::join!(old.poll_and_execute_once(), async {
            a.entered.notified().await;
            let first = cluster.event("leased", &old_id);
            assert_eq!(first["attempt"], 0);
            // Drive this registered worker's heartbeat RPCs separately from its
            // poll. Outlast the head's 10-second timeout so the lease survives
            // only if heartbeats renew it. Then stop them and keep A blocked.
            for _ in 0..12 {
                cluster
                    .rpc
                    .heartbeat(HeartbeatRequest {
                        worker_id: old_id.clone(),
                        running: 1,
                        ..Default::default()
                    })
                    .await
                    .unwrap();
                sleep(Duration::from_secs(1)).await;
            }
            assert!(
                !cluster
                    .events()
                    .iter()
                    .any(|e| e["event"] == "lease_expired"),
                "heartbeats must keep the lease alive"
            );
            // A replacement poll could cause cleanup itself. Wait for the
            // background loop's decision before even registering a replacement.
            while !cluster.events().iter().any(|e| {
                e["event"] == "lease_expired" && e["assignment_id"] == first["assignment_id"]
            }) {
                sleep(Duration::from_millis(50)).await;
            }
            let (mut new, b) =
                blocked_worker(&cluster.url, effects.clone(), "accepted output").await;
            let new_id = new.worker_id().to_string();
            assert_ne!(old_id, new_id);
            let (result, ()) = tokio::join!(new.poll_and_execute_once(), async {
                b.entered.notified().await;
                assert_eq!(effects.load(Ordering::SeqCst), 2);
                // Both handlers are live. An old failure must leave B running.
                let error = cluster
                    .rpc
                    .fail_task(FailTaskRequest {
                        worker_id: old_id.clone(),
                        task_id: first["task_id"].as_str().unwrap().into(),
                        assignment_id: first["assignment_id"].as_u64().unwrap(),
                        error: "private failure".into(),
                    })
                    .await
                    .unwrap_err();
                assert_eq!(error.code(), tonic::Code::FailedPrecondition);
                b.release.send(()).unwrap();
            });
            assert_eq!(result.unwrap(), 1);
            assert_eq!(cluster.client.get(output).await.unwrap(), "accepted output");
            let second = cluster.event("leased", &new_id);
            assert_eq!(first["task_id"], second["task_id"]);
            assert_ne!(first["assignment_id"], second["assignment_id"]);
            assert_eq!(second["attempt"], 1);
            assert_eq!(cluster.event("retry_scheduled", &old_id)["next_attempt"], 1);
            a.release.send(()).unwrap();
            (first, second)
        });
        assert!(matches!(late, Err(MiniRayError::Transport(_))));
        assert_eq!(cluster.client.get(output).await.unwrap(), "accepted output");
        assert_eq!(effects.load(Ordering::SeqCst), 2);

        assert_eq!(cluster.event("worker_expired", &old_id)["source"], "head");
        for (grant, names) in [
            (
                &first,
                &[
                    "lease_expired",
                    "retry_scheduled",
                    "failure_rejected",
                    "completion_rejected",
                    "report_rejected",
                ][..],
            ),
            (&second, &["completed", "report_accepted"][..]),
        ] {
            for name in ["started", "start_acknowledged", "report_completion"]
                .iter()
                .chain(names)
            {
                let event = cluster.event(name, grant["worker_id"].as_str().unwrap());
                assert_eq!(event["assignment_id"], grant["assignment_id"]);
                assert_eq!(event["task_id"], grant["task_id"]);
                if !matches!(*name, "failure_rejected" | "completion_rejected") {
                    assert_eq!(event["attempt"], grant["attempt"]);
                }
            }
        }
        for name in ["failure_rejected", "completion_rejected"] {
            let rejected = cluster.event(name, &old_id);
            assert_eq!(rejected["current_assignment_id"], second["assignment_id"]);
            assert_eq!(rejected["current_attempt"], 1);
        }
        let raw = cluster.raw_log();
        for secret in [
            "private input",
            "private failure",
            "accepted output",
            "stale output",
        ] {
            assert!(!raw.contains(secret));
        }
    })
    .await
    .expect("heartbeat loss scenario timed out");
}

#[tokio::test]
async fn stolen_lease_links_both_grants_and_terminal_failure() {
    let mut cluster = Cluster::start().await;
    timeout(LIMIT, async {
        let owner = WorkerId::new().to_string();
        cluster
            .rpc
            .register_worker(RegisterWorkerRequest {
                worker_id: owner.clone(),
                slots: 2,
            })
            .await
            .unwrap();
        for _ in 0..2 {
            cluster
                .rpc
                .submit_task(SubmitTaskRequest {
                    function_id: "unregistered".into(),
                    output_id: ObjectId::new().to_string(),
                    max_retries: 0,
                    ..Default::default()
                })
                .await
                .unwrap();
        }
        let batch = cluster
            .rpc
            .poll_task(PollTaskRequest {
                worker_id: owner.clone(),
                capacity: 2,
            })
            .await
            .unwrap()
            .into_inner()
            .tasks;
        assert_eq!(batch.len(), 2);

        // A missing handler produces a real failure report.
        let mut thief = Worker::connect(WorkerConfig::new(&cluster.url, 1), TaskRegistry::new())
            .await
            .unwrap();
        thief.register().await.unwrap();
        assert_eq!(thief.poll_and_execute_once().await.unwrap(), 1);
        let id = thief.worker_id().to_string();
        let transfer = cluster.event("stolen", &id);
        let old = batch
            .iter()
            .find(|t| transfer["task_id"] == t.task_id)
            .unwrap();
        assert_eq!(transfer["old_worker_id"], owner);
        assert_eq!(transfer["new_worker_id"], id);
        assert_eq!(transfer["old_assignment_id"], old.assignment_id);
        assert_ne!(transfer["assignment_id"], old.assignment_id);
        for name in [
            "leased",
            "started",
            "report_failure",
            "failure_reported",
            "failed",
            "report_accepted",
        ] {
            let e = cluster.event(name, &id);
            assert_eq!(e["task_id"], old.task_id);
            assert_eq!(e["attempt"], old.attempt);
            assert_eq!(e["assignment_id"], transfer["assignment_id"]);
        }
    })
    .await
    .expect("steal scenario timed out");
}

#[tokio::test]
async fn actor_sequence_survives_the_wire() {
    let cluster = Cluster::start().await;
    timeout(LIMIT, async {
        let mut actors = ActorRegistry::new();
        actors
            .register_constructor_nullary("counter", || 0u64)
            .unwrap();
        actors
            .register_method_unary("counter", "add", |state: &mut u64, n: u64| {
                *state += n;
                *state
            })
            .unwrap();
        let mut worker = Worker::connect_with_actors(
            WorkerConfig::new(&cluster.url, 1),
            TaskRegistry::new(),
            actors,
        )
        .await
        .unwrap();
        worker.register().await.unwrap();
        let actor = cluster
            .client
            .create_actor::<u64, u64>("counter", vec![])
            .await
            .unwrap();
        for sequence in 0..2u64 {
            let arg = cluster.client.put(1u64).await.unwrap();
            let result = cluster
                .client
                .call_actor::<_, _, u64>(actor, "add", vec![arg])
                .await
                .unwrap();
            assert_eq!(worker.poll_and_execute_once().await.unwrap(), 1);
            assert_eq!(cluster.client.get(result).await.unwrap(), sequence + 1);
            let events = cluster.events();
            let grant = events
                .iter()
                .find(|e| e["event"] == "leased" && e["actor_sequence"] == sequence)
                .unwrap();
            for (source, event) in [
                ("head", "leased"),
                ("head", "started"),
                ("worker", "start_acknowledged"),
                ("worker", "report_completion"),
                ("head", "completed"),
                ("worker", "report_accepted"),
            ] {
                let e = events
                    .iter()
                    .find(|e| e["task_id"] == grant["task_id"] && e["event"] == event)
                    .unwrap();
                assert_eq!(e["source"], source);
                assert_eq!(e["worker_id"], worker.worker_id().to_string());
                assert_eq!(e["actor_id"], actor.id().to_string());
                assert_eq!(e["actor_sequence"], sequence);
                assert_eq!(e["assignment_id"], grant["assignment_id"]);
                assert_eq!(e["attempt"], 0);
            }
        }
    })
    .await
    .expect("actor scenario timed out");
}
