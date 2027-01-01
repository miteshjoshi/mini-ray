//! Lose or stall the reply to an accepted `StartTask`. The worker cannot tell whether
//! it owns the task, so it must not run the handler. A stalled `PollTask` reply
//! hides leases from the worker in the same way.
//! Reports can stall either before or after the head applies their effects.
//! A worker whose registration stalls holds no work and exits.
//! A stalled input fetch fails only its own task, because no handler has run.
mod fetch_timeouts;
mod register_timeouts;
mod report_timeouts;
mod unregister_timeouts;

use mini_ray_client::Client;
use mini_ray_core::{MiniRayError, ObjectId, ObjectRef};
use mini_ray_proto::miniray::v1::{
    head_client::HeadClient,
    head_server::{Head, HeadServer},
    *,
};
use mini_ray_runtime::TaskRegistry;
use mini_ray_worker::{Worker, WorkerConfig};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex, OnceLock,
};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tokio::task::JoinSet;
use tokio::time::{sleep, timeout};
use tonic::{
    transport::{server::TcpIncoming, Channel, Server},
    Request, Response, Status,
};

const LIMIT: Duration = Duration::from_secs(20);

#[derive(Clone, Copy, Debug)]
enum ReplyFault {
    None,
    Unavailable,
    StallStart,
    StallPoll,
    StallReport(Delivery),
    /// Stall the first `GetObject` for `Observed::stalled_object`.
    StallFetch,
    /// Stall the first registrant's first `RegisterWorker`.
    StallRegister(Delivery),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Delivery {
    BeforeHead,
    AfterHead,
}

#[derive(Clone, Copy, Debug)]
enum Unregister {
    Forward,
    Reject,
    Stall(Delivery),
}

#[derive(Default)]
struct Observed {
    victim: OnceLock<String>,
    pass_start: OnceLock<String>,
    leases: Mutex<Vec<(String, TaskLease)>>,
    reports: Mutex<Vec<(&'static str, String)>>,
    lost_replies: AtomicUsize,
    stalled_task: OnceLock<String>,
    stalled_object: OnceLock<String>,
    heartbeats: AtomicUsize,
    unregistered: Mutex<Vec<String>>,
    lost_unregisters: AtomicUsize,
    heartbeats_at_unregister: OnceLock<usize>,
    fault_reached: Notify,
    heartbeat_ack: Notify,
    draining: Notify,
}

/// Proxy to the production head server, including its background expiry loop.
#[derive(Clone)]
struct LossyHead {
    head: HeadClient<Channel>,
    fault: ReplyFault,
    unregister: Unregister,
    seen: Arc<Observed>,
}

impl LossyHead {
    async fn report<T>(
        &self,
        rpc: &'static str,
        worker: String,
        task: String,
        send: impl std::future::Future<Output = Result<Response<T>, Status>>,
    ) -> Result<Response<T>, Status> {
        let ReplyFault::StallReport(delivery) = self.fault else {
            return send.await;
        };
        if self.seen.victim.get() != Some(&worker) {
            return send.await;
        }
        self.seen.reports.lock().unwrap().push((rpc, task));
        // BeforeHead leaves the upstream future unpolled. AfterHead requires
        // a successful response before we withhold the reply from the worker.
        if delivery == Delivery::AfterHead {
            send.await?;
        }
        self.seen.lost_replies.fetch_add(1, Ordering::SeqCst);
        self.seen.fault_reached.notify_one();
        std::future::pending().await
    }
}

macro_rules! lossy_head {
    ($($method:ident($req:ident) -> $res:ident),* $(,)?) => {
        #[tonic::async_trait]
        impl Head for LossyHead {
            $(
                async fn $method(&self, request: Request<$req>) -> Result<Response<$res>, Status> {
                    self.head.clone().$method(request).await
                }
            )*

            async fn get_object(
                &self,
                request: Request<GetObjectRequest>,
            ) -> Result<Response<GetObjectResponse>, Status> {
                if self.seen.stalled_object.get() == Some(&request.get_ref().object_id)
                    && self.seen.lost_replies.fetch_add(1, Ordering::SeqCst) == 0
                {
                    std::future::pending::<()>().await;
                }
                self.head.clone().get_object(request).await
            }

            async fn register_worker(
                &self,
                request: Request<RegisterWorkerRequest>,
            ) -> Result<Response<RegisterWorkerResponse>, Status> {
                // The CLI worker generates its own ID. Target only the first registrant.
                if matches!(
                    self.fault,
                    ReplyFault::StallReport(_) | ReplyFault::None | ReplyFault::StallRegister(_)
                ) {
                    self.seen.victim.get_or_init(|| request.get_ref().worker_id.clone());
                }
                if let ReplyFault::StallRegister(delivery) = self.fault {
                    let victim = self.seen.victim.get() == Some(&request.get_ref().worker_id);
                    if victim && self.seen.lost_replies.fetch_add(1, Ordering::SeqCst) == 0 {
                        if delivery == Delivery::AfterHead {
                            self.head.clone().register_worker(request).await?;
                        }
                        return std::future::pending().await;
                    }
                }
                self.head.clone().register_worker(request).await
            }

            async fn poll_task(
                &self,
                request: Request<PollTaskRequest>,
            ) -> Result<Response<PollTaskResponse>, Status> {
                let worker = request.get_ref().worker_id.clone();
                let response = self.head.clone().poll_task(request).await?;
                let leases = response.get_ref().tasks.iter().cloned();
                self.seen
                    .leases
                    .lock()
                    .unwrap()
                    .extend(leases.map(|lease| (worker.clone(), lease)));
                if matches!(self.fault, ReplyFault::StallPoll)
                    && self.seen.victim.get() == Some(&worker)
                    && !response.get_ref().tasks.is_empty()
                {
                    self.seen.lost_replies.fetch_add(1, Ordering::SeqCst);
                    self.seen.fault_reached.notify_one();
                    std::future::pending::<()>().await;
                }
                Ok(response)
            }

            async fn start_task(
                &self,
                request: Request<StartTaskRequest>,
            ) -> Result<Response<StartTaskResponse>, Status> {
                let lossy = self.seen.victim.get() == Some(&request.get_ref().worker_id);
                let task_id = request.get_ref().task_id.clone();
                let response = self.head.clone().start_task(request).await?;
                if lossy && response.get_ref().accepted
                    && self.seen.pass_start.get() != Some(&task_id)
                {
                    let stall = match self.fault {
                        ReplyFault::None
                        | ReplyFault::StallReport(_)
                        | ReplyFault::StallFetch
                        | ReplyFault::StallRegister(_) => {
                            return Ok(response);
                        }
                        ReplyFault::StallPoll => unreachable!("the victim never saw a lease"),
                        ReplyFault::Unavailable => false,
                        ReplyFault::StallStart => true,
                    };
                    if self.seen.lost_replies.fetch_add(1, Ordering::SeqCst) == 0 {
                        self.seen.fault_reached.notify_one();
                        self.seen.heartbeat_ack.notified().await;
                    }
                    if stall {
                        self.seen.stalled_task.set(task_id).unwrap();
                        return std::future::pending().await;
                    }
                    return Err(Status::unavailable("lost start acknowledgement"));
                }
                Ok(response)
            }

            async fn complete_task(
                &self,
                request: Request<CompleteTaskRequest>,
            ) -> Result<Response<CompleteTaskResponse>, Status> {
                let report = request.get_ref();
                self.report("CompleteTask", report.worker_id.clone(), report.task_id.clone(),
                    self.head.clone().complete_task(request)).await
            }

            async fn fail_task(
                &self,
                request: Request<FailTaskRequest>,
            ) -> Result<Response<FailTaskResponse>, Status> {
                let report = request.get_ref();
                self.report("FailTask", report.worker_id.clone(), report.task_id.clone(),
                    self.head.clone().fail_task(request)).await
            }

            async fn heartbeat(
                &self,
                request: Request<HeartbeatRequest>,
            ) -> Result<Response<HeartbeatResponse>, Status> {
                // Hold the victim's first pressure sample until after leasing.
                // Inject the start fault only after a real heartbeat.
                let victim = self.seen.victim.get() == Some(&request.get_ref().worker_id);
                if victim && !matches!(self.fault, ReplyFault::None)
                    && self.seen.lost_replies.load(Ordering::SeqCst) == 0
                {
                    self.seen.fault_reached.notified().await;
                }
                let draining = request.get_ref().running == 1 && request.get_ref().queued == 0;
                let response = self.head.clone().heartbeat(request).await?;
                if victim {
                    self.seen.heartbeats.fetch_add(1, Ordering::SeqCst);
                    self.seen.heartbeat_ack.notify_one();
                    if draining {
                        self.seen.draining.notify_one();
                    }
                }
                Ok(response)
            }

            async fn unregister_worker(
                &self,
                request: Request<UnregisterWorkerRequest>,
            ) -> Result<Response<UnregisterWorkerResponse>, Status> {
                let worker = request.get_ref().worker_id.clone();
                let action = if self.seen.victim.get() == Some(&worker) {
                    self.unregister
                } else {
                    Unregister::Forward
                };
                if !matches!(action, Unregister::Forward) {
                    self.seen.lost_unregisters.fetch_add(1, Ordering::SeqCst);
                    self.seen.heartbeats_at_unregister.get_or_init(|| {
                        self.seen.heartbeats.load(Ordering::SeqCst)
                    });
                }
                match action {
                    Unregister::Reject => return Err(Status::unavailable("unregister not delivered")),
                    Unregister::Stall(Delivery::BeforeHead) => return std::future::pending().await,
                    _ => {}
                }
                let response = self.head.clone().unregister_worker(request).await?;
                self.seen.unregistered.lock().unwrap().push(worker);
                if matches!(action, Unregister::Stall(Delivery::AfterHead)) {
                    return std::future::pending().await;
                }
                Ok(response)
            }
        }
    };
}

lossy_head!(
    put_object(PutObjectRequest) -> PutObjectResponse,
    submit_task(SubmitTaskRequest) -> SubmitTaskResponse,
    create_actor(CreateActorRequest) -> CreateActorResponse,
    submit_actor_task(SubmitActorTaskRequest) -> SubmitActorTaskResponse,
    list_replicas(ListReplicasRequest) -> ListReplicasResponse,
);

async fn counting_worker(url: &str, slots: u32) -> (Worker, Arc<AtomicUsize>) {
    let runs = Arc::new(AtomicUsize::new(0));
    let entered = runs.clone();
    let mut registry = TaskRegistry::new();
    registry
        .register_nullary("work", move || {
            entered.fetch_add(1, Ordering::SeqCst);
            41u64
        })
        .unwrap();
    let worker = Worker::connect(WorkerConfig::new(url, slots), registry)
        .await
        .unwrap();
    (worker, runs)
}

struct Cluster {
    url: String,
    fault: ReplyFault,
    client: Client,
    rpc: HeadClient<Channel>,
    seen: Arc<Observed>,
    _servers: JoinSet<()>,
}

impl Cluster {
    /// `serve` binds the address itself, so another test can take the port between
    /// our probe and its bind. Retry on a new port when that happens.
    async fn start_head() -> (String, HeadClient<Channel>, JoinSet<()>) {
        for _ in 0..10 {
            let probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = probe.local_addr().unwrap();
            drop(probe);
            let mut servers = JoinSet::new();
            servers.spawn(async move { mini_ray_head::serve(addr).await.unwrap() });
            let url = format!("http://{addr}");
            loop {
                let rpc = HeadClient::connect(url.clone()).await;
                // Check our head first. A successful connection may have reached
                // the server that took the port.
                if let Some(exit) = servers.try_join_next() {
                    eprintln!("head exited before startup, retrying: {exit:?}");
                    break;
                }
                if let Ok(rpc) = rpc {
                    return (url, rpc, servers);
                }
                sleep(Duration::from_millis(20)).await;
            }
        }
        panic!("head failed to start on 10 different ports");
    }

    async fn start(fault: ReplyFault, unregister: Unregister) -> Self {
        let (head_url, rpc, mut servers) = Self::start_head().await;
        let seen = Arc::new(Observed::default());
        let service = LossyHead {
            head: rpc.clone(),
            fault,
            seen: seen.clone(),
            unregister,
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let incoming = TcpIncoming::from_listener(listener, true, None).unwrap();
        servers.spawn(async move {
            Server::builder()
                .add_service(HeadServer::new(service))
                .serve_with_incoming(incoming)
                .await
                .unwrap();
        });
        let client = Client::connect(head_url).await.unwrap();
        Self {
            url,
            fault,
            client,
            rpc,
            seen,
            _servers: servers,
        }
    }

    async fn submit(&mut self, max_retries: u32) -> (String, ObjectRef<u64>) {
        let output = ObjectRef::<u64>::new(ObjectId::new());
        let response = self
            .rpc
            .submit_task(SubmitTaskRequest {
                function_id: "work".into(),
                output_id: output.id().to_string(),
                max_retries,
                ..Default::default()
            })
            .await
            .unwrap();
        (response.into_inner().task_id, output)
    }

    async fn run_victim(&self, outputs: &[ObjectRef<u64>]) -> Arc<AtomicUsize> {
        let (original, runs) = counting_worker(&self.url, outputs.len() as u32).await;
        let id = original.worker_id().to_string();
        self.seen.victim.set(id.clone()).unwrap();
        // Exercise the real heartbeat loop and unregister path on a start error.
        let error = timeout(Duration::from_secs(12), original.run())
            .await
            .unwrap_or_else(|_| panic!(
                "worker still running after 12s, accepted starts {}, heartbeats {}, handler calls {}",
                self.seen.lost_replies.load(Ordering::SeqCst),
                self.seen.heartbeats.load(Ordering::SeqCst),
                runs.load(Ordering::SeqCst)
            ))
            .unwrap_err();
        let (message, starts) = match self.fault {
            ReplyFault::Unavailable => ("lost start acknowledgement", outputs.len()),
            ReplyFault::StallStart => {
                assert!(self.seen.heartbeats.load(Ordering::SeqCst) >= 2);
                assert!(self.seen.stalled_task.get().is_some());
                ("StartTask timed out", 1)
            }
            ReplyFault::StallPoll => {
                assert!(self.seen.heartbeats.load(Ordering::SeqCst) >= 2);
                ("PollTask timed out", 1)
            }
            ReplyFault::None
            | ReplyFault::StallReport(_)
            | ReplyFault::StallFetch
            | ReplyFault::StallRegister(_) => {
                unreachable!("these tests run their own handlers")
            }
        };
        assert!(
            matches!(&error, MiniRayError::Transport(s) if s.contains(message)),
            "{error}"
        );
        assert_eq!(self.seen.lost_replies.load(Ordering::SeqCst), starts);
        assert_eq!(runs.load(Ordering::SeqCst), 0);
        let leases = self.seen.leases.lock().unwrap();
        assert_eq!(leases.len(), outputs.len());
        for output in outputs {
            assert!(leases.iter().any(|(worker, lease)| {
                worker == &id && lease.attempt == 0 && lease.output_id == output.id().to_string()
            }));
        }
        runs
    }

    async fn run_replacement(&self, retryable: Option<ObjectRef<u64>>) {
        let initial = self.seen.leases.lock().unwrap().clone();
        let (mut replacement, runs) = counting_worker(&self.url, initial.len() as u32).await;
        let id = replacement.worker_id().to_string();
        assert_ne!(self.seen.victim.get(), Some(&id));
        replacement.register().await.unwrap();
        let expected = usize::from(retryable.is_some());
        assert_eq!(replacement.poll_and_execute_once().await.unwrap(), expected);
        assert_eq!(replacement.poll_and_execute_once().await.unwrap(), 0);
        assert_eq!(runs.load(Ordering::SeqCst), expected);
        let leases = self.seen.leases.lock().unwrap().clone();
        assert_eq!(leases.len(), initial.len() + expected);
        if let Some(output) = retryable {
            let (_, first) = initial
                .iter()
                .find(|(_, lease)| lease.output_id == output.id().to_string())
                .unwrap();
            let (worker, retry) = &leases[initial.len()];
            assert_eq!((worker, retry.attempt), (&id, 1));
            assert_eq!(retry.task_id, first.task_id);
            assert_eq!(retry.output_id, first.output_id);
            assert_ne!(retry.assignment_id, first.assignment_id);
            assert_eq!(self.client.get(output).await.unwrap(), 41);
        }
    }
}

async fn lose_start_ack(max_retries: u32, fault: ReplyFault) {
    let mut cluster = Cluster::start(fault, Unregister::Forward).await;
    let (_, output) = cluster.submit(max_retries).await;
    let original_runs = cluster.run_victim(&[output]).await;
    let seen = &cluster.seen;
    assert_eq!(
        *seen.unregistered.lock().unwrap(),
        [seen.victim.get().unwrap().clone()]
    );
    cluster
        .run_replacement((max_retries > 0).then_some(output))
        .await;
    assert_eq!(original_runs.load(Ordering::SeqCst), 0);
    if max_retries == 0 {
        let error = cluster.client.get(output).await.unwrap_err();
        assert!(
            matches!(&error, MiniRayError::TaskFailed(s) if s.contains("worker unregistered")),
            "{error:?}"
        );
    }
}

#[tokio::test]
async fn lost_start_ack_retries_on_another_worker() {
    timeout(LIMIT, lose_start_ack(1, ReplyFault::Unavailable))
        .await
        .unwrap();
}

#[tokio::test]
async fn lost_start_ack_without_retries_fails_the_task() {
    timeout(LIMIT, lose_start_ack(0, ReplyFault::Unavailable))
        .await
        .unwrap();
}

#[tokio::test]
async fn stalled_start_ack_times_out_and_unregisters() {
    timeout(LIMIT, lose_start_ack(1, ReplyFault::StallStart))
        .await
        .unwrap();
}

#[tokio::test]
async fn stalled_start_ack_without_retries_fails_the_task() {
    timeout(LIMIT, lose_start_ack(0, ReplyFault::StallStart))
        .await
        .unwrap();
}

#[tokio::test]
async fn stalled_start_ack_drains_previously_acknowledged_work() {
    timeout(LIMIT, async {
        let mut cluster = Cluster::start(ReplyFault::StallStart, Unregister::Forward).await;
        let (first_id, first) = cluster.submit(0).await;
        let (second_id, second) = cluster.submit(1).await;
        cluster.seen.pass_start.set(first_id).unwrap();

        // Keep the acknowledged handler running beyond the second start's deadline.
        let (release, wait) = std::sync::mpsc::channel();
        let wait = Mutex::new(wait);
        let mut registry = TaskRegistry::new();
        registry
            .register_nullary("work", move || {
                wait.lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(8))
                    .unwrap();
                17u64
            })
            .unwrap();
        let mut config = WorkerConfig::new(&cluster.url, 2);
        config.start_task_timeout = Duration::from_secs(1);
        config.heartbeat_interval = Duration::from_millis(100);
        let worker = Worker::connect(config, registry).await.unwrap();
        cluster
            .seen
            .victim
            .set(worker.worker_id().to_string())
            .unwrap();

        let (result, ()) = tokio::join!(worker.run(), async {
            // Only the timeout clears the second queued lease while the first
            // handler is still running. The default five-second wait is too long.
            timeout(Duration::from_secs(4), cluster.seen.draining.notified())
                .await
                .expect("worker did not drain the batch at the configured deadline");
            assert_eq!(cluster.seen.stalled_task.get(), Some(&second_id));
            release.send(()).unwrap();
        });
        let error = result.unwrap_err();
        assert!(
            matches!(&error, MiniRayError::Transport(s) if s.contains("StartTask timed out")),
            "{error}"
        );
        assert_eq!(cluster.client.get(first).await.unwrap(), 17);
        cluster.run_replacement(Some(second)).await;
    })
    .await
    .expect("worker did not drain the batch");
}

#[tokio::test]
async fn stalled_poll_reply_times_out_and_unregisters() {
    timeout(LIMIT, lose_start_ack(1, ReplyFault::StallPoll))
        .await
        .unwrap();
}

/// Stealing skips a worker that holds a single lease, so a healthy worker can
/// only run this task after the stalled one gives it up.
#[tokio::test]
async fn stalled_poll_reply_frees_the_task_for_a_healthy_worker() {
    timeout(LIMIT, async {
        let mut cluster = Cluster::start(ReplyFault::StallPoll, Unregister::Forward).await;
        let (_, output) = cluster.submit(1).await;
        let mut config = WorkerConfig::new(&cluster.url, 1);
        config.poll_task_timeout = Duration::from_secs(1);
        let stalled = Worker::connect(config, TaskRegistry::new()).await.unwrap();
        cluster
            .seen
            .victim
            .set(stalled.worker_id().to_string())
            .unwrap();
        let mut workers = JoinSet::new();
        workers.spawn(stalled.run());
        while cluster.seen.lost_replies.load(Ordering::SeqCst) == 0 {
            sleep(Duration::from_millis(20)).await;
        }

        let (healthy, runs) = counting_worker(&cluster.url, 1).await;
        workers.spawn(healthy.run());
        // The default five-second deadline is too long for this wait.
        let value = cluster.client.wait(output, Duration::from_secs(4)).await;
        assert_eq!(value.unwrap(), 41);
        assert_eq!(runs.load(Ordering::SeqCst), 1);
        let error = workers.join_next().await.unwrap().unwrap().unwrap_err();
        assert!(
            matches!(&error, MiniRayError::Transport(s) if s.contains("PollTask timed out after 1s")),
            "{error}"
        );
    })
    .await
    .expect("healthy worker did not take over");
}

async fn recover_on_heartbeat_expiry(fault: ReplyFault) {
    timeout(Duration::from_secs(35), async {
        let mut cluster = Cluster::start(fault, Unregister::Reject).await;
        let (retry_id, retryable) = cluster.submit(1).await;
        let (failed_id, exhausted) = cluster.submit(0).await;
        let original_runs = cluster.run_victim(&[retryable, exhausted]).await;
        let seen = &cluster.seen;
        assert_eq!(seen.lost_unregisters.load(Ordering::SeqCst), 1);
        assert!(seen.unregistered.lock().unwrap().is_empty());

        if let ReplyFault::StallStart = fault {
            // The first start stalled. The rest of the batch stays unstarted.
            assert_eq!(seen.stalled_task.get(), Some(&retry_id));
        }
        // Unregister must have left both outputs pending.
        for output in [retryable, exhausted] {
            let error = cluster
                .rpc
                .get_object(GetObjectRequest {
                    object_id: output.id().to_string(),
                })
                .await
                .unwrap_err();
            assert_eq!(error.code(), tonic::Code::NotFound, "{error}");
        }

        // PollTask also triggers cleanup. Wait for background expiry through
        // GetObject alone before connecting a replacement.
        let error = cluster.client.wait(exhausted, LIMIT).await.unwrap_err();
        assert!(
            matches!(&error, MiniRayError::TaskFailed(s)
                if s.contains("worker heartbeat expired") && s.contains(&failed_id)),
            "{error:?}"
        );

        cluster.run_replacement(Some(retryable)).await;
        assert_eq!(original_runs.load(Ordering::SeqCst), 0);
    })
    .await
    .expect("recovery did not finish");
}

#[tokio::test]
async fn lost_start_ack_and_failed_unregister_recover_on_heartbeat_expiry() {
    recover_on_heartbeat_expiry(ReplyFault::Unavailable).await;
}

#[tokio::test]
async fn stalled_start_ack_and_failed_unregister_recover_on_heartbeat_expiry() {
    recover_on_heartbeat_expiry(ReplyFault::StallStart).await;
}

#[tokio::test]
async fn stalled_poll_reply_and_failed_unregister_recover_on_heartbeat_expiry() {
    recover_on_heartbeat_expiry(ReplyFault::StallPoll).await;
}
