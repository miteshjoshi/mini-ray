//! Drop the reply to an accepted `StartTask`. The worker cannot tell whether
//! it owns the task, so it must not run the handler.
use mini_ray_client::Client;
use mini_ray_core::{MiniRayError, ObjectId, ObjectRef};
use mini_ray_head::HeadService;
use mini_ray_proto::miniray::v1::{
    head_client::HeadClient,
    head_server::{Head, HeadServer},
    *,
};
use mini_ray_runtime::TaskRegistry;
use mini_ray_worker::{Worker, WorkerConfig};
use std::net::TcpListener;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex, OnceLock,
};
use std::time::Duration;
use tokio::task::JoinSet;
use tokio::time::{sleep, timeout};
use tonic::{transport::Server, Request, Response, Status};

const LIMIT: Duration = Duration::from_secs(20);

#[derive(Default)]
struct Observed {
    victim: OnceLock<String>,
    leases: Mutex<Vec<(String, TaskLease)>>,
    lost_replies: AtomicUsize,
    unregistered: Mutex<Vec<String>>,
}

/// Forwards every call to a real head and replaces one worker's accepted
/// start replies with `UNAVAILABLE`.
#[derive(Clone)]
struct LossyHead {
    head: HeadService,
    seen: Arc<Observed>,
}

macro_rules! lossy_head {
    ($($method:ident($req:ident) -> $res:ident),* $(,)?) => {
        #[tonic::async_trait]
        impl Head for LossyHead {
            $(
                async fn $method(&self, request: Request<$req>) -> Result<Response<$res>, Status> {
                    self.head.$method(request).await
                }
            )*

            async fn poll_task(
                &self,
                request: Request<PollTaskRequest>,
            ) -> Result<Response<PollTaskResponse>, Status> {
                let worker = request.get_ref().worker_id.clone();
                let response = self.head.poll_task(request).await?;
                let leases = response.get_ref().tasks.iter().cloned();
                self.seen
                    .leases
                    .lock()
                    .unwrap()
                    .extend(leases.map(|lease| (worker.clone(), lease)));
                Ok(response)
            }

            async fn start_task(
                &self,
                request: Request<StartTaskRequest>,
            ) -> Result<Response<StartTaskResponse>, Status> {
                let lossy = self.seen.victim.get() == Some(&request.get_ref().worker_id);
                let response = self.head.start_task(request).await?;
                if lossy && response.get_ref().accepted {
                    self.seen.lost_replies.fetch_add(1, Ordering::SeqCst);
                    return Err(Status::unavailable("lost start acknowledgement"));
                }
                Ok(response)
            }

            async fn unregister_worker(
                &self,
                request: Request<UnregisterWorkerRequest>,
            ) -> Result<Response<UnregisterWorkerResponse>, Status> {
                let worker = request.get_ref().worker_id.clone();
                let response = self.head.unregister_worker(request).await?;
                self.seen.unregistered.lock().unwrap().push(worker);
                Ok(response)
            }
        }
    };
}

lossy_head!(
    register_worker(RegisterWorkerRequest) -> RegisterWorkerResponse,
    heartbeat(HeartbeatRequest) -> HeartbeatResponse,
    put_object(PutObjectRequest) -> PutObjectResponse,
    get_object(GetObjectRequest) -> GetObjectResponse,
    submit_task(SubmitTaskRequest) -> SubmitTaskResponse,
    create_actor(CreateActorRequest) -> CreateActorResponse,
    submit_actor_task(SubmitActorTaskRequest) -> SubmitActorTaskResponse,
    complete_task(CompleteTaskRequest) -> CompleteTaskResponse,
    fail_task(FailTaskRequest) -> FailTaskResponse,
    list_replicas(ListReplicasRequest) -> ListReplicasResponse,
);

async fn counting_worker(url: &str) -> (Worker, Arc<AtomicUsize>) {
    let runs = Arc::new(AtomicUsize::new(0));
    let entered = runs.clone();
    let mut registry = TaskRegistry::new();
    registry
        .register_nullary("work", move || {
            entered.fetch_add(1, Ordering::SeqCst);
            41u64
        })
        .unwrap();
    let worker = Worker::connect(WorkerConfig::new(url, 1), registry)
        .await
        .unwrap();
    (worker, runs)
}

async fn lose_start_ack(max_retries: u32) {
    let address = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let url = format!("http://{address}");
    let seen = Arc::new(Observed::default());
    let service = LossyHead {
        head: HeadService::with_defaults(),
        seen: seen.clone(),
    };
    let mut server = JoinSet::new();
    server.spawn(async move {
        Server::builder()
            .add_service(HeadServer::new(service))
            .serve(address)
            .await
            .unwrap();
    });
    let client = loop {
        if let Ok(client) = Client::connect(&url).await {
            break client;
        }
        sleep(Duration::from_millis(20)).await;
    };

    let output = ObjectRef::<u64>::new(ObjectId::new());
    HeadClient::connect(url.clone())
        .await
        .unwrap()
        .submit_task(SubmitTaskRequest {
            function_id: "work".into(),
            output_id: output.id().to_string(),
            max_retries,
            ..Default::default()
        })
        .await
        .unwrap();

    // Use the production run loop so its unregister call is part of the test.
    let (original, original_runs) = counting_worker(&url).await;
    let original_id = original.worker_id().to_string();
    seen.victim.set(original_id.clone()).unwrap();
    let error = original.run().await.unwrap_err();
    assert!(
        error.to_string().contains("lost start acknowledgement"),
        "{error}"
    );
    assert_eq!(seen.lost_replies.load(Ordering::SeqCst), 1);
    assert_eq!(original_runs.load(Ordering::SeqCst), 0);
    assert_eq!(*seen.unregistered.lock().unwrap(), [original_id.clone()]);

    let (mut replacement, replacement_runs) = counting_worker(&url).await;
    let replacement_id = replacement.worker_id().to_string();
    replacement.register().await.unwrap();
    let expected = max_retries as usize;
    assert_eq!(replacement.poll_and_execute_once().await.unwrap(), expected);
    assert_eq!(replacement.poll_and_execute_once().await.unwrap(), 0);
    assert_eq!(replacement_runs.load(Ordering::SeqCst), expected);
    assert_eq!(original_runs.load(Ordering::SeqCst), 0);

    let leases = seen.leases.lock().unwrap().clone();
    assert_eq!(leases.len(), 1 + expected);
    let (worker, first) = &leases[0];
    assert_eq!((worker, first.attempt), (&original_id, 0));
    if let Some((worker, retry)) = leases.get(1) {
        assert_eq!((worker, retry.attempt), (&replacement_id, 1));
        assert_eq!(retry.task_id, first.task_id);
        assert_eq!(retry.output_id, first.output_id);
        assert_ne!(retry.assignment_id, first.assignment_id);
        assert_eq!(client.get(output).await.unwrap(), 41);
    } else {
        let error = client.get(output).await.unwrap_err();
        assert!(
            matches!(&error, MiniRayError::TaskFailed(s) if s.contains("worker unregistered")),
            "{error:?}"
        );
    }
}

#[tokio::test]
async fn lost_start_ack_retries_on_another_worker() {
    timeout(LIMIT, lose_start_ack(1)).await.unwrap();
}

#[tokio::test]
async fn lost_start_ack_without_retries_fails_the_task() {
    timeout(LIMIT, lose_start_ack(0)).await.unwrap();
}
