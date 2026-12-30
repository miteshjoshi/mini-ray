//! Forward actual worker RPCs to the same head. Replace one accepted start
//! response with UNAVAILABLE after recording the head's decision.
use super::*;
use mini_ray_runtime::TaskRegistry;
use mini_ray_worker::{Worker, WorkerConfig};
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio_stream::wrappers::TcpListenerStream;

#[derive(Clone)]
struct Wire(Arc<Mutex<Option<Run>>>);

impl Wire {
    async fn run(&self) -> tokio::sync::MappedMutexGuard<'_, Run> {
        tokio::sync::MutexGuard::map(self.0.lock().await, |r| r.as_mut().unwrap())
    }
}

impl Run {
    fn wid(&self, id: &str) -> usize {
        self.workers
            .iter()
            .position(|w| w.to_string() == id)
            .unwrap()
            + 1
    }
    fn tid(&self, id: &str) -> usize {
        self.jobs.iter().position(|t| t.to_string() == id).unwrap() + 1
    }
}

macro_rules! service {
    ($($method:ident($req:ident) -> $res:ident),*) => {
        #[tonic::async_trait]
        impl Head for Wire {
            $(
                async fn $method(&self,request:Request<$req>)->Result<Response<$res>,Status>{
                    self.run().await.head.$method(request).await
                }
            )*

            async fn poll_task(&self,request:Request<PollTaskRequest>)->Result<Response<PollTaskResponse>,Status>{
                let mut r=self.run().await;
                let w=r.wid(&request.get_ref().worker_id);
                assert_eq!(request.get_ref().capacity,1);
                let result=r.head.poll_task(request).await?;
                let leases=&result.get_ref().tasks;
                assert!(leases.len()<=1);
                r.record_poll(w,leases.first()).await;
                Ok(result)
            }

            async fn start_task(&self,request:Request<StartTaskRequest>)->Result<Response<StartTaskResponse>,Status>{
                let mut r=self.run().await;
                let m=request.get_ref();
                let (w,t,a)=(r.wid(&m.worker_id),r.tid(&m.task_id),m.assignment_id);
                let response=r.head.start_task(request).await?;
                let accepted=response.get_ref().accepted;
                r.emit("Start", json!({"w":w,"t":t,"a":a,"accepted":accepted})).await;
                if w==1 && accepted {return Err(Status::unavailable("lost start acknowledgement"));}
                Ok(response)
            }

            async fn unregister_worker(&self,request:Request<UnregisterWorkerRequest>)->Result<Response<UnregisterWorkerResponse>,Status>{
                let mut r=self.run().await;
                let w=r.wid(&request.get_ref().worker_id);
                let response=r.head.unregister_worker(request).await?;
                r.emit("Lose",json!({"w":w,"cause":"unregister"})).await;
                Ok(response)
            }

            async fn complete_task(&self,request:Request<CompleteTaskRequest>)->Result<Response<CompleteTaskResponse>,Status>{
                let mut r=self.run().await;
                let m=request.get_ref();
                let (w,t,a)=(r.wid(&m.worker_id),r.tid(&m.task_id),m.assignment_id);
                let output=r.output(&m.output_id);
                let result=r.head.complete_task(request).await;
                r.emit("Report",json!({"w":w,"t":t,"a":a,"success":true,"output":output,"accepted":result.is_ok()})).await;
                result
            }
        }
    };
}
service!(
    register_worker(RegisterWorkerRequest) -> RegisterWorkerResponse,
    heartbeat(HeartbeatRequest) -> HeartbeatResponse,
    get_object(GetObjectRequest) -> GetObjectResponse,
    put_object(PutObjectRequest) -> PutObjectResponse,
    submit_task(SubmitTaskRequest) -> SubmitTaskResponse,
    submit_actor_task(SubmitActorTaskRequest) -> SubmitActorTaskResponse,
    create_actor(CreateActorRequest) -> CreateActorResponse,
    fail_task(FailTaskRequest) -> FailTaskResponse,
    list_replicas(ListReplicasRequest) -> ListReplicasResponse
);

async fn worker(endpoint: &str, entries: Arc<AtomicUsize>) -> Worker {
    let mut registry = TaskRegistry::new();
    registry
        .register_nullary("work", move || {
            entries.fetch_add(1, Ordering::SeqCst);
            41u64
        })
        .unwrap();
    let mut config = WorkerConfig::new(endpoint.to_owned(), 2);
    config.poll_capacity = 1;
    Worker::connect(config, registry).await.unwrap()
}

async fn lost_ack(name: &str, budget: u32) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let wire = Wire(Arc::new(Mutex::new(None)));
    let server = tokio::spawn(
        Server::builder()
            .add_service(HeadServer::new(wire.clone()))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    let first = Arc::new(AtomicUsize::new(0));
    let second = Arc::new(AtomicUsize::new(0));
    let original = worker(&endpoint, first.clone()).await;
    let mut replacement = worker(&endpoint, second.clone()).await;
    let mut run = Run::configured(
        name,
        vec![original.worker_id(), replacement.worker_id()],
        1,
        0,
        budget,
        0,
        false,
    )
    .await;
    run.submit().await;
    *wire.0.lock().await = Some(run);
    // Worker::run re-registers the original, receives the RPC error, then
    // unregisters before returning. Neither registration changes the leases.
    let err = original.run().await.unwrap_err();
    assert!(
        err.to_string().contains("lost start acknowledgement"),
        "{err}"
    );
    assert_eq!(first.load(Ordering::SeqCst), 0);
    replacement.register().await.unwrap();
    assert_eq!(
        replacement.poll_and_execute_once().await.unwrap(),
        budget as usize
    );
    assert_eq!(second.load(Ordering::SeqCst), budget as usize);
    let r = wire.0.lock().await.take().unwrap();
    let output = r
        .head
        .get_object(Request::new(GetObjectRequest {
            object_id: r.outputs[0].to_string(),
        }))
        .await;
    if budget == 0 {
        assert_eq!(output.unwrap_err().code(), tonic::Code::FailedPrecondition);
    } else {
        assert_eq!(output.unwrap().into_inner().data, 41u64.to_le_bytes());
    }
    r.finish();
    server.abort();
    let _ = server.await;
}

#[tokio::test]
async fn accepted_start_without_acknowledgement() {
    tokio::time::timeout(Duration::from_secs(20), async {
        lost_ack("lost_ack_retry", 1).await;
        lost_ack("lost_ack_zero", 0).await;
    })
    .await
    .unwrap();
}
