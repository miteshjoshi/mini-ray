//! Head-node service wiring.

use mini_ray_core::{ActorId, ActorSpec, MiniRayError, ObjectId, TaskId, TaskSpec, WorkerId};
use mini_ray_object_store::InMemoryObjectStore;
use mini_ray_proto::miniray::v1::{
    head_server::{Head, HeadServer},
    CompleteTaskRequest, CompleteTaskResponse, CreateActorRequest, CreateActorResponse,
    FailTaskRequest, FailTaskResponse, GetObjectRequest, GetObjectResponse, HeartbeatRequest,
    HeartbeatResponse, ListReplicasRequest, ListReplicasResponse, PollTaskRequest,
    PollTaskResponse, PutObjectRequest, PutObjectResponse, RegisterWorkerRequest,
    RegisterWorkerResponse, ReplicaEntry, ReplicaReport, ReplicaStatus, StartTaskRequest,
    StartTaskResponse, SubmitActorTaskRequest, SubmitActorTaskResponse, SubmitTaskRequest,
    SubmitTaskResponse, TaskLease, UnregisterWorkerRequest, UnregisterWorkerResponse,
};
use mini_ray_scheduler::{ResourcePressure, Scheduler, WorkerExpiry, WorkerResourceUsage};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
use tonic::transport::Server;
use tonic::{Request, Response, Status};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetadataCleanupReport {
    pub tasks_removed: usize,
    pub actor_task_metadata_removed: usize,
    pub objects_removed: usize,
}

#[derive(Debug, Clone)]
pub struct HeadService {
    object_store: InMemoryObjectStore,
    state: Arc<Mutex<HeadState>>,
}

// A poll must see the whole actor submission or recovery, including lease metadata.
#[derive(Debug)]
struct HeadState {
    scheduler: Scheduler,
    actors: HashMap<ActorId, ActorRecord>,
    actor_tasks: HashMap<TaskId, ActorTaskLeaseMeta>,
    replicas: HashMap<WorkerId, Vec<ReplicaReport>>,
}

#[derive(Debug, Clone)]
struct ActorRecord {
    spec: ActorSpec,
    state: ActorState,
    next_actor_sequence: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ActorState {
    Alive { restarts: u32 },
    Failed(String),
}

#[derive(Debug, Clone)]
struct ActorTaskLeaseMeta {
    actor_id: ActorId,
    actor_type: String,
    method_id: String,
    dependencies: Vec<ObjectId>,
    constructor_dependencies: Vec<ObjectId>,
}

impl HeadService {
    pub fn new(object_store: InMemoryObjectStore, scheduler: Scheduler) -> Self {
        Self {
            object_store,
            state: Arc::new(Mutex::new(HeadState {
                scheduler,
                actors: HashMap::new(),
                actor_tasks: HashMap::new(),
                replicas: HashMap::new(),
            })),
        }
    }

    pub fn with_defaults() -> Self {
        Self::new(InMemoryObjectStore::new(), Scheduler::default())
    }

    pub fn object_store(&self) -> InMemoryObjectStore {
        self.object_store.clone()
    }

    pub async fn actor_count(&self) -> usize {
        self.state.lock().await.actors.len()
    }

    /// Returns scheduler retry/failure decisions; actor recovery may fail additional tasks.
    pub async fn cleanup_expired_workers(&self) -> Vec<WorkerExpiry> {
        let mut state = self.state.lock().await;
        let expiries = state.scheduler.expire_workers();
        for expiry in &expiries {
            state.recover_actors(expiry, "worker heartbeat expired");
        }
        expiries
    }

    pub async fn cleanup_terminal_metadata(
        &self,
        retain_terminal_tasks: usize,
    ) -> MetadataCleanupReport {
        let mut state = self.state.lock().await;
        let cleaned_tasks = state
            .scheduler
            .cleanup_terminal_tasks(retain_terminal_tasks);

        let mut actor_task_metadata_removed = 0;
        {
            let actor_tasks = &mut state.actor_tasks;
            for cleaned in &cleaned_tasks {
                if actor_tasks.remove(&cleaned.task_id).is_some() {
                    actor_task_metadata_removed += 1;
                }
            }
        }

        let mut objects_removed = 0;
        for object_id in cleaned_tasks.iter().filter_map(|cleaned| cleaned.output_id) {
            if self.object_store.delete(object_id).await {
                objects_removed += 1;
            }
        }

        MetadataCleanupReport {
            tasks_removed: cleaned_tasks.len(),
            actor_task_metadata_removed,
            objects_removed,
        }
    }

    async fn remove_worker(&self, worker_id: WorkerId, reason: String) {
        let mut state = self.state.lock().await;
        if let Some(expiry) = state.scheduler.remove_worker(worker_id, reason) {
            state.recover_actors(&expiry, "worker unregistered");
        }
    }

    /// Registry view for one model (or all models when `model` is empty). A replica whose
    /// actor the head has already failed is reported as failed even if its worker's last
    /// snapshot still said ready.
    pub async fn list_replicas_for(&self, model: &str) -> Vec<ReplicaEntry> {
        let state = self.state.lock().await;
        let snapshots = state.replicas.clone();
        let actors = &state.actors;
        let mut entries: Vec<ReplicaEntry> = snapshots
            .into_iter()
            .flat_map(|(worker_id, reports)| {
                reports.into_iter().map(move |report| (worker_id, report))
            })
            .filter(|(_, report)| model.is_empty() || report.model == model)
            .map(|(worker_id, mut report)| {
                let actor_failed = ActorId::from_string(&report.actor_id)
                    .ok()
                    .and_then(|actor_id| actors.get(&actor_id))
                    .is_some_and(|actor| matches!(actor.state, ActorState::Failed(_)));
                if actor_failed {
                    report.status = ReplicaStatus::Failed as i32;
                }
                ReplicaEntry {
                    worker_id: worker_id.to_string(),
                    report: Some(report),
                }
            })
            .collect();
        entries.sort_by(|a, b| {
            let key = |entry: &ReplicaEntry| entry.report.as_ref().map(|r| r.actor_id.clone());
            key(a).cmp(&key(b))
        });
        entries
    }
}

impl HeadState {
    fn recover_actors(&mut self, expiry: &WorkerExpiry, reason: &str) {
        self.replicas.remove(&expiry.worker_id);
        let mut failed_actors = Vec::new();
        for id in &expiry.released_actors {
            let Some(actor) = self.actors.get_mut(id) else {
                continue;
            };
            if let ActorState::Alive { restarts } = &mut actor.state {
                if *restarts < actor.spec.max_restarts {
                    *restarts += 1;
                } else {
                    actor.state = ActorState::Failed(format!(
                        "actor {id} failed after exhausting {} restarts: {reason}",
                        actor.spec.max_restarts
                    ));
                    for input in &actor.spec.constructor_dependencies {
                        self.scheduler.release_object(*input);
                    }
                    failed_actors.push(*id);
                }
            }
        }

        if failed_actors.is_empty() {
            return;
        }

        let failed_task_ids: Vec<TaskId> = self
            .actor_tasks
            .iter()
            .filter_map(|(task_id, meta)| {
                if failed_actors.contains(&meta.actor_id) {
                    Some(*task_id)
                } else {
                    None
                }
            })
            .collect();

        self.scheduler.fail_tasks(
            &failed_task_ids,
            "actor restart budget exhausted".to_string(),
        );
    }
}

fn spawn_liveness_loop(service: HeadService, interval: Duration) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(interval);
        loop {
            interval.tick().await;
            service.cleanup_expired_workers().await;
        }
    })
}

pub async fn serve(bind: SocketAddr) -> Result<(), tonic::transport::Error> {
    let service = HeadService::with_defaults();
    let cleanup_task = spawn_liveness_loop(service.clone(), Duration::from_secs(1));
    let result = Server::builder()
        .add_service(HeadServer::new(service))
        .serve(bind)
        .await;
    cleanup_task.abort();
    result
}

#[tonic::async_trait]
impl Head for HeadService {
    async fn put_object(
        &self,
        request: Request<PutObjectRequest>,
    ) -> std::result::Result<Response<PutObjectResponse>, Status> {
        let request = request.into_inner();
        let object_id = parse_object_id(&request.object_id)?;

        let mut state = self.state.lock().await;
        self.object_store.put_bytes(object_id, request.data).await;
        state.scheduler.object_available(object_id);

        Ok(Response::new(PutObjectResponse {
            object_id: object_id.to_string(),
        }))
    }

    async fn get_object(
        &self,
        request: Request<GetObjectRequest>,
    ) -> std::result::Result<Response<GetObjectResponse>, Status> {
        let object_id = parse_object_id(&request.into_inner().object_id)?;
        let data = match self.object_store.get_bytes(object_id).await {
            Ok(data) => data,
            Err(MiniRayError::MissingObject(_)) => {
                if let Some((task_id, error)) =
                    self.state.lock().await.scheduler.output_failure(object_id)
                {
                    return Err(Status::failed_precondition(format!(
                        "object {object_id} is unavailable because task {task_id} failed: {error}"
                    )));
                }
                return Err(status_from_error(MiniRayError::MissingObject(object_id)));
            }
            Err(error) => return Err(status_from_error(error)),
        };

        Ok(Response::new(GetObjectResponse {
            object_id: object_id.to_string(),
            data,
        }))
    }

    async fn submit_task(
        &self,
        request: Request<SubmitTaskRequest>,
    ) -> std::result::Result<Response<SubmitTaskResponse>, Status> {
        let request = request.into_inner();
        let output_id = parse_object_id(&request.output_id)?;
        let dependencies = parse_object_ids(request.dependencies)?;
        let mut spec = TaskSpec::new(request.function_id, dependencies, output_id);
        spec.max_retries = request.max_retries;
        let task_id = spec.task_id;

        self.state
            .lock()
            .await
            .scheduler
            .submit(spec)
            .map_err(status_from_error)?;

        Ok(Response::new(SubmitTaskResponse {
            task_id: task_id.to_string(),
            output_id: output_id.to_string(),
        }))
    }

    async fn create_actor(
        &self,
        request: Request<CreateActorRequest>,
    ) -> std::result::Result<Response<CreateActorResponse>, Status> {
        let request = request.into_inner();
        let actor_id = parse_actor_id(&request.actor_id)?;
        let constructor_dependencies = parse_object_ids(request.constructor_dependencies)?;
        let spec = ActorSpec {
            actor_id,
            actor_type: request.actor_type,
            constructor_dependencies,
            max_restarts: request.max_restarts,
        };

        let mut state = self.state.lock().await;
        if state.actors.contains_key(&actor_id) {
            return Err(Status::already_exists(format!(
                "actor {actor_id} already exists"
            )));
        }
        // The worker fetches these on every method, including after a restart.
        // Keep one reference even between calls, until the actor permanently fails.
        for input in &spec.constructor_dependencies {
            state.scheduler.retain_object(*input);
        }
        state.actors.insert(
            actor_id,
            ActorRecord {
                spec,
                state: ActorState::Alive { restarts: 0 },
                next_actor_sequence: 0,
            },
        );

        Ok(Response::new(CreateActorResponse {
            actor_id: actor_id.to_string(),
        }))
    }

    async fn submit_actor_task(
        &self,
        request: Request<SubmitActorTaskRequest>,
    ) -> std::result::Result<Response<SubmitActorTaskResponse>, Status> {
        let request = request.into_inner();
        let actor_id = parse_actor_id(&request.actor_id)?;
        let output_id = parse_object_id(&request.output_id)?;
        let method_dependencies = parse_object_ids(request.dependencies)?;
        let mut state = self.state.lock().await;
        let actor = state
            .actors
            .get_mut(&actor_id)
            .ok_or_else(|| Status::not_found(format!("actor {actor_id} was not found")))?;
        if let ActorState::Failed(error) = &actor.state {
            return Err(Status::failed_precondition(error.clone()));
        }
        let actor_sequence = actor.next_actor_sequence;
        actor.next_actor_sequence += 1;
        let actor_type = actor.spec.actor_type.clone();
        let constructor_dependencies = actor.spec.constructor_dependencies.clone();
        let mut scheduling_dependencies = method_dependencies.clone();
        scheduling_dependencies.extend(constructor_dependencies.iter().copied());
        let mut spec = TaskSpec::new(
            format!("actor:{actor_id}:{actor_type}:{}", request.method_id),
            scheduling_dependencies,
            output_id,
        );
        spec.actor_id = Some(actor_id);
        spec.actor_sequence = Some(actor_sequence);
        spec.max_retries = request.max_retries;
        let task_id = spec.task_id;

        let actor_task = ActorTaskLeaseMeta {
            actor_id,
            actor_type,
            method_id: request.method_id,
            dependencies: method_dependencies,
            constructor_dependencies,
        };

        state.scheduler.submit(spec).map_err(status_from_error)?;
        state.actor_tasks.insert(task_id, actor_task);

        Ok(Response::new(SubmitActorTaskResponse {
            task_id: task_id.to_string(),
            output_id: output_id.to_string(),
        }))
    }

    async fn register_worker(
        &self,
        request: Request<RegisterWorkerRequest>,
    ) -> std::result::Result<Response<RegisterWorkerResponse>, Status> {
        let request = request.into_inner();
        let worker_id = parse_worker_id(&request.worker_id)?;
        self.state
            .lock()
            .await
            .scheduler
            .register_worker(worker_id, request.slots as usize);

        Ok(Response::new(RegisterWorkerResponse {
            worker_id: worker_id.to_string(),
        }))
    }

    async fn unregister_worker(
        &self,
        request: Request<UnregisterWorkerRequest>,
    ) -> std::result::Result<Response<UnregisterWorkerResponse>, Status> {
        let worker_id = parse_worker_id(&request.into_inner().worker_id)?;
        self.remove_worker(worker_id, "worker unregistered".to_string())
            .await;

        Ok(Response::new(UnregisterWorkerResponse {}))
    }

    async fn poll_task(
        &self,
        request: Request<PollTaskRequest>,
    ) -> std::result::Result<Response<PollTaskResponse>, Status> {
        let request = request.into_inner();
        let worker_id = parse_worker_id(&request.worker_id)?;
        self.cleanup_expired_workers().await;
        let mut state = self.state.lock().await;
        let leased_specs = state
            .scheduler
            .lease_tasks(worker_id, request.capacity as usize)
            .map_err(status_from_error)?;
        let mut tasks = Vec::with_capacity(leased_specs.len());
        for spec in leased_specs {
            let actor_meta = state.actor_tasks.get(&spec.task_id).cloned();
            tasks.push(task_lease_from_spec(spec, actor_meta));
        }

        Ok(Response::new(PollTaskResponse { tasks }))
    }

    async fn start_task(
        &self,
        request: Request<StartTaskRequest>,
    ) -> std::result::Result<Response<StartTaskResponse>, Status> {
        let request = request.into_inner();
        let worker = parse_worker_id(&request.worker_id)?;
        let task = parse_task_id(&request.task_id)?;
        // A lost lease is an expected outcome of work stealing.
        let accepted = self
            .state
            .lock()
            .await
            .scheduler
            .mark_running(worker, task, request.assignment_id)
            .is_ok();
        Ok(Response::new(StartTaskResponse { accepted }))
    }

    async fn complete_task(
        &self,
        request: Request<CompleteTaskRequest>,
    ) -> std::result::Result<Response<CompleteTaskResponse>, Status> {
        let request = request.into_inner();
        let worker_id = parse_worker_id(&request.worker_id)?;
        let task_id = parse_task_id(&request.task_id)?;
        let output_id = parse_object_id(&request.output_id)?;

        let mut state = self.state.lock().await;
        state
            .scheduler
            .validate_completion(worker_id, task_id, request.assignment_id, output_id)
            .map_err(status_from_error)?;
        self.object_store.put_bytes(output_id, request.data).await;
        state
            .scheduler
            .complete(worker_id, task_id, request.assignment_id, output_id)
            .map_err(status_from_error)?;

        Ok(Response::new(CompleteTaskResponse {}))
    }

    async fn fail_task(
        &self,
        request: Request<FailTaskRequest>,
    ) -> std::result::Result<Response<FailTaskResponse>, Status> {
        let request = request.into_inner();
        let worker_id = parse_worker_id(&request.worker_id)?;
        let task_id = parse_task_id(&request.task_id)?;

        self.state
            .lock()
            .await
            .scheduler
            .fail(worker_id, task_id, request.assignment_id, request.error)
            .map_err(status_from_error)?;

        Ok(Response::new(FailTaskResponse {}))
    }

    async fn heartbeat(
        &self,
        request: Request<HeartbeatRequest>,
    ) -> std::result::Result<Response<HeartbeatResponse>, Status> {
        let request = request.into_inner();
        let worker_id = parse_worker_id(&request.worker_id)?;
        let mut state = self.state.lock().await;
        // Only registered workers may publish replicas, so expired workers cannot resurrect
        // stale registry entries.
        if state.scheduler.worker_resource_usage(worker_id).is_some() {
            let replicas = &mut state.replicas;
            if request.replicas.is_empty() {
                replicas.remove(&worker_id);
            } else {
                replicas.insert(worker_id, request.replicas.clone());
            }
        }
        state.scheduler.heartbeat_with_resources(
            worker_id,
            WorkerResourceUsage {
                running: request.running,
                queued: request.queued,
                memory_used_bytes: request.memory_used_bytes,
                memory_total_bytes: request.memory_total_bytes,
                memory_pressure: ResourcePressure::from_wire(request.memory_pressure),
                disk_used_bytes: request.disk_used_bytes,
                disk_total_bytes: request.disk_total_bytes,
                disk_pressure: ResourcePressure::from_wire(request.disk_pressure),
            },
        );

        Ok(Response::new(HeartbeatResponse {}))
    }

    async fn list_replicas(
        &self,
        request: Request<ListReplicasRequest>,
    ) -> std::result::Result<Response<ListReplicasResponse>, Status> {
        let model = request.into_inner().model;
        Ok(Response::new(ListReplicasResponse {
            replicas: self.list_replicas_for(&model).await,
        }))
    }
}

fn parse_object_id(value: &str) -> std::result::Result<ObjectId, Status> {
    ObjectId::from_string(value).map_err(status_from_error)
}

fn parse_object_ids(values: Vec<String>) -> std::result::Result<Vec<ObjectId>, Status> {
    values
        .into_iter()
        .map(|value| parse_object_id(&value))
        .collect()
}

fn parse_task_id(value: &str) -> std::result::Result<TaskId, Status> {
    TaskId::from_string(value).map_err(status_from_error)
}

fn parse_worker_id(value: &str) -> std::result::Result<WorkerId, Status> {
    WorkerId::from_string(value).map_err(status_from_error)
}

fn parse_actor_id(value: &str) -> std::result::Result<ActorId, Status> {
    ActorId::from_string(value).map_err(status_from_error)
}

fn task_lease_from_spec(spec: TaskSpec, actor_meta: Option<ActorTaskLeaseMeta>) -> TaskLease {
    let (actor_id, actor_type, method_id, dependencies, constructor_dependencies) =
        if let Some(meta) = actor_meta {
            (
                meta.actor_id.to_string(),
                meta.actor_type,
                meta.method_id,
                meta.dependencies
                    .into_iter()
                    .map(|object_id| object_id.to_string())
                    .collect(),
                meta.constructor_dependencies
                    .into_iter()
                    .map(|object_id| object_id.to_string())
                    .collect(),
            )
        } else {
            (
                String::new(),
                String::new(),
                String::new(),
                spec.dependencies
                    .iter()
                    .map(|object_id| object_id.to_string())
                    .collect(),
                Vec::new(),
            )
        };

    TaskLease {
        task_id: spec.task_id.to_string(),
        function_id: spec.function_id,
        dependencies,
        output_id: spec.output_id.to_string(),
        attempt: spec.attempt,
        assignment_id: spec.assignment_id,
        actor_sequence: spec.actor_sequence,
        actor_id,
        actor_type,
        method_id,
        constructor_dependencies,
    }
}

fn status_from_error(error: MiniRayError) -> Status {
    match error {
        MiniRayError::MissingObject(_) => Status::not_found(error.to_string()),
        MiniRayError::Decode(_) | MiniRayError::Encode(_) => {
            Status::invalid_argument(error.to_string())
        }
        MiniRayError::Scheduler(_) | MiniRayError::TaskFailed(_) | MiniRayError::Transport(_) => {
            Status::failed_precondition(error.to_string())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mini_ray_core::{decode, encode};
    use mini_ray_scheduler::TaskState;

    async fn start(service: &HeadService, worker: WorkerId, lease: &TaskLease) -> u64 {
        let response = service
            .start_task(Request::new(StartTaskRequest {
                worker_id: worker.to_string(),
                task_id: lease.task_id.clone(),
                assignment_id: lease.assignment_id,
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(response.accepted);
        lease.assignment_id
    }

    #[tokio::test]
    async fn put_and_get_object_round_trip() {
        let service = HeadService::with_defaults();
        let object_id = ObjectId::new();
        let data = encode(&41u64).unwrap();

        service
            .put_object(Request::new(PutObjectRequest {
                object_id: object_id.to_string(),
                data,
            }))
            .await
            .unwrap();

        let response = service
            .get_object(Request::new(GetObjectRequest {
                object_id: object_id.to_string(),
            }))
            .await
            .unwrap()
            .into_inner();
        let value: u64 = decode(&response.data).unwrap();

        assert_eq!(response.object_id, object_id.to_string());
        assert_eq!(value, 41);
    }

    #[tokio::test]
    async fn submit_and_poll_ready_task() {
        let service = HeadService::with_defaults();
        let worker_id = WorkerId::new();
        let output_id = ObjectId::new();

        service
            .register_worker(Request::new(RegisterWorkerRequest {
                worker_id: worker_id.to_string(),
                slots: 1,
            }))
            .await
            .unwrap();
        let submitted = service
            .submit_task(Request::new(SubmitTaskRequest {
                function_id: "add_one".to_string(),
                dependencies: vec![],
                output_id: output_id.to_string(),
                max_retries: 1,
            }))
            .await
            .unwrap()
            .into_inner();

        let polled = service
            .poll_task(Request::new(PollTaskRequest {
                worker_id: worker_id.to_string(),
                capacity: 1,
            }))
            .await
            .unwrap()
            .into_inner();

        assert_eq!(polled.tasks.len(), 1);
        assert_eq!(polled.tasks[0].task_id, submitted.task_id);
        assert_eq!(polled.tasks[0].function_id, "add_one");
        assert_eq!(polled.tasks[0].output_id, output_id.to_string());
    }

    #[tokio::test]
    async fn heartbeat_memory_pressure_blocks_new_leases() {
        let service = HeadService::with_defaults();
        let worker_id = WorkerId::new();

        service
            .register_worker(Request::new(RegisterWorkerRequest {
                worker_id: worker_id.to_string(),
                slots: 1,
            }))
            .await
            .unwrap();
        service
            .heartbeat(Request::new(HeartbeatRequest {
                worker_id: worker_id.to_string(),
                running: 0,
                queued: 0,
                memory_used_bytes: 95,
                memory_total_bytes: 100,
                memory_pressure: ResourcePressure::High.as_wire(),
                disk_used_bytes: 10,
                disk_total_bytes: 100,
                disk_pressure: ResourcePressure::Low.as_wire(),
                replicas: vec![],
            }))
            .await
            .unwrap();
        service
            .submit_task(Request::new(SubmitTaskRequest {
                function_id: "add_one".to_string(),
                dependencies: vec![],
                output_id: ObjectId::new().to_string(),
                max_retries: 1,
            }))
            .await
            .unwrap();

        let polled = service
            .poll_task(Request::new(PollTaskRequest {
                worker_id: worker_id.to_string(),
                capacity: 1,
            }))
            .await
            .unwrap()
            .into_inner();

        assert!(polled.tasks.is_empty());
    }

    #[tokio::test]
    async fn completion_stores_output_for_get() {
        let service = HeadService::with_defaults();
        let worker_id = WorkerId::new();
        let output_id = ObjectId::new();

        service
            .register_worker(Request::new(RegisterWorkerRequest {
                worker_id: worker_id.to_string(),
                slots: 1,
            }))
            .await
            .unwrap();
        let submitted = service
            .submit_task(Request::new(SubmitTaskRequest {
                function_id: "add_one".to_string(),
                dependencies: vec![],
                output_id: output_id.to_string(),
                max_retries: 1,
            }))
            .await
            .unwrap()
            .into_inner();
        let first_poll = service
            .poll_task(Request::new(PollTaskRequest {
                worker_id: worker_id.to_string(),
                capacity: 1,
            }))
            .await
            .unwrap()
            .into_inner();

        service
            .complete_task(Request::new(CompleteTaskRequest {
                assignment_id: start(&service, worker_id, &first_poll.tasks[0]).await,
                worker_id: worker_id.to_string(),
                task_id: submitted.task_id,
                output_id: output_id.to_string(),
                data: encode(&42u64).unwrap(),
            }))
            .await
            .unwrap();

        let response = service
            .get_object(Request::new(GetObjectRequest {
                object_id: output_id.to_string(),
            }))
            .await
            .unwrap()
            .into_inner();
        let value: u64 = decode(&response.data).unwrap();

        assert_eq!(value, 42);
    }

    #[tokio::test]
    async fn get_object_reports_failed_producer_task() {
        let service = HeadService::with_defaults();
        let worker_id = WorkerId::new();
        let output_id = ObjectId::new();

        service
            .register_worker(Request::new(RegisterWorkerRequest {
                worker_id: worker_id.to_string(),
                slots: 1,
            }))
            .await
            .unwrap();
        let submitted = service
            .submit_task(Request::new(SubmitTaskRequest {
                function_id: "fail".to_string(),
                dependencies: vec![],
                output_id: output_id.to_string(),
                max_retries: 0,
            }))
            .await
            .unwrap()
            .into_inner();
        let first_poll = service
            .poll_task(Request::new(PollTaskRequest {
                worker_id: worker_id.to_string(),
                capacity: 1,
            }))
            .await
            .unwrap()
            .into_inner();
        service
            .fail_task(Request::new(FailTaskRequest {
                assignment_id: start(&service, worker_id, &first_poll.tasks[0]).await,
                worker_id: worker_id.to_string(),
                task_id: submitted.task_id,
                error: "handler crashed".to_string(),
            }))
            .await
            .unwrap();

        let err = service
            .get_object(Request::new(GetObjectRequest {
                object_id: output_id.to_string(),
            }))
            .await
            .unwrap_err();

        assert_eq!(err.code(), tonic::Code::FailedPrecondition);
        assert!(err.message().contains("handler crashed"));
        assert!(err.message().contains(&output_id.to_string()));
    }

    #[tokio::test]
    async fn wrong_worker_completion_does_not_store_output() {
        let service = HeadService::with_defaults();
        let owner = WorkerId::new();
        let other = WorkerId::new();
        let output_id = ObjectId::new();

        service
            .register_worker(Request::new(RegisterWorkerRequest {
                worker_id: owner.to_string(),
                slots: 1,
            }))
            .await
            .unwrap();
        service
            .register_worker(Request::new(RegisterWorkerRequest {
                worker_id: other.to_string(),
                slots: 1,
            }))
            .await
            .unwrap();
        let submitted = service
            .submit_task(Request::new(SubmitTaskRequest {
                function_id: "add_one".to_string(),
                dependencies: vec![],
                output_id: output_id.to_string(),
                max_retries: 1,
            }))
            .await
            .unwrap()
            .into_inner();
        let first_poll = service
            .poll_task(Request::new(PollTaskRequest {
                worker_id: owner.to_string(),
                capacity: 1,
            }))
            .await
            .unwrap()
            .into_inner();

        let err = service
            .complete_task(Request::new(CompleteTaskRequest {
                assignment_id: start(&service, owner, &first_poll.tasks[0]).await,
                worker_id: other.to_string(),
                task_id: submitted.task_id,
                output_id: output_id.to_string(),
                data: encode(&42u64).unwrap(),
            }))
            .await
            .unwrap_err();

        assert_eq!(err.code(), tonic::Code::FailedPrecondition);
        assert!(matches!(
            service.object_store().get_bytes(output_id).await,
            Err(MiniRayError::MissingObject(_))
        ));
    }

    #[tokio::test]
    async fn dependency_becomes_ready_after_put() {
        let service = HeadService::with_defaults();
        let worker_id = WorkerId::new();
        let input_id = ObjectId::new();
        let output_id = ObjectId::new();

        service
            .register_worker(Request::new(RegisterWorkerRequest {
                worker_id: worker_id.to_string(),
                slots: 1,
            }))
            .await
            .unwrap();
        service
            .submit_task(Request::new(SubmitTaskRequest {
                function_id: "add_one".to_string(),
                dependencies: vec![input_id.to_string()],
                output_id: output_id.to_string(),
                max_retries: 1,
            }))
            .await
            .unwrap();

        let before_put = service
            .poll_task(Request::new(PollTaskRequest {
                worker_id: worker_id.to_string(),
                capacity: 1,
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(before_put.tasks.is_empty());

        service
            .put_object(Request::new(PutObjectRequest {
                object_id: input_id.to_string(),
                data: encode(&41u64).unwrap(),
            }))
            .await
            .unwrap();

        let after_put = service
            .poll_task(Request::new(PollTaskRequest {
                worker_id: worker_id.to_string(),
                capacity: 1,
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(after_put.tasks.len(), 1);
    }

    #[tokio::test]
    async fn actor_creation_records_metadata_and_actor_task_can_be_polled() {
        let service = HeadService::with_defaults();
        let actor_id = ActorId::new();
        let worker_id = WorkerId::new();
        let output_id = ObjectId::new();

        service
            .register_worker(Request::new(RegisterWorkerRequest {
                worker_id: worker_id.to_string(),
                slots: 1,
            }))
            .await
            .unwrap();
        let created = service
            .create_actor(Request::new(CreateActorRequest {
                actor_type: "Counter".to_string(),
                constructor_dependencies: vec![],
                actor_id: actor_id.to_string(),
                max_restarts: 0,
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(created.actor_id, actor_id.to_string());
        assert_eq!(service.actor_count().await, 1);

        service
            .submit_actor_task(Request::new(SubmitActorTaskRequest {
                actor_id: actor_id.to_string(),
                method_id: "increment".to_string(),
                dependencies: vec![],
                output_id: output_id.to_string(),
                max_retries: 1,
            }))
            .await
            .unwrap();

        let polled = service
            .poll_task(Request::new(PollTaskRequest {
                worker_id: worker_id.to_string(),
                capacity: 1,
            }))
            .await
            .unwrap()
            .into_inner();

        assert_eq!(polled.tasks.len(), 1);
        assert!(polled.tasks[0].function_id.contains("Counter"));
        assert!(polled.tasks[0].function_id.contains("increment"));
    }

    #[tokio::test]
    async fn actor_tasks_are_pinned_to_first_worker_that_polls_actor() {
        let service = HeadService::with_defaults();
        let actor_id = ActorId::new();
        let owner = WorkerId::new();
        let other = WorkerId::new();
        let first_output = ObjectId::new();
        let second_output = ObjectId::new();

        for worker_id in [owner, other] {
            service
                .register_worker(Request::new(RegisterWorkerRequest {
                    worker_id: worker_id.to_string(),
                    slots: 1,
                }))
                .await
                .unwrap();
        }
        service
            .create_actor(Request::new(CreateActorRequest {
                actor_type: "Counter".to_string(),
                constructor_dependencies: vec![],
                actor_id: actor_id.to_string(),
                max_restarts: 0,
            }))
            .await
            .unwrap();
        let first = service
            .submit_actor_task(Request::new(SubmitActorTaskRequest {
                actor_id: actor_id.to_string(),
                method_id: "increment".to_string(),
                dependencies: vec![],
                output_id: first_output.to_string(),
                max_retries: 1,
            }))
            .await
            .unwrap()
            .into_inner();

        let first_poll = service
            .poll_task(Request::new(PollTaskRequest {
                worker_id: owner.to_string(),
                capacity: 1,
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(first_poll.tasks.len(), 1);
        assert_eq!(first_poll.tasks[0].actor_id, actor_id.to_string());
        assert_eq!(first_poll.tasks[0].actor_type, "Counter");
        assert_eq!(first_poll.tasks[0].method_id, "increment");

        service
            .complete_task(Request::new(CompleteTaskRequest {
                assignment_id: start(&service, owner, &first_poll.tasks[0]).await,
                worker_id: owner.to_string(),
                task_id: first.task_id,
                output_id: first_output.to_string(),
                data: encode(&1u64).unwrap(),
            }))
            .await
            .unwrap();

        service
            .submit_actor_task(Request::new(SubmitActorTaskRequest {
                actor_id: actor_id.to_string(),
                method_id: "increment".to_string(),
                dependencies: vec![],
                output_id: second_output.to_string(),
                max_retries: 1,
            }))
            .await
            .unwrap();

        let wrong_worker_poll = service
            .poll_task(Request::new(PollTaskRequest {
                worker_id: other.to_string(),
                capacity: 1,
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(wrong_worker_poll.tasks.is_empty());

        let owner_poll = service
            .poll_task(Request::new(PollTaskRequest {
                worker_id: owner.to_string(),
                capacity: 1,
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(owner_poll.tasks.len(), 1);
        assert_eq!(owner_poll.tasks[0].actor_id, actor_id.to_string());
    }

    #[tokio::test]
    async fn actor_methods_are_leased_one_at_a_time() {
        let service = HeadService::with_defaults();
        let actor_id = ActorId::new();
        let worker_id = WorkerId::new();
        let first_output = ObjectId::new();
        let second_output = ObjectId::new();

        service
            .register_worker(Request::new(RegisterWorkerRequest {
                worker_id: worker_id.to_string(),
                slots: 2,
            }))
            .await
            .unwrap();
        service
            .create_actor(Request::new(CreateActorRequest {
                actor_type: "Counter".to_string(),
                constructor_dependencies: vec![],
                actor_id: actor_id.to_string(),
                max_restarts: 0,
            }))
            .await
            .unwrap();
        let first = service
            .submit_actor_task(Request::new(SubmitActorTaskRequest {
                actor_id: actor_id.to_string(),
                method_id: "increment".to_string(),
                dependencies: vec![],
                output_id: first_output.to_string(),
                max_retries: 1,
            }))
            .await
            .unwrap()
            .into_inner();
        let second = service
            .submit_actor_task(Request::new(SubmitActorTaskRequest {
                actor_id: actor_id.to_string(),
                method_id: "increment".to_string(),
                dependencies: vec![],
                output_id: second_output.to_string(),
                max_retries: 1,
            }))
            .await
            .unwrap()
            .into_inner();

        let first_poll = service
            .poll_task(Request::new(PollTaskRequest {
                worker_id: worker_id.to_string(),
                capacity: 2,
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(first_poll.tasks.len(), 1);
        assert_eq!(first_poll.tasks[0].task_id, first.task_id);

        service
            .complete_task(Request::new(CompleteTaskRequest {
                assignment_id: start(&service, worker_id, &first_poll.tasks[0]).await,
                worker_id: worker_id.to_string(),
                task_id: first.task_id,
                output_id: first_output.to_string(),
                data: encode(&1u64).unwrap(),
            }))
            .await
            .unwrap();

        let second_poll = service
            .poll_task(Request::new(PollTaskRequest {
                worker_id: worker_id.to_string(),
                capacity: 2,
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(second_poll.tasks.len(), 1);
        assert_eq!(second_poll.tasks[0].task_id, second.task_id);
    }

    #[tokio::test]
    async fn cleanup_terminal_metadata_removes_old_actor_task_metadata_and_output_object() {
        let service = HeadService::with_defaults();
        let actor_id = ActorId::new();
        let worker_id = WorkerId::new();
        let output_id = ObjectId::new();

        service
            .register_worker(Request::new(RegisterWorkerRequest {
                worker_id: worker_id.to_string(),
                slots: 1,
            }))
            .await
            .unwrap();
        service
            .create_actor(Request::new(CreateActorRequest {
                actor_type: "Counter".to_string(),
                constructor_dependencies: vec![],
                actor_id: actor_id.to_string(),
                max_restarts: 0,
            }))
            .await
            .unwrap();
        let submitted = service
            .submit_actor_task(Request::new(SubmitActorTaskRequest {
                actor_id: actor_id.to_string(),
                method_id: "increment".to_string(),
                dependencies: vec![],
                output_id: output_id.to_string(),
                max_retries: 1,
            }))
            .await
            .unwrap()
            .into_inner();
        let first_poll = service
            .poll_task(Request::new(PollTaskRequest {
                worker_id: worker_id.to_string(),
                capacity: 1,
            }))
            .await
            .unwrap()
            .into_inner();
        service
            .complete_task(Request::new(CompleteTaskRequest {
                assignment_id: start(&service, worker_id, &first_poll.tasks[0]).await,
                worker_id: worker_id.to_string(),
                task_id: submitted.task_id.clone(),
                output_id: output_id.to_string(),
                data: encode(&42u64).unwrap(),
            }))
            .await
            .unwrap();

        let task_id = TaskId::from_string(&submitted.task_id).unwrap();
        assert_eq!(service.state.lock().await.actor_tasks.len(), 1);
        assert!(service.object_store().contains(output_id).await);

        let report = service.cleanup_terminal_metadata(0).await;

        assert_eq!(
            report,
            MetadataCleanupReport {
                tasks_removed: 1,
                actor_task_metadata_removed: 1,
                objects_removed: 1,
            }
        );
        assert_eq!(service.state.lock().await.actor_tasks.len(), 0);
        assert_eq!(
            service.state.lock().await.scheduler.task_state(task_id),
            None
        );
        assert!(!service.object_store().contains(output_id).await);
    }

    #[tokio::test]
    async fn later_ready_actor_method_waits_behind_earlier_pending_method() {
        let service = HeadService::with_defaults();
        let actor_id = ActorId::new();
        let worker_id = WorkerId::new();
        let dependency = ObjectId::new();
        let first_output = ObjectId::new();
        let second_output = ObjectId::new();

        service
            .register_worker(Request::new(RegisterWorkerRequest {
                worker_id: worker_id.to_string(),
                slots: 2,
            }))
            .await
            .unwrap();
        service
            .create_actor(Request::new(CreateActorRequest {
                actor_type: "Counter".to_string(),
                constructor_dependencies: vec![],
                actor_id: actor_id.to_string(),
                max_restarts: 0,
            }))
            .await
            .unwrap();
        let first = service
            .submit_actor_task(Request::new(SubmitActorTaskRequest {
                actor_id: actor_id.to_string(),
                method_id: "increment".to_string(),
                dependencies: vec![dependency.to_string()],
                output_id: first_output.to_string(),
                max_retries: 1,
            }))
            .await
            .unwrap()
            .into_inner();
        let second = service
            .submit_actor_task(Request::new(SubmitActorTaskRequest {
                actor_id: actor_id.to_string(),
                method_id: "increment".to_string(),
                dependencies: vec![],
                output_id: second_output.to_string(),
                max_retries: 1,
            }))
            .await
            .unwrap()
            .into_inner();

        let blocked_poll = service
            .poll_task(Request::new(PollTaskRequest {
                worker_id: worker_id.to_string(),
                capacity: 2,
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(blocked_poll.tasks.is_empty());

        service
            .put_object(Request::new(PutObjectRequest {
                object_id: dependency.to_string(),
                data: encode(&1u64).unwrap(),
            }))
            .await
            .unwrap();

        let first_poll = service
            .poll_task(Request::new(PollTaskRequest {
                worker_id: worker_id.to_string(),
                capacity: 2,
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(first_poll.tasks.len(), 1);
        assert_eq!(first_poll.tasks[0].task_id, first.task_id);

        service
            .complete_task(Request::new(CompleteTaskRequest {
                assignment_id: start(&service, worker_id, &first_poll.tasks[0]).await,
                worker_id: worker_id.to_string(),
                task_id: first.task_id,
                output_id: first_output.to_string(),
                data: encode(&2u64).unwrap(),
            }))
            .await
            .unwrap();

        let second_poll = service
            .poll_task(Request::new(PollTaskRequest {
                worker_id: worker_id.to_string(),
                capacity: 2,
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(second_poll.tasks.len(), 1);
        assert_eq!(second_poll.tasks[0].task_id, second.task_id);
    }

    #[tokio::test]
    async fn unregistering_worker_releases_actor_to_replacement_worker() {
        let service = HeadService::with_defaults();
        let actor_id = ActorId::new();
        let owner = WorkerId::new();
        let replacement = WorkerId::new();
        let initial = ObjectId::new();

        for worker_id in [owner, replacement] {
            service
                .register_worker(Request::new(RegisterWorkerRequest {
                    worker_id: worker_id.to_string(),
                    slots: 1,
                }))
                .await
                .unwrap();
        }
        service
            .put_object(Request::new(PutObjectRequest {
                object_id: initial.to_string(),
                data: encode(&0u64).unwrap(),
            }))
            .await
            .unwrap();
        service
            .create_actor(Request::new(CreateActorRequest {
                actor_type: "Counter".to_string(),
                constructor_dependencies: vec![initial.to_string()],
                actor_id: actor_id.to_string(),
                max_restarts: 1,
            }))
            .await
            .unwrap();
        let first_output = ObjectId::new();
        let first = service
            .submit_actor_task(Request::new(SubmitActorTaskRequest {
                actor_id: actor_id.to_string(),
                method_id: "increment".to_string(),
                dependencies: vec![],
                output_id: first_output.to_string(),
                max_retries: 1,
            }))
            .await
            .unwrap()
            .into_inner();
        let first_poll = service
            .poll_task(Request::new(PollTaskRequest {
                worker_id: owner.to_string(),
                capacity: 1,
            }))
            .await
            .unwrap()
            .into_inner();
        service
            .complete_task(Request::new(CompleteTaskRequest {
                assignment_id: start(&service, owner, &first_poll.tasks[0]).await,
                worker_id: owner.to_string(),
                task_id: first.task_id,
                output_id: first_output.to_string(),
                data: encode(&1u64).unwrap(),
            }))
            .await
            .unwrap();

        service
            .unregister_worker(Request::new(UnregisterWorkerRequest {
                worker_id: owner.to_string(),
            }))
            .await
            .unwrap();
        service
            .submit_actor_task(Request::new(SubmitActorTaskRequest {
                actor_id: actor_id.to_string(),
                method_id: "increment".to_string(),
                dependencies: vec![],
                output_id: ObjectId::new().to_string(),
                max_retries: 1,
            }))
            .await
            .unwrap();

        let polled = service
            .poll_task(Request::new(PollTaskRequest {
                worker_id: replacement.to_string(),
                capacity: 1,
            }))
            .await
            .unwrap()
            .into_inner();

        assert_eq!(polled.tasks.len(), 1);
        assert_eq!(polled.tasks[0].actor_id, actor_id.to_string());
        assert_eq!(
            polled.tasks[0].constructor_dependencies,
            vec![initial.to_string()]
        );
    }

    #[tokio::test]
    async fn unregistering_worker_fails_actor_when_restart_budget_is_exhausted() {
        let service = HeadService::with_defaults();
        let actor_id = ActorId::new();
        let owner = WorkerId::new();
        let replacement = WorkerId::new();

        for worker_id in [owner, replacement] {
            service
                .register_worker(Request::new(RegisterWorkerRequest {
                    worker_id: worker_id.to_string(),
                    slots: 1,
                }))
                .await
                .unwrap();
        }
        service
            .create_actor(Request::new(CreateActorRequest {
                actor_type: "Counter".to_string(),
                constructor_dependencies: vec![],
                actor_id: actor_id.to_string(),
                max_restarts: 0,
            }))
            .await
            .unwrap();
        let submitted = service
            .submit_actor_task(Request::new(SubmitActorTaskRequest {
                actor_id: actor_id.to_string(),
                method_id: "increment".to_string(),
                dependencies: vec![],
                output_id: ObjectId::new().to_string(),
                max_retries: 1,
            }))
            .await
            .unwrap()
            .into_inner();
        service
            .poll_task(Request::new(PollTaskRequest {
                worker_id: owner.to_string(),
                capacity: 1,
            }))
            .await
            .unwrap();

        service
            .unregister_worker(Request::new(UnregisterWorkerRequest {
                worker_id: owner.to_string(),
            }))
            .await
            .unwrap();

        let retry = service
            .poll_task(Request::new(PollTaskRequest {
                worker_id: replacement.to_string(),
                capacity: 1,
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(retry.tasks.is_empty());

        let task_id = TaskId::from_string(&submitted.task_id).unwrap();
        assert!(matches!(
            service.state.lock().await.scheduler.task_state(task_id),
            Some(TaskState::Failed(_))
        ));

        let err = service
            .submit_actor_task(Request::new(SubmitActorTaskRequest {
                actor_id: actor_id.to_string(),
                method_id: "increment".to_string(),
                dependencies: vec![],
                output_id: ObjectId::new().to_string(),
                max_retries: 1,
            }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::FailedPrecondition);
    }

    #[tokio::test]
    async fn expired_running_worker_cannot_replace_retry_output() {
        let service = HeadService::new(InMemoryObjectStore::new(), Scheduler::default());
        let expired = WorkerId::new();
        let replacement = WorkerId::new();
        for worker_id in [expired, replacement] {
            service
                .register_worker(Request::new(RegisterWorkerRequest {
                    worker_id: worker_id.to_string(),
                    slots: 1,
                }))
                .await
                .unwrap();
        }
        let submitted = service
            .submit_task(Request::new(SubmitTaskRequest {
                function_id: "noop".to_string(),
                dependencies: vec![],
                output_id: ObjectId::new().to_string(),
                max_retries: 1,
            }))
            .await
            .unwrap()
            .into_inner();
        let first = service
            .poll_task(Request::new(PollTaskRequest {
                worker_id: expired.to_string(),
                capacity: 1,
            }))
            .await
            .unwrap()
            .into_inner()
            .tasks
            .remove(0);
        start(&service, expired, &first).await;
        service
            .state
            .lock()
            .await
            .scheduler
            .force_worker_last_heartbeat(
                expired,
                std::time::Instant::now() - Duration::from_secs(60),
            );

        let expiries = service.cleanup_expired_workers().await;
        assert_eq!(
            expiries,
            vec![WorkerExpiry {
                released_actors: vec![],
                worker_id: expired,
                retried_tasks: vec![TaskId::from_string(&submitted.task_id).unwrap()],
                failed_tasks: vec![],
            }]
        );
        let polled = service
            .poll_task(Request::new(PollTaskRequest {
                worker_id: replacement.to_string(),
                capacity: 1,
            }))
            .await
            .unwrap()
            .into_inner();

        assert_eq!(polled.tasks.len(), 1);
        assert_eq!(polled.tasks[0].task_id, submitted.task_id);
        let retry = &polled.tasks[0];
        assert_eq!(retry.attempt, 1);
        assert_ne!(retry.assignment_id, first.assignment_id);
        start(&service, replacement, retry).await;

        let complete = |worker: WorkerId, lease: &TaskLease, data| {
            service.complete_task(Request::new(CompleteTaskRequest {
                worker_id: worker.to_string(),
                task_id: lease.task_id.clone(),
                assignment_id: lease.assignment_id,
                output_id: lease.output_id.clone(),
                data: vec![data],
            }))
        };
        let reject_expired_reports = || async {
            let error = complete(expired, &first, 7).await.unwrap_err();
            assert_eq!(error.code(), tonic::Code::FailedPrecondition);
            let error = service
                .fail_task(Request::new(FailTaskRequest {
                    worker_id: expired.to_string(),
                    task_id: first.task_id.clone(),
                    assignment_id: first.assignment_id,
                    error: "late".into(),
                }))
                .await
                .unwrap_err();
            assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        };
        let output = || {
            service.get_object(Request::new(GetObjectRequest {
                object_id: submitted.output_id.clone(),
            }))
        };
        reject_expired_reports().await;
        assert_eq!(output().await.unwrap_err().code(), tonic::Code::NotFound);
        complete(replacement, retry, 9).await.unwrap();
        reject_expired_reports().await;
        assert_eq!(output().await.unwrap().into_inner().data, [9]);
    }

    #[tokio::test]
    async fn cleanup_expired_workers_reports_exhausted_task_and_output_failure() {
        let service = HeadService::with_defaults();
        let expired = WorkerId::new();
        let replacement = WorkerId::new();
        let output_id = ObjectId::new();
        for worker_id in [expired, replacement] {
            service
                .register_worker(Request::new(RegisterWorkerRequest {
                    worker_id: worker_id.to_string(),
                    slots: 1,
                }))
                .await
                .unwrap();
        }
        let submitted = service
            .submit_task(Request::new(SubmitTaskRequest {
                function_id: "noop".to_string(),
                dependencies: vec![],
                output_id: output_id.to_string(),
                max_retries: 0,
            }))
            .await
            .unwrap()
            .into_inner();
        service
            .poll_task(Request::new(PollTaskRequest {
                worker_id: expired.to_string(),
                capacity: 1,
            }))
            .await
            .unwrap();
        service
            .state
            .lock()
            .await
            .scheduler
            .force_worker_last_heartbeat(
                expired,
                std::time::Instant::now() - Duration::from_secs(60),
            );

        assert_eq!(
            service.cleanup_expired_workers().await,
            vec![WorkerExpiry {
                released_actors: vec![],
                worker_id: expired,
                retried_tasks: vec![],
                failed_tasks: vec![TaskId::from_string(&submitted.task_id).unwrap()],
            }]
        );
        let polled = service
            .poll_task(Request::new(PollTaskRequest {
                worker_id: replacement.to_string(),
                capacity: 1,
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(polled.tasks.is_empty());
        let error = service
            .get_object(Request::new(GetObjectRequest {
                object_id: output_id.to_string(),
            }))
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert!(error.message().contains("worker heartbeat expired"));
        assert!(error.message().contains(&submitted.task_id));
        assert!(service.cleanup_expired_workers().await.is_empty());
    }

    #[tokio::test]
    async fn heartbeat_expiry_releases_actor_and_retries_method_on_replacement() {
        let service = HeadService::with_defaults();
        let actor_id = ActorId::new();
        let owner = WorkerId::new();
        let replacement = WorkerId::new();
        let initial = ObjectId::new();
        for worker_id in [owner, replacement] {
            service
                .register_worker(Request::new(RegisterWorkerRequest {
                    worker_id: worker_id.to_string(),
                    slots: 1,
                }))
                .await
                .unwrap();
        }
        service
            .put_object(Request::new(PutObjectRequest {
                object_id: initial.to_string(),
                data: encode(&10u64).unwrap(),
            }))
            .await
            .unwrap();
        service
            .create_actor(Request::new(CreateActorRequest {
                actor_type: "Counter".to_string(),
                constructor_dependencies: vec![initial.to_string()],
                actor_id: actor_id.to_string(),
                max_restarts: 1,
            }))
            .await
            .unwrap();
        let submitted = service
            .submit_actor_task(Request::new(SubmitActorTaskRequest {
                actor_id: actor_id.to_string(),
                method_id: "increment".to_string(),
                dependencies: vec![],
                output_id: ObjectId::new().to_string(),
                max_retries: 1,
            }))
            .await
            .unwrap()
            .into_inner();
        service
            .poll_task(Request::new(PollTaskRequest {
                worker_id: owner.to_string(),
                capacity: 1,
            }))
            .await
            .unwrap();
        service
            .state
            .lock()
            .await
            .scheduler
            .force_worker_last_heartbeat(
                owner,
                std::time::Instant::now() - Duration::from_secs(60),
            );

        assert_eq!(service.cleanup_expired_workers().await.len(), 1);
        assert!(matches!(
            service
                .state
                .lock()
                .await
                .actors
                .get(&actor_id)
                .unwrap()
                .state,
            ActorState::Alive { restarts: 1 }
        ));
        let polled = service
            .poll_task(Request::new(PollTaskRequest {
                worker_id: replacement.to_string(),
                capacity: 1,
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(polled.tasks.len(), 1);
        assert_eq!(polled.tasks[0].task_id, submitted.task_id);
        assert_eq!(polled.tasks[0].actor_id, actor_id.to_string());
        assert_eq!(
            polled.tasks[0].constructor_dependencies,
            vec![initial.to_string()]
        );
        assert_eq!(polled.tasks[0].attempt, 1);
        assert!(matches!(
            service
                .state
                .lock()
                .await
                .actors
                .get(&actor_id)
                .unwrap()
                .state,
            ActorState::Alive { restarts: 1 }
        ));
        assert!(service.cleanup_expired_workers().await.is_empty());
    }

    #[tokio::test]
    async fn heartbeat_expiry_fails_all_actor_methods_when_restarts_are_exhausted() {
        let service = HeadService::with_defaults();
        let actor_id = ActorId::new();
        let owner = WorkerId::new();
        let replacement = WorkerId::new();
        for worker_id in [owner, replacement] {
            service
                .register_worker(Request::new(RegisterWorkerRequest {
                    worker_id: worker_id.to_string(),
                    slots: 1,
                }))
                .await
                .unwrap();
        }
        service
            .create_actor(Request::new(CreateActorRequest {
                actor_type: "Counter".to_string(),
                constructor_dependencies: vec![],
                actor_id: actor_id.to_string(),
                max_restarts: 0,
            }))
            .await
            .unwrap();
        let mut submitted = Vec::new();
        for _ in 0..2 {
            submitted.push(
                service
                    .submit_actor_task(Request::new(SubmitActorTaskRequest {
                        actor_id: actor_id.to_string(),
                        method_id: "increment".to_string(),
                        dependencies: vec![],
                        output_id: ObjectId::new().to_string(),
                        max_retries: 1,
                    }))
                    .await
                    .unwrap()
                    .into_inner(),
            );
        }
        let polled = service
            .poll_task(Request::new(PollTaskRequest {
                worker_id: owner.to_string(),
                capacity: 1,
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(polled.tasks.len(), 1);
        service
            .state
            .lock()
            .await
            .scheduler
            .force_worker_last_heartbeat(
                owner,
                std::time::Instant::now() - Duration::from_secs(60),
            );

        service.cleanup_expired_workers().await;
        for task in submitted {
            let task_id = TaskId::from_string(&task.task_id).unwrap();
            assert!(matches!(
                service.state.lock().await.scheduler.task_state(task_id),
                Some(TaskState::Failed(_))
            ));
            let error = service
                .get_object(Request::new(GetObjectRequest {
                    object_id: task.output_id,
                }))
                .await
                .unwrap_err();
            assert_eq!(error.code(), tonic::Code::FailedPrecondition);
            assert!(error.message().contains("actor restart budget exhausted"));
        }
        let retry = service
            .poll_task(Request::new(PollTaskRequest {
                worker_id: replacement.to_string(),
                capacity: 1,
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(retry.tasks.is_empty());
        let error = service
            .submit_actor_task(Request::new(SubmitActorTaskRequest {
                actor_id: actor_id.to_string(),
                method_id: "increment".to_string(),
                dependencies: vec![],
                output_id: ObjectId::new().to_string(),
                max_retries: 1,
            }))
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert!(error.message().contains("worker heartbeat expired"));
    }

    #[tokio::test]
    async fn liveness_loop_expires_workers_without_poll_requests() {
        let service = HeadService::with_defaults();
        let worker = WorkerId::new();
        service
            .register_worker(Request::new(RegisterWorkerRequest {
                worker_id: worker.to_string(),
                slots: 1,
            }))
            .await
            .unwrap();
        let submitted = service
            .submit_task(Request::new(SubmitTaskRequest {
                function_id: "noop".to_string(),
                dependencies: vec![],
                output_id: ObjectId::new().to_string(),
                max_retries: 1,
            }))
            .await
            .unwrap()
            .into_inner();
        service
            .poll_task(Request::new(PollTaskRequest {
                worker_id: worker.to_string(),
                capacity: 1,
            }))
            .await
            .unwrap();
        let task_id = TaskId::from_string(&submitted.task_id).unwrap();
        let cleanup_task = spawn_liveness_loop(service.clone(), Duration::from_millis(10));
        tokio::task::yield_now().await;
        assert_eq!(
            service.state.lock().await.scheduler.task_state(task_id),
            Some(TaskState::Leased(worker))
        );
        service
            .state
            .lock()
            .await
            .scheduler
            .force_worker_last_heartbeat(
                worker,
                std::time::Instant::now() - Duration::from_secs(60),
            );

        let result = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if service.state.lock().await.scheduler.task_state(task_id)
                    == Some(TaskState::Ready)
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
        cleanup_task.abort();
        assert!(cleanup_task.await.unwrap_err().is_cancelled());
        result.expect("liveness loop should retry the task without polling");
        assert!(service.cleanup_expired_workers().await.is_empty());
    }

    #[tokio::test]
    async fn unknown_actor_task_is_rejected() {
        let service = HeadService::with_defaults();
        let err = service
            .submit_actor_task(Request::new(SubmitActorTaskRequest {
                actor_id: ActorId::new().to_string(),
                method_id: "increment".to_string(),
                dependencies: vec![],
                output_id: ObjectId::new().to_string(),
                max_retries: 1,
            }))
            .await
            .unwrap_err();

        assert_eq!(err.code(), tonic::Code::NotFound);
    }

    fn replica_report(actor_id: ActorId, model: &str, status: ReplicaStatus) -> ReplicaReport {
        ReplicaReport {
            actor_id: actor_id.to_string(),
            replica_id: format!("replica-{actor_id}"),
            model: model.to_string(),
            status: status as i32,
            pid: 42,
            ..Default::default()
        }
    }

    async fn register(service: &HeadService) -> WorkerId {
        let worker_id = WorkerId::new();
        service
            .register_worker(Request::new(RegisterWorkerRequest {
                worker_id: worker_id.to_string(),
                slots: 1,
            }))
            .await
            .unwrap();
        worker_id
    }

    async fn report(service: &HeadService, worker_id: WorkerId, replicas: Vec<ReplicaReport>) {
        service
            .heartbeat(Request::new(HeartbeatRequest {
                worker_id: worker_id.to_string(),
                replicas,
                ..Default::default()
            }))
            .await
            .unwrap();
    }

    async fn listed(service: &HeadService, model: &str) -> Vec<(String, i32)> {
        service
            .list_replicas(Request::new(ListReplicasRequest {
                model: model.to_string(),
            }))
            .await
            .unwrap()
            .into_inner()
            .replicas
            .into_iter()
            .map(|entry| {
                let report = entry.report.unwrap();
                (report.actor_id, report.status)
            })
            .collect()
    }

    #[tokio::test]
    async fn replica_registry_tracks_heartbeat_snapshots_per_worker() {
        let service = HeadService::with_defaults();
        let first = register(&service).await;
        let second = register(&service).await;
        let (a, b, c) = (ActorId::new(), ActorId::new(), ActorId::new());
        report(
            &service,
            first,
            vec![replica_report(a, "llama", ReplicaStatus::Ready)],
        )
        .await;
        report(
            &service,
            second,
            vec![
                replica_report(b, "llama", ReplicaStatus::Ready),
                replica_report(c, "qwen", ReplicaStatus::Ready),
            ],
        )
        .await;
        assert_eq!(listed(&service, "llama").await.len(), 2);
        assert_eq!(listed(&service, "qwen").await.len(), 1);
        assert_eq!(listed(&service, "").await.len(), 3);

        // A new snapshot replaces the worker's previous one.
        report(
            &service,
            first,
            vec![replica_report(a, "llama", ReplicaStatus::Failed)],
        )
        .await;
        assert!(listed(&service, "llama")
            .await
            .contains(&(a.to_string(), ReplicaStatus::Failed as i32)));

        // Unregistering a worker removes its replicas.
        service
            .unregister_worker(Request::new(UnregisterWorkerRequest {
                worker_id: second.to_string(),
            }))
            .await
            .unwrap();
        assert_eq!(
            listed(&service, "").await,
            vec![(a.to_string(), ReplicaStatus::Failed as i32)]
        );
    }

    #[tokio::test]
    async fn unregistered_workers_cannot_publish_replicas() {
        let service = HeadService::with_defaults();
        report(
            &service,
            WorkerId::new(),
            vec![replica_report(
                ActorId::new(),
                "llama",
                ReplicaStatus::Ready,
            )],
        )
        .await;
        assert!(listed(&service, "").await.is_empty());
    }

    #[tokio::test]
    async fn failed_actor_overrides_stale_ready_report() {
        let service = HeadService::with_defaults();
        let worker_id = register(&service).await;
        let actor_id = ActorId::new();
        service
            .create_actor(Request::new(CreateActorRequest {
                actor_type: "LlmReplica".to_string(),
                constructor_dependencies: vec![],
                actor_id: actor_id.to_string(),
                max_restarts: 0,
            }))
            .await
            .unwrap();
        report(
            &service,
            worker_id,
            vec![replica_report(actor_id, "llama", ReplicaStatus::Ready)],
        )
        .await;
        service
            .state
            .lock()
            .await
            .actors
            .get_mut(&actor_id)
            .unwrap()
            .state = ActorState::Failed("worker lost".to_string());
        assert_eq!(
            listed(&service, "llama").await,
            vec![(actor_id.to_string(), ReplicaStatus::Failed as i32)]
        );
    }
}
