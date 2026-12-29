//! User-facing Rust client API.

pub mod serving;
pub use serving::{PoolConfig, PoolError, RegisteredReplica, ReplicaPool, RoutedResponse};

use mini_ray_core::{
    decode, encode, ActorId, ActorRef, MiniRayError, ObjectId, ObjectRef, Result, TaskId,
};
use mini_ray_proto::miniray::v1::{
    head_client::HeadClient, CreateActorRequest, GetObjectRequest, ListReplicasRequest,
    PutObjectRequest, ReplicaEntry, SubmitActorTaskRequest, SubmitTaskRequest,
};
use serde::{de::DeserializeOwned, Serialize};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use tonic::transport::Channel;

#[derive(Debug, Clone)]
pub struct Client {
    inner: Arc<Mutex<HeadClient<Channel>>>,
}

pub async fn connect(endpoint: impl AsRef<str>) -> Result<Client> {
    Client::connect(endpoint).await
}

impl Client {
    pub async fn connect(endpoint: impl AsRef<str>) -> Result<Self> {
        let inner = HeadClient::connect(endpoint.as_ref().to_string())
            .await
            .map_err(transport_error)?;

        Ok(Self {
            inner: Arc::new(Mutex::new(inner)),
        })
    }

    pub async fn put<T>(&self, value: T) -> Result<ObjectRef<T>>
    where
        T: Serialize + Send + Sync + 'static,
    {
        let object_id = ObjectId::new();
        let data = encode(&value)?;
        let request = PutObjectRequest {
            object_id: object_id.to_string(),
            data,
        };

        let response = self
            .inner
            .lock()
            .await
            .put_object(request)
            .await
            .map_err(status_error)?
            .into_inner();

        let stored_id = ObjectId::from_string(&response.object_id)?;
        Ok(ObjectRef::new(stored_id))
    }

    pub async fn get<T>(&self, object_ref: ObjectRef<T>) -> Result<T>
    where
        T: DeserializeOwned + 'static,
    {
        let request = GetObjectRequest {
            object_id: object_ref.id().to_string(),
        };

        let response = self
            .inner
            .lock()
            .await
            .get_object(request)
            .await
            .map_err(status_error)?
            .into_inner();

        decode(&response.data)
    }

    pub async fn submit<Arg, Out>(
        &self,
        function_id: impl Into<String>,
        dependencies: Vec<ObjectRef<Arg>>,
    ) -> Result<ObjectRef<Out>>
    where
        Arg: 'static,
        Out: 'static,
    {
        let dependencies = dependencies
            .into_iter()
            .map(|object_ref| object_ref.erase())
            .collect();

        self.submit_refs(function_id, dependencies).await
    }

    pub async fn submit_refs<Out>(
        &self,
        function_id: impl Into<String>,
        dependencies: Vec<ObjectRef<()>>,
    ) -> Result<ObjectRef<Out>>
    where
        Out: 'static,
    {
        let output_id = ObjectId::new();
        let request = SubmitTaskRequest {
            function_id: function_id.into(),
            dependencies: object_ref_ids(dependencies),
            output_id: output_id.to_string(),
            max_retries: 1,
        };

        let response = self
            .inner
            .lock()
            .await
            .submit_task(request)
            .await
            .map_err(status_error)?
            .into_inner();

        // Parse both IDs so malformed head responses fail at the API boundary.
        let _task_id = TaskId::from_string(&response.task_id)?;
        let output_id = ObjectId::from_string(&response.output_id)?;
        Ok(ObjectRef::new(output_id))
    }

    pub async fn create_actor<Actor, Arg>(
        &self,
        actor_type: impl Into<String>,
        constructor_dependencies: Vec<ObjectRef<Arg>>,
    ) -> Result<ActorRef<Actor>>
    where
        Actor: 'static,
        Arg: 'static,
    {
        let constructor_dependencies = constructor_dependencies
            .into_iter()
            .map(|object_ref| object_ref.erase())
            .collect();

        self.create_actor_refs(actor_type, constructor_dependencies)
            .await
    }

    pub async fn create_actor_with_restarts<Actor, Arg>(
        &self,
        actor_type: impl Into<String>,
        constructor_dependencies: Vec<ObjectRef<Arg>>,
        max_restarts: u32,
    ) -> Result<ActorRef<Actor>>
    where
        Actor: 'static,
        Arg: 'static,
    {
        let constructor_dependencies = constructor_dependencies
            .into_iter()
            .map(|object_ref| object_ref.erase())
            .collect();

        self.create_actor_refs_with_restarts(actor_type, constructor_dependencies, max_restarts)
            .await
    }

    pub async fn create_actor_refs<Actor>(
        &self,
        actor_type: impl Into<String>,
        constructor_dependencies: Vec<ObjectRef<()>>,
    ) -> Result<ActorRef<Actor>>
    where
        Actor: 'static,
    {
        self.create_actor_refs_with_restarts(actor_type, constructor_dependencies, 0)
            .await
    }

    pub async fn create_actor_refs_with_restarts<Actor>(
        &self,
        actor_type: impl Into<String>,
        constructor_dependencies: Vec<ObjectRef<()>>,
        max_restarts: u32,
    ) -> Result<ActorRef<Actor>>
    where
        Actor: 'static,
    {
        let actor_id = ActorId::new();
        let request = CreateActorRequest {
            actor_type: actor_type.into(),
            constructor_dependencies: object_ref_ids(constructor_dependencies),
            actor_id: actor_id.to_string(),
            max_restarts,
        };

        let response = self
            .inner
            .lock()
            .await
            .create_actor(request)
            .await
            .map_err(status_error)?
            .into_inner();

        let actor_id = ActorId::from_string(&response.actor_id)?;
        Ok(ActorRef::new(actor_id))
    }

    pub async fn call_actor<Actor, Arg, Out>(
        &self,
        actor_ref: ActorRef<Actor>,
        method_id: impl Into<String>,
        dependencies: Vec<ObjectRef<Arg>>,
    ) -> Result<ObjectRef<Out>>
    where
        Actor: 'static,
        Arg: 'static,
        Out: 'static,
    {
        let dependencies = dependencies
            .into_iter()
            .map(|object_ref| object_ref.erase())
            .collect();

        self.call_actor_refs(actor_ref.erase(), method_id, dependencies)
            .await
    }

    pub async fn call_actor_refs<Out>(
        &self,
        actor_ref: ActorRef<()>,
        method_id: impl Into<String>,
        dependencies: Vec<ObjectRef<()>>,
    ) -> Result<ObjectRef<Out>>
    where
        Out: 'static,
    {
        self.call_actor_refs_with_retries(actor_ref, method_id, dependencies, 1)
            .await
    }

    /// Actor call with an explicit scheduler retry budget. Retries always run on the same
    /// actor, so callers that fail over between actors pass 0.
    pub async fn call_actor_refs_with_retries<Out>(
        &self,
        actor_ref: ActorRef<()>,
        method_id: impl Into<String>,
        dependencies: Vec<ObjectRef<()>>,
        max_retries: u32,
    ) -> Result<ObjectRef<Out>>
    where
        Out: 'static,
    {
        let output_id = ObjectId::new();
        let request = SubmitActorTaskRequest {
            actor_id: actor_ref.id().to_string(),
            method_id: method_id.into(),
            dependencies: object_ref_ids(dependencies),
            output_id: output_id.to_string(),
            max_retries,
        };

        let response = self
            .inner
            .lock()
            .await
            .submit_actor_task(request)
            .await
            .map_err(|status| match status.code() {
                tonic::Code::NotFound => MiniRayError::TaskFailed(status.message().to_string()),
                _ => status_error(status),
            })?
            .into_inner();

        let _task_id = TaskId::from_string(&response.task_id)?;
        let output_id = ObjectId::from_string(&response.output_id)?;
        Ok(ObjectRef::new(output_id))
    }

    /// Poll until the object exists or its producer fails. `MiniRayError::TaskFailed` means
    /// the producer failed terminally; a timeout leaves the task running.
    pub async fn wait<T>(&self, object_ref: ObjectRef<T>, timeout: Duration) -> Result<T>
    where
        T: DeserializeOwned + 'static,
    {
        let deadline = Instant::now() + timeout;
        let mut delay = Duration::from_millis(2);
        loop {
            match self.get(object_ref).await {
                Ok(value) => return Ok(value),
                Err(error @ MiniRayError::TaskFailed(_)) => return Err(error),
                Err(error) if Instant::now() >= deadline => {
                    return Err(MiniRayError::Transport(format!(
                        "timed out after {timeout:?} waiting for {}: {error}",
                        object_ref.id()
                    )))
                }
                Err(_) => {
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(Duration::from_millis(50));
                }
            }
        }
    }

    /// Read the head's replica registry (empty `model` lists every model).
    pub async fn list_replicas(&self, model: &str) -> Result<Vec<RegisteredReplica>> {
        let response = self
            .inner
            .lock()
            .await
            .list_replicas(ListReplicasRequest {
                model: model.to_string(),
            })
            .await
            .map_err(status_error)?
            .into_inner();
        response
            .replicas
            .into_iter()
            .map(RegisteredReplica::from_wire)
            .collect()
    }
}

impl RegisteredReplica {
    fn from_wire(entry: ReplicaEntry) -> Result<Self> {
        use mini_ray_core::serving::ReplicaStatus;
        use mini_ray_proto::miniray::v1::ReplicaStatus as Wire;
        let report = entry
            .report
            .ok_or_else(|| MiniRayError::Decode("replica entry without report".to_string()))?;
        let status = match Wire::try_from(report.status) {
            Ok(Wire::Ready) => ReplicaStatus::Ready,
            Ok(Wire::Stopped) => ReplicaStatus::Stopped,
            _ => ReplicaStatus::Failed,
        };
        Ok(Self {
            actor_id: ActorId::from_string(&report.actor_id)?,
            worker_id: entry.worker_id,
            replica_id: report.replica_id,
            model: report.model,
            status,
            pid: report.pid,
            requests_completed: report.requests_completed,
            requests_failed: report.requests_failed,
            tokens_generated: report.tokens_generated,
        })
    }
}

fn object_ref_ids(refs: Vec<ObjectRef<()>>) -> Vec<String> {
    refs.into_iter()
        .map(|object_ref| object_ref.id().to_string())
        .collect()
}

fn transport_error(error: tonic::transport::Error) -> MiniRayError {
    MiniRayError::Transport(error.to_string())
}

fn status_error(error: tonic::Status) -> MiniRayError {
    match error.code() {
        tonic::Code::FailedPrecondition => MiniRayError::TaskFailed(error.message().to_string()),
        tonic::Code::NotFound => MiniRayError::Transport(error.message().to_string()),
        _ => MiniRayError::Transport(error.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn object_ref_ids_preserves_dependency_order() {
        let first = ObjectRef::<()>::new(ObjectId::new());
        let second = ObjectRef::<()>::new(ObjectId::new());

        let ids = object_ref_ids(vec![first, second]);

        assert_eq!(ids, vec![first.id().to_string(), second.id().to_string()]);
    }

    #[test]
    fn failed_precondition_status_maps_to_task_failed() {
        let err = status_error(tonic::Status::failed_precondition("object output failed"));

        assert!(matches!(
            err,
            MiniRayError::TaskFailed(message) if message == "object output failed"
        ));
    }
}
