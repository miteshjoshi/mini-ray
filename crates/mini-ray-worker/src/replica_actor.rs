//! Hosts a persistent LLM replica as a mini-ray actor.
//!
//! The actor constructor starts one replica process (`mini_ray_launcher::Replica`) and blocks
//! until the model is loaded. Each `generate` call runs one request on that same process.
//! Actor sequencing in the scheduler already guarantees one method at a time per actor,
//! which matches the replica's one-request-at-a-time protocol in this milestone.
//!
//! Tokens are streamed from the engine to the worker, but the actor result is a single
//! object, so the client receives the full text when the request completes.
//!
//! Every state change is written to the worker's [`ReplicaBoard`], which heartbeats carry to
//! the head's replica registry. Routers (`mini_ray_client::ReplicaPool`) read that registry.

use crate::ReplicaBoard;
use mini_ray_core::serving::{
    FinishReason, GenerateOutcome, GenerateRequest, GenerateResponse, ReplicaInfo, ReplicaSpec,
    ReplicaStatus, GENERATE_METHOD, INFO_METHOD, REPLICA_ACTOR_TYPE, TRY_GENERATE_METHOD,
};
use mini_ray_core::{decode, encode, MiniRayError, Result};
use mini_ray_launcher::serve::FinishReason as WireFinishReason;
use mini_ray_launcher::{Replica, ReplicaConfig, ReplicaError, ReplicaState};
use mini_ray_proto::miniray::v1::{ReplicaReport, ReplicaStatus as WireStatus};
use mini_ray_runtime::ActorRegistry;
use std::any::Any;
use std::ffi::OsString;
use std::path::PathBuf;
use std::time::Duration;

/// Worker-local settings for launching replica processes. The model comes from the actor's
/// constructor argument; everything else is decided by the worker that hosts it.
#[derive(Debug, Clone)]
pub struct ReplicaHostConfig {
    pub python_executable: PathBuf,
    pub script_path: PathBuf,
    pub script_args: Vec<OsString>,
    pub env: Vec<(OsString, OsString)>,
    pub output_root: PathBuf,
    pub runtime_root: Option<PathBuf>,
    pub startup_timeout: Duration,
    pub request_timeout: Duration,
}

impl ReplicaHostConfig {
    pub fn new(
        python: impl Into<PathBuf>,
        script: impl Into<PathBuf>,
        output_root: impl Into<PathBuf>,
    ) -> Self {
        Self {
            python_executable: python.into(),
            script_path: script.into(),
            script_args: Vec::new(),
            env: Vec::new(),
            output_root: output_root.into(),
            runtime_root: None,
            startup_timeout: Duration::from_secs(120),
            request_timeout: Duration::from_secs(120),
        }
    }

    fn replica_config(&self, spec: &ReplicaSpec) -> ReplicaConfig {
        let mut config = ReplicaConfig::new(
            &self.python_executable,
            &self.script_path,
            &spec.model,
            &self.output_root,
        );
        config.script_args.clone_from(&self.script_args);
        config.env.clone_from(&self.env);
        if let Some(runtime_root) = &self.runtime_root {
            config.runtime_root.clone_from(runtime_root);
        }
        config.startup_timeout = self.startup_timeout;
        config.request_timeout = self.request_timeout;
        config
    }
}

struct HostedReplica {
    actor_id: String,
    replica: Replica,
    board: ReplicaBoard,
}

impl HostedReplica {
    fn publish(&mut self) {
        let info = info(&mut self.replica);
        self.board.update(ReplicaReport {
            actor_id: self.actor_id.clone(),
            replica_id: info.replica_id,
            model: info.model,
            status: wire_status(info.status) as i32,
            pid: info.pid,
            requests_completed: info.requests_completed,
            requests_failed: info.requests_failed,
            tokens_generated: info.tokens_generated,
        });
    }
}

/// Register the `LlmReplica` actor type. Each replica publishes its status to `board`, which
/// the worker reports to the head's replica registry (see `Worker::with_replica_board`).
pub fn register_replica_actor(
    actors: &mut ActorRegistry,
    host: ReplicaHostConfig,
    board: ReplicaBoard,
) -> Result<()> {
    let constructor_board = board.clone();
    actors.register_constructor_with_context_raw(REPLICA_ACTOR_TYPE, move |context, args| {
        let [arg] = args.as_slice() else {
            return Err(MiniRayError::TaskFailed(format!(
                "{REPLICA_ACTOR_TYPE} expects one ReplicaSpec argument, got {}",
                args.len()
            )));
        };
        let spec: ReplicaSpec = decode(arg)?;
        let replica = match Replica::start(host.replica_config(&spec)) {
            Ok(replica) => replica,
            Err(error) => {
                // Record the failed start so routers stop waiting for this replica.
                constructor_board.update(ReplicaReport {
                    actor_id: context.actor_id.clone(),
                    model: spec.model.clone(),
                    status: WireStatus::Failed as i32,
                    ..Default::default()
                });
                return Err(MiniRayError::TaskFailed(format!(
                    "replica for {} failed to start: {error}",
                    spec.model
                )));
            }
        };
        let mut hosted = HostedReplica {
            actor_id: context.actor_id.clone(),
            replica,
            board: constructor_board.clone(),
        };
        hosted.publish();
        Ok(Box::new(hosted) as Box<dyn Any + Send>)
    })?;

    actors.register_method_raw(REPLICA_ACTOR_TYPE, INFO_METHOD, |actor, args| {
        let hosted = downcast(actor)?;
        if let [arg] = args.as_slice() {
            let () = decode(arg)?;
        }
        hosted.publish();
        encode(&info(&mut hosted.replica))
    })?;

    actors.register_method_raw(REPLICA_ACTOR_TYPE, GENERATE_METHOD, |actor, args| {
        let hosted = downcast(actor)?;
        let result = run_generate(hosted, &args);
        hosted.publish();
        encode(&result?)
    })?;

    actors.register_method_raw(REPLICA_ACTOR_TYPE, TRY_GENERATE_METHOD, |actor, args| {
        let hosted = downcast(actor)?;
        let result = run_generate(hosted, &args);
        hosted.publish();
        let outcome = match result {
            Ok(response) => GenerateOutcome::Completed(response),
            Err(GenerateError::Request { code, message }) => {
                GenerateOutcome::RequestFailed { code, message }
            }
            // Replica failures stay task failures so the router retries elsewhere.
            Err(error) => return Err(error.into()),
        };
        encode(&outcome)
    })?;
    Ok(())
}

enum GenerateError {
    Request { code: String, message: String },
    Other(MiniRayError),
}

impl From<GenerateError> for MiniRayError {
    fn from(error: GenerateError) -> Self {
        match error {
            GenerateError::Request { code, message } => {
                MiniRayError::TaskFailed(format!("request failed with {code}: {message}"))
            }
            GenerateError::Other(error) => error,
        }
    }
}

fn run_generate(
    hosted: &mut HostedReplica,
    args: &[Vec<u8>],
) -> std::result::Result<GenerateResponse, GenerateError> {
    let [arg] = args else {
        return Err(GenerateError::Other(MiniRayError::TaskFailed(format!(
            "{GENERATE_METHOD} expects one GenerateRequest argument, got {}",
            args.len()
        ))));
    };
    let request: GenerateRequest = decode(arg).map_err(GenerateError::Other)?;
    let replica = &mut hosted.replica;
    let completion = replica
        .generate(
            mini_ray_launcher::GenerateRequest::new(request.prompt, request.max_tokens),
            |_| {},
        )
        .map_err(|error| match error {
            ReplicaError::Request { code, message } => GenerateError::Request { code, message },
            ReplicaError::InvalidRequest(error) => GenerateError::Request {
                code: "invalid_request".to_string(),
                message: error.to_string(),
            },
            error => GenerateError::Other(MiniRayError::TaskFailed(format!(
                "replica {}: {error}",
                replica.replica_id()
            ))),
        })?;
    let health = replica.health();
    Ok(GenerateResponse {
        text: completion.text(),
        request_id: completion.request_id,
        replica_id: health.replica_id,
        replica_pid: health.pid,
        chunks: completion.chunks,
        prompt_tokens: completion.prompt_tokens,
        completion_tokens: completion.completion_tokens,
        finish_reason: match completion.finish_reason {
            WireFinishReason::Stop => FinishReason::Stop,
            WireFinishReason::Length => FinishReason::Length,
        },
        time_to_first_token_micros: completion.time_to_first_token.map(micros),
        latency_micros: micros(completion.latency),
        replica_requests_completed: health.requests_completed,
    })
}

fn downcast(actor: &mut dyn Any) -> Result<&mut HostedReplica> {
    actor
        .downcast_mut::<HostedReplica>()
        .ok_or_else(|| MiniRayError::TaskFailed(format!("{REPLICA_ACTOR_TYPE} state mismatch")))
}

fn info(replica: &mut Replica) -> ReplicaInfo {
    let health = replica.health();
    ReplicaInfo {
        replica_id: health.replica_id,
        model: health.model,
        pid: health.pid,
        status: match health.state {
            ReplicaState::Ready => ReplicaStatus::Ready,
            ReplicaState::Failed => ReplicaStatus::Failed,
            ReplicaState::Stopped => ReplicaStatus::Stopped,
        },
        requests_completed: health.requests_completed,
        requests_failed: health.requests_failed,
        tokens_generated: health.tokens_generated,
    }
}

fn wire_status(status: ReplicaStatus) -> WireStatus {
    match status {
        ReplicaStatus::Ready => WireStatus::Ready,
        ReplicaStatus::Failed => WireStatus::Failed,
        ReplicaStatus::Stopped => WireStatus::Stopped,
    }
}

impl Drop for HostedReplica {
    fn drop(&mut self) {
        // The process is shut down by Replica's own Drop; record that it is gone.
        let mut report = ReplicaReport {
            actor_id: self.actor_id.clone(),
            replica_id: self.replica.replica_id().to_string(),
            model: self.replica.model().to_string(),
            status: WireStatus::Stopped as i32,
            pid: self.replica.pid(),
            ..Default::default()
        };
        let health = self.replica.health();
        report.requests_completed = health.requests_completed;
        report.requests_failed = health.requests_failed;
        report.tokens_generated = health.tokens_generated;
        self.board.update(report);
    }
}

fn micros(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
}
