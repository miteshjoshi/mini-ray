//! Client/worker contract for hosting persistent LLM replicas as mini-ray actors.
//!
//! These types travel through the object store (bincode), so the client and the worker that
//! hosts the replica must agree on them.

use serde::{Deserialize, Serialize};

/// Actor type registered by workers that can host replicas.
pub const REPLICA_ACTOR_TYPE: &str = "LlmReplica";
/// Method: [`GenerateRequest`] -> [`GenerateResponse`].
pub const GENERATE_METHOD: &str = "generate";
/// Method: `()` -> [`ReplicaInfo`]. Calling it right after creation forces the model load.
pub const INFO_METHOD: &str = "info";

/// Constructor argument for a replica actor.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicaSpec {
    pub model: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GenerateRequest {
    pub prompt: String,
    pub max_tokens: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum FinishReason {
    Stop,
    Length,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GenerateResponse {
    pub request_id: String,
    pub replica_id: String,
    pub replica_pid: u32,
    pub text: String,
    /// Text chunks as streamed by the engine; one chunk can carry several tokens.
    pub chunks: Vec<String>,
    pub prompt_tokens: u32,
    pub completion_tokens: u32,
    pub finish_reason: FinishReason,
    pub time_to_first_token_micros: Option<u64>,
    pub latency_micros: u64,
    /// Requests this replica has completed, including this one.
    pub replica_requests_completed: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReplicaStatus {
    Ready,
    Failed,
    Stopped,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicaInfo {
    pub replica_id: String,
    pub model: String,
    pub pid: u32,
    pub status: ReplicaStatus,
    pub requests_completed: u64,
    pub requests_failed: u64,
    pub tokens_generated: u64,
}

/// Method: [`GenerateRequest`] -> [`GenerateOutcome`]. Unlike `generate`, a failure that
/// belongs to the request is returned as a value, so a router can tell it apart from a
/// replica failure (which still fails the task) and retry only the latter elsewhere.
pub const TRY_GENERATE_METHOD: &str = "try_generate";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum GenerateOutcome {
    Completed(GenerateResponse),
    /// The engine rejected this request; the replica is still serving.
    RequestFailed {
        code: String,
        message: String,
    },
}
