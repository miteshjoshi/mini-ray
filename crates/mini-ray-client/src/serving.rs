//! Request routing over a fixed pool of persistent LLM replicas.
//!
//! `ReplicaPool` creates (or discovers) `LlmReplica` actors for one model, reads which of
//! them are ready from the head's replica registry, and sends each request to the next ready
//! replica in round-robin order.
//!
//! Failure handling:
//! - The engine rejects a request (`GenerateOutcome::RequestFailed`): returned to the caller
//!   as [`PoolError::Request`]; no retry, since another replica would reject it too.
//! - The replica or its worker fails (the task fails): that replica is excluded for the
//!   pool's lifetime and the request is retried on the next ready replica, up to
//!   `max_attempts`. Scheduler retries are disabled for these calls, so a retry never lands
//!   on the same failed replica.
//!
//! This milestone's router is a client library: each client routes its own requests and has
//! no view of other clients' load. Queue depth and token-aware choices come later.

use crate::Client;
use mini_ray_core::serving::{
    GenerateOutcome, GenerateRequest, GenerateResponse, ReplicaInfo, ReplicaSpec, ReplicaStatus,
    INFO_METHOD, REPLICA_ACTOR_TYPE, TRY_GENERATE_METHOD,
};
use mini_ray_core::{ActorId, ActorRef, MiniRayError};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};
use thiserror::Error;

/// Marker type for replica actor handles.
#[derive(Debug)]
pub struct LlmReplica;

/// One row of the head's replica registry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegisteredReplica {
    pub actor_id: ActorId,
    pub worker_id: String,
    pub replica_id: String,
    pub model: String,
    pub status: ReplicaStatus,
    pub pid: u32,
    pub requests_completed: u64,
    pub requests_failed: u64,
    pub tokens_generated: u64,
}

#[derive(Debug, Clone)]
pub struct PoolConfig {
    /// Time allowed for every replica to load its model and appear in the registry.
    pub ready_timeout: Duration,
    /// Client-side wait for one attempt. Keep it above the worker's request timeout so the
    /// replica, not the client, decides when a request has hung.
    pub request_timeout: Duration,
    /// Replicas tried per request, including the first.
    pub max_attempts: usize,
    /// How often `wait_ready` polls the registry.
    pub poll_interval: Duration,
}

impl Default for PoolConfig {
    fn default() -> Self {
        Self {
            ready_timeout: Duration::from_secs(900),
            request_timeout: Duration::from_secs(600),
            max_attempts: 3,
            poll_interval: Duration::from_millis(100),
        }
    }
}

#[derive(Debug, Error)]
pub enum PoolError {
    #[error("request failed with {code}: {message}")]
    Request { code: String, message: String },
    #[error("no ready replica for model {model}")]
    NoReadyReplica { model: String },
    #[error("request failed on {attempts} replicas; last error: {last}")]
    Exhausted { attempts: usize, last: String },
    #[error("replicas not ready after {waited:?}: {ready} of {expected} ready")]
    NotReady {
        waited: Duration,
        ready: usize,
        expected: usize,
    },
    #[error(transparent)]
    MiniRay(#[from] MiniRayError),
}

impl PoolError {
    /// True when retrying the same request could succeed.
    pub fn is_retryable(&self) -> bool {
        !matches!(self, Self::Request { .. })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoutedResponse {
    pub response: GenerateResponse,
    /// Replica actor that produced the response.
    pub actor_id: ActorId,
    /// Replicas tried, including the successful one.
    pub attempts: usize,
}

#[derive(Debug, Default)]
struct RouteState {
    /// Ready members, in a stable order, as of the last registry refresh.
    ready: Vec<ActorId>,
    /// Members observed failing. Failed replicas do not recover in this milestone.
    failed: HashSet<ActorId>,
    routed: HashMap<ActorId, u64>,
}

#[derive(Debug)]
pub struct ReplicaPool {
    client: Client,
    model: String,
    members: Vec<ActorId>,
    config: PoolConfig,
    next: AtomicUsize,
    state: Mutex<RouteState>,
}

impl ReplicaPool {
    /// Create `count` replica actors for `model`, start them, and wait until the registry
    /// reports each one as ready or failed. Fails if none become ready.
    pub async fn create(
        client: &Client,
        model: impl Into<String>,
        count: usize,
        config: PoolConfig,
    ) -> Result<Self, PoolError> {
        let model = model.into();
        let spec = client
            .put(ReplicaSpec {
                model: model.clone(),
            })
            .await?;
        let unit = client.put(()).await?;
        let mut members = Vec::with_capacity(count);
        for _ in 0..count {
            // No restarts: a replica that loses its worker is replaced by routing elsewhere.
            let actor = client
                .create_actor_refs_with_restarts::<LlmReplica>(
                    REPLICA_ACTOR_TYPE,
                    vec![spec.erase()],
                    0,
                )
                .await?;
            // Actors are constructed on their first call; this one loads the model.
            client
                .call_actor_refs_with_retries::<ReplicaInfo>(
                    actor.erase(),
                    INFO_METHOD,
                    vec![unit.erase()],
                    0,
                )
                .await?;
            members.push(actor.id());
        }
        let pool = Self::with_members(client, model, members, config);
        pool.wait_ready().await?;
        Ok(pool)
    }

    /// Route over replicas that already exist for `model` and are ready now.
    pub async fn discover(
        client: &Client,
        model: impl Into<String>,
        config: PoolConfig,
    ) -> Result<Self, PoolError> {
        let model = model.into();
        let members = client
            .list_replicas(&model)
            .await?
            .into_iter()
            .filter(|replica| replica.status == ReplicaStatus::Ready)
            .map(|replica| replica.actor_id)
            .collect();
        let pool = Self::with_members(client, model, members, config);
        pool.refresh().await?;
        Ok(pool)
    }

    fn with_members(
        client: &Client,
        model: String,
        members: Vec<ActorId>,
        config: PoolConfig,
    ) -> Self {
        Self {
            client: client.clone(),
            model,
            members,
            config,
            next: AtomicUsize::new(0),
            state: Mutex::new(RouteState::default()),
        }
    }

    pub fn model(&self) -> &str {
        &self.model
    }

    pub fn members(&self) -> &[ActorId] {
        &self.members
    }

    /// Ready members as of the last refresh, excluding replicas this pool saw fail.
    pub fn ready(&self) -> Vec<ActorId> {
        self.lock().ready.clone()
    }

    /// Requests successfully routed to each member by this pool.
    pub fn routed_counts(&self) -> HashMap<ActorId, u64> {
        self.lock().routed.clone()
    }

    /// Poll the registry until every member is ready or failed. Errors if the timeout passes
    /// first or if no member is ready.
    pub async fn wait_ready(&self) -> Result<usize, PoolError> {
        let started = Instant::now();
        loop {
            let registry = self.registry().await?;
            // A replica appears in the registry once its start has finished either way.
            let settled = self
                .members
                .iter()
                .all(|member| registry.contains_key(member));
            let ready = self.apply(&registry);
            if settled {
                return if ready > 0 {
                    Ok(ready)
                } else {
                    Err(PoolError::NoReadyReplica {
                        model: self.model.clone(),
                    })
                };
            }
            if started.elapsed() >= self.config.ready_timeout {
                return Err(PoolError::NotReady {
                    waited: started.elapsed(),
                    ready,
                    expected: self.members.len(),
                });
            }
            tokio::time::sleep(self.config.poll_interval).await;
        }
    }

    /// Re-read the registry. Returns the number of ready members.
    pub async fn refresh(&self) -> Result<usize, PoolError> {
        let registry = self.registry().await?;
        Ok(self.apply(&registry))
    }

    /// Route one request: round-robin over ready replicas, failing over on replica errors.
    pub async fn generate(&self, request: GenerateRequest) -> Result<RoutedResponse, PoolError> {
        let request_ref = self.client.put(request).await?;
        let mut last_error = None;
        let mut attempts = 0;
        for attempt in 1..=self.config.max_attempts.max(1) {
            let Some(actor_id) = self.pick().await? else {
                break;
            };
            attempts = attempt;
            let actor = ActorRef::<LlmReplica>::new(actor_id);
            let submission = self
                .client
                .call_actor_refs_with_retries::<GenerateOutcome>(
                    actor.erase(),
                    TRY_GENERATE_METHOD,
                    vec![request_ref.erase()],
                    0,
                )
                .await;
            // A cached actor can already be gone when we submit the request.
            let outcome = match submission {
                Ok(output) => self.client.wait(output, self.config.request_timeout).await,
                Err(error) => Err(error),
            };
            match outcome {
                Ok(GenerateOutcome::Completed(response)) => {
                    *self.lock().routed.entry(actor_id).or_default() += 1;
                    return Ok(RoutedResponse {
                        response,
                        actor_id,
                        attempts: attempt,
                    });
                }
                Ok(GenerateOutcome::RequestFailed { code, message }) => {
                    return Err(PoolError::Request { code, message });
                }
                Err(MiniRayError::TaskFailed(error)) => {
                    // The replica, its process, or its worker failed: stop routing to it.
                    self.mark_failed(actor_id);
                    last_error = Some(error);
                }
                // A client-side timeout or transport error says nothing certain about the
                // replica, and the attempt may still be running: report it, don't fail over.
                Err(error) => return Err(error.into()),
            }
        }
        match last_error {
            Some(last) => Err(PoolError::Exhausted { attempts, last }),
            None => Err(PoolError::NoReadyReplica {
                model: self.model.clone(),
            }),
        }
    }

    async fn pick(&self) -> Result<Option<ActorId>, PoolError> {
        if self.lock().ready.is_empty() {
            self.refresh().await?;
        }
        let state = self.lock();
        if state.ready.is_empty() {
            return Ok(None);
        }
        let index = self.next.fetch_add(1, Ordering::Relaxed) % state.ready.len();
        Ok(Some(state.ready[index]))
    }

    fn mark_failed(&self, actor_id: ActorId) {
        let mut state = self.lock();
        state.failed.insert(actor_id);
        state.ready.retain(|member| *member != actor_id);
    }

    async fn registry(&self) -> Result<HashMap<ActorId, ReplicaStatus>, PoolError> {
        Ok(self
            .client
            .list_replicas(&self.model)
            .await?
            .into_iter()
            .map(|replica| (replica.actor_id, replica.status))
            .collect())
    }

    fn apply(&self, registry: &HashMap<ActorId, ReplicaStatus>) -> usize {
        let mut state = self.lock();
        for member in &self.members {
            if matches!(
                registry.get(member),
                Some(ReplicaStatus::Failed | ReplicaStatus::Stopped)
            ) {
                state.failed.insert(*member);
            }
        }
        let ready: Vec<ActorId> = self
            .members
            .iter()
            .copied()
            .filter(|member| {
                registry.get(member) == Some(&ReplicaStatus::Ready)
                    && !state.failed.contains(member)
            })
            .collect();
        state.ready = ready;
        state.ready.len()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, RouteState> {
        self.state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }
}
