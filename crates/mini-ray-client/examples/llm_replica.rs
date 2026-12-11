//! Create one persistent LLM replica through mini-ray and send it several requests.
//!
//! Start a head, then a worker that can host replicas:
//!   cargo run -p mini-ray-head
//!   cargo run -p mini-ray-worker -- --replica-script python/mini_ray_worker/replica_worker.py
//!   cargo run -p mini-ray-client --example llm_replica
//!
//! The default replica script uses a deterministic echo engine, not a neural network.
use mini_ray_client::Client;
use mini_ray_core::serving::{
    GenerateRequest, GenerateResponse, ReplicaInfo, ReplicaSpec, GENERATE_METHOD, INFO_METHOD,
    REPLICA_ACTOR_TYPE,
};
use mini_ray_core::{MiniRayError, ObjectRef, Result};
use serde::de::DeserializeOwned;
use std::time::Duration;

struct LlmReplica;

#[tokio::main]
async fn main() -> Result<()> {
    let client = Client::connect("http://127.0.0.1:50051").await?;
    let spec = client
        .put(ReplicaSpec {
            model: "fixture-echo".to_string(),
        })
        .await?;
    let replica = client
        .create_actor::<LlmReplica, ReplicaSpec>(REPLICA_ACTOR_TYPE, vec![spec])
        .await?;

    let unit = client.put(()).await?;
    let info = client
        .call_actor::<LlmReplica, (), ReplicaInfo>(replica, INFO_METHOD, vec![unit])
        .await?;
    let info = wait_for(&client, info).await?;
    println!(
        "replica {} ready: model={} pid={}",
        info.replica_id, info.model, info.pid
    );

    for prompt in [
        "hello from mini-ray",
        "the replica stays loaded",
        "third request",
    ] {
        let request = client
            .put(GenerateRequest {
                prompt: prompt.to_string(),
                max_tokens: 16,
            })
            .await?;
        let response = client
            .call_actor::<LlmReplica, GenerateRequest, GenerateResponse>(
                replica,
                GENERATE_METHOD,
                vec![request],
            )
            .await?;
        let response = wait_for(&client, response).await?;
        println!(
            "pid={} served={} tokens={} latency={}us text={:?}",
            response.replica_pid,
            response.replica_requests_completed,
            response.completion_tokens,
            response.latency_micros,
            response.text
        );
    }
    Ok(())
}

async fn wait_for<T: DeserializeOwned + 'static>(
    client: &Client,
    object: ObjectRef<T>,
) -> Result<T> {
    for _ in 0..600 {
        match client.get(object).await {
            Ok(value) => return Ok(value),
            Err(MiniRayError::TaskFailed(error)) => return Err(MiniRayError::TaskFailed(error)),
            Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
        }
    }
    Err(MiniRayError::TaskFailed(
        "timed out waiting for replica".to_string(),
    ))
}
