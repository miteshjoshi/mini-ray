//! Route requests round-robin across a fixed pool of persistent replicas.
//!
//!   cargo run -p mini-ray-head
//!   cargo run -p mini-ray-worker -- --replica-script python/mini_ray_worker/replica_worker.py
//!   cargo run -p mini-ray-worker -- --replica-script python/mini_ray_worker/replica_worker.py
//!   cargo run -p mini-ray-client --example replica_pool
use mini_ray_client::{Client, PoolConfig, ReplicaPool};
use mini_ray_core::serving::GenerateRequest;
use std::time::Duration;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = Client::connect("http://127.0.0.1:50051").await?;
    let config = PoolConfig {
        ready_timeout: Duration::from_secs(120),
        ..PoolConfig::default()
    };
    let pool = ReplicaPool::create(&client, "fixture-echo", 2, config).await?;
    for replica in client.list_replicas("fixture-echo").await? {
        println!(
            "registry: actor={} worker={} pid={} status={:?}",
            replica.actor_id, replica.worker_id, replica.pid, replica.status
        );
    }
    for index in 0..6 {
        let routed = pool
            .generate(GenerateRequest {
                prompt: format!("request number {index}"),
                max_tokens: 16,
            })
            .await?;
        println!(
            "request {index} -> actor={} pid={} attempts={} text={:?}",
            routed.actor_id, routed.response.replica_pid, routed.attempts, routed.response.text
        );
    }
    Ok(())
}
