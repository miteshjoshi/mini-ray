#![cfg(unix)]
//! A persistent replica created and called through head -> scheduler -> worker -> process.

use mini_ray_client::Client;
use mini_ray_core::serving::{
    FinishReason, GenerateRequest, GenerateResponse, ReplicaInfo, ReplicaSpec, ReplicaStatus,
    GENERATE_METHOD, INFO_METHOD, REPLICA_ACTOR_TYPE,
};
use mini_ray_core::{ActorRef, MiniRayError, ObjectRef, Result};
use mini_ray_runtime::{ActorRegistry, TaskRegistry};
use mini_ray_worker::replica_actor::{register_replica_actor, ReplicaHostConfig};
use mini_ray_worker::{Worker, WorkerConfig};
use serde::de::DeserializeOwned;
use std::net::{SocketAddr, TcpListener};
use std::path::PathBuf;
use std::time::Duration;

struct LlmReplica;

async fn start_head() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    tokio::spawn(async move {
        mini_ray_head::serve(address).await.unwrap();
    });
    address
}

async fn connect_client(address: SocketAddr) -> Client {
    let endpoint = format!("http://{address}");
    for _ in 0..50 {
        if let Ok(client) = Client::connect(&endpoint).await {
            return client;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("head server did not start at {endpoint}");
}

async fn replica_worker(address: SocketAddr, output: &std::path::Path) -> Result<Worker> {
    let python = std::env::var_os("MINIRAY_TEST_PYTHON").unwrap_or_else(|| "python3".into());
    let script = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../python/mini_ray_worker/replica_worker.py");
    let mut host = ReplicaHostConfig::new(python, script, output.join("replicas"));
    host.runtime_root = Some(output.to_path_buf());
    host.startup_timeout = Duration::from_secs(10);
    host.request_timeout = Duration::from_secs(5);
    let mut actors = ActorRegistry::new();
    let board = mini_ray_worker::ReplicaBoard::new();
    register_replica_actor(&mut actors, host, board.clone())?;
    let mut worker = Worker::connect_with_actors(
        WorkerConfig::new(format!("http://{address}"), 1),
        TaskRegistry::new(),
        actors,
    )
    .await?
    .with_replica_board(board);
    worker.register().await?;
    Ok(worker)
}

/// Drive the worker until the object resolves or its producer fails terminally.
async fn run_until<T: DeserializeOwned + 'static>(
    worker: &mut Worker,
    client: &Client,
    object: ObjectRef<T>,
) -> Result<T> {
    for _ in 0..20 {
        worker.poll_and_execute_once().await?;
        match client.get(object).await {
            Ok(value) => return Ok(value),
            Err(error @ MiniRayError::TaskFailed(_)) => return Err(error),
            Err(_) => {}
        }
    }
    panic!("object was not produced");
}

async fn generate(
    client: &Client,
    replica: ActorRef<LlmReplica>,
    prompt: &str,
) -> Result<ObjectRef<GenerateResponse>> {
    let request = client
        .put(GenerateRequest {
            prompt: prompt.to_string(),
            max_tokens: 8,
        })
        .await?;
    client
        .call_actor::<LlmReplica, GenerateRequest, GenerateResponse>(
            replica,
            GENERATE_METHOD,
            vec![request],
        )
        .await
}

#[tokio::test]
async fn persistent_replica_serves_repeated_requests_through_mini_ray() -> Result<()> {
    let directory = tempfile::Builder::new()
        .prefix("mr-e2e-")
        .tempdir()
        .unwrap();
    let address = start_head().await;
    let client = connect_client(address).await;
    let mut worker = replica_worker(address, directory.path()).await?;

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
    let info = run_until(&mut worker, &client, info).await?;
    assert_eq!(info.model, "fixture-echo");
    assert_eq!(info.status, ReplicaStatus::Ready);
    assert_eq!(info.requests_completed, 0);

    for (index, prompt) in ["first request", "second request here", "third"]
        .into_iter()
        .enumerate()
    {
        let response = generate(&client, replica, prompt).await?;
        let response = run_until(&mut worker, &client, response).await?;
        assert_eq!(response.text, prompt);
        assert_eq!(response.finish_reason, FinishReason::Stop);
        assert_eq!(response.replica_id, info.replica_id, "same replica");
        assert_eq!(
            response.replica_pid, info.pid,
            "same process, model loaded once"
        );
        assert_eq!(response.replica_requests_completed, index as u64 + 1);
    }

    // A request-level engine failure fails that call only; the replica keeps serving.
    let failed = generate(&client, replica, "!fail this one").await?;
    let error = run_until(&mut worker, &client, failed).await.unwrap_err();
    assert!(
        error.to_string().contains("fixture_request_failure"),
        "{error}"
    );
    let after = generate(&client, replica, "still serving").await?;
    let after = run_until(&mut worker, &client, after).await?;
    assert_eq!(after.text, "still serving");
    assert_eq!(after.replica_pid, info.pid);
    Ok(())
}

#[tokio::test]
async fn crashed_replica_fails_later_requests_fast() -> Result<()> {
    let directory = tempfile::Builder::new()
        .prefix("mr-e2e-")
        .tempdir()
        .unwrap();
    let address = start_head().await;
    let client = connect_client(address).await;
    let mut worker = replica_worker(address, directory.path()).await?;

    let spec = client
        .put(ReplicaSpec {
            model: "fixture-echo".to_string(),
        })
        .await?;
    let replica = client
        .create_actor::<LlmReplica, ReplicaSpec>(REPLICA_ACTOR_TYPE, vec![spec])
        .await?;

    let crashed = generate(&client, replica, "!crash now").await?;
    let error = run_until(&mut worker, &client, crashed).await.unwrap_err();
    // Actor calls default to max_retries = 1. The first attempt sees the crash; the scheduler
    // retries on the same (now failed) replica, so the terminal error is the retry's. Moving
    // retries to a different replica is router work for the replica-pool milestone.
    assert!(
        error.to_string().contains("cannot accept requests"),
        "{error}"
    );

    let unit = client.put(()).await?;
    let info = client
        .call_actor::<LlmReplica, (), ReplicaInfo>(replica, INFO_METHOD, vec![unit])
        .await?;
    let info = run_until(&mut worker, &client, info).await?;
    assert_eq!(info.status, ReplicaStatus::Failed);

    let next = generate(&client, replica, "hello").await?;
    let error = run_until(&mut worker, &client, next).await.unwrap_err();
    assert!(
        error.to_string().contains("cannot accept requests"),
        "{error}"
    );
    Ok(())
}
