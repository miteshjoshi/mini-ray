use clap::Parser;
use mini_ray_core::Result;
use mini_ray_runtime::{ActorRegistry, TaskRegistry};
use mini_ray_worker::{Worker, WorkerConfig};

#[derive(Debug)]
struct Counter {
    value: u64,
}

#[derive(Debug, Parser)]
#[command(name = "mini-ray-worker")]
#[command(about = "Run a mini-ray worker process")]
struct Args {
    #[arg(long, default_value = "http://127.0.0.1:50051")]
    head: String,
    #[arg(long, default_value_t = 1)]
    slots: u32,
    /// Maximum wait for a RegisterWorker reply in milliseconds (default 5000).
    #[arg(long)]
    register_timeout_ms: Option<std::num::NonZeroU64>,
    /// Maximum wait for a PollTask reply in milliseconds (default 5000).
    #[arg(long)]
    poll_task_timeout_ms: Option<std::num::NonZeroU64>,
    /// Maximum wait for a StartTask acknowledgement in milliseconds (default 5000).
    #[arg(long)]
    start_task_timeout_ms: Option<std::num::NonZeroU64>,
    /// Maximum wait for each input fetch in milliseconds (default 5000).
    #[arg(long)]
    input_fetch_timeout_ms: Option<std::num::NonZeroU64>,
    /// Maximum wait for each CompleteTask or FailTask RPC in milliseconds (default 5000).
    #[arg(long)]
    task_report_timeout_ms: Option<std::num::NonZeroU64>,
    /// Maximum wait for UnregisterWorker in milliseconds (default 5000).
    #[arg(long)]
    unregister_timeout_ms: Option<std::num::NonZeroU64>,
    /// Host `LlmReplica` actors using this replica script (for example
    /// python/mini_ray_worker/replica_worker.py).
    #[arg(long)]
    replica_script: Option<std::path::PathBuf>,
    /// Python interpreter used for replica processes.
    #[arg(long, default_value = "python3")]
    replica_python: std::path::PathBuf,
    /// Directory for per-replica stdout/stderr logs.
    #[arg(long)]
    replica_output: Option<std::path::PathBuf>,
    /// Extra argument passed to the replica script (repeatable), e.g.
    /// --replica-arg=--engine --replica-arg=vllm --replica-arg=--engine-arg
    /// --replica-arg=gpu_memory_utilization=0.85
    #[arg(long = "replica-arg", allow_hyphen_values = true)]
    replica_args: Vec<String>,
    /// Environment variable for replica processes as KEY=VALUE (repeatable), e.g.
    /// CUDA_VISIBLE_DEVICES=0
    #[arg(long = "replica-env")]
    replica_env: Vec<String>,
    /// Seconds allowed for a replica to start and load its model.
    #[arg(long, default_value_t = 600)]
    replica_startup_timeout: u64,
    /// Seconds allowed for one generate request.
    #[arg(long, default_value_t = 300)]
    replica_request_timeout: u64,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    tracing_subscriber::fmt()
        .json()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .init();
    let mut registry = TaskRegistry::new();
    registry.register_unary("add_one", |value: u64| value + 1)?;
    registry.register_binary("add", |left: u64, right: u64| left + right)?;
    let mut actor_registry = ActorRegistry::new();
    actor_registry
        .register_constructor_unary("Counter", |initial: u64| Counter { value: initial })?;
    actor_registry.register_method_unary(
        "Counter",
        "increment",
        |counter: &mut Counter, delta: u64| {
            counter.value += delta;
            counter.value
        },
    )?;

    let replica_board = mini_ray_worker::ReplicaBoard::new();
    if let Some(script) = args.replica_script {
        #[cfg(unix)]
        {
            let output = args
                .replica_output
                .unwrap_or_else(|| std::env::temp_dir().join("mini-ray-replicas"));
            let mut host = mini_ray_worker::replica_actor::ReplicaHostConfig::new(
                args.replica_python,
                script,
                output,
            );
            host.script_args = args.replica_args.into_iter().map(Into::into).collect();
            for pair in args.replica_env {
                let (key, value) = pair.split_once('=').ok_or_else(|| {
                    mini_ray_core::MiniRayError::TaskFailed(format!(
                        "--replica-env expects KEY=VALUE, got {pair}"
                    ))
                })?;
                host.env.push((key.into(), value.into()));
            }
            host.startup_timeout = std::time::Duration::from_secs(args.replica_startup_timeout);
            host.request_timeout = std::time::Duration::from_secs(args.replica_request_timeout);
            mini_ray_worker::replica_actor::register_replica_actor(
                &mut actor_registry,
                host,
                replica_board.clone(),
            )?;
        }
        #[cfg(not(unix))]
        {
            let _ = (
                script,
                args.replica_python,
                args.replica_output,
                args.replica_args,
            );
            return Err(mini_ray_core::MiniRayError::TaskFailed(
                "replica hosting is Unix-only".to_string(),
            ));
        }
    }

    let mut config = WorkerConfig::new(args.head, args.slots);
    if let Some(ms) = args.register_timeout_ms {
        config.register_timeout = std::time::Duration::from_millis(ms.get());
    }
    if let Some(ms) = args.poll_task_timeout_ms {
        config.poll_task_timeout = std::time::Duration::from_millis(ms.get());
    }
    if let Some(ms) = args.start_task_timeout_ms {
        config.start_task_timeout = std::time::Duration::from_millis(ms.get());
    }
    if let Some(ms) = args.input_fetch_timeout_ms {
        config.input_fetch_timeout = std::time::Duration::from_millis(ms.get());
    }
    if let Some(ms) = args.task_report_timeout_ms {
        config.task_report_timeout = std::time::Duration::from_millis(ms.get());
    }
    if let Some(ms) = args.unregister_timeout_ms {
        config.unregister_timeout = std::time::Duration::from_millis(ms.get());
    }
    let worker = Worker::connect_with_actors(config, registry, actor_registry)
        .await?
        .with_replica_board(replica_board);
    worker.run().await
}
