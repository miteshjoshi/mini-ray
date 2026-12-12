//! Real-process task benchmarks. See docs/benchmarks.md for measurement boundaries.
use clap::{Args, Parser, Subcommand};
use mini_ray_client::Client;
use mini_ray_core::{decode, ObjectRef};
use mini_ray_proto::miniray::v1::{head_client::HeadClient, GetObjectRequest};
use mini_ray_runtime::TaskRegistry;
use mini_ray_worker::{Worker, WorkerConfig};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::error::Error;
use std::fs::{self, File};
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::task::JoinSet;
use tonic::transport::Channel;

type Result<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;

#[derive(Parser)]
struct Cli {
    #[command(subcommand)]
    command: Mode,
}

#[derive(Subcommand)]
enum Mode {
    /// Start an isolated local cluster, measure tasks, then kill an in-flight worker.
    Run(RunConfig),
    #[command(hide = true)]
    Head {
        #[arg(long)]
        bind: SocketAddr,
    },
    #[command(hide = true)]
    Worker {
        head: String,
        #[arg(long)]
        slots: u32,
        #[arg(long)]
        poll_ms: u64,
        #[arg(long)]
        ready: PathBuf,
        #[arg(long)]
        hold_marker: Option<PathBuf>,
    },
}

#[derive(Args, Clone, Serialize)]
struct RunConfig {
    #[arg(long, default_value_t = 1000)]
    tasks: usize,
    #[arg(long, default_value_t = 100)]
    warmup: usize,
    #[arg(long, default_value_t = 32)]
    concurrency: usize,
    #[arg(long, default_value_t = 2)]
    workers: usize,
    #[arg(long, default_value_t = 4)]
    slots: u32,
    #[arg(long, default_value_t = 100)]
    poll_ms: u64,
    #[arg(long, default_value_t = 3)]
    repetitions: usize,
    #[arg(long, default_value_t = 3)]
    recovery_trials: usize,
    #[arg(long, default_value_t = 1)]
    result_poll_ms: u64,
    #[arg(long, default_value_t = 30)]
    timeout_s: u64,
    /// New directory; existing results are never overwritten.
    #[arg(long)]
    output: PathBuf,
}

#[derive(Clone, Serialize, Deserialize)]
struct TaskOutput {
    started_unix_ns: u64,
    pid: u32,
    value: u64,
}

#[derive(Serialize)]
struct Sample {
    task_index: usize,
    worker_pid: u32,
    submit_rpc_ms: f64,
    dispatch_ms: f64,
    end_to_end_ms: f64,
}

#[derive(Serialize)]
struct Distribution {
    min: f64,
    p50: f64,
    p95: f64,
    p99: f64,
    max: f64,
}

fn distribution(mut values: Vec<f64>) -> Distribution {
    values.sort_by(f64::total_cmp);
    let percentile = |p: f64| values[((p * values.len() as f64).ceil() as usize).max(1) - 1];
    Distribution {
        min: values[0],
        p50: percentile(0.50),
        p95: percentile(0.95),
        p99: percentile(0.99),
        max: values[values.len() - 1],
    }
}

struct Process(Child);

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn spawn(args: &[String], logs: &Path, name: &str) -> Result<Process> {
    let child = Command::new(std::env::current_exe()?)
        .args(args)
        // Bound Tokio threads on large hosts; leave room for task execution and heartbeats.
        .env("TOKIO_WORKER_THREADS", "2")
        .stdin(Stdio::null())
        .stdout(File::create(logs.join(format!("{name}.stdout.log")))?)
        .stderr(File::create(logs.join(format!("{name}.stderr.log")))?)
        .spawn()?;
    Ok(Process(child))
}

fn unix_ns() -> Result<u64> {
    Ok(SystemTime::now()
        .duration_since(UNIX_EPOCH)?
        .as_nanos()
        .try_into()?)
}

async fn connect(endpoint: &str) -> Result<Client> {
    Ok(tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Ok(client) = Client::connect(endpoint).await {
                break client;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await?)
}

async fn wait_file(path: &Path, child: &mut Process) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(10), async {
        while !path.exists() {
            if let Some(status) = child.0.try_wait()? {
                return Err(format!("child exited with {status}; see logs").into());
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        Ok(())
    })
    .await?
}

async fn head(logs: &Path) -> Result<(Process, String)> {
    // Small bind/serve race; a failed bind is caught by the bounded readiness wait.
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let address = listener.local_addr()?;
    drop(listener);
    let process = spawn(
        &["head".into(), "--bind".into(), address.to_string()],
        logs,
        "head",
    )?;
    let endpoint = format!("http://{address}");
    connect(&endpoint).await?;
    Ok((process, endpoint))
}

async fn worker(
    endpoint: &str,
    cfg: &RunConfig,
    logs: &Path,
    index: usize,
    hold: bool,
) -> Result<Process> {
    let ready = logs.join(format!("worker-{index}.ready"));
    let mut args = vec![
        "worker".into(),
        endpoint.into(),
        "--slots".into(),
        cfg.slots.to_string(),
        "--poll-ms".into(),
        cfg.poll_ms.to_string(),
        "--ready".into(),
        ready.to_string_lossy().into_owned(),
    ];
    if hold {
        args.extend([
            "--hold-marker".into(),
            logs.join("in-flight.json").to_string_lossy().into_owned(),
        ]);
    }
    let mut process = spawn(&args, logs, &format!("worker-{index}"))?;
    wait_file(&ready, &mut process).await?;
    Ok(process)
}

async fn worker_main(
    endpoint: String,
    slots: u32,
    poll_ms: u64,
    ready: PathBuf,
    hold: Option<PathBuf>,
) -> Result<()> {
    let mut registry = TaskRegistry::new();
    registry.register_nullary("benchmark_task", move || {
        let output = TaskOutput {
            started_unix_ns: unix_ns().expect("valid system clock"),
            pid: std::process::id(),
            value: 42,
        };
        if let Some(path) = &hold {
            // Confirm execution, then stay in-flight until this process is killed.
            fs::write(path, serde_json::to_vec(&output).unwrap()).unwrap();
            loop {
                std::thread::park_timeout(Duration::from_secs(60));
            }
        }
        output
    })?;
    let mut config = WorkerConfig::new(endpoint, slots);
    config.poll_interval = Duration::from_millis(poll_ms);
    let mut worker = Worker::connect(config, registry).await?;
    worker.register().await?;
    fs::write(ready, worker.worker_id().to_string())?;
    // run() registers again before polling; both registrations use the same identity.
    worker.run().await?;
    Ok(())
}

async fn get_result(
    client: &mut HeadClient<Channel>,
    object: ObjectRef<TaskOutput>,
    poll_ms: u64,
) -> Result<TaskOutput> {
    loop {
        match client
            .get_object(GetObjectRequest {
                object_id: object.id().to_string(),
            })
            .await
        {
            Ok(value) => return Ok(decode(&value.into_inner().data)?),
            Err(error) if error.code() == tonic::Code::NotFound => {
                tokio::time::sleep(Duration::from_millis(poll_ms)).await
            }
            Err(error) => return Err(error.into()),
        }
    }
}

#[derive(Clone)]
struct Lane {
    submit: Client,
    results: HeadClient<Channel>,
}

async fn task_batch(
    clients: &[Lane],
    cfg: &RunConfig,
    count: usize,
) -> Result<(Vec<Sample>, Duration)> {
    let next = Arc::new(AtomicUsize::new(0));
    let mut jobs = JoinSet::new();
    // Connections are established before timing; each lane owns a connection because
    // Client::clone shares a mutex and would serialize all RPCs through one client.
    let started = Instant::now();
    for client in clients {
        let mut client = client.clone();
        let next = next.clone();
        let poll_ms = cfg.result_poll_ms;
        jobs.spawn(async move {
            let mut samples = Vec::new();
            loop {
                let index = next.fetch_add(1, Ordering::Relaxed);
                if index >= count {
                    return Ok::<_, Box<dyn Error + Send + Sync>>(samples);
                }
                let monotonic = Instant::now();
                let submitted = unix_ns()?;
                let object = client
                    .submit
                    .submit_refs::<TaskOutput>("benchmark_task", vec![])
                    .await?;
                let submit_rpc_ms = monotonic.elapsed().as_secs_f64() * 1000.0;
                let value = get_result(&mut client.results, object, poll_ms).await?;
                if value.value != 42 {
                    return Err("task returned an incorrect result".into());
                }
                let dispatch_ns = value
                    .started_unix_ns
                    .checked_sub(submitted)
                    .ok_or("system clock moved backwards; discard this trial")?;
                samples.push(Sample {
                    task_index: index,
                    worker_pid: value.pid,
                    submit_rpc_ms,
                    dispatch_ms: dispatch_ns as f64 / 1_000_000.0,
                    end_to_end_ms: monotonic.elapsed().as_secs_f64() * 1000.0,
                });
            }
        });
    }
    let collection = async {
        let mut samples = Vec::with_capacity(count);
        while let Some(result) = jobs.join_next().await {
            samples.extend(result??);
        }
        Ok::<_, Box<dyn Error + Send + Sync>>(samples)
    };
    let mut samples =
        tokio::time::timeout(Duration::from_secs(cfg.timeout_s), collection).await??;
    let elapsed = started.elapsed();
    if samples.len() != count {
        return Err("incomplete benchmark trial".into());
    }
    samples.sort_by_key(|sample| sample.task_index);
    Ok((samples, elapsed))
}

async fn throughput(cfg: &RunConfig, dir: &Path) -> Result<serde_json::Value> {
    fs::create_dir(dir)?;
    let (_head, endpoint) = head(dir).await?;
    let mut workers = Vec::new();
    for index in 0..cfg.workers {
        workers.push(worker(&endpoint, cfg, dir, index, false).await?);
    }
    let mut clients = Vec::new();
    for _ in 0..cfg.concurrency.min(cfg.tasks) {
        clients.push(Lane {
            submit: connect(&endpoint).await?,
            results: HeadClient::connect(endpoint.clone()).await?,
        });
    }
    if cfg.warmup > 0 {
        task_batch(&clients, cfg, cfg.warmup).await?;
    }
    let (samples, elapsed) = task_batch(&clients, cfg, cfg.tasks).await?;
    let summary = json!({
        "tasks": samples.len(), "elapsed_s": elapsed.as_secs_f64(),
        "tasks_per_second": samples.len() as f64 / elapsed.as_secs_f64(),
        "dispatch_ms": distribution(samples.iter().map(|sample| sample.dispatch_ms).collect()),
        "end_to_end_ms": distribution(samples.iter().map(|sample| sample.end_to_end_ms).collect()),
        "submit_rpc_ms": distribution(samples.iter().map(|sample| sample.submit_rpc_ms).collect()),
        "worker_completions": workers.iter().map(|worker| json!({"pid": worker.0.id(),
            "tasks": samples.iter().filter(|sample| sample.worker_pid == worker.0.id()).count()})).collect::<Vec<_>>(),
    });
    fs::write(
        dir.join("samples.json"),
        serde_json::to_vec_pretty(&samples)?,
    )?;
    fs::write(
        dir.join("summary.json"),
        serde_json::to_vec_pretty(&summary)?,
    )?;
    Ok(summary)
}

async fn recovery(cfg: &RunConfig, dir: &Path) -> Result<serde_json::Value> {
    fs::create_dir(dir)?;
    let (_head, endpoint) = head(dir).await?;
    let mut victim = worker(&endpoint, cfg, dir, 0, true).await?;
    let client = connect(&endpoint).await?;
    let mut results = HeadClient::connect(endpoint.clone()).await?;
    let object = client
        .submit_refs::<TaskOutput>("benchmark_task", vec![])
        .await?;
    wait_file(&dir.join("in-flight.json"), &mut victim).await?;
    let in_flight: TaskOutput = serde_json::from_slice(&fs::read(dir.join("in-flight.json"))?)?;
    if in_flight.pid != victim.0.id() {
        return Err("could not confirm victim owns the task".into());
    }
    // Only introduce the survivor after the victim has entered the handler.
    let survivor = worker(&endpoint, cfg, dir, 1, false).await?;
    let killed_unix_ns = unix_ns()?;
    let killed = Instant::now();
    victim.0.kill()?;
    victim.0.wait()?;
    let output = tokio::time::timeout(
        Duration::from_secs(cfg.timeout_s),
        get_result(&mut results, object, cfg.result_poll_ms),
    )
    .await??;
    let elapsed = killed.elapsed();
    if output.pid != survivor.0.id() || output.value != 42 {
        return Err("recovery did not complete the original task on the survivor".into());
    }
    let dispatch = output
        .started_unix_ns
        .checked_sub(killed_unix_ns)
        .ok_or("system clock moved backwards during recovery")?;
    let result = json!({
        "victim_pid": in_flight.pid, "survivor_pid": output.pid,
        "output_id": object.id().to_string(), "confirmed_in_flight": true,
        "kill_to_retry_handler_ms": dispatch as f64 / 1_000_000.0,
        "kill_to_result_ms": elapsed.as_secs_f64() * 1000.0,
        "scheduler_max_retries": 1,
    });
    fs::write(
        dir.join("summary.json"),
        serde_json::to_vec_pretty(&result)?,
    )?;
    Ok(result)
}

fn command_output(program: &str, args: &[&str]) -> String {
    Command::new(program)
        .args(args)
        .output()
        .ok()
        .filter(|output| output.status.success())
        .map(|output| String::from_utf8_lossy(&output.stdout).trim().to_string())
        .unwrap_or_default()
}

async fn run(cfg: RunConfig) -> Result<()> {
    if cfg.tasks == 0
        || cfg.concurrency == 0
        || cfg.workers == 0
        || cfg.slots == 0
        || cfg.poll_ms == 0
        || cfg.result_poll_ms == 0
        || cfg.timeout_s == 0
        || cfg.repetitions == 0
    {
        return Err(
            "counts, intervals, and timeouts must be positive (warmup/recovery-trials may be zero)"
                .into(),
        );
    }
    if let Some(parent) = cfg
        .output
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
    {
        fs::create_dir_all(parent)?;
    }
    fs::create_dir(&cfg.output)?;
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let root = root.to_string_lossy();
    let executable = std::env::current_exe()?;
    let machine = json!({
        "os": std::env::consts::OS, "arch": std::env::consts::ARCH,
        "available_parallelism": std::thread::available_parallelism()?.get(),
        "kernel": command_output("uname", &["-sr"]),
        "cpu": command_output("sysctl", &["-n", "machdep.cpu.brand_string"]),
        "memory_bytes": command_output("sysctl", &["-n", "hw.memsize"]),
        "rustc": command_output("rustc", &["-Vv"]),
        "git_commit": command_output("git", &["-C", &root, "rev-parse", "HEAD"]),
        "git_dirty": !command_output("git", &["-C", &root, "status", "--porcelain"]).is_empty(),
        "binary_sha256": command_output("shasum", &["-a", "256", &executable.to_string_lossy()]),
        "release_build": !cfg!(debug_assertions), "started_unix_ns": unix_ns()?,
        "head_heartbeat_timeout_ms": 10000, "head_liveness_interval_ms": 1000,
        "worker_heartbeat_interval_ms": 1000, "child_tokio_threads": 2,
    });
    fs::write(
        cfg.output.join("manifest.json"),
        serde_json::to_vec_pretty(&json!({"config": cfg, "machine": machine}))?,
    )?;
    let mut trials = Vec::new();
    for index in 0..cfg.repetitions {
        let result = throughput(&cfg, &cfg.output.join(format!("throughput-{index}"))).await?;
        eprintln!(
            "throughput {index}: {:.1} tasks/s, dispatch p95 {:.2} ms",
            result["tasks_per_second"].as_f64().unwrap(),
            result["dispatch_ms"]["p95"].as_f64().unwrap()
        );
        trials.push(result);
    }
    let mut recovery_trials = Vec::new();
    for index in 0..cfg.recovery_trials {
        let result = recovery(&cfg, &cfg.output.join(format!("recovery-{index}"))).await?;
        eprintln!(
            "recovery {index}: {:.2} ms kill-to-result",
            result["kill_to_result_ms"].as_f64().unwrap()
        );
        recovery_trials.push(result);
    }
    let summary = json!({"config": cfg, "machine": machine, "throughput_trials": trials,
        "recovery_trials": recovery_trials,
        "method": "Local separate processes, closed-loop clients, pre-established connections, nullary 42 task. Dispatch is client pre-submit to handler entry (same-host wall clock); end-to-end is monotonic to result observation. Recovery kills a confirmed in-flight worker and awaits the same output on a survivor."});
    fs::write(
        cfg.output.join("summary.json"),
        serde_json::to_vec_pretty(&summary)?,
    )?;
    println!("{}", cfg.output.join("summary.json").display());
    Ok(())
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    match Cli::parse().command {
        Mode::Run(cfg) => run(cfg).await,
        Mode::Head { bind } => {
            mini_ray_head::serve(bind).await?;
            Ok(())
        }
        Mode::Worker {
            head,
            slots,
            poll_ms,
            ready,
            hold_marker,
        } => worker_main(head, slots, poll_ms, ready, hold_marker).await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percentiles_use_nearest_rank_including_small_samples() {
        let stats = distribution((1..=100).rev().map(f64::from).collect());
        assert_eq!(
            (stats.min, stats.p50, stats.p95, stats.p99, stats.max),
            (1., 50., 95., 99., 100.)
        );
        let one = distribution(vec![3.]);
        assert_eq!((one.p50, one.p95, one.p99), (3., 3., 3.));
    }
}
