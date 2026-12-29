//! Exercise one real crash with running and queued work on the same worker.
//! The parent and three children use this test binary so no fixture RPCs or
//! crash controls are exposed by the production binaries.
use super::{ActorRegistry, TaskRegistry, Worker, WorkerConfig};
use mini_ray_client::Client;
use mini_ray_core::{ActorRef, MiniRayError, ObjectId, ObjectRef, Result};
use mini_ray_proto::miniray::v1::{head_client::HeadClient, SubmitTaskRequest};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs::{self, File};
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};
use tokio::time::{sleep, timeout};

const STARTUP: Duration = Duration::from_secs(10);
const EXPIRY: Duration = Duration::from_secs(25);

struct Process {
    child: Child,
    log: PathBuf,
}

impl Process {
    fn spawn(dir: &Path, role: &str, addr: SocketAddr) -> Self {
        let log = dir.join(format!("{role}.log"));
        let output = File::create(&log).unwrap();
        let child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "process_recovery::worker_death", "--nocapture"])
            .env("MINI_RAY_RECOVERY_ROLE", role)
            .env("MINI_RAY_RECOVERY_ADDR", addr.to_string())
            .current_dir(dir)
            .stdin(Stdio::null())
            .stdout(output.try_clone().unwrap())
            .stderr(output)
            .spawn()
            .unwrap();
        Self { child, log }
    }

    fn check_alive(&mut self) {
        if let Some(status) = self.child.try_wait().unwrap() {
            panic!("{} exited early with {status}", self.log.display());
        }
    }

    fn events(&self) -> String {
        fs::read_to_string(&self.log).unwrap()
    }

    async fn wait_for(&mut self, markers: &[&str]) {
        let deadline = Instant::now() + STARTUP;
        loop {
            self.check_alive();
            let events = self.events();
            if markers
                .iter()
                .all(|m| events.lines().any(|line| line == *m))
            {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "waiting for {markers:?}, saw {events}"
            );
            sleep(Duration::from_millis(20)).await;
        }
    }

    async fn finish(&mut self) {
        timeout(STARTUP, async {
            loop {
                if let Some(status) = self.child.try_wait().unwrap() {
                    assert!(status.success(), "replacement failed with {status}");
                    return;
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("replacement did not finish");
    }

    fn terminate(&mut self) -> std::io::Result<ExitStatus> {
        if let Some(status) = self.child.try_wait()? {
            return Ok(status);
        }
        self.child.kill()?;
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if let Some(status) = self.child.try_wait()? {
                return Ok(status);
            }
            if Instant::now() >= deadline {
                return Err(std::io::ErrorKind::TimedOut.into());
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        if let Err(error) = self.terminate() {
            eprintln!("failed to reap child {}: {error}", self.child.id());
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct Grant {
    task: String,
    attempt: u32,
    assignment: u64,
}

#[derive(Debug, Serialize, Deserialize)]
struct Batch {
    worker: String,
    grants: HashMap<String, Grant>,
}

impl Batch {
    fn read(role: &str, dir: &Path) -> Self {
        serde_json::from_slice(&fs::read(dir.join(format!("{role}.json"))).unwrap()).unwrap()
    }

    fn grant(&self, output: ObjectRef<u64>) -> &Grant {
        &self.grants[&output.id().to_string()]
    }
}

fn entered(name: &str, hold: bool) {
    eprintln!("entered {name}");
    if hold {
        // The parent kills the process. Never release a blocked handler on a timer.
        std::thread::sleep(Duration::from_secs(30));
        panic!("parent did not kill the blocked worker");
    }
}

async fn fixture_worker(role: &str, addr: SocketAddr) -> Result<()> {
    let victim = role == "victim";
    let mut tasks = TaskRegistry::new();
    for (name, result) in [("running", 41u64), ("exhausted", 42), ("queued", 43)] {
        tasks.register_nullary(name, move || {
            entered(name, victim);
            result
        })?;
    }
    let mut actors = ActorRegistry::new();
    actors.register_constructor_unary("Counter", |initial: u64| {
        eprintln!("constructed {initial}");
        initial
    })?;
    actors.register_method_unary("Counter", "add", move |state: &mut u64, delta: u64| {
        entered(&format!("add {delta}"), victim && delta == 3);
        *state += delta;
        *state
    })?;

    let config = WorkerConfig::new(format!("http://{addr}"), 5);
    let mut worker = Worker::connect_with_actors(config, tasks, actors).await?;
    worker.register().await?;
    eprintln!("registered {}", worker.worker_id());
    if victim {
        // Seed both actor instances before taking the batch we will interrupt.
        worker.config.poll_capacity = 2;
        assert_eq!(worker.poll_and_execute_once().await?, 2);
        worker.config.poll_capacity = worker.config.slots;
    }

    let leases = worker.poll_leases().await?;
    let batch = Batch {
        worker: worker.worker_id().to_string(),
        grants: leases
            .iter()
            .map(|lease| {
                (
                    lease.output_id.clone(),
                    Grant {
                        task: lease.task_id.clone(),
                        attempt: lease.attempt,
                        assignment: lease.assignment_id,
                    },
                )
            })
            .collect(),
    };
    fs::write(
        format!("{role}.json"),
        serde_json::to_vec_pretty(&batch).unwrap(),
    )
    .unwrap();
    eprintln!("leases recorded");
    if victim {
        // Observe the worker's own counters after StartTask decisions, then
        // keep the production heartbeat loop running while handlers block.
        // Only the kill stops it, so expiry is evidence of process death.
        let mut client = worker.client.clone();
        let id = worker.worker_id();
        let running = worker.running_tasks.clone();
        let queued = worker.queued_tasks.clone();
        let path = worker.config.pressure_path.clone();
        let board = worker.replica_board.clone();
        tokio::spawn(async move {
            let deadline = Instant::now() + STARTUP;
            while Instant::now() < deadline {
                if running.load(Ordering::SeqCst) == 3 && queued.load(Ordering::SeqCst) == 2 {
                    let heartbeat =
                        super::build_heartbeat_request(id, &path, &running, &queued, &board);
                    client.heartbeat(heartbeat).await.unwrap();
                    eprintln!("heartbeat acknowledged");
                    super::run_heartbeat_loop(
                        client,
                        id,
                        path,
                        Duration::from_secs(1),
                        running,
                        queued,
                        board,
                    )
                    .await
                    .unwrap();
                    return;
                }
                sleep(Duration::from_millis(10)).await;
            }
        });
    }
    let count = worker.execute_leases(leases).await?;
    assert_eq!(count, batch.grants.len());
    eprintln!("batch complete");
    Ok(())
}

async fn add(client: &Client, actor: ActorRef<u64>, n: u64) -> Result<ObjectRef<u64>> {
    client
        .call_actor(actor, "add", vec![client.put(n).await?])
        .await
}

fn expect_failure<T: std::fmt::Debug>(result: Result<T>, reason: &str) {
    let error = result.unwrap_err();
    assert!(
        matches!(&error, MiniRayError::TaskFailed(s) if s.contains(reason)),
        "{error:?}"
    );
}

fn count(events: &str, marker: &str, expected: usize) {
    assert_eq!(
        events.lines().filter(|line| *line == marker).count(),
        expected,
        "{marker} in {events}"
    );
}

async fn scenario(dir: PathBuf) {
    let addr = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let mut head = Process::spawn(&dir, "head", addr);
    let endpoint = format!("http://{addr}");
    let client = timeout(STARTUP, async {
        loop {
            head.check_alive();
            if let Ok(client) = Client::connect(&endpoint).await {
                return client;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("head did not become ready");

    let restart = client
        .create_actor_with_restarts::<u64, _>("Counter", vec![client.put(10u64).await.unwrap()], 1)
        .await
        .unwrap();
    let permanent = client
        .create_actor_with_restarts::<u64, _>("Counter", vec![client.put(20u64).await.unwrap()], 0)
        .await
        .unwrap();
    let warm = add(&client, restart, 5).await.unwrap();
    let other = add(&client, permanent, 5).await.unwrap();

    // Two stateless handlers run concurrently. The next actor method blocks
    // inline, so the last two leases cannot reach StartTask before the kill.
    let running = client.submit_refs::<u64>("running", vec![]).await.unwrap();
    let exhausted = ObjectRef::<u64>::new(ObjectId::new());
    HeadClient::connect(endpoint)
        .await
        .unwrap()
        .submit_task(SubmitTaskRequest {
            function_id: "exhausted".into(),
            output_id: exhausted.id().to_string(),
            max_retries: 0,
            ..Default::default()
        })
        .await
        .unwrap();
    let interrupted = add(&client, restart, 3).await.unwrap();
    let queued = client.submit_refs::<u64>("queued", vec![]).await.unwrap();
    let leased_method = add(&client, permanent, 7).await.unwrap();
    let pending_method = add(&client, permanent, 8).await.unwrap();

    let mut victim = Process::spawn(&dir, "victim", addr);
    victim
        .wait_for(&[
            "leases recorded",
            "heartbeat acknowledged",
            "entered running",
            "entered exhausted",
            "entered add 3",
        ])
        .await;
    assert_eq!(client.get(warm).await.unwrap(), 15);
    assert_eq!(client.get(other).await.unwrap(), 25);
    let first = Batch::read("victim", &dir);
    assert_eq!(first.grants.len(), 5);
    for output in [running, exhausted, interrupted, queued, leased_method] {
        let grant = first.grant(output);
        assert_eq!(grant.attempt, 0);
        assert_ne!(grant.assignment, 0);
    }
    victim.check_alive();
    let status = victim.terminate().unwrap();
    assert!(!status.success());
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        assert_eq!(status.signal(), Some(9), "expected SIGKILL");
    }
    let events = victim.events();
    for marker in [
        "entered running",
        "entered exhausted",
        "entered add 3",
        "constructed 10",
        "constructed 20",
    ] {
        count(&events, marker, 1);
    }
    for marker in ["entered queued", "entered add 7", "entered add 8"] {
        count(&events, marker, 0);
    }

    // PollTask also triggers cleanup. No worker may poll until a client has
    // observed the background liveness loop's decision via GetObject alone.
    expect_failure(
        client.wait(exhausted, EXPIRY).await,
        "worker heartbeat expired",
    );
    expect_failure(client.get(exhausted).await, &first.grant(exhausted).task);
    for output in [leased_method, pending_method] {
        expect_failure(client.get(output).await, "actor restart budget exhausted");
    }
    expect_failure(add(&client, permanent, 9).await, "exhausting 0 restarts");

    let mut replacement = Process::spawn(&dir, "replacement", addr);
    replacement.finish().await;
    let second = Batch::read("replacement", &dir);
    assert_ne!(first.worker, second.worker);
    assert_eq!(second.grants.len(), 3);
    for output in [running, queued, interrupted] {
        let before = first.grant(output);
        let after = second.grant(output);
        assert_eq!(before.task, after.task);
        assert_eq!(after.attempt, 1);
        assert_ne!(after.assignment, 0);
        assert_ne!(before.assignment, after.assignment);
    }
    let events = replacement.events();
    for marker in [
        "entered running",
        "entered queued",
        "entered add 3",
        "constructed 10",
        "batch complete",
    ] {
        count(&events, marker, 1);
    }
    for marker in [
        "entered exhausted",
        "constructed 20",
        "entered add 7",
        "entered add 8",
    ] {
        count(&events, marker, 0);
    }
    assert_eq!(client.get(running).await.unwrap(), 41);
    assert_eq!(client.get(queued).await.unwrap(), 43);
    // The prior value was 15. Reconstruction from the original 10 yields 13.
    assert_eq!(client.get(interrupted).await.unwrap(), 13);
    head.check_alive();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn worker_death() {
    if let Ok(role) = std::env::var("MINI_RAY_RECOVERY_ROLE") {
        let addr = std::env::var("MINI_RAY_RECOVERY_ADDR")
            .unwrap()
            .parse()
            .unwrap();
        match role.as_str() {
            "head" => mini_ray_head::serve(addr).await.unwrap(),
            "victim" | "replacement" => fixture_worker(&role, addr).await.unwrap(),
            _ => panic!("unexpected role {role}"),
        }
        return;
    }

    let logs = tempfile::Builder::new()
        .prefix("mini-ray-recovery-")
        .tempdir()
        .unwrap();
    let run = tokio::spawn(timeout(
        Duration::from_secs(55),
        scenario(logs.path().to_owned()),
    ))
    .await;
    if !matches!(run, Ok(Ok(()))) {
        panic!(
            "worker recovery failed: {run:?}; logs in {}",
            logs.into_path().display()
        );
    }
}
