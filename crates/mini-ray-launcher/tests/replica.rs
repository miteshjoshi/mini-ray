#![cfg(unix)]

use mini_ray_launcher::serve::FinishReason;
use mini_ray_launcher::{GenerateRequest, Replica, ReplicaConfig, ReplicaError, ReplicaState};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};
use tempfile::TempDir;

fn python() -> std::ffi::OsString {
    std::env::var_os("MINIRAY_TEST_PYTHON").unwrap_or_else(|| "python3".into())
}

fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn setup(args: &[&str]) -> (TempDir, ReplicaConfig) {
    let directory = tempfile::Builder::new()
        .prefix("mr-rep-")
        .tempdir()
        .unwrap();
    let mut config = ReplicaConfig::new(
        python(),
        root().join("python/mini_ray_worker/replica_worker.py"),
        "fixture-echo",
        directory.path().join("replicas"),
    );
    config.runtime_root = directory.path().to_path_buf();
    config.startup_timeout = Duration::from_secs(10);
    config.request_timeout = Duration::from_secs(5);
    config.shutdown_timeout = Duration::from_secs(2);
    config.script_args = args.iter().map(Into::into).collect();
    (directory, config)
}

fn alive(pid: u32) -> bool {
    Command::new("kill")
        .args(["-0", &pid.to_string()])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .unwrap()
        .success()
}

#[test]
fn one_process_serves_many_requests_and_streams_tokens() {
    let (_dir, config) = setup(&[]);
    let mut replica = Replica::start(config).unwrap();
    let pid = replica.pid();
    assert_eq!(replica.state(), ReplicaState::Ready);

    for round in 0..5u32 {
        let mut streamed = Vec::new();
        let completion = replica
            .generate(
                GenerateRequest::new(format!("the quick brown fox round{round}"), 16),
                |event| streamed.push((event.index, event.text.to_string())),
            )
            .unwrap();
        assert_eq!(
            completion.text(),
            format!("the quick brown fox round{round}")
        );
        assert_eq!(completion.completion_tokens, 5);
        assert_eq!(completion.prompt_tokens, 5);
        assert_eq!(completion.finish_reason, FinishReason::Stop);
        assert!(completion.time_to_first_token.is_some());
        let indexes: Vec<u32> = streamed.iter().map(|(index, _)| *index).collect();
        assert_eq!(indexes, vec![0, 1, 2, 3, 4]);
        assert_eq!(replica.pid(), pid, "requests must reuse the same process");
    }

    let health = replica.health();
    assert_eq!(health.requests_completed, 5);
    assert_eq!(health.tokens_generated, 25);
    let stdout = replica.stdout_path().clone();
    let status = replica.shutdown().unwrap();
    assert!(status.success());
    assert!(!alive(pid));
    let log = std::fs::read_to_string(stdout).unwrap();
    assert_eq!(
        log.matches("replica loaded").count(),
        1,
        "model loaded once: {log}"
    );
    assert!(log.contains("shutting down after 5 requests"));
}

#[test]
fn model_load_time_is_paid_once() {
    let (_dir, config) = setup(&["--load-seconds", "0.5"]);
    let started = Instant::now();
    let mut replica = Replica::start(config).unwrap();
    assert!(started.elapsed() >= Duration::from_millis(500));
    let requests = Instant::now();
    for _ in 0..3 {
        replica
            .generate(GenerateRequest::new("hello", 4), |_| {})
            .unwrap();
    }
    assert!(requests.elapsed() < Duration::from_millis(500));
}

#[test]
fn max_tokens_truncates_with_length_reason() {
    let (_dir, config) = setup(&[]);
    let mut replica = Replica::start(config).unwrap();
    let completion = replica
        .generate(GenerateRequest::new("a b c d e f", 3), |_| {})
        .unwrap();
    assert_eq!(completion.text(), "a b c");
    assert_eq!(completion.finish_reason, FinishReason::Length);
}

#[test]
fn request_failure_keeps_replica_ready() {
    let (_dir, config) = setup(&[]);
    let mut replica = Replica::start(config).unwrap();
    let error = replica
        .generate(GenerateRequest::new("!fail please", 4), |_| {})
        .unwrap_err();
    assert!(
        matches!(error, ReplicaError::Request { ref code, .. } if code == "fixture_request_failure")
    );
    assert!(!error.is_replica_failure());
    assert_eq!(replica.state(), ReplicaState::Ready);
    let completion = replica
        .generate(GenerateRequest::new("still alive", 4), |_| {})
        .unwrap();
    assert_eq!(completion.text(), "still alive");
    assert_eq!(replica.health().requests_failed, 1);
}

#[test]
fn invalid_request_is_rejected_without_failing_replica() {
    let (_dir, config) = setup(&[]);
    let mut replica = Replica::start(config).unwrap();
    let mut request = GenerateRequest::new("hello", 4);
    request.request_id = "not valid!".into();
    let error = replica.generate(request, |_| {}).unwrap_err();
    assert!(matches!(error, ReplicaError::InvalidRequest(_)));
    let oversized = GenerateRequest::new("\0".repeat(11_000), 1);
    let error = replica.generate(oversized, |_| {}).unwrap_err();
    assert!(matches!(error, ReplicaError::InvalidRequest(_)));
    assert_eq!(replica.state(), ReplicaState::Ready);
    replica
        .generate(GenerateRequest::new("hello", 4), |_| {})
        .unwrap();
}

#[test]
fn oversized_output_rejects_only_the_request() {
    let (_dir, config) = setup(&[]);
    let mut replica = Replica::start(config).unwrap();
    let word = "é".repeat(512);
    for prompt in [format!("{word}x"), format!("ok {word}")] {
        let error = replica
            .generate(GenerateRequest::new(prompt, 2), |_| {})
            .unwrap_err();
        assert!(
            matches!(error, ReplicaError::Request { ref code, .. } if code == "chunk_too_large")
        );
        assert_eq!(replica.state(), ReplicaState::Ready);
    }
    let result = replica
        .generate(GenerateRequest::new(&word, 1), |_| {})
        .unwrap();
    assert_eq!(result.text(), word);
}

#[test]
fn crash_mid_request_fails_replica_and_later_calls() {
    let (_dir, config) = setup(&[]);
    let mut replica = Replica::start(config).unwrap();
    let pid = replica.pid();
    let mut tokens = 0;
    let error = replica
        .generate(GenerateRequest::new("!crash after one", 8), |_| tokens += 1)
        .unwrap_err();
    assert!(matches!(error, ReplicaError::Crashed(_)), "{error:?}");
    assert_eq!(tokens, 1, "tokens before the crash were still streamed");
    assert_eq!(replica.state(), ReplicaState::Failed);
    assert!(!alive(pid));
    let error = replica
        .generate(GenerateRequest::new("hello", 4), |_| {})
        .unwrap_err();
    assert!(matches!(
        error,
        ReplicaError::NotReady(ReplicaState::Failed)
    ));
}

#[test]
fn engine_fatal_error_fails_replica() {
    let (_dir, config) = setup(&[]);
    let mut replica = Replica::start(config).unwrap();
    let error = replica
        .generate(GenerateRequest::new("!fatal now", 4), |_| {})
        .unwrap_err();
    assert!(matches!(error, ReplicaError::Fatal { ref code, .. } if code == "engine_failure"));
    assert_eq!(replica.state(), ReplicaState::Failed);
}

#[test]
fn hung_request_times_out_and_kills_process() {
    let (_dir, mut config) = setup(&[]);
    config.request_timeout = Duration::from_millis(400);
    let mut replica = Replica::start(config).unwrap();
    let pid = replica.pid();
    let started = Instant::now();
    let error = replica
        .generate(GenerateRequest::new("!hang forever", 4), |_| {})
        .unwrap_err();
    assert!(matches!(error, ReplicaError::RequestTimeout), "{error:?}");
    assert!(started.elapsed() < Duration::from_secs(3));
    assert_eq!(replica.state(), ReplicaState::Failed);
    assert!(!alive(pid));
}

#[test]
fn process_killed_while_idle_is_detected() {
    let (_dir, config) = setup(&[]);
    let mut replica = Replica::start(config).unwrap();
    Command::new("kill")
        .args(["-9", &replica.pid().to_string()])
        .status()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    while replica.state() == ReplicaState::Ready && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(replica.state(), ReplicaState::Failed);
}

#[test]
fn load_failure_is_reported_at_start() {
    let (_dir, config) = setup(&["--scenario", "load_failure"]);
    let error = Replica::start(config).unwrap_err();
    assert!(
        matches!(error, ReplicaError::Fatal { ref code, .. } if code == "model_load_failed"),
        "{error:?}"
    );
}

#[test]
fn wrong_model_is_rejected() {
    let (_dir, config) = setup(&["--scenario", "wrong_model"]);
    let error = Replica::start(config).unwrap_err();
    assert!(
        matches!(error, ReplicaError::ModelMismatch { .. }),
        "{error:?}"
    );
}

#[test]
fn exit_before_connect_is_reported() {
    let (_dir, config) = setup(&["--scenario", "exit_before_connect"]);
    let error = Replica::start(config).unwrap_err();
    assert!(
        matches!(error, ReplicaError::ExitedBeforeReady(_)),
        "{error:?}"
    );
}

#[test]
fn slow_load_hits_startup_timeout() {
    let (_dir, mut config) = setup(&["--load-seconds", "30"]);
    config.startup_timeout = Duration::from_millis(500);
    let started = Instant::now();
    let error = Replica::start(config).unwrap_err();
    assert!(matches!(error, ReplicaError::StartupTimeout), "{error:?}");
    assert!(started.elapsed() < Duration::from_secs(5));
}

#[test]
fn shutdown_that_is_ignored_times_out_and_kills() {
    let (_dir, mut config) = setup(&["--scenario", "ignore_shutdown"]);
    config.shutdown_timeout = Duration::from_millis(300);
    let replica = Replica::start(config).unwrap();
    let pid = replica.pid();
    let error = replica.shutdown().unwrap_err();
    assert!(matches!(error, ReplicaError::ShutdownTimeout), "{error:?}");
    assert!(!alive(pid));
}

#[test]
fn dropping_a_replica_stops_its_process() {
    let (_dir, config) = setup(&[]);
    let replica = Replica::start(config).unwrap();
    let pid = replica.pid();
    drop(replica);
    assert!(!alive(pid));
}

/// The vLLM adapter driven through the real replica host. `python/tests/fakes/vllm` stands in
/// for vLLM, so this checks the integration path, not a real GPU model.
fn fake_vllm(extra: &[&str]) -> (TempDir, ReplicaConfig) {
    let mut args = vec![
        "--engine",
        "vllm",
        "--engine-arg",
        "gpu_memory_utilization=0.8",
        "--sampling-arg",
        "temperature=0",
    ];
    args.extend_from_slice(extra);
    let (directory, mut config) = setup(&args);
    config.model = "Qwen/Qwen2.5-0.5B-Instruct".into();
    config.env = vec![
        (
            "PYTHONPATH".into(),
            root().join("python/tests/fakes").into_os_string(),
        ),
        ("CUDA_VISIBLE_DEVICES".into(), "3".into()),
    ];
    (directory, config)
}

#[test]
fn vllm_adapter_serves_through_replica_host() {
    let (_dir, config) = fake_vllm(&[]);
    let mut replica = Replica::start(config).unwrap();
    let state_path = replica.stdout_path().with_file_name("vllm_fake_state.json");
    let state = std::fs::read_to_string(state_path).unwrap();
    assert!(state.contains(r#""cuda_visible_devices": "3""#), "{state}");
    assert!(
        state.contains(r#""gpu_memory_utilization": 0.8"#),
        "{state}"
    );

    for _ in 0..3 {
        let completion = replica
            .generate(
                GenerateRequest::new("one two three four five six", 32),
                |_| {},
            )
            .unwrap();
        assert_eq!(completion.text(), "one two three four five six");
        assert_eq!(completion.completion_tokens, 6);
        assert!(
            completion.chunks.len() < 6,
            "vLLM chunks can carry several tokens"
        );
        assert_eq!(completion.finish_reason, FinishReason::Stop);
    }

    let error = replica
        .generate(GenerateRequest::new("too-long prompt", 8), |_| {})
        .unwrap_err();
    assert!(matches!(error, ReplicaError::Request { ref code, .. } if code == "invalid_request"));
    let pid = replica.pid();
    for (prompt, expected) in [
        ("reject request", "engine_busy"),
        ("token-limit request", "engine_busy"),
        ("generation-failed request", "generation_failed"),
        ("generation-error request", "generation_failed"),
    ] {
        let error = replica
            .generate(GenerateRequest::new(prompt, 8), |_| {})
            .unwrap_err();
        assert!(matches!(error, ReplicaError::Request { ref code, .. } if code == expected));
        assert_eq!(replica.state(), ReplicaState::Ready);
        let completion = replica
            .generate(GenerateRequest::new("still serving", 8), |_| {})
            .unwrap();
        assert_eq!(completion.text(), "still serving");
        assert_eq!(replica.pid(), pid);
    }
    let error = replica
        .generate(GenerateRequest::new("abort this one please", 8), |_| {})
        .unwrap_err();
    assert!(matches!(error, ReplicaError::Request { ref code, .. } if code == "engine_abort"));
    assert_eq!(replica.state(), ReplicaState::Ready);

    let error = replica
        .generate(GenerateRequest::new("boom", 8), |_| {})
        .unwrap_err();
    assert!(matches!(error, ReplicaError::Fatal { ref code, .. } if code == "engine_failure"));
    assert_eq!(replica.state(), ReplicaState::Failed);
}

#[test]
fn vllm_load_failure_is_fatal_at_start() {
    let (_dir, config) = fake_vllm(&["--engine-arg", "fail_load=true"]);
    let error = Replica::start(config).unwrap_err();
    assert!(
        matches!(error, ReplicaError::Fatal { ref code, ref message }
            if code == "model_load_failed" && message.contains("out of memory")),
        "{error:?}"
    );
}

#[test]
fn missing_vllm_is_reported_as_engine_unavailable() {
    let (_dir, mut config) = setup(&["--engine", "vllm"]);
    // Shadow any installed vLLM so the test means the same thing on GPU hosts.
    config.env = vec![(
        "PYTHONPATH".into(),
        root().join("python/tests/fakes_missing").into_os_string(),
    )];
    let error = Replica::start(config).unwrap_err();
    assert!(
        matches!(error, ReplicaError::Fatal { ref code, .. } if code == "engine_unavailable"),
        "{error:?}"
    );
}

struct Descendant(u32);

impl Descendant {
    fn read(path: &std::path::Path) -> Self {
        Self(std::fs::read_to_string(path).unwrap().parse().unwrap())
    }

    fn assert_stopped(mut self) {
        let end = Instant::now() + Duration::from_secs(3);
        loop {
            let output = Command::new("ps")
                .args(["-o", "stat=", "-p", &self.0.to_string()])
                .output()
                .unwrap();
            let state = String::from_utf8_lossy(&output.stdout);
            // Orphan zombies may await the system reaper but no longer hold GPU resources.
            if !output.status.success() || state.trim().is_empty() || state.trim().starts_with('Z')
            {
                self.0 = 0;
                return;
            }
            assert!(
                Instant::now() < end,
                "descendant {} is still running",
                self.0
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for Descendant {
    fn drop(&mut self) {
        // SAFETY: this PID belongs to a bounded test subprocess; cleanup also runs on panic.
        if self.0 != 0 {
            unsafe { libc::kill(self.0 as libc::pid_t, libc::SIGKILL) };
        }
    }
}

fn descendant_config(args: &[&str]) -> (TempDir, ReplicaConfig) {
    let (directory, mut config) = setup(args);
    config.script_path = root().join("python/tests/replica_descendants.py");
    (directory, config)
}

#[test]
fn request_timeout_stops_replica_process_group() {
    let (_directory, mut config) = descendant_config(&[]);
    config.request_timeout = Duration::from_millis(300);
    let mut replica = Replica::start(config).unwrap();
    // SAFETY: querying existing process groups does not mutate process state.
    assert_eq!(
        unsafe { libc::getpgid(replica.pid() as libc::pid_t) },
        replica.pid() as libc::pid_t
    );
    assert_ne!(unsafe { libc::getpgrp() }, replica.pid() as libc::pid_t);
    let descendant = Descendant::read(&replica.stdout_path().with_file_name("descendant.pid"));
    assert!(alive(descendant.0));
    let error = replica
        .generate(GenerateRequest::new("!hang forever", 4), |_| {})
        .unwrap_err();
    assert!(matches!(error, ReplicaError::RequestTimeout));
    assert!(!alive(replica.pid()));
    descendant.assert_stopped();
}

#[test]
fn crashed_replica_leader_does_not_leave_descendants() {
    let (_directory, config) = descendant_config(&[]);
    let mut replica = Replica::start(config).unwrap();
    let descendant = Descendant::read(&replica.stdout_path().with_file_name("descendant.pid"));
    let error = replica
        .generate(GenerateRequest::new("!crash now", 4), |_| {})
        .unwrap_err();
    assert!(matches!(error, ReplicaError::Crashed(_)));
    descendant.assert_stopped();
}

#[test]
fn startup_failure_stops_descendants_even_if_leader_exits_first() {
    for args in [
        vec!["--scenario", "exit_before_connect"],
        vec!["--scenario", "load_failure"],
        vec!["--load-seconds", "30"],
    ] {
        let (directory, mut config) = descendant_config(&args);
        config.startup_timeout = Duration::from_millis(700);
        assert!(Replica::start(config).is_err());
        let output = std::fs::read_dir(directory.path().join("replicas"))
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        let descendant = Descendant::read(&output.join("descendant.pid"));
        descendant.assert_stopped();
    }
}

#[test]
fn shutdown_and_drop_clean_up_remaining_descendants() {
    for explicit in [true, false] {
        let (_directory, config) = descendant_config(&[]);
        let replica = Replica::start(config).unwrap();
        let descendant = Descendant::read(&replica.stdout_path().with_file_name("descendant.pid"));
        if explicit {
            assert!(replica.shutdown().unwrap().success());
        } else {
            drop(replica);
        }
        descendant.assert_stopped();
    }
}
