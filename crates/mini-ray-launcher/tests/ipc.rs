#![cfg(unix)]

use mini_ray_launcher::protocol::{read_frame, write_frame, Envelope, TrainConfig};
use mini_ray_launcher::{LaunchError, Launcher, LauncherConfig};
use std::fs;
use std::io::{Cursor, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};
use tempfile::TempDir;

fn python() -> std::ffi::OsString {
    std::env::var_os("MINIRAY_TEST_PYTHON").unwrap_or_else(|| "python3".into())
}
fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}
fn train_config() -> TrainConfig {
    TrainConfig {
        learning_rate: 0.025,
        steps: 37,
        seed: 123,
    }
}

fn setup(scenario: &str) -> (TempDir, LauncherConfig) {
    let directory = tempfile::Builder::new()
        .prefix("mr-test-")
        .tempdir()
        .unwrap();
    let mut config = LauncherConfig::new(
        python(),
        root().join("python/mini_ray_worker/fixture_worker.py"),
        directory.path().join("outputs with spaces"),
    );
    config.runtime_root = directory.path().to_path_buf();
    config.script_args = vec!["--scenario".into(), scenario.into()];
    (directory, config)
}

fn assert_no_endpoint(directory: &Path) {
    for entry in fs::read_dir(directory).unwrap() {
        assert!(!entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with("mr-"));
    }
}

fn assert_child_gone(config: &LauncherConfig) {
    for entry in fs::read_dir(&config.output_root).unwrap() {
        let pidfile = entry.unwrap().path().join("fixture.pid");
        if let Ok(pid) = fs::read_to_string(pidfile) {
            let status = Command::new("kill")
                .args(["-0", pid.trim()])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .unwrap();
            assert!(
                !status.success(),
                "fixture still alive after launcher returned"
            );
        }
    }
}

#[test]
fn rust_frames_are_decoded_and_reencoded_by_a_real_python_process() {
    let corpus: serde_json::Value =
        serde_json::from_str(include_str!("../../../python/tests/wire_cases.json")).unwrap();
    let mut input = Vec::new();
    let mut expected = Vec::new();
    for case in corpus["valid"].as_array().unwrap() {
        let value: Envelope = serde_json::from_value(case["message"].clone()).unwrap();
        write_frame(&mut input, &value).unwrap();
        expected.push(value);
    }
    let mut child = Command::new(python())
        .arg(root().join("python/tests/protocol_probe.py"))
        .env("PYTHONPATH", root().join("python"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    // Drain stdout while writing stdin so future corpus growth cannot fill both pipes.
    let writer = std::thread::spawn(move || stdin.write_all(&input));
    let output = child.wait_with_output().unwrap();
    writer.join().unwrap().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let mut reader = Cursor::new(output.stdout);
    for message in expected {
        assert_eq!(read_frame(&mut reader).unwrap(), Some(message));
    }
    assert_eq!(read_frame(&mut reader).unwrap(), None);
}

#[test]
fn spawned_python_fixture_completes_handshake_and_preserves_logs_and_config() {
    let (directory, config) = setup("success");
    let launcher = Launcher::new(config);
    let result = launcher.launch(train_config()).unwrap();
    assert_eq!(result.initial_loss, 3.0);
    assert_eq!(result.final_loss, 0.125);
    assert_eq!(result.metric_count, 3);
    assert!(fs::read_to_string(&result.model_path)
        .unwrap()
        .contains("fixture artifact"));
    let log = fs::read_to_string(&result.stdout_path).unwrap();
    assert!(log.contains("0.025"));
    assert!(log.contains("37"));
    assert!(log.contains("123"));
    assert!(fs::read_to_string(&result.stderr_path)
        .unwrap()
        .contains("fixture diagnostic"));
    assert_no_endpoint(directory.path());
}

#[test]
fn fragmented_and_coalesced_socket_frames_work() {
    for scenario in ["fragmented", "coalesced"] {
        let (directory, config) = setup(scenario);
        assert_eq!(
            Launcher::new(config)
                .launch(train_config())
                .unwrap()
                .metric_count,
            3
        );
        assert_no_endpoint(directory.path());
    }
}

#[test]
fn script_and_output_paths_with_spaces_are_single_arguments() {
    let (directory, mut config) = setup("success");
    let scripts = directory.path().join("scripts with spaces");
    fs::create_dir(&scripts).unwrap();
    for name in ["fixture_worker.py", "protocol.py"] {
        fs::copy(
            root().join("python/mini_ray_worker").join(name),
            scripts.join(name),
        )
        .unwrap();
    }
    config.script_path = scripts.join("fixture_worker.py");
    assert!(Launcher::new(config).launch(train_config()).is_ok());
    assert_no_endpoint(directory.path());
}

#[test]
fn quiet_execution_uses_phase_deadline_and_partial_frames_have_a_total_budget() {
    let (directory, mut config) = setup("quiet_running");
    config.frame_timeout = Duration::from_millis(200);
    config.execution_timeout = Duration::from_secs(3);
    assert!(Launcher::new(config).launch(train_config()).is_ok());
    assert_no_endpoint(directory.path());

    let (directory, mut config) = setup("slow_frame");
    config.frame_timeout = Duration::from_millis(200);
    config.execution_timeout = Duration::from_secs(3);
    let error = Launcher::new(config.clone())
        .launch(train_config())
        .unwrap_err();
    assert!(matches!(error, LaunchError::ExecutionTimeout), "{error}");
    assert_child_gone(&config);
    assert_no_endpoint(directory.path());
}

#[test]
fn repeated_invocations_have_distinct_output_and_runtime_identity() {
    let (directory, config) = setup("success");
    let launcher = Launcher::new(config);
    let first = launcher.launch(train_config()).unwrap();
    let second = launcher.launch(train_config()).unwrap();
    assert_ne!(first.invocation_id, second.invocation_id);
    assert_ne!(first.model_path, second.model_path);
    assert!(first.model_path.exists());
    assert!(second.model_path.exists());
    assert_no_endpoint(directory.path());
}

#[test]
fn wrong_identity_version_token_or_sequence_cannot_complete_a_launch() {
    for scenario in [
        "wrong_token",
        "wrong_version",
        "wrong_invocation",
        "wrong_sequence",
    ] {
        let (directory, config) = setup(scenario);
        let error = Launcher::new(config.clone())
            .launch(train_config())
            .unwrap_err();
        assert!(
            matches!(error, LaunchError::Protocol(_)),
            "{scenario}: {error}"
        );
        assert_child_gone(&config);
        assert_no_endpoint(directory.path());
    }
}

#[test]
fn malformed_truncated_oversized_or_duplicate_messages_are_failures() {
    for scenario in [
        "malformed_result",
        "truncated_frame",
        "oversized_frame",
        "duplicate_result",
    ] {
        let (directory, config) = setup(scenario);
        let error = Launcher::new(config.clone())
            .launch(train_config())
            .unwrap_err();
        assert!(
            matches!(error, LaunchError::Protocol(_)),
            "{scenario}: {error}"
        );
        assert_child_gone(&config);
        assert_no_endpoint(directory.path());
    }
}

#[test]
fn process_and_application_failures_are_not_successful_results() {
    for scenario in [
        "early_exit",
        "no_result",
        "result_nonzero",
        "application_error",
    ] {
        let (directory, config) = setup(scenario);
        let error = Launcher::new(config.clone())
            .launch(train_config())
            .unwrap_err();
        let expected = match scenario {
            "early_exit" => matches!(error, LaunchError::ExitedBeforeConnect(_)),
            "no_result" => matches!(error, LaunchError::MissingResult),
            "result_nonzero" => matches!(error, LaunchError::ChildExit(_)),
            "application_error" => {
                matches!(&error, LaunchError::Application { code, .. } if code == "fixture_failure")
            }
            _ => false,
        };
        assert!(expected, "{scenario}: {error}");
        assert_child_gone(&config);
        assert_no_endpoint(directory.path());
    }
}

#[test]
fn model_must_exist_inside_its_invocation_directory() {
    for scenario in ["missing_artifact", "escaping_artifact"] {
        let (directory, config) = setup(scenario);
        assert!(matches!(
            Launcher::new(config).launch(train_config()),
            Err(LaunchError::Artifact)
        ));
        assert_no_endpoint(directory.path());
    }
}

#[test]
fn basic_deadlines_terminate_and_reap_unresponsive_fixtures() {
    for scenario in ["hang_before_connect", "hang_running", "hang_after_result"] {
        let (directory, mut config) = setup(scenario);
        // Only the phase deliberately held open gets a short deadline. Python startup
        // has a normal budget so machine load cannot turn another scenario into it.
        match scenario {
            "hang_before_connect" => config.startup_timeout = Duration::from_millis(500),
            "hang_running" => config.execution_timeout = Duration::from_millis(200),
            _ => config.exit_timeout = Duration::from_millis(200),
        }
        let start = Instant::now();
        let error = Launcher::new(config.clone())
            .launch(train_config())
            .unwrap_err();
        let expected = match scenario {
            "hang_before_connect" => matches!(error, LaunchError::StartupTimeout),
            "hang_running" => matches!(error, LaunchError::ExecutionTimeout),
            _ => matches!(error, LaunchError::ExitTimeout),
        };
        assert!(expected, "{scenario}: {error}");
        assert!(start.elapsed() < Duration::from_secs(8));
        assert_child_gone(&config);
        assert_no_endpoint(directory.path());
    }
}

#[test]
fn missing_executable_cleans_runtime_endpoint_and_invalid_config_does_not_spawn() {
    let (directory, mut config) = setup("success");
    // A bare missing name fails at spawn, after the endpoint has been bound.
    config.python_executable = "mini-ray-missing-python-executable".into();
    assert!(matches!(
        Launcher::new(config.clone()).launch(train_config()),
        Err(LaunchError::Io(_))
    ));
    assert_no_endpoint(directory.path());
    let error = Launcher::new(config)
        .launch(TrainConfig {
            steps: 0,
            ..train_config()
        })
        .unwrap_err();
    assert!(matches!(error, LaunchError::Protocol(_)));
}

#[test]
fn launcher_preserves_virtual_environment_interpreter() {
    let (dir, mut config) = setup("success");
    let venv = dir.path().join("venv");
    assert!(Command::new(python())
        .args(["-m", "venv", "--without-pip", "--symlinks"])
        .arg(&venv)
        .status()
        .unwrap()
        .success());
    config.python_executable = venv.join("bin/python");
    config.script_path = dir.path().join("prefix.py");
    fs::write(
        &config.script_path,
        "import pathlib, sys\npathlib.Path(__file__).with_name('prefix').write_text(sys.prefix)\n",
    )
    .unwrap();
    // The probe exits intentionally before connecting.
    assert!(Launcher::new(config).launch(train_config()).is_err());
    let prefix = fs::read_to_string(dir.path().join("prefix")).unwrap();
    assert_eq!(
        fs::canonicalize(prefix).unwrap(),
        fs::canonicalize(venv).unwrap()
    );
}
