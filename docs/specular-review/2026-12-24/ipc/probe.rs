//! Run with probe.py. The assertions identify the behavior at revision 1e92c09.
use mini_ray_launcher::{GenerateRequest, Replica, ReplicaConfig, ReplicaError, ReplicaState};
use std::path::PathBuf;

fn main() {
    let scratch = PathBuf::from(std::env::args_os().nth(1).unwrap());
    let python = scratch.join("venv/bin/python");
    let mut config = ReplicaConfig::new(
        &python,
        "python/mini_ray_worker/replica_worker.py",
        "fixture",
        scratch.join("logs"),
    );
    config.runtime_root = scratch.clone();
    let mut probe = config.clone();
    probe.script_path = scratch.join("prefix.py");
    let exit = Replica::start(probe).unwrap_err();
    assert!(matches!(exit, ReplicaError::ExitedBeforeReady(_)), "{exit}");
    let prefix = std::fs::read_to_string(scratch.join("prefix")).unwrap();
    println!("Replica child sys.prefix = {prefix}");
    assert_ne!(std::fs::canonicalize(prefix).unwrap(), scratch.join("venv"));

    let mut replica = Replica::start(config.clone()).unwrap();
    assert!(matches!(
        replica.generate(GenerateRequest::new("!fail", 1), |_| {}),
        Err(ReplicaError::Request { .. })
    ));
    assert_eq!(replica.state(), ReplicaState::Ready);
    let control = replica
        .generate(GenerateRequest::new("a".repeat(1024), 1), |_| {})
        .unwrap();
    assert_eq!(control.text().len(), 1024);
    println!("Control: request rejection preserved Ready, 1024-byte word succeeded");
    for (case, prompt) in [
        ("Fixture word", "a".repeat(1025)),
        ("JSON expansion", "\0".repeat(11_000)),
    ] {
        let mut host = Replica::start(config.clone()).unwrap();
        let error = host
            .generate(GenerateRequest::new(prompt, 1), |_| {})
            .unwrap_err();
        println!("{case}: {error}, state = {:?}", host.state());
        assert!(error.is_replica_failure());
        assert_eq!(host.state(), ReplicaState::Failed);
        assert!(matches!(
            host.generate(GenerateRequest::new("ok", 1), |_| {}),
            Err(ReplicaError::NotReady(ReplicaState::Failed))
        ));
    }
}
