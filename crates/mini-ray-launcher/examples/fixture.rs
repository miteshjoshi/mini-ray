#[cfg(unix)]
fn main() -> Result<(), Box<dyn std::error::Error>> {
    use mini_ray_launcher::protocol::TrainConfig;
    use mini_ray_launcher::{Launcher, LauncherConfig};
    use std::path::PathBuf;

    let output = std::env::args_os()
        .nth(1)
        .map(PathBuf::from)
        .unwrap_or_else(|| std::env::temp_dir().join("mini-ray-fixture-output"));
    let python = std::env::var_os("MINIRAY_TEST_PYTHON").unwrap_or_else(|| "python3".into());
    let script = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../python/mini_ray_worker/fixture_worker.py");
    let result =
        Launcher::new(LauncherConfig::new(python, script, output)).launch(TrainConfig {
            learning_rate: 0.01,
            steps: 20,
            seed: 42,
        })?;
    println!("Fixture completed (synthetic metrics and test artifact; no PyTorch training)");
    println!("Invocation: {}", result.invocation_id);
    println!("Model fixture: {}", result.model_path.display());
    println!("Stdout: {}", result.stdout_path.display());
    println!("Stderr: {}", result.stderr_path.display());
    Ok(())
}

#[cfg(not(unix))]
fn main() {
    eprintln!("The fixture launcher currently supports Unix only.");
    std::process::exit(1);
}
