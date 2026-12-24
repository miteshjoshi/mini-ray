use crate::protocol::{read_frame, write_frame, Message, ProtocolError, TrainConfig};
use crate::session::{Role, Session};
use std::ffi::OsString;
use std::fs::{self, DirBuilder, File};
use std::io::{self, Read, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::thread;
use std::time::{Duration, Instant};
use thiserror::Error;
use uuid::Uuid;

pub(crate) const POLL_INTERVAL: Duration = Duration::from_millis(5);

// Resolve relative paths before changing cwd, preserving the interpreter symlink
// that Python uses to find pyvenv.cfg. Bare executable names still use PATH.
pub(crate) fn python_path(path: &Path) -> io::Result<PathBuf> {
    if path.is_relative() && path.components().count() > 1 {
        Ok(std::env::current_dir()?.join(path))
    } else {
        Ok(path.to_owned())
    }
}

#[derive(Debug, Clone)]
pub struct LauncherConfig {
    pub python_executable: PathBuf,
    pub script_path: PathBuf,
    pub script_args: Vec<OsString>,
    pub output_root: PathBuf,
    pub runtime_root: PathBuf,
    pub startup_timeout: Duration,
    pub execution_timeout: Duration,
    pub frame_timeout: Duration,
    pub exit_timeout: Duration,
}

impl LauncherConfig {
    pub fn new(
        python: impl Into<PathBuf>,
        script: impl Into<PathBuf>,
        output: impl Into<PathBuf>,
    ) -> Self {
        Self {
            python_executable: python.into(),
            script_path: script.into(),
            script_args: Vec::new(),
            output_root: output.into(),
            runtime_root: std::env::temp_dir(),
            startup_timeout: Duration::from_secs(5),
            execution_timeout: Duration::from_secs(10),
            frame_timeout: Duration::from_secs(2),
            exit_timeout: Duration::from_secs(2),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct LaunchResult {
    pub invocation_id: String,
    pub initial_loss: f64,
    pub final_loss: f64,
    pub metric_count: u64,
    pub model_path: PathBuf,
    pub stdout_path: PathBuf,
    pub stderr_path: PathBuf,
}

#[derive(Debug, Error)]
pub enum LaunchError {
    #[error("invalid launcher configuration: {0}")]
    Configuration(&'static str),
    #[error("launcher I/O failed: {0}")]
    Io(#[from] io::Error),
    #[error(transparent)]
    Protocol(#[from] ProtocolError),
    #[error("could not obtain a random launch token")]
    Random,
    #[error("Python startup timed out")]
    StartupTimeout,
    #[error("Python IPC/execution timed out")]
    ExecutionTimeout,
    #[error("child did not exit after its terminal message")]
    ExitTimeout,
    #[error("Python exited before connecting: {0}")]
    ExitedBeforeConnect(ExitStatus),
    #[error("Python exited unsuccessfully: {0}")]
    ChildExit(ExitStatus),
    #[error("Python exited without a terminal result")]
    MissingResult,
    #[error("Python reported {code}: {message} ({status})")]
    Application {
        code: String,
        message: String,
        status: ExitStatus,
    },
    #[error("invalid or missing model artifact")]
    Artifact,
    #[error("launcher cleanup failed after {original}: {cleanup}")]
    Cleanup {
        original: Box<LaunchError>,
        cleanup: io::Error,
    },
}

/// One protocol-speaking child per invocation. No PyTorch dependency or worker registry changes.
#[derive(Debug, Clone)]
pub struct Launcher {
    config: LauncherConfig,
}

impl Launcher {
    pub fn new(config: LauncherConfig) -> Self {
        Self { config }
    }

    pub fn launch(&self, config: TrainConfig) -> Result<LaunchResult, LaunchError> {
        config.validate()?;
        if [
            self.config.startup_timeout,
            self.config.execution_timeout,
            self.config.frame_timeout,
            self.config.exit_timeout,
        ]
        .iter()
        .any(Duration::is_zero)
        {
            return Err(LaunchError::Configuration("timeouts must be positive"));
        }
        let script = fs::canonicalize(&self.config.script_path)?;
        let python = python_path(&self.config.python_executable)?;

        fs::create_dir_all(&self.config.output_root)?;
        let output_root = fs::canonicalize(&self.config.output_root)?;
        let invocation_id = Uuid::new_v4().to_string();
        let output_dir = output_root.join(&invocation_id);
        DirBuilder::new().mode(0o700).create(&output_dir)?;
        let stdout_path = output_dir.join("stdout.log");
        let stderr_path = output_dir.join("stderr.log");

        let runtime = tempfile::Builder::new()
            .prefix("mr-")
            .tempdir_in(&self.config.runtime_root)?;
        let socket_path = runtime.path().join("ipc.sock");
        if socket_path.as_os_str().as_bytes().len() >= 100 {
            return Err(LaunchError::Configuration(
                "runtime socket path must be shorter than 100 bytes",
            ));
        }
        let listener = UnixListener::bind(&socket_path)?;
        fs::set_permissions(&socket_path, fs::Permissions::from_mode(0o600))?;
        listener.set_nonblocking(true)?;
        let token = launch_token().ok_or(LaunchError::Random)?;

        let child = Command::new(python)
            .arg("-u")
            .arg(script)
            .arg("--socket")
            .arg(&socket_path)
            .arg("--invocation")
            .arg(&invocation_id)
            .args(&self.config.script_args)
            .env("MINIRAY_LAUNCH_TOKEN", &token)
            .current_dir(&output_dir)
            .stdin(Stdio::null())
            .stdout(File::create(&stdout_path)?)
            .stderr(File::create(&stderr_path)?)
            .spawn()?;
        let mut child = ChildGuard(child);
        let result = self.converse(
            &listener,
            &mut child.0,
            &invocation_id,
            &token,
            config,
            &output_dir,
            stdout_path,
            stderr_path,
        );
        // Reap on every return, including protocol failures; retain the original failure.
        if let Err(cleanup) = child.stop() {
            return match result {
                Err(original) => Err(LaunchError::Cleanup {
                    original: Box::new(original),
                    cleanup,
                }),
                Ok(_) => Err(LaunchError::Io(cleanup)),
            };
        }
        drop(listener);
        // Explicitly close endpoint before TempDir cleanup; Drop is the early-return fallback.
        match (result, runtime.close()) {
            (Err(original), Err(cleanup)) => Err(LaunchError::Cleanup {
                original: Box::new(original),
                cleanup,
            }),
            (Ok(_), Err(cleanup)) => Err(LaunchError::Io(cleanup)),
            (result, Ok(())) => result,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn converse(
        &self,
        listener: &UnixListener,
        child: &mut Child,
        invocation_id: &str,
        token: &str,
        config: TrainConfig,
        output_dir: &Path,
        stdout_path: PathBuf,
        stderr_path: PathBuf,
    ) -> Result<LaunchResult, LaunchError> {
        let startup_deadline = deadline(self.config.startup_timeout)?;
        let stream = loop {
            match listener.accept() {
                Ok((stream, _)) => break stream,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                Err(error) => return Err(error.into()),
            }
            if let Some(status) = child.try_wait()? {
                return Err(LaunchError::ExitedBeforeConnect(status));
            }
            if Instant::now() >= startup_deadline {
                return Err(LaunchError::StartupTimeout);
            }
            thread::sleep(POLL_INTERVAL);
        };
        stream.set_nonblocking(true)?;
        let mut session = Session::new(Role::Parent, invocation_id);
        let mut overall = startup_deadline;
        let mut running = false;
        let mut terminal: Option<Message> = None;
        let mut metric_count = 0u64;
        let mut exit_deadline = None;
        loop {
            let mut io = DeadlineStream::new(&stream, overall, self.config.frame_timeout);
            let frame = read_frame(&mut io)
                .map_err(|error| self.classify_io(error, running, exit_deadline.is_some()))?;
            let envelope = match frame {
                Some(envelope) => envelope,
                None => break,
            };
            session.incoming(&envelope)?;
            match envelope.message {
                Message::Hello { token: received } => {
                    if received != token {
                        return Err(ProtocolError::Invalid("wrong launch token").into());
                    }
                    let ack = session.outgoing(Message::HelloAck {})?;
                    let mut io = DeadlineStream::new(&stream, overall, self.config.frame_timeout);
                    write_frame(&mut io, &ack)
                        .map_err(|error| self.classify_io(error, running, false))?;
                }
                Message::Ready {} => {
                    overall = deadline(self.config.execution_timeout)?;
                    running = true;
                    let run = session.outgoing(Message::Run {
                        config: config.clone(),
                    })?;
                    let mut io = DeadlineStream::new(&stream, overall, self.config.frame_timeout);
                    write_frame(&mut io, &run)
                        .map_err(|error| self.classify_io(error, true, false))?;
                }
                Message::Started {} => {}
                Message::Metric { .. } => {
                    metric_count = metric_count.saturating_add(1);
                }
                message @ (Message::Result { .. } | Message::Error { .. }) => {
                    terminal = Some(message);
                    let end = overall.min(deadline(self.config.exit_timeout)?);
                    overall = end;
                    exit_deadline = Some(end);
                }
                _ => return Err(ProtocolError::Invalid("unexpected child message").into()),
            }
        }
        // EOF drains all messages even if the process exited before the parent read Result.
        let end = exit_deadline.unwrap_or(overall);
        let status = loop {
            if let Some(status) = child.try_wait()? {
                break status;
            }
            if Instant::now() >= end {
                return Err(LaunchError::ExitTimeout);
            }
            thread::sleep(POLL_INTERVAL);
        };
        if let Some(Message::Error { code, message }) = terminal {
            return Err(LaunchError::Application {
                code,
                message,
                status,
            });
        }
        if !status.success() {
            return Err(LaunchError::ChildExit(status));
        }
        match terminal {
            Some(Message::Result {
                initial_loss,
                final_loss,
                model_file,
            }) => {
                let model_path = fs::canonicalize(output_dir.join(model_file))
                    .map_err(|_| LaunchError::Artifact)?;
                let metadata = fs::metadata(&model_path).map_err(|_| LaunchError::Artifact)?;
                if !model_path.starts_with(output_dir) || !metadata.is_file() || metadata.len() == 0
                {
                    return Err(LaunchError::Artifact);
                }
                Ok(LaunchResult {
                    invocation_id: invocation_id.into(),
                    initial_loss,
                    final_loss,
                    metric_count,
                    model_path,
                    stdout_path,
                    stderr_path,
                })
            }
            _ => Err(LaunchError::MissingResult),
        }
    }

    fn classify_io(&self, error: ProtocolError, running: bool, exiting: bool) -> LaunchError {
        if matches!(&error, ProtocolError::Io(error) if matches!(error.kind(),
            io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut))
        {
            if exiting {
                LaunchError::ExitTimeout
            } else if running {
                LaunchError::ExecutionTimeout
            } else {
                LaunchError::StartupTimeout
            }
        } else {
            LaunchError::Protocol(error)
        }
    }
}

/// 64 lowercase hex characters from the OS random source.
pub(crate) fn launch_token() -> Option<String> {
    let mut random = [0u8; 32];
    getrandom::getrandom(&mut random).ok()?;
    let mut token = String::with_capacity(64);
    const HEX: &[u8; 16] = b"0123456789abcdef";
    for byte in random {
        token.push(char::from(HEX[(byte >> 4) as usize]));
        token.push(char::from(HEX[(byte & 0x0f) as usize]));
    }
    Some(token)
}

pub(crate) fn deadline(duration: Duration) -> Result<Instant, LaunchError> {
    Instant::now()
        .checked_add(duration)
        .ok_or(LaunchError::Configuration("timeout is too large"))
}

pub(crate) struct ChildGuard(pub(crate) Child);
impl ChildGuard {
    pub(crate) fn stop(&mut self) -> io::Result<()> {
        if self.0.try_wait()?.is_some() {
            return Ok(());
        }
        if let Err(error) = self.0.kill() {
            if self.0.try_wait()?.is_none() {
                return Err(error);
            }
        }
        self.0.wait()?;
        Ok(())
    }
}
impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}

/// Bounded nonblocking I/O for the one-child fixture milestone. Idle reads use
/// the phase deadline; the shorter total frame budget starts on the first byte.
pub(crate) struct DeadlineStream<'a> {
    stream: &'a UnixStream,
    deadline: Instant,
    frame_timeout: Duration,
    started: bool,
}
impl<'a> DeadlineStream<'a> {
    pub(crate) fn new(stream: &'a UnixStream, deadline: Instant, frame_timeout: Duration) -> Self {
        Self {
            stream,
            deadline,
            frame_timeout,
            started: false,
        }
    }

    fn progress(&mut self) {
        if !self.started {
            if let Some(frame_end) = Instant::now().checked_add(self.frame_timeout) {
                self.deadline = self.deadline.min(frame_end);
            }
            self.started = true;
        }
    }

    fn remaining(&self) -> io::Result<Duration> {
        self.deadline
            .checked_duration_since(Instant::now())
            .filter(|duration| !duration.is_zero())
            .ok_or_else(|| io::Error::new(io::ErrorKind::TimedOut, "IPC deadline exceeded"))
    }
}
impl Read for DeadlineStream<'_> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        loop {
            let remaining = self.remaining()?;
            match self.stream.read(buffer) {
                Ok(size) => {
                    if size > 0 {
                        self.progress();
                    }
                    return Ok(size);
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    thread::sleep(POLL_INTERVAL.min(remaining));
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
    }
}
impl Write for DeadlineStream<'_> {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        loop {
            let remaining = self.remaining()?;
            match self.stream.write(buffer) {
                Ok(size) => {
                    if size > 0 {
                        self.progress();
                    }
                    return Ok(size);
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    thread::sleep(POLL_INTERVAL.min(remaining));
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
