//! A persistent model replica: one Python process that loads a model once and then serves
//! many generate requests over a private Unix socket.
//!
//! Lifecycle: `start` (spawn, handshake, wait for the model to load) → `Ready` →
//! repeated `generate` → `shutdown` (drain, exit 0) → `Stopped`. Any crash, protocol
//! violation, fatal engine error, or request timeout moves the replica to `Failed`, kills the
//! process, and makes every later call fail fast. A request-level failure reported by the
//! engine leaves the replica `Ready`.
//!
//! This first implementation runs one request at a time (`&mut self`). The wire format
//! already tags every message with a request id so batching replicas can interleave later.

use crate::launcher::{launch_token, ChildGuard, DeadlineStream, POLL_INTERVAL};
use crate::protocol::ProtocolError;
use crate::serve::{read_serve_frame, write_serve_frame, FinishReason, ServeMessage, ServeSession};
use std::ffi::OsString;
use std::fs::{self, DirBuilder, File};
use std::io::{self, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::{Command, ExitStatus, Stdio};
use std::thread;
use std::time::{Duration, Instant};
use tempfile::TempDir;
use thiserror::Error;
use uuid::Uuid;

#[derive(Debug, Clone)]
pub struct ReplicaConfig {
    pub python_executable: PathBuf,
    pub script_path: PathBuf,
    pub script_args: Vec<OsString>,
    /// Extra environment for the engine process, e.g. CUDA_VISIBLE_DEVICES. The process
    /// otherwise inherits the host's environment.
    pub env: Vec<(OsString, OsString)>,
    /// Model identifier passed to the engine as `--model` and echoed back in `Ready`.
    pub model: String,
    /// Each replica gets `<output_root>/<replica_id>/` for its stdout/stderr logs.
    pub output_root: PathBuf,
    pub runtime_root: PathBuf,
    /// Covers process start, handshake, and model load.
    pub startup_timeout: Duration,
    /// Whole-request budget, from sending Generate to the terminal message.
    pub request_timeout: Duration,
    /// Budget for a single frame once its first byte arrives.
    pub frame_timeout: Duration,
    /// Budget for draining the channel and for process exit after Shutdown.
    pub shutdown_timeout: Duration,
}

impl ReplicaConfig {
    pub fn new(
        python: impl Into<PathBuf>,
        script: impl Into<PathBuf>,
        model: impl Into<String>,
        output: impl Into<PathBuf>,
    ) -> Self {
        Self {
            python_executable: python.into(),
            script_path: script.into(),
            script_args: Vec::new(),
            env: Vec::new(),
            model: model.into(),
            output_root: output.into(),
            runtime_root: std::env::temp_dir(),
            startup_timeout: Duration::from_secs(60),
            request_timeout: Duration::from_secs(60),
            frame_timeout: Duration::from_secs(2),
            shutdown_timeout: Duration::from_secs(5),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplicaState {
    /// Model loaded; accepts a request.
    Ready,
    /// Process is gone or untrustworthy; no further requests are accepted.
    Failed,
    /// Shut down on request.
    Stopped,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GenerateRequest {
    pub request_id: String,
    pub prompt: String,
    pub max_tokens: u32,
}

impl GenerateRequest {
    pub fn new(prompt: impl Into<String>, max_tokens: u32) -> Self {
        Self {
            request_id: Uuid::new_v4().to_string(),
            prompt: prompt.into(),
            max_tokens,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TokenEvent<'a> {
    pub request_id: &'a str,
    pub index: u32,
    pub text: &'a str,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Completion {
    pub request_id: String,
    /// Streamed text chunks, in order. One chunk can carry several tokens.
    pub chunks: Vec<String>,
    pub prompt_tokens: u32,
    pub completion_tokens: u32,
    pub finish_reason: FinishReason,
    pub time_to_first_token: Option<Duration>,
    pub latency: Duration,
}

impl Completion {
    pub fn text(&self) -> String {
        self.chunks.concat()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicaHealth {
    pub replica_id: String,
    pub model: String,
    pub state: ReplicaState,
    pub pid: u32,
    pub requests_completed: u64,
    pub requests_failed: u64,
    pub tokens_generated: u64,
}

#[derive(Debug, Error)]
pub enum ReplicaError {
    #[error("invalid replica configuration: {0}")]
    Configuration(&'static str),
    #[error("replica I/O failed: {0}")]
    Io(#[from] io::Error),
    #[error(transparent)]
    Protocol(#[from] ProtocolError),
    #[error("could not obtain a random launch token")]
    Random,
    #[error("replica did not become ready before the startup timeout")]
    StartupTimeout,
    #[error("replica process exited before it was ready: {0}")]
    ExitedBeforeReady(ExitStatus),
    #[error("replica announced model {announced:?}, expected {expected:?}")]
    ModelMismatch { expected: String, announced: String },
    #[error("replica engine reported fatal {code}: {message}")]
    Fatal { code: String, message: String },
    #[error("invalid request: {0}")]
    InvalidRequest(ProtocolError),
    #[error("replica is {0:?} and cannot accept requests")]
    NotReady(ReplicaState),
    #[error("request exceeded the request timeout; replica was stopped")]
    RequestTimeout,
    #[error("replica process exited unexpectedly ({0:?})")]
    Crashed(Option<ExitStatus>),
    #[error("request failed with {code}: {message}")]
    Request { code: String, message: String },
    #[error("replica did not exit within the shutdown timeout")]
    ShutdownTimeout,
}

impl ReplicaError {
    /// True when the replica itself is no longer usable, as opposed to one request failing.
    pub fn is_replica_failure(&self) -> bool {
        !matches!(
            self,
            Self::Request { .. } | Self::NotReady(_) | Self::InvalidRequest(_)
        )
    }
}

pub struct Replica {
    replica_id: String,
    config: ReplicaConfig,
    session: ServeSession,
    stream: UnixStream,
    child: ReplicaChild,
    pid: u32,
    // Held so the socket directory lives as long as the replica.
    runtime: Option<TempDir>,
    state: ReplicaState,
    stdout_path: PathBuf,
    stderr_path: PathBuf,
    requests_completed: u64,
    requests_failed: u64,
    tokens_generated: u64,
}

impl std::fmt::Debug for Replica {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Replica")
            .field("replica_id", &self.replica_id)
            .field("model", &self.config.model)
            .field("pid", &self.pid)
            .field("state", &self.state)
            .finish_non_exhaustive()
    }
}

impl Replica {
    /// Spawn the engine process and block until it reports `Ready` for the configured model.
    pub fn start(config: ReplicaConfig) -> Result<Self, ReplicaError> {
        if [
            config.startup_timeout,
            config.request_timeout,
            config.frame_timeout,
            config.shutdown_timeout,
        ]
        .iter()
        .any(Duration::is_zero)
        {
            return Err(ReplicaError::Configuration("timeouts must be positive"));
        }
        ServeMessage::Ready {
            model: config.model.clone(),
        }
        .validate()
        .map_err(|_| ReplicaError::Configuration("model name is empty or too long"))?;

        let script = fs::canonicalize(&config.script_path)?;
        let python = crate::launcher::python_path(&config.python_executable)?;
        fs::create_dir_all(&config.output_root)?;
        let output_root = fs::canonicalize(&config.output_root)?;
        let replica_id = Uuid::new_v4().to_string();
        let output_dir = output_root.join(&replica_id);
        DirBuilder::new().mode(0o700).create(&output_dir)?;
        let stdout_path = output_dir.join("stdout.log");
        let stderr_path = output_dir.join("stderr.log");

        let runtime = tempfile::Builder::new()
            .prefix("mr-")
            .tempdir_in(&config.runtime_root)?;
        let socket_path = runtime.path().join("serve.sock");
        if socket_path.as_os_str().as_bytes().len() >= 100 {
            return Err(ReplicaError::Configuration(
                "runtime socket path must be shorter than 100 bytes",
            ));
        }
        let listener = UnixListener::bind(&socket_path)?;
        fs::set_permissions(&socket_path, fs::Permissions::from_mode(0o600))?;
        listener.set_nonblocking(true)?;
        let token = launch_token().ok_or(ReplicaError::Random)?;

        let child = Command::new(python)
            .arg("-u")
            .arg(script)
            .arg("--socket")
            .arg(&socket_path)
            .arg("--replica-id")
            .arg(&replica_id)
            .arg("--model")
            .arg(&config.model)
            .args(&config.script_args)
            .envs(config.env.iter().map(|(key, value)| (key, value)))
            .env("MINIRAY_LAUNCH_TOKEN", &token)
            .current_dir(&output_dir)
            .stdin(Stdio::null())
            .stdout(File::create(&stdout_path)?)
            .stderr(File::create(&stderr_path)?)
            // EngineCore and GPU workers inherit a group owned by this replica.
            .process_group(0)
            .spawn()?;
        let pid = child.id();
        // From here on, every early return kills and reaps the child via Drop.
        let mut child = ReplicaChild::new(child);
        let startup_deadline = deadline(config.startup_timeout)?;

        let stream = loop {
            match listener.accept() {
                Ok((stream, _)) => break stream,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                Err(error) => return Err(error.into()),
            }
            if let Some(status) = child.process.0.try_wait()? {
                return Err(ReplicaError::ExitedBeforeReady(status));
            }
            if Instant::now() >= startup_deadline {
                return Err(ReplicaError::StartupTimeout);
            }
            thread::sleep(POLL_INTERVAL);
        };
        // One connection per replica; later connection attempts are refused.
        drop(listener);
        stream.set_nonblocking(true)?;

        let mut session = ServeSession::new(&replica_id);
        let startup_error = |error: ProtocolError, child: &mut ReplicaChild| {
            if is_timeout(&error) {
                return ReplicaError::StartupTimeout;
            }
            match child.process.0.try_wait() {
                Ok(Some(status)) if is_eof(&error) => ReplicaError::ExitedBeforeReady(status),
                _ => ReplicaError::Protocol(error),
            }
        };
        let read = |session: &mut ServeSession, child: &mut ReplicaChild| {
            let mut io = DeadlineStream::new(&stream, startup_deadline, config.frame_timeout);
            match read_serve_frame(&mut io) {
                Ok(Some(envelope)) => {
                    session.incoming(&envelope)?;
                    Ok(envelope.message)
                }
                Ok(None) => Err(match wait_exit(child, startup_deadline) {
                    Some(status) => ReplicaError::ExitedBeforeReady(status),
                    None => ReplicaError::StartupTimeout,
                }),
                Err(error) => Err(startup_error(error, child)),
            }
        };

        match read(&mut session, &mut child)? {
            ServeMessage::Hello { token: received } if received == token => {}
            ServeMessage::Hello { .. } => {
                return Err(ProtocolError::Invalid("wrong launch token").into())
            }
            ServeMessage::Fatal { code, message } => {
                return Err(ReplicaError::Fatal { code, message })
            }
            _ => return Err(ProtocolError::Invalid("expected hello").into()),
        }
        let ack = session.outgoing(ServeMessage::HelloAck {})?;
        write_serve_frame(
            &mut DeadlineStream::new(&stream, startup_deadline, config.frame_timeout),
            &ack,
        )
        .map_err(|error| startup_error(error, &mut child))?;

        match read(&mut session, &mut child)? {
            ServeMessage::Ready { model } if model == config.model => {}
            ServeMessage::Ready { model } => {
                return Err(ReplicaError::ModelMismatch {
                    expected: config.model.clone(),
                    announced: model,
                })
            }
            ServeMessage::Fatal { code, message } => {
                return Err(ReplicaError::Fatal { code, message })
            }
            _ => return Err(ProtocolError::Invalid("expected ready").into()),
        }

        Ok(Self {
            replica_id,
            config,
            session,
            stream,
            child,
            pid,
            runtime: Some(runtime),
            state: ReplicaState::Ready,
            stdout_path,
            stderr_path,
            requests_completed: 0,
            requests_failed: 0,
            tokens_generated: 0,
        })
    }

    pub fn replica_id(&self) -> &str {
        &self.replica_id
    }

    pub fn model(&self) -> &str {
        &self.config.model
    }

    pub fn pid(&self) -> u32 {
        self.pid
    }

    pub fn stdout_path(&self) -> &PathBuf {
        &self.stdout_path
    }

    pub fn stderr_path(&self) -> &PathBuf {
        &self.stderr_path
    }

    /// Current state. Detects a process that exited while idle.
    pub fn state(&mut self) -> ReplicaState {
        if self.state == ReplicaState::Ready && !matches!(self.child.process.0.try_wait(), Ok(None))
        {
            self.mark_failed();
        }
        self.state
    }

    pub fn health(&mut self) -> ReplicaHealth {
        ReplicaHealth {
            replica_id: self.replica_id.clone(),
            model: self.config.model.clone(),
            state: self.state(),
            pid: self.pid,
            requests_completed: self.requests_completed,
            requests_failed: self.requests_failed,
            tokens_generated: self.tokens_generated,
        }
    }

    /// Run one request to completion, calling `on_token` for each streamed token in order.
    pub fn generate(
        &mut self,
        request: GenerateRequest,
        mut on_token: impl FnMut(TokenEvent<'_>),
    ) -> Result<Completion, ReplicaError> {
        let state = self.state();
        if state != ReplicaState::Ready {
            return Err(ReplicaError::NotReady(state));
        }
        let message = ServeMessage::Generate {
            request_id: request.request_id.clone(),
            prompt: request.prompt,
            max_tokens: request.max_tokens,
        };
        // Reject invalid requests before they can poison the session.
        message.validate().map_err(ReplicaError::InvalidRequest)?;
        let started = Instant::now();
        let request_deadline = deadline(self.config.request_timeout)?;
        let result = self.run_request(
            &request.request_id,
            message,
            request_deadline,
            started,
            &mut on_token,
        );
        match &result {
            Ok(completion) => {
                self.requests_completed += 1;
                self.tokens_generated += u64::from(completion.completion_tokens);
            }
            Err(error) => {
                self.requests_failed += 1;
                if error.is_replica_failure() {
                    self.mark_failed();
                }
            }
        }
        result
    }

    fn run_request(
        &mut self,
        request_id: &str,
        message: ServeMessage,
        request_deadline: Instant,
        started: Instant,
        on_token: &mut impl FnMut(TokenEvent<'_>),
    ) -> Result<Completion, ReplicaError> {
        // JSON escaping can exceed the frame budget even for a valid prompt.
        // Commit the session transition only after local encoding succeeds.
        let mut next = self.session.clone();
        let envelope = next.outgoing(message)?;
        let mut frame = Vec::new();
        write_serve_frame(&mut frame, &envelope).map_err(ReplicaError::InvalidRequest)?;
        self.session = next;
        let mut io = DeadlineStream::new(&self.stream, request_deadline, self.config.frame_timeout);
        io.write_all(&frame)
            .map_err(|e| self.request_error(e.into()))?;

        let mut chunks = Vec::new();
        let mut first_token = None;
        loop {
            let mut io =
                DeadlineStream::new(&self.stream, request_deadline, self.config.frame_timeout);
            let envelope = match read_serve_frame(&mut io) {
                Ok(Some(envelope)) => envelope,
                Ok(None) => return Err(ReplicaError::Crashed(self.reap_briefly())),
                Err(error) => return Err(self.request_error(error)),
            };
            self.session.incoming(&envelope)?;
            match envelope.message {
                ServeMessage::Token { index, text, .. } => {
                    first_token.get_or_insert_with(|| started.elapsed());
                    on_token(TokenEvent {
                        request_id,
                        index,
                        text: &text,
                    });
                    chunks.push(text);
                }
                ServeMessage::Completed {
                    request_id,
                    prompt_tokens,
                    completion_tokens,
                    finish_reason,
                } => {
                    return Ok(Completion {
                        request_id,
                        chunks,
                        prompt_tokens,
                        completion_tokens,
                        finish_reason,
                        time_to_first_token: first_token,
                        latency: started.elapsed(),
                    })
                }
                ServeMessage::RequestFailed { code, message, .. } => {
                    return Err(ReplicaError::Request { code, message })
                }
                ServeMessage::Fatal { code, message } => {
                    return Err(ReplicaError::Fatal { code, message })
                }
                _ => return Err(ProtocolError::Invalid("unexpected replica message").into()),
            }
        }
    }

    fn request_error(&mut self, error: ProtocolError) -> ReplicaError {
        if is_timeout(&error) {
            ReplicaError::RequestTimeout
        } else if is_eof(&error) || is_broken_pipe(&error) {
            ReplicaError::Crashed(self.reap_briefly())
        } else {
            ReplicaError::Protocol(error)
        }
    }

    fn reap_briefly(&mut self) -> Option<ExitStatus> {
        let end = Instant::now() + Duration::from_millis(200);
        wait_exit(&mut self.child, end)
    }

    fn mark_failed(&mut self) {
        self.state = ReplicaState::Failed;
        let _ = self.child.stop();
        self.runtime.take();
    }

    /// Ask the engine to exit, wait for it to close the channel and exit, and reap it.
    /// A replica that is not `Ready` is killed instead.
    pub fn shutdown(mut self) -> Result<ExitStatus, ReplicaError> {
        self.shutdown_inner()
    }

    fn shutdown_inner(&mut self) -> Result<ExitStatus, ReplicaError> {
        if self.state() != ReplicaState::Ready {
            self.state = ReplicaState::Stopped;
            self.child.stop()?;
            self.runtime.take();
            return self.child.process.0.wait().map_err(Into::into);
        }
        self.state = ReplicaState::Stopped;
        let end = deadline(self.config.shutdown_timeout)?;
        let result = (|| {
            let envelope = self.session.outgoing(ServeMessage::Shutdown {})?;
            let mut io = DeadlineStream::new(&self.stream, end, self.config.frame_timeout);
            write_serve_frame(&mut io, &envelope)?;
            // Anything other than a clean EOF after Shutdown is a protocol violation.
            let mut io = DeadlineStream::new(&self.stream, end, self.config.frame_timeout);
            match read_serve_frame(&mut io)? {
                None => Ok(()),
                Some(_) => Err(ProtocolError::Invalid("message after shutdown")),
            }
        })();
        let status = wait_exit(&mut self.child, end);
        self.child.stop()?;
        self.runtime.take();
        match (result, status) {
            (Err(error), _) if is_timeout(&error) => Err(ReplicaError::ShutdownTimeout),
            (Err(error), _) => Err(error.into()),
            (Ok(()), Some(status)) => Ok(status),
            (Ok(()), None) => Err(ReplicaError::ShutdownTimeout),
        }
    }
}

impl Drop for Replica {
    fn drop(&mut self) {
        if self.state != ReplicaState::Stopped {
            let _ = self.shutdown_inner();
        }
    }
}

fn deadline(duration: Duration) -> Result<Instant, ReplicaError> {
    Instant::now()
        .checked_add(duration)
        .ok_or(ReplicaError::Configuration("timeout is too large"))
}

fn wait_exit(child: &mut ReplicaChild, end: Instant) -> Option<ExitStatus> {
    loop {
        match child.process.0.try_wait() {
            Ok(Some(status)) => return Some(status),
            Ok(None) if Instant::now() < end => thread::sleep(POLL_INTERVAL),
            _ => return None,
        }
    }
}

/// Owns the replica's process group even after its leader exits. The one-shot training
/// launcher keeps its existing ChildGuard behavior.
struct ReplicaChild {
    process: ChildGuard,
    group: Option<libc::pid_t>,
}

impl ReplicaChild {
    fn new(child: std::process::Child) -> Self {
        let group = Some(child.id() as libc::pid_t);
        Self {
            process: ChildGuard(child),
            group,
        }
    }

    fn stop(&mut self) -> io::Result<()> {
        let group_result = if let Some(group) = self.group {
            // SAFETY: process_group(0) made the child's positive PID its PGID. Negating
            // it targets only this replica's group, never the host's process group.
            let result = unsafe { libc::kill(-group, libc::SIGKILL) };
            let error = if result == -1 {
                Some(io::Error::last_os_error())
            } else {
                None
            };
            match error {
                Some(error) if error.raw_os_error() != Some(libc::ESRCH) => Err(error),
                _ => {
                    // Forget the group after cleanup so subsequent stop/Drop calls
                    // cannot signal a reused PGID.
                    self.group = None;
                    Ok(())
                }
            }
        } else {
            Ok(())
        };
        // Always reap our direct child, including when signaling the group failed.
        let child_result = self.process.stop();
        group_result.and(child_result)
    }
}

impl Drop for ReplicaChild {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}

fn io_kind(error: &ProtocolError) -> Option<io::ErrorKind> {
    match error {
        ProtocolError::Io(error) => Some(error.kind()),
        _ => None,
    }
}

fn is_timeout(error: &ProtocolError) -> bool {
    matches!(
        io_kind(error),
        Some(io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock)
    )
}

fn is_eof(error: &ProtocolError) -> bool {
    matches!(
        io_kind(error),
        Some(io::ErrorKind::UnexpectedEof | io::ErrorKind::ConnectionReset)
    )
}

fn is_broken_pipe(error: &ProtocolError) -> bool {
    matches!(io_kind(error), Some(io::ErrorKind::BrokenPipe))
}
