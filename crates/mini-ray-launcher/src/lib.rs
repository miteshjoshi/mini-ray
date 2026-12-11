//! Rust/Python local IPC. The launcher and replica host are Unix-only; codecs are
//! platform independent.
pub mod protocol;
pub mod serve;
pub mod session;

#[cfg(unix)]
mod launcher;
#[cfg(unix)]
mod replica;
#[cfg(unix)]
pub use launcher::{LaunchError, LaunchResult, Launcher, LauncherConfig};
#[cfg(unix)]
pub use replica::{
    Completion, GenerateRequest, Replica, ReplicaConfig, ReplicaError, ReplicaHealth, ReplicaState,
    TokenEvent,
};
