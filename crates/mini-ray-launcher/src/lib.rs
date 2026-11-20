//! Rust/Python local IPC. The launcher is Unix-only; codecs are platform independent.
pub mod protocol;
pub mod session;

#[cfg(unix)]
mod launcher;
#[cfg(unix)]
pub use launcher::{LaunchError, LaunchResult, Launcher, LauncherConfig};
