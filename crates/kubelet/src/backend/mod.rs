//! The container backend the kubelet drives.
//!
//! [`ContainerRuntime`](crate::runtime::ContainerRuntime) holds pod logic
//! (volumes, probes, init containers, networking decisions) and talks to the
//! machine only through [`ContainerBackend`]. Docker and Podman via bollard
//! are one implementation, [`DockerBackend`]. [`Owned`] narrows any backend
//! to the containers one kubelet made.

mod docker;
#[cfg(test)]
pub(crate) mod fake;
mod owned;
mod types;

pub use docker::DockerBackend;
pub use owned::{owner, Owned};
pub use types::*;

use anyhow::Result;
use async_trait::async_trait;

/// Container operations the kubelet needs from a runtime.
///
/// Containers are addressed by name or ID. Errors keep the backend's own
/// message, since the kubelet matches on a few of them (e.g. name conflicts).
#[async_trait]
pub trait ContainerBackend: Send + Sync {
    /// A human-readable identity of the runtime, e.g. `"Podman Engine"`.
    async fn version_identity(&self) -> Result<String>;

    /// The runtime engine's own version, shaped for the Node's
    /// `containerRuntimeVersion` (`<scheme>://<version>`, e.g.
    /// `podman://6.1.3`). `None` when the backend cannot name one; the
    /// kubelet then reports its own placeholder rather than inventing a
    /// runtime that is not there.
    async fn runtime_version(&self) -> Result<Option<String>> {
        Ok(None)
    }

    /// Make sure the network pods join exists, creating it when it does not.
    async fn ensure_network(&self, _name: &str) -> Result<()> {
        Ok(())
    }

    async fn inspect_image(&self, image: &str) -> Result<ImageInspect>;

    /// Pull an image, yielding progress messages.
    fn pull_image<'a>(&'a self, image: &'a str) -> BackendStream<'a, PullProgress>;

    /// Create a container named `name`; returns its ID.
    async fn create_container(&self, name: &str, config: ContainerConfig) -> Result<String>;

    async fn start_container(&self, name: &str) -> Result<()>;

    async fn stop_container(&self, name: &str, options: StopContainerOptions) -> Result<()>;

    async fn remove_container(&self, name: &str, options: RemoveContainerOptions) -> Result<()>;

    async fn list_containers(
        &self,
        options: ListContainersOptions,
    ) -> Result<Vec<ContainerSummary>>;

    async fn inspect_container(&self, name: &str) -> Result<ContainerInspect>;

    async fn update_container(&self, name: &str, options: UpdateContainerOptions) -> Result<()>;

    fn stats<'a>(
        &'a self,
        name: &'a str,
        options: StatsOptions,
    ) -> BackendStream<'a, ContainerStats>;

    /// Create an exec instance in a running container; returns its ID.
    async fn create_exec(&self, name: &str, options: CreateExecOptions) -> Result<String>;

    async fn start_exec(&self, exec_id: &str) -> Result<StartExecResults>;

    async fn inspect_exec(&self, exec_id: &str) -> Result<ExecInspect>;

    fn logs<'a>(&'a self, name: &'a str, options: LogsOptions) -> BackendStream<'a, LogOutput>;

    /// Copy `path` out of a container as a tar archive.
    fn download_from_container<'a>(
        &'a self,
        name: &'a str,
        path: &'a str,
    ) -> BackendStream<'a, Vec<u8>>;

    /// Names of the backend's named volumes.
    async fn list_volumes(&self) -> Result<Vec<String>>;

    async fn remove_volume(&self, name: &str) -> Result<()>;
}
