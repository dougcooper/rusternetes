//! The containers of one kubelet.
//!
//! A kubelet shares its Docker or Podman daemon with whatever else runs
//! there: the user's own containers, other clusters, the other kubelets of
//! this one. Its cleanup and garbage collection remove containers they find
//! in listings, so they must only find containers this kubelet made.
//! [`Owned`] labels every container the kubelet creates with its owner and
//! leaves every container without that label out of listings.

use anyhow::Result;
use async_trait::async_trait;
use std::sync::Arc;

use super::types::*;
use super::ContainerBackend;

/// Label naming the kubelet that made a container.
pub const OWNER_LABEL: &str = "io.rusternetes.kubelet";

/// The kubelet that owns a container: its node name and its volume
/// directory. Kubelets of one cluster differ by node name, and two clusters
/// on one machine never share a volume directory, even when both call their
/// node `node-1`.
pub fn owner(node_name: &str, volume_dir: &str) -> String {
    let dir = std::path::absolute(volume_dir).unwrap_or_else(|_| volume_dir.into());
    format!("{node_name}@{}", dir.display())
}

/// A backend that only shows containers labelled with `owner`.
pub struct Owned {
    inner: Arc<dyn ContainerBackend>,
    owner: String,
}

impl Owned {
    pub fn new(inner: Arc<dyn ContainerBackend>, owner: String) -> Self {
        Self { inner, owner }
    }

    fn owns(&self, container: &ContainerSummary) -> bool {
        container
            .labels
            .as_ref()
            .and_then(|labels| labels.get(OWNER_LABEL))
            .is_some_and(|owner| *owner == self.owner)
    }
}

#[async_trait]
impl ContainerBackend for Owned {
    async fn version_identity(&self) -> Result<String> {
        self.inner.version_identity().await
    }

    async fn runtime_version(&self) -> Result<Option<String>> {
        self.inner.runtime_version().await
    }

    async fn ensure_network(&self, name: &str) -> Result<()> {
        self.inner.ensure_network(name).await
    }

    async fn inspect_image(&self, image: &str) -> Result<ImageInspect> {
        self.inner.inspect_image(image).await
    }

    fn pull_image<'a>(&'a self, image: &'a str) -> BackendStream<'a, PullProgress> {
        self.inner.pull_image(image)
    }

    async fn create_container(&self, name: &str, mut config: ContainerConfig) -> Result<String> {
        config
            .labels
            .get_or_insert_with(Default::default)
            .insert(OWNER_LABEL.to_string(), self.owner.clone());
        self.inner.create_container(name, config).await
    }

    async fn start_container(&self, name: &str) -> Result<()> {
        self.inner.start_container(name).await
    }

    async fn stop_container(&self, name: &str, options: StopContainerOptions) -> Result<()> {
        self.inner.stop_container(name, options).await
    }

    async fn remove_container(&self, name: &str, options: RemoveContainerOptions) -> Result<()> {
        self.inner.remove_container(name, options).await
    }

    async fn list_containers(
        &self,
        options: ListContainersOptions,
    ) -> Result<Vec<ContainerSummary>> {
        let mut containers = self.inner.list_containers(options).await?;
        containers.retain(|c| self.owns(c));
        Ok(containers)
    }

    async fn inspect_container(&self, name: &str) -> Result<ContainerInspect> {
        self.inner.inspect_container(name).await
    }

    async fn update_container(&self, name: &str, options: UpdateContainerOptions) -> Result<()> {
        self.inner.update_container(name, options).await
    }

    fn stats<'a>(
        &'a self,
        name: &'a str,
        options: StatsOptions,
    ) -> BackendStream<'a, ContainerStats> {
        self.inner.stats(name, options)
    }

    async fn create_exec(&self, name: &str, options: CreateExecOptions) -> Result<String> {
        self.inner.create_exec(name, options).await
    }

    async fn start_exec(&self, exec_id: &str) -> Result<StartExecResults> {
        self.inner.start_exec(exec_id).await
    }

    async fn inspect_exec(&self, exec_id: &str) -> Result<ExecInspect> {
        self.inner.inspect_exec(exec_id).await
    }

    fn logs<'a>(&'a self, name: &'a str, options: LogsOptions) -> BackendStream<'a, LogOutput> {
        self.inner.logs(name, options)
    }

    fn download_from_container<'a>(
        &'a self,
        name: &'a str,
        path: &'a str,
    ) -> BackendStream<'a, Vec<u8>> {
        self.inner.download_from_container(name, path)
    }

    async fn list_volumes(&self) -> Result<Vec<String>> {
        self.inner.list_volumes().await
    }

    async fn remove_volume(&self, name: &str) -> Result<()> {
        self.inner.remove_volume(name).await
    }
}

#[cfg(test)]
mod tests {
    use super::super::fake::FakeBackend;
    use super::*;

    #[tokio::test]
    async fn lists_only_the_containers_it_made() {
        let fake = Arc::new(FakeBackend::new("fake"));
        let owned = Owned::new(fake.clone(), owner("node-1", "/var/lib/a"));
        let other = Owned::new(fake.clone(), owner("node-1", "/var/lib/b"));
        owned
            .create_container("web_app", ContainerConfig::default())
            .await
            .unwrap();
        other
            .create_container("web_db", ContainerConfig::default())
            .await
            .unwrap();
        fake.add("users_own", "exited", 1);

        let names = |list: Vec<ContainerSummary>| -> Vec<String> {
            list.into_iter()
                .flat_map(|c| c.names.unwrap_or_default())
                .collect()
        };
        let all = ListContainersOptions {
            all: true,
            ..Default::default()
        };
        assert_eq!(
            names(owned.list_containers(all.clone()).await.unwrap()),
            ["/web_app"]
        );
        assert_eq!(
            names(other.list_containers(all.clone()).await.unwrap()),
            ["/web_db"]
        );
        assert_eq!(fake.list_containers(all).await.unwrap().len(), 3);
    }

    #[test]
    fn an_owner_names_the_node_and_its_volume_directory() {
        assert_eq!(owner("node-1", "/data/volumes"), "node-1@/data/volumes");
        assert!(owner("node-1", "volumes").starts_with("node-1@/"));
    }
}
