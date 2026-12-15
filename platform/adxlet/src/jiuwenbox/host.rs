//! Linux Execd verification and supervisor resource discovery/cleanup.
use super::{cgroups::SupervisorCgroups, client::unavailable};
use adx_core::{runtime_profile::Bootstrap, Error, Result};
use async_trait::async_trait;
use sha2::{Digest, Sha256};
use std::{path::Path, process::Stdio, time::Duration};
use tokio::io::AsyncWriteExt;

/// Privileged host boundary. Component tests exercise lifecycle using a fake host.
#[async_trait]
pub trait HostOperations: Send + Sync {
    fn verify_execd(&self, bind: &Bootstrap) -> Result<()>;
    /// Complete IDs discovered from cgroups and named network namespaces.
    async fn supervisor_inventory(&self) -> Result<Vec<String>>;
    async fn supervisor_absent(&self, id: &str) -> Result<bool>;
    async fn cleanup_supervisor(&self, id: &str) -> Result<()> {
        if self.supervisor_absent(id).await? {
            Ok(())
        } else {
            Err(unavailable("supervisor processes remain"))
        }
    }
}

pub struct LinuxHost;

async fn command(program: &str, args: &[&str], input: Option<&str>) -> Result<String> {
    let mut cmd = tokio::process::Command::new(program);
    cmd.args(args)
        .kill_on_drop(true)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if input.is_some() {
        cmd.stdin(Stdio::piped());
    }
    let mut child = cmd.spawn().map_err(unavailable)?;
    if let Some(input) = input {
        let mut stdin = child
            .stdin
            .take()
            .ok_or_else(|| unavailable("command stdin missing"))?;
        stdin
            .write_all(input.as_bytes())
            .await
            .map_err(unavailable)?;
        drop(stdin);
    }
    let output = tokio::time::timeout(Duration::from_secs(30), child.wait_with_output())
        .await
        .map_err(|_| Error::DeadlineExceeded(format!("host {program}")))?
        .map_err(unavailable)?;
    if !output.status.success() {
        return Err(unavailable(format!(
            "host {program} failed: {}",
            String::from_utf8_lossy(&output.stderr)
                .chars()
                .take(2048)
                .collect::<String>()
        )));
    }
    String::from_utf8(output.stdout).map_err(unavailable)
}

#[async_trait]
impl HostOperations for LinuxHost {
    fn verify_execd(&self, bind: &Bootstrap) -> Result<()> {
        crate::sandboxd::recovery::verify_execd(bind).map(|_| ())
    }
    async fn supervisor_inventory(&self) -> Result<Vec<String>> {
        let mut ids: std::collections::BTreeSet<_> = SupervisorCgroups::new("/sys/fs/cgroup")
            .inventory()?
            .into_iter()
            .collect();
        for (directory, prefix) in [("/run/netns", "jbx-")] {
            let entries = match std::fs::read_dir(directory) {
                Ok(entries) => entries,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(unavailable(e)),
            };
            for entry in entries {
                let name = entry.map_err(unavailable)?.file_name();
                let name = name
                    .to_str()
                    .ok_or_else(|| unavailable("invalid supervisor resource name"))?;
                if let Some(id) = name.strip_prefix(prefix).filter(|id| super::managed_id(id)) {
                    ids.insert(id.to_owned());
                }
            }
        }
        Ok(ids.into_iter().collect())
    }
    async fn supervisor_absent(&self, id: &str) -> Result<bool> {
        SupervisorCgroups::new("/sys/fs/cgroup").absent(id)
    }
    async fn cleanup_supervisor(&self, id: &str) -> Result<()> {
        if !super::managed_id(id) {
            return Err(Error::Invalid("invalid managed supervisor ID".into()));
        }
        let cgroups = SupervisorCgroups::new("/sys/fs/cgroup");
        tokio::time::timeout(Duration::from_secs(5), async {
            while !cgroups.absent(id)? {
                cgroups.kill_once(id)?;
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Ok::<(), Error>(())
        })
        .await
        .map_err(|_| unavailable("supervisor processes remain"))??;
        cgroups.remove_empty(id)?;
        let namespace = format!("jbx-{id}");
        if Path::new("/run/netns").join(&namespace).exists() {
            command("ip", &["netns", "delete", &namespace], None).await?;
        }
        let hash = format!("{:x}", Sha256::digest(id.as_bytes()));
        let interface = format!("jwbH{}", &hash[..8]);
        if Path::new("/sys/class/net").join(&interface).exists() {
            command("ip", &["link", "del", &interface], None).await?;
        }
        Ok(())
    }
}
