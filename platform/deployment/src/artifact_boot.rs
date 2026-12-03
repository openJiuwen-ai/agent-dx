//! At most two whole-bundle boot attempts, always rendered from a clean base.
use super::{upgrade_adxlet, upgrade_relay, ManagedService, SignalTarget};
use crate::{
    artifacts::{normalize_sha256, ArtifactError, ArtifactSource, Store},
    config::{merge_value, Deployment, Process, Role},
    Result,
};
use adx_protocol::relay as pb;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};
use tokio::task::JoinHandle;

#[derive(Clone, Debug, Serialize)]
pub(super) struct BootError {
    component: String,
    code: String,
    message: String,
}
impl BootError {
    fn new(component: &str, code: &str, message: &str) -> Self {
        Self {
            component: component.into(),
            code: code.into(),
            message: message.into(),
        }
    }
    fn artifact(role: Role, e: &(dyn std::error::Error + 'static)) -> Self {
        match e.downcast_ref::<ArtifactError>() {
            Some(e) => Self::new(role.name(), e.code, e.message),
            None => Self::new(role.name(), "ArtifactIo", "artifact acquisition failed"),
        }
    }
}
#[derive(Clone, Deserialize)]
struct Entry {
    url: String,
    sha256: String,
    #[serde(default)]
    env: BTreeMap<String, String>,
    // Value preserves explicit null so relay.config is rejected even when null.
    #[serde(flatten)]
    extra: BTreeMap<String, Value>,
}
#[derive(Clone, Default)]
struct Group(BTreeMap<Role, Entry>);
impl Group {
    fn parse(value: &Value) -> std::result::Result<Self, BootError> {
        let object = value.as_object().ok_or_else(|| {
            BootError::new(
                "bundle",
                "InvalidManifest",
                "artifact group must be an object",
            )
        })?;
        let mut entries = BTreeMap::new();
        for role in [Role::Adxlet, Role::Relay] {
            let Some(value) = object.get(role.name()) else {
                continue;
            };
            let mut entry: Entry = serde_json::from_value(value.clone()).map_err(|_| {
                BootError::new(
                    role.name(),
                    "InvalidManifest",
                    "artifact entry requires string url/sha256 and string-valued env",
                )
            })?;
            entry.sha256 = normalize_sha256(&entry.sha256)
                .map_err(|e| BootError::artifact(role, e.as_ref()))?;
            if role == Role::Relay && entry.extra.contains_key("config") {
                return Err(BootError::new(
                    "relay",
                    "UnsupportedConfig",
                    "relay.config is unsupported; use env",
                ));
            }
            if entry.extra.get("config").is_some_and(|v| !v.is_object()) {
                return Err(BootError::new(
                    role.name(),
                    "InvalidConfig",
                    "artifact config override must be an object",
                ));
            }
            // Validate source syntax independently for both groups without exposing values.
            ArtifactSource::select(&None, &Some(entry.url.clone()))
                .map_err(|e| BootError::artifact(role, e.as_ref()))?;
            entries.insert(role, entry);
        }
        Ok(Self(entries))
    }
    fn prepare(
        &self,
        base: &Deployment,
        store: &Store,
    ) -> std::result::Result<Vec<Process>, BootError> {
        let mut deployment = base.clone();
        let mut binaries = BTreeMap::new();
        for service in &mut deployment.services {
            if let Some(entry) = self.0.get(&service.role) {
                if let Some(patch) = entry.extra.get("config") {
                    merge_value(&mut service.config, patch.clone());
                }
                service.env.extend(entry.env.clone());
                let binary = store
                    .fetch(
                        service.role,
                        &ArtifactSource::Http(entry.url.clone()),
                        &entry.sha256,
                    )
                    .map_err(|e| BootError::artifact(service.role, e.as_ref()))?;
                binaries.insert(service.role, binary);
            }
        }
        let directory = base
            .state_dir
            .join(format!("config-{}", uuid::Uuid::new_v4()));
        let mut processes = deployment.render(&directory).map_err(|_| {
            BootError::new(
                "bundle",
                "InvalidConfig",
                "bundle configuration validation or render failed",
            )
        })?;
        for process in &mut processes {
            if let Some(binary) = binaries.get(&process.role) {
                process.binary = binary.clone();
            }
            let metadata = fs::metadata(&process.binary).map_err(|_| {
                BootError::new(
                    process.role.name(),
                    "ExecutableUnavailable",
                    "bundle executable unavailable",
                )
            })?;
            use std::os::unix::fs::PermissionsExt;
            if !metadata.is_file() || metadata.permissions().mode() & 0o111 == 0 {
                return Err(BootError::new(
                    process.role.name(),
                    "ExecutableUnavailable",
                    "bundle executable is not executable",
                ));
            }
        }
        Ok(processes)
    }
}

struct Manifest {
    components: std::result::Result<Group, BootError>,
    ready: Option<std::result::Result<Group, BootError>>,
}
impl Manifest {
    fn load(path: &Path) -> Self {
        let parsed = fs::read(path)
            .ok()
            .and_then(|bytes| serde_saphyr::from_slice::<Value>(&bytes).ok());
        match parsed.and_then(|v| v.as_object().cloned()) {
            Some(root) => Self {
                components: root
                    .get("components")
                    .map(Group::parse)
                    .unwrap_or_else(|| Ok(Group::default())),
                ready: root.get("ready").map(Group::parse),
            },
            None => Self {
                components: Err(BootError::new(
                    "bundle",
                    "InvalidManifest",
                    "artifact manifest unreadable or invalid YAML",
                )),
                ready: None,
            },
        }
    }
    fn roots(&self) -> Option<BTreeSet<String>> {
        let mut roots = BTreeSet::new();
        for group in std::iter::once(&self.components).chain(self.ready.iter()) {
            roots.extend(
                group
                    .as_ref()
                    .ok()?
                    .0
                    .values()
                    .map(|entry| entry.sha256.clone()),
            );
        }
        Some(roots)
    }
}
enum Stage {
    Prepare(JoinHandle<std::result::Result<Vec<Process>, BootError>>),
    Ready {
        deadline: Instant,
        probe: Option<JoinHandle<Observation>>,
    },
    Reap {
        deadline: Instant,
        killed: bool,
    },
}
#[derive(Default)]
struct Observation {
    ready: bool,
    session: Option<String>,
    proxy: Option<String>,
}
pub(super) struct Boot {
    base: Deployment,
    store: Store,
    manifest: Option<Manifest>,
    stage: Option<Stage>,
    pub state: &'static str,
    pub fallback_active: bool,
    pub target_error: Option<BootError>,
    fallback_attempt: bool,
    pub gc_pending: bool,
    seen_sessions: BTreeSet<String>,
    seen_proxies: BTreeSet<String>,
    attempt_sessions: BTreeSet<String>,
    attempt_proxies: BTreeSet<String>,
    ready_timeout: Duration,
}
impl Boot {
    pub(super) fn new(base: &Deployment, store: Store) -> Self {
        let manifest = base.artifacts_file.as_deref().map(Manifest::load);
        let mut boot = Self {
            base: base.clone(),
            store,
            state: if manifest.is_some() {
                "starting"
            } else {
                "ready"
            },
            manifest,
            stage: None,
            fallback_active: false,
            fallback_attempt: false,
            target_error: None,
            gc_pending: false,
            seen_sessions: BTreeSet::new(),
            seen_proxies: BTreeSet::new(),
            attempt_sessions: BTreeSet::new(),
            attempt_proxies: BTreeSet::new(),
            ready_timeout: Duration::from_secs(60),
        };
        if let Some(manifest) = &boot.manifest {
            boot.prepare(manifest.components.clone());
        }
        boot
    }
    fn prepare(&mut self, group: std::result::Result<Group, BootError>) {
        let base = self.base.clone();
        let store = self.store.clone();
        let writer = store.writer();
        self.stage = Some(Stage::Prepare(tokio::task::spawn_blocking(move || {
            let _writer = writer;
            group?.prepare(&base, &store)
        })));
    }
    pub(super) fn busy(&self) -> bool {
        self.stage.is_some()
    }
    pub(super) fn external(&self) -> bool {
        self.manifest.is_some()
    }
    pub(super) fn roots(&self) -> Option<BTreeSet<String>> {
        let roots = self
            .manifest
            .as_ref()
            .map_or_else(|| Some(BTreeSet::new()), Manifest::roots)?;
        if let Some(path) = &self.base.artifacts_file {
            if Manifest::load(path).roots()? != roots {
                return None;
            }
        }
        Some(roots)
    }
    pub(super) fn status(&self, children: &[ManagedService]) -> Value {
        let mut components = json!({});
        let mut identities_pending = false;
        for role in [Role::Adxlet, Role::Relay] {
            let target = self
                .manifest
                .as_ref()
                .and_then(|m| m.components.as_ref().ok())
                .and_then(|g| g.0.get(&role))
                .map(|e| &e.sha256);
            let child = children.iter().find(|s| s.config.role == role);
            let actual = child.and_then(ManagedService::actual_sha);
            identities_pending |= child.is_some() && actual.is_none();
            components[role.name()] = json!({"actual_sha256":actual, "target_sha256":target});
        }
        // Restarts invalidate the PID/generation hash even after boot selection succeeds.
        // Derive readiness from the same identity samples serialized above.
        let state = if self.state == "ready" && identities_pending {
            "starting"
        } else {
            self.state
        };
        json!({"external_declared":self.external(), "state":state, "fallback_active":self.fallback_active, "target_error":self.target_error,"components":components})
    }
    fn fail(&mut self, failure: BootError, children: &mut [ManagedService]) {
        self.seen_sessions.append(&mut self.attempt_sessions);
        self.seen_proxies.append(&mut self.attempt_proxies);
        if !self.fallback_attempt {
            self.target_error = Some(failure);
        }
        for child in children.iter_mut().filter(|s| bundle(s.config.role)) {
            child.restart_suppressed = true;
            child.signal_target = SignalTarget::ProcessGroup;
            if child.signal_owned_group(libc::SIGTERM).is_err() {
                self.state = "failed";
                self.stage = None;
                return;
            }
        }
        self.stage = Some(Stage::Reap {
            deadline: Instant::now() + Duration::from_secs(self.base.stop_timeout_seconds),
            killed: false,
        });
    }
    pub(super) async fn tick(
        &mut self,
        children: &mut Vec<ManagedService>,
        logs: &Path,
    ) -> Result<()> {
        let Some(stage) = self.stage.take() else {
            return Ok(());
        };
        match stage {
            Stage::Prepare(job) if job.is_finished() => {
                let prepared = job.await.unwrap_or_else(|_| {
                    Err(BootError::new(
                        "bundle",
                        "PrepareFailed",
                        "bundle preparation worker failed",
                    ))
                });
                match prepared {
                    Err(e) => self.fail(e, children),
                    Ok(processes) => {
                        for config in processes {
                            let role = config.role;
                            if let Some(service) =
                                children.iter_mut().find(|s| s.config.id == config.id)
                            {
                                if bundle(role) {
                                    service.config = config;
                                }
                            } else {
                                children.push(ManagedService::new(config, bundle(role)));
                            }
                        }
                        // Process ordering from render puts Relay before adxlet.
                        for service in children.iter_mut() {
                            if service.child.is_none()
                                && service.start(logs, &self.base.logging).is_err()
                            {
                                self.fail(
                                    BootError::new(
                                        service.config.role.name(),
                                        "SpawnFailed",
                                        "bundle process spawn failed",
                                    ),
                                    children,
                                );
                                return Ok(());
                            }
                        }
                        self.stage = Some(Stage::Ready {
                            deadline: Instant::now() + self.ready_timeout,
                            probe: None,
                        });
                    }
                }
            }
            Stage::Ready {
                deadline,
                mut probe,
            } => {
                let crashed = children
                    .iter_mut()
                    .filter(|s| bundle(s.config.role))
                    .find_map(|s| s.exit_pending().unwrap_or(true).then_some(s.config.role));
                if let Some(role) = crashed {
                    if let Some(job) = probe {
                        job.abort();
                    }
                    self.fail(
                        BootError::new(
                            role.name(),
                            "ProcessExited",
                            "bundle process exited before readiness",
                        ),
                        children,
                    );
                    return Ok(());
                }
                let observation = if probe.as_ref().is_some_and(JoinHandle::is_finished) {
                    match probe.take() {
                        Some(job) => job.await.unwrap_or_default(),
                        None => Observation::default(),
                    }
                } else {
                    Observation::default()
                };
                self.attempt_sessions.extend(observation.session);
                self.attempt_proxies.extend(observation.proxy);
                let ready = observation.ready
                    && children
                        .iter()
                        .filter(|s| bundle(s.config.role))
                        .all(|s| s.actual_sha().is_some());
                if ready {
                    self.state = "ready";
                    self.fallback_active = self.fallback_attempt;
                    self.gc_pending = true;
                    for service in children.iter_mut().filter(|s| bundle(s.config.role)) {
                        service.restart_suppressed = false;
                    }
                } else if Instant::now() >= deadline {
                    if let Some(job) = probe {
                        job.abort();
                    }
                    self.fail(
                        BootError::new(
                            "bundle",
                            "ReadinessTimeout",
                            "bundle readiness deadline exceeded",
                        ),
                        children,
                    );
                } else {
                    if probe.is_none() {
                        probe = self.probe(children);
                    }
                    self.stage = Some(Stage::Ready { deadline, probe });
                }
            }
            Stage::Reap {
                deadline,
                mut killed,
            } => {
                let mut remaining = false;
                for service in children.iter_mut().filter(|s| bundle(s.config.role)) {
                    if service.child.is_some() {
                        match service.exit_pending() {
                            Ok(false) => {
                                remaining = true;
                                continue;
                            }
                            Err(_) => {
                                self.state = "failed";
                                return Ok(());
                            }
                            Ok(true) => {}
                        }
                        if service.signal_owned_group(libc::SIGKILL).is_err() {
                            self.state = "failed";
                            return Ok(());
                        }
                        match service
                            .child
                            .as_mut()
                            .ok_or("bundle child missing")?
                            .try_wait()
                        {
                            Ok(Some(_)) => {
                                service.child = None;
                                service.finish_logs().await?;
                            }
                            Ok(None) => remaining = true,
                            Err(_) => {
                                self.state = "failed";
                                return Ok(());
                            }
                        }
                    }
                }
                if !remaining {
                    if !self.fallback_attempt {
                        self.fallback_attempt = true;
                        if let Some(group) = self.manifest.as_ref().and_then(|m| m.ready.clone()) {
                            self.prepare(group);
                        } else {
                            self.state = "failed";
                        }
                    } else {
                        self.state = "failed";
                    }
                } else if Instant::now() >= deadline {
                    if killed {
                        self.state = "failed";
                        return Ok(());
                    }
                    for service in children.iter_mut().filter(|s| bundle(s.config.role)) {
                        if service.signal_owned_group(libc::SIGKILL).is_err() {
                            self.state = "failed";
                            return Ok(());
                        }
                    }
                    killed = true;
                    self.stage = Some(Stage::Reap {
                        deadline: Instant::now() + Duration::from_secs(10),
                        killed,
                    });
                } else {
                    self.stage = Some(Stage::Reap { deadline, killed });
                }
            }
            pending => self.stage = Some(pending),
        }
        Ok(())
    }
    fn probe(&self, children: &[ManagedService]) -> Option<JoinHandle<Observation>> {
        let Some(node) = children.iter().find(|s| s.config.role == Role::Adxlet) else {
            return Some(tokio::spawn(async {
                Observation {
                    ready: true,
                    ..Default::default()
                }
            }));
        };
        let socket = node.config.admin_socket.clone()?;
        let pid = node.child.as_ref()?.id();
        let node_id = self
            .base
            .services
            .iter()
            .find(|s| s.role == Role::Adxlet)?
            .config
            .get("node_id")?
            .as_str()?
            .to_owned();
        let pod = std::env::var("ADX_POD_UID").unwrap_or_default();
        let relay = children
            .iter()
            .find(|s| s.config.role == Role::Relay)
            .and_then(|s| {
                Some((
                    PathBuf::from(s.config.env.get("ADX_DATA_PLANE_RELAY_ACTIVITY_UDS_DIR")?)
                        .join("route.sock"),
                    s.child.as_ref()?.id(),
                ))
            });
        let sessions = self.seen_sessions.clone();
        let proxies = self.seen_proxies.clone();
        Some(tokio::spawn(async move {
            let inspected = tokio::time::timeout(Duration::from_millis(750), async {
                Ok::<_, Box<dyn std::error::Error + Send + Sync>>(
                    upgrade_adxlet::client_for_pid(socket, Some(pid))
                        .await?
                        .inspect(pb::InspectRequest {})
                        .await?
                        .into_inner(),
                )
            })
            .await;
            let Some(node) = inspected.ok().and_then(std::result::Result::ok) else {
                return Observation::default();
            };
            let mut observation = Observation {
                ready: false,
                session: Some(node.session_id.clone()),
                proxy: None,
            };
            if !cold_ready(&node, &node_id, &pod) || sessions.contains(&node.session_id) {
                return observation;
            }
            if let Some((socket, pid)) = relay {
                let observed = tokio::time::timeout(
                    Duration::from_millis(750),
                    upgrade_relay::binding_for_pid(socket, pid),
                )
                .await;
                let Some(binding) = observed.ok().and_then(std::result::Result::ok) else {
                    return observation;
                };
                observation.proxy = Some(binding.proxy_session_id.clone());
                // UdsRoutes uses its own random controller_session_id (distinct from
                // adxlet's Coordinator session_id); cold_ready() already verified
                // relay_takeover_complete against this Relay's owner/epoch.
                if !binding.ready
                    || binding.proxy_session_id.is_empty()
                    || proxies.contains(&binding.proxy_session_id)
                    || binding.controller_session_id.is_empty()
                {
                    return observation;
                }
            }
            observation.ready = true;
            observation
        }))
    }
}
fn bundle(role: Role) -> bool {
    matches!(role, Role::Adxlet | Role::Relay)
}
fn cold_ready(node: &pb::InspectResponse, node_id: &str, pod: &str) -> bool {
    !node.session_id.is_empty()
        && node.node_id == node_id
        && node.observed_pod_uid == pod
        && node.authority_initialized
        && !node.authority_reconciling
        && node.lifecycle_ready
        && node.recovery_complete
        && node.relay_takeover_complete
        && !node.exiting
        && node.last_recovery_error.is_empty()
}

#[cfg(test)]
#[path = "artifact_boot_tests.rs"]
mod tests;
