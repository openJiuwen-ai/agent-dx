//! One durable rolling-upgrade owner, fenced by the normal Coordinator header CAS.
use super::*;

// Every upgrade write advances the same Redis version, including scoped
// acknowledgements and node retirement. Keep only the facts used by admission.
pub(super) struct UpgradeCache {
    version: Option<String>,
    transport: u64,
    pub(super) index: tokio::sync::OnceCell<Option<Arc<UpgradeIndex>>>,
}

pub(super) struct UpgradeIndex {
    ids: Arc<BTreeSet<String>>,
    deferred: BTreeSet<(String, String, u64)>,
    task: Option<UpgradeTask>,
}

impl UpgradeIndex {
    fn new(task: Option<&UpgradeTask>) -> Self {
        let mut ids = BTreeSet::new();
        let mut deferred = BTreeSet::new();
        let task = task.filter(|task| task.active()).map(|active| {
            for op in active.operations.values() {
                if !op.settled() {
                    ids.insert(op.environment_id.clone());
                } else if op.phase == "Deferred" {
                    deferred.insert((
                        op.environment_id.clone(),
                        op.source_node_id.clone(),
                        op.source_generation,
                    ));
                }
            }
            UpgradeTask {
                task_id: active.task_id.clone(),
                epoch: active.epoch,
                phase: active.phase.clone(),
                nodes: active.nodes.clone(),
                ..Default::default()
            }
        });
        Self {
            ids: Arc::new(ids),
            deferred,
            task,
        }
    }

    pub(super) fn blocks_resume(&self, stored: &StoredEnvironment) -> bool {
        self.ids.contains(&stored.spec.id)
            || self
                .task
                .as_ref()
                .is_some_and(|task| task.blocks_resume(stored))
    }

    pub(super) fn allows_deferred_route(&self, stored: &StoredEnvironment) -> bool {
        !self.ids.contains(&stored.spec.id)
            && self
                .task
                .as_ref()
                .and_then(|task| task.nodes.get(&stored.assignment.node_id))
                .is_some_and(|node| node.phase == "evacuating")
            && self.deferred.contains(&(
                stored.spec.id.clone(),
                stored.assignment.node_id.clone(),
                stored.assignment.generation,
            ))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct UpgradeNode {
    pub node_id: String,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub v1: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub migration_target: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retirement_operation_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retirement_authorized_session_id: Option<String>,
    pub pod_uid: String,
    pub original_pod_uid: String,
    pub original_session_id: String,
    pub node_session_id: String,
    pub original_paused: bool,
    pub phase: String,
    pub control_revision: u64,
    pub permit_id: Option<String>,
    pub delete_resource_version: Option<String>,
}

impl UpgradeNode {
    fn fences_resume(&self) -> bool {
        matches!(
            self.phase.as_str(),
            "evacuating" | "quiescing" | "verifying" | "retiring" | "retirement_ready" | "retired"
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpgradeOperation {
    pub environment_id: String,
    pub source_node_id: String,
    pub target_node_id: String,
    #[serde(default)]
    pub automatic_target: bool,
    pub source_generation: u64,
    pub source_revision: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_stopped_revision: Option<u64>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub retry_target_admission: bool,
    pub source_session_id: String,
    pub target_session_id: String,
    pub was_running: bool,
    pub phase: String,
}
impl UpgradeOperation {
    pub(crate) fn settled(&self) -> bool {
        matches!(self.phase.as_str(), "Completed" | "Cancelled" | "Deferred")
    }

    pub(crate) fn owns_transfer(&self, stored: &StoredEnvironment) -> bool {
        !stored.invalidated
            && stored.assignment.node_id == self.target_node_id
            && stored.assignment.generation > self.source_generation
            && stored.recovery.as_ref().is_some_and(|recovery| {
                recovery.source.node_id == self.source_node_id
                    && recovery.source.generation == self.source_generation
            })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScopedRetirement {
    pub operation_id: String,
    pub pod_uid: String,
    pub node_session_id: String,
    pub target_node_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(try_from = "UpgradeTaskWire")]
pub struct UpgradeTask {
    /// Immutable optional stream-disconnection grace, at most 3600 seconds.
    #[serde(default)]
    pub disconnect_streams_after_seconds: Option<u64>,
    pub protocol_version: u32,
    pub task_id: String,
    pub epoch: u64,
    pub namespace: String,
    pub daemonset_uid: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub source_daemonset_uid: String,
    pub target_image: String,
    pub revision: u64,
    pub phase: String,
    /// Only explicitly enrolled nodes may acquire registration isolation.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub scoped_registration: bool,
    pub nodes: BTreeMap<String, UpgradeNode>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub retired_nodes: BTreeMap<String, ScopedRetirement>,
    pub operations: BTreeMap<String, UpgradeOperation>,
}

// Only fully settled legacy terminal records may be replaced by a new task.
// Their probe history is read as evidence, never carried into the v3 workflow.
#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct UpgradeTaskWire {
    disconnect_streams_after_seconds: Option<u64>,
    protocol_version: u32,
    task_id: String,
    epoch: u64,
    namespace: String,
    daemonset_uid: String,
    source_daemonset_uid: String,
    target_image: String,
    revision: u64,
    phase: String,
    scoped_registration: bool,
    nodes: BTreeMap<String, UpgradeNode>,
    retired_nodes: BTreeMap<String, ScopedRetirement>,
    operations: BTreeMap<String, UpgradeOperation>,
    canaries: Option<BTreeMap<String, String>>,
    revoked_canaries: Option<BTreeSet<String>>,
    cleaned_canaries: Option<BTreeSet<String>>,
}

impl TryFrom<UpgradeTaskWire> for UpgradeTask {
    type Error = String;
    fn try_from(value: UpgradeTaskWire) -> std::result::Result<Self, Self::Error> {
        let legacy = (
            &value.canaries,
            &value.revoked_canaries,
            &value.cleaned_canaries,
        );
        match (value.protocol_version, legacy) {
            (3, (None, None, None)) => (),
            (2, (Some(canaries), Some(revoked), Some(cleaned)))
                if matches!(value.phase.as_str(), "Completed" | "Aborted")
                    && value.operations.values().all(UpgradeOperation::settled)
                    && canaries
                        .keys()
                        .all(|id| revoked.contains(id) && cleaned.contains(id)) => {}
            _ => {
                return Err(
                    "finish legacy upgrade tasks with their original version before starting v3"
                        .into(),
                )
            }
        }
        Ok(Self {
            disconnect_streams_after_seconds: value.disconnect_streams_after_seconds,
            protocol_version: value.protocol_version,
            task_id: value.task_id,
            epoch: value.epoch,
            namespace: value.namespace,
            daemonset_uid: value.daemonset_uid,
            source_daemonset_uid: value.source_daemonset_uid,
            target_image: value.target_image,
            revision: value.revision,
            phase: value.phase,
            scoped_registration: value.scoped_registration,
            nodes: value.nodes,
            retired_nodes: value.retired_nodes,
            operations: value.operations,
        })
    }
}

impl UpgradeTask {
    pub(crate) fn require_protocol(&self) -> Result<()> {
        if self.protocol_version != 3 {
            return Err(Error::Invalid("upgrade task protocol version 3 required; finish legacy tasks with their original version".into()));
        }
        Ok(())
    }
    pub(crate) fn isolates_registration(&self, id: &str) -> bool {
        self.active() && (!self.scoped_registration || self.nodes.contains_key(id))
    }
    pub(crate) fn may_retire_scoped_member(&self, id: &str, session: &str) -> bool {
        self.phase == "Active"
            && self.scoped_registration
            && self.nodes.get(id).is_some_and(|n| {
                !n.v1
                    && n.node_session_id == session
                    && matches!(
                        n.phase.as_str(),
                        "pending" | "quiescing" | "verifying" | "verified"
                    )
            })
    }
    pub(crate) fn retains_offline_worker(&self, node: &StoredNode) -> bool {
        let id = &node.node.id;
        self.isolates_registration(id)
            && !self.nodes.get(id).is_some_and(|binding| {
                binding.phase == "retired"
                    || (self.may_retire_scoped_member(id, &binding.node_session_id)
                        && node.session.as_ref().is_some_and(|session| {
                            // Registration isolates a successor before the executor can rebind it.
                            session.id == binding.node_session_id || self.owns_upgrade_pause(node)
                        }))
            })
    }
    pub(crate) fn owns_upgrade_pause(&self, node: &StoredNode) -> bool {
        node.scheduling_paused
            && node
                .upgrade_pause
                .as_ref()
                .is_some_and(|owner| owner.task_id == self.task_id && owner.epoch == self.epoch)
    }
    pub fn active(&self) -> bool {
        !matches!(self.phase.as_str(), "Completed" | "Aborted")
    }
    pub(crate) fn migration_operation(
        &self,
        source: &Assignment,
        target: &Assignment,
    ) -> Option<&UpgradeOperation> {
        (self.phase == "Active").then_some(())?;
        self.operations.values().find(|operation| {
            operation.environment_id == source.environment_id
                && operation.source_node_id == source.node_id
                && operation.source_generation == source.generation
                && operation.target_node_id == target.node_id
                && matches!(operation.phase.as_str(), "Prepared" | "Assigned")
                && self.nodes.get(&source.node_id).is_some_and(|node| {
                    matches!(node.phase.as_str(), "evacuating" | "draining")
                        && node.node_session_id == operation.source_session_id
                        && (node.phase != "draining"
                            || self.drain_target_eligible(
                                &operation.target_node_id,
                                &operation.target_session_id,
                            ))
                })
        })
    }
    pub(crate) fn drain_target_eligible(&self, node_id: &str, session_id: &str) -> bool {
        self.nodes.get(node_id).is_some_and(|entry| {
            entry.node_session_id == session_id
                && if self.source_daemonset_uid.is_empty() {
                    entry.phase == "pending"
                } else {
                    entry.v1
                        && entry.migration_target
                        && !entry.original_paused
                        && entry.phase == "draining"
                }
        })
    }
    /// A source-session transition on the same original Pod is durably
    /// authorized by the Coordinator before re-opening its owned controllers.
    pub(crate) fn has_rebound_source(&self, id: &str) -> bool {
        self.nodes.get(id).is_some_and(|node| {
            node.pod_uid == node.original_pod_uid
                && node.node_session_id != node.original_session_id
                && matches!(node.phase.as_str(), "draining" | "evacuating")
        })
    }
    /// An upgrade-owned pause can still drive accepted resumes on the same session.
    pub(crate) fn allows_drain_resume(&self, node: &StoredNode) -> bool {
        matches!(self.phase.as_str(), "Active" | "Aborting")
            && node.upgrade_pause.as_ref().is_some_and(|owner| {
                owner.task_id == self.task_id && owner.epoch == self.epoch && !owner.original_paused
            })
            && self.nodes.get(&node.node.id).is_some_and(|entry| {
                entry.phase == "draining"
                    && node
                        .session
                        .as_ref()
                        .is_some_and(|session| session.id == entry.node_session_id)
            })
    }

    fn has_unsettled_migration(&self, id: &str) -> bool {
        self.operations
            .values()
            .any(|op| op.environment_id == id && !op.settled())
    }

    pub(crate) fn blocks_resume(&self, stored: &StoredEnvironment) -> bool {
        self.active()
            && (self.has_unsettled_migration(&stored.spec.id)
                || self
                    .nodes
                    .get(&stored.assignment.node_id)
                    .is_some_and(|node| {
                        node.fences_resume()
                        // Freeze new demand while the existing intents settle before evacuation.
                        || (node.phase == "draining"
                            && self.phase == "Aborting"
                            && stored.resume.is_none())
                    }))
    }
    pub fn validate(&self) -> Result<()> {
        if self
            .disconnect_streams_after_seconds
            .is_some_and(|seconds| seconds > 3600)
        {
            return Err(Error::Invalid(
                "disconnect grace must be at most 3600 seconds".into(),
            ));
        }
        if self.task_id.trim().is_empty()
            || self.task_id.len() > 128
            || self.epoch == 0
            || self.namespace.is_empty()
            || self.daemonset_uid.is_empty()
            || (!self.source_daemonset_uid.is_empty()
                && (!self.scoped_registration || self.source_daemonset_uid == self.daemonset_uid))
            || !self
                .target_image
                .rsplit_once("@sha256:")
                .is_some_and(|(name, digest)| {
                    !name.is_empty()
                        && digest.len() == 64
                        && digest.bytes().all(|b| b.is_ascii_hexdigit())
                })
            || self.nodes.is_empty()
            || self.nodes.iter().any(|(id, node)| {
                id != &node.node_id
                    || node.pod_uid.is_empty()
                    || node.node_session_id.is_empty()
                    || (node.v1 && self.source_daemonset_uid.is_empty())
                    || (node.migration_target && (!node.v1 || node.original_paused))
            })
        {
            return Err(Error::Invalid(
                "upgrade identity, immutable image and node sessions required".into(),
            ));
        }
        Ok(())
    }
    pub fn fence(&self, task_id: &str, epoch: u64) -> Result<()> {
        self.require_protocol()?;
        if self.task_id != task_id || self.epoch != epoch || !self.active() {
            return Err(Error::Conflict);
        }
        Ok(())
    }
}
impl Session {
    pub(crate) async fn confirmed_deletion(
        &self,
        id: &str,
        minimum_generation: u64,
    ) -> Result<bool> {
        let [raw] = self.store.fields([HEADER.into()]).await?;
        self.header(&raw)?;
        Ok(self
            .store
            .deleted_receipt(id)
            .await?
            .is_some_and(|receipt| {
                receipt.environment_id == id && receipt.generation >= minimum_generation
            }))
    }

    pub(crate) async fn recovery_upgrade_owners(
        &self,
        pending: bool,
    ) -> Result<Option<Arc<BTreeSet<String>>>> {
        // Keep the epoch check even on an empty round. A candidate arriving
        // after an empty check waits until the next round.
        let [header, version] = self
            .store
            .fields([HEADER.into(), UPGRADE_VERSION.into()])
            .await?;
        self.header(&header)?;
        if !pending {
            return Ok(None);
        }
        Ok(self
            .indexed_upgrade(&version)
            .await?
            .map(|index| index.ids.clone()))
    }

    pub(crate) async fn allows_drain_resume(&self, node: &StoredNode) -> Result<bool> {
        let [header, version] = self
            .store
            .fields([HEADER.into(), UPGRADE_VERSION.into()])
            .await?;
        self.header(&header)?;
        Ok(self.indexed_upgrade(&version).await?.is_some_and(|index| {
            index
                .task
                .as_ref()
                .is_some_and(|task| task.allows_drain_resume(node))
        }))
    }

    // The caller observed this version alongside the Environment. A miss
    // racing a new task must restart that read. No cache lock spans Redis.
    pub(super) async fn indexed_upgrade(
        &self,
        version: &Option<String>,
    ) -> Result<Option<Arc<UpgradeIndex>>> {
        let transport = self.transport_generation();
        let mut current = self.upgrade_index.lock().await;
        let cache = match current.as_ref() {
            Some(cached) if cached.transport == transport && &cached.version == version => {
                let cached = cached.clone();
                drop(current);
                cached
            }
            _ => {
                let next = Arc::new(UpgradeCache {
                    version: version.clone(),
                    transport,
                    index: Default::default(),
                });
                let previous = current.replace(next.clone());
                drop(current);
                drop(previous);
                next
            }
        };
        // Concurrent callers share one cold read, including after cancellation.
        cache
            .index
            .get_or_try_init(|| async {
                let [header, observed, value] = self
                    .store
                    .fields([HEADER.into(), UPGRADE_VERSION.into(), UPGRADE.into()])
                    .await?;
                self.header(&header)?;
                if &observed != version {
                    return Ok(None);
                }
                let task = value.as_deref().map(decode::<UpgradeTask>).transpose()?;
                Ok(Some(Arc::new(UpgradeIndex::new(task.as_ref()))))
            })
            .await
            .cloned()
    }

    pub async fn upgrade_task(&self) -> Result<Option<UpgradeTask>> {
        let [raw, value] = self.store.fields([HEADER.into(), UPGRADE.into()]).await?;
        self.header(&raw)?;
        value.as_deref().map(decode::<UpgradeTask>).transpose()
    }
    /// Commit the scoped acknowledgement together with its durable pause update.
    pub(crate) async fn confirm_scoped_node(
        &self,
        task: &UpgradeTask,
        id: &str,
        retirement_operation: Option<&str>,
    ) -> Result<(UpgradeTask, StoredNode)> {
        let binding = task.nodes.get(id).ok_or(Error::Conflict)?;
        let retiring = retirement_operation.is_some();
        let expected = if retiring {
            "retirement_ready"
        } else {
            "verifying"
        };
        if !task.scoped_registration
            || task.phase != "Active"
            || binding.phase != expected
            || binding.v1 != retiring
        {
            return Err(Error::Conflict);
        }
        let mut confirmed = task.clone();
        let entry = confirmed.nodes.get_mut(id).ok_or(Error::Conflict)?;
        entry.phase = if retiring { "retired" } else { "verified" }.into();
        entry.retirement_operation_id = retirement_operation.map(str::to_owned);
        confirmed.revision = task.revision.checked_add(1).ok_or(Error::Conflict)?;
        let next_task = encode(&confirmed)?;
        let field = format!("node:{id}");
        let token = format!("node-session:{id}");
        let ownership = format!("node-ownership:{id}");
        for _ in 0..ATTEMPTS {
            let [header_value, task_value, node_value, session] = self
                .store
                .fields([HEADER.into(), UPGRADE.into(), field.clone(), token.clone()])
                .await?;
            let mut header = self.header(&header_value)?;
            let journal = task_value.as_deref().ok_or(Error::Conflict)?;
            let raw_node = node_value.as_deref().ok_or(Error::Conflict)?;
            let stored: StoredNode = decode(raw_node)?;
            let current_session = stored.session.as_ref().ok_or(Error::Conflict)?.id.as_str();
            let expected_token = if retiring {
                None
            } else {
                Some(binding.node_session_id.as_str())
            };
            if decode::<UpgradeTask>(journal)? != *task
                || (!retiring && current_session != binding.node_session_id)
                || session.as_deref() != expected_token
                || !task.owns_upgrade_pause(&stored)
            {
                return Err(Error::Conflict);
            }
            let mut node = if retiring {
                stored.clone()
            } else {
                self.get_node(id).await?
            };
            if node
                .session
                .as_ref()
                .is_none_or(|s| s.id != current_session || s.routable == retiring)
            {
                return Err(Error::Conflict);
            }
            let mut ownership_version = String::new();
            if retiring {
                let values = self.store.raw().await?;
                if values.get(HEADER) != header_value.as_ref()
                    || values.get(&field) != node_value.as_ref()
                {
                    continue;
                }
                node.retirement
                    .as_mut()
                    .ok_or(Error::Conflict)?
                    .unregistered = true;
                for (field, value) in &values {
                    if field.starts_with("environment:") {
                        let env: StoredEnvironment = decode(value)?;
                        if env.assignment.node_id == id
                            && env.result.as_ref().is_none_or(|record| {
                                record.state != EnvironmentState::Deleted || record.resources_held
                            })
                        {
                            return Err(Error::Conflict);
                        }
                    }
                }
                ownership_version = values.get(&ownership).cloned().unwrap_or_default();
            }
            // Retiring clears only task ownership and never reopens placement.
            node.scheduling_paused =
                retiring || original_pause(&stored, &task.task_id, task.epoch)?;
            node.upgrade_pause = None;
            // Releasing a task pause does not prove that the worker accepts allocations.
            node.node.available = false;
            header.advance()?;
            let mut cmd = redis::cmd("EVAL");
            cmd.arg(
                r#"
                if redis.call('HGET',KEYS[1],'header') ~= ARGV[1]
                    or redis.call('HGET',KEYS[1],'node-upgrade') ~= ARGV[2]
                    or redis.call('HGET',KEYS[1],ARGV[3]) ~= ARGV[4]
                    or (redis.call('HGET',KEYS[1],ARGV[5]) or '') ~= ARGV[6]
                    or (ARGV[10] ~= '' and (redis.call('HGET',KEYS[1],ARGV[10]) or '') ~= ARGV[11])
                    then return 0 end
                redis.call('HSET',KEYS[1],'header',ARGV[7],'node-upgrade',ARGV[8],ARGV[3],ARGV[9]);
                redis.call('HINCRBY',KEYS[1],'node-upgrade-version',1)
                for i=12,#ARGV,2 do redis.call('HSET',KEYS[1],ARGV[i],ARGV[i+1]) end
                return 1
            "#,
            )
            .arg(1)
            .arg(&self.store.key)
            .arg(header_value.as_deref().ok_or(Error::Conflict)?)
            .arg(journal)
            .arg(&field)
            .arg(raw_node)
            .arg(&token)
            .arg(expected_token.unwrap_or(""))
            .arg(encode(&header)?)
            .arg(&next_task)
            .arg(encode(&node)?)
            .arg(if retiring { ownership.as_str() } else { "" })
            .arg(&ownership_version);
            if retiring {
                // A process can restart while the executor removes the worker.
                // Keep the receipt bound to the prior session and fence both.
                for session in [
                    binding.retirement_authorized_session_id.as_deref(),
                    Some(binding.node_session_id.as_str()),
                    Some(current_session),
                ]
                .into_iter()
                .flatten()
                {
                    cmd.arg(node_retirement::departure_field(id, session))
                        .arg(encode(&(id, session))?);
                }
            }
            let write = self
                .store
                .publication_write(self.epoch, vec![field.clone()])
                .await;
            let applied = self.store.query::<u8>(cmd).await? == 1;
            write.finish(
                applied,
                vec![PublicationValue::Node(
                    id.into(),
                    Some(Arc::new(node.clone())),
                )],
            );
            if applied {
                return Ok((confirmed, node));
            }
        }
        Err(Error::Unavailable(
            "concurrent scoped node change; retry request".into(),
        ))
    }

    pub async fn save_upgrade(
        &self,
        task: UpgradeTask,
        expected_revision: Option<u64>,
    ) -> Result<UpgradeTask> {
        self.save_upgrade_with_result(task, expected_revision, None)
            .await
    }

    pub(crate) async fn save_upgrade_with_result(
        &self,
        mut task: UpgradeTask,
        expected_revision: Option<u64>,
        deferred_result: Option<&EnvironmentRecord>,
    ) -> Result<UpgradeTask> {
        task.require_protocol()?;
        task.validate()?;
        for _ in 0..ATTEMPTS {
            // Registration can add isolation after the last release RPC. Read
            // every node with the same header that fences the terminal write.
            let terminal = if task.active() {
                None
            } else {
                Some(self.store.raw().await?)
            };
            let [raw, value, version] = match &terminal {
                Some(values) => [
                    values.get(HEADER).cloned(),
                    values.get(UPGRADE).cloned(),
                    values.get(UPGRADE_VERSION).cloned(),
                ],
                None => {
                    self.store
                        .fields([HEADER.into(), UPGRADE.into(), UPGRADE_VERSION.into()])
                        .await?
                }
            };
            let header = self.header(&raw)?;
            let previous = value.as_deref().map(decode::<UpgradeTask>).transpose()?;
            if let Some(old) = previous.as_ref().filter(|old| {
                old.active() || expected_revision.is_some() || old.task_id == task.task_id
            }) {
                old.require_protocol()?;
            }
            match (&previous, expected_revision) {
                (Some(old), Some(revision))
                    if old.task_id == task.task_id
                        && old.epoch == task.epoch
                        && old.revision == revision => {}
                (Some(old), None) if old.active() => return Err(Error::Conflict),
                (None, None) | (Some(_), None) => {}
                _ => return Err(Error::Conflict),
            }
            let mut checks = vec![(HEADER.into(), raw.clone())];
            if expected_revision.is_none() {
                let values = self.store.raw().await?;
                if values.get(HEADER) != raw.as_ref() {
                    continue;
                }
                let now = adx_core::observation::now_millis()?;
                for (field, value) in &values {
                    if field.starts_with("node:") {
                        let node: StoredNode = decode(value)?;
                        if node
                            .process_maintenance
                            .is_some_and(|maintenance| !maintenance.expired_at(now))
                        {
                            return Err(Error::Conflict);
                        }
                        checks.push((field.clone(), Some(value.clone())));
                    }
                }
            }
            let old_active = previous.as_ref().filter(|old| old.active());
            if old_active.is_some_and(|old| {
                old.scoped_registration != task.scoped_registration
                    || old.source_daemonset_uid != task.source_daemonset_uid
                    || old.nodes.iter().any(|(id, previous)| {
                        task.nodes.get(id).is_some_and(|next| {
                            previous.v1 != next.v1
                                || previous.migration_target != next.migration_target
                        })
                    })
                    || old.retired_nodes != task.retired_nodes
                    || (old.scoped_registration
                        && old.nodes.keys().any(|id| !task.nodes.contains_key(id)))
            }) {
                return Err(Error::Conflict);
            }
            if let Some(old) = old_active {
                for (id, operation) in &task.operations {
                    if !task.source_daemonset_uid.is_empty() {
                        if let Some(previous) = old.operations.get(id) {
                            let source_changed =
                                previous.source_session_id != operation.source_session_id;
                            let target_changed =
                                previous.target_session_id != operation.target_session_id;
                            if source_changed || target_changed {
                                let field = format!("environment:{}", operation.environment_id);
                                let [value] = self.store.fields([field.clone()]).await?;
                                let stored: StoredEnvironment =
                                    decode(value.as_deref().ok_or(Error::Conflict)?)?;
                                if (source_changed
                                    && (operation.phase != "Prepared"
                                        || stored.assignment.node_id != operation.source_node_id
                                        || stored.assignment.generation
                                            != operation.source_generation
                                        || stored.invalidated
                                        || stored.resume.is_some()))
                                    || (target_changed
                                        && (operation.phase != "Assigned"
                                            || !operation.owns_transfer(&stored)
                                            || stored
                                                .recovery
                                                .as_ref()
                                                .is_none_or(|recovery| !recovery.stopped_source)))
                                {
                                    return Err(Error::Conflict);
                                }
                                checks.push((field, value));
                            }
                        }
                    }
                    let previous_operation = old.operations.get(id);
                    let starts_deferral = operation.phase == "Deferring"
                        && previous_operation.is_none_or(|op| op.phase == "Prepared");
                    let finishes_deferral = operation.phase == "Deferred"
                        && old
                            .operations
                            .get(id)
                            .is_some_and(|op| op.phase == "Deferring");
                    if !starts_deferral && !finishes_deferral {
                        continue;
                    }
                    let field = format!("environment:{}", operation.environment_id);
                    let token_field = format!("node-session:{}", operation.source_node_id);
                    let [value, token] = self
                        .store
                        .fields([field.clone(), token_field.clone()])
                        .await?;
                    let source: StoredEnvironment =
                        decode(value.as_deref().ok_or(Error::Conflict)?)?;
                    let original_running = !task.source_daemonset_uid.is_empty()
                        && operation.was_running
                        && operation.source_stopped_revision.is_none()
                        && deferred_result.is_some_and(|record| {
                            source.result.as_ref() == Some(record)
                                && record.assignment == source.assignment
                                && record.revision >= operation.source_revision
                                && record.state == EnvironmentState::Running
                                && record.resources_held
                                && record.runtime.ip.is_some()
                                && !record.restart_pending
                        });
                    let source_session = if finishes_deferral {
                        &task
                            .nodes
                            .get(&operation.source_node_id)
                            .ok_or(Error::Conflict)?
                            .node_session_id
                    } else {
                        &operation.source_session_id
                    };
                    if source.assignment.node_id != operation.source_node_id
                        || source.assignment.generation != operation.source_generation
                        || source.invalidated
                        || source.resume.is_some()
                        || source.recovery.as_ref().is_some_and(|r| r.pending)
                        || token.as_deref() != Some(source_session.as_str())
                        || starts_deferral
                            && !original_running
                            && (previous_operation.is_none()
                                || source.result.as_ref().is_none_or(|r| {
                                    r.state != EnvironmentState::Paused
                                        || r.resources_held
                                        || Some(r.revision) != operation.source_stopped_revision
                                }))
                        || finishes_deferral
                            && (deferred_result.is_none()
                                || source.result.as_ref() != deferred_result)
                    {
                        return Err(Error::Conflict);
                    }
                    // Ownership transfer also compares the upgrade record. Only
                    // one of the transfer and deferral CAS operations can win.
                    checks.extend([(field, value), (token_field, token)]);
                }
            }
            let mut replaced_verified_workers = BTreeSet::new();
            for (id, node) in &task.nodes {
                let previous = old_active.and_then(|old| old.nodes.get(id));
                let enrolls_session = task.scoped_registration
                    && previous.is_none_or(|old| old.node_session_id != node.node_session_id);
                let old_rv = previous.and_then(|node| node.delete_resource_version.as_ref());
                let confirms_delete = node.delete_resource_version.is_some()
                    && old_rv != node.delete_resource_version.as_ref();
                let restores_original = node.phase == "RestoredOriginal"
                    && previous.is_some_and(|old| {
                        old.node_session_id != node.node_session_id
                            || old.control_revision != node.control_revision
                    });
                let rebinds_session = previous.is_some_and(|old| {
                    old.pod_uid == node.pod_uid
                        && (old.node_session_id != node.node_session_id
                            || old.control_revision != node.control_revision)
                        && (task.has_rebound_source(id)
                            || (old.phase == "verified" && node.phase == "verified"))
                });
                if task.scoped_registration
                    && node.phase == "verified"
                    && previous.is_some_and(|old| old.phase == "verifying")
                {
                    // This transition must release scheduling in the same write.
                    return Err(Error::Conflict);
                }
                let replaces_verified = task.scoped_registration
                    && previous.is_some_and(|old| {
                        old.phase == "verified"
                            && node.phase == "quiescing"
                            && old.pod_uid != node.pod_uid
                            && old.node_session_id != node.node_session_id
                    });
                if replaces_verified {
                    replaced_verified_workers.insert(id.as_str());
                }
                let verifies = replaces_verified
                    || task.scoped_registration
                        && previous.is_some_and(|old| {
                            (old.phase == "quiescing" && node.phase == "verifying")
                                || (old.phase == "verifying" && node.phase != "verifying")
                        });
                if verifies {
                    // Registration or a pause change cannot race a verification acknowledgement.
                    let field = format!("node:{id}");
                    let [value] = self.store.fields([field.clone()]).await?;
                    let current: StoredNode = decode(value.as_deref().ok_or(Error::Conflict)?)?;
                    if !task.owns_upgrade_pause(&current) {
                        return Err(Error::Conflict);
                    }
                    checks.push((field, value));
                }
                if !enrolls_session
                    && !confirms_delete
                    && !restores_original
                    && !rebinds_session
                    && !verifies
                {
                    continue;
                }
                // Registration does not update this task. Fence DELETE
                // and in-place rebind/release against a subsequent restart.
                let field = format!("node-session:{id}");
                let [token] = self.store.fields([field.clone()]).await?;
                if token.as_deref() != Some(node.node_session_id.as_str()) {
                    return Err(Error::Conflict);
                }
                checks.push((field, token));
            }
            let new_fence = task.active()
                && (task.nodes.iter().any(|(id, node)| {
                    node.fences_resume()
                        && old_active
                            .and_then(|old| old.nodes.get(id))
                            .is_none_or(|old| !old.fences_resume())
                }) || task.operations.iter().any(|(id, operation)| {
                    !operation.settled()
                        && old_active
                            .and_then(|old| old.operations.get(id))
                            .is_none_or(|old| {
                                old.settled() || old.environment_id != operation.environment_id
                            })
                }));
            if new_fence {
                // Resume intent and the upgrade barrier share this header CAS.
                // Never fence an accepted wake: migration cannot consume its
                // checkpoint until the wake settles, so doing so would deadlock.
                let values = self.store.raw().await?;
                if values.get(HEADER) != raw.as_ref() {
                    continue;
                }
                checks.extend(
                    values
                        .iter()
                        .filter(|(field, _)| field.starts_with("environment:"))
                        .map(|(field, value)| (field.clone(), Some(value.clone()))),
                );
                // The node and target checks in the RPC can wait while a local
                // Resume publishes. Revalidate the source from this CAS snapshot
                // when inserting a new operation into the active task.
                if let Some(old) = old_active {
                    for (id, operation) in &task.operations {
                        if !matches!(operation.phase.as_str(), "Prepared" | "Deferring")
                            || old.operations.contains_key(id)
                        {
                            continue;
                        }
                        let key = format!("environment:{}", operation.environment_id);
                        let source: StoredEnvironment =
                            decode(values.get(&key).ok_or(Error::Conflict)?)?;
                        let expected_state = if operation.was_running {
                            EnvironmentState::Running
                        } else {
                            EnvironmentState::Paused
                        };
                        if source.assignment.node_id != operation.source_node_id
                            || source.assignment.generation != operation.source_generation
                            || source.invalidated
                            || source.resume.is_some()
                            || source.recovery.as_ref().is_some_and(|r| r.pending)
                            || source.result.as_ref().is_none_or(|record| {
                                record.state != expected_state
                                    || record.revision != operation.source_revision
                                    || record.restart_pending
                            })
                        {
                            return Err(Error::Conflict);
                        }
                        for (id, expected) in [
                            (&operation.source_node_id, &operation.source_session_id),
                            (&operation.target_node_id, &operation.target_session_id),
                        ] {
                            let key = format!("node-session:{id}");
                            if values.get(&key) != Some(expected) {
                                return Err(Error::Conflict);
                            }
                            checks.push((key, Some(expected.clone())));
                        }
                    }
                }
                for (field, value) in &values {
                    if field.starts_with("environment:") {
                        let stored: StoredEnvironment = decode(value)?;
                        if replaced_verified_workers.contains(stored.assignment.node_id.as_str())
                            && stored.result.as_ref().is_none_or(|record| {
                                record.state != EnvironmentState::Deleted || record.resources_held
                            })
                        {
                            return Err(Error::Conflict);
                        }
                        if stored.resume.is_some()
                            && task.blocks_resume(&stored)
                            && !old_active.is_some_and(|old| old.blocks_resume(&stored))
                        {
                            return Err(Error::Conflict);
                        }
                    }
                }
            }
            if let Some(values) = terminal {
                checks.extend(
                    values
                        .iter()
                        .filter(|(field, _)| field.starts_with("node:"))
                        .map(|(field, value)| (field.clone(), Some(value.clone()))),
                );
                let nodes = values
                    .iter()
                    .filter_map(|(field, value)| {
                        field
                            .strip_prefix("node:")
                            .map(|id| decode::<StoredNode>(value).map(|node| (id, node)))
                    })
                    .collect::<Result<BTreeMap<_, _>>>()?;
                if task
                    .nodes
                    .iter()
                    .filter(|(_, n)| n.phase != "retired")
                    .any(|(id, expected)| {
                        nodes.get(id.as_str()).is_none_or(|node| {
                            node.session
                                .as_ref()
                                .is_none_or(|session| session.id != expected.node_session_id)
                        })
                    })
                    || nodes.values().any(|node| {
                        node.upgrade_pause.as_ref().is_some_and(|owner| {
                            owner.task_id == task.task_id && owner.epoch == task.epoch
                        })
                    })
                {
                    return Err(Error::Conflict);
                }
            }
            task.revision = expected_revision
                .unwrap_or(0)
                .checked_add(1)
                .ok_or(Error::Conflict)?;
            raw.as_deref().ok_or(Error::Conflict)?;
            let encoded = encode(&task)?;
            let next_version = version
                .as_deref()
                .unwrap_or("0")
                .parse::<i64>()
                .ok()
                .and_then(|v| v.checked_add(1))
                .ok_or(Error::Conflict)?;
            let transport = self.transport_generation();
            if Box::pin(self.store.object_cas_checked(
                &header,
                Some((UPGRADE, value.as_deref(), encoded)),
                None,
                &checks,
            ))
            .await?
            {
                // The header comparison fences every task writer. Seed only
                // the exact version advanced by this successful commit.
                let next = Arc::new(UpgradeCache {
                    transport,
                    version: Some(next_version.to_string()),
                    index: tokio::sync::OnceCell::new_with(Some(Some(Arc::new(
                        UpgradeIndex::new(Some(&task)),
                    )))),
                });
                let previous = self.upgrade_index.lock().await.replace(next);
                drop(previous);
                return Ok(task);
            }
        }
        Err(Error::Unavailable(
            "concurrent upgrade update; query before retry".into(),
        ))
    }
}

#[cfg(test)]
mod drain_tests {
    use super::*;

    #[test]
    fn scoped_v1_migration_accepts_only_draining_receivers() {
        let mut task = UpgradeTask {
            scoped_registration: true,
            source_daemonset_uid: "v1".into(),
            nodes: [(
                "receiver".into(),
                UpgradeNode {
                    node_id: "receiver".into(),
                    node_session_id: "current".into(),
                    phase: "draining".into(),
                    v1: true,
                    migration_target: true,
                    ..Default::default()
                },
            )]
            .into(),
            ..Default::default()
        };
        assert!(task.drain_target_eligible("receiver", "current"));
        assert!(!task.drain_target_eligible("receiver", "stale"));
        let receiver = task.nodes.get_mut("receiver").unwrap();
        receiver.phase = "retiring".into();
        assert!(!task.drain_target_eligible("receiver", "current"));
        let receiver = task.nodes.get_mut("receiver").unwrap();
        receiver.phase = "pending".into();
        receiver.v1 = false;
        receiver.migration_target = false;
        assert!(!task.drain_target_eligible("receiver", "current"));
        task.source_daemonset_uid.clear();
        assert!(task.drain_target_eligible("receiver", "current"));
    }

    #[test]
    fn drain_resume_requires_the_current_task_owned_source_session() {
        let node: StoredNode = serde_json::from_value(serde_json::json!({
            "node": {"id": "a", "capacity": {"cpu_millis": 100, "memory_bytes": 128, "disk_bytes": 0},
                "available": false, "labels": {}, "devices": [], "runtime_classes": ["runsc"]},
            "shard_id": 0, "address": "a:1", "proxy_address": "a:2",
            "session": {"id": "source", "sequence": 1, "routable": true},
            "scheduling_paused": true,
            "upgrade_pause": {"task_id": "upgrade", "epoch": 1, "original_paused": false}
        })).unwrap();
        for (phase, session, original_paused, allowed) in [
            ("draining", "source", false, true),
            ("evacuating", "source", false, false),
            ("draining", "predecessor", false, false),
            ("draining", "source", true, false),
        ] {
            let task = UpgradeTask {
                task_id: "upgrade".into(),
                epoch: 1,
                phase: "Active".into(),
                nodes: [(
                    "a".into(),
                    UpgradeNode {
                        phase: phase.into(),
                        node_session_id: session.into(),
                        ..Default::default()
                    },
                )]
                .into(),
                ..Default::default()
            };
            let mut node = node.clone();
            node.upgrade_pause.as_mut().unwrap().original_paused = original_paused;
            assert_eq!(
                task.allows_drain_resume(&node),
                allowed,
                "{phase} {session} {original_paused}"
            );
        }
    }

    #[test]
    fn pending_verification_keeps_the_resume_fence_until_acknowledged() {
        let stored: StoredEnvironment = serde_json::from_value(serde_json::json!({
            "creation_generation":1,
            "spec":{"id":"env","tenant_id":"test","image":"image","runtime_class":"runsc","priority":0,
                    "resources":{"cpu_millis":100,"memory_bytes":128,"disk_bytes":0}},
            "assignment":{"environment_id":"env","node_id":"n","shard_id":0,"generation":1,"devices":[]}
        })).unwrap();
        let mut task = UpgradeTask {
            phase: "Active".into(),
            scoped_registration: true,
            ..Default::default()
        };
        for (phase, blocked) in [
            ("quiescing", true),
            ("verifying", true),
            ("verified", false),
        ] {
            task.nodes.insert(
                "n".into(),
                UpgradeNode {
                    phase: phase.into(),
                    ..Default::default()
                },
            );
            assert_eq!(task.blocks_resume(&stored), blocked, "{phase}");
        }
    }

    #[test]
    fn drain_migration_fences_target_phase_and_session_at_transfer() {
        let source = Assignment {
            environment_id: "env".into(),
            node_id: "a".into(),
            shard_id: 0,
            generation: 1,
            devices: vec![],
        };
        let target = Assignment {
            node_id: "b".into(),
            generation: 2,
            ..source.clone()
        };
        let mut task = UpgradeTask {
            phase: "Active".into(),
            nodes: [
                (
                    "a".into(),
                    UpgradeNode {
                        node_session_id: "source".into(),
                        phase: "draining".into(),
                        ..Default::default()
                    },
                ),
                (
                    "b".into(),
                    UpgradeNode {
                        node_session_id: "target".into(),
                        phase: "pending".into(),
                        ..Default::default()
                    },
                ),
            ]
            .into(),
            operations: [(
                "move".into(),
                UpgradeOperation {
                    environment_id: "env".into(),
                    source_node_id: "a".into(),
                    target_node_id: "b".into(),
                    automatic_target: true,
                    source_generation: 1,
                    source_revision: 1,
                    source_stopped_revision: Some(2),
                    retry_target_admission: false,
                    source_session_id: "source".into(),
                    target_session_id: "target".into(),
                    was_running: true,
                    phase: "Prepared".into(),
                },
            )]
            .into(),
            ..Default::default()
        };
        assert!(task.migration_operation(&source, &target).is_some());
        let node = task.nodes.get_mut("b").unwrap();
        node.node_session_id = "replacement".into();
        assert!(task.migration_operation(&source, &target).is_none());
        let node = task.nodes.get_mut("b").unwrap();
        node.node_session_id = "target".into();
        node.phase = "verified".into();
        assert!(task.migration_operation(&source, &target).is_none());

        // Ordinary migration may use verified nodes as destinations.
        task.nodes.get_mut("a").unwrap().phase = "evacuating".into();
        assert!(task.migration_operation(&source, &target).is_some());
    }
}
