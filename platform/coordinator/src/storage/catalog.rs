//! Commit-backed publication state. Redis is read only at startup or to resolve an
//! ambiguous write; list/watch recovery never waits for a globally quiet writer.
use super::*;
use std::collections::BTreeSet;

/// The records remain authoritative. Maintain membership under the lock that
/// guards insert, removal and reassignment in the publication catalog.
#[derive(Default)]
struct NodeOwners(BTreeMap<String, BTreeSet<String>>);

impl NodeOwners {
    fn update(&mut self, id: &str, previous: Option<&str>, next: Option<&str>) {
        if previous == next {
            return;
        }
        if let Some(node) = previous {
            if let Some(ids) = self.0.get_mut(node) {
                ids.remove(id);
                if ids.is_empty() {
                    self.0.remove(node);
                }
            }
        }
        if let Some(node) = next {
            self.0.entry(node.to_owned()).or_default().insert(id.into());
        }
    }

    fn ids(&self, node: &str) -> impl Iterator<Item = &str> {
        self.0.get(node).into_iter().flatten().map(String::as_str)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum PublicationValue {
    Node(String, Option<Arc<StoredNode>>),
    Environment(String, Option<Arc<StoredEnvironment>>),
}
impl PublicationValue {
    pub(super) fn decode(field: &str, raw: Option<&str>) -> Result<Option<Self>> {
        if let Some(id) = field.strip_prefix("environment:") {
            Ok(Some(Self::Environment(
                id.into(),
                raw.map(decode).transpose()?.map(Arc::new),
            )))
        } else if let Some(id) = field.strip_prefix("node:") {
            Ok(Some(Self::Node(
                id.into(),
                raw.map(decode).transpose()?.map(Arc::new),
            )))
        } else {
            Ok(None)
        }
    }
}
#[derive(Default)]
pub(super) struct Catalog {
    pub(super) epoch: u64,
    transport_generation: u64,
    revision: u64,
    pub(super) nodes: BTreeMap<String, Arc<StoredNode>>,
    environments: BTreeMap<String, Arc<StoredEnvironment>>,
    node_owners: NodeOwners,
    references: super::inspection::references::References,
    lifecycle_facts: BTreeMap<String, Arc<LifecycleFacts>>,
    // Object ambiguity is scoped by `dirty`; unknown shared-header writes and
    // publication repair remain global fences for every speculative read.
    lifecycle_header: Option<String>,
    header_revision: u64,
    header_writes: usize,
    lifecycle_repairs: usize,
    lifecycle_disabled: bool,
    dirty: BTreeSet<String>,
    applied_revision: u64,
    catching_up: bool,
    resets: [u64; 5],
    skipped: u64,
}

impl Catalog {
    pub(super) fn node_is_dirty(&self, id: &str) -> bool {
        !self.dirty.is_empty() && self.dirty.contains(&format!("node:{id}"))
    }
}

/// Redis bytes confirmed by a successful lifecycle write. A subsequent CAS
/// must still compare the object and its counter before accepting a mutation.
pub(super) struct LifecycleFacts {
    pub(super) header: String,
    pub(super) environment: Option<String>,
    pub(super) counter: Option<String>,
    pub(super) transport: u64,
}
#[derive(Clone, Copy)]
pub(super) struct LifecycleHeaderRead {
    revision: u64,
    transport: u64,
}

#[cfg(test)]
pub(crate) struct RecoveryPause {
    pub(crate) read: tokio::sync::Notify,
    pub(crate) resume: tokio::sync::Notify,
}

struct LifecycleRepair {
    store: RedisStore,
    epoch: u64,
    registered: bool,
}
impl Drop for LifecycleRepair {
    fn drop(&mut self) {
        if let Ok(mut catalog) = self.store.connection.catalog.lock() {
            if self.registered && catalog.epoch == self.epoch {
                match catalog.lifecycle_repairs.checked_sub(1) {
                    Some(remaining) => catalog.lifecycle_repairs = remaining,
                    None => catalog.lifecycle_disabled = true,
                }
            }
        }
    }
}

#[derive(Clone)]
pub(crate) struct PublicationSnapshot {
    pub revision: u64,
    pub nodes: BTreeMap<String, Arc<StoredNode>>,
    pub environments: BTreeMap<String, Arc<StoredEnvironment>>,
}

/// Per-object serialization covers the durable write and its in-memory commit.
/// Different objects continue to write concurrently. Cancellation leaves a bounded
/// repair set instead of pretending a possibly applied write never happened.
pub(super) struct PublicationWrite {
    store: RedisStore,
    epoch: u64,
    fields: Vec<String>,
    _guards: Vec<tokio::sync::OwnedMutexGuard<()>>,
    completed: bool,
    header_started: bool,
}
impl PublicationWrite {
    /// Arm ambiguity tracking immediately before submitting the durable write.
    /// Read-only preparation can fail or be cancelled without dirtying the catalog.
    pub(super) fn begin_write(&mut self) {
        self.completed = false;
        if !self.header_started {
            let Ok(mut catalog) = self.store.connection.catalog.lock() else {
                // Poisoned catalog reads already disable every cache fast path.
                return;
            };
            if catalog.epoch == self.epoch {
                let next = catalog
                    .header_revision
                    .checked_add(1)
                    .zip(catalog.header_writes.checked_add(1));
                let Some((revision, writers)) = next else {
                    catalog.lifecycle_disabled = true;
                    return;
                };
                catalog.header_revision = revision;
                catalog.header_writes = writers;
                let retired = catalog.lifecycle_header.take();
                self.header_started = true;
                drop(catalog);
                drop(retired);
            }
        }
    }
    /// Only for scripts proved not to change the shared header. Ambiguous
    /// outcomes still invalidate the exact objects, and transport loss is global.
    pub(super) fn begin_object_write(&mut self) {
        self.completed = false;
    }
    pub(super) fn finish(self, applied: bool, values: Vec<PublicationValue>) {
        self.finish_with_fields(applied, values, vec![]);
    }
    pub(super) fn finish_with_fields(
        self,
        applied: bool,
        values: Vec<PublicationValue>,
        fields: Vec<String>,
    ) {
        self.finish_with_facts(applied, values, fields, None);
    }
    pub(super) fn finish_with_facts(
        mut self,
        applied: bool,
        values: Vec<PublicationValue>,
        fields: Vec<String>,
        facts: Option<LifecycleFacts>,
    ) {
        if applied {
            self.store
                .publish_values(self.epoch, values, &self.fields, fields, facts);
        }
        self.completed = true;
    }
}
impl Drop for PublicationWrite {
    fn drop(&mut self) {
        if self.header_started || !self.completed && !self.fields.is_empty() {
            let mut retired = Vec::new();
            if let Ok(mut catalog) = self.store.connection.catalog.lock() {
                if catalog.epoch == self.epoch {
                    if self.header_started {
                        match catalog.header_writes.checked_sub(1) {
                            Some(remaining) => catalog.header_writes = remaining,
                            None => catalog.lifecycle_disabled = true,
                        }
                    }
                    if !self.completed {
                        catalog.dirty.extend(self.fields.iter().cloned());
                        if self.header_started {
                            catalog.dirty.insert(HEADER.into());
                        }
                        for field in &self.fields {
                            if let Some(id) = field.strip_prefix("environment:") {
                                retired.extend(catalog.lifecycle_facts.remove(id));
                            } else if let Some(id) = field.strip_prefix("node:") {
                                // A lost write reply leaves the previous control state untrusted.
                                self.store
                                    .connection
                                    .live_nodes
                                    .write()
                                    .expect("node overlay invariant")
                                    .remove(id);
                            }
                        }
                        self.store
                            .send_publication(&mut catalog, vec![], true, vec![]);
                    }
                }
            }
            drop(retired);
        }
        self._guards.clear();
        let mut registry = self
            .store
            .connection
            .publication_locks
            .lock()
            .expect("publication lock registry poisoned");
        for field in &self.fields {
            if registry
                .get(field)
                .is_some_and(|lock| lock.strong_count() == 0)
            {
                registry.remove(field);
            }
        }
    }
}
impl RedisStore {
    pub(super) async fn publication_write(
        &self,
        epoch: u64,
        fields: Vec<String>,
    ) -> PublicationWrite {
        let mut write = self.publication_prepare(epoch, fields).await;
        write.begin_write();
        write
    }
    pub(super) async fn publication_prepare(
        &self,
        epoch: u64,
        fields: Vec<String>,
    ) -> PublicationWrite {
        let fields: Vec<_> = fields
            .into_iter()
            .filter(|f| {
                f == HEADER
                    || f.starts_with("node:")
                    || f.starts_with("environment:")
                    || f.starts_with("volume-publication:")
            })
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let locks: Vec<_> = {
            let mut registry = self
                .connection
                .publication_locks
                .lock()
                .expect("publication lock registry poisoned");
            fields
                .iter()
                .map(|field| {
                    let lock = registry
                        .get(field)
                        .and_then(std::sync::Weak::upgrade)
                        .unwrap_or_else(|| Arc::new(Mutex::new(())));
                    registry.insert(field.clone(), Arc::downgrade(&lock));
                    lock
                })
                .collect()
        };
        let mut write = PublicationWrite {
            store: self.clone(),
            epoch,
            fields,
            _guards: Vec::with_capacity(locks.len()),
            completed: true,
            header_started: false,
        };
        for lock in locks {
            write._guards.push(lock.lock_owned().await);
        }
        write
    }
    pub(super) fn send_publication(
        &self,
        catalog: &mut Catalog,
        values: Vec<PublicationValue>,
        dirty: bool,
        fields: Vec<String>,
    ) {
        catalog.revision += 1;
        self.connection
            .publication_sequence
            .store(catalog.revision, Ordering::Release);
        // Updating the catalog, allocating its cursor and enqueueing the event
        // share one short lock, including on a multi-thread runtime.
        let _ = self.connection.committed_changes.send(ControlChange {
            revision: catalog.revision,
            values,
            dirty,
            fields,
            epoch: catalog.epoch,
        });
    }
    pub(super) fn publish_values(
        &self,
        epoch: u64,
        values: Vec<PublicationValue>,
        repaired: &[String],
        mut fields: Vec<String>,
        facts: Option<LifecycleFacts>,
    ) {
        let mut facts = facts.map(Arc::new);
        let mut retired_facts = Vec::new();
        let mut retired_environments = Vec::new();
        let mut catalog = self
            .connection
            .catalog
            .lock()
            .expect("publication catalog poisoned");
        if catalog.epoch != epoch {
            return;
        }
        for value in &values {
            match value {
                PublicationValue::Node(id, Some(node)) => {
                    catalog.nodes.insert(id.clone(), node.clone());
                    self.connection
                        .live_nodes
                        .write()
                        .expect("node overlay invariant")
                        .insert(id.clone(), node.as_ref().clone());
                }
                PublicationValue::Node(id, None) => {
                    catalog.nodes.remove(id);
                    self.connection
                        .live_nodes
                        .write()
                        .expect("node overlay invariant")
                        .remove(id);
                }
                PublicationValue::Environment(id, Some(environment)) => {
                    let previous = catalog.environments.insert(id.clone(), environment.clone());
                    catalog.references.replace(
                        previous
                            .as_deref()
                            .and_then(|e| e.result.as_ref())
                            .map(super::artifacts::record_references)
                            .unwrap_or_default(),
                        super::artifacts::record_references_from_stored(environment),
                    );
                    catalog.node_owners.update(
                        id,
                        previous.as_deref().map(|e| e.assignment.node_id.as_str()),
                        Some(&environment.assignment.node_id),
                    );
                    retired_environments.extend(previous);
                    retired_facts.extend(catalog.lifecycle_facts.remove(id));
                    if let Some(facts) = facts.take().filter(|facts| {
                        facts.transport == catalog.transport_generation
                            && self.healthy_transport_generation() == Some(facts.transport)
                    }) {
                        catalog.lifecycle_facts.insert(id.clone(), facts);
                    }
                }
                PublicationValue::Environment(id, None) => {
                    let previous = catalog.environments.remove(id);
                    catalog.references.replace(
                        previous
                            .as_deref()
                            .map(super::artifacts::record_references_from_stored)
                            .unwrap_or_default(),
                        [],
                    );
                    catalog.node_owners.update(
                        id,
                        previous.as_deref().map(|e| e.assignment.node_id.as_str()),
                        None,
                    );
                    retired_environments.extend(previous);
                    retired_facts.extend(catalog.lifecycle_facts.remove(id));
                }
            }
        }
        for field in repaired {
            catalog.dirty.remove(field);
        }
        if !values.is_empty() || !fields.is_empty() {
            fields.extend(values.iter().map(|v| match v {
                PublicationValue::Node(id, _) => format!("node:{id}"),
                PublicationValue::Environment(id, _) => format!("environment:{id}"),
            }));
            self.send_publication(&mut catalog, values, false, fields);
        }
        drop(catalog);
        drop(retired_facts);
        drop(retired_environments);
    }
    pub(super) fn publication_values<'a>(
        fields: impl IntoIterator<Item = (&'a str, Option<&'a str>)>,
    ) -> Result<Vec<PublicationValue>> {
        fields
            .into_iter()
            .filter_map(|(field, raw)| PublicationValue::decode(field, raw).transpose())
            .collect()
    }
    pub(super) fn seed_publication(
        &self,
        epoch: u64,
        saved: StoredSnapshot,
        header: Option<String>,
        releases: super::maintenance::Releases,
    ) {
        let mut node_owners = NodeOwners::default();
        let mut references = super::inspection::references::References::tracking(releases);
        let environments = saved
            .environments
            .into_iter()
            .map(|(id, environment)| {
                node_owners.update(&id, None, Some(&environment.assignment.node_id));
                references.replace(
                    [],
                    super::artifacts::record_references_from_stored(&environment),
                );
                (id, Arc::new(environment))
            })
            .collect();
        let nodes = saved
            .nodes
            .into_iter()
            .map(|(id, n)| (id, Arc::new(n)))
            .collect();
        let mut catalog = self
            .connection
            .catalog
            .lock()
            .expect("publication catalog poisoned");
        let revision = self
            .connection
            .publication_sequence
            .fetch_add(1, Ordering::AcqRel)
            + 1;
        let retired = std::mem::replace(
            &mut *catalog,
            Catalog {
                epoch,
                transport_generation: self.connection.transport_generation.load(Ordering::Acquire),
                revision,
                nodes,
                environments,
                node_owners,
                references,
                lifecycle_facts: BTreeMap::new(),
                lifecycle_header: header,
                header_revision: 0,
                header_writes: 0,
                lifecycle_repairs: 0,
                lifecycle_disabled: false,
                dirty: BTreeSet::new(),
                applied_revision: 0,
                catching_up: true,
                resets: [0; 5],
                skipped: 0,
            },
        );
        drop(catalog);
        drop(retired);
    }
}
/// Fixed labels only; no Environment, request or runtime IDs enter these metrics.
#[derive(Clone, Copy)]
pub(crate) enum PublicationReset {
    Startup,
    ReceiveLag,
    BatchLag,
    Discontinuity,
    AmbiguousWrite,
}
impl PublicationReset {
    fn index(self) -> usize {
        self as usize
    }
}
impl Session {
    #[cfg(test)]
    pub(crate) fn seed_inventory_fixture(&self, saved: StoredSnapshot) {
        self.store
            .seed_publication(self.epoch, saved, None, self.releases.clone());
    }

    pub(super) fn cached_lifecycle_facts(
        &self,
        id: &str,
        allow_absent: bool,
    ) -> Option<Arc<LifecycleFacts>> {
        let connection = &self.store.connection;
        // Join short synchronous catalog writers instead of turning ordinary
        // mutex contention into an extra Redis round trip.
        let catalog = connection.catalog.lock().ok()?;
        let transport = self.store.healthy_transport_generation()?;
        if catalog.epoch != self.epoch
            || connection.active_epoch.load(Ordering::Acquire) != self.epoch
            || catalog.transport_generation != transport
            || catalog.catching_up
            || catalog.lifecycle_disabled
            || catalog.lifecycle_repairs != 0
            || catalog.header_writes != 0
            || catalog.dirty.contains(HEADER)
            || catalog.dirty.contains(&format!("environment:{id}"))
        {
            return None;
        }
        let header = catalog.lifecycle_header.as_ref()?;
        if let Some(facts) = catalog
            .lifecycle_facts
            .get(id)
            .filter(|facts| facts.transport == transport)
        {
            return Some(facts.clone());
        }
        (allow_absent && !catalog.environments.contains_key(id)).then(|| {
            Arc::new(LifecycleFacts {
                header: header.clone(),
                environment: None,
                counter: None,
                transport,
            })
        })
    }

    fn lifecycle_header_read(&self) -> Option<LifecycleHeaderRead> {
        let connection = &self.store.connection;
        let catalog = connection.catalog.lock().ok()?;
        let transport = self.store.healthy_transport_generation()?;
        (catalog.epoch == self.epoch
            && connection.active_epoch.load(Ordering::Acquire) == self.epoch
            && catalog.transport_generation == transport
            && !catalog.lifecycle_disabled
            && catalog.header_writes == 0
            && catalog.lifecycle_repairs == 0
            && !catalog.dirty.contains(HEADER))
        .then_some(LifecycleHeaderRead {
            revision: catalog.header_revision,
            transport,
        })
    }

    fn remember_lifecycle_header(
        &self,
        read: Option<LifecycleHeaderRead>,
        header: &Option<String>,
    ) {
        let Some(read) = read else { return };
        let Some(header) = header else { return };
        let Ok(mut catalog) = self.store.connection.catalog.lock() else {
            return;
        };
        if catalog.epoch == self.epoch
            && self.store.connection.active_epoch.load(Ordering::Acquire) == self.epoch
            && catalog.transport_generation == read.transport
            && self.store.healthy_transport_generation() == Some(read.transport)
            && catalog.header_revision == read.revision
            && !catalog.lifecycle_disabled
            && catalog.header_writes == 0
            && catalog.lifecycle_repairs == 0
            && !catalog.dirty.contains(HEADER)
        {
            catalog.lifecycle_header = Some(header.clone());
        }
    }

    pub(super) async fn lifecycle_commit_facts(
        &self,
        field: &str,
    ) -> Result<([Option<String>; 2], Option<String>)> {
        let read = self.lifecycle_header_read();
        let facts = self.store.environment_commit_facts(field).await?;
        self.header(&facts.0[0])?;
        self.remember_lifecycle_header(read, &facts.0[0]);
        Ok(facts)
    }

    fn lifecycle_repair(&self) -> LifecycleRepair {
        let mut registered = false;
        if let Ok(mut catalog) = self.store.connection.catalog.lock() {
            if catalog.epoch == self.epoch {
                match catalog.lifecycle_repairs.checked_add(1) {
                    Some(active) => {
                        catalog.lifecycle_repairs = active;
                        registered = true;
                    }
                    None => catalog.lifecycle_disabled = true,
                }
            }
        }
        LifecycleRepair {
            store: self.store.clone(),
            epoch: self.epoch,
            registered,
        }
    }

    pub(crate) fn publication_reset(&self, reason: PublicationReset, skipped: u64) {
        let mut c = self
            .store
            .connection
            .catalog
            .lock()
            .expect("publication catalog invariant");
        c.catching_up = true;
        c.resets[reason.index()] = c.resets[reason.index()].saturating_add(1);
        c.skipped = c.skipped.saturating_add(skipped);
    }
    pub(crate) fn publication_applied(&self, revision: u64) {
        let mut c = self
            .store
            .connection
            .catalog
            .lock()
            .expect("publication catalog invariant");
        if c.epoch == self.epoch {
            c.applied_revision = revision;
            c.catching_up = false;
        }
    }
    pub(crate) fn publication_metrics(&self) -> Result<String> {
        let c = self
            .store
            .connection
            .catalog
            .lock()
            .map_err(|_| Error::Unavailable("publication catalog unavailable".into()))?;
        let mut text = adx_observability::metrics::Text::default();
        text.gauge(
            "adx_coordinator_publication_catching_up",
            &[],
            u64::from(c.catching_up),
        );
        text.gauge(
            "adx_coordinator_publication_lag_events",
            &[],
            c.revision.saturating_sub(c.applied_revision),
        );
        text.gauge(
            "adx_coordinator_publication_ambiguous_objects",
            &[],
            c.dirty.len() as u64,
        );
        let mut output = text.finish();
        output.push_str("# TYPE adx_coordinator_publication_resets_total counter\n");
        for (reason, count) in [
            "startup",
            "receive_lag",
            "batch_lag",
            "discontinuity",
            "ambiguous_write",
        ]
        .into_iter()
        .zip(c.resets)
        {
            output.push_str(&format!(
                "adx_coordinator_publication_resets_total{{reason=\"{reason}\"}} {count}\n"
            ));
        }
        output.push_str(&format!("# TYPE adx_coordinator_publication_skipped_events_total counter\nadx_coordinator_publication_skipped_events_total {}\n", c.skipped));
        Ok(output)
    }

    pub(crate) fn transport_generation(&self) -> u64 {
        self.store
            .connection
            .transport_generation
            .load(Ordering::Acquire)
    }

    /// A catalog miss only permits skipping the first scheduler lock. The
    /// caller still checks Redis and revalidates the current owner under State.
    pub(crate) fn missing_publication_hint(&self, id: &str) -> Option<u64> {
        let connection = &self.store.connection;
        // Evaluate authority after the current synchronous writer finishes.
        // Brief catalog contention should retain the ordinary admission path.
        let catalog = connection.catalog.lock().ok()?;
        let transport = self.store.healthy_transport_generation()?;
        (catalog.epoch == self.epoch
            && connection.active_epoch.load(Ordering::Acquire) == self.epoch
            && catalog.transport_generation == transport
            && catalog.dirty.is_empty()
            && !catalog.environments.contains_key(id))
        .then_some(transport)
    }

    /// Skip create inspection only when both public identities are locally
    /// known absent. An Environment miss alone says nothing about a retained
    /// Request-ID receipt whose Environment has already been deleted.
    pub(crate) fn cached_create_inspection_absence(
        &self,
        id: &str,
        tenant: &str,
        request: &str,
    ) -> bool {
        let key = if request.is_empty() {
            None
        } else {
            let Ok(key) = self.receipt_hint_key(tenant, request) else {
                return false;
            };
            Some(key)
        };
        let connection = &self.store.connection;
        let Ok(catalog) = connection.catalog.lock() else {
            return false;
        };
        let Some(transport) = self.store.healthy_transport_generation() else {
            return false;
        };
        catalog.epoch == self.epoch
            && connection.active_epoch.load(Ordering::Acquire) == self.epoch
            && catalog.transport_generation == transport
            && !catalog.catching_up
            && catalog.dirty.is_empty()
            && !catalog.environments.contains_key(id)
            && key.is_none_or(|key| self.create_receipts.is_missing(key, transport))
    }

    pub(crate) fn reusable_publication(
        &self,
        stored: &StoredEnvironment,
        transport_generation: u64,
    ) -> bool {
        let connection = &self.store.connection;
        let Ok(catalog) = connection.catalog.lock() else {
            return false;
        };
        catalog.epoch == self.epoch
            && connection.active_epoch.load(Ordering::Acquire) == self.epoch
            && catalog.transport_generation == transport_generation
            && self.store.healthy_transport_generation() == Some(transport_generation)
            && catalog.dirty.is_empty()
            && catalog
                .environments
                .get(&stored.spec.id)
                .is_some_and(|current| current.as_ref() == stored)
    }

    pub(crate) fn create_directory_seed(
        &self,
        record: &EnvironmentRecord,
    ) -> Option<adx_protocol::control::CreateDirectorySeed> {
        let connection = &self.store.connection;
        let catalog = connection.catalog.try_lock().ok()?;
        if catalog.epoch != self.epoch
            || connection.active_epoch.load(Ordering::Acquire) != self.epoch
            || self.store.healthy_transport_generation() != Some(catalog.transport_generation)
            || catalog.catching_up
            || !catalog.dirty.is_empty()
        {
            return None;
        }
        let current = catalog.environments.get(&record.spec.id)?;
        if current.invalidated || current.result.as_ref() != Some(record) {
            return None;
        }
        let node = catalog.nodes.get(&record.assignment.node_id)?;
        if !node
            .session
            .as_ref()
            .is_some_and(|session| session.routable)
            || node.address.is_empty()
            || node.proxy_address.is_empty()
        {
            return None;
        }
        Some(adx_protocol::control::CreateDirectorySeed {
            epoch: self.epoch,
            revision: catalog.revision,
            node_address: node.address.clone(),
            relay_address: node.proxy_address.clone(),
        })
    }

    pub(crate) fn publication_ready(&self) -> bool {
        let catalog = self
            .store
            .connection
            .catalog
            .lock()
            .expect("publication catalog invariant");
        catalog.epoch == self.epoch
            && catalog.dirty.is_empty()
            && catalog.transport_generation == self.transport_generation()
    }
    /// False requires discarding the snapshot and taking a fresh authority view.
    pub(crate) fn reseed_disconnected_publication(
        &self,
        saved: &StoredSnapshot,
        transport: u64,
    ) -> Result<bool> {
        let previous = {
            let catalog = self
                .store
                .connection
                .catalog
                .lock()
                .expect("publication catalog invariant");
            if catalog.epoch != self.epoch
                || self.store.connection.active_epoch.load(Ordering::Acquire) != self.epoch
            {
                return Err(Error::Conflict);
            }
            if catalog.revision != saved.revision || transport != self.transport_generation() {
                return Ok(false);
            }
            if catalog.transport_generation == transport {
                return Ok(true);
            }
            catalog.references.view()
        };
        // Build and destroy complete views outside the synchronous catalog lock.
        // The second check prevents an intervening writer or recovery from
        // being overwritten by this read's older revision.
        let nodes = saved
            .nodes
            .iter()
            .map(|(id, node)| (id.clone(), Arc::new(node.clone())))
            .collect();
        let mut node_owners = NodeOwners::default();
        let mut references =
            super::inspection::references::References::tracking(self.releases.clone());
        let environments = saved
            .environments
            .iter()
            .map(|(id, environment)| {
                node_owners.update(id, None, Some(&environment.assignment.node_id));
                references.replace(
                    [],
                    super::artifacts::record_references_from_stored(environment),
                );
                (id.clone(), Arc::new(environment.clone()))
            })
            .collect();
        references.enqueue_missing(&previous);
        let mut catalog = self
            .store
            .connection
            .catalog
            .lock()
            .expect("publication catalog invariant");
        if catalog.epoch != self.epoch
            || self.store.connection.active_epoch.load(Ordering::Acquire) != self.epoch
        {
            return Err(Error::Conflict);
        }
        if catalog.revision != saved.revision || transport != self.transport_generation() {
            return Ok(false);
        }
        if catalog.transport_generation == transport {
            return Ok(true);
        }
        catalog.transport_generation = transport;
        let retired_nodes = std::mem::replace(&mut catalog.nodes, nodes);
        let retired_environments = std::mem::replace(&mut catalog.environments, environments);
        let retired_owners = std::mem::replace(&mut catalog.node_owners, node_owners);
        let retired_references = std::mem::replace(&mut catalog.references, references);
        let retired_facts = std::mem::take(&mut catalog.lifecycle_facts);
        let retired_header = catalog.lifecycle_header.take();
        let retired_dirty = std::mem::take(&mut catalog.dirty);
        match catalog.header_revision.checked_add(1) {
            Some(revision) => catalog.header_revision = revision,
            None => catalog.lifecycle_disabled = true,
        }
        catalog.catching_up = true;
        self.store
            .send_publication(&mut catalog, vec![], true, vec![]);
        drop(catalog);
        drop((
            retired_nodes,
            retired_environments,
            retired_owners,
            retired_references,
            retired_facts,
            retired_header,
            retired_dirty,
        ));
        Ok(true)
    }

    #[cfg(test)]
    pub(crate) fn pause_publication_recovery(&self) -> Arc<RecoveryPause> {
        let pause = Arc::new(RecoveryPause {
            read: Default::default(),
            resume: Default::default(),
        });
        *self
            .store
            .connection
            .publication_recovery_pause
            .lock()
            .unwrap() = Some(Arc::clone(&pause));
        pause
    }

    /// Shared by scheduler and route recovery. A competing recovery causes a
    /// bounded refresh, never installation of an old snapshot. The complete
    /// operation retains the configured storage response budget.
    pub(crate) async fn recovered_publication_snapshot(&self) -> Result<StoredSnapshot> {
        let _repair = self.lifecycle_repair();
        timeout(self.store.connection.timeout, async {
            for _ in 0..3 {
                let (saved, transport) = self.snapshot_with_transport().await?;
                #[cfg(test)]
                {
                    let pause = self
                        .store
                        .connection
                        .publication_recovery_pause
                        .lock()
                        .expect("recovery test hook poisoned")
                        .take();
                    if let Some(pause) = pause {
                        pause.read.notify_one();
                        pause.resume.notified().await;
                    }
                }
                if self.reseed_disconnected_publication(&saved, transport)? {
                    return Ok(saved);
                }
                tokio::task::yield_now().await;
            }
            Err(Error::Unavailable(
                "publication snapshot changed during recovery; retry".into(),
            ))
        })
        .await
        .map_err(|_| Error::Unavailable("publication recovery deadline exceeded".into()))?
    }

    /// Validate and install a prepared Coordinator view while the commit cursor
    /// is stable. The closure may only swap prepared pointers/maps, never do I/O.
    pub(crate) fn with_recovery_publication<R>(
        &self,
        revision: u64,
        transport: u64,
        publish: impl FnOnce() -> R,
    ) -> Result<R> {
        let connection = &self.store.connection;
        let catalog = connection
            .catalog
            .lock()
            .map_err(|_| Error::Unavailable("publication catalog poisoned".into()))?;
        if catalog.epoch != self.epoch
            || connection.active_epoch.load(Ordering::Acquire) != self.epoch
        {
            return Err(Error::Conflict);
        }
        if catalog.revision != revision
            || catalog.transport_generation != transport
            || self.store.healthy_transport_generation() != Some(transport)
            || !catalog.dirty.is_empty()
        {
            return Err(Error::Unavailable(
                "publication changed during Coordinator recovery".into(),
            ));
        }
        Ok(publish())
    }

    pub(crate) async fn coordinator_recovery_snapshot(&self) -> Result<(StoredSnapshot, u64)> {
        // Reconnection reseeding itself advances the publication cursor. Read
        // again in that case; never attach a newer cursor to an older snapshot.
        timeout(self.store.connection.timeout, async {
            for _ in 0..3 {
                let saved = self.recovered_publication_snapshot().await?;
                let transport = self.transport_generation();
                if self
                    .with_recovery_publication(saved.revision, transport, || ())
                    .is_ok()
                {
                    return Ok((saved, transport));
                }
            }
            Err(Error::Unavailable(
                "Coordinator recovery snapshot changed; retry".into(),
            ))
        })
        .await
        .map_err(|_| Error::Unavailable("Coordinator recovery snapshot deadline exceeded".into()))?
    }

    pub(super) fn environment_page(
        &self,
        after: &str,
    ) -> Result<(String, Vec<Arc<StoredEnvironment>>)> {
        Ok(inspection::object_page(
            &self.ready_publication()?.environments,
            after,
        ))
    }

    pub(super) fn environment_reference_count(
        &self,
        artifact: &adx_core::CheckpointArtifact,
    ) -> Result<(u64, usize)> {
        let catalog = self.ready_publication()?;
        if self.store.connection.active_epoch.load(Ordering::Acquire) != self.epoch {
            return Err(Error::Conflict);
        }
        Ok((
            catalog.references.view().version,
            catalog.references.count(artifact),
        ))
    }

    pub(super) fn cleanup_reference_count(
        &self,
        artifact: &adx_core::CheckpointArtifact,
        retiring: Option<&str>,
    ) -> Result<usize> {
        let catalog = self.ready_publication()?;
        if self.store.connection.active_epoch.load(Ordering::Acquire) != self.epoch {
            return Err(Error::Conflict);
        }
        let ignored = retiring
            .and_then(|id| catalog.environments.get(id))
            .map_or(0, |record| {
                super::artifacts::record_references_from_stored(record)
                    .iter()
                    .filter(|a| super::artifacts::same_artifact(a, artifact))
                    .count()
            });
        catalog
            .references
            .count(artifact)
            .checked_sub(ignored)
            .ok_or_else(|| Error::Unavailable("cleanup reference index is incomplete".into()))
    }

    pub(crate) fn environment_references(
        &self,
        since: Option<u64>,
    ) -> Result<(
        Arc<super::inspection::references::ReferenceView>,
        Option<Vec<super::inspection::references::Identity>>,
    )> {
        let catalog = self.ready_publication()?;
        if self.store.connection.active_epoch.load(Ordering::Acquire) != self.epoch {
            return Err(Error::Conflict);
        }
        Ok((
            catalog.references.view(),
            since.and_then(|v| catalog.references.changes_since(v)),
        ))
    }

    pub(crate) fn publication_snapshot(
        &self,
    ) -> Result<(PublicationSnapshot, broadcast::Receiver<ControlChange>)> {
        let catalog = self.ready_publication()?;
        let receiver = self.store.connection.committed_changes.subscribe();
        Ok((
            PublicationSnapshot {
                revision: catalog.revision,
                nodes: catalog.nodes.clone(),
                environments: catalog.environments.clone(),
            },
            receiver,
        ))
    }

    pub(crate) fn node_publication(
        &self,
        node: &str,
        local_owners: &[Arc<StoredEnvironment>],
    ) -> Result<PublicationSnapshot> {
        let catalog = self.ready_publication()?;
        let mut environments = BTreeMap::new();
        if catalog.nodes.contains_key(node) {
            for id in catalog.node_owners.ids(node) {
                let record = catalog
                    .environments
                    .get(id)
                    .filter(|record| record.assignment.node_id == node)
                    .ok_or_else(|| {
                        Error::Unavailable("publication ownership is reconciling".into())
                    })?;
                environments.insert(id.to_owned(), record.clone());
            }
            // An owner in memory can already belong to another node in Redis.
            // Include its current publication so the caller detects disagreement.
            for owner in local_owners {
                let id = &owner.spec.id;
                if !environments.contains_key(id) {
                    if let Some(record) = catalog.environments.get(id) {
                        environments.insert(id.clone(), record.clone());
                    }
                }
            }
        }
        Ok(PublicationSnapshot {
            revision: catalog.revision,
            nodes: catalog
                .nodes
                .get(node)
                .map(|record| (node.to_owned(), record.clone()))
                .into_iter()
                .collect(),
            environments,
        })
    }

    fn ready_publication(&self) -> Result<std::sync::MutexGuard<'_, Catalog>> {
        let catalog = self
            .store
            .connection
            .catalog
            .lock()
            .expect("publication catalog poisoned");
        if catalog.epoch != self.epoch
            || !catalog.dirty.is_empty()
            || catalog.transport_generation != self.transport_generation()
        {
            return Err(Error::Unavailable(
                "publication awaiting ambiguous write resolution".into(),
            ));
        }
        Ok(catalog)
    }
    pub(crate) async fn repair_publication(&self) -> Result<()> {
        let _repair = self.lifecycle_repair();
        let (transport, fields) = {
            let catalog = self
                .store
                .connection
                .catalog
                .lock()
                .expect("publication catalog poisoned");
            if catalog.epoch != self.epoch {
                return Err(Error::Conflict);
            }
            (
                catalog.transport_generation,
                catalog.dirty.iter().take(128).cloned().collect::<Vec<_>>(),
            )
        };
        if transport != self.transport_generation() {
            return self.reload_publication().await;
        }
        // Repair only ambiguous objects, in bounded batches. Successful normal
        // commits never issue these reads and continuous unrelated writes cannot
        // invalidate this object-locked repair.
        if fields.is_empty() {
            return Ok(());
        }
        let write = self
            .store
            .publication_prepare(self.epoch, fields.clone())
            .await;
        let mut requested = vec![HEADER.to_owned()];
        requested.extend(fields.clone());
        let raw = self.store.fields_vec(&requested).await?;
        self.header(&raw[0])?;
        if transport != self.transport_generation() {
            // HMGET may have fenced the failed connection itself. Release the
            // object locks before the full recovery on the replacement.
            drop(write);
            return self.reload_publication().await;
        }
        let values = RedisStore::publication_values(
            fields
                .iter()
                .zip(raw[1..].iter())
                .map(|(f, v)| (f.as_str(), v.as_deref())),
        )?;
        write.finish(true, values);
        if transport != self.transport_generation() {
            return self.reload_publication().await;
        }
        Ok(())
    }

    async fn reload_publication(&self) -> Result<()> {
        self.recovered_publication_snapshot().await.map(|_| ())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore = "requires isolated Redis; run coordinator library suite"]
    async fn foreground_delete_retries_a_snapshot_superseded_by_route_recovery() {
        use crate::routes::RoutePublisher;
        use adx_protocol::auth::Peers;
        let mut redis = transport_test_redis::Redis::new().await;
        let store = RedisStore::connect(&redis.url, "recovery-race", Duration::from_secs(5))
            .await
            .unwrap();
        let session = store.begin(1).await.unwrap();
        let running: EnvironmentRecord = serde_json::from_value(serde_json::json!({
            "spec":{"id":"recovery-race","tenant_id":"tenant","image":"image","runtime_class":"runsc",
                "priority":0,"resources":{"cpu_millis":100,"memory_bytes":128,"disk_bytes":0}},
            "assignment":{"environment_id":"recovery-race","node_id":"node","shard_id":0,"generation":1,"devices":[]},
            "state":"Running","revision":1,"runtime":{"id":"recovery-race-1","ip":"10.0.0.1","control_token_hash":vec![1u8;32]},
            "resources_held":true,"restart_attempts":0,"restart_pending":false
        })).unwrap();
        session
            .register_session(
                crate::Node {
                    id: "node".into(),
                    capacity: running.spec.resources,
                    available: true,
                    labels: Default::default(),
                    devices: vec![],
                    runtime_classes: vec!["runsc".into()],
                },
                "127.0.0.1:1".into(),
                "127.0.0.1:2".into(),
                Some(NodeSession {
                    id: "node-session".into(),
                    sequence: 1,
                    routable: true,
                }),
            )
            .await
            .unwrap();
        session
            .publish_initial(running.clone(), "request", "node-session")
            .await
            .unwrap();
        let publisher = RoutePublisher::new(session.clone(), Peers::network());
        publisher.refresh().await.unwrap();
        // Fix the exact sequence from the review: foreground reads 9, route
        // recovery publishes reset 10, then foreground must discard its 9.
        {
            let mut catalog = session.store.connection.catalog.lock().unwrap();
            catalog.revision = 9;
            session
                .store
                .connection
                .publication_sequence
                .store(9, Ordering::Release);
        }
        let counters = session.business_counters().await.unwrap();
        redis.crash();
        redis.start().await;
        let pause = Arc::new(RecoveryPause {
            read: tokio::sync::Notify::new(),
            resume: tokio::sync::Notify::new(),
        });
        *session
            .store
            .connection
            .publication_recovery_pause
            .lock()
            .unwrap() = Some(pause.clone());
        session
            .retain_runtime_deletion(
                &running.spec.tenant_id,
                &running.spec.id,
                &running.runtime.id,
            )
            .await
            .unwrap();
        assert!(!session
            .confirm_runtime_deletion(
                &running.spec.tenant_id,
                &running.spec.id,
                &running.runtime.id
            )
            .await
            .unwrap());
        let mut deleted = running;
        deleted.revision += 1;
        deleted.state = EnvironmentState::Deleted;
        deleted.resources_held = false;
        deleted.runtime.ip = None;
        let foreground = tokio::spawn({
            let session = session.clone();
            let deleted = deleted.clone();
            async move {
                let saved = session.recovered_publication_snapshot().await?;
                assert_eq!(
                    saved.revision, 10,
                    "foreground must refresh its rejected revision 9"
                );
                session.commit_releasing(deleted, "node-session", &[]).await
            }
        });
        timeout(Duration::from_secs(5), pause.read.notified())
            .await
            .unwrap();
        assert_eq!(session.store.connection.catalog.lock().unwrap().revision, 9);
        publisher.refresh().await.unwrap();
        assert_eq!(
            session.store.connection.catalog.lock().unwrap().revision,
            10
        );
        pause.resume.notify_one();
        assert_eq!(foreground.await.unwrap().unwrap(), deleted);
        assert!(matches!(
            session.get(&deleted.spec.id).await,
            Err(Error::NotFound)
        ));
        assert!(session
            .confirm_runtime_deletion(
                &deleted.spec.tenant_id,
                &deleted.spec.id,
                &deleted.runtime.id
            )
            .await
            .unwrap());
        for (tenant, id, runtime) in [
            (
                "other-tenant",
                deleted.spec.id.as_str(),
                deleted.runtime.id.as_str(),
            ),
            (
                deleted.spec.tenant_id.as_str(),
                "other-environment",
                deleted.runtime.id.as_str(),
            ),
            (
                deleted.spec.tenant_id.as_str(),
                deleted.spec.id.as_str(),
                "different-runtime",
            ),
        ] {
            assert!(!session
                .confirm_runtime_deletion(tenant, id, runtime)
                .await
                .unwrap());
        }
        assert_eq!(session.business_counters().await.unwrap(), counters);
        // First DELETE and an identical retry must retire and account once.
        assert_eq!(
            session
                .commit_releasing(deleted.clone(), "node-session", &[])
                .await
                .unwrap(),
            deleted
        );
        assert_eq!(session.business_counters().await.unwrap(), counters);
        publisher.refresh().await.unwrap();
        let mut expire = redis::cmd("DEL");
        expire.arg(session.store.deleted_receipt_key(&deleted.spec.id));
        assert_eq!(session.store.query::<u64>(expire).await.unwrap(), 1);
        let (tenant, id, runtime) = (
            &deleted.spec.tenant_id,
            &deleted.spec.id,
            &deleted.runtime.id,
        );
        assert!(session
            .confirm_runtime_deletion(tenant, id, runtime)
            .await
            .unwrap());
        session
            .release_runtime_deletion(tenant, id, runtime)
            .await
            .unwrap();
        assert!(!session
            .confirm_runtime_deletion(tenant, id, runtime)
            .await
            .unwrap());
        assert!(session
            .snapshot()
            .await
            .unwrap()
            .routes()
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    #[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
    async fn lifecycle_facts_are_reusable_and_only_target_ambiguity_blocks_them() {
        let redis = transport_test_redis::Redis::new().await;
        let session = redis.store().await.begin(1).await.unwrap();
        session.publication_applied(0);
        let facts = session.cached_lifecycle_facts("fresh", true).unwrap();
        assert!(facts.environment.is_none());
        assert!(facts.counter.is_none());
        session
            .store
            .connection
            .catalog
            .lock()
            .unwrap()
            .lifecycle_facts
            .insert("existing".into(), facts.clone());
        let again = session.cached_lifecycle_facts("existing", false).unwrap();
        assert!(Arc::ptr_eq(&facts, &again));
        assert!(Arc::ptr_eq(
            &again,
            &session.cached_lifecycle_facts("existing", false).unwrap(),
        ));

        // Only this object was submitted; the shared header cannot have changed.
        let mut write = session
            .store
            .publication_prepare(1, vec!["environment:other".into()])
            .await;
        write.begin_object_write();
        drop(write);
        assert!(session.cached_lifecycle_facts("existing", false).is_some());
        assert!(session.cached_lifecycle_facts("other", true).is_none());
        session
            .store
            .connection
            .catalog
            .lock()
            .unwrap()
            .dirty
            .insert("environment:existing".into());
        assert!(session.cached_lifecycle_facts("existing", false).is_none());
        session
            .store
            .connection
            .catalog
            .lock()
            .unwrap()
            .dirty
            .remove("environment:existing");
        session.publication_reset(PublicationReset::AmbiguousWrite, 0);
        assert!(session.cached_lifecycle_facts("existing", false).is_none());
        session.publication_applied(0);
        assert!(session.cached_lifecycle_facts("existing", false).is_some());
        let repair = session.lifecycle_repair();
        assert!(session.cached_lifecycle_facts("existing", false).is_none());
        drop(repair);
        assert!(session.cached_lifecycle_facts("existing", false).is_some());

        // Unknown shared-header writes remain a global fence, including after
        // cancellation; repairing just an unrelated object is insufficient.
        let mut write = session
            .store
            .publication_prepare(1, vec!["node:unknown".into()])
            .await;
        write.begin_write();
        assert!(session.cached_lifecycle_facts("existing", false).is_none());
        drop(write);
        assert!(session.cached_lifecycle_facts("fresh-2", true).is_none());
        assert!(session
            .store
            .connection
            .catalog
            .lock()
            .unwrap()
            .dirty
            .contains(HEADER));
        session.repair_publication().await.unwrap();
        session.publication_applied(0);
        session
            .lifecycle_commit_facts("environment:fresh-2")
            .await
            .unwrap();
        assert!(session.cached_lifecycle_facts("fresh-2", true).is_some());

        let lease = session
            .store
            .connection
            .current
            .read()
            .unwrap()
            .clone()
            .unwrap();
        session.store.discard_connection(&lease).await;
        assert!(session.cached_lifecycle_facts("existing", false).is_none());
        let _: String = session.store.query(redis::cmd("PING")).await.unwrap();
        assert!(session.cached_lifecycle_facts("existing", false).is_none());
        session.repair_publication().await.unwrap();
        assert!(session.cached_lifecycle_facts("fresh-3", true).is_none());
        session.publication_applied(0);
        session
            .lifecycle_commit_facts("environment:fresh-3")
            .await
            .unwrap();
        assert!(session.cached_lifecycle_facts("fresh-3", true).is_some());
        let _replacement = session.store.begin(1).await.unwrap();
        assert!(session.cached_lifecycle_facts("fresh-4", true).is_none());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
    async fn lifecycle_facts_wait_for_short_catalog_writers_and_recheck_header_fence() {
        let redis = transport_test_redis::Redis::new().await;
        let session = redis.store().await.begin(1).await.unwrap();
        session.publication_applied(0);
        let owner = session.clone();
        let ready = Arc::new(std::sync::Barrier::new(2));
        let writer_ready = ready.clone();
        let writer = std::thread::spawn(move || {
            let _catalog = owner.store.connection.catalog.lock().unwrap();
            writer_ready.wait();
            std::thread::sleep(Duration::from_millis(30));
        });
        ready.wait();
        assert!(session.cached_lifecycle_facts("fresh", true).is_some());
        writer.join().unwrap();

        let read = session.lifecycle_header_read();
        let mut write = session
            .store
            .publication_prepare(1, vec!["node:changed".into()])
            .await;
        write.begin_write();
        write.finish(false, vec![]);
        session.remember_lifecycle_header(read, &Some("stale header".into()));
        assert!(session.cached_lifecycle_facts("fresh", true).is_none());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires dedicated real Redis"]
    async fn publication_miss_waits_for_catalog_and_rechecks_fences() {
        let redis = transport_test_redis::Redis::new().await;
        let session = redis.store().await.begin(1).await.unwrap();
        let transport = session.transport_generation();
        assert_eq!(session.missing_publication_hint("fresh"), Some(transport));
        for changed in ["clean", "dirty", "epoch"] {
            let owner = session.clone();
            let ready = Arc::new(std::sync::Barrier::new(2));
            let writer_ready = ready.clone();
            let writer = std::thread::spawn(move || {
                let mut catalog = owner.store.connection.catalog.lock().unwrap();
                writer_ready.wait();
                // Keep the real writer active while the caller reads its hint.
                // The writer is an OS thread, independent of the Tokio worker.
                std::thread::sleep(Duration::from_millis(50));
                match changed {
                    "dirty" => {
                        catalog.dirty.insert("environment:other".into());
                    }
                    "epoch" => {
                        catalog.dirty.clear();
                        catalog.epoch += 1;
                    }
                    _ => {}
                }
            });
            ready.wait();
            let observed = session.missing_publication_hint("fresh");
            writer.join().unwrap();
            let expected = match changed {
                "dirty" | "epoch" => None,
                _ => Some(transport),
            };
            assert_eq!(observed, expected, "writer change: {changed}");
        }
    }

    #[test]
    fn publication_miss_rejects_a_poisoned_catalog() {
        let session = session();
        let owner = session.clone();
        assert!(std::thread::spawn(move || {
            let _catalog = owner.store.connection.catalog.lock().unwrap();
            panic!("poison the test catalog");
        })
        .join()
        .is_err());
        assert_eq!(session.missing_publication_hint("fresh"), None);
    }

    #[tokio::test]
    #[ignore = "requires dedicated real Redis"]
    async fn reconnect_recovery_preserves_a_checkpoint_reference_committed_after_the_read() {
        use adx_checkpoint_storage::reclaim::{ObjectReclaimer, Reclaimers};
        use adx_core::CheckpointArtifact;
        use adx_protocol::auth::{Peers, Principal};
        use adx_scheduling::Placement;
        use adx_transport::rpc::RpcClient;
        use object_store::{path::Path, ObjectStoreExt};

        let mut redis = transport_test_redis::Redis::new().await;
        let session = redis.store().await.begin(1).await.unwrap();
        let spec: EnvironmentSpec = serde_json::from_value(serde_json::json!({
            "id":"owner", "tenant_id":"tenant", "image":"image", "runtime_class":"runsc",
            "priority":0, "resources":{"cpu_millis":100,"memory_bytes":128,"disk_bytes":0}
        }))
        .unwrap();
        session
            .register(
                Node {
                    id: "node".into(),
                    capacity: spec.resources,
                    available: true,
                    labels: Default::default(),
                    devices: vec![],
                    runtime_classes: vec!["runsc".into()],
                },
                "127.0.0.1:1".into(),
                "127.0.0.1:2".into(),
            )
            .await
            .unwrap();
        let assignment = Assignment {
            environment_id: spec.id.clone(),
            node_id: "node".into(),
            shard_id: 0,
            generation: 1,
            devices: vec![],
        };
        session
            .reserve(spec.clone(), assignment.clone())
            .await
            .unwrap();
        let artifact = CheckpointArtifact {
            storage: "shared".into(),
            scope: String::new(),
            location: uuid::Uuid::new_v4().to_string(),
            size_bytes: 6,
        };
        let remote = Arc::new(object_store::memory::InMemory::new());
        let key = Path::from(format!("test/{}/files/memory", artifact.location));
        remote.put(&key, b"memory".to_vec().into()).await.unwrap();
        let mut reclaimers = Reclaimers::default();
        reclaimers
            .insert(Arc::new(
                ObjectReclaimer::new("shared".into(), remote.clone(), "test".into()).unwrap(),
            ))
            .unwrap();
        let coordinator = crate::rpc::CoordinatorRpc::new(
            session.clone(),
            Placement::Pack,
            Peers::network(),
            RpcClient::network(Principal::Coordinator),
            Duration::from_secs(1),
        )
        .await
        .unwrap()
        .with_reclaimers(reclaimers);

        redis.crash();
        redis.start().await;
        let (saved, transport) = session.snapshot_with_transport().await.unwrap();
        assert!(!session.publication_ready());
        assert!(saved.environments[&spec.id].result.is_none());
        let record: EnvironmentRecord = serde_json::from_value(serde_json::json!({
            "spec":spec, "assignment":assignment, "state":"Running", "revision":2,
            "runtime":{"id":"owner-1","ip":"10.0.0.2","control_token_hash":vec![1u8;32]}, "resources_held":true,
            "restart_attempts":0,"restart_pending":false,"execution_artifacts":[artifact]
        }))
        .unwrap();
        let id = record.spec.id.clone();
        session.commit(record).await.unwrap();
        let stored = session.get(&id).await.unwrap();
        assert!(!session.reusable_publication(&stored, transport));
        session.refresh_inspection_inventory().await.unwrap();
        assert!(!session
            .reseed_disconnected_publication(&saved, transport)
            .unwrap());
        assert!(!session.publication_ready());
        session.repair_publication().await.unwrap();
        assert!(session.reusable_publication(&stored, transport));
        let mut stale = stored;
        stale.invalidated = true;
        assert!(!session.reusable_publication(&stale, transport));

        assert_eq!(coordinator.collect_shared_artifacts().await.unwrap(), 0);
        assert!(remote.get(&key).await.is_ok());
        let stored = session.get("owner").await.unwrap().result.unwrap();
        assert_eq!(stored.execution_artifacts, vec![artifact]);
    }

    fn session() -> Session {
        let (changes, _) = broadcast::channel(1024);
        let store = RedisStore {
            key: "publication-unit".into(),
            connection: Arc::new(Connection {
                client: redis::Client::open("redis://127.0.0.1/").unwrap(),
                current: Default::default(),
                replacement: Default::default(),
                transport_generation: Arc::new(AtomicU64::new(0)),
                timeout: Duration::from_secs(1),
                committed_changes: changes,
                publication_sequence: AtomicU64::new(0),
                active_epoch: AtomicU64::new(1),
                live_nodes: Default::default(),
                artifact_locks: Default::default(),
                publication_locks: Default::default(),
                catalog: Default::default(),
                publication_recovery_pause: Default::default(),
            }),
        };
        store.seed_publication(
            1,
            StoredSnapshot {
                shard_count: 1,
                generation: 0,
                revision: 0,
                nodes: BTreeMap::new(),
                environments: BTreeMap::new(),
            },
            None,
            Default::default(),
        );
        let inspection = Arc::new(super::inspection::InspectionCache::new(
            store.connection.transport_generation.clone(),
        ));
        Session {
            store,
            lease: None,
            epoch: 1,
            create_receipts: Arc::new(super::create_receipts::ReceiptHints::new(0, true)),
            inspection,
            generations: Arc::new(AtomicU64::new(1_u64 << 32)),
            upgrade_index: Default::default(),
            releases: Default::default(),
            legacy_checkpoint_proofs: Default::default(),
        }
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_commits_snapshot_and_events_have_one_order_and_release_key_locks() {
        let session = session();
        let (snapshot, mut receiver) = session.publication_snapshot().unwrap();
        let mut tasks = Vec::new();
        for task in 0..16 {
            let store = session.store.clone();
            tasks.push(tokio::spawn(async move {
                for _ in 0..32 {
                    let id = format!("node-{}", task % 4);
                    let write = store.publication_write(1, vec![format!("node:{id}")]).await;
                    write.finish(true, vec![PublicationValue::Node(id, None)]);
                }
            }));
        }
        for task in tasks {
            task.await.unwrap();
        }
        let mut revision = snapshot.revision;
        for _ in 0..512 {
            let event = receiver.recv().await.unwrap();
            revision += 1;
            assert_eq!(event.revision, revision);
            assert_eq!(event.epoch, 1);
            assert!(!event.dirty);
        }
        let (final_snapshot, mut next_receiver) = session.publication_snapshot().unwrap();
        assert_eq!(final_snapshot.revision, revision);
        assert!(matches!(
            next_receiver.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        ));
        assert!(session
            .store
            .connection
            .publication_locks
            .lock()
            .unwrap()
            .is_empty());
        // A snapshot has captured every event at/below its watermark. Every later
        // commit must be delivered by the receiver captured in the same lock.
        let write = session
            .store
            .publication_write(1, vec!["node:next".into()])
            .await;
        write.finish(true, vec![PublicationValue::Node("next".into(), None)]);
        assert_eq!(next_receiver.recv().await.unwrap().revision, revision + 1);
    }
    #[tokio::test]
    async fn cancelled_preparation_stays_clean_until_durable_write_begins() {
        let session = session();
        let (before, mut events) = session.publication_snapshot().unwrap();
        let store = session.store.clone();
        let (ready, waiting) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            let _write = store
                .publication_prepare(1, vec!["environment:prepare".into()])
                .await;
            ready.send(()).unwrap();
            std::future::pending::<()>().await;
        });
        waiting.await.unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(session.publication_ready());
        assert_eq!(
            session.publication_snapshot().unwrap().0.revision,
            before.revision
        );
        assert!(matches!(
            events.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        ));
        assert!(session
            .store
            .connection
            .publication_locks
            .lock()
            .unwrap()
            .is_empty());

        let mut write = session
            .store
            .publication_prepare(1, vec!["environment:submitted".into()])
            .await;
        write.begin_object_write();
        drop(write);
        assert!(!session.publication_ready());
        assert_eq!(
            session.store.connection.catalog.lock().unwrap().dirty,
            BTreeSet::from(["environment:submitted".into()])
        );
        assert!(events.try_recv().unwrap().dirty);
    }
    #[tokio::test]
    async fn cancellation_marks_only_touched_objects_and_old_epoch_cannot_publish() {
        let session = session();
        let mut write = session
            .store
            .publication_prepare(1, vec!["environment:unknown".into()])
            .await;
        write.begin_object_write();
        drop(write);
        assert!(!session.publication_ready());
        assert_eq!(
            session.store.connection.catalog.lock().unwrap().dirty.len(),
            1
        );
        assert!(session
            .store
            .connection
            .publication_locks
            .lock()
            .unwrap()
            .is_empty());
        session.store.seed_publication(
            2,
            StoredSnapshot {
                shard_count: 1,
                generation: 0,
                revision: 0,
                nodes: BTreeMap::new(),
                environments: BTreeMap::new(),
            },
            None,
            Default::default(),
        );
        let before = session
            .store
            .connection
            .publication_sequence
            .load(Ordering::Acquire);
        session.store.publish_values(
            1,
            vec![PublicationValue::Environment("unknown".into(), None)],
            &[],
            vec![],
            None,
        );
        assert_eq!(
            session
                .store
                .connection
                .publication_sequence
                .load(Ordering::Acquire),
            before
        );
        assert!(session.publication_snapshot().is_err());
    }
    #[tokio::test]
    async fn directory_delta_and_volume_wakeup_share_one_atomic_cursor() {
        let session = session();
        let (before, mut receiver) = session.publication_snapshot().unwrap();
        let write = session
            .store
            .publication_write(1, vec!["environment:removed".into()])
            .await;
        write.finish_with_fields(
            true,
            vec![PublicationValue::Environment("removed".into(), None)],
            vec!["volume:shared".into()],
        );
        let event = receiver.recv().await.unwrap();
        assert_eq!(event.revision, before.revision + 1);
        assert!(event.fields.iter().any(|f| f == "volume:shared"));
        assert!(event.fields.iter().any(|f| f == "environment:removed"));
        assert_eq!(event.values.len(), 1);
        assert!(matches!(
            receiver.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        ));
    }
    #[test]
    fn reconnect_rebuilds_reference_index_with_the_recovered_catalog() {
        let session = session();
        let before = session.environment_references(None).unwrap().0;
        let mut stored: StoredEnvironment = serde_json::from_value(serde_json::json!({
            "spec":{"id":"restored","tenant_id":"tenant","image":"image","runtime_class":"runsc", "priority":0,"resources":{"cpu_millis":1,"memory_bytes":1,"disk_bytes":0}},
            "assignment":{"environment_id":"restored","node_id":"node","shard_id":0,"generation":1,"devices":[]},"creation_generation":1,"result":null
        })).unwrap();
        let point = adx_core::CheckpointArtifact {
            storage: "shared".into(),
            scope: String::new(),
            location: "restored-point".into(),
            size_bytes: 1,
        };
        let mut record = stored.effective_record();
        record.execution_artifacts.push(point.clone());
        stored.result = Some(record);
        let revision = session.publication_snapshot().unwrap().0.revision;
        let saved = StoredSnapshot {
            shard_count: 1,
            generation: 1,
            revision,
            nodes: BTreeMap::new(),
            environments: [("restored".into(), stored)].into(),
        };
        session
            .store
            .connection
            .transport_generation
            .fetch_add(1, Ordering::AcqRel);
        assert!(session.reseed_disconnected_publication(&saved, 1).unwrap());
        let (version, count) = session.environment_reference_count(&point).unwrap();
        assert_eq!(
            count, 1,
            "reconnected Environment was published without its artifact references"
        );
        assert_ne!(version, before.version);
        assert!(
            session
                .environment_references(Some(before.version))
                .unwrap()
                .1
                .is_none(),
            "rebuild must require a fixed full reference generation"
        );
    }
}
