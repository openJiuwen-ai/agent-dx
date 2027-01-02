//! Persistent indexes: publication clones tree roots; writes copy only changed paths.
use crate::Node;
use adx_core::{
    scheduling::{LabelSelector, SpreadMode},
    EnvironmentSpec,
};
use im::{OrdMap, OrdSet};
use std::{collections::BTreeSet, sync::Arc};

#[derive(Clone)]
pub struct PlacedEnvironment {
    pub spec: EnvironmentSpec,
    pub node_id: String,
    pub shard_id: usize,
}

// Keep derived labels outside the user namespace, even for a selector with
// the same spelling. Both kinds share the same Environment ID postings.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Label {
    User(String),
    Rootfs(usize),
}

/// One exact label posting. Group the existing Environment IDs by node so
/// same-node placement can query the keys directly, even for a popular label.
#[derive(Clone, Default)]
pub struct LabelPeers {
    by_node: OrdMap<String, OrdSet<String>>,
    members: usize,
}
impl LabelPeers {
    fn insert(&mut self, node: &str, id: &str) {
        let ids = self.by_node.entry(node.to_owned()).or_default();
        if ids.insert(id.to_owned()).is_none() {
            self.members += 1;
        }
    }
    fn remove(&mut self, node: &str, id: &str) {
        if let Some(ids) = self.by_node.get_mut(node) {
            if ids.remove(id).is_some() {
                self.members -= 1;
            }
            if ids.is_empty() {
                self.by_node.remove(node);
            }
        }
    }
    pub fn contains_node(&self, node: &str) -> bool {
        self.by_node.contains_key(node)
    }
    pub fn last_node(&self) -> Option<&str> {
        self.by_node.get_max().map(|(id, _)| id.as_str())
    }
    pub fn nodes(&self) -> impl ExactSizeIterator<Item = &str> {
        self.by_node.keys().map(String::as_str)
    }
}

#[derive(Clone, Default)]
pub struct Snapshot {
    pub revision: u64,
    pub(crate) nodes: OrdMap<String, Arc<Node>>,
    pub(crate) environments: OrdMap<String, Arc<PlacedEnvironment>>,
    tenants: OrdMap<String, OrdSet<String>>,
    labels: OrdMap<(String, Label, String), LabelPeers>,
    image_affinity: bool,
    pub(crate) reverse_anti: OrdSet<String>,
}
impl Snapshot {
    pub fn with_image_affinity(enabled: bool) -> Self {
        Self {
            image_affinity: enabled,
            ..Self::default()
        }
    }

    fn indexed_labels(
        placement: &PlacedEnvironment,
        images: bool,
    ) -> impl Iterator<Item = (String, Label, String)> + '_ {
        let spec = &placement.spec;
        let user = spec.scheduling.labels.iter().map(|(key, value)| {
            (
                spec.tenant_id.clone(),
                Label::User(key.clone()),
                value.clone(),
            )
        });
        let rootfs = (images && !spec.restoring_runtime())
            .then(|| spec.rootfs_image())
            .flatten()
            .map(|url| {
                (
                    spec.tenant_id.clone(),
                    Label::Rootfs(placement.shard_id),
                    url.to_owned(),
                )
            });
        user.chain(rootfs)
    }

    fn peers(&self, tenant: &str, key: Label, value: &str) -> Option<&LabelPeers> {
        self.labels.get(&(tenant.to_owned(), key, value.to_owned()))
    }

    pub fn image_peers(&self, spec: &EnvironmentSpec, shard_id: usize) -> Option<&LabelPeers> {
        let policy = &spec.scheduling;
        if !self.image_affinity
            || spec.restoring_runtime()
            || !policy.preferred_node.is_empty()
            || !policy.preferred_affinity.is_empty()
            || !policy.preferred_anti_affinity.is_empty()
            || policy
                .placement_groups
                .iter()
                .any(|g| !g.required || g.ordered)
            || policy
                .topology_spread
                .iter()
                .any(|t| t.when_unsatisfiable == SpreadMode::ScheduleAnyway)
        {
            return None;
        }
        self.peers(
            &spec.tenant_id,
            Label::Rootfs(shard_id),
            spec.rootfs_image()?,
        )
    }

    pub(crate) fn matching_nodes(
        &self,
        tenant: &str,
        selector: &LabelSelector,
    ) -> BTreeSet<String> {
        if selector.expressions.is_empty() && selector.match_labels.len() == 1 {
            if let Some((key, value)) = selector.match_labels.first_key_value() {
                return self
                    .peers(tenant, Label::User(key.clone()), value)
                    .into_iter()
                    .flat_map(LabelPeers::nodes)
                    .map(str::to_owned)
                    .collect();
            }
        }
        self.matching(tenant, selector)
            .map(|p| p.node_id.clone())
            .collect()
    }

    pub fn nodes(&self) -> &OrdMap<String, Arc<Node>> {
        &self.nodes
    }
    pub fn environments(&self) -> &OrdMap<String, Arc<PlacedEnvironment>> {
        &self.environments
    }
    pub fn node(&self, id: &str) -> Option<&Node> {
        self.nodes.get(id).map(AsRef::as_ref)
    }
    pub fn remove_node(&mut self, id: &str) {
        self.nodes.remove(id);
        self.revision += 1;
    }
    pub fn update_node(&mut self, node: Node) {
        self.nodes.insert(node.id.clone(), Arc::new(node));
        self.revision += 1;
    }
    pub fn place(&mut self, placement: PlacedEnvironment) {
        self.place_shared(Arc::new(placement));
    }

    /// Index an already allocated placement without moving its spec again.
    pub fn place_shared(&mut self, placement: Arc<PlacedEnvironment>) {
        let id = placement.spec.id.clone();
        self.remove_indexes(&id);
        let spec = &placement.spec;
        self.tenants
            .entry(spec.tenant_id.clone())
            .or_default()
            .insert(id.clone());
        for key in Self::indexed_labels(&placement, self.image_affinity) {
            self.labels
                .entry(key)
                .or_default()
                .insert(&placement.node_id, &id);
        }
        if !spec.scheduling.required_anti_affinity.is_empty()
            || spec.scheduling.placement_groups.iter().any(|g| {
                g.target == adx_core::scheduling::PlacementTarget::Environment
                    && g.required
                    && g.anti
            })
        {
            self.reverse_anti.insert(id.clone());
        }
        self.environments.insert(id, placement);
        self.revision += 1;
    }
    fn remove_indexes(&mut self, id: &str) {
        if let Some(p) = self.environments.remove(id) {
            let tenant = &p.spec.tenant_id;
            if let Some(ids) = self.tenants.get_mut(tenant) {
                ids.remove(id);
                if ids.is_empty() {
                    self.tenants.remove(tenant);
                }
            }
            for index in Self::indexed_labels(&p, self.image_affinity) {
                if let Some(peers) = self.labels.get_mut(&index) {
                    peers.remove(&p.node_id, id);
                    if peers.members == 0 {
                        self.labels.remove(&index);
                    }
                }
            }
            self.reverse_anti.remove(id);
        }
    }
    pub fn remove(&mut self, id: &str) {
        self.remove_indexes(id);
        self.revision += 1;
    }
    /// Pick the narrowest exact-label/tenant index, then evaluate all expressions.
    /// NotIn/DoesNotExist retain missing-label semantics; they never become an
    /// incorrect positive-label index lookup.
    pub fn matching<'a>(
        &'a self,
        tenant: &str,
        selector: &'a LabelSelector,
    ) -> impl Iterator<Item = &'a PlacedEnvironment> {
        let mut tenant_ids = self.tenants.get(tenant);
        let mut selected = None;
        let mut size = tenant_ids.map_or(0, OrdSet::len);
        for (key, value) in &selector.match_labels {
            let Some(peers) = self.peers(tenant, Label::User(key.clone()), value) else {
                selected = None;
                tenant_ids = None;
                break;
            };
            if peers.members < size {
                size = peers.members;
                selected = Some(peers);
                tenant_ids = None;
            }
        }
        tenant_ids
            .into_iter()
            .flatten()
            .chain(
                selected
                    .into_iter()
                    .flat_map(|peers| peers.by_node.values())
                    .flat_map(|ids| ids.iter()),
            )
            .filter_map(|id| self.environments.get(id))
            .filter(move |p| selector.matches(&p.spec.scheduling.labels))
            .map(AsRef::as_ref)
    }
    pub fn has_reverse_anti_affinity(&self) -> bool {
        !self.reverse_anti.is_empty()
    }
}
