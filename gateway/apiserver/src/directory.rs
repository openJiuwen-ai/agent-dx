//! Complete node views expire independently of the watch transport.
use adx_core::scheduling::{PlacementTarget, SchedulingPolicy};
use adx_protocol::control as pb;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

struct NodeEntry {
    // Selection outlives the directory lock. Share one immutable session snapshot
    // instead of copying labels, devices and capabilities on every local create.
    endpoint: Arc<pb::NodeEndpoint>,
    labels: BTreeMap<String, String>,
}

impl NodeEntry {
    fn supports_access(&self, class: &str) -> bool {
        self.endpoint
            .capabilities
            .iter()
            .any(|cap| cap == adx_core::inline_access::INLINE_ACCESS_CAPABILITY_V1)
            && adx_core::scheduling::supports_inline_access(&self.labels, class)
    }
}

#[derive(Default)]
pub(crate) struct Directory {
    nodes: Vec<NodeEntry>,
    valid_until: Option<Instant>,
    next: usize,
}
impl Directory {
    pub fn clear(&mut self) {
        self.nodes.clear();
        self.valid_until = None;
    }
    pub fn update(&mut self, frame: pb::NodeDirectory) -> Result<(), tonic::Status> {
        let mut ids = std::collections::BTreeSet::new();
        if frame.epoch == 0
            || frame.valid_for_millis == 0
            || frame.nodes.iter().any(|n| {
                n.node_id.is_empty()
                    || n.address.is_empty()
                    || n.relay_address.is_empty()
                    || n.session_id.is_empty()
                    || !ids.insert(n.node_id.clone())
            })
        {
            self.clear();
            return Err(tonic::Status::data_loss("invalid node directory"));
        }
        self.nodes = frame
            .nodes
            .into_iter()
            .map(|endpoint| {
                let mut labels: BTreeMap<_, _> = endpoint.labels.clone().into_iter().collect();
                labels.insert("NODE_ID".into(), endpoint.node_id.clone());
                NodeEntry {
                    endpoint: Arc::new(endpoint),
                    labels,
                }
            })
            .collect();
        self.valid_until =
            Some(Instant::now() + Duration::from_millis(frame.valid_for_millis.min(5000)));
        Ok(())
    }
    fn select_filtered(&mut self, access_runtime: Option<&str>) -> Option<Arc<pb::NodeEndpoint>> {
        if self.valid_until.is_none_or(|t| Instant::now() >= t) {
            return None;
        }
        let eligible = |node: &NodeEntry| {
            node.endpoint.accepting_allocations
                && access_runtime.is_none_or(|class| node.supports_access(class))
        };
        let available = self.nodes.iter().filter(|node| eligible(node)).count();
        if available == 0 {
            return None;
        }
        self.next %= available;
        let node = self
            .nodes
            .iter()
            .filter(|node| eligible(node))
            .nth(self.next)
            .map(|node| node.endpoint.clone());
        self.next += 1;
        node
    }
    pub fn select(&mut self) -> Option<Arc<pb::NodeEndpoint>> {
        self.select_filtered(None)
    }
    /// Keep hard node placement on its only eligible entry node. The node
    /// still performs authoritative local admission and Coordinator claim;
    /// this only avoids a guaranteed miss and central forwarding hop.
    /// Access-managed creates only enter nodes that reported the inline
    /// access capability; otherwise the central Coordinator decides.
    pub fn select_for(&mut self, spec: &pb::EnvironmentSpec) -> Option<Arc<pb::NodeEndpoint>> {
        let access_runtime = spec.access.as_ref().map(|_| spec.runtime_class.as_str());
        let Some(scheduling) = spec.scheduling.clone() else {
            return self.select_filtered(access_runtime);
        };
        let Ok(policy): Result<SchedulingPolicy, _> = scheduling.try_into() else {
            return self.select_filtered(access_runtime);
        };
        let has_hard_node = !policy.required_node.is_empty()
            || policy
                .placement_groups
                .iter()
                .any(|group| group.required && group.target == PlacementTarget::Node);
        if !has_hard_node {
            return self.select_filtered(access_runtime);
        }
        if self.valid_until.is_none_or(|t| Instant::now() >= t) {
            return None;
        }
        let matches = self
            .nodes
            .iter()
            .filter(|node| node.endpoint.accepting_allocations)
            .filter(|node| access_runtime.is_none_or(|class| node.supports_access(class)))
            .filter(|node| {
                policy.matches_node(&node.labels)
                    && policy
                        .placement_groups
                        .iter()
                        .filter(|group| group.required && group.target == PlacementTarget::Node)
                        .all(|group| {
                            let matched = group
                                .terms
                                .iter()
                                .any(|term| term.selector.matches(&node.labels));
                            if group.anti {
                                !matched
                            } else {
                                matched
                            }
                        })
            })
            .collect::<Vec<_>>();
        if matches.is_empty() {
            return self.select_filtered(access_runtime);
        }
        self.next %= matches.len();
        let node = matches[self.next].endpoint.clone();
        self.next += 1;
        Some(node)
    }
    pub fn snapshot(&self) -> Option<Vec<pb::NodeEndpoint>> {
        if self.valid_until.is_none_or(|t| Instant::now() >= t) {
            return None;
        }
        Some(
            self.nodes
                .iter()
                .map(|node| node.endpoint.as_ref().clone())
                .collect(),
        )
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rotates_only_fresh_full_views_and_replaces_sessions() {
        let mut d = Directory::default();
        assert!(d.select().is_none());
        let node = |id: &str| pb::NodeEndpoint {
            node_id: id.into(),
            address: format!("{id}:9000"),
            relay_address: format!("{id}:9443"),
            session_id: "boot".into(),
            accepting_allocations: true,
            ..Default::default()
        };
        d.update(pb::NodeDirectory {
            epoch: 1,
            nodes: vec![node("a"), node("b")],
            valid_for_millis: 1000,
        })
        .unwrap();
        assert_eq!(
            d.snapshot()
                .unwrap()
                .into_iter()
                .map(|node| node.node_id)
                .collect::<Vec<_>>(),
            ["a", "b"]
        );
        assert_eq!(
            (
                d.select().unwrap().node_id.clone(),
                d.select().unwrap().node_id.clone(),
                d.select().unwrap().node_id.clone()
            ),
            ("a".into(), "b".into(), "a".into())
        );
        d.valid_until = Some(Instant::now());
        assert!(d.select().is_none());
        assert!(d.snapshot().is_none());
        d.update(pb::NodeDirectory {
            epoch: 2,
            nodes: vec![pb::NodeEndpoint {
                session_id: "new".into(),
                ..node("a")
            }],
            valid_for_millis: 1000,
        })
        .unwrap();
        assert_eq!(d.select().unwrap().session_id, "new");
        d.update(pb::NodeDirectory {
            epoch: 3,
            nodes: vec![
                pb::NodeEndpoint {
                    accepting_allocations: false,
                    ..node("paused")
                },
                node("ready"),
            ],
            valid_for_millis: 1000,
        })
        .unwrap();
        assert_eq!(d.snapshot().unwrap().len(), 2);
        assert_eq!(d.select().unwrap().node_id, "ready");
        d.clear();
        assert!(d.select().is_none());
        assert!(d.snapshot().is_none());
        let mut incomplete = node("missing-relay");
        incomplete.relay_address.clear();
        assert_eq!(
            d.update(pb::NodeDirectory {
                epoch: 4,
                nodes: vec![incomplete],
                valid_for_millis: 1000,
            })
            .unwrap_err()
            .code(),
            tonic::Code::DataLoss
        );
    }

    #[test]
    fn hard_node_pin_selects_its_entry_node() {
        let mut d = Directory::default();
        let node = |id: &str| pb::NodeEndpoint {
            node_id: id.into(),
            address: format!("{id}:9000"),
            relay_address: format!("{id}:9443"),
            session_id: "boot".into(),
            accepting_allocations: true,
            ..Default::default()
        };
        d.update(pb::NodeDirectory {
            epoch: 1,
            nodes: vec![node("a"), node("b")],
            valid_for_millis: 1000,
        })
        .unwrap();
        let spec = pb::EnvironmentSpec {
            scheduling: Some(pb::SchedulingPolicy {
                placement_groups: vec![pb::PlacementGroup {
                    target: pb::PlacementTarget::Node as i32,
                    terms: vec![pb::WeightedSelector {
                        selector: Some(pb::LabelSelector {
                            expressions: vec![pb::LabelRequirement {
                                key: "NODE_ID".into(),
                                op: pb::SelectorOp::In as i32,
                                values: vec!["b".into()],
                            }],
                            ..Default::default()
                        }),
                        weight: 1,
                    }],
                    required: true,
                    anti: false,
                    ordered: false,
                }],
                ..Default::default()
            }),
            ..Default::default()
        };

        assert_eq!(d.select_for(&spec).unwrap().node_id, "b");
    }

    #[test]
    fn access_only_enters_a_node_that_verified_the_requested_class() {
        let mut directory = Directory::default();
        let node = |id: &str, value: &str| pb::NodeEndpoint {
            node_id: id.into(),
            address: format!("{id}:9000"),
            relay_address: format!("{id}:9443"),
            session_id: "boot".into(),
            accepting_allocations: true,
            capabilities: vec![adx_core::inline_access::INLINE_ACCESS_CAPABILITY_V1.into()],
            labels: [(
                adx_core::scheduling::NODE_INLINE_ACCESS_LABEL.into(),
                value.into(),
            )]
            .into_iter()
            .collect(),
            ..Default::default()
        };
        directory
            .update(pb::NodeDirectory {
                epoch: 1,
                nodes: vec![node("old", "v1"), node("new", "v1:runc")],
                valid_for_millis: 1000,
            })
            .unwrap();
        let mut spec = pb::EnvironmentSpec {
            runtime_class: "runc".into(),
            access: Some(Default::default()),
            ..Default::default()
        };
        assert_eq!(directory.select_for(&spec).unwrap().node_id, "new");
        spec.runtime_class = "runsc".into();
        let original = directory.select_for(&spec).unwrap();
        assert_eq!(original.node_id, "old");
        assert!(Arc::ptr_eq(
            &original,
            &directory.select_for(&spec).unwrap()
        ));
        spec.runtime_class = "kata".into();
        assert!(directory.select_for(&spec).is_none());
        spec.runtime_class = "runsc".into();
        let mut replacement = node("old", "v1");
        replacement.session_id = "replacement".into();
        replacement.capabilities.clear();
        directory
            .update(pb::NodeDirectory {
                epoch: 2,
                nodes: vec![replacement],
                valid_for_millis: 1000,
            })
            .unwrap();
        assert!(directory.select_for(&spec).is_none());
        assert_eq!(directory.select().unwrap().session_id, "replacement");
        assert_eq!(original.session_id, "boot");
    }

    #[test]
    fn unconstrained_create_keeps_round_robin_selection() {
        let mut d = Directory::default();
        let node = |id: &str| pb::NodeEndpoint {
            node_id: id.into(),
            address: format!("{id}:9000"),
            relay_address: format!("{id}:9443"),
            session_id: "boot".into(),
            accepting_allocations: true,
            ..Default::default()
        };
        d.update(pb::NodeDirectory {
            epoch: 1,
            nodes: vec![node("a"), node("b")],
            valid_for_millis: 1000,
        })
        .unwrap();
        let spec = pb::EnvironmentSpec::default();

        assert_eq!(d.select_for(&spec).unwrap().node_id, "a");
        assert_eq!(d.select_for(&spec).unwrap().node_id, "b");
    }
}
