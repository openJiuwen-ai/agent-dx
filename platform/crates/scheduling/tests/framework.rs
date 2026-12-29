use adx_core::{EnvironmentSpec, Error, Resources, Result};
use adx_scheduling::{
    Candidate, Filter, Framework, Node, Placement, Score, WeightedScore, MAX_SCORE,
};
use std::sync::Arc;

struct Constant(&'static str, u32);
impl Score for Constant {
    fn name(&self) -> &'static str {
        self.0
    }
    fn score(&self, _: &EnvironmentSpec, _: &Candidate<'_>) -> Result<u32> {
        Ok(self.1)
    }
}
fn weighted(name: &'static str, value: u32, weight: u32) -> WeightedScore {
    WeightedScore::new(Arc::new(Constant(name, value)), weight).unwrap()
}
fn request() -> EnvironmentSpec {
    EnvironmentSpec {
        envd: None,
        run_policy: None,
        compatibility: None,
        runtime_profile: None,
        access: None,
        policy_access: None,
        snapshot_id: None,
        lifecycle: Default::default(),
        env: Default::default(),
        scheduling: Default::default(),
        id: "i".into(),
        tenant_id: "t".into(),
        image: "image".into(),
        runtime_class: "runsc".into(),
        priority: 0,
        resources: Resources {
            cpu_millis: 1,
            memory_bytes: 1,
            disk_bytes: 1,
        },
        execution: Default::default(),
    }
}
#[test]
fn invalid_profiles_and_out_of_range_scores_are_rejected() {
    assert!(WeightedScore::new(Arc::new(Constant("zero", 1)), 0).is_err());
    assert!(Framework::new(vec![], vec![weighted("", 1, 1)]).is_err());
    assert!(Framework::new(
        vec![],
        vec![weighted("duplicate", 1, 1), weighted("duplicate", 2, 2)]
    )
    .is_err());
    let framework = Framework::new(vec![], vec![weighted("bad", MAX_SCORE + 1, 1)]).unwrap();
    let request = request();
    let node = Node {
        runtime_classes: vec![
            "runsc".into(),
            "runc".into(),
            "firecracker".into(),
            "r".into(),
            "test-runtime".into(),
        ],
        labels: Default::default(),
        devices: vec![],
        id: "n".into(),
        capacity: request.resources,
        available: true,
    };
    assert!(matches!(
        framework.select(
            &request,
            [Candidate {
                prepared: None,
                devices: &[],
                snapshot: &Default::default(),
                node: &node,
                available: node.capacity
            }]
        ),
        Err(Error::Invalid(_))
    ));
}
#[test]
fn builtin_profile_exposes_actual_static_registration() {
    let framework = Framework::builtin(Placement::Pack);
    assert_eq!(
        framework.filter_names(),
        [
            "node-available",
            "resource-fit",
            "inline-access-fit",
            "runtime-fit",
            "device-fit",
            "node-affinity",
            "placement-groups",
            "environment-affinity",
            "topology-spread"
        ]
    );
    assert_eq!(
        framework.score_weights(),
        [
            ("placement-group-preference", 1),
            ("resource-balance", 1),
            ("node-preference", 1),
            ("environment-preference", 1),
            ("topology-preference", 1)
        ]
    );
}
#[test]
fn runtime_filter_rejects_unsupported_or_unreported_backend() {
    let request = request();
    let mut node = Node {
        id: "n".into(),
        capacity: request.resources,
        available: true,
        labels: Default::default(),
        devices: vec![],
        runtime_classes: vec!["runc".into()],
    };
    let snapshot = Default::default();
    let framework = Framework::builtin(Placement::Pack);
    let select = |node: &Node| {
        framework
            .select(
                &request,
                [Candidate {
                    node,
                    available: node.capacity,
                    devices: &[],
                    snapshot: &snapshot,
                    prepared: None,
                }],
            )
            .unwrap()
            .is_some()
    };
    assert!(!select(&node));
    node.runtime_classes = vec![];
    assert!(!select(&node));
    node.runtime_classes = vec!["runsc".into()];
    assert!(select(&node));
}
#[test]
fn policy_access_shares_rankings_but_requires_policy_capability() {
    let framework = Framework::builtin(Placement::Pack);
    let snapshot = Default::default();
    let mut request = request();
    request.resources.disk_bytes = 0;
    assert!(framework.supports_aggregation(&request, &snapshot));
    request.policy_access = Some(Default::default());
    assert!(
        framework.supports_aggregation(&request, &snapshot),
        "policy access shares the base ranking and is checked at selection time"
    );
    let mut node = Node {
        id: "n".into(),
        capacity: request.resources,
        available: true,
        labels: [(
            adx_core::scheduling::NODE_INLINE_ACCESS_LABEL.into(),
            "v1:runsc".into(),
        )]
        .into_iter()
        .collect(),
        devices: vec![],
        runtime_classes: vec!["runsc".into()],
    };
    let allows = |node: &Node| {
        framework
            .allows(
                &request,
                &Candidate {
                    node,
                    available: node.capacity,
                    devices: &[],
                    snapshot: &snapshot,
                    prepared: None,
                },
            )
            .unwrap()
    };
    assert!(!allows(&node));
    node.labels.insert(
        adx_core::scheduling::NODE_EGRESS_ACCESS_LABEL.into(),
        "v1:runsc".into(),
    );
    assert!(allows(&node));
}

#[test]
fn inline_access_fit_requires_the_policy_capability_for_policy_environments() {
    let mut request = request();
    request.policy_access = Some(Default::default());
    let snapshot = Default::default();
    let framework = Framework::builtin(Placement::Pack);
    let mut node = Node {
        id: "n".into(),
        capacity: request.resources,
        available: true,
        labels: [(
            adx_core::scheduling::NODE_INLINE_ACCESS_LABEL.into(),
            "v1:runsc".into(),
        )]
        .into_iter()
        .collect(),
        devices: vec![],
        runtime_classes: vec!["runsc".into()],
    };
    let select = |node: &Node| {
        framework
            .select(
                &request,
                [Candidate {
                    node,
                    available: node.capacity,
                    devices: &[],
                    snapshot: &snapshot,
                    prepared: None,
                }],
            )
            .unwrap()
            .is_some()
    };
    assert!(
        !select(&node),
        "a legacy inline-only node cannot host a policy-managed environment"
    );
    node.labels.insert(
        adx_core::scheduling::NODE_EGRESS_ACCESS_LABEL.into(),
        "v1:runsc".into(),
    );
    assert!(select(&node));
}

struct FailingFilter;
impl Filter for FailingFilter {
    fn name(&self) -> &'static str {
        "failing"
    }
    fn filter(&self, _: &EnvironmentSpec, _: &Candidate<'_>) -> Result<bool> {
        Err(Error::Unavailable("filter observation missing".into()))
    }
}
#[test]
fn filter_failure_is_an_error_not_an_eligible_candidate() {
    let request = request();
    let node = Node {
        runtime_classes: vec![
            "runsc".into(),
            "runc".into(),
            "firecracker".into(),
            "r".into(),
            "test-runtime".into(),
        ],
        labels: Default::default(),
        devices: vec![],
        id: "n".into(),
        capacity: request.resources,
        available: true,
    };
    let framework = Framework::new(vec![Arc::new(FailingFilter)], vec![]).unwrap();
    assert!(matches!(
        framework.select(
            &request,
            [Candidate {
                prepared: None,
                devices: &[],
                snapshot: &Default::default(),
                node: &node,
                available: node.capacity
            }]
        ),
        Err(Error::Unavailable(_))
    ));
}

#[test]
fn high_weights_accumulate_without_wrapping_and_zero_disk_is_supported() {
    let mut request = request();
    request.resources.disk_bytes = 0;
    let node = Node {
        runtime_classes: vec![
            "runsc".into(),
            "runc".into(),
            "firecracker".into(),
            "r".into(),
            "test-runtime".into(),
        ],
        labels: Default::default(),
        devices: vec![],
        id: "n".into(),
        capacity: request.resources,
        available: true,
    };
    let framework = Framework::new(
        vec![],
        vec![
            weighted("a", MAX_SCORE, u32::MAX),
            weighted("b", MAX_SCORE, u32::MAX),
        ],
    )
    .unwrap();
    assert_eq!(
        framework
            .select(
                &request,
                [Candidate {
                    prepared: None,
                    devices: &[],
                    snapshot: &Default::default(),
                    node: &node,
                    available: node.capacity
                }]
            )
            .unwrap(),
        Some("n")
    );
    for placement in [Placement::Pack, Placement::Spread] {
        assert_eq!(
            Framework::builtin(placement)
                .select(
                    &request,
                    [Candidate {
                        prepared: None,
                        devices: &[],
                        snapshot: &Default::default(),
                        node: &node,
                        available: node.capacity
                    }]
                )
                .unwrap(),
            Some("n")
        );
    }
}

#[test]
fn inline_access_shares_rankings_but_requires_a_capable_runtime() {
    use adx_core::scheduling::{NODE_INLINE_ACCESS_LABEL, NODE_INLINE_ACCESS_V1};

    let framework = Framework::builtin(Placement::Pack);
    let snapshot = Default::default();
    let mut spec = request();
    spec.resources.disk_bytes = 0;
    let mut node = Node {
        id: "n".into(),
        capacity: spec.resources,
        available: true,
        labels: Default::default(),
        devices: vec![],
        runtime_classes: vec!["runsc".into(), "runc".into()],
    };
    let allows = |spec: &EnvironmentSpec, node: &Node| {
        framework
            .allows(
                spec,
                &Candidate {
                    node,
                    available: node.capacity,
                    devices: &[],
                    snapshot: &snapshot,
                    prepared: None,
                },
            )
            .unwrap()
    };
    assert!(allows(&spec, &node));
    assert!(framework.supports_aggregation(&spec, &snapshot));
    spec.access = Some(Default::default());
    assert!(framework.supports_aggregation(&spec, &snapshot));
    assert!(!allows(&spec, &node));
    node.labels
        .insert(NODE_INLINE_ACCESS_LABEL.into(), "v0".into());
    assert!(!allows(&spec, &node));
    node.labels.insert(
        NODE_INLINE_ACCESS_LABEL.into(),
        NODE_INLINE_ACCESS_V1.into(),
    );
    assert!(allows(&spec, &node));
    spec.runtime_class = "runc".into();
    assert!(!allows(&spec, &node));
    node.labels
        .insert(NODE_INLINE_ACCESS_LABEL.into(), "v1:runc".into());
    assert!(allows(&spec, &node));
    spec.runtime_class = "runsc".into();
    assert!(!allows(&spec, &node));
    node.labels
        .insert(NODE_INLINE_ACCESS_LABEL.into(), "v1:runc,runsc".into());
    assert!(allows(&spec, &node));
    spec.runtime_class = "future".into();
    node.runtime_classes.push("future".into());
    assert!(!allows(&spec, &node));
    node.labels
        .insert(NODE_INLINE_ACCESS_LABEL.into(), "v1:future".into());
    assert!(allows(&spec, &node));
}
