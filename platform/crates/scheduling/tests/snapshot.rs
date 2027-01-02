use adx_core::{scheduling::*, EnvironmentSpec, Resources};
use adx_scheduling::{PlacedEnvironment, Snapshot};
use std::sync::Arc;
fn placed(id: &str, tenant: &str, labels: &[(&str, &str)]) -> PlacedEnvironment {
    PlacedEnvironment {
        node_id: "n".into(),
        shard_id: 0,
        spec: EnvironmentSpec {
            envd: None,
            run_policy: None,
            compatibility: None,
            runtime_profile: None,
            access: None,
            snapshot_id: None,
            lifecycle: Default::default(),
            env: Default::default(),
            id: id.into(),
            tenant_id: tenant.into(),
            image: "i".into(),
            runtime_class: "r".into(),
            priority: 0,
            resources: Resources {
                cpu_millis: 1,
                memory_bytes: 1,
                disk_bytes: 0,
            },
            scheduling: SchedulingPolicy {
                labels: labels
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect(),
                ..Default::default()
            },
            execution: Default::default(),
        },
    }
}
#[test]
fn indexes_match_full_scan_across_replacement_release_and_negative_selectors() {
    let mut s = Snapshot::default();
    for i in 0..200 {
        s.place(placed(
            &format!("i{i}"),
            if i % 2 == 0 { "a" } else { "b" },
            if i % 3 == 0 {
                &[("app", "worker")]
            } else {
                &[]
            },
        ));
    }
    let old = s.clone();
    for i in 0..100 {
        s.remove(&format!("i{i}"));
    }
    let replacement = Arc::new(placed("i150", "b", &[("app", "other")]));
    s.place_shared(Arc::clone(&replacement));
    assert!(Arc::ptr_eq(&s.environments()["i150"], &replacement));
    assert_eq!(old.environments()["i150"].spec.tenant_id, "a");
    for snapshot in [&old, &s] {
        for tenant in ["a", "b", "missing"] {
            for selector in [
                LabelSelector::default(),
                LabelSelector {
                    match_labels: [("app".into(), "worker".into())].into(),
                    ..Default::default()
                },
                LabelSelector {
                    expressions: vec![LabelRequirement {
                        key: "app".into(),
                        op: SelectorOp::NotIn,
                        values: vec!["worker".into()],
                    }],
                    ..Default::default()
                },
            ] {
                let indexed: Vec<_> = snapshot
                    .matching(tenant, &selector)
                    .map(|p| p.spec.id.clone())
                    .collect();
                let scan: Vec<_> = snapshot
                    .environments()
                    .values()
                    .filter(|p| {
                        p.spec.tenant_id == tenant && selector.matches(&p.spec.scheduling.labels)
                    })
                    .map(|p| p.spec.id.clone())
                    .collect();
                assert_eq!(indexed, scan);
            }
        }
    }
    assert_eq!(old.environments().len(), 200);
    assert_eq!(s.environments().len(), 100);
}

fn image_nodes<'a>(s: &'a Snapshot, request: &EnvironmentSpec) -> Vec<&'a str> {
    s.image_peers(request, 0)
        .into_iter()
        .flat_map(|peers| peers.nodes())
        .collect()
}

#[test]
fn rootfs_is_an_internal_label_with_snapshot_and_release_semantics() {
    let mut s = Snapshot::with_image_affinity(true);
    let mut first = placed("first", "t", &[]);
    first.node_id = "a".into();
    let second = placed("second", "t", &[("adx.io/rootfs-image", "other")]);
    let mut spoof = placed("spoof", "t", &[("adx.io/rootfs-image", "i")]);
    spoof.spec.image = "other".into();
    spoof.node_id = "spoof".into();
    s.place(first.clone());
    s.place(second);
    s.place(spoof);
    s.place(placed("another", "tenant2", &[]));
    let old = s.clone();
    assert_eq!(image_nodes(&old, &first.spec), ["a", "n"]);
    let selector = LabelSelector {
        match_labels: [("adx.io/rootfs-image".into(), "i".into())].into(),
        ..Default::default()
    };
    assert_eq!(s.matching("t", &selector).next().unwrap().spec.id, "spoof");
    s.remove("second");
    assert_eq!(image_nodes(&s, &first.spec), ["a"]);
    let mut changed = first.clone();
    changed.spec.image = "other".into();
    s.place(changed);
    assert!(image_nodes(&s, &first.spec).is_empty());
    assert_eq!(image_nodes(&old, &first.spec), ["a", "n"]);
    let mut disabled = Snapshot::default();
    disabled.place(first.clone());
    assert!(image_nodes(&disabled, &first.spec).is_empty());
}

#[test]
fn exact_placement_group_and_rootfs_agree_across_node_moves_and_last_release() {
    use adx_scheduling::query::Prepared;
    let mut s = Snapshot::with_image_affinity(true);
    let mut r = placed("request", "t", &[]).spec;
    let selector = LabelSelector {
        match_labels: [("app".into(), "worker".into())].into(),
        ..Default::default()
    };
    r.scheduling.placement_groups.push(PlacementGroup {
        target: PlacementTarget::Environment,
        terms: vec![WeightedSelector {
            selector: selector.clone(),
            weight: 1,
        }],
        required: true,
        anti: false,
        ordered: false,
    });
    let mut other = placed("other", "t", &[]);
    other.spec.image = "different".into();
    s.place(other);
    for (id, node, expected) in [
        ("one", Some("b"), vec!["b"]),
        ("two", Some("b"), vec!["b"]),
        ("one", Some("a"), vec!["a", "b"]),
        ("two", None, vec!["a"]),
        ("one", None, vec![]),
    ] {
        if let Some(node) = node {
            let mut peer = placed(id, "t", &[("app", "worker")]);
            peer.node_id = node.into();
            s.place(peer);
        } else {
            s.remove(id);
        }
        let nodes = image_nodes(&s, &r);
        assert_eq!(nodes, expected);
        let query = Prepared::new(&r, &s);
        assert!(query.groups[0][0].iter().map(String::as_str).eq(nodes));
        let mut ids = s
            .matching("t", &selector)
            .map(|p| p.spec.id.as_str())
            .collect::<Vec<_>>();
        ids.sort_unstable();
        let scan = s
            .environments()
            .values()
            .filter(|p| selector.matches(&p.spec.scheduling.labels))
            .map(|p| p.spec.id.as_str())
            .collect::<Vec<_>>();
        assert_eq!(ids, scan);
    }
}
