use adx_agent_core::service_pool::{
    allocate_service_demands, LoadObservation, ResizeWindow, ScaleDirection,
};
use std::collections::BTreeMap;

#[test]
fn demand_allocation_preserves_version_floors_and_weights_excess_demand() {
    let floor = BTreeMap::from([("7".into(), 2), ("8".into(), 1)]);
    let demand = BTreeMap::from([("7".into(), 5), ("8".into(), 3)]);
    assert_eq!(
        allocate_service_demands(&floor, &demand, 6),
        [("7".into(), 4), ("8".into(), 2)].into()
    );
}

#[test]
fn autoscale_windows_require_consecutive_fresh_evidence() {
    let mut out = ResizeWindow::default();
    let mut input = ResizeWindow::default();
    let targets = BTreeMap::from([("7".into(), 2)]);
    let sample = |observed_at_ms, demand, complete| LoadObservation {
        observed_at_ms,
        demand: BTreeMap::from([("7".into(), demand)]),
        complete,
    };
    assert!(out
        .include(
            &sample(1000, 4, false),
            &targets,
            ScaleDirection::Out,
            1000,
            2000
        )
        .is_none());
    assert!(out
        .include(
            &sample(2000, 3, false),
            &targets,
            ScaleDirection::Out,
            1000,
            2000
        )
        .is_none());
    assert_eq!(
        out.include(
            &sample(3000, 5, false),
            &targets,
            ScaleDirection::Out,
            1000,
            2000
        ),
        Some(BTreeMap::from([("7".into(), 3)]))
    );
    for time in [1000, 2000, 3000, 4000] {
        assert!(input
            .include(
                &sample(time, 1, false),
                &targets,
                ScaleDirection::In,
                1000,
                2000
            )
            .is_none());
    }
    assert!(input
        .include(
            &sample(5000, 1, true),
            &targets,
            ScaleDirection::In,
            1000,
            2000
        )
        .is_none());
    assert!(input
        .include(
            &sample(8000, 1, true),
            &targets,
            ScaleDirection::In,
            1000,
            2000
        )
        .is_none());
    assert!(input
        .include(
            &sample(9000, 1, true),
            &targets,
            ScaleDirection::In,
            1000,
            2000
        )
        .is_none());
    assert_eq!(
        input.include(
            &sample(10000, 1, true),
            &targets,
            ScaleDirection::In,
            1000,
            2000
        ),
        Some(BTreeMap::from([("7".into(), 1)]))
    );
}
