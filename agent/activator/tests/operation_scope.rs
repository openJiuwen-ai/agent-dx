use adx_activator::{in_flight_operations, OperationScope};

#[test]
fn default_scope_tracks_operations_until_each_guard_is_dropped() {
    assert_eq!(in_flight_operations(), 0);
    let first: OperationScope = Default::default();
    assert_eq!(in_flight_operations(), 1);
    let second = OperationScope::new();
    assert_eq!(in_flight_operations(), 2);
    drop(first);
    assert_eq!(in_flight_operations(), 1);
    drop(second);
    assert_eq!(in_flight_operations(), 0);
}
