use adx_agent_core::service_pool::Capacity;
#[test]
fn capacity_examples_and_inflight_idempotence() {
    for (ready, queued, free, pending, budget, expected) in [
        (0, 3, 0, 0, 6, 1),
        (1, 0, 0, 0, 5, 0),
        (1, 1, 0, 0, 5, 1),
        (1, 9, 0, 1, 4, 2),
        (1, 5, 2, 0, 5, 1),
        (6, 5, 0, 0, 0, 0),
    ] {
        let mut snapshot = Capacity {
            ready,
            queued,
            free,
            pending,
        };
        let add = snapshot.additional(1, 4).min(budget);
        assert_eq!(add, expected);
        snapshot.pending += add;
        assert_eq!(snapshot.additional(1, 4).min(budget - add), 0);
    }
}
