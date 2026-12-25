use adx_core::admission::{PoolRelief, ReliefAction::*};

#[test]
fn reclaim_then_recheck_then_pause_only_a_waiting_call() {
    let mut pool = PoolRelief::default();
    assert_eq!(pool.sample(10, 89, 100, true), Reclaim);
    assert_eq!(pool.sample(10, 89, 100, true), Hold);
    assert_eq!(pool.sample(120, 89, 100, true), Hold);
    assert_eq!(pool.sample(225, 89, 100, false), Hold);
    assert_eq!(pool.sample(350, 89, 100, true), Checkpoint);
    assert_eq!(pool.sample(450, 89, 100, true), Hold);
    assert_eq!(pool.sample(555, 72, 100, true), Open);
    assert_eq!(pool.sample(666, 89, 100, true), Reclaim);
    assert_eq!(pool.sample(900, 74, 100, true), Open);
}
#[test]
fn fail_closed_on_bad_capacity_and_restart_after_stale_samples() {
    let mut pool = PoolRelief::default();
    assert_eq!(pool.sample(10, 0, 0, true), Hold);
    assert_eq!(pool.sample(220, 90, 100, true), Reclaim);
    assert_eq!(pool.sample(210, 90, 100, true), Hold);
    assert_eq!(pool.sample(3000, 90, 100, true), Reclaim);
}
