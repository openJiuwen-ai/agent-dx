//! Future layout guards complement the default-debug end-to-end stack regression.
use super::*;
use std::{future::Future, mem::size_of};

// The factory is deliberately never called: layout checks need neither a live
// Redis connection nor unsafe/fabricated references. Returning a future from
// it still instantiates the concrete async state machine's complete layout.
fn future_size<Input, F: Future>(_: impl FnOnce(Input) -> F) -> usize {
    size_of::<F>()
}

#[test]
fn creation_future_layouts_leave_room_on_the_default_thread_stack() {
    type Deadline = adx_transport::deadline::Deadline;
    type AttemptInput = (
        &'static CoordinatorRpc,
        &'static mut Option<EnvironmentSpec>,
        Deadline,
    );
    let sizes = [
        (
            "create_from_request",
            future_size(|rpc: &'static CoordinatorRpc| {
                rpc.create_from_request(pb::CreateEnvironmentRequest::default())
            }),
        ),
        (
            "create_attempt",
            future_size(|(rpc, prepared, deadline): AttemptInput| {
                rpc.create_attempt(
                    pb::EnvironmentSpec::default(),
                    prepared,
                    Duration::from_secs(1).into(),
                    deadline,
                    String::new(),
                )
            }),
        ),
        (
            "create_attempt_inner",
            future_size(|(rpc, prepared, deadline): AttemptInput| {
                rpc.create_attempt_inner(
                    pb::EnvironmentSpec::default(),
                    prepared,
                    Duration::from_secs(1).into(),
                    deadline,
                    String::new(),
                    Arc::new(ScheduleStats::default()),
                )
            }),
        ),
        (
            "node_service_client.create_environment",
            future_size(
                |client: &'static mut pb::node_service_client::NodeServiceClient<Channel>| {
                    client.create_environment(pb::StartAssignedEnvironmentRequest::default())
                },
            ),
        ),
        (
            "session.publish_existing",
            future_size(|(session, record): (&'static Session, EnvironmentRecord)| {
                session.publish_existing(record, "request")
            }),
        ),
        (
            "session.reserve_with_request",
            future_size(
                |(session, spec, assignment): (
                    &'static Session,
                    EnvironmentSpec,
                    adx_core::Assignment,
                )| session.reserve_with_request(spec, assignment, "request"),
            ),
        ),
        (
            "state.drive",
            future_size(|state: &'static mut State| state.drive()),
        ),
        (
            "inner.recovered_state",
            future_size(|owner: &'static Arc<Inner>| owner.recovered_state()),
        ),
    ];
    // Several nested constructor/poll temporaries can coexist in debug builds.
    // This layout budget is a guardrail, not proof of the runtime stack bound;
    // the unchanged central-create replay test must also pass with default
    // debug settings and RUST_MIN_STACK absent.
    for (name, bytes) in sizes {
        eprintln!("creation future layout: {name} = {bytes} bytes");
    }
    for (name, bytes) in sizes {
        assert!(bytes <= 64 * 1024, "{name} future is {bytes} bytes");
    }
}

#[test]
fn maintenance_future_layouts_leave_room_for_node_rpc_and_ack_replay() {
    // Snapshot GC runs inside an already active control RPC runtime. Keep the
    // page driver small even when a deletion spans both a node ACK and a CAS.
    let bytes = future_size(|rpc: &'static CoordinatorRpc| rpc.collect_snapshots());
    eprintln!("maintenance future layout: collect_snapshots = {bytes} bytes");
    assert!(bytes <= 8 * 1024, "Snapshot GC future is {bytes} bytes");
}
