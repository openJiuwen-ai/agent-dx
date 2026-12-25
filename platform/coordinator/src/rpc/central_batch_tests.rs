use super::*;

fn spec(id: &str) -> EnvironmentSpec {
    serde_json::from_value(serde_json::json!({
        "id":id, "tenant_id":"tenant", "image":"image",
        "runtime_class":"runsc", "priority":0,
        "resources":{"cpu_millis":1,"memory_bytes":1,"disk_bytes":0}
    }))
    .unwrap()
}

async fn fixture() -> (cancellation_test_redis::Redis, CoordinatorRpc) {
    fixture_for(Placement::Pack).await
}

async fn fixture_for(placement: Placement) -> (cancellation_test_redis::Redis, CoordinatorRpc) {
    let redis = cancellation_test_redis::Redis::new().await;
    let session = redis.store().await.begin(1).await.unwrap();
    let rpc = CoordinatorRpc::new(
        session,
        placement,
        Peers::network(),
        RpcClient::network(Principal::Coordinator),
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    (redis, rpc)
}

fn admission(spec: EnvironmentSpec, timeout: Duration) -> Admission {
    Admission {
        spec,
        request_id: "request".into(),
        queue_timeout: timeout,
        deadline: adx_transport::deadline::Deadline::after(Duration::from_secs(5)).unwrap(),
        stats: Arc::new(ScheduleStats::default()),
    }
}

type Response =
    std::result::Result<(Option<tokio::time::Instant>, Option<create_dispatch::Plan>), Status>;

fn submit(
    rpc: &CoordinatorRpc,
    spec: EnvironmentSpec,
    timeout: Duration,
) -> tokio::task::JoinHandle<Response> {
    let rpc = rpc.clone();
    tokio::spawn(async move {
        let guard = rpc.create_guard(format!("publication:{}", spec.id)).await;
        rpc.0.batch_admit(admission(spec, timeout), guard).await
    })
}

async fn queued(rpc: &CoordinatorRpc, id: &str, expected: bool) {
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if rpc.0.state.lock().await.specs.contains_key(id) == expected {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

async fn register(rpc: &CoordinatorRpc, count: u64) {
    register_with_labels(rpc, count, Default::default()).await;
}

async fn register_with_labels(
    rpc: &CoordinatorRpc,
    count: u64,
    labels: std::collections::BTreeMap<String, String>,
) {
    register_resources(rpc, count, count, labels).await;
}

async fn register_resources(
    rpc: &CoordinatorRpc,
    cpu_millis: u64,
    memory_bytes: u64,
    labels: std::collections::BTreeMap<String, String>,
) {
    let node = Node {
        id: "node".into(),
        capacity: adx_core::Resources {
            cpu_millis,
            memory_bytes,
            disk_bytes: 0,
        },
        available: true,
        labels,
        devices: vec![],
        runtime_classes: vec!["runsc".into()],
    };
    let stored = rpc
        .0
        .session
        .register_session(
            node.clone(),
            "127.0.0.1:1".into(),
            "127.0.0.1:2".into(),
            Some(NodeSession {
                id: "boot".into(),
                sequence: 1,
                routable: true,
            }),
        )
        .await
        .unwrap();
    let mut state = rpc.0.state.lock().await;
    state.scheduler.register(node).unwrap();
    state.nodes.insert("node".into(), stored);
    state.live.insert(
        "node".into(),
        LiveNode {
            expired: false,
            session: "boot".into(),
            sequence: 1,
            last_seen: tokio::time::Instant::now(),
            inspected: true,
            report: pb::RegisterNodeRequest::default(),
            create_channel: Default::default(),
        },
    );
    drop(state);
    rpc.0.changed.notify_waiters();
}

#[path = "central_batch_tests/admission_wake.rs"]
mod admission_wake;

#[tokio::test]
#[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
async fn actor_waits_for_capacity_without_holding_publication_guard() {
    let (_redis, rpc) = fixture().await;
    let request = submit(&rpc, spec("waiting"), Duration::from_secs(4));
    queued(&rpc, "waiting", true).await;
    assert!(!request.is_finished());
    let publication = tokio::time::timeout(
        Duration::from_secs(1),
        rpc.create_guard("publication:waiting".into()),
    )
    .await
    .expect("pending actor must let commit/delete acquire publication guard");
    drop(publication);
    register(&rpc, 1).await;
    let (deadline, plan) = request.await.unwrap().unwrap();
    assert!(deadline.is_some());
    assert_eq!(plan.unwrap().stored.assignment.environment_id, "waiting");
}

#[tokio::test]
#[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
async fn actor_continues_across_multiple_rounds_after_capacity_notification() {
    let (_redis, rpc) = fixture().await;
    let mut requests = Vec::new();
    for index in 0..130 {
        requests.push(submit(
            &rpc,
            spec(&format!("queued-{index}")),
            Duration::from_secs(4),
        ));
    }
    for index in 0..130 {
        queued(&rpc, &format!("queued-{index}"), true).await;
    }
    register(&rpc, 130).await;
    let mut assigned = BTreeSet::new();
    for request in requests {
        let (_, plan) = request.await.unwrap().unwrap();
        assert!(assigned.insert(plan.unwrap().stored.assignment.environment_id.clone()));
    }
    assert_eq!(assigned.len(), 130);
    assert_eq!(rpc.0.state.lock().await.scheduler.pending(0).unwrap(), 0);
}

#[tokio::test]
#[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
async fn assigned_reservation_carries_the_create_time_access_authority() {
    let (_redis, rpc) = fixture().await;
    let spec: EnvironmentSpec = serde_json::from_value(serde_json::json!({
        "id":"batch-access","tenant_id":"tenant","image":"image",
        "runtime_class":"runsc","priority":0,
        "resources":{"cpu_millis":1,"memory_bytes":1,"disk_bytes":0},
        "access":{"inlinePolicy":{"rules":[{"match":{"scheme":"http","host":"api.example.com","port":80}}]}}
    }))
    .unwrap();
    let request = submit(&rpc, spec.clone(), Duration::from_secs(4));
    queued(&rpc, "batch-access", true).await;
    register_with_labels(
        &rpc,
        1,
        [(
            adx_core::scheduling::NODE_INLINE_ACCESS_LABEL.into(),
            adx_core::scheduling::NODE_INLINE_ACCESS_V1.into(),
        )]
        .into(),
    )
    .await;
    let (_, plan) = request.await.unwrap().unwrap();
    let stored = plan.unwrap().stored;
    assert_eq!(stored.spec.access, spec.access);
    assert!(stored.spec.access.is_some());
}

#[tokio::test]
#[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
async fn actor_cancellation_wakes_and_removes_unassigned_request() {
    let (_redis, rpc) = fixture().await;
    let request = submit(&rpc, spec("cancelled"), Duration::from_secs(4));
    queued(&rpc, "cancelled", true).await;
    request.abort();
    assert!(matches!(request.await, Err(error) if error.is_cancelled()));
    queued(&rpc, "cancelled", false).await;
    register(&rpc, 1).await;
    let state = rpc.0.state.lock().await;
    assert_eq!(state.scheduler.pending(0).unwrap(), 0);
    assert_eq!(
        state.scheduler.node_resources("node").unwrap().1,
        spec("cancelled").resources
    );
    assert!(!state.lifecycle.environments.contains_key("cancelled"));
    assert!(!state.lifecycle.requests.contains_key("cancelled"));
}

#[tokio::test]
#[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
async fn actor_expiry_only_reports_never_after_confirmed_queue_cancellation() {
    let (_redis, rpc) = fixture().await;
    let error = match submit(&rpc, spec("expired"), Duration::from_millis(100))
        .await
        .unwrap()
    {
        Err(error) => error,
        Ok(_) => panic!("no capacity must expire"),
    };
    assert_eq!(error.code(), tonic::Code::DeadlineExceeded);
    assert!(adx_protocol::scheduling_failure(&error).is_some());
    let state = rpc.0.state.lock().await;
    assert!(!state.specs.contains_key("expired"));
    assert_eq!(state.scheduler.pending(0).unwrap(), 0);
}

#[tokio::test]
#[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
async fn actor_duplicate_id_falls_back_without_overwriting_original_ticket() {
    let (_redis, rpc) = fixture().await;
    let first = submit(&rpc, spec("same-id"), Duration::from_secs(4));
    queued(&rpc, "same-id", true).await;
    let duplicate = submit(&rpc, spec("same-id"), Duration::from_secs(4));
    let (deadline, plan) = duplicate.await.unwrap().unwrap();
    assert!(deadline.is_none());
    assert!(plan.is_none());
    assert_eq!(rpc.0.state.lock().await.scheduler.pending(0).unwrap(), 1);
    register(&rpc, 1).await;
    assert!(first.await.unwrap().unwrap().1.is_some());
}

#[tokio::test]
#[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
async fn actor_foreign_pending_path_returns_original_deadline_to_generic_driver() {
    let (_redis, rpc) = fixture().await;
    {
        let mut state = rpc.0.state.lock().await;
        let special = spec("special-path");
        state.scheduler.submit(special.clone()).unwrap();
        state.specs.insert(special.id.clone(), special);
    }
    let (deadline, plan) = submit(&rpc, spec("ordinary"), Duration::from_secs(4))
        .await
        .unwrap()
        .unwrap();
    assert!(deadline.is_some());
    assert!(plan.is_none());
    let state = rpc.0.state.lock().await;
    assert_eq!(state.scheduling_deadlines["ordinary"], deadline.unwrap());
    assert_eq!(state.scheduler.pending(0).unwrap(), 2);
}

#[tokio::test]
#[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
async fn actor_input_wait_does_not_renew_queue_deadline() {
    let (_redis, rpc) = fixture().await;
    let state = rpc.0.state.lock().await;
    let (started, start) = oneshot::channel();
    let request = tokio::spawn({
        let rpc = rpc.clone();
        async move {
            let guard = rpc.create_guard("publication:input-expired".into()).await;
            started.send(()).unwrap();
            rpc.0
                .batch_admit(
                    admission(spec("input-expired"), Duration::from_millis(50)),
                    guard,
                )
                .await
        }
    });
    start.await.unwrap();
    tokio::time::sleep(Duration::from_millis(75)).await;
    drop(state);
    let error = match request.await.unwrap() {
        Err(error) => error,
        Ok(_) => panic!("input deadline must not be renewed"),
    };
    assert_eq!(error.code(), tonic::Code::DeadlineExceeded);
    assert!(adx_protocol::scheduling_failure(&error).is_none());
    assert!(!rpc.0.state.lock().await.specs.contains_key("input-expired"));
}

#[tokio::test]
#[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
async fn actor_multiple_shards_stay_on_generic_path() {
    let (_redis, rpc) = fixture().await;
    rpc.0.state.lock().await.scheduler = Coordinator::new(2, Placement::Pack).unwrap();
    let (deadline, plan) = submit(&rpc, spec("multi-shard"), Duration::from_secs(4))
        .await
        .unwrap()
        .unwrap();
    assert!(deadline.is_none());
    assert!(plan.is_none());
    assert!(!rpc.0.state.lock().await.specs.contains_key("multi-shard"));
}

fn completed(spec: EnvironmentSpec) -> StoredEnvironment {
    let (reply, _result) = oneshot::channel();
    let ticket = Ticket {
        wait: None,
        spec,
        creation: CreationSummary::new("old-request").unwrap(),
        deadline: tokio::time::Instant::now() + Duration::from_secs(4),
        stats: Arc::new(ScheduleStats::default()),
        reply,
    };
    let mut stored = fresh_reservation(
        &ticket,
        adx_core::Assignment {
            environment_id: ticket.spec.id.clone(),
            node_id: "node".into(),
            shard_id: 0,
            generation: 1,
            devices: vec![],
        },
    );
    let mut record = stored.effective_record();
    record.state = EnvironmentState::Running;
    stored.result = Some(record);
    stored
}

#[tokio::test]
#[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
async fn actor_authoritative_miss_clears_old_completed_directory_before_releasing_guard() {
    let (_redis, rpc) = fixture().await;
    let old = completed(spec("stale-directory"));
    {
        let mut state = rpc.0.state.lock().await;
        state.specs.insert(old.spec.id.clone(), old.spec.clone());
        state
            .lifecycle
            .environments
            .insert(old.spec.id.clone(), old);
    }
    let request = submit(&rpc, spec("stale-directory"), Duration::from_secs(4));
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let state = rpc.0.state.lock().await;
            if state.scheduling_deadlines.contains_key("stale-directory") {
                assert!(!state.lifecycle.environments.contains_key("stale-directory"));
                break;
            }
            drop(state);
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    register(&rpc, 1).await;
    assert!(request.await.unwrap().unwrap().1.is_some());
}

#[tokio::test]
#[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
async fn actor_preserves_completed_publication_that_arrived_after_admission() {
    let (_redis, rpc) = fixture().await;
    let request = submit(&rpc, spec("published"), Duration::from_secs(4));
    queued(&rpc, "published", true).await;
    let stored = completed(spec("published"));
    {
        let state = rpc.0.state.lock().await;
        state
            .lifecycle
            .environments
            .insert(stored.spec.id.clone(), stored.clone());
    }
    rpc.0.changed.notify_waiters();
    let (deadline, plan) = request.await.unwrap().unwrap();
    assert!(deadline.is_some());
    assert!(plan.is_none());
    assert_eq!(
        rpc.0
            .state
            .lock()
            .await
            .lifecycle
            .environments
            .get("published")
            .unwrap()
            .as_ref(),
        &stored
    );
}

fn queued_ticket(
    id: &str,
    deadline: tokio::time::Instant,
) -> (Ticket, oneshot::Receiver<AdmissionResult>) {
    let (reply, receiver) = oneshot::channel();
    (
        Ticket {
            wait: None,
            spec: spec(id),
            creation: CreationSummary::new(id).unwrap(),
            deadline,
            stats: Arc::new(ScheduleStats::default()),
            reply,
        },
        receiver,
    )
}

#[test]
fn rotating_candidate_budget_reaches_the_tail_during_continuous_arrivals() {
    let mut pending = Tickets::default();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    let mut receivers = Vec::new();
    for index in 0..4096 {
        let (ticket, receiver) = queued_ticket(&format!("original-{index:05}"), deadline);
        pending.insert(ticket);
        receivers.push(receiver);
    }
    let mut seen = BTreeSet::new();
    for turn in 0..128 {
        let candidates = pending.candidates();
        assert!(candidates.len() <= MAX_CHECKS);
        // Emulate an early time-budget return: only the first candidate was
        // actually inspected. Unvisited candidates must not be skipped.
        let id = candidates.first().unwrap();
        pending.after = Some(id.clone());
        pending.remaining -= 1;
        assert!(seen.insert(id.clone()));
        let (ticket, receiver) = queued_ticket(&format!("arrival-{turn:05}"), deadline);
        pending.insert(ticket);
        receivers.push(receiver);
    }
    assert!(seen.contains("original-00127"));
    assert_eq!(pending.next_deadline(), Some(deadline));
}

#[tokio::test]
#[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
async fn external_reservation_does_not_evict_the_remaining_batch() {
    let (_redis, rpc) = fixture().await;
    register(&rpc, 8).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let mut pending = Tickets::default();
    let mut replies = Vec::new();
    let mut state = rpc.0.state.lock().await;
    for i in 0..1000 {
        let (ticket, reply) = queued_ticket(&format!("batch-{i}"), deadline);
        assert!(admit(&mut state, &ticket).unwrap());
        pending.insert(ticket);
        replies.push(reply);
    }
    assert!(exclusively_owned(&state, &pending));
    // Another driver has reserved work but has not published its result.
    for _ in 0..2 {
        state.scheduler.schedule(0).unwrap().unwrap();
    }
    assert_eq!(state.scheduler.pending(0), Ok(998));
    assert!(
        exclusively_owned(&state, &pending),
        "evicted surviving tickets"
    );
    assert_eq!(pending.next_deadline(), Some(deadline));
    state.scheduler.submit(spec("foreign")).unwrap();
    assert_eq!(state.scheduler.pending(0), Ok(999));
    assert!(!exclusively_owned(&state, &pending));
    assert!(state.scheduler.cancel_pending("foreign"));
    assert!(exclusively_owned(&state, &pending));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
async fn mass_unassigned_cleanup_yields_state_to_heartbeat_and_unrelated_delete() {
    const BACKLOG: usize = 4096;
    let (_redis, rpc) = fixture().await;
    register(&rpc, 1).await;
    let mut pending = Tickets::default();
    let mut expiry_receivers = Vec::new();
    let expired = tokio::time::Instant::now() - Duration::from_secs(1);
    {
        let mut state = rpc.0.state.lock().await;
        // Consume the only Worker's capacity; none of the backlog can be
        // assigned. The reservation remains held throughout cancellation.
        let occupied = spec("occupied");
        state.scheduler.submit(occupied.clone()).unwrap();
        state.scheduler.schedule(0).unwrap().unwrap();
        let unrelated = completed(spec("unrelated-delete"));
        state.remember_environment(unrelated);
        for index in 0..BACKLOG {
            let (ticket, receiver) = queued_ticket(&format!("cleanup-{index:05}"), expired);
            assert!(admit(&mut state, &ticket).unwrap());
            pending.insert(ticket);
            if index % 256 == 0 {
                expiry_receivers.push(receiver);
            } else {
                drop(receiver);
            }
        }
    }
    let remaining = Arc::new(std::sync::atomic::AtomicUsize::new(BACKLOG));
    let barrier = Arc::new(tokio::sync::Barrier::new(3));
    let heartbeat = tokio::spawn({
        let rpc = rpc.clone();
        let barrier = barrier.clone();
        let remaining = remaining.clone();
        async move {
            barrier.wait().await;
            let mut state = rpc.0.state.lock().await;
            state.live.get_mut("node").unwrap().last_seen = tokio::time::Instant::now();
            remaining.load(Ordering::Relaxed)
        }
    });
    let delete = tokio::spawn({
        let rpc = rpc.clone();
        let barrier = barrier.clone();
        let remaining = remaining.clone();
        async move {
            barrier.wait().await;
            let mut state = rpc.0.state.lock().await;
            let retired = state.forget_committed_delete("unrelated-delete");
            let observed = remaining.load(Ordering::Relaxed);
            drop(state);
            drop(retired);
            observed
        }
    });
    let mut lock_samples = Vec::new();
    let mut max_checks = 0;
    let mut total_checks = 0;
    let mut rounds = 0;
    while !pending.is_empty() {
        let candidates = pending.candidates();
        assert!(candidates.len() <= MAX_CHECKS);
        let mut completed = Vec::new();
        let mut state = rpc.0.state.lock().await;
        let acquired = std::time::Instant::now();
        let checked = collect_ready(
            &rpc.0,
            &mut state,
            &mut pending,
            &candidates,
            &mut completed,
        );
        lock_samples.push(acquired.elapsed().as_secs_f64() * 1e6);
        drop(state);
        max_checks = max_checks.max(checked);
        total_checks += checked;
        remaining.store(pending.len(), Ordering::Relaxed);
        for (ticket, resolution) in completed {
            resolution.respond(ticket);
        }
        rounds += 1;
        if rounds == 1 {
            assert!(
                !pending.is_empty(),
                "a lock turn must not drain the backlog"
            );
            barrier.wait().await;
        }
        tokio::task::yield_now().await;
    }
    assert!(
        heartbeat.await.unwrap() > 0,
        "heartbeat must progress before cleanup finishes"
    );
    assert!(
        delete.await.unwrap() > 0,
        "unrelated deletion must progress before cleanup finishes"
    );
    assert!(max_checks <= MAX_CHECKS);
    assert_eq!(
        total_checks, BACKLOG,
        "cleanup must not repeatedly scan surviving entries"
    );
    for receiver in expiry_receivers {
        let error = match receiver.await.unwrap() {
            Err(error) => error,
            Ok(_) => panic!("confirmed expired requests must return a scheduling deadline"),
        };
        assert!(adx_protocol::scheduling_failure(&error).is_some());
    }
    let state = rpc.0.state.lock().await;
    assert_eq!(state.scheduler.pending(0).unwrap(), 0);
    assert!(!state
        .lifecycle
        .environments
        .contains_key("unrelated-delete"));
    assert_eq!(
        state.scheduler.node_resources("node").unwrap().1.cpu_millis,
        0
    );
    drop(state);
    lock_samples.sort_by(f64::total_cmp);
    let n = lock_samples.len();
    eprintln!(
        "CENTRAL_CLEANUP_BUDGET {}",
        serde_json::json!({
            "backlog": BACKLOG, "rounds": rounds, "checks": total_checks,
            "max_checks_per_lock": max_checks, "n": n,
            "mean_held_us": lock_samples.iter().sum::<f64>() / n as f64,
            "p95_held_us": lock_samples[(n * 95).div_ceil(100) - 1],
            "p99_held_us": lock_samples[(n * 99).div_ceil(100) - 1],
            "max_held_us": lock_samples[n - 1],
            "endpoint": "State acquired through collect_ready return; excludes unlock/replies",
            "remaining_gap": "one shared metadata/ledger handle capture per lock turn is linear in Worker count; framework/constraint diagnosis runs after unlock"
        })
    );
}

struct UnlockedDiagnosticFilter {
    owner: std::sync::Weak<Inner>,
    calls: Arc<std::sync::atomic::AtomicUsize>,
}

impl adx_scheduling::Filter for UnlockedDiagnosticFilter {
    fn name(&self) -> &'static str {
        "unlocked_diagnostic_probe"
    }

    fn filter(
        &self,
        _spec: &EnvironmentSpec,
        _candidate: &adx_scheduling::Candidate<'_>,
    ) -> Result<bool> {
        let owner = self.owner.upgrade().unwrap();
        assert!(
            owner.state.try_lock().is_ok(),
            "failure filters must execute after State unlock"
        );
        self.calls.fetch_add(1, Ordering::Relaxed);
        Ok(false)
    }
}

#[tokio::test]
#[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
async fn live_expiry_runs_worker_filters_after_state_unlock_and_exact_cancellation() {
    let (_redis, rpc) = fixture().await;
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let framework = adx_scheduling::Framework::new(
        vec![Arc::new(UnlockedDiagnosticFilter {
            owner: Arc::downgrade(&rpc.0),
            calls: calls.clone(),
        })],
        vec![],
    )
    .unwrap();
    rpc.0.state.lock().await.scheduler = Coordinator::with_framework(1, framework).unwrap();
    register(&rpc, 1).await;
    let (ticket, receiver) = queued_ticket(
        "diagnostic-expiry",
        tokio::time::Instant::now() - Duration::from_secs(1),
    );
    let mut pending = Tickets::default();
    let mut completed = Vec::new();
    let mut state = rpc.0.state.lock().await;
    assert!(admit(&mut state, &ticket).unwrap());
    pending.insert(ticket);
    let candidates = pending.candidates();
    assert_eq!(
        collect_ready(
            &rpc.0,
            &mut state,
            &mut pending,
            &candidates,
            &mut completed
        ),
        1
    );
    assert!(pending.is_empty());
    assert_eq!(state.scheduler.pending(0).unwrap(), 0);
    assert_eq!(
        calls.load(Ordering::Relaxed),
        0,
        "capture and cancellation must not invoke filters"
    );
    drop(state);
    for (ticket, resolution) in completed {
        resolution.respond(ticket);
    }
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    let error = match receiver.await.unwrap() {
        Err(error) => error,
        Ok(_) => panic!("cancelled expiry must return a marked scheduling deadline"),
    };
    let failure = adx_protocol::scheduling_failure(&error).unwrap();
    assert_eq!(failure.node_count, 1);
    assert_eq!(failure.rejections["unlocked_diagnostic_probe"], 1);
}

#[test]
fn lease_never_renews_expired_or_explicit_tickets() {
    let when = tokio::time::Instant::now();
    let initial = when + Duration::from_secs(30);
    let max = when + Duration::from_secs(140);
    assert_eq!(scale_deadline(when, initial, initial, None, true), initial);
    assert_eq!(scale_deadline(when, initial, initial, Some(max), true), max);
    assert_eq!(
        scale_deadline(initial, initial, initial, Some(max), true),
        initial
    );
    assert_eq!(
        scale_deadline(when, max, initial, Some(max), false),
        initial
    );
}

#[tokio::test]
#[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
async fn dropped_rpc_cancels_before_new_capacity_can_assign() {
    let (_redis, rpc) = fixture().await;
    let (ctx, caller) = enabled_context(true, &rpc.0.changed);
    let child = rpc.clone();
    let request = tokio::spawn(WAIT.scope(ctx, async move {
        let guard = child.create_guard("publication:abandoned".into()).await;
        child
            .0
            .batch_admit(admission(spec("abandoned"), Duration::from_secs(4)), guard)
            .await
    }));
    queued(&rpc, "abandoned", true).await;
    drop(caller);
    register(&rpc, 1).await;
    queued(&rpc, "abandoned", false).await;
    assert!(request.await.unwrap().is_err());
    assert!(!rpc
        .0
        .state
        .lock()
        .await
        .lifecycle
        .environments
        .contains_key("abandoned"));
}

#[tokio::test]
#[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
async fn receipt_updates_both_indexes_and_failure_revokes_it() {
    let (_redis, rpc) = fixture().await;
    let now = tokio::time::Instant::now();
    let initial = now + Duration::from_secs(30);
    let (mut ticket, _reply) = queued_ticket("owned", initial);
    let (ctx, _guard) = enabled_context(true, &rpc.0.changed);
    let mut a = admission(ticket.spec.clone(), Duration::from_secs(30));
    a.deadline = adx_transport::deadline::Deadline::after(Duration::from_secs(100)).unwrap();
    ticket.wait = WAIT.scope(ctx, async { ScaleWait::new(&a, initial) }).await;
    let mut state = rpc.0.state.lock().await;
    assert!(admit(&mut state, &ticket).unwrap());
    let mut pending = Tickets::default();
    pending.insert(ticket);
    pending.refresh(&mut state, &["owned".into()], Progress::Ready);
    assert_eq!(pending.next_deadline(), Some(initial));
    pending.refresh(&mut state, &["owned".into()], Progress::Expanding);
    let extended = state.scheduling_deadlines["owned"];
    assert!(extended > initial && extended <= a.deadline.instant() - Duration::from_secs(30));
    assert_eq!(pending.next_deadline(), Some(extended));
    pending.refresh(&mut state, &["owned".into()], Progress::Ready);
    assert_eq!(pending.next_deadline(), Some(extended));
    pending.refresh(&mut state, &["owned".into()], Progress::Idle);
    assert_eq!(state.scheduling_deadlines["owned"], initial);
    assert_eq!(pending.next_deadline(), Some(initial));
}
