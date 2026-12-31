//! SC is a test client only. Redis, gRPC, both schedulers and worker lifecycle
//! run normally. The journal and fake cloud survive replacement of the client.
use super::*;
use adx_core::observation::now_millis;
use adxlet::metrics::scaling::{MemorySource, Observation, Sampler};
use pb::{scaling_service_client::ScalingServiceClient, AdmissionAction, DrainPhase, PlanAction};
use tokio::time::timeout;
fn now() -> u64 {
    now_millis().unwrap()
}

struct Leader {
    capacity: Resources,
    address: String,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for Leader {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn request(id: &str) -> pb::CreateEnvironmentRequest {
    let mut s = spec();
    s.id = id.into();
    s.runtime_class = "runsc".into();
    recovery_profile::qualify(&mut s);
    pb::CreateEnvironmentRequest {
        spec: Some(s.into()),
        caller: caller(),
        schedule_timeout_seconds: 10,
        create_timeout_seconds: 25,
        ..Default::default()
    }
}

impl Leader {
    async fn start(redis: &common::Redis, min: u32) -> Self {
        Self::with_shards(redis, min, 2).await
    }
    async fn with_shards(redis: &common::Redis, min: u32, shards: usize) -> Self {
        Self::configured(redis, min, shards, "coordinator").await
    }
    async fn configured(redis: &common::Redis, min: u32, shards: usize, mode: &str) -> Self {
        Self::pool(
            redis,
            min,
            shards,
            mode,
            Placement::Pack,
            spec().resources,
            (0, 0),
        )
        .await
    }
    async fn pool(
        redis: &common::Redis,
        min: u32,
        shards: usize,
        mode: &str,
        placement: Placement,
        capacity: Resources,
        (balance_wait_ms, grace): (u64, u64),
    ) -> Self {
        let session = redis.store().await.begin(shards).await.unwrap();
        let rpc = CoordinatorRpc::new(
            session,
            placement,
            Peers::network(),
            RpcClient::network(Principal::Coordinator),
            Duration::from_secs(3),
        )
        .await
        .unwrap();
        let mut s = spec();
        s.runtime_class = "runsc".into();
        let mut labels = recovery_profile::qualify(&mut s);
        labels.insert("ADX_CHECKPOINT_STORAGE".into(), "obs".into());
        labels.insert("ADX_CHECKPOINT_SCOPE".into(), "test-shared".into());
        let config = serde_json::json!({
            "mode":mode,"cluster_id":"cluster","controller_id":"sc","pool_id":"pool",
            "runtime_class":"runsc","policy_version":1,"template_revision":1,"labels":labels,
            "template":capacity,"scale_down":true,"parent_memory":true,
            "limits":{"min_nodes":min,"pending_grace_seconds":grace,"balance_wait_ms":balance_wait_ms}
        });
        let pools = if mode == "legacy" {
            vec![]
        } else {
            vec![serde_json::from_value(config).unwrap()]
        };
        rpc.configure_scaling(pools).await.unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let task = tokio::spawn(async move {
            Server::builder()
                .add_service(pb::scaling_service_server::ScalingServiceServer::new(
                    rpc.clone(),
                ))
                .add_service(pb::coordinator_service_server::CoordinatorServiceServer::new(rpc))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .unwrap();
        });
        Self {
            address,
            task,
            capacity,
        }
    }

    async fn join(&self, name: &str) -> (Worker, pb::CloudMember) {
        let mut w = worker(
            name,
            &self.address,
            Arc::new(object_store::memory::InMemory::new()),
            None,
        )
        .await;
        if self.capacity != spec().resources {
            w.manager
                .update_capacity(self.capacity, Duration::from_secs(60))
                .unwrap();
            w.report.capacity = Some(self.capacity.into());
        }
        let id = pb::NodeIdentity {
            node_id: name.into(),
            session_id: w.report.session_id.clone(),
            node_uid: format!("uid-{name}"),
            provider_id: format!("ecs/{name}"),
            instance_id: format!("i-{name}"),
        };
        let mut s = spec();
        s.runtime_class = "runsc".into();
        w.report.runtime_classes = vec![s.runtime_class.clone()];
        w.report.labels.extend(recovery_profile::qualify(&mut s));
        w.report.labels.extend([
            ("ADX_SCALING_POOL".into(), "pool".into()),
            ("ADX_NODE_UID".into(), id.node_uid.clone()),
            ("ADX_PROVIDER_ID".into(), id.provider_id.clone()),
            ("ADX_INSTANCE_ID".into(), id.instance_id.clone()),
        ]);
        register(&self.address, &mut w).await;
        (
            w,
            pb::CloudMember {
                identity: Some(id),
                created_at_ms: now() - 3_600_000,
                removable: true,
                ..Default::default()
            },
        )
    }
    async fn api(&self) -> pb::coordinator_service_client::CoordinatorServiceClient<RpcChannel> {
        pb::coordinator_service_client::CoordinatorServiceClient::new(
            channel(&self.address, Principal::ApiServer).await,
        )
    }
}

/// Model ConfigMap resourceVersion CAS. All contenders read a copy. Only the
/// winner may dispatch, and only after final validation. No retries on timeout.
struct MockCloud {
    dir: tempfile::TempDir,
    version: u64,
    journal: pb::CloudUpdate,
    orders: std::collections::BTreeSet<String>,
}
impl MockCloud {
    fn empty() -> Self {
        Self {
            dir: tempfile::tempdir().unwrap(),
            version: 0,
            journal: Default::default(),
            orders: Default::default(),
        }
    }
    fn reload(&mut self) -> bool {
        use prost::Message;
        let Ok(bytes) = std::fs::read(self.dir.path().join("state")) else {
            return false;
        };
        let Some((version, payload)) = bytes.split_first_chunk::<8>() else {
            return false;
        };
        let Ok(journal) = pb::CloudUpdate::decode(payload) else {
            return false;
        };
        if journal.log_version != 10 || journal.operations.is_none() {
            return false;
        }
        self.version = u64::from_le_bytes(*version);
        self.journal = journal;
        true
    }
    fn cas(&mut self, expected_version: u64, mut next: pb::CloudUpdate) -> bool {
        use prost::Message;
        if expected_version != self.version
            || next.cloud_revision != self.journal.cloud_revision
            || next.log_version != 10
            || next.operations.is_none()
        {
            return false;
        }
        if let Some(prior) = &self.journal.scope {
            let Some(scope) = &next.scope else {
                return false;
            };
            if prior.cluster_id != scope.cluster_id
                || prior.pool_id != scope.pool_id
                || prior.controller_id != scope.controller_id
                || prior.leader_epoch > scope.leader_epoch
                || prior.executor_epoch > scope.executor_epoch
                || (prior == scope && self.journal.accepted_plan_seq > next.accepted_plan_seq)
            {
                return false;
            }
        }
        next.base_revision = next.cloud_revision;
        next.cloud_revision += 1;
        next.observed_at_ms = now();
        next.valid_until_ms = next.observed_at_ms + 45_000;
        // The opaque object version advances independently of cloudRevision.
        let mut bytes = (self.version + 17).to_le_bytes().to_vec();
        next.encode(&mut bytes).unwrap();
        if bytes.len() > 900 * 1024 {
            return false;
        }
        let mut file = tempfile::NamedTempFile::new_in(self.dir.path()).unwrap();
        std::io::Write::write_all(&mut file, &bytes).unwrap();
        file.as_file().sync_all().unwrap();
        file.persist(self.dir.path().join("state")).unwrap();
        self.reload()
    }
}

struct MockSc {
    rpc: ScalingServiceClient<RpcChannel>,
    scope: pb::ScalingScope,
}
impl MockSc {
    async fn connect(l: &Leader, executor_epoch: u64) -> Self {
        let mut rpc =
            ScalingServiceClient::new(channel(&l.address, Principal::ScalingController).await);
        let mut scope = pb::ScalingScope {
            cluster_id: "cluster".into(),
            controller_id: "sc".into(),
            pool_id: "pool".into(),
            runtime_class: "runsc".into(),
            policy_version: 1,
            template_revision: 1,
            executor_epoch,
            ..Default::default()
        };
        let ack = rpc
            .sync_cloud_facts(pb::CloudUpdate {
                scope: Some(scope.clone()),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        assert!(ack.need_full);
        assert!(ack.supports_withdrawal);
        scope.leader_epoch = ack.leader_epoch;
        Self { rpc, scope }
    }
    async fn bootstrap(&mut self, members: Vec<pb::CloudMember>) -> MockCloud {
        let mut store = MockCloud::empty();
        let n = u32::try_from(members.len()).unwrap();
        assert!(store.cas(
            0,
            pb::CloudUpdate {
                scope: Some(self.scope.clone()),
                full: true,
                desired: n,
                member_count: n,
                active: true,
                exclusive: true,
                cloud_attribution_known: true,
                placement_verified: true,
                recovery_safe: true,
                members,
                log_version: 10,
                operations: Some(Default::default()),
                ..Default::default()
            }
        ));
        let ack = self
            .rpc
            .sync_cloud_facts(store.journal.clone())
            .await
            .unwrap()
            .into_inner();
        assert!(!ack.need_full);
        assert_eq!(ack.accepting.len(), n as usize);
        store
    }
    async fn plan(&mut self) -> pb::ScalingPlan {
        self.rpc
            .watch_plans(self.scope.clone())
            .await
            .unwrap()
            .into_inner()
    }
    async fn check(
        &mut self,
        store: &MockCloud,
        plan: &pb::ScalingPlan,
        id: &str,
        final_check: bool,
    ) -> bool {
        let proof = self
            .rpc
            .revalidate_plan(pb::PlanCheck {
                plan: Some(plan.clone()),
                operation_id: id.into(),
                cloud_revision: store.journal.cloud_revision,
                final_check,
            })
            .await
            .unwrap()
            .into_inner();
        proof.allow && proof.operation_id == id && proof.valid_until_ms > now()
    }
    async fn update(
        &mut self,
        store: &mut MockCloud,
        edit: impl FnOnce(&mut pb::CloudUpdate),
    ) -> pb::CloudAck {
        let mut next = store.journal.clone();
        next.full = false;
        edit(&mut next);
        assert!(store.cas(store.version, next));
        let ack = self
            .rpc
            .report_operation(store.journal.clone())
            .await
            .unwrap()
            .into_inner();
        assert!(!ack.need_full);
        assert_eq!(ack.installed_revision, store.journal.cloud_revision);
        ack
    }
    async fn admission(
        &mut self,
        store: &MockCloud,
        action: AdmissionAction,
    ) -> std::result::Result<pb::AdmissionResult, tonic::Status> {
        self.rpc
            .apply_admission(pb::AdmissionChange {
                scope: Some(self.scope.clone()),
                action: action as i32,
                cloud_revision: store.journal.cloud_revision,
                operation: Some(store.journal.operations.as_ref().unwrap().down[0].clone()),
            })
            .await
            .map(tonic::Response::into_inner)
    }
    async fn pause(&mut self, store: &mut MockCloud, target: &pb::ScalingTarget, seq: u64) {
        self.update(store, |f| {
            f.accepted_plan_seq = seq;
            f.operations.as_mut().unwrap().down.push(pb::Drain {
                drain_id: "drain-a".into(),
                identity: target.identity.clone(),
                reserved_floor: target.reserved,
                operation_revision: 1,
                started_at_ms: now(),
                phase: DrainPhase::Preparing as i32,
                ..Default::default()
            });
        })
        .await;
        let reply = self.admission(store, AdmissionAction::Pause).await.unwrap();
        assert!(!reply.accepting && reply.blockers.contains(&"scale_hold".to_string()));
        self.update(store, |f| {
            let d = &mut f.operations.as_mut().unwrap().down[0];
            d.phase = DrainPhase::Marked as i32;
            d.operation_revision += 1;
            d.pause_confirmed_at_ms = now();
        })
        .await;
    }
}

fn sampler(w: &Worker) -> Sampler {
    let path = w._dir.path();
    for (name, text) in [
        ("cpu.stat", "usage_usec 100"),
        ("memory.current", "10"),
        ("memory.max", "128"),
    ] {
        std::fs::write(path.join(name), text).unwrap();
    }
    let uid = &w.report.labels["ADX_NODE_UID"];
    Observation {
        node_uid: uid.clone(),
        source_revision: 1,
        cpu_stat: path.join("cpu.stat"),
        cpu_limit_millis: 100,
        memory: MemorySource::SandboxParent {
            path: path.to_owned(),
        },
    }
    .sampler(uid)
    .unwrap()
}
async fn heartbeat(l: &Leader, w: &mut Worker, sampler: &mut Sampler) {
    w.manager
        .update_capacity(spec().resources, Duration::from_secs(45))
        .unwrap();
    sampler.sample(&w.manager).await.unwrap();
    w.report.resource_usage = w.manager.scaling_usage();
    let usage = w.report.resource_usage.as_ref().unwrap();
    assert!(usage.node_memory.is_some() && usage.full_inventory && usage.resource_fresh);
    w.report.heartbeat_sequence += 1;
    let mut client = pb::coordinator_service_client::CoordinatorServiceClient::new(
        channel(&l.address, Principal::Node(w.report.node_id.clone())).await,
    );
    client.register_node(w.report.clone()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "real Redis, real 15-minute low-water and 60-second empty windows"]
async fn wall_clock_scale_down() {
    let redis = common::Redis::new().await;
    let l = Leader::start(&redis, 1).await;
    let (mut a, ma) = l.join("a").await;
    let (mut b, mb) = l.join("b").await;
    let (mut sa, mut sb) = (sampler(&a), sampler(&b));
    let mut sc = MockSc::connect(&l, 1).await;
    let mut store = sc.bootstrap(vec![ma, mb]).await;
    let mut ticks = tokio::time::interval(Duration::from_secs(15));
    timeout(Duration::from_secs(1080), async {
        let mut marked = false;
        loop {
            ticks.tick().await;
            heartbeat(&l, &mut a, &mut sa).await;
            heartbeat(&l, &mut b, &mut sb).await;
            let ack = sc.update(&mut store, |f| f.full = true).await;
            let plan = sc.plan().await;
            eprintln!(
                "sample {} {:?} {:?}",
                a.report.heartbeat_sequence,
                plan.action(),
                plan.reason.as_ref().unwrap().code
            );
            if !marked {
                if plan.action() == PlanAction::Hold {
                    continue;
                }
                assert_eq!(plan.action(), PlanAction::BeginDrain);
                assert_eq!(plan.targets.len(), 1);
                assert!(sc.check(&store, &plan, "drain-a", false).await);
                sc.pause(&mut store, &plan.targets[0], plan.plan_seq).await;
                marked = true;
                continue;
            }
            assert_eq!(plan.action(), PlanAction::Hold);
            let Some(e) = ack.observations[0].empty.clone() else {
                continue;
            };
            if e.observed_at_ms - e.since_ms < 60_000 {
                continue;
            }
            sc.update(&mut store, |f| {
                let d = &mut f.operations.as_mut().unwrap().down[0];
                d.phase = DrainPhase::Releasing as i32;
                d.operation_revision += 1;
                d.empty = Some(e);
            })
            .await;
            let plan = sc.plan().await;
            assert_eq!(plan.action(), PlanAction::Remove, "{plan:?}");
            assert!(sc.check(&store, &plan, "remove", false).await);
            let competing_version = store.version;
            let mut restore = store.journal.clone();
            restore.operations.as_mut().unwrap().down[0].phase = DrainPhase::Restoring as i32;
            sc.update(&mut store, |f| {
                f.accepted_plan_seq = plan.plan_seq;
                let d = &mut f.operations.as_mut().unwrap().down[0];
                d.operation_revision += 1;
                d.cloud_intent_at_ms = now();
                d.removal_batch = "remove".into();
            })
            .await;
            assert!(!store.cas(competing_version, restore));
            assert!(sc.check(&store, &plan, "remove", true).await);
            assert!(store.orders.insert("remove".into()));
            assert!(sc.admission(&store, AdmissionAction::Resume).await.is_err());
            let ack = sc
                .update(&mut store, |f| {
                    let ops = f.operations.as_mut().unwrap();
                    let id = ops.down.remove(0).identity.unwrap();
                    f.members.retain(|m| m.identity.as_ref() != Some(&id));
                    ops.retired.push(id);
                    f.member_count -= 1;
                    f.desired -= 1;
                    f.last_remove_ms = now();
                })
                .await;
            assert_eq!(ack.accepting.len(), 1);
            assert_eq!(sc.plan().await.action(), PlanAction::Hold);
            break;
        }
    })
    .await
    .unwrap();
}

impl MockSc {
    async fn buy(&mut self, store: &mut MockCloud, plan: &pb::ScalingPlan) {
        assert_eq!(plan.delta, 1);
        self.order(store, plan).await;
    }
    async fn order(&mut self, store: &mut MockCloud, plan: &pb::ScalingPlan) {
        assert_eq!(plan.action(), PlanAction::Expand, "{plan:?}");
        let id = "order-1";
        let mut forged = plan.clone();
        forged.delta += 1;
        assert!(!self.check(store, &forged, id, false).await);
        assert!(self.check(store, plan, id, false).await);
        let competing_version = store.version;
        let losing_writer = store.journal.clone();
        self.record_intent(store, plan, id).await;
        assert!(!store.cas(competing_version, losing_writer));
        assert!(!self.check(store, plan, "wrong", true).await);
        assert!(self.check(store, plan, id, true).await);
        assert!(store.orders.insert(id.into()));
    }
    async fn record_intent(&mut self, store: &mut MockCloud, plan: &pb::ScalingPlan, id: &str) {
        self.update(store, |f| {
            f.last_add_ms = now();
            f.accepted_plan_seq = plan.plan_seq;
            f.operations.as_mut().unwrap().up.push(pb::Expansion {
                operation_id: id.into(),
                operation_revision: 1,
                requested: plan.delta,
                cloud_intent_at_ms: f.last_add_ms,
                ..Default::default()
            });
        })
        .await;
    }
    async fn confirm(&mut self, store: &mut MockCloud) {
        self.update(store, |f| {
            let u = &mut f.operations.as_mut().unwrap().up[0];
            u.operation_revision += 1;
            u.cloud_confirmed = true;
            f.desired += 1;
            u.slots.push(pb::DeliverySlot {
                state: pb::DeliveryState::ConfirmedFuture as i32,
                template_revision: 1,
                eta_ms: now() + 40_000,
                ..Default::default()
            });
        })
        .await;
    }
    async fn wait_for_pending(&mut self) -> pb::ScalingPlan {
        self.pending_plan(1).await
    }
    async fn pending_plan(&mut self, count: u32) -> pb::ScalingPlan {
        timeout(Duration::from_secs(5), async {
            let mut tick = tokio::time::interval(Duration::from_millis(50));
            loop {
                tick.tick().await;
                match self.rpc.watch_plans(self.scope.clone()).await {
                    Ok(p)
                        if p.get_ref()
                            .reason
                            .as_ref()
                            .is_some_and(|r| r.pending_nodes > 0 && r.eligible >= count) =>
                    {
                        return p.into_inner()
                    }
                    Ok(_) => (),
                    Err(e) if e.code() == tonic::Code::Aborted => (),
                    Err(e) => panic!("{e}"),
                }
            }
        })
        .await
        .expect("queue did not expose a schedulable pending request")
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "dedicated real Redis"]
async fn scale_up_delivers_exactly_once_and_wakes_real_queue() {
    let redis = common::Redis::new().await;
    let l = Leader::start(&redis, 1).await;
    let (_a, ma) = l.join("a").await;
    let mut sc = MockSc::connect(&l, 1).await;
    let mut wrong = ScalingServiceClient::new(channel(&l.address, Principal::ApiServer).await);
    assert_eq!(
        wrong
            .watch_plans(sc.scope.clone())
            .await
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
    assert!(sc.rpc.watch_plans(sc.scope.clone()).await.is_err());
    let mut store = sc.bootstrap(vec![ma]).await;
    let mut api = l.api().await;
    let first = api
        .create_environment(request("first"))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(first.record.unwrap().assignment.unwrap().node_id, "a");
    let waiting = tokio::spawn(async move { api.create_environment(request("second")).await });
    let plan = sc.wait_for_pending().await;
    assert_eq!(plan.plan_id, sc.plan().await.plan_id);
    sc.buy(&mut store, &plan).await;
    assert_eq!(sc.plan().await.action(), PlanAction::Hold);
    sc.confirm(&mut store).await;
    let hold = sc.plan().await;
    assert_eq!(hold.action(), PlanAction::Hold);
    let reason = hold.reason.unwrap();
    assert_eq!(
        (
            reason.placed_future,
            reason.future_nodes,
            reason.pending_nodes
        ),
        (1, 1, 0)
    );
    let (_b, mb) = l.join("b").await;
    let ack = sc
        .update(&mut store, |f| {
            f.member_count += 1;
            let u = &mut f.operations.as_mut().unwrap().up[0];
            u.operation_revision += 1;
            u.slots[0].state = pb::DeliveryState::Bound as i32;
            u.slots[0].instance_id = mb.identity.as_ref().unwrap().instance_id.clone();
            f.members.push(mb);
        })
        .await;
    assert_eq!(ack.accepting.len(), 2);
    let second = timeout(Duration::from_secs(5), waiting)
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_inner();
    assert_eq!(second.record.unwrap().assignment.unwrap().node_id, "b");
    // Lose the terminal report after the worker accepted. A compacted full
    // frame still carries the membership and the accepted sequence.
    let mut terminal = store.journal.clone();
    let op = &mut terminal.operations.as_mut().unwrap().up[0];
    op.operation_revision += 1;
    op.slots[0].state = pb::DeliveryState::Accepting as i32;
    op.slots[0].ever_ready = true;
    assert!(store.cas(store.version, terminal));
    let ack = sc
        .update(&mut store, |f| {
            f.full = true;
            f.operations.as_mut().unwrap().up.clear();
        })
        .await;
    assert_eq!(ack.accepting.len(), 2);
    let ack = sc
        .rpc
        .report_operation(store.journal.clone())
        .await
        .unwrap()
        .into_inner();
    assert!(!ack.need_full);
    assert_eq!(sc.plan().await.reason.unwrap().future_nodes, 0);
    assert_eq!(store.orders.len(), 1);
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "dedicated real Redis"]
async fn scale_up_lost_receipt_executor_and_leader_fencing() {
    let redis = common::Redis::new().await;
    let l = Leader::start(&redis, 1).await;
    let mut first = MockSc::connect(&l, 1).await;
    let mut store = first.bootstrap(vec![]).await;
    let plan = first.plan().await;
    first.buy(&mut store, &plan).await;
    store.journal = Default::default();
    store.version = 0;
    let mut replacement = MockSc::connect(&l, 2).await;
    assert!(store.reload());
    assert_eq!(store.journal.operations.as_ref().unwrap().up.len(), 1);
    let old = store.journal.clone();
    replacement
        .update(&mut store, |f| {
            f.full = true;
            f.scope = Some(pb::ScalingScope {
                executor_epoch: 2,
                ..f.scope.clone().unwrap()
            });
        })
        .await;
    assert!(first.rpc.report_operation(old).await.is_err());
    assert_eq!(replacement.plan().await.action(), PlanAction::Hold);
    let new_leader = Leader::start(&redis, 1).await;
    let mut new = MockSc::connect(&new_leader, 3).await;
    assert_ne!(new.scope.leader_epoch, first.scope.leader_epoch);
    assert!(replacement
        .rpc
        .watch_plans(replacement.scope.clone())
        .await
        .is_err());
    assert!(new
        .rpc
        .report_operation(store.journal.clone())
        .await
        .is_err());
    let scope = new.scope.clone();
    new.update(&mut store, |f| {
        f.scope = Some(scope);
        f.full = true;
    })
    .await;
    assert!(!new.check(&store, &plan, "order-1", true).await);
    assert_eq!(new.plan().await.reason.unwrap().code, "Uncertain");
    new.confirm(&mut store).await;
    assert_eq!(new.plan().await.action(), PlanAction::Hold);
    let mut gap = store.journal.clone();
    gap.cloud_revision += 2;
    let ack = new.rpc.report_operation(gap).await.unwrap().into_inner();
    assert!(ack.need_full);
    assert!(new.rpc.watch_plans(new.scope.clone()).await.is_err());
    new.update(&mut store, |f| f.full = true).await;
    assert_eq!(new.plan().await.reason.unwrap().future_nodes, 1);
    assert_eq!(store.orders.len(), 1);
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "dedicated real Redis"]
async fn scale_up_restores_held_capacity_before_buying() {
    let redis = common::Redis::new().await;
    let l = Leader::start(&redis, 1).await;
    let (_a, ma) = l.join("a").await;
    let mut sc = MockSc::connect(&l, 1).await;
    let target = pb::ScalingTarget {
        identity: ma.identity.clone(),
        reserved: Some(Default::default()),
        ..Default::default()
    };
    let mut store = sc.bootstrap(vec![ma]).await;
    sc.pause(&mut store, &target, 0).await;
    let mut api = l.api().await;
    let waiting = tokio::spawn(async move { api.create_environment(request("waiting")).await });
    let plan = sc.wait_for_pending().await;
    assert_eq!(plan.action(), PlanAction::CancelDrain, "{plan:?}");
    sc.update(&mut store, |f| {
        let d = &mut f.operations.as_mut().unwrap().down[0];
        d.phase = DrainPhase::Restoring as i32;
        d.operation_revision += 1;
    })
    .await;
    assert!(
        !sc.admission(&store, AdmissionAction::ResumeCheck)
            .await
            .unwrap()
            .accepting
    );
    assert!(sc.admission(&store, AdmissionAction::Resume).await.is_err());
    sc.update(&mut store, |f| {
        let d = &mut f.operations.as_mut().unwrap().down[0];
        d.uncordon_confirmed = true;
        d.operation_revision += 1;
    })
    .await;
    assert!(
        sc.admission(&store, AdmissionAction::Resume)
            .await
            .unwrap()
            .accepting
    );
    let record = waiting.await.unwrap().unwrap().into_inner().record.unwrap();
    assert_eq!(record.assignment.unwrap().node_id, "a");
    assert!(store.orders.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "dedicated real Redis"]
async fn legacy_and_shadow_schedule_without_controller_sync() {
    for mode in ["legacy", "shadow"] {
        for shards in [1, 2] {
            let redis = common::Redis::new().await;
            let l = Leader::configured(&redis, 2, shards, mode).await;
            let (_worker, _) = l.join("a").await;
            let mut create = request(mode);
            create.schedule_timeout_source = "default".into();
            create.schedule_timeout_seconds = 30;
            create.create_timeout_seconds = 120;
            create.schedule_limit_unix_ms = now() + 90_000;
            let record = l
                .api()
                .await
                .create_environment(create)
                .await
                .unwrap()
                .into_inner()
                .record
                .unwrap();
            assert_eq!(
                record.assignment.unwrap().node_id,
                "a",
                "{mode} shards={shards}"
            );
        }
    }
}

#[tokio::test]
#[ignore = "dedicated real Redis"]
async fn shadow_preserves_placement_and_denies_side_effects() {
    let redis = common::Redis::new().await;
    let l = Leader::configured(&redis, 2, 1, "shadow").await;
    let (_worker, member) = l.join("a").await;
    let mut sc = MockSc::connect(&l, 1).await;
    let mut store = sc.bootstrap(vec![member.clone()]).await;
    let plan = sc.plan().await;
    assert!(plan.shadow);
    assert_eq!((plan.action(), plan.delta), (PlanAction::Expand, 1));
    assert!(!sc.check(&store, &plan, "shadow", false).await);
    let ack = sc
        .update(&mut store, |f| {
            f.operations.as_mut().unwrap().down.push(pb::Drain {
                drain_id: "shadow-drain".into(),
                identity: member.identity,
                reserved_floor: Some(Default::default()),
                operation_revision: 1,
                started_at_ms: now(),
                phase: DrainPhase::Preparing as i32,
                ..Default::default()
            });
        })
        .await;
    assert_eq!(ack.accepting.len(), 1);
    assert!(sc.admission(&store, AdmissionAction::Pause).await.is_err());
    let record = l
        .api()
        .await
        .create_environment(request("shadow"))
        .await
        .unwrap()
        .into_inner()
        .record
        .unwrap();
    assert_eq!(record.assignment.unwrap().node_id, "a");
    assert!(store.orders.is_empty());
}

async fn queue_deadlines(shards: usize) {
    let redis = common::Redis::new().await;
    let l = Leader::with_shards(&redis, 1, shards).await;
    let mut sc = MockSc::connect(&l, 1).await;
    let mut store = sc.bootstrap(vec![]).await;
    let api = l.api().await;
    let enqueue = |name: &str, source: &str| {
        let mut req = request(name);
        req.schedule_timeout_seconds = 30;
        req.schedule_timeout_source = source.into();
        req.create_timeout_seconds = 90;
        req.schedule_limit_unix_ms = now() + 60_000;
        let mut client = api.clone();
        tokio::spawn(async move { client.create_environment(req).await })
    };
    // Force a minimum-only plan before the queue reaches the same delta.
    // The next pull must expose the changed reason without waiting for expiry.
    let initial = sc.plan().await;
    assert_eq!(initial.delta, 1);
    assert_eq!(initial.reason.unwrap().pending_nodes, 0);
    let default = enqueue("default", "default");
    let plan = sc.wait_for_pending().await;
    sc.buy(&mut store, &plan).await;
    sc.confirm(&mut store).await;
    assert_eq!(sc.plan().await.reason.unwrap().placed_future, 1);
    let explicit = enqueue("explicit", "explicit");
    let legacy = enqueue("legacy", "");
    // The other two tickets reaching their own expiry is the test clock.
    for pending in [explicit, legacy] {
        let error = timeout(Duration::from_secs(35), pending)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::DeadlineExceeded);
        assert!(
            adx_protocol::scheduling_failure(&error).is_some(),
            "{error}"
        );
    }
    let (_node, member) = l.join("a").await;
    sc.update(&mut store, |f| {
        let u = &mut f.operations.as_mut().unwrap().up[0];
        u.operation_revision += 1;
        u.slots[0].state = pb::DeliveryState::Bound as i32;
        u.slots[0].instance_id = "i-a".into();
        f.members.push(member);
        f.member_count = 1;
    })
    .await;
    let created = timeout(Duration::from_secs(5), default)
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_inner();
    assert_eq!(
        created.record.unwrap().assignment.unwrap().environment_id,
        "default"
    );
    assert_eq!(store.orders.len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "real Redis and 30-second queue deadlines"]
async fn deadline_extension_on_batch_and_ordinary_queues() {
    tokio::join!(queue_deadlines(1), queue_deadlines(2));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "dedicated real Redis"]
async fn scale_up_restart_keeps_submitted_node_fenced_across_healthy_heartbeat() {
    let redis = common::Redis::new().await;
    let l = Leader::start(&redis, 1).await;
    let (mut a, ma) = l.join("a").await;
    let mut sc = MockSc::connect(&l, 1).await;
    let mut store = sc.bootstrap(vec![ma.clone()]).await;
    let target = pb::ScalingTarget {
        identity: ma.identity.clone(),
        reserved: Some(Default::default()),
        ..Default::default()
    };
    sc.pause(&mut store, &target, 0).await;
    sc.update(&mut store, |f| {
        let d = &mut f.operations.as_mut().unwrap().down[0];
        d.phase = DrainPhase::Releasing as i32;
        d.operation_revision += 1;
        d.cloud_intent_at_ms = now();
        d.removal_batch = "unknown".into();
    })
    .await;
    drop(l);
    let next = Leader::start(&redis, 1).await;
    let mut replacement = MockSc::connect(&next, 2).await;
    a.report.heartbeat_sequence += 1;
    register(&next.address, &mut a).await;
    let mut api = next.api().await;
    let waiting =
        tokio::spawn(async move { api.create_environment(request("after-restart")).await });
    let mut observer = next.api().await;
    timeout(Duration::from_secs(4), async {
        let mut tick = tokio::time::interval(Duration::from_millis(50));
        loop {
            tick.tick().await;
            let queue = observer
                .get_scheduling_queue(pb::GetSchedulingQueueRequest {})
                .await
                .unwrap()
                .into_inner();
            if !queue.environments.is_empty() {
                break;
            }
        }
    })
    .await
    .expect("managed queue must stay closed until the full isolation set");
    let scope = replacement.scope.clone();
    let ack = replacement
        .update(&mut store, |f| {
            f.scope = Some(scope);
            f.full = true;
        })
        .await;
    assert!(ack.accepting.is_empty());
    assert!(replacement
        .admission(&store, AdmissionAction::Resume)
        .await
        .is_err());
    let (_b, mb) = next.join("b").await;
    let ack = replacement
        .update(&mut store, |f| {
            f.desired = 2;
            f.member_count = 2;
            f.members.push(mb);
        })
        .await;
    assert_eq!(ack.accepting.len(), 1);
    assert_eq!(ack.accepting[0].node_id, "b");
    let assigned = timeout(Duration::from_secs(5), waiting)
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_inner();
    assert_eq!(assigned.record.unwrap().assignment.unwrap().node_id, "b");
    assert!(store.orders.is_empty());
}

// Time the create RPCs, controlling delivery only after the entire batch is queued.
async fn delivery(
    count: u32,
    shards: usize,
    placement: Placement,
    wait_ms: u64,
    gap_ms: u64,
    eta_ms: u64,
) -> [usize; 3] {
    let redis = common::Redis::new().await;
    let capacity = Resources {
        cpu_millis: 8000,
        memory_bytes: 8 << 30,
        disk_bytes: 0,
    };
    let l = Leader::pool(
        &redis,
        1,
        shards,
        "coordinator",
        placement,
        capacity,
        (wait_ms, 0),
    )
    .await;
    let mut sc = MockSc::connect(&l, 1).await;
    let mut store = sc.bootstrap(vec![]).await;
    let mut jobs = tokio::task::JoinSet::new();
    let client = l.api().await;
    for i in 0..count {
        let mut client = client.clone();
        let mut req = request(&format!("job-{i}"));
        let r = req.spec.as_mut().unwrap().resources.as_mut().unwrap();
        r.cpu_millis = 2000;
        r.memory_bytes = 1 << 30;
        jobs.spawn(async move {
            let start = tokio::time::Instant::now();
            let reply = client.create_environment(req).await.unwrap();
            (
                reply
                    .into_inner()
                    .record
                    .unwrap()
                    .assignment
                    .unwrap()
                    .node_id,
                start.elapsed().as_millis(),
            )
        });
    }
    let plan = sc.pending_plan(count).await;
    assert_eq!(plan.delta, 3);
    sc.order(&mut store, &plan).await;
    // Simultaneous delivery also covers registration racing ahead of confirmation.
    let join = async || {
        let mut workers = vec![];
        let mut members = vec![];
        for name in ["a", "b", "c"] {
            let (worker, member) = l.join(name).await;
            workers.push(worker);
            members.push(member);
        }
        (workers, members)
    };
    let early = if gap_ms == 0 {
        Some(join().await)
    } else {
        None
    };
    let epoch = now();
    sc.update(&mut store, |f| {
        let u = &mut f.operations.as_mut().unwrap().up[0];
        u.operation_revision += 1;
        u.cloud_confirmed = true;
        f.desired = 3;
        u.slots = (0..3)
            .map(|slot_index| pb::DeliverySlot {
                slot_index,
                state: pb::DeliveryState::ConfirmedFuture as i32,
                template_revision: 1,
                eta_ms: epoch + eta_ms,
                ..Default::default()
            })
            .collect();
    })
    .await;
    let (_workers, members) = match early {
        Some(ready) => ready,
        None => join().await,
    };
    let start = tokio::time::Instant::now();
    let epoch = now();
    for n in if gap_ms == 0 { vec![3] } else { vec![1, 2, 3] } {
        tokio::time::sleep_until(start + Duration::from_millis(gap_ms * (n - 1))).await;
        let ack = sc
            .update(&mut store, |f| {
                let u = &mut f.operations.as_mut().unwrap().up[0];
                u.operation_revision += 1;
                for slot in &mut u.slots {
                    // B arrives before its own ETA. A must then use C's ETA.
                    slot.eta_ms = epoch
                        + if slot.slot_index == 1 {
                            eta_ms / 2
                        } else {
                            eta_ms
                        };
                }
                f.members = members[..n as usize].to_vec();
                f.member_count = n as u32;
                for (slot, m) in u.slots.iter_mut().zip(&f.members) {
                    slot.state = pb::DeliveryState::Bound as i32;
                    slot.instance_id = m.identity.as_ref().unwrap().instance_id.clone();
                }
            })
            .await;
        assert_eq!(ack.accepting.len(), n as usize);
    }
    let mut counts = [0; 3];
    let mut times = vec![];
    while let Some(result) = jobs.join_next().await {
        let (node, ms) = result.unwrap();
        counts[["a", "b", "c"].iter().position(|&id| id == node).unwrap()] += 1;
        times.push(ms);
    }
    times.sort_unstable();
    eprintln!("delivery shards={shards} {placement:?} wait={wait_ms} gap={gap_ms} eta={eta_ms} counts={counts:?} create_ms={times:?}");
    assert_eq!(store.orders.len(), 1);
    assert_eq!(times.len(), count as usize);
    counts
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "dedicated real Redis"]
async fn balance_deliveries() {
    for shards in [2, 4, 1] {
        for placement in [Placement::Pack, Placement::Spread] {
            for gap in [0, 300] {
                let original = delivery(9, shards, placement, 0, gap, 850).await;
                assert!(original.iter().all(|count| *count <= 4));
                assert_eq!(
                    delivery(9, shards, placement, 1000, gap, 850).await,
                    [3, 3, 3]
                );
            }
        }
    }
    for (wait, eta) in [(0, 850), (1000, 30000), (1000, 100)] {
        assert_eq!(
            delivery(9, 2, Placement::Pack, wait, 300, eta).await,
            [4, 4, 1]
        );
    }
    assert_eq!(
        delivery(10, 2, Placement::Pack, 1000, 300, 850).await,
        [4, 3, 3]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "dedicated real Redis"]
async fn subscription_rechecks_grace_and_preserves_the_final_proof() {
    let redis = common::Redis::new().await;
    let l = Leader::pool(
        &redis,
        1,
        8,
        "coordinator",
        Placement::Pack,
        spec().resources,
        (0, 1),
    )
    .await;
    let (_worker, member) = l.join("full").await;
    let mut sc = MockSc::connect(&l, 1).await;
    let mut store = sc.bootstrap(vec![member]).await;
    let mut api = l.api().await;
    api.create_environment(request("first")).await.unwrap();
    let mut wrong = ScalingServiceClient::new(channel(&l.address, Principal::ApiServer).await);
    assert_eq!(
        wrong
            .subscribe_plans(sc.scope.clone())
            .await
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
    let mut stream = sc
        .rpc
        .subscribe_plans(sc.scope.clone())
        .await
        .unwrap()
        .into_inner();
    let initial = stream.message().await.unwrap().unwrap();
    assert_eq!(initial.action(), PlanAction::Hold);
    let start = tokio::time::Instant::now();
    let waiting = tokio::spawn(async move { api.create_environment(request("queued")).await });
    let plan = timeout(Duration::from_secs(3), async {
        loop {
            let plan = stream.message().await.unwrap().unwrap();
            if plan.action() == PlanAction::Expand {
                break plan;
            }
        }
    })
    .await
    .unwrap();
    assert!(start.elapsed() >= Duration::from_secs(1));
    assert_eq!(plan.delta, 1);
    assert_eq!(plan.reason.as_ref().unwrap().pending_nodes, 1);
    drop(stream);
    let mut stream = sc
        .rpc
        .subscribe_plans(sc.scope.clone())
        .await
        .unwrap()
        .into_inner();
    assert_eq!(stream.message().await.unwrap().unwrap(), plan);
    sc.order(&mut store, &plan).await;
    sc.confirm(&mut store).await;
    let hold = timeout(Duration::from_secs(2), stream.message())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(hold.action(), PlanAction::Hold);
    assert_eq!(hold.reason.unwrap().future_nodes, 1);
    waiting.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "dedicated real Redis"]
async fn expired_demand_withdraws_only_an_unsent_intent() {
    let redis = common::Redis::new().await;
    let leader = Leader::start(&redis, 1).await;
    let (_worker, member) = leader.join("full").await;
    let mut sc = MockSc::connect(&leader, 1).await;
    let mut store = sc.bootstrap(vec![member]).await;
    let mut api = leader.api().await;
    api.create_environment(request("first")).await.unwrap();
    let mut pending = request("expires");
    pending.schedule_timeout_seconds = 2;
    let waiting = tokio::spawn(async move { api.create_environment(pending).await });
    let plan = sc.wait_for_pending().await;
    let id = "never-sent";
    assert!(sc.check(&store, &plan, id, false).await);
    sc.record_intent(&mut store, &plan, id).await;
    let stale = store.journal.clone();
    let version = store.version;
    let status = timeout(Duration::from_secs(5), waiting)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::DeadlineExceeded);
    assert!(!sc.check(&store, &plan, id, true).await);
    // Only the CAS winner that has not called the cloud may do this.
    sc.update(&mut store, |facts| {
        let intent = &mut facts.operations.as_mut().unwrap().up[0];
        intent.operation_revision += 1;
        intent.withdrawn_before_send = true;
        facts.last_add_ms = 0;
    })
    .await;
    assert!(!store.cas(version, stale));
    assert!(!sc.check(&store, &plan, id, true).await);
    assert_eq!(store.journal.accepted_plan_seq, plan.plan_seq);
    assert!(store.orders.is_empty());
    assert_ne!(sc.plan().await.reason.unwrap().code, "Uncertain");
    sc.update(&mut store, |f| f.operations.as_mut().unwrap().up.clear())
        .await;
    let mut api = leader.api().await;
    let next = tokio::spawn(async move { api.create_environment(request("next")).await });
    let fresh = sc.wait_for_pending().await;
    assert!(fresh.plan_seq > plan.plan_seq);
    sc.buy(&mut store, &fresh).await;
    assert_eq!(store.orders.len(), 1);
    next.abort();
}
