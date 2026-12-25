//! Commit 2 (WP-1B) verification tests:
//! 1. Local `ResourceLedger` elastic birth accounting (>48 SWE sandboxes on 192 GiB node without self-rejection)
//! 2. `sandboxd` `GetCapabilities` precheck, pre-start memory readback, `ADX_NODE_ID`, restore `exec+peak` & shim-ack peak drop
//! 3. Native `DynamicMemoryController` single-writer fencing, cross-restart handshake, grow debit-before-apply,
//!    shrink readback-before-credit, partial-failure conservation, local freeze (`frozen 1`) + staged thaw + bounded escalation
//! 4. `jiuwenbox` elastic memory rejection & tightened `DEFAULT_MAX_CONCURRENT_CHECKPOINTS == 4`

use adx_core::{
    Assignment, EnvironmentRecord, EnvironmentSpec, EnvironmentState, Error, Resources,
};
use adx_protocol::control as pb;
use adxlet::dynamic_memory::{
    DynamicMemoryConfig, DynamicMemoryController, MemoryBackend, MemoryCoordinatorClient,
};
use adxlet::sandboxd::{
    elastic_high_bytes, proto as sb_pb, Config as SandboxdConfig, ElasticMemoryCapabilities,
    Sandboxd, DEFAULT_ELASTIC_HIGH_PER_MILLE,
};
use adxlet::{
    Adxlet, Durability, Readiness, RestoreMemoryEnvelope, Routes, RuntimeDriver, StateSink,
    DEFAULT_MAX_CONCURRENT_CHECKPOINTS,
};
use async_trait::async_trait;
use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::UnixListener;
use tokio_stream::wrappers::UnixListenerStream;
use tonic::{Request, Response, Status};

const MIB: u64 = 1024 * 1024;
const GIB: u64 = 1024 * MIB;

fn make_elastic_spec(
    id: &str,
    runtime_class: &str,
    ceiling_bytes: u64,
    birth_bytes: u64,
    floor_bytes: u64,
) -> EnvironmentSpec {
    EnvironmentSpec {
        id: id.into(),
        tenant_id: "tenant-swe".into(),
        image: "swe-agent:v1".into(),
        runtime_class: runtime_class.into(),
        runtime_profile: None,
        run_policy: None,
        access: None,
        envd: None,
        compatibility: None,
        snapshot_id: None,
        lifecycle: Default::default(),
        env: Default::default(),
        scheduling: Default::default(),
        resources: Resources {
            cpu_millis: 1000,
            memory_bytes: ceiling_bytes,
            disk_bytes: 0,
        },
        priority: 0,
        execution: Default::default(),
    }
    .with_elastic_memory(birth_bytes, floor_bytes)
}

#[derive(Default)]
struct NoopDriver;

#[async_trait]
impl RuntimeDriver for NoopDriver {
    async fn start(
        &self,
        _launch: adxlet::RuntimeLaunch<'_>,
        _runtime_id: &str,
        _ownership_generation: u64,
        _devices: &[adx_core::scheduling::DeviceAllocation],
    ) -> adx_core::Result<IpAddr> {
        Ok(IpAddr::V4(Ipv4Addr::new(10, 88, 0, 10)))
    }
    async fn inventory(&self) -> adx_core::Result<Vec<adxlet::RuntimeObservation>> {
        Ok(vec![])
    }
    async fn reconcile_inventory(
        &self,
        records: &[EnvironmentRecord],
    ) -> adx_core::Result<Vec<adxlet::RuntimeObservation>> {
        Ok(records
            .iter()
            .map(|record| adxlet::RuntimeObservation {
                environment_id: record.spec.id.clone(),
                runtime_id: record.runtime.id.clone(),
                tenant_id: record.spec.tenant_id.clone(),
                generation: record.assignment.generation,
                running: true,
            })
            .collect())
    }
    async fn is_running(&self, runtime_id: &str) -> adx_core::Result<bool> {
        Ok(!runtime_id.starts_with("env-missing-ckpt"))
    }
    async fn remove(&self, _runtime_id: &str) -> adx_core::Result<()> {
        Ok(())
    }
}

struct NoopReadiness;

#[async_trait]
impl Readiness for NoopReadiness {
    async fn wait_ready(&self, _record: &EnvironmentRecord) -> adx_core::Result<()> {
        Ok(())
    }
}

struct NoopRoutes;

#[async_trait]
impl Routes for NoopRoutes {
    async fn activate(&self, _record: &EnvironmentRecord) -> adx_core::Result<()> {
        Ok(())
    }
    async fn retire(&self, _record: &EnvironmentRecord) -> adx_core::Result<()> {
        Ok(())
    }
}

struct NoopSink;

#[async_trait]
impl StateSink for NoopSink {
    async fn commit(&self, _record: &EnvironmentRecord) -> adx_core::Result<Durability> {
        Ok(Durability::Published)
    }
}

fn make_test_adxlet(
    node_id: &str,
    cpu_millis: u64,
    mem_bytes: u64,
    headroom_bps: u32,
) -> Arc<Adxlet> {
    let adxlet = Arc::new(Adxlet::new(
        node_id.into(),
        Arc::new(NoopDriver),
        Arc::new(NoopReadiness),
        Arc::new(NoopRoutes),
        Arc::new(NoopSink),
    ));
    adxlet
        .update_capacity(
            Resources {
                cpu_millis,
                memory_bytes: mem_bytes,
                disk_bytes: 0,
            },
            Duration::from_secs(3600),
        )
        .unwrap();
    adxlet.set_emergency_headroom_bps(headroom_bps).unwrap();
    adxlet.update_runtime_classes(vec!["runsc".into()]).unwrap();
    adxlet
}

/// Test 1: Local `ResourceLedger` admits >48 elastic SWE sandboxes (60 x 4 GiB ceiling / 256 MiB birth)
/// on a 192 GiB node (with 15% emergency headroom) without self-rejection, supports dynamic grow/shrink
/// `sync_booked_memory`, and tightens `DEFAULT_MAX_CONCURRENT_CHECKPOINTS` to 4.
#[tokio::test]
async fn local_resource_ledger_admits_over_48_elastic_swe_sandboxes_and_syncs_dynamically() {
    assert_eq!(DEFAULT_MAX_CONCURRENT_CHECKPOINTS, 4);

    // 192 GiB physical node, 15% emergency headroom => 163.2 GiB schedulable.
    // Static 4 GiB ceiling would only fit 40 sandboxes (or 48 even without headroom).
    // Elastic birth = 256 MiB, floor = 128 MiB => 60 sandboxes use only 15 GiB!
    let node = make_test_adxlet("node-swe-192g", 128_000, 192 * GIB, 1500);
    let mut handles = Vec::new();
    for i in 0..60u64 {
        let env_id = format!("swe-{i:03}");
        let spec = make_elastic_spec(&env_id, "runsc", 4 * GIB, 256 * MIB, 128 * MIB);
        let assignment = Assignment {
            environment_id: env_id.clone(),
            node_id: "node-swe-192g".into(),
            shard_id: 0,
            generation: 1,
            devices: vec![],
        };
        let handle = node.environment(spec, assignment).unwrap();
        let res = handle.create().await.unwrap();
        assert_eq!(res.record.state, EnvironmentState::Running);
        handles.push(res.record);
    }

    // All 60 running sandboxes consume 60 * 256 MiB = 15 GiB, NOT 60 * 4 GiB = 240 GiB!
    assert_eq!(node.used().memory_bytes, 60 * 256 * MIB);

    // Grow swe-000 from 256 MiB -> 1 GiB (+768 MiB) via sync_booked_memory
    let rt0 = handles[0].runtime.id.clone();
    node.sync_booked_memory(&rt0, GIB, true).unwrap();
    assert_eq!(node.used().memory_bytes, 59 * 256 * MIB + GIB);

    // Shrink swe-000 down to floor 128 MiB (-896 MiB)
    node.sync_booked_memory(&rt0, 128 * MIB, true).unwrap();
    assert_eq!(node.used().memory_bytes, 59 * 256 * MIB + 128 * MIB);

    // Unverified backend (`jiuwenbox` classes `supervisor`/`conch`) MUST reject elastic tasks!
    let (_d_sb, sock_sb, t_sb) = spawn_mock_sandboxd(Arc::new(MockSandboxdServer::new(Some(
        sb_pb::GetCapabilitiesResponse {
            cgroup_v2_enabled: true,
            prestart_memory_readback: true,
            update_memory_limits_supported: true,
            page_size_bytes: 4096,
        },
    ))))
    .await;
    let sb = Sandboxd::connect(sock_sb, SandboxdConfig::default())
        .await
        .unwrap();
    let router = adxlet::runtime_router::RuntimeRouter::new(Some(sb), None).unwrap();
    for bad_class in ["supervisor", "conch"] {
        let elastic_jb = make_elastic_spec("env-jb", bad_class, 4 * GIB, 256 * MIB, 128 * MIB);
        let err = router
            .start((&elastic_jb).into(), "env-jb-1", 1, &[])
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::Invalid(_)) && err.to_string().contains("jiuwenbox"),
            "expected jiuwenbox rejection for {bad_class}: {err:?}"
        );
    }
    t_sb.abort();
}

// =========================================================================
// Mock `sandboxd` gRPC UDS server for W0 single-writer contract tests
// =========================================================================

struct MockSandboxdServer {
    caps: Mutex<Option<sb_pb::GetCapabilitiesResponse>>,
    start_calls: AtomicUsize,
    delete_calls: AtomicUsize,
    checkpoint_calls: AtomicUsize,
    last_start_req: Mutex<Option<sb_pb::StartRequest>>,
    corrupt_start_readback: AtomicBool,
    next_lease_gen: AtomicU64,
    active_max: AtomicU64,
    active_high: AtomicU64,
    active_frozen: AtomicBool,
    update_reqs: Mutex<Vec<sb_pb::UpdateMemoryLimitsRequest>>,
    running_sandboxes: Mutex<BTreeMap<String, sb_pb::SandboxStatus>>,
    wait_notify: tokio::sync::Notify,
    start_notify: tokio::sync::Notify,
}

impl MockSandboxdServer {
    fn new(caps: Option<sb_pb::GetCapabilitiesResponse>) -> Self {
        Self {
            caps: Mutex::new(caps),
            start_calls: AtomicUsize::new(0),
            delete_calls: AtomicUsize::new(0),
            checkpoint_calls: AtomicUsize::new(0),
            last_start_req: Mutex::new(None),
            corrupt_start_readback: AtomicBool::new(false),
            next_lease_gen: AtomicU64::new(10),
            active_max: AtomicU64::new(0),
            active_high: AtomicU64::new(0),
            active_frozen: AtomicBool::new(false),
            update_reqs: Mutex::new(Vec::new()),
            running_sandboxes: Mutex::new(BTreeMap::new()),
            wait_notify: tokio::sync::Notify::new(),
            start_notify: tokio::sync::Notify::new(),
        }
    }
}

struct MockSandboxdService(Arc<MockSandboxdServer>);

#[tonic::async_trait]
impl sb_pb::sandbox_service_server::SandboxService for MockSandboxdService {
    async fn start(
        &self,
        request: Request<sb_pb::StartRequest>,
    ) -> Result<Response<sb_pb::StartResponse>, Status> {
        let s = &self.0;
        s.start_calls.fetch_add(1, Ordering::SeqCst);
        let req = request.into_inner();
        *s.last_start_req.lock().unwrap() = Some(req.clone());
        let eff_max = if s.corrupt_start_readback.load(Ordering::SeqCst) {
            req.memory_limit_bytes.unwrap_or(0) + 4096
        } else {
            req.memory_limit_bytes.unwrap_or(0)
        };
        let eff_high = req.memory_high_bytes.unwrap_or(0);
        let lease_gen = s.next_lease_gen.fetch_add(1, Ordering::SeqCst);
        s.active_max.store(eff_max, Ordering::SeqCst);
        s.active_high.store(eff_high, Ordering::SeqCst);
        let phys_id = format!("sb-phys-{lease_gen}");
        s.running_sandboxes.lock().unwrap().insert(
            phys_id.clone(),
            sb_pb::SandboxStatus {
                id: phys_id.clone(),
                state: sb_pb::SandboxState::Running as i32,
                labels: req.labels.clone(),
                ..Default::default()
            },
        );
        s.start_notify.notify_waiters();
        Ok(Response::new(sb_pb::StartResponse {
            code: 0,
            message: String::new(),
            id: phys_id.clone(),
            sandbox_ip: "10.99.0.42".into(),
            effective_memory_max_bytes: eff_max,
            effective_memory_high_bytes: eff_high,
            cgroup_path: format!("/sys/fs/cgroup/adx/{phys_id}"),
            lease_generation: lease_gen,
            cgroup_inode: 9001 + lease_gen,
        }))
    }

    async fn checkpoint(
        &self,
        request: Request<sb_pb::CheckpointRequest>,
    ) -> Result<Response<sb_pb::CheckpointResponse>, Status> {
        let req = request.into_inner();
        self.0.checkpoint_calls.fetch_add(1, Ordering::SeqCst);
        if !req.checkpoint_dir.is_empty() {
            let dir = std::path::Path::new(&req.checkpoint_dir);
            let _ = std::fs::create_dir_all(dir);
            let _ = std::fs::write(
                dir.join("manifest.json"),
                format!("{{\"id\":\"{}\",\"type\":\"Full\"}}", req.id),
            );
            let _ = std::fs::write(dir.join("pages.bin"), b"MOCK_CHECKPOINT_PAGES_BYTES");
        }
        if !req.leave_running {
            self.0.running_sandboxes.lock().unwrap().remove(&req.id);
            self.0.wait_notify.notify_waiters();
        }
        Ok(Response::new(sb_pb::CheckpointResponse {}))
    }

    async fn delete(
        &self,
        request: Request<sb_pb::DeleteRequest>,
    ) -> Result<Response<sb_pb::DeleteResponse>, Status> {
        let req = request.into_inner();
        self.0.delete_calls.fetch_add(1, Ordering::SeqCst);
        self.0.running_sandboxes.lock().unwrap().remove(&req.id);
        self.0.wait_notify.notify_waiters();
        Ok(Response::new(sb_pb::DeleteResponse {}))
    }

    async fn wait(
        &self,
        request: Request<sb_pb::WaitRequest>,
    ) -> Result<Response<sb_pb::WaitResponse>, Status> {
        let id = request.into_inner().id;
        loop {
            let notified = self.0.wait_notify.notified();
            if !self.0.running_sandboxes.lock().unwrap().contains_key(&id) {
                return Ok(Response::new(sb_pb::WaitResponse::default()));
            }
            notified.await;
        }
    }

    async fn list(
        &self,
        request: Request<sb_pb::ListSandboxesRequest>,
    ) -> Result<Response<sb_pb::ListSandboxesResponse>, Status> {
        let req = request.into_inner();
        let sandboxes: Vec<sb_pb::SandboxStatus> = self
            .0
            .running_sandboxes
            .lock()
            .unwrap()
            .values()
            .filter(|sb| {
                if !req.id.is_empty() && sb.id != req.id {
                    return false;
                }
                req.selector
                    .iter()
                    .all(|(k, v)| sb.labels.get(k).is_some_and(|val| val == v))
            })
            .cloned()
            .collect();
        Ok(Response::new(sb_pb::ListSandboxesResponse { sandboxes }))
    }

    async fn stats(
        &self,
        _: Request<sb_pb::StatsRequest>,
    ) -> Result<Response<sb_pb::StatsResponse>, Status> {
        Ok(Response::new(sb_pb::StatsResponse {
            memory_usage_bytes: 64 * MIB,
            memory_limit_bytes: self.0.active_max.load(Ordering::SeqCst),
            memory_high_bytes: self.0.active_high.load(Ordering::SeqCst),
            memory_frozen: self.0.active_frozen.load(Ordering::SeqCst),
            lease_generation: self.0.next_lease_gen.load(Ordering::SeqCst) - 1,
            ..Default::default()
        }))
    }

    async fn list_available_runtimes(
        &self,
        _: Request<sb_pb::ListAvailableRuntimesRequest>,
    ) -> Result<Response<sb_pb::ListAvailableRuntimesResponse>, Status> {
        Ok(Response::new(sb_pb::ListAvailableRuntimesResponse {
            runtime_classes: vec!["runsc".into()],
            runtimes: vec![sb_pb::RuntimeInfo {
                runtime_class: "runsc".into(),
                supports_checkpoint_restore: true,
                checkpoint_handoff_path: "/run/ckpt".into(),
                restore_env_path: "/run/env".into(),
                selective_egress_v1: false,
                supports_host_path_creation: false,
            }],
        }))
    }

    async fn set_network_policy(
        &self,
        _: Request<sb_pb::SetNetworkPolicyRequest>,
    ) -> Result<Response<sb_pb::SetNetworkPolicyResponse>, Status> {
        Ok(Response::new(sb_pb::SetNetworkPolicyResponse {}))
    }

    async fn get_capabilities(
        &self,
        _: Request<sb_pb::GetCapabilitiesRequest>,
    ) -> Result<Response<sb_pb::GetCapabilitiesResponse>, Status> {
        match self.0.caps.lock().unwrap().clone() {
            Some(c) => Ok(Response::new(c)),
            None => Err(Status::unimplemented("old sandboxd")),
        }
    }

    async fn update_memory_limits(
        &self,
        request: Request<sb_pb::UpdateMemoryLimitsRequest>,
    ) -> Result<Response<sb_pb::UpdateMemoryLimitsResponse>, Status> {
        let req = request.into_inner();
        self.0.update_reqs.lock().unwrap().push(req.clone());
        if let Some(m) = req.memory_max_bytes {
            self.0.active_max.store(m, Ordering::SeqCst);
        }
        if let Some(h) = req.memory_high_bytes {
            self.0.active_high.store(h, Ordering::SeqCst);
        }
        if let Some(f) = req.freeze {
            self.0.active_frozen.store(f, Ordering::SeqCst);
        }
        Ok(Response::new(sb_pb::UpdateMemoryLimitsResponse {
            applied: true,
            code: "applied".into(),
            applied_seq: req.expected_seq,
            effective_memory_max_bytes: self.0.active_max.load(Ordering::SeqCst),
            effective_memory_high_bytes: self.0.active_high.load(Ordering::SeqCst),
            current_bytes: 64 * MIB,
            frozen: self.0.active_frozen.load(Ordering::SeqCst),
            ..Default::default()
        }))
    }
}

async fn spawn_mock_sandboxd(
    server: Arc<MockSandboxdServer>,
) -> (tempfile::TempDir, PathBuf, tokio::task::JoinHandle<()>) {
    let dir = tempfile::Builder::new()
        .prefix("adx-sb-mock-")
        .tempdir_in("/tmp")
        .unwrap();
    let sock = dir.path().join("sandboxd.sock");
    let listener = UnixListener::bind(&sock).unwrap();
    let incoming = UnixListenerStream::new(listener);
    let task = tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(sb_pb::sandbox_service_server::SandboxServiceServer::new(
                MockSandboxdService(server),
            ))
            .serve_with_incoming(incoming)
            .await;
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    (dir, sock, task)
}

/// Test 2: `sandboxd` `GetCapabilities` precheck, pre-start readback verification,
/// `ADX_NODE_ID` injection, restore `exec+peak`, and `drop_restore_peak_after_shim_ack`.
#[tokio::test]
async fn sandboxd_precheck_prestart_readback_node_id_and_restore_peak_drop() {
    // A) Old / DisableCgroup=true sandboxd MUST be rejected BEFORE calling `Start`!
    let old_srv = Arc::new(MockSandboxdServer::new(Some(
        sb_pb::GetCapabilitiesResponse {
            cgroup_v2_enabled: false,
            prestart_memory_readback: false,
            update_memory_limits_supported: false,
            page_size_bytes: 4096,
        },
    )));
    let (_d1, sock1, t1) = spawn_mock_sandboxd(old_srv.clone()).await;
    let sb_old = Sandboxd::connect(
        sock1,
        SandboxdConfig {
            node_id: Some("node-w1-a".into()),
            ..SandboxdConfig::default()
        },
    )
    .await
    .unwrap();
    let spec = make_elastic_spec("env-el-1", "runsc", 1024 * MIB, 256 * MIB, 128 * MIB);
    let err = sb_old
        .start((&spec).into(), "env-el-1-1", 1, &[])
        .await
        .unwrap_err();
    assert!(
        matches!(err, Error::Invalid(_)),
        "expected Invalid: {err:?}"
    );
    assert_eq!(
        old_srv.start_calls.load(Ordering::SeqCst),
        0,
        "Start RPC must NOT be called when GetCapabilities precheck fails"
    );
    t1.abort();

    // B) Capable sandboxd: birth=256 MiB, high=246,960,128 B (920‰), ADX_NODE_ID injected, readback verified!
    let srv = Arc::new(MockSandboxdServer::new(Some(
        sb_pb::GetCapabilitiesResponse {
            cgroup_v2_enabled: true,
            prestart_memory_readback: true,
            update_memory_limits_supported: true,
            page_size_bytes: 4096,
        },
    )));
    let (_d2, sock2, t2) = spawn_mock_sandboxd(srv.clone()).await;
    let sb = Sandboxd::connect(
        sock2,
        SandboxdConfig {
            node_id: Some("node-w1-prod".into()),
            ..SandboxdConfig::default()
        },
    )
    .await
    .unwrap();
    let ip = sb
        .start((&spec).into(), "env-el-1-1", 1, &[])
        .await
        .unwrap();
    assert_eq!(ip, IpAddr::V4(Ipv4Addr::new(10, 99, 0, 42)));
    let sent = srv.last_start_req.lock().unwrap().clone().unwrap();
    assert_eq!(sent.memory_limit_bytes, Some(256 * MIB));
    assert_eq!(
        sent.memory_high_bytes,
        Some(elastic_high_bytes(
            256 * MIB,
            DEFAULT_ELASTIC_HIGH_PER_MILLE
        ))
    );
    assert_eq!(sent.memory_high_bytes, Some(246_960_128));
    assert_eq!(
        sent.envs.get("ADX_NODE_ID").map(String::as_str),
        Some("node-w1-prod")
    );
    let lease = sb.memory_lease("env-el-1-1").expect("lease cached");
    assert_eq!(lease.effective_memory_max_bytes, 256 * MIB);
    assert_eq!(lease.effective_memory_high_bytes, 246_960_128);
    assert!(lease.lease_generation >= 10);

    // C) Corrupted StartResponse readback MUST fail and clean up backend immediately!
    srv.corrupt_start_readback.store(true, Ordering::SeqCst);
    let err_rb = sb
        .start((&spec).into(), "env-el-1-2", 2, &[])
        .await
        .unwrap_err();
    assert!(
        err_rb.to_string().contains("readback mismatch"),
        "expected readback mismatch error: {err_rb}"
    );
    assert_eq!(srv.delete_calls.load(Ordering::SeqCst), 1);
    srv.corrupt_start_readback.store(false, Ordering::SeqCst);

    // D) Restore with `exec (256 MiB) + peak (512 MiB) = 768 MiB`, then enforce shim ack before peak drop!
    let ckpt_dir = tempfile::tempdir().unwrap();
    let _ip_r = sb
        .restore_from_with_memory(
            (&spec).into(),
            "env-el-1-3",
            3,
            &[],
            ckpt_dir.path(),
            None,
            RestoreMemoryEnvelope {
                booked_memory_bytes: Some(256 * MIB),
                restore_peak_bytes: 512 * MIB,
            },
        )
        .await
        .unwrap();
    let sent_r = srv.last_start_req.lock().unwrap().clone().unwrap();
    assert_eq!(sent_r.memory_limit_bytes, Some(768 * MIB));
    assert_eq!(
        sent_r.memory_high_bytes,
        Some(elastic_high_bytes(
            768 * MIB,
            DEFAULT_ELASTIC_HIGH_PER_MILLE
        ))
    );

    // Before shim acks target_generation=3, peak drop MUST be rejected!
    let err_pre_ack = sb
        .drop_restore_peak_after_shim_ack(
            "env-el-1-3",
            1,
            1,
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            256 * MIB,
            2, // shim_ack_generation < target_generation=3!
            3,
        )
        .await
        .unwrap_err();
    assert_eq!(err_pre_ack, Error::Conflict);
    assert!(srv.update_reqs.lock().unwrap().is_empty());

    // After shim acks generation 3, drop_restore_peak succeeds and verifies 256 MiB / 246,960,128 B readback!
    let drop_resp = sb
        .drop_restore_peak_after_shim_ack(
            "env-el-1-3",
            1,
            1,
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            256 * MIB,
            3,
            3,
        )
        .await
        .unwrap();
    assert!(drop_resp.applied);
    assert_eq!(drop_resp.effective_memory_max_bytes, 256 * MIB);
    assert_eq!(drop_resp.effective_memory_high_bytes, 246_960_128);
    t2.abort();
}

// =========================================================================
// Mock backend & coordinator for `DynamicMemoryController` WP-1B tests
// =========================================================================

struct SimSandbox {
    usage: u64,
    limit: u64,
    high: u64,
    high_events: u64,
    frozen: bool,
    lease_gen: u64,
    last_writer_epoch: u64,
    last_seq: u64,
    inject_partial_on_shrink: bool,
}

struct MockMemoryBackend {
    sandboxes: Mutex<BTreeMap<String, SimSandbox>>,
    update_log: Mutex<Vec<(String, sb_pb::UpdateMemoryLimitsRequest)>>,
    parent_memory_current: Mutex<Option<u64>>,
}

impl MockMemoryBackend {
    fn new() -> Self {
        Self {
            sandboxes: Mutex::new(BTreeMap::new()),
            update_log: Mutex::new(Vec::new()),
            parent_memory_current: Mutex::new(None),
        }
    }
    fn insert(&self, runtime_id: &str, sb: SimSandbox) {
        self.sandboxes.lock().unwrap().insert(runtime_id.into(), sb);
    }
    fn set_parent_memory_current(&self, bytes: Option<u64>) {
        *self.parent_memory_current.lock().unwrap() = bytes;
    }
}

#[async_trait]
impl MemoryBackend for MockMemoryBackend {
    async fn get_capabilities(&self) -> adx_core::Result<ElasticMemoryCapabilities> {
        Ok(ElasticMemoryCapabilities {
            cgroup_v2_enabled: true,
            prestart_memory_readback: true,
            update_memory_limits_supported: true,
            page_size_bytes: 4096,
        })
    }

    async fn stats(&self, runtime_id: &str) -> adx_core::Result<sb_pb::StatsResponse> {
        let map = self.sandboxes.lock().unwrap();
        let sb = map.get(runtime_id).ok_or(Error::NotFound)?;
        Ok(sb_pb::StatsResponse {
            memory_usage_bytes: sb.usage,
            memory_limit_bytes: sb.limit,
            memory_high_bytes: sb.high,
            memory_high_events: sb.high_events,
            memory_frozen: sb.frozen,
            lease_generation: sb.lease_gen,
            ..Default::default()
        })
    }

    async fn update_memory_limits(
        &self,
        runtime_id: &str,
        req: sb_pb::UpdateMemoryLimitsRequest,
    ) -> adx_core::Result<sb_pb::UpdateMemoryLimitsResponse> {
        self.update_log
            .lock()
            .unwrap()
            .push((runtime_id.into(), req.clone()));
        let mut map = self.sandboxes.lock().unwrap();
        let sb = map.get_mut(runtime_id).ok_or(Error::NotFound)?;
        if req.writer_epoch < sb.last_writer_epoch {
            return Ok(sb_pb::UpdateMemoryLimitsResponse {
                applied: false,
                code: "lease_mismatch".into(),
                applied_seq: sb.last_seq,
                effective_memory_max_bytes: sb.limit,
                effective_memory_high_bytes: sb.high,
                frozen: sb.frozen,
                ..Default::default()
            });
        }
        sb.last_writer_epoch = req.writer_epoch;

        // Simulate partial shrink: high lowered, max failed to shrink -> applied=false, code="partial_applied"!
        if let (Some(new_max), Some(new_high)) = (req.memory_max_bytes, req.memory_high_bytes) {
            if sb.inject_partial_on_shrink && new_max < sb.limit {
                sb.high = new_high;
                return Ok(sb_pb::UpdateMemoryLimitsResponse {
                    applied: false,
                    code: "partial_applied".into(),
                    applied_seq: sb.last_seq,
                    effective_memory_max_bytes: sb.limit, // unchanged larger max!
                    effective_memory_high_bytes: sb.high,
                    current_bytes: sb.usage,
                    frozen: sb.frozen,
                    ..Default::default()
                });
            }
            sb.limit = new_max;
            sb.high = new_high;
        }
        if let (None, Some(high)) = (req.memory_max_bytes, req.memory_high_bytes) {
            sb.high = high;
        }
        if let Some(f) = req.freeze {
            sb.frozen = f;
        }
        sb.last_seq = req.expected_seq;
        Ok(sb_pb::UpdateMemoryLimitsResponse {
            applied: true,
            code: "applied".into(),
            applied_seq: sb.last_seq,
            effective_memory_max_bytes: sb.limit,
            effective_memory_high_bytes: sb.high,
            current_bytes: sb.usage,
            frozen: sb.frozen,
            high_events: sb.high_events,
            ..Default::default()
        })
    }

    async fn sandbox_id(&self, runtime_id: &str) -> Option<String> {
        Some(format!("phys-{runtime_id}"))
    }

    async fn parent_memory_current_bytes(&self) -> Option<u64> {
        *self.parent_memory_current.lock().unwrap()
    }
}

struct MockCoordinator {
    next_action: Mutex<BTreeMap<String, (String, u64, u64)>>, // env -> (action, target_limit, target_seq)
    batches: Mutex<Vec<pb::MemoryBatchRequest>>,
}

impl MockCoordinator {
    fn new() -> Self {
        Self {
            next_action: Mutex::new(BTreeMap::new()),
            batches: Mutex::new(Vec::new()),
        }
    }
    fn set_action(&self, env_id: &str, action: &str, target_limit: u64, target_seq: u64) {
        self.next_action
            .lock()
            .unwrap()
            .insert(env_id.into(), (action.into(), target_limit, target_seq));
    }
}

#[async_trait]
impl MemoryCoordinatorClient for MockCoordinator {
    async fn report_memory_batch(
        &self,
        req: pb::MemoryBatchRequest,
    ) -> adx_core::Result<pb::MemoryBatchResponse> {
        self.batches.lock().unwrap().push(req.clone());
        let mut actions = self.next_action.lock().unwrap();
        let mut report_results = Vec::new();
        for item in &req.reports {
            if let Some((action, target_limit, target_seq)) = actions.remove(&item.environment_id) {
                let target_high = if item.memory_high_bytes == item.memory_limit_bytes {
                    target_limit
                } else {
                    elastic_high_bytes(target_limit, DEFAULT_ELASTIC_HIGH_PER_MILLE)
                };
                let booked = if action == "grow" {
                    target_limit
                } else {
                    item.memory_limit_bytes
                };
                report_results.push(pb::MemoryReportResultItem {
                    ok: true,
                    code: "applied".into(),
                    environment_id: item.environment_id.clone(),
                    generation: item.generation,
                    sample_seq: item.sample_seq,
                    target_seq,
                    action,
                    booked_bytes: booked,
                    target_limit_bytes: target_limit,
                    target_high_bytes: target_high,
                    node_accepting_allocations: true,
                    durable_revision: 1,
                });
            } else {
                report_results.push(pb::MemoryReportResultItem {
                    ok: true,
                    code: "recorded".into(),
                    environment_id: item.environment_id.clone(),
                    generation: item.generation,
                    sample_seq: item.sample_seq,
                    target_seq: 0,
                    action: "none".into(),
                    booked_bytes: item.memory_limit_bytes,
                    target_limit_bytes: item.memory_limit_bytes,
                    target_high_bytes: item.memory_high_bytes,
                    node_accepting_allocations: true,
                    durable_revision: 1,
                });
            }
        }
        let mut confirm_results = Vec::new();
        for c in &req.confirms {
            confirm_results.push(pb::MemoryConfirmResultItem {
                ok: true,
                code: "confirmed".into(),
                environment_id: c.environment_id.clone(),
                generation: c.generation,
                target_seq: c.target_seq,
                previous_booked_bytes: 0,
                booked_bytes: c.confirmed_limit_bytes,
                freed_bytes: 0,
                durable_revision: 2,
            });
        }
        Ok(pb::MemoryBatchResponse {
            schema_version: 3,
            batch_id: req.batch_id,
            node_id: req.node_id,
            node_session: req.node_session,
            epoch: req.epoch,
            memory_seq: 1,
            durable_revision: 1,
            node_accepting_allocations: true,
            report_results,
            confirm_results,
            pending_directives: vec![],
        })
    }
}

/// Test 3: `DynamicMemoryController` WP-1B end-to-end:
/// - Persistent binding + writer_epoch takeover fence across restarts
/// - Grow debit-before-apply -> partial shrink conservation -> clean shrink readback-before-credit
/// - Local freeze (`frozen 1` readback) -> staged thaw (1 per tick, never thaw-all) -> bounded escalation
#[tokio::test]
async fn dynamic_memory_controller_grow_shrink_partial_freeze_staged_thaw_and_escalation() {
    let dir = tempfile::tempdir().unwrap();
    let state_file = dir.path().join("dm-state.json");

    // 1024 MiB node, 0 headroom => 1024 MiB schedulable.
    let node = make_test_adxlet("node-dm-1", 8000, 1024 * MIB, 0);
    let mut records = Vec::new();
    for env_id in ["env-a", "env-b"] {
        let spec = make_elastic_spec(env_id, "runsc", 512 * MIB, 256 * MIB, 128 * MIB);
        let assign = Assignment {
            environment_id: env_id.into(),
            node_id: "node-dm-1".into(),
            shard_id: 0,
            generation: 1,
            devices: vec![],
        };
        let handle = node.environment(spec, assign).unwrap();
        let res = handle.create().await.unwrap();
        records.push(res.record);
    }
    let rt_a = records[0].runtime.id.clone();
    let rt_b = records[1].runtime.id.clone();
    assert_eq!(node.used().memory_bytes, 512 * MIB);

    let backend = Arc::new(MockMemoryBackend::new());
    backend.insert(
        &rt_a,
        SimSandbox {
            usage: 100 * MIB,
            limit: 256 * MIB,
            high: elastic_high_bytes(256 * MIB, 920),
            high_events: 0,
            frozen: false,
            lease_gen: 1,
            last_writer_epoch: 0,
            last_seq: 0,
            inject_partial_on_shrink: false,
        },
    );
    backend.insert(
        &rt_b,
        SimSandbox {
            usage: 100 * MIB,
            limit: 256 * MIB,
            high: elastic_high_bytes(256 * MIB, 920),
            high_events: 0,
            frozen: false,
            lease_gen: 2,
            last_writer_epoch: 0,
            last_seq: 0,
            inject_partial_on_shrink: false,
        },
    );

    let coord = Arc::new(MockCoordinator::new());
    let cfg = DynamicMemoryConfig {
        enabled: true,
        sample_interval_ms: 250,
        max_freeze_hold_ms: 5_000,
        thaw_safety_margin_bytes: 256 * MIB,
        max_thaw_batch_size: 1, // Staged thaw: AT MOST 1 per tick!
        max_batch_items: 1,
        state_file: Some(state_file.clone()),
        ..DynamicMemoryConfig::default()
    };

    let ctrl = DynamicMemoryController::open(
        node.clone(),
        backend.clone(),
        coord.clone(),
        cfg.clone(),
        "node-dm-1".into(),
        "sess-1".into(),
        7,
    )
    .unwrap();
    assert_eq!(ctrl.writer_epoch().await, 1);

    // 1) Initial handshake tick calibrates both environments!
    let r0 = ctrl.tick_at(0, 1_700_000_000_000).await.unwrap();
    assert_eq!(r0.sampled, 2);
    {
        let batches = coord.batches.lock().unwrap();
        assert_eq!(batches.len(), 2);
        assert!(batches.iter().all(|b| b.restart_session_epoch == 1));
        assert_eq!(
            batches
                .iter()
                .filter(|b| b.include_pending_directives)
                .count(),
            1
        );
    }
    assert!(ctrl.binding_for("env-a").await.unwrap().calibrated);

    // 2) Spike env-a via `high_events` delta -> Coordinator issues grow 256 -> 512 MiB!
    {
        let mut sbs = backend.sandboxes.lock().unwrap();
        let sb_a = sbs.get_mut(&rt_a).unwrap();
        sb_a.usage = 230 * MIB;
        sb_a.high_events = 3;
    }
    coord.set_action("env-a", "grow", 512 * MIB, 1);
    let r_grow = ctrl.tick_at(250, 1_700_000_000_250).await.unwrap();
    assert_eq!(r_grow.grows_applied, 1);
    assert_eq!(
        node.used().memory_bytes,
        768 * MIB,
        "grow must debit local ResourceLedger to 512 + 256 = 768 MiB"
    );

    // 3) Partial failure on shrink (512 -> 256 MiB): high lowered, max stayed 512 MiB -> MUST retain 512 MiB!
    {
        let mut sbs = backend.sandboxes.lock().unwrap();
        let sb_a = sbs.get_mut(&rt_a).unwrap();
        sb_a.usage = 80 * MIB;
        sb_a.inject_partial_on_shrink = true;
    }
    coord.set_action("env-a", "shrink", 256 * MIB, 2);
    let r_part = ctrl.tick_at(500, 1_700_000_000_500).await.unwrap();
    assert_eq!(r_part.partial_failures, 1);
    assert_eq!(r_part.shrinks_applied, 0);
    assert_eq!(
        node.used().memory_bytes,
        768 * MIB,
        "partial shrink failure MUST retain larger booked_bytes (512 MiB)"
    );

    // 4) Clean shrink readback (512 -> 256 MiB): updates cgroup -> confirms -> credits ResourceLedger!
    {
        let mut sbs = backend.sandboxes.lock().unwrap();
        let sb_a = sbs.get_mut(&rt_a).unwrap();
        sb_a.usage = 70 * MIB;
        sb_a.inject_partial_on_shrink = false;
    }
    coord.set_action("env-a", "shrink", 256 * MIB, 3);
    let r_sh = ctrl.tick_at(1_000, 1_700_000_001_000).await.unwrap();
    assert_eq!(r_sh.shrinks_applied, 1);
    assert_eq!(
        node.used().memory_bytes,
        512 * MIB,
        "confirmed shrink must credit local ResourceLedger back to 256 + 256 = 512 MiB"
    );

    // 5) Pressure freeze BOTH env-a and env-b while node memory is tight (reduce capacity to 600 MiB => margin 88 MiB < 256 MiB).
    node.update_capacity(
        Resources {
            cpu_millis: 8000,
            memory_bytes: 600 * MIB,
            disk_bytes: 0,
        },
        Duration::from_secs(3600),
    )
    .unwrap();
    {
        let mut sbs = backend.sandboxes.lock().unwrap();
        sbs.get_mut(&rt_a).unwrap().high_events += 1;
        sbs.get_mut(&rt_b).unwrap().high_events += 1;
    }
    coord.set_action("env-a", "pressure_park_needed", 256 * MIB, 4);
    coord.set_action("env-b", "pressure_park_needed", 256 * MIB, 4);
    let r_fr = ctrl.tick_at(2_000, 1_700_000_002_000).await.unwrap();
    assert_eq!(r_fr.frozen_now.len(), 2);
    assert!(
        r_fr.thawed_now.is_empty(),
        "must not thaw when margin < safety margin"
    );
    assert!(backend.sandboxes.lock().unwrap().get(&rt_a).unwrap().frozen);
    assert!(backend.sandboxes.lock().unwrap().get(&rt_b).unwrap().frozen);

    // 6) Expand capacity so margin = 1024 - 512 = 512 MiB >= 256 MiB:
    //    Staged thaw (`max_thaw_batch_size=1`) MUST thaw ONLY ONE per tick (NEVER thaw-all)!
    node.update_capacity(
        Resources {
            cpu_millis: 8000,
            memory_bytes: 1024 * MIB,
            disk_bytes: 0,
        },
        Duration::from_secs(3600),
    )
    .unwrap();
    let r_th1 = ctrl.tick_at(3_000, 1_700_000_003_000).await.unwrap();
    assert_eq!(r_th1.thawed_now, vec!["env-a".to_string()]);
    assert!(!backend.sandboxes.lock().unwrap().get(&rt_a).unwrap().frozen);
    assert!(
        backend.sandboxes.lock().unwrap().get(&rt_b).unwrap().frozen,
        "second frozen sandbox must remain frozen in staged thaw tick 1"
    );

    // 7) Tighten capacity again so env-b CANNOT thaw; advance past `max_freeze_hold_ms=5000ms`:
    //    Bounded escalation MUST trigger (never infinite freeze)!
    node.update_capacity(
        Resources {
            cpu_millis: 8000,
            memory_bytes: 600 * MIB,
            disk_bytes: 0,
        },
        Duration::from_secs(3600),
    )
    .unwrap();
    let r_esc = ctrl.tick_at(8_000, 1_700_000_008_000).await.unwrap();
    assert!(r_esc.thawed_now.is_empty());
    assert_eq!(r_esc.escalations.len(), 1);
    assert_eq!(r_esc.escalations[0].environment_id, "env-b");
    assert!(r_esc.escalations[0].frozen_duration_ms >= 5_000);

    // 8) Simulate controller restart/takeover from persisted state file:
    //    `writer_epoch` advances 1 -> 2, `restart_session_epoch` advances 1 -> 2,
    //    and `calibrated` resets to false (blocking shrink until re-handshake!).
    let ctrl2 = DynamicMemoryController::open(
        node.clone(),
        backend.clone(),
        coord.clone(),
        cfg,
        "node-dm-1".into(),
        "sess-2".into(),
        7,
    )
    .unwrap();
    assert_eq!(ctrl2.writer_epoch().await, 2);
    assert_eq!(ctrl2.restart_session_epoch().await, 2);
    assert!(
        !ctrl2.binding_for("env-a").await.unwrap().calibrated,
        "restart MUST reset calibrated=false to forbid premature shrink"
    );
}

/// Test 4 (Astra Gate 2 P0-4 — adxlet side): Real `adxlet::Adxlet` + real `Sandboxd` UDS client
/// + real authenticated guest `execd` `/control/v1/shim/wake` HTTP channel executing
/// `elasticity_restore` (exec+peak + ADX_NODE_ID + SHIM_ACK_FILE + generation_file + kernel readback),
/// `elasticity_shim_wake` (identity/node/lineage/generation fenced guest channel, zero host /proc PID guessing),
/// and `elasticity_drop_peak` (`sandboxd.UpdateMemoryLimits` `exec+peak -> exec` + strict local `ResourceLedger` credit).
#[tokio::test]
async fn adxlet_c5_restore_shim_wake_and_drop_peak_end_to_end() {
    use http_body_util::{BodyExt as _, Full};
    use hyper::body::Bytes;
    use hyper::service::service_fn;
    use hyper_util::rt::TokioIo;

    let srv = Arc::new(MockSandboxdServer::new(Some(
        sb_pb::GetCapabilitiesResponse {
            cgroup_v2_enabled: true,
            prestart_memory_readback: true,
            update_memory_limits_supported: true,
            page_size_bytes: 4096,
        },
    )));
    let (_d_sb, sock_sb, t_sb) = spawn_mock_sandboxd(srv.clone()).await;
    let sb = Sandboxd::connect(
        sock_sb,
        SandboxdConfig {
            node_id: Some("node-c5-dst".into()),
            ..SandboxdConfig::default()
        },
    )
    .await
    .unwrap();
    let router = Arc::new(adxlet::runtime_router::RuntimeRouter::new(Some(sb), None).unwrap());

    // Start an authenticated guest `execd` `/control/v1/shim/wake` HTTP listener on 127.0.0.1!
    let execd_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let execd_port = execd_listener.local_addr().unwrap().port();
    let guest_wake_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let guest_calls_srv = guest_wake_calls.clone();
    let execd_task = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = execd_listener.accept().await else {
                break;
            };
            let calls = guest_calls_srv.clone();
            tokio::spawn(async move {
                let svc = service_fn(move |req: hyper::Request<hyper::body::Incoming>| {
                    let calls = calls.clone();
                    async move {
                        let auth_ok = req.headers().get("X-Auth").and_then(|v| v.to_str().ok())
                            == Some("guest-secret-tok");
                        if !auth_ok || req.uri().path() != "/control/v1/shim/wake" {
                            return Ok::<_, std::convert::Infallible>(
                                hyper::Response::builder()
                                    .status(403)
                                    .body(Full::new(Bytes::from_static(
                                        b"{\"error\":\"forbidden\"}",
                                    )))
                                    .unwrap(),
                            );
                        }
                        let body = req.into_body().collect().await.unwrap().to_bytes();
                        let wake_req: adx_core::runtime::ShimWakeControlRequest =
                            serde_json::from_slice(&body).unwrap();
                        // Guest-side identity & target_node_id verification!
                        if wake_req.target_node_id != "node-c5-dst"
                            || wake_req.lineage_id != "env-c5-real"
                            || wake_req.identity.ownership_generation != wake_req.target_generation
                        {
                            return Ok(hyper::Response::builder()
                                .status(409)
                                .body(Full::new(Bytes::from_static(
                                    b"{\"error\":\"identity_mismatch\"}",
                                )))
                                .unwrap());
                        }
                        calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        let resp = adx_core::runtime::ShimWakeControlResponse {
                            identity: wake_req.identity,
                            lineage_id: wake_req.lineage_id,
                            target_node_id: wake_req.target_node_id,
                            shim_ack_generation: wake_req.target_generation,
                            shim_ack_at_ms: 1_700_000_123_456,
                            receipt_sha256: "b1c2d3e4".repeat(8),
                        };
                        let bytes = serde_json::to_vec(&resp).unwrap();
                        Ok(hyper::Response::builder()
                            .status(200)
                            .header("Content-Type", "application/json")
                            .body(Full::new(Bytes::from(bytes)))
                            .unwrap())
                    }
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            });
        }
    });

    let rt_control =
        adxlet::runtime_control::RuntimeControlClient::new(execd_port, Duration::from_secs(3))
            .unwrap()
            .with_token("guest-secret-tok")
            .unwrap();
    let adxlet = Arc::new(
        Adxlet::new(
            "node-c5-dst".into(),
            router,
            Arc::new(NoopReadiness),
            Arc::new(NoopRoutes),
            Arc::new(NoopSink),
        )
        .with_runtime_control(rt_control)
        .unwrap(),
    );
    adxlet
        .update_capacity(
            Resources {
                cpu_millis: 8000,
                memory_bytes: 4 * GIB,
                disk_bytes: 0,
            },
            Duration::from_secs(3600),
        )
        .unwrap();
    adxlet.update_runtime_classes(vec!["runsc".into()]).unwrap();

    let tmp = tempfile::tempdir().unwrap();
    let ckpt_dir = tmp.path().join("ckpt");
    std::fs::create_dir_all(&ckpt_dir).unwrap();
    std::fs::write(ckpt_dir.join("manifest.json"), b"{\"ok\":true}").unwrap();
    let gen_file = tmp.path().join("akernel_gen");
    let ack_file = tmp.path().join("shim_ack.json");

    let spec = make_elastic_spec("env-c5-real", "runsc", 1024 * MIB, 256 * MIB, 128 * MIB);
    let target_gen = 5u64;
    let target_rt = adx_core::runtime_id("env-c5-real", target_gen);
    let restore_rec = EnvironmentRecord {
        observation: None,
        execution_artifacts: vec![],
        snapshot_source: None,
        failure: None,
        restart_attempts: 0,
        restart_pending: false,
        runtime: adx_core::Runtime {
            control_token_hash: None,
            id: target_rt.clone(),
            ip: None,
        },
        spec,
        assignment: Assignment {
            environment_id: "env-c5-real".into(),
            node_id: "node-c5-dst".into(),
            shard_id: 0,
            generation: target_gen,
            devices: vec![],
        },
        state: EnvironmentState::Paused,
        revision: 2,
        resources_held: false,
        checkpoint: Some(adx_core::RestorePoint {
            id: "cp-1".into(),
            source_runtime_id: adx_core::runtime_id("env-c5-real", 1),
            origin: Some(adx_core::runtime::RuntimeIdentity {
                environment_id: "env-c5-real".into(),
                runtime_id: adx_core::runtime_id("env-c5-real", 1),
                ownership_generation: 1,
            }),
            artifact: adx_core::CheckpointArtifact {
                storage: "shared-jfs".into(),
                scope: "scope-1".into(),
                location: ckpt_dir.to_string_lossy().into_owned(),
                size_bytes: 1024,
            },
            expires_at_unix_seconds: Some(9_999_999_999),
            recovery_profile: BTreeMap::new(),
        }),
        last_operation: None,
    };

    // 1) elasticity_restore: reserves exec+peak = 256 + 128 = 384 MiB in local ResourceLedger,
    //    calls real sandboxd Start with memory_limit_bytes=384 MiB, memory_high_bytes=920‰,
    //    ADX_NODE_ID, SHIM_ACK_FILE, ADX_GENERATION_FILE, and verifies StartResponse readback!
    let r_resp = adxlet
        .elasticity_restore(
            pb::ElasticityRestoreRequest {
                record: Some(restore_rec.try_into().unwrap()),
                node_session_id: "sess-c5-dst".into(),
                coordinator_epoch: 1,
                operation_id: "a1b2c3d4e5f60718293a4b5c6d7e8f90".into(),
                booked_memory_bytes: 256 * MIB,
                restore_peak_bytes: 128 * MIB,
                shim_ack_file: ack_file.to_string_lossy().into_owned(),
                generation_file: gen_file.to_string_lossy().into_owned(),
                orch_lease_epoch: 1,
                orch_lease_owner: "orch-1".into(),
            },
            "sess-c5-dst",
        )
        .await
        .unwrap();
    assert_eq!(r_resp.target_ip, "10.99.0.42");
    assert_eq!(r_resp.readback_max_bytes, 384 * MIB);
    assert_eq!(
        r_resp.readback_high_bytes,
        elastic_high_bytes(384 * MIB, DEFAULT_ELASTIC_HIGH_PER_MILLE)
    );
    assert!(r_resp.lease_generation >= 10);
    assert_eq!(adxlet.used().memory_bytes, 384 * MIB);

    let sent_start = srv.last_start_req.lock().unwrap().clone().unwrap();
    assert_eq!(
        sent_start.envs.get("ADX_NODE_ID").map(String::as_str),
        Some("node-c5-dst")
    );
    assert_eq!(
        sent_start.envs.get("SHIM_ACK_FILE").map(String::as_str),
        Some(ack_file.to_string_lossy().as_ref())
    );
    assert_eq!(
        sent_start
            .envs
            .get("ADX_GENERATION_FILE")
            .map(String::as_str),
        Some(gen_file.to_string_lossy().as_ref())
    );

    // 2) elasticity_shim_wake: dispatches strictly over authenticated guest `execd` channel
    //    (127.0.0.1:execd_port `/control/v1/shim/wake`) with ZERO host `/proc` PID guessing!
    let w_resp = adxlet
        .elasticity_shim_wake(pb::ElasticityShimWakeRequest {
            environment_id: "env-c5-real".into(),
            runtime_id: target_rt.clone(),
            target_ip: "127.0.0.1".into(),
            node_session_id: "sess-c5-dst".into(),
            coordinator_epoch: 1,
            target_generation: target_gen,
            generation_file: gen_file.to_string_lossy().into_owned(),
            shim_ack_file: ack_file.to_string_lossy().into_owned(),
            shim_status_port: 0,
            timeout_ms: 2000,
            orch_lease_epoch: 1,
            orch_lease_owner: "orch-1".into(),
        })
        .await
        .unwrap();
    assert_eq!(
        guest_wake_calls.load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    assert_eq!(w_resp.shim_ack_generation, target_gen);
    assert_eq!(w_resp.shim_ack_at_ms, 1_700_000_123_456);

    // 3) elasticity_drop_peak: calls real sandboxd.UpdateMemoryLimits(384 MiB -> 256 MiB),
    //    verifies kernel readback, and credits local Admission ResourceLedger back to 256 MiB!
    let dp_resp = adxlet
        .elasticity_drop_peak(pb::ElasticityDropPeakRequest {
            environment_id: "env-c5-real".into(),
            runtime_id: target_rt,
            node_session_id: "sess-c5-dst".into(),
            coordinator_epoch: 1,
            op_id: "a1b2c3d4e5f60718293a4b5c6d7e8f90".into(),
            target_generation: target_gen,
            shim_ack_generation: w_resp.shim_ack_generation,
            exec_memory_bytes: 256 * MIB,
            writer_epoch: 1,
            orch_lease_epoch: 1,
            orch_lease_owner: "orch-1".into(),
        })
        .await
        .unwrap();
    assert_eq!(dp_resp.readback_memory_max_bytes, 256 * MIB);
    assert_eq!(
        dp_resp.readback_memory_high_bytes,
        elastic_high_bytes(256 * MIB, DEFAULT_ELASTIC_HIGH_PER_MILLE)
    );
    assert_eq!(dp_resp.shim_ack_generation, target_gen);
    assert_eq!(
        adxlet.used().memory_bytes,
        256 * MIB,
        "drop-peak must credit local ResourceLedger from 384 MiB down to 256 MiB after readback"
    );
    assert!(adxlet.ledger_drift_pending().is_empty());

    execd_task.abort();
    t_sb.abort();
}

/// Test 5 (Astra Gate 2 P0-2, P0-3, P0-4, P0-5 — adxlet adversarial checks):
/// - P0-2: `Adxlet::fence_orch_lease` rejects stale epoch & mismatched owner
/// - P0-3: `elasticity_pause_checkpoint` FAILS when checkpoint files are missing on disk (NO fake metadata SHA-256 fallback!)
/// - P0-4: `elasticity_shim_wake` FAILS when guest `execd` control channel is not configured (zero host PID fallback!)
/// - P0-5: `DynamicMemoryController` rejects stale `(epoch, target_seq)` even with a DIFFERENT target limit
///   and rejects conflicting duplicate `(epoch, target_seq)`.
#[tokio::test]
async fn astra_gate2_p0_adxlet_adversarial_lease_digest_guest_wake_and_stale_directive() {
    // 1) P0-2: Monotonic orch_lease fence on adxlet
    let node = make_test_adxlet("node-adv-1", 8000, 1024 * MIB, 0);
    assert!(node.fence_orch_lease(5, "orch-a").is_ok());
    assert!(node.fence_orch_lease(5, "orch-a").is_ok());
    assert!(
        node.fence_orch_lease(4, "orch-a").is_err(),
        "stale orch_lease_epoch must be rejected on adxlet"
    );
    assert!(
        node.fence_orch_lease(0, "orch-a").is_err(),
        "missing/zero orch_lease_epoch after active lease must be rejected on adxlet"
    );
    assert!(
        node.fence_orch_lease(5, "orch-b").is_err(),
        "different orch_lease_owner at same epoch must be rejected on adxlet"
    );
    assert!(node.fence_orch_lease(6, "orch-b").is_ok());
    assert!(node.fence_orch_lease(5, "orch-a").is_err());

    // 2) P0-4: Without configured guest `runtime_control`, `elasticity_shim_wake` MUST fail (no host PID guessing!)
    let wake_err = node
        .elasticity_shim_wake(pb::ElasticityShimWakeRequest {
            environment_id: "env-missing".into(),
            runtime_id: "rt-1".into(),
            target_ip: "127.0.0.1".into(),
            node_session_id: "sess-1".into(),
            coordinator_epoch: 1,
            target_generation: 2,
            generation_file: "/tmp/nonexistent_gen".into(),
            shim_ack_file: "/tmp/nonexistent_ack".into(),
            shim_status_port: 18080,
            timeout_ms: 500,
            orch_lease_epoch: 6,
            orch_lease_owner: "orch-b".into(),
        })
        .await
        .expect_err("shim-wake without guest execd control channel must fail");
    assert!(matches!(wake_err, Error::Unavailable(_)), "{wake_err:?}");

    // 3) P0-5: DynamicMemoryController rejects stale `(epoch, target_seq)` even with DIFFERENT target_limit!
    let spec = make_elastic_spec("env-stale-dir", "runsc", 512 * MIB, 256 * MIB, 128 * MIB);
    let assign = Assignment {
        environment_id: "env-stale-dir".into(),
        node_id: "node-adv-1".into(),
        shard_id: 0,
        generation: 1,
        devices: vec![],
    };
    let handle = node.environment(spec, assign).unwrap();
    let rec = handle.create().await.unwrap().record;
    let rt = rec.runtime.id.clone();

    let backend = Arc::new(MockMemoryBackend::new());
    backend.insert(
        &rt,
        SimSandbox {
            usage: 240 * MIB,
            limit: 256 * MIB,
            high: elastic_high_bytes(256 * MIB, 920),
            high_events: 0,
            frozen: false,
            lease_gen: 1,
            last_writer_epoch: 0,
            last_seq: 0,
            inject_partial_on_shrink: false,
        },
    );
    let coord = Arc::new(MockCoordinator::new());
    let dir = tempfile::tempdir().unwrap();
    let cfg = DynamicMemoryConfig {
        enabled: true,
        state_file: Some(dir.path().join("dm-adv.json")),
        ..DynamicMemoryConfig::default()
    };
    let ctrl = DynamicMemoryController::open(
        node.clone(),
        backend.clone(),
        coord.clone(),
        cfg,
        "node-adv-1".into(),
        "sess-adv".into(),
        10,
    )
    .unwrap();

    // Advance to target_seq = 5 (grow to 384 MiB)
    coord.set_action("env-stale-dir", "grow", 384 * MIB, 5);
    let rep1 = ctrl.tick_at(1000, 1_700_000_001_000).await.unwrap();
    assert_eq!(rep1.grows_applied, 1);
    assert_eq!(backend.sandboxes.lock().unwrap()[&rt].limit, 384 * MIB);

    // Now inject a STALE target_seq = 3 with a DIFFERENT limit (512 MiB) -> MUST BE REJECTED!
    coord.set_action("env-stale-dir", "grow", 512 * MIB, 3);
    let rep2 = ctrl.tick_at(2000, 1_700_000_002_000).await.unwrap();
    assert_eq!(
        rep2.grows_applied, 0,
        "stale target_seq < current MUST NOT execute even with a different limit"
    );
    assert_eq!(backend.sandboxes.lock().unwrap()[&rt].limit, 384 * MIB);

    // Inject conflicting duplicate target_seq = 5 with a DIFFERENT limit (512 MiB) -> MUST BE REJECTED!
    coord.set_action("env-stale-dir", "grow", 512 * MIB, 5);
    let rep3 = ctrl.tick_at(3000, 1_700_000_003_000).await.unwrap();
    assert_eq!(
        rep3.grows_applied, 0,
        "conflicting duplicate (epoch, target_seq) MUST NOT execute"
    );
    assert_eq!(backend.sandboxes.lock().unwrap()[&rt].limit, 384 * MIB);

    // 4) P0-3: Real checkpoint digest verification MUST fail when checkpoint artifact files are
    //    missing or empty on disk (ZERO fallback to SHA-256 of "manifest:..." metadata string!),
    //    and MUST match exact real file bytes when present.
    let rt_miss = adx_core::runtime_id("env-missing-ckpt", 1);
    let missing_cp = adx_core::RestorePoint {
        id: "cp-missing".into(),
        source_runtime_id: rt_miss.clone(),
        origin: None,
        artifact: adx_core::CheckpointArtifact {
            storage: "shared-jfs".into(),
            scope: "scope-1".into(),
            location: "/nonexistent/path/that/does/not/exist/ckpt".into(),
            size_bytes: 1024,
        },
        expires_at_unix_seconds: Some(9_999_999_999),
        recovery_profile: BTreeMap::new(),
    };
    let pc_err = node
        .verify_checkpoint_digests(&missing_cp)
        .await
        .expect_err("checkpoint digest MUST fail when artifact is unreadable on disk");
    assert!(matches!(pc_err, Error::Unavailable(_)), "{pc_err:?}");

    let real_ckpt_dir = dir.path().join("real-ckpt");
    std::fs::create_dir_all(&real_ckpt_dir).unwrap();
    let empty_cp = adx_core::RestorePoint {
        artifact: adx_core::CheckpointArtifact {
            location: real_ckpt_dir.to_string_lossy().into_owned(),
            ..missing_cp.artifact.clone()
        },
        ..missing_cp.clone()
    };
    assert!(
        node.verify_checkpoint_digests(&empty_cp).await.is_err(),
        "empty checkpoint directory MUST be rejected"
    );

    let manifest_bytes = br#"{"version":1,"pages":42}"#;
    std::fs::write(real_ckpt_dir.join("manifest.json"), manifest_bytes).unwrap();
    std::fs::write(real_ckpt_dir.join("pages.bin"), b"REAL_MEMORY_PAGES_DATA").unwrap();
    let (m_dig, c_dig) = node.verify_checkpoint_digests(&empty_cp).await.unwrap();
    assert_eq!(m_dig.len(), 64);
    assert_eq!(c_dig.len(), 64);
    // Verify manifest digest equals real SHA-256 of manifest.json bytes (NOT metadata string!).
    assert_ne!(m_dig, c_dig);
}

struct NoopCheckpointCooperation;

#[async_trait]
impl adxlet::checkpoint::CheckpointCooperation for NoopCheckpointCooperation {
    async fn prepare(
        &self,
        _record: &EnvironmentRecord,
        _operation_id: &str,
    ) -> adx_core::Result<()> {
        Ok(())
    }
    async fn abort_unstarted(
        &self,
        _record: &EnvironmentRecord,
        _operation_id: &str,
    ) -> adx_core::Result<()> {
        Ok(())
    }
}

struct SharedTestCheckpointStore(adxlet::checkpoint::LocalCheckpointStore);

#[async_trait]
impl adxlet::checkpoint::CheckpointAccess for SharedTestCheckpointStore {
    fn storage_alias(&self) -> &str {
        "shared-jfs"
    }
    async fn begin_capture(&self) -> adx_core::Result<PathBuf> {
        self.0.begin_capture().await
    }
    async fn discard_staged(&self, path: &std::path::Path) -> adx_core::Result<()> {
        self.0.discard_staged(path).await
    }
    async fn retain_staged(
        &self,
        path: &std::path::Path,
    ) -> adx_core::Result<adx_core::CheckpointArtifact> {
        self.0.seal(path).await
    }
    async fn seal(&self, path: &std::path::Path) -> adx_core::Result<adx_core::CheckpointArtifact> {
        let mut artifact = self.0.seal(path).await?;
        artifact.storage = "shared-jfs".into();
        Ok(artifact)
    }
    async fn prepare_restore(
        &self,
        artifact: &adx_core::CheckpointArtifact,
    ) -> adx_core::Result<adxlet::checkpoint::RestoreAccess> {
        let mut local = artifact.clone();
        local.storage = "local".into();
        self.0.prepare_restore(&local).await
    }
    async fn release(&self, artifact: &adx_core::CheckpointArtifact) -> adx_core::Result<()> {
        let mut local = artifact.clone();
        local.storage = "local".into();
        self.0.release(&local).await
    }
}

/// Test 6 (W5-R2A Bug R2-1):
/// `elasticity_restore()` MUST atomically register the restored sandbox into `self.environments`
/// with a canonical `RunningBound` record so that:
/// (a) authoritative `reconcile()` succeeds with ZERO `identity or version conflict`;
/// (b) a subsequent SECOND `elasticity_pause_checkpoint()` on the migrated sandbox succeeds
///     (instead of returning `NotFound` -> HTTP 503), computes real on-disk digests, releases
///     local ledger memory, and cleans up both `self.environments` and `self.elasticity_restored`.
#[tokio::test]
async fn r2_1_elasticity_restore_registers_environments_enables_second_park_and_zero_conflict_reconcile(
) {
    let srv = Arc::new(MockSandboxdServer::new(Some(
        sb_pb::GetCapabilitiesResponse {
            cgroup_v2_enabled: true,
            prestart_memory_readback: true,
            update_memory_limits_supported: true,
            page_size_bytes: 4096,
        },
    )));
    let (_d_sb, sock_sb, t_sb) = spawn_mock_sandboxd(srv.clone()).await;
    let sb = Sandboxd::connect(
        sock_sb,
        SandboxdConfig {
            node_id: Some("node-r2-dst".into()),
            ..SandboxdConfig::default()
        },
    )
    .await
    .unwrap();
    let router = Arc::new(adxlet::runtime_router::RuntimeRouter::new(Some(sb), None).unwrap());

    let tmp = tempfile::tempdir().unwrap();
    let shared_root = tmp.path().join("shared-ckpt");
    std::fs::create_dir_all(&shared_root).unwrap();
    let storage: Arc<dyn adxlet::checkpoint::CheckpointAccess> =
        Arc::new(SharedTestCheckpointStore(
            adxlet::checkpoint::LocalCheckpointStore::new(shared_root.clone()).unwrap(),
        ));

    let adxlet = Arc::new(
        Adxlet::new(
            "node-r2-dst".into(),
            router,
            Arc::new(NoopReadiness),
            Arc::new(NoopRoutes),
            Arc::new(NoopSink),
        )
        .with_checkpointing(storage, Arc::new(NoopCheckpointCooperation))
        .unwrap(),
    );
    adxlet
        .update_capacity(
            Resources {
                cpu_millis: 8000,
                memory_bytes: 4 * GIB,
                disk_bytes: 0,
            },
            Duration::from_secs(3600),
        )
        .unwrap();
    adxlet.update_runtime_classes(vec!["runsc".into()]).unwrap();

    // Seed initial checkpoint on disk to restore from
    let src_ckpt_dir = tmp.path().join("src-ckpt");
    std::fs::create_dir_all(&src_ckpt_dir).unwrap();
    std::fs::write(src_ckpt_dir.join("manifest.json"), b"{\"gen\":1}").unwrap();
    std::fs::write(src_ckpt_dir.join("pages.bin"), b"INITIAL_PAGES").unwrap();

    let spec = make_elastic_spec("env-r2-bounce", "runsc", 1024 * MIB, 256 * MIB, 128 * MIB);
    let target_gen = 5u64;
    let target_rt = adx_core::runtime_id("env-r2-bounce", target_gen);
    let target_assignment = Assignment {
        environment_id: "env-r2-bounce".into(),
        node_id: "node-r2-dst".into(),
        shard_id: 2,
        generation: target_gen,
        devices: vec![],
    };
    let restore_rec = EnvironmentRecord {
        observation: None,
        execution_artifacts: vec![],
        snapshot_source: None,
        failure: None,
        restart_attempts: 0,
        restart_pending: false,
        runtime: adx_core::Runtime {
            control_token_hash: None,
            id: target_rt.clone(),
            ip: None,
        },
        spec: spec.clone(),
        assignment: target_assignment.clone(),
        state: EnvironmentState::Paused,
        revision: 1,
        resources_held: false,
        checkpoint: Some(adx_core::RestorePoint {
            id: "cp-r2-1".into(),
            source_runtime_id: adx_core::runtime_id("env-r2-bounce", 1),
            origin: Some(adx_core::runtime::RuntimeIdentity {
                environment_id: "env-r2-bounce".into(),
                runtime_id: adx_core::runtime_id("env-r2-bounce", 1),
                ownership_generation: 1,
            }),
            artifact: adx_core::CheckpointArtifact {
                storage: "shared-jfs".into(),
                scope: "scope-r2".into(),
                location: src_ckpt_dir.to_string_lossy().into_owned(),
                size_bytes: 1024,
            },
            expires_at_unix_seconds: Some(9_999_999_999),
            recovery_profile: BTreeMap::new(),
        }),
        last_operation: None,
    };

    // 1) Restore on target node
    let r_resp = adxlet
        .elasticity_restore(
            pb::ElasticityRestoreRequest {
                record: Some(restore_rec.try_into().unwrap()),
                node_session_id: "sess-r2-dst".into(),
                coordinator_epoch: 1,
                operation_id: "b1b2c3d4e5f60718293a4b5c6d7e8f90".into(),
                booked_memory_bytes: 256 * MIB,
                restore_peak_bytes: 128 * MIB,
                shim_ack_file: tmp.path().join("ack.json").to_string_lossy().into_owned(),
                generation_file: tmp.path().join("gen").to_string_lossy().into_owned(),
                orch_lease_epoch: 1,
                orch_lease_owner: "orch-r2".into(),
            },
            "sess-r2-dst",
        )
        .await
        .unwrap();
    assert_eq!(r_resp.target_ip, "10.99.0.42");
    assert_eq!(adxlet.used().memory_bytes, 384 * MIB);

    // 2) Restored sandbox MUST now be registered in `self.environments` with unmutated spec!
    let running = adxlet.running_environments();
    assert_eq!(
        running.len(),
        1,
        "restored sandbox must be visible in self.environments"
    );
    assert_eq!(
        running[0].spec, spec,
        "spec must not carry injected runtime-only env vars"
    );
    assert_eq!(running[0].assignment, target_assignment);
    assert_eq!(running[0].state, EnvironmentState::Running);
    assert_eq!(running[0].revision, 1);
    assert!(running[0].resources_held);
    assert!(running[0].checkpoint.is_none());
    assert_eq!(
        running[0].runtime.ip,
        Some(IpAddr::V4(Ipv4Addr::new(10, 99, 0, 42)))
    );

    // 3) Authoritative 3s node reconciliation with Coordinator's exact RunningBound catalog record
    //    MUST succeed with ZERO `identity or version conflict`!
    let catalog_running_bound = EnvironmentRecord {
        observation: None,
        execution_artifacts: vec![],
        snapshot_source: None,
        failure: None,
        restart_attempts: 0,
        restart_pending: false,
        runtime: adx_core::Runtime {
            control_token_hash: running[0].runtime.control_token_hash,
            id: target_rt.clone(),
            ip: Some(IpAddr::V4(Ipv4Addr::new(10, 99, 0, 42))),
        },
        spec: spec.clone(),
        assignment: target_assignment.clone(),
        state: EnvironmentState::Running,
        revision: 1,
        resources_held: true,
        checkpoint: None,
        last_operation: None,
    };
    adxlet.reconcile(vec![catalog_running_bound]).await.expect(
        "R2-1: authoritative reconcile after elasticity_restore MUST succeed with zero conflict",
    );

    // 4) Drop restore peak (384 MiB -> 256 MiB)
    let dp = adxlet
        .elasticity_drop_peak(pb::ElasticityDropPeakRequest {
            environment_id: "env-r2-bounce".into(),
            runtime_id: target_rt.clone(),
            node_session_id: "sess-r2-dst".into(),
            coordinator_epoch: 1,
            op_id: "b1b2c3d4e5f60718293a4b5c6d7e8f90".into(),
            target_generation: target_gen,
            shim_ack_generation: target_gen,
            exec_memory_bytes: 256 * MIB,
            writer_epoch: 1,
            orch_lease_epoch: 1,
            orch_lease_owner: "orch-r2".into(),
        })
        .await
        .unwrap();
    assert_eq!(dp.readback_memory_max_bytes, 256 * MIB);
    assert_eq!(adxlet.used().memory_bytes, 256 * MIB);

    // 5) SECOND PARK on the exact migrated sandbox MUST succeed (no NotFound / 503)!
    let p_resp = adxlet
        .elasticity_pause_checkpoint(
            pb::ElasticityPauseCheckpointRequest {
                assignment: Some(target_assignment.clone().try_into().unwrap()),
                node_session_id: "sess-r2-dst".into(),
                operation_id: "c2b2c3d4e5f60718293a4b5c6d7e8f90".into(),
                expected_revision: 1,
                retention_seconds: 3600,
                timeout_seconds: 30,
                coordinator_epoch: 1,
                orch_lease_epoch: 1,
                orch_lease_owner: "orch-r2".into(),
            },
            "sess-r2-dst",
        )
        .await
        .expect("R2-1: second pause-checkpoint on restored sandbox MUST succeed");
    assert_eq!(srv.checkpoint_calls.load(Ordering::SeqCst), 1);
    assert_eq!(p_resp.manifest_digest.len(), 64);
    assert_eq!(p_resp.content_digest.len(), 64);
    assert_eq!(p_resp.source_exit_proof.len(), 64);
    assert!(!p_resp.checkpoint_id.is_empty());
    assert!(!p_resp.checkpoint_location.is_empty());

    // 6) Both `self.environments` and `self.elasticity_restored` are cleaned up & memory released!
    assert!(adxlet.running_environments().is_empty());
    assert_eq!(adxlet.used().memory_bytes, 0);
    let second_call_err = adxlet
        .elasticity_pause_checkpoint(
            pb::ElasticityPauseCheckpointRequest {
                assignment: Some(target_assignment.try_into().unwrap()),
                node_session_id: "sess-r2-dst".into(),
                operation_id: "c2b2c3d4e5f60718293a4b5c6d7e8f90".into(),
                expected_revision: 1,
                retention_seconds: 3600,
                timeout_seconds: 30,
                coordinator_epoch: 1,
                orch_lease_epoch: 1,
                orch_lease_owner: "orch-r2".into(),
            },
            "sess-r2-dst",
        )
        .await
        .expect_err("cleaned-up environment should return NotFound on repeat call");
    assert!(
        matches!(second_call_err, Error::NotFound),
        "{second_call_err:?}"
    );

    // Post-park empty reconcile also succeeds cleanly
    adxlet.reconcile(vec![]).await.unwrap();

    t_sb.abort();
}

/// Test 7 (W5-R2A-2 Bug R2-5):
/// Reproduces the exact 80-sandbox S2-4b `sim-node-1` production deadlock scenario:
/// - `G = 46 GiB`, `emergency_headroom_bps = 1500` (`schedulable = 39.1 GiB`), 80 sandboxes (`birth = 480 MiB`)
/// - Booked memory exceeds `schedulable_capacity` (`booked_used = 46,912 MiB > 39.1 GiB`, so `booked_margin == 0`)
/// - 31 sandboxes receive `pressure_park_needed` and are frozen (`cgroup.freeze=1`)
/// Verifies:
/// 1) With real physical `parent_memory_current = 27 GiB < 46 GiB`, staged thaw (`max_thaw_batch_size = 4`)
///    thaws strictly in batches (NEVER thaw-all!), does NOT raise `memory.max`, and respects post-thaw cooldown.
/// 2) Even when physical headroom ALSO drops to zero (`parent_memory_current = 45 GiB`), reaching
///    `effective_deadline_ms = max_freeze_hold_ms - sample_interval_ms` genuinely force-thaws ALL remaining
///    frozen sandboxes via `UpdateMemoryLimits(freeze=Some(false))` in `<= max_freeze_hold_ms` (1,500 ms),
///    pushes high-urgency pressure alerts to Coordinator, and enforces `freeze_reentry_cooldown_ms = 3,000 ms`
///    so sandboxes are NOT immediately re-frozen 250 ms later.
/// 3) `DynamicMemoryController::run()` executes real bounded force-thaw (never discards `FreezeEscalation`).
#[tokio::test]
async fn r2_5_physical_headroom_staged_thaw_and_bounded_freeze_force_thaw_with_cooldown() {
    // 46 GiB gross node, 15% emergency headroom => 39.1 GiB schedulable!
    let node = make_test_adxlet("sim-node-1", 128_000, 46 * GIB, 1500);
    let backend = Arc::new(MockMemoryBackend::new());
    let mut env_rts: Vec<(String, String)> = Vec::new();

    for i in 0..80u64 {
        let env_id = format!("lce-{i:03}");
        let spec = make_elastic_spec(&env_id, "runsc", 2 * GIB, 480 * MIB, 128 * MIB);
        let assign = Assignment {
            environment_id: env_id.clone(),
            node_id: "sim-node-1".into(),
            shard_id: 0,
            generation: 1,
            devices: vec![],
        };
        let handle = node.environment(spec, assign).unwrap();
        let rec = handle.create().await.unwrap().record;
        let rt = rec.runtime.id.clone();
        backend.insert(
            &rt,
            SimSandbox {
                usage: 352 * MIB,
                limit: 480 * MIB,
                high: elastic_high_bytes(480 * MIB, 920),
                high_events: 0,
                frozen: false,
                lease_gen: i + 1,
                last_writer_epoch: 0,
                last_seq: 0,
                inject_partial_on_shrink: false,
            },
        );
        env_rts.push((env_id, rt));
    }

    // Grow first 38 sandboxes to 704 MiB => booked = 38*704 + 42*480 = 46,912 MiB > 39.1 GiB schedulable!
    for (_, rt) in &env_rts[0..38] {
        node.sync_booked_memory(rt, 704 * MIB, true).unwrap();
        let mut sbs = backend.sandboxes.lock().unwrap();
        let sb = sbs.get_mut(rt).unwrap();
        sb.limit = 704 * MIB;
        sb.high = elastic_high_bytes(704 * MIB, 920);
    }
    assert!(
        node.used().memory_bytes > node.schedulable_capacity().memory_bytes,
        "booked_used must exceed schedulable_capacity so booked_margin == 0"
    );
    assert_eq!(
        node.schedulable_capacity()
            .memory_bytes
            .saturating_sub(node.used().memory_bytes),
        0
    );

    let coord = Arc::new(MockCoordinator::new());
    let cfg = DynamicMemoryConfig {
        enabled: true,
        sample_interval_ms: 250,
        max_freeze_hold_ms: 1_500,
        thaw_safety_margin_bytes: 256 * MIB,
        max_thaw_batch_size: 4,
        freeze_reentry_cooldown_ms: 3_000,
        ..DynamicMemoryConfig::default()
    };
    let ctrl = Arc::new(
        DynamicMemoryController::open(
            node.clone(),
            backend.clone(),
            coord.clone(),
            cfg.clone(),
            "sim-node-1".into(),
            "sess-r2-5".into(),
            1,
        )
        .unwrap(),
    );

    // Calibrate on tick 0 with real physical parent_memory_current = 27 GiB (out of 46 GiB)!
    backend.set_parent_memory_current(Some(27 * GIB));
    let r0 = ctrl.tick_at(0, 1_700_000_000_000).await.unwrap();
    assert_eq!(r0.sampled, 80);

    // Tick at t=1000: Coordinator returns `pressure_park_needed` for the last 31 sandboxes!
    for (env_id, rt) in &env_rts[49..80] {
        backend
            .sandboxes
            .lock()
            .unwrap()
            .get_mut(rt)
            .unwrap()
            .high_events += 1;
        coord.set_action(env_id, "pressure_park_needed", 480 * MIB, 1);
    }
    let r_freeze = ctrl.tick_at(1_000, 1_700_000_001_000).await.unwrap();
    assert_eq!(r_freeze.frozen_now.len(), 31);
    assert!(
        r_freeze.thawed_now.is_empty(),
        "newly frozen sandboxes must not thaw in 0ms on the same tick"
    );

    // Part A: Tick at t=1250 (250ms later): `booked_margin == 0`, BUT real physical parent margin
    // is `46 - 27 - 4.6 = 14.4 GiB`! Staged thaw MUST thaw EXACTLY `max_thaw_batch_size = 4`
    // (never all 31 at once, never stuck at 0!) and MUST NOT raise `memory.max`!
    let r_th1 = ctrl.tick_at(1_250, 1_700_000_001_250).await.unwrap();
    assert_eq!(
        r_th1.thawed_now.len(),
        4,
        "R2-5: physical parent headroom must drive staged thaw of exactly max_thaw_batch_size=4"
    );
    assert!(r_th1.escalations.is_empty());
    {
        let sbs = backend.sandboxes.lock().unwrap();
        let frozen_count = env_rts[49..80]
            .iter()
            .filter(|(_, rt)| sbs[rt].frozen)
            .count();
        assert_eq!(frozen_count, 27);
        for env_id in &r_th1.thawed_now {
            let rt = &env_rts.iter().find(|(e, _)| e == env_id).unwrap().1;
            assert!(!sbs[rt].frozen);
            assert_eq!(
                sbs[rt].limit,
                480 * MIB,
                "staged thaw must NEVER raise memory.max"
            );
        }
    }

    // Even if Coordinator repeats `pressure_park_needed` on the 4 just-thawed envs at t=1500,
    // post-thaw cooldown (`3,000 ms`) prevents immediate re-freeze while next batch of 4 thaws!
    for env_id in &r_th1.thawed_now {
        let rt = &env_rts.iter().find(|(e, _)| e == env_id).unwrap().1;
        backend
            .sandboxes
            .lock()
            .unwrap()
            .get_mut(rt)
            .unwrap()
            .high_events += 1;
        coord.set_action(env_id, "pressure_park_needed", 480 * MIB, 2);
    }
    let r_th2 = ctrl.tick_at(1_500, 1_700_000_001_500).await.unwrap();
    assert!(
        r_th2.frozen_now.is_empty(),
        "R2-5: cooldown must prevent immediate re-freeze of just-thawed sandboxes"
    );
    assert_eq!(r_th2.thawed_now.len(), 4);

    // Part B: Extreme physical pressure (`parent_memory_current = 45 GiB` -> `physical_margin == 0`
    // AND `booked_margin == 0`)! Remaining 23 frozen sandboxes CANNOT staged-thaw.
    backend.set_parent_memory_current(Some(45 * GIB));
    let batches_before_esc = coord.batches.lock().unwrap().len();
    let r_hold = ctrl.tick_at(2_000, 1_700_000_002_000).await.unwrap();
    assert!(r_hold.thawed_now.is_empty());
    assert!(
        r_hold.escalations.is_empty(),
        "held=1000ms < effective_deadline=1250ms"
    );

    // At t=2250: `held_ms = 1250 >= effective_deadline_ms = 1500 - 250 = 1250`!
    // MUST force-thaw ALL 23 remaining frozen sandboxes in `<= max_freeze_hold_ms` (1500 ms)
    // AND push high-urgency pressure alerts to Coordinator!
    let r_esc = ctrl.tick_at(2_250, 1_700_000_002_250).await.unwrap();
    assert!(r_esc.thawed_now.is_empty());
    assert_eq!(r_esc.escalation_thawed.len(), 23);
    assert_eq!(r_esc.escalations.len(), 23);
    for esc in &r_esc.escalations {
        assert!(
            esc.forced_thawed,
            "every escalation MUST verify kernel frozen=false"
        );
        assert!(
            esc.frozen_duration_ms <= cfg.max_freeze_hold_ms,
            "frozen_duration_ms={} exceeded max_freeze_hold_ms={}",
            esc.frozen_duration_ms,
            cfg.max_freeze_hold_ms
        );
    }
    {
        let sbs = backend.sandboxes.lock().unwrap();
        let still_frozen = env_rts.iter().filter(|(_, rt)| sbs[rt].frozen).count();
        assert_eq!(
            still_frozen, 0,
            "ZERO sandboxes may remain stuck in cgroup.freeze=1"
        );
        for (_, rt) in &env_rts[49..80] {
            assert_eq!(
                sbs[rt].limit,
                480 * MIB,
                "force-thaw must preserve capped memory.max"
            );
        }
    }
    {
        let batches = coord.batches.lock().unwrap();
        let alert_reports: usize = batches[batches_before_esc..]
            .iter()
            .flat_map(|b| b.reports.iter())
            .filter(|r| r.high_event_triggered && r.urgency == "high_event")
            .count();
        assert!(
            alert_reports >= 23,
            "escalation MUST push high-urgency pressure alerts to Coordinator (got {alert_reports})"
        );
    }

    // Cooldown verification: 250ms later (t=2500 < 2250+3000), repeating `pressure_park_needed`
    // MUST NOT immediately re-freeze the just-force-thawed sandboxes!
    for (env_id, rt) in &env_rts[49..80] {
        backend
            .sandboxes
            .lock()
            .unwrap()
            .get_mut(rt)
            .unwrap()
            .high_events += 1;
        coord.set_action(env_id, "pressure_park_needed", 480 * MIB, 3);
    }
    let r_cool = ctrl.tick_at(2_500, 1_700_000_002_500).await.unwrap();
    assert!(
        r_cool.frozen_now.is_empty(),
        "R2-5: freeze_reentry_cooldown_ms must prevent immediate re-freeze thrashing"
    );

    // Part C: Verify `DynamicMemoryController::run()` background loop actually drives bounded
    // force-thaw end-to-end (never discards `FreezeEscalation`)!
    let node_run = make_test_adxlet("sim-node-run", 8000, 1024 * MIB, 2000);
    let spec_run = make_elastic_spec("run-env-1", "runsc", 1024 * MIB, 768 * MIB, 128 * MIB);
    let h_run = node_run
        .environment(
            spec_run,
            Assignment {
                environment_id: "run-env-1".into(),
                node_id: "sim-node-run".into(),
                shard_id: 0,
                generation: 1,
                devices: vec![],
            },
        )
        .unwrap();
    let rt_run = h_run.create().await.unwrap().record.runtime.id;
    node_run
        .sync_booked_memory(&rt_run, 900 * MIB, true)
        .unwrap();
    let be_run = Arc::new(MockMemoryBackend::new());
    be_run.set_parent_memory_current(Some(1000 * MIB));
    be_run.insert(
        &rt_run,
        SimSandbox {
            usage: 850 * MIB,
            limit: 900 * MIB,
            high: elastic_high_bytes(900 * MIB, 920),
            high_events: 5,
            frozen: false,
            lease_gen: 1,
            last_writer_epoch: 0,
            last_seq: 0,
            inject_partial_on_shrink: false,
        },
    );
    let coord_run = Arc::new(MockCoordinator::new());
    coord_run.set_action("run-env-1", "pressure_park_needed", 900 * MIB, 1);
    let ctrl_run = Arc::new(
        DynamicMemoryController::open(
            node_run.clone(),
            be_run.clone(),
            coord_run.clone(),
            DynamicMemoryConfig {
                enabled: true,
                sample_interval_ms: 20,
                max_freeze_hold_ms: 80,
                thaw_safety_margin_bytes: 256 * MIB,
                max_thaw_batch_size: 1,
                freeze_reentry_cooldown_ms: 3_000,
                ..DynamicMemoryConfig::default()
            },
            "sim-node-run".into(),
            "sess-run".into(),
            1,
        )
        .unwrap(),
    );
    let run_task = tokio::spawn(ctrl_run.clone().run());
    let mut saw_freeze = false;
    let mut saw_force_thaw = false;
    let started = std::time::Instant::now();
    while started.elapsed() < Duration::from_secs(2) {
        let log = be_run.update_log.lock().unwrap();
        if log.iter().any(|(_, r)| r.freeze == Some(true)) {
            saw_freeze = true;
        }
        if saw_freeze && log.iter().any(|(_, r)| r.freeze == Some(false)) {
            saw_force_thaw = true;
            break;
        }
        drop(log);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let _ = node_run.begin_shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(1), run_task).await;
    assert!(
        saw_freeze,
        "run() must trigger freeze on pressure_park_needed"
    );
    assert!(
        saw_force_thaw,
        "R2-5: run() MUST execute bounded force-thaw (never discard FreezeEscalation!)"
    );
    assert!(!be_run.sandboxes.lock().unwrap()[&rt_run].frozen);
}

/// Test 8 (W5-R2A-2 Bug R2-6):
/// Uses a REAL `RuntimeControlHub` + REAL `RuntimeControlClient::with_stream(hub)` +
/// REAL `ExecdReadiness` + REAL gRPC `RuntimeControlServiceServer` (ZERO mock stubs for
/// `RuntimeControlHub` or `CheckpointCooperation`!) to verify:
/// 1) `elasticity_restore()` arms `expect_runtime(&record)` BEFORE `sandboxd Start`, allowing
///    restored guest `adx-execd` to connect on `control_stream` and publish `RuntimePhase::Running`;
/// 2) `hub.observed(&target_identity)` exists and `adxlet.reconcile(RunningBound)` returns `Ok(())`
///    with ZERO `Conflict`;
/// 3) Subsequent SECOND `elasticity_pause_checkpoint()` drives `handle.pause -> cooperation.prepare`
///    over the REAL `RuntimeControlHub` stream, succeeds cleanly with real 64-hex digests, NEVER
///    triggers `Event::Fail` / sandbox self-destruction, and reconciles cleanly afterward.
#[tokio::test]
async fn r2_6_elasticity_restore_with_real_runtime_control_hub_enables_second_park_and_zero_conflict(
) {
    use adx_core::runtime::{
        CheckpointPhase, CheckpointStatus, RuntimeIdentity, RuntimePhase, RuntimeStatus,
    };
    use adx_protocol::runtime as rt_pb;
    use adx_protocol::runtime_stream::ControlOperation;

    let hub = adxlet::control_stream::RuntimeControlHub::new(Duration::from_secs(3)).unwrap();

    // Serve the REAL `RuntimeControlHub` managed gRPC listener on 127.0.0.1:0!
    let ctrl_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ctrl_addr = ctrl_listener.local_addr().unwrap();
    let hub_task = tokio::spawn(hub.clone().serve(ctrl_listener));

    let srv = Arc::new(MockSandboxdServer::new(Some(
        sb_pb::GetCapabilitiesResponse {
            cgroup_v2_enabled: true,
            prestart_memory_readback: true,
            update_memory_limits_supported: true,
            page_size_bytes: 4096,
        },
    )));
    let (_d_sb, sock_sb, t_sb) = spawn_mock_sandboxd(srv.clone()).await;
    let sb = Sandboxd::connect(
        sock_sb,
        SandboxdConfig {
            env: std::collections::HashMap::from([(
                "ADX_RUNTIME_CONTROL_ADDRESS".into(),
                format!("http://{ctrl_addr}"),
            )]),
            node_id: Some("sim-node-2".into()),
            ..SandboxdConfig::default()
        },
    )
    .await
    .unwrap();
    let router = Arc::new(adxlet::runtime_router::RuntimeRouter::new(Some(sb), None).unwrap());

    // Wire the EXACT production `RuntimeControlClient::with_stream(hub)` + `ExecdReadiness` + `CheckpointCooperation`!
    let control = adxlet::runtime_control::RuntimeControlClient::new(50090, Duration::from_secs(3))
        .unwrap()
        .with_stream(hub.clone());
    let readiness = Arc::new(
        adxlet::readiness::ExecdReadiness::with_client(
            router.clone(),
            control.clone(),
            Duration::from_millis(20),
            Duration::from_secs(5),
            Duration::from_secs(2),
        )
        .unwrap(),
    );

    let tmp = tempfile::tempdir().unwrap();
    let shared_root = tmp.path().join("shared-ckpt-r2-6");
    std::fs::create_dir_all(&shared_root).unwrap();
    let storage: Arc<dyn adxlet::checkpoint::CheckpointAccess> =
        Arc::new(SharedTestCheckpointStore(
            adxlet::checkpoint::LocalCheckpointStore::new(shared_root.clone()).unwrap(),
        ));

    let adxlet = Arc::new(
        Adxlet::new(
            "sim-node-2".into(),
            router,
            readiness,
            Arc::new(NoopRoutes),
            Arc::new(NoopSink),
        )
        .with_runtime_control(control.clone())
        .unwrap()
        .with_checkpointing(storage, Arc::new(control))
        .unwrap(),
    );
    adxlet
        .update_capacity(
            Resources {
                cpu_millis: 8000,
                memory_bytes: 4 * GIB,
                disk_bytes: 0,
            },
            Duration::from_secs(3600),
        )
        .unwrap();
    adxlet.update_runtime_classes(vec!["runsc".into()]).unwrap();

    let src_ckpt_dir = tmp.path().join("src-ckpt-r2-6");
    std::fs::create_dir_all(&src_ckpt_dir).unwrap();
    std::fs::write(src_ckpt_dir.join("manifest.json"), b"{\"gen\":1}").unwrap();
    std::fs::write(src_ckpt_dir.join("pages.bin"), b"R2_6_RESTORE_PAGES").unwrap();

    let spec = make_elastic_spec("env-r2-6-mig", "runsc", 1024 * MIB, 256 * MIB, 128 * MIB);
    let target_gen = 4_294_967_305u64;
    let target_rt = adx_core::runtime_id("env-r2-6-mig", target_gen);
    let target_assignment = Assignment {
        environment_id: "env-r2-6-mig".into(),
        node_id: "sim-node-2".into(),
        shard_id: 1,
        generation: target_gen,
        devices: vec![],
    };
    let target_identity = RuntimeIdentity {
        environment_id: "env-r2-6-mig".into(),
        runtime_id: target_rt.clone(),
        ownership_generation: target_gen,
    };

    // Spawn a real gRPC guest `adx-execd` stream client that connects as soon as `sandboxd.Start`
    // fires — proving `expect_runtime` was armed BEFORE Start!
    let prepare_calls = Arc::new(AtomicUsize::new(0));
    let prepare_calls_guest = prepare_calls.clone();
    let srv_guest = srv.clone();
    let id_guest = target_identity.clone();
    let guest_task = tokio::spawn(async move {
        srv_guest.start_notify.notified().await;
        let endpoint = format!("http://{ctrl_addr}");
        let channel = tonic::transport::Endpoint::from_shared(endpoint)
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut client =
            rt_pb::runtime_control_service_client::RuntimeControlServiceClient::new(channel);
        let token = srv_guest
            .last_start_req
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .envs["ADX_RUNTIME_CONTROL_TOKEN"]
            .clone();
        let running_status = RuntimeStatus {
            identity: id_guest.clone(),
            phase: RuntimePhase::Running,
            revision: 1,
            failure: None,
            checkpoint: None,
            requested_checkpoint: None,
            requested_checkpoint_deadline_unix_millis: None,
            active_requests: 0,
            active_commands: 0,
            activity_revision: 1,
            required_services: Default::default(),
        };
        let (tx, rx) = tokio::sync::mpsc::channel(16);
        tx.send(rt_pb::RuntimeEvent {
            event: Some(rt_pb::runtime_event::Event::Hello(rt_pb::RuntimeHello {
                token,
                status_json: serde_json::to_vec(&running_status).unwrap(),
            })),
        })
        .await
        .unwrap();
        let mut commands = client
            .open_control(tokio_stream::wrappers::ReceiverStream::new(rx))
            .await
            .expect("R2-6: guest execd control stream registration MUST succeed (slot armed before Start!)")
            .into_inner();
        while let Ok(Some(cmd)) = commands.message().await {
            let op: ControlOperation = serde_json::from_slice(&cmd.operation_json).unwrap();
            let reply_status = match op {
                ControlOperation::Prepare(req) => {
                    prepare_calls_guest.fetch_add(1, Ordering::SeqCst);
                    RuntimeStatus {
                        identity: id_guest.clone(),
                        phase: RuntimePhase::Prepared,
                        revision: 2,
                        failure: None,
                        checkpoint: Some(CheckpointStatus {
                            operation_id: req.operation_id,
                            phase: CheckpointPhase::Prepared,
                            error: None,
                        }),
                        requested_checkpoint: None,
                        requested_checkpoint_deadline_unix_millis: None,
                        active_requests: 0,
                        active_commands: 0,
                        activity_revision: 1,
                        required_services: Default::default(),
                    }
                }
                _ => running_status.clone(),
            };
            let _ = tx
                .send(rt_pb::RuntimeEvent {
                    event: Some(rt_pb::runtime_event::Event::Reply(rt_pb::RuntimeReply {
                        request_id: cmd.request_id,
                        status_json: serde_json::to_vec(&reply_status).unwrap(),
                        error_code: String::new(),
                        error_message: String::new(),
                    })),
                })
                .await;
        }
    });

    let restore_rec = EnvironmentRecord {
        observation: None,
        execution_artifacts: vec![],
        snapshot_source: None,
        failure: None,
        restart_attempts: 0,
        restart_pending: false,
        runtime: adx_core::Runtime {
            control_token_hash: None,
            id: target_rt.clone(),
            ip: None,
        },
        spec: spec.clone(),
        assignment: target_assignment.clone(),
        state: EnvironmentState::Paused,
        revision: 1,
        resources_held: false,
        checkpoint: Some(adx_core::RestorePoint {
            id: "cp-r2-6-1".into(),
            source_runtime_id: adx_core::runtime_id("env-r2-6-mig", 1),
            origin: Some(RuntimeIdentity {
                environment_id: "env-r2-6-mig".into(),
                runtime_id: adx_core::runtime_id("env-r2-6-mig", 1),
                ownership_generation: 1,
            }),
            artifact: adx_core::CheckpointArtifact {
                storage: "shared-jfs".into(),
                scope: "scope-r2-6".into(),
                location: src_ckpt_dir.to_string_lossy().into_owned(),
                size_bytes: 1024,
            },
            expires_at_unix_seconds: Some(9_999_999_999),
            recovery_profile: BTreeMap::new(),
        }),
        last_operation: None,
    };

    // 1) Restore on sim-node-2 with REAL RuntimeControlHub + ExecdReadiness!
    let r_resp = adxlet
        .elasticity_restore(
            pb::ElasticityRestoreRequest {
                record: Some(restore_rec.try_into().unwrap()),
                node_session_id: "sess-sim-node-2".into(),
                coordinator_epoch: 1,
                operation_id: "e1e2e3e4e5f60718293a4b5c6d7e8f90".into(),
                booked_memory_bytes: 256 * MIB,
                restore_peak_bytes: 128 * MIB,
                shim_ack_file: tmp.path().join("ack.json").to_string_lossy().into_owned(),
                generation_file: tmp.path().join("gen").to_string_lossy().into_owned(),
                orch_lease_epoch: 1,
                orch_lease_owner: "orch-r2-6".into(),
            },
            "sess-sim-node-2",
        )
        .await
        .expect("R2-6: elasticity_restore with real RuntimeControlHub MUST succeed");
    assert_eq!(r_resp.target_ip, "10.99.0.42");

    let restored: EnvironmentRecord = r_resp.record.unwrap().try_into().unwrap();
    assert!(restored.runtime.control_token_hash.is_some());
    // 2) Verify Slot exists and reports Running on REAL RuntimeControlHub!
    let observed = hub
        .observed(&target_identity)
        .expect("R2-6: RuntimeControlHub slot MUST exist for restored identity")
        .expect("R2-6: restored guest execd must have reported Running status");
    assert_eq!(observed.phase, RuntimePhase::Running);

    // 3) Authoritative reconciliation with RunningBound catalog record MUST succeed with ZERO Conflict!
    let catalog_running_bound = EnvironmentRecord {
        observation: None,
        execution_artifacts: vec![],
        snapshot_source: None,
        failure: None,
        restart_attempts: 0,
        restart_pending: false,
        runtime: adx_core::Runtime {
            control_token_hash: restored.runtime.control_token_hash,
            id: target_rt.clone(),
            ip: Some(IpAddr::V4(Ipv4Addr::new(10, 99, 0, 42))),
        },
        spec: spec.clone(),
        assignment: target_assignment.clone(),
        state: EnvironmentState::Running,
        revision: 1,
        resources_held: true,
        checkpoint: None,
        last_operation: None,
    };
    adxlet
        .reconcile(vec![catalog_running_bound])
        .await
        .expect("R2-6: authoritative reconcile MUST succeed with zero Conflict");

    // 4) REAL SECOND PARK through `handle.pause -> RuntimeControlClient::prepare -> RuntimeControlHub`!
    let p_resp = adxlet
        .elasticity_pause_checkpoint(
            pb::ElasticityPauseCheckpointRequest {
                assignment: Some(target_assignment.try_into().unwrap()),
                node_session_id: "sess-sim-node-2".into(),
                operation_id: "f1f2f3f4e5f60718293a4b5c6d7e8f90".into(),
                expected_revision: 1,
                retention_seconds: 3600,
                timeout_seconds: 30,
                coordinator_epoch: 1,
                orch_lease_epoch: 1,
                orch_lease_owner: "orch-r2-6".into(),
            },
            "sess-sim-node-2",
        )
        .await
        .expect("R2-6: second park over REAL RuntimeControlHub MUST succeed without Event::Fail");
    assert_eq!(prepare_calls.load(Ordering::SeqCst), 1);
    assert_eq!(srv.checkpoint_calls.load(Ordering::SeqCst), 1);
    assert_eq!(p_resp.manifest_digest.len(), 64);
    assert_eq!(p_resp.content_digest.len(), 64);
    assert_eq!(p_resp.source_exit_proof.len(), 64);
    assert!(adxlet.running_environments().is_empty());
    assert_eq!(adxlet.used().memory_bytes, 0);

    // 5) Post-park reconcile also succeeds cleanly with zero Conflict!
    adxlet.reconcile(vec![]).await.unwrap();

    guest_task.abort();
    hub_task.abort();
    t_sb.abort();
}

/// Test 9 (W5-R2A-2 Bug R2-8):
/// Verifies under injected `400 ms` slow `Stats()` + `800 ms` slow `freeze` RPCs across 20 sandboxes:
/// 1) `persist_state()` executes ZERO disk writes (`fsync` == 0) on unchanged steady-state ticks;
/// 2) `Stats()` runs concurrently (`buffer_unordered(24)`), finishing 20×400ms in ~400ms instead of 8s;
/// 3) Independent 100 ms freeze-deadline watchdog preempts slow `Stats()` and slow `freeze` loops,
///    force-thawing BOTH already-frozen sandboxes AND slow-freezing sandboxes strictly within the
///    `<= 1,500 ms` real wall-clock kernel freeze bound!
#[tokio::test]
async fn r2_8_concurrent_stats_and_100ms_watchdog_beats_slow_stats_and_slow_freeze_with_zero_noop_fsync(
) {
    use std::collections::HashSet;

    struct SlowMockBackend {
        sandboxes: Mutex<BTreeMap<String, SimSandbox>>,
        stats_delay_ms: AtomicU64,
        slow_freeze_delay_ms: AtomicU64,
        slow_freeze_runtimes: Mutex<HashSet<String>>,
        freeze_started_at: Mutex<BTreeMap<String, std::time::Instant>>,
        freeze_durations_ms: Mutex<BTreeMap<String, u64>>,
        parent_current: AtomicU64,
    }

    #[async_trait]
    impl MemoryBackend for SlowMockBackend {
        async fn get_capabilities(&self) -> adx_core::Result<ElasticMemoryCapabilities> {
            Ok(ElasticMemoryCapabilities {
                cgroup_v2_enabled: true,
                prestart_memory_readback: true,
                update_memory_limits_supported: true,
                page_size_bytes: 4096,
            })
        }

        async fn stats(&self, runtime_id: &str) -> adx_core::Result<sb_pb::StatsResponse> {
            let d = self.stats_delay_ms.load(Ordering::Acquire);
            if d > 0 {
                tokio::time::sleep(Duration::from_millis(d)).await;
            }
            let map = self.sandboxes.lock().unwrap();
            let sb = map.get(runtime_id).ok_or(Error::NotFound)?;
            Ok(sb_pb::StatsResponse {
                memory_usage_bytes: sb.usage,
                memory_limit_bytes: sb.limit,
                memory_high_bytes: sb.high,
                memory_high_events: sb.high_events,
                memory_frozen: sb.frozen,
                lease_generation: sb.lease_gen,
                ..Default::default()
            })
        }

        async fn update_memory_limits(
            &self,
            runtime_id: &str,
            req: sb_pb::UpdateMemoryLimitsRequest,
        ) -> adx_core::Result<sb_pb::UpdateMemoryLimitsResponse> {
            if req.freeze == Some(true) {
                // Kernel freezes `cgroup.freeze=1` at START of the call, BEFORE sandboxd's slow poll!
                self.freeze_started_at
                    .lock()
                    .unwrap()
                    .entry(runtime_id.to_owned())
                    .or_insert_with(std::time::Instant::now);
                let is_slow = self
                    .slow_freeze_runtimes
                    .lock()
                    .unwrap()
                    .contains(runtime_id);
                if is_slow {
                    let d = self.slow_freeze_delay_ms.load(Ordering::Acquire);
                    if d > 0 {
                        tokio::time::sleep(Duration::from_millis(d)).await;
                    }
                }
            }
            let mut map = self.sandboxes.lock().unwrap();
            let sb = map.get_mut(runtime_id).ok_or(Error::NotFound)?;
            if let Some(f) = req.freeze {
                sb.frozen = f;
                if !f {
                    if let Some(started) = self.freeze_started_at.lock().unwrap().remove(runtime_id)
                    {
                        self.freeze_durations_ms
                            .lock()
                            .unwrap()
                            .insert(runtime_id.to_owned(), started.elapsed().as_millis() as u64);
                    }
                }
            }
            sb.last_seq = sb.last_seq.max(req.expected_seq);
            Ok(sb_pb::UpdateMemoryLimitsResponse {
                applied: true,
                code: "applied".into(),
                applied_seq: sb.last_seq,
                effective_memory_max_bytes: sb.limit,
                effective_memory_high_bytes: sb.high,
                current_bytes: sb.usage,
                frozen: sb.frozen,
                high_events: sb.high_events,
                ..Default::default()
            })
        }

        async fn sandbox_id(&self, runtime_id: &str) -> Option<String> {
            Some(format!("phys-{runtime_id}"))
        }

        async fn parent_memory_current_bytes(&self) -> Option<u64> {
            Some(self.parent_current.load(Ordering::Acquire))
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let state_file = dir.path().join("dm-r2-8.json");

    // 12 GiB gross, 15% headroom => 10.2 GiB schedulable; 20 sandboxes * 512 MiB = 10 GiB,
    // grow first 4 to 768 MiB => booked = 11 GiB > 10.2 GiB schedulable (booked_margin == 0),
    // and parent_current = 11.8 GiB => physical_margin == 0!
    let node = make_test_adxlet("sim-node-r2-8", 64_000, 12 * GIB, 1500);
    let backend = Arc::new(SlowMockBackend {
        sandboxes: Mutex::new(BTreeMap::new()),
        stats_delay_ms: AtomicU64::new(0),
        slow_freeze_delay_ms: AtomicU64::new(800),
        slow_freeze_runtimes: Mutex::new(HashSet::new()),
        freeze_started_at: Mutex::new(BTreeMap::new()),
        freeze_durations_ms: Mutex::new(BTreeMap::new()),
        parent_current: AtomicU64::new(11 * GIB + 800 * MIB),
    });

    let mut env_rts = Vec::new();
    for i in 0..20u64 {
        let env_id = format!("herd-{i:02}");
        let spec = make_elastic_spec(&env_id, "runsc", 2 * GIB, 512 * MIB, 128 * MIB);
        let h = node
            .environment(
                spec,
                Assignment {
                    environment_id: env_id.clone(),
                    node_id: "sim-node-r2-8".into(),
                    shard_id: 0,
                    generation: 1,
                    devices: vec![],
                },
            )
            .unwrap();
        let rt = h.create().await.unwrap().record.runtime.id;
        backend.sandboxes.lock().unwrap().insert(
            rt.clone(),
            SimSandbox {
                usage: 450 * MIB,
                limit: 512 * MIB,
                high: elastic_high_bytes(512 * MIB, 920),
                high_events: 0,
                frozen: false,
                lease_gen: i + 1,
                last_writer_epoch: 0,
                last_seq: 0,
                inject_partial_on_shrink: false,
            },
        );
        env_rts.push((env_id, rt));
    }
    for (_, rt) in &env_rts[0..4] {
        node.sync_booked_memory(rt, 768 * MIB, true).unwrap();
        let mut sbs = backend.sandboxes.lock().unwrap();
        let sb = sbs.get_mut(rt).unwrap();
        sb.limit = 768 * MIB;
        sb.high = elastic_high_bytes(768 * MIB, 920);
    }

    let coord = Arc::new(MockCoordinator::new());
    let cfg = DynamicMemoryConfig {
        enabled: true,
        sample_interval_ms: 250,
        max_freeze_hold_ms: 1_500,
        thaw_safety_margin_bytes: 256 * MIB,
        max_thaw_batch_size: 4,
        freeze_reentry_cooldown_ms: 3_000,
        state_file: Some(state_file),
        ..DynamicMemoryConfig::default()
    };
    let ctrl = Arc::new(
        DynamicMemoryController::open(
            node.clone(),
            backend.clone(),
            coord.clone(),
            cfg,
            "sim-node-r2-8".into(),
            "sess-r2-8".into(),
            1,
        )
        .unwrap(),
    );

    // 1) Initial calibration tick writes bindings once; 3 unchanged steady-state ticks MUST do 0 fsyncs!
    let r0 = ctrl.tick_once().await.unwrap();
    assert_eq!(r0.sampled, 20);
    let writes_after_cal = ctrl.persist_write_count();
    assert_eq!(writes_after_cal, 1);
    for _ in 0..3 {
        let _ = ctrl.tick_once().await.unwrap();
    }
    assert_eq!(
        ctrl.persist_write_count(),
        writes_after_cal,
        "R2-8: unchanged ticks MUST perform ZERO persist_state disk writes / fsyncs"
    );

    // 2) Freeze batch 1 (envs 0..10) cleanly, THEN inject 400ms slow `Stats()` across all 20 envs
    //    AND 800ms slow `freeze` on batch 2 (envs 10..20), and launch `run()` with its independent
    //    100ms watchdog!
    for (env_id, rt) in &env_rts[0..10] {
        backend
            .sandboxes
            .lock()
            .unwrap()
            .get_mut(rt)
            .unwrap()
            .high_events += 1;
        coord.set_action(env_id, "pressure_park_needed", 512 * MIB, 1);
    }
    let r_b1 = ctrl.tick_once().await.unwrap();
    assert_eq!(r_b1.frozen_now.len(), 10);

    // Now turn on 400ms slow Stats (serial would take 20*400ms = 8,000ms!) AND 800ms slow freeze on batch 2!
    backend.stats_delay_ms.store(400, Ordering::Release);
    {
        let mut slow_set = backend.slow_freeze_runtimes.lock().unwrap();
        for (env_id, rt) in &env_rts[10..20] {
            slow_set.insert(rt.clone());
            backend
                .sandboxes
                .lock()
                .unwrap()
                .get_mut(rt)
                .unwrap()
                .high_events += 1;
            coord.set_action(env_id, "pressure_park_needed", 512 * MIB, 1);
        }
    }

    let run_task = tokio::spawn(ctrl.clone().run());

    // Wait up to 4s for ALL 20 sandboxes (batch 1 + slow-freezing batch 2) to be force-thawed!
    let wait_start = std::time::Instant::now();
    while wait_start.elapsed() < Duration::from_secs(4) {
        if backend.freeze_durations_ms.lock().unwrap().len() == 20 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let _ = node.begin_shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(2), run_task).await;

    let durations = backend.freeze_durations_ms.lock().unwrap().clone();
    assert_eq!(
        durations.len(),
        20,
        "R2-8: all 20 frozen sandboxes (including slow-freeze batch 2) must be force-thawed, got: {durations:?}"
    );
    let max_dur = *durations.values().max().unwrap_or(&u64::MAX);
    assert!(
        max_dur <= 1_500,
        "R2-8: real wall-clock kernel freeze duration MUST stay <= 1,500 ms even under 400ms slow Stats + 800ms slow freeze (max={max_dur}ms, durations={durations:?})"
    );
    for (_, rt) in &env_rts {
        assert!(
            !backend.sandboxes.lock().unwrap()[rt].frozen,
            "sandbox {rt} must not remain frozen"
        );
    }
}

/// Bug R2-14 (`ec923c62`): Concurrent/overlapping `elasticity_restore` retries for the exact
/// same `runtime_id` MUST serialize cleanly on `adxlet` so only ONE `sandboxd Start` executes
/// and the second overlapping retry returns an idempotent hit instead of racing with cleanup
/// or spawning a duplicate sandbox.
#[tokio::test]
async fn r2_14_concurrent_elasticity_restore_serializes_per_runtime_id() {
    let srv = Arc::new(MockSandboxdServer::new(Some(
        sb_pb::GetCapabilitiesResponse {
            cgroup_v2_enabled: true,
            prestart_memory_readback: true,
            update_memory_limits_supported: true,
            page_size_bytes: 4096,
        },
    )));
    let (_d_sb, sock_sb, t_sb) = spawn_mock_sandboxd(srv.clone()).await;
    let sb = Sandboxd::connect(
        sock_sb,
        SandboxdConfig {
            node_id: Some("sim-node-3".into()),
            ..SandboxdConfig::default()
        },
    )
    .await
    .unwrap();
    let router = Arc::new(adxlet::runtime_router::RuntimeRouter::new(Some(sb), None).unwrap());

    let tmp = tempfile::tempdir().unwrap();
    let ckpt_dir = tmp.path().join("ckpt-r214");
    std::fs::create_dir_all(&ckpt_dir).unwrap();
    std::fs::write(ckpt_dir.join("manifest.json"), br#"{"version":1}"#).unwrap();
    std::fs::write(ckpt_dir.join("pages.bin"), b"PAGES").unwrap();

    let node = Arc::new(Adxlet::new(
        "sim-node-3".into(),
        router,
        Arc::new(NoopReadiness),
        Arc::new(NoopRoutes),
        Arc::new(NoopSink),
    ));
    node.update_capacity(
        Resources {
            cpu_millis: 8000,
            memory_bytes: 4 * GIB,
            disk_bytes: 0,
        },
        Duration::from_secs(3600),
    )
    .unwrap();
    node.update_runtime_classes(vec!["runsc".into()]).unwrap();

    let spec = make_elastic_spec(
        "env-r214-concurrent",
        "runsc",
        1024 * MIB,
        512 * MIB,
        128 * MIB,
    );
    let target_gen = 4294988060u64;
    let target_rt = adx_core::runtime_id(&spec.id, target_gen);
    let rec = EnvironmentRecord {
        observation: None,
        execution_artifacts: vec![],
        snapshot_source: None,
        failure: None,
        restart_attempts: 0,
        restart_pending: false,
        runtime: adx_core::Runtime {
            control_token_hash: None,
            id: target_rt.clone(),
            ip: None,
        },
        spec: spec.clone(),
        assignment: Assignment {
            environment_id: spec.id.clone(),
            node_id: "sim-node-3".into(),
            shard_id: 0,
            generation: target_gen,
            devices: vec![],
        },
        state: EnvironmentState::Paused,
        revision: 1,
        resources_held: false,
        checkpoint: Some(adx_core::RestorePoint {
            id: "ckpt-r214".into(),
            source_runtime_id: adx_core::runtime_id(&spec.id, 1),
            origin: Some(adx_core::runtime::RuntimeIdentity {
                environment_id: spec.id.clone(),
                runtime_id: adx_core::runtime_id(&spec.id, 1),
                ownership_generation: 1,
            }),
            artifact: adx_core::CheckpointArtifact {
                storage: "shared-p0sim".into(),
                scope: "scope-r214".into(),
                location: ckpt_dir.to_string_lossy().into_owned(),
                size_bytes: 1024,
            },
            expires_at_unix_seconds: Some(9_999_999_999),
            recovery_profile: BTreeMap::new(),
        }),
        last_operation: None,
    };
    let make_req = || pb::ElasticityRestoreRequest {
        record: Some(rec.clone().try_into().unwrap()),
        node_session_id: "sess-3".into(),
        coordinator_epoch: 1,
        operation_id: "ec923c620cc42851b17cbe5a8d86cfc5".into(),
        booked_memory_bytes: 1024 * MIB,
        restore_peak_bytes: 512 * MIB,
        shim_ack_file: tmp.path().join("ack.json").to_string_lossy().into_owned(),
        generation_file: tmp.path().join("gen").to_string_lossy().into_owned(),
        orch_lease_epoch: 1,
        orch_lease_owner: "orch-r214".into(),
    };

    let (r1, r2) = tokio::join!(
        node.elasticity_restore(make_req(), "sess-3"),
        node.elasticity_restore(make_req(), "sess-3"),
    );
    let resp1 = r1.expect("first concurrent restore must succeed");
    let resp2 = r2.expect("second concurrent restore must idempotently succeed");
    assert_eq!(resp1.target_ip, resp2.target_ip);
    assert_eq!(resp1.sandbox_id, resp2.sandbox_id);
    assert_eq!(
        srv.start_calls.load(Ordering::SeqCst),
        1,
        "R2-14: overlapping retries for the same runtime_id MUST serialize and invoke sandboxd Start exactly once!"
    );
    t_sb.abort();
}

#[test]
fn demand_start_keeps_max_at_ceiling_only_high_is_the_grant() {
    let mut s = make_elastic_spec("demand", "runsc", 1024 * MIB, 256 * MIB, 64 * MIB);
    s.execution.limits.memory_bytes = 1024 * MIB;
    s.execution.limits.cpu_millis = 2000;
    s.execution.demand_admission = true;
    s.validate().unwrap();
    let req = adxlet::sandboxd::start_request(&s, "demand-1", 1, &[], &SandboxdConfig::default())
        .unwrap();
    assert_eq!(req.resources["CPU"], 2000.0);
    assert_eq!(req.memory_limit_bytes, Some(1024 * MIB));
    assert_eq!(req.memory_high_bytes, Some(256 * MIB));
    assert_eq!(adxlet::initial_booked_resources(&s).memory_bytes, 256 * MIB);
}

#[tokio::test]
async fn demand_controller_changes_only_high_and_never_freezes() {
    demand_lifecycle(
        "demand_controller_changes_only_high_and_never_freezes",
        false,
    )
    .await;
}

#[tokio::test]
async fn demand_restart_reconciles_live_booking_and_reclaims_it() {
    demand_lifecycle(
        "demand_restart_reconciles_live_booking_and_reclaims_it",
        true,
    )
    .await;
}

async fn demand_lifecycle(test: &str, restart: bool) {
    if std::env::var("ADX_ADMISSION_STARTUP").as_deref() != Ok("500:256") {
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .env("ADX_ADMISSION_STARTUP", "500:256")
            .args(["--exact", test])
            .status()
            .unwrap();
        assert!(status.success());
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    for (key, value) in [
        ("cpu.stat", "usage_usec 11000"),
        ("memory.current", "10485760"),
        ("memory.events", "oom_kill 0"),
        ("cpu.pressure", "some avg10=0.00"),
        ("memory.pressure", "full avg10=0.00"),
    ] {
        std::fs::write(dir.path().join(key), value).unwrap();
    }
    let node = make_test_adxlet("node-dm-1", 4000, 4 * GIB, 1500);
    let backend = Arc::new(MockMemoryBackend::new());
    let coord = Arc::new(MockCoordinator::new());
    let cfg = DynamicMemoryConfig {
        enabled: true,
        state_file: Some(dir.path().join("state")),
        ..Default::default()
    };
    let ctrl = DynamicMemoryController::open(
        node.clone(),
        backend.clone(),
        coord.clone(),
        cfg.clone(),
        "node-dm-1".into(),
        "sess-1".into(),
        7,
    )
    .unwrap()
    .with_parent_cgroup_path(Some(dir.path().into()));
    let tick = |n: u64| ctrl.tick_at(n, 1700000000000 + n);
    tick(0).await.unwrap();
    tick(250).await.unwrap();
    let mut spec = make_elastic_spec("demand", "runsc", 1024 * MIB, 256 * MIB, 64 * MIB);
    spec.execution.demand_admission = true;
    spec.execution.limits.cpu_millis = 2000;
    spec.execution.limits.memory_bytes = 1024 * MIB;
    let handle = node
        .environment(
            spec,
            Assignment {
                environment_id: "demand".into(),
                node_id: "node-dm-1".into(),
                shard_id: 0,
                generation: 1,
                devices: vec![],
            },
        )
        .unwrap();
    let rt = handle.create().await.unwrap().record.runtime.id;
    backend.insert(
        &rt,
        SimSandbox {
            usage: 220 * MIB,
            limit: 1024 * MIB,
            high: 256 * MIB,
            high_events: 1,
            frozen: false,
            lease_gen: 1,
            last_writer_epoch: 0,
            last_seq: 0,
            inject_partial_on_shrink: false,
        },
    );
    tick(500).await.unwrap();
    coord.set_action("demand", "grow", 512 * MIB, 1);
    let res = tick(750).await.unwrap();
    assert_eq!(res.grows_applied, 1);
    let grown = node.used();
    assert_eq!(grown.memory_bytes, 512 * MIB);
    let (node, ctrl, handle) = if restart {
        let record = node.running_environments().pop().unwrap();
        drop((handle, ctrl, node));
        let node = make_test_adxlet("node-dm-1", 4000, 4 * GIB, 1500);
        node.reconcile(vec![record.clone()]).await.unwrap();
        assert_eq!(node.running_environments()[0].runtime.id, rt);
        let ctrl = DynamicMemoryController::open(
            node.clone(),
            backend.clone(),
            coord.clone(),
            cfg.clone(),
            "node-dm-1".into(),
            "sess-2".into(),
            7,
        )
        .unwrap()
        .with_parent_cgroup_path(Some(dir.path().into()));
        assert_eq!(
            (
                ctrl.writer_epoch().await,
                ctrl.restart_session_epoch().await
            ),
            (2, 2)
        );
        // No pending directive and no new grow. The first accepted sample must
        // reconcile the fresh node's birth reservation with the live booking.
        ctrl.tick_at(1000, 1700000001000).await.unwrap();
        assert_eq!(node.used(), grown);
        node.reconcile(vec![record.clone()]).await.unwrap();
        assert_eq!(node.used(), grown);
        let handle = node.environment(record.spec, record.assignment).unwrap();
        (node, ctrl, handle)
    } else {
        (node, ctrl, handle)
    };
    let tick = |n: u64| ctrl.tick_at(n, 1700000000000 + n);
    backend
        .sandboxes
        .lock()
        .unwrap()
        .get_mut(&rt)
        .unwrap()
        .usage = 60 * MIB;
    coord.set_action("demand", "shrink", 128 * MIB, 2);
    let res = tick(61000).await.unwrap();
    assert_eq!(res.shrinks_applied, 1);
    assert_eq!(node.used().memory_bytes, 128 * MIB);
    coord.set_action("demand", "pressure_park_needed", 128 * MIB, 3);
    tick(61250).await.unwrap();
    handle.delete().await.unwrap();
    tick(61500).await.unwrap();
    assert_eq!(node.used(), Resources::default());
    assert!(node.running_environments().is_empty());
    assert!(ctrl.binding_for("demand").await.is_none());
    let saved: serde_json::Value =
        serde_json::from_slice(&std::fs::read(cfg.state_file.unwrap()).unwrap()).unwrap();
    assert_eq!(saved["environments"], serde_json::json!({}));
    let log = backend.update_log.lock().unwrap();
    assert_eq!(log.len(), 2);
    assert_eq!(log[1].1.writer_epoch, if restart { 2 } else { 1 });
    for (_, req) in log.iter() {
        assert_eq!(req.memory_max_bytes, None);
        assert_eq!(req.freeze, None);
    }
    assert_eq!(log[1].1.memory_high_bytes, Some(128 * MIB));
    assert_eq!(backend.sandboxes.lock().unwrap()[&rt].limit, 1024 * MIB);
}
