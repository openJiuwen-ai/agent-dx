#![allow(dead_code)]
//! LocalFirst creation normalizes the raw create spec through the
//! Coordinator's PrepareCreate before reserving or claiming capacity.
#[path = "common/authority.rs"]
mod authority;

use std::net::IpAddr;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
};
use std::time::Duration;

use adx_core::{EnvironmentSpec, Resources, Result};
use adx_protocol::auth::Peers;
use adx_protocol::control as pb;
use adx_protocol::control::node_service_server::NodeService;
use adxlet::egress_config::EgressSection;
use adxlet::egress_control::EgressControl;
use adxlet::{Adxlet, RuntimeDriver};
use async_trait::async_trait;
use data_plane_gateway::egress_host::{EgressHost, EgressService};
use tonic::{Request, Status};

#[derive(Default)]
struct FakeRuntime {
    started: AtomicUsize,
    applied: Mutex<Vec<String>>,
}

#[async_trait]
impl RuntimeDriver for FakeRuntime {
    async fn start(
        &self,
        _: adxlet::RuntimeLaunch<'_>,
        _: &str,
        _: u64,
        _: &[adx_core::scheduling::DeviceAllocation],
    ) -> Result<IpAddr> {
        self.started.fetch_add(1, Ordering::SeqCst);
        Ok("10.233.16.10".parse().unwrap())
    }
    async fn is_running(&self, _: &str) -> Result<bool> {
        Ok(self.started.load(Ordering::SeqCst) > 0)
    }
    async fn apply_network(&self, id: &str, spec: &EnvironmentSpec) -> Result<()> {
        assert!(spec.policy_access.is_some());
        self.applied.lock().unwrap().push(id.to_string());
        Ok(())
    }
    async fn remove(&self, _: &str) -> Result<()> {
        Ok(())
    }
}

async fn start_egress() -> (Arc<EgressControl>, tempfile::TempDir) {
    let directory = tempfile::tempdir().unwrap();
    let section: EgressSection =
        serde_json::from_value(serde_json::json!({ "endpoint": "0.0.0.0:0" })).unwrap();
    let node = section
        .embedded(&directory.path().join("route.sock"), Vec::new())
        .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let host = EgressHost::from_service(
        EgressService::from_listener(node.data_plane().cloned().unwrap(), listener)
            .await
            .unwrap(),
    );
    let socket = node.control_socket().to_path_buf();
    tokio::spawn(async move {
        let _ = host.run(std::future::pending::<()>()).await;
    });
    let control = Arc::new(EgressControl::new(socket, Duration::from_secs(2)).unwrap());
    for _ in 0..100 {
        if control.listener().await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        control.listener().await.is_ok(),
        "egress host did not start"
    );
    (control, directory)
}

fn raw_spec(id: &str) -> pb::EnvironmentSpec {
    pb::EnvironmentSpec {
        id: id.into(),
        tenant_id: "t".into(),
        image: "image".into(),
        runtime_class: "runc".into(),
        resources: Some(pb::Resources {
            cpu_millis: 100,
            memory_bytes: 1 << 20,
            disk_bytes: 0,
        }),
        priority: 0,
        ..Default::default()
    }
}

fn explicit_policy() -> pb::EnvironmentAccessRequest {
    pb::EnvironmentAccessRequest {
        policy_refs: vec![pb::AccessPolicyRequest {
            id: "p1".into(),
            version: 2,
            ttl_seconds: Some(60),
        }],
    }
}

fn request(
    id: &str,
    spec: pb::EnvironmentSpec,
    persist_claim: bool,
) -> pb::LocalEnvironmentCreateRequest {
    pb::LocalEnvironmentCreateRequest {
        create: Some(pb::CreateEnvironmentRequest {
            spec: Some(spec),
            caller: Some(pb::CallerContext {
                tenant_id: "t".into(),
                administrator: false,
            }),
            create_timeout_seconds: 30,
            request_id: format!("{id}-request"),
            ..Default::default()
        }),
        node_session_id: "test-session".into(),
        persist_claim,
    }
}

async fn call(
    node: &Arc<Adxlet>,
    fixture: &authority::Fixture,
    id: &str,
    spec: pb::EnvironmentSpec,
    persist_claim: bool,
) -> std::result::Result<pb::EnvironmentResult, Status> {
    let sink = adxlet::rpc::CoordinatorStateSink::with_rpc_channel(
        fixture.channel.clone(),
        Duration::from_secs(5),
    )
    .unwrap()
    .with_session("test-session".into());
    let rpc = adxlet::rpc::NodeRpc::new(node.clone(), Peers::network(), "test-session".into())
        .with_local_creation(sink);
    let mut request = Request::new(request(id, spec, persist_claim));
    request
        .metadata_mut()
        .insert("adx-component", "apiserver".parse().unwrap());
    rpc.create_local_environment(request)
        .await
        .map(|r| r.into_inner())
}

async fn node_and_fixture() -> (
    Arc<Adxlet>,
    Arc<FakeRuntime>,
    authority::Fixture,
    Arc<EgressControl>,
    tempfile::TempDir,
) {
    let runtime = Arc::new(FakeRuntime::default());
    let fixture = authority::Fixture::new().await;
    let (control, guard) = start_egress().await;
    let node = authority::manager(runtime.clone())
        .with_egress(control.clone())
        .unwrap();
    (Arc::new(node), runtime, fixture, control, guard)
}

#[tokio::test]
async fn local_first_default_off_and_on_follow_prepare_normalization() {
    for persist_claim in [false, true] {
        {
            // Cluster default off: raw spec stays unmanaged.
            let (node, runtime, fixture, _control, _guard) = node_and_fixture().await;
            let result = call(&node, &fixture, "off", raw_spec("off"), persist_claim)
                .await
                .unwrap();
            assert_eq!(
                result.record.unwrap().state,
                pb::EnvironmentState::Running as i32
            );
            assert_eq!(runtime.started.load(Ordering::SeqCst), 1);
            assert_eq!(fixture.authority.prepare_requests.lock().unwrap().len(), 1);
            let claims = if persist_claim {
                assert!(fixture
                    .authority
                    .reserve_requests
                    .lock()
                    .unwrap()
                    .is_empty());
                fixture.authority.claim_requests.lock().unwrap()
            } else {
                assert!(fixture.authority.claim_requests.lock().unwrap().is_empty());
                fixture.authority.reserve_requests.lock().unwrap()
            };
            assert_eq!(claims.len(), 1);
            assert!(claims[0].spec.as_ref().unwrap().policy_access.is_none());
            assert!(fixture
                .authority
                .forward_requests
                .lock()
                .unwrap()
                .is_empty());
        }
        {
            // Cluster default on: PrepareCreate adds the managed marker and
            // every later step uses the normalized spec.
            let (node, runtime, fixture, control, _guard) = node_and_fixture().await;
            fixture
                .authority
                .prepare_add_default_policy
                .store(true, Ordering::SeqCst);
            let result = call(&node, &fixture, "on", raw_spec("on"), persist_claim)
                .await
                .unwrap();
            assert_eq!(
                result.record.unwrap().state,
                pb::EnvironmentState::Running as i32
            );
            assert_eq!(runtime.started.load(Ordering::SeqCst), 1);
            {
                let claims = if persist_claim {
                    fixture.authority.claim_requests.lock().unwrap()
                } else {
                    fixture.authority.reserve_requests.lock().unwrap()
                };
                assert_eq!(claims.len(), 1);
                assert!(claims[0].spec.as_ref().unwrap().policy_access.is_some());
            }
            assert_eq!(
                runtime.applied.lock().unwrap().as_slice(),
                ["on-1".to_string()].as_slice()
            );
            let state = control.access_state("on").await.unwrap().unwrap();
            assert_eq!(state.applied_revision, 1);
        }
    }
}

#[tokio::test]
async fn explicit_policy_and_prepare_failure_paths() {
    for persist_claim in [false, true] {
        let (node, runtime, fixture, _control, _guard) = node_and_fixture().await;
        let mut spec = raw_spec("explicit");
        spec.policy_access = Some(explicit_policy());
        let result = call(&node, &fixture, "explicit", spec.clone(), persist_claim)
            .await
            .unwrap();
        assert_eq!(
            result.record.unwrap().state,
            pb::EnvironmentState::Running as i32
        );
        let claims = if persist_claim {
            fixture.authority.claim_requests.lock().unwrap()
        } else {
            fixture.authority.reserve_requests.lock().unwrap()
        };
        assert_eq!(
            claims[0].spec.as_ref().unwrap().policy_access,
            spec.policy_access
        );
        assert_eq!(runtime.started.load(Ordering::SeqCst), 1);
    }
    {
        let (node, runtime, fixture, _control, _guard) = node_and_fixture().await;
        fixture.authority.prepare_fail.store(true, Ordering::SeqCst);
        let error = call(&node, &fixture, "fail", raw_spec("fail"), true)
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::Unavailable);
        assert_eq!(fixture.authority.prepare_requests.lock().unwrap().len(), 1);
        assert!(fixture.authority.claim_requests.lock().unwrap().is_empty());
        assert!(fixture
            .authority
            .reserve_requests
            .lock()
            .unwrap()
            .is_empty());
        assert!(fixture
            .authority
            .forward_requests
            .lock()
            .unwrap()
            .is_empty());
        assert_eq!(runtime.started.load(Ordering::SeqCst), 0);
        assert_eq!(node.used(), Resources::default());
    }
}

#[tokio::test]
async fn existing_replay_and_fallback_use_the_normalized_spec() {
    for persist_claim in [false, true] {
        {
            let (node, runtime, fixture, _control, _guard) = node_and_fixture().await;
            fixture
                .authority
                .prepare_add_default_policy
                .store(true, Ordering::SeqCst);
            *fixture.authority.claim_mode.lock().unwrap() = authority::ClaimMode::Existing;
            let result = call(
                &node,
                &fixture,
                "existing",
                raw_spec("existing"),
                persist_claim,
            )
            .await
            .unwrap();
            assert_eq!(
                result.record.unwrap().state,
                pb::EnvironmentState::Running as i32
            );
            assert_eq!(runtime.started.load(Ordering::SeqCst), 0);
            let claims = if persist_claim {
                fixture.authority.claim_requests.lock().unwrap()
            } else {
                fixture.authority.reserve_requests.lock().unwrap()
            };
            assert!(claims[0].spec.as_ref().unwrap().policy_access.is_some());
            assert!(fixture
                .authority
                .forward_requests
                .lock()
                .unwrap()
                .is_empty());
            assert_eq!(node.used(), Resources::default());
        }
        {
            let (node, runtime, fixture, _control, _guard) = node_and_fixture().await;
            fixture
                .authority
                .prepare_add_default_policy
                .store(true, Ordering::SeqCst);
            *fixture.authority.claim_mode.lock().unwrap() = authority::ClaimMode::Fallback;
            let result = call(
                &node,
                &fixture,
                "fallback",
                raw_spec("fallback"),
                persist_claim,
            )
            .await
            .unwrap();
            assert!(result.record.is_none());
            assert_eq!(runtime.started.load(Ordering::SeqCst), 0);
            let forwarded = fixture.authority.forward_requests.lock().unwrap();
            assert_eq!(forwarded.len(), 1);
            let forwarded_spec = forwarded[0].create.as_ref().unwrap().spec.as_ref().unwrap();
            assert!(forwarded_spec.policy_access.is_some());
            assert_eq!(node.used(), Resources::default());
        }
    }
}
