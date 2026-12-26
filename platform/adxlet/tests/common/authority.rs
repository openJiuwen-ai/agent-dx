//! In-process authority server; all node cycles use the production gRPC client.
use adx_core::{EnvironmentRecord, Resources};
use adx_protocol::control as pb;
use adxlet::{Adxlet, Durability, Readiness, Routes, RuntimeDriver, RuntimeObservation, StateSink};
use async_trait::async_trait;
use prost::Message;
use std::{
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use tokio::{net::TcpListener, task::JoinHandle};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Request, Response, Status};

#[derive(Clone, Default)]
pub struct Authority {
    pub departures: Arc<Mutex<Vec<pb::UnregisterNodeRequest>>>,
    pub stall_unregister: Arc<AtomicBool>,
    pub reports: Arc<Mutex<Vec<pb::RegisterNodeRequest>>>,
    pub report_times: Arc<Mutex<Vec<tokio::time::Instant>>>,
    pub report_received: Arc<tokio::sync::Notify>,
    pub records: Arc<Mutex<Vec<pb::EnvironmentRecord>>>,
    directory_version: Arc<Mutex<(u64, u64)>>,
    pub unavailable: Arc<AtomicBool>,
    pub reject_ready: Arc<AtomicBool>,
    pub stall_report: Arc<AtomicBool>,
    pub block_next_report: Arc<AtomicBool>,
    pub block_next_report_before_recording: Arc<AtomicBool>,
    pub report_entered: Arc<tokio::sync::Notify>,
    pub report_release: Arc<tokio::sync::Notify>,
    pub requires_handshake: Arc<AtomicBool>,
    pub block_inspect: Arc<AtomicBool>,
    pub block_inspection_continuation: Arc<AtomicBool>,
    pub inspection_delay_ms: Arc<AtomicU64>,
    pub inspection_chunks_sent: Arc<AtomicU64>,
    pub inspection_pages: Arc<Mutex<Vec<pb::InspectNodeResponse>>>,
    pub inspections: Arc<Mutex<Vec<pb::InspectNodeRequest>>>,
    pub reject_inspect: Arc<AtomicBool>,
    pub epoch: Arc<AtomicU64>,
    pub recovery_generation: Arc<AtomicU64>,
    pub upgrade_control: Arc<Mutex<Option<pb::NodeUpgradeControl>>>,
    pub inspect_entered: Arc<tokio::sync::Notify>,
    pub inspect_release: Arc<tokio::sync::Notify>,
}
#[async_trait]
impl pb::coordinator_service_server::CoordinatorService for Authority {
    async fn get_capabilities(
        &self,
        _: Request<pb::GetCapabilitiesRequest>,
    ) -> Result<Response<pb::GetCapabilitiesResponse>, Status> {
        Err(Status::unimplemented("unused test RPC"))
    }
    async fn unregister_node(
        &self,
        request: Request<pb::UnregisterNodeRequest>,
    ) -> Result<Response<pb::UnregisterNodeResponse>, Status> {
        self.departures.lock().unwrap().push(request.into_inner());
        if self.stall_unregister.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        Ok(Response::new(pb::UnregisterNodeResponse {}))
    }
    async fn register_node(
        &self,
        request: Request<pb::RegisterNodeRequest>,
    ) -> Result<Response<pb::RegisterNodeResponse>, Status> {
        if self.stall_report.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        let report = request.into_inner();
        assert!(!report.reconciling || !report.accepting_allocations);
        if self.requires_handshake.load(Ordering::SeqCst) {
            if !report.reconciling {
                return Err(Status::failed_precondition("node requires reconciliation"));
            }
            self.requires_handshake.store(false, Ordering::SeqCst);
        }
        let rejected = !report.reconciling && self.reject_ready.load(Ordering::SeqCst);
        if self
            .block_next_report_before_recording
            .swap(false, Ordering::SeqCst)
        {
            self.report_entered.notify_one();
            self.report_release.notified().await;
        }
        self.reports.lock().unwrap().push(report);
        self.report_times
            .lock()
            .unwrap()
            .push(tokio::time::Instant::now());
        self.report_received.notify_one();
        if self.block_next_report.swap(false, Ordering::SeqCst) {
            self.report_entered.notify_one();
            self.report_release.notified().await;
        }
        if rejected {
            return Err(Status::unavailable("ready report rejected"));
        }
        Ok(Response::new(pb::RegisterNodeResponse {
            coordinator_epoch: self.epoch.load(Ordering::SeqCst),
            upgrade_control: self.upgrade_control.lock().unwrap().clone(),
            ..Default::default()
        }))
    }
    type InspectNodeStream = std::pin::Pin<
        Box<dyn futures_util::Stream<Item = Result<pb::InspectNodeResponse, Status>> + Send>,
    >;
    async fn inspect_node(
        &self,
        request: Request<pb::InspectNodeRequest>,
    ) -> Result<Response<Self::InspectNodeStream>, Status> {
        use futures_util::StreamExt;
        {
            let reports = self.reports.lock().unwrap();
            let latest = reports.last().unwrap();
            assert!(!latest.reconciling || !latest.accepting_allocations);
        }
        if self.reject_inspect.load(Ordering::SeqCst) {
            return Err(Status::failed_precondition(
                "node session changed during inspection",
            ));
        }
        if self.unavailable.load(Ordering::SeqCst) {
            return Err(Status::unavailable("authority unavailable"));
        }
        let query = request.into_inner();
        self.inspections.lock().unwrap().push(query.clone());
        let coordinator_epoch = self.epoch.load(Ordering::SeqCst);
        if self.block_inspect.load(Ordering::SeqCst) {
            self.inspect_entered.notify_one();
            self.inspect_release.notified().await;
        }
        let mut pages = self.inspection_pages.lock().unwrap().clone();
        if pages.is_empty() {
            use std::hash::{Hash, Hasher};
            // Test authority publishes a new monotonic version only when records change.
            let bytes = pb::NodeInspectionRecords {
                records: self.records.lock().unwrap().clone(),
                snapshots: vec![],
            }
            .encode_to_vec();
            let mut hash = std::collections::hash_map::DefaultHasher::new();
            bytes.hash(&mut hash);
            let fingerprint = hash.finish();
            let mut state = self.directory_version.lock().unwrap();
            if state.0 != fingerprint {
                state.0 = fingerprint;
                state.1 += 1;
            }
            let directory_version = state.1;
            drop(state);
            pages.push(pb::InspectNodeResponse {
                catalog_chunk: bytes,
                coordinator_epoch,
                node_directory_version: directory_version,
                recovery_generation: self.recovery_generation.load(Ordering::SeqCst),
                references_version: format!("{coordinator_epoch}/1/1"),
                references_reset: query.references_version != format!("{coordinator_epoch}/1/1"),
                complete: true,
                ..Default::default()
            });
        }
        let authority = self.clone();
        let stream =
            futures_util::stream::iter(pages.into_iter().enumerate()).then(move |(index, page)| {
                let authority = authority.clone();
                async move {
                    if index > 0
                        && authority
                            .block_inspection_continuation
                            .load(Ordering::SeqCst)
                    {
                        authority.inspect_entered.notify_one();
                        authority.inspect_release.notified().await;
                    }
                    let delay = authority.inspection_delay_ms.load(Ordering::SeqCst);
                    if delay > 0 {
                        tokio::time::sleep(Duration::from_millis(delay)).await;
                    }
                    authority
                        .inspection_chunks_sent
                        .fetch_add(1, Ordering::SeqCst);
                    Ok(page)
                }
            });
        Ok(Response::new(Box::pin(stream)))
    }
    type WatchNodesStream = tokio_stream::Empty<Result<pb::NodeDirectory, Status>>;
    async fn watch_nodes(
        &self,
        _: Request<pb::WatchNodesRequest>,
    ) -> Result<Response<Self::WatchNodesStream>, Status> {
        Err(Status::unimplemented("unused test RPC"))
    }
    async fn get_scheduling_queue(
        &self,
        _: Request<pb::GetSchedulingQueueRequest>,
    ) -> Result<Response<pb::GetSchedulingQueueResponse>, Status> {
        Err(Status::unimplemented("unused test RPC"))
    }
    async fn add_denied_host_path(
        &self,
        _: Request<pb::AddDeniedHostPathRequest>,
    ) -> Result<Response<pb::AddDeniedHostPathResponse>, Status> {
        Err(Status::unimplemented("unused test RPC"))
    }
    async fn remove_denied_host_path(
        &self,
        _: Request<pb::RemoveDeniedHostPathRequest>,
    ) -> Result<Response<pb::RemoveDeniedHostPathResponse>, Status> {
        Err(Status::unimplemented("unused test RPC"))
    }
    async fn list_denied_host_paths(
        &self,
        _: Request<pb::ListDeniedHostPathsRequest>,
    ) -> Result<Response<pb::ListDeniedHostPathsResponse>, Status> {
        Err(Status::unimplemented("unused test RPC"))
    }
    type WatchHostPathPolicyStream = tokio_stream::Empty<Result<pb::HostPathPolicyFrame, Status>>;
    async fn watch_host_path_policy(
        &self,
        _: Request<pb::WatchHostPathPolicyRequest>,
    ) -> Result<Response<Self::WatchHostPathPolicyStream>, Status> {
        Err(Status::unimplemented("unused test RPC"))
    }
    async fn set_node_scheduling(
        &self,
        _: Request<pb::SetNodeSchedulingRequest>,
    ) -> Result<Response<pb::NodeSchedulingState>, Status> {
        Err(Status::unimplemented("unused test RPC"))
    }
    async fn prepare_create(
        &self,
        _: Request<pb::LocalEnvironmentCreateRequest>,
    ) -> Result<Response<pb::PreparedEnvironment>, Status> {
        Err(Status::unimplemented("unused test RPC"))
    }
    async fn reserve_local_environment(
        &self,
        _: Request<pb::ClaimEnvironmentRequest>,
    ) -> Result<Response<pb::ClaimEnvironmentResponse>, Status> {
        Err(Status::unimplemented("unused test RPC"))
    }
    async fn claim_environment(
        &self,
        _: Request<pb::ClaimEnvironmentRequest>,
    ) -> Result<Response<pb::ClaimEnvironmentResponse>, Status> {
        Err(Status::unimplemented("unused test RPC"))
    }
    async fn forward_create(
        &self,
        _: Request<pb::LocalEnvironmentCreateRequest>,
    ) -> Result<Response<pb::EnvironmentResult>, Status> {
        Err(Status::unimplemented("unused test RPC"))
    }
    async fn create_environment(
        &self,
        _: Request<pb::CreateEnvironmentRequest>,
    ) -> Result<Response<pb::EnvironmentResult>, Status> {
        Err(Status::unimplemented("unused test RPC"))
    }
    async fn get_environment(
        &self,
        _: Request<pb::GetEnvironmentRequest>,
    ) -> Result<Response<pb::GetEnvironmentResponse>, Status> {
        Err(Status::unimplemented("unused test RPC"))
    }
    async fn confirm_runtime_deletion(
        &self,
        _: Request<pb::ConfirmRuntimeDeletionRequest>,
    ) -> Result<Response<pb::ConfirmRuntimeDeletionResponse>, Status> {
        Err(Status::unimplemented("unused test RPC"))
    }
    async fn get_environment_control(
        &self,
        _: Request<pb::GetEnvironmentControlRequest>,
    ) -> Result<Response<pb::EnvironmentControlRecord>, Status> {
        Err(Status::unimplemented("unused test RPC"))
    }
    async fn batch_get_environment_control(
        &self,
        _: Request<pb::BatchGetEnvironmentControlRequest>,
    ) -> Result<Response<pb::BatchGetEnvironmentControlResponse>, Status> {
        Err(Status::unimplemented("unused test RPC"))
    }
    async fn update_environment_control(
        &self,
        _: Request<pb::UpdateEnvironmentControlRequest>,
    ) -> Result<Response<pb::EnvironmentControlRecord>, Status> {
        Err(Status::unimplemented("unused test RPC"))
    }
    async fn ensure_running(
        &self,
        _: Request<pb::EnsureRunningRequest>,
    ) -> Result<Response<pb::GetEnvironmentResponse>, Status> {
        Err(Status::unimplemented("unused test RPC"))
    }
    async fn retire_dormant(
        &self,
        _: Request<pb::RetireDormantRequest>,
    ) -> Result<Response<pb::EnvironmentResult>, Status> {
        Err(Status::unimplemented("unused test RPC"))
    }
    async fn commit_environment(
        &self,
        _: Request<pb::CommitEnvironmentRequest>,
    ) -> Result<Response<pb::CommitEnvironmentResponse>, Status> {
        Err(Status::unimplemented("unused test RPC"))
    }
}

pub struct Fixture {
    pub channel: adx_transport::rpc::RpcChannel,
    pub authority: Authority,
    pub client:
        pb::coordinator_service_client::CoordinatorServiceClient<adx_transport::rpc::RpcChannel>,
    pub registration: pb::RegisterNodeRequest,
    task: JoinHandle<()>,
    pub reporting: Option<adxlet::node_reconciliation::NodeReporter>,
    reporting_task: Option<JoinHandle<Result<(), Status>>>,
    samples: Option<tokio::sync::watch::Sender<pb::RegisterNodeRequest>>,
}
impl Fixture {
    pub async fn new() -> Self {
        let authority = Authority::default();
        let service =
            pb::coordinator_service_server::CoordinatorServiceServer::new(authority.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(service)
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .unwrap();
        });
        let transport =
            adx_transport::rpc::RpcClient::network(adx_protocol::auth::Principal::Node("n".into()));
        let channel = transport
            .endpoint(&address.to_string())
            .unwrap()
            .connect()
            .await
            .unwrap();
        let channel = transport.wrap(channel);
        Self {
            channel: channel.clone(),
            authority,
            client: pb::coordinator_service_client::CoordinatorServiceClient::new(channel),
            registration: pb::RegisterNodeRequest {
                node_id: "n".into(),
                session_id: "test-session".into(),
                runtime_classes: vec!["runc".into(), "supervisor".into(), "conch".into()],
                ..Default::default()
            },
            task,
            reporting: None,
            reporting_task: None,
            samples: None,
        }
    }
    pub fn start_reporting(&mut self, manager: &Adxlet, timeout: Duration, interval: Duration) {
        if let Some(samples) = &self.samples {
            samples.send_replace(self.registration.clone());
            return;
        }
        let (reporting, task) = adxlet::node_reconciliation::NodeReporting::new(
            manager.clone(),
            pb::coordinator_service_client::CoordinatorServiceClient::new(self.channel.clone()),
            self.registration.clone(),
            timeout,
            interval,
        )
        .unwrap();
        let (samples, latest) = tokio::sync::watch::channel(self.registration.clone());
        self.samples = Some(samples);
        self.reporting = Some(reporting);
        self.reporting_task = Some(tokio::spawn(task.run(move |registration| {
            let latest = latest.borrow();
            registration.capacity.clone_from(&latest.capacity);
            registration.devices.clone_from(&latest.devices);
            registration
                .storage_mounts
                .clone_from(&latest.storage_mounts);
            registration
                .runtime_classes
                .clone_from(&latest.runtime_classes);
        })));
    }
    pub fn stop_reporting(&mut self) -> Option<JoinHandle<Result<(), Status>>> {
        let task = self.reporting_task.take();
        if let Some(task) = &task {
            task.abort();
        }
        self.samples = None;
        if let Some(reporting) = self.reporting.take() {
            self.registration = reporting.state().registration;
        }
        task
    }
    pub async fn cycle(&mut self, manager: &Adxlet) -> Result<(), Status> {
        self.cycle_with_journal(manager, None).await
    }
    pub async fn cycle_with_journal(
        &mut self,
        manager: &Adxlet,
        journal: Option<&adxlet::journal::JournalSink>,
    ) -> Result<(), Status> {
        // Recovery scenarios explicitly hand a reconciling session to a new
        // reporter. Endpoint replacement itself preserves the live session.
        if self.registration.reconciling
            && self
                .reporting
                .as_ref()
                .is_some_and(|reporting| !reporting.state().registration.reconciling)
        {
            let mut registration = self.registration.clone();
            if let Some(task) = self.stop_reporting() {
                let _ = task.await;
            }
            registration.heartbeat_sequence = registration
                .heartbeat_sequence
                .max(self.registration.heartbeat_sequence);
            self.registration = registration;
        }
        self.start_reporting(manager, Duration::from_secs(2), Duration::from_millis(10));
        let reporting = self.reporting.as_mut().unwrap();
        let result = adxlet::node_reconciliation::reconcile_node(
            &mut self.client,
            reporting,
            manager,
            journal,
            Duration::from_secs(2),
            Duration::from_millis(10),
        )
        .await;
        self.registration = reporting.state().registration;
        result
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.task.abort();
        self.stop_reporting();
    }
}

struct Hooks;
#[async_trait]
impl Readiness for Hooks {
    async fn wait_ready(&self, _: &EnvironmentRecord) -> adx_core::Result<()> {
        Ok(())
    }
}
#[async_trait]
impl Routes for Hooks {
    async fn activate(&self, _: &EnvironmentRecord) -> adx_core::Result<()> {
        Ok(())
    }
    async fn retire(&self, _: &EnvironmentRecord) -> adx_core::Result<()> {
        Ok(())
    }
    async fn retire_orphan(&self, _: &RuntimeObservation) -> adx_core::Result<()> {
        Ok(())
    }
}
#[async_trait]
impl StateSink for Hooks {
    async fn commit(&self, _: &EnvironmentRecord) -> adx_core::Result<Durability> {
        Ok(Durability::Published)
    }
}
pub fn manager(runtime: Arc<dyn RuntimeDriver>) -> Adxlet {
    let hooks = Arc::new(Hooks);
    let node = Adxlet::new("n".into(), runtime, hooks.clone(), hooks.clone(), hooks);
    node.update_capacity(
        Resources {
            cpu_millis: 10000,
            memory_bytes: 1 << 30,
            disk_bytes: 0,
        },
        Duration::from_secs(60),
    )
    .unwrap();
    node
}
