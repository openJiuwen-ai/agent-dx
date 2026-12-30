//! Node-local runtime cooperation over a control stream or HTTP.
use adx_core::{runtime::*, EnvironmentRecord, Error, Result};
use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{
    body::Incoming,
    client::conn::http1::{self, SendRequest},
    header::{HeaderValue, HOST},
    Method, Request, Response, StatusCode,
};
use hyper_util::rt::TokioIo;
use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    net::TcpStream,
    sync::{watch, Mutex as AsyncMutex},
    task::AbortHandle,
};

const IDLE_CONNECTION_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct RuntimeControlKey {
    environment_id: String,
    runtime_id: String,
    ownership_generation: u64,
    address: SocketAddr,
}

struct RuntimeConnection {
    address: SocketAddr,
    connect_timeout: Duration,
    valid: AtomicBool,
    sender: AsyncMutex<Option<SendRequest<Full<Bytes>>>>,
    driver: Mutex<Option<AbortHandle>>,
    idle_reset: Mutex<Option<watch::Sender<bool>>>,
    idle_task: Mutex<Option<AbortHandle>>,
}

impl RuntimeConnection {
    fn new(address: SocketAddr, connect_timeout: Duration) -> Self {
        Self {
            address,
            connect_timeout,
            valid: AtomicBool::new(true),
            sender: AsyncMutex::new(None),
            driver: Mutex::new(None),
            idle_reset: Mutex::new(None),
            idle_task: Mutex::new(None),
        }
    }

    fn close_transport(&self) {
        self.idle_reset
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .take();
        if let Some(task) = self
            .idle_task
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .take()
        {
            task.abort();
        }
        if let Some(driver) = self
            .driver
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .take()
        {
            driver.abort();
        }
    }

    fn retire(&self) {
        self.valid.store(false, Ordering::Release);
        if let Ok(mut sender) = self.sender.try_lock() {
            sender.take();
        }
        self.close_transport();
    }

    async fn connect(&self) -> Result<SendRequest<Full<Bytes>>> {
        let stream = tokio::time::timeout(self.connect_timeout, TcpStream::connect(self.address))
            .await
            .map_err(|_| unavailable("connect deadline exceeded"))?
            .map_err(unavailable)?;
        stream.set_nodelay(true).map_err(unavailable)?;
        let (sender, connection) = http1::handshake(TokioIo::new(stream))
            .await
            .map_err(unavailable)?;
        let driver = tokio::spawn(async move {
            let _ = connection.await;
        });
        let driver_abort = driver.abort_handle();
        let (idle_reset, mut idle_state) = watch::channel(false);
        let idle_driver = driver_abort.clone();
        let idle_task = tokio::spawn(async move {
            loop {
                if *idle_state.borrow() {
                    tokio::select! {
                        _ = tokio::time::sleep(IDLE_CONNECTION_TIMEOUT) => {
                            idle_driver.abort();
                            break;
                        }
                        changed = idle_state.changed() => {
                            if changed.is_err() {
                                break;
                            }
                        }
                    }
                } else if idle_state.changed().await.is_err() {
                    break;
                }
            }
        });
        *self
            .driver
            .lock()
            .unwrap_or_else(|poison| poison.into_inner()) = Some(driver_abort);
        *self
            .idle_reset
            .lock()
            .unwrap_or_else(|poison| poison.into_inner()) = Some(idle_reset);
        *self
            .idle_task
            .lock()
            .unwrap_or_else(|poison| poison.into_inner()) = Some(idle_task.abort_handle());
        Ok(sender)
    }

    fn set_idle(&self, idle: bool) {
        if let Some(reset) = self
            .idle_reset
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .as_ref()
        {
            let _ = reset.send(idle);
        }
    }

    async fn send(&self, request: Request<Full<Bytes>>) -> Result<Response<Incoming>> {
        if !self.valid.load(Ordering::Acquire) {
            return Err(unavailable("runtime connection is retired"));
        }
        self.set_idle(false);
        let mut sender = self.sender.lock().await;
        let disconnected = match sender.as_mut() {
            Some(sender) => sender.ready().await.is_err(),
            None => true,
        };
        if disconnected {
            sender.take();
            self.close_transport();
            *sender = Some(self.connect().await?);
        }
        if !self.valid.load(Ordering::Acquire) {
            sender.take();
            self.close_transport();
            return Err(unavailable("runtime connection was retired"));
        }
        let Some(active) = sender.as_mut() else {
            return Err(unavailable("runtime sender was not initialized"));
        };
        let result = active.send_request(request).await;
        if result.is_err() || !self.valid.load(Ordering::Acquire) {
            sender.take();
            self.close_transport();
        }
        if !self.valid.load(Ordering::Acquire) {
            return Err(unavailable("runtime connection was retired"));
        }
        result.map_err(unavailable)
    }
}

#[derive(Clone)]
pub struct RuntimeControlClient {
    clients: Arc<Mutex<HashMap<RuntimeControlKey, Arc<RuntimeConnection>>>>,
    port: u16,
    timeout: Duration,
    token: Option<HeaderValue>,
    auth_mode: adx_core::ControlAuthMode,
    stream: Option<crate::control_stream::RuntimeControlHub>,
}
impl RuntimeControlClient {
    pub fn new(port: u16, timeout: Duration) -> Result<Self> {
        if port == 0 || timeout.is_zero() {
            return Err(Error::Invalid(
                "runtime HTTP port and timeout must be positive".into(),
            ));
        }
        Ok(Self {
            clients: Arc::default(),
            port,
            timeout,
            token: None,
            auth_mode: Default::default(),
            stream: None,
        })
    }
    pub fn with_stream(mut self, stream: crate::control_stream::RuntimeControlHub) -> Self {
        self.stream = Some(stream);
        self
    }
    pub fn with_auth_mode(mut self, mode: adx_core::ControlAuthMode) -> Self {
        self.auth_mode = mode;
        self
    }
    pub(crate) fn auth_mode(&self) -> adx_core::ControlAuthMode {
        self.auth_mode
    }
    pub(crate) fn set_source_ip(&self, record: &EnvironmentRecord) -> Result<()> {
        self.stream
            .as_ref()
            .ok_or(Error::Conflict)?
            .set_source_ip(&Self::identity(record), record.runtime.source_ipv4()?)
    }
    pub fn expect_runtime(&self, record: &EnvironmentRecord) -> Result<()> {
        if let Some(stream) = &self.stream {
            if !record.runtime.control_auth.is_token() {
                if record.runtime.control_token_hash.is_some() {
                    return Err(Error::Conflict);
                }
                let ip = if record.runtime.ip.is_some()
                    || record.state == adx_core::EnvironmentState::Running
                {
                    Some(record.runtime.source_ipv4()?)
                } else {
                    None
                };
                return stream.expect_source_ip(&Self::identity(record), ip);
            }
            let hash = record.runtime.control_token_hash.ok_or_else(|| {
                Error::Invalid("execution is missing its runtime control token hash".into())
            })?;
            stream.expect(&Self::identity(record), hash)?;
        }
        Ok(())
    }
    pub async fn wait_ready_notification(
        &self,
        record: &EnvironmentRecord,
    ) -> Result<Option<RuntimeStatus>> {
        if let Some(stream) = &self.stream {
            stream.wait_ready(&Self::identity(record)).await?;
            return stream.observed(&Self::identity(record));
        }
        Ok(None)
    }
    pub fn subscribe(
        &self,
        record: &EnvironmentRecord,
    ) -> Result<Option<tokio::sync::watch::Receiver<Option<RuntimeStatus>>>> {
        self.stream
            .as_ref()
            .map(|stream| stream.subscribe(&Self::identity(record)))
            .transpose()
    }
    pub async fn quiesce_idle(
        &self,
        record: &EnvironmentRecord,
        activity_revision: u64,
    ) -> Result<()> {
        let stream = self.stream.as_ref().ok_or_else(|| {
            Error::Unavailable("idle barrier requires runtime control stream".into())
        })?;
        let identity = Self::identity(record);
        stream
            .request(
                &identity,
                adx_protocol::runtime_stream::ControlOperation::Quiesce {
                    identity: identity.clone(),
                    activity_revision,
                },
            )
            .await
            .map(|_| ())
    }
    pub async fn reopen_idle(&self, record: &EnvironmentRecord) -> Result<()> {
        let stream = self.stream.as_ref().ok_or_else(|| {
            Error::Unavailable("idle barrier requires runtime control stream".into())
        })?;
        let identity = Self::identity(record);
        stream
            .request(
                &identity,
                adx_protocol::runtime_stream::ControlOperation::ReopenIdle {
                    identity: identity.clone(),
                },
            )
            .await
            .map(|_| ())
    }
    pub fn pending_checkpoint(&self, record: &EnvironmentRecord) -> Result<Option<RuntimeStatus>> {
        self.stream
            .as_ref()
            .map(|s| s.observed(&Self::identity(record)))
            .transpose()
            .map(Option::flatten)
    }
    pub(crate) fn disconnected_session(&self, record: &EnvironmentRecord) -> Option<u64> {
        self.stream
            .as_ref()
            .and_then(|hub| hub.disconnected_session(&Self::identity(record)))
    }
    pub(crate) fn connected_session(&self, record: &EnvironmentRecord) -> Option<u64> {
        self.stream
            .as_ref()
            .and_then(|hub| hub.connected_session(&Self::identity(record)))
    }
    pub async fn wait_resume_notification(
        &self,
        record: &EnvironmentRecord,
        operation_id: &str,
    ) -> Result<bool> {
        if let Some(stream) = &self.stream {
            stream
                .wait_resumed(&Self::identity(record), operation_id)
                .await?;
            return Ok(true);
        }
        Ok(false)
    }
    pub fn uses_stream(&self) -> bool {
        self.stream.is_some()
    }
    pub fn with_token(mut self, token: &str) -> Result<Self> {
        if token.is_empty() {
            return Err(Error::Invalid("runtime token must not be empty".into()));
        }
        let mut value = HeaderValue::from_str(token)
            .map_err(|_| Error::Invalid("invalid runtime HTTP token".into()))?;
        value.set_sensitive(true);
        self.token = Some(value);
        Ok(self)
    }
    pub fn identity(record: &EnvironmentRecord) -> RuntimeIdentity {
        RuntimeIdentity {
            environment_id: record.spec.id.clone(),
            runtime_id: record.runtime.id.clone(),
            ownership_generation: record.assignment.generation,
        }
    }
    fn key(&self, record: &EnvironmentRecord) -> Result<RuntimeControlKey> {
        let identity = Self::identity(record);
        identity.validate()?;
        let address = SocketAddr::new(
            record
                .runtime
                .ip
                .ok_or_else(|| Error::Invalid("runtime IP is required".into()))?,
            self.port,
        );
        Ok(RuntimeControlKey {
            environment_id: identity.environment_id,
            runtime_id: identity.runtime_id,
            ownership_generation: identity.ownership_generation,
            address,
        })
    }
    fn connection(&self, key: &RuntimeControlKey) -> Arc<RuntimeConnection> {
        self.clients
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .entry(key.clone())
            .or_insert_with(|| Arc::new(RuntimeConnection::new(key.address, self.timeout)))
            .clone()
    }
    /// Retire transport state owned by exactly this Environment runtime.
    ///
    /// The ownership generation fences a late cleanup from closing connections
    /// belonging to a replacement runtime which reused the same endpoint.
    pub fn retire(&self, record: &EnvironmentRecord) {
        if let Some(stream) = &self.stream {
            stream.retire(&Self::identity(record));
        }
        let Ok(key) = self.key(record) else {
            return;
        };
        let retired = self
            .clients
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .remove(&key);
        if let Some(connection) = retired {
            connection.retire();
        }
    }
    async fn request(
        &self,
        record: &EnvironmentRecord,
        path: &str,
        body: Option<Vec<u8>>,
    ) -> Result<RuntimeStatus> {
        self.request_until(
            record,
            path,
            body,
            tokio::time::Instant::now() + self.timeout,
        )
        .await
    }
    async fn request_until(
        &self,
        record: &EnvironmentRecord,
        path: &str,
        body: Option<Vec<u8>>,
        deadline: tokio::time::Instant,
    ) -> Result<RuntimeStatus> {
        let expected = Self::identity(record);
        if let Some(stream) = &self.stream {
            use adx_protocol::runtime_stream::ControlOperation;
            let operation = control_operation(path, body.as_deref())?;
            let mut retry = Duration::from_millis(25);
            loop {
                if tokio::time::Instant::now() >= deadline {
                    return Err(unavailable("runtime control deadline exceeded"));
                }
                tokio::time::timeout_at(deadline, stream.wait_connected_until(&expected, deadline))
                    .await
                    .map_err(|_| unavailable("runtime control deadline exceeded"))??;
                match stream
                    .request_until(&expected, operation.clone(), deadline)
                    .await
                {
                    Ok(status) => return Ok(status),
                    Err(Error::Unavailable(error)) => {
                        if matches!(operation, ControlOperation::Status)
                            || tokio::time::Instant::now() >= deadline
                        {
                            return Err(unavailable(error));
                        }
                        let sleep = retry
                            .min(deadline.saturating_duration_since(tokio::time::Instant::now()));
                        if !sleep.is_zero() {
                            tokio::time::sleep(sleep).await;
                        }
                        retry = (retry * 2).min(Duration::from_millis(250));
                    }
                    result => return result,
                }
            }
        }
        self.http_request_until(record, path, body, deadline, false)
            .await
    }
    async fn http_request(
        &self,
        record: &EnvironmentRecord,
        path: &str,
        body: Option<Vec<u8>>,
        fresh_connection: bool,
    ) -> Result<RuntimeStatus> {
        self.http_request_until(
            record,
            path,
            body,
            tokio::time::Instant::now() + self.timeout,
            fresh_connection,
        )
        .await
    }
    async fn http_request_until(
        &self,
        record: &EnvironmentRecord,
        path: &str,
        body: Option<Vec<u8>>,
        deadline: tokio::time::Instant,
        fresh_connection: bool,
    ) -> Result<RuntimeStatus> {
        let expected = Self::identity(record);
        let key = self.key(record)?;
        let connection = if fresh_connection {
            Arc::new(RuntimeConnection::new(key.address, self.timeout))
        } else {
            self.connection(&key)
        };
        let method = if body.is_some() {
            Method::POST
        } else {
            Method::GET
        };
        let attempts = if body.is_some() { 2 } else { 1 };
        let body = body.unwrap_or_default();
        let result = tokio::time::timeout_at(deadline, async {
            // Mutations are fenced by identity, operation ID and revision. Retrying
            // the identical mutation once closes a lost-response gap. Status is
            // retried by its caller's readiness loop so one failed probe does not
            // double the connection storm while many runtimes are booting.
            let response = {
                let mut last_error = None;
                let mut response = None;
                for _ in 0..attempts {
                    let mut builder = Request::builder()
                        .method(method.clone())
                        .uri(format!("/control/v1/{path}"))
                        .header(HOST, key.address.to_string());
                    if let Some(token) = &self.token {
                        builder = builder.header("X-Auth", token);
                    }
                    for (name, value) in adx_observability::trace::propagation_headers() {
                        builder = builder.header(name, value);
                    }
                    let request = builder
                        .header("Content-Type", "application/json")
                        .body(Full::new(Bytes::copy_from_slice(&body)))
                        .map_err(|_| Error::Invalid("invalid runtime HTTP request".into()))?;
                    match connection.send(request).await {
                        Ok(value) => {
                            response = Some(value);
                            break;
                        }
                        Err(error) => last_error = Some(error),
                    }
                }
                response.ok_or_else(|| {
                    unavailable(
                        last_error
                            .map(|error| error.to_string())
                            .unwrap_or_else(|| "runtime request was not attempted".into()),
                    )
                })?
            };
            match response.status() {
                StatusCode::OK => {}
                StatusCode::CONFLICT => return Err(Error::Conflict),
                status => return Err(unavailable(format!("HTTP {status}"))),
            }
            let body = Limited::new(response.into_body(), 65_536)
                .collect()
                .await
                .map_err(unavailable)?
                .to_bytes();
            let status: RuntimeStatus = serde_json::from_slice(&body).map_err(unavailable)?;
            if status.identity != expected || status.revision == 0 {
                return Err(Error::Conflict);
            }
            Ok(status)
        })
        .await
        .map_err(|_| unavailable("deadline exceeded"))?;
        connection.set_idle(true);
        result
    }
    /// Verify a new guest TCP connection with a fresh, identity-checked status request.
    pub(crate) async fn fresh_http_status(
        &self,
        record: &EnvironmentRecord,
    ) -> Result<RuntimeStatus> {
        self.http_request(record, "status", None, true).await
    }

    /// Probe observations use the last full stream snapshot, with authenticated
    /// HTTP status polling while that stream has no observation. Mutations remain
    /// on their configured transport and retain their existing fencing.
    pub async fn probe_status(&self, record: &EnvironmentRecord) -> Result<RuntimeStatus> {
        if let Some(stream) = &self.stream {
            if let Some(status) = stream.observed(&Self::identity(record))? {
                return Ok(status);
            }
        }
        self.http_request(record, "status", None, false).await
    }
    pub async fn status(&self, record: &EnvironmentRecord) -> Result<RuntimeStatus> {
        self.request(record, "status", None).await
    }
    pub async fn status_until(
        &self,
        record: &EnvironmentRecord,
        deadline: tokio::time::Instant,
    ) -> Result<RuntimeStatus> {
        self.request_until(record, "status", None, deadline).await
    }
    pub async fn finish_checkpoint(
        &self,
        record: &EnvironmentRecord,
        operation_id: &str,
        error: Option<String>,
    ) -> Result<RuntimeStatus> {
        let request = FinishWorkloadCheckpoint {
            identity: Self::identity(record),
            operation_id: operation_id.into(),
            error,
        };
        self.request(
            record,
            "checkpoint/finish",
            Some(serde_json::to_vec(&request).map_err(unavailable)?),
        )
        .await
    }
    /// Prepared acknowledges the runtime barrier only. The caller must then invoke
    /// the execution backend and persist checkpoint artifacts/metadata separately.
    pub async fn prepare(
        &self,
        record: &EnvironmentRecord,
        operation_id: &str,
        expected_revision: u64,
    ) -> Result<RuntimeStatus> {
        self.prepare_with_idle(record, operation_id, expected_revision, None)
            .await
    }
    pub async fn prepare_with_idle(
        &self,
        record: &EnvironmentRecord,
        operation_id: &str,
        expected_revision: u64,
        idle_revision: Option<u64>,
    ) -> Result<RuntimeStatus> {
        let request = PrepareCheckpoint {
            idle_revision,
            hooks: None,
            preparation_deadline_unix_millis: None,
            identity: Self::identity(record),
            operation_id: operation_id.into(),
            expected_revision,
        };
        self.prepare_request(record, request).await
    }
    pub async fn prepare_request(
        &self,
        record: &EnvironmentRecord,
        request: PrepareCheckpoint,
    ) -> Result<RuntimeStatus> {
        let deadline = match request.preparation_deadline_unix_millis {
            Some(deadline) => {
                let now = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as u64;
                tokio::time::Instant::now() + Duration::from_millis(deadline.saturating_sub(now))
            }
            _ => tokio::time::Instant::now() + self.timeout,
        };
        self.prepare_request_until(record, request, deadline).await
    }
    pub(crate) async fn prepare_request_until(
        &self,
        record: &EnvironmentRecord,
        request: PrepareCheckpoint,
        deadline: tokio::time::Instant,
    ) -> Result<RuntimeStatus> {
        let operation_id = request.operation_id.clone();
        if operation_id.trim().is_empty() || operation_id.len() > 128 {
            return Err(Error::Invalid("operation id required".into()));
        }
        if request.identity != Self::identity(record) {
            return Err(Error::Conflict);
        }
        if let Some(hooks) = &request.hooks {
            hooks.validate()?;
        }
        let encoded = serde_json::to_vec(&request).map_err(unavailable)?;
        if encoded.len() > adx_protocol::runtime_stream::MAX_CONTROL_MESSAGE_BYTES {
            return Err(Error::Invalid(
                "prepared checkpoint request exceeds the control message bound".into(),
            ));
        }
        let status = self
            .request_until(record, "checkpoint/prepare", Some(encoded), deadline)
            .await?;
        if status.phase != RuntimePhase::Prepared
            || status.checkpoint.as_ref().is_none_or(|c| {
                c.operation_id != operation_id || c.phase != CheckpointPhase::Prepared
            })
        {
            return Err(unavailable(
                "runtime did not acknowledge checkpoint preparation",
            ));
        }
        Ok(status)
    }
    /// Only after the execution backend confirms it did not begin checkpointing.
    pub async fn abort_unstarted(
        &self,
        record: &EnvironmentRecord,
        operation_id: &str,
        expected_revision: u64,
    ) -> Result<RuntimeStatus> {
        let request = AbortCheckpoint {
            identity: Self::identity(record),
            operation_id: operation_id.into(),
            expected_revision,
            abort_deadline_unix_millis: None,
        };
        let status = self
            .request(
                record,
                "checkpoint/abort-unstarted",
                Some(serde_json::to_vec(&request).map_err(unavailable)?),
            )
            .await?;
        if status.identity != Self::identity(record)
            || status.checkpoint.as_ref().is_none_or(|c| {
                c.operation_id != operation_id || c.phase != CheckpointPhase::Aborted
            })
        {
            return Err(unavailable("runtime did not acknowledge checkpoint abort"));
        }
        Ok(status)
    }
    pub async fn abort_unstarted_before(
        &self,
        record: &EnvironmentRecord,
        operation_id: &str,
        deadline: tokio::time::Instant,
    ) -> Result<()> {
        let expected = Self::identity(record);
        let mut conflicted = None;
        loop {
            if tokio::time::Instant::now() >= deadline {
                return Err(unavailable("runtime control deadline exceeded"));
            }
            let status = self.status_until(record, deadline).await?;
            if status.identity != expected {
                return Err(Error::Conflict);
            }
            let Some(checkpoint) = &status.checkpoint else {
                return Err(unavailable(
                    "runtime did not report checkpoint state for abort",
                ));
            };
            if checkpoint.operation_id != operation_id {
                return Err(Error::Conflict);
            }
            if checkpoint.phase == CheckpointPhase::Aborted {
                if status.phase == RuntimePhase::Running {
                    return Ok(());
                }
                return self.wait_running(record, operation_id, deadline).await;
            }
            if status.phase == RuntimePhase::Preparing
                || checkpoint.phase == CheckpointPhase::Preparing
            {
                let wait = Duration::from_millis(25)
                    .min(deadline.saturating_duration_since(tokio::time::Instant::now()));
                if wait.is_zero() {
                    return Err(unavailable("runtime control deadline exceeded"));
                }
                tokio::time::sleep(wait).await;
                continue;
            }
            let key = (status.revision, status.phase, checkpoint.phase);
            if conflicted == Some(key) {
                return Err(Error::Conflict);
            }
            let request = AbortCheckpoint {
                identity: expected.clone(),
                operation_id: operation_id.into(),
                expected_revision: status.revision,
                abort_deadline_unix_millis: abort_deadline_unix_millis(deadline),
            };
            match self
                .request_until(
                    record,
                    "checkpoint/abort-unstarted",
                    Some(serde_json::to_vec(&request).map_err(unavailable)?),
                    deadline,
                )
                .await
            {
                Ok(status) => {
                    if status.identity != expected
                        || status.checkpoint.as_ref().is_none_or(|checkpoint| {
                            checkpoint.operation_id != operation_id
                                || checkpoint.phase != CheckpointPhase::Aborted
                        })
                    {
                        return Err(unavailable("runtime did not acknowledge checkpoint abort"));
                    }
                    if status.phase == RuntimePhase::Running {
                        return Ok(());
                    }
                    return self.wait_running(record, operation_id, deadline).await;
                }
                Err(Error::Conflict) => {
                    conflicted = Some(key);
                }
                Err(error) => return Err(error),
            }
        }
    }
    /// Wait until the aborted execution is Running again. With a readiness
    /// probe Execd leaves Initializing until the probe passes; failures and
    /// execution changes never authorize reopening admission.
    pub async fn wait_running(
        &self,
        record: &EnvironmentRecord,
        operation_id: &str,
        deadline: tokio::time::Instant,
    ) -> Result<()> {
        let expected = Self::identity(record);
        let check = |status: &RuntimeStatus| -> Result<bool> {
            if status.identity != expected {
                return Err(Error::Conflict);
            }
            if let Some(failure) = &status.failure {
                return Err(Error::ProbeFailed(failure.clone()));
            }
            if status.phase == RuntimePhase::Failed {
                return Err(Error::Unavailable(
                    "runtime failed while initializing".into(),
                ));
            }
            let Some(checkpoint) = &status.checkpoint else {
                return Err(Error::Unavailable("checkpoint abort not confirmed".into()));
            };
            if checkpoint.operation_id != operation_id {
                return Err(Error::Conflict);
            }
            if checkpoint.phase == CheckpointPhase::Failed {
                return Err(Error::Unavailable("checkpoint abort failed".into()));
            }
            if checkpoint.phase != CheckpointPhase::Aborted {
                return Ok(false);
            }
            Ok(status.phase == RuntimePhase::Running)
        };
        if let Some(stream) = &self.stream {
            let mut changes = stream.subscribe(&expected)?;
            loop {
                if let Some(status) = changes.borrow_and_update().clone() {
                    if check(&status)? {
                        return Ok(());
                    }
                }
                match tokio::time::timeout_at(deadline, changes.changed()).await {
                    Ok(Ok(())) => {}
                    Ok(Err(_)) => {
                        return Err(Error::Conflict);
                    }
                    Err(_) => {
                        return Err(Error::Unavailable(
                            "runtime readiness deadline exceeded after abort".into(),
                        ));
                    }
                }
            }
        }
        loop {
            if tokio::time::Instant::now() >= deadline {
                return Err(Error::Unavailable(
                    "runtime readiness deadline exceeded after abort".into(),
                ));
            }
            match tokio::time::timeout_at(deadline, self.status(record)).await {
                Ok(Ok(status)) => {
                    if check(&status)? {
                        return Ok(());
                    }
                }
                Ok(Err(Error::ProbeFailed(failure))) => return Err(Error::ProbeFailed(failure)),
                Ok(Err(error)) if error == Error::Conflict => return Err(error),
                Ok(Err(_)) => {}
                Err(_) => {
                    return Err(Error::Unavailable(
                        "runtime readiness deadline exceeded after abort".into(),
                    ))
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    pub async fn begin_termination(
        &self,
        record: &EnvironmentRecord,
        operation_id: &str,
        expected_revision: u64,
    ) -> Result<RuntimeStatus> {
        let request = BeginTermination {
            identity: Self::identity(record),
            operation_id: operation_id.into(),
            expected_revision,
        };
        let status = self
            .request(
                record,
                "termination/begin",
                Some(serde_json::to_vec(&request).map_err(unavailable)?),
            )
            .await?;
        if status
            .termination
            .as_ref()
            .is_none_or(|termination| termination.operation_id != operation_id)
        {
            return Err(unavailable("runtime did not acknowledge termination"));
        }
        Ok(status)
    }
    /// Wait until all managed workload groups exit or the original grace
    /// deadline expires. Transport loss leaves the outcome unknown and waits
    /// until the same deadline; it never extends the grace period.
    pub async fn wait_termination(
        &self,
        record: &EnvironmentRecord,
        operation_id: &str,
        deadline: tokio::time::Instant,
    ) -> Result<()> {
        let expected = Self::identity(record);
        let check = |status: &RuntimeStatus| -> Result<bool> {
            if status.identity != expected {
                return Err(Error::Conflict);
            }
            match status.termination.as_ref() {
                Some(termination) if termination.operation_id == operation_id => {
                    match termination.phase {
                        TerminationPhase::Exited | TerminationPhase::NoProcesses => Ok(true),
                        TerminationPhase::Signaled => Ok(false),
                    }
                }
                Some(_) => Err(Error::Conflict),
                None => Ok(false),
            }
        };
        if let Some(stream) = &self.stream {
            let mut changes = stream.subscribe(&expected)?;
            loop {
                if let Some(status) = changes.borrow_and_update().clone() {
                    if check(&status)? {
                        return Ok(());
                    }
                }
                match tokio::time::timeout_at(deadline, changes.changed()).await {
                    Ok(Ok(())) => {}
                    Ok(Err(_)) => return Err(Error::Conflict),
                    Err(_) => {
                        return Err(Error::Unavailable(
                            "termination grace period elapsed".into(),
                        ))
                    }
                }
            }
        }
        loop {
            match tokio::time::timeout_at(deadline, self.status(record)).await {
                Ok(Ok(status)) => {
                    if check(&status)? {
                        return Ok(());
                    }
                }
                Ok(Err(Error::Conflict)) => return Err(Error::Conflict),
                Ok(Err(_)) => {}
                Err(_) => {
                    return Err(Error::Unavailable(
                        "termination grace period elapsed".into(),
                    ))
                }
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(Error::Unavailable(
                    "termination grace period elapsed".into(),
                ));
            }
            let sleep = Duration::from_millis(50)
                .min(deadline.saturating_duration_since(tokio::time::Instant::now()));
            if !sleep.is_zero() {
                tokio::time::sleep(sleep).await;
            }
        }
    }
}
fn unavailable(error: impl std::fmt::Display) -> Error {
    Error::Unavailable(format!("runtime HTTP control: {error}"))
}

fn control_operation(
    path: &str,
    body: Option<&[u8]>,
) -> Result<adx_protocol::runtime_stream::ControlOperation> {
    use adx_protocol::runtime_stream::ControlOperation;
    match path {
        "status" => Ok(ControlOperation::Status),
        "checkpoint/prepare" => Ok(ControlOperation::Prepare(
            serde_json::from_slice(control_body(body)?).map_err(unavailable)?,
        )),
        "checkpoint/abort-unstarted" => Ok(ControlOperation::Abort(
            serde_json::from_slice(control_body(body)?).map_err(unavailable)?,
        )),
        "checkpoint/finish" => Ok(ControlOperation::Finish(
            serde_json::from_slice(control_body(body)?).map_err(unavailable)?,
        )),
        "termination/begin" => Ok(ControlOperation::BeginTermination(
            serde_json::from_slice(control_body(body)?).map_err(unavailable)?,
        )),
        _ => Err(Error::Invalid("unknown runtime control operation".into())),
    }
}
fn control_body(body: Option<&[u8]>) -> Result<&[u8]> {
    body.ok_or_else(|| Error::Invalid("control body required".into()))
}

fn abort_deadline_unix_millis(deadline: tokio::time::Instant) -> Option<u64> {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).ok()?;
    let now_millis = u64::try_from(now.as_millis()).ok()?;
    let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
    let remaining_millis = u64::try_from(remaining.as_millis()).ok()?;
    now_millis.checked_add(remaining_millis)
}

#[cfg(test)]
mod tests {
    use super::*;
    use adx_core::{
        execution::ExecutionOptions,
        lifecycle::LifecyclePolicy,
        runtime::{CheckpointPhase, CheckpointStatus},
        scheduling::SchedulingPolicy,
        Assignment, EnvironmentSpec, EnvironmentState, Resources,
    };
    use std::{
        collections::BTreeMap,
        io::{Read, Write},
        net::{IpAddr, Ipv4Addr, TcpListener, TcpStream},
        thread,
        time::Instant,
    };

    fn record(port: u16) -> (EnvironmentRecord, RuntimeControlClient) {
        let record = EnvironmentRecord {
            observation: None,
            execution_artifacts: vec![],
            snapshot_source: None,
            failure: None,
            spec: EnvironmentSpec {
                envd: None,
                run_policy: None,
                compatibility: None,
                runtime_profile: None,
                access: None,
                snapshot_id: None,
                lifecycle: LifecyclePolicy::default(),
                env: BTreeMap::new(),
                id: "environment-a".into(),
                tenant_id: "tenant-a".into(),
                image: "image-a".into(),
                runtime_class: "firecracker".into(),
                resources: Resources {
                    cpu_millis: 1,
                    memory_bytes: 1,
                    disk_bytes: 1,
                },
                priority: 0,
                scheduling: SchedulingPolicy::default(),
                execution: ExecutionOptions::default(),
            },
            assignment: Assignment {
                environment_id: "environment-a".into(),
                node_id: "node-a".into(),
                shard_id: 0,
                generation: 7,
                devices: vec![],
            },
            state: EnvironmentState::Running,
            revision: 2,
            runtime: adx_core::Runtime {
                control_auth: Default::default(),
                control_token_hash: Some([1; 32]),
                id: "runtime-a".into(),
                ip: Some(IpAddr::V4(Ipv4Addr::LOCALHOST)),
            },
            resources_held: true,
            checkpoint: None,
            last_operation: None,
            restart_attempts: 0,
            restart_pending: false,
        };
        (
            record,
            RuntimeControlClient::new(port, Duration::from_secs(5)).unwrap(),
        )
    }

    fn read_request(stream: &mut TcpStream) -> Vec<u8> {
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut request = Vec::new();
        let mut chunk = [0; 4096];
        loop {
            let count = stream.read(&mut chunk).unwrap();
            assert!(count > 0, "client closed before sending a complete request");
            request.extend_from_slice(&chunk[..count]);
            let Some(header_end) = request.windows(4).position(|value| value == b"\r\n\r\n") else {
                continue;
            };
            let header_end = header_end + 4;
            let headers = String::from_utf8_lossy(&request[..header_end]);
            let content_length = headers
                .lines()
                .find_map(|line| {
                    line.to_ascii_lowercase()
                        .strip_prefix("content-length:")
                        .and_then(|value| value.trim().parse::<usize>().ok())
                })
                .unwrap_or(0);
            if request.len() >= header_end + content_length {
                return request;
            }
        }
    }

    fn request_body(request: &[u8]) -> &[u8] {
        let start = request
            .windows(4)
            .position(|value| value == b"\r\n\r\n")
            .unwrap()
            + 4;
        &request[start..]
    }

    #[tokio::test]
    async fn prepare_retries_the_same_fenced_request_after_a_lost_response() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        let (record, client) = record(port);
        let expected = RuntimeStatus {
            failure: None,
            requested_checkpoint: None,
            supports_source_ip_control: false,
            requested_checkpoint_deadline_unix_millis: None,
            identity: RuntimeControlClient::identity(&record),
            revision: 2,
            phase: RuntimePhase::Prepared,
            checkpoint: Some(CheckpointStatus {
                operation_id: "pause-a".into(),
                phase: CheckpointPhase::Prepared,
                error: None,
            }),
            active_requests: 0,
            active_commands: 0,
            activity_revision: 1,
            required_services: Default::default(),
            termination: None,
        };
        let encoded = serde_json::to_vec(&expected).unwrap();
        let server = thread::spawn(move || {
            let (mut first_stream, _) = listener.accept().unwrap();
            let first = read_request(&mut first_stream);
            // Drop the connection after receiving the complete request. The
            // runtime operation may already have committed at this point.
            drop(first_stream);
            let (mut retry, _) = listener.accept().unwrap();
            let retry_request = read_request(&mut retry);
            assert_eq!(request_body(&first), request_body(&retry_request));
            write!(
                retry,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                encoded.len()
            )
            .unwrap();
            retry.write_all(&encoded).unwrap();
        });
        let result = client.prepare(&record, "pause-a", 1).await.unwrap();
        assert_eq!(result, expected);
        server.join().unwrap();
    }

    #[tokio::test]
    async fn status_leaves_transport_retry_to_the_readiness_loop() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        let (record, client) = record(port);
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let _ = read_request(&mut stream);
            drop(stream);
            listener.set_nonblocking(true).unwrap();
            let deadline = Instant::now() + Duration::from_millis(100);
            while Instant::now() < deadline {
                match listener.accept() {
                    Ok(_) => panic!("status retried a failed transport request"),
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(5));
                    }
                    Err(error) => panic!("status retry observation failed: {error}"),
                }
            }
        });
        assert!(client.status(&record).await.is_err());
        server.join().unwrap();
    }

    #[test]
    fn retire_is_fenced_by_environment_runtime_and_generation() {
        let (old, client) = record(50090);
        let old_key = client.key(&old).unwrap();
        drop(client.connection(&old_key));

        let mut replacement = old.clone();
        replacement.assignment.generation += 1;
        replacement.runtime.id = "runtime-b".into();
        let replacement_key = client.key(&replacement).unwrap();
        drop(client.connection(&replacement_key));
        assert_eq!(client.clients.lock().unwrap().len(), 2);

        let cleanup = client.clone();
        cleanup.retire(&old);
        let clients = client.clients.lock().unwrap();
        assert_eq!(clients.len(), 1);
        assert!(clients.contains_key(&replacement_key));
    }

    #[tokio::test]
    async fn retire_closes_the_runtime_idle_connection() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        let (record, client) = record(port);
        let expected = RuntimeStatus {
            failure: None,
            requested_checkpoint: None,
            supports_source_ip_control: false,
            requested_checkpoint_deadline_unix_millis: None,
            identity: RuntimeControlClient::identity(&record),
            revision: 2,
            phase: RuntimePhase::Running,
            checkpoint: None,
            active_requests: 0,
            active_commands: 0,
            activity_revision: 1,
            required_services: Default::default(),
            termination: None,
        };
        let encoded = serde_json::to_vec(&expected).unwrap();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let _ = read_request(&mut stream);
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
                encoded.len()
            )
            .unwrap();
            stream.write_all(&encoded).unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(1)))
                .unwrap();
            let mut byte = [0; 1];
            assert_eq!(stream.read(&mut byte).unwrap(), 0);
        });

        assert_eq!(client.status(&record).await.unwrap(), expected);
        client.retire(&record);
        // Let Tokio observe the aborted HTTP driver before blocking on the
        // synchronous server thread.
        tokio::task::yield_now().await;
        server.join().unwrap();
    }

    #[tokio::test]
    async fn repeated_runtime_retire_does_not_grow_the_pool() {
        const CYCLES: u64 = 32;
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        let (base, client) = record(port);
        let records = (1..=CYCLES)
            .map(|generation| {
                let mut record = base.clone();
                record.spec.id = format!("environment-{generation}");
                record.assignment.environment_id = record.spec.id.clone();
                record.assignment.generation = generation;
                record.runtime.id = format!("runtime-{generation}");
                record
            })
            .collect::<Vec<_>>();
        let responses = records
            .iter()
            .map(|record| {
                serde_json::to_vec(&RuntimeStatus {
                    failure: None,
                    requested_checkpoint: None,
                    supports_source_ip_control: false,
                    requested_checkpoint_deadline_unix_millis: None,
                    identity: RuntimeControlClient::identity(record),
                    revision: 2,
                    phase: RuntimePhase::Running,
                    checkpoint: None,
                    active_requests: 0,
                    active_commands: 0,
                    activity_revision: 1,
                    required_services: Default::default(),
                    termination: None,
                })
                .unwrap()
            })
            .collect::<Vec<_>>();
        let server = thread::spawn(move || {
            for encoded in responses {
                let (mut stream, _) = listener.accept().unwrap();
                let _ = read_request(&mut stream);
                write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
                    encoded.len()
                )
                .unwrap();
                stream.write_all(&encoded).unwrap();
                stream
                    .set_read_timeout(Some(Duration::from_secs(1)))
                    .unwrap();
                let mut byte = [0; 1];
                assert_eq!(stream.read(&mut byte).unwrap(), 0);
            }
        });

        for record in records {
            client.status(&record).await.unwrap();
            client.retire(&record);
            tokio::task::yield_now().await;
        }
        server.join().unwrap();
        assert!(client.clients.lock().unwrap().is_empty());
    }
}
