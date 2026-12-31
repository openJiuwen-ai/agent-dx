//! Expected executions and their Execd-initiated control streams. Disconnects
//! invalidate observations, not executions; Adxlet's state machine owns cleanup.
use adx_core::{
    runtime::{RuntimeIdentity, RuntimePhase, RuntimeStatus},
    Error, Result,
};
use adx_protocol::{
    runtime as pb,
    runtime_stream::{verify_token, ControlOperation, MAX_CONTROL_MESSAGE_BYTES},
};
use std::{
    collections::HashMap,
    net::{IpAddr, Ipv4Addr},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use tokio::sync::{mpsc, oneshot, watch};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};

type Key = (String, String, u64);
fn key(identity: &RuntimeIdentity) -> Key {
    (
        identity.environment_id.clone(),
        identity.runtime_id.clone(),
        identity.ownership_generation,
    )
}
type Reply = oneshot::Sender<Result<RuntimeStatus>>;
struct Session {
    id: u64,
    transport: Option<transport::Connection>,
    commands: mpsc::Sender<std::result::Result<pb::RuntimeCommand, Status>>,
    pending: HashMap<u64, Reply>,
}
struct Pending {
    slot: Arc<Slot>,
    request_id: u64,
}
impl Drop for Pending {
    fn drop(&mut self) {
        if let Ok(mut session) = self.slot.session.lock() {
            if let Some(current) = session.as_mut() {
                current.pending.remove(&self.request_id);
            }
        }
    }
}
enum Auth {
    Token([u8; 32]),
    SourceIp(watch::Sender<Option<Ipv4Addr>>),
}
struct Slot {
    auth: Auth,
    session: Mutex<Option<Session>>,
    status: watch::Sender<Option<RuntimeStatus>>,
    observed_session: AtomicU64,
    retired: AtomicBool,
}
struct Inner {
    slots: Mutex<HashMap<Key, Arc<Slot>>>,
    timeout: Duration,
    sequence: AtomicU64,
    events: mpsc::Sender<RuntimeIdentity>,
    receiver: Mutex<Option<mpsc::Receiver<RuntimeIdentity>>>,
}
#[derive(Clone)]
pub struct RuntimeControlHub(Arc<Inner>);
impl RuntimeControlHub {
    pub fn new(timeout: Duration) -> Result<Self> {
        if timeout.is_zero() {
            return Err(Error::Invalid(
                "positive runtime control timeout required".into(),
            ));
        }
        let (events, receiver) = mpsc::channel(1024);
        Ok(Self(Arc::new(Inner {
            slots: Mutex::default(),
            timeout,
            sequence: AtomicU64::new(1),
            events,
            receiver: Mutex::new(Some(receiver)),
        })))
    }
    /// Arm before invoking Start: a fast Execd may register before Start returns.
    /// Reconciliation arms only records whose authoritative ownership is valid.
    pub fn expect(&self, identity: &RuntimeIdentity, control_token_hash: [u8; 32]) -> Result<()> {
        self.arm(identity, Auth::Token(control_token_hash))
    }
    /// Arm before Start, or restore a running slot with its authoritative address.
    pub(crate) fn expect_source_ip(
        &self,
        identity: &RuntimeIdentity,
        ip: Option<Ipv4Addr>,
    ) -> Result<()> {
        self.arm(identity, Auth::SourceIp(watch::channel(ip).0))
    }
    fn arm(&self, identity: &RuntimeIdentity, auth: Auth) -> Result<()> {
        identity.validate()?;
        let mut slots = self.0.slots.lock().map_err(poisoned)?;
        let entry = match slots.entry(key(identity)) {
            std::collections::hash_map::Entry::Occupied(entry) => {
                return match (&entry.get().auth, auth) {
                    (Auth::Token(old), Auth::Token(new)) if *old == new => Ok(()),
                    (Auth::SourceIp(old), Auth::SourceIp(new))
                        if *old.borrow() == *new.borrow() =>
                    {
                        Ok(())
                    }
                    _ => Err(Error::Conflict),
                }
            }
            std::collections::hash_map::Entry::Vacant(entry) => entry,
        };
        entry.insert(Arc::new(Slot {
            auth,
            session: Mutex::default(),
            status: watch::channel(None).0,
            observed_session: AtomicU64::new(0),
            retired: AtomicBool::new(false),
        }));
        Ok(())
    }
    /// Only the Start/Restore result may complete a waiting execution.
    pub(crate) fn set_source_ip(&self, identity: &RuntimeIdentity, ip: Ipv4Addr) -> Result<()> {
        let slot = self.slot(identity)?;
        let Auth::SourceIp(expected) = &slot.auth else {
            return Err(Error::Conflict);
        };
        expected.send_if_modified(|value| {
            if slot.retired.load(Ordering::Acquire) || value.is_some() {
                return false;
            }
            *value = Some(ip);
            true
        });
        if *expected.borrow() != Some(ip) {
            return Err(Error::Conflict);
        }
        Ok(())
    }
    pub fn take_events(&self) -> Result<mpsc::Receiver<RuntimeIdentity>> {
        self.0
            .receiver
            .lock()
            .map_err(poisoned)?
            .take()
            .ok_or(Error::Conflict)
    }
    pub fn len(&self) -> usize {
        self.0.slots.lock().map(|s| s.len()).unwrap_or(0)
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    fn slot(&self, identity: &RuntimeIdentity) -> Result<Arc<Slot>> {
        self.0
            .slots
            .lock()
            .map_err(poisoned)?
            .get(&key(identity))
            .cloned()
            .ok_or(Error::Conflict)
    }
    pub fn subscribe(
        &self,
        identity: &RuntimeIdentity,
    ) -> Result<watch::Receiver<Option<RuntimeStatus>>> {
        Ok(self.slot(identity)?.status.subscribe())
    }
    pub fn observed(&self, identity: &RuntimeIdentity) -> Result<Option<RuntimeStatus>> {
        Ok(self.slot(identity)?.status.borrow().clone())
    }
    pub(crate) fn disconnected_session(&self, identity: &RuntimeIdentity) -> Option<u64> {
        self.session_with_status(identity, false)
    }
    pub(crate) fn connected_session(&self, identity: &RuntimeIdentity) -> Option<u64> {
        self.session_with_status(identity, true)
    }
    fn session_with_status(&self, identity: &RuntimeIdentity, connected: bool) -> Option<u64> {
        let slot = self.slot(identity).ok()?;
        let status = slot.status.borrow();
        let session = slot.observed_session.load(Ordering::Relaxed);
        (status.is_some() == connected && session != 0).then_some(session)
    }
    pub async fn wait_connected(&self, identity: &RuntimeIdentity) -> Result<()> {
        self.wait_connected_until(identity, tokio::time::Instant::now() + self.0.timeout)
            .await
    }
    pub async fn wait_connected_until(
        &self,
        identity: &RuntimeIdentity,
        deadline: tokio::time::Instant,
    ) -> Result<()> {
        let slot = self.slot(identity)?;
        let mut changes = slot.status.subscribe();
        tokio::time::timeout_at(deadline, async {
            loop {
                if slot.retired.load(Ordering::Acquire) {
                    return Err(Error::Conflict);
                }
                if changes.borrow_and_update().is_some() {
                    return Ok(());
                }
                changes
                    .changed()
                    .await
                    .map_err(|_| unavailable("control stream closed"))?;
            }
        })
        .await
        .map_err(|_| unavailable("runtime control reconnect timed out"))?
    }
    pub async fn wait_ready(&self, identity: &RuntimeIdentity) -> Result<()> {
        let slot = self.slot(identity)?;
        let mut changes = slot.status.subscribe();
        loop {
            if slot.retired.load(Ordering::Acquire) {
                return Err(Error::Conflict);
            }
            if let Some(status) = changes.borrow_and_update().as_ref() {
                if let Some(failure) = &status.failure {
                    return Err(Error::ProbeFailed(failure.clone()));
                }
                if status.phase == RuntimePhase::Failed {
                    return Err(unavailable("runtime initialization failed"));
                }
                if status.phase == RuntimePhase::Running {
                    return Ok(());
                }
            }
            changes
                .changed()
                .await
                .map_err(|_| unavailable("control stream closed"))?;
        }
    }
    pub fn disconnect(&self, identity: &RuntimeIdentity) -> Result<()> {
        let slot = self.slot(identity)?;
        let mut session = slot.session.lock().map_err(poisoned)?;
        if let Some(old) = session.take() {
            close(old);
        }
        slot.status.send_replace(None);
        Ok(())
    }
    pub fn retire(&self, identity: &RuntimeIdentity) {
        let slot = self
            .0
            .slots
            .lock()
            .ok()
            .and_then(|mut s| s.remove(&key(identity)));
        if let Some(slot) = slot {
            slot.retired.store(true, Ordering::Release);
            if let Auth::SourceIp(ip) = &slot.auth {
                ip.send_replace(None);
            }
            if let Ok(mut session) = slot.session.lock() {
                if let Some(old) = session.take() {
                    close(old);
                }
            }
            slot.status.send_replace(None);
        }
    }
    pub async fn wait_resumed(&self, identity: &RuntimeIdentity, operation_id: &str) -> Result<()> {
        let slot = self.slot(identity)?;
        let mut changes = slot.status.subscribe();
        // The checkpoint caller supplies the operation deadline (up to 600s
        // by default); a per-RPC timeout must not shorten handoff waiting.
        async {
            loop {
                if slot.retired.load(Ordering::Acquire) {
                    return Err(Error::Conflict);
                }
                if let Some(status) = changes.borrow_and_update().as_ref() {
                    if let Some(failure) = &status.failure {
                        return Err(Error::ProbeFailed(failure.clone()));
                    }
                    if status.phase == RuntimePhase::Failed {
                        return Err(unavailable("checkpoint handoff failed"));
                    }
                    if let Some(cp) = &status.checkpoint {
                        if cp.operation_id != operation_id {
                            return Err(Error::Conflict);
                        }
                        if cp.phase == adx_core::runtime::CheckpointPhase::Failed {
                            return Err(unavailable("checkpoint handoff failed"));
                        }
                        if status.phase == RuntimePhase::Running
                            && cp.phase == adx_core::runtime::CheckpointPhase::Resumed
                        {
                            return Ok(());
                        }
                    }
                }
                changes
                    .changed()
                    .await
                    .map_err(|_| unavailable("runtime control closed"))?;
            }
        }
        .await
    }
    pub async fn request(
        &self,
        identity: &RuntimeIdentity,
        operation: ControlOperation,
    ) -> Result<RuntimeStatus> {
        self.request_until(
            identity,
            operation,
            tokio::time::Instant::now() + self.0.timeout,
        )
        .await
    }
    pub async fn request_until(
        &self,
        identity: &RuntimeIdentity,
        operation: ControlOperation,
        deadline: tokio::time::Instant,
    ) -> Result<RuntimeStatus> {
        let slot = self.slot(identity)?;
        let request_id = self
            .0
            .sequence
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_add(1))
            .map_err(|_| Error::Conflict)?;
        let operation_json =
            serde_json::to_vec(&operation).map_err(|e| Error::Invalid(e.to_string()))?;
        let (reply, result) = oneshot::channel();
        {
            let mut current = slot.session.lock().map_err(poisoned)?;
            let session = current
                .as_mut()
                .ok_or_else(|| unavailable("runtime control disconnected"))?;
            if slot.retired.load(Ordering::Acquire) || session.pending.len() >= 16 {
                return Err(unavailable("runtime control unavailable or saturated"));
            }
            session
                .commands
                .try_send(Ok(pb::RuntimeCommand {
                    request_id,
                    operation_json,
                }))
                .map_err(|_| unavailable("runtime control queue full or disconnected"))?;
            session.pending.insert(request_id, reply);
        }
        let _pending = Pending {
            slot: slot.clone(),
            request_id,
        };
        let result = tokio::time::timeout_at(deadline, result).await;
        if let Ok(mut current) = slot.session.lock() {
            if let Some(session) = current.as_mut() {
                session.pending.remove(&request_id);
            }
        }
        result
            .map_err(|_| unavailable("runtime control response timed out; outcome may be unknown"))?
            .map_err(|_| unavailable("runtime control disconnected"))?
    }
    fn observe(
        &self,
        slot: &Slot,
        session_id: u64,
        status: RuntimeStatus,
        identity: &RuntimeIdentity,
    ) -> Result<()> {
        if status.identity != *identity || status.revision == 0 {
            return Err(Error::Conflict);
        }
        let session = slot.session.lock().map_err(poisoned)?;
        if slot.retired.load(Ordering::Acquire)
            || session.as_ref().is_none_or(|s| s.id != session_id)
        {
            return Err(Error::Conflict);
        }
        let previous = slot.status.borrow().clone();
        if previous
            .as_ref()
            .is_some_and(|s| s.revision > status.revision)
        {
            return Err(Error::Conflict);
        }
        let pending = status.requested_checkpoint.is_some()
            || status.failure.is_some()
            || status
                .required_services
                .values()
                .any(|service| service.phase == adx_core::runtime::RequiredServicePhase::Failed);
        slot.status.send_modify(|published| {
            slot.observed_session.store(session_id, Ordering::Relaxed);
            *published = Some(status);
        });
        drop(session);
        if pending {
            // A bounded wakeup hint. Status remains in the slot if full; the
            // existing monitor recovers missed hints without losing requests.
            let _ = self.0.events.try_send(identity.clone());
        }
        Ok(())
    }
    async fn consume(
        &self,
        mut incoming: tonic::Streaming<pb::RuntimeEvent>,
        identity: RuntimeIdentity,
        slot: Arc<Slot>,
        session_id: u64,
    ) {
        let mut updates = slot.status.subscribe();
        loop {
            let next = tokio::select! {
                next = incoming.message() => next,
                changed = updates.changed() => {
                    if changed.is_err() || slot.retired.load(Ordering::Acquire)
                        || slot.session.lock().map(|s| s.as_ref().is_none_or(|s| s.id != session_id)).unwrap_or(true) { break; }
                    continue;
                }
            };
            let Ok(Some(event)) = next else {
                break;
            };
            let result = match event.event {
                Some(pb::runtime_event::Event::StatusJson(bytes)) => decode_status(&bytes)
                    .and_then(|s| self.observe(&slot, session_id, s, &identity)),
                Some(pb::runtime_event::Event::Reply(reply)) => {
                    let result = if reply.error_code.is_empty() {
                        decode_status(&reply.status_json)
                    } else {
                        Err(match reply.error_code.as_str() {
                            "INVALID" => Error::Invalid(reply.error_message),
                            "CONFLICT" => Error::Conflict,
                            _ => unavailable(reply.error_message),
                        })
                    };
                    let observed = match &result {
                        Ok(status) => self.observe(&slot, session_id, status.clone(), &identity),
                        Err(_) => Ok(()),
                    };
                    if observed.is_err() {
                        break;
                    }
                    let sender = slot.session.lock().ok().and_then(|mut current| {
                        current
                            .as_mut()
                            .filter(|s| s.id == session_id)
                            .and_then(|s| s.pending.remove(&reply.request_id))
                    });
                    if let Some(sender) = sender {
                        let _ = sender.send(result);
                    }
                    Ok(())
                }
                _ => Err(Error::Conflict),
            };
            if result.is_err() {
                break;
            }
        }
        // A superseded stream cannot clear its replacement or fail its requests.
        if let Ok(mut session) = slot.session.lock() {
            if session.as_ref().is_some_and(|s| s.id == session_id) {
                if let Some(old) = session.take() {
                    close(old);
                }
                slot.status.send_replace(None);
            }
        }
    }
}
fn unavailable(message: impl Into<String>) -> Error {
    Error::Unavailable(message.into())
}
fn poisoned<T>(_: std::sync::PoisonError<T>) -> Error {
    unavailable("runtime control lock poisoned")
}
fn close(session: Session) {
    if let Some(transport) = session.transport {
        transport.close();
    }
    for (_, reply) in session.pending {
        let _ = reply.send(Err(unavailable(
            "runtime control connection replaced or disconnected",
        )));
    }
}
fn decode_status(bytes: &[u8]) -> Result<RuntimeStatus> {
    if bytes.len() > MAX_CONTROL_MESSAGE_BYTES {
        return Err(Error::Invalid("runtime status too large".into()));
    }
    serde_json::from_slice(bytes).map_err(|e| Error::Invalid(e.to_string()))
}
#[tonic::async_trait]
impl pb::runtime_control_service_server::RuntimeControlService for RuntimeControlHub {
    type OpenControlStream = ReceiverStream<std::result::Result<pb::RuntimeCommand, Status>>;
    async fn open_control(
        &self,
        request: Request<tonic::Streaming<pb::RuntimeEvent>>,
    ) -> std::result::Result<Response<Self::OpenControlStream>, Status> {
        let transport = request
            .extensions()
            .get::<transport::Connection>()
            .cloned()
            .ok_or_else(|| Status::internal("runtime control requires its managed listener"))?;
        let mut incoming = request.into_inner();
        let first = tokio::time::timeout(self.0.timeout, incoming.message())
            .await
            .map_err(|_| Status::deadline_exceeded("runtime hello timed out"))??;
        let Some(pb::RuntimeEvent {
            event: Some(pb::runtime_event::Event::Hello(hello)),
        }) = first
        else {
            return Err(Status::invalid_argument("runtime hello required"));
        };
        let status = decode_status(&hello.status_json)
            .map_err(|_| Status::invalid_argument("invalid runtime status"))?;
        if status.revision == 0 {
            return Err(Status::invalid_argument(
                "positive runtime revision required",
            ));
        }
        let identity = status.identity.clone();
        // Do not disclose which executions are registered to unauthenticated peers.
        let invalid = || Status::unauthenticated("invalid execution credential");
        let slot = self.slot(&identity).map_err(|_| invalid())?;
        let waiting = match &slot.auth {
            Auth::Token(hash) => {
                verify_token(hash, &hello.token).map_err(|_| invalid())?;
                None
            }
            Auth::SourceIp(ip) => {
                let mut changes = ip.subscribe();
                let expected = *changes.borrow_and_update();
                match expected {
                    Some(addr) if transport.peer() == IpAddr::V4(addr) => None,
                    Some(_) => return Err(invalid()),
                    None => Some(changes),
                }
            }
        };
        let session_id = self
            .0
            .sequence
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_add(1))
            .map_err(|_| Status::resource_exhausted("runtime stream sequence exhausted"))?;
        let (commands, receiver) = mpsc::channel(16);
        transport.claim(&identity).map_err(|error| match error {
            Error::Conflict => {
                Status::failed_precondition("runtime connection belongs to another execution")
            }
            error => Status::unavailable(error.to_string()),
        })?;
        let session = Session {
            id: session_id,
            transport: Some(transport.clone()),
            commands,
            pending: HashMap::new(),
        };
        let hub = self.clone();
        if let Some(changes) = waiting {
            // Return headers immediately. Only this stream owns its unpublished snapshot.
            tokio::spawn(async move {
                if let Some(latest) =
                    wait_for_ip(&slot, changes, &mut incoming, &session, status).await
                {
                    if hub.activate(&slot, session, latest).is_ok() {
                        hub.consume(incoming, identity, slot, session_id).await;
                        return;
                    }
                }
                slot.close_unowned(&transport);
            });
        } else {
            if self.activate(&slot, session, status).is_err() {
                slot.close_unowned(&transport);
                return Err(Status::failed_precondition(
                    "invalid or retired runtime hello",
                ));
            }
            tokio::spawn(async move {
                hub.consume(incoming, identity, slot, session_id).await;
            });
        }
        Ok(Response::new(ReceiverStream::new(receiver)))
    }
}

// A claimed connection no longer has a registration deadline. Retire it on
// cancellation or invalid input unless a newer stream owns the same socket.
impl Slot {
    fn close_unowned(&self, transport: &transport::Connection) {
        if let Ok(current) = self.session.lock() {
            if current
                .as_ref()
                .and_then(|session| session.transport.as_ref())
                .is_some_and(|owner| owner.same(transport))
            {
                return;
            }
            transport.close();
        }
    }
}

async fn wait_for_ip(
    slot: &Slot,
    mut changes: watch::Receiver<Option<Ipv4Addr>>,
    incoming: &mut tonic::Streaming<pb::RuntimeEvent>,
    session: &Session,
    mut latest: RuntimeStatus,
) -> Option<RuntimeStatus> {
    let peer = session.transport.as_ref()?.peer();
    while !slot.retired.load(Ordering::Acquire) {
        let event = tokio::select! {
            biased;
            _ = session.commands.closed() => return None,
            changed = changes.changed() => {
                changed.ok()?;
                return (changes.borrow().map(IpAddr::V4) == Some(peer)).then_some(latest);
            }
            next = incoming.message() => next.ok()??,
        };
        let pb::runtime_event::Event::StatusJson(bytes) = event.event? else {
            return None;
        };
        let update = decode_status(&bytes).ok()?;
        if update.identity != latest.identity || update.revision < latest.revision {
            return None;
        }
        latest = update;
    }
    None
}

impl RuntimeControlHub {
    fn activate(&self, slot: &Slot, session: Session, status: RuntimeStatus) -> Result<()> {
        let session_id = session.id;
        let identity = status.identity.clone();
        {
            let mut current = slot.session.lock().map_err(poisoned)?;
            if slot.retired.load(Ordering::Acquire)
                || slot.observed_session.load(Ordering::Relaxed) > session_id
                || current
                    .as_ref()
                    .is_some_and(|active| active.id > session_id)
            {
                return Err(Error::Conflict);
            }
            if let Some(mut old) = current.take() {
                if old
                    .transport
                    .as_ref()
                    .zip(session.transport.as_ref())
                    .is_some_and(|(previous, transport)| previous.same(transport))
                {
                    old.transport = None;
                }
                close(old);
            }
            *current = Some(session);
            slot.status.send_replace(None);
        }
        self.observe(slot, session_id, status, &identity)
    }
}

mod config;
mod transport;
pub use config::StreamConfig;

#[cfg(test)]
mod tests {
    use super::*;
    fn identity() -> RuntimeIdentity {
        RuntimeIdentity {
            environment_id: "i".into(),
            runtime_id: "i-1".into(),
            ownership_generation: 1,
        }
    }
    fn status() -> RuntimeStatus {
        RuntimeStatus {
            failure: None,
            identity: identity(),
            revision: 1,
            phase: RuntimePhase::Running,
            checkpoint: None,
            requested_checkpoint: None,
            supports_source_ip_control: false,
            requested_checkpoint_deadline_unix_millis: None,
            active_requests: 0,
            active_commands: 0,
            activity_revision: 1,
            required_services: Default::default(),
            termination: None,
        }
    }
    #[tokio::test]
    async fn failed_required_service_emits_a_generic_runtime_event() {
        let hub = RuntimeControlHub::new(Duration::from_secs(1)).unwrap();
        let mut events = hub.take_events().unwrap();
        hub.expect(&identity(), [1; 32]).unwrap();
        let slot = hub.slot(&identity()).unwrap();
        let (commands, _receiver) = mpsc::channel(16);
        *slot.session.lock().unwrap() = Some(Session {
            id: 1,
            transport: None,
            commands,
            pending: HashMap::new(),
        });
        let mut observation = status();
        observation.required_services.insert(
            "helper".into(),
            adx_core::runtime::RequiredServiceStatus {
                phase: adx_core::runtime::RequiredServicePhase::Starting,
                version: None,
                error: None,
            },
        );
        hub.observe(&slot, 1, observation.clone(), &identity())
            .unwrap();
        assert!(events.try_recv().is_err());
        observation
            .required_services
            .get_mut("helper")
            .unwrap()
            .phase = adx_core::runtime::RequiredServicePhase::Failed;
        observation.revision += 1;
        hub.observe(&slot, 1, observation, &identity()).unwrap();
        assert_eq!(events.try_recv().unwrap(), identity());
    }

    #[tokio::test]
    async fn cancelled_request_releases_its_pending_reply_slot() {
        let hub = RuntimeControlHub::new(Duration::from_secs(60)).unwrap();
        hub.expect(&identity(), [1; 32]).unwrap();
        let slot = hub.slot(&identity()).unwrap();
        let (commands, mut receiver) = mpsc::channel(16);
        *slot.session.lock().unwrap() = Some(Session {
            id: 1,
            transport: None,
            commands,
            pending: HashMap::new(),
        });
        let client = hub.clone();
        let request =
            tokio::spawn(
                async move { client.request(&identity(), ControlOperation::Status).await },
            );
        receiver.recv().await.unwrap().unwrap();
        assert_eq!(
            slot.session.lock().unwrap().as_ref().unwrap().pending.len(),
            1
        );
        request.abort();
        let _ = request.await;
        assert!(slot
            .session
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .pending
            .is_empty());
    }
    #[tokio::test]
    async fn readiness_wait_stops_when_control_slot_is_retired() {
        let hub = RuntimeControlHub::new(Duration::from_secs(1)).unwrap();
        hub.expect(&identity(), [1; 32]).unwrap();
        let slot = hub.slot(&identity()).unwrap();
        let (commands, _receiver) = mpsc::channel(16);
        *slot.session.lock().unwrap() = Some(Session {
            id: 1,
            transport: None,
            commands,
            pending: HashMap::new(),
        });
        let mut aborted = status();
        aborted.revision = 2;
        aborted.phase = RuntimePhase::Initializing;
        aborted.checkpoint = Some(adx_core::runtime::CheckpointStatus {
            operation_id: "pause-a".into(),
            phase: adx_core::runtime::CheckpointPhase::Aborted,
            error: None,
        });
        hub.observe(&slot, 1, aborted, &identity()).unwrap();
        drop(slot);
        let record: adx_core::EnvironmentRecord = serde_json::from_value(serde_json::json!({
            "spec": {
                "id": "i", "tenant_id": "tenant", "image": "image",
                "runtime_class": "runsc", "priority": 0,
                "resources": {"cpu_millis": 1, "memory_bytes": 1, "disk_bytes": 1}
            },
            "assignment": {
                "environment_id": "i", "node_id": "node",
                "shard_id": 0, "generation": 1, "devices": []
            },
            "state": "Running", "revision": 1,
            "runtime": {"id": "i-1", "ip": "127.0.0.1"},
            "resources_held": true
        }))
        .unwrap();
        let client =
            crate::runtime_control::RuntimeControlClient::new(50090, Duration::from_secs(60))
                .unwrap()
                .with_stream(hub.clone());
        let wait = tokio::spawn(async move {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
            client.wait_running(&record, "pause-a", deadline).await
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        hub.retire(&identity());
        let result = tokio::time::timeout(Duration::from_secs(1), wait)
            .await
            .expect("wait_running must stop when the control slot retires")
            .unwrap();
        assert_eq!(result, Err(Error::Conflict));
    }
    #[tokio::test]
    async fn superseded_stream_cannot_publish_or_clear_replacement_status() {
        let hub = RuntimeControlHub::new(Duration::from_secs(1)).unwrap();
        hub.expect(&identity(), [1; 32]).unwrap();
        let slot = hub.slot(&identity()).unwrap();
        let (commands, _receiver) = mpsc::channel(16);
        *slot.session.lock().unwrap() = Some(Session {
            id: 2,
            transport: None,
            commands,
            pending: HashMap::new(),
        });
        hub.observe(&slot, 2, status(), &identity()).unwrap();
        assert!(hub.observe(&slot, 1, status(), &identity()).is_err());
        assert!(hub.observed(&identity()).unwrap().is_some());
        hub.retire(&identity());
        assert!(hub.observe(&slot, 2, status(), &identity()).is_err());
        assert!(hub.is_empty());
    }
    #[test]
    fn runtime_control_mode_is_explicit_and_defaults_to_token() {
        use adx_core::ControlAuthMode::{SourceIp, Token};
        for (extra, expected) in [
            ("", Some(Token)),
            (r#","auth_mode":"token""#, Some(Token)),
            (r#","auth_mode":"source_ip""#, Some(SourceIp)),
            (r#","auth_mod":"source_ip""#, Some(Token)),
            (r#","auth_mode":"auto""#, None),
            (r#","auth_mode":true"#, None),
        ] {
            let config = format!(
                r#"{{"listen":"0.0.0.0:19003","advertised_address":"http://10.0.0.1:19003"{extra}}}"#
            );
            assert_eq!(
                adx_core::compat::from_str::<StreamConfig>(&config)
                    .ok()
                    .map(|c| c.auth_mode),
                expected
            );
        }
    }

    #[test]
    fn control_stream_configuration_needs_no_node_key() {
        let config = serde_json::from_str::<StreamConfig>(
            r#"{"listen":"127.0.0.1:19003","advertised_address":"http://127.0.0.1:19003"}"#,
        );
        config.unwrap().validate().unwrap();
        let temp = tempfile::tempdir().unwrap();
        let key = temp.path().join("runtime-control-key");
        let legacy: StreamConfig = serde_json::from_value(serde_json::json!({
            "listen": "127.0.0.1:19003",
            "advertised_address": "http://127.0.0.1:19003",
            "key_file": key,
        }))
        .unwrap();
        legacy.validate().unwrap();
        assert!(!key.exists());
    }

    #[test]
    fn control_stream_rejects_hostname_and_rekey_of_live_execution() {
        let config = StreamConfig {
            auth_mode: Default::default(),
            listen: "127.0.0.1:19003".parse().unwrap(),
            advertised_address: "http://node.example:19003".into(),
            _legacy_key_file: Default::default(),
        };
        assert!(config.validate().is_err());
        let hub = RuntimeControlHub::new(Duration::from_secs(1)).unwrap();
        hub.expect(&identity(), [1; 32]).unwrap();
        hub.expect(&identity(), [1; 32]).unwrap();
        assert!(hub.expect(&identity(), [2; 32]).is_err());
    }
}
