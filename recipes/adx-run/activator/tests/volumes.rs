use adx_activator::Activator;
use adx_agent_core::{
    environment::*,
    error::Error,
    volumes::{VolumeRef, VolumeSpec},
    *,
};
use adx_agent_store::{AgentState, MemoryRepository};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex,
    },
};

type DeleteGate = (String, Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>);
type GetGate = (String, Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>);

#[derive(Default)]
struct Platform {
    delete_unavailable: Mutex<Option<String>>,
    delete_calls: AtomicUsize,
    created_at: Mutex<Vec<tokio::time::Instant>>,
    released: Mutex<Vec<String>>,
    owners: Mutex<BTreeSet<String>>,
    executions: Mutex<BTreeMap<String, EnvironmentObservation>>,
    fail_create: AtomicBool,
    golden_ready: AtomicBool,
    snapshot_owners: Mutex<BTreeSet<String>>,
    snapshot_admission_error: Mutex<Option<EnvironmentError>>,
    protect_snapshot: AtomicBool,
    acquire_gate: Mutex<Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>>,
    ensure_gate: Mutex<Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>>,
    snapshot_revision_gate: Mutex<Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>>,
    delete_gate: Mutex<Option<DeleteGate>>,
    get_gate: Mutex<Option<GetGate>>,
    ensure_error: Mutex<Option<EnvironmentError>>,
    volume_uid: Mutex<Option<String>>,
    get_error: Mutex<Option<EnvironmentError>>,
    ensure_calls: AtomicUsize,
    create_calls: AtomicUsize,
    terminated: Mutex<BTreeSet<String>>,
    terminated_error: Mutex<Option<EnvironmentError>>,
    published: tokio::sync::Notify,
    publish_gate: Mutex<Option<Arc<tokio::sync::Notify>>>,
}
impl Platform {
    fn remove_execution(&self, id: &str) {
        if self
            .executions
            .lock()
            .unwrap()
            .remove(id)
            .is_some_and(|record| {
                matches!(
                    record.phase,
                    EnvironmentPhase::Running
                        | EnvironmentPhase::Paused
                        | EnvironmentPhase::Pausing
                        | EnvironmentPhase::Resuming
                )
            })
        {
            self.terminated.lock().unwrap().insert(id.into());
        }
    }
}
#[async_trait::async_trait]
impl Environment for Platform {
    async fn golden_available(
        &self,
        _: &str,
        _: &str,
        _: &str,
        _: &str,
    ) -> Result<bool, EnvironmentError> {
        Ok(self.golden_ready.load(Ordering::SeqCst))
    }
    async fn snapshot_revision(&self, _: &str, _: &str) -> Result<u64, EnvironmentError> {
        let gate = self.snapshot_revision_gate.lock().unwrap().take();
        if let Some((entered, released)) = gate {
            entered.notify_one();
            released.notified().await;
        }
        if matches!(
            *self.snapshot_admission_error.lock().unwrap(),
            Some(EnvironmentError::NotFound)
        ) {
            return Err(EnvironmentError::NotFound);
        }
        Ok(1)
    }
    async fn update_snapshot_reference(
        &self,
        _: &str,
        _: &str,
        change: &SnapshotChange,
    ) -> Result<(), EnvironmentError> {
        match change {
            SnapshotChange::AcquireBinding {
                owner: SnapshotOwner::Binding { environment_id, .. },
                ..
            } => {
                let gate = self.acquire_gate.lock().unwrap().take();
                if let Some((entered, released)) = gate {
                    entered.notify_one();
                    released.notified().await;
                }
                if let Some(error @ EnvironmentError::Conflict(_)) =
                    self.snapshot_admission_error.lock().unwrap().clone()
                {
                    return Err(error);
                }
                self.snapshot_owners
                    .lock()
                    .unwrap()
                    .insert(environment_id.clone());
            }
            SnapshotChange::Release {
                owner: SnapshotOwner::Binding { environment_id, .. },
            }
            | SnapshotChange::CancelPending {
                owner: SnapshotOwner::Binding { environment_id, .. },
                ..
            } => {
                let mut owners = self.snapshot_owners.lock().unwrap();
                owners.remove(environment_id);
                if self.protect_snapshot.load(Ordering::SeqCst) {
                    assert!(
                        !owners.is_empty(),
                        "last fixed snapshot owner released before successor admission"
                    );
                }
            }
            _ => {}
        }
        Ok(())
    }

    async fn ensure_volume(
        &self,
        _: &str,
        owner: &str,
        spec: &VolumeSpec,
    ) -> Result<VolumeRef, EnvironmentError> {
        self.ensure_calls.fetch_add(1, Ordering::SeqCst);
        if let Some(error) = self.ensure_error.lock().unwrap().clone() {
            return Err(error);
        }
        assert_eq!(spec.id, "workspace-user");
        assert!(
            owner.starts_with("binding-"),
            "independent volume owner: {owner}"
        );
        let gate = self.ensure_gate.lock().unwrap().take();
        if let Some((entered, released)) = gate {
            entered.notify_one();
            released.notified().await;
        }
        self.owners.lock().unwrap().insert(owner.into());
        *self.volume_uid.lock().unwrap() = Some("fixed-uid".into());
        Ok(VolumeRef {
            id: spec.id.clone(),
            uid: "fixed-uid".into(),
        })
    }
    async fn release_volumes(&self, _: &str, owner: &str) -> Result<(), EnvironmentError> {
        self.released.lock().unwrap().push(owner.to_string());
        self.owners.lock().unwrap().remove(owner);
        Ok(())
    }
    async fn create(
        &self,
        request: &CreateEnvironment,
    ) -> Result<EnvironmentObservation, EnvironmentError> {
        self.created_at
            .lock()
            .unwrap()
            .push(tokio::time::Instant::now());
        self.create_calls.fetch_add(1, Ordering::SeqCst);
        if self.terminated.lock().unwrap().contains(&request.id) {
            if let Some(error) = self.terminated_error.lock().unwrap().clone() {
                return Err(error);
            }
            return Err(EnvironmentError::Conflict(
                adx_error::CREATE_TERMINAL_MESSAGE.into(),
            ));
        }
        assert_eq!(
            request.execution.mounts[0].volume_uid.as_deref(),
            Some("fixed-uid")
        );
        let volume_uid = self
            .volume_uid
            .lock()
            .unwrap()
            .clone()
            .ok_or(EnvironmentError::NotFound)?;
        if request.execution.mounts[0].volume_uid.as_deref() != Some(volume_uid.as_str()) {
            return Err(EnvironmentError::Conflict(
                "fixed Volume identity changed".into(),
            ));
        }
        assert!(!self.owners.lock().unwrap().is_empty());
        if self.fail_create.load(Ordering::SeqCst) {
            return Err(EnvironmentError::Unavailable(
                "coordinator restarting".into(),
            ));
        }
        let record = EnvironmentObservation {
            id: request.id.clone(),
            tenant: request.tenant.clone(),
            phase: EnvironmentPhase::Running,
            ready: true,
            assignment_generation: None,
            creation_generation: None,
            runtime_id: None,
            message: None,
            failure: None,
        };
        self.executions
            .lock()
            .unwrap()
            .insert(request.id.clone(), record.clone());
        let gate = self.publish_gate.lock().unwrap().take();
        if let Some(gate) = gate {
            self.published.notify_one();
            gate.notified().await;
        }
        Ok(record)
    }
    async fn get(
        &self,
        _: &str,
        id: &str,
    ) -> Result<Option<EnvironmentObservation>, EnvironmentError> {
        if let Some(error) = self.get_error.lock().unwrap().clone() {
            return Err(error);
        }
        // Capture before blocking so a peer cannot change this GET's observation.
        let observed = self.executions.lock().unwrap().get(id).cloned();
        let gate = {
            let mut gate = self.get_gate.lock().unwrap();
            if gate.as_ref().is_some_and(|(target, _, _)| target == id) {
                gate.take()
            } else {
                None
            }
        };
        if let Some((_, entered, released)) = gate {
            entered.notify_one();
            released.notified().await;
        }
        Ok(observed)
    }
    async fn delete(&self, _: &str, id: &str) -> Result<EnvironmentObservation, EnvironmentError> {
        self.delete_calls.fetch_add(1, Ordering::SeqCst);
        if self.delete_unavailable.lock().unwrap().as_deref() == Some(id) {
            return Err(EnvironmentError::Unavailable(
                "old DELETE unavailable".into(),
            ));
        }
        let gate = {
            let mut gate = self.delete_gate.lock().unwrap();
            if gate.as_ref().is_some_and(|(target, _, _)| target == id) {
                gate.take()
            } else {
                None
            }
        };
        if let Some((_, entered, released)) = gate {
            entered.notify_one();
            released.notified().await;
        }
        let mut record = self
            .executions
            .lock()
            .unwrap()
            .remove(id)
            .ok_or(EnvironmentError::NotFound)?;
        record.phase = EnvironmentPhase::Deleted;
        record.ready = false;
        Ok(record)
    }
    async fn pause(
        &self,
        _: &str,
        id: &str,
        _timeout_seconds: u64,
    ) -> Result<EnvironmentObservation, EnvironmentError> {
        let mut executions = self.executions.lock().unwrap();
        let record = executions.get_mut(id).ok_or(EnvironmentError::NotFound)?;
        record.phase = EnvironmentPhase::Paused;
        record.ready = false;
        Ok(record.clone())
    }
}
fn template() -> TemplateVersion {
    serde_json::from_value(serde_json::json!({"name":"app","version":"1","image":"image","isolation_runtime":"runc","resources":{"cpu_millis":1000,"memory_mib":128},
        "service":[{"protocol":"http","port":8080}],
        "volumes":[{"id":"workspace-${user}","source":{"type":"directory","storage_domain":"sfs","path":"workspaces/tenant/${user}"}}],
        "mounts":[{"type":"bind","volume_id":"workspace-${user}","target":"/workspace","options":["rw"]}]
    })).unwrap()
}
fn scope(id: &str) -> Scope {
    Scope {
        tenant: "tenant".into(),
        template: "app".into(),
        template_ref: adx_agent_core::TemplateRef::Version("1".into()),
        binding_id: id.into(),
    }
}
#[tokio::test]
async fn activation_ensures_before_create_and_deletion_releases_only_its_binding() {
    let platform = Arc::new(Platform::default());
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let a = Activator::new(state.clone(), platform.clone());
    let b = Activator::new(state, platform.clone());
    a.publish("tenant", &adx_agent_core::TemplateDraft::from(&template()))
        .await
        .unwrap();
    let mut ids = Vec::new();
    for id in ["a", "b"] {
        let binding = a
            .activate_with_parameters(
                &scope(id),
                None,
                unix_time_millis() + 60_000,
                false,
                Some(b"user=user"),
            )
            .await
            .unwrap()
            .binding;
        assert_eq!(
            binding.volumes.get("workspace-user").map(String::as_str),
            Some("fixed-uid"),
            "activation response must include the committed Volume UID"
        );
        ids.push(format!("binding-{}", binding.generation));
    }
    assert_eq!(
        platform.owners.lock().unwrap().len(),
        2,
        "independent Bindings must ensure volumes under their generation owner only"
    );
    b.delete_binding(&scope("a")).await.unwrap();
    assert!(platform.owners.lock().unwrap().contains(&ids[1]));
    assert_eq!(platform.owners.lock().unwrap().len(), 1);
    b.delete_binding(&scope("b")).await.unwrap();
    assert!(platform.owners.lock().unwrap().is_empty());
    assert_eq!(
        platform
            .released
            .lock()
            .unwrap()
            .iter()
            .filter(|owner| owner.starts_with("binding-"))
            .cloned()
            .collect::<Vec<_>>(),
        ids
    );
}
#[tokio::test(start_paused = true)]
async fn acknowledged_binding_lookup_obeys_activation_deadline() {
    use std::{future::Future, task::Poll};

    let platform = Arc::new(Platform::default());
    let a = Activator::new(
        AgentState::new(Arc::new(MemoryRepository::default())),
        platform.clone(),
    );
    let scope = scope("a");
    let original = create_workspace_binding(&a, &scope).await;
    let released = Arc::new(tokio::sync::Notify::new());
    *platform.get_gate.lock().unwrap() = Some((
        original.current.environment_id.clone(),
        Arc::new(tokio::sync::Notify::new()),
        released.clone(),
    ));
    let activation = a.activate_with_cache(&scope, None, unix_time_millis() + 1_000, true);
    tokio::pin!(activation);
    assert!(
        std::future::poll_fn(|cx| Poll::Ready(activation.as_mut().poll(cx)))
            .await
            .is_pending()
    );
    assert!(
        platform.get_gate.lock().unwrap().is_none(),
        "GET must be blocked"
    );
    tokio::time::advance(std::time::Duration::from_secs(2)).await;
    assert!(matches!(
        std::future::poll_fn(|cx| Poll::Ready(activation.as_mut().poll(cx))).await,
        Poll::Ready(Err(Error::OutcomeUnknown(_)))
    ));
    released.notify_one();
    assert_eq!(a.binding(&scope).await.unwrap(), original);
    assert_eq!(platform.create_calls.load(Ordering::SeqCst), 1);
    assert!(platform
        .executions
        .lock()
        .unwrap()
        .contains_key(&original.current.environment_id));
}

#[tokio::test(start_paused = true)]
async fn activation_deadline_keeps_binding_volume_association_until_explicit_deletion() {
    let platform = Arc::new(Platform::default());
    platform.fail_create.store(true, Ordering::SeqCst);
    let a = Activator::new(
        AgentState::new(Arc::new(MemoryRepository::default())),
        platform.clone(),
    );
    a.publish("tenant", &adx_agent_core::TemplateDraft::from(&template()))
        .await
        .unwrap();
    let started = tokio::time::Instant::now();
    assert!(a
        .activate_with_parameters(
            &scope("a"),
            None,
            unix_time_millis() + 80,
            false,
            Some(b"user=user")
        )
        .await
        .is_err());
    assert!(started.elapsed() <= std::time::Duration::from_millis(80));
    let binding = a.binding(&scope("a")).await.unwrap();
    assert!(platform
        .owners
        .lock()
        .unwrap()
        .contains(&format!("binding-{}", binding.generation)));
    for phase in [EnvironmentPhase::Creating, EnvironmentPhase::Failed] {
        platform.executions.lock().unwrap().insert(
            binding.current.environment_id.clone(),
            EnvironmentObservation {
                id: binding.current.environment_id.clone(),
                tenant: "tenant".into(),
                phase,
                ready: false,
                assignment_generation: None,
                creation_generation: None,
                runtime_id: None,
                message: None,
                failure: None,
            },
        );
        assert!(a
            .activate_with_cache(
                &scope("a"),
                Some(&binding.generation),
                unix_time_millis() + 60_000,
                true
            )
            .await
            .is_err());
        let pending = a.binding(&scope("a")).await.unwrap();

        assert_eq!(
            pending.current.environment_id,
            binding.current.environment_id
        );
        assert!(pending.secondary.is_none());
        platform.remove_execution(&binding.current.environment_id);
    }
    platform.fail_create.store(false, Ordering::SeqCst);
    let recovered = a
        .activate_with_cache(
            &scope("a"),
            Some(&binding.generation),
            unix_time_millis() + 60_000,
            true,
        )
        .await
        .unwrap()
        .binding;
    assert_eq!(
        recovered.current.environment_id,
        binding.current.environment_id
    );
    assert!(recovered.secondary.is_none());
    a.delete_binding(&scope("a")).await.unwrap();
    assert!(platform.owners.lock().unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn deterministic_volume_refusals_do_not_consume_the_activation_retry_budget() {
    for error in [
        EnvironmentError::Invalid("credential rejected".into()),
        EnvironmentError::Conflict("identity mismatch".into()),
        EnvironmentError::NotFound,
    ] {
        let platform = Arc::new(Platform::default());
        *platform.ensure_error.lock().unwrap() = Some(error);
        let activator = Activator::new(
            AgentState::new(Arc::new(MemoryRepository::default())),
            platform.clone(),
        );
        activator
            .publish("tenant", &adx_agent_core::TemplateDraft::from(&template()))
            .await
            .unwrap();
        let started = tokio::time::Instant::now();
        let result = activator
            .activate_with_parameters(
                &scope("a"),
                None,
                unix_time_millis() + 60_000,
                false,
                Some(b"user=user"),
            )
            .await;
        assert!(
            matches!(
                result,
                Err(Error::Invalid(_) | Error::Conflict(_) | Error::NotFound)
            ),
            "{result:?}"
        );
        assert_eq!(platform.ensure_calls.load(Ordering::SeqCst), 1);
        assert_eq!(started.elapsed(), std::time::Duration::ZERO);
        assert!(platform.executions.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn alias_upgrade_preserves_volume_uid_and_binding_generation_owner() {
    use adx_agent_core::alias::{AliasConfig, VersionWeight};
    let platform = Arc::new(Platform::default());
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let activator = Activator::new(state.clone(), platform.clone());
    activator
        .publish("tenant", &adx_agent_core::TemplateDraft::from(&template()))
        .await
        .unwrap();
    let mut two = template();
    two.version = "2".into();
    two.image = "image:2".into();
    activator
        .publish("tenant", &adx_agent_core::TemplateDraft::from(&two))
        .await
        .unwrap();
    let mut config = AliasConfig {
        rules: Vec::new(),
        tenant: "tenant".into(),
        template: "app".into(),
        alias: "production".into(),
        seed: "stable".into(),
        versions: vec![VersionWeight {
            version: "1".into(),
            weight: 1,
        }],
    };
    let revision = state.put_alias(&config, None).await.unwrap();
    let mut scope = scope("workspace");
    scope.template_ref = TemplateRef::Alias("production".into());
    let deadline = unix_time_millis() + 5000;
    activator
        .activate_with_parameters(&scope, None, deadline, false, Some(b"user=user"))
        .await
        .unwrap();
    let original = state.binding(&scope).await.unwrap().unwrap();
    // A restarted process must preserve the persistent Binding volume owner.
    let activator = Activator::new(state.clone(), platform.clone());
    assert_eq!(
        original.volumes.get("workspace-user").map(String::as_str),
        Some("fixed-uid")
    );
    platform
        .executions
        .lock()
        .unwrap()
        .get_mut(&original.current.environment_id)
        .unwrap()
        .phase = EnvironmentPhase::Paused;
    config.versions = vec![VersionWeight {
        version: "2".into(),
        weight: 1,
    }];
    state.put_alias(&config, Some(&revision)).await.unwrap();
    activator
        .reconcile_binding(&scope, adx_agent_core::unix_time_millis() + 120_000)
        .await
        .unwrap();
    let switched = state.binding(&scope).await.unwrap().unwrap();
    assert_eq!(switched.current.version, "2");
    assert_eq!(switched.volumes, original.volumes);
    assert_eq!(
        platform.ensure_calls.load(Ordering::SeqCst),
        1,
        "rebuilding a saved Volume UID must not Ensure a replacement"
    );
    assert_eq!(
        platform.owners.lock().unwrap().len(),
        1,
        "alias upgrades reuse the persistent Binding generation owner"
    );
    activator
        .reconcile_binding(&scope, adx_agent_core::unix_time_millis() + 120_000)
        .await
        .unwrap();
    let expected = BTreeSet::from([format!("binding-{}", switched.generation)]);
    assert_eq!(*platform.owners.lock().unwrap(), expected);
    activator.delete_binding(&scope).await.unwrap();
    assert!(platform.owners.lock().unwrap().is_empty());
}

async fn create_workspace_binding(activator: &Activator, scope: &Scope) -> AgentBinding {
    activator
        .publish("tenant", &adx_agent_core::TemplateDraft::from(&template()))
        .await
        .unwrap();
    activator
        .activate_with_parameters(
            scope,
            None,
            unix_time_millis() + 60_000,
            true,
            Some(b"user=user"),
        )
        .await
        .unwrap()
        .binding
}

#[tokio::test]
async fn concurrent_deleted_binding_access_reuses_volume_and_one_new_allocation() {
    let platform = Arc::new(Platform::default());
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let legacy = Activator::new(state.clone(), platform.clone());
    let scope = scope("expired");
    let original = create_workspace_binding(&legacy, &scope).await;

    let a = Arc::new(Activator::new(state.clone(), platform.clone()));
    let b = Activator::new(state.clone(), platform.clone());
    let enrolled = original.clone();
    let owners = platform.owners.lock().unwrap().clone();
    platform.remove_execution(&original.current.environment_id);
    assert_eq!(*platform.owners.lock().unwrap(), owners);
    assert!(matches!(
        a.activate_with_cache(
            &scope,
            Some("stale-generation"),
            unix_time_millis() + 60_000,
            true
        )
        .await,
        Err(Error::Conflict(_))
    ));
    assert_eq!(state.binding(&scope).await.unwrap().unwrap(), enrolled);
    assert!(platform.executions.lock().unwrap().is_empty());
    let rebuilding = state.prepare_paused_rebuild(&enrolled).await.unwrap();
    let candidate = rebuilding
        .secondary
        .as_ref()
        .unwrap()
        .environment
        .environment_id
        .clone();
    let entered = Arc::new(tokio::sync::Notify::new());
    let released = Arc::new(tokio::sync::Notify::new());
    *platform.get_gate.lock().unwrap() =
        Some((candidate.clone(), entered.clone(), released.clone()));
    let waiting = entered.notified();
    tokio::pin!(waiting);
    waiting.as_mut().enable();
    let worker = a.clone();
    let worker_scope = scope.clone();
    let generation = original.generation.clone();
    let pending = tokio::spawn(async move {
        worker
            .activate_with_cache(
                &worker_scope,
                Some(&generation),
                unix_time_millis() + 60_000,
                true,
            )
            .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), waiting)
        .await
        .unwrap();
    assert_eq!(state.binding(&scope).await.unwrap().unwrap(), rebuilding);
    let right = b
        .activate_with_cache(
            &scope,
            Some(&original.generation),
            unix_time_millis() + 60_000,
            true,
        )
        .await
        .unwrap()
        .binding;
    assert_eq!(right.current.environment_id, candidate);
    assert_eq!(
        right.secondary.as_ref().unwrap().intent,
        SecondaryIntent::Retiring
    );
    assert_eq!(
        right.secondary.as_ref().unwrap().environment.environment_id,
        original.current.environment_id
    );
    released.notify_one();
    let left = tokio::time::timeout(std::time::Duration::from_secs(5), pending)
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .binding;
    assert_eq!(left.current.environment_id, right.current.environment_id);
    assert_ne!(left.current.environment_id, original.current.environment_id);
    assert_eq!(left.generation, original.generation);
    assert_eq!(left.current.version, original.current.version);
    assert_eq!(left.volumes, original.volumes);
    assert_eq!(
        platform.ensure_calls.load(Ordering::SeqCst),
        1,
        "rebuilding a saved Volume UID must not Ensure a replacement"
    );
    assert_eq!(platform.executions.lock().unwrap().len(), 1);
    assert_eq!(platform.create_calls.load(Ordering::SeqCst), 2);
    assert!(
        platform
            .executions
            .lock()
            .unwrap()
            .get(&candidate)
            .unwrap()
            .ready
    );
    b.reconcile_binding(&scope, unix_time_millis() + 60_000)
        .await
        .unwrap();
    let cleaned = state.binding(&scope).await.unwrap().unwrap();
    assert!(cleaned.secondary.is_none());
    assert_eq!(cleaned.current, right.current);
    assert_eq!(platform.create_calls.load(Ordering::SeqCst), 2);
    assert!(!platform
        .owners
        .lock()
        .unwrap()
        .contains(&original.current.environment_id));
    a.delete_binding(&scope).await.unwrap();
    assert!(platform.owners.lock().unwrap().is_empty());
}

#[tokio::test]
async fn paused_binding_keeps_its_id_and_confirmed_manual_deletion_rebuilds() {
    let platform = Arc::new(Platform::default());
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let a = Activator::new(state.clone(), platform.clone());
    let scope = scope("paused");
    let original = create_workspace_binding(&a, &scope).await;
    platform
        .executions
        .lock()
        .unwrap()
        .get_mut(&original.current.environment_id)
        .unwrap()
        .phase = EnvironmentPhase::Paused;
    let paused = a
        .activate_with_cache(&scope, None, unix_time_millis() + 60_000, true)
        .await
        .unwrap();
    assert_eq!(
        paused.binding.current.environment_id,
        original.current.environment_id
    );
    platform.remove_execution(&original.current.environment_id);
    *platform.get_error.lock().unwrap() = Some(EnvironmentError::Unavailable(
        "authority unavailable".into(),
    ));
    let unavailable = a
        .activate_with_cache(&scope, None, unix_time_millis() + 60_000, true)
        .await;
    assert!(
        matches!(unavailable, Err(Error::Unavailable(_))),
        "{unavailable:?}"
    );
    assert_eq!(a.binding(&scope).await.unwrap(), original);
    *platform.get_error.lock().unwrap() = None;
    *platform.terminated_error.lock().unwrap() = Some(EnvironmentError::Conflict(
        "creation receipt unavailable".into(),
    ));
    let a = Activator::new(state, platform.clone());
    let mut request = adx_agent_core::activator::ResolveRequest {
        activation: adx_agent_core::activator::ActivationRequest {
            scope: scope.clone(),
            expected_generation: Some(original.generation.clone()),
            bypass_cache: true,
            parameters: None,
            reuse_subject_binding: false,
            wait_ready: false,
        },
        service: adx_agent_core::activator::ServiceSelector {
            protocol: Protocol::Http,
            port: None,
        },
    };
    let creates = platform.create_calls.load(Ordering::SeqCst);
    request.service.port = Some(8081);
    let invalid = a.resolve(&request, unix_time_millis() + 60_000).await;
    assert!(matches!(invalid, Err(Error::Invalid(_))), "{invalid:?}");
    assert_eq!(a.binding(&scope).await.unwrap(), original);
    assert!(platform.executions.lock().unwrap().is_empty());
    assert_eq!(platform.create_calls.load(Ordering::SeqCst), creates);
    request.service.port = None;
    let resolved = a
        .resolve(&request, unix_time_millis() + 60_000)
        .await
        .unwrap();
    assert_eq!(
        resolved.activation,
        adx_agent_core::activator::ActivationKind::Cold
    );
    let rebuilt = resolved.target.binding;
    request.activation.bypass_cache = false;
    let repeated = a
        .resolve(&request, unix_time_millis() + 60_000)
        .await
        .unwrap();
    assert_eq!(
        repeated.activation,
        adx_agent_core::activator::ActivationKind::BindingReuse
    );
    assert_eq!(repeated.target.binding, rebuilt);
    assert_ne!(
        rebuilt.current.environment_id,
        original.current.environment_id
    );
    assert_eq!(rebuilt.generation, original.generation);
    assert_eq!(rebuilt.current.version, original.current.version);
    assert_eq!(rebuilt.parameters, original.parameters);
    assert_eq!(rebuilt.volumes, original.volumes);
    assert_eq!(
        platform.ensure_calls.load(Ordering::SeqCst),
        1,
        "rebuilding a saved Volume UID must not Ensure a replacement"
    );
    assert_eq!(platform.executions.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn missing_or_changed_fixed_volume_prevents_reconstruction_without_empty_replacement() {
    for refusal in [
        EnvironmentError::NotFound,
        EnvironmentError::Conflict("fixed Volume identity changed".into()),
    ] {
        let platform = Arc::new(Platform::default());
        let state = AgentState::new(Arc::new(MemoryRepository::default()));
        let activator = Activator::new(state.clone(), platform.clone());
        let scope = scope("missing-volume");
        let original = create_workspace_binding(&activator, &scope).await;
        platform.remove_execution(&original.current.environment_id);
        // Existing Platform Create validates the pinned UID without an Ensure.
        *platform.volume_uid.lock().unwrap() = match &refusal {
            EnvironmentError::NotFound => None,
            _ => Some("replacement-uid".into()),
        };
        let owners = platform.owners.lock().unwrap().clone();
        let ensures = platform.ensure_calls.load(Ordering::SeqCst);
        let creates = platform.create_calls.load(Ordering::SeqCst);
        let result = activator
            .activate_with_cache(
                &scope,
                Some(&original.generation),
                unix_time_millis() + 1000,
                true,
            )
            .await;
        match refusal {
            EnvironmentError::NotFound => assert!(matches!(result, Err(Error::NotFound))),
            EnvironmentError::Conflict(message) => {
                assert!(matches!(result, Err(Error::Conflict(actual)) if actual == message));
            }
            _ => unreachable!(),
        }
        let pending = state.binding(&scope).await.unwrap().unwrap();
        assert_eq!(pending.volumes, original.volumes);
        assert_eq!(pending.current, original.current);
        assert!(pending.secondary.is_some());
        assert!(platform.executions.lock().unwrap().is_empty());
        assert_eq!(*platform.owners.lock().unwrap(), owners);
        assert_eq!(platform.ensure_calls.load(Ordering::SeqCst), ensures);
        assert_eq!(platform.create_calls.load(Ordering::SeqCst), creates + 1);
    }
}

#[tokio::test(start_paused = true)]
async fn lost_candidate_reply_reuses_frozen_startup_after_restart() {
    for golden in [false, true] {
        lost_candidate_reply(golden).await;
    }
}

async fn interrupt_candidate_creation(state: &AgentState, platform: &Arc<Platform>, scope: &Scope) {
    *platform.publish_gate.lock().unwrap() = Some(Arc::new(tokio::sync::Notify::new()));
    let published = platform.published.notified();
    tokio::pin!(published);
    published.as_mut().enable();
    let activator = Activator::new(state.clone(), platform.clone());
    let scope = scope.clone();
    let task = tokio::spawn(async move {
        activator
            .reconcile_binding(&scope, unix_time_millis() + 120_000)
            .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), published)
        .await
        .unwrap();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
}

async fn lost_candidate_setup(
    fixed_golden: bool,
) -> (
    Arc<Platform>,
    AgentState,
    Scope,
    AgentBinding,
    EnvironmentRef,
) {
    use adx_agent_core::alias::{AliasConfig, VersionWeight};
    let platform = Arc::new(Platform::default());
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let activator = Activator::new(state.clone(), platform.clone());
    activator
        .publish("tenant", &TemplateDraft::from(&template()))
        .await
        .unwrap();
    let mut scope = scope("lost-candidate-reply");
    let mut alias = AliasConfig {
        rules: Vec::new(),
        tenant: "tenant".into(),
        template: "app".into(),
        alias: "production".into(),
        seed: "stable".into(),
        versions: vec![VersionWeight {
            version: "1".into(),
            weight: 1,
        }],
    };
    scope.template_ref = TemplateRef::Alias("production".into());
    let revision = state.put_alias(&alias, None).await.unwrap();
    let original = activator
        .activate_with_parameters(
            &scope,
            None,
            unix_time_millis() + 60_000,
            true,
            Some(b"user=user&workspace=user"),
        )
        .await
        .unwrap()
        .binding;
    {
        let mut two = template();
        two.version = "2".into();
        two.image = "image:2".into();
        two.isolation_runtime = "runsc".into();
        two.readiness_probe = Some(
            serde_json::from_value(serde_json::json!({"http_get":{"path":"/ready","port":8080}}))
                .unwrap(),
        );
        two.volumes[0].id = "workspace-${workspace}".into();
        two.volumes[0].source = adx_agent_core::volumes::VolumeSource::Directory {
            storage_domain: "sfs".into(),
            path: "workspaces/tenant/${workspace}".into(),
        };
        two.volumes[0].access_mode = adx_agent_core::volumes::AccessMode::Exclusive;
        two.volumes[0].create_if_missing = true;
        two.mounts[0].volume_id = Some(two.volumes[0].id.clone());
        two.auto_prepare_snapshot = true;
        activator
            .publish("tenant", &TemplateDraft::from(&two))
            .await
            .unwrap();
        let job = state.preparation_jobs(None).await.unwrap().0.pop().unwrap();
        let mut recipe = job.recipe.clone();
        recipe.snapshot_id = "golden-two".into();
        state.finish_preparation(&job, Ok(recipe)).await.unwrap();
        alias.versions[0].version = "2".into();
        state.put_alias(&alias, Some(&revision)).await.unwrap();
        platform
            .executions
            .lock()
            .unwrap()
            .get_mut(&original.current.environment_id)
            .unwrap()
            .phase = EnvironmentPhase::Paused;
    }
    platform.golden_ready.store(fixed_golden, Ordering::SeqCst);
    interrupt_candidate_creation(&state, &platform, &scope).await;
    let pending = state.binding(&scope).await.unwrap().unwrap();
    let candidate = pending.secondary.as_ref().unwrap().environment.clone();
    assert!(platform
        .executions
        .lock()
        .unwrap()
        .contains_key(&candidate.environment_id));
    (platform.clone(), state, scope, original, candidate)
}

async fn lost_candidate_reply(fixed_golden: bool) {
    let (platform, state, scope, original, candidate) = lost_candidate_setup(fixed_golden).await;
    platform.remove_execution(&candidate.environment_id);
    platform.golden_ready.store(!fixed_golden, Ordering::SeqCst);
    let restarted = Activator::new(state.clone(), platform.clone());

    let reserved_id = if fixed_golden {
        assert_eq!(candidate.snapshot_id.as_deref(), Some("golden-two"));
        platform.protect_snapshot.store(true, Ordering::SeqCst);
        let entered = Arc::new(tokio::sync::Notify::new());
        *platform.acquire_gate.lock().unwrap() =
            Some((entered.clone(), Arc::new(tokio::sync::Notify::new())));
        let notified = entered.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        let peer = Activator::new(state.clone(), platform.clone());
        let peer_scope = scope.clone();
        let transfer = tokio::spawn(async move {
            peer.reconcile_binding(&peer_scope, unix_time_millis() + 120_000)
                .await
        });
        tokio::time::timeout(std::time::Duration::from_secs(5), notified)
            .await
            .unwrap();
        transfer.abort();
        assert!(transfer.await.unwrap_err().is_cancelled());
        let saved = state.binding(&scope).await.unwrap().unwrap();
        assert_eq!(
            saved.secondary.as_ref().unwrap().intent,
            SecondaryIntent::Retiring
        );
        assert!(platform
            .snapshot_owners
            .lock()
            .unwrap()
            .contains(&candidate.environment_id));
        saved.secondary.unwrap().replacement_environment_id
    } else {
        None
    };
    restarted
        .reconcile_binding(&scope, unix_time_millis() + 120_000)
        .await
        .unwrap();
    let successor = state
        .binding(&scope)
        .await
        .unwrap()
        .unwrap()
        .secondary
        .unwrap();
    assert_eq!(successor.intent, SecondaryIntent::Preparing);
    assert_eq!(successor.environment.snapshot_id, candidate.snapshot_id);
    if let Some(id) = reserved_id {
        assert_eq!(successor.environment.environment_id, id);
    }
    restarted
        .activate_with_cache(
            &scope,
            Some(&original.generation),
            unix_time_millis() + 120_000,
            true,
        )
        .await
        .unwrap();
    if !fixed_golden {
        // This process observed the terminal candidate and owns its retry clock.
        // The interrupted peer in the Golden case has no retained local clock.
        assert!(!restarted
            .reconcile_binding(&scope, unix_time_millis() + 120_000)
            .await
            .unwrap());
        assert_eq!(
            state.binding(&scope).await.unwrap().unwrap().current,
            original.current
        );
        assert!(!platform
            .executions
            .lock()
            .unwrap()
            .contains_key(&successor.environment.environment_id));
        tokio::time::advance(std::time::Duration::from_secs(5)).await;
    }
    restarted
        .reconcile_binding(&scope, unix_time_millis() + 120_000)
        .await
        .unwrap();
    let rebuilt = state.binding(&scope).await.unwrap().unwrap();
    assert_ne!(rebuilt.current.environment_id, candidate.environment_id);
    assert_ne!(
        rebuilt.current.environment_id,
        original.current.environment_id
    );
    assert_eq!(rebuilt.current.version, candidate.version);
    assert_eq!(rebuilt.current.snapshot_id, candidate.snapshot_id);
    assert_eq!(rebuilt.generation, original.generation);
    assert_eq!(rebuilt.parameters, original.parameters);
    assert_eq!(rebuilt.volumes, original.volumes);
    assert_eq!(
        platform.ensure_calls.load(Ordering::SeqCst),
        1,
        "rebuilding a saved Volume UID must not Ensure a replacement"
    );
    restarted
        .reconcile_binding(&scope, unix_time_millis() + 120_000)
        .await
        .unwrap();
    assert_eq!(platform.executions.lock().unwrap().len(), 1);
}

async fn reserve_replacement(state: &AgentState, scope: &Scope) -> String {
    let pending = state.binding(scope).await.unwrap().unwrap();
    state
        .reserve_secondary_replacement(&pending)
        .await
        .unwrap()
        .secondary
        .unwrap()
        .replacement_environment_id
        .unwrap()
}

async fn select_version(state: &AgentState, version: &str) {
    let (revision, mut alias) = state
        .alias("tenant", "app", "production")
        .await
        .unwrap()
        .unwrap();
    alias.versions[0].version = version.into();
    state.put_alias(&alias, Some(&revision)).await.unwrap();
}

// Each incomplete step must make durable progress; the timeout diagnoses a blocked side effect.
async fn finish_reconciliation(activator: &Activator, state: &AgentState, scope: &Scope) {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let before = state.binding(scope).await.unwrap();
            if activator
                .reconcile_binding(scope, unix_time_millis() + 120_000)
                .await
                .unwrap()
            {
                break;
            }
            assert_ne!(state.binding(scope).await.unwrap(), before);
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn canceled_replacement_cleanup_cannot_delete_promoted_current() {
    let (platform, state, scope, original, candidate) = lost_candidate_setup(true).await;
    assert_eq!(candidate.snapshot_id.as_deref(), Some("golden-two"));
    platform.remove_execution(&candidate.environment_id);
    let reserved = reserve_replacement(&state, &scope).await;
    let peer = Activator::new(state.clone(), platform.clone());
    let mut three = template();
    three.version = "3".into();
    three.image = "image:3".into();
    peer.publish("tenant", &TemplateDraft::from(&three))
        .await
        .unwrap();
    select_version(&state, "3").await;

    let entered = Arc::new(tokio::sync::Notify::new());
    let released = Arc::new(tokio::sync::Notify::new());
    *platform.delete_gate.lock().unwrap() = Some((reserved, entered.clone(), released.clone()));
    let notified = entered.notified();
    tokio::pin!(notified);
    notified.as_mut().enable();
    let stale_state = state.clone();
    let stale_platform = platform.clone();
    let stale_scope = scope.clone();
    let stale = tokio::spawn(async move {
        let activator = Activator::new(stale_state.clone(), stale_platform);
        loop {
            // Cancellation may need a second step after the reserved reference is handed off.
            if activator
                .reconcile_binding(&stale_scope, unix_time_millis() + 120_000)
                .await?
            {
                return Ok::<(), Error>(());
            }
            tokio::task::yield_now().await;
        }
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), notified)
        .await
        .unwrap();
    select_version(&state, "2").await;
    finish_reconciliation(&peer, &state, &scope).await;
    let promoted = state.binding(&scope).await.unwrap().unwrap();
    assert_eq!(promoted.current.version, "2");
    assert_eq!(promoted.current.snapshot_id.as_deref(), Some("golden-two"));
    assert_ne!(
        promoted.current.environment_id,
        original.current.environment_id
    );
    assert!(promoted.secondary.is_none());

    released.notify_one();
    let result = tokio::time::timeout(std::time::Duration::from_secs(5), stale)
        .await
        .unwrap()
        .unwrap();
    assert!(result.is_ok() || matches!(result, Err(Error::Conflict(_))));
    assert_eq!(state.binding(&scope).await.unwrap().unwrap(), promoted);
    let current = &promoted.current.environment_id;
    assert!(
        platform.executions.lock().unwrap().contains_key(current),
        "stale cancellation deleted the promoted current"
    );
    assert!(
        platform.snapshot_owners.lock().unwrap().contains(current),
        "stale cancellation released the promoted snapshot owner"
    );
    assert!(platform
        .owners
        .lock()
        .unwrap()
        .contains(&format!("binding-{}", promoted.generation)));
    assert_eq!(promoted.generation, original.generation);
    assert_eq!(promoted.parameters, original.parameters);
    assert_eq!(promoted.volumes, original.volumes);
    assert_eq!(
        platform.ensure_calls.load(Ordering::SeqCst),
        1,
        "rebuilding a saved Volume UID must not Ensure a replacement"
    );
}

#[tokio::test]
async fn canceled_replacement_with_unavailable_golden_reaches_new_alias() {
    for refusal in [
        EnvironmentError::NotFound,
        EnvironmentError::Conflict("Golden retired before successor admission".into()),
    ] {
        let (platform, state, scope, original, candidate) = lost_candidate_setup(true).await;
        assert_eq!(candidate.snapshot_id.as_deref(), Some("golden-two"));
        let reserved = reserve_replacement(&state, &scope).await;
        let peer = Activator::new(state.clone(), platform.clone());
        let mut three = template();
        three.version = "3".into();
        three.image = "image:3".into();
        peer.publish("tenant", &TemplateDraft::from(&three))
            .await
            .unwrap();
        select_version(&state, "3").await;
        // Admission can fail while Release and CancelPending remain valid cleanup operations.
        *platform.snapshot_admission_error.lock().unwrap() = Some(refusal);
        finish_reconciliation(&peer, &state, &scope).await;

        let rebuilt = state.binding(&scope).await.unwrap().unwrap();
        assert_eq!(rebuilt.current.version, "3");
        assert!(rebuilt.secondary.is_none());
        assert_eq!(rebuilt.generation, original.generation);
        assert_eq!(rebuilt.parameters, original.parameters);
        assert_eq!(rebuilt.volumes, original.volumes);
        assert_eq!(
            platform.ensure_calls.load(Ordering::SeqCst),
            1,
            "rebuilding a saved Volume UID must not Ensure a replacement"
        );
        let executions = platform.executions.lock().unwrap();
        assert!(executions.contains_key(&rebuilt.current.environment_id));
        assert!(!executions.contains_key(&candidate.environment_id));
        assert!(!executions.contains_key(&reserved));
        assert_eq!(executions.len(), 1);
        let owners = platform.owners.lock().unwrap();
        assert!(owners.contains(&format!("binding-{}", rebuilt.generation)));
        assert!(!owners.contains(&candidate.environment_id));
        assert!(!owners.contains(&reserved));
        assert!(platform.snapshot_owners.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn demand_retries_snapshot_admission_after_same_generation_handoff() {
    let (platform, state, scope, original, _) = lost_candidate_setup(true).await;
    let peer = Activator::new(state.clone(), platform.clone());
    finish_reconciliation(&peer, &state, &scope).await;
    let current = state.binding(&scope).await.unwrap().unwrap();
    assert_eq!(current.current.version, "2");
    assert_eq!(current.current.snapshot_id.as_deref(), Some("golden-two"));
    platform.remove_execution(&current.current.environment_id);
    let pending = state.prepare_paused_rebuild(&current).await.unwrap();
    interrupt_candidate_creation(&state, &platform, &scope).await;
    platform.remove_execution(&pending.secondary.unwrap().environment.environment_id);
    let reserved = reserve_replacement(&state, &scope).await;
    platform.protect_snapshot.store(true, Ordering::SeqCst);

    let entered = Arc::new(tokio::sync::Notify::new());
    let released = Arc::new(tokio::sync::Notify::new());
    *platform.snapshot_revision_gate.lock().unwrap() = Some((entered.clone(), released.clone()));
    let notified = entered.notified();
    tokio::pin!(notified);
    notified.as_mut().enable();
    let demand = Activator::new(state.clone(), platform.clone());
    let demand_scope = scope.clone();
    let generation = original.generation.clone();
    let request = tokio::spawn(async move {
        demand
            .activate_with_cache(
                &demand_scope,
                Some(&generation),
                unix_time_millis() + 120_000,
                true,
            )
            .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), notified)
        .await
        .unwrap();
    finish_reconciliation(&peer, &state, &scope).await;
    let promoted = state.binding(&scope).await.unwrap().unwrap();
    assert_eq!(promoted.current.environment_id, reserved);
    assert_eq!(promoted.current.snapshot_id.as_deref(), Some("golden-two"));
    released.notify_one();
    let target = tokio::time::timeout(std::time::Duration::from_secs(5), request)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(target.binding, promoted);
    assert_eq!(promoted.generation, original.generation);
    assert_eq!(promoted.parameters, original.parameters);
    assert_eq!(promoted.volumes, original.volumes);
    assert_eq!(
        platform.ensure_calls.load(Ordering::SeqCst),
        1,
        "rebuilding a saved Volume UID must not Ensure a replacement"
    );
    assert!(platform.executions.lock().unwrap().contains_key(&reserved));
    assert_eq!(
        *platform.snapshot_owners.lock().unwrap(),
        BTreeSet::from([reserved.clone()])
    );
    assert!(platform
        .owners
        .lock()
        .unwrap()
        .contains(&format!("binding-{}", promoted.generation)));
}

#[tokio::test]
async fn late_ensure_after_binding_deletion_releases_only_the_deleted_generation() {
    let platform = Arc::new(Platform::default());
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let activator = Arc::new(Activator::new(state.clone(), platform.clone()));
    let other = create_workspace_binding(&activator, &scope("other-owner")).await;
    let target = scope("late-ensure");
    let entered = Arc::new(tokio::sync::Notify::new());
    let released = Arc::new(tokio::sync::Notify::new());
    *platform.ensure_gate.lock().unwrap() = Some((entered.clone(), released.clone()));
    let waiting = entered.notified();
    tokio::pin!(waiting);
    waiting.as_mut().enable();
    let worker = activator.clone();
    let worker_scope = target.clone();
    let pending = tokio::spawn(async move {
        worker
            .activate_with_parameters(
                &worker_scope,
                None,
                unix_time_millis() + 60_000,
                true,
                Some(b"user=user"),
            )
            .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), waiting)
        .await
        .unwrap();
    let deleted = state.binding(&target).await.unwrap().unwrap();
    activator.delete_binding(&target).await.unwrap();
    assert!(state.binding(&target).await.unwrap().is_none());
    let next = activator
        .activate_with_parameters(
            &target,
            None,
            unix_time_millis() + 60_000,
            true,
            Some(b"user=user"),
        )
        .await
        .unwrap()
        .binding;
    assert_ne!(next.generation, deleted.generation);
    released.notify_one();
    let result = tokio::time::timeout(std::time::Duration::from_secs(5), pending)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(result, Err(Error::Conflict(_))), "{result:?}");
    assert_eq!(state.binding(&target).await.unwrap().unwrap(), next);
    let owners = platform.owners.lock().unwrap();
    assert!(
        !owners.contains(&format!("binding-{}", deleted.generation)),
        "late Ensure resurrected the deleted generation owner"
    );
    assert_eq!(
        *owners,
        BTreeSet::from([
            format!("binding-{}", other.generation),
            format!("binding-{}", next.generation)
        ])
    );
}

#[tokio::test]
async fn lost_initial_reply_then_terminal_create_defers_the_same_environment() {
    let platform = Arc::new(Platform::default());
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let activator = Arc::new(Activator::new(state.clone(), platform.clone()));
    let scope = scope("lost-initial-reply");
    *platform.publish_gate.lock().unwrap() = Some(Arc::new(tokio::sync::Notify::new()));
    let worker = activator.clone();
    let request_scope = scope.clone();
    let task = tokio::spawn(async move { create_workspace_binding(&worker, &request_scope).await });
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        platform.published.notified(),
    )
    .await
    .unwrap();
    let original = state.binding(&scope).await.unwrap().unwrap();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert!(!original.creation_attempts.values().any(|a| a.acknowledged));
    platform.remove_execution(&original.current.environment_id);
    let restarted = Activator::new(state.clone(), platform);
    assert!(matches!(
        restarted
            .activate_with_cache(
                &scope,
                Some(&original.generation),
                unix_time_millis() + 60_000,
                true,
            )
            .await,
        Err(Error::CreationDeferred { .. })
    ));
    let saved = state.binding(&scope).await.unwrap().unwrap();
    assert_eq!(saved.current, original.current);
    assert_eq!(saved.generation, original.generation);
    assert_eq!(saved.volumes, original.volumes);
    assert!(saved.secondary.is_none());
    assert_eq!(
        saved.creation_attempts[&original.current.environment_id].number,
        1
    );
}

async fn candidate_rebuild_backoff(cause: &str, peer_retry: bool) {
    let p = Arc::new(Platform::default());
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let a = Activator::new(state.clone(), p.clone());
    let s = scope("retry");
    let original = create_workspace_binding(&a, &s).await;
    p.remove_execution(&original.current.environment_id);
    let saved = state.prepare_paused_rebuild(&original).await.unwrap();
    let environment = saved.secondary.as_ref().unwrap().environment.clone();
    let candidate = environment.environment_id.clone();
    if cause == "acknowledged" {
        state
            .acknowledge_creation(&saved, &environment)
            .await
            .unwrap();
    } else if cause == "terminal" {
        p.terminated.lock().unwrap().insert(candidate.clone());
    } else {
        p.executions.lock().unwrap().insert(
            candidate.clone(),
            EnvironmentObservation {
                id: candidate.clone(),
                tenant: s.tenant.clone(),
                phase: EnvironmentPhase::Failed,
                ready: false,
                assignment_generation: None,
                creation_generation: None,
                runtime_id: None,
                message: None,
                failure: None,
            },
        );
    }
    let started = tokio::time::Instant::now();
    let attempts_before_success = if cause == "terminal" { 2 } else { 1 };
    for _ in 0..2 {
        let result = a
            .activate_with_cache(
                &s,
                Some(&original.generation),
                unix_time_millis() + 100,
                true,
            )
            .await;
        assert!(matches!(result, Err(Error::OutcomeUnknown(_))));
        assert_eq!(p.created_at.lock().unwrap().len(), attempts_before_success);
        assert!(!a
            .reconcile_binding(&s, unix_time_millis() + 1000)
            .await
            .unwrap());
        assert_eq!(p.created_at.lock().unwrap().len(), attempts_before_success);
    }
    let successor = state
        .binding(&s)
        .await
        .unwrap()
        .unwrap()
        .secondary
        .unwrap()
        .environment;
    assert_ne!(successor.environment_id, candidate);
    // A retains its retry clock; a peer can use the same durable successor immediately.
    let peer = Activator::new(state, p.clone());
    let retrying = if peer_retry { &peer } else { &a };
    let deadline = unix_time_millis() + if peer_retry { 1_000 } else { 60_000 };
    let (one, two) = tokio::join!(
        a.activate_with_cache(&s, Some(&original.generation), deadline, true),
        retrying.activate_with_cache(&s, Some(&original.generation), deadline, true),
    );
    let rebuilt = one.unwrap().binding;
    assert_eq!(rebuilt.current, two.unwrap().binding.current);
    assert_eq!(rebuilt.current, successor);
    assert_eq!(rebuilt.generation, original.generation);
    assert_eq!(rebuilt.volumes, original.volumes);
    assert_eq!(p.executions.lock().unwrap().len(), 1);
    assert_eq!(p.ensure_calls.load(Ordering::SeqCst), 1);
    let calls = p.created_at.lock().unwrap();
    assert_eq!(calls.len(), attempts_before_success + 1);
    let gap = *calls.last().unwrap() - started;
    if peer_retry {
        assert!(gap < std::time::Duration::from_secs(5), "{cause}: {gap:?}");
    } else {
        assert!(gap >= std::time::Duration::from_secs(5), "{cause}: {gap:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn rebuild_candidates_share_backoff_across_demand_and_reconciliation() {
    for cause in ["failed", "terminal", "acknowledged"] {
        candidate_rebuild_backoff(cause, false).await;
    }
}

#[tokio::test(start_paused = true)]
async fn peer_activator_retries_without_the_cleaning_process_backoff() {
    candidate_rebuild_backoff("failed", true).await;
}

async fn assert_rebuild_cleanup_backoff(cancel: bool) {
    use std::time::Duration;

    let platform = Arc::new(Platform::default());
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let activator = Activator::new(state.clone(), platform.clone());
    let scope = scope("retiring-backoff");
    let original = create_workspace_binding(&activator, &scope).await;
    platform.remove_execution(&original.current.environment_id);
    let prepared = state.prepare_paused_rebuild(&original).await.unwrap();
    let candidate = prepared.secondary.unwrap().environment.environment_id;
    platform.executions.lock().unwrap().insert(
        candidate.clone(),
        EnvironmentObservation {
            id: candidate.clone(),
            tenant: scope.tenant.clone(),
            phase: EnvironmentPhase::Failed,
            ready: false,
            assignment_generation: None,
            creation_generation: None,
            runtime_id: None,
            message: None,
            failure: None,
        },
    );
    let activate = || {
        activator.activate_with_cache(
            &scope,
            Some(&original.generation),
            unix_time_millis() + 500,
            true,
        )
    };
    if cancel {
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        *platform.delete_gate.lock().unwrap() = Some((candidate, entered.clone(), release));
        let (result, ()) = tokio::join!(
            activator.activate_with_cache(
                &scope,
                Some(&original.generation),
                unix_time_millis() + 6_000,
                true,
            ),
            async {
                entered.notified().await;
                tokio::time::advance(Duration::from_secs(7)).await;
            },
        );
        assert!(matches!(result, Err(Error::OutcomeUnknown(_))));
    } else {
        *platform.delete_unavailable.lock().unwrap() = Some(candidate);
        assert!(activate().await.is_err());
    }
    assert_eq!(platform.delete_calls.load(Ordering::SeqCst), 1);
    assert!(activate().await.is_err());
    let (one, two, background) = tokio::join!(
        activate(),
        activate(),
        activator.reconcile_binding(&scope, unix_time_millis() + 500),
    );
    assert!(one.is_err() && two.is_err());
    assert!(!background.unwrap());
    assert_eq!(platform.delete_calls.load(Ordering::SeqCst), 1);

    *platform.delete_unavailable.lock().unwrap() = None;
    tokio::time::advance(Duration::from_secs(5)).await;
    assert!(!activator
        .reconcile_binding(&scope, unix_time_millis() + 500)
        .await
        .unwrap());
    assert_eq!(platform.delete_calls.load(Ordering::SeqCst), 2);
    tokio::time::advance(Duration::from_secs(5)).await;
    let rebuilt = activate().await.unwrap().binding;
    assert_eq!(rebuilt.generation, original.generation);
    assert_eq!(rebuilt.volumes, original.volumes);
    assert_ne!(rebuilt.current, original.current);
    assert_eq!(platform.create_calls.load(Ordering::SeqCst), 2);
}

#[tokio::test(start_paused = true)]
async fn failed_rebuild_cleanup_backs_off_across_demand_and_background() {
    assert_rebuild_cleanup_backoff(false).await;
    assert_rebuild_cleanup_backoff(true).await;
}

#[tokio::test(start_paused = true)]
async fn ready_replacement_survives_old_environment_cleanup_failure() {
    let p = Arc::new(Platform::default());
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let a = Activator::new(state.clone(), p.clone());
    let s = scope("retire");
    let original = create_workspace_binding(&a, &s).await;
    p.remove_execution(&original.current.environment_id);
    *p.delete_unavailable.lock().unwrap() = Some(original.current.environment_id.clone());
    for _ in 0..2 {
        let result = a
            .activate_with_cache(
                &s,
                Some(&original.generation),
                unix_time_millis() + 60_000,
                true,
            )
            .await;
        let saved = state.binding(&s).await.unwrap().unwrap();
        assert_ne!(
            saved.current.environment_id,
            original.current.environment_id
        );
        assert!(
            p.executions
                .lock()
                .unwrap()
                .get(&saved.current.environment_id)
                .unwrap()
                .ready
        );
        assert!(result.is_ok());
        assert_eq!(
            saved.secondary.as_ref().unwrap().intent,
            adx_agent_core::SecondaryIntent::Retiring
        );
    }
    let before = state.binding(&s).await.unwrap().unwrap();
    *p.delete_unavailable.lock().unwrap() = None;
    let entered = Arc::new(tokio::sync::Notify::new());
    let released = Arc::new(tokio::sync::Notify::new());
    *p.delete_gate.lock().unwrap() = Some((
        original.current.environment_id.clone(),
        entered.clone(),
        released,
    ));
    let ready = a
        .activate_with_cache(
            &s,
            Some(&original.generation),
            unix_time_millis() + 100,
            true,
        )
        .await
        .unwrap();
    assert_eq!(ready.binding.current, before.current);
    assert!(
        p.delete_gate.lock().unwrap().is_some(),
        "Ready access must not enter old DELETE"
    );
    *p.delete_gate.lock().unwrap() = None;
    a.reconcile_binding(&s, unix_time_millis() + 60_000)
        .await
        .unwrap();
    let after = state.binding(&s).await.unwrap().unwrap();
    assert!(after.secondary.is_none());
    assert_eq!(after.current, before.current);
    assert!(
        p.executions
            .lock()
            .unwrap()
            .get(&after.current.environment_id)
            .unwrap()
            .ready
    );
}

#[tokio::test(start_paused = true)]
async fn scope_reconciliation_wait_obeys_deadline_without_blocking_other_bindings() {
    let p = Arc::new(Platform::default());
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let a = Arc::new(Activator::new(state.clone(), p.clone()));
    let s = scope("locked-retry");
    let original = create_workspace_binding(&a, &s).await;
    p.remove_execution(&original.current.environment_id);
    let saved = state.prepare_paused_rebuild(&original).await.unwrap();
    let candidate = saved.secondary.unwrap().environment.environment_id;
    p.executions.lock().unwrap().insert(
        candidate.clone(),
        EnvironmentObservation {
            id: candidate.clone(),
            tenant: s.tenant.clone(),
            phase: EnvironmentPhase::Failed,
            ready: false,
            assignment_generation: None,
            creation_generation: None,
            runtime_id: None,
            message: None,
            failure: None,
        },
    );
    let entered = Arc::new(tokio::sync::Notify::new());
    let released = Arc::new(tokio::sync::Notify::new());
    *p.delete_gate.lock().unwrap() = Some((candidate, entered.clone(), released.clone()));
    let notified = entered.notified();
    tokio::pin!(notified);
    notified.as_mut().enable();
    let blocked = tokio::spawn({
        let a = a.clone();
        let s = s.clone();
        async move { a.reconcile_binding(&s, unix_time_millis() + 60_000).await }
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), notified)
        .await
        .expect("reconciliation did not reach the candidate DELETE barrier");
    let started = tokio::time::Instant::now();
    let request = a
        .activate_with_cache(
            &s,
            Some(&original.generation),
            unix_time_millis() + 100,
            true,
        )
        .await;
    assert!(matches!(request, Err(Error::OutcomeUnknown(_))));
    assert!(started.elapsed() <= std::time::Duration::from_millis(100));
    let other = scope("unrelated-retry");
    create_workspace_binding(&a, &other).await;
    assert!(!blocked.is_finished());
    released.notify_one();
    assert!(!blocked.await.unwrap().unwrap());
}

#[tokio::test(start_paused = true)]
async fn preparing_waiter_reuses_promoted_current_while_background_delete_is_blocked() {
    let p = Arc::new(Platform::default());
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let a = Arc::new(Activator::new(state.clone(), p.clone()));
    let s = scope("promotion-waiter");
    let original = create_workspace_binding(&a, &s).await;
    p.remove_execution(&original.current.environment_id);
    let saved = state.prepare_paused_rebuild(&original).await.unwrap();
    let candidate = saved.secondary.unwrap().environment.environment_id;
    let entered = Arc::new(tokio::sync::Notify::new());
    let released = Arc::new(tokio::sync::Notify::new());
    *p.get_gate.lock().unwrap() = Some((candidate, entered.clone(), released.clone()));
    let cleanup_entered = Arc::new(tokio::sync::Notify::new());
    let cleanup_released = Arc::new(tokio::sync::Notify::new());
    *p.delete_gate.lock().unwrap() = Some((
        original.current.environment_id.clone(),
        cleanup_entered.clone(),
        cleanup_released.clone(),
    ));
    let notified = entered.notified();
    tokio::pin!(notified);
    notified.as_mut().enable();
    let first = tokio::spawn({
        let a = a.clone();
        let s = s.clone();
        let generation = original.generation.clone();
        async move {
            a.activate_with_cache(&s, Some(&generation), unix_time_millis() + 60_000, true)
                .await
        }
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), notified)
        .await
        .expect("reconstruction did not reach the candidate GET barrier");
    let mut cleanup = Box::pin({
        let a = a.clone();
        let s = s.clone();
        async move { a.reconcile_binding(&s, unix_time_millis() + 60_000).await }
    });
    std::future::poll_fn(|cx| {
        assert!(std::future::Future::poll(cleanup.as_mut(), cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    let cleanup = tokio::spawn(cleanup);
    let mut second = Box::pin(a.activate_with_cache(
        &s,
        Some(&original.generation),
        unix_time_millis() + 60_000,
        true,
    ));
    // A is blocked inside Platform GET while holding the scope lock. Poll B
    // through its ready MemoryRepository reads until it waits on that lock.
    std::future::poll_fn(|cx| {
        assert!(std::future::Future::poll(second.as_mut(), cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    let deleting = cleanup_entered.notified();
    tokio::pin!(deleting);
    deleting.as_mut().enable();
    released.notify_one();
    tokio::time::timeout(std::time::Duration::from_secs(5), deleting)
        .await
        .expect("background did not reach old DELETE barrier");
    let (first, second) = tokio::time::timeout(std::time::Duration::from_millis(500), async {
        tokio::join!(first, second)
    })
    .await
    .expect("Ready requests entered the blocked old DELETE");
    assert_eq!(
        first.unwrap().unwrap().binding.current,
        second.unwrap().binding.current
    );
    assert!(!cleanup.is_finished());
    cleanup_released.notify_one();
    cleanup.await.unwrap().unwrap();
}
