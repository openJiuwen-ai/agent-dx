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
    sync::{Arc, Mutex},
};

#[derive(Default)]
struct Platform {
    owners: Mutex<BTreeSet<String>>,
    executions: Mutex<BTreeMap<String, EnvironmentObservation>>,
    fail_create: std::sync::atomic::AtomicBool,
    golden_ready: std::sync::atomic::AtomicBool,
    snapshot_owners: Mutex<BTreeSet<String>>,
    protect_snapshot: std::sync::atomic::AtomicBool,
    acquire_gate: Mutex<Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>>,
    retain_gate: Mutex<Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>>,
    ensure_error: Mutex<Option<EnvironmentError>>,
    get_error: Mutex<Option<EnvironmentError>>,
    ensure_calls: std::sync::atomic::AtomicUsize,
    create_calls: std::sync::atomic::AtomicUsize,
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
        Ok(self.golden_ready.load(std::sync::atomic::Ordering::SeqCst))
    }
    async fn snapshot_revision(&self, _: &str, _: &str) -> Result<u64, EnvironmentError> {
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
                if self
                    .protect_snapshot
                    .load(std::sync::atomic::Ordering::SeqCst)
                {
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

    async fn retain_volume(
        &self,
        _: &str,
        owner: &str,
        spec: &VolumeSpec,
        uid: &str,
    ) -> Result<(), EnvironmentError> {
        assert_eq!(spec.id, "workspace-user");
        if let Some(error) = self.ensure_error.lock().unwrap().clone() {
            return Err(error);
        }
        assert_eq!(uid, "fixed-uid");
        let gate = self.retain_gate.lock().unwrap().take();
        if let Some((entered, released)) = gate {
            entered.notify_one();
            released.notified().await;
        }
        self.owners.lock().unwrap().insert(owner.into());
        Ok(())
    }

    async fn ensure_volume(
        &self,
        _: &str,
        owner: &str,
        spec: &VolumeSpec,
    ) -> Result<VolumeRef, EnvironmentError> {
        self.ensure_calls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if let Some(error) = self.ensure_error.lock().unwrap().clone() {
            return Err(error);
        }
        assert_eq!(spec.id, "workspace-user");
        self.owners.lock().unwrap().insert(owner.into());
        Ok(VolumeRef {
            id: spec.id.clone(),
            uid: "fixed-uid".into(),
        })
    }
    async fn release_volumes(&self, _: &str, owner: &str) -> Result<(), EnvironmentError> {
        self.owners.lock().unwrap().remove(owner);
        Ok(())
    }
    async fn create(
        &self,
        request: &CreateEnvironment,
    ) -> Result<EnvironmentObservation, EnvironmentError> {
        self.create_calls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if self.terminated.lock().unwrap().contains(&request.id) {
            if let Some(error) = self.terminated_error.lock().unwrap().clone() {
                return Err(error);
            }
            return Err(EnvironmentError::Conflict(
                adx_error::CREATE_TERMINAL_MESSAGE.into(),
            ));
        }
        assert!(self.owners.lock().unwrap().contains(&request.id));
        assert_eq!(
            request.execution.mounts[0].volume_uid.as_deref(),
            Some("fixed-uid")
        );
        if self.fail_create.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(EnvironmentError::Unavailable(
                "coordinator restarting".into(),
            ));
        }
        let record = EnvironmentObservation {
            id: request.id.clone(),
            tenant: request.tenant.clone(),
            phase: EnvironmentPhase::Running,
            ready: true,
            runtime_id: None,
            message: None,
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
        Ok(self.executions.lock().unwrap().get(id).cloned())
    }
    async fn delete(&self, _: &str, id: &str) -> Result<EnvironmentObservation, EnvironmentError> {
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
        ids.push(binding.current.environment_id);
    }
    assert_eq!(platform.owners.lock().unwrap().len(), 4);
    b.delete_binding(&scope("a")).await.unwrap();
    assert!(platform.owners.lock().unwrap().contains(&ids[1]));
    assert_eq!(platform.owners.lock().unwrap().len(), 2);
    b.delete_binding(&scope("b")).await.unwrap();
    assert!(platform.owners.lock().unwrap().is_empty());
}
#[tokio::test(start_paused = true)]
async fn activation_deadline_keeps_binding_volume_association_until_explicit_deletion() {
    let platform = Arc::new(Platform::default());
    platform
        .fail_create
        .store(true, std::sync::atomic::Ordering::SeqCst);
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
        .contains(&binding.current.environment_id));
    for phase in [EnvironmentPhase::Creating, EnvironmentPhase::Failed] {
        platform.executions.lock().unwrap().insert(
            binding.current.environment_id.clone(),
            EnvironmentObservation {
                id: binding.current.environment_id.clone(),
                tenant: "tenant".into(),
                phase,
                ready: false,
                runtime_id: None,
                message: None,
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
    platform
        .fail_create
        .store(false, std::sync::atomic::Ordering::SeqCst);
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
        assert_eq!(
            platform
                .ensure_calls
                .load(std::sync::atomic::Ordering::SeqCst),
            1
        );
        assert_eq!(started.elapsed(), std::time::Duration::ZERO);
        assert!(platform.executions.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn alias_upgrade_preserves_volume_uid_and_releases_only_the_retired_owner() {
    alias_upgrade_volume_ownership().await;
}

async fn alias_upgrade_volume_ownership() {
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
        platform.owners.lock().unwrap().len(),
        3,
        "new owner must exist before old release"
    );
    activator
        .reconcile_binding(&scope, adx_agent_core::unix_time_millis() + 120_000)
        .await
        .unwrap();
    let mut expected = BTreeSet::from([switched.current.environment_id]);
    expected.insert(format!("binding-{}", switched.generation));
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

    let a = Activator::new(state.clone(), platform.clone());
    let b = Activator::new(state.clone(), platform.clone());
    let enrolled = original.clone();
    platform.remove_execution(&original.current.environment_id);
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
    let (left, right) = tokio::join!(
        a.activate_with_cache(
            &scope,
            Some(&original.generation),
            unix_time_millis() + 60_000,
            false
        ),
        b.activate_with_cache(
            &scope,
            Some(&original.generation),
            unix_time_millis() + 60_000,
            false
        )
    );
    let left = left.unwrap().binding;
    let right = right.unwrap().binding;
    assert_eq!(left.current.environment_id, right.current.environment_id);
    assert_ne!(left.current.environment_id, original.current.environment_id);
    assert_eq!(left.generation, original.generation);
    assert_eq!(left.current.version, original.current.version);
    assert_eq!(left.volumes, original.volumes);
    assert_eq!(platform.executions.lock().unwrap().len(), 1);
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
    let a = Activator::new(
        AgentState::new(Arc::new(MemoryRepository::default())),
        platform.clone(),
    );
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
    let mut request = adx_agent_core::activator::ResolveRequest {
        activation: adx_agent_core::activator::ActivationRequest {
            scope: scope.clone(),
            expected_generation: Some(original.generation.clone()),
            bypass_cache: true,
            parameters: None,
            reuse_subject_binding: false,
        },
        service: adx_agent_core::activator::ServiceSelector {
            protocol: Protocol::Http,
            port: None,
        },
    };
    let creates = platform
        .create_calls
        .load(std::sync::atomic::Ordering::SeqCst);
    request.service.port = Some(8081);
    let invalid = a.resolve(&request, unix_time_millis() + 60_000).await;
    assert!(matches!(invalid, Err(Error::Invalid(_))), "{invalid:?}");
    assert_eq!(a.binding(&scope).await.unwrap(), original);
    assert!(platform.executions.lock().unwrap().is_empty());
    assert_eq!(
        platform
            .create_calls
            .load(std::sync::atomic::Ordering::SeqCst),
        creates
    );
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
    assert_eq!(rebuilt.parameters, original.parameters);
    assert_eq!(rebuilt.volumes, original.volumes);
    assert_eq!(platform.executions.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn missing_fixed_volume_prevents_reconstruction_without_empty_replacement() {
    let platform = Arc::new(Platform::default());
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let activator = Activator::new(state.clone(), platform.clone());
    let scope = scope("missing-volume");
    let original = create_workspace_binding(&activator, &scope).await;
    platform.remove_execution(&original.current.environment_id);
    *platform.ensure_error.lock().unwrap() = Some(EnvironmentError::NotFound);
    let ensures = platform
        .ensure_calls
        .load(std::sync::atomic::Ordering::SeqCst);
    assert!(activator
        .activate_with_cache(
            &scope,
            Some(&original.generation),
            unix_time_millis() + 60_000,
            true
        )
        .await
        .is_err());
    let pending = state.binding(&scope).await.unwrap().unwrap();
    assert_eq!(pending.volumes, original.volumes);
    assert_eq!(
        pending.current.environment_id,
        original.current.environment_id
    );
    assert!(pending.secondary.is_some());
    assert!(platform.executions.lock().unwrap().is_empty());
    assert_eq!(
        platform
            .ensure_calls
            .load(std::sync::atomic::Ordering::SeqCst),
        ensures
    );
}

#[tokio::test]
async fn lost_candidate_reply_reuses_frozen_startup_after_restart() {
    for golden in [false, true] {
        lost_candidate_reply(golden).await;
    }
}

async fn lost_candidate_reply(fixed_golden: bool) {
    use adx_agent_core::alias::{AliasConfig, VersionWeight};
    let platform = Arc::new(Platform::default());
    let repo = Arc::new(MemoryRepository::default());
    let state = AgentState::new(repo.clone());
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
            Some(b"user=user"),
        )
        .await
        .unwrap()
        .binding;
    {
        let mut two = template();
        two.version = "2".into();
        two.image = "image:2".into();
        activator
            .publish("tenant", &TemplateDraft::from(&two))
            .await
            .unwrap();
        // The version has a valid Golden, initially unavailable, so B fixes image startup.
        use adx_agent_store::{Check, Key, Put, Record, Repository, Transaction};
        use sha2::{Digest, Sha256};
        two.auto_prepare_snapshot = true;
        let digest = Sha256::digest(
            serde_json::to_vec(&(
                prewarm::TEMPLATE_HANDOFF_VERSION,
                ExecutionSpec::from(&two),
                &two.volumes,
            ))
            .unwrap(),
        );
        let recipe = prewarm::PrewarmRecipe {
            snapshot_id: "golden-two".into(),
            image_digest: None,
            restore_profile_digest: format!("sha256:{digest:x}"),
            handoff_contract_version: prewarm::TEMPLATE_HANDOFF_VERSION.into(),
            restore_env: Default::default(),
        };
        let key = Key::new("template", &["tenant", "app", "2"]).unwrap();
        let saved = repo.get(&key).await.unwrap().unwrap();
        let result = Key::new("snapshot-preparation-result", &["tenant", "app", "2"]).unwrap();
        assert!(repo
            .commit(
                &Transaction::new(
                    vec![
                        Check {
                            key: key.clone(),
                            expected: Some(saved.revision)
                        },
                        Check {
                            key: result.clone(),
                            expected: None
                        }
                    ],
                    vec![
                        Put {
                            key,
                            record: Record::new(&two).unwrap()
                        },
                        Put {
                            key: result,
                            record: Record::new(
                                &serde_json::json!({"status":{"status":"ready"},"recipe":recipe})
                            )
                            .unwrap()
                        }
                    ]
                )
                .unwrap()
            )
            .await
            .unwrap());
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
    platform
        .golden_ready
        .store(fixed_golden, std::sync::atomic::Ordering::SeqCst);
    *platform.publish_gate.lock().unwrap() = Some(Arc::new(tokio::sync::Notify::new()));
    let published = platform.published.notified();
    tokio::pin!(published);
    published.as_mut().enable();
    let first_scope = scope.clone();
    let first = tokio::spawn(async move {
        activator
            .reconcile_binding(&first_scope, unix_time_millis() + 120_000)
            .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), published)
        .await
        .unwrap();
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());
    let pending = state.binding(&scope).await.unwrap().unwrap();
    let candidate = pending.secondary.as_ref().unwrap().environment.clone();
    assert!(platform
        .executions
        .lock()
        .unwrap()
        .contains_key(&candidate.environment_id));
    platform.remove_execution(&candidate.environment_id);
    platform
        .golden_ready
        .store(!fixed_golden, std::sync::atomic::Ordering::SeqCst);
    let restarted = Activator::new(state.clone(), platform.clone());

    let reserved_id = if fixed_golden {
        assert_eq!(candidate.snapshot_id.as_deref(), Some("golden-two"));
        platform
            .protect_snapshot
            .store(true, std::sync::atomic::Ordering::SeqCst);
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
    restarted
        .reconcile_binding(&scope, unix_time_millis() + 120_000)
        .await
        .unwrap();
    assert_eq!(platform.executions.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn acknowledged_current_rebuilds_after_restart_without_creation_receipt() {
    let platform = Arc::new(Platform::default());
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let first = Activator::new(state.clone(), platform.clone());
    let scope = scope("ack-without-receipt");
    let original = create_workspace_binding(&first, &scope).await;
    platform.remove_execution(&original.current.environment_id);
    *platform.terminated_error.lock().unwrap() = Some(EnvironmentError::Conflict(
        "creation receipt unavailable".into(),
    ));
    let restarted = Activator::new(state, platform.clone());
    let rebuilt = restarted
        .activate_with_cache(
            &scope,
            Some(&original.generation),
            unix_time_millis() + 60_000,
            true,
        )
        .await
        .unwrap()
        .binding;
    assert_ne!(
        rebuilt.current.environment_id,
        original.current.environment_id
    );
    assert_eq!(rebuilt.generation, original.generation);
    assert_eq!(rebuilt.current.version, original.current.version);
    assert_eq!(rebuilt.parameters, original.parameters);
    assert_eq!(rebuilt.volumes, original.volumes);
    assert_eq!(platform.executions.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn late_retain_after_binding_deletion_releases_only_the_deleted_generation() {
    let platform = Arc::new(Platform::default());
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let activator = Arc::new(Activator::new(state.clone(), platform.clone()));
    let other = create_workspace_binding(&activator, &scope("other-owner")).await;
    let target = scope("late-retain");
    let entered = Arc::new(tokio::sync::Notify::new());
    let released = Arc::new(tokio::sync::Notify::new());
    *platform.retain_gate.lock().unwrap() = Some((entered.clone(), released.clone()));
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
        "late retain resurrected the deleted generation owner"
    );
    assert_eq!(
        *owners,
        BTreeSet::from([
            format!("binding-{}", other.generation),
            other.current.environment_id,
            format!("binding-{}", next.generation),
            next.current.environment_id
        ])
    );
}
