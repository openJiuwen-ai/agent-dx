use adx_activator::{Activator, Error};
use adx_agent_core::{environment::*, *};
use adx_agent_store::{AgentState, Key, MemoryRepository, PreparedTemplate, Repository};
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

#[derive(Default)]
struct Platform {
    observations: Mutex<HashMap<(String, String), EnvironmentObservation>>,
    images: Mutex<Vec<String>>,
    validations: AtomicUsize,
    lose_create_response: AtomicBool,
    lose_delete_response: AtomicBool,
    pause_blocks: AtomicBool,
    pause_count: std::sync::atomic::AtomicU32,
    // When set, `get` for this Environment id sleeps `delay` before replying. Used to let the
    // reconciliation deadline expire between activate_environment and the checkpoint decision.
    slow_get: Mutex<Option<(String, Duration)>>,
    create_entered: tokio::sync::Notify,
    create_gate: Mutex<Option<Arc<tokio::sync::Notify>>>,
}
#[async_trait::async_trait]
impl Environment for Platform {
    fn validate_execution(&self, execution: &ExecutionSpec) -> Result<(), EnvironmentError> {
        self.validations.fetch_add(1, Ordering::SeqCst);
        execution.validate().map_err(EnvironmentError::Invalid)
    }

    async fn create(
        &self,
        r: &CreateEnvironment,
    ) -> Result<EnvironmentObservation, EnvironmentError> {
        self.images.lock().unwrap().push(r.execution.image.clone());
        let gate = self.create_gate.lock().unwrap().take();
        if let Some(gate) = gate {
            self.create_entered.notify_one();
            gate.notified().await;
        }
        let observed = self
            .observations
            .lock()
            .unwrap()
            .entry((r.tenant.clone(), r.id.clone()))
            .or_insert_with(|| EnvironmentObservation {
                id: r.id.clone(),
                tenant: r.tenant.clone(),
                phase: EnvironmentPhase::Running,
                ready: true,
                runtime_id: Some("runtime".into()),
                message: None,
            })
            .clone();
        if self.lose_create_response.swap(false, Ordering::SeqCst) {
            return Err(EnvironmentError::OutcomeUnknown("response lost".into()));
        }
        Ok(observed)
    }
    async fn get(
        &self,
        tenant: &str,
        id: &str,
    ) -> Result<Option<EnvironmentObservation>, EnvironmentError> {
        let slow = self.slow_get.lock().unwrap().clone();
        if let Some((slow_id, delay)) = slow {
            if id == slow_id {
                tokio::time::sleep(delay).await;
            }
        }
        Ok(self
            .observations
            .lock()
            .unwrap()
            .get(&(tenant.into(), id.into()))
            .cloned())
    }
    async fn delete(
        &self,
        tenant: &str,
        id: &str,
    ) -> Result<EnvironmentObservation, EnvironmentError> {
        if self.lose_delete_response.swap(false, Ordering::SeqCst) {
            return Err(EnvironmentError::OutcomeUnknown(
                "delete response lost".into(),
            ));
        }
        let mut values = self.observations.lock().unwrap();
        let value = values
            .get_mut(&(tenant.into(), id.into()))
            .ok_or(EnvironmentError::NotFound)?;
        value.phase = EnvironmentPhase::Deleted;
        value.ready = false;
        Ok(value.clone())
    }
    async fn pause(
        &self,
        tenant: &str,
        id: &str,
        _timeout_seconds: u64,
    ) -> Result<EnvironmentObservation, EnvironmentError> {
        self.pause_count
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if self.pause_blocks.load(Ordering::SeqCst) {
            // Capture is in flight and never completes within this step; the caller's
            // step budget drops the call so the next pass re-queries the same ID.
            std::future::pending::<()>().await;
        }
        let mut values = self.observations.lock().unwrap();
        let value = values
            .get_mut(&(tenant.into(), id.into()))
            .ok_or(EnvironmentError::NotFound)?;
        value.phase = EnvironmentPhase::Paused;
        value.ready = false;
        Ok(value.clone())
    }
}
fn template() -> TemplateVersion {
    serde_json::from_value(serde_json::json!({"name":"app","version":"1","image":"app:1","isolation_runtime":"runc","resources":{"cpu_millis":1000,"memory_mib":512},"service":[{"protocol":"http","port":8080}]})).unwrap()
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
async fn activation_uses_only_the_image_saved_at_publication() {
    let store = Arc::new(MemoryRepository::default());
    let state = AgentState::new(store.clone());
    let draft = TemplateDraft::from(&template());
    let pinned = format!("registry.example/app@sha256:{}", "a".repeat(64));
    let old = state.publish("tenant", &draft).await.unwrap();
    let new = state
        .publish_with_preparation(
            PreparedTemplate::new("tenant", &draft).unwrap(),
            Some(&pinned),
            None,
            Some("publish-image"),
        )
        .await
        .unwrap();
    let replayed = state
        .publish_with_preparation(
            PreparedTemplate::new("tenant", &draft).unwrap(),
            None,
            None,
            Some("publish-image"),
        )
        .await
        .unwrap();
    assert_eq!(replayed, new);
    let platform = Arc::new(Platform::default());
    let activator = Activator::new(AgentState::new(store.clone()), platform.clone());
    for (version, expected) in [(old.version, None), (new.version, Some(pinned.as_str()))] {
        let key = Key::new("template", &["tenant", "app", &version]).unwrap();
        let saved = store.get(&key).await.unwrap().unwrap();
        assert_eq!(saved.value["image"], draft.image);
        assert_eq!(
            saved
                .value
                .get("execution_image")
                .and_then(serde_json::Value::as_str),
            expected
        );
        let public = activator.template("tenant", "app", &version).await.unwrap();
        assert_eq!(
            serde_json::to_value(&public).unwrap(),
            serde_json::to_value(draft.with_version(version.clone())).unwrap()
        );
        assert_eq!(public, draft.with_version(version.clone()));
        let mut binding = scope("image");
        binding.template_ref = TemplateRef::Version(version);
        activator
            .activate(&binding, None, adx_agent_core::unix_time_millis() + 60_000)
            .await
            .unwrap();
    }
    assert_eq!(*platform.images.lock().unwrap(), [draft.image, pinned]);
}

#[tokio::test]
async fn start_mode_distinguishes_cold_warm_cache_and_resume() {
    use adx_agent_core::activator::{ActivationKind, ResolveRequest};
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let platform = Arc::new(Platform::default());
    let activator = Activator::new(state.clone(), platform.clone());
    activator
        .publish("tenant", &TemplateDraft::from(&template()))
        .await
        .unwrap();
    let scope = scope("mode");
    let deadline = adx_agent_core::unix_time_millis() + 60_000;
    let selector = adx_agent_core::activator::ServiceSelector {
        protocol: Protocol::Http,
        port: None,
    };
    let request = |bypass_cache: bool, generation: Option<String>| ResolveRequest {
        activation: adx_agent_core::activator::ActivationRequest {
            scope: scope.clone(),
            expected_generation: generation,
            bypass_cache,
            parameters: None,
            reuse_subject_binding: false,
        },
        service: selector,
    };

    assert_eq!(
        activator
            .resolve(&request(false, None), deadline)
            .await
            .unwrap()
            .activation,
        ActivationKind::Cold
    );
    assert_eq!(
        activator
            .resolve(&request(false, None), deadline)
            .await
            .unwrap()
            .activation,
        ActivationKind::BindingReuse
    );
    let binding = activator.binding(&scope).await.unwrap();
    // 缓存未命中但执行仍然运行：仍是 warm reuse。
    assert_eq!(
        activator
            .resolve(&request(true, Some(binding.generation.clone())), deadline)
            .await
            .unwrap()
            .activation,
        ActivationKind::BindingReuse
    );
    platform
        .pause("tenant", &binding.current.environment_id, 30)
        .await
        .unwrap();
    assert_eq!(
        activator
            .resolve(&request(true, Some(binding.generation)), deadline)
            .await
            .unwrap()
            .activation,
        ActivationKind::Resumed
    );
}

#[tokio::test]
async fn publication_validates_metadata_before_execution() {
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let platform = Arc::new(Platform::default());
    let activator = Activator::new(state, platform.clone());
    let draft = TemplateDraft::from(&template());
    let mut invalid = draft.clone();
    invalid.name.clear();
    assert!(activator.publish("tenant", &invalid).await.is_err());
    assert!(activator.publish("", &draft).await.is_err());
    assert_eq!(platform.validations.load(Ordering::SeqCst), 0);
    activator.publish("tenant", &draft).await.unwrap();
    assert_eq!(platform.validations.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn replicas_and_unknown_outcomes_keep_the_committed_identity() {
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let platform = Arc::new(Platform::default());
    let a = Activator::new(state.clone(), platform.clone());
    let b = Activator::new(state.clone(), platform.clone());
    a.publish("tenant", &adx_agent_core::TemplateDraft::from(&template()))
        .await
        .unwrap();
    platform.lose_create_response.store(true, Ordering::SeqCst);
    a.activate(
        &scope("e"),
        None,
        adx_agent_core::unix_time_millis() + 60_000,
    )
    .await
    .expect("query and retry within the original activation deadline");
    let original = a.binding(&scope("e")).await.unwrap();
    let e = scope("e");
    let (x, y) = tokio::join!(
        a.activate(&e, None, adx_agent_core::unix_time_millis() + 60_000),
        b.activate(&e, None, adx_agent_core::unix_time_millis() + 60_000)
    );
    assert_eq!(x.unwrap(), y.unwrap());
    assert_eq!(b.binding(&scope("e")).await.unwrap(), original);
    assert_eq!(platform.observations.lock().unwrap().len(), 1);
    platform.lose_delete_response.store(true, Ordering::SeqCst);
    assert!(matches!(
        b.delete_binding(&scope("e")).await,
        Err(Error::OutcomeUnknown(_))
    ));
    assert!(matches!(
        a.activate_with_cache(
            &scope("e"),
            None,
            adx_agent_core::unix_time_millis() + 60_000,
            true,
        )
        .await,
        Err(Error::Conflict(_))
    ));
    a.delete_binding(&scope("e")).await.unwrap();
    let fresh = b
        .activate(
            &scope("e"),
            None,
            adx_agent_core::unix_time_millis() + 60_000,
        )
        .await
        .unwrap()
        .binding;
    assert_ne!(
        fresh.current.environment_id,
        original.current.environment_id
    );
    assert_eq!(
        a.activate(
            &scope("e"),
            None,
            adx_agent_core::unix_time_millis() + 60_000
        )
        .await
        .unwrap()
        .binding,
        fresh
    );
}
#[tokio::test]
async fn independent_bindings_and_platform_readiness() {
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let platform = Arc::new(Platform::default());
    let service = Activator::new(state.clone(), platform.clone());
    service
        .publish("tenant", &adx_agent_core::TemplateDraft::from(&template()))
        .await
        .unwrap();
    let sa = scope("a");
    let sb = scope("b");
    let (a, b) = tokio::join!(
        service.activate(&sa, None, adx_agent_core::unix_time_millis() + 60_000),
        service.activate(&sb, None, adx_agent_core::unix_time_millis() + 60_000)
    );
    let x = a.unwrap().binding;
    let y = b.unwrap().binding;
    assert_ne!(x.current.environment_id, y.current.environment_id);
    platform
        .observations
        .lock()
        .unwrap()
        .get_mut(&(x.scope.tenant.clone(), x.current.environment_id.clone()))
        .unwrap()
        .ready = false;
    assert!(matches!(
        service
            .activate_with_cache(
                &scope("a"),
                None,
                adx_agent_core::unix_time_millis() + 60_000,
                true,
            )
            .await,
        Err(Error::NotReady(_))
    ));
    assert_eq!(service.binding(&scope("a")).await.unwrap(), x);
    let other = Scope {
        tenant: "other".into(),
        ..scope("a")
    };
    assert!(matches!(
        service
            .activate(&other, None, adx_agent_core::unix_time_millis() + 60_000)
            .await,
        Err(Error::NotFound)
    ));
}

#[tokio::test]
async fn first_traffic_creates_one_binding_across_activators() {
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let platform = Arc::new(Platform::default());
    let a = Activator::new(state.clone(), platform.clone());
    let b = Activator::new(state.clone(), platform.clone());
    a.publish("tenant", &adx_agent_core::TemplateDraft::from(&template()))
        .await
        .unwrap();
    let scope = scope("traffic");
    let (left, right) = tokio::join!(
        a.activate(&scope, None, adx_agent_core::unix_time_millis() + 60_000),
        b.activate(&scope, None, adx_agent_core::unix_time_millis() + 60_000)
    );
    let first = left.unwrap();
    assert_eq!(first, right.unwrap());
    assert_eq!(platform.observations.lock().unwrap().len(), 1);
    a.delete_binding(&scope).await.unwrap();
    let recreated = b
        .activate_with_cache(
            &scope,
            None,
            adx_agent_core::unix_time_millis() + 60_000,
            true,
        )
        .await
        .unwrap();
    assert_ne!(first.binding.generation, recreated.binding.generation);
}

#[tokio::test]
async fn delayed_retry_cannot_recreate_or_select_another_generation() {
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let platform = Arc::new(Platform::default());
    let activator = Activator::new(state, platform.clone());
    activator
        .publish("tenant", &adx_agent_core::TemplateDraft::from(&template()))
        .await
        .unwrap();
    let scope = scope("retry");
    let first = activator
        .activate(&scope, None, adx_agent_core::unix_time_millis() + 60_000)
        .await
        .unwrap();
    activator.delete_binding(&scope).await.unwrap();
    assert!(matches!(
        activator
            .activate(
                &scope,
                Some(&first.binding.generation),
                adx_agent_core::unix_time_millis() + 60_000
            )
            .await,
        Err(Error::Conflict(_))
    ));
    assert!(matches!(
        activator.binding(&scope).await,
        Err(Error::NotFound)
    ));
    let fresh = activator
        .activate(&scope, None, adx_agent_core::unix_time_millis() + 60_000)
        .await
        .unwrap();
    assert!(matches!(
        activator
            .activate(
                &scope,
                Some(&first.binding.generation),
                adx_agent_core::unix_time_millis() + 60_000
            )
            .await,
        Err(Error::Conflict(_))
    ));
    assert_eq!(
        activator
            .activate(
                &scope,
                Some(&fresh.binding.generation),
                adx_agent_core::unix_time_millis() + 60_000
            )
            .await
            .unwrap(),
        fresh
    );
    assert_eq!(platform.observations.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn deleting_absent_environment_removes_binding_and_allows_new_generation() {
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let platform = Arc::new(Platform::default());
    let service = Activator::new(state.clone(), platform.clone());
    service
        .publish("tenant", &adx_agent_core::TemplateDraft::from(&template()))
        .await
        .unwrap();
    let scope = scope("missing");
    let old = service
        .activate(&scope, None, adx_agent_core::unix_time_millis() + 60_000)
        .await
        .unwrap()
        .binding;
    platform
        .observations
        .lock()
        .unwrap()
        .remove(&(scope.tenant.clone(), old.current.environment_id.clone()));
    service.delete_binding(&scope).await.unwrap();
    assert!(matches!(
        service.binding(&scope).await,
        Err(Error::NotFound)
    ));
    let fresh = service
        .activate(&scope, None, adx_agent_core::unix_time_millis() + 60_000)
        .await
        .unwrap()
        .binding;
    assert_ne!(fresh.generation, old.generation);
    assert_ne!(fresh.current.environment_id, old.current.environment_id);
}

#[tokio::test]
async fn dormant_bindings_resolve_after_cache_loss_without_recreating_or_waking() {
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let platform = Arc::new(Platform::default());
    let service = Activator::new(state.clone(), platform.clone());
    service
        .publish("tenant", &adx_agent_core::TemplateDraft::from(&template()))
        .await
        .unwrap();
    let scope = scope("sleep");
    let original = service
        .activate(&scope, None, unix_time_millis() + 60_000)
        .await
        .unwrap();
    for phase in ["pausing", "paused", "resuming"] {
        let observation: EnvironmentObservation = serde_json::from_value(serde_json::json!({
            "id":original.binding.current.environment_id, "tenant":"tenant", "phase":phase,
            "ready":false, "runtime_id":null, "message":null
        }))
        .unwrap();
        platform.observations.lock().unwrap().insert(
            (
                "tenant".into(),
                original.binding.current.environment_id.clone(),
            ),
            observation.clone(),
        );
        let cold = Activator::new(state.clone(), platform.clone());
        let target = cold
            .activate(
                &scope,
                Some(&original.binding.generation),
                unix_time_millis() + 60_000,
            )
            .await
            .unwrap();
        assert_eq!(target, original);
        let rows = platform.observations.lock().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows.values().next().unwrap(), &observation);
    }
}

#[tokio::test]
async fn late_activation_after_binding_deletion_cleans_only_the_old_environment() {
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let platform = Arc::new(Platform::default());
    let a = Arc::new(Activator::new(state.clone(), platform.clone()));
    let b = Activator::new(state.clone(), platform.clone());
    a.publish("tenant", &adx_agent_core::TemplateDraft::from(&template()))
        .await
        .unwrap();
    let gate = Arc::new(tokio::sync::Notify::new());
    *platform.create_gate.lock().unwrap() = Some(gate.clone());
    let pending = {
        let a = a.clone();
        tokio::spawn(async move {
            a.activate(&scope("racing"), None, unix_time_millis() + 60_000)
                .await
        })
    };
    platform.create_entered.notified().await;
    let old = b.binding(&scope("racing")).await.unwrap();
    b.delete_binding(&scope("racing")).await.unwrap();
    let fresh = b
        .activate(&scope("racing"), None, unix_time_millis() + 60_000)
        .await
        .unwrap()
        .binding;
    gate.notify_one();
    assert!(pending.await.unwrap().is_err());
    let observations = platform.observations.lock().unwrap();
    assert_eq!(
        observations[&("tenant".into(), old.current.environment_id)].phase,
        EnvironmentPhase::Deleted
    );
    assert_eq!(
        observations[&("tenant".into(), fresh.current.environment_id)].phase,
        EnvironmentPhase::Running
    );
}

#[tokio::test]
async fn alias_switch_keeps_logical_identity_and_restart_finishes_retirement() {
    use adx_agent_core::alias::{AliasConfig, VersionWeight};
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let platform = Arc::new(Platform::default());
    let a = Activator::new(state.clone(), platform.clone());
    let one = template();
    let mut two = one.clone();
    two.version = "2".into();
    two.image = "app:2".into();
    a.publish("tenant", &adx_agent_core::TemplateDraft::from(&one))
        .await
        .unwrap();
    a.publish("tenant", &adx_agent_core::TemplateDraft::from(&two))
        .await
        .unwrap();
    let mut config = AliasConfig {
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
    let deadline = adx_agent_core::unix_time_millis() + 120_000;
    let original = a.activate(&scope, None, deadline).await.unwrap().binding;
    platform
        .observations
        .lock()
        .unwrap()
        .get_mut(&("tenant".into(), original.current.environment_id.clone()))
        .unwrap()
        .phase = EnvironmentPhase::Paused;
    config.versions = vec![VersionWeight {
        version: "2".into(),
        weight: 1,
    }];
    state.put_alias(&config, Some(&revision)).await.unwrap();
    assert!(!a.reconcile_binding(&scope, deadline).await.unwrap());
    let switched = state.binding(&scope).await.unwrap().unwrap();
    assert_eq!(switched.generation, original.generation);
    assert_eq!(switched.current.version, "2");
    assert_eq!(
        switched.secondary.as_ref().unwrap().environment,
        original.current
    );
    let fresh = a.activate(&scope, None, deadline).await.unwrap();
    assert_eq!(
        fresh.binding.current, switched.current,
        "local hot cache must see its own switch"
    );
    platform.lose_delete_response.store(true, Ordering::SeqCst);
    assert!(a.reconcile_binding(&scope, deadline).await.is_err());
    assert!(state
        .binding(&scope)
        .await
        .unwrap()
        .unwrap()
        .secondary
        .is_some());
    let restarted = Activator::new(state.clone(), platform.clone());
    assert!(!restarted.reconcile_binding(&scope, deadline).await.unwrap());
    assert!(restarted.reconcile_binding(&scope, deadline).await.unwrap());
    assert!(state
        .binding(&scope)
        .await
        .unwrap()
        .unwrap()
        .secondary
        .is_none());
    assert_eq!(
        platform.observations.lock().unwrap()[&("tenant".into(), original.current.environment_id)]
            .phase,
        EnvironmentPhase::Deleted
    );
}

#[tokio::test]
async fn late_candidate_creation_after_target_change_is_cleaned_using_its_saved_id() {
    use adx_agent_core::alias::{AliasConfig, VersionWeight};
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let platform = Arc::new(Platform::default());
    let activator = Arc::new(Activator::new(state.clone(), platform.clone()));
    activator
        .publish("tenant", &adx_agent_core::TemplateDraft::from(&template()))
        .await
        .unwrap();
    let mut two = template();
    two.version = "2".into();
    two.image = "app:2".into();
    activator
        .publish("tenant", &adx_agent_core::TemplateDraft::from(&two))
        .await
        .unwrap();
    let mut config = AliasConfig {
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
    let original = activator
        .activate(&scope, None, deadline)
        .await
        .unwrap()
        .binding;
    platform
        .observations
        .lock()
        .unwrap()
        .get_mut(&("tenant".into(), original.current.environment_id.clone()))
        .unwrap()
        .phase = EnvironmentPhase::Paused;
    config.versions[0].version = "2".into();
    let revision = state.put_alias(&config, Some(&revision)).await.unwrap();
    let gate = Arc::new(tokio::sync::Notify::new());
    *platform.create_gate.lock().unwrap() = Some(gate.clone());
    let task = {
        let activator = activator.clone();
        let scope = scope.clone();
        tokio::spawn(async move { activator.reconcile_binding(&scope, deadline).await })
    };
    platform.create_entered.notified().await;
    let prepared = state.binding(&scope).await.unwrap().unwrap();
    let candidate = prepared.secondary.unwrap().environment.environment_id;
    config.versions[0].version = "1".into();
    state.put_alias(&config, Some(&revision)).await.unwrap();
    // Another owner observes the latest config, deletes the absent candidate and clears its reference.
    activator.reconcile_binding(&scope, deadline).await.unwrap();
    assert!(state
        .binding(&scope)
        .await
        .unwrap()
        .unwrap()
        .secondary
        .is_none());
    gate.notify_one();
    assert!(task.await.unwrap().is_err());
    let observations = platform.observations.lock().unwrap();
    assert_eq!(
        observations[&("tenant".into(), candidate)].phase,
        EnvironmentPhase::Deleted
    );
    assert_eq!(
        observations[&("tenant".into(), original.current.environment_id)].phase,
        EnvironmentPhase::Paused
    );
}

#[tokio::test]
async fn listing_missing_template_or_alias_preserves_not_found() {
    let activator = Activator::new(
        AgentState::new(Arc::new(MemoryRepository::default())),
        Arc::new(Platform::default()),
    );
    for template_ref in [
        TemplateRef::Version("999".into()),
        TemplateRef::Alias("missing".into()),
    ] {
        let query = adx_agent_core::activator::BindingList {
            tenant: "tenant".into(),
            template: "app".into(),
            template_ref,
            page_size: 50,
            page_token: None,
        };
        assert!(matches!(
            activator.list_bindings(&query).await,
            Err(Error::NotFound)
        ));
    }
}

/// A dormant previous Environment is checkpointed immediately when the candidate is
/// ready, so the switched Environment is Paused (storage only, zero runtime) rather
/// than idling until the template pause timeout fires.
#[tokio::test]
async fn dormant_previous_environment_checkpoints_candidate_before_switch() {
    use adx_agent_core::alias::{AliasConfig, VersionWeight};
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let platform = Arc::new(Platform::default());
    let a = Activator::new(state.clone(), platform.clone());
    let one = template();
    let mut two = one.clone();
    two.version = "2".into();
    two.image = "app:2".into();
    a.publish("tenant", &adx_agent_core::TemplateDraft::from(&one))
        .await
        .unwrap();
    a.publish("tenant", &adx_agent_core::TemplateDraft::from(&two))
        .await
        .unwrap();
    let mut config = AliasConfig {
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
    let mut scope = scope("dormant-upgrade");
    scope.template_ref = TemplateRef::Alias("production".into());
    let deadline = adx_agent_core::unix_time_millis() + 120_000;
    let original = a.activate(&scope, None, deadline).await.unwrap().binding;
    // The previous Environment is dormant: paused before the switch is attempted.
    platform
        .observations
        .lock()
        .unwrap()
        .get_mut(&("tenant".into(), original.current.environment_id.clone()))
        .unwrap()
        .phase = EnvironmentPhase::Paused;
    config.versions = vec![VersionWeight {
        version: "2".into(),
        weight: 1,
    }];
    state.put_alias(&config, Some(&revision)).await.unwrap();
    assert!(!a.reconcile_binding(&scope, deadline).await.unwrap());
    let switched = state.binding(&scope).await.unwrap().unwrap();
    assert_eq!(switched.generation, original.generation);
    assert_eq!(switched.current.version, "2");
    // The candidate was checkpointed to Paused, not left Running.
    let observations = platform.observations.lock().unwrap();
    assert_eq!(
        observations[&("tenant".into(), switched.current.environment_id.clone())].phase,
        EnvironmentPhase::Paused,
        "dormant upgrade must checkpoint the candidate instead of leaving it idle"
    );
    assert!(!observations[&("tenant".into(), switched.current.environment_id.clone())].ready);
}

/// An active previous Environment keeps the candidate Running so live traffic skips a
/// wake restore when the switch commits. This models the race where a user returns during
/// the candidate's boot: E1 was Paused when creation was admitted, but is Running again by
/// the time the candidate is ready.
#[tokio::test]
async fn active_previous_environment_keeps_candidate_running_before_switch() {
    use adx_agent_core::alias::{AliasConfig, VersionWeight};
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let platform = Arc::new(Platform::default());
    let a = Activator::new(state.clone(), platform.clone());
    let one = template();
    let mut two = one.clone();
    two.version = "2".into();
    two.image = "app:2".into();
    a.publish("tenant", &adx_agent_core::TemplateDraft::from(&one))
        .await
        .unwrap();
    a.publish("tenant", &adx_agent_core::TemplateDraft::from(&two))
        .await
        .unwrap();
    let mut config = AliasConfig {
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
    let mut scope = scope("active-upgrade");
    scope.template_ref = TemplateRef::Alias("production".into());
    let deadline = adx_agent_core::unix_time_millis() + 10_000;
    let original = a.activate(&scope, None, deadline).await.unwrap().binding;
    // Admit candidate creation by pausing E1, then prepare the candidate.
    platform
        .observations
        .lock()
        .unwrap()
        .get_mut(&("tenant".into(), original.current.environment_id.clone()))
        .unwrap()
        .phase = EnvironmentPhase::Paused;
    config.versions = vec![VersionWeight {
        version: "2".into(),
        weight: 1,
    }];
    state.put_alias(&config, Some(&revision)).await.unwrap();
    let prepared = state.prepare_binding(&scope).await.unwrap();
    let candidate = prepared.secondary.as_ref().unwrap().environment.clone();
    // The candidate already exists and is Running (get-first returns it without re-gating
    // on E1). A user returned during boot: E1 is awake again at the decision point.
    platform.observations.lock().unwrap().insert(
        ("tenant".into(), candidate.environment_id.clone()),
        EnvironmentObservation {
            id: candidate.environment_id.clone(),
            tenant: "tenant".into(),
            phase: EnvironmentPhase::Running,
            ready: true,
            runtime_id: Some("runtime".into()),
            message: None,
        },
    );
    platform
        .observations
        .lock()
        .unwrap()
        .get_mut(&("tenant".into(), original.current.environment_id.clone()))
        .unwrap()
        .phase = EnvironmentPhase::Running;
    assert!(!a.reconcile_binding(&scope, deadline).await.unwrap());
    let switched = state.binding(&scope).await.unwrap().unwrap();
    assert_eq!(switched.generation, original.generation);
    assert_eq!(switched.current.version, "2");
    assert_eq!(switched.current, candidate);
    let observations = platform.observations.lock().unwrap();
    assert_eq!(
        observations[&("tenant".into(), switched.current.environment_id.clone())].phase,
        EnvironmentPhase::Running,
        "active upgrade must keep the candidate Running to avoid a wake restore"
    );
    assert!(observations[&("tenant".into(), switched.current.environment_id.clone())].ready);
}

/// A Failed previous Environment is intentionally NOT treated as dormant: Activator does
/// not do health recovery or second-guess Platform failure semantics, so a Failed E1 takes
/// the active path — the candidate stays Running and the switch commits without pausing it.
/// This covers the `previous_environment_dormant` branch that Paused/Deleted matching skips.
#[tokio::test]
async fn failed_previous_environment_takes_the_active_path_without_checkpointing() {
    use adx_agent_core::alias::{AliasConfig, VersionWeight};
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let platform = Arc::new(Platform::default());
    let a = Activator::new(state.clone(), platform.clone());
    let one = template();
    let mut two = one.clone();
    two.version = "2".into();
    two.image = "app:2".into();
    a.publish("tenant", &adx_agent_core::TemplateDraft::from(&one))
        .await
        .unwrap();
    a.publish("tenant", &adx_agent_core::TemplateDraft::from(&two))
        .await
        .unwrap();
    let mut config = AliasConfig {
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
    let mut scope = scope("failed-e1-upgrade");
    scope.template_ref = TemplateRef::Alias("production".into());
    let deadline = adx_agent_core::unix_time_millis() + 10_000;
    let original = a.activate(&scope, None, deadline).await.unwrap().binding;
    // Admit candidate creation by pausing E1 first, then prepare the candidate.
    platform
        .observations
        .lock()
        .unwrap()
        .get_mut(&("tenant".into(), original.current.environment_id.clone()))
        .unwrap()
        .phase = EnvironmentPhase::Paused;
    config.versions = vec![VersionWeight {
        version: "2".into(),
        weight: 1,
    }];
    state.put_alias(&config, Some(&revision)).await.unwrap();
    let prepared = state.prepare_binding(&scope).await.unwrap();
    let candidate = prepared.secondary.as_ref().unwrap().environment.clone();
    // Candidate exists and is Running. At the decision point E1 is Failed (not Paused).
    platform.observations.lock().unwrap().insert(
        ("tenant".into(), candidate.environment_id.clone()),
        EnvironmentObservation {
            id: candidate.environment_id.clone(),
            tenant: "tenant".into(),
            phase: EnvironmentPhase::Running,
            ready: true,
            runtime_id: Some("runtime".into()),
            message: None,
        },
    );
    platform
        .observations
        .lock()
        .unwrap()
        .get_mut(&("tenant".into(), original.current.environment_id.clone()))
        .unwrap()
        .phase = EnvironmentPhase::Failed;
    assert!(!a.reconcile_binding(&scope, deadline).await.unwrap());
    let switched = state.binding(&scope).await.unwrap().unwrap();
    assert_eq!(switched.current.version, "2");
    assert_eq!(switched.current, candidate);
    let observations = platform.observations.lock().unwrap();
    assert_eq!(
        observations[&("tenant".into(), switched.current.environment_id.clone())].phase,
        EnvironmentPhase::Running,
        "a Failed E1 takes the active path: candidate stays Running, no checkpoint"
    );
    assert!(observations[&("tenant".into(), switched.current.environment_id.clone())].ready);
}

/// A checkpoint capture slower than the reconciliation step budget must not strand the
/// upgrade: `checkpoint_candidate` reports the missed step, and the next pass observes the
/// candidate already Paused (the Platform committed it) and commits the switch. This is the
/// convergence path review 4(b) requires: the client budget is clamped to `timeout_seconds`
/// (the step's remaining budget), so the outer reconciliation timeout bounds the capture
/// instead of overshooting it.
#[tokio::test]
async fn slow_checkpoint_converges_on_the_next_pass_after_the_step_budget_drops() {
    use adx_agent_core::alias::{AliasConfig, VersionWeight};
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let platform = Arc::new(Platform::default());
    let a = Activator::new(state.clone(), platform.clone());
    let one = template();
    let mut two = one.clone();
    two.version = "2".into();
    two.image = "app:2".into();
    a.publish("tenant", &adx_agent_core::TemplateDraft::from(&one))
        .await
        .unwrap();
    a.publish("tenant", &adx_agent_core::TemplateDraft::from(&two))
        .await
        .unwrap();
    let mut config = AliasConfig {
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
    let mut scope = scope("slow-checkpoint");
    scope.template_ref = TemplateRef::Alias("production".into());
    let deadline = adx_agent_core::unix_time_millis() + 120_000;
    let original = a.activate(&scope, None, deadline).await.unwrap().binding;
    // E1 is dormant: the candidate is checkpointed on the switch attempt.
    platform
        .observations
        .lock()
        .unwrap()
        .get_mut(&("tenant".into(), original.current.environment_id.clone()))
        .unwrap()
        .phase = EnvironmentPhase::Paused;
    config.versions = vec![VersionWeight {
        version: "2".into(),
        weight: 1,
    }];
    state.put_alias(&config, Some(&revision)).await.unwrap();
    // The first checkpoint never completes within the step: pause blocks forever, so the
    // step budget (the reconciliation timeout wrapping reconcile_binding, mirroring
    // reconciliation.rs) drops the call. The Platform has, however, durably published
    // Paused by the second pass.
    platform.pause_blocks.store(true, Ordering::SeqCst);
    let first = tokio::time::timeout(
        Duration::from_millis(150),
        a.reconcile_binding(&scope, deadline),
    )
    .await;
    platform.pause_blocks.store(false, Ordering::SeqCst);
    // The step reported the missed capture; it did not commit the switch.
    assert!(
        first.is_err(),
        "a blocked checkpoint must surface as a step failure, not a silent switch: {first:?}"
    );
    let binding_after = state.binding(&scope).await.unwrap().unwrap();
    assert_eq!(
        binding_after.current.version, "1",
        "the switch must not commit while the capture is in flight"
    );
    let candidate = binding_after.secondary.unwrap().environment.clone();
    // Platform committed Paused out-of-band while the step was stuck; the next pass
    // observes the Paused candidate and commits the switch without re-attempting pause.
    platform
        .observations
        .lock()
        .unwrap()
        .get_mut(&("tenant".into(), candidate.environment_id.clone()))
        .unwrap()
        .phase = EnvironmentPhase::Paused;
    assert!(!a.reconcile_binding(&scope, deadline).await.unwrap());
    let switched = state.binding(&scope).await.unwrap().unwrap();
    assert_eq!(switched.current.version, "2");
    let observations = platform.observations.lock().unwrap();
    assert_eq!(
        observations[&("tenant".into(), switched.current.environment_id.clone())].phase,
        EnvironmentPhase::Paused,
        "the slow checkpoint still converges to a Paused switched Environment"
    );
}

/// P3-b: when the reconciliation deadline has already expired by the time
/// `checkpoint_candidate` runs, the step must NOT fire a pointless pause request.
/// `pause_timeout_seconds` clamps an expired budget back to 1s, so an explicit
/// `unix_time_millis() >= deadline` guard must precede it. The candidate is ready and E1 is
/// dormant (the dormant branch is taken); the only thing that should abort the pause is the
/// expired-deadline guard. Verified by asserting `pause_count` stays zero and the result is
/// `OutcomeUnknown`.
#[tokio::test]
async fn checkpoint_is_skipped_when_the_step_deadline_already_expired() {
    use adx_agent_core::alias::{AliasConfig, VersionWeight};
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let platform = Arc::new(Platform::default());
    let a = Activator::new(state.clone(), platform.clone());
    let one = template();
    let mut two = one.clone();
    two.version = "2".into();
    two.image = "app:2".into();
    a.publish("tenant", &adx_agent_core::TemplateDraft::from(&one))
        .await
        .unwrap();
    a.publish("tenant", &adx_agent_core::TemplateDraft::from(&two))
        .await
        .unwrap();
    let mut config = AliasConfig {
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
    let mut scope = scope("expired-checkpoint-deadline");
    scope.template_ref = TemplateRef::Alias("production".into());
    let deadline = adx_agent_core::unix_time_millis() + 10_000;
    let original = a.activate(&scope, None, deadline).await.unwrap().binding;
    // E1 is dormant: the candidate is checkpointed on the switch attempt.
    platform
        .observations
        .lock()
        .unwrap()
        .get_mut(&("tenant".into(), original.current.environment_id.clone()))
        .unwrap()
        .phase = EnvironmentPhase::Paused;
    config.versions = vec![VersionWeight {
        version: "2".into(),
        weight: 1,
    }];
    state.put_alias(&config, Some(&revision)).await.unwrap();
    let prepared = state.prepare_binding(&scope).await.unwrap();
    let candidate = prepared.secondary.as_ref().unwrap().environment.clone();
    // Candidate already observed as ready/Running: `activate_environment` returns its
    // cached observation at the creation gate (creation.rs) without reaching the creation-
    // time dormant recheck, so the slow GET below is exercised only at the switch-time
    // `previous_environment_dormant` call (lib.rs).
    platform.observations.lock().unwrap().insert(
        ("tenant".into(), candidate.environment_id.clone()),
        EnvironmentObservation {
            id: candidate.environment_id.clone(),
            tenant: "tenant".into(),
            phase: EnvironmentPhase::Running,
            ready: true,
            runtime_id: Some("runtime".into()),
            message: None,
        },
    );
    // The switch-time dormant recheck GETs E1; make that call sleep past the step deadline so
    // `checkpoint_candidate` observes an already-expired deadline and must skip the pause.
    platform.slow_get.lock().unwrap().replace((
        original.current.environment_id.clone(),
        Duration::from_millis(250),
    ));
    // Comfortably after activate_environment (microseconds, in-memory) but well before the
    // 250 ms dormant-recheck sleep completes.
    let near_deadline = adx_agent_core::unix_time_millis() + 100;
    let result = a.reconcile_binding(&scope, near_deadline).await;
    assert!(
        matches!(&result, Err(Error::OutcomeUnknown(_))),
        "an expired checkpoint deadline must surface as OutcomeUnknown, not commit the switch: {result:?}"
    );
    assert_eq!(
        platform.pause_count.load(Ordering::SeqCst),
        0,
        "checkpoint_candidate must not fire pause after the step deadline expired"
    );
    // The switch did not commit, and the candidate remains the saved secondary.
    let binding_after = state.binding(&scope).await.unwrap().unwrap();
    assert_eq!(
        binding_after.current.version, "1",
        "the switch must not commit when the checkpoint deadline expired"
    );
    let _ = candidate; // candidate identity is the saved secondary; nothing to assert here
}

#[tokio::test]
async fn prewarming_and_cross_entry_admission_use_the_real_activator_http_contract() {
    use adx_agent_core::{
        alias::{AliasConfig, VersionWeight},
        service_pool::*,
    };
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let mut draft = TemplateDraft::from(&template());
    draft.service = vec![Service {
        protocol: Protocol::Http,
        port: 8080,
    }];
    draft.readiness_probe =
        Some(serde_json::from_value(serde_json::json!({"tcp_socket":{"port":8080}})).unwrap());
    draft.service_pool = Some(ServicePoolPolicy {
        reserved_replicas: 1,
        min_replicas: 1,
        max_replicas: 3,
        target_cpu_percent: 60,
        target_memory_percent: 70,
        target_concurrency: 2,
        max_concurrency_per_replica: 3,
        admission_wait_timeout_seconds: 8,
        sample_period_seconds: 1,
        scale_out_window_seconds: 2,
        scale_in_window_seconds: 10,
        scale_out_cooldown_seconds: 0,
        scale_in_cooldown_seconds: 5,
        drain_alert_seconds: 10,
    });
    let one = state.publish("tenant", &draft).await.unwrap().version;
    let two = state.publish("tenant", &draft).await.unwrap().version;
    let pool_scope = PoolScope {
        tenant: "tenant".into(),
        template: draft.name.clone(),
        alias: "prod".into(),
    };
    let config = AliasConfig {
        tenant: "tenant".into(),
        template: draft.name.clone(),
        alias: "prod".into(),
        seed: "test".into(),
        versions: vec![VersionWeight {
            version: two.clone(),
            weight: 100,
        }],
    };
    state.put_alias(&config, None).await.unwrap();
    let platform = Arc::new(Platform::default());
    let activator = Arc::new(Activator::new(state.clone(), platform));
    let stop = Arc::new(AtomicBool::new(false));
    activator.start_pool_reconciliation(stop.clone());
    let token = "pool-http-contract-test-secret-long-enough";
    let app = adx_activator::server::router(activator, token, Duration::from_secs(15)).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let client = reqwest::Client::new();
    let endpoint = |path: &str| format!("{origin}/internal/adx/v1/{path}");
    let update = PoolUpdate {
        scope: pool_scope.clone(),
        spec: PoolSpec {
            default_version: one.clone(),
            versions: [one.clone(), two.clone()].into(),
            operation_id: "warm".into(),
            expected_revision: None,
        },
    };
    client
        .post(endpoint("pools/configure"))
        .bearer_auth(token)
        .json(&update)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            if state
                .pool_members(&pool_scope)
                .await
                .unwrap()
                .iter()
                .any(|m| m.version == one && m.state == adx_agent_store::MemberState::Ready)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(state.pool_members(&pool_scope).await.unwrap().len(), 1);
    let request = |reference: TemplateRef, sid: &str, id: &str| PoolRoute {
        scope: Scope {
            tenant: "tenant".into(),
            template: draft.name.clone(),
            template_ref: reference,
            binding_id: "selector".into(),
        },
        has_explicit_binding: false,
        session_parameter: Some(sid.into()),
        duplicate_session: false,
        ttl_header: Some("600".into()),
        duplicate_ttl: false,
        request_id: Some(id.into()),
        service: adx_agent_core::activator::ServiceSelector {
            protocol: Protocol::Http,
            port: None,
        },
    };
    let first = request(TemplateRef::Version(one.clone()), "S1", "first");
    let post = |r: &PoolRoute| {
        client
            .post(endpoint("pools/admit"))
            .bearer_auth(token)
            .json(r)
            .send()
    };
    let a: PoolTarget = post(&first)
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let alias = request(TemplateRef::Alias("prod".into()), "S1", "second");
    let b: PoolTarget = post(&alias)
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(a.grant.binding_id, b.grant.binding_id);
    assert_eq!(a.grant.version, one);
    let last_slot = request(TemplateRef::Version(one.clone()), "S1", "last-slot");
    let _: PoolTarget = post(&last_slot)
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let overflow = request(TemplateRef::Version(one.clone()), "S1", "overflow");
    let start = std::time::Instant::now();
    let response = client
        .post(endpoint("pools/admit"))
        .bearer_auth(token)
        .header(
            adx_agent_core::activator::DEADLINE_HEADER,
            adx_agent_core::unix_time_millis() + 1000,
        )
        .json(&overflow)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 429);
    assert!(start.elapsed() >= Duration::from_millis(800));
    let mismatch = request(TemplateRef::Version(two.clone()), "S1", "wrong");
    assert_eq!(post(&mismatch).await.unwrap().status(), 409);
    let c: PoolTarget = post(&request(TemplateRef::Alias("prod".into()), "S2", "third"))
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(c.grant.version, two);
    assert_ne!(b.grant.binding_id, c.grant.binding_id);
    let identity = adx_agent_core::harness::AdmissionIdentity::new(
        "tenant",
        &a.grant.runtime_id,
        &a.grant.admission_id,
    );
    for (intent, expected) in [("receive", "running"), ("complete", "completed")] {
        let body: serde_json::Value = client
            .post(endpoint(&format!("harness/admissions/{intent}")))
            .bearer_auth(&a.capability)
            .json(&identity)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(body["recorded"], expected);
    }
    let lease = ForwardLease {
        scope: pool_scope.clone(),
        admission_id: a.grant.admission_id,
        runtime_id: a.grant.runtime_id,
        closed: true,
    };
    client
        .post(endpoint("pools/lease"))
        .bearer_auth(token)
        .json(&lease)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    assert_eq!(
        state
            .pool_session(&pool_scope, "S1")
            .await
            .unwrap()
            .unwrap()
            .in_flight,
        2
    );
    stop.store(true, Ordering::Release);
    server.abort();
}
