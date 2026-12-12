//! Explicit activation, status, pause and resume against a scripted Platform.
//! The Platform records every lifecycle call so tests can prove which requests were sent.
use adx_activator::{Activator, Error};
use adx_agent_core::{
    activator::{
        ActivationRequest, AliasList, BindingStatus, PauseRequest, TemplateList, VersionList,
    },
    alias::{AliasConfig, VersionWeight},
    environment::*,
    *,
};
use adx_agent_store::{AgentState, MemoryRepository};
use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    sync::{Arc, Mutex},
    time::Duration,
};

/// Checkpoint budget of the published template, below the default so that tests can
/// tell the template policy from the built-in 300 seconds.
const TEMPLATE_PAUSE_SECONDS: u64 = 45;
const TENANT: &str = "tenant";

fn observation(tenant: &str, id: &str, phase: EnvironmentPhase) -> EnvironmentObservation {
    EnvironmentObservation {
        id: id.into(),
        tenant: tenant.into(),
        ready: phase == EnvironmentPhase::Running,
        phase,
        runtime_id: None,
        message: None,
        failure: None,
    }
}

#[derive(Default)]
struct Platform {
    observations: Mutex<HashMap<String, EnvironmentObservation>>,
    /// Phase assigned to a newly created Environment.
    created_phase: Mutex<Option<EnvironmentPhase>>,
    /// Replaces the default result of the next pause or resume.
    pause_error: Mutex<Option<EnvironmentError>>,
    resume_error: Mutex<Option<EnvironmentError>>,
    /// Observations returned by the next `get` calls, before the stored map is consulted.
    gets: Mutex<VecDeque<Option<EnvironmentObservation>>>,
    /// Queued as the next `get` result when a pause or resume commits: a concurrent
    /// request changed the Environment right after Platform confirmed the operation.
    after_commit: Mutex<Option<Option<EnvironmentObservation>>>,
    /// While set, an Environment reported as `Creating` becomes `Running` once more than
    /// this many `get` calls have reported it as `Creating`.
    ready_after_gets: Mutex<Option<usize>>,
    creating_gets: Mutex<usize>,
    calls: Mutex<Vec<&'static str>>,
    pause_timeouts: Mutex<Vec<u64>>,
    created_env: Mutex<Vec<BTreeMap<String, String>>>,
}
impl Platform {
    fn log(&self, call: &'static str) {
        self.calls.lock().unwrap().push(call);
    }
    fn calls(&self) -> Vec<&'static str> {
        self.calls.lock().unwrap().clone()
    }
    fn count(&self, call: &str) -> usize {
        self.calls().iter().filter(|name| **name == call).count()
    }
    fn set(&self, id: &str, phase: EnvironmentPhase) {
        self.observations
            .lock()
            .unwrap()
            .insert(id.to_owned(), observation(TENANT, id, phase));
    }
    fn stored(&self, id: &str) -> Option<EnvironmentObservation> {
        self.observations.lock().unwrap().get(id).cloned()
    }
    fn script_after_commit(&self) {
        if let Some(scripted) = self.after_commit.lock().unwrap().take() {
            self.gets.lock().unwrap().push_back(scripted);
        }
    }
    fn transition(
        &self,
        id: &str,
        phase: EnvironmentPhase,
    ) -> Result<EnvironmentObservation, EnvironmentError> {
        let mut observations = self.observations.lock().unwrap();
        let value = observations
            .get_mut(id)
            .ok_or_else(|| EnvironmentError::Conflict("Environment is not available".into()))?;
        value.phase = phase;
        value.ready = phase == EnvironmentPhase::Running;
        Ok(value.clone())
    }
}
#[async_trait::async_trait]
impl Environment for Platform {
    async fn create(
        &self,
        request: &CreateEnvironment,
    ) -> Result<EnvironmentObservation, EnvironmentError> {
        self.log("create");
        self.created_env
            .lock()
            .unwrap()
            .push(request.execution.env.clone());
        let observed = observation(
            &request.tenant,
            &request.id,
            self.created_phase
                .lock()
                .unwrap()
                .unwrap_or(EnvironmentPhase::Running),
        );
        self.observations
            .lock()
            .unwrap()
            .insert(request.id.clone(), observed.clone());
        Ok(observed)
    }
    async fn get(
        &self,
        _tenant: &str,
        id: &str,
    ) -> Result<Option<EnvironmentObservation>, EnvironmentError> {
        self.log("get");
        if let Some(scripted) = self.gets.lock().unwrap().pop_front() {
            return Ok(scripted);
        }
        let mut observed = self.stored(id);
        if let Some(wait) = *self.ready_after_gets.lock().unwrap() {
            if observed
                .as_ref()
                .is_some_and(|value| value.phase == EnvironmentPhase::Creating)
            {
                let mut seen = self.creating_gets.lock().unwrap();
                *seen += 1;
                if *seen > wait {
                    drop(seen);
                    self.set(id, EnvironmentPhase::Running);
                    observed = self.stored(id);
                }
            }
        }
        Ok(observed)
    }
    async fn delete(
        &self,
        tenant: &str,
        id: &str,
    ) -> Result<EnvironmentObservation, EnvironmentError> {
        self.log("delete");
        self.observations
            .lock()
            .unwrap()
            .remove(id)
            .ok_or(EnvironmentError::NotFound)?;
        Ok(observation(tenant, id, EnvironmentPhase::Deleted))
    }
    async fn pause(
        &self,
        _tenant: &str,
        id: &str,
        timeout_seconds: u64,
    ) -> Result<EnvironmentObservation, EnvironmentError> {
        self.log("pause");
        self.pause_timeouts.lock().unwrap().push(timeout_seconds);
        if let Some(error) = self.pause_error.lock().unwrap().take() {
            return Err(error);
        }
        let committed = self.transition(id, EnvironmentPhase::Paused);
        self.script_after_commit();
        committed
    }
    async fn resume(
        &self,
        _tenant: &str,
        id: &str,
    ) -> Result<EnvironmentObservation, EnvironmentError> {
        self.log("resume");
        if let Some(error) = self.resume_error.lock().unwrap().take() {
            return Err(error);
        }
        let committed = self.transition(id, EnvironmentPhase::Running);
        self.script_after_commit();
        committed
    }
}

struct Fixture {
    activator: Activator,
    platform: Arc<Platform>,
    state: AgentState,
}
async fn fixture() -> Fixture {
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let platform = Arc::new(Platform::default());
    let activator = Activator::new(state.clone(), platform.clone());
    let draft: TemplateDraft = serde_json::from_value(serde_json::json!({
        "name":"app", "image":"app:1", "isolation_runtime":"runc",
        "resources":{"cpu_millis":1000,"memory_mib":512},
        "service":[{"protocol":"http","port":8080}],
        "env":{"MODEL":"${model}", "OPENAI_API_KEY":"${llm_api_key}"},
        "lifecycle":{"idle_timeout_seconds":0, "pause":{"timeout_seconds":TEMPLATE_PAUSE_SECONDS}}
    }))
    .unwrap();
    activator.publish(TENANT, &draft).await.unwrap();
    Fixture {
        activator,
        platform,
        state,
    }
}
fn scope(id: &str) -> Scope {
    Scope {
        tenant: TENANT.into(),
        template: "app".into(),
        template_ref: TemplateRef::Version("1".into()),
        binding_id: id.into(),
    }
}
/// Initialization that satisfies the placeholders of the fixture template.
const INITIAL: &[u8] = b"model=small&llm_api_key=sk-test";
/// An explicit activation request. Without other input it carries [`INITIAL`].
fn activation(scope: &Scope, parameters: Option<&[u8]>, wait_ready: bool) -> ActivationRequest {
    ActivationRequest {
        scope: scope.clone(),
        expected_generation: None,
        bypass_cache: false,
        parameters: Some(parameters.unwrap_or(INITIAL).to_vec()),
        reuse_subject_binding: false,
        wait_ready,
    }
}
fn pause(scope: &Scope, timeout_seconds: Option<u64>) -> PauseRequest {
    PauseRequest {
        scope: scope.clone(),
        timeout_seconds,
    }
}
/// A deadline that holds the fixture template's checkpoint budget plus the publication
/// grace, with a margin for the time the test itself takes.
fn deadline() -> u64 {
    adx_agent_core::unix_time_millis() + 120_000
}
async fn activate(fixture: &Fixture, id: &str) -> AgentBinding {
    fixture
        .activator
        .activate_binding(&activation(&scope(id), None, false), deadline())
        .await
        .unwrap()
        .binding
}

#[test]
fn binding_status_snapshot_reads_platform_state_without_guessing() {
    let binding = AgentBinding {
        scope: scope("status"),
        generation: "generation".into(),
        current: EnvironmentRef::new("1".into(), "adx-environment".into()),
        secondary: None,
        phase: BindingPhase::Active,
        parameters: Default::default(),
        volumes: Default::default(),
        creation_attempts: Default::default(),
    };
    let absent = BindingStatus::new(binding.clone(), None);
    assert_eq!(absent.runtime_phase, None);
    assert!(!absent.ready);
    assert_eq!(absent.failure, None);
    let failure = adx_core::RuntimeFailure {
        probe_failure: None,
        reason: adx_core::RuntimeFailureReason::OomKilled,
        exit_code: Some(137),
        message: "out of memory".into(),
        quota: None,
    };
    let failed = BindingStatus::new(
        binding.clone(),
        Some(EnvironmentObservation {
            failure: Some(failure.clone()),
            ..observation(TENANT, "adx-environment", EnvironmentPhase::Failed)
        }),
    );
    assert_eq!(failed.runtime_phase, Some(EnvironmentPhase::Failed));
    assert!(!failed.ready);
    assert_eq!(failed.failure, Some(failure));
    // The public wire form spells the phases in snake case and always carries the keys.
    let json = serde_json::to_value(&absent).unwrap();
    assert_eq!(json["runtime_phase"], serde_json::Value::Null);
    assert_eq!(json["ready"], false);
    assert_eq!(json["failure"], serde_json::Value::Null);
    assert_eq!(json["binding"]["generation"], "generation");
}

#[tokio::test]
async fn explicit_activation_creates_once_and_ignores_later_parameters() {
    let fixture = fixture().await;
    let first = fixture
        .activator
        .activate_binding(
            &activation(
                &scope("agent"),
                Some(b"model=large&llm_api_key=sk-secret"),
                false,
            ),
            deadline(),
        )
        .await
        .unwrap()
        .binding;
    assert_eq!(first.parameters["model"], "large");
    assert_eq!(first.parameters["llm_api_key"], "sk-secret");
    assert_eq!(
        *fixture.platform.created_env.lock().unwrap(),
        [BTreeMap::from([
            ("MODEL".to_owned(), "large".to_owned()),
            ("OPENAI_API_KEY".to_owned(), "sk-secret".to_owned()),
        ])],
        "the key reaches the Environment as an ordinary environment variable"
    );
    let second = fixture
        .activator
        .activate_binding(
            &activation(
                &scope("agent"),
                Some(b"model=small&llm_api_key=sk-other"),
                false,
            ),
            deadline(),
        )
        .await
        .unwrap()
        .binding;
    assert_eq!(
        second, first,
        "an existing Binding keeps its saved parameters"
    );
    assert_eq!(fixture.platform.count("create"), 1);
    assert_eq!(
        fixture.state.binding(&scope("agent")).await.unwrap(),
        Some(first)
    );
}

#[tokio::test]
async fn pause_and_resume_report_the_state_platform_committed() {
    let fixture = fixture().await;
    let binding = activate(&fixture, "committed").await;
    let id = binding.current.environment_id.clone();
    // A data request wakes the Environment right after the checkpoint is published. The
    // response still describes the state Platform confirmed for this pause.
    *fixture.platform.after_commit.lock().unwrap() =
        Some(Some(observation(TENANT, &id, EnvironmentPhase::Running)));
    let paused = fixture
        .activator
        .pause_binding(&pause(&binding.scope, None), deadline())
        .await
        .unwrap();
    assert_eq!(paused.runtime_phase, Some(EnvironmentPhase::Paused));
    assert!(!paused.ready);
    assert_eq!(paused.binding, binding);

    // Another request pauses it again right after the resume commits.
    *fixture.platform.after_commit.lock().unwrap() =
        Some(Some(observation(TENANT, &id, EnvironmentPhase::Paused)));
    let resumed = fixture
        .activator
        .resume_binding(&binding.scope)
        .await
        .unwrap();
    assert_eq!(resumed.runtime_phase, Some(EnvironmentPhase::Running));
    assert!(resumed.ready);
    assert_eq!(resumed.binding, binding);
}

#[tokio::test]
async fn invalid_activation_parameters_create_nothing() {
    let fixture = fixture().await;
    let oversized = format!("model=large&llm_api_key={}", "k".repeat(8193));
    for parameters in [
        &b"%malformed"[..],
        // The template requires both placeholders.
        &b"model=large"[..],
        &b"model=large&llm_api_key=x&model=twice"[..],
        &b"model=large&llm_api_key=a\0b"[..],
        oversized.as_bytes(),
    ] {
        assert!(matches!(
            fixture
                .activator
                .activate_binding(
                    &activation(&scope("invalid"), Some(parameters), false),
                    deadline()
                )
                .await,
            Err(Error::Invalid(_))
        ));
    }
    assert!(fixture
        .state
        .binding(&scope("invalid"))
        .await
        .unwrap()
        .is_none());
    assert!(fixture.platform.calls().is_empty());
}

#[tokio::test]
async fn waiting_activation_reports_not_ready_before_the_deadline() {
    let fixture = fixture().await;
    *fixture.platform.created_phase.lock().unwrap() = Some(EnvironmentPhase::Creating);
    // The budget leaves room for one poll, then for the final answer.
    let budget = adx_agent_core::unix_time_millis() + 700;
    let started = std::time::Instant::now();
    assert!(matches!(
        fixture
            .activator
            .activate_binding(&activation(&scope("waiting"), None, true), budget)
            .await,
        Err(Error::NotReady(_))
    ));
    assert!(started.elapsed() < Duration::from_secs(5));
    let binding = fixture
        .state
        .binding(&scope("waiting"))
        .await
        .unwrap()
        .unwrap();
    let status = fixture
        .activator
        .binding_status(&binding.scope)
        .await
        .unwrap();
    assert_eq!(status.runtime_phase, Some(EnvironmentPhase::Creating));
    assert!(!status.ready);
    assert_eq!(
        fixture.platform.count("create"),
        1,
        "polling never re-creates"
    );
    // Not waiting reports the same state immediately instead of failing the request.
    let immediate = fixture
        .activator
        .activate_binding(&activation(&scope("waiting"), None, false), budget)
        .await
        .unwrap();
    assert_eq!(immediate.runtime_phase, Some(EnvironmentPhase::Creating));
    assert!(!immediate.ready);
    // Once Platform finishes, the same request succeeds without another creation.
    fixture
        .platform
        .set(&binding.current.environment_id, EnvironmentPhase::Running);
    let ready = fixture
        .activator
        .activate_binding(&activation(&scope("waiting"), None, true), deadline())
        .await
        .unwrap();
    assert_eq!(ready.binding, binding);
    assert!(ready.ready);
    assert_eq!(fixture.platform.count("create"), 1);
}

#[tokio::test]
async fn waiting_activation_polls_until_the_environment_is_ready() {
    let fixture = fixture().await;
    *fixture.platform.created_phase.lock().unwrap() = Some(EnvironmentPhase::Creating);
    // Platform reports Creating for two observations; the Environment is ready at the third.
    *fixture.platform.ready_after_gets.lock().unwrap() = Some(2);
    let budget = adx_agent_core::unix_time_millis() + 3_000;
    let started = std::time::Instant::now();
    let status = fixture
        .activator
        .activate_binding(&activation(&scope("patient"), None, true), budget)
        .await
        .unwrap();
    assert_eq!(status.runtime_phase, Some(EnvironmentPhase::Running));
    assert!(status.ready);
    assert_eq!(
        fixture.state.binding(&scope("patient")).await.unwrap(),
        Some(status.binding.clone())
    );
    assert_eq!(
        fixture.platform.count("create"),
        1,
        "polling never re-creates"
    );
    assert!(
        started.elapsed() >= Duration::from_millis(300),
        "the request stays open across several polls"
    );
}

#[tokio::test]
async fn waiting_activation_reads_platform_after_a_cache_hit() {
    let fixture = fixture().await;
    let binding = activate(&fixture, "cached").await;
    let id = binding.current.environment_id.clone();
    // A cached target says nothing about the execution. Platform now reports that the
    // Environment is being created again, and reports it ready at the third observation.
    fixture.platform.set(&id, EnvironmentPhase::Creating);
    *fixture.platform.ready_after_gets.lock().unwrap() = Some(2);
    let immediate = fixture
        .activator
        .activate_binding(&activation(&binding.scope, None, false), deadline())
        .await
        .unwrap();
    assert_eq!(immediate.runtime_phase, Some(EnvironmentPhase::Creating));
    assert!(!immediate.ready);
    let waiting = fixture
        .activator
        .activate_binding(&activation(&binding.scope, None, true), deadline())
        .await
        .unwrap();
    assert_eq!(waiting.runtime_phase, Some(EnvironmentPhase::Running));
    assert!(waiting.ready);
    assert_eq!(waiting.binding, binding);
    assert_eq!(
        fixture.platform.count("create"),
        1,
        "the cached Binding keeps its Environment"
    );
}

#[tokio::test]
async fn status_reads_without_creating_or_waking() {
    let fixture = fixture().await;
    assert!(matches!(
        fixture.activator.binding_status(&scope("missing")).await,
        Err(Error::NotFound)
    ));
    assert!(fixture
        .state
        .binding(&scope("missing"))
        .await
        .unwrap()
        .is_none());
    assert!(fixture.platform.calls().is_empty());
    let binding = activate(&fixture, "status").await;
    let id = &binding.current.environment_id;
    let before = fixture.platform.calls();
    let running = fixture
        .activator
        .binding_status(&binding.scope)
        .await
        .unwrap();
    assert_eq!(running.runtime_phase, Some(EnvironmentPhase::Running));
    assert!(running.ready);
    assert_eq!(running.binding, binding);

    fixture.platform.set(id, EnvironmentPhase::Paused);
    let paused = fixture
        .activator
        .binding_status(&binding.scope)
        .await
        .unwrap();
    assert_eq!(paused.runtime_phase, Some(EnvironmentPhase::Paused));
    assert!(!paused.ready);
    assert_eq!(paused.binding, binding);

    // Platform answers 404 for a deleted Environment: the phase is unknown, not "deleted".
    fixture.platform.observations.lock().unwrap().remove(id);
    let absent = fixture
        .activator
        .binding_status(&binding.scope)
        .await
        .unwrap();
    assert_eq!(absent.runtime_phase, None);
    assert!(!absent.ready);
    assert_eq!(absent.failure, None);
    assert_eq!(fixture.platform.count("create"), 1);
    assert_eq!(
        fixture.platform.calls()[before.len()..],
        ["get", "get", "get"],
        "status only observes Platform"
    );
}

#[tokio::test]
async fn status_returns_the_platform_failure_reason() {
    let fixture = fixture().await;
    let binding = activate(&fixture, "failed").await;
    let id = binding.current.environment_id.clone();
    let failure = adx_core::RuntimeFailure {
        probe_failure: None,
        reason: adx_core::RuntimeFailureReason::OomKilled,
        exit_code: Some(137),
        message: "out of memory".into(),
        quota: None,
    };
    let mut failed = observation(TENANT, &id, EnvironmentPhase::Failed);
    failed.failure = Some(failure.clone());
    fixture
        .platform
        .observations
        .lock()
        .unwrap()
        .insert(id.clone(), failed);
    let status = fixture
        .activator
        .binding_status(&binding.scope)
        .await
        .unwrap();
    assert_eq!(status.runtime_phase, Some(EnvironmentPhase::Failed));
    assert!(!status.ready);
    assert_eq!(status.failure, Some(failure));
}

#[tokio::test]
async fn pause_keeps_identity_and_repeats_without_another_platform_call() {
    let fixture = fixture().await;
    let binding = activate(&fixture, "pause").await;
    let paused = fixture
        .activator
        .pause_binding(&pause(&binding.scope, None), deadline())
        .await
        .unwrap();
    assert_eq!(paused.runtime_phase, Some(EnvironmentPhase::Paused));
    assert!(!paused.ready);
    assert_eq!(paused.binding.generation, binding.generation);
    assert_eq!(paused.binding.current, binding.current);
    assert_eq!(
        *fixture.platform.pause_timeouts.lock().unwrap(),
        [TEMPLATE_PAUSE_SECONDS],
        "the template checkpoint budget is the default"
    );
    // Repeating the request is idempotent: Paused is already the requested state.
    let again = fixture
        .activator
        .pause_binding(&pause(&binding.scope, Some(20)), deadline())
        .await
        .unwrap();
    assert_eq!(again.runtime_phase, Some(EnvironmentPhase::Paused));
    assert_eq!(fixture.platform.count("pause"), 1);
    assert_eq!(
        *fixture.platform.pause_timeouts.lock().unwrap(),
        [TEMPLATE_PAUSE_SECONDS],
        "an explicit budget is not sent while the Environment is already paused"
    );
}

#[tokio::test]
async fn pause_after_a_resume_pauses_the_environment_again() {
    let fixture = fixture().await;
    let binding = activate(&fixture, "twice").await;
    let first = fixture
        .activator
        .pause_binding(&pause(&binding.scope, None), deadline())
        .await
        .unwrap();
    assert_eq!(first.runtime_phase, Some(EnvironmentPhase::Paused));
    fixture
        .activator
        .resume_binding(&binding.scope)
        .await
        .unwrap();
    // A later pause is a new operation for the platform; it must not be treated as a
    // repeat of the earlier one.
    let second = fixture
        .activator
        .pause_binding(&pause(&binding.scope, None), deadline())
        .await
        .unwrap();
    assert_eq!(second.runtime_phase, Some(EnvironmentPhase::Paused));
    assert_eq!(second.binding, binding);
    assert_eq!(fixture.platform.count("pause"), 2);
}

#[tokio::test]
async fn pause_rejects_explicit_budgets_and_narrows_the_template_budget() {
    let fixture = fixture().await;
    let binding = activate(&fixture, "budget").await;
    for invalid in [0, 3601] {
        assert!(matches!(
            fixture
                .activator
                .pause_binding(&pause(&binding.scope, Some(invalid)), deadline())
                .await,
            Err(Error::Invalid(_))
        ));
    }
    // An explicit checkpoint budget is a requirement: with the publication grace it must
    // fit the remaining request time, and it is never replaced by another value.
    let short = adx_agent_core::unix_time_millis() + 30_000;
    let error = fixture
        .activator
        .pause_binding(&pause(&binding.scope, Some(60)), short)
        .await
        .unwrap_err();
    assert!(
        matches!(&error, Error::Invalid(message) if message.contains("request deadline")),
        "{error:?}"
    );
    assert!(fixture.platform.calls().contains(&"create"));
    assert_eq!(fixture.platform.count("pause"), 0);
    assert_eq!(
        fixture
            .activator
            .binding_status(&binding.scope)
            .await
            .unwrap()
            .runtime_phase,
        Some(EnvironmentPhase::Running),
        "a rejected pause leaves the Environment untouched"
    );

    // The template policy only sets an upper bound for the capture. One second short of
    // that bound plus the grace, the bound is narrowed to what the request can wait for
    // instead of being rejected.
    let nearly = adx_agent_core::unix_time_millis() + (TEMPLATE_PAUSE_SECONDS + 15 - 1) * 1_000;
    let status = fixture
        .activator
        .pause_binding(&pause(&binding.scope, None), nearly)
        .await
        .unwrap();
    assert_eq!(status.runtime_phase, Some(EnvironmentPhase::Paused));
    let used = fixture.platform.pause_timeouts.lock().unwrap().clone();
    assert_eq!(used.len(), 1);
    assert!(
        (TEMPLATE_PAUSE_SECONDS - 2..TEMPLATE_PAUSE_SECONDS).contains(&used[0]),
        "capture budget {used:?} should be narrowed to the remaining request time"
    );
}

#[tokio::test]
async fn a_derived_pause_budget_keeps_one_second_of_capture_time() {
    let fixture = fixture().await;
    let binding = activate(&fixture, "no-capture-time").await;
    // The publication grace uses up everything the request can wait for, including the
    // boundary where the remaining whole seconds equal the grace. No capture time is left,
    // so the pause is rejected here instead of sending Platform a capture budget of 0.
    for left_millis in [0, 15_999] {
        let deadline = adx_agent_core::unix_time_millis() + left_millis;
        let error = fixture
            .activator
            .pause_binding(&pause(&binding.scope, None), deadline)
            .await
            .unwrap_err();
        assert!(
            matches!(&error, Error::Invalid(message) if message.contains("less than 16 seconds")),
            "deadline {left_millis} ms ahead: {error:?}"
        );
    }
    assert_eq!(
        fixture.platform.count("pause"),
        0,
        "Platform must not receive a pause without capture time"
    );
    assert_eq!(
        fixture
            .activator
            .binding_status(&binding.scope)
            .await
            .unwrap()
            .runtime_phase,
        Some(EnvironmentPhase::Running),
        "a rejected pause leaves the Environment untouched"
    );
    // One second of capture plus the grace fits, and that second is the budget sent.
    let enough = adx_agent_core::unix_time_millis() + 16_999;
    let status = fixture
        .activator
        .pause_binding(&pause(&binding.scope, None), enough)
        .await
        .unwrap();
    assert_eq!(status.runtime_phase, Some(EnvironmentPhase::Paused));
    assert_eq!(*fixture.platform.pause_timeouts.lock().unwrap(), vec![1]);
}

#[tokio::test]
async fn pause_accepts_a_concurrent_pause_after_a_platform_rejection() {
    let fixture = fixture().await;
    let binding = activate(&fixture, "rejected").await;
    let id = binding.current.environment_id.clone();
    *fixture.platform.pause_error.lock().unwrap() =
        Some(EnvironmentError::Conflict("already pausing".into()));
    // The re-read after the rejection observes the Paused state another request committed.
    fixture.platform.gets.lock().unwrap().extend([
        Some(observation(TENANT, &id, EnvironmentPhase::Running)),
        Some(observation(TENANT, &id, EnvironmentPhase::Paused)),
    ]);
    let status = fixture
        .activator
        .pause_binding(&pause(&binding.scope, None), deadline())
        .await
        .unwrap();
    assert_eq!(status.runtime_phase, Some(EnvironmentPhase::Paused));
    assert_eq!(status.binding, binding);
    assert_eq!(fixture.platform.count("pause"), 1);

    // A rejection without a concurrent pause is returned to the caller unchanged.
    *fixture.platform.pause_error.lock().unwrap() =
        Some(EnvironmentError::Conflict("capture refused".into()));
    assert!(matches!(
        fixture
            .activator
            .pause_binding(&pause(&binding.scope, None), deadline())
            .await,
        Err(Error::Conflict(_))
    ));
}

#[tokio::test]
async fn pause_refuses_states_that_cannot_be_paused() {
    let fixture = fixture().await;
    for (phase, id) in [
        (EnvironmentPhase::Creating, "creating"),
        (EnvironmentPhase::Failed, "failed"),
        (EnvironmentPhase::Deleted, "deleted"),
    ] {
        let binding = activate(&fixture, id).await;
        fixture.platform.set(&binding.current.environment_id, phase);
        assert!(matches!(
            fixture
                .activator
                .pause_binding(&pause(&binding.scope, None), deadline())
                .await,
            Err(Error::Conflict(_))
        ));
    }
    let absent = activate(&fixture, "absent").await;
    fixture
        .platform
        .observations
        .lock()
        .unwrap()
        .remove(absent.current.environment_id.as_str());
    assert!(matches!(
        fixture
            .activator
            .pause_binding(&pause(&absent.scope, None), deadline())
            .await,
        Err(Error::Conflict(_))
    ));
    assert!(matches!(
        fixture
            .activator
            .pause_binding(&pause(&scope("missing"), None), deadline())
            .await,
        Err(Error::NotFound)
    ));
    assert_eq!(fixture.platform.count("pause"), 0);
}

#[tokio::test]
async fn pause_is_refused_while_an_upgrade_is_in_progress() {
    let fixture = fixture().await;
    let mut config = AliasConfig {
        tenant: TENANT.into(),
        template: "app".into(),
        alias: "production".into(),
        seed: "seed".into(),
        rules: vec![],
        versions: vec![VersionWeight {
            version: "1".into(),
            weight: 1,
        }],
    };
    fixture.state.put_alias(&config, None).await.unwrap();
    let scope = Scope {
        template_ref: TemplateRef::Alias("production".into()),
        ..scope("upgrade")
    };
    let binding = fixture
        .activator
        .activate_binding(&activation(&scope, None, false), deadline())
        .await
        .unwrap()
        .binding;
    assert_eq!(binding.current.version, "1");
    let next: TemplateDraft = serde_json::from_value(serde_json::json!({
        "name":"app", "image":"app:2", "isolation_runtime":"runc",
        "resources":{"cpu_millis":1000,"memory_mib":512}, "service":[{"protocol":"http","port":8080}]
    }))
    .unwrap();
    fixture.activator.publish(TENANT, &next).await.unwrap();
    config.versions[0].version = "2".into();
    let revision = fixture
        .state
        .alias(TENANT, "app", "production")
        .await
        .unwrap()
        .unwrap()
        .0;
    fixture
        .state
        .put_alias(&config, Some(&revision))
        .await
        .unwrap();
    assert!(fixture
        .state
        .prepare_binding(&scope)
        .await
        .unwrap()
        .secondary
        .is_some());
    assert!(matches!(
        fixture
            .activator
            .pause_binding(&pause(&scope, None), deadline())
            .await,
        Err(Error::Conflict(_))
    ));
    assert_eq!(fixture.platform.count("pause"), 0);
    // Waking the current Environment does not disturb the upgrade.
    let resumed = fixture.activator.resume_binding(&scope).await.unwrap();
    assert_eq!(resumed.runtime_phase, Some(EnvironmentPhase::Running));
    assert_eq!(
        resumed.binding,
        fixture.state.binding(&scope).await.unwrap().unwrap()
    );
}

#[tokio::test]
async fn resume_wakes_a_paused_environment_once() {
    let fixture = fixture().await;
    let binding = activate(&fixture, "resume").await;
    let id = binding.current.environment_id.clone();
    fixture.platform.set(&id, EnvironmentPhase::Paused);
    let resumed = fixture
        .activator
        .resume_binding(&binding.scope)
        .await
        .unwrap();
    assert_eq!(resumed.runtime_phase, Some(EnvironmentPhase::Running));
    assert!(resumed.ready);
    assert_eq!(resumed.binding.generation, binding.generation);
    assert_eq!(resumed.binding.current, binding.current);
    assert_eq!(fixture.platform.count("resume"), 1);
    // Already running: answered from Platform state without another resume request.
    let again = fixture
        .activator
        .resume_binding(&binding.scope)
        .await
        .unwrap();
    assert_eq!(again.runtime_phase, Some(EnvironmentPhase::Running));
    assert_eq!(fixture.platform.count("resume"), 1);
}

#[tokio::test]
async fn resume_refuses_states_that_cannot_be_resumed() {
    let fixture = fixture().await;
    for (phase, id) in [
        (EnvironmentPhase::Creating, "creating"),
        (EnvironmentPhase::Failed, "failed"),
        (EnvironmentPhase::Deleted, "deleted"),
    ] {
        let binding = activate(&fixture, id).await;
        fixture.platform.set(&binding.current.environment_id, phase);
        assert!(matches!(
            fixture.activator.resume_binding(&binding.scope).await,
            Err(Error::Conflict(_))
        ));
    }
    let absent = activate(&fixture, "absent").await;
    fixture
        .platform
        .observations
        .lock()
        .unwrap()
        .remove(absent.current.environment_id.as_str());
    assert!(matches!(
        fixture.activator.resume_binding(&absent.scope).await,
        Err(Error::Conflict(_))
    ));
    assert!(matches!(
        fixture.activator.resume_binding(&scope("missing")).await,
        Err(Error::NotFound)
    ));
    assert_eq!(fixture.platform.count("resume"), 0);
}

#[tokio::test]
async fn an_unconfirmed_resume_is_an_unknown_outcome_with_the_identity_intact() {
    let fixture = fixture().await;
    let binding = activate(&fixture, "unknown").await;
    let id = binding.current.environment_id.clone();
    fixture.platform.set(&id, EnvironmentPhase::Paused);
    *fixture.platform.resume_error.lock().unwrap() =
        Some(EnvironmentError::OutcomeUnknown("response lost".into()));
    assert!(matches!(
        fixture.activator.resume_binding(&binding.scope).await,
        Err(Error::OutcomeUnknown(_))
    ));
    let stored = fixture
        .state
        .binding(&binding.scope)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored, binding);
    // The caller learns the actual phase from status and may repeat the request.
    assert_eq!(
        fixture
            .activator
            .binding_status(&binding.scope)
            .await
            .unwrap()
            .runtime_phase,
        Some(EnvironmentPhase::Paused)
    );
    assert_eq!(
        fixture
            .activator
            .resume_binding(&binding.scope)
            .await
            .unwrap()
            .runtime_phase,
        Some(EnvironmentPhase::Running)
    );
}

#[tokio::test]
async fn a_deleting_binding_refuses_pause_and_resume() {
    let fixture = fixture().await;
    let binding = activate(&fixture, "deleting").await;
    fixture.state.begin_delete(&binding.scope).await.unwrap();
    assert!(matches!(
        fixture
            .activator
            .pause_binding(&pause(&binding.scope, None), deadline())
            .await,
        Err(Error::Conflict(_))
    ));
    assert!(matches!(
        fixture.activator.resume_binding(&binding.scope).await,
        Err(Error::Conflict(_))
    ));
    assert_eq!(fixture.platform.count("pause"), 0);
    assert_eq!(fixture.platform.count("resume"), 0);
}

#[tokio::test]
async fn default_pause_budget_is_narrowed_to_the_request_deadline() {
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let platform = Arc::new(Platform::default());
    let activator = Activator::new(state.clone(), platform.clone());
    let draft: TemplateDraft = serde_json::from_value(serde_json::json!({
        "name":"plain", "image":"app:1", "isolation_runtime":"runc",
        "resources":{"cpu_millis":1000,"memory_mib":512}, "service":[{"protocol":"http","port":8080}]
    }))
    .unwrap();
    activator.publish(TENANT, &draft).await.unwrap();
    let scope = Scope {
        template: "plain".into(),
        ..scope("default")
    };
    let binding = activator
        .activate_binding(&activation(&scope, None, false), deadline())
        .await
        .unwrap()
        .binding;
    // A 60 second request cannot hold a 300 second capture plus the publication grace. The
    // default is only an upper bound for the capture, so it is narrowed to what the request
    // can wait for: the remaining time minus the grace. A caller that sends `{}` can pause.
    let short = adx_agent_core::unix_time_millis() + 60_000;
    let status = activator
        .pause_binding(&pause(&scope, None), short)
        .await
        .unwrap();
    assert_eq!(status.runtime_phase, Some(EnvironmentPhase::Paused));
    // The whole seconds left are 60 or 59, depending on how much of the first millisecond
    // the preceding reads consumed; a slower request leaves 43.
    let used = platform.pause_timeouts.lock().unwrap().clone();
    assert_eq!(used.len(), 1);
    assert!(
        (43..=45).contains(&used[0]),
        "capture budget {used:?} should follow the request deadline"
    );
    // When the request can wait for the default, the default is used unchanged.
    platform
        .resume(TENANT, &binding.current.environment_id)
        .await
        .unwrap();
    let long = adx_agent_core::unix_time_millis() + 400_000;
    activator
        .pause_binding(&pause(&scope, None), long)
        .await
        .unwrap();
    assert_eq!(*platform.pause_timeouts.lock().unwrap(), [used[0], 300]);
    // Less time than the grace plus one second of capture leaves nothing to narrow to.
    let late = Scope {
        binding_id: "late".into(),
        ..scope.clone()
    };
    activator
        .activate_binding(&activation(&late, None, false), deadline())
        .await
        .unwrap();
    let error = activator
        .pause_binding(
            &pause(&late, None),
            adx_agent_core::unix_time_millis() + 10_000,
        )
        .await
        .unwrap_err();
    assert!(
        matches!(&error, Error::Invalid(message) if message.contains("request deadline")),
        "{error:?}"
    );
    assert_eq!(platform.count("pause"), 2);
    assert_eq!(
        state.binding(&scope).await.unwrap().unwrap(),
        binding,
        "pausing never rewrites the Binding"
    );
}

#[tokio::test]
async fn template_lists_require_a_published_template() {
    let fixture = fixture().await;
    assert!(matches!(
        fixture
            .activator
            .list_versions(&VersionList {
                tenant: TENANT.into(),
                template: "unknown".into(),
                page_size: 10,
                page_token: None,
            })
            .await,
        Err(Error::NotFound)
    ));
    assert!(matches!(
        fixture
            .activator
            .list_aliases(&AliasList {
                tenant: TENANT.into(),
                template: "unknown".into(),
                page_size: 10,
                page_token: None,
            })
            .await,
        Err(Error::NotFound)
    ));
    for page_size in [0, 101] {
        assert!(matches!(
            fixture
                .activator
                .list_templates(&TemplateList {
                    tenant: TENANT.into(),
                    page_size,
                    page_token: None,
                })
                .await,
            Err(Error::Invalid(_))
        ));
    }
    let page = fixture
        .activator
        .list_templates(&TemplateList {
            tenant: TENANT.into(),
            page_size: 10,
            page_token: None,
        })
        .await
        .unwrap();
    assert_eq!(page.templates.len(), 1);
    assert_eq!(page.templates[0].name, "app");
    assert_eq!(page.templates[0].latest_version, "1");
    assert!(page.next_page_token.is_none());
}
