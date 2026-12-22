//! Explicit activation, status, pause and resume against a scripted Platform.
//! The Platform records every lifecycle call so tests can prove which requests were sent.
use adx_activator::{Activator, Error};
use adx_agent_core::{
    activator::{ActivationRequest, BindingStatus, PauseRequest, DEADLINE_HEADER},
    alias::{AliasConfig, VersionWeight},
    environment::*,
    *,
};
use adx_agent_store::{AgentState, MemoryRepository};
use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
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
        assignment_generation: None,
        creation_generation: None,
    }
}

/// Work a test schedules for the moment Platform has answered a request. It stands in for a
/// concurrent request that changes the Binding or the Environment in that window.
type Hook =
    Box<dyn FnOnce() -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> + Send>;

#[derive(Default)]
struct Platform {
    observations: Mutex<HashMap<String, EnvironmentObservation>>,
    /// Phase assigned to a newly created Environment.
    created_phase: Mutex<Option<EnvironmentPhase>>,
    /// Replaces the default result of the next pause or resume.
    pause_error: Mutex<Option<EnvironmentError>>,
    /// Replaces the default result of the next environment delete.
    delete_error: Mutex<Option<EnvironmentError>>,
    /// Environments resumed since their last pause. Platform accepts an operation identity
    /// for one state transition, so `pause`, which repeats its identity, rejects them.
    resumed: Mutex<HashSet<String>>,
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
    /// Run right after `create` or `get` next answered.
    after_create: Mutex<VecDeque<Hook>>,
    after_get: Mutex<VecDeque<Hook>>,
    /// Run right after a `get` answered `Creating`: the moment a waiting activation
    /// polls Platform.
    after_creating_get: Mutex<VecDeque<Hook>>,
    /// While set, `get` never answers, like a Platform request that hangs.
    hang_gets: Mutex<bool>,
    /// While set, `resume` never answers, like a Platform request that hangs.
    hang_resume: Mutex<bool>,
    /// Set while a hanging `resume` is still being waited for.
    resume_waiting: Arc<AtomicBool>,
    calls: Mutex<Vec<&'static str>>,
    pause_timeouts: Mutex<Vec<u64>>,
    created_env: Mutex<Vec<BTreeMap<String, String>>>,
    created_ids: Mutex<Vec<String>>,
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
        self.created_ids.lock().unwrap().push(request.id.clone());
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
        let hook = self.after_create.lock().unwrap().pop_front();
        if let Some(hook) = hook {
            hook().await;
        }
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
        if *self.hang_gets.lock().unwrap() {
            return std::future::pending().await;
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
        let hook = self.after_get.lock().unwrap().pop_front();
        if let Some(hook) = hook {
            hook().await;
        }
        if observed
            .as_ref()
            .is_some_and(|value| value.phase == EnvironmentPhase::Creating)
        {
            let hook = self.after_creating_get.lock().unwrap().pop_front();
            if let Some(hook) = hook {
                hook().await;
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
        if let Some(error) = self.delete_error.lock().unwrap().take() {
            return Err(error);
        }
        self.observations
            .lock()
            .unwrap()
            .remove(id)
            .ok_or(EnvironmentError::NotFound)?;
        Ok(observation(tenant, id, EnvironmentPhase::Deleted))
    }
    /// The pause that repeats the operation identity of the earlier pause. Platform rejects
    /// it once the Environment resumed, so a caller that needs a new identity must not end up here.
    async fn pause(
        &self,
        _tenant: &str,
        id: &str,
        timeout_seconds: u64,
    ) -> Result<EnvironmentObservation, EnvironmentError> {
        self.log("pause");
        self.log("pause_repeated_identity");
        if self.resumed.lock().unwrap().remove(id) {
            return Err(EnvironmentError::Conflict(
                "pause operation identity was used before the resume".into(),
            ));
        }
        self.commit_pause(id, timeout_seconds).await
    }
    /// A pause with an operation identity that is new for this call.
    async fn pause_with_new_identity(
        &self,
        _tenant: &str,
        id: &str,
        timeout_seconds: u64,
    ) -> Result<EnvironmentObservation, EnvironmentError> {
        self.log("pause");
        self.log("pause_new_identity");
        self.resumed.lock().unwrap().remove(id);
        self.commit_pause(id, timeout_seconds).await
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
        if *self.hang_resume.lock().unwrap() {
            // `resume_waiting` is cleared once this call is no longer awaited.
            struct Waiting(Arc<AtomicBool>);
            impl Drop for Waiting {
                fn drop(&mut self) {
                    self.0.store(false, Ordering::SeqCst);
                }
            }
            let _waiting = Waiting(self.resume_waiting.clone());
            self.resume_waiting.store(true, Ordering::SeqCst);
            return std::future::pending().await;
        }
        self.resumed.lock().unwrap().insert(id.to_owned());
        let committed = self.transition(id, EnvironmentPhase::Running);
        self.script_after_commit();
        committed
    }
}

impl Platform {
    async fn commit_pause(
        &self,
        id: &str,
        timeout_seconds: u64,
    ) -> Result<EnvironmentObservation, EnvironmentError> {
        self.pause_timeouts.lock().unwrap().push(timeout_seconds);
        if let Some(error) = self.pause_error.lock().unwrap().take() {
            return Err(error);
        }
        let committed = self.transition(id, EnvironmentPhase::Paused);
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
    activator.publish(TENANT, &template()).await.unwrap();
    Fixture {
        activator,
        platform,
        state,
    }
}
fn template() -> TemplateDraft {
    serde_json::from_value(serde_json::json!({
        "name":"app", "image":"app:1", "isolation_runtime":"runc",
        "resources":{"cpu_millis":1000,"memory_mib":512},
        "service":[{"protocol":"http","port":8080}],
        "env":{"MODEL":"${model}", "OPENAI_API_KEY":"${llm_api_key}"},
        "lifecycle":{"idle_timeout_seconds":0, "pause":{"timeout_seconds":TEMPLATE_PAUSE_SECONDS}}
    }))
    .unwrap()
}
/// Two Activators on one store and one Platform, like two replicas of a deployment.
async fn replicas() -> (Activator, Arc<Activator>, Arc<Platform>, AgentState) {
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let platform = Arc::new(Platform::default());
    let first = Activator::new(state.clone(), platform.clone());
    let second = Arc::new(Activator::new(state.clone(), platform.clone()));
    first.publish(TENANT, &template()).await.unwrap();
    (first, second, platform, state)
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
        .resume_binding(&binding.scope, deadline())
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
    assert_eq!(ready.binding.generation, binding.generation);
    assert_eq!(ready.binding.current, binding.current);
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
async fn a_binding_deleted_right_after_its_environment_was_observed_is_a_conflict() {
    for wait_ready in [false, true] {
        let fixture = fixture().await;
        *fixture.platform.created_phase.lock().unwrap() = Some(EnvironmentPhase::Creating);
        let scope = scope(if wait_ready {
            "deleted-while-waiting"
        } else {
            "deleted-without-waiting"
        });
        // Another request starts deleting the Binding right after its Environment was
        // observed. The activation must not answer for a Binding that is being deleted.
        let state = fixture.state.clone();
        let deleting = scope.clone();
        fixture
            .platform
            .after_create
            .lock()
            .unwrap()
            .push_back(Box::new(move || {
                Box::pin(async move {
                    state.begin_delete(&deleting).await.unwrap();
                })
            }));
        // While a request waits, the Environment becomes ready.
        *fixture.platform.ready_after_gets.lock().unwrap() = Some(0);
        let result = fixture
            .activator
            .activate_binding(&activation(&scope, None, wait_ready), deadline())
            .await;
        assert!(
            matches!(result, Err(Error::Conflict(_))),
            "wait_ready = {wait_ready}: {result:?}"
        );
    }
}

#[tokio::test]
async fn a_platform_read_that_outlasts_the_deadline_ends_the_wait_as_not_ready() {
    let fixture = fixture().await;
    *fixture.platform.created_phase.lock().unwrap() = Some(EnvironmentPhase::Creating);
    // After the creation, Platform stops answering reads.
    let platform = fixture.platform.clone();
    fixture
        .platform
        .after_create
        .lock()
        .unwrap()
        .push_back(Box::new(move || {
            Box::pin(async move {
                *platform.hang_gets.lock().unwrap() = true;
            })
        }));
    let budget = adx_agent_core::unix_time_millis() + 1_500;
    let started = std::time::Instant::now();
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        fixture
            .activator
            .activate_binding(&activation(&scope("hung"), None, true), budget),
    )
    .await;
    assert!(matches!(result, Ok(Err(Error::NotReady(_)))), "{result:?}");
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "the wait ends at the request deadline, not when Platform answers"
    );
}

#[tokio::test]
async fn waiting_for_readiness_polls_less_often_the_longer_it_waits() {
    let fixture = fixture().await;
    *fixture.platform.created_phase.lock().unwrap() = Some(EnvironmentPhase::Creating);
    let budget = adx_agent_core::unix_time_millis() + 2_000;
    let result = fixture
        .activator
        .activate_binding(&activation(&scope("patient-polling"), None, true), budget)
        .await;
    assert!(matches!(result, Err(Error::NotReady(_))));
    // The polls follow each other at 200, 600 and 1400 ms. A fixed 200 ms interval would
    // need seven polls before the deadline reserve ends the wait.
    assert!(
        fixture.platform.count("get") <= 4,
        "{} Platform reads for one waiting request",
        fixture.platform.count("get")
    );
}

#[tokio::test]
async fn an_activation_waiting_for_readiness_does_not_recreate_a_deleted_binding() {
    let (first, second, platform, state) = replicas().await;
    *platform.created_phase.lock().unwrap() = Some(EnvironmentPhase::Creating);
    let scope = scope("deleted-while-waiting");
    // While the first request waits for readiness, another replica deletes the Binding.
    let other = second.clone();
    let deleted = scope.clone();
    platform
        .after_creating_get
        .lock()
        .unwrap()
        .push_back(Box::new(move || {
            Box::pin(async move {
                other.delete_binding(&deleted).await.unwrap();
            })
        }));
    let result = first
        .activate_binding(&activation(&scope, None, true), deadline())
        .await;
    assert!(matches!(result, Err(Error::Conflict(_))), "{result:?}");
    assert_eq!(
        platform.count("create"),
        1,
        "a request whose Binding was deleted must not create a second Environment"
    );
    assert!(state.binding(&scope).await.unwrap().is_none());
}

#[tokio::test]
async fn an_activation_waiting_for_readiness_does_not_follow_a_recreated_binding() {
    let (first, second, platform, state) = replicas().await;
    *platform.created_phase.lock().unwrap() = Some(EnvironmentPhase::Creating);
    let scope = scope("recreated-while-waiting");
    // While the first request waits, another replica deletes the Binding and a new
    // request creates a Binding with the same name: a new lifecycle.
    let other = second.clone();
    let recreated = scope.clone();
    platform
        .after_creating_get
        .lock()
        .unwrap()
        .push_back(Box::new(move || {
            Box::pin(async move {
                other.delete_binding(&recreated).await.unwrap();
                other
                    .activate_binding(&activation(&recreated, None, false), deadline())
                    .await
                    .unwrap();
            })
        }));
    let result = first
        .activate_binding(&activation(&scope, None, true), deadline())
        .await;
    assert!(matches!(result, Err(Error::Conflict(_))), "{result:?}");
    assert_eq!(
        platform.count("create"),
        2,
        "one Environment for each request, none for the waiting request's second attempt"
    );
    // The Binding of the other request is left as that request created it.
    assert!(state.binding(&scope).await.unwrap().is_some());
}

#[tokio::test]
async fn an_activation_waiting_for_readiness_does_not_follow_a_switched_environment() {
    let fixture = fixture().await;
    *fixture.platform.created_phase.lock().unwrap() = Some(EnvironmentPhase::Creating);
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
        ..scope("switched-while-waiting")
    };
    // While the request waits, an alias upgrade replaces the current Environment. The
    // candidate is ready, as it is when an upgrade switches to it.
    let state = fixture.state.clone();
    let platform = fixture.platform.clone();
    let upgraded = scope.clone();
    fixture
        .platform
        .after_creating_get
        .lock()
        .unwrap()
        .push_back(Box::new(move || {
            Box::pin(async move {
                let next: TemplateDraft = serde_json::from_value(serde_json::json!({
                    "name":"app", "image":"app:2", "isolation_runtime":"runc",
                    "resources":{"cpu_millis":1000,"memory_mib":512}, "service":[{"protocol":"http","port":8080}]
                }))
                .unwrap();
                Activator::new(state.clone(), platform.clone())
                    .publish(TENANT, &next)
                    .await
                    .unwrap();
                config.versions[0].version = "2".into();
                let revision = state
                    .alias(TENANT, "app", "production")
                    .await
                    .unwrap()
                    .unwrap()
                    .0;
                state
                    .put_alias(&config, Some(&revision))
                    .await
                    .unwrap();
                let prepared = state.prepare_binding(&upgraded).await.unwrap();
                let candidate = prepared
                    .secondary
                    .as_ref()
                    .unwrap()
                    .environment
                    .environment_id
                    .clone();
                let replaced = prepared.current.environment_id.clone();
                platform.set(&candidate, EnvironmentPhase::Running);
                state.switch_current(&prepared).await.unwrap();
                // The upgrade then deletes the Environment that was replaced, so Platform
                // has no record of it any more.
                platform.observations.lock().unwrap().remove(&replaced);
            })
        }));
    let result = fixture
        .activator
        .activate_binding(&activation(&scope, None, true), deadline())
        .await;
    assert!(
        matches!(&result, Err(Error::Conflict(message)) if message.contains("changed while waiting")),
        "{result:?}"
    );
    assert_eq!(
        fixture.platform.count("create"),
        1,
        "the request created only the Environment it selected first"
    );
    let binding = fixture.state.binding(&scope).await.unwrap().unwrap();
    assert_ne!(
        binding.current.version, "1",
        "the Binding was switched by the upgrade"
    );
}

#[tokio::test]
async fn an_activation_waiting_for_readiness_reports_a_terminal_environment() {
    for (phase, expected) in [
        (EnvironmentPhase::Failed, "Environment failed"),
        (
            EnvironmentPhase::Deleted,
            "Environment deletion is not yet confirmed",
        ),
    ] {
        let fixture = fixture().await;
        *fixture.platform.created_phase.lock().unwrap() = Some(EnvironmentPhase::Creating);
        let scope = scope("terminal-while-waiting");
        // The Environment reaches a terminal state while the request waits for it to be ready.
        let platform = fixture.platform.clone();
        fixture
            .platform
            .after_creating_get
            .lock()
            .unwrap()
            .push_back(Box::new(move || {
                Box::pin(async move {
                    for observed in platform.observations.lock().unwrap().values_mut() {
                        if observed.phase == EnvironmentPhase::Creating {
                            observed.phase = phase;
                            observed.ready = false;
                        }
                    }
                })
            }));
        let result = fixture
            .activator
            .activate_binding(&activation(&scope, None, true), deadline())
            .await;
        assert!(
            matches!(&result, Err(Error::Conflict(message)) if message.contains(expected)),
            "{phase:?}: {result:?}"
        );
    }
}

#[tokio::test]
async fn terminal_environments_are_reported_the_same_with_and_without_the_cache() {
    let fixture = fixture().await;
    let binding = activate(&fixture, "terminal").await;
    let id = binding.current.environment_id.clone();
    // The first activation cached the Binding; bypassing the cache reads the records again.
    // Platform reports a failed Environment as `failed`. One that was deleted it reports as
    // missing, which the last part of this test covers; `Deleted` pins the rule that a cache
    // hit shares with a cache miss for an Environment Platform reports as deleted.
    for (phase, expected) in [
        (EnvironmentPhase::Failed, "Environment failed"),
        (
            EnvironmentPhase::Deleted,
            "Environment deletion is not yet confirmed",
        ),
    ] {
        fixture.platform.set(&id, phase);
        for bypass_cache in [false, true] {
            let mut request = activation(&binding.scope, None, true);
            request.bypass_cache = bypass_cache;
            let error = fixture
                .activator
                .activate_binding(&request, deadline())
                .await
                .unwrap_err();
            assert!(
                matches!(&error, Error::Conflict(message) if message.contains(expected)),
                "{phase:?}, bypass_cache {bypass_cache}: {error:?}"
            );
        }
    }
    // A paused Environment is reported on both paths. An activation does not wake it.
    fixture.platform.set(&id, EnvironmentPhase::Paused);
    for bypass_cache in [false, true] {
        let mut request = activation(&binding.scope, None, true);
        request.bypass_cache = bypass_cache;
        let status = fixture
            .activator
            .activate_binding(&request, deadline())
            .await
            .unwrap();
        assert_eq!(status.runtime_phase, Some(EnvironmentPhase::Paused));
        assert!(!status.ready);
    }
    assert_eq!(fixture.platform.count("resume"), 0);
    // Confirmed absence replaces the Environment on both activation paths.
    let mut current = binding;
    for bypass_cache in [false, true] {
        fixture
            .platform
            .observations
            .lock()
            .unwrap()
            .remove(&current.current.environment_id);
        let before = fixture.platform.count("create");
        let mut request = activation(&current.scope, None, true);
        request.bypass_cache = bypass_cache;
        let status = fixture
            .activator
            .activate_binding(&request, deadline())
            .await
            .unwrap();
        assert_eq!(status.runtime_phase, Some(EnvironmentPhase::Running));
        assert!(status.ready);
        assert_eq!(status.binding.generation, current.generation);
        assert_ne!(
            status.binding.current.environment_id,
            current.current.environment_id
        );
        assert_eq!(
            fixture.platform.count("create"),
            before + 1,
            "bypass_cache {bypass_cache}"
        );
        current = status.binding;
    }
}

async fn starting_replacement(fixture: &Fixture, name: &str) -> (AgentBinding, String) {
    let original = activate(fixture, name).await;
    fixture
        .platform
        .observations
        .lock()
        .unwrap()
        .remove(&original.current.environment_id);
    let prepared = fixture
        .state
        .prepare_paused_rebuild(&original)
        .await
        .unwrap();
    let candidate = prepared.secondary.unwrap().environment.environment_id;
    fixture.platform.set(&candidate, EnvironmentPhase::Creating);
    (original, candidate)
}

#[tokio::test]
async fn rebuild_activation_honors_wait_ready_and_promotes_only_when_ready() {
    let fixture = fixture().await;
    let (original, candidate) = starting_replacement(&fixture, "rebuild-wait").await;
    let reads = fixture.platform.count("get");
    let budget = || adx_agent_core::unix_time_millis() + 1_000;
    let immediate = fixture
        .activator
        .activate_binding(&activation(&original.scope, None, false), budget())
        .await
        .unwrap();
    assert!(!immediate.ready);
    assert_eq!(immediate.runtime_phase, Some(EnvironmentPhase::Creating));
    assert_eq!(immediate.binding.current, original.current);
    assert!(fixture.platform.count("get") - reads <= 2);

    let reads = fixture.platform.count("get");
    let waiting = activation(&original.scope, None, true);
    assert!(matches!(
        fixture.activator.activate_binding(&waiting, budget()).await,
        Err(Error::NotReady(_))
    ));
    assert!(fixture.platform.count("get") - reads <= 3);
    let saved = fixture
        .state
        .binding(&original.scope)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved.current, original.current);
    assert_eq!(
        saved.secondary.unwrap().environment.environment_id,
        candidate
    );

    // Only the second Platform read sees Ready, so this exercises the waiting path.
    let reads = fixture.platform.count("get");
    *fixture.platform.creating_gets.lock().unwrap() = 0;
    *fixture.platform.ready_after_gets.lock().unwrap() = Some(1);
    let ready = fixture
        .activator
        .activate_binding(&waiting, deadline())
        .await
        .unwrap();
    assert!(fixture.platform.count("get") - reads >= 2);
    assert!(ready.ready);
    assert_eq!(ready.binding.generation, original.generation);
    assert_eq!(ready.binding.current.environment_id, candidate);
    assert_eq!(fixture.platform.count("create"), 1);
}

#[tokio::test]
async fn rebuild_wait_rejects_a_deleted_binding_and_preserves_a_new_generation() {
    let fixture = fixture().await;
    let (original, candidate) = starting_replacement(&fixture, "rebuild-fence").await;
    let state = fixture.state.clone();
    let platform = fixture.platform.clone();
    let scope = original.scope.clone();
    let parameters = original.parameters.clone();
    {
        let mut hooks = fixture.platform.after_creating_get.lock().unwrap();
        hooks.push_back(Box::new(|| Box::pin(async {})));
        hooks.push_back(Box::new(move || {
            Box::pin(async move {
                let deleting = state.begin_delete(&scope).await.unwrap();
                platform.observations.lock().unwrap().remove(&candidate);
                state.finish_delete(&deleting).await.unwrap();
                state
                    .create_binding_for_version(scope, &parameters, false, "1", None)
                    .await
                    .unwrap();
            })
        }));
    }
    assert!(matches!(
        fixture
            .activator
            .activate_binding(&activation(&original.scope, None, true), deadline())
            .await,
        Err(Error::Conflict(_))
    ));
    let saved = fixture
        .state
        .binding(&original.scope)
        .await
        .unwrap()
        .unwrap();
    assert_ne!(saved.generation, original.generation);
    assert!(saved.secondary.is_none());
    assert_eq!(fixture.platform.count("create"), 1);
}

#[tokio::test]
async fn rebuild_wait_does_not_replace_a_candidate_that_fails_mid_request() {
    let fixture = fixture().await;
    let (original, candidate) = starting_replacement(&fixture, "rebuild-failed").await;
    let platform = fixture.platform.clone();
    fixture
        .platform
        .after_creating_get
        .lock()
        .unwrap()
        .push_back(Box::new(move || {
            Box::pin(async move {
                platform.set(&candidate, EnvironmentPhase::Failed);
            })
        }));
    let result = fixture
        .activator
        .activate_binding(
            &activation(&original.scope, None, true),
            adx_agent_core::unix_time_millis() + 1_000,
        )
        .await;
    assert!(matches!(result, Err(Error::Conflict(_))), "{result:?}");
    let saved = fixture
        .state
        .binding(&original.scope)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved.current, original.current);
    assert_eq!(
        saved.secondary.unwrap().intent,
        adx_agent_core::SecondaryIntent::Preparing
    );
    assert_eq!(fixture.platform.count("create"), 1);
    assert_eq!(fixture.platform.count("delete"), 0);
}

async fn assert_rebuild_wait_replaces_missing_candidate(ready_when_observed: bool) {
    let fixture = fixture().await;
    let (original, candidate) = starting_replacement(&fixture, "rebuild-ready-missing").await;
    let activator = Arc::new(fixture.activator);
    let background = activator.clone();
    let scope = original.scope.clone();
    let platform = fixture.platform.clone();
    let starting = platform.clone();
    let running = candidate.clone();
    let removed = candidate.clone();
    {
        let mut hooks = fixture.platform.after_get.lock().unwrap();
        hooks.push_back(Box::new(move || {
            Box::pin(async move {
                let mut record = observation(TENANT, &running, EnvironmentPhase::Running);
                record.ready = ready_when_observed;
                starting
                    .observations
                    .lock()
                    .unwrap()
                    .insert(running, record);
            })
        }));
        hooks.push_back(Box::new(move || {
            Box::pin(async move {
                assert_eq!(
                    platform.stored(&removed).unwrap().phase,
                    EnvironmentPhase::Running
                );
                platform.observations.lock().unwrap().remove(&removed);
                // Run a background round before the waiting request receives
                // the observation. It must wait for that read and its acknowledgement.
                let mut reconcile = Box::pin(background.reconcile_binding(&scope, deadline()));
                std::future::poll_fn(|cx| {
                    assert!(std::future::Future::poll(reconcile.as_mut(), cx).is_pending());
                    std::task::Poll::Ready(())
                })
                .await;
            })
        }));
    }
    let mut request = activation(&original.scope, None, true);
    request.bypass_cache = true;
    let result = activator.activate_binding(&request, deadline()).await;
    let ids = fixture.platform.created_ids.lock().unwrap().clone();
    assert!(
        !ids.contains(&candidate),
        "CREATE reused the confirmed candidate: {ids:?}"
    );
    let ready = result.unwrap();
    assert!(ready.ready);
    assert_eq!(ready.binding.generation, original.generation);
    assert_eq!(ready.binding.parameters, original.parameters);
    assert_eq!(ready.binding.current.version, original.current.version);
    assert_eq!(
        ids,
        [
            original.current.environment_id,
            ready.binding.current.environment_id
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn rebuild_wait_never_recreates_a_confirmed_missing_candidate() {
    assert_rebuild_wait_replaces_missing_candidate(true).await;
    assert_rebuild_wait_replaces_missing_candidate(false).await;
}

#[tokio::test(start_paused = true)]
async fn rebuild_creation_backoff_respects_explicit_activation_wait_mode() {
    let fixture = fixture().await;
    let (original, candidate) = starting_replacement(&fixture, "rebuild-deferred").await;
    fixture.platform.set(&candidate, EnvironmentPhase::Failed);
    assert!(!fixture
        .activator
        .reconcile_binding(&original.scope, deadline())
        .await
        .unwrap());
    let before = fixture
        .state
        .binding(&original.scope)
        .await
        .unwrap()
        .unwrap();
    let successor = before
        .secondary
        .as_ref()
        .unwrap()
        .environment
        .environment_id
        .clone();
    let calls = fixture.platform.calls();
    let mut request = activation(&original.scope, None, false);
    request.bypass_cache = true;
    let budget = || adx_agent_core::unix_time_millis() + 1_000;
    let start = tokio::time::Instant::now();
    let pending = fixture
        .activator
        .activate_binding(&request, budget())
        .await
        .unwrap();
    assert_eq!(tokio::time::Instant::now(), start);
    assert!(!pending.ready);
    assert_eq!(pending.runtime_phase, None);
    assert_eq!(pending.binding, before);

    request.wait_ready = true;
    assert!(matches!(
        fixture.activator.activate_binding(&request, budget()).await,
        Err(Error::NotReady(_))
    ));
    assert_eq!(fixture.platform.calls(), calls);
    assert_eq!(
        fixture.state.binding(&original.scope).await.unwrap(),
        Some(before)
    );

    tokio::time::advance(Duration::from_secs(5)).await;
    let ready = fixture
        .activator
        .activate_binding(&request, deadline())
        .await
        .unwrap();
    assert!(ready.ready);
    assert_eq!(ready.binding.current.environment_id, successor);
    assert_eq!(fixture.platform.count("create"), 2);
}

#[tokio::test]
async fn rebuild_wait_preserves_an_unknown_create_outcome() {
    let fixture = fixture().await;
    let original = activate(&fixture, "rebuild-unknown").await;
    fixture
        .platform
        .observations
        .lock()
        .unwrap()
        .remove(&original.current.environment_id);
    fixture
        .platform
        .after_create
        .lock()
        .unwrap()
        .push_back(Box::new(|| Box::pin(std::future::pending())));
    let result = fixture
        .activator
        .activate_binding(
            &activation(&original.scope, None, true),
            adx_agent_core::unix_time_millis() + 600,
        )
        .await;
    assert!(
        matches!(result, Err(Error::OutcomeUnknown(_))),
        "{result:?}"
    );
    let saved = fixture
        .state
        .binding(&original.scope)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved.current, original.current);
    let secondary = saved.secondary.unwrap();
    assert_eq!(secondary.intent, adx_agent_core::SecondaryIntent::Preparing);
    let candidate = secondary.environment.environment_id;
    assert_eq!(
        fixture.platform.created_ids.lock().unwrap().as_slice(),
        [original.current.environment_id.as_str(), candidate.as_str()]
    );

    // The lost CREATE reply did not confirm the allocation. A retry after an
    // absent observation must use the same ID until the outcome is known.
    fixture
        .platform
        .observations
        .lock()
        .unwrap()
        .remove(&candidate);
    let ready = fixture
        .activator
        .activate_binding(&activation(&original.scope, None, true), deadline())
        .await
        .unwrap();
    assert_eq!(ready.binding.current.environment_id, candidate);
    assert_eq!(
        fixture.platform.created_ids.lock().unwrap().last(),
        Some(&candidate)
    );
    assert_eq!(fixture.platform.count("create"), 3);
}

/// The request deadline has passed before the resume is submitted. Platform completes a resume
/// without the requester, so nothing is submitted that nobody can receive the result of.
#[tokio::test]
async fn a_resume_whose_deadline_has_passed_is_not_submitted() {
    let fixture = fixture().await;
    let binding = activate(&fixture, "late-resume").await;
    fixture
        .platform
        .set(&binding.current.environment_id, EnvironmentPhase::Paused);
    let expired = adx_agent_core::unix_time_millis().saturating_sub(1);
    let reads_before = fixture.platform.count("get");
    let result = fixture
        .activator
        .resume_binding(&binding.scope, expired)
        .await;
    assert!(matches!(result, Err(Error::Unavailable(_))), "{result:?}");
    assert_eq!(
        fixture.platform.count("resume"),
        0,
        "the resume was not submitted"
    );
    assert_eq!(
        fixture.platform.count("get"),
        reads_before + 1,
        "the Environment was read once more to learn that it is paused"
    );
}

/// A resume that Platform has not answered when the request deadline passes. The resume was
/// submitted, so its outcome is unknown. The Activator stops waiting with the request.
#[tokio::test]
async fn a_resume_outlasted_by_the_request_deadline_ends_as_unknown_and_stops_waiting() {
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let platform = Arc::new(Platform::default());
    let activator = Arc::new(Activator::new(state.clone(), platform.clone()));
    activator.publish(TENANT, &template()).await.unwrap();
    let binding = activator
        .activate_binding(&activation(&scope("slow-resume"), None, false), deadline())
        .await
        .unwrap()
        .binding;
    let id = binding.current.environment_id.clone();
    platform.set(&id, EnvironmentPhase::Paused);
    *platform.hang_resume.lock().unwrap() = true;
    const TOKEN: &str = "test-activator-token-at-least-32-bytes";
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!(
        "http://{}/internal/adx/v1/bindings/resume",
        listener.local_addr().unwrap()
    );
    let app =
        adx_activator::server::router(activator.clone(), TOKEN, Duration::from_secs(60)).unwrap();
    let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    // The Gateway states the deadline of its own request; Platform never answers the resume.
    let deadline = adx_agent_core::unix_time_millis() + 300;
    let response = reqwest::Client::new()
        .post(&url)
        .bearer_auth(TOKEN)
        .header(DEADLINE_HEADER, deadline.to_string())
        .json(&serde_json::json!({"scope": binding.scope}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::SERVICE_UNAVAILABLE);
    assert!(matches!(
        response.json::<Error>().await.unwrap(),
        Error::OutcomeUnknown(_)
    ));
    assert_eq!(
        platform.count("resume"),
        1,
        "the resume was submitted to Platform"
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        while platform.resume_waiting.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the Activator must stop waiting for Platform with the request");
    task.abort();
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
        .resume_binding(&binding.scope, deadline())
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
    // Both pauses reached Platform with a new operation identity. The identity that
    // `Environment::pause` repeats would have been rejected after the resume, as Platform does.
    assert_eq!(fixture.platform.count("pause_new_identity"), 2);
    assert_eq!(fixture.platform.count("pause_repeated_identity"), 0);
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
    // Waking the current Environment does not disturb the upgrade, also while the
    // Environment is paused and Platform has to resume it.
    fixture
        .platform
        .set(&binding.current.environment_id, EnvironmentPhase::Paused);
    let resumed = fixture
        .activator
        .resume_binding(&scope, deadline())
        .await
        .unwrap();
    assert_eq!(resumed.runtime_phase, Some(EnvironmentPhase::Running));
    assert!(resumed.ready);
    assert_eq!(fixture.platform.count("resume"), 1);
    assert_eq!(
        resumed.binding,
        fixture.state.binding(&scope).await.unwrap().unwrap()
    );
    assert!(resumed.binding.secondary.is_some());
}

#[tokio::test]
async fn resume_wakes_a_paused_environment_once() {
    let fixture = fixture().await;
    let binding = activate(&fixture, "resume").await;
    let id = binding.current.environment_id.clone();
    fixture.platform.set(&id, EnvironmentPhase::Paused);
    let resumed = fixture
        .activator
        .resume_binding(&binding.scope, deadline())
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
        .resume_binding(&binding.scope, deadline())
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
            fixture
                .activator
                .resume_binding(&binding.scope, deadline())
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
            .resume_binding(&absent.scope, deadline())
            .await,
        Err(Error::Conflict(_))
    ));
    assert!(matches!(
        fixture
            .activator
            .resume_binding(&scope("missing"), deadline())
            .await,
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
        fixture
            .activator
            .resume_binding(&binding.scope, deadline())
            .await,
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
            .resume_binding(&binding.scope, deadline())
            .await
            .unwrap()
            .runtime_phase,
        Some(EnvironmentPhase::Running)
    );
}

#[tokio::test]
async fn unconfirmed_delete_preserves_deleting_binding_for_bounded_retry() {
    let fixture = fixture().await;
    let binding = activate(&fixture, "delete-timeout").await;
    *fixture.platform.delete_error.lock().unwrap() = Some(EnvironmentError::OutcomeUnknown(
        "delete request timed out before the template termination grace period".into(),
    ));
    assert!(matches!(
        fixture.activator.delete_binding(&binding.scope).await,
        Err(Error::OutcomeUnknown(_))
    ));
    let stored = fixture
        .state
        .binding(&binding.scope)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.phase, BindingPhase::Deleting);
    assert_eq!(stored.generation, binding.generation);
    assert_eq!(fixture.platform.count("delete"), 1);
    // The caller retries the same AgentBinding with a sufficient request budget;
    // it must not create a new identity before the platform confirms deletion.
    fixture
        .activator
        .delete_binding(&binding.scope)
        .await
        .unwrap();
    assert!(fixture
        .state
        .binding(&binding.scope)
        .await
        .unwrap()
        .is_none());
    assert_eq!(fixture.platform.count("delete"), 2);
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
        fixture
            .activator
            .resume_binding(&binding.scope, deadline())
            .await,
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
