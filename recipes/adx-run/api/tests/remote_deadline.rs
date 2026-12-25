use adx_activator::Activator;
use adx_agent_api::{activator::ActivatorClient, Error};
use adx_agent_core::{environment::*, Scope, TemplateVersion};
use adx_agent_store::{AgentState, Index, Key, MemoryRepository, Record, Repository, Transaction};
use std::{sync::Arc, time::Duration};

struct StalledStore;
#[async_trait::async_trait]
impl Repository for StalledStore {
    async fn get(&self, _: &Key) -> adx_agent_store::Result<Option<Record>> {
        std::future::pending().await
    }
    async fn commit(&self, _: &Transaction) -> adx_agent_store::Result<bool> {
        std::future::pending().await
    }
    async fn page(
        &self,
        _: &Index,
        _: Option<&str>,
        _: usize,
    ) -> adx_agent_store::Result<Vec<(String, Record)>> {
        std::future::pending().await
    }
}
struct StalledEnvironment;
#[async_trait::async_trait]
impl Environment for StalledEnvironment {
    async fn create(
        &self,
        _: &CreateEnvironment,
    ) -> Result<EnvironmentObservation, EnvironmentError> {
        std::future::pending().await
    }
    async fn get(
        &self,
        _: &str,
        _: &str,
    ) -> Result<Option<EnvironmentObservation>, EnvironmentError> {
        std::future::pending().await
    }
    async fn delete(&self, _: &str, _: &str) -> Result<EnvironmentObservation, EnvironmentError> {
        std::future::pending().await
    }
}
fn scope() -> Scope {
    Scope {
        tenant: "tenant".into(),
        template: "app".into(),
        template_ref: adx_agent_core::TemplateRef::Version("1".into()),
        binding_id: "env".into(),
    }
}
fn template() -> TemplateVersion {
    serde_json::from_value(serde_json::json!({"name":"app","version":"1","image":"app:1","isolation_runtime":"runc","resources":{"cpu_millis":1000,"memory_mib":512},"service":[{"protocol":"http","port":8080}]})).unwrap()
}

fn context() -> adx_agent_api::request::RequestContext {
    adx_agent_api::request::RequestContext::new(Duration::from_secs(1))
}
#[tokio::test]
async fn caller_deadline_distinguishes_remote_reads_and_possible_writes() {
    let control = remote_control(Activator::new(
        AgentState::new(Arc::new(StalledStore)),
        Arc::new(StalledEnvironment),
    ))
    .await;
    let ctx = context();
    assert!(matches!(
        ctx.run(control.template(&ctx, "tenant", "app", "1")).await,
        Err(Error::Unavailable(_))
    ));
    let ctx = context();
    assert!(matches!(
        ctx.run(control.binding(&ctx, &scope())).await,
        Err(Error::Unavailable(_))
    ));
    let ctx = context();
    assert!(matches!(
        ctx.run(control.publish(
            &ctx,
            "tenant",
            &adx_agent_core::TemplateDraft::from(&template())
        ))
        .await,
        Err(Error::OutcomeUnknown(_))
    ));
}
#[tokio::test]
async fn timed_out_activation_keeps_identity_for_another_replica() {
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let a = remote_control(Activator::new(state.clone(), Arc::new(StalledEnvironment))).await;
    let b = remote_control(Activator::new(state, Arc::new(StalledEnvironment))).await;
    a.publish(
        &context(),
        "tenant",
        &adx_agent_core::TemplateDraft::from(&template()),
    )
    .await
    .unwrap();
    let ctx = context();
    assert!(matches!(
        ctx.run(a.activate(&ctx, &scope(), None)).await,
        Err(Error::OutcomeUnknown(_))
    ));
    let original = b.binding(&context(), &scope()).await.unwrap();
    let ctx = context();
    assert!(matches!(
        ctx.run(b.activate(&ctx, &scope(), None)).await,
        Err(Error::OutcomeUnknown(_))
    ));
    assert_eq!(a.binding(&context(), &scope()).await.unwrap(), original);
    let ctx = context();
    assert!(matches!(
        ctx.run(a.delete_binding(&ctx, &scope())).await,
        Err(Error::OutcomeUnknown(_))
    ));
    assert_eq!(
        b.binding(&context(), &scope()).await.unwrap().phase,
        adx_agent_core::BindingPhase::Deleting
    );
}

async fn remote_control(activator: Activator) -> ActivatorClient {
    let token = "deadline-test-service-token-at-least-32-bytes";
    let timeout = Duration::from_secs(3);
    let app = adx_activator::server::router(Arc::new(activator), token, timeout).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    ActivatorClient::new(vec![url], token.into(), timeout, None, true).unwrap()
}

#[tokio::test]
async fn remote_activation_passes_the_original_deadline_to_environment_create() {
    struct ObserveDeadline(std::sync::Mutex<Option<u64>>);
    #[async_trait::async_trait]
    impl Environment for ObserveDeadline {
        async fn create(
            &self,
            request: &CreateEnvironment,
        ) -> Result<EnvironmentObservation, EnvironmentError> {
            *self.0.lock().unwrap() = request.deadline_unix_ms;
            Ok(EnvironmentObservation {
                id: request.id.clone(),
                tenant: request.tenant.clone(),
                phase: EnvironmentPhase::Running,
                ready: true,
                assignment_generation: None,
                creation_generation: None,
                runtime_id: None,
                message: None,
                failure: None,
            })
        }
        async fn get(
            &self,
            _: &str,
            _: &str,
        ) -> Result<Option<EnvironmentObservation>, EnvironmentError> {
            tokio::time::sleep(Duration::from_millis(50)).await;
            Ok(None)
        }
        async fn delete(
            &self,
            _: &str,
            _: &str,
        ) -> Result<EnvironmentObservation, EnvironmentError> {
            Err(EnvironmentError::NotFound)
        }
    }
    let backend = Arc::new(ObserveDeadline(std::sync::Mutex::new(None)));
    let client = remote_control(Activator::new(
        AgentState::new(Arc::new(MemoryRepository::default())),
        backend.clone(),
    ))
    .await;
    client
        .publish(
            &context(),
            "tenant",
            &adx_agent_core::TemplateDraft::from(&template()),
        )
        .await
        .unwrap();
    let ctx = context();
    let original = ctx.deadline_unix_ms();
    let target = client.activate(&ctx, &scope(), None).await.unwrap();
    assert_eq!(target.binding.scope, scope());
    let received = backend.0.lock().unwrap().unwrap();
    assert!(
        received <= original + 2,
        "deadline was extended: {received} > {original}"
    );
    assert!(received >= original.saturating_sub(10));
}
