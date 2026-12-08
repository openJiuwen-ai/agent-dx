use crate::{
    server::{failure, Service},
    Activator, Error, Result,
};
use adx_agent_core::{
    service_pool::{PoolRoute, PoolScope, PoolTarget, SessionRequest},
    transport::RequestProgress,
    TemplateRef,
};
use axum::{
    extract::State,
    response::{IntoResponse, Response},
    Extension, Json,
};
use std::sync::Arc;

pub(crate) async fn admit(
    State(s): State<Service>,
    Extension(deadline): Extension<u64>,
    Extension(progress): Extension<Arc<RequestProgress>>,
    Json(route): Json<PoolRoute>,
) -> Response {
    let activator = match s.activator() {
        Ok(a) => a,
        Err(e) => return failure(e),
    };
    progress.start_write();
    let started = std::time::Instant::now();
    let admitted = activator.admit_pool(&route, deadline).await;
    activator.telemetry.observe(&admitted, started.elapsed());
    match admitted {
        Ok(target) => Json(target.map(|(grant, port)| {
            let id = adx_agent_core::harness::AdmissionIdentity::new(
                &grant.scope.tenant,
                &grant.runtime_id,
                &grant.admission_id,
            );
            PoolTarget {
                capability: s.signer.capability(&id),
                grant,
                port,
            }
        }))
        .into_response(),
        Err(e) => failure(e),
    }
}
impl Activator {
    async fn admit_pool(
        &self,
        route: &PoolRoute,
        deadline: u64,
    ) -> Result<Option<(adx_agent_core::service_pool::AdmissionGrant, u16)>> {
        let scope = &route.scope;
        scope.validate().map_err(Error::Invalid)?;
        if route.has_explicit_binding {
            if self.state.is_pool_binding(scope).await? {
                return Err(Error::Forbidden(
                    "pool member requires shared session admission".into(),
                ));
            }
            return Ok(None);
        }
        let alias = match &scope.template_ref {
            TemplateRef::Alias(a) => a.clone(),
            TemplateRef::Version(v) => {
                if route.session_parameter.is_none() {
                    return Ok(None);
                }
                match self
                    .state
                    .pool_for_version(&scope.tenant, &scope.template, v)
                    .await?
                {
                    Some(a) => a,
                    None => {
                        if self
                            .state
                            .template(&scope.tenant, &scope.template, v)
                            .await?
                            .is_some_and(|t| t.service_pool.is_some())
                        {
                            return Err(Error::Conflict("version has no owning pool".into()));
                        }
                        return Ok(None);
                    }
                }
            }
        };
        let identity = PoolScope {
            tenant: scope.tenant.clone(),
            template: scope.template.clone(),
            alias,
        };
        let Some(pool) = self.state.service_pool(&identity).await? else {
            return Ok(None);
        };
        if route.duplicate_session || route.duplicate_ttl {
            return Err(Error::Invalid("duplicate session parameter or TTL".into()));
        }
        let session = route.session_parameter.as_deref().ok_or_else(|| {
            Error::Invalid("sessionId is required for shared alias access".into())
        })?;
        adx_agent_core::identifier(session, "sessionId").map_err(Error::Invalid)?;
        let ttl = route
            .ttl_header
            .as_deref()
            .map(|s| {
                s.parse::<u64>()
                    .ok()
                    .filter(|v| *v > 0 && s.bytes().all(|c| c.is_ascii_digit()))
                    .ok_or_else(|| {
                        Error::Invalid("session TTL must be a positive integer in seconds".into())
                    })
            })
            .transpose()?;
        let input = SessionRequest {
            tenant: scope.tenant.clone(),
            template: scope.template.clone(),
            template_ref: scope.template_ref.clone(),
            session_id: session.into(),
            request_id: route
                .request_id
                .clone()
                .unwrap_or_else(|| uuid::Uuid::new_v4().to_string()),
            idle_timeout_seconds: ttl,
        };
        adx_agent_core::identifier(&input.request_id, "request ID").map_err(Error::Invalid)?;
        if input.idle_timeout_seconds.is_some_and(|s| {
            s.checked_mul(1000)
                .and_then(|m| adx_agent_core::unix_time_millis().checked_add(m))
                .is_none()
        }) {
            return Err(Error::Invalid("session TTL exceeds supported clock".into()));
        }
        let mapping = self.state.pool_session(&identity, session).await?;
        let candidate = match (&scope.template_ref, &mapping) {
            (TemplateRef::Version(v), Some(m)) if v != &m.version => {
                return Err(Error::Conflict(
                    "session is pinned to another version".into(),
                ))
            }
            (_, Some(m)) => m.version.clone(),
            (TemplateRef::Version(v), None) => v.clone(),
            (TemplateRef::Alias(a), None) => self
                .state
                .alias(&identity.tenant, &identity.template, a)
                .await?
                .ok_or(Error::NotFound)?
                .1
                .select(session)
                .map_err(Error::Invalid)?
                .to_owned(),
        };
        let template = self
            .state
            .template(&identity.tenant, &identity.template, &candidate)
            .await?
            .ok_or(Error::NotFound)?;
        let port = route
            .service
            .select(&template.service)
            .map_err(Error::Invalid)?;
        let now = adx_agent_core::unix_time_millis();
        // The caller and the middleware enforce the outer deadline. Leave a small
        // portion of the remaining budget to classify the timeout and return it.
        let response_budget = (deadline.saturating_sub(now) / 10).min(100);
        let limit = deadline
            .saturating_sub(response_budget)
            .min(now.saturating_add(u64::from(pool.policy.admission_wait_timeout_seconds) * 1000));
        let waiting = match self
            .state
            .enqueue(&pool, &input, &self.incarnation, &candidate, limit)
            .await
        {
            Ok(w) => w,
            Err(adx_agent_store::Error::Conflict(reason))
                if reason == "request ID already registered" =>
            {
                let encode =
                    |s: &str| adx_agent_core::target::encode_binding_id(s).map_err(Error::Invalid);
                let kind = match &input.template_ref {
                    TemplateRef::Version(_) => "versions",
                    TemplateRef::Alias(_) => "aliases",
                };
                let location = format!(
                    "/api/agent/v2/templates/{}/{}/{}/service-pool/sessions/{}/requests/{}",
                    encode(&input.template)?,
                    kind,
                    encode(input.template_ref.name())?,
                    encode(&input.session_id)?,
                    encode(&input.request_id)?
                );
                return Err(Error::DuplicateRequest { location });
            }
            Err(e) => return Err(e.into()),
        };
        let mut cancel = CancelWait(Some((self.state.clone(), waiting.clone())));
        let ready = self.wait_signals.watch(&waiting.token);
        self.dispatch(&pool).await?;

        loop {
            let now = adx_agent_core::unix_time_millis();
            if now >= limit {
                cancel.0.take(); // expiry is recorded by the dispatcher; this was not a client cancellation.
                let mapping = self.state.pool_session(&identity, session).await?;
                let healthy =
                    self.state
                        .pool_members(&identity)
                        .await?
                        .iter()
                        .any(|m| match &mapping {
                            Some(pinned) => {
                                m.binding_id == pinned.binding_id
                                    && matches!(
                                        m.state,
                                        adx_agent_store::MemberState::Ready
                                            | adx_agent_store::MemberState::Draining
                                    )
                            }
                            None => {
                                m.version == candidate
                                    && m.state == adx_agent_store::MemberState::Ready
                            }
                        });
                return Err(if healthy {
                    Error::CapacityTimeout("no member capacity before admission deadline".into())
                } else {
                    Error::NotReady("no ready member before admission deadline".into())
                });
            }
            if let Some(grant) = self.state.claim_assignment(&waiting, now).await? {
                cancel.0.take();
                if grant.version != candidate {
                    let actual = self
                        .state
                        .template(&identity.tenant, &identity.template, &grant.version)
                        .await?
                        .ok_or(Error::NotFound)?;
                    return Ok(Some((
                        grant,
                        route
                            .service
                            .select(&actual.service)
                            .map_err(Error::Invalid)?,
                    )));
                }
                return Ok(Some((grant, port)));
            }
            let recheck = std::time::Duration::from_millis(limit.saturating_sub(now).min(3000));
            let _ = tokio::time::timeout(recheck, ready.notified()).await;
        }
    }
}

struct CancelWait(Option<(adx_agent_store::AgentState, adx_agent_store::Waiting)>);
impl Drop for CancelWait {
    fn drop(&mut self) {
        if let Some((state, waiting)) = self.0.take() {
            tokio::spawn(async move {
                if let Err(error) = state.cancel_wait(&waiting).await {
                    tracing::warn!(%error,"wait cancellation deferred to deadline");
                }
            });
        }
    }
}
