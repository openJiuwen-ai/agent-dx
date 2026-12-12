//! Bounded wait around the shared Store admission transaction.
use crate::{Activator, Error, Result};
use adx_agent_core::environment::EnvironmentPhase;
use adx_agent_core::{
    session::{
        Admission, AdmissionRequest, Receipt, ReceiptUpdate, ReceiptUpdateKind, SessionPhase,
        SessionScope,
    },
    transport::RequestProgress,
    Scope,
};
use adx_agent_store::RuntimeFailureEvidence;
use std::time::Duration;

impl Activator {
    pub async fn admit_service(
        &self,
        request: &AdmissionRequest,
        request_deadline: u64,
        progress: &RequestProgress,
    ) -> Result<Receipt> {
        request.validate().map_err(Error::Invalid)?;
        let remaining = request_deadline.saturating_sub(self.state.service_time_ms().await?);
        tokio::time::timeout(
            Duration::from_millis(remaining),
            self.refresh_session_affinity(&request.scope),
        )
        .await
        .map_err(|_| Error::Unavailable("request deadline expired before admission".into()))??;
        if request.retry_of.is_some() {
            self.state.prepare_unsent_retry(request).await?;
        }
        let mut wait_deadline = None;
        let mut cancellation = CancelWait {
            state: self.state.clone(),
            request: None,
        };
        let jitter = u64::from(uuid::Uuid::new_v4().as_bytes()[0] % 20);
        loop {
            let now = self.state.service_time_ms().await?;
            if now >= request_deadline {
                return Err(Error::Unavailable(
                    "request deadline expired before admission".into(),
                ));
            }
            let deadline = wait_deadline.unwrap_or(request_deadline);
            if now >= deadline {
                if self.state.cancel_wait(request).await? {
                    cancellation.request = None;
                    return Err(Error::AdmissionWaitTimeout);
                }
                if self.state.has_service_receipt(request).await? {
                    return Err(Error::OutcomeUnknown("admission raced timeout".into()));
                }
                return Err(Error::AdmissionWaitTimeout);
            }
            match self
                .state
                .try_admit_service_with_progress(request, deadline, Some(progress))
                .await?
            {
                Admission::Reserved(receipt) => {
                    cancellation.request = None;
                    return Ok(receipt);
                }
                Admission::QueueFull => return Err(Error::AdmissionQueueFull),
                Admission::Duplicate(receipt) => {
                    if request.retry_of.as_deref() == Some(receipt.admission_id.as_str())
                        && receipt.phase == adx_agent_core::session::ReceiptPhase::Reserved
                    {
                        return Err(Error::NotReady("waiting for old runtime evidence".into()));
                    }
                    return Err(Error::Conflict(format!(
                        "request already has an admission receipt in phase {:?}",
                        receipt.phase
                    )));
                }
                Admission::DeadlineElapsed => {
                    return Err(Error::Unavailable("admission deadline elapsed".into()))
                }
                Admission::WaitingForReplacement => {
                    let remaining =
                        request_deadline.saturating_sub(self.state.service_time_ms().await?);
                    tokio::time::sleep(Duration::from_millis((100 + jitter).min(remaining))).await;
                }
                Admission::Full { wait_ms, .. } => {
                    cancellation.request.get_or_insert_with(|| request.clone());
                    let stop = *wait_deadline.get_or_insert_with(|| {
                        now.saturating_add(u64::from(wait_ms)).min(request_deadline)
                    });
                    tokio::time::sleep(Duration::from_millis(
                        (20 + jitter).min(stop.saturating_sub(now)),
                    ))
                    .await;
                }
            }
        }
    }

    async fn refresh_session_affinity(&self, scope: &SessionScope) -> Result<()> {
        let Some(session) = self.state.session(scope).await? else {
            return Ok(());
        };
        if session.phase != SessionPhase::Active {
            return Ok(());
        }
        let mapping = &session.mapping;
        let Some(member) = self
            .state
            .service_member_by_environment(&scope.tenant, &mapping.environment_id)
            .await?
        else {
            return Ok(());
        };
        if member.alias != scope.alias
            || member.binding.template != scope.template
            || member.generation != mapping.binding_generation
            || member.runtime_id.as_deref() != Some(&mapping.runtime_id)
        {
            return Ok(());
        }
        let observed = match self
            .environment
            .get(&scope.tenant, &member.environment_id)
            .await
        {
            Ok(observed) => observed,
            Err(error) => {
                tracing::debug!(%error, "Session runtime status could not be refreshed");
                return Ok(());
            }
        };
        if observed.as_ref().is_some_and(|environment| {
            !matches!(
                environment.phase,
                EnvironmentPhase::Failed | EnvironmentPhase::Deleted
            ) && environment
                .runtime_id
                .as_deref()
                .is_none_or(|id| id == mapping.runtime_id)
        }) {
            return Ok(());
        }
        let evidence = if observed.as_ref().is_some_and(|environment| {
            environment.phase == EnvironmentPhase::Deleted
                && environment.runtime_id.as_deref() == Some(&mapping.runtime_id)
        }) {
            RuntimeFailureEvidence::EnvironmentDeleted
        } else if self.confirm_member_deletion(&member).await? {
            RuntimeFailureEvidence::RuntimeStopped
        } else {
            RuntimeFailureEvidence::Unconfirmed
        };
        self.state
            .mark_service_runtime_failed(&member, evidence)
            .await?;
        Ok(())
    }

    pub async fn update_receipt(&self, update: &ReceiptUpdate, deadline: u64) -> Result<()> {
        match update.kind {
            ReceiptUpdateKind::Complete => {
                self.state
                    .complete_service_request(&update.request, &update.admission_id)
                    .await?
            }
            _ => self.state.transition_receipt(update, deadline).await?,
        }
        Ok(())
    }
    pub async fn is_service_environment(
        &self,
        request: &adx_agent_core::session::MemberLookup,
    ) -> Result<bool> {
        adx_agent_core::identifier(&request.tenant, "tenant").map_err(Error::Invalid)?;
        adx_agent_core::identifier(&request.environment, "Environment ID")
            .map_err(Error::Invalid)?;
        Ok(self
            .state
            .service_member_by_environment(&request.tenant, &request.environment)
            .await?
            .is_some())
    }

    pub(crate) async fn require_independent_binding(&self, scope: &Scope) -> Result<()> {
        if self.state.service_member_by_binding(scope).await?.is_some() {
            return Err(Error::NotFound);
        }
        Ok(())
    }
}

struct CancelWait {
    state: adx_agent_store::AgentState,
    request: Option<AdmissionRequest>,
}
impl Drop for CancelWait {
    fn drop(&mut self) {
        if let Some(request) = self.request.take() {
            let state = self.state.clone();
            tokio::spawn(async move {
                if let Err(e) = state.cancel_wait(&request).await {
                    tracing::warn!(%e,"wait cancellation not confirmed");
                }
            });
        }
    }
}
