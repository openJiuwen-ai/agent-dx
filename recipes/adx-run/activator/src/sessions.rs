//! Bounded wait around the shared Store admission transaction.
use crate::{Activator, Error, Result};
use adx_agent_core::{
    session::{Admission, AdmissionRequest, Receipt, ReceiptUpdate, ReceiptUpdateKind},
    transport::RequestProgress,
    Scope,
};
use std::time::Duration;

impl Activator {
    pub async fn admit_service(
        &self,
        request: &AdmissionRequest,
        request_deadline: u64,
        progress: &RequestProgress,
    ) -> Result<Receipt> {
        let mut wait_deadline = None;
        let jitter = u64::from(uuid::Uuid::new_v4().as_bytes()[0] % 20);
        loop {
            let now = self.state.service_time_ms().await?;
            if now >= request_deadline {
                return Err(Error::Unavailable(
                    "request deadline expired before admission".into(),
                ));
            }
            let deadline = wait_deadline.unwrap_or(request_deadline);
            match self
                .state
                .try_admit_service_with_progress(request, deadline, Some(progress))
                .await?
            {
                Admission::Reserved(receipt) => return Ok(receipt),
                Admission::Duplicate(receipt) => {
                    return Err(Error::Conflict(format!(
                        "request already has an admission receipt in phase {:?}",
                        receipt.phase
                    )));
                }
                Admission::DeadlineElapsed => {
                    return Err(Error::Unavailable("admission deadline elapsed".into()))
                }
                Admission::Full {
                    wait_ms,
                    version,
                    new_session,
                } => {
                    let now = self.state.service_time_ms().await?;
                    if now >= request_deadline {
                        return Err(Error::Unavailable(
                            "request deadline expired before admission".into(),
                        ));
                    }
                    let stop = *wait_deadline.get_or_insert_with(|| {
                        now.saturating_add(u64::from(wait_ms)).min(request_deadline)
                    });
                    if now >= stop {
                        if new_session {
                            let state = self.state.clone();
                            let request = request.clone();
                            tokio::spawn(async move {
                                if let Err(error) =
                                    state.record_new_session_rejection(&request, &version).await
                                {
                                    tracing::warn!(%error, "Service backpressure sample not confirmed");
                                }
                            });
                        }
                        return Err(Error::AdmissionWaitTimeout);
                    }
                    tokio::time::sleep(Duration::from_millis((20 + jitter).min(stop - now))).await;
                }
            }
        }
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
