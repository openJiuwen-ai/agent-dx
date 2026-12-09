use crate::{Activator, Result};
use adx_agent_core::environment::EnvironmentPhase;
use adx_agent_core::service_pool::PoolView;
use adx_agent_store::{MemberState, PoolMember};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::time::Duration;

impl Activator {
    pub fn start_pool_reconciliation(self: &Arc<Self>, draining: Arc<AtomicBool>) {
        let watch_draining = draining.clone();
        let watch = Arc::downgrade(self);
        tokio::spawn(async move {
            let mut queue_cursor = None;
            let mut receipt_cursor = None;
            let mut session_cursor = None;
            let mut request_cursor = None;
            while !watch_draining.load(Ordering::Acquire) {
                let Some(activator) = watch.upgrade() else {
                    return;
                };
                match activator
                    .state
                    .expire_unassigned(
                        request_cursor.as_deref(),
                        adx_agent_core::unix_time_millis(),
                    )
                    .await
                {
                    Ok(next) => request_cursor = next,
                    Err(error) => tracing::warn!(%error,"request retention scan deferred"),
                }
                match activator
                    .state
                    .expire_sessions(
                        session_cursor.as_deref(),
                        adx_agent_core::unix_time_millis(),
                    )
                    .await
                {
                    Ok(next) => session_cursor = next,
                    Err(error) => tracing::warn!(%error,"idle session scan deferred"),
                }
                match activator
                    .state
                    .reconcile_receipts(
                        receipt_cursor.as_deref(),
                        adx_agent_core::unix_time_millis(),
                    )
                    .await
                {
                    Ok(next) => receipt_cursor = next,
                    Err(error) => tracing::warn!(%error,"admission reconciliation deferred"),
                }
                if let Ok(page) = activator.state.pool_page(queue_cursor.as_deref(), 32).await {
                    queue_cursor = page.last().map(|(key, _)| key.clone());
                    for (_, pool) in page {
                        // Send each notification as soon as its grant commits. Limit one
                        // pool's turn so another pool can also consume its free slots.
                        for _ in 0..32 {
                            match activator.dispatch(&pool).await {
                                Ok(true) => continue,
                                Ok(false) => break,
                                Err(error) => {
                                    tracing::warn!(%error, "queue dispatch deferred");
                                    break;
                                }
                            }
                        }
                    }
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        });
        let weak = Arc::downgrade(self);
        tokio::spawn(async move {
            let mut cursor = None;
            while !draining.load(Ordering::Acquire) {
                let Some(activator) = weak.upgrade() else {
                    return;
                };
                match activator.state.pool_page(cursor.as_deref(), 16).await {
                    Ok(page) => {
                        let next = page.last().map(|(key, _)| key.clone());
                        for (_, pool) in page {
                            if draining.load(Ordering::Acquire) {
                                return;
                            }
                            if let Err(error) = activator.reconcile_pool(&pool).await {
                                tracing::warn!(%error,"pool reconciliation deferred");
                            }
                        }
                        cursor = next;
                    }
                    Err(error) => tracing::warn!(%error,"pool scan unavailable"),
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        });
    }
    async fn reconcile_pool(&self, pool: &PoolView) -> Result<()> {
        let mut members = self.state.pool_members(&pool.scope).await?;
        let now = adx_agent_core::unix_time_millis();
        let demand = self.state.waiting_demand(&pool.scope, now).await?;
        let mut growth = pool.growth_version.clone();
        for version in demand
            .keys()
            .filter(|_| pool.mode == adx_agent_core::service_pool::PoolMode::Auto)
        {
            if !members.iter().any(|m| {
                m.version == *version
                    && matches!(m.state, MemberState::Starting | MemberState::Ready)
            }) {
                if let Some(member) = self.state.reserve_cold_version(pool, version).await? {
                    members.push(member);
                }
                break;
            }
        }
        if pool.mode == adx_agent_core::service_pool::PoolMode::Auto
            && self.state.sample_due(pool, now).await?
        {
            let sample = self.recommended_size(pool, &members, &demand, now).await?;
            growth = sample.growth_version;
            self.state
                .record_load_with_versions(
                    pool,
                    sample.replicas,
                    sample.complete,
                    &growth,
                    now,
                    sample.versions,
                )
                .await?;
        }
        if let Some(member) = self
            .state
            .reserve_pool_member(pool, &growth, pool.desired)
            .await?
        {
            members.push(member);
        }
        self.state.mark_surplus(pool).await?;
        for member in members {
            if member.state == MemberState::Draining
                && !member.drain_alerted
                && member.draining_since.is_some_and(|t| {
                    now.saturating_sub(t) >= u64::from(pool.policy.drain_alert_seconds) * 1000
                })
                && self.state.note_drain_alert(&member).await?
            {
                tracing::warn!(
                    active_sessions = member.active_sessions,
                    in_flight = member.in_flight,
                    "pool member drain alert"
                );
            }
            let result = match member.state {
                MemberState::Starting => self.start_pool_member(&member).await,
                MemberState::Failed if member.active_sessions == 0 && member.in_flight == 0 => self
                    .state
                    .advance_drain(&member, MemberState::Failed, MemberState::Deleting)
                    .await
                    .map(|_| ())
                    .map_err(Into::into),
                MemberState::Ready | MemberState::Failed => self.check_pool_member(&member).await,
                MemberState::Draining | MemberState::Deleting | MemberState::Isolated => {
                    self.drain_pool_member(&member).await
                }
            };
            if let Err(error) = result {
                tracing::warn!(%error,"pool member reconciliation deferred");
            }
        }
        self.dispatch(pool).await?;
        Ok(())
    }
    async fn check_pool_member(&self, member: &PoolMember) -> Result<()> {
        let Some(env) = &member.environment_id else {
            return Ok(());
        };
        let current = self.environment.get(&member.scope.tenant, env).await?;
        let ready = current.as_ref().is_some_and(|obs| {
            &obs.id == env
                && obs.tenant == member.scope.tenant
                && obs.phase == EnvironmentPhase::Running
                && obs.ready
                && obs.runtime_id == member.runtime_id
        });
        if !ready {
            self.state.flag_member_unavailable(member).await?;
            if current.as_ref().is_some_and(|obs| {
                &obs.id == env
                    && obs.tenant == member.scope.tenant
                    && obs.phase == EnvironmentPhase::Deleted
            }) {
                if let Some(runtime) = &member.runtime_id {
                    self.state
                        .clean_isolated_runtime(&member.scope.tenant, runtime)
                        .await?;
                }
            }
        }
        Ok(())
    }
    async fn drain_pool_member(&self, member: &PoolMember) -> Result<()> {
        match member.state {
            MemberState::Draining => {
                self.state
                    .advance_drain(member, MemberState::Draining, MemberState::Deleting)
                    .await?;
            }
            MemberState::Deleting => {
                let (Some(id), Some(generation)) = (&member.environment_id, &member.generation)
                else {
                    return Ok(());
                };
                let binding = self.binding(&member.binding_scope()).await?;
                if &binding.generation != generation || &binding.current.environment_id != id {
                    return Err(crate::Error::Conflict("draining Binding changed".into()));
                }
                let obs = self.environment.delete(&member.scope.tenant, id).await?;
                if obs.id == *id
                    && obs.tenant == member.scope.tenant
                    && obs.phase == EnvironmentPhase::Deleted
                {
                    self.state
                        .advance_drain(member, MemberState::Deleting, MemberState::Isolated)
                        .await?;
                }
            }
            MemberState::Isolated => {
                if let Some(runtime) = &member.runtime_id {
                    if !self
                        .state
                        .clean_isolated_runtime(&member.scope.tenant, runtime)
                        .await?
                    {
                        return Ok(());
                    }
                }
                match self.delete_binding(&member.binding_scope()).await {
                    Ok(()) | Err(crate::Error::NotFound) => {
                        self.state.forget_isolated_member(member).await?
                    }
                    Err(e) => return Err(e),
                }
            }
            _ => {}
        }
        Ok(())
    }
    async fn start_pool_member(&self, member: &PoolMember) -> Result<()> {
        let budget = Duration::from_secs(60);
        let deadline = adx_agent_core::transport::capped_deadline(None, budget);
        let target = self
            .activate_with_cache(&member.binding_scope(), None, deadline, true)
            .await?;
        let binding = &target.binding;
        let id = &binding.current.environment_id;
        if let Some(obs) = self.environment.get(&member.scope.tenant, id).await? {
            if obs.id == *id
                && obs.tenant == member.scope.tenant
                && obs.phase == EnvironmentPhase::Running
                && obs.ready
            {
                if let Some(runtime) = obs.runtime_id.as_deref() {
                    self.state
                        .observe_member(member, &binding.generation, id, runtime)
                        .await?;
                }
            }
        }
        Ok(())
    }
}

impl Activator {
    pub(crate) async fn manage_pool(
        &self,
        r: adx_agent_core::service_pool::PoolManagement,
        progress: &adx_agent_core::transport::RequestProgress,
    ) -> Result<serde_json::Value> {
        use adx_agent_core::service_pool::{PoolAction, SessionChange};
        let alias = match (&r.target, &r.action) {
            (adx_agent_core::TemplateRef::Alias(a), _) => a.clone(),
            (
                adx_agent_core::TemplateRef::Version(v),
                PoolAction::Request {
                    template_ref,
                    session_id,
                    request_id,
                },
            ) if template_ref == &r.target => self
                .state
                .pool_for_version_request(&r.tenant, &r.template, v, session_id, request_id)
                .await?
                .ok_or(crate::Error::NotFound)?,
            (adx_agent_core::TemplateRef::Version(v), _) => self
                .state
                .pool_for_version(&r.tenant, &r.template, v)
                .await?
                .ok_or(crate::Error::NotFound)?,
        };
        let scope = &adx_agent_core::service_pool::PoolScope {
            tenant: r.tenant,
            template: r.template,
            alias,
        };
        if let adx_agent_core::TemplateRef::Version(v) = &r.target {
            match &r.action {
                PoolAction::Session { session_id }
                | PoolAction::SessionChange { session_id, .. } => {
                    let m = self
                        .state
                        .pool_session(scope, session_id)
                        .await?
                        .ok_or(crate::Error::NotFound)?;
                    if &m.version != v {
                        return Err(crate::Error::Conflict(
                            "session is pinned to another version".into(),
                        ));
                    }
                }
                PoolAction::Request { template_ref, .. } if template_ref == &r.target => {}
                _ => return Err(crate::Error::NotFound),
            }
        }
        scope.validate().map_err(crate::Error::Invalid)?;
        let pool = self
            .state
            .service_pool(scope)
            .await?
            .ok_or(crate::Error::NotFound)?;
        Ok(match r.action {
            PoolAction::Summary => self.state.pool_summary(&pool).await?,
            PoolAction::Members { after, limit } => {
                if !(1..=100).contains(&limit) {
                    return Err(crate::Error::Invalid("invalid member page size".into()));
                }
                let mut members = self.state.pool_members(scope).await?;
                members.sort_by(|a, b| a.binding_id.cmp(&b.binding_id));
                members.retain(|m| after.as_ref().is_none_or(|id| &m.binding_id > id));
                let more = members.len() > limit;
                members.truncate(limit);
                let next = more
                    .then(|| members.last().map(|m| m.binding_id.clone()))
                    .flatten();
                serde_json::json!({"members":members,"next_page_token":next})
            }
            PoolAction::Session { session_id } => serde_json::json!(self
                .state
                .pool_session(scope, &session_id)
                .await?
                .ok_or(crate::Error::NotFound)?),
            PoolAction::Request {
                template_ref,
                session_id,
                request_id,
            } => self
                .state
                .request_status(scope, &template_ref, &session_id, &request_id)
                .await?
                .ok_or(crate::Error::NotFound)?,
            PoolAction::Scale { command } => {
                progress.start_write();
                self.state.scale_pool(scope, &command).await?
            }
            PoolAction::Operation { operation_id } => self
                .state
                .pool_operation(scope, &operation_id)
                .await?
                .ok_or(crate::Error::NotFound)?,
            PoolAction::SessionChange {
                session_id,
                kind,
                command,
            } => {
                if kind == SessionChange::Recover {
                    let m = self
                        .state
                        .pool_session(scope, &session_id)
                        .await?
                        .ok_or(crate::Error::NotFound)?;
                    let member = self
                        .state
                        .pool_members(scope)
                        .await?
                        .into_iter()
                        .find(|v| v.binding_id == m.binding_id)
                        .ok_or(crate::Error::NotFound)?;
                    let env = member
                        .environment_id
                        .as_deref()
                        .ok_or(crate::Error::NotFound)?;
                    let obs = self
                        .environment
                        .get(&scope.tenant, env)
                        .await?
                        .ok_or(crate::Error::NotFound)?;
                    if obs.id != env
                        || obs.tenant != scope.tenant
                        || obs.phase != EnvironmentPhase::Running
                        || !obs.ready
                        || obs.runtime_id.as_ref() != Some(&m.runtime_id)
                    {
                        return Err(crate::Error::Conflict(
                            "original runtime is not ready".into(),
                        ));
                    }
                }
                progress.start_write();
                self.state
                    .change_session(
                        scope,
                        &session_id,
                        kind,
                        &command,
                        adx_agent_core::unix_time_millis(),
                    )
                    .await?
            }
        })
    }
}
