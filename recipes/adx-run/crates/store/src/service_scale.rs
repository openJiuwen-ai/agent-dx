//! Alias-local sampling and capacity decisions.
use crate::{
    state::{check, put},
    AgentState, Check, Error, Index, Key, PoolIntent, Result, Transaction,
};
use adx_agent_core::{
    service_pool::{allocate_service_demands, LoadObservation, ScaleDirection},
    session::AdmissionRequest,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Serialize, Deserialize)]
struct RejectedSession {
    version: String,
    session_key: String,
    bucket: String,
    rejected_at_ms: u64,
}

impl AgentState {
    /// Record only final backpressure for an unbound Session, once per sample period and version.
    pub async fn record_new_session_rejection(
        &self,
        request: &AdmissionRequest,
        version: &str,
    ) -> Result<()> {
        let scope = &request.scope;
        let pool_key = Key::new(
            "service-pool",
            &[&scope.tenant, &scope.template, &scope.alias],
        )?;
        let Some(pool_record) = self.store.get(&pool_key).await? else {
            return Ok(());
        };
        let pool: PoolIntent = pool_record.decode()?;
        let observed_at = self.store.time_ms().await?;
        let period = u64::from(pool.policy.sample_period_seconds) * 1000;
        let bucket = (observed_at / period).to_string();
        let key = Key::new(
            "service-pressure",
            &[
                &scope.tenant,
                &scope.template,
                &scope.alias,
                version,
                &bucket,
                &scope.session,
            ],
        )?;
        let receipt = Key::new(
            "service-receipt",
            &[
                &scope.tenant,
                &scope.template,
                &scope.alias,
                &scope.session,
                &request.request_id,
            ],
        )?;
        let session = Key::new(
            "service-session",
            &[&scope.tenant, &scope.template, &scope.alias, &scope.session],
        )?;
        let tx = Transaction::new(
            vec![
                check(&pool_key, &pool_record),
                Check {
                    key: key.clone(),
                    expected: None,
                },
                Check {
                    key: session,
                    expected: None,
                },
                Check {
                    key: receipt,
                    expected: None,
                },
            ],
            vec![put(
                &key,
                &RejectedSession {
                    version: version.into(),
                    session_key: scope.session.clone(),
                    bucket,
                    rejected_at_ms: observed_at,
                },
            )?],
        )?;
        self.store.commit(&tx).await?;
        Ok(())
    }

    pub async fn service_pressure(
        &self,
        pool: &PoolIntent,
        now: u64,
    ) -> Result<BTreeMap<String, u32>> {
        let scope = &pool.config;
        let index = Index::service_pressure(&scope.tenant, &scope.template, &scope.alias);
        let start = now.saturating_sub(u64::from(pool.policy.sample_period_seconds) * 1000);
        let mut cursor = None;
        let mut rejected: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        const PAGE: usize = 32;
        loop {
            let page = self.store.page(&index, cursor.as_deref(), PAGE).await?;
            let more = page.len() == PAGE;
            for (position, record) in page {
                let marker: RejectedSession = record.decode()?;
                if marker.rejected_at_ms > start && marker.rejected_at_ms <= now {
                    rejected
                        .entry(marker.version.clone())
                        .or_default()
                        .insert(marker.session_key.clone());
                }
                if marker.rejected_at_ms <= start {
                    let key = Key::new(
                        "service-pressure",
                        &[
                            &scope.tenant,
                            &scope.template,
                            &scope.alias,
                            &marker.version,
                            &marker.bucket,
                            &marker.session_key,
                        ],
                    )?;
                    let removal = Transaction::with_deletes(
                        vec![check(&key, &record)],
                        Vec::new(),
                        vec![key],
                    )?;
                    self.store.commit(&removal).await?;
                }
                cursor = Some(position);
            }
            if !more {
                return rejected
                    .into_iter()
                    .map(|(version, sessions)| {
                        Ok((
                            version,
                            u32::try_from(sessions.len())
                                .map_err(|_| Error::Corrupt("pressure count overflow".into()))?,
                        ))
                    })
                    .collect();
            }
        }
    }

    /// Apply one CAS-fenced observation against the alias and scale revision from which it was gathered.
    pub async fn observe_service_load(
        &self,
        intent: &PoolIntent,
        load: LoadObservation,
    ) -> Result<()> {
        let key = Key::new(
            "service-pool",
            &[
                &intent.config.tenant,
                &intent.config.template,
                &intent.config.alias,
            ],
        )?;
        for _ in 0..adx_agent_core::limits::CAS_ATTEMPTS {
            let Some(record) = self.store.get(&key).await? else {
                return Ok(());
            };
            let mut pool: PoolIntent = record.decode()?;
            let period = u64::from(pool.policy.sample_period_seconds) * 1000;
            if pool.alias_revision != intent.alias_revision
                || pool.scale_revision != intent.scale_revision
                || pool.control.last_observed.as_ref().is_some_and(|previous| {
                    load.observed_at_ms < previous.observed_at_ms.saturating_add(period)
                })
            {
                return Ok(());
            }
            if pool.control.manual_target.is_none() && !pool.control.retiring {
                let scale_out = pool.control.out.include(
                    &load,
                    &pool.target_by_version,
                    ScaleDirection::Out,
                    period,
                    u64::from(pool.policy.scale_out_window_seconds) * 1000,
                );
                let scale_in = pool.control.inward.include(
                    &load,
                    &pool.target_by_version,
                    ScaleDirection::In,
                    period,
                    u64::from(pool.policy.scale_in_window_seconds) * 1000,
                );
                let cooled = |last: Option<u64>, seconds: u32| {
                    last.is_none_or(|last| {
                        load.observed_at_ms.saturating_sub(last) >= u64::from(seconds) * 1000
                    })
                };
                let decision = scale_out
                    .filter(|_| {
                        cooled(
                            pool.control.last_scale_out_ms,
                            pool.policy.scale_out_cooldown_seconds,
                        )
                    })
                    .map(|target| (ScaleDirection::Out, target))
                    .or_else(|| {
                        scale_in
                            .filter(|_| {
                                cooled(
                                    pool.control.last_scale_in_ms,
                                    pool.policy.scale_in_cooldown_seconds,
                                )
                            })
                            .map(|target| (ScaleDirection::In, target))
                    });
                if let Some((direction, demand)) = decision {
                    let base = pool
                        .policy
                        .floor(&pool.config.versions)
                        .map_err(Error::Corrupt)?;
                    let floor = pool
                        .policy
                        .weighted_targets(&pool.config.versions, base)
                        .map_err(Error::Corrupt)?;
                    let targets =
                        allocate_service_demands(&floor, &demand, pool.policy.max_replicas);
                    if targets != pool.target_by_version {
                        pool.target_by_version = targets;
                        pool.scale_revision = crate::Revision::new().as_str().into();
                        pool.control.reset_windows();
                        match direction {
                            ScaleDirection::Out => {
                                pool.control.last_scale_out_ms = Some(load.observed_at_ms)
                            }
                            ScaleDirection::In => {
                                pool.control.last_scale_in_ms = Some(load.observed_at_ms)
                            }
                        }
                    }
                }
            }
            pool.control.last_observed = Some(load.clone());
            if self
                .store
                .commit(&Transaction::new(
                    vec![check(&key, &record)],
                    vec![put(&key, &pool)?],
                )?)
                .await?
            {
                return Ok(());
            }
        }
        Err(Error::Conflict("service scale sample contention".into()))
    }

    pub(crate) fn reuse_scale_state(
        saved: Option<&PoolIntent>,
    ) -> adx_agent_core::service_pool::ScaleControl {
        let mut control = saved.map(|pool| pool.control.clone()).unwrap_or_default();
        control.reset_windows();
        control
    }
}
