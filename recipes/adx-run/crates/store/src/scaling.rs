use crate::{
    members::member_key,
    pools::pool_key,
    state::{check, put},
    *,
};
use adx_agent_core::service_pool::{PoolMode, PoolView};
use std::collections::BTreeMap;

#[derive(Serialize, Deserialize, Default)]
struct Window {
    last_sample: u64,
    last_recommendation: u32,
    #[serde(default)]
    versions: BTreeMap<String, Value>,
    complete: bool,
    last_change: u64,
    since: u64,
    direction: i8,
    candidate: u32,
}
fn key(pool: &PoolView) -> Result<Key> {
    Key::new(
        "scale-window",
        &[&pool.scope.tenant, &pool.scope.template, &pool.scope.alias],
    )
}
impl AgentState {
    pub async fn sample_due(&self, pool: &PoolView, now: u64) -> Result<bool> {
        let previous = self
            .store
            .get(&key(pool)?)
            .await?
            .map(|r| r.decode::<Window>())
            .transpose()?;
        Ok(previous.is_none_or(|w| {
            now.saturating_sub(w.last_sample) >= u64::from(pool.policy.sample_period_seconds) * 1000
        }))
    }
    pub async fn record_load(
        &self,
        pool: &PoolView,
        recommended: u32,
        complete: bool,
        version: &str,
        now: u64,
    ) -> Result<()> {
        self.record_load_with_versions(pool, recommended, complete, version, now, BTreeMap::new())
            .await
    }

    /// Commit the observations, scaling window and any desired-size change under the same revisions.
    pub async fn record_load_with_versions(
        &self,
        pool: &PoolView,
        recommended: u32,
        complete: bool,
        version: &str,
        now: u64,
        versions: BTreeMap<String, Value>,
    ) -> Result<()> {
        let key = key(pool)?;
        let record = self.store.get(&key).await?;
        let mut window = record
            .as_ref()
            .map(Record::decode::<Window>)
            .transpose()?
            .unwrap_or_default();
        let sample = u64::from(pool.policy.sample_period_seconds) * 1000;
        let elapsed = now.saturating_sub(window.last_sample);
        if elapsed < sample {
            return Ok(());
        }
        let direction = match recommended.cmp(&pool.desired) {
            std::cmp::Ordering::Greater => 1,
            std::cmp::Ordering::Less if complete => -1,
            _ => 0,
        };
        if window.direction != direction || elapsed >= sample * 2 {
            window.since = now;
            window.candidate = recommended;
        } else if direction > 0 {
            window.candidate = window.candidate.min(recommended);
        } else {
            window.candidate = window.candidate.max(recommended);
        }
        window.versions = versions;
        window.last_sample = now;
        window.last_recommendation = recommended;
        window.complete = complete;
        window.direction = direction;
        let (period, cooldown) = if direction > 0 {
            (
                pool.policy.scale_out_window_seconds,
                pool.policy.scale_out_cooldown_seconds,
            )
        } else {
            (
                pool.policy.scale_in_window_seconds,
                pool.policy.scale_in_cooldown_seconds,
            )
        };
        let pool_key = pool_key(&pool.scope)?;
        let mut writes = Vec::new();
        if direction != 0
            && now.saturating_sub(window.since) >= u64::from(period) * 1000
            && now.saturating_sub(window.last_change) >= u64::from(cooldown) * 1000
        {
            let mut next = pool.clone();
            next.growth_version = version.into();
            next.desired = window
                .candidate
                .clamp(pool.policy.floor(), pool.policy.max_replicas);
            let revision = Revision::new();
            next.revision = revision.as_str().into();
            let mut write = put(&pool_key, &next)?;
            write.record.revision = revision;
            writes.push(write);
            window.last_change = now;
            window.direction = 0;
        }
        writes.push(put(&key, &window)?);
        let tx = Transaction::new(
            vec![
                Check {
                    key,
                    expected: record.map(|r| r.revision),
                },
                Check {
                    key: pool_key,
                    expected: Some(Revision::parse(&pool.revision)?),
                },
            ],
            writes,
        )?;
        self.store.commit(&tx).await?;
        Ok(())
    }

    /// Serialize the drain choice against all controllers using the roster revision.
    pub async fn mark_surplus(&self, pool: &PoolView) -> Result<()> {
        let roster_key = Key::new(
            "pool-roster",
            &[&pool.scope.tenant, &pool.scope.template, &pool.scope.alias],
        )?;
        let Some(roster) = self.store.get(&roster_key).await? else {
            return Ok(());
        };
        let members = self.pool_members(&pool.scope).await?;
        let active = members
            .iter()
            .filter(|m| matches!(m.state, MemberState::Ready | MemberState::Starting))
            .count();
        if active <= pool.desired as usize {
            return Ok(());
        }
        let Some(candidate) = members
            .iter()
            .filter(|m| m.state == MemberState::Ready)
            .min_by_key(|m| (m.active_sessions, m.in_flight))
        else {
            return Ok(());
        };
        let key = member_key(&pool.scope, &candidate.binding_id)?;
        let Some(record) = self.store.get(&key).await? else {
            return Ok(());
        };
        let mut member: PoolMember = record.decode()?;
        if member.state != MemberState::Ready {
            return Ok(());
        }
        member.state = MemberState::Draining;
        member.draining_since = Some(adx_agent_core::unix_time_millis());
        member.drain_alerted = false;
        let tx = Transaction::new(
            vec![
                check(&key, &record),
                check(&roster_key, &roster),
                Check {
                    key: pool_key(&pool.scope)?,
                    expected: Some(Revision::parse(&pool.revision)?),
                },
            ],
            vec![put(&key, &member)?, put(&roster_key, &roster.value)?],
        )?;
        self.store.commit(&tx).await?;
        Ok(())
    }
}

impl AgentState {
    pub async fn pool_summary(&self, pool: &PoolView) -> Result<Value> {
        let mut result = serde_json::json!(pool);
        let mut counts = std::collections::BTreeMap::<String, u64>::new();
        for m in self.pool_members(&pool.scope).await? {
            let kind = serde_json::to_value(m.state).map_err(|e| Error::Corrupt(e.to_string()))?;
            *counts
                .entry(
                    kind.as_str()
                        .ok_or_else(|| Error::Corrupt("invalid member state".into()))?
                        .into(),
                )
                .or_default() += 1;
        }
        let ready = counts.get("ready").copied().unwrap_or_default();
        let reserve_gap = if pool.mode == PoolMode::Retiring {
            0
        } else {
            u64::from(pool.policy.floor()).saturating_sub(ready)
        };
        result["reserve_gap"] = reserve_gap.into();
        result["members"] = serde_json::json!(counts);
        result["last_sample"] = self
            .store
            .get(&key(pool)?)
            .await?
            .map_or(Value::Null, |r| r.value);
        Ok(result)
    }
}

#[cfg(all(test, feature = "test-memory"))]
mod tests;
