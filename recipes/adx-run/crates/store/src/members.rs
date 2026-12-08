use super::*;
use crate::pools::pool_key;
use crate::state::{check, put};
use adx_agent_core::service_pool::{PoolMode, PoolScope, PoolView};
use adx_agent_core::{Scope, TemplateRef};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemberState {
    Starting,
    Ready,
    Draining,
    Deleting,
    Isolated,
    Failed,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PoolMember {
    pub scope: PoolScope,
    pub version: String,
    pub binding_id: String,
    pub state: MemberState,
    pub generation: Option<String>,
    pub environment_id: Option<String>,
    pub runtime_id: Option<String>,
    pub in_flight: u32,
    pub active_sessions: u32,
    pub create_operation_id: String,
    pub delete_operation_id: Option<String>,
    pub draining_since: Option<u64>,
    pub drain_alerted: bool,
}
impl PoolMember {
    pub fn binding_scope(&self) -> Scope {
        Scope {
            tenant: self.scope.tenant.clone(),
            template: self.scope.template.clone(),
            template_ref: TemplateRef::Version(self.version.clone()),
            binding_id: self.binding_id.clone(),
        }
    }
}
pub(crate) fn member_key(scope: &PoolScope, id: &str) -> Result<Key> {
    Key::new(
        "pool-member",
        &[&scope.tenant, &scope.template, &scope.alias, id],
    )
}
pub(crate) fn roster_key(scope: &PoolScope) -> Result<Key> {
    Key::new(
        "pool-roster",
        &[&scope.tenant, &scope.template, &scope.alias],
    )
}

impl AgentState {
    pub async fn pool_page(
        &self,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<(String, PoolView)>> {
        self.store
            .page(&Index("service-pools".into()), after, limit)
            .await?
            .into_iter()
            .map(|(key, r)| Ok((key, r.decode()?)))
            .collect()
    }
    pub async fn pool_members(&self, scope: &PoolScope) -> Result<Vec<PoolMember>> {
        let mut members = Vec::new();
        let ids = self
            .store
            .get(&roster_key(scope)?)
            .await?
            .map(|r| r.decode::<Vec<String>>())
            .transpose()?
            .unwrap_or_default();
        for id in ids {
            if let Some(r) = self.store.get(&member_key(scope, &id)?).await? {
                members.push(r.decode()?);
            }
        }
        Ok(members)
    }

    /// Persist one stable Binding identity before any Platform call. A roster
    /// revision serializes concurrent decisions about the pool-wide limit.
    pub async fn reserve_pool_member(
        &self,
        view: &PoolView,
        version: &str,
        desired: u32,
    ) -> Result<Option<PoolMember>> {
        self.reserve_member(view, version, desired, false).await
    }
    pub async fn reserve_cold_version(
        &self,
        view: &PoolView,
        version: &str,
    ) -> Result<Option<PoolMember>> {
        self.reserve_member(view, version, view.policy.max_replicas, true)
            .await
    }
    async fn reserve_member(
        &self,
        view: &PoolView,
        version: &str,
        desired: u32,
        cold: bool,
    ) -> Result<Option<PoolMember>> {
        if view.mode == PoolMode::Retiring {
            return Ok(None);
        }
        if !view.versions.contains(version) {
            return Err(Error::Invalid("unowned candidate version".into()));
        }
        let roster_key = roster_key(&view.scope)?;
        let record = self.store.get(&roster_key).await?;
        let mut ids = record
            .as_ref()
            .map(Record::decode::<Vec<String>>)
            .transpose()?
            .unwrap_or_default();
        let members = self.pool_members(&view.scope).await?;
        let serving = members
            .iter()
            .filter(|m| matches!(m.state, MemberState::Ready | MemberState::Starting))
            .count();
        if (!cold && serving >= desired as usize)
            || cold
                && members.iter().any(|m| {
                    m.version == version
                        && matches!(m.state, MemberState::Starting | MemberState::Ready)
                })
        {
            return Ok(None);
        }
        if let Some(draining) = members
            .iter()
            .find(|m| m.state == MemberState::Draining && m.version == version)
        {
            let member_key = member_key(&view.scope, &draining.binding_id)?;
            if let Some(saved) = self.store.get(&member_key).await? {
                let mut member: PoolMember = saved.decode()?;
                if member.state == MemberState::Draining {
                    member.state = MemberState::Ready;
                    member.draining_since = None;
                    member.drain_alerted = false;
                    let tx = Transaction::new(
                        vec![
                            Check {
                                key: pool_key(&view.scope)?,
                                expected: Some(Revision::parse(&view.revision)?),
                            },
                            check(&member_key, &saved),
                            Check {
                                key: roster_key.clone(),
                                expected: record.as_ref().map(|r| r.revision.clone()),
                            },
                        ],
                        vec![put(&member_key, &member)?, put(&roster_key, &ids)?],
                    )?;
                    self.store.commit(&tx).await?;
                    return Ok(None);
                }
            }
        }
        if ids.len() >= view.policy.max_replicas as usize {
            return Ok(None);
        }
        let id = format!("sp-{}", uuid::Uuid::new_v4());
        let member = PoolMember {
            scope: view.scope.clone(),
            version: version.into(),
            binding_id: id.clone(),
            state: MemberState::Starting,
            generation: None,
            environment_id: None,
            runtime_id: None,
            in_flight: 0,
            active_sessions: 0,
            create_operation_id: uuid::Uuid::new_v4().to_string(),
            delete_operation_id: None,
            draining_since: None,
            drain_alerted: false,
        };
        ids.push(id.clone());
        let key = member_key(&view.scope, &id)?;
        let protection = Key::new(
            "binding-pool",
            &[&view.scope.tenant, &view.scope.template, version, &id],
        )?;
        let mut writes = vec![
            put(&roster_key, &ids)?,
            put(&key, &member)?,
            put(&protection, &view.scope.alias)?,
        ];
        if cold && ids.len() > view.desired as usize {
            let mut next = view.clone();
            let rev = Revision::new();
            next.revision = rev.as_str().into();
            next.desired = u32::try_from(ids.len())
                .map_err(|_| Error::Corrupt("member capacity overflow".into()))?;
            let mut write = put(&pool_key(&view.scope)?, &next)?;
            write.record.revision = rev;
            writes.push(write);
        }
        let tx = Transaction::new(
            vec![
                Check {
                    key: pool_key(&view.scope)?,
                    expected: Some(Revision::parse(&view.revision)?),
                },
                Check {
                    key: roster_key.clone(),
                    expected: record.map(|r| r.revision),
                },
                Check {
                    key: key.clone(),
                    expected: None,
                },
                Check {
                    key: protection.clone(),
                    expected: None,
                },
            ],
            writes,
        )?;
        if self.store.commit(&tx).await? {
            Ok(Some(member))
        } else {
            Ok(None)
        }
    }
    pub async fn is_pool_binding(&self, scope: &Scope) -> Result<bool> {
        if !matches!(scope.template_ref, TemplateRef::Version(_)) {
            return Ok(false);
        }
        let key = Key::new(
            "binding-pool",
            &[
                &scope.tenant,
                &scope.template,
                scope.template_ref.name(),
                &scope.binding_id,
            ],
        )?;
        Ok(self.store.get(&key).await?.is_some())
    }
    pub async fn observe_member(
        &self,
        member: &PoolMember,
        generation: &str,
        environment: &str,
        runtime: &str,
    ) -> Result<()> {
        let key = member_key(&member.scope, &member.binding_id)?;
        let Some(record) = self.store.get(&key).await? else {
            return Ok(());
        };
        let mut saved: PoolMember = record.decode()?;
        if saved.state == MemberState::Starting {
            saved.state = MemberState::Ready;
            saved.generation = Some(generation.into());
            saved.environment_id = Some(environment.into());
            saved.runtime_id = Some(runtime.into());
        } else if saved.state == MemberState::Ready
            && (saved.runtime_id.as_deref() != Some(runtime)
                || saved.generation.as_deref() != Some(generation)
                || saved.environment_id.as_deref() != Some(environment))
        {
            saved.state = MemberState::Failed;
        } else {
            return Ok(());
        }
        let (capacity, change) = self.capacity_change(&member.scope).await?;
        self.store
            .commit(&Transaction::new(
                vec![check(&key, &record), capacity],
                vec![put(&key, &saved)?, change],
            )?)
            .await?;
        Ok(())
    }
}

impl AgentState {
    pub async fn advance_drain(
        &self,
        member: &PoolMember,
        from: MemberState,
        to: MemberState,
    ) -> Result<bool> {
        if !matches!(
            (&from, &to),
            (
                MemberState::Draining | MemberState::Failed,
                MemberState::Deleting
            ) | (MemberState::Deleting, MemberState::Isolated)
        ) {
            return Err(Error::Invalid("invalid drain transition".into()));
        }
        let key = member_key(&member.scope, &member.binding_id)?;
        let Some(record) = self.store.get(&key).await? else {
            return Ok(false);
        };
        let mut saved: PoolMember = record.decode()?;
        if saved.state != from
            || saved.generation != member.generation
            || saved.runtime_id != member.runtime_id
            || saved.active_sessions != 0
            || saved.in_flight != 0
        {
            return Ok(false);
        }
        if to == MemberState::Deleting {
            saved.delete_operation_id = Some(uuid::Uuid::new_v4().to_string());
        }
        saved.state = to;
        self.store
            .commit(&Transaction::new(
                vec![check(&key, &record)],
                vec![put(&key, &saved)?],
            )?)
            .await
    }
    pub async fn forget_isolated_member(&self, member: &PoolMember) -> Result<()> {
        let key = member_key(&member.scope, &member.binding_id)?;
        let Some(record) = self.store.get(&key).await? else {
            return Ok(());
        };
        let saved: PoolMember = record.decode()?;
        if saved.state != MemberState::Isolated
            || saved.in_flight != 0
            || saved.active_sessions != 0
        {
            return Err(Error::Conflict("member is still active".into()));
        }
        let roster_key = roster_key(&saved.scope)?;
        let Some(roster) = self.store.get(&roster_key).await? else {
            return Err(Error::Corrupt("member roster missing".into()));
        };
        let mut ids = roster.decode::<Vec<String>>()?;
        ids.retain(|id| id != &saved.binding_id);
        self.store
            .commit(&Transaction::with_deletes(
                vec![check(&key, &record), check(&roster_key, &roster)],
                vec![put(&roster_key, &ids)?],
                vec![key],
            )?)
            .await?;
        Ok(())
    }
}

impl AgentState {
    pub async fn flag_member_unavailable(&self, m: &PoolMember) -> Result<()> {
        let key = member_key(&m.scope, &m.binding_id)?;
        let Some(saved) = self.store.get(&key).await? else {
            return Ok(());
        };
        let mut member: PoolMember = saved.decode()?;
        if member.state != MemberState::Ready || member.runtime_id != m.runtime_id {
            return Ok(());
        }
        member.state = MemberState::Failed;
        self.store
            .commit(&Transaction::new(
                vec![check(&key, &saved)],
                vec![put(&key, &member)?],
            )?)
            .await?;
        Ok(())
    }
}

impl AgentState {
    pub async fn note_drain_alert(&self, m: &PoolMember) -> Result<bool> {
        let key = member_key(&m.scope, &m.binding_id)?;
        let Some(record) = self.store.get(&key).await? else {
            return Ok(false);
        };
        let mut member: PoolMember = record.decode()?;
        if member.state != MemberState::Draining
            || member.drain_alerted
            || member.draining_since != m.draining_since
        {
            return Ok(false);
        }
        member.drain_alerted = true;
        self.store
            .commit(&Transaction::new(
                vec![check(&key, &record)],
                vec![put(&key, &member)?],
            )?)
            .await
    }
}
