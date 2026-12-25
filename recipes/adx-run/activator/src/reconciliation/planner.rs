//! Ephemeral work only. Losing the process or its subscription forces a fresh owned-shard scan.
use super::*;
use adx_agent_core::{
    alias::{binding_range, version_shard, AliasConfig, CompiledAlias, RuleChange, SHARDS},
    discovery::shard_owner,
};
use adx_agent_store::{AgentState, Error as StoreError, Revision};
use hashlink::LinkedHashMap;

type Alias = (String, String, String);

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub(super) enum Scan {
    Bucket(Alias, usize),
    Range(usize, Option<Arc<(String, String)>>),
}
impl Scan {
    fn shard(&self) -> usize {
        match self {
            Self::Bucket(_, n) => n % SHARDS,
            Self::Range(s, _) => *s,
        }
    }
}

#[derive(Default)]
pub(super) struct Cursor {
    key: Option<Vec<u8>>,
    offset: u64,
}

#[derive(Default)]
pub(super) struct Planner {
    pub owned: BTreeSet<usize>,
    pub scans: LinkedHashMap<Scan, Cursor>,
    // None quarantines one bad Alias until its next notification or a fresh subscription.
    // A recovery scan may encounter millions of bindings for the same missing record.
    policies: BTreeMap<Alias, Option<(Revision, CompiledAlias)>>,
}

fn alias_of(scope: &Scope) -> Option<Alias> {
    match &scope.template_ref {
        TemplateRef::Alias(a) => Some((scope.tenant.clone(), scope.template.clone(), a.clone())),
        TemplateRef::Version(_) => None,
    }
}

impl Planner {
    fn policy(&self, key: &Alias) -> Option<&(Revision, CompiledAlias)> {
        self.policies.get(key).and_then(Option::as_ref)
    }

    pub fn assign(&mut self, id: &str, members: &[ActivatorEndpoint]) {
        let owned: BTreeSet<_> = (0..SHARDS)
            .filter(|s| shard_owner(*s, members).is_some_and(|m| m.id == id))
            .collect();
        self.scans.retain(|work, _| owned.contains(&work.shard()));
        for shard in owned.difference(&self.owned) {
            self.scans
                .insert(Scan::Range(*shard, None), Cursor::default());
        }
        self.owned = owned;
    }
    pub fn target<'a>(&'a self, scope: &'a Scope) -> Option<&'a str> {
        if let TemplateRef::Version(version) = &scope.template_ref {
            return Some(version);
        }
        let (_, policy) = self.policy(&alias_of(scope)?)?;
        Some(policy.selection(&scope.binding_id).0)
    }

    pub fn owns(&self, scope: &Scope) -> bool {
        let shard = match alias_of(scope) {
            Some(key) => {
                let Some((_, policy)) = self.policy(&key) else {
                    return false;
                };
                policy.config().bucket(&scope.binding_id) % SHARDS
            }
            None => version_shard(
                &scope.tenant,
                &scope.template,
                scope.template_ref.name(),
                &scope.binding_id,
            ),
        };
        self.owned.contains(&shard)
    }

    fn range(&mut self, start: String, end: String) {
        let bounds = Arc::new((start, end));
        for shard in &self.owned {
            self.scans
                .replace(Scan::Range(*shard, Some(bounds.clone())), Cursor::default());
        }
    }

    pub fn observe(
        &mut self,
        config: AliasConfig,
        revision: Revision,
        previous: Option<Revision>,
        changed: bool,
        pending: &mut Pending,
    ) -> Result<()> {
        let key = (
            config.tenant.clone(),
            config.template.clone(),
            config.alias.clone(),
        );
        if self.policy(&key).is_some_and(|(rev, _)| rev == &revision) {
            return Ok(());
        }
        let next = config.compile().map_err(Error::Invalid)?;
        if changed {
            self.plan_changes(&key, previous.as_ref(), &next, pending);
        }
        self.policies.insert(key, Some((revision, next)));
        Ok(())
    }

    fn plan_changes(
        &mut self,
        key: &Alias,
        previous: Option<&Revision>,
        next: &CompiledAlias,
        pending: &mut Pending,
    ) {
        let config = next.config();
        let reference = TemplateRef::Alias(config.alias.clone());
        let Some((_, old)) = self
            .policies
            .get(key)
            .and_then(Option::as_ref)
            .filter(|(rev, _)| Some(rev) == previous)
        else {
            // A skipped policy may already have moved some bindings, even on A -> B -> A.
            let (a, b) = binding_range(&config.tenant, &config.template, &reference, "");
            self.range(a, b);
            return;
        };
        for bucket in old.changed_buckets(next) {
            if self.owned.contains(&(bucket % SHARDS)) {
                self.scans
                    .replace(Scan::Bucket(key.clone(), bucket), Cursor::default());
            }
        }
        let mut range: Option<(String, String)> = None;
        for change in old.rule_changes(next) {
            match change {
                RuleChange::Id(binding_id) => {
                    if self.owned.contains(&(config.bucket(&binding_id) % SHARDS)) {
                        let target = Some(next.selection(&binding_id).0.to_owned());
                        pending.reschedule(
                            Scope {
                                tenant: config.tenant.clone(),
                                template: config.template.clone(),
                                template_ref: reference.clone(),
                                binding_id,
                            },
                            target,
                        );
                    }
                }
                RuleChange::Range(a, b) => {
                    // A single exact key K occupies [K, K + NUL). Bridge only that gap.
                    // Page filtering skips converged exceptions without splitting every shard.
                    if let Some((_, end)) = &mut range {
                        if a.strip_suffix('\0') == Some(end.as_str()) {
                            *end = b;
                            continue;
                        }
                    }
                    if let Some((start, end)) = range.replace((a, b)) {
                        self.range(start, end);
                    }
                }
            }
        }
        if let Some((start, end)) = range {
            self.range(start, end);
        }
    }

    async fn load(
        &mut self,
        state: &AgentState,
        key: &Alias,
        changed: bool,
        pending: &mut Pending,
    ) -> Result<()> {
        if !changed && self.policies.contains_key(key) {
            return Ok(());
        }
        let reason = match state.alias_history(&key.0, &key.1, &key.2).await {
            Ok(Some((rev, prev, config))) => {
                match self.observe(config, rev, prev, changed, pending) {
                    Ok(()) => return Ok(()),
                    Err(Error::Invalid(_)) => "invalid policy",
                    Err(error) => return Err(error),
                }
            }
            Ok(None) => "missing record",
            Err(StoreError::Corrupt(_) | StoreError::Invalid(_)) => "invalid record",
            Err(error) => return Err(error.into()),
        };
        self.policies.insert(key.clone(), None);
        tracing::warn!(alias = ?key, reason, "Skipping Binding reconciliation until Alias is repaired");
        Ok(())
    }
    pub async fn event(
        &mut self,
        state: &AgentState,
        event: MetadataChange,
        pending: &mut Pending,
    ) -> Result<()> {
        match event {
            // Pool changes are dispatched directly to the capacity planner in receive().
            MetadataChange::Pool(_) => {}
            MetadataChange::Alias {
                tenant,
                template,
                alias,
            } => {
                self.load(state, &(tenant, template, alias), true, pending)
                    .await?
            }
            MetadataChange::Binding(scope) => {
                if let Some(key) = alias_of(&scope) {
                    self.load(state, &key, false, pending).await?;
                }
                if self.owns(&scope) {
                    pending.push(scope);
                }
            }
        }
        Ok(())
    }

    // Give each scan one page per turn. Incomplete work goes to the back.
    pub async fn page(
        &mut self,
        store: &RedisRepository,
        state: &AgentState,
        pending: &mut Pending,
    ) -> Result<()> {
        let Some((work, mut cursor)) = self.scans.pop_front() else {
            return Ok(());
        };
        match &work {
            Scan::Bucket(key, n) => {
                let Some((_, policy)) = self.policy(key) else {
                    // A repair has no valid baseline and schedules a range scan instead.
                    return Ok(());
                };
                let config = policy.config();
                let (next, ids) = match store.scan_bucket(config, *n, cursor.offset).await {
                    Ok(page) => page,
                    Err(StoreError::Corrupt(_)) => {
                        tracing::warn!(alias = ?key, bucket = n, "Skipping corrupt Binding bucket");
                        return Ok(());
                    }
                    Err(error) => return Err(error.into()),
                };
                for id in ids {
                    let Ok(id) = String::from_utf8(id) else {
                        tracing::warn!(alias = ?key, bucket = n, "Skipping non-UTF-8 Binding bucket member");
                        continue;
                    };
                    if adx_agent_core::identifier(&id, "binding_id").is_err()
                        || config.bucket(&id) != *n
                    {
                        tracing::warn!(alias = ?key, bucket = n, "Skipping invalid Binding bucket member");
                        continue;
                    }
                    if policy.matches_rule(&id) {
                        continue;
                    }
                    let scope = Scope {
                        tenant: key.0.clone(),
                        template: key.1.clone(),
                        template_ref: TemplateRef::Alias(key.2.clone()),
                        binding_id: id,
                    };
                    let target = self.target(&scope).map(str::to_owned);
                    pending.reschedule(scope, target);
                }
                if next != 0 {
                    cursor.offset = next;
                    self.scans.insert(work, cursor);
                }
            }
            Scan::Range(shard, bounds) => {
                let page = match store
                    .scan_bindings(*shard, bounds.as_deref().cloned(), cursor.key.as_deref())
                    .await
                {
                    Ok(page) => page,
                    Err(StoreError::Corrupt(_)) => {
                        tracing::warn!(shard, "Skipping corrupt Binding index range");
                        return Ok(());
                    }
                    Err(error) => return Err(error.into()),
                };
                if page.next.is_some() {
                    cursor.key = page.next;
                    self.scans.insert(work, cursor);
                }
                for (key, record) in page.records {
                    let binding = match record {
                        Ok(binding) => binding,
                        Err(_) => {
                            tracing::warn!(%key, "Skipping corrupt Binding record");
                            continue;
                        }
                    };
                    let scope = binding.scope;
                    if let Some(key) = alias_of(&scope) {
                        // Pin the first observed revision before evaluating this alias. Never advance it at EOF.
                        self.load(state, &key, false, pending).await?;
                    }
                    let Some(desired) = self.target(&scope) else {
                        continue;
                    };
                    if binding.phase == BindingPhase::Active
                        && binding.secondary.is_none()
                        && binding.current.version == desired
                    {
                        continue;
                    }
                    let target = self.target(&scope).map(str::to_owned);
                    pending.reschedule(scope, target);
                }
            }
        }
        Ok(())
    }
}
