//! Read-only catalog enumeration over existing records, with scope-bound cursors.
use crate::{AgentState, Error, Key, PublishedTemplate, Result};
use adx_agent_core::{activator::*, Scope};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::time::Instant;

// Keep at most one enumeration per AgentState. A first page always enumerates
// afresh. Only names are shared: every page still reads its records from Redis.
pub(crate) struct CatalogWindow {
    scope: Vec<String>,
    created: Instant,
    keys: Arc<[String]>,
}

#[derive(Serialize, Deserialize)]
struct Cursor {
    scope: Vec<String>,
    after: String,
}

// Decode only the tuple, never a complete record, when selecting a page.
fn parts<const N: usize>(key: &str) -> Result<[String; N]> {
    let invalid = || Error::Corrupt("invalid catalog key".into());
    let (_, encoded) = key.split_once(':').ok_or_else(invalid)?;
    let raw = hex::decode(encoded).map_err(|_| invalid())?;
    serde_json::from_slice::<Vec<String>>(&raw)
        .map_err(|_| invalid())?
        .try_into()
        .map_err(|_| invalid())
}

struct Page {
    scope: Vec<String>,
    after: Option<String>,
    limit: usize,
    eligible: usize,
    last: String,
    total: usize,
}
impl Page {
    fn new(scope: Vec<String>, query: &ListPage) -> Result<Self> {
        let after = query
            .page_token
            .as_ref()
            .map(|raw| {
                let bytes = URL_SAFE_NO_PAD
                    .decode(raw)
                    .map_err(|_| Error::Invalid("invalid catalog cursor".into()))?;
                let cursor: Cursor = serde_json::from_slice(&bytes)
                    .map_err(|_| Error::Invalid("invalid catalog cursor".into()))?;
                if cursor.scope != scope {
                    return Err(Error::Invalid("catalog cursor scope mismatch".into()));
                }
                Ok(cursor.after)
            })
            .transpose()?;
        Ok(Self {
            scope,
            after,
            limit: query.page_size,
            eligible: 0,
            last: String::new(),
            total: 0,
        })
    }
    async fn names(
        &self,
        state: &AgentState,
        kind: &str,
        parts: &[&str],
        last: Option<&str>,
    ) -> Result<Arc<[String]>> {
        if self.after.is_some() {
            if let Some(window) = state.catalog_window.lock().await.as_ref() {
                if window.scope == self.scope && window.created.elapsed() < Duration::from_secs(10)
                {
                    return Ok(window.keys.clone());
                }
            }
        }
        let keys: Arc<[String]> = state.store.catalog_keys(kind, parts, last).await?.into();
        let mut slot = state.catalog_window.lock().await;
        if keys.len() > self.limit {
            *slot = Some(CatalogWindow {
                scope: self.scope.clone(),
                created: Instant::now(),
                keys: keys.clone(),
            });
        } else if slot
            .as_ref()
            .is_some_and(|window| window.scope == self.scope)
        {
            *slot = None;
        }
        Ok(keys)
    }
    // Call once per match in catalog order. Only the page boundary needs a copy.
    fn select(&mut self, key: &str) -> bool {
        self.total += 1;
        if self.after.as_deref().is_some_and(|after| key <= after) {
            return false;
        }
        self.eligible += 1;
        if self.eligible == self.limit {
            self.last = key.to_owned();
        }
        self.eligible <= self.limit
    }

    fn finish(self) -> Result<(usize, Option<String>)> {
        if self.eligible <= self.limit {
            return Ok((self.total, None));
        }
        let cursor = Cursor {
            scope: self.scope,
            after: self.last,
        };
        let bytes = serde_json::to_vec(&cursor).map_err(|e| Error::Invalid(e.to_string()))?;
        Ok((self.total, Some(URL_SAFE_NO_PAD.encode(bytes))))
    }
}
fn binding_record(
    key: &str,
    record: &crate::Record,
    tenant: &str,
) -> Result<adx_agent_core::AgentBinding> {
    let value: adx_agent_core::AgentBinding = record.decode()?;
    if value.scope.tenant != tenant || crate::state::binding_key(&value.scope)?.as_str() != key {
        return Err(Error::Corrupt("binding catalog identity mismatch".into()));
    }
    Ok(value)
}

fn matches_version(binding: &adx_agent_core::AgentBinding, query: &BindingCatalog) -> bool {
    query.actual_version.as_ref().is_none_or(|v| {
        v == &binding.current.version
            || binding
                .secondary
                .as_ref()
                .is_some_and(|s| &s.environment.version == v)
    })
}

impl AgentState {
    pub async fn list_bindings_tenant(&self, query: &BindingCatalog) -> Result<BindingCatalogPage> {
        adx_agent_core::identifier(&query.tenant, "tenant").map_err(Error::Invalid)?;
        query.page.validate().map_err(Error::Invalid)?;
        if query.page.name.is_some() {
            return Err(Error::Invalid("binding name filter is unsupported".into()));
        }
        if let Some(template) = &query.template {
            adx_agent_core::identifier(template, "template").map_err(Error::Invalid)?;
        }
        if let Some(reference) = &query.template_ref {
            reference.validate().map_err(Error::Invalid)?;
        }
        if query
            .ref_kind
            .as_ref()
            .is_some_and(|kind| !matches!(kind.as_str(), "version" | "alias"))
        {
            return Err(Error::Invalid("invalid reference kind filter".into()));
        }
        if let Some(id) = &query.binding_id {
            adx_agent_core::identifier(id, "binding_id").map_err(Error::Invalid)?;
        }
        if let Some(version) = &query.actual_version {
            adx_agent_core::version_number(version).map_err(Error::Invalid)?;
        }
        if let (Some(template), Some(reference)) =
            (query.template.as_deref(), query.template_ref.as_ref())
        {
            if query
                .ref_kind
                .as_deref()
                .is_some_and(|kind| kind != reference.kind())
            {
                return Err(Error::Invalid("conflicting reference filters".into()));
            }
            if let Some(id) = &query.binding_id {
                if query.page.page_token.is_some() {
                    return Err(Error::Invalid("unexpected token for exact binding".into()));
                }
                let scope = Scope {
                    tenant: query.tenant.clone(),
                    template: template.into(),
                    template_ref: reference.clone(),
                    binding_id: id.clone(),
                };
                scope.validate().map_err(Error::Invalid)?;
                let binding = if crate::is_pool_binding(id) {
                    None
                } else {
                    self.binding(&scope)
                        .await?
                        .filter(|b| matches_version(b, query))
                };
                return Ok(BindingCatalogPage {
                    total: Some(usize::from(binding.is_some())),
                    bindings: binding.into_iter().collect(),
                    next_page_token: None,
                });
            }
            if query.actual_version.is_none() {
                let page = self
                    .list_bindings(&BindingList {
                        tenant: query.tenant.clone(),
                        template: template.into(),
                        template_ref: reference.clone(),
                        page_size: query.page.page_size,
                        page_token: query.page.page_token.clone(),
                    })
                    .await?;
                return Ok(BindingCatalogPage {
                    total: (query.page.page_token.is_none() && page.next_page_token.is_none())
                        .then_some(page.bindings.len()),
                    bindings: page.bindings,
                    next_page_token: page.next_page_token,
                });
            }
        }
        self.scan_binding_catalog(query).await
    }

    // Cross-reference queries and actual-version filters do not follow the reference index.
    async fn scan_binding_catalog(&self, query: &BindingCatalog) -> Result<BindingCatalogPage> {
        let mut prefix = vec![query.tenant.as_str()];
        if let Some(template) = query.template.as_deref() {
            prefix.push(template);
            if let Some(reference) = &query.template_ref {
                prefix.extend([reference.kind(), reference.name()]);
            } else if let Some(kind) = query.ref_kind.as_deref() {
                prefix.push(kind);
            }
        }
        let mut scope_query = query.clone();
        scope_query.page = ListPage::default();
        let scope =
            serde_json::to_string(&scope_query).map_err(|e| Error::Invalid(e.to_string()))?;
        let scope = vec!["bindings".into(), scope];
        let mut page = Page::new(scope, &query.page)?;
        let keys = page
            .names(self, "binding", &prefix, query.binding_id.as_deref())
            .await?;
        let mut candidates = Vec::new();
        let filter_version = query.actual_version.is_some();
        for key in keys.iter() {
            let [tenant, template, kind, reference, id] = parts(key)?;
            if tenant != query.tenant {
                return Err(Error::Corrupt("binding catalog tenant mismatch".into()));
            }
            if query.template.as_ref().is_some_and(|v| v != &template)
                || query
                    .template_ref
                    .as_ref()
                    .is_some_and(|v| v.kind() != kind || v.name() != reference)
                || query.ref_kind.as_ref().is_some_and(|v| v != &kind)
                || query.binding_id.as_ref().is_some_and(|v| v != &id)
            {
                continue;
            }
            // Without a version filter the key alone determines page membership.
            if filter_version || page.select(key) {
                candidates.push(key);
            }
        }
        let mut bindings = Vec::new();
        for batch in candidates.chunks(adx_agent_core::limits::BINDING_PAGE_SIZE) {
            let batch: Vec<_> = batch.iter().copied().cloned().collect();
            for (key, record) in self.store.catalog_records(&batch).await? {
                let value = binding_record(&key, &record, &query.tenant)?;
                if !filter_version || (matches_version(&value, query) && page.select(&key)) {
                    bindings.push(value);
                }
            }
        }
        let (total, next_page_token) = page.finish()?;
        Ok(BindingCatalogPage {
            bindings,
            total: Some(total),
            next_page_token,
        })
    }
    pub async fn list_aliases(
        &self,
        tenant: &str,
        template: &str,
        query: &ListPage,
    ) -> Result<AliasPage> {
        for value in [tenant, template] {
            adx_agent_core::identifier(value, "catalog scope").map_err(Error::Invalid)?;
        }
        query.validate().map_err(Error::Invalid)?;
        let mut page = Page::new(
            vec![
                "aliases".into(),
                tenant.into(),
                template.into(),
                query.name.clone().unwrap_or_default(),
            ],
            query,
        )?;
        let mut aliases = BTreeMap::new();
        let keys = page.names(self, "alias", &[tenant, template], None).await?;
        for key in keys.iter() {
            let [_, _, alias] = parts(key)?;
            if query
                .name
                .as_ref()
                .is_none_or(|filter| alias.starts_with(filter))
            {
                aliases.insert(alias, key);
            }
        }
        let mut keys = Vec::new();
        for (name, key) in aliases {
            if page.select(&name) {
                keys.push(key.clone());
            }
        }
        let (total, next_page_token) = page.finish()?;
        let mut aliases = Vec::new();
        for (key, record) in self.store.catalog_records(&keys).await? {
            let config: adx_agent_core::alias::AliasConfig = record.decode()?;
            config.validate().map_err(Error::Corrupt)?;
            if config.tenant != tenant
                || config.template != template
                || Key::new("alias", &[tenant, template, &config.alias])?.as_str() != key
            {
                return Err(Error::Corrupt("alias catalog identity mismatch".into()));
            }
            aliases.push(AliasSummary {
                config,
                revision: record.revision.as_str().into(),
            });
        }
        Ok(AliasPage {
            aliases,
            total,
            next_page_token,
        })
    }
    pub async fn list_templates(
        &self,
        tenant: &str,
        query: &ListPage,
    ) -> Result<TemplateSummaryPage> {
        adx_agent_core::identifier(tenant, "tenant").map_err(Error::Invalid)?;
        query.validate().map_err(Error::Invalid)?;
        let mut page = Page::new(
            vec![
                "templates".into(),
                tenant.into(),
                query.name.clone().unwrap_or_default(),
            ],
            query,
        )?;
        let mut latest: BTreeMap<String, (u64, &String)> = BTreeMap::new();
        let keys = page.names(self, "template", &[tenant], None).await?;
        for key in keys.iter() {
            let [_, name, version] = parts(key)?;
            if query
                .name
                .as_ref()
                .is_some_and(|filter| !name.starts_with(filter))
            {
                continue;
            }
            let number = adx_agent_core::version_number(&version).map_err(Error::Corrupt)?;
            if latest.get(&name).is_none_or(|(old, _)| *old < number) {
                latest.insert(name, (number, key));
            }
        }
        let mut keys = Vec::new();
        for (name, (_, key)) in latest {
            if page.select(&name) {
                keys.push(key.clone());
            }
        }
        let (total, next_page_token) = page.finish()?;
        let mut templates = Vec::new();
        for (key, record) in self.store.catalog_records(&keys).await? {
            let value = PublishedTemplate::decode(record)?.template;
            if Key::new("template", &[tenant, &value.name, &value.version])?.as_str() != key {
                return Err(Error::Corrupt("template catalog identity mismatch".into()));
            }
            templates.push(TemplateSummary {
                name: value.name,
                latest_version: value.version,
                published_at: None,
                configuration_summary: Some(TemplateConfigurationSummary {
                    cpu_millis: value.resources.cpu_millis,
                    memory_mib: value.resources.memory_mib,
                    service_count: value.service.len(),
                }),
            });
        }
        Ok(TemplateSummaryPage {
            templates,
            total,
            next_page_token,
        })
    }

    pub async fn list_versions(
        &self,
        tenant: &str,
        template: &str,
        query: &ListPage,
    ) -> Result<VersionSummaryPage> {
        for value in [tenant, template] {
            adx_agent_core::identifier(value, "catalog scope").map_err(Error::Invalid)?;
        }
        query.validate().map_err(Error::Invalid)?;
        let mut page = Page::new(
            vec![
                "versions".into(),
                tenant.into(),
                template.into(),
                query.name.clone().unwrap_or_default(),
            ],
            query,
        )?;
        let records = if let Some(version) = &query.name {
            let key = Key::new("template", &[tenant, template, version])?;
            let number = adx_agent_core::version_number(version).map_err(Error::Invalid)?;
            match self.store.get(&key).await? {
                Some(record) if page.select(&format!("{number:020}")) => {
                    vec![(key.as_str().to_owned(), record)]
                }
                _ => Vec::new(),
            }
        } else {
            let mut versions = BTreeMap::new();
            let keys = page
                .names(self, "template", &[tenant, template], None)
                .await?;
            for key in keys.iter() {
                let [_, _, version] = parts(key)?;
                let number = adx_agent_core::version_number(&version).map_err(Error::Corrupt)?;
                versions.insert(number, key);
            }
            let mut selected = Vec::new();
            for (number, key) in versions {
                if page.select(&format!("{number:020}")) {
                    selected.push(key.clone());
                }
            }
            self.store.catalog_records(&selected).await?
        };
        let (total, next_page_token) = page.finish()?;
        let mut versions = Vec::new();
        for (key, record) in records {
            let value = PublishedTemplate::decode(record)?.template;
            if value.name != template
                || Key::new("template", &[tenant, template, &value.version])?.as_str() != key
            {
                return Err(Error::Corrupt("version catalog identity mismatch".into()));
            }
            versions.push(VersionSummary {
                version: value.version,
                published_at: None,
            });
        }
        Ok(VersionSummaryPage {
            versions,
            total,
            next_page_token,
        })
    }
}
