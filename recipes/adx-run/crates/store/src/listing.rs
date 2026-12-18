//! Derived-index listings. Every page reads one ordered index inside a single scope;
//! a `page_token` is bound to that scope and is rejected by any other listing.
use crate::*;
use adx_agent_core::activator::{
    AliasList, AliasPage, AliasSnapshot, TemplateList, TemplatePage, TemplateSummary, VersionList,
    VersionPage,
};
use adx_agent_core::alias::AliasConfig;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use serde::{Deserialize, Serialize};

/// Opaque listing cursor. `scope` identifies the listed tenant, template and record kind.
#[derive(Serialize, Deserialize)]
struct ListingCursor {
    scope: Vec<String>,
    after: String,
}

/// Decode the exclusive cursor carried by a page token.
/// Tokens issued for another scope or another record kind are Invalid.
pub(super) fn cursor_after(
    token: Option<&str>,
    scope: &[String],
    prefix: &str,
) -> Result<Option<String>> {
    token
        .map(|raw| {
            let bytes = URL_SAFE_NO_PAD
                .decode(raw)
                .map_err(|_| Error::Invalid("invalid page token".into()))?;
            let token: ListingCursor = serde_json::from_slice(&bytes)
                .map_err(|_| Error::Invalid("invalid page token".into()))?;
            if token.scope != scope || !token.after.starts_with(prefix) {
                return Err(Error::Invalid(
                    "page token does not match query scope".into(),
                ));
            }
            Ok(token.after)
        })
        .transpose()
}

/// Encode the cursor that continues a listing immediately after `last`.
pub(super) fn next_cursor(scope: &[String], last: Option<&str>) -> Result<Option<String>> {
    last.map(|last| {
        serde_json::to_vec(&ListingCursor {
            scope: scope.to_vec(),
            after: last.to_owned(),
        })
        .map(|bytes| URL_SAFE_NO_PAD.encode(bytes))
        .map_err(|e| Error::Invalid(e.to_string()))
    })
    .transpose()
}

/// Return the varying last part of an indexed record key whose leading parts equal `scope`.
fn indexed_suffix(key: &str, prefix: &str, scope: &[&str], mismatch: &str) -> Result<String> {
    key.strip_prefix(prefix)
        .and_then(|encoded| adx_agent_core::decode_key(encoded).ok())
        .and_then(|parts| {
            parts
                .split_last()
                .map(|(last, head)| (head.to_vec(), last.clone()))
        })
        .filter(|(head, _)| {
            head.len() == scope.len()
                && head
                    .iter()
                    .zip(scope)
                    .all(|(part, expected)| part == expected)
        })
        .map(|(_, last)| last)
        .ok_or_else(|| Error::Corrupt(mismatch.into()))
}

/// The token continuing after record `page_size` of one page, if the page has more records.
pub(super) fn following_page(
    scope: &[String],
    has_next: bool,
    last: Option<&str>,
) -> Result<Option<String>> {
    if has_next {
        next_cursor(scope, last)
    } else {
        Ok(None)
    }
}

impl AgentState {
    /// Latest version published for one template. `None` when it was never published.
    pub async fn template_sequence(&self, tenant: &str, template: &str) -> Result<Option<u64>> {
        for value in [tenant, template] {
            adx_agent_core::identifier(value, "template scope").map_err(Error::Invalid)?;
        }
        self.store
            .get(&Key::new("template-sequence", &[tenant, template])?)
            .await?
            .map(|record| record.decode::<u64>())
            .transpose()
    }

    /// One page of the tenant's templates with their latest published version.
    /// Templates published before the index existed appear after their next publication.
    pub async fn list_templates(&self, query: &TemplateList) -> Result<TemplatePage> {
        query.validate().map_err(Error::Invalid)?;
        let index = Index::templates(&query.tenant)?;
        let scope = vec![query.tenant.clone()];
        let after = cursor_after(query.page_token.as_deref(), &scope, "template-sequence:")?;
        let records = self
            .store
            .page(&index, after.as_deref(), query.page_size + 1)
            .await?;
        let next_page_token = following_page(
            &scope,
            records.len() > query.page_size,
            records
                .get(query.page_size - 1)
                .map(|(key, _)| key.as_str()),
        )?;
        let templates = records
            .into_iter()
            .take(query.page_size)
            .map(|(key, record)| {
                Ok(TemplateSummary {
                    name: indexed_suffix(
                        &key,
                        "template-sequence:",
                        &[&query.tenant],
                        "template index scope mismatch",
                    )?,
                    latest_version: record.decode::<u64>()?.to_string(),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(TemplatePage {
            templates,
            next_page_token,
        })
    }

    /// One page of the published version numbers of one template, in index order.
    /// Reads index keys only; template bodies are not loaded.
    pub async fn list_versions(&self, query: &VersionList) -> Result<VersionPage> {
        query.validate().map_err(Error::Invalid)?;
        let index = Index::template_versions(&query.tenant, &query.template)?;
        let scope = vec![query.tenant.clone(), query.template.clone()];
        let after = cursor_after(query.page_token.as_deref(), &scope, "template:")?;
        let keys = self
            .store
            .index_page(&index, after.as_deref(), query.page_size + 1)
            .await?;
        let next_page_token = following_page(
            &scope,
            keys.len() > query.page_size,
            keys.get(query.page_size - 1).map(String::as_str),
        )?;
        let versions = keys
            .iter()
            .take(query.page_size)
            .map(|key| {
                indexed_suffix(
                    key,
                    "template:",
                    &[&query.tenant, &query.template],
                    "template version index scope mismatch",
                )
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(VersionPage {
            versions,
            next_page_token,
        })
    }

    /// One page of the aliases of one template, each with its configuration and revision.
    /// A page holds at most `page_size` aliases and at most [`ALIAS_PAGE_BYTES`] of them.
    pub async fn list_aliases(&self, query: &AliasList) -> Result<AliasPage> {
        query.validate().map_err(Error::Invalid)?;
        let index = Index::aliases(&query.tenant, &query.template)?;
        let scope = vec![query.tenant.clone(), query.template.clone()];
        let after = cursor_after(query.page_token.as_deref(), &scope, "alias:")?;
        let records = self
            .store
            .page(&index, after.as_deref(), query.page_size + 1)
            .await?;
        let mut aliases = Vec::new();
        let mut bytes = 0usize;
        for (key, record) in &records {
            if aliases.len() == query.page_size {
                break;
            }
            let config: AliasConfig = record.decode()?;
            config.validate().map_err(Error::Corrupt)?;
            let alias = indexed_suffix(
                key,
                "alias:",
                &[&query.tenant, &query.template],
                "alias index scope mismatch",
            )?;
            if alias != config.alias {
                return Err(Error::Corrupt("alias index scope mismatch".into()));
            }
            let snapshot = AliasSnapshot {
                config,
                revision: record.revision.as_str().into(),
            };
            let size = serde_json::to_vec(&snapshot)
                .map_err(|_| Error::Corrupt("alias cannot be serialized".into()))?
                .len()
                + 1;
            // The first alias of a page is always returned, so listing keeps moving:
            // validation bounds one Alias to 100 rules of at most 4096 bytes each.
            if !aliases.is_empty() && bytes + size > ALIAS_PAGE_BYTES {
                break;
            }
            bytes += size;
            aliases.push(snapshot);
        }
        // The cursor follows the last alias that was actually returned.
        let next_page_token = following_page(
            &scope,
            aliases.len() < records.len(),
            aliases
                .last()
                .and_then(|_| records.get(aliases.len() - 1))
                .map(|(key, _)| key.as_str()),
        )?;
        Ok(AliasPage {
            aliases,
            next_page_token,
        })
    }
}

/// Serialized bytes one alias page may hold. The Activator returns a page as one JSON
/// response that its clients cap at `HTTP_JSON_BYTES`; the rest is left to the response
/// structure and the page token.
const ALIAS_PAGE_BYTES: usize = adx_agent_core::limits::HTTP_JSON_BYTES - 16 * 1024;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cursor_round_trips_only_within_its_scope() {
        let scope = vec!["tenant".to_owned(), "demo".to_owned()];
        let token = next_cursor(&scope, Some("template:5b22")).unwrap().unwrap();
        assert_eq!(
            cursor_after(Some(&token), &scope, "template:").unwrap(),
            Some("template:5b22".into())
        );
        for (other_scope, prefix) in [
            (vec!["other".to_owned(), "demo".to_owned()], "template:"),
            (scope.clone(), "alias:"),
        ] {
            assert!(matches!(
                cursor_after(Some(&token), &other_scope, prefix),
                Err(Error::Invalid(_))
            ));
        }
        assert!(matches!(
            cursor_after(Some("not-a-token"), &scope, "template:"),
            Err(Error::Invalid(_))
        ));
        assert_eq!(next_cursor(&scope, None).unwrap(), None);
        assert_eq!(
            following_page(&scope, false, Some("template:5b22")).unwrap(),
            None
        );
        assert!(following_page(&scope, true, Some("template:5b22"))
            .unwrap()
            .is_some());
    }

    #[test]
    fn indexed_suffix_rejects_foreign_keys() {
        let tenant = "tenant";
        let key = format!(
            "template:{}",
            adx_agent_core::encode_key(&[tenant, "demo", "2"])
        );
        assert_eq!(
            indexed_suffix(&key, "template:", &[tenant, "demo"], "mismatch").unwrap(),
            "2"
        );
        for (prefix, scope) in [
            ("alias:", vec![tenant, "demo"]),
            ("template:", vec![tenant, "other"]),
            ("template:", vec![tenant]),
        ] {
            assert!(indexed_suffix(&key, prefix, &scope, "mismatch").is_err());
        }
        assert!(indexed_suffix("template:zz", "template:", &[tenant, "demo"], "mismatch").is_err());
    }
}
