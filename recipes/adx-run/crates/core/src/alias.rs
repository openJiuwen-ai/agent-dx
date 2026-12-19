//! Ordered ID rules and weighted version buckets. Selection is stable per logical Binding, not per request.
use crate::{identifier, ValidationResult};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;

const MAX_PATTERN_BYTES: usize = 4096;
const MAX_RULE_IDS: usize = 2048;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VersionWeight {
    pub version: String,
    pub weight: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AliasConfig {
    pub tenant: String,
    pub template: String,
    pub alias: String,
    pub seed: String,
    #[serde(default)]
    pub rules: Vec<Rule>,
    pub versions: Vec<VersionWeight>,
}
impl AliasConfig {
    pub fn validate(&self) -> ValidationResult {
        self.validate_rules().map(|_| ())
    }

    fn validate_rules(&self) -> Result<Vec<Pattern>, String> {
        for (label, value) in [
            ("tenant", &self.tenant),
            ("template", &self.template),
            ("alias", &self.alias),
            ("seed", &self.seed),
        ] {
            identifier(value, label)?;
        }
        crate::alias_name(&self.alias)?;
        let mut names = BTreeSet::new();
        let mut total = 0_u64;
        for entry in &self.versions {
            crate::version_number(&entry.version)?;
            if !names.insert(&entry.version) {
                return Err("duplicate alias version".into());
            }
            total = total
                .checked_add(entry.weight)
                .ok_or("alias weight sum overflow")?;
        }
        if total == 0 {
            return Err("alias total weight must be positive".into());
        }
        if self.rules.len() > 100 {
            return Err("at most 100 alias rules".into());
        }
        let mut explicit_ids = 0;
        self.rules
            .iter()
            .map(|rule| {
                if !names.contains(&rule.version) {
                    return Err("rule version must be in versions".into());
                }
                if rule.pattern.len() > MAX_PATTERN_BYTES {
                    return Err(format!("alias pattern exceeds {MAX_PATTERN_BYTES} bytes"));
                }
                let pattern = parse(&rule.pattern)?;
                if let Pattern::Ids(ids) = &pattern {
                    explicit_ids += ids.len();
                    if explicit_ids > MAX_RULE_IDS {
                        return Err(format!("alias rules exceed {MAX_RULE_IDS} explicit IDs"));
                    }
                }
                Ok(pattern)
            })
            .collect()
    }

    pub fn bucket(&self, id: &str) -> usize {
        bucket(&self.tenant, &self.template, &self.alias, &self.seed, id)
    }

    // Called only after validation. The last cumulative weight reaches exactly BUCKETS.
    fn boundaries(&self) -> impl Iterator<Item = (usize, usize)> + '_ {
        let mut versions: Vec<_> = self.versions.iter().enumerate().collect();
        versions.sort_unstable_by_key(|(_, v)| (v.version.len(), &v.version));
        let total: u128 = versions.iter().map(|(_, v)| u128::from(v.weight)).sum();
        let mut cum = 0;
        versions.into_iter().map(move |(index, entry)| {
            cum += u128::from(entry.weight);
            let end = (2 * cum * BUCKETS as u128 + total) / (2 * total);
            (index, end as usize)
        })
    }

    /// Rejects invalid rules, version distributions and identifiers.
    pub fn compile(&self) -> Result<CompiledAlias, String> {
        let patterns = self.validate_rules()?;
        let mut table = Vec::with_capacity(BUCKETS);
        for (index, end) in self.boundaries() {
            table.resize(end, index);
        }
        Ok(CompiledAlias {
            config: self.clone(),
            patterns,
            table,
        })
    }

    /// Validates one-off selections. Bulk callers should reuse a compiled policy.
    pub fn select(&self, id: &str) -> Result<&str, String> {
        identifier(id, "binding_id")?;
        let patterns = self.validate_rules()?;
        if let Some(i) = patterns.iter().position(|p| p.matches(id)) {
            return Ok(&self.rules[i].version);
        }
        let n = self.bucket(id);
        self.boundaries()
            .find(|(_, end)| n < *end)
            .map(|(i, _)| self.versions[i].version.as_str())
            .ok_or_else(|| "no matching alias bucket".into())
    }
}

pub const BUCKETS: usize = 1000;
pub const SHARDS: usize = 250;
const _: () = assert!(BUCKETS >= SHARDS && SHARDS > 0);

fn hash64(parts: &[&str]) -> u64 {
    let digest = Sha256::digest(crate::encode_key(parts).as_bytes());
    let mut bytes = [0; 8];
    bytes.copy_from_slice(&digest[..8]);
    u64::from_be_bytes(bytes)
}

pub fn bucket(tenant: &str, template: &str, alias: &str, seed: &str, id: &str) -> usize {
    let h = hash64(&[tenant, template, alias, seed, id]);
    ((u128::from(h) * BUCKETS as u128) >> 64) as usize
}

pub fn version_shard(tenant: &str, template: &str, version: &str, id: &str) -> usize {
    (hash64(&[tenant, template, "version", version, id]) % SHARDS as u64) as usize
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Rule {
    pub pattern: String,
    pub version: String,
}

enum Pattern {
    Ids(BTreeSet<String>),
    Prefix(String),
}

impl Pattern {
    fn matches(&self, id: &str) -> bool {
        match self {
            Self::Ids(ids) => ids.contains(id),
            Self::Prefix(prefix) => id.starts_with(prefix),
        }
    }
}

fn parse(pattern: &str) -> Result<Pattern, String> {
    let invalid = || "expected ^id$, ^(id|id)$ or ^prefix.*$ with escaped literals".to_owned();
    let body = pattern
        .strip_prefix('^')
        .and_then(|v| v.strip_suffix('$'))
        .ok_or_else(invalid)?;
    let group = body.starts_with('(');
    let prefix = body.ends_with(".*");
    let body = if group {
        body.strip_prefix('(')
            .and_then(|v| v.strip_suffix(')'))
            .ok_or_else(invalid)?
    } else {
        body.strip_suffix(".*").unwrap_or(body)
    };
    let mut chars = body.chars();
    let mut ids = BTreeSet::new();
    let mut item = String::new();

    const META: &str = r"\.^$|?*+()[]{}";
    loop {
        match chars.next() {
            Some('\\') => item.push(
                chars
                    .next()
                    .filter(|c| META.contains(*c))
                    .ok_or_else(invalid)?,
            ),
            Some('|') if group => {
                identifier(&item, "rule literal")?;
                if !ids.insert(std::mem::take(&mut item)) {
                    return Err("duplicate ID in enumeration".into());
                }
            }
            Some(c) if META.contains(c) => return Err(invalid()),
            Some(c) => item.push(c),
            None => break,
        }
    }
    identifier(&item, "rule literal")?;
    if group && ids.is_empty() {
        return Err(invalid());
    }
    if prefix {
        return Ok(Pattern::Prefix(item));
    }
    if !ids.insert(item) {
        return Err("duplicate ID in enumeration".into());
    }
    Ok(Pattern::Ids(ids))
}

pub struct CompiledAlias {
    config: AliasConfig,
    patterns: Vec<Pattern>,
    table: Vec<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum RuleChange {
    Id(String),
    /// Half-open interval of encoded binding record keys, without the Redis namespace.
    Range(String, String),
}

/// Byte range for the encoded five-element Scope, excluding the closing quote and bracket.
pub fn binding_range(
    tenant: &str,
    template: &str,
    reference: &crate::TemplateRef,
    prefix: &str,
) -> (String, String) {
    let encoded =
        crate::encode_key(&[tenant, template, reference.kind(), reference.name(), prefix]);
    let start = format!("binding:{}", &encoded[..encoded.len() - 4]);
    let mut end = start.clone();
    if let Some(last) = end.pop() {
        end.push(char::from(last as u8 + 1));
    }
    (start, end)
}

impl CompiledAlias {
    pub fn config(&self) -> &AliasConfig {
        &self.config
    }
    pub fn bucket_version(&self, bucket: usize) -> Option<&str> {
        self.table
            .get(bucket)
            .map(|index| self.config.versions[*index].version.as_str())
    }
    fn matching(&self, id: &str) -> Option<usize> {
        self.patterns.iter().position(|p| p.matches(id))
    }
    pub fn matches_rule(&self, id: &str) -> bool {
        self.matching(id).is_some()
    }

    /// Input is a validated Scope ID. Rule numbers start at one.
    pub fn selection(&self, id: &str) -> (&str, Option<usize>) {
        if let Some(i) = self.matching(id) {
            return (&self.config.rules[i].version, Some(i + 1));
        }
        let index = self.table[self.config.bucket(id)];
        (&self.config.versions[index].version, None)
    }
    pub fn changed_buckets<'a>(&'a self, new: &'a Self) -> impl Iterator<Item = usize> + 'a {
        (0..BUCKETS).filter(move |i| self.bucket_version(*i) != new.bucket_version(*i))
    }

    /// Sweep encoded endpoints in order, comparing the winning rule on each interval.
    pub fn rule_changes(&self, new: &Self) -> Vec<RuleChange> {
        use std::collections::BTreeMap;
        if self.config.rules == new.config.rules {
            return Vec::new();
        }
        let c = &self.config;
        let reference = crate::TemplateRef::Alias(c.alias.clone());
        let mut events = BTreeMap::<String, Vec<(usize, usize, bool)>>::new();
        let mut points = BTreeMap::new();
        for (side, policy) in [self, new].into_iter().enumerate() {
            for (i, p) in policy.patterns.iter().enumerate() {
                let mut add = |a: String, b: String| {
                    events.entry(a).or_default().push((side, i, true));
                    events.entry(b).or_default().push((side, i, false));
                };
                match p {
                    Pattern::Prefix(s) => {
                        let (a, b) = binding_range(&c.tenant, &c.template, &reference, s);
                        add(a, b);
                    }
                    Pattern::Ids(ids) => {
                        for id in ids {
                            let key = format!(
                                "binding:{}",
                                crate::encode_key(&[&c.tenant, &c.template, "alias", &c.alias, id])
                            );
                            points.insert(key.clone(), id);
                            add(key.clone(), format!("{key}\0"));
                        }
                    }
                }
            }
        }
        let mut active = [BTreeSet::<usize>::new(), BTreeSet::new()];
        let mut events = events.into_iter().peekable();
        let mut changes = Vec::new();
        while let Some((start, edges)) = events.next() {
            for (side, i, enter) in edges {
                if enter {
                    active[side].insert(i);
                } else {
                    active[side].remove(&i);
                }
            }
            let Some((end, _)) = events.peek() else { break };
            let before = active[0].first().map(|i| &self.config.rules[*i].version);
            let after = active[1].first().map(|i| &new.config.rules[*i].version);
            if before == after {
                continue;
            }
            if let Some(id) = points.get(&start) {
                changes.push(RuleChange::Id((*id).clone()));
            } else {
                changes.push(RuleChange::Range(start, end.clone()));
            }
        }
        changes
    }
}
