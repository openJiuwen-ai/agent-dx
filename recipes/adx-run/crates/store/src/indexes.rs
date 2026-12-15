//! Derived Binding indexes. Their lifetime is that of the record, including Deleting.
use crate::{state::binding_key, Error, Index, Key, Result, Transaction};
use adx_agent_core::{
    alias::{bucket, version_shard, SHARDS},
    Scope, TemplateRef,
};
use std::ops::Range;

pub struct BindingRange {
    pub(crate) shards: Range<usize>,
    pub(crate) start: String,
    pub(crate) end: String,
}

impl BindingRange {
    pub(crate) fn new(shards: Range<usize>, bounds: (String, String)) -> Result<Self> {
        if shards.is_empty()
            || shards.end > SHARDS
            || bounds.0 >= bounds.1
            || !bounds.0.starts_with("binding:")
            || bounds.1.as_str() > "binding;"
        {
            return Err(Error::Invalid("invalid Binding range".into()));
        }
        Ok(Self {
            shards,
            start: bounds.0,
            end: bounds.1,
        })
    }
}

#[derive(Debug, Clone)]
pub(crate) struct Mutation {
    pub index: Index,
    pub member: String,
    pub add: bool,
    pub ordered: bool,
}

impl Mutation {
    pub fn ordered(index: Index, key: &Key, add: bool) -> Self {
        Self {
            index,
            member: key.as_str().into(),
            add,
            ordered: true,
        }
    }
    pub fn binding(scope: &Scope, seed: Option<&str>, add: bool) -> Result<Vec<Self>> {
        let mut edits = Vec::with_capacity(2);
        let shard = match &scope.template_ref {
            TemplateRef::Version(v) => {
                version_shard(&scope.tenant, &scope.template, v, &scope.binding_id)
            }
            TemplateRef::Alias(alias) => {
                let seed = seed.ok_or_else(|| Error::Corrupt("missing Alias seed".into()))?;
                let n = bucket(
                    &scope.tenant,
                    &scope.template,
                    alias,
                    seed,
                    &scope.binding_id,
                );
                edits.push(Self {
                    index: Index::bucket(&scope.tenant, &scope.template, alias, n),
                    member: scope.binding_id.clone(),
                    add,
                    ordered: false,
                });
                n % SHARDS
            }
        };
        edits.push(Self::ordered(
            Index::shard(shard),
            &binding_key(scope)?,
            add,
        ));
        Ok(edits)
    }
}

impl Transaction {
    pub(crate) fn index_binding(
        mut self,
        scope: &Scope,
        seed: Option<&str>,
        add: bool,
    ) -> Result<Self> {
        self.indexes.extend(Mutation::binding(scope, seed, add)?);
        Ok(self)
    }
}
