//! Durable receive and reconciliation register. No expiration is attached to
//! either the register or its retirement fence.
use crate::{AgentState, Check, Error, Index, Key, Put, Record, Result, Transaction};
use adx_agent_core::harness::{AdmissionIdentity, HarnessDecision, HarnessIntent, HarnessState};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
struct Entry {
    state: HarnessState,
}

pub(crate) fn runtime_entries(tenant: &str, runtime: &str) -> Index {
    Index(format!(
        "runtime-admissions:{}",
        adx_agent_core::encode_key(&[tenant, runtime])
    ))
}

impl AgentState {
    /// Receive and fence use the same checked key. Ambiguous commits propagate:
    /// observing Running on retry never grants a second execution.
    pub async fn harness_admission(
        &self,
        id: &AdmissionIdentity,
        intent: HarnessIntent,
    ) -> Result<HarnessDecision> {
        id.validate().map_err(Error::Invalid)?;
        let key = Key::new(
            "harness-admission",
            &[&id.tenant, &id.runtime_id, &id.admission_id],
        )?;
        let retired = Key::new("retired-runtime", &[&id.tenant, &id.runtime_id])?;
        for _ in 0..8 {
            if self.store.get(&retired).await?.is_some() {
                return Err(Error::Conflict(
                    "runtime has been permanently retired".into(),
                ));
            }
            let current = self.store.get(&key).await?;
            let state = current
                .as_ref()
                .map(Record::decode::<Entry>)
                .transpose()?
                .map(|e| e.state);
            let next = match (state, intent) {
                (None, HarnessIntent::Receive) => HarnessState::Running,
                (None, HarnessIntent::Fence) => HarnessState::BlockedBeforeStart,
                (Some(s), HarnessIntent::Receive | HarnessIntent::Fence) => {
                    return Ok(HarnessDecision::Existing(s))
                }
                (Some(HarnessState::Running), HarnessIntent::Complete) => HarnessState::Completed,
                (Some(HarnessState::Running), HarnessIntent::Cancel) => HarnessState::Cancelled,
                (Some(s @ HarnessState::Completed), HarnessIntent::Complete)
                | (Some(s @ HarnessState::Cancelled), HarnessIntent::Cancel) => {
                    return Ok(HarnessDecision::Existing(s))
                }
                _ => return Err(Error::Conflict("no matching running admission".into())),
            };
            let tx = Transaction::new(
                vec![
                    Check {
                        key: retired.clone(),
                        expected: None,
                    },
                    Check {
                        key: key.clone(),
                        expected: current.map(|r| r.revision),
                    },
                ],
                vec![Put {
                    key: key.clone(),
                    record: Record::new(&Entry { state: next })?,
                }],
            )?;
            if self.store.commit(&tx).await? {
                return Ok(HarnessDecision::Recorded(next));
            }
        }
        Err(Error::Conflict(
            "runtime admission changed concurrently".into(),
        ))
    }

    /// Caller has verified permanent platform isolation and closed old ingress.
    /// A retained fence prevents concurrent receive/reconcile from recreating entries.
    /// Returns true when the runtime index is empty. Each call removes at most 64 entries.
    pub async fn clean_isolated_runtime(&self, tenant: &str, runtime: &str) -> Result<bool> {
        for (value, label) in [(tenant, "tenant"), (runtime, "runtime_id")] {
            adx_agent_core::identifier(value, label).map_err(Error::Invalid)?;
        }
        let fence = Key::new("retired-runtime", &[tenant, runtime])?;
        let existing = self.store.get(&fence).await?;
        if existing.is_none() {
            let tx = Transaction::new(
                vec![Check {
                    key: fence.clone(),
                    expected: None,
                }],
                vec![Put {
                    key: fence.clone(),
                    record: Record::new(&true)?,
                }],
            )?;
            if !self.store.commit(&tx).await? {
                return Ok(false);
            }
        }
        let index = runtime_entries(tenant, runtime);
        let page = self.store.page(&index, None, 64).await?;
        if page.is_empty() {
            return Ok(true);
        }
        let mut checks = Vec::with_capacity(page.len());
        let mut deletes = Vec::with_capacity(page.len());
        for (raw, record) in page {
            let key = Key(raw, vec![index.clone()]);
            checks.push(Check {
                key: key.clone(),
                expected: Some(record.revision),
            });
            deletes.push(key);
        }
        self.store
            .commit(&Transaction::with_deletes(checks, vec![], deletes)?)
            .await?;
        Ok(false)
    }
}
