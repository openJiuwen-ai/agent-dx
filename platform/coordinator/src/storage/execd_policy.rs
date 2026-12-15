//! A single execution policy, independent of artifact publication and retention.
use super::*;
use adx_protocol::control::ExecdExecutionPolicy;

pub(super) const FIELD: &str = "execd-execution-policy";

pub(super) fn validate(policy: &ExecdExecutionPolicy) -> Result<()> {
    if policy.revision == 0
        || policy.operator.trim().is_empty()
        || policy.reason.trim().is_empty()
        || policy
            .denied
            .iter()
            .chain(&policy.restore_only)
            .any(|d| !adx_core::checkpoint::is_sha256(d))
    {
        return Err(Error::Invalid(
            "invalid Execd policy revision, audit or digest".into(),
        ));
    }
    Ok(())
}

impl Session {
    pub(crate) async fn execd_policy(
        &self,
        update: Option<&ExecdExecutionPolicy>,
    ) -> Result<Option<ExecdExecutionPolicy>> {
        let [header, current] = self.store.fields([HEADER.into(), FIELD.into()]).await?;
        let authority = self.header(&header)?;
        let previous = current
            .as_deref()
            .map(decode::<ExecdExecutionPolicy>)
            .transpose()?;
        let Some(next) = update else {
            return Ok(previous);
        };
        validate(next)?;
        if let Some(old) = &previous {
            if old == next {
                return Ok(previous);
            }
            if next.revision <= old.revision {
                return Err(Error::Conflict);
            }
        }
        if !self
            .store
            .object_cas_checked(
                &authority,
                Some((FIELD, current.as_deref(), encode(next)?)),
                None,
                &[],
            )
            .await?
        {
            return Err(Error::Conflict);
        }
        adx_observability::info!(revision=next.revision,operator=%next.operator, reason=%next.reason, denied=?next.denied,restore_only=?next.restore_only,"Execd execution policy committed");
        Ok(Some(next.clone()))
    }
}

#[cfg(test)]
#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn execd_deadline_checked_inside_redis_write() {
    let redis = transport_test_redis::Redis::new().await;
    let db = redis.store().await;
    let session = db.begin(1).await.unwrap();
    let [raw] = db.fields([HEADER.into()]).await.unwrap();
    let header = session.header(&raw).unwrap();
    let policy = ExecdExecutionPolicy {
        revision: 1,
        operator: "test".into(),
        reason: "CAS deadline".into(),
        ..Default::default()
    };
    for (until, accepted) in [(1, false), (collection::now().unwrap() + 60, true)] {
        let wrote = db
            .object_cas_checked(
                &header,
                Some((FIELD, None, encode(&policy).unwrap())),
                None,
                &[("@valid-until".into(), Some(until.to_string()))],
            )
            .await
            .unwrap();
        assert_eq!(wrote, accepted);
        assert_eq!(
            session.execd_policy(None).await.unwrap().is_some(),
            accepted
        );
    }
}
