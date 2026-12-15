//! Refresh the execution policy over the established registration channel.
use adx_core::{EnvironmentSpec, Error, Result};
use adx_protocol::control::ExecdExecutionPolicy;
use std::{sync::RwLock, time::Duration};
use tokio::time::Instant;

#[derive(Default)]
pub(crate) struct Gate(RwLock<Option<(ExecdExecutionPolicy, Instant)>>);

impl Gate {
    pub(crate) fn update(&self, policy: ExecdExecutionPolicy, ttl: Duration) -> Result<()> {
        let mut current = self.0.write().map_err(|_| Error::Conflict)?;
        if policy.revision == 0
            || current.as_ref().is_some_and(|(old, _)| {
                old.revision > policy.revision
                    || (old.revision == policy.revision && old != &policy)
            })
        {
            return Err(Error::Conflict);
        }
        let deadline = Instant::now().checked_add(ttl).ok_or(Error::Conflict)?;
        *current = Some((policy, deadline));
        Ok(())
    }

    pub(crate) fn admit(&self, spec: &EnvironmentSpec, restoring: bool) -> Result<()> {
        if let Some(digest) = spec.execd_bind().and_then(|b| b.execd_digest()) {
            self.check(digest, restoring)?;
        }
        Ok(())
    }

    pub(crate) fn check(&self, digest: &str, restoring: bool) -> Result<u64> {
        let current = self.0.read().map_err(|_| Error::Conflict)?;
        let Some((policy, deadline)) = current.as_ref() else {
            return Ok(0);
        };
        if Instant::now() >= *deadline {
            return Err(Error::Unavailable("Execd policy expired".into()));
        }
        policy.check_execution(digest, restoring)?;
        Ok(policy.revision)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn policy_expiry_and_revocation_apply_before_execution() {
        let gate = Gate::default();
        let digest = "a".repeat(64);
        let mut policy = ExecdExecutionPolicy {
            revision: 1,
            restore_only: vec![digest.clone()],
            ..Default::default()
        };
        let ttl = Duration::from_secs(15);
        gate.update(policy.clone(), ttl).unwrap();
        assert!(gate.check(&digest, false).is_err());
        assert_eq!(gate.check(&digest, true).unwrap(), 1);
        tokio::time::advance(ttl).await;
        assert!(matches!(
            gate.check(&digest, true),
            Err(Error::Unavailable(_))
        ));
        gate.update(policy.clone(), ttl).unwrap();
        assert!(gate.check(&digest, true).is_ok());
        let old = policy.clone();
        policy.revision += 1;
        policy.denied = std::mem::take(&mut policy.restore_only);
        gate.update(policy, ttl).unwrap();
        assert!(gate.update(old, ttl).is_err());
        assert!(gate.check(&digest, true).is_err());
        assert!(gate.check(&digest, false).is_err());
        assert!(gate.check(&"c".repeat(64), false).is_ok());
    }
}
