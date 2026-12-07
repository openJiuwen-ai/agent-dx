//! Process membership leases; independent of AgentBinding cache TTL and Environment lifecycle.
use crate::{Error, Result};
use adx_agent_core::discovery::{ActivatorEndpoint, MemberCondition};
use adx_agent_store::discovery::RedisRegistry;
use serde::Deserialize;
use std::sync::Arc;
use std::time::Duration;

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RegistrationConfig {
    #[serde(default)]
    pub instance_id: String,
    #[serde(default)]
    pub instance_id_env: Option<String>,
    #[serde(default)]
    pub advertise_url: String,
    #[serde(default)]
    pub advertise_ip_env: Option<String>,
    #[serde(default)]
    pub advertise_port: Option<u16>,
    #[serde(default)]
    pub advertise_scheme: Option<String>,
    #[serde(default = "lease_seconds")]
    pub lease_seconds: u64,
    #[serde(default = "heartbeat_seconds")]
    pub heartbeat_seconds: u64,
    /// Process-stable lease identity, set programmatically by the owning
    /// process (not a configuration-file field): initialization retries
    /// then renew their own lease instead of colliding with it as a
    /// Conflict, which callers treat as fatal.
    #[serde(skip)]
    pub incarnation: Option<String>,
}
fn lease_seconds() -> u64 {
    15
}
fn heartbeat_seconds() -> u64 {
    5
}

impl RegistrationConfig {
    /// Resolves optional Downward-API environment variables (`instance_id_env`, `advertise_ip_env`).
    pub fn resolve(&mut self, default_port: u16) -> Result<()> {
        self.resolve_with(default_port, |var| std::env::var(var))
    }

    fn resolve_with<F>(&mut self, default_port: u16, mut lookup: F) -> Result<()>
    where
        F: FnMut(&str) -> std::result::Result<String, std::env::VarError>,
    {
        if let Some(var) = self.instance_id_env.as_deref() {
            if !self.instance_id.is_empty() {
                return Err(Error::Invalid(
                    "configure either registration.instance_id or instance_id_env".into(),
                ));
            }
            self.instance_id = read_nonempty_env(var, "instance_id_env", &mut lookup)?;
        }
        if let Some(var) = self.advertise_ip_env.as_deref() {
            if !self.advertise_url.is_empty() {
                return Err(Error::Invalid(
                    "configure either registration.advertise_url or advertise_ip_env".into(),
                ));
            }
            let scheme = self.advertise_scheme.as_deref().unwrap_or("http");
            if !matches!(scheme, "http" | "https") {
                return Err(Error::Invalid(
                    "registration.advertise_scheme must be http or https".into(),
                ));
            }
            let port = self.advertise_port.unwrap_or(default_port);
            if port == 0 {
                return Err(Error::Invalid(
                    "registration.advertise_port must be positive".into(),
                ));
            }
            let raw_ip = read_nonempty_env(var, "advertise_ip_env", &mut lookup)?;
            let ip: std::net::IpAddr = raw_ip
                .trim()
                .parse()
                .map_err(|_| Error::Invalid(format!("invalid IP address in {var}: {raw_ip}")))?;
            self.advertise_url = match ip {
                std::net::IpAddr::V4(v4) => format!("{scheme}://{v4}:{port}"),
                std::net::IpAddr::V6(v6) => format!("{scheme}://[{v6}]:{port}"),
            };
        } else if self.advertise_port.is_some() || self.advertise_scheme.is_some() {
            return Err(Error::Invalid(
                "registration.advertise_port and advertise_scheme require advertise_ip_env".into(),
            ));
        }
        Ok(())
    }
}

fn read_nonempty_env<F>(name: &str, label: &str, lookup: &mut F) -> Result<String>
where
    F: FnMut(&str) -> std::result::Result<String, std::env::VarError>,
{
    if name.is_empty()
        || !(name.as_bytes()[0].is_ascii_alphabetic() || name.as_bytes()[0] == b'_')
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
    {
        return Err(Error::Invalid(format!(
            "invalid {label} environment variable: {name}"
        )));
    }
    match lookup(name) {
        Ok(value) if !value.trim().is_empty() => Ok(value.trim().to_owned()),
        Ok(_) | Err(std::env::VarError::NotPresent) => Err(Error::Invalid(format!(
            "registration environment variable is not set: {name}"
        ))),
        Err(std::env::VarError::NotUnicode(_)) => Err(Error::Invalid(format!(
            "registration environment variable is not UTF-8: {name}"
        ))),
    }
}

/// Source of the member condition written into every lease renewal. Lets the
/// owning process report its current ready/draining state without the lease
/// owning that state.
pub type ConditionSource = Arc<dyn Fn() -> MemberCondition + Send + Sync>;

pub struct RegistrationLease {
    registry: RedisRegistry,
    endpoint: ActivatorEndpoint,
    incarnation: String,
    condition: ConditionSource,
    task: Option<tokio::task::JoinHandle<()>>,
}
impl Drop for RegistrationLease {
    fn drop(&mut self) {
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}
impl RegistrationLease {
    /// Register after binding the listener. Reject invalid settings, duplicate live ids and
    /// unavailable Redis at startup; later renewal failures leave expiry to Redis server time.
    /// Every renewal (including the initial one) records the member condition
    /// reported by `condition`, so Gateway-side selection can filter
    /// not-ready/draining members.
    pub async fn start(
        registry: RedisRegistry,
        config: RegistrationConfig,
        allow_plaintext: bool,
        condition: ConditionSource,
    ) -> Result<Self> {
        if !(6..=300).contains(&config.lease_seconds)
            || config.heartbeat_seconds == 0
            || config.heartbeat_seconds > config.lease_seconds / 3
        {
            return Err(Error::Invalid(
                "registration requires lease_seconds 6..300 and heartbeat_seconds <= lease/3"
                    .into(),
            ));
        }
        let endpoint = ActivatorEndpoint {
            id: config.instance_id,
            url: config.advertise_url,
        };
        endpoint.validate(allow_plaintext).map_err(Error::Invalid)?;
        let incarnation = config
            .incarnation
            .clone()
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
        let lease = Duration::from_secs(config.lease_seconds);
        registry
            .renew(&endpoint, &incarnation, lease, condition())
            .await?;
        // Announce the new member so Ingress replicas re-read promptly instead
        // of waiting for the periodic refresh. Best-effort: periodic refresh is
        // the fallback if this is lost or the Ingress is an older version.
        if let Err(error) = registry.publish_changed().await {
            tracing::warn!(
                %error,
                instance_id = %endpoint.id,
                "Activator registration notify failed; periodic refresh will catch up"
            );
        }
        let heartbeat_registry = registry.clone();
        let heartbeat_endpoint = endpoint.clone();
        let heartbeat_incarnation = incarnation.clone();
        let heartbeat_condition = condition.clone();
        let heartbeat_seconds = Duration::from_secs(config.heartbeat_seconds);
        let task = tokio::spawn(async move {
            // The heartbeat wakes early when the reported condition flips
            // (ready turns on, draining begins): the flip is renewed — and
            // announced with publish_changed — within one 250ms poll
            // instead of a full heartbeat plus the peer's refresh cycle, so
            // a draining member becomes visible immediately, even if it exits
            // before the next scheduled renewal. Removal stays with explicit
            // shutdown()/lease expiry: a draining member must remain
            // observable, not vanish.
            let mut reported = heartbeat_condition();
            let mut next_beat = tokio::time::Instant::now() + heartbeat_seconds;
            loop {
                loop {
                    let now = tokio::time::Instant::now();
                    if now >= next_beat {
                        break;
                    }
                    let current = heartbeat_condition();
                    if current.ready != reported.ready || current.draining != reported.draining {
                        break;
                    }
                    tokio::time::sleep((next_beat - now).min(Duration::from_millis(250))).await;
                }
                let current = heartbeat_condition();
                if let Err(error) = heartbeat_registry
                    .renew(&heartbeat_endpoint, &heartbeat_incarnation, lease, current)
                    .await
                {
                    tracing::warn!(%error, instance_id = %heartbeat_endpoint.id, "Activator registration renewal failed");
                }
                if current.ready != reported.ready || current.draining != reported.draining {
                    if let Err(error) = heartbeat_registry.publish_changed().await {
                        tracing::warn!(
                            %error,
                            instance_id = %heartbeat_endpoint.id,
                            "Activator condition change notify failed; periodic refresh will catch up"
                        );
                    }
                }
                reported = current;
                next_beat = tokio::time::Instant::now() + heartbeat_seconds;
            }
        });
        Ok(Self {
            registry,
            endpoint,
            incarnation,
            condition,
            task: Some(task),
        })
    }
    /// Stop renewal before removing this incarnation so an in-flight renewal
    /// cannot resurrect it. Retry unregister within `budget` (the process
    /// shutdown timeout) so a transient Redis failure does not strand the
    /// member record for a full lease; on final failure the caller warns and
    /// continues, relying on lease expiry to remove the member.
    pub async fn shutdown(mut self, budget: Duration) -> Result<()> {
        if let Some(task) = self.task.take() {
            task.abort();
            let _ = task.await;
        }
        let deadline = tokio::time::Instant::now() + budget;
        let mut backoff = Duration::from_millis(200);
        loop {
            match self
                .registry
                .unregister(&self.endpoint.id, &self.incarnation)
                .await
            {
                Ok(()) => {
                    // Announce the removal so Ingress replicas stop selecting
                    // this instance promptly. Best-effort.
                    if let Err(error) = self.registry.publish_changed().await {
                        tracing::warn!(
                            %error,
                            instance_id = %self.endpoint.id,
                            "Activator unregister notify failed; periodic refresh will catch up"
                        );
                    }
                    return Ok(());
                }
                Err(error) => {
                    tracing::warn!(
                        %error,
                        instance_id = %self.endpoint.id,
                        "Activator unregister failed; retrying within shutdown budget"
                    );
                    let now = tokio::time::Instant::now();
                    let Some(remaining) = deadline.checked_duration_since(now) else {
                        return Err(error.into());
                    };
                    tokio::time::sleep(backoff.min(remaining)).await;
                    backoff = backoff.saturating_mul(2);
                }
            }
        }
    }
    /// The condition this lease currently reports. Test/observation hook.
    pub fn condition(&self) -> MemberCondition {
        (self.condition)()
    }
}

#[cfg(test)]
mod tests {
    use super::RegistrationConfig;

    fn fake_env<'a>(
        name: &'a str,
        ip: &'a str,
    ) -> impl FnMut(&str) -> Result<String, std::env::VarError> + 'a {
        move |key| match key {
            "ADX_ACT_REG_TEST_NAME" => Ok(name.to_owned()),
            "ADX_ACT_REG_TEST_IP" => Ok(ip.to_owned()),
            _ => Err(std::env::VarError::NotPresent),
        }
    }

    #[test]
    fn registration_config_resolves_pod_name_ipv4_and_ipv6() {
        let name_var = "ADX_ACT_REG_TEST_NAME";
        let ip_var = "ADX_ACT_REG_TEST_IP";
        let mut v4: RegistrationConfig = serde_json::from_str(&format!(
            r#"{{"instance_id_env":"{name_var}","advertise_ip_env":"{ip_var}","advertise_port":8091}}"#
        ))
        .unwrap();
        v4.resolve_with(8091, fake_env("activator-pod-0", "10.2.3.4"))
            .unwrap();
        assert_eq!(v4.instance_id, "activator-pod-0");
        assert_eq!(v4.advertise_url, "http://10.2.3.4:8091");

        let mut v6: RegistrationConfig = serde_json::from_str(&format!(
            r#"{{"instance_id_env":"{name_var}","advertise_ip_env":"{ip_var}","advertise_scheme":"https"}}"#
        ))
        .unwrap();
        v6.resolve_with(9443, fake_env("activator-pod-0", "fd00::1"))
            .unwrap();
        assert_eq!(v6.advertise_url, "https://[fd00::1]:9443");

        let mut conflict: RegistrationConfig = serde_json::from_str(&format!(
            r#"{{"instance_id":"fixed","instance_id_env":"{name_var}"}}"#
        ))
        .unwrap();
        assert!(conflict
            .resolve_with(8091, fake_env("activator-pod-0", "10.2.3.4"))
            .is_err());

        let mut bad_ip: RegistrationConfig = serde_json::from_str(&format!(
            r#"{{"instance_id_env":"{name_var}","advertise_ip_env":"{ip_var}"}}"#
        ))
        .unwrap();
        assert!(bad_ip
            .resolve_with(8091, fake_env("activator-pod-0", "not-an-ip"))
            .is_err());
    }
}
