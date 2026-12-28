//! Redis leases for Activator membership, separate from Template/AgentBinding records.
use crate::{Error, RedisRepository, Result};
use adx_agent_core::discovery::{ActivatorEndpoint, Member, MemberCondition};
use serde::{Deserialize, Serialize};
use std::time::Duration;
use tokio_stream::StreamExt;

const REGISTRY: &str = r#"
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
if ARGV[1] == 'list' then
  local ids = redis.call('ZRANGEBYSCORE', KEYS[1], '(' .. now, '+inf')
  local result = {}
  for _, id in ipairs(ids) do
    local record = redis.call('HGET', KEYS[2], id)
    table.insert(result, id)
    table.insert(result, record or '')
  end
  return result
end
local id = ARGV[2]
local current = redis.call('HGET', KEYS[2], id)
if ARGV[1] == 'remove' then
  if current and cjson.decode(current).incarnation == ARGV[3] then
    redis.call('HDEL', KEYS[2], id)
    redis.call('ZREM', KEYS[1], id)
  end
  return 1
end
local expiry = tonumber(redis.call('ZSCORE', KEYS[1], id) or '0')
if expiry > now and current and cjson.decode(current).incarnation ~= ARGV[3] then return 0 end
local expired = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now)
for _, old in ipairs(expired) do redis.call('HDEL', KEYS[2], old) end
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now)
if not redis.call('ZSCORE', KEYS[1], id) and redis.call('ZCARD', KEYS[1]) >= 4096 then return -1 end
redis.call('HSET', KEYS[2], id, ARGV[5])
redis.call('ZADD', KEYS[1], now + tonumber(ARGV[4]), id)
return 1
"#;

#[derive(Serialize, Deserialize)]
struct Registration {
    endpoint: ActivatorEndpoint,
    incarnation: String,
    /// Absent in records written by older Activators; defaults to
    /// ready-and-not-draining so mixed versions interoperate.
    #[serde(default)]
    condition: MemberCondition,
}
#[derive(Clone)]
pub struct RedisRegistry {
    store: RedisRepository,
    leases: String,
    records: String,
    events: String,
}
impl RedisRegistry {
    /// Validate settings without connecting. Discovery failures must not block warm traffic.
    pub fn new(url: &str, namespace: &str, timeout: Duration) -> Result<Self> {
        Ok(Self {
            store: RedisRepository::lazy(url, namespace, timeout, 1)?,
            leases: format!("adx:v2:{namespace}:activators:leases"),
            records: format!("adx:v2:{namespace}:activators:records"),
            events: format!("adx:v2:{namespace}:activators:events"),
        })
    }
    fn command(&self, operation: &str) -> redis::Cmd {
        let mut command = redis::cmd("EVAL");
        command
            .arg(REGISTRY)
            .arg(2)
            .arg(&self.leases)
            .arg(&self.records)
            .arg(operation);
        command
    }
    /// Server-time leases avoid depending on Gateway/Activator clock agreement.
    /// A live instance with the same id and another incarnation returns Conflict.
    /// The record carries the member's current condition so Gateway-side
    /// selection can filter not-ready/draining members.
    pub async fn renew(
        &self,
        endpoint: &ActivatorEndpoint,
        incarnation: &str,
        lease: Duration,
        condition: MemberCondition,
    ) -> Result<()> {
        endpoint.validate(true).map_err(Error::Invalid)?;
        if incarnation.is_empty()
            || incarnation.len() > 128
            || !(100..=300_000).contains(&lease.as_millis())
        {
            return Err(Error::Invalid(
                "invalid Activator incarnation or lease (100..300000 ms)".into(),
            ));
        }
        let value = serde_json::to_string(&Registration {
            endpoint: endpoint.clone(),
            incarnation: incarnation.into(),
            condition,
        })
        .map_err(|e| Error::Invalid(e.to_string()))?;
        let mut command = self.command("renew");
        command
            .arg(&endpoint.id)
            .arg(incarnation)
            .arg(
                u64::try_from(lease.as_millis())
                    .map_err(|_| Error::Invalid("lease overflow".into()))?,
            )
            .arg(value);
        match self.store.execute::<i64>(command, true).await? {
            1 => Ok(()),
            0 => Err(Error::Conflict(
                "Activator instance id already registered".into(),
            )),
            _ => Err(Error::Unavailable(
                "Activator registry capacity reached".into(),
            )),
        }
    }
    /// Only this process incarnation may remove its registration.
    pub async fn unregister(&self, id: &str, incarnation: &str) -> Result<()> {
        let mut command = self.command("remove");
        command.arg(id).arg(incarnation);
        let _: i64 = self.store.execute(command, true).await?;
        Ok(())
    }
    /// Return only unexpired members with their condition. An empty successful
    /// snapshot is authoritative.
    pub async fn members(&self) -> Result<Vec<Member>> {
        let values: Vec<(Vec<u8>, Vec<u8>)> =
            self.store.execute(self.command("list"), false).await?;
        let mut members = Vec::with_capacity(values.len());
        for (id, value) in values {
            let Ok(registration) = adx_agent_core::compat::from_slice::<Registration>(&value)
            else {
                tracing::warn!("Skipping missing or malformed Activator registration");
                continue;
            };
            if registration.endpoint.id.as_bytes() != id
                || registration.endpoint.validate(true).is_err()
                || registration.incarnation.is_empty()
                || registration.incarnation.len() > 128
            {
                tracing::warn!("Skipping invalid Activator registration endpoint");
                continue;
            }
            members.push(Member {
                endpoint: registration.endpoint,
                condition: registration.condition,
            });
        }
        Ok(members)
    }

    /// Best-effort notification that this member's registration changed. Called
    /// only on initial register and on successful unregister, never on every
    /// lease renewal. A lost notification is harmless: periodic refresh is the
    /// fallback. Returns an error (for caller logging) on publish failure.
    pub async fn publish_changed(&self) -> Result<()> {
        let mut command = redis::cmd("PUBLISH");
        command.arg(&self.events).arg("changed");
        let _: i64 = self.store.execute(command, false).await?;
        Ok(())
    }

    /// Subscribe to membership-change notifications. Returns a receiver that
    /// yields `()` whenever a notification arrives OR whenever the
    /// subscription (re)connects (so changes missed while disconnected are
    /// caught up). A background task owns the pub/sub connection; dropping
    /// the receiver cancels it. Callers must keep a periodic refresh as a
    /// fallback for lost notifications and older Activators that do not publish.
    pub fn events(&self) -> tokio::sync::mpsc::Receiver<()> {
        let (tx, rx) = tokio::sync::mpsc::channel(16);
        let registry = self.clone();
        tokio::spawn(async move {
            loop {
                // The re-read signal is emitted by run_subscription once the
                // subscription is established, so changes missed while
                // disconnected are caught up — a signal sent before the
                // subscription exists could itself be missed.
                if let Err(error) = registry.run_subscription(tx.clone()).await {
                    let _ = error; // reconnect; periodic refresh covers the gap.
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        });
        rx
    }

    async fn run_subscription(&self, tx: tokio::sync::mpsc::Sender<()>) -> Result<()> {
        // Bound the connection and the subscribe: a half-open Redis
        // connection must not park the subscription task forever; the
        // callers' periodic refresh is the fallback while it reconnects.
        let mut pubsub = tokio::time::timeout(Duration::from_secs(3), self.store.pubsub())
            .await
            .map_err(|_| Error::Unavailable("Activator events connection timed out".into()))??;
        tokio::time::timeout(
            Duration::from_secs(3),
            pubsub.subscribe(self.events.as_str()),
        )
        .await
        .map_err(|_| Error::Unavailable("Activator events subscribe timed out".into()))?
        .map_err(|_| Error::Unavailable("Activator events subscribe failed".into()))?;
        // Connected and subscribed: the first re-read catches up everything
        // missed before this point.
        if tx.send(()).await.is_err() {
            return Ok(());
        }
        let mut stream = pubsub.on_message();
        loop {
            tokio::select! {
                message = stream.next() => {
                    if message.is_none() || tx.send(()).await.is_err() {
                        return Ok(());
                    }
                }
                // The receiver is gone: stop instead of leaking the task
                // and its pub/sub connection until the next message.
                _ = tx.closed() => return Ok(()),
            }
        }
    }
}
