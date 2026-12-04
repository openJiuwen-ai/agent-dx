//! A Redis transport lease has a server-side identity. A replacement must fence
//! that identity before publication repair can read through the new connection.
use super::*;
use redis::{aio::MultiplexedConnection, FromRedisValue};
use std::{num::NonZeroU64, sync::atomic::AtomicBool};

pub(super) struct Lease {
    connection: MultiplexedConnection,
    server_id: String,
    client_id: NonZeroU64,
    failed: AtomicBool,
}

pub(super) struct CreateInspectionFacts {
    pub(super) control: Vec<Option<String>>,
    pub(super) receipts: Vec<Result<Option<String>>>,
    pub(super) retired: Vec<Result<Option<String>>>,
    pub(super) observations: Vec<Result<Option<String>>>,
}

enum Operation {
    Command(redis::Cmd),
    ReadPipeline(redis::Pipeline),
}

struct Request {
    lease: Arc<Lease>,
    completed: bool,
}
impl Drop for Request {
    fn drop(&mut self) {
        // Cancellation can leave a queued mutation behind just like a timeout.
        // The next caller must fence it before reading an authoritative result.
        if !self.completed {
            self.lease.failed.store(true, Ordering::Release);
        }
    }
}

fn unavailable() -> Error {
    Error::Unavailable("Redis operation unavailable or timed out".into())
}

impl RedisStore {
    async fn open_lease(&self) -> Result<Lease> {
        let config = redis::AsyncConnectionConfig::new()
            .set_connection_timeout(None)
            .set_response_timeout(None);
        let mut connection = self
            .connection
            .client
            .get_multiplexed_async_connection_with_config(&config)
            .await
            .map_err(|_| unavailable())?;
        let client_id: u64 = redis::cmd("CLIENT")
            .arg("ID")
            .query_async(&mut connection)
            .await
            .map_err(|_| unavailable())?;
        // Reject malformed identities before targeting a connection for recovery.
        let client_id = NonZeroU64::new(client_id).ok_or_else(unavailable)?;
        let server: redis::InfoDict = redis::cmd("INFO")
            .arg("SERVER")
            .query_async(&mut connection)
            .await
            .map_err(|_| unavailable())?;
        let server_id = server
            .get::<String>("run_id")
            .filter(|id| !id.is_empty())
            .ok_or_else(unavailable)?;
        Ok(Lease {
            connection,
            server_id,
            client_id,
            failed: AtomicBool::new(false),
        })
    }

    pub(super) fn healthy_transport_generation(&self) -> Option<u64> {
        let current = self.connection.current.try_read().ok()?;
        let lease = current.as_ref()?;
        (!lease.failed.load(Ordering::Acquire))
            .then(|| self.connection.transport_generation.load(Ordering::Acquire))
    }

    pub(super) fn transport_invalidated(&self, generation: u64) -> bool {
        if self.connection.transport_generation.load(Ordering::Acquire) != generation {
            return true;
        }
        let Ok(current) = self.connection.current.try_read() else {
            // Contention alone is not evidence of a failed transport.
            return false;
        };
        self.connection.transport_generation.load(Ordering::Acquire) != generation
            || current
                .as_ref()
                .is_some_and(|lease| lease.failed.load(Ordering::Acquire))
    }

    fn current_lease(&self) -> Result<Option<Arc<Lease>>> {
        let current = self.connection.current.read().map_err(|_| unavailable())?;
        Ok(current
            .as_ref()
            .filter(|lease| !lease.failed.load(Ordering::Acquire))
            .cloned())
    }

    async fn lease(&self) -> Result<Arc<Lease>> {
        if let Some(lease) = self.current_lease()? {
            return Ok(lease);
        }
        let _replacement = self.connection.replacement.lock().await;
        if let Some(lease) = self.current_lease()? {
            return Ok(lease);
        }
        let previous = self
            .connection
            .current
            .read()
            .map_err(|_| unavailable())?
            .clone();
        let mut next = self.open_lease().await?;
        if let Some(previous) = &previous {
            if previous.server_id == next.server_id {
                if previous.client_id == next.client_id {
                    return Err(unavailable());
                }
                // CLIENT KILL executes on the same Redis event loop as EVAL.
                // Once acknowledged, an old command has either already applied
                // or cannot execute later. This also fences commands queued in
                // the old client's driver or delayed before reaching Redis.
                // A zero result means that exact client is already gone.
                let _: u64 = redis::cmd("CLIENT")
                    .arg("KILL")
                    .arg("ID")
                    .arg(previous.client_id.get())
                    .query_async(&mut next.connection)
                    .await
                    .map_err(|_| unavailable())?;
            }
            // A Redis restart changes run_id and destroys its old clients. Never
            // use an ID from that process to kill a client of the new process.
        }
        let next = Arc::new(next);
        let retired = {
            let mut current = self.connection.current.write().map_err(|_| unavailable())?;
            if previous.is_some() {
                // Reconnection does not revalidate in-memory inventories. Publish
                // the new transport and its invalidation generation together.
                self.connection
                    .transport_generation
                    .fetch_update(Ordering::AcqRel, Ordering::Acquire, |generation| {
                        generation.checked_add(1)
                    })
                    .map_err(|_| unavailable())?;
            }
            current.replace(next.clone())
        };
        drop(retired);
        Ok(next)
    }

    pub(super) async fn query<T: FromRedisValue>(&self, cmd: redis::Cmd) -> Result<T> {
        let retry_read = matches!(
            cmd.args_iter().next(),
            Some(redis::Arg::Simple(
                b"GET" | b"HGET" | b"HMGET" | b"HGETALL" | b"HKEYS" | b"HVALS" | b"PING"
            ))
        );
        self.exchange(&Operation::Command(cmd), retry_read).await
    }

    pub(super) async fn request_receipt_facts(
        &self,
        receipt_key: &str,
    ) -> Result<(Option<String>, Option<String>)> {
        // The receipt and the epoch header must come from the same Redis view.
        let mut pipeline = redis::pipe();
        pipeline.atomic();
        pipeline.cmd("HGET").arg(&self.key).arg(HEADER);
        pipeline.cmd("GET").arg(receipt_key);
        self.exchange(&Operation::ReadPipeline(pipeline), true)
            .await
    }

    pub(super) async fn create_inspection_facts(
        &self,
        identities: &[CreateIdentity<'_>],
        receipt_keys: &[String],
    ) -> Result<CreateInspectionFacts> {
        if identities.len() != receipt_keys.len() {
            return Err(unavailable());
        }
        let cached: Vec<_> = identities
            .iter()
            .map(|identity| identity.cached_absence && identity.allocation_owner.is_none())
            .collect();
        let fields: Vec<_> = identities
            .iter()
            .zip(&cached)
            .filter(|(_, cached)| !**cached)
            .map(|(identity, _)| format!("environment:{}", identity.environment))
            .collect();
        let mut pipeline = redis::pipe();
        pipeline.atomic().ignore_errors();
        pipeline.cmd("HMGET").arg(&self.key).arg(HEADER).arg(fields);
        pipeline
            .cmd("HMGET")
            .arg(format!("{}:retired-allocations", self.key))
            .arg(
                identities
                    .iter()
                    .map(|identity| identity.environment)
                    .collect::<Vec<_>>(),
            );
        // GET preserves wrong-type errors rather than treating them as misses.
        for (key, cached) in receipt_keys.iter().zip(&cached) {
            if !cached {
                pipeline.cmd("GET").arg(key);
            }
        }
        for identity in identities {
            pipeline
                .cmd("GET")
                .arg(self.observation_key(identity.environment));
        }
        let responses: Vec<redis::Value> = self
            .exchange(&Operation::ReadPipeline(pipeline), true)
            .await?;
        let mut responses = responses.into_iter();
        let control: Vec<Option<String>> =
            redis::from_redis_value(responses.next().ok_or_else(unavailable)?)
                .map_err(|_| unavailable())?;
        if control.len() != cached.iter().filter(|cached| !**cached).count() + 1 {
            return Err(unavailable());
        }
        let mut control = control.into_iter();
        let mut expanded_control = vec![control.next().flatten()];
        expanded_control.extend(cached.iter().map(|cached| {
            if *cached {
                None
            } else {
                control.next().flatten()
            }
        }));
        let retired = match redis::from_redis_value::<Vec<Option<String>>>(
            responses.next().ok_or_else(unavailable)?,
        ) {
            Ok(values) if values.len() == identities.len() => values.into_iter().map(Ok).collect(),
            _ => vec![Err(unavailable()); identities.len()],
        };
        let receipts = cached
            .iter()
            .map(|cached| {
                if *cached {
                    Ok(None)
                } else {
                    redis::from_redis_value(responses.next().ok_or_else(unavailable)?)
                        .map_err(|_| unavailable())
                }
            })
            .collect();
        let observations = responses
            .map(|value| redis::from_redis_value(value).map_err(|_| unavailable()))
            .collect();
        Ok(CreateInspectionFacts {
            control: expanded_control,
            receipts,
            retired,
            observations,
        })
    }

    pub(super) async fn environment_commit_facts(
        &self,
        field: &str,
    ) -> Result<([Option<String>; 2], Option<String>)> {
        let mut pipeline = redis::pipe();
        pipeline.cmd("HMGET").arg(&self.key).arg(HEADER).arg(field);
        pipeline
            .cmd("HGET")
            .arg(format!("{}:business", self.key))
            .arg(field);
        self.environment_facts(pipeline).await
    }

    async fn environment_facts(
        &self,
        pipeline: redis::Pipeline,
    ) -> Result<([Option<String>; 2], Option<String>)> {
        let (control, other): (Vec<Option<String>>, Option<String>) = self
            .exchange(&Operation::ReadPipeline(pipeline), true)
            .await?;
        let control = control.try_into().map_err(|_| unavailable())?;
        Ok((control, other))
    }

    async fn exchange<T: FromRedisValue>(
        &self,
        operation: &Operation,
        mut retry_read: bool,
    ) -> Result<T> {
        let operation = async {
            loop {
                let lease = self.lease().await?;
                let mut request = Request {
                    lease: lease.clone(),
                    completed: false,
                };
                let mut connection = lease.connection.clone();
                let result = match operation {
                    Operation::Command(cmd) => cmd.query_async(&mut connection).await,
                    Operation::ReadPipeline(pipe) => pipe.query_async(&mut connection).await,
                };
                request.completed = true;
                let dropped = result
                    .as_ref()
                    .is_err_and(|error: &redis::RedisError| error.is_connection_dropped());
                if dropped {
                    self.discard_connection(&lease).await;
                }
                if retry_read && dropped {
                    retry_read = false;
                    continue;
                }
                // Command rejection is a completed response, not transport loss.
                // Mutations are never replayed here, even after a timeout.
                return result.map_err(|_| unavailable());
            }
        };
        timeout(self.connection.timeout, operation)
            .await
            .map_err(|_| unavailable())?
    }

    pub(super) async fn discard_connection(&self, lease: &Arc<Lease>) {
        // Keep the failed lease's identity until replacement has fenced it.
        // A delayed failure on an older lease cannot retire its replacement.
        lease.failed.store(true, Ordering::Release);
    }
}
