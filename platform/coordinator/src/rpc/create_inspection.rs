//! Share the authoritative Redis exchange across creates that are ready together.
use super::*;
use crate::storage::{CreateIdentity, CreateInspection};
use tokio::sync::Semaphore;

const QUEUE_CAPACITY: usize = 1_024;
const MAX_BATCH: usize = 32;
const MAX_IN_FLIGHT: usize = 4;

pub(super) struct Inspections(mpsc::Sender<Pending>);

struct Pending {
    tenant: String,
    request: String,
    environment: String,
    allocation_owner: Option<String>,
    cached_absence: bool,
    reply: oneshot::Sender<Result<CreateInspection>>,
}

impl Inspections {
    pub(super) fn start(session: Session) -> Self {
        let (sender, mut receiver) = mpsc::channel::<Pending>(QUEUE_CAPACITY);
        tokio::spawn(async move {
            let slots = Arc::new(Semaphore::new(MAX_IN_FLIGHT));
            while let Some(first) = receiver.recv().await {
                let Ok(slot) = Arc::clone(&slots).acquire_owned().await else {
                    break;
                };
                let mut batch = Vec::with_capacity(MAX_BATCH);
                batch.push(first);
                while batch.len() < MAX_BATCH {
                    let Ok(request) = receiver.try_recv() else {
                        break;
                    };
                    batch.push(request);
                }
                batch.retain(|request| !request.reply.is_closed());
                if batch.is_empty() {
                    continue;
                }
                let session = session.clone();
                tokio::spawn(async move {
                    let _slot = slot;
                    inspect_batch(session, batch).await;
                });
            }
        });
        Self(sender)
    }

    pub(super) async fn inspect(
        &self,
        tenant: &str,
        request: &str,
        environment: &str,
        allocation_owner: Option<&str>,
        cached_absence: bool,
    ) -> Result<CreateInspection> {
        let (reply, result) = oneshot::channel();
        self.0
            .send(Pending {
                tenant: tenant.into(),
                request: request.into(),
                environment: environment.into(),
                allocation_owner: allocation_owner.map(str::to_owned),
                cached_absence,
                reply,
            })
            .await
            .map_err(|_| Error::Unavailable("central create inspection queue closed".into()))?;
        result
            .await
            .map_err(|_| Error::Unavailable("central create inspection batch stopped".into()))?
    }
}

impl CoordinatorRpc {
    /// The caller owns both public identity guards and the publication guard.
    /// A retained Request-ID receipt must never be inferred absent from an
    /// Environment miss alone. Recovery, pending creates and uncertain receipt
    /// history retain the authoritative inspection path.
    pub(super) fn ordinary_create_known_missing(
        &self,
        raw: &pb::EnvironmentSpec,
        request: &str,
    ) -> bool {
        let Ok(spec): Result<EnvironmentSpec> = raw.clone().try_into() else {
            // Replay precedes validation, including retries whose old inputs
            // no longer normalize. Do not change that ordering on a cache miss.
            return false;
        };
        if spec.allocation_owner.is_some()
            || spec.snapshot_id.is_some()
            || crate::storage::has_volumes(&spec)
            || spec.run_policy.is_some()
            || spec.envd.is_some()
            || spec.compatibility.is_some()
            || !spec.execution.mounts.is_empty()
            || spec.execution.process.is_some()
            || spec.execution.readiness_probe.is_some()
            || spec.execution.healthcheck_probe.is_some()
        {
            return false;
        }
        let lifecycle = &self.0.lifecycle;
        let version = lifecycle.version();
        version.is_multiple_of(2)
            && !lifecycle.environments.contains_key(&raw.id)
            && !lifecycle.requests.contains_key(&raw.id)
            && self
                .0
                .session
                .cached_create_inspection_absence(&raw.id, &raw.tenant_id, request)
            && lifecycle.version() == version
    }
}

async fn inspect_batch(session: Session, batch: Vec<Pending>) {
    let identities: Vec<_> = batch
        .iter()
        .map(|request| CreateIdentity {
            tenant: &request.tenant,
            request: &request.request,
            environment: &request.environment,
            allocation_owner: request.allocation_owner.as_deref(),
            cached_absence: request.cached_absence,
        })
        .collect();
    match session.inspect_create_batch(&identities).await {
        Ok(results) => {
            for (request, result) in batch.into_iter().zip(results) {
                let _ = request.reply.send(result);
            }
        }
        Err(error) => {
            for request in batch {
                let _ = request.reply.send(Err(error.clone()));
            }
        }
    }
}
