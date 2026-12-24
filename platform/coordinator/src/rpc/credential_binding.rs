//! Credential-binding publication RPC. The Coordinator is the single
//! authority: it revalidates the tenant caller, enforces idempotent replays
//! before prechecks, runs the provider registration and reachability
//! prechecks, then appends an immutable artifact version.
use crate::auth::require_tenant;
use crate::storage::{PublishOutcome, Session};
use adx_core::access_control::CredentialBindingDefinition;
use adx_credential_provider::{precheck, ProviderRegistry};
use adx_protocol::{auth::Peers, control as pb, status};
use std::sync::Arc;
use tonic::{Request, Response, Status};

#[derive(Clone)]
pub struct CredentialBindingRpc {
    session: Session,
    peers: Peers,
    providers: Arc<ProviderRegistry>,
}

impl CredentialBindingRpc {
    pub fn new(session: Session, peers: Peers, providers: Arc<ProviderRegistry>) -> Self {
        Self {
            session,
            peers,
            providers,
        }
    }

    pub(super) async fn publish_credential_binding_inner(
        &self,
        request: Request<pb::PublishCredentialBindingRequest>,
    ) -> std::result::Result<Response<pb::PublishCredentialBindingResponse>, Status> {
        require_tenant(&self.peers, &request, request.get_ref().caller.as_ref())?;
        let inner = request.into_inner();
        let Some(caller) = inner.caller else {
            return Err(Status::permission_denied("tenant identity required"));
        };
        let Some(wire) = inner.definition else {
            return Err(Status::invalid_argument(
                "credential binding definition required",
            ));
        };
        let definition = CredentialBindingDefinition::try_from(wire).map_err(status)?;
        let tenant = caller.tenant_id.clone();

        // Idempotent replay first: a same-content hit never re-runs prechecks.
        // Current validity is always re-established by the runtime read, so
        // skipping the probe cannot mask a dead credential.
        if let Some(record) = self
            .session
            .credential_binding_record(&tenant, &definition.id)
            .await
            .map_err(status)?
        {
            if record
                .versions
                .get(&record.latest)
                .is_some_and(|latest| latest.definition == definition)
            {
                return Ok(Response::new(pb::PublishCredentialBindingResponse {
                    id: definition.id.clone(),
                    version: record.latest,
                    idempotent: true,
                }));
            }
        }

        // Registration precheck: only deployment-configured providers exist.
        let provider = self
            .providers
            .get(&definition.credential_ref.provider)
            .ok_or_else(|| {
                Status::unimplemented(format!(
                    "credential provider is not registered: {}",
                    definition.credential_ref.provider
                ))
            })?;
        // Reachability precheck: metadata only, never a secret value.
        let metadata = provider
            .describe(&definition.credential_ref)
            .await
            .map_err(status)?;
        precheck(&metadata).map_err(status)?;

        // Admission decides the authority; storage appends atomically under
        // compare-and-set, so replayed requests stay safe under concurrency.
        match self
            .session
            .append_credential_binding_version(&tenant, &definition, &caller.tenant_id)
            .await
            .map_err(status)?
        {
            PublishOutcome::Created(version) => {
                Ok(Response::new(pb::PublishCredentialBindingResponse {
                    id: definition.id,
                    version,
                    idempotent: false,
                }))
            }
            PublishOutcome::Idempotent(version) => {
                Ok(Response::new(pb::PublishCredentialBindingResponse {
                    id: definition.id,
                    version,
                    idempotent: true,
                }))
            }
        }
    }
}

#[tonic::async_trait]
impl pb::access_control_service_server::AccessControlService for CredentialBindingRpc {
    async fn publish_credential_binding(
        &self,
        request: Request<pb::PublishCredentialBindingRequest>,
    ) -> std::result::Result<Response<pb::PublishCredentialBindingResponse>, Status> {
        self.publish_credential_binding_inner(request).await
    }

    async fn publish_policy(
        &self,
        _request: Request<pb::PublishPolicyRequest>,
    ) -> std::result::Result<Response<pb::PublishPolicyResponse>, Status> {
        Err(Status::unimplemented(
            "policy publishing is not configured on this deployment",
        ))
    }

    async fn grant_access(
        &self,
        _request: Request<pb::GrantAccessRequest>,
    ) -> std::result::Result<Response<pb::AccessUpdateResponse>, Status> {
        Err(Status::unimplemented(
            "dynamic access grants are not configured on this deployment",
        ))
    }

    async fn revoke_access(
        &self,
        _request: Request<pb::RevokeAccessRequest>,
    ) -> std::result::Result<Response<pb::AccessUpdateResponse>, Status> {
        Err(Status::unimplemented(
            "dynamic access revocation is not configured on this deployment",
        ))
    }

    async fn get_environment_access(
        &self,
        _request: Request<pb::GetEnvironmentAccessRequest>,
    ) -> std::result::Result<Response<pb::EnvironmentAccessView>, Status> {
        Err(Status::unimplemented(
            "environment access management is not configured on this deployment",
        ))
    }

    type WatchAccessConfigStream =
        tokio_stream::wrappers::ReceiverStream<std::result::Result<pb::AccessConfigFrame, Status>>;

    async fn watch_access_config(
        &self,
        _request: Request<pb::WatchAccessConfigRequest>,
    ) -> std::result::Result<Response<Self::WatchAccessConfigStream>, Status> {
        Err(Status::unimplemented(
            "node access distribution is not configured on this deployment",
        ))
    }

    async fn record_access_applied(
        &self,
        _request: Request<pb::RecordAccessAppliedRequest>,
    ) -> std::result::Result<Response<pb::RecordAccessAppliedResponse>, Status> {
        Err(Status::unimplemented(
            "access receipts are not configured on this deployment",
        ))
    }

    async fn get_access_update(
        &self,
        _request: Request<pb::GetAccessUpdateRequest>,
    ) -> std::result::Result<Response<pb::AccessUpdateObservation>, Status> {
        Err(Status::unimplemented(
            "access update observation is not configured on this deployment",
        ))
    }
}
