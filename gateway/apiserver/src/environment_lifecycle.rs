//! Direct, tenant-authenticated allocation-observation RPC adapter.
use crate::environment_service::EnvironmentService;
use adx_core::environment_lifecycle::{Availability, EnvironmentLifecycle, ObservationOperation};
use adx_protocol::control as pb;
use tonic::Status;

impl EnvironmentService {
    pub(crate) async fn observe_environment(
        &self,
        id: &str,
        owner: &str,
        operation: ObservationOperation,
        allow_pending: bool,
        caller: &pb::CallerContext,
    ) -> Result<EnvironmentLifecycle, Status> {
        let mut client = pb::coordinator_service_client::CoordinatorServiceClient::new(
            self.clients.coordinator().await?,
        );
        let operation = match operation {
            ObservationOperation::Query => 0,
            ObservationOperation::Retain => 1,
            ObservationOperation::Release => 2,
        };
        let view = self
            .clients
            .rpc(
                "apiserver.observe_environment",
                client.observe_environment(adx_observability::trace::inject(
                    pb::ObserveEnvironmentRequest {
                        environment_id: id.into(),
                        caller: Some(caller.clone()),
                        owner: owner.into(),
                        operation,
                        allow_pending,
                    },
                )),
            )
            .await?;
        if view.tenant_id != caller.tenant_id || view.environment_id != id {
            return Err(Status::data_loss(
                "Environment observation identity mismatch",
            ));
        }
        let availability = match view.availability {
            0 => Availability::Pending,
            1 => Availability::Live,
            2 => Availability::Retired,
            3 => Availability::Retiring,
            _ => return Err(Status::data_loss("invalid Environment availability")),
        };
        Ok(EnvironmentLifecycle {
            tenant_id: view.tenant_id,
            environment_id: view.environment_id,
            availability,
            generation: view.generation,
            revision: view.revision,
            pause_retention_expired: view.pause_retention_expired,
        })
    }
}
