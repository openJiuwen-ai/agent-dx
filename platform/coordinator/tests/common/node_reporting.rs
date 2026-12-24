//! Drive the production reporter alongside one authority cycle in RPC fixtures.
use adx_protocol::control as pb;
use adxlet::{
    node_reconciliation::{reconcile_node, NodeReporting},
    Adxlet,
};
use std::time::Duration;
use tonic::Status;

pub async fn reconcile(
    client: &mut pb::coordinator_service_client::CoordinatorServiceClient<
        adx_transport::rpc::RpcChannel,
    >,
    registration: &mut pb::RegisterNodeRequest,
    manager: &Adxlet,
    timeout: Duration,
    period: Duration,
) -> Result<(), Status> {
    let (mut reporting, task) = NodeReporting::new(
        manager.clone(),
        client.clone(),
        registration.clone(),
        timeout,
        period,
    )
    .map_err(adx_protocol::status)?;
    let result = tokio::select! {
        result = reconcile_node(client, &mut reporting, manager, None, timeout, period) => result,
        result = task.run(|_| {}) => { result?; Err(Status::unavailable("reporting task exited")) },
    };
    *registration = reporting.state().registration;
    result
}
