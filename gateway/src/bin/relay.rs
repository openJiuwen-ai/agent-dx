use adx_process::{resource::raise_nofile_soft_limit_from_env, shutdown_signal};
use data_plane_gateway::{config::RelayConfig, egress_host::EgressHost, node::RelayService};
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    adx_transport::install_crypto_provider();
    let _logging_guard =
        adx_observability::logging::init("relay", false).map_err(|e| e.to_string())?;
    let nofile_soft_limit = raise_nofile_soft_limit_from_env()?;
    tracing::info!(nofile_soft_limit, "Relay FD limit configured");
    let config = RelayConfig::from_env()?;
    let mut service = RelayService::bind(config.clone()).await?;
    // A relay configured with the Egress front door hosts the node's
    // Egress data plane; without it the process relays only.
    if let Some(egress) = EgressHost::standalone(config.activity_uds_dir.as_deref())? {
        service = service.with_egress(EgressHost::bind(egress).await?);
    }
    service
        .serve(async {
            let _ = shutdown_signal().await;
        })
        .await
}
