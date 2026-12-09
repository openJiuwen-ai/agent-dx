use adx_agent_gateway::{
    agent_api::{AgentApi, AgentConfig},
    ssh::{SshConfig, SshListener},
    AgentExtension,
};
use adx_process::{resource::raise_nofile_soft_limit_from_env, shutdown_signal};
use data_plane_gateway::{
    config::IngressConfig,
    ingress::{coordinator_routes::ControlConfig, IngressService},
};
use std::sync::Arc;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    adx_transport::install_crypto_provider();
    let _logging_guard = adx_observability::logging::init("run-ingress", true)?;
    let nofile_soft_limit = raise_nofile_soft_limit_from_env()?;
    tracing::info!(nofile_soft_limit, "Agent Ingress FD limit configured");
    let control_path = std::env::var("ADX_INGRESS_CONTROL_CONFIG")
        .map_err(|_| "ADX_INGRESS_CONTROL_CONFIG is required")?;
    let control: ControlConfig = serde_json::from_slice(&std::fs::read(control_path)?)?;
    let agent_path =
        std::env::var("ADX_AGENT_CONFIG").map_err(|_| "ADX_AGENT_CONFIG is required")?;
    let agent_config: AgentConfig = serde_json::from_slice(&std::fs::read(agent_path)?)
        .map_err(|_| "invalid Agent configuration")?;
    let agent_api = Arc::new(AgentApi::new(agent_config).map_err(local_error)?);
    let mut extension = AgentExtension::new(agent_api.clone());
    match std::env::var("ADX_RUN_ROUTE_PROBE_TOKEN") {
        Ok(token) => extension = extension.with_route_probe(&token).map_err(local_error)?,
        Err(std::env::VarError::NotPresent) => {}
        Err(error) => return Err(local_error(error)),
    }
    match std::env::var("ADX_RUN_POOL_OPERATOR_TOKEN") {
        Ok(token) => extension = extension.with_pool_operator(&token).map_err(local_error)?,
        Err(std::env::VarError::NotPresent) => {}
        Err(error) => return Err(local_error(error)),
    }
    let service_only = match std::env::var("ADX_RUN_SERVICE_ONLY").as_deref() {
        Ok("true") => true,
        Ok("false") | Err(std::env::VarError::NotPresent) => false,
        _ => return Err("ADX_RUN_SERVICE_ONLY must be true or false".into()),
    };
    if service_only {
        if std::env::var_os("ADX_SSH_CONFIG").is_some() {
            return Err("shared service listener cannot enable SSH".into());
        }
        extension = extension.service_only();
    }
    let extension = Arc::new(extension);
    let mut service =
        IngressService::bind_with_extension(IngressConfig::from_env()?, control, extension)
            .await
            .map_err(local_error)?;
    if let Ok(ssh_path) = std::env::var("ADX_SSH_CONFIG") {
        let ssh_config: SshConfig = serde_json::from_slice(&std::fs::read(ssh_path)?)
            .map_err(|_| "invalid SSH configuration")?;
        let ssh = SshListener::bind(ssh_config, service.gateway(), Some(agent_api))
            .await
            .map_err(local_error)?;
        service.add_listener(move |shutdown| async move {
            ssh.serve(shutdown)
                .await
                .map_err(|error| Box::new(error) as Box<dyn std::error::Error + Send + Sync>)
        });
    }
    service
        .serve(async {
            if let Err(error) = shutdown_signal().await {
                tracing::warn!(%error, "Agent Ingress shutdown signal failed");
            }
        })
        .await
        .map_err(local_error)
}

fn local_error(error: impl std::fmt::Display) -> Box<dyn std::error::Error> {
    std::io::Error::other(error.to_string()).into()
}
