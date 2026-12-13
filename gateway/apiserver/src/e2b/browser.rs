//! Cold-create a private browser using the node-owned runtime and an authorized Volume.
use super::{computer, CreateRequest, ValidationError};
use crate::{contract, http::Api};

use adx_core::envd::service_ingress_rules;
use adx_observability::trace;
use adx_protocol::control as pb;
use serde::Deserialize;
use serde_json::{json, Value};
use tonic::Status;

const PORT: u16 = 9222;
const PATH: &str = "/cdp";
pub(super) const CDP: (u16, &str) = (PORT, PATH);
pub(super) const TEMPLATE: &str = "adx-browser-v1";
const PROFILE_DIR: &str = "/var/lib/adx-browser";
const IMAGE_LABEL: &str = "adx.runtime.strict.browser-image";

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Deployment {
    image: String,
    #[serde(default = "adx_core::probes::default_init_timeout")]
    ready_timeout_seconds: u64,
}
impl Deployment {
    pub(super) fn validate(&self) -> Result<(), ValidationError> {
        if !self
            .image
            .rsplit_once("@sha256:")
            .is_some_and(|(name, digest)| {
                !name.is_empty()
                    && !name.contains('@')
                    && !name.chars().any(char::is_whitespace)
                    && digest.len() == 64
                    && digest.bytes().all(|b| b.is_ascii_hexdigit())
            })
            || !(1..=adx_core::probes::MAX_INIT_TIMEOUT_SECONDS)
                .contains(&self.ready_timeout_seconds)
        {
            return Err(ValidationError::invalid("browser requires a digest-pinned image and readyTimeoutSeconds between 1 and 86400"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct BrowserRequest {
    version: u16,
    profile: String,
    auth_mode: String,
}

impl BrowserRequest {
    pub(super) fn validate(&self) -> Result<(), ValidationError> {
        if self.version != 1 {
            return Err(ValidationError::unsupported(
                "unsupported browser endpoint version",
            ));
        }
        if self.auth_mode != "Token" {
            return Err(ValidationError::invalid("browser requires authMode=Token"));
        }
        adx_core::volumes::validate_volume_id(&self.profile)
            .map_err(|_| ValidationError::invalid("invalid browser profile volume ID"))
    }
}

pub(super) fn project_credentials(
    detail: &mut Value,
    record: &pb::EnvironmentRecord,
    compatibility: &pb::EnvironmentCompatibility,
    domain: &str,
) -> Result<(), Status> {
    let ws = compatibility
        .private_ws
        .first()
        .ok_or_else(|| Status::failed_precondition("private service missing"))?;
    if compatibility.private_ws.len() != 1
        || compatibility.template_id != TEMPLATE
        || ws.port != u32::from(PORT)
        || ws.path != PATH
        || ws.auth_mode != "Token"
        || compatibility.allow_public_traffic
    {
        return Err(Status::failed_precondition("unsupported private service"));
    }
    if record
        .observation
        .as_ref()
        .is_some_and(|o| !o.stop_phase.is_empty())
    {
        return Err(Status::failed_precondition("sandbox is draining"));
    }
    if record.state == pb::EnvironmentState::Running as i32 {
        let id = detail["sandboxID"]
            .as_str()
            .ok_or_else(|| Status::data_loss("sandbox id missing"))?;
        // Only pre-upgrade single-service records retain the original token.
        let token = if compatibility.execution_scoped == Some(true) {
            let runtime = record
                .runtime
                .as_ref()
                .ok_or_else(|| Status::data_loss("execution missing"))?;
            adx_protocol::private_service_token(
                &compatibility.traffic_access_token,
                &runtime.id,
                ws.port,
                &ws.path,
            )
            .map_err(adx_protocol::status)?
        } else {
            compatibility.traffic_access_token.clone()
        };
        let endpoint = json!({"version":1,"cdpUrl":format!("wss://{PORT}-{id}.{domain}{PATH}"),
            "headers":{"e2b-traffic-access-token":token,"Accept":"application/json","X-ADX-Private-WS":"1"},
            "endAt":detail["endAt"]});
        detail["adxBrowser"] = endpoint;
    }
    Ok(())
}

pub(super) async fn create_spec(
    api: &Api,
    input: &CreateRequest,
    browser: &BrowserRequest,
    caller: &pb::CallerContext,
) -> Result<pb::EnvironmentSpec, Status> {
    let deployment = &api.clients.config;
    let config = deployment
        .e2b
        .as_ref()
        .ok_or_else(|| Status::unimplemented("E2B is disabled"))?;
    let profile = deployment
        .runtime_profile
        .as_ref()
        .ok_or_else(|| Status::unimplemented("browser RuntimeProfile missing"))?;
    let (deployment, label) = if input.adx_computer.is_some() {
        (&config.computer, computer::IMAGE_LABEL)
    } else {
        (&config.browser, IMAGE_LABEL)
    };
    let image = deployment
        .as_ref()
        .map(|b| b.image.as_str())
        .ok_or_else(|| {
            super::http::validation(ValidationError::unsupported(
                "browser image digest is not configured",
            ))
        })?;
    let mut selector = pb::LabelSelector::default();
    selector
        .match_labels
        .extend(config.required_node_labels.clone());
    selector.match_labels.insert(label.into(), image.to_owned());
    if !api.clients.nodes().await?.iter().any(|node| {
        node.accepting_allocations
            && selector
                .match_labels
                .iter()
                .all(|(k, v)| node.labels.get(k) == Some(v))
    }) {
        return Err(super::http::validation(ValidationError::unsupported(
            "no accepting worker reports the configured browser image and runtime",
        )));
    }
    let mut client =
        pb::volume_service_client::VolumeServiceClient::new(api.clients.coordinator().await?);
    let volume = api
        .clients
        .rpc(
            "apiserver.browser_volume",
            client.get_volume(trace::inject(pb::GetVolumeRequest {
                tenant_id: caller.tenant_id.clone(),
                id: browser.profile.clone(),
                caller: Some(caller.clone()),
            })),
        )
        .await?
        .volume
        .ok_or_else(|| Status::data_loss("missing browser profile volume"))?;
    if !volume.spec.as_ref().is_some_and(|s| {
        s.tenant_id == caller.tenant_id
            && s.id == browser.profile
            && s.access_mode == pb::VolumeAccessMode::EnvironmentExclusive as i32
    }) {
        return Err(Status::failed_precondition(
            "browser profile requires an environment_exclusive volume",
        ));
    }
    execution_spec(
        input, browser, caller, config, profile, volume.uid, selector,
    )
}

fn execution_spec(
    input: &CreateRequest,
    browser: &BrowserRequest,
    caller: &pb::CallerContext,
    config: &super::Config,
    profile: &adx_core::runtime_profile::RuntimeProfile,
    volume_uid: String,
    selector: pb::LabelSelector,
) -> Result<pb::EnvironmentSpec, Status> {
    let desktop = input.adx_computer.is_some();
    let settings = if desktop {
        &config.computer
    } else {
        &config.browser
    }
    .as_ref()
    .ok_or_else(|| Status::failed_precondition("browser deployment missing"))?;
    settings.validate().map_err(super::http::validation)?;
    let image = &settings.image;
    let ready_seconds = settings.ready_timeout_seconds;
    let (namespace, template, services, cpu, memory, command) = if desktop {
        (
            "e2b-computer",
            computer::TEMPLATE,
            computer::SERVICES,
            2000,
            3072,
            vec![
                "/usr/local/bin/adx-computer".to_string(),
                ready_seconds.to_string(),
                config.envd_ingress_sources.join(","),
            ],
        )
    } else {
        (
            "e2b-browser",
            TEMPLATE,
            std::slice::from_ref(&CDP),
            1000,
            1536,
            vec![
                "/usr/local/bin/adx-browser".to_string(),
                ready_seconds.to_string(),
            ],
        )
    };
    let mut body = json!({
        "namespace":namespace,"name":uuid::Uuid::new_v4().to_string(),"image":image,
        "cpu":cpu,"memory":memory,"idleTimeoutSeconds":0,
        "initCallTimeoutSeconds":ready_seconds,
        "process":{"commands":[command],"user":"10001:10001","cwd":"/home/browser"},
        "mounts":[{"type":"bind","target":PROFILE_DIR,"options":["rw"],"volume_id":browser.profile,"volume_uid":volume_uid}],
        "readinessProbe":{"httpGet":{"port":PORT,"path":"/ready"},"periodSeconds":1,"timeoutSeconds":2},
        "dataPlane":{"portForwardSecurityMode":"tls-token"}
    });
    // Readiness stops after launch. A failed desktop supervisor must also
    // retire the group when the enclosing guest and Execd remain healthy.
    if desktop {
        body["healthcheckProbe"] = json!({
            "httpGet":{"port":PORT,"path":"/ready"},
            "periodSeconds":2,"timeoutSeconds":2,"failureThreshold":2
        });
    }
    let mut spec = contract::create_spec_with_environment(body, caller, Some(profile))?;
    let scheduling = spec.scheduling.get_or_insert_with(Default::default);
    scheduling.labels.extend(input.metadata.clone());
    scheduling.required_node.push(selector);
    let execution = spec.execution.get_or_insert_with(Default::default);
    let (network, _) = input
        .network_configuration()
        .map_err(super::http::validation)?;
    execution.network = network.map(Into::into);
    super::network::configure_envd_service(
        &mut spec,
        pb::EnvdServiceConfig {
            version: config.envd_version.clone(),
            gateway_auth: true,
            access_token: None,
            ingress_sources: config.envd_ingress_sources.clone(),
        },
    )?;
    let execution = spec
        .execution
        .as_mut()
        .ok_or_else(|| Status::internal("browser execution missing"))?;
    let traffic = execution
        .network
        .as_mut()
        .and_then(|n| n.traffic.as_mut())
        .ok_or_else(|| Status::internal("missing protected traffic policy"))?;
    let mut private_ws = Vec::with_capacity(services.len());
    for &(port, path) in services {
        for rule in service_ingress_rules(port, &config.envd_ingress_sources)
            .map_err(adx_protocol::status)?
        {
            let rule: pb::NetworkRule = rule.into();
            traffic.rules.push(rule.clone());
            execution.protected_ingress.push(rule);
        }
        execution.private_service_ports.push(u32::from(port));
        private_ws.push(pb::PrivateWebSocket {
            port: u32::from(port),
            path: path.into(),
            auth_mode: browser.auth_mode.clone(),
        });
    }
    let process = execution
        .process
        .as_mut()
        .ok_or_else(|| Status::internal("missing launcher"))?;
    process.graceful_stop = true;
    process.restore_before_delete = true;
    if desktop {
        process.cooperative_checkpoint = true;
    }
    let Some(pb::mount_spec::MountSource::Volume(reference)) = execution
        .mounts
        .first_mut()
        .and_then(|m| m.mount_source.as_mut())
    else {
        return Err(Status::internal("missing profile mount"));
    };
    reference.environment_exclusive = true;
    spec.compatibility = Some(Box::new(pb::EnvironmentCompatibility {
        execution_scoped: Some(true),
        private_ws,
        template_id: template.into(),
        allow_public_traffic: false,
        envd_access_token: uuid::Uuid::new_v4().to_string(),
        traffic_access_token: uuid::Uuid::new_v4().to_string(),
    }));
    spec.run_policy = Some(pb::RunPolicy {
        timeout_seconds: input.timeout.unwrap_or(300),
        action: if input.auto_pause == Some(true) {
            pb::RunExpiryAction::Pause
        } else {
            pb::RunExpiryAction::Delete
        } as i32,
    });
    adx_core::EnvironmentSpec::try_from(spec)
        .map(Into::into)
        .map_err(adx_protocol::status)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cold_spec_passes_native_validation_with_private_services_and_profile() {
        let input: CreateRequest = serde_json::from_value(json!({
            "adxBrowser":{"version":1,"profile":"personal","authMode":"Token"},
            "network":{"allowOut":["10.23.0.1/32"],"allowPublicTraffic":false}
        }))
        .unwrap();
        let profile = serde_json::from_value(json!({
            "rootfs":{"runtime_class":"runsc","type":"local","path":"/opt/runtime.img","readonly":false},
            "bootstrap":{"type":"erofs","root":"/opt/runtime.img","target":"/__adx","entrypoint":["/__adx/bin/adx-execd"]},
            "env":{}
        })).unwrap();
        let config: super::super::Config = serde_json::from_value(json!({
            "browser":{"image":format!("registry.test/browser@sha256:{}","e".repeat(64)),"readyTimeoutSeconds":900},
            "domain":"sandbox.test","envdVersion":"0.9.0","envdIngressSources":["10.23.0.2"]
        }))
        .unwrap();
        let mut desktop_input = input.clone();
        desktop_input.adx_computer =
            Some(serde_json::from_value(json!({"version":1,"authMode":"Token"})).unwrap());
        let mut desktop_config = config.clone();
        desktop_config.computer = desktop_config.browser.take();
        let desktop = execution_spec(
            &desktop_input,
            desktop_input.adx_browser.as_ref().unwrap(),
            &pb::CallerContext {
                tenant_id: "tenant".into(),
                ..Default::default()
            },
            &desktop_config,
            &profile,
            "volume-uid".into(),
            Default::default(),
        )
        .unwrap();
        let session = desktop.execution.unwrap();
        assert_eq!(desktop.compatibility.unwrap().private_ws.len(), 3);
        let process = session.process.unwrap();
        assert!(process.cooperative_checkpoint);
        assert!(process.restore_before_delete);
        assert!(
            process.graceful_stop && process.stop_grace_seconds.is_none(),
            "profile must survive paused deletion"
        );
        let health = session.healthcheck_probe.unwrap();
        assert_eq!(health.failure_threshold, 2);
        assert_eq!(health.action, session.readiness_probe.unwrap().action);
        let spec = execution_spec(
            &input,
            input.adx_browser.as_ref().unwrap(),
            &pb::CallerContext {
                tenant_id: "tenant".into(),
                ..Default::default()
            },
            &config,
            &profile,
            "volume-uid".into(),
            Default::default(),
        )
        .unwrap();
        assert!(spec.snapshot_id.is_none());
        let launcher = spec.execution.as_ref().unwrap().process.as_ref().unwrap();
        assert!(launcher.restore_before_delete);
        assert!(!launcher.cooperative_checkpoint);
        assert!(spec.execution.as_ref().unwrap().healthcheck_probe.is_none());
        let mut detail = json!({"sandboxID":"opaque-id","endAt":"expiry"});
        let mut record = pb::EnvironmentRecord {
            runtime: Some(pb::Runtime {
                id: "job-1".into(),
                ..Default::default()
            }),
            state: pb::EnvironmentState::Running as i32,
            ..Default::default()
        };
        project_credentials(
            &mut detail,
            &record,
            spec.compatibility.as_ref().unwrap(),
            "sandbox.test",
        )
        .unwrap();
        assert!(
            detail.get("trafficAccessToken").is_none() && detail.get("envdAccessToken").is_none()
        );
        assert_eq!(
            detail["adxBrowser"]["cdpUrl"],
            "wss://9222-opaque-id.sandbox.test/cdp"
        );
        let policy = spec.compatibility.as_ref().unwrap();
        assert_eq!(policy.execution_scoped, Some(true));
        assert!(!detail.to_string().contains(&policy.traffic_access_token));
        let original = detail["adxBrowser"]["headers"]["e2b-traffic-access-token"].clone();
        record.runtime.as_mut().unwrap().id = "job-2".into();
        project_credentials(&mut detail, &record, policy, "sandbox.test").unwrap();
        assert_ne!(
            original,
            detail["adxBrowser"]["headers"]["e2b-traffic-access-token"]
        );
        let mut legacy = policy.clone();
        legacy.execution_scoped = None;
        project_credentials(&mut detail, &record, &legacy, "sandbox.test").unwrap();
        assert_eq!(
            detail["adxBrowser"]["headers"]["e2b-traffic-access-token"],
            legacy.traffic_access_token
        );
        record.state = pb::EnvironmentState::Paused as i32;
        let mut paused = json!({});
        project_credentials(
            &mut paused,
            &record,
            spec.compatibility.as_ref().unwrap(),
            "sandbox.test",
        )
        .unwrap();
        assert_eq!(paused, json!({}));
        record.observation = Some(pb::ExecutionObservation {
            stop_phase: "draining".into(),
            ..Default::default()
        });
        assert!(project_credentials(
            &mut paused,
            &record,
            spec.compatibility.as_ref().unwrap(),
            "sandbox.test"
        )
        .is_err());
        assert!(
            spec.execution
                .as_ref()
                .unwrap()
                .process
                .as_ref()
                .unwrap()
                .graceful_stop
        );
        assert!(
            matches!(spec.execution.as_ref().unwrap().mounts[0].mount_source.as_ref(),Some(pb::mount_spec::MountSource::Volume(v)) if v.environment_exclusive)
        );
        let mut bad = spec.clone();
        bad.compatibility
            .as_mut()
            .unwrap()
            .private_ws
            .first_mut()
            .unwrap()
            .auth_mode
            .clear();
        assert!(adx_core::EnvironmentSpec::try_from(bad).is_err());
        assert!(!spec.compatibility.unwrap().allow_public_traffic);
        let execution = spec.execution.unwrap();
        assert!(execution.private_service_ports.contains(&u32::from(PORT)));
        assert!(!execution.ports.contains(&u32::from(PORT)));
        assert_eq!(execution.mounts[0].target, PROFILE_DIR);
        assert_eq!(execution.init_timeout_seconds, 900);
        assert_eq!(
            execution.process.unwrap().commands[0].args,
            ["/usr/local/bin/adx-browser", "900"]
        );
    }
}
