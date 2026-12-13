//! Desktop product contract. Neither user metadata nor a port number selects it.
use super::{browser, ValidationError};
use adx_protocol::control as pb;
use serde::Deserialize;
use serde_json::{json, Value};
use tonic::Status;

pub(super) const TEMPLATE: &str = "adx-computer-v1";
pub(super) const IMAGE_LABEL: &str = "adx.runtime.strict.computer-image";
const ACTIONS: (u16, &str) = (9224, "/v1/actions");
const FRAMES: (u16, &str) = (9225, "/v1/frames");
pub(super) const SERVICES: &[(u16, &str)] = &[browser::CDP, ACTIONS, FRAMES];

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct ComputerRequest {
    version: u16,
    auth_mode: String,
}

impl ComputerRequest {
    pub(super) fn validate(&self) -> Result<(), ValidationError> {
        if self.version != 1 {
            return Err(ValidationError::unsupported("unsupported desktop protocol"));
        }
        if self.auth_mode != "Token" {
            return Err(ValidationError::invalid("desktop requires authMode=Token"));
        }
        Ok(())
    }
}

pub(super) fn project_credentials(
    detail: &mut Value,
    record: &pb::EnvironmentRecord,
    compatibility: &pb::EnvironmentCompatibility,
    domain: &str,
) -> Result<(), Status> {
    if compatibility.template_id != TEMPLATE
        || compatibility.execution_scoped == Some(false)
        || compatibility.allow_public_traffic
        || compatibility.private_ws.len() != SERVICES.len()
        || !SERVICES.iter().all(|&(port, path)| {
            compatibility
                .private_ws
                .iter()
                .any(|ws| ws.port == u32::from(port) && ws.path == path && ws.auth_mode == "Token")
        })
    {
        return Err(Status::failed_precondition(
            "incomplete private desktop configuration",
        ));
    }
    if record
        .observation
        .as_ref()
        .is_some_and(|o| !o.stop_phase.is_empty())
    {
        return Err(Status::failed_precondition("sandbox is draining"));
    }
    if record.state != pb::EnvironmentState::Running as i32 {
        return Ok(());
    }
    let runtime = record
        .runtime
        .as_ref()
        .ok_or_else(|| Status::data_loss("execution missing"))?;
    let id = detail["sandboxID"]
        .as_str()
        .ok_or_else(|| Status::data_loss("sandbox id missing"))?;
    let endpoint = |(port, path): (u16, &str), key: &str| -> Result<Value, Status> {
        let token = adx_protocol::private_service_token(
            &compatibility.traffic_access_token,
            &runtime.id,
            u32::from(port),
            path,
        )
        .map_err(adx_protocol::status)?;
        Ok(
            json!({"version":1, (key):format!("wss://{port}-{id}.{domain}{path}"),
            "headers":{"e2b-traffic-access-token":token, "Accept":"application/json","X-ADX-Private-WS":"1"},
            "endAt":detail["endAt"]}),
        )
    };
    let cdp = endpoint(browser::CDP, "cdpUrl")?;
    let desktop = json!({"version":1,"actions":endpoint(ACTIONS,"url")?,"frames":endpoint(FRAMES,"url")?,"endAt":detail["endAt"]});
    detail["adxBrowser"] = cdp;
    detail["adxComputer"] = desktop;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn desktop_grants_are_separate_complete_and_rotate_on_resume() {
        let mut spec = pb::EnvironmentCompatibility {
            template_id: TEMPLATE.into(),
            traffic_access_token: "s".repeat(36),
            private_ws: SERVICES
                .iter()
                .map(|&(port, path)| pb::PrivateWebSocket {
                    port: u32::from(port),
                    path: path.into(),
                    auth_mode: "Token".into(),
                })
                .collect(),
            ..Default::default()
        };
        let project = |id: &str, state: pb::EnvironmentState, c: &pb::EnvironmentCompatibility| {
            let r = pb::EnvironmentRecord {
                state: state as i32,
                runtime: Some(pb::Runtime {
                    id: id.into(),
                    ..Default::default()
                }),
                ..Default::default()
            };
            let mut detail = json!({"sandboxID":"one","endAt":"now"});
            project_credentials(&mut detail, &r, c, "sandbox.test").map(|()| detail)
        };
        let mut tokens = std::collections::BTreeSet::new();
        for id in ["a", "b"] {
            let d = project(id, pb::EnvironmentState::Running, &spec).unwrap();
            assert!(!d.to_string().contains(&spec.traffic_access_token));
            assert_eq!(
                d["adxComputer"]["frames"]["url"],
                "wss://9225-one.sandbox.test/v1/frames"
            );
            for ep in [
                &d["adxBrowser"],
                &d["adxComputer"]["actions"],
                &d["adxComputer"]["frames"],
            ] {
                assert!(tokens.insert(
                    ep["headers"]["e2b-traffic-access-token"]
                        .as_str()
                        .unwrap()
                        .to_owned()
                ));
            }
        }
        let d = project("a", pb::EnvironmentState::Paused, &spec).unwrap();
        assert!(d.get("adxComputer").is_none() && d.get("adxBrowser").is_none());
        spec.private_ws.pop();
        assert!(project("b", pb::EnvironmentState::Running, &spec).is_err());
    }
}
