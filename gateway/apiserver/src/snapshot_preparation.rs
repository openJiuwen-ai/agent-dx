//! Native Environment adapter for a fixed Platform preparation identity.
use crate::environment_service::EnvironmentService;
use adx_observability::trace;
use adx_protocol::control as pb;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use tonic::{Code, Status};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum SnapshotOwner {
    Template {
        name: String,
        version: String,
    },
    Binding {
        binding_id: String,
        environment_id: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "operation", rename_all = "snake_case")]
pub(crate) enum SnapshotChange {
    Acquire { owner: SnapshotOwner },
    AcquireBinding { owner: SnapshotOwner, revision: u64 },
    CancelPending { owner: SnapshotOwner, revision: u64 },
    Release { owner: SnapshotOwner },
    Retire,
}

// Internally tagged enums buffer fields before choosing a variant. Keep
// known preconditions and identities from being lost across variants.
pub(crate) fn parse_change(input: Value) -> Result<SnapshotChange, Status> {
    let invalid = || Status::invalid_argument("invalid snapshot reference change");
    let fields = input.as_object().ok_or_else(invalid)?;
    let conditional = matches!(
        input["operation"].as_str(),
        Some("acquire_binding" | "cancel_pending")
    );
    if conditional != fields.contains_key("revision")
        || (input["operation"] == "retire" && fields.contains_key("owner"))
    {
        return Err(invalid());
    }
    adx_core::compat::warn_unknown(
        "SnapshotChange",
        fields.keys(),
        &["operation", "owner", "revision"],
    );
    if let Some(owner) = input["owner"].as_object() {
        let template = owner.get("kind").and_then(Value::as_str) == Some("template");
        let conflicting = if template {
            ["binding_id", "environment_id"]
        } else {
            ["name", "version"]
        };
        if conflicting.iter().any(|key| owner.contains_key(*key)) {
            return Err(invalid());
        }
        adx_core::compat::warn_unknown(
            "SnapshotOwner",
            owner.keys(),
            &["kind", "binding_id", "environment_id", "name", "version"],
        );
    }
    serde_json::from_value(input).map_err(|_| invalid())
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub(crate) enum SeedResult {
    Pending,
    Ready { snapshot_id: String },
    Failed,
}

#[derive(Deserialize, Serialize)]
struct Input {
    environment: Value,
    volume: Value,
}

pub(crate) fn snapshot_admission_stale(status: &Status) -> bool {
    status.code() == Code::Unavailable
        && status
            .metadata()
            .get(adx_core::snapshots::ADMISSION_STALE_HEADER)
            .is_some_and(|value| value == "true")
}

impl EnvironmentService {
    pub(crate) async fn update_snapshot_reference(
        &self,
        caller: &pb::CallerContext,
        id: &str,
        change: &SnapshotChange,
    ) -> Result<(), Status> {
        use pb::{snapshot_reference::Owner, update_snapshot_reference_request::Change};
        let reference = |owner: &SnapshotOwner| pb::SnapshotReference {
            owner: Some(match owner {
                SnapshotOwner::Template { name, version } => {
                    Owner::AgentTemplate(pb::AgentTemplateReference {
                        name: name.clone(),
                        version: version.clone(),
                    })
                }
                SnapshotOwner::Binding {
                    binding_id,
                    environment_id,
                } => Owner::AgentBinding(pb::AgentBindingReference {
                    binding_id: binding_id.clone(),
                    environment_id: environment_id.clone(),
                }),
            }),
        };
        if matches!(
            change,
            SnapshotChange::Acquire {
                owner: SnapshotOwner::Binding { .. }
            } | SnapshotChange::AcquireBinding {
                owner: SnapshotOwner::Template { .. },
                ..
            } | SnapshotChange::CancelPending {
                owner: SnapshotOwner::Template { .. },
                ..
            }
        ) {
            return Err(Status::invalid_argument(
                "snapshot reference operation and owner disagree",
            ));
        }
        let operation = match change {
            SnapshotChange::CancelPending { owner, .. } => Change::CancelPending(reference(owner)),
            SnapshotChange::AcquireBinding { owner, .. } | SnapshotChange::Acquire { owner } => {
                Change::Acquire(reference(owner))
            }
            SnapshotChange::Release { owner } => Change::Release(reference(owner)),
            SnapshotChange::Retire => Change::RetireAgentRecipe(true),
        };
        let mut client = pb::snapshot_service_client::SnapshotServiceClient::new(
            self.clients.coordinator().await?,
        );
        let result = self
            .clients
            .rpc(
                "apiserver.update_snapshot_reference",
                client.update_snapshot_reference(trace::inject(
                    pb::UpdateSnapshotReferenceRequest {
                        caller: Some(caller.clone()),
                        id: id.into(),
                        expected_revision: match change {
                            SnapshotChange::AcquireBinding { revision, .. }
                            | SnapshotChange::CancelPending { revision, .. } => Some(*revision),
                            _ => None,
                        },
                        change: Some(operation),
                    },
                )),
            )
            .await?;
        if result.id != id {
            return Err(Status::data_loss("snapshot reference identity mismatch"));
        }
        crate::operations::snapshot_value(&result, caller)?;
        if matches!(change, SnapshotChange::Retire) {
            self.clients
                .rpc(
                    "apiserver.delete_snapshot",
                    client.delete_snapshot(trace::inject(pb::DeleteSnapshotRequest {
                        caller: Some(caller.clone()),
                        id: id.into(),
                    })),
                )
                .await?;
        }
        Ok(())
    }
    pub(crate) async fn prepare_snapshot(
        &self,
        id: &str,
        mut input: Value,
        caller: &pb::CallerContext,
    ) -> Result<SeedResult, Status> {
        if !adx_core::snapshot_preparation::valid_preparation_id(id) {
            return Err(Status::invalid_argument("fixed preparation UUID required"));
        }
        // The deadline fences registration. It is not part of the seed spec digest.
        let registration_deadline_unix_ms = input
            .as_object_mut()
            .and_then(|input| input.remove("registration_deadline_unix_ms"))
            .map(|deadline| {
                deadline
                    .as_u64()
                    .ok_or_else(|| Status::invalid_argument("invalid preparation deadline"))
            })
            .transpose()?;
        // Snapshot seeds never inherit inline access configuration or header
        // values, and the registration name must not derive from them.
        if let Some(environment) = input.get_mut("environment").and_then(Value::as_object_mut) {
            environment.remove("access");
        }
        // Hash only the two seed fields. Extension metadata must not create
        // a second registration when another API Server handles the retry.
        let mut input: Input = adx_core::compat::from_value(input)
            .map_err(|_| Status::invalid_argument("invalid snapshot preparation input"))?;
        let rootfs_forms = crate::contract::retain_seed_fields(&mut input.environment)
            .map_err(|_| Status::invalid_argument("invalid snapshot preparation input"))?;
        let volume_id = format!("adx-agent-seed-{id}");
        let volume_obj = input
            .volume
            .as_object_mut()
            .ok_or_else(|| Status::invalid_argument("invalid seed Volume definition"))?;
        if volume_obj.contains_key("tenant_id") {
            return Err(Status::invalid_argument("invalid seed Volume definition"));
        }
        volume_obj.insert("tenant_id".into(), Value::String(caller.tenant_id.clone()));
        crate::volumes::filter_source(&mut input.volume);
        let seed_volume: adx_core::volumes::VolumeSpec =
            adx_core::compat::decode_known(&mut input.volume)
                .map_err(|_| Status::invalid_argument("invalid seed Volume definition"))?;
        // Only the caller supplies the tenant. It was never part of the digest.
        if let Some(volume) = input.volume.as_object_mut() {
            volume.remove("tenant_id");
        }
        let name = |input: &Input| {
            let bytes = serde_json::to_vec(input)
                .map_err(|_| Status::invalid_argument("invalid snapshot preparation input"))?;
            Ok::<_, Status>(format!("adx-agent-{id}-{:x}", Sha256::digest(bytes)))
        };
        // Write the old identity with just extensions removed. Also recognize
        // existing raw and compact registrations without changing new writes.
        let mut alternatives = Vec::new();
        if let Some((filtered, compact)) = rootfs_forms {
            if input.environment["rootfs"] != filtered {
                alternatives.push(name(&input)?);
            }
            if compact != filtered {
                input.environment["rootfs"] = Value::String(compact);
                alternatives.push(name(&input)?);
            }
            input.environment["rootfs"] = Value::String(filtered);
        }
        let registration = name(&input)?;
        let matches_name =
            |value: &str| value == registration || alternatives.iter().any(|other| other == value);
        if seed_volume.id != volume_id
            || seed_volume.access_mode != adx_core::volumes::AccessMode::Exclusive
            || !seed_volume.create_if_missing
        {
            return Err(Status::invalid_argument("dedicated seed Volume required"));
        }
        seed_volume.validate().map_err(adx_protocol::status)?;
        let mounts = input
            .environment
            .get("mounts")
            .and_then(Value::as_array)
            .filter(|mounts| mounts.len() == 1 && mounts[0]["volume_id"] == volume_id)
            .ok_or_else(|| Status::invalid_argument("seed must mount only its dedicated Volume"))?;
        if !mounts[0]["volume_uid"].is_null()
            || !input.environment["snapshotId"].is_null()
            || input.environment["inheritEntrypoint"] != true
            || input.environment["readinessProbe"].is_null()
        {
            return Err(Status::invalid_argument("invalid seed launch geometry"));
        }
        let oversubscription = self.clients.oversubscription();
        let mut spec = crate::contract::create_spec_with_oversubscription(
            input.environment,
            caller,
            self.clients.config.runtime_profile.as_ref(),
            oversubscription.as_ref(),
        )?;
        // Preparation seed metadata is reusable and must never carry inline
        // access rules or header values toward snapshot templates.
        spec.access = None;
        let mut client =
            pb::snapshot_preparation_service_client::SnapshotPreparationServiceClient::new(
                self.clients.coordinator().await?,
            );
        let lookup = || pb::GetSnapshotPreparationRequest {
            template_id: id.into(),
            preparation_id: id.into(),
            caller: Some(caller.clone()),
        };
        let same_preparation = |view: &pb::SnapshotPreparationView| {
            view.template_id == id && view.preparation_id == id && matches_name(&view.name)
        };
        let view = match self
            .clients
            .rpc(
                "apiserver.snapshot_preparation.get",
                client.get_snapshot_preparation(trace::inject(lookup())),
            )
            .await
        {
            Ok(view) => view,
            Err(e) if e.code() == Code::NotFound => {
                match self
                    .clients
                    .rpc(
                        "apiserver.snapshot_preparation.register",
                        client.register_snapshot_preparation(trace::inject(
                            pb::RegisterSnapshotPreparationRequest {
                                caller: Some(caller.clone()),
                                name: registration.clone(),
                                resources: spec.resources,
                                fixed_id: Some(id.into()),
                                registration_deadline_unix_ms,
                            },
                        )),
                    )
                    .await
                {
                    Ok(view) => view,
                    Err(e)
                        if e.code() == Code::NotFound
                            && registration_deadline_unix_ms.is_some() =>
                    {
                        return Ok(SeedResult::Failed)
                    }
                    Err(conflict) if conflict.code() == Code::FailedPrecondition => {
                        // Another replica can register the same input after our lookup
                        // using a different ratio. Start uses the stored reservation.
                        match self
                            .clients
                            .rpc(
                                "apiserver.snapshot_preparation.get",
                                client.get_snapshot_preparation(trace::inject(lookup())),
                            )
                            .await
                        {
                            Ok(view) if same_preparation(&view) => view,
                            Ok(_) => return Err(conflict),
                            Err(e) if e.code() == Code::NotFound => return Err(conflict),
                            Err(e) => return Err(e),
                        }
                    }
                    Err(e) => return Err(e),
                }
            }
            Err(e) => return Err(e),
        };
        if view.template_id != id || view.preparation_id != id {
            return Err(Status::data_loss("snapshot preparation identity mismatch"));
        }
        if !matches_name(&view.name) {
            return Err(Status::already_exists(
                "preparation UUID already used with different input",
            ));
        }
        let phase = pb::SnapshotPreparationPhase::try_from(view.phase)
            .map_err(|_| Status::data_loss("invalid preparation phase"))?;
        match phase {
            pb::SnapshotPreparationPhase::Registered => {
                let started = self
                    .clients
                    .rpc(
                        "apiserver.snapshot_preparation.start",
                        client.start_snapshot_preparation(trace::inject(
                            pb::StartSnapshotPreparationRequest {
                                caller: Some(caller.clone()),
                                template_id: id.into(),
                                preparation_id: id.into(),
                                spec: Some(spec),
                                seed_volume: Some(seed_volume.into()),
                            },
                        )),
                    )
                    .await;
                match started {
                    Ok(_) => Ok(SeedResult::Pending),
                    Err(e)
                        if matches!(
                            e.code(),
                            Code::InvalidArgument
                                | Code::AlreadyExists
                                | Code::FailedPrecondition
                                | Code::Aborted
                        ) =>
                    {
                        let latest = self
                            .clients
                            .rpc(
                                "apiserver.snapshot_preparation.get",
                                client.get_snapshot_preparation(trace::inject(lookup())),
                            )
                            .await?;
                        if latest.phase == pb::SnapshotPreparationPhase::Registered as i32 {
                            Err(e)
                        } else {
                            Ok(SeedResult::Pending)
                        }
                    }
                    Err(e) => Err(e),
                }
            }
            pb::SnapshotPreparationPhase::Ready
                if view.snapshot_available && !view.snapshot_id.is_empty() =>
            {
                Ok(SeedResult::Ready {
                    snapshot_id: view.snapshot_id,
                })
            }
            pb::SnapshotPreparationPhase::Failed | pb::SnapshotPreparationPhase::Ready => {
                Ok(SeedResult::Failed)
            }
            pb::SnapshotPreparationPhase::Creating
            | pb::SnapshotPreparationPhase::Snapshotting
            | pb::SnapshotPreparationPhase::Cleaning => Ok(SeedResult::Pending),
            pb::SnapshotPreparationPhase::Unspecified => {
                Err(Status::data_loss("invalid preparation phase"))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn seed_string_keeps_member_order_escaping_and_nested_spacing() {
        let original =
            r#" { "type":"s3", "storageInfo": { "object":"a,b\u002fc", "bucket":"b" } } "#;
        let extended = r#" { "hint":[1,{"k":"}, " }], "type":"s3", "storageInfo": { "object":"a,b\u002fc", "extra":null, "bucket":"b" }, "flag":true } "#;
        for raw in [original, extended] {
            let mut environment = json!({"rootfs":raw});
            let (filtered, compact) = crate::contract::retain_seed_fields(&mut environment)
                .unwrap()
                .unwrap();
            assert_eq!(filtered, original);
            assert_eq!(
                compact,
                serde_json::from_str::<Value>(original).unwrap().to_string()
            );
        }
    }

    #[test]
    fn seed_string_extensions_preserve_object_boundaries() {
        for (original, extended) in [
            ("{}", "{\n  \"futureHint\": 1\n}"),
            ("{ }", "{ }"),
            (
                r#"{"readonly": true}"#,
                r#"{"a": 1, "b": 2, "readonly": true}"#,
            ),
            (
                r#"{"storageInfo": {"bucket": "b"}}"#,
                r#"{"storageInfo": {"a": 1, "bucket": "b"}}"#,
            ),
            (r#"{"storageInfo":{}}"#, r#"{"storageInfo":{ "hint":1 }}"#),
            (
                r#"{ "readonly": true }"#,
                r#"{ "hint":1,"readonly": true }"#,
            ),
            (
                r#"{ "readonly": true }"#,
                r#"{ "readonly": true ,"hint":1}"#,
            ),
            (
                r#"{ "runtime": "runsc", "readonly": true }"#,
                r#"{ "runtime": "runsc", "hint":1,"readonly": true }"#,
            ),
            (
                "{\n  \"readonly\": true\n}",
                "{\n  \"readonly\": true,\n  \"hint\": 1\n}",
            ),
        ] {
            let mut environment = json!({"rootfs":extended});
            let (filtered, _) = crate::contract::retain_seed_fields(&mut environment)
                .unwrap()
                .unwrap();
            assert_eq!(filtered, original, "{extended}");
        }
    }

    #[test]
    fn reference_extensions_do_not_change_the_operation_or_drop_a_condition() {
        let owner = json!({"kind":"template","name":"app","version":"1"});
        let mut request = json!({"operation":"release","owner":owner});
        let expected = parse_change(request.clone()).unwrap();
        request["hint"] = true.into();
        request["owner"]["hint"] = true.into();
        assert_eq!(parse_change(request.clone()).unwrap(), expected);
        request["owner"]["binding_id"] = "other".into();
        for invalid in [
            request,
            json!({"operation":"release","owner":owner,"revision":1}),
            json!({"operation":"retire","owner":owner}),
            json!({"operation":"acquire_binding","owner":{"kind":"binding","binding_id":"id","environment_id":"e"}}),
        ] {
            assert!(parse_change(invalid).is_err());
        }
    }
}
