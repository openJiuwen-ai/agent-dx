//! Standalone Activator adapter for the existing API Server management API.
use crate::environment_request::{self, observation, paused, resumed, validate_identity};
use adx_agent_core::network::PlatformEgress;
use adx_agent_core::{
    environment::*,
    limits,
    transport::{capped_deadline, remaining_time, service_origin},
};
use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD, Engine};
use reqwest::{Client, Method, StatusCode, Url};
use serde_json::{json, Value};
use std::{collections::BTreeMap, time::Duration};

pub const ENVIRONMENT_PATH: &str = "/api/environment/v1/environments";

pub struct HttpEnvironment {
    client: Client,
    base: Url,
    api_keys: BTreeMap<String, String>,
    service_token: Option<String>,
    timeout: Duration,
    platform_egress: Option<PlatformEgress>,
}
enum Operation {
    Get,
    Create(u64),
    Delete,
}

impl HttpEnvironment {
    pub fn new(
        base: &str,
        api_keys: BTreeMap<String, String>,
        timeout: Duration,
        ca_pem: Option<&[u8]>,
        allow_http: bool,
        platform_egress: Option<PlatformEgress>,
    ) -> Result<Self, EnvironmentError> {
        let base = service_origin(base, allow_http).map_err(EnvironmentError::Invalid)?;
        for (tenant, key) in &api_keys {
            validate_identity(tenant)?;
            if key.len() > limits::HTTP_JSON_BYTES
                || key
                    .bytes()
                    .any(|b| b.is_ascii_whitespace() || b.is_ascii_control())
                || reqwest::header::HeaderValue::from_str(key).is_err()
            {
                return Err(EnvironmentError::Invalid("invalid Platform API key".into()));
            }
        }
        environment_request::validate_timeout(timeout)?;
        environment_request::validate_platform_egress(platform_egress.as_ref())?;
        let mut builder = Client::builder()
            .timeout(timeout)
            .connect_timeout(timeout.min(limits::CONNECT_TIMEOUT))
            .redirect(reqwest::redirect::Policy::none());
        if let Some(pem) = ca_pem {
            builder = builder.add_root_certificate(
                reqwest::Certificate::from_pem(pem)
                    .map_err(|_| EnvironmentError::Invalid("invalid API Server CA".into()))?,
            );
        }
        Ok(Self {
            client: builder.build().map_err(|_| {
                EnvironmentError::Invalid("HTTP client initialization failed".into())
            })?,
            base,
            api_keys,
            service_token: None,
            timeout,
            platform_egress,
        })
    }

    /// Authenticate platform requests on behalf of dynamic tenants via the shared
    /// Activator service token (`x-adx-agent-authorization` + `x-adx-tenant`).
    pub fn with_service_token(mut self, token: String) -> Result<Self, EnvironmentError> {
        if token.len() < 32
            || token.len() > limits::HTTP_JSON_BYTES
            || token
                .bytes()
                .any(|b| b.is_ascii_whitespace() || b.is_ascii_control())
            || reqwest::header::HeaderValue::from_str(&token).is_err()
        {
            return Err(EnvironmentError::Invalid(
                "invalid Activator service token".into(),
            ));
        }
        self.service_token = Some(token);
        Ok(self)
    }

    fn apply_auth(
        &self,
        request: reqwest::RequestBuilder,
        tenant: &str,
        missing: impl FnOnce() -> EnvironmentError,
    ) -> Result<(reqwest::RequestBuilder, bool), EnvironmentError> {
        if let Some(key) = self.api_keys.get(tenant) {
            let req = if key.is_empty() {
                request
            } else {
                request.bearer_auth(key)
            };
            Ok((req, false))
        } else if let Some(service_token) = &self.service_token {
            Ok((
                self.delegated_request(request, tenant, service_token)?,
                true,
            ))
        } else if self.api_keys.is_empty() {
            Ok((request, false))
        } else {
            Err(missing())
        }
    }

    fn delegated_request(
        &self,
        request: reqwest::RequestBuilder,
        tenant: &str,
        service_token: &str,
    ) -> Result<reqwest::RequestBuilder, EnvironmentError> {
        let encoded_tenant = adx_core::encode_delegated_tenant_header(tenant)
            .map_err(|_| EnvironmentError::Invalid("invalid Environment identity".into()))?;
        Ok(request
            .header(
                "x-adx-agent-authorization",
                format!("Bearer {service_token}"),
            )
            .header("x-adx-tenant", encoded_tenant))
    }

    async fn snapshot_metadata(&self, tenant: &str, id: &str) -> Result<Value, EnvironmentError> {
        validate_identity(tenant)?;
        validate_identity(id)?;
        let invalid = || EnvironmentError::Invalid("invalid snapshot URL".into());
        let mut url = self
            .base
            .join("/api/environment/v1/snapshots")
            .map_err(|_| invalid())?;
        url.path_segments_mut().map_err(|_| invalid())?.push(id);
        let unavailable = || EnvironmentError::Unavailable("snapshot metadata unavailable".into());
        let (request, _) =
            self.apply_auth(self.client.request(Method::GET, url), tenant, || {
                EnvironmentError::Unavailable("snapshot metadata unavailable".into())
            })?;
        let mut response = request
            .timeout(self.timeout)
            .send()
            .await
            .map_err(|_| unavailable())?;
        if response.status() == StatusCode::NOT_FOUND {
            return Err(EnvironmentError::NotFound);
        }
        if !response.status().is_success() {
            return Err(unavailable());
        }
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|_| unavailable())? {
            if chunk.len() > limits::HTTP_JSON_BYTES.saturating_sub(body.len()) {
                return Err(unavailable());
            }
            body.extend_from_slice(&chunk);
        }
        let value: Value = serde_json::from_slice(&body).map_err(|_| unavailable())?;
        let data = value.get("data").unwrap_or(&value);
        if let Some(encoded) = data.as_str() {
            let decoded = STANDARD.decode(encoded).map_err(|_| unavailable())?;
            let data: Value = serde_json::from_slice(&decoded).map_err(|_| unavailable())?;
            return Ok(data);
        }
        Ok(data.clone())
    }

    /// Initialization check for admission readiness: the API Server answered
    /// its readiness probe on the management origin. This is a startup gate
    /// only — after initialization, API Server outages are runtime failures
    /// surfaced by individual requests (the readiness flag never flips back,
    /// so a shared-dependency outage cannot pull every Activator replica out
    /// of selection at once).
    pub async fn reachable(&self) -> Result<(), EnvironmentError> {
        let url = self
            .base
            .join("/readyz")
            .map_err(|_| EnvironmentError::Invalid("invalid API Server URL".into()))?;
        let response = self
            .client
            .get(url)
            .timeout(self.timeout)
            .send()
            .await
            .map_err(|_| EnvironmentError::Unavailable("API Server connection failed".into()))?;
        if !response.status().is_success() {
            return Err(EnvironmentError::Unavailable(
                "API Server is not ready".into(),
            ));
        }
        Ok(())
    }

    async fn volume_request(
        &self,
        tenant: &str,
        owner: &str,
        spec: Option<&adx_agent_core::volumes::VolumeSpec>,
    ) -> Result<Value, EnvironmentError> {
        validate_identity(tenant)?;
        validate_identity(owner)?;
        let uncertain = || {
            EnvironmentError::OutcomeUnknown(
                "Volume management response unavailable; retry same identity".into(),
            )
        };
        let mut url = self
            .base
            .join(if spec.is_some() {
                "/api/environment/v1/volumes"
            } else {
                "/api/environment/v1/volume-owners"
            })
            .map_err(|_| EnvironmentError::Invalid("invalid Volume URL".into()))?;
        let (builder, _) = if let Some(spec) = spec {
            spec.validate().map_err(EnvironmentError::Invalid)?;
            let mut input = serde_json::to_value(spec)
                .map_err(|_| EnvironmentError::Invalid("invalid Volume definition".into()))?;
            input["owner_id"] = json!(owner);
            self.apply_auth(
                self.client.request(Method::POST, url).json(&input),
                tenant,
                || EnvironmentError::Invalid("Platform tenant credential is not configured".into()),
            )?
        } else {
            url.path_segments_mut()
                .map_err(|_| EnvironmentError::Invalid("invalid Volume URL".into()))?
                .push(owner);
            self.apply_auth(self.client.request(Method::DELETE, url), tenant, || {
                EnvironmentError::Invalid("Platform tenant credential is not configured".into())
            })?
        };
        let mut request = builder.timeout(self.timeout);
        request = request.header(
            "x-request-id",
            environment_request::operation_id("volumes", tenant, owner)?,
        );
        let mut response = request.send().await.map_err(|_| uncertain())?;
        let status = response.status();
        if !status.is_success() {
            return Err(match status {
                StatusCode::BAD_REQUEST => {
                    EnvironmentError::Invalid("Volume request rejected".into())
                }
                StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => {
                    EnvironmentError::Invalid("Volume request credentials rejected".into())
                }
                StatusCode::NOT_FOUND => EnvironmentError::NotFound,
                StatusCode::CONFLICT => {
                    EnvironmentError::Conflict("Volume is still referenced or occupied".into())
                }
                StatusCode::NOT_IMPLEMENTED => {
                    EnvironmentError::Unsupported("Volume management unavailable".into())
                }
                _ => uncertain(),
            });
        }
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|_| uncertain())? {
            if chunk.len() > limits::HTTP_JSON_BYTES.saturating_sub(body.len()) {
                return Err(uncertain());
            }
            body.extend_from_slice(&chunk);
        }
        let value: Value = serde_json::from_slice(&body).map_err(|_| uncertain())?;
        if value["code"] != 200 {
            return Err(uncertain());
        }
        match &value["data"] {
            Value::String(encoded) => {
                serde_json::from_slice(&STANDARD.decode(encoded).map_err(|_| uncertain())?)
                    .map_err(|_| uncertain())
            }
            Value::Null if spec.is_none() => Ok(Value::Null),
            _ => Err(uncertain()),
        }
    }

    async fn request(
        &self,
        op: Operation,
        tenant: &str,
        id: &str,
        payload: Option<Value>,
        deadline: Option<u64>,
    ) -> Result<Option<Value>, EnvironmentError> {
        validate_identity(tenant)?;
        validate_identity(id)?;
        let (method, creation_attempt) = match op {
            Operation::Get => (Method::GET, 0),
            Operation::Create(attempt) => (Method::POST, attempt),
            Operation::Delete => (Method::DELETE, 0),
        };
        let read = matches!(op, Operation::Get);
        let create = matches!(op, Operation::Create(_));
        let delete = matches!(op, Operation::Delete);
        let mut url = self
            .base
            .join(if read {
                "/api/instances"
            } else {
                ENVIRONMENT_PATH
            })
            .map_err(|_| EnvironmentError::Invalid("invalid API Server URL".into()))?;
        if read {
            url.query_pairs_mut().append_pair("instance_id", id);
        } else if !create {
            url.path_segments_mut()
                .map_err(|_| EnvironmentError::Invalid("invalid API Server URL".into()))?
                .push(id);
        }
        let remaining = remaining_time(capped_deadline(deadline, self.timeout));
        if remaining.is_zero() {
            return Err(EnvironmentError::Unavailable(
                "Environment deadline expired before submission".into(),
            ));
        }
        let (builder, _) = self.apply_auth(self.client.request(method, url), tenant, || {
            EnvironmentError::Unavailable("Platform tenant credential is not configured".into())
        })?;
        let mut request = builder.timeout(remaining);
        if !read {
            request = request.header(
                "x-request-id",
                if create {
                    environment_request::creation_operation_id(tenant, id, creation_attempt)?
                } else {
                    environment_request::operation_id("delete", tenant, id)?
                },
            );
        }
        if let Some(payload) = payload {
            request = request.json(&payload);
        }
        let uncertain = || {
            if read {
                EnvironmentError::Unavailable("Environment read failed".into())
            } else {
                EnvironmentError::OutcomeUnknown(
                    "Environment write response unavailable; query the original ID".into(),
                )
            }
        };
        let mut response = request.send().await.map_err(|error| {
            if error.is_connect() {
                EnvironmentError::Unavailable("API Server connection failed".into())
            } else {
                uncertain()
            }
        })?;
        let status = response.status();
        if response
            .content_length()
            .is_some_and(|n| n > limits::HTTP_JSON_BYTES as u64)
        {
            return Err(uncertain());
        }
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|_| uncertain())? {
            if chunk.len() > limits::HTTP_JSON_BYTES.saturating_sub(body.len()) {
                return Err(uncertain());
            }
            body.extend_from_slice(&chunk);
        }
        if (read || create) && status == StatusCode::NOT_FOUND {
            let value: Value = serde_json::from_slice(&body).map_err(|_| uncertain())?;
            let error = &value["error"];
            // A proxy/router 404 does not prove the bound Environment is absent.
            if value["code"] == 404
                && error["code"] == "NOT_FOUND"
                && error["retry"] == "never"
                && error["outcome"] == "terminal"
                && error["environmentId"] == id
            {
                return if read {
                    Ok(None)
                } else {
                    Err(EnvironmentError::NotFound)
                };
            }
            return Err(uncertain());
        }
        if !status.is_success() {
            if create && status == StatusCode::CONFLICT {
                if let Ok(value) = serde_json::from_slice::<Value>(&body) {
                    let request_id =
                        environment_request::creation_operation_id(tenant, id, creation_attempt)?;
                    if let Some(error) =
                        environment_request::creation_conflict(&value, id, &request_id)
                    {
                        return Err(error);
                    }
                }
            }
            if create && status == StatusCode::GATEWAY_TIMEOUT {
                if let Ok(value) = serde_json::from_slice::<Value>(&body) {
                    if let Some(error) = environment_request::scheduling_cancellation(&value) {
                        return Err(error);
                    }
                }
            }
            // Keep explicit DELETE absence distinct from authentication and transport failures.
            return Err(match status {
                StatusCode::BAD_REQUEST => {
                    EnvironmentError::Invalid("API Server rejected request".into())
                }
                StatusCode::CONFLICT => {
                    EnvironmentError::Conflict("Environment identity/specification conflict".into())
                }
                StatusCode::NOT_FOUND if delete => EnvironmentError::NotFound,
                StatusCode::FORBIDDEN => {
                    EnvironmentError::Unavailable("API Server permission denied".into())
                }
                StatusCode::UNAUTHORIZED => {
                    EnvironmentError::Unavailable("API Server credential rejected".into())
                }
                StatusCode::NOT_IMPLEMENTED => {
                    EnvironmentError::Unsupported("Environment capability unavailable".into())
                }
                _ => uncertain(),
            });
        }
        let value: Value = serde_json::from_slice(&body).map_err(|_| uncertain())?;
        if read {
            return Ok(Some(value));
        }
        if value.get("code").and_then(Value::as_u64) != Some(200) {
            return Err(uncertain());
        }
        let data = value.get("data").ok_or_else(uncertain)?;
        if create {
            let encoded = data.as_str().ok_or_else(uncertain)?;
            let decoded = STANDARD.decode(encoded).map_err(|_| uncertain())?;
            let result: Value = serde_json::from_slice(&decoded).map_err(|_| uncertain())?;
            Ok(Some(result))
        } else if data.is_null() {
            // API Server returns success only after deletion confirmation is published.
            Ok(Some(Value::Null))
        } else {
            Err(uncertain())
        }
    }

    /// Build the POST for one Environment lifecycle action, authenticated for the tenant.
    fn lifecycle_request(
        &self,
        tenant: &str,
        id: &str,
        action: &str,
    ) -> Result<reqwest::RequestBuilder, EnvironmentError> {
        validate_identity(tenant)?;
        validate_identity(id)?;
        let invalid = || EnvironmentError::Invalid("invalid API Server URL".into());
        let mut url = self.base.join(ENVIRONMENT_PATH).map_err(|_| invalid())?;
        url.path_segments_mut()
            .map_err(|_| invalid())?
            .push(id)
            .push(action);
        let (builder, _) =
            self.apply_auth(self.client.request(Method::POST, url), tenant, || {
                EnvironmentError::Unavailable("Platform tenant credential is not configured".into())
            })?;
        Ok(builder)
    }

    /// Complete a lifecycle write and return its decoded `data` payload. The request was
    /// sent, so an unreadable or unexpected response is an unknown outcome; the caller
    /// classifies an explicit missing target through `absent`.
    async fn lifecycle_response(
        &self,
        request: reqwest::RequestBuilder,
        absent: EnvironmentError,
    ) -> Result<Value, EnvironmentError> {
        let uncertain = || {
            EnvironmentError::OutcomeUnknown(
                "Environment lifecycle response unavailable; query the original ID".into(),
            )
        };
        let mut response = request.send().await.map_err(|error| {
            if error.is_connect() {
                EnvironmentError::Unavailable("API Server connection failed".into())
            } else {
                uncertain()
            }
        })?;
        let status = response.status();
        if response
            .content_length()
            .is_some_and(|n| n > limits::HTTP_JSON_BYTES as u64)
        {
            return Err(uncertain());
        }
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|_| uncertain())? {
            if chunk.len() > limits::HTTP_JSON_BYTES.saturating_sub(body.len()) {
                return Err(uncertain());
            }
            body.extend_from_slice(&chunk);
        }
        if !status.is_success() {
            return Err(match status {
                StatusCode::BAD_REQUEST => {
                    EnvironmentError::Invalid("API Server rejected request".into())
                }
                StatusCode::CONFLICT => {
                    EnvironmentError::Conflict("Environment lifecycle conflict".into())
                }
                StatusCode::NOT_FOUND => absent,
                StatusCode::UNAUTHORIZED => {
                    EnvironmentError::Unavailable("API Server credential rejected".into())
                }
                StatusCode::FORBIDDEN => {
                    EnvironmentError::Unavailable("API Server permission denied".into())
                }
                StatusCode::NOT_IMPLEMENTED => {
                    EnvironmentError::Unsupported("Environment capability unavailable".into())
                }
                _ => uncertain(),
            });
        }
        let value: Value = serde_json::from_slice(&body).map_err(|_| uncertain())?;
        if value.get("code").and_then(Value::as_u64) != Some(200) {
            return Err(uncertain());
        }
        let encoded = value
            .get("data")
            .and_then(Value::as_str)
            .ok_or_else(uncertain)?;
        let decoded = STANDARD.decode(encoded).map_err(|_| uncertain())?;
        serde_json::from_slice(&decoded).map_err(|_| uncertain())
    }

    async fn pause(
        &self,
        tenant: &str,
        id: &str,
        timeout_seconds: u64,
        operation_id: String,
    ) -> Result<EnvironmentObservation, EnvironmentError> {
        if !(1..=3600).contains(&timeout_seconds) {
            return Err(EnvironmentError::Invalid(
                "pause timeout_seconds out of API bounds 1..=3600".into(),
            ));
        }
        let request = self
            .lifecycle_request(tenant, id, "pause")?
            .timeout(environment_request::pause_response_timeout(timeout_seconds))
            .header("x-adx-request-id", operation_id)
            .json(&environment_request::pause_input(timeout_seconds));
        // A pause is a write: a missing target is unknown (re-query the original ID),
        // not confirmed absence, matching the gateway bridge's write semantics. This
        // mirrors the create path, where only delete maps NOT_FOUND to confirmed absence.
        let result = self
            .lifecycle_response(
                request,
                EnvironmentError::OutcomeUnknown(
                    "Environment pause response unavailable; query the original ID".into(),
                ),
            )
            .await?;
        paused(tenant, id, &result)
    }

    async fn resume(
        &self,
        tenant: &str,
        id: &str,
    ) -> Result<EnvironmentObservation, EnvironmentError> {
        let request = self
            .lifecycle_request(tenant, id, "resume")?
            .timeout(self.timeout)
            .header(
                "x-adx-request-id",
                environment_request::resume_operation_id(tenant, id)?,
            );
        // The caller confirmed the Environment before sending, so an explicit missing
        // target is a definite rejection rather than an unknown outcome.
        let result = self
            .lifecycle_response(
                request,
                EnvironmentError::Conflict("Environment is not available for resume".into()),
            )
            .await?;
        resumed(tenant, id, &result)
    }
}
#[async_trait]
impl Environment for HttpEnvironment {
    async fn update_snapshot_reference(
        &self,
        tenant: &str,
        id: &str,
        change: &adx_agent_core::environment::SnapshotChange,
    ) -> Result<(), EnvironmentError> {
        validate_identity(id)?;
        let invalid = || EnvironmentError::Invalid("invalid snapshot reference URL".into());
        let mut url = self
            .base
            .join("/api/environment/v1/snapshot-references/")
            .map_err(|_| invalid())?;
        url.path_segments_mut()
            .map_err(|_| invalid())?
            .pop_if_empty()
            .push(id);
        let unknown =
            || EnvironmentError::OutcomeUnknown("snapshot reference outcome unknown".into());
        let (mut builder, sent_service_auth) =
            self.apply_auth(self.client.request(Method::PUT, url), tenant, || {
                EnvironmentError::Invalid("Platform tenant credential is not configured".into())
            })?;
        if !sent_service_auth {
            let service_token = match &self.service_token {
                Some(token) => token.clone(),
                None => std::env::var("ADX_ACTIVATOR_SERVICE_TOKEN").map_err(|_| {
                    EnvironmentError::Invalid("Activator service identity required".into())
                })?,
            };
            builder = builder.header(
                "x-adx-agent-authorization",
                format!("Bearer {service_token}"),
            );
        }
        let response = builder.json(change).send().await.map_err(|_| unknown())?;
        match response.status() {
            status if status.is_success() => Ok(()),
            StatusCode::SERVICE_UNAVAILABLE
                if response
                    .headers()
                    .get(adx_core::snapshots::ADMISSION_STALE_HEADER)
                    .is_some_and(|value| value == "true") =>
            {
                Err(EnvironmentError::SnapshotAdmissionStale)
            }
            StatusCode::NOT_FOUND => Err(EnvironmentError::NotFound),
            StatusCode::CONFLICT => Err(EnvironmentError::Conflict(
                "snapshot in use or protection changed".into(),
            )),
            StatusCode::BAD_REQUEST => Err(EnvironmentError::Invalid(
                "invalid snapshot reference request".into(),
            )),
            _ => Err(unknown()),
        }
    }

    fn freeze_preparation(
        &self,
        tenant: &str,
        id: &str,
        seed: &adx_agent_core::prewarm::SeedExecution,
    ) -> Result<Option<Value>, EnvironmentError> {
        environment_request::seed_input(
            tenant,
            id,
            seed,
            self.timeout,
            self.platform_egress.as_ref(),
        )
        .map(Some)
    }

    async fn prepare_snapshot(
        &self,
        tenant: &str,
        id: &str,
        seed: &adx_agent_core::prewarm::SeedExecution,
        deadline_unix_ms: u64,
    ) -> Result<adx_agent_core::prewarm::SeedResult, EnvironmentError> {
        let mut input = environment_request::seed_input(
            tenant,
            id,
            seed,
            self.timeout,
            self.platform_egress.as_ref(),
        )?;
        input["registration_deadline_unix_ms"] = serde_json::json!(deadline_unix_ms);
        let invalid = || EnvironmentError::Invalid("invalid snapshot preparation URL".into());
        let mut url = self
            .base
            .join("/api/environment/v1/snapshot-preparations/")
            .map_err(|_| invalid())?;
        url.path_segments_mut()
            .map_err(|_| invalid())?
            .pop_if_empty()
            .push(id);
        let unknown =
            || EnvironmentError::OutcomeUnknown("snapshot preparation result unknown".into());
        let (builder, _) =
            self.apply_auth(self.client.request(Method::PUT, url), tenant, || {
                EnvironmentError::Unavailable("Platform tenant credential is not configured".into())
            })?;
        let mut response = builder
            .timeout(self.timeout)
            .json(&input)
            .send()
            .await
            .map_err(|_| unknown())?;
        if !response.status().is_success() {
            return Err(match response.status() {
                StatusCode::BAD_REQUEST => {
                    EnvironmentError::Invalid("Platform rejected the seed specification".into())
                }
                _ => unknown(),
            });
        }
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|_| unknown())? {
            if chunk.len() > limits::HTTP_JSON_BYTES.saturating_sub(body.len()) {
                return Err(unknown());
            }
            body.extend_from_slice(&chunk);
        }
        let value: Value = serde_json::from_slice(&body).map_err(|_| unknown())?;
        let data = value
            .get("data")
            .and_then(Value::as_str)
            .ok_or_else(unknown)?;
        let decoded = STANDARD.decode(data).map_err(|_| unknown())?;
        serde_json::from_slice(&decoded).map_err(|_| unknown())
    }
    async fn snapshot_revision(&self, tenant: &str, id: &str) -> Result<u64, EnvironmentError> {
        self.snapshot_metadata(tenant, id)
            .await?
            .get("revision")
            .and_then(Value::as_u64)
            .ok_or_else(|| EnvironmentError::Unavailable("snapshot revision unavailable".into()))
    }
    async fn golden_available(
        &self,
        tenant: &str,
        id: &str,
        image: &str,
        runtime: &str,
    ) -> Result<bool, EnvironmentError> {
        environment_request::check_golden(
            &self.snapshot_metadata(tenant, id).await?,
            id,
            image,
            runtime,
        )
    }
    async fn ensure_volume(
        &self,
        tenant: &str,
        owner: &str,
        spec: &adx_agent_core::volumes::VolumeSpec,
    ) -> Result<adx_agent_core::volumes::VolumeRef, EnvironmentError> {
        environment_request::volume_reference(
            &self.volume_request(tenant, owner, Some(spec)).await?,
            tenant,
            &spec.id,
        )
    }
    async fn release_volumes(&self, tenant: &str, owner: &str) -> Result<(), EnvironmentError> {
        self.volume_request(tenant, owner, None).await.map(|_| ())
    }
    fn validate_execution(&self, execution: &ExecutionSpec) -> Result<(), EnvironmentError> {
        environment_request::validate_execution(execution)
    }
    async fn create(
        &self,
        request: &CreateEnvironment,
    ) -> Result<EnvironmentObservation, EnvironmentError> {
        let payload = environment_request::create_input(
            request,
            self.timeout,
            self.platform_egress.as_ref(),
        )?;
        let result = self
            .request(
                Operation::Create(request.creation_attempt),
                &request.tenant,
                &request.id,
                Some(payload),
                request.deadline_unix_ms,
            )
            .await?
            .ok_or_else(|| EnvironmentError::OutcomeUnknown("missing create result".into()))?;
        environment_request::created(&request.tenant, &request.id, &result)
    }
    async fn get(
        &self,
        tenant: &str,
        id: &str,
    ) -> Result<Option<EnvironmentObservation>, EnvironmentError> {
        let Some(value) = self.request(Operation::Get, tenant, id, None, None).await? else {
            return Ok(None);
        };
        let rows = value
            .as_array()
            .filter(|rows| rows.len() == 1)
            .ok_or_else(|| {
                EnvironmentError::Unavailable("invalid API Server instance response".into())
            })?;
        environment_request::observed(tenant, id, &rows[0]).map(Some)
    }
    async fn delete(
        &self,
        tenant: &str,
        id: &str,
    ) -> Result<EnvironmentObservation, EnvironmentError> {
        self.request(
            Operation::Delete,
            tenant,
            id,
            Some(json!({"timeoutSeconds":self.timeout.as_secs().max(1)})),
            None,
        )
        .await?;
        Ok(observation(tenant, id, EnvironmentPhase::Deleted))
    }
    async fn pause(
        &self,
        tenant: &str,
        id: &str,
        timeout_seconds: u64,
    ) -> Result<EnvironmentObservation, EnvironmentError> {
        let operation = environment_request::pause_operation_id(tenant, id)?;
        HttpEnvironment::pause(self, tenant, id, timeout_seconds, operation).await
    }
    async fn pause_candidate(
        &self,
        tenant: &str,
        id: &str,
        timeout_seconds: u64,
    ) -> Result<EnvironmentObservation, EnvironmentError> {
        let mut operation = environment_request::pause_operation_id(tenant, id)?;
        // Keep the original candidate's first operation ID stable across upgrades.
        operation.push_str("-a0");
        HttpEnvironment::pause(self, tenant, id, timeout_seconds, operation).await
    }
    async fn pause_with_new_identity(
        &self,
        tenant: &str,
        id: &str,
        timeout_seconds: u64,
    ) -> Result<EnvironmentObservation, EnvironmentError> {
        let operation = environment_request::pause_unique_operation_id(tenant, id)?;
        HttpEnvironment::pause(self, tenant, id, timeout_seconds, operation).await
    }
    async fn resume(
        &self,
        tenant: &str,
        id: &str,
    ) -> Result<EnvironmentObservation, EnvironmentError> {
        HttpEnvironment::resume(self, tenant, id).await
    }
}
