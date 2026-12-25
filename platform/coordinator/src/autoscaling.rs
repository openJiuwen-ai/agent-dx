//! Coordinator HTTP operations for external node autoscaling.
use crate::rpc::CoordinatorRpc;
use adx_core::{Error, Result as DomainResult};
use adx_protocol::control::{self as pb, coordinator_service_server::CoordinatorService};
use bytes::Bytes;
use futures_util::StreamExt;
use http_body_util::{combinators::BoxBody, BodyExt, Full, Limited, StreamBody};
use hyper::{
    body::{Frame, Incoming},
    Method, Request, Response, StatusCode,
};
use serde::Serialize;
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    convert::Infallible,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::net::TcpListener;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Code, Status};

#[derive(Debug)]
pub(crate) struct InstanceQuery {
    pub node_id: Option<String>,
    pub tenant_id: Option<String>,
    pub instance_id: Option<String>,
    pub offset: usize,
    pub page_size: usize,
}

impl InstanceQuery {
    fn parse(query: &HashMap<String, String>) -> DomainResult<Self> {
        if query.keys().any(|key| {
            !matches!(
                key.as_str(),
                "node_id" | "tenant_id" | "instance_id" | "page" | "page_size"
            )
        }) {
            return Err(Error::Invalid("unknown instance query parameter".into()));
        }
        let page = number(query, "page", 1, usize::MAX)?;
        let page_size = number(query, "page_size", 100, 1000)?;
        Ok(Self {
            node_id: text(query, "node_id")?,
            tenant_id: text(query, "tenant_id")?,
            instance_id: text(query, "instance_id")?,
            offset: (page - 1)
                .checked_mul(page_size)
                .ok_or_else(|| Error::Invalid("page offset overflow".into()))?,
            page_size,
        })
    }
}

#[derive(Serialize)]
pub(crate) struct InstanceView {
    #[serde(rename = "instanceID")]
    pub instance_id: String,
    pub tenant_id: String,
    pub node_id: String,
    pub generation: u64,
    pub revision: u64,
    pub status: String,
    pub resources_held: bool,
    pub invalidated: bool,
    pub restart_pending: bool,
    pub resume_pending: bool,
    pub recovery_pending: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub detached: bool,
}

#[derive(Serialize)]
pub(crate) struct InstancePage {
    pub count: usize,
    #[serde(rename = "instanceInfos")]
    pub instance_infos: Vec<InstanceView>,
    pub epoch: u64,
    pub revision: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub node: Option<NodeAdmission>,
}

#[derive(Serialize)]
pub(crate) struct NodeAdmission {
    pub node_id: String,
    pub scheduling_paused: bool,
    pub accepting_allocations: bool,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub admission_blockers: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub admission_session_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub admission_heartbeat_age_millis: Option<u64>,
}

fn text(query: &HashMap<String, String>, key: &str) -> DomainResult<Option<String>> {
    query
        .get(key)
        .map(|value| {
            if value.trim().is_empty() {
                Err(Error::Invalid(format!("{key} must not be blank")))
            } else {
                Ok(value.clone())
            }
        })
        .transpose()
}

fn number(
    query: &HashMap<String, String>,
    key: &str,
    default: usize,
    max: usize,
) -> DomainResult<usize> {
    query.get(key).map_or(Ok(default), |value| {
        value
            .parse::<usize>()
            .ok()
            .filter(|n| *n > 0 && *n <= max)
            .ok_or_else(|| Error::Invalid(format!("invalid {key}")))
    })
}

async fn dispatch(
    coordinator: &CoordinatorRpc,
    method: &Method,
    uri: &hyper::Uri,
) -> Result<Value, Status> {
    let mut query = HashMap::new();
    for (key, value) in url::form_urlencoded::parse(uri.query().unwrap_or("").as_bytes()) {
        if query.insert(key.into_owned(), value.into_owned()).is_some() {
            return Err(Status::invalid_argument("duplicate query parameter"));
        }
    }
    match (method, uri.path()) {
        (&Method::POST, "/global-scheduler/scaling_status") => {
            if query.len() != 3 {
                return Err(Status::invalid_argument("expected pool, task_id and state"));
            }
            let arg = |k: &str| {
                query
                    .get(k)
                    .map(String::as_str)
                    .ok_or_else(|| Status::invalid_argument("missing scale field"))
            };
            coordinator.report_expansion(arg("pool")?, arg("task_id")?, arg("state")?)?;
            Ok(json!({"status":"ok"}))
        }
        (&Method::GET, "/global-scheduler/scheduling_queue") => {
            let queue = coordinator
                .get_scheduling_queue(tonic::Request::new(pb::GetSchedulingQueueRequest {}))
                .await?
                .into_inner();
            Ok(queue_view(queue))
        }
        (&Method::POST | &Method::DELETE, "/global-scheduler/node/localschedulingstatus") => {
            let node_id = text(&query, "node_id")
                .map_err(adx_protocol::status)?
                .ok_or_else(|| Status::invalid_argument("node_id required"))?;
            let accepting = method == Method::DELETE;
            coordinator
                .set_node_scheduling(tonic::Request::new(pb::SetNodeSchedulingRequest {
                    node_id,
                    accepting_allocations: accepting,
                }))
                .await?;
            Ok(
                json!({"status": if accepting { "normal" } else { "evicting" }, "message": "success"}),
            )
        }
        (&Method::GET, "/instance-manager/query-tenant-instances") => {
            let page = coordinator
                .scaling_instances(InstanceQuery::parse(&query).map_err(adx_protocol::status)?)
                .await
                .map_err(adx_protocol::status)?;
            serde_json::to_value(page)
                .map_err(|_| Status::internal("instance query serialization failed"))
        }
        _ => Err(Status::not_found("autoscaling route not found")),
    }
}

fn queue_view(queue: pb::GetSchedulingQueueResponse) -> Value {
    let now: u64 = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX);
    let instances = queue
        .environments
        .into_iter()
        .filter_map(|pending| {
            let spec = pending.spec?;
            let resources = pending.demand.or(spec.resources).unwrap_or_default();
            let mut values = serde_json::Map::from_iter([
                ("cpu".into(), json!(format!("{}m", resources.cpu_millis))),
                (
                    "memory".into(),
                    json!(format!("{}Mi", resources.memory_bytes.div_ceil(1_048_576))),
                ),
                (
                    "Disk".into(),
                    json!(format!("{}Mi", resources.disk_bytes / 1_048_576)),
                ),
            ]);
            let mut gpu = 0u64;
            let mut npu = 0u64;
            if let Some(scheduling) = spec.scheduling {
                for device in scheduling.devices {
                    match pb::DeviceKind::try_from(device.kind).ok()? {
                        pb::DeviceKind::Gpu => gpu += u64::from(device.count),
                        pb::DeviceKind::Npu => npu += u64::from(device.count),
                        pb::DeviceKind::Unspecified => return None,
                    }
                }
            }
            if gpu > 0 {
                values.insert("GPU".into(), json!(gpu.to_string()));
            }
            if npu > 0 {
                values.insert("NPU".into(), json!(npu.to_string()));
            }
            Some(
                json!({"instanceID": spec.id, "requestID": spec.id, "kind": if pending.wake {"wake"} else {"normal"}, "resources": values,
            "schedulingRequirements": {"runtimeClass": spec.runtime_class},
            "enqueueTimeMs": pending.enqueue_time_millis.to_string(),
            "waitDurationMs": now.saturating_sub(pending.enqueue_time_millis).to_string()}),
            )
        })
        .collect::<Vec<_>>();
    json!({"count": instances.len(), "instanceInfos": instances})
}

type HttpBody = BoxBody<Bytes, Infallible>;

fn json_response(status: StatusCode, body: Value) -> Response<HttpBody> {
    let causal_id = body
        .get("causal_ref")
        .or_else(|| body.get("causal_event_id"))
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .map(str::to_owned);
    let mut response = Response::new(Full::new(Bytes::from(body.to_string())).boxed());
    *response.status_mut() = status;
    response.headers_mut().insert(
        hyper::header::CONTENT_TYPE,
        hyper::header::HeaderValue::from_static("application/json"),
    );
    response.headers_mut().insert(
        hyper::header::CACHE_CONTROL,
        hyper::header::HeaderValue::from_static("no-store"),
    );
    if let Some(id) = causal_id {
        if let Ok(val) = hyper::header::HeaderValue::from_str(&id) {
            response.headers_mut().insert(
                hyper::header::HeaderName::from_static("x-akernel-causal-event-id"),
                val,
            );
        }
    }
    response
}

fn merge_elasticity_headers(headers: &hyper::HeaderMap, value: &mut Value) -> DomainResult<()> {
    let Some(obj) = value.as_object_mut() else {
        return Ok(());
    };
    if let Some(raw_ep) = headers
        .get("x-akernel-orch-lease-epoch")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let hdr_ep = raw_ep
            .parse::<u64>()
            .map_err(|_| Error::Invalid("invalid X-AKernel-Orch-Lease-Epoch header".into()))?;
        match obj.get("orch_lease_epoch").and_then(Value::as_u64) {
            Some(body_ep) if body_ep > 0 && body_ep != hdr_ep => return Err(Error::Conflict),
            Some(body_ep) if body_ep > 0 => {}
            _ => {
                obj.insert("orch_lease_epoch".into(), Value::from(hdr_ep));
            }
        }
    }
    if let Some(hdr_owner) = headers
        .get("x-akernel-orch-lease-owner")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        match obj
            .get("orch_lease_owner")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(body_owner) if body_owner != hdr_owner => return Err(Error::Conflict),
            Some(_) => {}
            None => {
                obj.insert(
                    "orch_lease_owner".into(),
                    Value::String(hdr_owner.to_owned()),
                );
            }
        }
    }
    if let Some(raw_prev) = headers
        .get("x-akernel-causal-prev")
        .and_then(|v| v.to_str().ok())
    {
        let extra: Vec<String> = raw_prev
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .collect();
        if !extra.is_empty() {
            let entry = obj
                .entry("causal_prev")
                .or_insert_with(|| Value::Array(Vec::new()));
            if let Some(arr) = entry.as_array_mut() {
                for item in extra {
                    if !arr.iter().any(|v| v.as_str() == Some(item.as_str())) {
                        arr.push(Value::String(item));
                    }
                }
            }
        }
    }
    Ok(())
}

fn response(result: Result<Value, Status>) -> Response<HttpBody> {
    match result {
        Ok(value) => json_response(StatusCode::OK, value),
        Err(error) => {
            let status = match error.code() {
                Code::InvalidArgument => StatusCode::BAD_REQUEST,
                Code::NotFound => StatusCode::NOT_FOUND,
                Code::FailedPrecondition | Code::Aborted | Code::AlreadyExists => {
                    StatusCode::CONFLICT
                }
                Code::ResourceExhausted => StatusCode::TOO_MANY_REQUESTS,
                Code::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
                Code::DeadlineExceeded => StatusCode::GATEWAY_TIMEOUT,
                _ => StatusCode::INTERNAL_SERVER_ERROR,
            };
            json_response(
                status,
                json!({"error": {"code": format!("{:?}", error.code()), "message": error.message()}}),
            )
        }
    }
}

fn sse_response(rx: tokio::sync::mpsc::Receiver<Bytes>) -> Response<HttpBody> {
    let stream = ReceiverStream::new(rx).map(|chunk| Ok::<_, Infallible>(Frame::data(chunk)));
    let mut response = Response::new(BodyExt::boxed(StreamBody::new(stream)));
    *response.status_mut() = StatusCode::OK;
    response.headers_mut().insert(
        hyper::header::CONTENT_TYPE,
        hyper::header::HeaderValue::from_static("text/event-stream"),
    );
    response.headers_mut().insert(
        hyper::header::CACHE_CONTROL,
        hyper::header::HeaderValue::from_static("no-cache"),
    );
    response.headers_mut().insert(
        hyper::header::CONNECTION,
        hyper::header::HeaderValue::from_static("keep-alive"),
    );
    response
}

/// A dedicated service credential gates this route independently of management
/// network policy. Missing configuration disables it. Never log bearer values.
async fn model_wake(coordinator: &CoordinatorRpc, req: Request<Incoming>) -> Response<HttpBody> {
    let Some(path) = std::env::var_os("ADX_MODEL_WAKE_TOKEN_FILE") else {
        return response(Err(Status::not_found("wake sink disabled")));
    };
    let expected = tokio::fs::read_to_string(path)
        .await
        .ok()
        .and_then(|v| crate::auth::digest(v.trim()).ok());
    let supplied = req
        .headers()
        .get(hyper::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .and_then(|s| crate::auth::digest(s).ok());
    if expected.is_none() || expected != supplied {
        return json_response(StatusCode::UNAUTHORIZED, json!({"accepted":false}));
    }
    let delivery = req.uri().path() == "/v2/elasticity/llm/delivery";
    let waiting = req.uri().path() == "/v2/elasticity/llm/waiting";
    let Ok(body) = Limited::new(req.into_body(), 8192).collect().await else {
        return response(Err(Status::invalid_argument("invalid flight event")));
    };
    if delivery {
        return response(
            coordinator
                .completed_model_delivery(&body.to_bytes())
                .await
                .map(|id| json!({"accepted":true,"node_session":id})),
        );
    }
    if waiting {
        return response(
            coordinator
                .model_waiting(&body.to_bytes())
                .await
                .map(|checkpoint| json!({"checkpoint":checkpoint})),
        );
    }
    response(
        coordinator
            .accept_model_wake(&body.to_bytes())
            .await
            .map(|_| json!({"accepted":true,"durable":true})),
    )
}

/// Serve the Coordinator's private management HTTP interface.
/// Returns when accepting a connection fails; individual connections have a bounded lifetime.
pub async fn serve(listener: TcpListener, coordinator: CoordinatorRpc) -> std::io::Result<()> {
    loop {
        let (stream, _) = listener.accept().await?;
        let coordinator = coordinator.clone();
        tokio::spawn(async move {
            let service = hyper::service::service_fn(move |request: Request<Incoming>| {
                let coordinator = coordinator.clone();
                async move {
                    if request.method() == Method::POST
                        && matches!(
                            request.uri().path(),
                            "/v2/elasticity/llm/wake"
                                | "/v2/elasticity/llm/waiting"
                                | "/v2/elasticity/llm/delivery"
                        )
                    {
                        return Ok::<_, Infallible>(model_wake(&coordinator, request).await);
                    }
                    let result = if request.uri().path().starts_with("/v1/node-upgrades/")
                        || request
                            .uri()
                            .path()
                            .starts_with("/v1/node-process-maintenance/")
                    {
                        let (parts, body) = request.into_parts();
                        match Limited::new(body, 65_536).collect().await {
                            Ok(body) => match serde_json::from_slice::<Value>(&body.to_bytes())
                                .or_else(|error| {
                                    if parts.method == Method::GET {
                                        Ok(Value::Null)
                                    } else {
                                        Err(error)
                                    }
                                }) {
                                Ok(value) => match tokio::spawn(async move {
                                    if parts
                                        .uri
                                        .path()
                                        .starts_with("/v1/node-process-maintenance/")
                                    {
                                        return coordinator
                                            .process_maintenance_http(
                                                &parts.method,
                                                parts.uri.path(),
                                                value,
                                            )
                                            .await
                                            .map_err(adx_protocol::status);
                                    }
                                    coordinator
                                        .upgrade_http(&parts.method, parts.uri.path(), value)
                                        .await
                                        .map_err(adx_protocol::status)
                                })
                                .await
                                {
                                    Ok(result) => result,
                                    Err(_) => Err(Status::internal(
                                        "upgrade operation interrupted; query task",
                                    )),
                                },
                                Err(_) => {
                                    Err(Status::invalid_argument("JSON upgrade request required"))
                                }
                            },
                            Err(_) => Err(Status::invalid_argument(
                                "upgrade body exceeds limit or cannot be read",
                            )),
                        }
                    } else if request.method() == Method::GET
                        && request.uri().path().trim_end_matches('/') == "/v2/elasticity/events"
                    {
                        let rx = coordinator.subscribe_elasticity_events();
                        return Ok::<_, Infallible>(sse_response(rx));
                    } else if request.uri().path().starts_with("/v2/elasticity/") {
                        let (parts, body) = request.into_parts();
                        let mut query = HashMap::new();
                        let mut duplicate_query = false;
                        for (key, value) in
                            url::form_urlencoded::parse(parts.uri.query().unwrap_or("").as_bytes())
                        {
                            if query.insert(key.into_owned(), value.into_owned()).is_some() {
                                duplicate_query = true;
                                break;
                            }
                        }
                        if duplicate_query {
                            return Ok::<_, Infallible>(response(Err(Status::invalid_argument(
                                "duplicate query parameter",
                            ))));
                        }
                        match Limited::new(body, 262_144).collect().await {
                            Ok(body) => {
                                let raw = body.to_bytes();
                                let parsed = if raw.is_empty() {
                                    Ok(Value::Null)
                                } else {
                                    serde_json::from_slice::<Value>(&raw)
                                };
                                match parsed {
                                    Ok(mut value) => {
                                        if let Err(error) =
                                            merge_elasticity_headers(&parts.headers, &mut value)
                                        {
                                            return Ok::<_, Infallible>(response(Err(
                                                adx_protocol::status(error),
                                            )));
                                        }
                                        match coordinator
                                            .elasticity_http(
                                                &parts.method,
                                                parts.uri.path(),
                                                &query,
                                                value,
                                            )
                                            .await
                                        {
                                            Ok((status, payload)) => {
                                                return Ok::<_, Infallible>(json_response(
                                                    status, payload,
                                                ));
                                            }
                                            Err(error) => {
                                                return Ok::<_, Infallible>(response(Err(
                                                    adx_protocol::status(error),
                                                )));
                                            }
                                        }
                                    }
                                    Err(_) => {
                                        return Ok::<_, Infallible>(response(Err(
                                            Status::invalid_argument(
                                                "JSON elasticity request required",
                                            ),
                                        )));
                                    }
                                }
                            }
                            Err(_) => {
                                return Ok::<_, Infallible>(response(Err(
                                    Status::invalid_argument(
                                        "elasticity body exceeds limit or cannot be read",
                                    ),
                                )));
                            }
                        }
                    } else {
                        dispatch(&coordinator, request.method(), request.uri()).await
                    };
                    Ok::<_, Infallible>(response(result))
                }
            });
            let connection = hyper::server::conn::http1::Builder::new()
                .serve_connection(hyper_util::rt::TokioIo::new(stream), service);
            // 3600s maximum migration grace plus 1260s pause/recovery overhead.
            let _ = tokio::time::timeout(Duration::from_secs(4860), connection).await;
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn management_errors_preserve_status_payload_and_headers() {
        for (error, status, code) in [
            (
                adx_protocol::status(Error::NoCapacity),
                StatusCode::TOO_MANY_REQUESTS,
                "ResourceExhausted",
            ),
            (
                Status::unavailable("node RPC unavailable"),
                StatusCode::SERVICE_UNAVAILABLE,
                "Unavailable",
            ),
            (
                Status::internal("unexpected failure"),
                StatusCode::INTERNAL_SERVER_ERROR,
                "Internal",
            ),
        ] {
            let message = error.message().to_owned();
            let result = response(Err(error));
            assert_eq!(result.status(), status);
            assert_eq!(
                result.headers()[hyper::header::CONTENT_TYPE],
                "application/json"
            );
            assert_eq!(result.headers()[hyper::header::CACHE_CONTROL], "no-store");
            let bytes = result.into_body().collect().await.unwrap().to_bytes();
            let body: Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(body, json!({"error": {"code": code, "message": message}}));
        }
    }
}
