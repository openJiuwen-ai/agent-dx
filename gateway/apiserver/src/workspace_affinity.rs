//! Prefer the node that owns a referenced Workspace.
//!
//! Workspace ownership is derived lexically from local bind mounts because the
//! API server may not share a filesystem with the node that stores the mount.
//! The owner is injected as a soft preference: an owner without free capacity
//! or an offline owner does not block placement on another node, which can
//! still reach the Workspace through autofs and NFS.
use crate::config::{Config, WorkspaceAffinity, WorkspaceAffinityErrorPolicy};
use adx_protocol::control as pb;
use serde::Deserialize;
use std::{
    collections::BTreeSet,
    path::{Component, Path},
    time::Duration,
};
use tonic::Status;

const NODE_ID: &str = "NODE_ID";
const CONFLICT: &str = "explicit node constraint conflicts with Workspace ownership";
/// The owner preference competes with the other node preferences supplied by
/// the caller. It is deliberately a preference, not a requirement: the
/// scheduler still rejects the owner when it has no capacity or is offline.
const PREFERENCE_WEIGHT: u32 = 1;

/// Directory name directly below `root` identifies the Workspace owner.
/// Comparison is lexical: mounts are resolved on the node, not on this host.
pub fn derive_owner(root: &Path, mounts: &[pb::MountSpec]) -> Result<Option<String>, Status> {
    let Some(root) = segments(root) else {
        return Ok(None);
    };
    if root.is_empty() {
        return Ok(None);
    }
    let mut owners = BTreeSet::new();
    for path in local_paths(mounts) {
        match classify(&root, Path::new(path)) {
            MountPath::Outside => {}
            MountPath::Owner(owner) => {
                owners.insert(owner);
            }
            // A traversal or non-UTF-8 path may still resolve below the root
            // on the node. Guessing would silently place the Environment on
            // the wrong node, so the request follows the error policy.
            MountPath::Ambiguous => {
                return Err(Status::invalid_argument(
                    "Workspace mount path cannot be resolved lexically",
                ))
            }
        }
    }
    match owners.len() {
        0 => Ok(None),
        1 => Ok(owners.into_iter().next()),
        _ => Err(Status::invalid_argument(
            "environment mounts reference multiple Workspace owners",
        )),
    }
}

pub(crate) fn local_paths(mounts: &[pb::MountSpec]) -> impl Iterator<Item = &str> {
    mounts.iter().filter_map(|mount| {
        let pb::mount_spec::MountSource::Source(source) = mount.mount_source.as_ref()? else {
            return None;
        };
        let pb::storage_source::Source::Local(path) = source.source.as_ref()? else {
            return None;
        };
        Some(path.as_str())
    })
}

enum MountPath {
    Outside,
    Owner(String),
    Ambiguous,
}

/// Resolve an absolute mount path against the workspace root without touching
/// the filesystem. Parent traversal is applied lexically and marks the path
/// ambiguous because the node may resolve it through symbolic links.
fn classify(root: &[String], path: &Path) -> MountPath {
    if !path.is_absolute() {
        return MountPath::Outside;
    }
    let mut parts = Vec::new();
    let mut ambiguous = false;
    for component in path.components() {
        match component {
            Component::RootDir => parts.clear(),
            Component::CurDir => {}
            Component::Normal(value) => match value.to_str() {
                Some(value) => parts.push(value.to_owned()),
                None => ambiguous = true,
            },
            Component::ParentDir => {
                ambiguous = true;
                parts.pop();
            }
            Component::Prefix(_) => return MountPath::Outside,
        }
    }
    if parts.len() <= root.len() || parts[..root.len()] != root[..] {
        return MountPath::Outside;
    }
    let Some(owner) = parts.get(root.len()).cloned() else {
        return MountPath::Outside;
    };
    if owner.is_empty() {
        return MountPath::Outside;
    }
    if ambiguous {
        return MountPath::Ambiguous;
    }
    MountPath::Owner(owner)
}

/// Normalize the workspace root into ordinary components.
fn segments(path: &Path) -> Option<Vec<String>> {
    if !path.is_absolute() {
        return None;
    }
    let mut parts = Vec::new();
    for component in path.components() {
        match component {
            Component::RootDir | Component::CurDir => {}
            Component::Normal(value) => parts.push(value.to_str()?.to_owned()),
            Component::ParentDir | Component::Prefix(_) => return None,
        }
    }
    Some(parts)
}

/// Add the owner node as a soft preference without narrowing placement.
///
/// The scheduler filters out an owner that is offline or out of capacity and
/// falls back to another node, which reaches the Workspace through autofs and
/// NFS. Hard constraints supplied by the caller are never rewritten:
///
/// * `required_node` entries and the terms of a required Node placement group
///   are disjunctions, so at least one alternative must admit the owner for the
///   preference to be worth adding;
/// * a required anti group that rejects the owner makes the preference
///   irrelevant, so the caller's explicit placement wins.
pub fn prefer_node(policy: &mut pb::SchedulingPolicy, node_id: &str) -> Result<(), Status> {
    if !policy.required_node.is_empty() && !policy.required_node.iter().any(|s| admits(s, node_id))
    {
        return Err(conflict());
    }
    let empty = pb::LabelSelector::default();
    for group in policy
        .placement_groups
        .iter()
        .filter(|group| group.target == pb::PlacementTarget::Node as i32 && group.required)
    {
        if group.anti {
            // An anti group rejects a node that matches any term. Only proven
            // matches conflict; labels this server cannot observe stay unknown.
            if group
                .terms
                .iter()
                .any(|term| definitely_matches(term.selector.as_ref().unwrap_or(&empty), node_id))
            {
                return Err(conflict());
            }
        } else if !group
            .terms
            .iter()
            .any(|term| admits(term.selector.as_ref().unwrap_or(&empty), node_id))
        {
            return Err(conflict());
        }
    }
    policy.preferred_node.push(pb::WeightedSelector {
        selector: Some(pb::LabelSelector {
            expressions: vec![pb::LabelRequirement {
                key: NODE_ID.into(),
                op: pb::SelectorOp::In as i32,
                values: vec![node_id.to_owned()],
            }],
            ..Default::default()
        }),
        weight: PREFERENCE_WEIGHT,
    });
    Ok(())
}

fn conflict() -> Status {
    Status::invalid_argument(CONFLICT)
}

/// Whether a selector can match a node whose `NODE_ID` is `node_id`.
///
/// Only `NODE_ID` is known here. Requirements on other labels are treated as
/// satisfiable, so `true` means "not proven to conflict".
fn admits(selector: &pb::LabelSelector, node_id: &str) -> bool {
    if selector
        .match_labels
        .get(NODE_ID)
        .is_some_and(|value| value != node_id)
    {
        return false;
    }
    selector
        .expressions
        .iter()
        .filter(|expression| expression.key == NODE_ID)
        .all(|expression| requirement_matches(expression, node_id))
}

/// Whether the selector is proven to match the owner node. Selectors that
/// constrain any other label cannot be proven and return `false`.
fn definitely_matches(selector: &pb::LabelSelector, node_id: &str) -> bool {
    let node_only = selector.match_labels.keys().all(|key| key == NODE_ID)
        && selector
            .expressions
            .iter()
            .all(|expression| expression.key == NODE_ID);
    node_only && admits(selector, node_id)
}

/// Mirror the scheduler's `NODE_ID` comparison semantics.
fn requirement_matches(expression: &pb::LabelRequirement, node_id: &str) -> bool {
    let contains = expression.values.iter().any(|value| value == node_id);
    match pb::SelectorOp::try_from(expression.op) {
        Ok(pb::SelectorOp::In) => contains,
        Ok(pb::SelectorOp::NotIn) => !contains,
        Ok(pb::SelectorOp::Exists) => true,
        Ok(pb::SelectorOp::DoesNotExist) => false,
        Ok(pb::SelectorOp::Gt) => compare(node_id, expression, |actual, bound| actual > bound),
        Ok(pb::SelectorOp::Lt) => compare(node_id, expression, |actual, bound| actual < bound),
        Ok(pb::SelectorOp::Unspecified) | Err(_) => true,
    }
}

fn compare(
    node_id: &str,
    expression: &pb::LabelRequirement,
    test: impl FnOnce(i64, i64) -> bool,
) -> bool {
    node_id
        .parse::<i64>()
        .ok()
        .zip(
            expression
                .values
                .first()
                .and_then(|value| value.parse::<i64>().ok()),
        )
        .is_some_and(|(actual, bound)| test(actual, bound))
}

#[derive(Deserialize)]
struct Record {
    #[serde(default)]
    node_id: Option<String>,
    /// Current Home address. Null or absent when Meta has no live session for
    /// that node. `node_id` alone is the last registered owner, not proof the
    /// node can still serve the workspace.
    #[serde(default)]
    node_ip: Option<String>,
    #[serde(default)]
    state: Option<String>,
}

#[derive(Deserialize)]
struct PathRecord {
    owner: String,
    node_id: String,
    state: String,
}

#[derive(Debug)]
pub(crate) enum ResolutionFailure {
    Miss,
    Unsupported,
    Conflict,
    Timeout,
    Error,
}

impl ResolutionFailure {
    pub(crate) fn label(&self) -> &'static str {
        match self {
            Self::Miss => "miss",
            Self::Unsupported => "unsupported",
            Self::Conflict => "conflict",
            Self::Timeout => "timeout",
            Self::Error => "error",
        }
    }
}

/// Queries the per-node Workspace HTTP API that owns the ownership record.
pub struct WorkspaceAffinityResolver {
    config: WorkspaceAffinity,
    http: Result<reqwest::Client, String>,
}

impl WorkspaceAffinityResolver {
    /// Build a resolver even when the HTTP client cannot be created. The
    /// failure is reported per request so `fail_closed` keeps its guarantee and
    /// `fail_open` records a fallback instead of silently disabling affinity.
    pub fn from_config(api: &Config) -> Option<Self> {
        let mut config = api
            .workspace_affinity
            .as_ref()
            .filter(|a| a.enabled)?
            .clone();
        if config.endpoints.is_empty() {
            let scheme = match api.internal_security {
                adx_transport::rpc::SecurityMode::Mtls => "https",
                adx_transport::rpc::SecurityMode::Network => "http",
            };
            config.endpoints.push(format!("{scheme}://127.0.0.1:18889"));
        }
        let http = Self::client(&config, api)
            .map_err(|error| format!("invalid Workspace HTTP client: {error}"));
        Some(Self { config, http })
    }

    fn client(
        config: &WorkspaceAffinity,
        api: &Config,
    ) -> Result<reqwest::Client, Box<dyn std::error::Error>> {
        let mut builder = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(config.timeout_seconds));
        if url::Url::parse(&config.endpoints[0])?.scheme() == "https" {
            let ca = reqwest::Certificate::from_pem_bundle(&std::fs::read(&api.ca)?)?;
            let mut pem = std::fs::read(&api.certificate)?;
            pem.push(b'\n');
            pem.extend(std::fs::read(&api.private_key)?);
            builder = builder
                .https_only(true)
                .tls_certs_only(ca)
                .identity(reqwest::Identity::from_pem(&pem)?);
        }
        Ok(builder.build()?)
    }

    pub fn init_error(&self) -> Option<&str> {
        self.http.as_ref().err().map(String::as_str)
    }

    pub fn root(&self) -> &Path {
        &self.config.root
    }

    /// Whether this failure may be downgraded to ordinary scheduling.
    ///
    /// `fail_open` never lets ownership resolution block creation: unregistered
    /// owners, unready records, homes with no reachable address, malformed
    /// responses and request conflicts are logged and the Environment is
    /// scheduled without affinity.
    pub fn may_fall_back(&self, _error: &Status) -> bool {
        self.config.on_error == WorkspaceAffinityErrorPolicy::FailOpen
    }

    /// One deadline covers all endpoints and reading the response body.
    pub(crate) async fn resolve_paths(
        &self,
        paths: &[&str],
        request_id: &str,
    ) -> Result<String, ResolutionFailure> {
        use ResolutionFailure::{Conflict, Error, Miss, Timeout, Unsupported};
        let http = self.http.as_ref().map_err(|_| Error)?;
        let budget = Duration::from_secs(self.config.timeout_seconds);
        tokio::time::timeout(budget, async {
            let body = serde_json::json!({"paths": paths});
            for endpoint in &self.config.endpoints {
                let mut url = url::Url::parse(endpoint).map_err(|_| Error)?;
                url.path_segments_mut()
                    .map_err(|_| Error)?
                    .pop_if_empty()
                    .extend(["v1", "workspace-locations", "resolve"]);
                let response = match http
                    .post(url)
                    .header("x-request-id", request_id)
                    .json(&body)
                    .send()
                    .await
                {
                    Ok(response) => response,
                    Err(error) if error.is_timeout() => return Err(Timeout),
                    Err(_) => continue,
                };
                match response.status() {
                    reqwest::StatusCode::OK => {
                        let record: PathRecord = response.json().await.map_err(|_| Error)?;
                        if record.state != "ready"
                            || record.owner.trim().is_empty()
                            || record.node_id.trim().is_empty()
                        {
                            return Err(Error);
                        }
                        return Ok(record.node_id);
                    }
                    reqwest::StatusCode::NOT_FOUND => {
                        let body = response.bytes().await.map_err(|_| Error)?;
                        return Err(match serde_json::from_slice::<serde_json::Value>(&body) {
                            Ok(value) if value["error"] == "not_found" => Miss,
                            Ok(_) => Error,
                            Err(_) => Unsupported,
                        });
                    }
                    reqwest::StatusCode::CONFLICT => return Err(Conflict),
                    status if status.is_server_error() => continue,
                    _ => return Err(Error),
                }
            }
            Err(Error)
        })
        .await
        .map_err(|_| Timeout)?
    }

    /// Resolve the owning node, failing over only for transport and server errors.
    pub async fn node_id(&self, owner: &str) -> Result<String, Status> {
        let http = self.http.as_ref().map_err(|error| {
            Status::unavailable(format!("Workspace affinity is unavailable: {error}"))
        })?;
        let mut retry = Status::unavailable("Workspace directory unavailable");
        for endpoint in &self.config.endpoints {
            match Self::lookup(http, endpoint, owner).await {
                Ok(node_id) => return Ok(node_id),
                Err((error, true)) => retry = error,
                Err((error, false)) => return Err(error),
            }
        }
        Err(retry)
    }

    async fn lookup(
        http: &reqwest::Client,
        endpoint: &str,
        owner: &str,
    ) -> Result<String, (Status, bool)> {
        let mut url = url::Url::parse(endpoint)
            .map_err(|_| (Status::internal("invalid Workspace endpoint"), false))?;
        {
            let mut path = url
                .path_segments_mut()
                .map_err(|_| (Status::internal("invalid Workspace endpoint"), false))?;
            path.pop_if_empty();
            path.push("v1").push("workspaces").push(owner);
        }
        let response = http
            .get(url)
            .send()
            .await
            .map_err(|_| (Status::unavailable("Workspace directory unavailable"), true))?;
        let status = response.status();
        if status == reqwest::StatusCode::NOT_FOUND {
            return Err((
                Status::failed_precondition("Workspace is not registered"),
                false,
            ));
        }
        if matches!(
            status,
            reqwest::StatusCode::UNAUTHORIZED | reqwest::StatusCode::FORBIDDEN
        ) {
            return Err((
                Status::unavailable("Workspace directory rejected credentials"),
                false,
            ));
        }
        if !status.is_success() {
            return Err((
                Status::unavailable("Workspace directory request failed"),
                status.is_server_error(),
            ));
        }
        let body = response
            .bytes()
            .await
            .map_err(|_| (Status::unavailable("Workspace directory unavailable"), true))?;
        let record: Record = serde_json::from_slice(&body).map_err(|_| {
            (
                Status::internal("invalid Workspace directory response"),
                false,
            )
        })?;
        placement_node(record)
    }
}

/// A directory record is a placement target only when the Home is ready and
/// still has an address. HTTP 503 from lookup never reaches here: non-success
/// responses are rejected before the body is parsed, so a dead Home's `node_id`
/// is not copied into the scheduling preference.
fn placement_node(record: Record) -> Result<String, (Status, bool)> {
    if record.state.as_deref() != Some("ready") {
        return Err((Status::failed_precondition("Workspace is not ready"), false));
    }
    let reachable = record
        .node_ip
        .as_deref()
        .map(str::trim)
        .is_some_and(|ip| !ip.is_empty());
    if !reachable {
        return Err((
            Status::failed_precondition("Workspace home is not reachable"),
            false,
        ));
    }
    record
        .node_id
        .filter(|node| !node.trim().is_empty())
        .ok_or((
            Status::internal("Workspace directory returned no node"),
            false,
        ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn workspace_default_endpoint_uses_internal_security() {
        adx_transport::install_crypto_provider();
        for (mode, scheme) in [("mtls", "https"), ("network", "http")] {
            let api: Config = serde_json::from_value(json!({
                "listen": "127.0.0.1:8888", "internal_security": mode,
                "rpc_timeout_seconds": 30, "cache_entries": 1024, "auth_cache_ttl_seconds": 10,
                "workspace_affinity": {"root": "/home/agentos/users"}
            }))
            .unwrap();
            let resolver = WorkspaceAffinityResolver::from_config(&api).unwrap();
            assert_eq!(
                resolver.config.endpoints,
                [format!("{scheme}://127.0.0.1:18889")]
            );
        }
    }
}
