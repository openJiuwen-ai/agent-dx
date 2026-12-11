//! Reverse lookup from a host directory to the Environments mounted from it.
//!
//! The quota monitor samples a directory on the host and needs the sandboxes
//! using it; `GET /api/instances?host_path=...` answers that from the same
//! directory snapshot the instance list uses.
#[path = "support/http.rs"]
mod http;

use adx_apiserver::{clients::Clients, config::Config, contract, http::Api};
use adx_protocol::control as pb;
use futures_util::{Stream, StreamExt};
use http::request as send_http_request;
use serde_json::{json, Value};
use std::{pin::Pin, sync::Arc, time::Duration};
use tonic::{Request, Response, Status};

const ADMIN_KEY: &str = "admin-lookup-key-00000000000000000";
const TENANT_A_KEY: &str = "tenant-a-lookup-key-0000000000000";
const TENANT_B_KEY: &str = "tenant-b-lookup-key-0000000000000";

const WORKSPACES: &str = "/mnt/sfs/workspaces";

fn bind(host_path: &str, target: &str) -> Value {
    json!({"type": "bind", "host_path": host_path, "target": target, "options": ["rw"]})
}

fn record(
    tenant: &str,
    id: &str,
    state: pb::EnvironmentState,
    mounts: Value,
) -> pb::PublishedEnvironment {
    let caller = pb::CallerContext {
        tenant_id: tenant.into(),
        administrator: false,
    };
    let mut spec = contract::create_spec(
        json!({"name": id, "image": "app:v1", "mounts": mounts}),
        &caller,
    )
    .unwrap();
    spec.id = id.into();
    pb::PublishedEnvironment {
        record: Some(pb::EnvironmentRecord {
            observation: None,
            execution_artifacts: vec![],
            snapshot_source: None,
            spec: Some(spec),
            state: state as i32,
            assignment: Some(pb::Assignment {
                environment_id: id.into(),
                node_id: "node-1".into(),
                generation: 1,
                ..Default::default()
            }),
            revision: 1,
            ..Default::default()
        }),
        node_address: "127.0.0.1:1".into(),
        relay_address: "127.0.0.1:2".into(),
        compatibility: None,
    }
}

fn directory() -> Vec<pb::PublishedEnvironment> {
    vec![
        record(
            "tenant-a",
            "lookup-a1",
            pb::EnvironmentState::Running,
            json!([bind("/mnt/sfs/workspaces/tenant-a/user-1", "/home/jiuwen")]),
        ),
        record(
            "tenant-a",
            "lookup-a2",
            pb::EnvironmentState::Failed,
            json!([bind("/mnt/sfs/workspaces/tenant-a/user-2", "/home/jiuwen")]),
        ),
        // A sibling that only shares a name prefix stays out of the result.
        record(
            "tenant-a",
            "lookup-a3",
            pb::EnvironmentState::Running,
            json!([bind("/mnt/sfs/workspaces/tenant-a-backup/user-9", "/data")]),
        ),
        record(
            "tenant-a",
            "lookup-a4",
            pb::EnvironmentState::Deleted,
            json!([bind("/mnt/sfs/workspaces/tenant-a/user-4", "/home/jiuwen")]),
        ),
        record(
            "tenant-b",
            "lookup-b1",
            pb::EnvironmentState::Running,
            json!([bind("/mnt/sfs/workspaces/tenant-b/user-1", "/home/jiuwen")]),
        ),
        // One matched and one unmatched mount: only the matched one is reported.
        record(
            "tenant-a",
            "lookup-a6",
            pb::EnvironmentState::Pausing,
            json!([
                bind("/mnt/sfs/workspaces/tenant-a/user-6", "/home/jiuwen"),
                bind("/srv/other", "/data"),
            ]),
        ),
        // Non-Local sources carry no host path and never match.
        record(
            "tenant-a",
            "lookup-a7",
            pb::EnvironmentState::Running,
            json!([{"type": "bind", "image_url": "repo/app:v1", "target": "/data"}]),
        ),
    ]
}

#[derive(Clone)]
struct Directory {
    records: Vec<pb::PublishedEnvironment>,
    synchronized: bool,
}

#[tonic::async_trait]
impl pb::environment_directory_service_server::EnvironmentDirectoryService for Directory {
    type WatchEnvironmentsStream =
        Pin<Box<dyn Stream<Item = Result<pb::EnvironmentDirectoryFrame, Status>> + Send>>;
    async fn watch_environments(
        &self,
        _: Request<pb::WatchEnvironmentsRequest>,
    ) -> Result<Response<Self::WatchEnvironmentsStream>, Status> {
        if !self.synchronized {
            return Err(Status::unavailable("environment directory unavailable"));
        }
        let reset = pb::EnvironmentDirectoryFrame {
            epoch: 1,
            revision: 1,
            reset: true,
            upserts: self.records.clone(),
            ..Default::default()
        };
        Ok(Response::new(Box::pin(
            futures_util::stream::once(async { Ok(reset) }).chain(futures_util::stream::pending()),
        )))
    }
}

#[derive(Clone)]
struct Auth;

#[tonic::async_trait]
impl pb::auth_service_server::AuthService for Auth {
    async fn verify_api_key(
        &self,
        request: Request<pb::VerifyApiKeyRequest>,
    ) -> Result<Response<pb::VerifyApiKeyResponse>, Status> {
        let (tenant_id, administrator) = match request.into_inner().api_key.as_str() {
            ADMIN_KEY => ("admin-tenant", true),
            TENANT_A_KEY => ("tenant-a", false),
            TENANT_B_KEY => ("tenant-b", false),
            _ => return Err(Status::unauthenticated("invalid key")),
        };
        Ok(Response::new(pb::VerifyApiKeyResponse {
            caller: Some(pb::CallerContext {
                tenant_id: tenant_id.into(),
                administrator,
            }),
            expires_at_unix_seconds: 0,
        }))
    }
}

struct Fixture {
    api: Arc<Api>,
    server: tokio::task::JoinHandle<()>,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl Fixture {
    async fn new() -> Self {
        let fixture = Self::with_directory(directory(), true).await;
        tokio::time::timeout(Duration::from_secs(5), async {
            while fixture.call("GET", "/api/instances", ADMIN_KEY).await.0 != 200 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        fixture
    }

    async fn unsynchronized() -> Self {
        Self::with_directory(vec![], false).await
    }

    async fn with_directory(records: Vec<pb::PublishedEnvironment>, synchronized: bool) -> Self {
        adx_transport::install_crypto_provider();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let directory = Directory {
            records,
            synchronized,
        };
        let server = tokio::spawn(async move {
            let incoming = futures_util::stream::unfold(listener, |listener| async {
                let socket = listener.accept().await.map(|(socket, _)| socket);
                Some((socket, listener))
            });
            tonic::transport::Server::builder()
                .add_service(pb::auth_service_server::AuthServiceServer::new(Auth))
                .add_service(
                    pb::environment_directory_service_server::EnvironmentDirectoryServiceServer::new(
                        directory,
                    ),
                )
                .serve_with_incoming(incoming)
                .await
                .unwrap();
        });
        let config: Config = serde_json::from_value(json!({
            "listen": "127.0.0.1:0",
            "coordinator_address": address,
            "internal_security": "network",
            "ingress_mode": "standalone",
            "rpc_timeout_seconds": 2,
            "cache_entries": 8,
            "auth_cache_ttl_seconds": 60,
            "allowed_host_paths": ["*"],
        }))
        .unwrap();
        let api = Api::new(Clients::new(config).unwrap()).unwrap();
        Self { api, server }
    }

    async fn call(&self, method: &str, path: &str, key: &str) -> (u16, Value) {
        let response = send_http_request(
            self.api.clone(),
            method,
            path,
            &[("authorization", format!("Bearer {key}"))],
            "",
        )
        .await;
        let status = response.status().as_u16();
        let body = if response.body().is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(response.body()).unwrap()
        };
        (status, body)
    }

    /// One list or lookup page, as the monitor sees it.
    async fn lookup(&self, query: &str, key: &str) -> (u16, Vec<String>, Value) {
        let (status, body) = self
            .call("GET", &format!("/api/instances?{query}"), key)
            .await;
        let ids = body["items"]
            .as_array()
            .map(|items| {
                items
                    .iter()
                    .map(|item| item["id"].as_str().unwrap().to_owned())
                    .collect()
            })
            .unwrap_or_default();
        (status, ids, body)
    }
}

#[tokio::test]
async fn prefix_lookup_covers_the_directory_and_its_descendants() {
    let fixture = Fixture::new().await;
    let (status, ids, body) = fixture
        .lookup("host_path=%2Fmnt%2Fsfs%2Fworkspaces%2Ftenant-a", ADMIN_KEY)
        .await;

    assert_eq!(status, 200, "{body}");
    // Deleted records and the `-backup` sibling are absent; Failed stays listed
    // so the monitor can confirm a termination took effect.
    assert_eq!(ids, ["lookup-a1", "lookup-a2", "lookup-a6"]);
    let a1 = &body["items"][0];
    assert_eq!(
        a1["matching_mounts"][0]["host_path"],
        format!("{WORKSPACES}/tenant-a/user-1")
    );
    assert_eq!(a1["matching_mounts"][0]["target"], "/home/jiuwen");
    assert_eq!(a1["matching_mounts"][0]["options"][0], "rw");
    assert_eq!(a1["matching_mounts"][0]["create_if_missing"], false);
    // Only the mount beneath the queried directory is reported, never the
    // instance's other mounts.
    assert_eq!(
        body["items"][2]["matching_mounts"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn exact_lookup_requires_the_same_directory() {
    let fixture = Fixture::new().await;
    let (status, ids, body) = fixture
        .lookup(
            "host_path=%2Fmnt%2Fsfs%2Fworkspaces%2Ftenant-a%2Fuser-1&match=exact",
            ADMIN_KEY,
        )
        .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(ids, ["lookup-a1"]);

    // The parent directory itself is nobody's mount source: exact is not a
    // prefix query with a shorter argument.
    let (status, ids, body) = fixture
        .lookup(
            "host_path=%2Fmnt%2Fsfs%2Fworkspaces%2Ftenant-a&match=exact",
            ADMIN_KEY,
        )
        .await;
    assert_eq!(status, 200, "{body}");
    assert!(ids.is_empty(), "{body}");
}

#[tokio::test]
async fn lookup_rejects_conflicting_and_malformed_arguments() {
    let fixture = Fixture::new().await;
    for query in [
        // host_path and instance_id select different result shapes.
        "instance_id=lookup-a1&host_path=%2Fmnt%2Fsfs%2Fworkspaces",
        // match has no meaning without a path.
        "instance_id=lookup-a1&match=exact",
        "match=exact",
        // host_path must satisfy the mount path contract.
        "host_path=",
        "host_path=relative",
        "host_path=%2Fmnt%2F..%2Fetc",
        "host_path=%2Fmnt%2F%0Auser",
        // match is a closed set; an unknown mode must not fall back to prefix.
        "host_path=%2Fmnt%2Fsfs%2Fworkspaces&match=substring",
    ] {
        let (status, body) = fixture
            .call("GET", &format!("/api/instances?{query}"), ADMIN_KEY)
            .await;
        assert_eq!(status, 400, "{query}: {body}");
    }
}

#[tokio::test]
async fn tenants_see_only_their_own_mounts_and_no_foreign_host_paths() {
    let fixture = Fixture::new().await;
    let (status, ids, body) = fixture
        .lookup("host_path=%2Fmnt%2Fsfs%2Fworkspaces", TENANT_A_KEY)
        .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(ids, ["lookup-a1", "lookup-a2", "lookup-a3", "lookup-a6"]);
    assert!(
        !body.to_string().contains(&format!("{WORKSPACES}/tenant-b")),
        "{body}"
    );
    // Mount sources follow the same boundary as the administrator-only
    // execution view: a tenant learns which of its instances matched, not the
    // host directories they are mounted from.
    assert!(body["items"][0].get("matching_mounts").is_none(), "{body}");

    let (status, ids, body) = fixture
        .lookup("host_path=%2Fmnt%2Fsfs%2Fworkspaces", TENANT_B_KEY)
        .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(ids, ["lookup-b1"]);
}

#[tokio::test]
async fn pages_count_matches_before_they_are_filled() {
    let fixture = Fixture::new().await;
    let query = "host_path=%2Fmnt%2Fsfs%2Fworkspaces%2Ftenant-a&pageSize=2";
    let (status, ids, body) = fixture.lookup(query, ADMIN_KEY).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(ids, ["lookup-a1", "lookup-a2"]);
    let token = body["nextPageToken"].as_str().unwrap().to_owned();
    assert!(!token.is_empty(), "{body}");

    let (status, ids, body) = fixture
        .lookup(&format!("{query}&pageToken={token}"), ADMIN_KEY)
        .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(ids, ["lookup-a6"]);
    assert_eq!(body["nextPageToken"], "");

    // A filter that matches a single record among many must not produce a full
    // page followed by an empty one: the cursor is spent, not the page budget.
    let (status, ids, body) = fixture
        .lookup(
            "host_path=%2Fmnt%2Fsfs%2Fworkspaces%2Ftenant-a-backup&pageSize=2",
            ADMIN_KEY,
        )
        .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(ids, ["lookup-a3"]);
    assert_eq!(body["nextPageToken"], "");
}

#[tokio::test]
async fn a_page_token_is_bound_to_the_filter_it_was_minted_for() {
    let fixture = Fixture::new().await;
    let (_, _, body) = fixture
        .lookup(
            "host_path=%2Fmnt%2Fsfs%2Fworkspaces%2Ftenant-a&pageSize=1",
            ADMIN_KEY,
        )
        .await;
    let token = body["nextPageToken"].as_str().unwrap().to_owned();
    assert!(!token.is_empty(), "{body}");

    for other in [
        "host_path=%2Fmnt%2Fsfs%2Fworkspaces%2Ftenant-a&pageSize=1&match=exact",
        "host_path=%2Fmnt%2Fsfs%2Fworkspaces%2Ftenant-b&pageSize=1",
        "pageSize=1",
    ] {
        let (status, body) = fixture
            .call(
                "GET",
                &format!("/api/instances?{other}&pageToken={token}"),
                ADMIN_KEY,
            )
            .await;
        assert_eq!(status, 400, "{other}: {body}");
    }
}

#[tokio::test]
async fn an_unsynchronized_directory_is_unavailable_not_empty() {
    let fixture = Fixture::unsynchronized().await;
    for query in [
        "host_path=%2Fmnt%2Fsfs%2Fworkspaces",
        "host_path=%2Fmnt%2Fsfs%2Fworkspaces&match=exact",
        "",
    ] {
        let (status, body) = fixture
            .call("GET", &format!("/api/instances?{query}"), ADMIN_KEY)
            .await;
        assert_eq!(status, 503, "{query}: {body}");
        assert_eq!(body["message"], "environment directory not synchronized");
    }
}

#[tokio::test]
async fn capabilities_advertise_the_lookup_contract() {
    let fixture = Fixture::new().await;
    let (status, body) = fixture
        .call("GET", "/api/environment/v1/capabilities", TENANT_A_KEY)
        .await;
    assert_eq!(status, 200, "{body}");
    assert!(body["capabilities"]
        .as_array()
        .unwrap()
        .contains(&json!("host-path-lookup-v1")));
}
