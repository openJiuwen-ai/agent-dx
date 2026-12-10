//! Real HTTP round-trip contract for delegated Activator service authentication.
use adx_apiserver::{clients::Clients, config::Config, http::Api};
use adx_protocol::control as pb;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use reqwest::header::HeaderValue;
use serde_json::json;
use std::sync::{Arc, Mutex};
use tonic::{Request, Response, Status};

const SERVICE_TOKEN: &str = "delegated-auth-service-token-32-bytes";

#[derive(Clone, Default)]
struct RecordingVolumes {
    seen: Arc<Mutex<Vec<(String, pb::CallerContext)>>>,
}

#[tonic::async_trait]
impl pb::volume_service_server::VolumeService for RecordingVolumes {
    async fn release_owner(
        &self,
        _request: Request<pb::ReleaseVolumeOwnerRequest>,
    ) -> Result<Response<pb::DeleteVolumeResponse>, Status> {
        Err(Status::unimplemented("unused in delegated_auth test"))
    }

    async fn ensure_volume(
        &self,
        _request: Request<pb::EnsureVolumeRequest>,
    ) -> Result<Response<pb::Volume>, Status> {
        Err(Status::unimplemented("unused in delegated_auth test"))
    }

    async fn get_volume(
        &self,
        _request: Request<pb::GetVolumeRequest>,
    ) -> Result<Response<pb::VolumeInfo>, Status> {
        Err(Status::unimplemented("unused in delegated_auth test"))
    }

    async fn list_volumes(
        &self,
        request: Request<pb::ListVolumesRequest>,
    ) -> Result<Response<pb::ListVolumesResponse>, Status> {
        let request = request.into_inner();
        let caller = request
            .caller
            .ok_or_else(|| Status::unauthenticated("caller required"))?;
        self.seen.lock().unwrap().push((request.tenant_id, caller));
        Ok(Response::new(pb::ListVolumesResponse::default()))
    }

    async fn delete_volume(
        &self,
        _request: Request<pb::GetVolumeRequest>,
    ) -> Result<Response<pb::DeleteVolumeResponse>, Status> {
        Err(Status::unimplemented("unused in delegated_auth test"))
    }
}

#[test]
fn delegated_http_headers_preserve_unicode_and_reject_invalid_tenants() {
    // SAFETY: This dedicated integration test binary has a single test case executing on the
    // main thread before the current-thread Tokio runtime is created, so mutating the process
    // environment here has no concurrent readers or writers.
    unsafe {
        std::env::set_var("ADX_ACTIVATOR_SERVICE_TOKEN", SERVICE_TOKEN);
    }

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        adx_transport::install_crypto_provider();
        let grpc_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let coordinator_address = grpc_listener.local_addr().unwrap().to_string();
        let service = RecordingVolumes::default();
        let seen = service.seen.clone();
        let coordinator = tokio::spawn(async move {
            let incoming = futures_util::stream::unfold(grpc_listener, |listener| async {
                let socket = listener.accept().await.map(|(socket, _)| socket);
                Some((socket, listener))
            });
            tonic::transport::Server::builder()
                .add_service(pb::volume_service_server::VolumeServiceServer::new(
                    service,
                ))
                .serve_with_incoming(incoming)
                .await
                .unwrap();
        });

        let config: Config = serde_json::from_value(json!({
            "listen": "127.0.0.1:0",
            "coordinator_address": coordinator_address,
            "internal_security": "network",
            "ingress_mode": "standalone",
            "rpc_timeout_seconds": 2,
            "cache_entries": 8,
            "auth_cache_ttl_seconds": 60,
            "create_unknown_retention_seconds": 600,
            "runtime_profile": {
                "rootfs": {"runtime_class": "runsc", "type": "local", "path": "/rootfs", "readonly": true},
                "bootstrap": {"type": "erofs", "root": "/rootfs", "target": "/rootfs", "entrypoint": ["/rootfs/init"]},
                "env": {
                    "ADX_ENVD_PATH": "/usr/local/bin/envd",
                    "ADX_ENVD_SHA256": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "ADX_ENVD_DEFAULT_USER": "user",
                    "ADX_ENVD_DEFAULT_WORKDIR": "/workspace"
                }
            }
        }))
        .unwrap();
        let api = Api::new(Clients::new(config).unwrap()).unwrap();

        let http_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let http_addr = http_listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            loop {
                let Ok((socket, _)) = http_listener.accept().await else {
                    break;
                };
                let api = api.clone();
                tokio::spawn(async move {
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(
                            TokioIo::new(socket),
                            service_fn(move |request| api.clone().serve(request)),
                        )
                        .await;
                });
            }
        });

        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let volumes_url = format!("http://{http_addr}/api/environment/v1/volumes");
        let auth = format!("Bearer {SERVICE_TOKEN}");

        let len_129 = "a".repeat(129);
        let len_256 = "a".repeat(adx_core::MAX_TENANT_ID_BYTES);
        for tenant in [
            "team-a",
            "org:team",
            "team@example.com",
            "100%team",
            "team a",
            "租户甲",
            "café",
            len_129.as_str(),
            len_256.as_str(),
        ] {
            let encoded = adx_core::encode_delegated_tenant_header(tenant).unwrap();
            let response = client
                .get(&volumes_url)
                .header("x-adx-agent-authorization", &auth)
                .header("x-adx-tenant", encoded)
                .send()
                .await
                .unwrap();
            assert_eq!(
                response.status().as_u16(),
                200,
                "expected 200 for encoded tenant {tenant:?}"
            );
            let recorded = seen.lock().unwrap().pop().unwrap();
            assert_eq!(recorded.0, tenant);
            assert_eq!(recorded.1.tenant_id, tenant);
            assert!(!recorded.1.administrator);
        }

        for raw_tenant in ["租户甲", "café"] {
            let header = HeaderValue::from_bytes(raw_tenant.as_bytes()).unwrap();
            let response = client
                .get(&volumes_url)
                .header("x-adx-agent-authorization", &auth)
                .header("x-adx-tenant", header)
                .send()
                .await
                .unwrap();
            assert_eq!(
                response.status().as_u16(),
                200,
                "expected 200 for raw UTF-8 tenant {raw_tenant:?}"
            );
            let recorded = seen.lock().unwrap().pop().unwrap();
            assert_eq!(recorded.0, raw_tenant);
            assert_eq!(recorded.1.tenant_id, raw_tenant);
            assert!(!recorded.1.administrator);
        }

        let len_257 = "a".repeat(adx_core::MAX_TENANT_ID_BYTES + 1);
        let unicode_258 = "租".repeat(86);
        let unicode_258_encoded = unicode_258
            .as_bytes()
            .iter()
            .map(|b| format!("%{b:02X}"))
            .collect::<String>();
        let invalid_raw_bytes: &[&[u8]] = &[
            b"..%2Fescape",
            b"%2E%2E",
            b"a%2Fb",
            b"a%5Cb",
            b"%20team",
            b"team%0Aid",
            b"%ZZ",
            b"%FF",
            &[0xFF, 0xFE],
            len_257.as_bytes(),
            unicode_258.as_bytes(),
            unicode_258_encoded.as_bytes(),
        ];
        for bad in invalid_raw_bytes {
            let header = HeaderValue::from_bytes(bad).unwrap();
            let response = client
                .get(&volumes_url)
                .header("x-adx-agent-authorization", &auth)
                .header("x-adx-tenant", header)
                .send()
                .await
                .unwrap();
            assert_eq!(
                response.status().as_u16(),
                401,
                "expected 401 for bad header {bad:?}"
            );
            assert!(seen.lock().unwrap().is_empty());
        }

        let duplicate = client
            .get(&volumes_url)
            .header("x-adx-agent-authorization", &auth)
            .header("x-adx-tenant", "team-a")
            .header("x-adx-tenant", "team-b")
            .send()
            .await
            .unwrap();
        assert_eq!(duplicate.status().as_u16(), 401);
        assert!(seen.lock().unwrap().is_empty());

        let wrong_token = client
            .get(&volumes_url)
            .header("x-adx-agent-authorization", "Bearer wrong-token")
            .header("x-adx-tenant", "team-a")
            .send()
            .await
            .unwrap();
        assert_eq!(wrong_token.status().as_u16(), 401);
        assert!(seen.lock().unwrap().is_empty());

        let admin_route = client
            .get(format!("http://{http_addr}/api/admin/v1/keys"))
            .header("x-adx-agent-authorization", &auth)
            .header("x-adx-tenant", "team-a")
            .send()
            .await
            .unwrap();
        assert_eq!(admin_route.status().as_u16(), 401);
        assert!(seen.lock().unwrap().is_empty());

        let single_tenant_config: Config = serde_json::from_value(json!({
            "listen": "127.0.0.1:0",
            "coordinator_address": coordinator_address,
            "internal_security": "network",
            "ingress_mode": "standalone",
            "unauthenticated_tenant": "single-tenant",
            "rpc_timeout_seconds": 2,
            "cache_entries": 8,
            "auth_cache_ttl_seconds": 60,
            "create_unknown_retention_seconds": 600,
            "runtime_profile": {
                "rootfs": {"runtime_class": "runsc", "type": "local", "path": "/rootfs", "readonly": true},
                "bootstrap": {"type": "erofs", "root": "/rootfs", "target": "/rootfs", "entrypoint": ["/rootfs/init"]},
                "env": {
                    "ADX_ENVD_PATH": "/usr/local/bin/envd",
                    "ADX_ENVD_SHA256": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "ADX_ENVD_DEFAULT_USER": "user",
                    "ADX_ENVD_DEFAULT_WORKDIR": "/workspace"
                }
            }
        }))
        .unwrap();
        let single_tenant_api =
            Api::new(Clients::new(single_tenant_config).unwrap()).unwrap();
        let single_tenant_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let single_tenant_addr = single_tenant_listener.local_addr().unwrap();
        let single_tenant_server = tokio::spawn(async move {
            loop {
                let Ok((socket, _)) = single_tenant_listener.accept().await else {
                    break;
                };
                let api = single_tenant_api.clone();
                tokio::spawn(async move {
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(
                            TokioIo::new(socket),
                            service_fn(move |request| api.clone().serve(request)),
                        )
                        .await;
                });
            }
        });
        let delegated_tenant = adx_core::encode_delegated_tenant_header("delegated").unwrap();
        let delegated_response = client
            .get(format!(
                "http://{single_tenant_addr}/api/environment/v1/volumes"
            ))
            .header("x-adx-agent-authorization", &auth)
            .header("x-adx-tenant", delegated_tenant)
            .send()
            .await
            .unwrap();
        assert_eq!(delegated_response.status().as_u16(), 200);
        let recorded = seen.lock().unwrap().pop().unwrap();
        assert_eq!(recorded.0, "delegated");
        assert_eq!(recorded.1.tenant_id, "delegated");
        assert!(!recorded.1.administrator);

        let rejected_response = client
            .get(format!(
                "http://{single_tenant_addr}/api/environment/v1/volumes"
            ))
            .header("x-adx-agent-authorization", "Bearer wrong-token")
            .header("x-adx-tenant", "delegated")
            .send()
            .await
            .unwrap();
        assert_eq!(rejected_response.status().as_u16(), 401);
        assert!(seen.lock().unwrap().is_empty());

        single_tenant_server.abort();
        server.abort();
        coordinator.abort();
    });
}
