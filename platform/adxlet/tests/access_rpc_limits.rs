//! Directed access RPC messages larger than tonic's default 4 MiB bound
//! cross both node-facing clients and servers.
use std::time::Duration;

use adx_protocol::control as pb;
use adxlet::rpc::CoordinatorStateSink;
use adxlet::{AccessConfigQuery, StateSink};
use tonic::{Request, Response, Status};

#[derive(Clone)]
struct Service;

fn large_config() -> pb::AccessConfigEnvironment {
    let config_json = format!("{{\"blob\":\"{}\"}}", "x".repeat(60_000));
    let rules = (0..10)
        .map(|index| pb::PolicyRule {
            id: format!("r{index}"),
            r#match: Some(pb::HttpMatch {
                scheme: "https".into(),
                host: "api.example.com".into(),
                port: 443,
                method: None,
                path_exact: Some(format!("/r{index}")),
            }),
            credential_binding_ref: None,
            monitors: (0..8)
                .map(|monitor| pb::MonitorBinding {
                    name: format!("m{monitor}"),
                    config_json: config_json.clone(),
                })
                .collect(),
        })
        .collect();
    pb::AccessConfigEnvironment {
        environment_id: "env-large".into(),
        access_revision: 2,
        policies: vec![pb::ResolvedAccessPolicy {
            id: "large".into(),
            version: 1,
            expires_at_unix_ms: None,
            definition: Some(pb::PolicyDefinition {
                id: "large".into(),
                rules,
            }),
        }],
        bindings: Vec::new(),
        creation_generation: 1,
        creation_request_id: "create-large".into(),
    }
}

#[tonic::async_trait]
impl pb::access_control_service_server::AccessControlService for Service {
    async fn publish_credential_binding(
        &self,
        _: Request<pb::PublishCredentialBindingRequest>,
    ) -> Result<Response<pb::PublishCredentialBindingResponse>, Status> {
        Err(Status::unimplemented("unused test RPC"))
    }
    async fn publish_policy(
        &self,
        _: Request<pb::PublishPolicyRequest>,
    ) -> Result<Response<pb::PublishPolicyResponse>, Status> {
        Err(Status::unimplemented("unused test RPC"))
    }
    async fn grant_access(
        &self,
        _: Request<pb::GrantAccessRequest>,
    ) -> Result<Response<pb::AccessUpdateResponse>, Status> {
        Err(Status::unimplemented("unused test RPC"))
    }
    async fn revoke_access(
        &self,
        _: Request<pb::RevokeAccessRequest>,
    ) -> Result<Response<pb::AccessUpdateResponse>, Status> {
        Err(Status::unimplemented("unused test RPC"))
    }
    async fn batch_get_access_config(
        &self,
        request: Request<pb::BatchGetAccessConfigRequest>,
    ) -> Result<Response<pb::BatchGetAccessConfigResponse>, Status> {
        assert_eq!(request.get_ref().node_session_id, "node-session");
        assert_eq!(request.get_ref().requests.len(), 1);
        assert_eq!(request.get_ref().requests[0].environment_id, "env-large");
        Ok(Response::new(pb::BatchGetAccessConfigResponse {
            environments: vec![large_config()],
        }))
    }
    async fn report_access_applied(
        &self,
        _: Request<pb::ReportAccessAppliedRequest>,
    ) -> Result<Response<pb::ReportAccessAppliedResponse>, Status> {
        Err(Status::unimplemented("unused test RPC"))
    }
    async fn get_environment_access(
        &self,
        _: Request<pb::GetEnvironmentAccessRequest>,
    ) -> Result<Response<pb::EnvironmentAccessView>, Status> {
        Err(Status::unimplemented("unused test RPC"))
    }
}

#[tokio::test]
async fn batch_get_access_config_decodes_responses_larger_than_four_mib() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = pb::access_control_service_server::AccessControlServiceServer::new(Service)
        .max_encoding_message_size(64 * 1024 * 1024)
        .max_decoding_message_size(64 * 1024 * 1024);
    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(server)
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    let transport =
        adx_transport::rpc::RpcClient::network(adx_protocol::auth::Principal::Node("n".into()));
    let channel = transport
        .endpoint(&address.to_string())
        .unwrap()
        .connect()
        .await
        .unwrap();
    let sink =
        CoordinatorStateSink::with_rpc_channel(transport.wrap(channel), Duration::from_secs(5))
            .unwrap()
            .with_session("node-session".into());
    let configs = sink
        .batch_get_access_config(vec![AccessConfigQuery {
            environment_id: "env-large".into(),
            creation_generation: 1,
            creation_request_id: "create-large".into(),
            access_revision: 2,
        }])
        .await
        .unwrap();
    assert_eq!(configs.len(), 1);
    assert_eq!(configs[0].access_revision, 2);
    assert_eq!(configs[0].policies.len(), 1);
    assert_eq!(configs[0].policies[0].definition.rules.len(), 10);
    let encoded: pb::AccessConfigEnvironment = large_config();
    assert!(prost::Message::encoded_len(&encoded) > 4 * 1024 * 1024);
}
