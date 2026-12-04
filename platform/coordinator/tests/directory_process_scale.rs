//! Persistent directory fixture for the independent API Server process benchmark.
//! The Python driver owns Redis and process lifetime. No sandbox runtimes run.
use adx_coordinator::{
    routes::RoutePublisher,
    rpc::CoordinatorRpc,
    storage::{RedisStore, StoredEnvironment},
    Node, Placement,
};
use adx_core::{Assignment, EnvironmentRecord, EnvironmentSpec, EnvironmentState, Resources};
use adx_protocol::{
    auth::{Peers, Principal},
    control::{self as pb, environment_directory_service_server::EnvironmentDirectoryService},
};
use adx_transport::rpc::RpcClient;
use futures_util::{Stream, StreamExt};
use prost::Message;
use std::{
    io::Write,
    path::PathBuf,
    pin::Pin,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Request, Response, Status};

#[derive(Clone)]
struct MeasuredDirectory {
    publisher: RoutePublisher,
    sequence: Arc<AtomicU64>,
    events: Arc<Mutex<std::fs::File>>,
}

#[tonic::async_trait]
impl EnvironmentDirectoryService for MeasuredDirectory {
    type WatchEnvironmentsStream =
        Pin<Box<dyn Stream<Item = Result<pb::EnvironmentDirectoryFrame, Status>> + Send>>;
    async fn watch_environments(
        &self,
        request: Request<pb::WatchEnvironmentsRequest>,
    ) -> Result<Response<Self::WatchEnvironmentsStream>, Status> {
        let id = self.sequence.fetch_add(1, Ordering::Relaxed);
        let started = Instant::now();
        let stream = self
            .publisher
            .watch_environments(request)
            .await?
            .into_inner();
        let events = self.events.clone();
        Ok(Response::new(Box::pin(stream.inspect(move |frame| {
            if let Ok(frame) = frame {
                let event = serde_json::json!({"subscription":id,"elapsed_us":started.elapsed().as_micros(),
                    "epoch":frame.epoch,"revision":frame.revision,"reset":frame.reset,
                    "phase":frame.batch.map(|batch| batch.phase),"index":frame.batch.map(|batch| batch.index),
                    "encoded_bytes":frame.encoded_len(),"upserts":frame.upserts.len(),"deleted":frame.deleted.len()});
                writeln!(events.lock().unwrap(), "{event}").unwrap();
            }
        }))))
    }
}

fn record(index: usize, nodes: usize) -> EnvironmentRecord {
    let id = format!("environment-{index:06}");
    let spec = EnvironmentSpec {
        id: id.clone(),
        tenant_id: "tenant".into(),
        image: "fixture:directory".into(),
        runtime_class: "runc".into(),
        resources: Resources {
            cpu_millis: 100,
            memory_bytes: 128 * 1024 * 1024,
            disk_bytes: 0,
        },
        env: [("SCALE_PAYLOAD".into(), "x".repeat(700))].into(),
        envd: None,
        run_policy: None,
        compatibility: None,
        runtime_profile: None,
        snapshot_id: None,
        lifecycle: Default::default(),
        priority: 0,
        scheduling: Default::default(),
        execution: Default::default(),
    };
    EnvironmentRecord {
        assignment: Assignment {
            environment_id: id.clone(),
            node_id: format!("node-{:04}", index % nodes),
            shard_id: 0,
            generation: index as u64 + 1,
            devices: vec![],
        },
        spec,
        runtime: adx_core::Runtime {
            id: adx_core::runtime_id(&id, index as u64 + 1),
            ip: Some("10.0.0.2".parse().unwrap()),
        },
        state: EnvironmentState::Running,
        revision: 1,
        resources_held: true,
        observation: None,
        execution_artifacts: vec![],
        snapshot_source: None,
        failure: None,
        restart_attempts: 0,
        restart_pending: false,
        checkpoint: None,
        last_operation: None,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "independent-process benchmark; run build/e2e/directory_process_scale.py"]
async fn serve_persistent_directory() {
    adx_transport::install_crypto_provider();
    let output = PathBuf::from(std::env::var_os("ADX_DIRECTORY_SCALE_OUTPUT").unwrap());
    let url = std::env::var("ADX_DIRECTORY_SCALE_REDIS").unwrap();
    let count: usize = std::env::var("ADX_DIRECTORY_SCALE_RECORDS")
        .unwrap_or_else(|_| "100000".into())
        .parse()
        .unwrap();
    let nodes = count.min(1000);
    let store = RedisStore::connect(&url, "directory-scale", Duration::from_secs(60))
        .await
        .unwrap();
    let initial = store.begin(1).await.unwrap();
    for index in 0..nodes {
        initial
            .register(
                Node {
                    id: format!("node-{index:04}"),
                    runtime_classes: vec!["runc".into()],
                    capacity: Resources {
                        cpu_millis: 1_000_000_000,
                        memory_bytes: 1 << 50,
                        disk_bytes: 0,
                    },
                    available: true,
                    labels: Default::default(),
                    devices: vec![],
                },
                "127.0.0.1:19000".into(),
                "127.0.0.1:19001".into(),
            )
            .await
            .unwrap();
    }
    // Offline fixture loading only: load persisted records in bounded batches,
    // then acquire a fresh epoch/connection so normal recovery builds all views.
    let mut redis = redis::Client::open(url.as_str())
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let key = "adx:{directory-scale}:control:v1";
    for start in (0..count).step_by(256) {
        let mut command = redis::cmd("HSET");
        command.arg(key);
        for index in start..(start + 256).min(count) {
            let record = record(index, nodes);
            let stored = StoredEnvironment {
                creation_generation: record.assignment.generation,
                creation: None,
                last_interruption: None,
                volume_execution: None,
                resume: None,
                failed_since_unix_seconds: None,
                recovery: None,
                invalidated: false,
                spec: record.spec.clone(),
                assignment: record.assignment.clone(),
                result: Some(record),
            };
            command
                .arg(format!("environment:{}", stored.spec.id))
                .arg(serde_json::to_string(&stored).unwrap());
        }
        let _: usize = command.query_async(&mut redis).await.unwrap();
    }
    drop(initial);
    drop(store);
    drop(redis);
    let store = RedisStore::connect(&url, "directory-scale", Duration::from_secs(60))
        .await
        .unwrap();
    let session = store.begin(1).await.unwrap();
    let rpc = CoordinatorRpc::new(
        session.clone(),
        Placement::Pack,
        Peers::network(),
        RpcClient::network(Principal::Coordinator),
        Duration::from_secs(30),
    )
    .await
    .unwrap();
    let publisher = RoutePublisher::new(session.clone(), Peers::network());
    publisher.refresh().await.unwrap();
    tokio::spawn(publisher.clone().run(Duration::from_millis(20)));
    let directory = MeasuredDirectory {
        publisher,
        sequence: Arc::default(),
        events: Arc::new(Mutex::new(
            std::fs::File::create(output.join("directory-frames.jsonl")).unwrap(),
        )),
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    std::fs::write(
        output.join("coordinator.json"),
        serde_json::to_vec(&serde_json::json!({
            "pid":std::process::id(),"address":address.to_string(),"records":count,"nodes":nodes,
            "epoch":session.epoch(),"revision":session.revision().await.unwrap(),
            "fixture":"offline Redis records restored through RedisStore and CoordinatorRpc"
        }))
        .unwrap(),
    )
    .unwrap();
    tonic::transport::Server::builder()
        .add_service(
            pb::coordinator_service_server::CoordinatorServiceServer::new(rpc)
                .max_encoding_message_size(64 * 1024 * 1024),
        )
        .add_service(
            pb::environment_directory_service_server::EnvironmentDirectoryServiceServer::new(
                directory,
            )
            .max_encoding_message_size(64 * 1024 * 1024),
        )
        .serve_with_incoming(TcpListenerStream::new(listener))
        .await
        .unwrap();
}
