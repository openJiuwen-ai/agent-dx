//! Reference remote traffic-monitor plugin process (Egress requirement,
//! module M13).
//!
//! This is the third-party-expected form of a deployment-owned monitor: an
//! independent process serving the `EgressMonitor` gRPC contract on a
//! node-local endpoint, registered in the `monitors` of the node's Egress
//! data-plane configuration. The production data plane never depends on
//! this binary; e2e tests
//! spawn it as a child process to prove the cross-process path — a real
//! bidirectional `Watch` stream, verdicts applied by the forward loop, and
//! the Start event's credential-free request head crossing the process
//! boundary.
//!
//! Behavior is CLI-selected so one binary covers the e2e matrix:
//!
//! * `--listen <ADDR>` or `--unix <PATH>` — the node-local endpoint to
//!   serve. The bound address (with `--listen 127.0.0.1:0`) is printed to
//!   stdout as `LISTENING <ADDR>` so a spawning test can connect.
//! * `--terminate-chunk <CODE>` — terminate the first request chunk.
//! * `--terminate-start <CODE>` — terminate the Start event, before any
//!   request byte crosses.
//! * `--start-log <FILE>` — append every observed Start event as one JSON
//!   line, so tests can assert what the external process saw.
//!
//! Verdicts answer the event's own sequence number; reason codes follow
//! the contract shape (lowercase letters, digits, underscores) or the
//! data plane treats the verdict as a monitor error.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::pin::Pin;

use adx_protocol::egress_monitor::egress_monitor_server::{EgressMonitor, EgressMonitorServer};
use adx_protocol::egress_monitor::{monitor_event, MonitorEvent, MonitorVerdict, StartEvent};
use async_trait::async_trait;
use tokio::sync::mpsc;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream, UnixListenerStream};
use tokio_stream::{Stream, StreamExt};
use tonic::{Request, Response, Status};

type VerdictStream = Pin<Box<dyn Stream<Item = Result<MonitorVerdict, Status>> + Send>>;

/// The plugin's CLI-selected behavior, cloned into every Watch stream.
#[derive(Clone)]
struct Plugin {
    terminate_start: Option<String>,
    terminate_chunk: Option<String>,
    start_log: Option<PathBuf>,
}

impl Plugin {
    /// One verdict for one event, answering its own sequence number.
    async fn judge(&self, message: &MonitorEvent) -> MonitorVerdict {
        let verdict = |terminate: Option<&String>| MonitorVerdict {
            seq: message.seq,
            terminate: terminate.is_some(),
            reason_code: terminate.cloned().unwrap_or_default(),
            detail: "plugin policy".into(),
        };
        match message.event.as_ref() {
            Some(monitor_event::Event::Start(start)) => {
                if let Some(path) = &self.start_log {
                    append_start(start, path).await;
                }
                verdict(self.terminate_start.as_ref())
            }
            Some(monitor_event::Event::RequestChunk(_)) => verdict(self.terminate_chunk.as_ref()),
            _ => verdict(None),
        }
    }
}

/// Append one observed Start event as a JSON line. The request head and
/// binding config are HTTP/JSON text respectively; lossy conversion keeps
/// the log human-readable without a base64 dependency.
async fn append_start(start: &StartEvent, path: &std::path::Path) {
    let line = serde_json::json!({
        "environment_id": start.environment_id,
        "operation_id": start.operation_id,
        "policy": start.policy,
        "rule_ids": start.rule_ids,
        "method": start.method,
        "host": start.host,
        "port": start.port,
        "path": start.path,
        "request_head": String::from_utf8_lossy(&start.request_head),
        "config_json": String::from_utf8_lossy(&start.config_json),
    });
    use std::io::Write;
    let mut file = match std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
    {
        Ok(file) => std::io::BufWriter::new(file),
        Err(_) => return,
    };
    let _ = writeln!(file, "{line}");
    let _ = file.flush();
}

#[async_trait]
impl EgressMonitor for Plugin {
    type WatchStream = VerdictStream;

    async fn watch(
        &self,
        request: Request<tonic::Streaming<MonitorEvent>>,
    ) -> Result<Response<Self::WatchStream>, Status> {
        let mut events = request.into_inner();
        let (verdicts, inbox) = mpsc::channel::<Result<MonitorVerdict, Status>>(8);
        let behavior = self.clone();
        tokio::spawn(async move {
            while let Some(Ok(message)) = events.next().await {
                let verdict = behavior.judge(&message).await;
                if verdicts.send(Ok(verdict)).await.is_err() {
                    break;
                }
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(inbox))))
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut listen: Option<SocketAddr> = None;
    let mut unix: Option<String> = None;
    let mut terminate_start: Option<String> = None;
    let mut terminate_chunk: Option<String> = None;
    let mut start_log: Option<PathBuf> = None;
    let mut args = std::env::args().skip(1);
    while let Some(flag) = args.next() {
        let value = args.next().unwrap_or_default();
        let invalid = || format!("flag {flag} needs a value");
        match flag.as_str() {
            "--listen" => listen = Some(value.parse::<SocketAddr>().map_err(|_| invalid())?),
            "--unix" => unix = Some(value),
            "--terminate-start" => terminate_start = Some(value),
            "--terminate-chunk" => terminate_chunk = Some(value),
            "--start-log" => start_log = Some(PathBuf::from(value)),
            _ => return Err(format!("unknown flag {flag}").into()),
        }
    }
    // Fail fast on contract-violating reason codes instead of producing
    // verdicts the data plane would treat as monitor errors.
    for code in terminate_start.iter().chain(terminate_chunk.iter()) {
        if !adx_egress::egress_monitor_chain::reason_code_is_valid(code) {
            return Err(
                format!("reason code {code:?} violates the monitor verdict contract").into(),
            );
        }
    }
    let plugin = Plugin {
        terminate_start,
        terminate_chunk,
        start_log,
    };
    match (listen, unix) {
        (Some(address), None) => {
            let listener = tokio::net::TcpListener::bind(address).await?;
            println!("LISTENING {}", listener.local_addr()?);
            tonic::transport::Server::builder()
                .add_service(EgressMonitorServer::new(plugin))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await?;
        }
        (None, Some(path)) => {
            let listener = tokio::net::UnixListener::bind(&path)?;
            println!("LISTENING {path}");
            tonic::transport::Server::builder()
                .add_service(EgressMonitorServer::new(plugin))
                .serve_with_incoming(UnixListenerStream::new(listener))
                .await?;
        }
        _ => {
            return Err("exactly one of --listen or --unix is required".into());
        }
    }
    Ok(())
}
