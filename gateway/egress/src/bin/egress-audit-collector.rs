//! Reference external audit collector process (Egress requirement,
//! module M5).
//!
//! This is the third-party-expected form of a deployment-owned audit
//! collector: an independent process serving the `EgressAudit.Export`
//! unary contract on a node-local endpoint, registered per node in the
//! `audit_sinks` of the node's Egress data-plane configuration as kind
//! "grpc". Every accepted record lands
//! as one JSONL line in the journal file — the same line format, flush
//! and dedup semantics as the built-in file journal, because it is the
//! built-in journal: the collector converts the wire record and appends
//! through `FileJournal`. A dual-write data plane (one "file" and one "grpc"
//! entry) therefore produces byte-identical journals locally and at the
//! collector.
//!
//! The production data plane never depends on this binary; e2e tests spawn
//! it as a child process to prove the cross-process path — a real
//! unary Export per audit record, acknowledgments driving the
//! fail-closed append contract.
//!
//! Behavior is CLI-selected:
//!
//! * `--listen <ADDR>` or `--unix <PATH>` — the node-local endpoint to
//!   serve. The bound address (with `--listen 127.0.0.1:0`) is printed
//!   to stdout as `LISTENING <ADDR>` so a spawning test can connect.
//! * `--journal <FILE>` — the JSONL journal to append to. An unwritable
//!   path fails at startup, mirroring the data-plane assembly refusal.
//! * `--fail` — answer every Export with an error, for fail-closed
//!   drills.
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use adx_egress::egress_audit::{AuditSink, FileJournal};
use adx_egress::egress_audit_grpc::record_from_wire;
use adx_protocol::egress_audit::egress_audit_server::{EgressAudit, EgressAuditServer};
use adx_protocol::egress_audit::{EgressAuditRecord, ExportReceipt};
use async_trait::async_trait;
use tokio_stream::wrappers::{TcpListenerStream, UnixListenerStream};
use tonic::{Request, Response, Status};

/// The collector: one journal, one refusal flag.
struct Collector {
    journal: Arc<FileJournal>,
    fail: bool,
}

#[async_trait]
impl EgressAudit for Collector {
    async fn export(
        &self,
        request: Request<EgressAuditRecord>,
    ) -> Result<Response<ExportReceipt>, Status> {
        let record = record_from_wire(&request.into_inner())
            .ok_or_else(|| Status::invalid_argument("unparsable audit record"))?;
        if self.fail {
            return Err(Status::unavailable("collector configured to fail"));
        }
        let receipt = self
            .journal
            .append(record)
            .map_err(|error| Status::unavailable(format!("journal append: {error}")))?;
        Ok(Response::new(ExportReceipt {
            event_id: receipt.event_id,
        }))
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut listen: Option<SocketAddr> = None;
    let mut unix: Option<String> = None;
    let mut journal: Option<PathBuf> = None;
    let mut fail = false;
    let mut args = std::env::args().skip(1);
    while let Some(flag) = args.next() {
        match flag.as_str() {
            "--listen" => {
                let value = args.next().unwrap_or_default();
                listen = Some(
                    value
                        .parse::<SocketAddr>()
                        .map_err(|_| "invalid --listen address")?,
                );
            }
            "--unix" => unix = Some(args.next().unwrap_or_default()),
            "--journal" => journal = Some(PathBuf::from(args.next().unwrap_or_default())),
            "--fail" => fail = true,
            _ => return Err(format!("unknown flag {flag}").into()),
        }
    }
    let journal = journal.ok_or("a --journal path is required")?;
    // Fail at startup on an unwritable journal — the collector-side twin
    // of the data-plane assembly refusal.
    let journal = Arc::new(FileJournal::open(&journal)?);
    let collector = Collector { journal, fail };
    match (listen, unix) {
        (Some(address), None) => {
            let listener = tokio::net::TcpListener::bind(address).await?;
            println!("LISTENING {}", listener.local_addr()?);
            tonic::transport::Server::builder()
                .add_service(EgressAuditServer::new(collector))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await?;
        }
        (None, Some(path)) => {
            let listener = tokio::net::UnixListener::bind(&path)?;
            println!("LISTENING {path}");
            tonic::transport::Server::builder()
                .add_service(EgressAuditServer::new(collector))
                .serve_with_incoming(UnixListenerStream::new(listener))
                .await?;
        }
        _ => {
            return Err("exactly one of --listen or --unix is required".into());
        }
    }
    Ok(())
}
