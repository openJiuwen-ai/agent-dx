//! Cross-process audit-collector e2e (Egress requirement, module M5).
//!
//! The reference collector binary (`src/bin/egress-audit-collector.rs`)
//! is spawned as a real independent process — the deployment-owned
//! third-party form the audit extension point expects — and a full
//! in-process proxy (adjudication, credential injection, forward) ships
//! its audit records to it through the sink table:
//!
//! * a dual-write adxlet (one "file" and one "grpc" entry) produces
//!   byte-identical journals locally and at the external collector, with
//!   no credential material in either;
//! * a collector that dies after assembly fails the append, which
//!   refuses the operation closed: the sandbox sees 403, no credential
//!   is read, no upstream connection is made;
//! * an unreachable collector refuses the assembly itself.
//!
//! Boundary: one proxy process and one collector process on one host.
//! This is the cross-process contract proof, not multi-VM or Kubernetes
//! deployment proof.

use std::io::BufRead;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use adx_core::access_control::{
    AccessConfigEnvironment, CredentialBindingDefinition, CredentialBindingRef, CredentialInject,
    CredentialRef, EgressTarget, HttpMatch, PolicyDefinition, PolicyRule, ResolvedAccessPolicy,
    ResolvedCredentialBinding, RuleMatch,
};
use adx_credential_provider::mock::{MockProvider, MockSecret};
use adx_credential_provider::ProviderRegistry;
use adxlet::egress_adapter::AdapterRegistry;
use adxlet::egress_audit::{assemble_sink, AuditSink, AuditSinkConfig};
use adxlet::egress_fence::EgressEndpoint;
use adxlet::egress_manager::EgressManager;
use adxlet::egress_monitor::MonitorRegistry;
use adxlet::egress_proxy::{EgressProxy, OriginalDst};
use adxlet::egress_source::SourceRegistry;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// Kills the collector process when the test ends, even on panic.
struct CollectorProcess(Child);

impl Drop for CollectorProcess {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Spawn the collector binary and wait for its `LISTENING <ADDR>` line;
/// also returns the path of the collector's journal.
fn spawn_collector(
    directory: &Path,
    extra_args: &[&str],
) -> (CollectorProcess, SocketAddr, PathBuf) {
    let journal = directory.join("collector.jsonl");
    let journal_arg = journal.to_string_lossy().into_owned();
    let mut child = Command::new(env!("CARGO_BIN_EXE_egress-audit-collector"))
        .arg("--listen")
        .arg("127.0.0.1:0")
        .arg("--journal")
        .arg(&journal_arg)
        .args(extra_args)
        .stdout(Stdio::piped())
        .spawn()
        .expect("spawn the collector binary");
    let stdout = child.stdout.take().expect("collector stdout piped");
    let (sender, receiver) = std::sync::mpsc::channel::<String>();
    std::thread::spawn(move || {
        let mut line = String::new();
        let mut reader = std::io::BufReader::new(stdout);
        let _ = reader.read_line(&mut line);
        let _ = sender.send(line);
    });
    let line = receiver
        .recv_timeout(Duration::from_secs(20))
        .expect("collector printed its listening line");
    let address = line
        .trim()
        .strip_prefix("LISTENING ")
        .expect("collector listening line shape")
        .parse()
        .expect("collector listening address");
    (CollectorProcess(child), address, journal)
}

/// A frame that allows one `GET /` request with a binding that injects
/// `Authorization: Bearer <token>` — the plain forward path, every
/// decision and outcome audited.
fn audited_frame() -> AccessConfigEnvironment {
    AccessConfigEnvironment {
        environment_id: "env-1".into(),
        access_revision: 1,
        removed: false,
        policies: vec![ResolvedAccessPolicy {
            id: "proxy-audited".into(),
            version: 1,
            expires_at_unix_ms: None,
            definition: PolicyDefinition {
                id: "proxy-audited".into(),
                rules: vec![PolicyRule {
                    id: "audited".into(),
                    match_: RuleMatch::Http(HttpMatch {
                        scheme: "http".into(),
                        host: "example.test".into(),
                        port: 80,
                        method: Some("GET".into()),
                        path_exact: Some("/".into()),
                    }),
                    credential_binding_ref: Some(CredentialBindingRef {
                        id: "cb-proxy".into(),
                        version: 1,
                    }),
                    monitors: Vec::new(),
                }],
            },
        }],
        bindings: vec![ResolvedCredentialBinding {
            id: "cb-proxy".into(),
            version: 1,
            definition: CredentialBindingDefinition {
                id: "cb-proxy".into(),
                credential_ref: CredentialRef {
                    provider: "mock".into(),
                    secret_id: "code-bot".into(),
                    version: "current".into(),
                },
                target: EgressTarget {
                    scheme: "http".into(),
                    host: "example.test".into(),
                    port: 80,
                },
                inject: CredentialInject {
                    header: "Authorization".into(),
                    scheme: "Bearer".into(),
                },
            },
        }],
    }
}

/// Stage the frame as env-1's truth and bind rt-1 under a far-future
/// lease, exactly as the node lifecycle would.
async fn install_managed(manager: &EgressManager) {
    manager
        .refresh_session_lease(now_millis() + 3_600_000)
        .await;
    manager.stage_truth(audited_frame()).await.unwrap();
    manager
        .bind_and_install("env-1", "rt-1", 1, IpAddr::V4(Ipv4Addr::LOCALHOST))
        .await
        .unwrap();
}

fn now_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|since| since.as_millis() as u64)
        .unwrap_or_default()
}

/// The fixed original destination tests inject: every connection routes
/// to the spawned upstream.
struct FixedOriginalDst(SocketAddr);

impl OriginalDst for FixedOriginalDst {
    fn original_dst(&self, _stream: &TcpStream) -> adx_core::Result<SocketAddr> {
        Ok(self.0)
    }
}

/// The upstream: capture everything received, answer one 200 OK with
/// body `ok` once the request head arrived, then drop the socket — the
/// EOF ends the raw forward. The capture is published at head time,
/// which happens-before the response, so the test can assert on it as
/// soon as the sandbox saw the response.
async fn spawn_upstream() -> (SocketAddr, Arc<Mutex<Vec<u8>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let captured = Arc::new(Mutex::new(Vec::<u8>::new()));
    let sink = captured.clone();
    tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let mut seen = Vec::new();
        let mut tmp = [0u8; 1024];
        loop {
            let n = sock.read(&mut tmp).await.unwrap();
            if n == 0 {
                break;
            }
            seen.extend_from_slice(&tmp[..n]);
            if seen.windows(4).any(|window| window == b"\r\n\r\n") {
                break;
            }
        }
        *sink.lock().unwrap() = seen;
        sock.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
            .await
            .unwrap();
        // Dropping the socket here ends the raw forward with EOF, which
        // closes the client connection and backfills the outcome record.
    });
    (address, captured)
}

/// A proxy on a local port with the sandbox registered as rt-1/env-1.
async fn spawn_proxy(manager: Arc<EgressManager>, upstream: SocketAddr) -> SocketAddr {
    let source = Arc::new(SourceRegistry::new());
    source.register(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), "rt-1", "env-1");
    let proxy = EgressProxy::new(
        manager,
        source,
        Arc::new(FixedOriginalDst(upstream)),
        EgressEndpoint::new("127.0.0.1:0".into()),
        None,
        Arc::new(MonitorRegistry::from_config(&[]).unwrap()),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = proxy.serve(listener).await;
    });
    address
}

/// A manager whose audit sink is assembled from the deployment-style
/// config: a local file journal plus the external collector.
fn manager_with_sink(sink: Arc<dyn AuditSink>) -> Arc<EgressManager> {
    let mut secrets = std::collections::BTreeMap::new();
    secrets.insert(
        "code-bot".to_string(),
        MockSecret {
            value: "token-1".into(),
            readable: true,
            version: "v2".into(),
        },
    );
    let provider = Arc::new(MockProvider::with_secrets(secrets));
    let registry = ProviderRegistry::default()
        .with_provider("mock", provider)
        .expect("unique provider names");
    Arc::new(EgressManager::new(registry, sink, AdapterRegistry::new()))
}

/// Wait until a journal file holds at least `lines` non-empty lines.
async fn wait_for_lines(journal: &Path, lines: usize) -> String {
    for _ in 0..200 {
        if let Ok(contents) = std::fs::read_to_string(journal) {
            if contents.lines().filter(|line| !line.is_empty()).count() >= lines {
                return contents;
            }
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("journal never held {lines} lines: {journal:?}");
}

/// The dual-write proof: one request through the proxy lands the same
/// two records — decision and paired outcome — as byte-identical JSONL
/// in the local file journal and in the external collector process, and
/// neither journal ever carries the credential value, only the resolved
/// version. The upstream received the injected credential.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn external_collector_receives_every_record() {
    let directory = tempfile::tempdir().unwrap();
    let (_collector, endpoint, collector_journal) = spawn_collector(directory.path(), &[]);
    let (upstream_addr, captured) = spawn_upstream().await;
    let local_journal = directory.path().join("local.jsonl");
    let sink = assemble_sink(&[
        AuditSinkConfig {
            kind: "file".into(),
            path: local_journal.clone(),
            endpoint: None,
            timeout_ms: 2_000,
        },
        AuditSinkConfig {
            kind: "grpc".into(),
            path: PathBuf::new(),
            endpoint: Some(endpoint.to_string()),
            timeout_ms: 2_000,
        },
    ])
    .unwrap();
    let manager = manager_with_sink(sink);
    install_managed(&manager).await;
    let proxy_addr = spawn_proxy(manager, upstream_addr).await;

    let mut client = TcpStream::connect(proxy_addr).await.unwrap();
    client
        .write_all(b"GET / HTTP/1.1\r\nHost: example.test\r\n\r\n")
        .await
        .unwrap();
    let mut response = Vec::new();
    let mut tmp = [0u8; 1024];
    loop {
        let n = client.read(&mut tmp).await.unwrap();
        if n == 0 {
            break;
        }
        response.extend_from_slice(&tmp[..n]);
    }
    let text = String::from_utf8_lossy(&response);
    assert!(text.starts_with("HTTP/1.1 200"), "client response: {text}");
    assert!(text.contains("\r\n\r\nok"), "body: {text}");

    // The upstream received the injected credential.
    let seen = String::from_utf8_lossy(&captured.lock().unwrap().clone()).to_string();
    assert!(
        seen.contains("Authorization: Bearer token-1"),
        "upstream saw: {seen}"
    );

    // Both journals hold the same two lines, byte-identical.
    let local = wait_for_lines(&local_journal, 2).await;
    let remote = wait_for_lines(&collector_journal, 2).await;
    assert_eq!(local, remote, "dual-written journals must be identical");
    let lines: Vec<&str> = local.lines().collect();
    let decision: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
    let outcome: serde_json::Value = serde_json::from_str(lines[1]).unwrap();
    assert_eq!(decision["decision"], "allow");
    assert_eq!(decision["policy"], "proxy-audited@1");
    assert_eq!(
        decision["operation_id"], outcome["operation_id"],
        "outcome pairs with its decision"
    );
    assert_eq!(outcome["outcome"]["state"], "responded");
    assert_eq!(outcome["credential_version"], "v2");
    // Credential material never crosses to any journal.
    assert!(
        !local.contains("token-1"),
        "journals must never carry credential material: {local}"
    );
}

/// A collector that dies after assembly fails every append — the
/// audit-first refusal: the sandbox sees 403 before any credential read
/// or upstream connect.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dead_collector_refuses_operations_fail_closed() {
    let directory = tempfile::tempdir().unwrap();
    let (_collector, endpoint, _journal) = spawn_collector(directory.path(), &[]);
    let (upstream_addr, captured) = spawn_upstream().await;
    let sink = assemble_sink(&[AuditSinkConfig {
        kind: "grpc".into(),
        path: PathBuf::new(),
        endpoint: Some(endpoint.to_string()),
        timeout_ms: 2_000,
    }])
    .unwrap();
    let manager = manager_with_sink(sink);
    install_managed(&manager).await;
    let proxy_addr = spawn_proxy(manager, upstream_addr).await;

    // The collector dies between assembly and the first request.
    drop(_collector);

    let mut client = TcpStream::connect(proxy_addr).await.unwrap();
    client
        .write_all(b"GET / HTTP/1.1\r\nHost: example.test\r\n\r\n")
        .await
        .unwrap();
    let mut response = Vec::new();
    let mut tmp = [0u8; 1024];
    loop {
        let n = client.read(&mut tmp).await.unwrap();
        if n == 0 {
            break;
        }
        response.extend_from_slice(&tmp[..n]);
    }
    let text = String::from_utf8_lossy(&response);
    assert!(
        text.contains("403 egress audit unavailable"),
        "client response: {text}"
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    let seen = captured.lock().unwrap().clone();
    assert!(
        seen.is_empty(),
        "no byte may cross to the upstream: {seen:?}"
    );
}

/// A collector that was never there refuses the assembly itself: a
/// managed node does not start service with an unreachable audit sink.
#[test]
fn unreachable_collector_fails_the_assembly() {
    let error = assemble_sink(&[AuditSinkConfig {
        kind: "grpc".into(),
        path: PathBuf::new(),
        endpoint: Some("127.0.0.1:1".into()),
        timeout_ms: 2_000,
    }])
    .err()
    .expect("dead endpoint fails the startup probe");
    assert!(
        error.to_string().contains("connect failed"),
        "error: {error}"
    );
}

#[test]
fn missing_listen_flag_fails_fast() {
    let output = Command::new(env!("CARGO_BIN_EXE_egress-audit-collector"))
        .arg("--journal")
        .arg("unused.jsonl")
        .output()
        .expect("run the collector binary without an endpoint flag");
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("exactly one of --listen or --unix"),
        "stderr: {stderr}"
    );
}
