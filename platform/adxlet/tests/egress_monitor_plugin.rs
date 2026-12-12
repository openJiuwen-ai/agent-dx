//! Cross-process monitor-plugin e2e (Egress requirement, module M13).
//!
//! The reference plugin binary (`src/bin/egress-monitor-plugin.rs`) is
//! spawned as a real independent process — the deployment-owned
//! third-party form the m13 design expects — and a full in-process proxy
//! (adjudication, credential injection, monitored forward loop) connects
//! to it through the node registry:
//!
//! * a continue-all plugin judges the traffic and observes the Start
//!   event across the process boundary — the sandbox's original head,
//!   without the injected credential, while the upstream receives the
//!   credential;
//! * a terminating plugin stops the request mid-flight and the forward
//!   loop answers 403 with `X-ADX-Egress-Terminated`, recording the
//!   `unknown` terminal state with termination evidence.
//!
//! Boundary: one proxy process and one plugin process on one host. This
//! is the cross-process contract proof, not multi-VM or Kubernetes
//! deployment proof.

use std::io::BufRead;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use adx_core::access_control::{
    AccessConfigEnvironment, CredentialBindingDefinition, CredentialBindingRef, CredentialInject,
    CredentialRef, EgressTarget, HttpMatch, MonitorBinding, PolicyDefinition, PolicyRule,
    ResolvedAccessPolicy, ResolvedCredentialBinding, RuleMatch,
};
use adx_credential_provider::mock::{MockProvider, MockSecret};
use adx_credential_provider::ProviderRegistry;
use adxlet::egress_adapter::AdapterRegistry;
use adxlet::egress_audit::FileJournal;
use adxlet::egress_fence::EgressEndpoint;
use adxlet::egress_manager::EgressManager;
use adxlet::egress_monitor::{MonitorConfig, MonitorRegistry};
use adxlet::egress_proxy::{EgressProxy, OriginalDst};
use adxlet::egress_source::SourceRegistry;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// Kills the plugin process when the test ends, even on panic.
struct PluginProcess(Child);

impl Drop for PluginProcess {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Spawn the plugin binary and wait for its `LISTENING <ADDR>` line; also
/// returns the path of the plugin's Start-event log.
fn spawn_plugin(directory: &Path, extra_args: &[&str]) -> (PluginProcess, SocketAddr, PathBuf) {
    let log = directory.join(format!(
        "starts-{}.jsonl",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|since| since.as_nanos())
            .unwrap_or_default()
    ));
    let log = log.to_string_lossy().into_owned();
    let mut child = Command::new(env!("CARGO_BIN_EXE_egress-monitor-plugin"))
        .arg("--listen")
        .arg("127.0.0.1:0")
        .arg("--start-log")
        .arg(&log)
        .args(extra_args)
        .stdout(Stdio::piped())
        .spawn()
        .expect("spawn the plugin binary");
    let stdout = child.stdout.take().expect("plugin stdout piped");
    let (sender, receiver) = std::sync::mpsc::channel::<String>();
    std::thread::spawn(move || {
        let mut line = String::new();
        let mut reader = std::io::BufReader::new(stdout);
        let _ = reader.read_line(&mut line);
        let _ = sender.send(line);
    });
    let line = receiver
        .recv_timeout(Duration::from_secs(20))
        .expect("plugin printed its listening line");
    let address = line
        .trim()
        .strip_prefix("LISTENING ")
        .expect("plugin listening line shape")
        .parse()
        .expect("plugin listening address");
    (PluginProcess(child), address, PathBuf::from(log))
}

/// The registry entry for the spawned plugin, under the m13 deployment
/// name.
fn registry_for(endpoint: SocketAddr) -> Arc<MonitorRegistry> {
    Arc::new(
        MonitorRegistry::from_config(&[MonitorConfig {
            name: "metrics-sidecar".into(),
            endpoint: endpoint.to_string(),
            timeout_ms: 2_000,
            plain_body: false,
        }])
        .expect("remote monitor entry"),
    )
}

/// The fixed original destination tests inject: every connection routes
/// to the spawned upstream.
struct FixedOriginalDst(SocketAddr);

impl OriginalDst for FixedOriginalDst {
    fn original_dst(&self, _stream: &TcpStream) -> adx_core::Result<SocketAddr> {
        Ok(self.0)
    }
}

/// A frame that allows `POST http://example.test/pulls` with a binding
/// that injects `Authorization: Bearer <token>` and binds the remote
/// monitor.
fn monitored_frame() -> AccessConfigEnvironment {
    AccessConfigEnvironment {
        environment_id: "env-1".into(),
        access_revision: 1,
        removed: false,
        policies: vec![ResolvedAccessPolicy {
            id: "proxy-monitored".into(),
            version: 1,
            expires_at_unix_ms: None,
            definition: PolicyDefinition {
                id: "proxy-monitored".into(),
                rules: vec![PolicyRule {
                    id: "monitored".into(),
                    match_: RuleMatch::Http(HttpMatch {
                        scheme: "http".into(),
                        host: "example.test".into(),
                        port: 80,
                        method: Some("POST".into()),
                        path_exact: Some("/pulls".into()),
                    }),
                    credential_binding_ref: Some(CredentialBindingRef {
                        id: "cb-proxy".into(),
                        version: 1,
                    }),
                    monitors: vec![MonitorBinding {
                        name: "metrics-sidecar".into(),
                        config: serde_json::from_str(r#"{"window":1}"#).unwrap(),
                    }],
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
    manager.stage_truth(monitored_frame()).await.unwrap();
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

/// The upstream: capture everything received, answer one 200 OK with
/// body `ok` once the request head arrived. The capture is published at
/// head time — which happens-before the response, so the test can assert
/// on it as soon as the sandbox saw the response — and extended with any
/// trailing bytes at close.
async fn spawn_upstream() -> (SocketAddr, Arc<Mutex<Vec<u8>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let captured = Arc::new(Mutex::new(Vec::<u8>::new()));
    let sink = captured.clone();
    tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let mut seen = Vec::new();
        let mut tmp = [0u8; 1024];
        'read: loop {
            let n = sock.read(&mut tmp).await.unwrap();
            if n == 0 {
                break;
            }
            seen.extend_from_slice(&tmp[..n]);
            if seen.windows(4).any(|window| window == b"\r\n\r\n") {
                *sink.lock().unwrap() = seen.clone();
                sock.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
                    .await
                    .unwrap();
                break 'read;
            }
        }
        // Keep the socket attached until the proxy closes it.
        loop {
            match sock.read(&mut tmp).await {
                Ok(0) | Err(_) => break,
                Ok(n) => seen.extend_from_slice(&tmp[..n]),
            }
        }
        *sink.lock().unwrap() = seen;
    });
    (address, captured)
}

/// A proxy on a local port with the sandbox registered as rt-1/env-1.
async fn spawn_proxy(
    manager: Arc<EgressManager>,
    upstream: SocketAddr,
    monitors: Arc<MonitorRegistry>,
) -> SocketAddr {
    let source = Arc::new(SourceRegistry::new());
    source.register(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), "rt-1", "env-1");
    let proxy = EgressProxy::new(
        manager,
        source,
        Arc::new(FixedOriginalDst(upstream)),
        EgressEndpoint::new("127.0.0.1:0".into()),
        None,
        monitors,
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = proxy.serve(listener).await;
    });
    address
}

fn manager(journal: &Path) -> Arc<EgressManager> {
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
    let journal = FileJournal::open(journal).expect("test journal");
    Arc::new(EgressManager::new(
        registry,
        Arc::new(journal),
        AdapterRegistry::new(),
    ))
}

/// Read the outcome rows out of the audit journal (the second line is the
/// paired outcome record).
async fn wait_for_outcome(journal: &Path) -> Vec<serde_json::Value> {
    for _ in 0..200 {
        if let Ok(contents) = std::fs::read_to_string(journal) {
            let lines: Vec<serde_json::Value> = contents
                .lines()
                .filter(|line| !line.is_empty())
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
            if lines.len() >= 2 {
                return lines;
            }
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("journal never recorded an outcome row");
}

/// The plugin process observes the Start event across the process
/// boundary and lets the traffic through: the sandbox's original head
/// (no injected credential) crosses to the plugin, the credential crosses
/// only to the upstream, and the operation completes `responded`.
#[tokio::test]
async fn external_plugin_observes_start_and_allows_the_request() {
    let directory = tempfile::tempdir().unwrap();
    let (_plugin, endpoint, start_log_path) = spawn_plugin(directory.path(), &[]);
    let (upstream_addr, captured) = spawn_upstream().await;
    let journal_path = directory.path().join("audit.jsonl");
    let manager = manager(&journal_path);
    install_managed(&manager).await;
    let proxy_addr = spawn_proxy(manager, upstream_addr, registry_for(endpoint)).await;

    let mut client = TcpStream::connect(proxy_addr).await.unwrap();
    client
        .write_all(
            b"POST /pulls HTTP/1.1\r\nHost: example.test\r\nContent-Length: 8\r\n\r\nreq-body",
        )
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

    // The external plugin observed exactly one Start event, whose request
    // head is the sandbox's original — no credential material.
    let mut start_log = String::new();
    for _ in 0..200 {
        start_log = std::fs::read_to_string(&start_log_path).unwrap_or_default();
        if !start_log.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let lines: Vec<&str> = start_log.lines().filter(|line| !line.is_empty()).collect();
    assert_eq!(lines.len(), 1, "plugin start log: {start_log}");
    let start: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
    let head = start["request_head"].as_str().unwrap_or_default();
    assert!(head.contains("Host: example.test"), "observed head: {head}");
    assert!(
        !head.contains("token-1"),
        "the injected credential must never cross to the plugin: {head}"
    );
    assert_eq!(start["environment_id"], "env-1");
    assert_eq!(start["policy"], "proxy-monitored@1");
    assert_eq!(start["rule_ids"][0], "monitored");
    assert_eq!(start["method"], "POST");
    assert_eq!(start["host"], "example.test");
    assert_eq!(start["port"], 80);
    assert_eq!(start["path"], "/pulls");
    assert_eq!(start["config_json"], r#"{"window":1}"#);

    let lines = wait_for_outcome(&journal_path).await;
    assert_eq!(lines[1]["outcome"]["state"], "responded");
}

/// A terminating external plugin stops the request mid-flight: the client
/// sees 403 with the plugin's reason code in `X-ADX-Egress-Terminated`,
/// and the outcome records `unknown` with termination evidence pointing
/// at the registered monitor.
#[tokio::test]
async fn external_plugin_terminates_the_request_mid_flight() {
    let directory = tempfile::tempdir().unwrap();
    let (_plugin, endpoint, _start_log) =
        spawn_plugin(directory.path(), &["--terminate-chunk", "big_request"]);
    let (upstream_addr, captured) = spawn_upstream().await;
    let journal_path = directory.path().join("audit.jsonl");
    let manager = manager(&journal_path);
    install_managed(&manager).await;
    let proxy_addr = spawn_proxy(manager, upstream_addr, registry_for(endpoint)).await;

    let mut client = TcpStream::connect(proxy_addr).await.unwrap();
    // One write, head and body together, so the terminating chunk is
    // judged with the head read before the upstream can answer.
    let mut request =
        b"POST /pulls HTTP/1.1\r\nHost: example.test\r\nContent-Length: 64\r\n\r\n".to_vec();
    request.extend_from_slice(&[b'x'; 64]);
    client.write_all(&request).await.unwrap();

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
    assert!(text.starts_with("HTTP/1.1 403"), "client response: {text}");
    assert!(
        text.contains("X-ADX-Egress-Terminated: big_request"),
        "termination header: {text}"
    );

    // The credential still crossed to the upstream with the rewritten
    // head; the terminating body block did not.
    let seen = String::from_utf8_lossy(&captured.lock().unwrap().clone()).to_string();
    assert!(
        seen.contains("Authorization: Bearer token-1"),
        "upstream saw: {seen}"
    );
    assert!(
        !seen.contains("xxxx"),
        "the terminating body block must not cross: {seen}"
    );

    let lines = wait_for_outcome(&journal_path).await;
    assert_eq!(lines[1]["outcome"]["state"], "unknown");
    let detail = lines[1]["outcome"]["detail"].as_str().unwrap_or_default();
    assert_eq!(detail, "terminated:metrics-sidecar:big_request");
    assert_eq!(lines[1]["termination"]["monitor"], "metrics-sidecar");
    assert_eq!(lines[1]["termination"]["reason_code"], "big_request");
    let request_bytes = lines[1]["traffic"]["request_bytes"].as_u64().unwrap();
    assert!(request_bytes > 0, "request bytes: {request_bytes}");
    assert_eq!(lines[1]["traffic"]["response_bytes"], 0);
}

#[test]
fn missing_listen_flag_fails_fast() {
    let output = Command::new(env!("CARGO_BIN_EXE_egress-monitor-plugin"))
        .output()
        .expect("run the plugin binary without flags");
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("exactly one of --listen or --unix"),
        "stderr: {stderr}"
    );
}
