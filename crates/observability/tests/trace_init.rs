use adx_observability::trace::{self, Trace};
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::mpsc;
use std::time::Duration;

#[test]
fn enabled_trace_requires_valid_endpoint_and_keeps_general_query_path() {
    std::env::set_var("ADX_TRACE_ENABLED", "true");
    std::env::remove_var("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT");
    std::env::remove_var("OTEL_EXPORTER_OTLP_ENDPOINT");
    let error = match trace::init("trace-init-test") {
        Ok(_) => panic!("enabled tracing without an endpoint must fail"),
        Err(error) => error,
    };
    assert!(
        error
            .to_string()
            .contains("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"),
        "{error}"
    );

    for invalid in [
        "collector:4318",
        "http://127.0.0.1:abc/v1/traces",
        "http://127.0.0.1:65536/v1/traces",
        "http://127.0.0.1:99999/v1/traces",
        "http://127.0.0.1:/v1/traces",
        "http://127.0.0.1:0/v1/traces",
    ] {
        std::env::set_var("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", invalid);
        assert!(
            trace::init("trace-init-test").is_err(),
            "accepted invalid endpoint {invalid}"
        );
    }

    // A failed logging initialization must not leave a global subscriber
    // installed with stopped file/stdout writers.
    std::env::set_var(
        "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
        "http://127.0.0.1:abc/v1/traces",
    );
    assert!(adx_observability::logging::init("trace-init-test", false).is_err());
    std::env::set_var("ADX_LOG_FORMAT", "json");
    assert!(adx_observability::logging::init("trace-init-test", false).is_err());
    std::env::remove_var("ADX_LOG_FORMAT");
    use tracing_subscriber::util::SubscriberInitExt;
    tracing_subscriber::registry()
        .try_init()
        .expect("failed logging init must not install a global subscriber");

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let (sender, receiver) = mpsc::channel();
    let server = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        let _ = socket.set_read_timeout(Some(Duration::from_secs(5)));
        let mut buffer = Vec::new();
        let mut chunk = [0u8; 1024];
        while !buffer.windows(4).any(|window| window == b"\r\n\r\n") {
            let read = socket.read(&mut chunk).unwrap_or(0);
            if read == 0 {
                break;
            }
            buffer.extend_from_slice(&chunk[..read]);
        }
        let request = String::from_utf8_lossy(&buffer).to_string();
        let _ =
            socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
        let _ = socket.flush();
        sender
            .send(request.lines().next().unwrap_or("").to_owned())
            .unwrap();
    });

    std::env::remove_var("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT");
    std::env::set_var(
        "OTEL_EXPORTER_OTLP_ENDPOINT",
        format!("http://{address}/collector?region=dev"),
    );
    std::env::set_var("OTEL_BSP_SCHEDULE_DELAY", "10");
    let guard = trace::init("trace-init-test").expect("valid endpoint must initialize");
    drop(Trace::child("endpoint-test"));
    drop(guard);

    let request_line = receiver.recv_timeout(Duration::from_secs(10)).unwrap();
    server.join().unwrap();
    assert!(
        request_line.starts_with("POST /collector/v1/traces?region=dev "),
        "{request_line}"
    );
}
