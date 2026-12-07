use adx_cli::{http, Cli, Command, Configuration};
use clap::Parser;
use std::time::Duration;

#[tokio::test]
async fn http_omits_adx_auth_when_no_token_is_configured() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let app = axum::Router::new().fallback(|request: axum::extract::Request| async move {
        assert!(!request.headers().contains_key("x-adx-auth"));
        "hello"
    });
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let cli = Cli::try_parse_from(["adx", "http", "--template", "demo", "--version", "1"]).unwrap();
    let Command::Http(args) = &cli.command else {
        panic!("http command")
    };
    let config =
        Configuration::new(&endpoint, String::new(), None, Duration::from_secs(3), true).unwrap();
    let mut output = Vec::new();
    http::execute(args, &config, &mut output).await.unwrap();
    assert_eq!(output, b"hello");
    server.abort();
}

#[tokio::test]
async fn http_routes_body_and_reports_binding_before_streaming_output() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let app = axum::Router::new().fallback(|request: axum::extract::Request| async {
        assert_eq!(request.method(), "POST");
        assert_eq!(request.headers()["x-adx-auth"], "Bearer tenant-key");
        assert_eq!(request.headers()["authorization"], "Sandbox business");
        assert_eq!(request.headers()["content-type"], "application/json");
        assert_eq!(
            request.headers()["x-adx-binding-id"],
            "user%3Aa%2F%E4%B8%AD%E6%96%87%25"
        );
        assert_eq!(request.uri().path(), "/agent/http/chat");
        let pairs: Vec<_> =
            url::form_urlencoded::parse(request.uri().query().unwrap().as_bytes()).collect();
        assert!(pairs
            .iter()
            .any(|(k, v)| k == "target" && v == "urn:adx:template:demo:1"));
        assert_eq!(pairs.iter().filter(|(k, _)| k == "q").count(), 2);
        assert_eq!(
            axum::body::to_bytes(request.into_body(), 1024)
                .await
                .unwrap(),
            "{\"message\":\"hi\"}"
        );
        (
            [("x-adx-binding-id", "user%3Aa%2F%E4%B8%AD%E6%96%87%25")],
            "data: hello\n\ndata: world\n\n",
        )
    });
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let cli = Cli::try_parse_from([
        "adx",
        "http",
        "--template",
        "demo",
        "--version",
        "1",
        "--binding-id",
        "user:a/中文%",
        "--method",
        "POST",
        "--path",
        "/chat?q=1&q=2",
        "--header",
        "Content-Type: application/json",
        "--header",
        "Authorization: Sandbox business",
        "--data",
        "{\"message\":\"hi\"}",
    ])
    .unwrap();
    let Command::Http(args) = &cli.command else {
        panic!("http command")
    };
    let config = Configuration::new(
        &endpoint,
        "tenant-key".into(),
        None,
        Duration::from_secs(3),
        true,
    )
    .unwrap();
    let mut output = Vec::new();
    http::execute(args, &config, &mut output).await.unwrap();
    assert_eq!(
        String::from_utf8(output).unwrap(),
        "AgentBinding: user:a/中文%\ndata: hello\n\ndata: world\n\n"
    );
    server.abort();
}

#[test]
fn http_validates_business_paths_and_preserves_explicit_binding() {
    let config = Configuration::new(
        "https://gateway.example",
        "key".into(),
        None,
        Duration::from_secs(3),
        false,
    )
    .unwrap();
    for path in [
        "https://other.example/",
        "//other.example/",
        "/../api/agent",
        "/%2e%2e/api",
        "/?target=other",
        "/?instance=other",
    ] {
        let cli = Cli::try_parse_from([
            "adx",
            "http",
            "--template",
            "demo",
            "--version",
            "1",
            "--path",
            path,
        ])
        .unwrap();
        let Command::Http(args) = cli.command else {
            panic!("http command")
        };
        assert!(args.url(&config.endpoint).is_err(), "{path}");
    }
    let cli = Cli::try_parse_from([
        "adx",
        "http",
        "--template",
        "demo",
        "--version",
        "1",
        "--binding-id",
        "existing",
        "--port",
        "8080",
    ])
    .unwrap();
    let Command::Http(args) = cli.command else {
        panic!("http command")
    };
    let url = args.url(&config.endpoint).unwrap();
    assert!(url
        .query_pairs()
        .any(|(k, v)| k == "target" && v == "urn:adx:template:demo:1"));
    assert!(url.query_pairs().any(|(k, v)| k == "port" && v == "8080"));
}

async fn assert_invalid_binding_notice_preserves_response(status: axum::http::StatusCode) {
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };

    for value in ["", "%", "%GG", "%FF", "%0A", "raw 中文"] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let mut headers = axum::http::HeaderMap::new();
        headers.insert(
            "x-adx-binding-id",
            axum::http::HeaderValue::from_bytes(value.as_bytes()).unwrap(),
        );
        let app = axum::Router::new().fallback(move |request: axum::extract::Request| {
            count.fetch_add(1, Ordering::SeqCst);
            let headers = headers.clone();
            async move {
                assert_eq!(request.method(), "POST");
                assert_eq!(
                    axum::body::to_bytes(request.into_body(), 1024)
                        .await
                        .unwrap(),
                    "business request"
                );
                (status, headers, "business response\n")
            }
        });
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let cli = Cli::try_parse_from([
            "adx",
            "http",
            "--template",
            "demo",
            "--version",
            "1",
            "--method",
            "POST",
            "--data",
            "business request",
        ])
        .unwrap();
        let Command::Http(args) = &cli.command else {
            panic!("http command")
        };
        let config =
            Configuration::new(&endpoint, "key".into(), None, Duration::from_secs(3), true)
                .unwrap();
        let mut output = Vec::new();
        let result = http::execute(args, &config, &mut output).await;
        server.abort();

        assert_eq!(output, b"business response\n", "header: {value:?}");
        assert_eq!(calls.load(Ordering::SeqCst), 1, "header: {value:?}");
        if status.is_success() {
            assert!(result.is_ok(), "header: {value:?}, result: {result:?}");
        } else {
            assert!(
                matches!(result, Err(adx_cli::Error::Server { status: code, .. }) if code == status.as_u16()),
                "header: {value:?}, result: {result:?}"
            );
        }
    }
}

#[tokio::test]
async fn invalid_binding_notice_preserves_successful_post_response() {
    assert_invalid_binding_notice_preserves_response(axum::http::StatusCode::OK).await;
}

#[tokio::test]
async fn invalid_binding_notice_preserves_failed_post_response() {
    assert_invalid_binding_notice_preserves_response(axum::http::StatusCode::SERVICE_UNAVAILABLE)
        .await;
}

#[tokio::test]
async fn response_stream_outlives_header_deadline_and_redirect_is_not_replayed() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut request = [0u8; 4096];
        assert!(socket.read(&mut request).await.unwrap() > 0);
        socket
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nfirst")
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(250)).await;
        socket.write_all(b"last!").await.unwrap();
    });
    let cli = Cli::try_parse_from(["adx", "http", "--template", "demo", "--version", "1"]).unwrap();
    let Command::Http(args) = &cli.command else {
        panic!("http command")
    };
    let config = Configuration::new(
        &endpoint,
        "key".into(),
        None,
        Duration::from_millis(100),
        true,
    )
    .unwrap();
    let mut output = Vec::new();
    http::execute(args, &config, &mut output).await.unwrap();
    assert_eq!(output, b"firstlast!");
    server.await.unwrap();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let count = calls.clone();
    let app = axum::Router::new().fallback(move || {
        count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        async {
            (
                axum::http::StatusCode::TEMPORARY_REDIRECT,
                [("location", "/again")],
                "redirect",
            )
        }
    });
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let config =
        Configuration::new(&endpoint, "key".into(), None, Duration::from_secs(3), true).unwrap();
    let mut output = Vec::new();
    assert!(matches!(
        http::execute(args, &config, &mut output).await,
        Err(adx_cli::Error::Server { status: 307, .. })
    ));
    assert_eq!(output, b"redirect");
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    server.abort();
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelling_stdin_upload_exits_while_input_pipe_remains_open() {
    use std::io::Write;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let started = std::sync::Arc::new(tokio::sync::Notify::new());
    let notify = started.clone();
    let app = axum::Router::new().fallback(move |request: axum::extract::Request| {
        let notify = notify.clone();
        async move {
            let _body = request.into_body();
            notify.notify_one();
            std::future::pending::<String>().await
        }
    });
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let mut child = std::process::Command::new(env!("CARGO_BIN_EXE_adx"))
        .args([
            "--endpoint",
            &endpoint,
            "--allow-http",
            "http",
            "--template",
            "demo",
            "--version",
            "1",
            "--method",
            "POST",
            "--data-file",
            "-",
        ])
        .env("ADX_TOKEN", "tenant-key")
        .env_remove("ADX_CONFIG")
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    input.write_all(b"unfinished input\n").unwrap();
    tokio::time::timeout(Duration::from_secs(3), started.notified())
        .await
        .unwrap();
    assert!(std::process::Command::new("kill")
        .args(["-INT", &child.id().to_string()])
        .status()
        .unwrap()
        .success());
    let mut status = None;
    for _ in 0..30 {
        status = child.try_wait().unwrap();
        if status.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    if status.is_none() {
        child.kill().unwrap();
        child.wait().unwrap();
    }
    server.abort();
    assert_eq!(status.and_then(|s| s.code()), Some(130));
    drop(input);
}
