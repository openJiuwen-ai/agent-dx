//! Dependency regressions for backend HTTP/1 request completion.
use bytes::Bytes;
use http_body_util::Full;
use hyper::Request;
use hyper_util::rt::TokioIo;
use std::time::Duration;

#[tokio::test]
async fn final_request_frame_shorter_than_content_length_fails_without_peer_response() {
    // Keep the peer open without replying. A locally detected short body must
    // fail independently of a server timeout or connection close (hyper#4270).
    let (client, _peer) = tokio::io::duplex(4096);
    let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(client))
        .await
        .unwrap();
    let driver = tokio::spawn(connection);
    let request = Request::builder()
        .method("POST")
        .uri("/invoke")
        .header("content-length", "10")
        .body(Full::new(Bytes::from_static(b"hello")))
        .unwrap();
    let result = tokio::time::timeout(Duration::from_secs(1), sender.send_request(request)).await;
    driver.abort();
    let _ = driver.await;
    let error = result
        .expect("short outgoing body must not wait for a response")
        .expect_err("short outgoing body must be rejected");
    assert!(error.is_body_write_aborted(), "{error:?}");
}
