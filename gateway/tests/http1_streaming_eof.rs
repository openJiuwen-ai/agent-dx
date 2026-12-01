//! Protect streaming HTTP/1 completion on the same auto connection driver as Ingress.
use bytes::Bytes;
use http_body_util::StreamBody;
use hyper::body::{Body, Frame};
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::{TokioExecutor, TokioIo};
use std::convert::Infallible;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

#[derive(Default)]
struct EofDuringWriteRecheck(u8);

impl Body for EofDuringWriteRecheck {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        self.0 += 1;
        // Model an EOF becoming available between the driver's two write polls.
        // No later notification is needed: the recheck observes EOF in this poll.
        // Regression described in https://github.com/hyperium/hyper/pull/4143.
        match self.0 {
            1 => Poll::Ready(Some(Ok(Frame::data(Bytes::from_static(b"adx-body"))))),
            2 => Poll::Pending,
            _ => Poll::Ready(None),
        }
    }
}

#[tokio::test]
async fn streaming_eof_reaches_the_client_before_the_next_keepalive_request() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let service = service_fn(|_: Request<hyper::body::Incoming>| async {
            Ok::<_, Infallible>(Response::new(EofDuringWriteRecheck::default()))
        });
        hyper_util::server::conn::auto::Builder::new(TokioExecutor::new())
            .serve_connection_with_upgrades(TokioIo::new(socket), service)
            .await
    });
    let mut client = TcpStream::connect(address).await.unwrap();
    for sequence in 0..2 {
        client
            .write_all(b"GET /download HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .unwrap();
        let mut wire = Vec::new();
        let result = tokio::time::timeout(Duration::from_secs(1), async {
            let mut buffer = [0u8; 512];
            while !wire.ends_with(b"\r\n0\r\n\r\n") {
                let count = client.read(&mut buffer).await.unwrap();
                if count == 0 {
                    break;
                }
                wire.extend_from_slice(&buffer[..count]);
            }
        })
        .await;
        if result.is_err() || !wire.ends_with(b"\r\n0\r\n\r\n") {
            drop(client);
            server.abort();
            let _ = server.await;
            panic!(
                "response {sequence} did not send its chunked terminator: {:?}",
                String::from_utf8_lossy(&wire)
            );
        }
        assert!(wire.starts_with(b"HTTP/1.1 200"));
        assert!(wire.windows(b"adx-body".len()).any(|p| p == b"adx-body"));
    }
    drop(client);
    server.abort();
    let _ = server.await;
}

struct FinalDataDuringWriteRecheck {
    step: u8,
    remaining: usize,
}

impl Body for FinalDataDuringWriteRecheck {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        self.step += 1;
        match self.step {
            1 => Poll::Ready(Some(Ok(Frame::data(Bytes::from(vec![b'a'; 1323]))))),
            2 => Poll::Pending,
            3 => Poll::Ready(Some(Ok(Frame::data(Bytes::from(vec![
                b'b';
                self.remaining
            ]))))),
            _ => Poll::Ready(None),
        }
    }
}

#[tokio::test]
async fn fixed_length_final_frame_is_flushed_without_another_body_wakeup() {
    // 1323 is a deliberately selected frame boundary, not a protocol limit.
    // Cover the fixed-length variant of hyper#4143 used by /invoke responses.
    for length in [5390, 5391, 5400] {
        let (mut client, server_io) = tokio::io::duplex(16 * 1024);
        let server = tokio::spawn(async move {
            let service = service_fn(move |_: Request<hyper::body::Incoming>| async move {
                Ok::<_, Infallible>(
                    Response::builder()
                        .header("content-length", length)
                        .body(FinalDataDuringWriteRecheck {
                            step: 0,
                            remaining: length - 1323,
                        })
                        .unwrap(),
                )
            });
            hyper_util::server::conn::auto::Builder::new(TokioExecutor::new())
                .serve_connection_with_upgrades(TokioIo::new(server_io), service)
                .await
        });
        client
            .write_all(b"POST /invoke HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\n\r\n")
            .await
            .unwrap();
        let mut wire = Vec::new();
        let result = tokio::time::timeout(Duration::from_secs(1), async {
            let mut buffer = [0; 8192];
            loop {
                let count = client.read(&mut buffer).await.unwrap();
                assert_ne!(count, 0, "unexpected EOF");
                wire.extend_from_slice(&buffer[..count]);
                if let Some(end) = wire.windows(4).position(|part| part == b"\r\n\r\n") {
                    if wire.len() == end + 4 + length {
                        assert_eq!(&wire[end + 4..end + 4 + 1323], vec![b'a'; 1323]);
                        assert_eq!(&wire[end + 4 + 1323..], vec![b'b'; length - 1323]);
                        break;
                    }
                }
            }
        })
        .await;
        server.abort();
        let _ = server.await;
        assert!(
            result.is_ok(),
            "fixed-length response stalled at {} bytes",
            wire.len()
        );
        assert!(wire.starts_with(b"HTTP/1.1 200"));
    }
}

#[tokio::test]
async fn response_headers_are_flushed_while_waiting_for_the_first_body_frame() {
    // A tiny writable buffer forces partial writes. The response head must
    // arrive even though the backend body has not produced its first frame.
    let (mut client, server_io) = tokio::io::duplex(64);
    let (ready, mut receiver) = mpsc::channel(1);
    let server = tokio::spawn(async move {
        let service = service_fn(move |_: Request<hyper::body::Incoming>| {
            let ready = ready.clone();
            async move {
                let (body_tx, body_rx) = mpsc::channel::<Result<Frame<Bytes>, Infallible>>(1);
                ready.send(body_tx).await.unwrap();
                Ok::<_, Infallible>(
                    Response::builder()
                        .header("content-length", "5")
                        .body(StreamBody::new(ReceiverStream::new(body_rx)))
                        .unwrap(),
                )
            }
        });
        hyper_util::server::conn::auto::Builder::new(TokioExecutor::new())
            .serve_connection_with_upgrades(TokioIo::new(server_io), service)
            .await
    });
    let result = tokio::time::timeout(Duration::from_secs(1), async {
        client
            .write_all(b"GET /invoke HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let body_tx = receiver.recv().await.unwrap();
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            head.push(client.read_u8().await.unwrap());
        }
        assert!(head.starts_with(b"HTTP/1.1 200"));
        body_tx
            .send(Ok(Frame::data(Bytes::from_static(b"hello"))))
            .await
            .unwrap();
        drop(body_tx);
        let mut body = Vec::new();
        client.read_to_end(&mut body).await.unwrap();
        assert_eq!(body, b"hello");
    })
    .await;
    server.abort();
    let _ = server.await;
    result.expect("response headers or final body flush stalled");
}
