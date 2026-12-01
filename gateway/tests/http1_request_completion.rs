//! Dependency regressions for backend HTTP/1 request completion.
use bytes::Bytes;
use http_body_util::{Empty, Full};
use hyper::Request;
use hyper_util::rt::TokioIo;
use std::cell::Cell;
use std::io;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, ReadBuf};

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

#[derive(Clone, Copy)]
enum ReadState {
    Pending,
    Response,
    Close,
    Done,
}

struct ClosingReader {
    state: Rc<Cell<ReadState>>,
    reset: bool,
}

impl AsyncRead for ClosingReader {
    fn poll_read(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        // Explicit test polling controls readiness. Unlike Tokio IO this does
        // not consume cooperative budget, allowing close and channel yield to
        // occur in the same connection poll (hyper#4222).
        match self.state.get() {
            ReadState::Pending => Poll::Pending,
            ReadState::Response => {
                buffer.put_slice(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n");
                self.state.set(ReadState::Pending);
                Poll::Ready(Ok(()))
            }
            ReadState::Close => {
                self.state.set(ReadState::Done);
                if self.reset {
                    Poll::Ready(Err(io::Error::new(io::ErrorKind::ConnectionReset, "reset")))
                } else {
                    Poll::Ready(Ok(()))
                }
            }
            ReadState::Done => panic!("connection must not poll closed IO again"),
        }
    }
}

async fn closing_connection_cancels_queued_request(reset: bool) {
    let state = Rc::new(Cell::new(ReadState::Pending));
    let io = tokio::io::join(
        ClosingReader {
            state: state.clone(),
            reset,
        },
        Vec::<u8>::new(),
    );
    let (mut sender, connection) =
        hyper::client::conn::http1::handshake::<_, Empty<Bytes>>(TokioIo::new(io))
            .await
            .unwrap();
    tokio::pin!(connection);
    // Complete one exchange to enter idle keep-alive, as in the backend pool.
    let first = sender.send_request(Request::new(Empty::new()));
    assert!(futures_util::poll!(&mut connection).is_pending());
    state.set(ReadState::Response);
    assert!(futures_util::poll!(&mut connection).is_pending());
    assert_eq!(first.await.unwrap().status(), 200);
    assert!(sender.is_ready());

    let request = Request::builder()
        .uri("/not-sent")
        .body(Empty::new())
        .unwrap();
    let response = sender.try_send_request(request);
    state.set(ReadState::Close);

    let (budget_tx, mut budget_rx) = tokio::sync::mpsc::unbounded_channel();
    loop {
        budget_tx.send(()).unwrap();
        let received = budget_rx.recv();
        tokio::pin!(received);
        if futures_util::poll!(&mut received).is_pending() {
            break;
        }
    }
    assert!(
        futures_util::poll!(&mut connection).is_pending(),
        "connection must finish canceling queued requests before completing"
    );
    assert!(sender.is_closed());
    tokio::task::yield_now().await;
    assert!(futures_util::poll!(&mut connection).is_ready());
    // Keep both sender and completed connection alive: dropping either must
    // not be required for the request's callback to resolve.
    let error = tokio::time::timeout(Duration::from_secs(1), response)
        .await
        .expect("queued request must receive a cancellation")
        .expect_err("closed connection cannot complete the queued request");
    assert!(error.error().is_canceled(), "{error:?}");
    assert_eq!(error.message().unwrap().uri(), "/not-sent");
}

#[tokio::test]
async fn idle_eof_cancels_queued_request_even_when_dispatch_yields() {
    closing_connection_cancels_queued_request(false).await;
}

#[tokio::test]
async fn reset_cancels_queued_request_even_when_dispatch_yields() {
    closing_connection_cancels_queued_request(true).await;
}
