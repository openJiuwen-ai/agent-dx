use bytes::Bytes;
use futures_util::future::poll_fn;
use h2::RecvStream;
use h2::SendStream;
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::task::Poll;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

#[derive(Clone, Default)]
pub struct RelayStats {
    bytes_up: Arc<AtomicU64>,
    bytes_down: Arc<AtomicU64>,
}

impl RelayStats {
    pub(crate) fn track(
        &self,
        meter: &Arc<crate::common::traffic::TrafficMeter>,
    ) -> crate::common::traffic::Registration {
        meter.register(crate::common::traffic::ByteCounters {
            up: self.bytes_up.clone(),
            down: self.bytes_down.clone(),
        })
    }

    pub fn snapshot(&self) -> (u64, u64) {
        (
            self.bytes_up.load(Ordering::Relaxed),
            self.bytes_down.load(Ordering::Relaxed),
        )
    }
}

/// Relay one CONNECT stream to a TCP socket. No protocol bytes are inspected.
pub async fn relay_h2_tcp<S>(
    recv: RecvStream,
    send: SendStream<Bytes>,
    tcp: S,
) -> io::Result<(u64, u64)>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let stats = RelayStats::default();
    relay_h2_tcp_with_stats(recv, send, tcp, stats.clone()).await?;
    Ok(stats.snapshot())
}

/// Relay with counters that remain observable even when the future is
/// cancelled by an explicit route change or finishes with a stream error.
pub async fn relay_h2_tcp_with_stats<S>(
    recv: RecvStream,
    send: SendStream<Bytes>,
    tcp: S,
    stats: RelayStats,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    relay_h2_tcp_observed(recv, send, tcp, stats, None).await
}

pub(crate) async fn relay_h2_tcp_observed<S>(
    mut recv: RecvStream,
    mut send: SendStream<Bytes>,
    mut tcp: S,
    stats: RelayStats,
    progress: Option<Arc<crate::common::transfer::TransferProgress>>,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    // Match the CONNECT transport frame budget so a full TCP read normally
    // becomes one DATA frame instead of four copies and four scheduler turns.
    let mut buf = [0u8; 64 * 1024];
    let mut h2_input_open = true;
    let mut tcp_input_open = true;
    while h2_input_open || tcp_input_open {
        tokio::select! {
            // Once input has reached EOF, recv.data() is no longer polled.
            error = wait_for_reset(&mut send), if !h2_input_open => return Err(error),
            frame = recv.data(), if h2_input_open => {
                match frame {
                    Some(Ok(data)) => {
                        let n = data.len() as u64;
                        recv.flow_control().release_capacity(data.len()).map_err(|e| io::Error::other(e.to_string()))?;
                        tokio::select! {
                            error = wait_for_reset(&mut send) => return Err(error),
                            result = write_request(&mut tcp, &data, progress.as_deref()) => result?,
                        }
                        stats.bytes_up.fetch_add(n, Ordering::Relaxed);
                    }
                    Some(Err(e)) => return Err(io::Error::other(e.to_string())),
                    None => {
                        tcp.shutdown().await?;
                        h2_input_open = false;
                    }
                }
            }
            result = tcp.read(&mut buf), if tcp_input_open => {
                let n = result?;
                if n == 0 {
                    send.send_data(Bytes::new(), true).map_err(|e| io::Error::other(e.to_string()))?;
                    tcp_input_open = false;
                    continue;
                }
                stats.bytes_down.fetch_add(n as u64, Ordering::Relaxed);
                if let Some(progress) = &progress { progress.progress(false, n); }
                let mut data = Bytes::copy_from_slice(&buf[..n]);
                while !data.is_empty() {
                    send.reserve_capacity(data.len());
                    let capacity = poll_fn(|cx| {
                        let result = send.poll_capacity(cx);
                        if let Some(progress) = &progress {
                            progress.h2_wait.observe(matches!(result,Poll::Pending|Poll::Ready(Some(Ok(0)))),||progress.now_ms());
                        }
                        result
                    }).await
                        .ok_or_else(|| io::Error::other("h2 stream closed"))?
                        .map_err(|e| io::Error::other(e.to_string()))?;
                    if capacity == 0 { continue; }
                    let amount = capacity.min(data.len());
                    let chunk = data.split_to(amount);
                    send.send_data(chunk, false).map_err(|e| io::Error::other(e.to_string()))?;
                    if let Some(progress) = &progress { progress.h2_enqueued_bytes.fetch_add(amount as u64, Ordering::Relaxed); }
                }
            }
        }
    }
    Ok(())
}

async fn wait_for_reset(send: &mut SendStream<Bytes>) -> io::Error {
    match poll_fn(|cx| send.poll_reset(cx)).await {
        Ok(reason) => io::Error::new(
            io::ErrorKind::ConnectionReset,
            format!("peer reset CONNECT stream: {reason}"),
        ),
        Err(error) => io::Error::other(error),
    }
}

async fn write_request<S>(
    tcp: &mut S,
    data: &[u8],
    progress: Option<&crate::common::transfer::TransferProgress>,
) -> io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    let Some(progress) = progress else {
        return tcp.write_all(data).await;
    };
    let mut remaining = data;
    while !remaining.is_empty() {
        let written = poll_fn(|cx| {
            let result = std::pin::Pin::new(&mut *tcp).poll_write(cx, remaining);
            progress
                .request_wait
                .observe(result.is_pending(), || progress.now_ms());
            result
        })
        .await?;
        if written == 0 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "runtime TCP write returned zero",
            ));
        }
        remaining = &remaining[written..];
    }
    progress.progress(true, data.len());
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn stream_reset_cleans_relay_blocked_writing_request() {
        let (client_io, server_io) = tokio::io::duplex(65_536);
        let (relay_io, mut workload) = tokio::io::duplex(1);
        let (incoming, stream) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let mut connection = h2::server::handshake(server_io).await.unwrap();
            let (request, mut response) = connection.accept().await.unwrap().unwrap();
            let send = response
                .send_response(http::Response::new(()), false)
                .unwrap();
            incoming.send((request.into_body(), send)).unwrap();
            while connection.accept().await.is_some() {}
        });
        let (mut client, connection) = h2::client::handshake(client_io).await.unwrap();
        let client_driver = tokio::spawn(connection);
        let (response, mut send) = client.send_request(http::Request::new(()), false).unwrap();
        let _response = response.await.unwrap();
        let (recv, relay_send) = stream.await.unwrap();
        let relay = tokio::spawn(relay_h2_tcp(recv, relay_send, relay_io));

        send.send_data(Bytes::from_static(b"request body"), false)
            .unwrap();
        let mut byte = [0];
        workload.read_exact(&mut byte).await.unwrap();
        assert_eq!(byte, [b'r']);

        send.send_reset(h2::Reason::CANCEL);
        let error = tokio::time::timeout(std::time::Duration::from_secs(2), relay)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::ConnectionReset);
        client_driver.abort();
        server.abort();
    }

    #[test]
    fn relay_stats_survive_cloned_owner_and_accumulate() {
        let stats = RelayStats::default();
        let observer = stats.clone();
        stats.bytes_up.fetch_add(17, Ordering::Relaxed);
        stats.bytes_down.fetch_add(29, Ordering::Relaxed);
        drop(stats);
        assert_eq!(observer.snapshot(), (17, 29));
    }
}
