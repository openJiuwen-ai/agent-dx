use std::net::SocketAddr;
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};

/// Accept a connection without permanently losing a listener on transient
/// resource pressure such as EMFILE/ENFILE. The future remains cancellable by
/// its caller's `select!`, while repeated failures use a bounded backoff.
pub async fn accept_with_backoff(
    listener: &TcpListener,
    listener_name: &'static str,
) -> (TcpStream, SocketAddr) {
    retry_accept(|| listener.accept(), listener_name).await
}

async fn retry_accept<T, F: std::future::Future<Output = std::io::Result<T>>>(
    mut accept: impl FnMut() -> F,
    listener_name: &'static str,
) -> T {
    let mut backoff = Duration::from_millis(10);
    loop {
        match accept().await {
            Ok(accepted) => return accepted,
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => {
                adx_observability::warn!(
                    %error,
                    listener = listener_name,
                    backoff_ms = backoff.as_millis(),
                    "TCP accept failed; retrying"
                );
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(1));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn retries_interrupts_immediately_and_caps_resource_backoff() {
        let start = tokio::time::Instant::now();
        let mut attempts = 0;
        retry_accept(
            || {
                attempts += 1;
                std::future::ready(match attempts {
                    1 => Err(std::io::ErrorKind::Interrupted.into()),
                    2..=10 => Err(std::io::ErrorKind::Other.into()),
                    _ => Ok(()),
                })
            },
            "test",
        )
        .await;
        // 10, 20, 40, 80, 160, 320, 640, 1000, 1000 ms
        assert_eq!(start.elapsed(), Duration::from_millis(3270));
    }
}
