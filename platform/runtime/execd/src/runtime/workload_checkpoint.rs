//! Optional cooperation with a trusted guest launcher. No caller-supplied
//! socket path, command or application data crosses the control plane.

use std::io;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::UnixStream;

pub(super) enum Phase {
    Prepare,
    Continue,
    Restore,
}

pub(super) async fn notify(phase: Phase) -> io::Result<()> {
    if !super::entrypoint::cooperative_checkpoint() {
        return Ok(());
    }
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        let socket = UnixStream::connect("/tmp/adx-workload/checkpoint.sock").await?;
        exchange(socket, phase).await
    })
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "workload checkpoint timed out"))?
}

async fn exchange(mut stream: impl AsyncRead + AsyncWrite + Unpin, phase: Phase) -> io::Result<()> {
    let request = match phase {
        Phase::Prepare => "prepare\n",
        Phase::Continue => "continue\n",
        Phase::Restore => "restore\n",
    };
    stream.write_all(request.as_bytes()).await?;
    let mut reply = Vec::new();
    stream.take(4).read_to_end(&mut reply).await?;
    if reply != b"ok\n" {
        return Err(io::Error::other("workload checkpoint not acknowledged"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn failed_restore_and_refused_rollback_are_not_acknowledgements() {
        for (phase, request) in [
            (Phase::Continue, b"continue\n".as_slice()),
            (Phase::Restore, b"restore\n"),
        ] {
            let (mut peer, client) = tokio::io::duplex(64);
            let responder = tokio::spawn(async move {
                let mut buf = vec![0; request.len()];
                peer.read_exact(&mut buf).await.unwrap();
                assert_eq!(buf, request);
                peer.write_all(b"no\n").await.unwrap();
            });
            assert!(exchange(client, phase).await.is_err());
            responder.await.unwrap();
        }
    }
    #[tokio::test]
    async fn checkpoint_requires_positive_ack_and_peer_close() {
        for ack in [b"ok\n".as_slice(), b"", b"no\n", b"ok\nextra"] {
            let (mut peer, client) = tokio::io::duplex(64);
            let responder = tokio::spawn(async move {
                let mut buf = [0; 8];
                peer.read_exact(&mut buf).await.unwrap();
                assert_eq!(&buf, b"prepare\n");
                peer.write_all(ack).await.unwrap();
            });
            assert_eq!(
                exchange(client, Phase::Prepare).await.is_ok(),
                ack == b"ok\n"
            );
            responder.await.unwrap();
        }
    }
}
