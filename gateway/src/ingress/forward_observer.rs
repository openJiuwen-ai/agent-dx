//! Completion reporting for a single pinned HTTP request or upgraded connection.
use super::{connector::StreamCancellation, server::ProxyBody};
use hyper::body::{Body, Frame, SizeHint};
use std::{
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};
use tokio::{sync::watch, task::JoinHandle};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForwardEnd {
    NotStarted,
    Complete,
    DownstreamClosed,
    Uncertain,
}

// Check on every poll, even after a suspended process wakes with buffered
// I/O ready and the task responsible for renewal has not yet run.
pub(super) async fn lease_expired(lease: Option<watch::Receiver<tokio::time::Instant>>) {
    use std::future::{poll_fn, Future};
    let Some(mut lease) = lease else {
        return std::future::pending().await;
    };
    loop {
        let until = *lease.borrow_and_update();
        let mut changed = std::pin::pin!(lease.changed());
        let renewed = poll_fn(|cx| match changed.as_mut().poll(cx) {
            Poll::Pending if tokio::time::Instant::now() >= until => Poll::Ready(false),
            Poll::Pending => Poll::Pending,
            Poll::Ready(value) => Poll::Ready(value.is_ok()),
        })
        .await;
        if !renewed {
            return;
        }
    }
}

pub struct ForwardObserver {
    finish: Option<Box<dyn FnOnce(ForwardEnd) + Send>>,
    pub(super) lease: watch::Receiver<tokio::time::Instant>,
    pub(super) sent: bool,
    pub(super) http_driver: Option<JoinHandle<()>>,
    pub(super) upstream_cancellation: Option<Arc<StreamCancellation>>,
}

impl ForwardObserver {
    pub fn new(
        lease: watch::Receiver<tokio::time::Instant>,
        finish: impl FnOnce(ForwardEnd) + Send + 'static,
    ) -> Self {
        Self {
            finish: Some(Box::new(finish)),
            lease,
            sent: false,
            http_driver: None,
            upstream_cancellation: None,
        }
    }

    pub(super) fn finish(&mut self, end: ForwardEnd) {
        let Some(callback) = self.finish.take() else {
            return;
        };
        if end == ForwardEnd::DownstreamClosed {
            if let Some(stream) = self.upstream_cancellation.take() {
                stream.cancel();
            }
            if let Some(driver) = self.http_driver.take() {
                // Wait until the HTTP driver has dropped its CONNECT stream
                // before reporting that the request's transport has ended.
                driver.abort();
                tokio::spawn(async move {
                    let _ = driver.await;
                    callback(end);
                });
                return;
            }
        }
        callback(end);
    }
}

impl Drop for ForwardObserver {
    fn drop(&mut self) {
        let end = if !self.sent {
            ForwardEnd::NotStarted
        } else if self.http_driver.is_some() {
            ForwardEnd::DownstreamClosed
        } else {
            ForwardEnd::Uncertain
        };
        self.finish(end);
    }
}

pub(super) struct ObservedBody {
    body: ProxyBody,
    observer: Option<ForwardObserver>,
}

impl ObservedBody {
    pub(super) fn new(body: ProxyBody, mut observer: ForwardObserver) -> Self {
        if body.is_end_stream() {
            observer.finish(ForwardEnd::Complete);
        }
        Self {
            body,
            observer: Some(observer),
        }
    }
}

impl Body for ObservedBody {
    type Data = <ProxyBody as Body>::Data;
    type Error = <ProxyBody as Body>::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let Some(observer) = self.observer.as_ref() else {
            return Poll::Ready(None);
        };
        if tokio::time::Instant::now() >= *observer.lease.borrow() {
            if let Some(mut observer) = self.observer.take() {
                observer.finish(ForwardEnd::Uncertain);
            }
            return Poll::Ready(Some(Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "forwarding lease expired",
            )
            .into())));
        }
        let frame = Pin::new(&mut self.body).poll_frame(cx);
        let outcome = match &frame {
            Poll::Ready(Some(Err(_))) => Some(ForwardEnd::Uncertain),
            Poll::Ready(None) => Some(ForwardEnd::Complete),
            Poll::Ready(Some(Ok(_))) if self.body.is_end_stream() => Some(ForwardEnd::Complete),
            _ => None,
        };
        if let Some(end) = outcome {
            if let Some(mut observer) = self.observer.take() {
                observer.finish(end);
            }
        }
        frame
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }
    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use http_body_util::{BodyExt, Full};
    use tokio::sync::oneshot;

    fn body() -> ProxyBody {
        Full::new(Bytes::from_static(b"application payload"))
            .map_err(|never: std::convert::Infallible| match never {})
            .boxed_unsync()
    }

    #[tokio::test]
    async fn expired_lease_drops_buffered_frames_before_the_renewal_task_runs() {
        let (_keep_alive, expired) = watch::channel(tokio::time::Instant::now());
        let observer = ForwardObserver::new(expired, |_| {});
        let mut stream = ObservedBody::new(body(), observer);
        assert!(stream.frame().await.unwrap().is_err());
        assert!(stream.frame().await.is_none());
    }

    #[tokio::test]
    async fn forwarding_receipt_follows_stream_completion_and_cancellation() {
        for consume in [true, false] {
            let (_cancel, cancelled) =
                watch::channel(tokio::time::Instant::now() + std::time::Duration::from_secs(60));
            let (send, mut result) = oneshot::channel();
            let mut observer = ForwardObserver::new(cancelled, move |end| {
                let _ = send.send(end);
            });
            observer.sent = true;
            let body = ObservedBody::new(body(), observer);
            assert!(matches!(
                result.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ));
            if consume {
                assert_eq!(
                    body.collect().await.unwrap().to_bytes(),
                    "application payload"
                );
                assert_eq!(result.await.unwrap(), ForwardEnd::Complete);
            } else {
                drop(body);
                assert_eq!(result.await.unwrap(), ForwardEnd::Uncertain);
            }
        }
    }
}
