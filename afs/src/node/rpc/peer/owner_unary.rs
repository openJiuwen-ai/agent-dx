//! End OwnerFs unary requests on the last DATA frame. Otherwise hyper
//! sends an empty END_STREAM frame that h2 may flush as a separate write.

use std::{
    pin::Pin,
    task::{Context, Poll, ready},
};

use http_body::{Body, Frame};
use tonic::{Status, body::Body as GrpcBody, codegen::Bytes, codegen::http::Request};
use tower::util::MapRequest;

type GrpcRequest = Request<GrpcBody>;
type UnaryService<S> = MapRequest<S, fn(GrpcRequest) -> GrpcRequest>;
pub(super) type Client = super::OwnerFilesClient<UnaryService<tonic::transport::Channel>>;

pub(super) fn unary<S>(inner: S) -> UnaryService<S> {
    MapRequest::new(inner, |request| {
        request.map(|inner| {
            GrpcBody::new(UnaryBody {
                inner,
                buffered: None,
                done: false,
            })
        })
    })
}

struct UnaryBody {
    inner: GrpcBody,
    buffered: Option<Result<Frame<Bytes>, Status>>,
    done: bool,
}

impl Body for UnaryBody {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
        if self.done {
            return Poll::Ready(None);
        }
        let frame = match self.buffered.take() {
            Some(frame) => Some(frame),
            None => ready!(Pin::new(&mut self.inner).poll_frame(cx)),
        };
        // Tonic normally has EOF ready immediately after a unary message.
        // Never wait for EOF or discard a subsequent frame or error.
        if matches!(frame, Some(Ok(_))) {
            match Pin::new(&mut self.inner).poll_frame(cx) {
                Poll::Ready(None) => self.done = true,
                Poll::Ready(Some(next)) => self.buffered = Some(next),
                Poll::Pending => {}
            }
        } else {
            self.done = true;
        }
        Poll::Ready(frame)
    }

    fn is_end_stream(&self) -> bool {
        self.done
    }
}
