//! Meta 服务端按 RPC 方法计数，作为结构成本口径：一次文件操作花了几次 Meta 往返。
//!
//! 标签只取自下面的静态方法表，未知路径一律记为 `other`，客户端无法制造新标签。
//! 单测核对该表与 `meta.proto` 一致，新增 RPC 时漏登记会直接失败。

use std::task::{Context, Poll};

use tonic::codegen::http::Request;
use tower::{Layer, Service};

const META_RPCS: &[&str] = &[
    "afs.meta.v1.Meta/Ping",
    "afs.meta.v1.Meta/RegisterNode",
    "afs.meta.v1.Meta/LookupNode",
    "afs.meta.v1.OwnerRoots/ReserveRoot",
    "afs.meta.v1.OwnerRoots/ActivateRoot",
    "afs.meta.v1.OwnerRoots/AbortRoot",
    "afs.meta.v1.OwnerRoots/DeactivateRoot",
    "afs.meta.v1.OwnerRoots/ForceDeactivateRoot",
    "afs.meta.v1.OwnerRoots/MarkRootTombstonesIsolated",
    "afs.meta.v1.OwnerRoots/ClearRootTombstones",
    "afs.meta.v1.OwnerRoots/LookupRoot",
    "afs.meta.v1.OwnerRoots/ListOwnerRoots",
    "afs.meta.v1.OwnerRoots/ListActiveOutletRoots",
    "afs.meta.v1.OwnerRoots/AcquireRoot",
    "afs.meta.v1.OwnerRoots/ValidateRootAccess",
    "afs.meta.v1.OwnerRoots/WatchRootCommands",
    "afs.meta.v1.OwnerRoots/PollRootCommandBatch",
    "afs.meta.v1.OwnerRoots/AckRevocation",
    "afs.meta.v1.OwnerRoots/RecoverRoot",
    "afs.meta.v1.OwnerRoots/UpdateRootQuota",
    "afs.meta.v1.DfsMeta/UpdateGcReference",
    "afs.meta.v1.DfsMeta/ReleaseGcReferences",
    "afs.meta.v1.DfsMeta/RetainReader",
    "afs.meta.v1.DfsMeta/ReleaseReaders",
    "afs.meta.v1.DfsMeta/ReportReaders",
    "afs.meta.v1.DfsMeta/OpenFileRead",
    "afs.meta.v1.DfsMeta/CollectGarbage",
    "afs.meta.v1.DfsMeta/Lookup",
    "afs.meta.v1.DfsMeta/Create",
    "afs.meta.v1.DfsMeta/Mkdir",
    "afs.meta.v1.DfsMeta/ReadDir",
    "afs.meta.v1.DfsMeta/Unlink",
    "afs.meta.v1.DfsMeta/Rmdir",
    "afs.meta.v1.DfsMeta/Rename",
    "afs.meta.v1.DfsMeta/Link",
    "afs.meta.v1.DfsMeta/Symlink",
    "afs.meta.v1.DfsMeta/Mknod",
    "afs.meta.v1.DfsMeta/ReadLink",
    "afs.meta.v1.DfsMeta/SetInodeAttributes",
    "afs.meta.v1.DfsMeta/GetXattr",
    "afs.meta.v1.DfsMeta/ListXattr",
    "afs.meta.v1.DfsMeta/PublishReadCache",
    "afs.meta.v1.DfsMeta/RetireReadCache",
    "afs.meta.v1.DfsMeta/RestoreFileChunk",
    "afs.meta.v1.DfsMeta/BindLazySource",
    "afs.meta.v1.DfsMeta/SetXattr",
    "afs.meta.v1.DfsMeta/RemoveXattr",
    "afs.meta.v1.DfsMeta/OpenWrite",
    "afs.meta.v1.DfsMeta/ResolveLockAuthority",
    "afs.meta.v1.DfsMeta/ResolveWriteAuthority",
    "afs.meta.v1.DfsMeta/RenewWriteLease",
    "afs.meta.v1.DfsMeta/ReleaseWriteLeases",
    "afs.meta.v1.DfsMeta/GetInode",
    "afs.meta.v1.DfsMeta/GetFileVersion",
    "afs.meta.v1.DfsMeta/GetPlacementSnapshot",
    "afs.meta.v1.DfsMeta/ValidateReplicaWrite",
    "afs.meta.v1.DfsMeta/ClaimReplicationTask",
    "afs.meta.v1.DfsMeta/ReportReplicationTask",
    "afs.meta.v1.DfsMeta/EnsureReplicaPlacement",
    "afs.meta.v1.DfsMeta/ReportChunkCorruption",
    "afs.meta.v1.DfsMeta/GetChunkSources",
    "afs.meta.v1.DfsMeta/ValidateReadGrants",
    "afs.meta.v1.DfsMeta/GetVersionHolders",
    "afs.meta.v1.DfsMeta/ValidateHolderGrant",
    "afs.meta.v1.DfsMeta/ValidateExternalReadGrants",
    "afs.meta.v1.DfsMeta/AuthorizeCurrentExternalRead",
    "afs.meta.v1.DfsMeta/AuthorizeExternalVersionRead",
    "afs.meta.v1.DfsMeta/SyncInodeMetadata",
    "afs.meta.v1.DfsMeta/CommitFileVersion",
];

fn method_label(path: &str) -> &'static str {
    let method = path.strip_prefix('/').unwrap_or(path);
    META_RPCS
        .iter()
        .copied()
        .find(|known| *known == method)
        .unwrap_or("other")
}

/// 每个请求在进入服务实现之前计数一次（含之后失败的请求）。
#[derive(Clone)]
pub(crate) struct MetaRpcCountLayer {
    calls: afs_metrics::IntCounterVec,
    duration: afs_metrics::HistogramVec,
}

impl MetaRpcCountLayer {
    pub(crate) fn register(
        registry: &afs_metrics::Registry,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let calls = afs_metrics::IntCounterVec::new(
            afs_metrics::Opts::new(
                "afs_meta_rpc_requests_total",
                "Meta gRPC requests received, by method; unknown paths count as \"other\".",
            ),
            &["method"],
        )?;
        afs_metrics::register_collector(registry, &calls)?;
        let duration = crate::meta_call_metrics::register(
            registry,
            "afs_meta_rpc_duration_seconds",
            "Meta service time from request acceptance through response body completion or cancellation.",
        )?;
        Ok(Self { calls, duration })
    }
}

impl<S> Layer<S> for MetaRpcCountLayer {
    type Service = MetaRpcCountService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        MetaRpcCountService {
            inner,
            calls: self.calls.clone(),
            duration: self.duration.clone(),
        }
    }
}

#[derive(Clone)]
pub(crate) struct MetaRpcCountService<S> {
    inner: S,
    duration: afs_metrics::HistogramVec,
    calls: afs_metrics::IntCounterVec,
}

impl<S, B> Service<Request<B>> for MetaRpcCountService<S>
where
    S: Service<Request<B>, Response = tonic::codegen::http::Response<tonic::body::Body>>,
    S::Future: Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = futures_util::future::BoxFuture<'static, Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, context: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(context)
    }

    fn call(&mut self, request: Request<B>) -> Self::Future {
        let method = method_label(request.uri().path());
        self.calls.with_label_values(&[method]).inc();
        let timer = self.duration.with_label_values(&[method]).start_timer();
        let future = self.inner.call(request);
        Box::pin(async move {
            let response = future.await?;
            Ok(response.map(|inner| {
                if http_body::Body::is_end_stream(&inner) {
                    return inner;
                }
                tonic::body::Body::new(TimedBody {
                    inner,
                    timer: Some(timer),
                })
            }))
        })
    }
}

/// A cancelled stream records its sample when the response body is dropped.
struct TimedBody {
    inner: tonic::body::Body,
    timer: Option<afs_metrics::HistogramTimer>,
}

impl http_body::Body for TimedBody {
    type Data = <tonic::body::Body as http_body::Body>::Data;
    type Error = tonic::Status;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        let frame = std::pin::Pin::new(&mut self.inner).poll_frame(cx);
        if matches!(&frame, Poll::Ready(None | Some(Err(_)))) || self.inner.is_end_stream() {
            self.timer.take();
        }
        frame
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }
    fn size_hint(&self) -> http_body::SizeHint {
        self.inner.size_hint()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn method_table_matches_meta_proto() {
        let proto = include_str!("../../crates/protocol/proto/meta.proto");
        let mut service = "";
        let mut declared = Vec::new();
        for line in proto.lines() {
            if let Some(rest) = line.strip_prefix("service ") {
                service = rest.split_whitespace().next().unwrap();
            } else if let Some(rest) = line.trim_start().strip_prefix("rpc ") {
                let name = rest.split('(').next().unwrap().trim();
                declared.push(format!("afs.meta.v1.{service}/{name}"));
            }
        }
        let table: Vec<String> = META_RPCS.iter().map(|m| (*m).to_owned()).collect();
        assert_eq!(declared, table);
    }

    #[test]
    fn unknown_paths_share_one_label() {
        assert_eq!(
            method_label("/afs.meta.v1.DfsMeta/GetInode"),
            "afs.meta.v1.DfsMeta/GetInode"
        );
        assert_eq!(method_label("/afs.meta.v1.DfsMeta/NoSuchMethod"), "other");
        assert_eq!(method_label("/random/path"), "other");
    }

    #[test]
    fn layer_counts_each_request_before_the_service() {
        let registry = afs_metrics::Registry::new();
        let layer = MetaRpcCountLayer::register(&registry).unwrap();
        let mut service = layer.layer(tower::service_fn(|_request: Request<()>| async {
            Ok::<_, std::convert::Infallible>(tonic::codegen::http::Response::new(
                tonic::body::Body::empty(),
            ))
        }));
        for path in [
            "/afs.meta.v1.DfsMeta/GetInode",
            "/afs.meta.v1.DfsMeta/GetInode",
            "/afs.meta.v1.DfsMeta/EnsureReplicaPlacement",
            "/bogus",
        ] {
            let request = Request::builder().uri(path).body(()).unwrap();
            drop(service.call(request));
        }
        let calls = layer.calls.clone();
        assert_eq!(
            calls
                .with_label_values(&["afs.meta.v1.DfsMeta/GetInode"])
                .get(),
            2
        );
        assert_eq!(calls.with_label_values(&["other"]).get(), 1);
        assert_eq!(
            calls
                .with_label_values(&["afs.meta.v1.DfsMeta/EnsureReplicaPlacement"])
                .get(),
            1
        );
    }
}

#[cfg(test)]
mod duration_tests {
    use super::*;

    #[tokio::test]
    async fn t9_meta_duration_counts_success_failure_and_cancellation() {
        let registry = afs_metrics::Registry::new();
        let layer = MetaRpcCountLayer::register(&registry).unwrap();
        let mut service = layer.layer(tower::service_fn(|request: Request<u8>| async move {
            match *request.body() {
                0 => Ok(tonic::codegen::http::Response::new(
                    tonic::body::Body::empty(),
                )),
                1 => Err(()),
                _ => std::future::pending().await,
            }
        }));
        let request = |outcome| {
            Request::builder()
                .uri("/afs.meta.v1.DfsMeta/GetInode")
                .body(outcome)
                .unwrap()
        };
        assert!(service.call(request(0)).await.is_ok());
        assert!(service.call(request(1)).await.is_err());
        let mut cancelled = Box::pin(service.call(request(2)));
        assert!(futures_util::poll!(&mut cancelled).is_pending());
        drop(cancelled);
        let metrics = afs_metrics::encode_text(&registry).unwrap();
        assert!(metrics.lines().any(|line| line ==
            r#"afs_meta_rpc_duration_seconds_count{method="afs.meta.v1.DfsMeta/GetInode"} 3"#),
            "expected one duration sample per completed, failed or cancelled request");
    }
}
