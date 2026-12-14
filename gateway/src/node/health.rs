use super::server::Relay;
use crate::common::listener::accept_with_backoff;
use bytes::Bytes;
use http::{Request, Response, StatusCode};
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use std::convert::Infallible;
use std::io;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::watch;

pub async fn serve_health(
    gateway: Arc<Relay>,
    listener: TcpListener,
    mut shutdown: watch::Receiver<bool>,
) -> io::Result<()> {
    let mut connections = tokio::task::JoinSet::new();
    loop {
        if *shutdown.borrow() {
            break;
        }
        tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
            _ = connections.join_next(), if !connections.is_empty() => {}
            (stream, peer) = accept_with_backoff(&listener, "node-health") => {
                let gateway = gateway.clone();
                connections.spawn(async move {
                    let service = service_fn(move |request| health_response(gateway.clone(), request));
                    if let Err(error) = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await
                    {
                        tracing::debug!(%peer, %error, "Node health connection closed");
                    }
                });
            }
        }
    }
    drop(listener);
    connections.shutdown().await;
    Ok(())
}

async fn health_response(
    gateway: Arc<Relay>,
    request: Request<Incoming>,
) -> Result<Response<Full<Bytes>>, Infallible> {
    let (status, body) = match request.uri().path() {
        "/healthz" => (StatusCode::OK, "ok".to_owned()),
        "/readyz" if gateway.ready() => (StatusCode::OK, "ready".to_owned()),
        "/readyz" => (StatusCode::SERVICE_UNAVAILABLE, "draining".to_owned()),
        "/metrics" => {
            let metrics = gateway.metrics();
            (
                StatusCode::OK,
                format!(
                    "data_plane_relay_traffic_sampled_at_seconds {:.3}\ndata_plane_relay_ready {}\ndata_plane_relay_active_streams {}\ndata_plane_relay_max_streams {}\ndata_plane_relay_connect_total {}\ndata_plane_relay_connect_errors {}\ndata_plane_relay_completed_streams {}\ndata_plane_relay_bytes_up {}\ndata_plane_relay_bytes_down {}\ndata_plane_relay_route_mismatch_total {}\ndata_plane_relay_forbidden_target_total {}\ndata_plane_relay_overload_rejections_total {}\n# TYPE data_plane_relay_transfer_bytes_total counter\ndata_plane_relay_transfer_bytes_total{{direction=\"to_runtime\"}} {}\ndata_plane_relay_transfer_bytes_total{{direction=\"from_runtime\"}} {}\n",
                    metrics.traffic_sampled_at_ms as f64 / 1000.0,
                    usize::from(gateway.ready()),
                    gateway.active_streams(),
                    gateway.max_active_streams(),
                    metrics.connect_total,
                    metrics.connect_errors,
                    metrics.completed_streams,
                    metrics.bytes_up,
                    metrics.bytes_down,
                    metrics.route_mismatch,
                    metrics.forbidden_target,
                    metrics.overload_rejections,
                    metrics.bytes_up,
                    metrics.bytes_down,
                ) + &gateway.transfer_metrics(),
            )
        }
        _ => (StatusCode::NOT_FOUND, "not found".to_owned()),
    };
    Ok(Response::builder()
        .status(status)
        .body(Full::new(Bytes::from(body)))
        .unwrap())
}
