//! Consume the complete production inspection stream in component tests.
use adx_protocol::{
    control as pb,
    inspection::{Assembly, Complete},
    status,
};
use futures_util::{Stream, StreamExt};
use tonic::{Response, Status};

pub async fn inspect<S>(response: Result<Response<S>, Status>) -> Result<Response<Complete>, Status>
where
    S: Stream<Item = Result<pb::InspectNodeResponse, Status>> + Unpin,
{
    let mut stream = response?.into_inner();
    let mut assembly = Assembly::default();
    while let Some(frame) = stream.next().await {
        if let Some(complete) = assembly.push(frame?).map_err(status)? {
            return Ok(Response::new(complete));
        }
    }
    Err(Status::data_loss(
        "inspection stream ended before completing its view",
    ))
}
