//! Exercise both RPC entrypoints with a shared Home and independent transport IDs.
use super::super::{OwnerFiles, OwnerFilesHandler, OwnerFilesService, PeerAuthenticator};
use super::test_support::{MemorySource, OPEN_HANDLE, memory_home};
use super::*;
use crate::node::rpc::hixl::HIXL_PROTOCOL_VERSION;
use afs_protocol::node_data::{
    HixlMemoryKind, HixlSlotChecksumAlgorithm, HixlTransport, OwnerFinishWriteHixlRequest,
    OwnerHandle, OwnerPrepareWriteHixlRequest, OwnerQueryWriteResultRequest, OwnerWriteReply,
    OwnerWriteRequest, RootAccess,
};
use tonic::Request;

struct Peer;

impl PeerAuthenticator for Peer {
    fn authenticate(&self, _: Option<&[u8]>, _: Option<&str>) -> afs_error::Result<String> {
        Ok("node-b".into())
    }
}

struct Handler(Arc<MemorySource>);

impl OwnerFilesHandler for Handler {
    fn authorize_data_write(
        &self,
        peer: &str,
        access: &PresentedRootAccess,
        file: &RemoteFile,
    ) -> afs_error::Result<()> {
        self.0.authorize_write(peer, access, file).map(|_| ())
    }

    fn write(&self, _: &str, _: OwnerWriteRequest) -> afs_error::Result<OwnerWriteReply> {
        panic!("a duplicate logical write must not reach the inline handler")
    }
}

#[tokio::test]
async fn hixl_short_append_has_one_authorized_receipt_across_transports() {
    let (home, exports, source) = memory_home(4096, 1, MemorySource::new(Vec::new(), 2));
    source.append_writes.store(true, Ordering::SeqCst);
    let access = Some(RootAccess {
        root_id: "root-a".into(),
        root_epoch: 1,
        access_generation: 1,
        holder_node_id: "node-b".into(),
        home_node_id: "node-a".into(),
        session_id: "grant-session-b".into(),
        fencing_token: "fence-a".into(),
        home_session_id: "home-session-a".into(),
    });
    let handle = Some(OwnerHandle {
        opaque: OPEN_HANDLE.to_vec(),
    });
    let session = home
        .negotiate_blocking(
            "node-b",
            OwnerNegotiateHixlRequest {
                access: access.clone(),
                client_engine_id: "127.0.0.1:7940".into(),
                client_engine_generation: 3,
                protocol_version: HIXL_PROTOCOL_VERSION,
                memory_kind: HixlMemoryKind::ClassicHost as i32,
                transport: HixlTransport::Roce as i32,
                lane_count: 1,
                slot_checksum_algorithms: vec![HixlSlotChecksumAlgorithm::Crc32c as i32],
                ..Default::default()
            },
        )
        .unwrap();
    let service = OwnerFilesService::new(Arc::new(Handler(source.clone())), Arc::new(Peer))
        .with_hixl(Arc::new(home));
    let query = OwnerQueryWriteResultRequest {
        access: access.clone(),
        handle: handle.clone(),
        length: 3,
        write_id: "1".into(),
        data_checksum: SlotChecksum::Blake3.digest(b"abc"),
        ..Default::default()
    };
    let prepared = service
        .prepare_write_hixl(Request::new(OwnerPrepareWriteHixlRequest {
            session_id: session.session_id,
            access: access.clone(),
            handle: handle.clone(),
            write_id: query.write_id.clone(),
            length: query.length,
            data_checksum: SlotChecksum::Crc32c.digest(b"abc"),
            data_checksum_algorithm: HixlSlotChecksumAlgorithm::Crc32c as i32,
            slot_bytes: 4096,
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    exports.write(prepared.slots[0].address, b"abc");
    let missing = service
        .query_write_result(Request::new(query.clone()))
        .await
        .unwrap_err();
    assert_eq!(
        afs_transport::grpc::error_status::status_to_error(missing).code(),
        afs_error::NODE_OWNER_WRITE_UNKNOWN
    );
    service
        .commit_write_hixl(Request::new(OwnerFinishWriteHixlRequest {
            session_id: session.session_id,
            engine_generation: prepared.engine_generation,
            write_id: query.write_id.clone(),
            ..Default::default()
        }))
        .await
        .unwrap();
    let inline = OwnerWriteRequest {
        access,
        handle,
        length: query.length,
        write_id: query.write_id.clone(),
        data: b"abc".to_vec(),
        ..Default::default()
    };
    let replay = service.write(Request::new(inline.clone())).await.unwrap();
    assert_eq!(replay.into_inner().written, 2);
    let receipt = service
        .query_write_result(Request::new(query.clone()))
        .await
        .unwrap();
    assert_eq!(receipt.into_inner().written, 2);
    let mut changed = inline;
    changed.data[0] = b'x';
    assert!(service.write(Request::new(changed)).await.is_err());
    source.deny_writes.store(true, Ordering::SeqCst);
    assert!(
        service
            .query_write_result(Request::new(query))
            .await
            .is_err()
    );
    assert_eq!(&source.data.lock().unwrap()[..], b"ab");
}
