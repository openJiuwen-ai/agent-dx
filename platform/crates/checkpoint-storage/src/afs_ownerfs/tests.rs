use super::{parse_afs_scope, AfsOwnerfsStore, AfsStoreIdentity};
use crate::CheckpointAccess;
use std::path::Path;
use uuid::Uuid;

#[test]
fn scope_round_trips_and_rejects_noncanonical_forms() {
    let id = AfsStoreIdentity {
        store_id: Uuid::new_v4(),
        incarnation: Uuid::new_v4(),
    };
    let scope = id.scope();
    assert_eq!(parse_afs_scope(&scope).ok(), Some(id));
    for invalid in [
        scope.replacen(":v1:", ":v2:", 1),
        format!("{scope}:extra"),
        format!("afs-ownerfs:v1:{}:{}", id.store_id.simple(), id.incarnation),
        format!(
            "afs-ownerfs:v1:AAAAAAAA-AAAA-4AAA-AAAA-AAAAAAAAAAAA:{}",
            id.incarnation
        ),
        format!("afs-ownerfs:v1:{}:", id.store_id),
    ] {
        assert!(parse_afs_scope(&invalid).is_err(), "{invalid}");
    }
}

fn store(root: &Path) -> AfsOwnerfsStore {
    let root = root.canonicalize().unwrap();
    AfsOwnerfsStore::new("afs-test".into(), root.clone(), root.join("missing.sock")).unwrap()
}

#[tokio::test]
async fn local_capture_is_persistent_and_only_its_owner_can_reclaim() {
    let home = tempfile::tempdir().unwrap();
    let other = tempfile::tempdir().unwrap();
    let source = store(home.path());
    let staged = source.begin_capture().await.unwrap();
    let incomplete = source.capture_references(&staged).unwrap().remove(0);
    assert!(source.prepare_restore(&incomplete).await.is_err());
    std::fs::write(staged.join("memory"), b"checkpoint").unwrap();
    let artifact = source.seal(&staged).await.unwrap();
    assert_eq!(artifact.scope, incomplete.scope);
    assert_eq!(artifact.location, incomplete.location);
    let reopened = store(home.path());
    assert_eq!(
        source.ownerfs_checkpoint_identity(),
        reopened.ownerfs_checkpoint_identity()
    );
    assert_eq!(
        source.afs_ownerfs_capability(),
        Some("afs-ownerfs:cap:v1:afs-test")
    );
    assert!(source.shared_scope().is_none());
    assert!(reopened.prepare_restore(&artifact).await.is_ok());
    let target = store(other.path());
    assert!(target.reclaim_owner_checkpoint(&artifact).await.is_err());
    assert!(staged.exists());
    reopened.reclaim_owner_checkpoint(&artifact).await.unwrap();
    reopened.reclaim_owner_checkpoint(&artifact).await.unwrap();
    assert!(!staged.exists());
}

#[tokio::test]
async fn replacing_local_instance_rejects_capture_and_reclaim() {
    let home = tempfile::tempdir().unwrap();
    let source = store(home.path());
    let staged = source.begin_capture().await.unwrap();
    std::fs::write(staged.join("memory"), b"checkpoint").unwrap();
    let artifact = source.seal(&staged).await.unwrap();
    std::fs::remove_file(home.path().join(super::MARKER)).unwrap();
    let replacement = store(home.path());
    assert_ne!(
        source.ownerfs_checkpoint_identity(),
        replacement.ownerfs_checkpoint_identity()
    );
    assert!(source.begin_capture().await.is_err());
    assert!(source.reclaim_owner_checkpoint(&artifact).await.is_err());
    assert!(staged.exists());
}

#[tokio::test]
async fn registration_rejects_a_different_canonical_root() {
    use std::io::{BufRead, BufReader, Write};
    use std::os::unix::net::UnixListener;

    let home = tempfile::tempdir().unwrap();
    let other = tempfile::tempdir().unwrap();
    let root = home.path().canonicalize().unwrap();
    let socket = root.join("afs.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let node = AfsOwnerfsStore::new("afs-test".into(), root, socket).unwrap();
    let expected = node.identity;
    let reply = serde_json::json!({
        "store_id": expected.store_id,
        "incarnation": expected.incarnation,
        "path": other.path().canonicalize().unwrap(),
    })
    .to_string();
    let worker = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut request = String::new();
        let mut reader = BufReader::new(&mut stream);
        reader.read_line(&mut request).unwrap();
        assert!(request.starts_with("POST /v1/checkpoint-stores "));
        let mut length = 0;
        loop {
            let mut header = String::new();
            if reader.read_line(&mut header).unwrap() == 0 || header == "\r\n" {
                break;
            }
            if let Some(value) = header.to_ascii_lowercase().strip_prefix("content-length:") {
                length = value.trim().parse().unwrap();
            }
        }
        let mut body = vec![0; length];
        std::io::Read::read_exact(&mut reader, &mut body).unwrap();
        assert_eq!(
            serde_json::from_slice::<AfsStoreIdentity>(&body).unwrap(),
            expected
        );
        write!(
            stream,
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",
            reply.len()
        )
        .unwrap();
    });
    assert!(matches!(
        node.register_afs_ownerfs().await,
        Err(adx_core::Error::Invalid(_))
    ));
    worker.join().unwrap();
}

#[tokio::test]
async fn remote_restore_rejects_old_instance_even_when_afs_json_claims_the_new_one() {
    use std::io::{BufRead, BufReader, Write};
    use std::os::unix::net::UnixListener;
    use std::time::Duration;

    let home = tempfile::tempdir().unwrap();
    let old = tempfile::tempdir().unwrap();
    let source = store(old.path());
    let staged = source.begin_capture().await.unwrap();
    std::fs::write(staged.join("memory"), b"checkpoint").unwrap();
    let mut artifact = source.seal(&staged).await.unwrap();
    let expected = AfsStoreIdentity {
        store_id: source.identity.store_id,
        incarnation: Uuid::new_v4(),
    };
    artifact.scope = expected.scope();
    let root = home.path().canonicalize().unwrap();
    let socket = root.join("afs.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let node = AfsOwnerfsStore::new("afs-test".into(), root, socket).unwrap();
    let reply = serde_json::json!({
        "store_id": expected.store_id,
        "incarnation": expected.incarnation,
        "path": old.path().canonicalize().unwrap(),
    })
    .to_string();
    let worker = std::thread::spawn(move || {
        for expected_line in [
            format!(
                "GET /v1/checkpoint-stores/{}?incarnation={} ",
                expected.store_id, expected.incarnation
            ),
            format!("POST /v1/checkpoint-stores/{}/imports ", expected.store_id),
        ] {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            let mut request_line = String::new();
            let mut reader = BufReader::new(&mut stream);
            reader.read_line(&mut request_line).unwrap();
            assert!(request_line.starts_with(&expected_line));
            loop {
                let mut header = String::new();
                if reader.read_line(&mut header).unwrap() == 0 || header == "\r\n" {
                    break;
                }
            }
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",
                reply.len()
            )
            .unwrap();
        }
    });
    assert!(matches!(
        node.prepare_restore(&artifact).await,
        Err(adx_core::Error::Conflict)
    ));
    worker.join().unwrap();
}
