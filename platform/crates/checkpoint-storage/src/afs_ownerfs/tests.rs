use super::{parse_afs_scope, AfsOwnerfsStore, AfsStoreIdentity};
use crate::{CheckpointAccess, RestoreFailure};
use adx_core::Error;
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

fn serve_import_requests(
    listener: std::os::unix::net::UnixListener,
    identity: AfsStoreIdentity,
    replies: Vec<(bool, &'static str, String)>,
) -> std::thread::JoinHandle<()> {
    use std::io::{BufRead, BufReader, Read, Write};
    use std::time::Duration;

    std::thread::spawn(move || {
        for (post, status, reply) in replies {
            let expected_line = if post {
                format!("POST /v1/checkpoint-stores/{}/imports ", identity.store_id)
            } else {
                format!(
                    "GET /v1/checkpoint-stores/{}?incarnation={} ",
                    identity.store_id, identity.incarnation
                )
            };
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            let mut request_line = String::new();
            let mut reader = BufReader::new(&mut stream);
            reader.read_line(&mut request_line).unwrap();
            assert!(request_line.starts_with(&expected_line), "{request_line}");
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
            reader.read_exact(&mut body).unwrap();
            if post {
                assert_eq!(
                    serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
                    serde_json::json!({"incarnation": identity.incarnation})
                );
            }
            write!(
                stream,
                "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",
                reply.len()
            )
            .unwrap();
        }
    })
}

fn store_reply(identity: AfsStoreIdentity, path: Option<&Path>) -> String {
    serde_json::json!({
        "store_id": identity.store_id,
        "incarnation": identity.incarnation,
        "path": path,
    })
    .to_string()
}

#[tokio::test]
async fn first_remote_import_retries_a_legacy_503_and_restores_the_same_artifact() {
    use std::os::unix::net::UnixListener;

    let remote = tempfile::tempdir().unwrap();
    let home = tempfile::tempdir().unwrap();
    let source = store(remote.path());
    let staged = source.begin_capture().await.unwrap();
    std::fs::write(staged.join("memory"), b"checkpoint").unwrap();
    let artifact = source.seal(&staged).await.unwrap();
    let root = home.path().canonicalize().unwrap();
    let socket = root.join("afs.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let node = AfsOwnerfsStore::new("afs-test".into(), root, socket).unwrap();
    let lookup = store_reply(source.identity, None);
    let worker = serve_import_requests(
        listener,
        source.identity,
        vec![
            (false, "200 OK", lookup.clone()),
            (
                true,
                "503 Service Unavailable",
                r#"{"error":"checkpoint store is not usable"}"#.into(),
            ),
            (false, "200 OK", lookup),
            (
                true,
                "200 OK",
                store_reply(source.identity, Some(&source.root)),
            ),
        ],
    );
    assert!(matches!(
        node.prepare_restore_classified(&artifact).await,
        Err(RestoreFailure::TemporaryOwnerfsImport(Error::Unavailable(
            _
        )))
    ));
    let restored = node.prepare_restore_classified(&artifact).await.unwrap();
    assert_eq!(&*restored, staged.as_path());
    worker.join().unwrap();
}

#[tokio::test]
async fn import_response_and_artifact_errors_are_not_temporary() {
    use std::os::unix::net::UnixListener;

    let home = tempfile::tempdir().unwrap();
    let remote = tempfile::tempdir().unwrap();
    let source = store(remote.path());
    let staged = source.begin_capture().await.unwrap();
    std::fs::write(staged.join("memory"), b"checkpoint").unwrap();
    let artifact = source.seal(&staged).await.unwrap();
    let root = home.path().canonicalize().unwrap();
    let socket = root.join("afs.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let node = AfsOwnerfsStore::new("afs-test".into(), root, socket).unwrap();
    // Keep the UUID valid but point to an artifact absent on the verified export.
    let mut missing = artifact.clone();
    missing.location = Uuid::new_v4().to_string();
    // Corrupt metadata; don't replace the bytes with another valid checkpoint.
    std::fs::write(
        source
            .root
            .join("manifests")
            .join(format!("{}.json", artifact.location)),
        b"not a manifest",
    )
    .unwrap();
    let wrong = AfsStoreIdentity {
        store_id: source.identity.store_id,
        incarnation: Uuid::new_v4(),
    };
    let lookup = store_reply(source.identity, None);
    let import = store_reply(source.identity, Some(&source.root));
    let cases = [
        (&artifact, "404 Not Found", String::new()),
        (&artifact, "409 Conflict", String::new()),
        (&artifact, "403 Forbidden", String::new()),
        (&artifact, "200 OK", "not JSON".into()),
        (&artifact, "200 OK", "x".repeat(super::RESPONSE_LIMIT + 1)),
        (&artifact, "200 OK", lookup.clone()),
        (
            &artifact,
            "200 OK",
            store_reply(source.identity, Some(Path::new("relative"))),
        ),
        (&artifact, "200 OK", store_reply(wrong, Some(&source.root))),
        (&artifact, "200 OK", import.clone()),
        (&missing, "200 OK", import),
    ];
    let replies = cases
        .iter()
        .flat_map(|(_, status, body)| {
            [
                (false, "200 OK", lookup.clone()),
                (true, *status, body.clone()),
            ]
        })
        .collect();
    let worker = serve_import_requests(listener, source.identity, replies);
    for (artifact, status, _) in cases {
        assert!(
            matches!(
                node.prepare_restore_classified(artifact).await,
                Err(RestoreFailure::Other(_))
            ),
            "unexpected classification after {status}"
        );
    }
    worker.join().unwrap();
}

#[tokio::test]
async fn only_a_valid_remote_reference_uses_import_retry_when_socket_is_absent() {
    let home = tempfile::tempdir().unwrap();
    let node = store(home.path());
    let staged = node.begin_capture().await.unwrap();
    std::fs::write(staged.join("memory"), b"checkpoint").unwrap();
    let local = node.seal(&staged).await.unwrap();
    std::fs::remove_file(node.root.join(super::MARKER)).unwrap();
    assert!(matches!(
        node.prepare_restore_classified(&local).await,
        Err(RestoreFailure::Other(Error::Unavailable(_)))
    ));
    let mut remote = local;
    remote.scope = AfsStoreIdentity {
        store_id: node.identity.store_id,
        incarnation: Uuid::new_v4(),
    }
    .scope();
    let mut wrong_alias = remote.clone();
    wrong_alias.storage = "another-store".into();
    assert!(matches!(
        node.prepare_restore_classified(&wrong_alias).await,
        Err(RestoreFailure::Other(Error::Invalid(_)))
    ));
    assert!(matches!(
        node.prepare_restore_classified(&remote).await,
        Err(RestoreFailure::TemporaryOwnerfsImport(Error::Unavailable(
            _
        )))
    ));
}

#[test]
fn imported_io_keeps_ambiguous_nfs_errors_retryable() {
    for errno in [libc::EIO, libc::ESTALE, libc::ETIMEDOUT] {
        let error = std::io::Error::from_raw_os_error(errno);
        assert!(matches!(
            super::classify_import_read(error.into()),
            RestoreFailure::TemporaryOwnerfsImport(Error::Unavailable(_))
        ));
    }
    for errno in [libc::ENOENT, libc::ENOTDIR, libc::EACCES, libc::ELOOP] {
        let error = std::io::Error::from_raw_os_error(errno);
        assert!(matches!(
            super::classify_import_read(error.into()),
            RestoreFailure::Other(_)
        ));
    }
}

#[tokio::test]
async fn remote_restore_rejects_old_instance_even_when_afs_json_claims_the_new_one() {
    use std::os::unix::net::UnixListener;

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
    let worker = serve_import_requests(
        listener,
        expected,
        vec![
            (false, "200 OK", store_reply(expected, None)),
            (true, "200 OK", store_reply(expected, Some(&source.root))),
        ],
    );
    assert!(matches!(
        node.prepare_restore_classified(&artifact).await,
        Err(RestoreFailure::Other(Error::Conflict))
    ));
    worker.join().unwrap();
}
