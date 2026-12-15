use super::*;
use sha2::{Digest, Sha256};
use std::{net::TcpListener, thread};

fn sha(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
pub(crate) fn server(response: Vec<u8>) -> (String, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!(
        "http://{}/private?secret-query",
        listener.local_addr().unwrap()
    );
    let job = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut request = [0; 4096];
        let _ = stream.read(&mut request);
        let _ = stream.write_all(&response);
    });
    (url, job)
}
pub(crate) fn response(status: &str, body: &[u8]) -> Vec<u8> {
    let mut bytes = format!(
        "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    )
    .into_bytes();
    bytes.extend(body);
    bytes
}

#[test]
fn sha_is_normalized_once_and_invalid_input_is_redacted() {
    assert_eq!(normalize_sha256(&"AB".repeat(32)).unwrap(), "ab".repeat(32));
    for value in ["secret", "../secret", &"g".repeat(64)] {
        let error = normalize_sha256(value).unwrap_err().to_string();
        assert!(!error.contains(value));
    }
}

#[test]
fn http_and_local_share_atomic_cache() {
    assert_eq!(token_file(std::ffi::OsStr::new("")).unwrap(), None);
    let root = tempfile::tempdir().unwrap();
    let store = Store::new(root.path());
    let body = b"artifact";
    let digest = sha(body);
    let (url, job) = server(response("200 OK", body));
    let path = store
        .fetch(
            Role::Adxlet,
            &ArtifactSource::Http(url),
            &digest.to_uppercase(),
        )
        .unwrap();
    job.join().unwrap();
    assert_eq!(
        path,
        root.path().join("artifacts").join(&digest).join("adxlet")
    );
    assert_eq!(
        fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o755
    );
    let missing = ArtifactSource::Local(root.path().join("missing"));
    assert_eq!(store.fetch(Role::Adxlet, &missing, &digest).unwrap(), path);
    fs::write(&path, b"corrupted").unwrap();
    assert!(store.fetch(Role::Adxlet, &missing, &digest).is_err());
}

#[test]
fn http_failures_are_redacted_and_never_publish_or_leave_parts() {
    for bytes in [
        response("404 Not Found", b"secret-body"),
        response("206 Partial Content", b"artifact"),
        b"HTTP/1.1 302 Found\r\nLocation: http://secret-location\r\nContent-Length: 0\r\n\r\n"
            .to_vec(),
        b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\nshort".to_vec(),
        response("200 OK", b"mismatch"),
    ] {
        let root = tempfile::tempdir().unwrap();
        let (url, job) = server(bytes);
        let error = Store::new(root.path())
            .fetch(
                Role::Adxlet,
                &ArtifactSource::Http(url.clone()),
                &sha(b"artifact"),
            )
            .unwrap_err()
            .to_string();
        job.join().unwrap();
        for secret in [&url, "secret-query", "secret-body", "secret-location"] {
            assert!(!error.contains(secret));
        }
        let directory = root.path().join("artifacts").join(sha(b"artifact"));
        assert_eq!(fs::read_dir(directory).unwrap().count(), 0);
    }
}

#[test]
fn byte_limit_counts_stream_and_local_input_never_follows_symlinks() {
    let root = tempfile::tempdir().unwrap();
    let store = Store::new(root.path());
    let (url, job) = server(response("200 OK", b"too many bytes"));
    assert!(store
        .fetch_bounded(
            Role::Adxlet,
            &ArtifactSource::Http(url),
            &sha(b"too many bytes"),
            4
        )
        .is_err());
    job.join().unwrap();
    let source = root.path().join("source");
    fs::write(&source, b"artifact").unwrap();
    let link = root.path().join("link");
    std::os::unix::fs::symlink(source, &link).unwrap();
    assert!(store
        .fetch(
            Role::Adxlet,
            &ArtifactSource::Local(link),
            &sha(b"artifact")
        )
        .is_err());
}

#[tokio::test]
async fn bearer_requires_https_userinfo_is_rejected_and_errors_are_safe() {
    for url in [
        "http://example.test/private?secret",
        "https://secret-user:secret-pass@example.test/",
    ] {
        let error = http_reader(url, Some("secret-token"))
            .await
            .err()
            .unwrap()
            .to_string();
        assert!(!error.contains("secret"));
    }
    let header = bearer("secret-token").unwrap();
    assert!(header.is_sensitive());
    let (url, job) = server(response("200 OK", b"secret-body"));
    let error = http_reader(&url.replacen("http:", "https:", 1), Some("secret-token"))
        .await
        .err()
        .unwrap()
        .to_string();
    job.join().unwrap();
    for secret in [
        &url,
        "secret-query",
        "secret-body",
        "secret-token",
        "Authorization",
    ] {
        assert!(!error.contains(secret));
    }
}

#[test]
fn failed_fetch_preserves_existing_inode() {
    let root = tempfile::tempdir().unwrap();
    let store = Store::new(root.path());
    let source = root.path().join("source");
    fs::write(&source, b"shared").unwrap();
    let source = ArtifactSource::Local(source);
    let sha = sha(b"shared");
    let node = store.fetch(Role::Adxlet, &source, &sha).unwrap();
    // A failed fetch preserves the existing corrupted inode.
    let held = File::open(&node).unwrap();
    let old_inode = {
        use std::os::unix::fs::MetadataExt;
        held.metadata().unwrap().ino()
    };
    fs::write(&node, b"corrupt").unwrap();
    let bad = root.path().join("bad");
    fs::write(&bad, b"wrong").unwrap();
    assert!(store
        .fetch(Role::Adxlet, &ArtifactSource::Local(bad), &sha)
        .is_err());
    use std::os::unix::fs::MetadataExt;
    assert_eq!(fs::metadata(node).unwrap().ino(), old_inode);
}

#[test]
fn gc_preserves_live_and_rollback_roots() {
    let root = tempfile::tempdir().unwrap();
    let store = Store::new(root.path());
    let roots = BTreeSet::from([sha(b"live"), sha(b"rollback")]);
    for bytes in [b"live".as_slice(), b"rollback", b"history"] {
        let source = root.path().join("source");
        fs::write(&source, bytes).unwrap();
        store
            .fetch(Role::Adxlet, &ArtifactSource::Local(source), &sha(bytes))
            .unwrap();
    }
    for bytes in [b"history".as_slice(), b"live"] {
        fs::write(
            root.path()
                .join("artifacts")
                .join(sha(bytes))
                .join(format!(".{}.part", uuid::Uuid::new_v4())),
            b"partial artifact",
        )
        .unwrap();
    }
    let dry = store.gc(Some(roots.clone()), true);
    assert_eq!(dry.removed_sha256, vec![sha(b"history")]);
    assert!(root.path().join("artifacts").join(sha(b"history")).exists());
    let result = store.gc(Some(roots.clone()), false);
    assert_eq!(result.removed_sha256, dry.removed_sha256);
    assert_eq!(
        result.kept_sha256,
        roots.iter().cloned().collect::<Vec<_>>()
    );
    for sha in roots {
        assert_eq!(
            fs::read_dir(root.path().join("artifacts").join(&sha))
                .unwrap()
                .count(),
            1
        );
        assert!(root
            .path()
            .join("artifacts")
            .join(sha)
            .join("adxlet")
            .exists());
    }
    assert_eq!(
        fs::read_dir(root.path().join("artifacts")).unwrap().count(),
        2
    );
}

#[test]
fn redirects_never_reach_a_second_origin_and_chunked_limits_count_decoded_body_bytes() {
    let second = TcpListener::bind("127.0.0.1:0").unwrap();
    second.set_nonblocking(true).unwrap();
    let (url, job) = server(
        format!(
            "HTTP/1.1 302 Found\r\nLocation: http://{}/private?secret\r\nContent-Length: 0\r\n\r\n",
            second.local_addr().unwrap()
        )
        .into_bytes(),
    );
    let root = tempfile::tempdir().unwrap();
    let store = Store::new(root.path());
    assert!(store
        .fetch(Role::Adxlet, &ArtifactSource::Http(url), &sha(b"body"))
        .is_err());
    job.join().unwrap();
    assert_eq!(
        second.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    let (url, job) = server(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n3\r\nabc\r\n3\r\ndef\r\n0\r\n\r\n".to_vec());
    let error = store
        .fetch_bounded(Role::Adxlet, &ArtifactSource::Http(url), &sha(b"abcdef"), 4)
        .unwrap_err();
    job.join().unwrap();
    assert_eq!(
        error.downcast_ref::<ArtifactError>().unwrap().code,
        "BodyLimit"
    );
}
