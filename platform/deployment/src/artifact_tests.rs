use super::*;
use sha2::{Digest, Sha256};

pub(crate) fn gc_canary(root: &Path) -> PathBuf {
    let directory = root.join("artifacts").join("0".repeat(64));
    fs::create_dir_all(&directory).unwrap();
    fs::write(directory.join("adxlet"), b"obsolete").unwrap();
    directory
}
pub(crate) async fn assert_collected(path: PathBuf) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while path.exists() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
}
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
fn http_and_local_share_atomic_cache_and_repair_only_unreferenced_corruption() {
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
    store.references(Some([digest.clone()].into_iter().collect()));
    assert!(store.fetch(Role::Adxlet, &missing, &digest).is_err());
    store.references(None);
    assert!(store.fetch(Role::Adxlet, &missing, &digest).is_err());
    store.references(Some(BTreeSet::new()));
    let (url, job) = server(response("200 OK", body));
    store
        .fetch(Role::Adxlet, &ArtifactSource::Http(url), &digest)
        .unwrap();
    job.join().unwrap();
    assert_eq!(fs::read(path).unwrap(), body);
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
            Role::Relay,
            &ArtifactSource::Http(url),
            &sha(b"too many bytes"),
            4,
            None
        )
        .is_err());
    job.join().unwrap();
    let source = root.path().join("source");
    fs::write(&source, b"artifact").unwrap();
    let link = root.path().join("link");
    std::os::unix::fs::symlink(source, &link).unwrap();
    assert!(store
        .fetch(Role::Relay, &ArtifactSource::Local(link), &sha(b"artifact"))
        .is_err());
}

#[test]
fn bearer_requires_https_userinfo_is_rejected_and_errors_are_safe() {
    for url in [
        "http://example.test/private?secret",
        "https://secret-user:secret-pass@example.test/",
    ] {
        let error = http_reader(url, Some("secret-token"))
            .err()
            .unwrap()
            .to_string();
        assert!(!error.contains("secret"));
    }
    let header = bearer("secret-token").unwrap();
    assert!(header.is_sensitive());
    let (url, job) = server(response("200 OK", b"secret-body"));
    let error = http_reader(&url.replacen("http:", "https:", 1), Some("secret-token"))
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
fn gc_preserves_live_rollback_and_declared_roots_and_never_follows_foreign_entries() {
    let root = tempfile::tempdir().unwrap();
    let store = Store::new(root.path());
    let mut roots = BTreeSet::new();
    for (i, bytes) in [
        b"live".as_slice(),
        b"rollback",
        b"target",
        b"ready",
        b"history",
        b"foreign",
    ]
    .iter()
    .enumerate()
    {
        let source = root.path().join(format!("source-{i}"));
        fs::write(&source, bytes).unwrap();
        store
            .fetch(Role::Adxlet, &ArtifactSource::Local(source), &sha(bytes))
            .unwrap();
        if i < 4 {
            roots.insert(normalize_sha256(&sha(bytes).to_uppercase()).unwrap());
        }
    }
    // Journals protect the latest rollback original but allow completed older history to expire.
    roots.remove(&sha(b"rollback"));
    fs::create_dir(root.path().join("upgrade-relay")).unwrap();
    fs::write(root.path().join("upgrade-relay/state.json"), serde_json::json!({"attempts":[{"view":{"status":"succeeded","old_sha256":sha(b"history")}}, {"view":{"status":"rolled_back","old_sha256":sha(b"rollback")}}]}).to_string()).unwrap();
    let foreign = root.path().join("artifacts").join(sha(b"foreign"));
    fs::write(foreign.join("foreign-file"), b"untouched").unwrap();
    let link = root.path().join("artifacts").join("a".repeat(64));
    std::os::unix::fs::symlink(root.path(), &link).unwrap();
    fs::write(root.path().join("artifacts/unknown"), b"untouched").unwrap();
    let dry = store.gc(Some(roots.clone()), true);
    assert_eq!(dry.removed_sha256, vec![sha(b"history")]);
    assert!(root.path().join("artifacts").join(sha(b"history")).exists());
    let result = store.gc(Some(roots.clone()), false);
    assert_eq!(result.removed_sha256, dry.removed_sha256);
    assert!(result.kept_sha256.contains(&sha(b"rollback")));
    assert!(store.gc(Some(roots), false).removed_sha256.is_empty());
    assert!(fs::symlink_metadata(link).unwrap().file_type().is_symlink());
    assert!(foreign.join("foreign-file").exists());
    assert!(root.path().join("artifacts/unknown").exists());
}

#[test]
fn gc_skips_unknown_roots_journals_and_active_writers_and_parts_only_clean_at_startup() {
    let root = tempfile::tempdir().unwrap();
    let store = Store::new(root.path());
    let source = root.path().join("source");
    fs::write(&source, b"artifact").unwrap();
    let path = store
        .fetch(
            Role::Adxlet,
            &ArtifactSource::Local(source),
            &sha(b"artifact"),
        )
        .unwrap();
    assert!(store.gc(None, false).skipped);
    let writer = store.writer();
    assert!(store.gc(Some(BTreeSet::new()), false).skipped);
    assert!(store.cleanup_parts().is_err());
    drop(writer);
    let part = path
        .parent()
        .unwrap()
        .join(format!(".{}.part", uuid::Uuid::new_v4()));
    fs::write(&part, b"interrupted").unwrap();
    assert!(store
        .gc(Some(BTreeSet::new()), false)
        .removed_sha256
        .is_empty());
    assert!(part.exists());
    store.cleanup_parts().unwrap();
    assert!(!part.exists());
    fs::create_dir(root.path().join("upgrade-adxlet")).unwrap();
    fs::write(
        root.path().join("upgrade-adxlet/task.json"),
        "corrupted journal",
    )
    .unwrap();
    assert!(store.gc(Some(BTreeSet::new()), false).skipped);
    assert!(path.exists());
}

#[test]
fn both_components_use_fixed_names_in_the_same_sha_directory() {
    let root = tempfile::tempdir().unwrap();
    let store = Store::new(root.path());
    let source = root.path().join("source");
    fs::write(&source, b"shared").unwrap();
    let source = ArtifactSource::Local(source);
    let sha = sha(b"shared");
    let node = store.fetch(Role::Adxlet, &source, &sha).unwrap();
    let relay = store
        .fetch(Role::Relay, &source, &sha.to_uppercase())
        .unwrap();
    assert_eq!(node.parent(), relay.parent());
    assert_eq!(relay.file_name().unwrap(), "adx-relay");
    // A failed replacement must preserve the previous corrupted inode and remove its part.
    let held = File::open(&node).unwrap();
    let old_inode = {
        use std::os::unix::fs::MetadataExt;
        held.metadata().unwrap().ino()
    };
    fs::write(&node, b"corrupt").unwrap();
    store.references(Some(BTreeSet::new()));
    let bad = root.path().join("bad");
    fs::write(&bad, b"wrong").unwrap();
    assert!(store
        .fetch(Role::Adxlet, &ArtifactSource::Local(bad), &sha)
        .is_err());
    use std::os::unix::fs::MetadataExt;
    assert_eq!(fs::metadata(node).unwrap().ino(), old_inode);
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
        .fetch(Role::Relay, &ArtifactSource::Http(url), &sha(b"body"))
        .is_err());
    job.join().unwrap();
    assert_eq!(
        second.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    let (url, job) = server(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n3\r\nabc\r\n3\r\ndef\r\n0\r\n\r\n".to_vec());
    let error = store
        .fetch_bounded(
            Role::Adxlet,
            &ArtifactSource::Http(url),
            &sha(b"abcdef"),
            4,
            None,
        )
        .unwrap_err();
    job.join().unwrap();
    assert_eq!(
        error.downcast_ref::<ArtifactError>().unwrap().code,
        "BodyLimit"
    );
}

#[test]
fn known_unresolved_candidate_and_original_are_retained_but_missing_identity_skips_everything() {
    let root = tempfile::tempdir().unwrap();
    let store = Store::new(root.path());
    let candidate = "a".repeat(64);
    let original = "b".repeat(64);
    for digest in [&candidate, &original] {
        let dir = root.path().join("artifacts").join(digest);
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("adxlet"), b"protected").unwrap();
    }
    fs::create_dir(root.path().join("upgrade-relay")).unwrap();
    let path = root.path().join("upgrade-relay/state.json");
    fs::write(&path, serde_json::json!({"attempts":[{"view":{"status":"unknown","target_sha256":candidate,"old_sha256":original}}]}).to_string()).unwrap();
    let collected = store.gc(Some(BTreeSet::new()), false);
    assert!(collected.skipped);
    assert!(root.path().join("artifacts").join(&candidate).exists());
    assert!(root.path().join("artifacts").join(&original).exists());
    fs::write(path, serde_json::json!({"attempts":[{"view":{"status":"unknown","target_sha256":candidate,"old_sha256":null}}]}).to_string()).unwrap();
    assert!(store.gc(Some(BTreeSet::new()), false).skipped);
}
