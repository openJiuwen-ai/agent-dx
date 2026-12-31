use super::*;
use crate::{SyncedEntry, SyncedInventory};

fn fixture() -> (tempfile::TempDir, FilesystemCheckpointStore) {
    let tmp = tempfile::tempdir().unwrap();
    let store = FilesystemCheckpointStore::open(
        "shared".into(),
        tmp.path().into(),
        "snapshots".into(),
        false,
    )
    .unwrap();
    (tmp, store)
}

async fn capture(store: &FilesystemCheckpointStore) -> (PathBuf, SyncedInventory) {
    use std::os::unix::fs::MetadataExt;
    let path = store.begin_capture().await.unwrap();
    std::fs::create_dir(path.join("runsc")).unwrap();
    let names = [
        "",
        "runsc",
        "runsc/state",
        "runsc/pages",
        "runsc/pages-meta",
        "runsc/filestore-0",
        "runsc/manifest.json",
        "hosts",
        "seed",
        "checkpoint-dependencies.json",
    ];
    let mut entries = Vec::new();
    for name in &names[2..] {
        std::fs::write(path.join(name), b"abc").unwrap();
    }
    for name in names {
        let m = std::fs::symlink_metadata(path.join(name)).unwrap();
        entries.push(SyncedEntry {
            path: name.into(),
            directory: m.is_dir(),
            size_bytes: if m.is_dir() { 0 } else { m.len() },
            inode: m.ino(),
            mtime_ns: m.mtime() * 1_000_000_000 + m.mtime_nsec(),
            ctime_ns: m.ctime() * 1_000_000_000 + m.ctime_nsec(),
        });
    }
    let device = std::fs::metadata(&path).unwrap().dev();
    (
        path,
        SyncedInventory {
            device,
            size_bytes: 24,
            entries,
        },
    )
}

#[tokio::test]
async fn fresh_inventory_publishes_legacy_manifest_and_detects_conflicts() {
    let (_tmp, store) = fixture();
    let (path, inv) = capture(&store).await;
    let (artifact, access) = store.seal_inventory(&path, &inv).await.unwrap();
    assert_eq!(&*access, path);
    assert_eq!(artifact.size_bytes, 24);
    assert_eq!(&*store.prepare_restore(&artifact).await.unwrap(), path);
    assert_eq!(store.seal_inventory(&path, &inv).await.unwrap().0, artifact);
    assert_eq!(store.seal(&path).await.unwrap(), artifact);
    let manifest = store
        .root
        .join("manifests")
        .join(format!("{}.json", artifact.location));
    std::fs::write(&manifest, b"other").unwrap();
    assert!(matches!(
        store.seal_inventory(&path, &inv).await,
        Err(Error::Conflict)
    ));
    assert_eq!(std::fs::read(manifest).unwrap(), b"other");
    assert!(store.prepare_restore(&artifact).await.is_err());
}

#[tokio::test]
async fn inventory_rejects_noncanonical_partial_and_changed_members() {
    let (_tmp, store) = fixture();
    let (path, inv) = capture(&store).await;
    for bad in [
        "/absolute",
        "../escape",
        "runsc//state",
        "runsc/./state",
        "runsc/../state",
        "runsc/state/",
        "runsc/pages",
        "missing/state",
        "",
    ] {
        let mut altered = inv.clone();
        altered.entries[2].path = bad.into();
        assert!(store.seal_inventory(&path, &altered).await.is_err());
    }
    for which in 0..8 {
        let mut altered = inv.clone();
        match which {
            0 => altered.entries[0].inode += 1,
            1 => altered.entries[1].directory = false,
            2 => altered.entries[2].size_bytes = u64::MAX,
            3 => altered.device += 1,
            4 => altered.size_bytes += 1,
            5 => {
                altered.entries.remove(1);
            }
            6 => altered.entries[3].ctime_ns += 1,
            _ => altered.entries[1].mtime_ns += 1,
        }
        assert!(store.seal_inventory(&path, &altered).await.is_err());
    }
    std::fs::rename(path.join("runsc"), path.join("moved")).unwrap();
    std::os::unix::fs::symlink("moved", path.join("runsc")).unwrap();
    assert!(store.seal_inventory(&path, &inv).await.is_err());
    assert_eq!(store.root.join("manifests").read_dir().unwrap().count(), 0);
}

#[tokio::test]
async fn both_seal_paths_produce_identical_restore_manifests() {
    let (_tmp, store) = fixture();
    let (old, _) = capture(&store).await;
    let (fresh, inv) = capture(&store).await;
    let old_artifact = store.seal(&old).await.unwrap();
    let old_hold = store.prepare_restore(&old_artifact).await.unwrap();
    let (new_artifact, new_hold) = store.seal_inventory(&fresh, &inv).await.unwrap();
    assert_eq!(&*old_hold, old);
    assert_eq!(&*new_hold, fresh);
    let read = |a: &adx_core::CheckpointArtifact| {
        std::fs::read(
            store
                .root
                .join("manifests")
                .join(format!("{}.json", a.location)),
        )
        .unwrap()
    };
    assert_eq!(read(&old_artifact), read(&new_artifact));
}
