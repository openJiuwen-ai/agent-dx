// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in this repository for the complete license text.

//! Coordinate resumable requests for one entry in its actual parent directory.

use rustix::fs::{self, AtFlags, Mode, OFlags};
use std::collections::HashMap;
use std::ffi::OsString;
use std::fs::File;
use std::io;
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::sync::{Arc, LazyLock, Mutex, Weak};
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};

pub(super) struct UploadPart {
    directory: File,
    name: OsString,
    _guard: OwnedMutexGuard<()>,
}

pub(super) enum Append {
    Ready(Arc<UploadPart>),
    OffsetMismatch(u64),
}

impl UploadPart {
    async fn lock(path: &Path) -> io::Result<Arc<Self>> {
        let path = path.to_owned();
        let (directory, name, lock) = tokio::task::spawn_blocking(move || {
            let directory = open_directory(parent_dir(&path))?;
            let metadata = directory.metadata()?;
            let name = path
                .file_name()
                .ok_or(io::ErrorKind::InvalidInput)?
                .to_owned();
            let lock = entry_lock(metadata.dev(), metadata.ino(), name.clone());
            Ok::<_, io::Error>((directory, name, lock))
        })
        .await??;
        let guard = lock.lock_owned().await;
        Ok(Arc::new(Self {
            directory,
            name,
            _guard: guard,
        }))
    }

    pub(super) async fn prepare_append(
        path: &Path,
        offset: u64,
    ) -> Result<Append, (&'static str, io::Error)> {
        let part = match Self::lock(path).await {
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                if offset != 0 {
                    return Ok(Append::OffsetMismatch(0));
                }
                tokio::fs::create_dir_all(parent_dir(path))
                    .await
                    .map_err(|e| ("mkdir", e))?;
                Self::lock(path).await
            }
            result => result,
        }
        .map_err(|e| ("stat", e))?;
        let current = match part.size().await {
            Err(error) if error.kind() == io::ErrorKind::NotFound => 0,
            result => result.map_err(|e| ("stat", e))?,
        };
        Ok(if offset == current {
            Append::Ready(part)
        } else {
            Append::OffsetMismatch(current)
        })
    }

    // Keep both the directory descriptor and its guard until each blocking syscall completes.
    async fn with_directory<T: Send + 'static>(
        self: &Arc<Self>,
        op: impl FnOnce(&Self) -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        let part = Arc::clone(self);
        tokio::task::spawn_blocking(move || op(&part)).await?
    }

    pub(super) async fn inspect(path: &Path) -> io::Result<(Arc<Self>, u64)> {
        let part = Self::lock(path).await?;
        let size = part.size().await?;
        Ok((part, size))
    }

    async fn size(self: &Arc<Self>) -> io::Result<u64> {
        self.with_directory(|part| {
            let stat = fs::statat(&part.directory, &part.name, AtFlags::empty())?;
            u64::try_from(stat.st_size)
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
        })
        .await
    }

    pub(super) async fn open_append(self: &Arc<Self>) -> io::Result<tokio::fs::File> {
        self.with_directory(|part| {
            let file = fs::openat(
                &part.directory,
                &part.name,
                OFlags::WRONLY | OFlags::CREATE | OFlags::APPEND | OFlags::CLOEXEC,
                Mode::from_raw_mode(0o666),
            )?;
            Ok(tokio::fs::File::from_std(File::from(file)))
        })
        .await
    }

    pub(super) async fn commit(self: &Arc<Self>, path: &str) -> io::Result<()> {
        // Preserve a trailing slash or "/." so the kernel still enforces a directory target.
        let name = match Path::new(path).parent().and_then(Path::to_str) {
            Some(parent) => path
                .strip_prefix(parent)
                .unwrap_or(path)
                .trim_start_matches('/'),
            None => path,
        }
        .to_owned();
        self.with_directory(move |part| {
            Ok(fs::renameat(
                &part.directory,
                &part.name,
                &part.directory,
                name,
            )?)
        })
        .await
    }
}

fn parent_dir(path: &Path) -> &Path {
    path.parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
}

fn open_directory(path: &Path) -> io::Result<File> {
    // Looking up an entry only needs search permission on its directory.
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "freebsd"))]
    let access = OFlags::PATH;
    #[cfg(any(target_vendor = "apple", target_os = "netbsd"))]
    let access = OFlags::from_bits_retain(libc::O_SEARCH as _);
    #[cfg(not(any(
        target_os = "linux",
        target_os = "android",
        target_os = "freebsd",
        target_vendor = "apple",
        target_os = "netbsd"
    )))]
    let access = OFlags::RDONLY;
    Ok(File::from(fs::open(
        path,
        access | OFlags::DIRECTORY | OFlags::CLOEXEC,
        Mode::empty(),
    )?))
}

fn entry_lock(device: u64, inode: u64, name: OsString) -> Arc<AsyncMutex<()>> {
    type Locks = HashMap<(u64, u64, OsString), Weak<AsyncMutex<()>>>;
    static LOCKS: LazyLock<Mutex<Locks>> = LazyLock::new(Mutex::default);
    let mut locks = LOCKS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    locks.retain(|_, entry| entry.strong_count() > 0);
    let entry = locks.entry((device, inode, name)).or_default();
    if let Some(lock) = entry.upgrade() {
        return lock;
    }
    let lock = Arc::new(AsyncMutex::new(()));
    *entry = Arc::downgrade(&lock);
    lock
}

#[cfg(test)]
mod tests {
    use super::UploadPart;
    use std::os::unix::fs::symlink;

    #[tokio::test]
    async fn commit_uses_the_locked_directory_after_its_alias_changes() {
        let root = tempfile::tempdir().unwrap();
        let original = root.path().join("original");
        let replacement = root.path().join("replacement");
        let alias = root.path().join("alias");
        std::fs::create_dir(&original).unwrap();
        std::fs::create_dir(&replacement).unwrap();
        std::fs::write(original.join("staged"), b"original").unwrap();
        std::fs::write(replacement.join("staged"), b"replacement").unwrap();
        symlink(&original, &alias).unwrap();
        let part = UploadPart::lock(&alias.join("staged")).await.unwrap();
        std::fs::remove_file(&alias).unwrap();
        symlink(&replacement, &alias).unwrap();
        assert_eq!(part.size().await.unwrap(), 8);
        let target = alias.join("data");
        assert!(part
            .commit(&format!("{}/", target.display()))
            .await
            .is_err());
        part.commit(target.to_str().unwrap()).await.unwrap();
        assert_eq!(std::fs::read(original.join("data")).unwrap(), b"original");
        assert_eq!(
            std::fs::read(replacement.join("staged")).unwrap(),
            b"replacement"
        );
        assert!(!target.exists());
    }
}
