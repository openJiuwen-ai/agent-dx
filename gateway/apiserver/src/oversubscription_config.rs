use crate::config::{Config, Oversubscription};
use std::io;
use tokio::sync::watch;

#[derive(Clone, Copy, Default)]
pub(crate) struct PolicyState {
    pub current: Option<Oversubscription>,
    pub successful_reloads: u64,
    pub failed_reloads: u64,
}

pub(crate) fn load(config: &Config) -> io::Result<watch::Receiver<PolicyState>> {
    let Some(file) = &config.oversubscription_file else {
        return Ok(watch::channel(PolicyState {
            current: config.oversubscription,
            ..PolicyState::default()
        })
        .1);
    };

    #[cfg(target_os = "linux")]
    let result = linux::watch_file(file);
    #[cfg(not(target_os = "linux"))]
    let result = Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "file watching requires Linux",
    ));
    result.map_err(|error| {
        io::Error::new(
            error.kind(),
            format!("oversubscription_file {}: {error}", file.display()),
        )
    })
}

#[cfg(target_os = "linux")]
mod linux {
    use super::*;
    use rustix::fs::inotify::{self, CreateFlags, ReadFlags, WatchFlags};
    use serde::Deserialize;
    use serde_json::value::RawValue;
    use std::{
        mem::MaybeUninit, os::fd::OwnedFd, os::unix::ffi::OsStrExt, path::Path, time::Duration,
    };
    use tokio::io::{unix::AsyncFd, Interest};

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct PolicyFile<'a> {
        #[serde(borrow)]
        oversubscription: &'a RawValue,
    }

    fn parse(contents: &[u8]) -> io::Result<Option<Oversubscription>> {
        // The file contract is an object. Serde also accepts positional arrays for structs.
        if !contents.trim_ascii_start().starts_with(b"{") {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "expected an oversubscription JSON object",
            ));
        }
        let file: PolicyFile<'_> = serde_json::from_slice(contents)?;
        let policy = file.oversubscription.get();
        if policy != "null" && !policy.starts_with('{') {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "oversubscription must be an object or null",
            ));
        }
        let current: Option<Oversubscription> = serde_json::from_str(policy)?;
        if let Some(ratios) = current {
            ratios
                .validate()
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        }
        Ok(current)
    }

    pub(super) fn watch_file(file: &Path) -> io::Result<watch::Receiver<PolicyState>> {
        let name = file
            .file_name()
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "expected a file path"))?
            .as_bytes()
            .to_owned();
        // Subscribe first so a replacement racing the initial read stays queued.
        let events = open_events(file)?;
        let current = parse(&std::fs::read(file)?)?;
        let (sender, receiver) = watch::channel(PolicyState {
            current,
            ..PolicyState::default()
        });
        let file = file.to_owned();
        tokio::spawn(async move {
            tokio::select! {
                () = watch_updates(events, &file, &name, &sender) => {},
                () = sender.closed() => {},
            }
        });
        Ok(receiver)
    }

    fn open_events(file: &Path) -> io::Result<AsyncFd<OwnedFd>> {
        let parent = file
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let inotify = inotify::init(CreateFlags::NONBLOCK | CreateFlags::CLOEXEC)?;
        inotify::add_watch(
            &inotify,
            parent,
            WatchFlags::ONLYDIR
                | WatchFlags::CLOSE_WRITE
                | WatchFlags::CREATE
                | WatchFlags::MOVED_TO
                | WatchFlags::MOVED_FROM
                | WatchFlags::DELETE
                | WatchFlags::DELETE_SELF
                | WatchFlags::MOVE_SELF,
        )?;
        AsyncFd::new(inotify)
    }

    async fn watch_updates(
        mut events: AsyncFd<OwnedFd>,
        file: &Path,
        name: &[u8],
        sender: &watch::Sender<PolicyState>,
    ) {
        loop {
            match events
                .async_io(Interest::READABLE, |fd| relevant_events(fd, name))
                .await
            {
                Ok(true) => reload(file, sender).await,
                Ok(false) => {}
                Err(error) => {
                    sender.send_modify(|state| state.failed_reloads += 1);
                    adx_observability::warn!(path = %file.display(), %error, "oversubscription file watch interrupted; keeping last valid policy while recovering");
                    drop(events);
                    events = loop {
                        if let Ok(events) = open_events(file) {
                            break events;
                        }
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    };
                    // The new directory can already contain a replacement before we re-arm.
                    reload(file, sender).await;
                }
            }
        }
    }

    async fn reload(file: &Path, sender: &watch::Sender<PolicyState>) {
        match tokio::fs::read(file)
            .await
            .and_then(|contents| parse(&contents))
        {
            Ok(current) => sender.send_modify(|state| {
                state.current = current;
                state.successful_reloads += 1;
            }),
            Err(error) => {
                sender.send_modify(|state| state.failed_reloads += 1);
                adx_observability::warn!(path = %file.display(), %error, "oversubscription file reload failed; keeping last valid policy");
            }
        }
    }

    fn relevant_events(fd: &OwnedFd, name: &[u8]) -> io::Result<bool> {
        let mut buffer = [MaybeUninit::uninit(); 4096];
        let mut reader = inotify::Reader::new(fd, &mut buffer);
        let mut changed = false;
        loop {
            let event = reader.next()?;
            let flags = event.events();
            if flags.intersects(
                ReadFlags::IGNORED
                    | ReadFlags::MOVE_SELF
                    | ReadFlags::DELETE_SELF
                    | ReadFlags::UNMOUNT,
            ) {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    "oversubscription file directory watch was invalidated",
                ));
            }
            // Kubernetes projects the keys through ..data. The visible key's
            // symlink stays in place when ..data swaps to a new revision.
            changed |= flags.contains(ReadFlags::QUEUE_OVERFLOW)
                || event.file_name().is_some_and(|entry| {
                    entry.to_bytes() == name
                        || (entry.to_bytes() == b"..data" && flags.contains(ReadFlags::MOVED_TO))
                });
            if reader.is_buffer_empty() {
                return Ok(changed);
            }
        }
    }
}
