use std::{fs, path::Path};

pub(super) fn remove(directory: &Path) {
    if let Err(error) = fs::remove_dir_all(directory) {
        eprintln!(
            "cannot remove generated configuration {}: {error}",
            directory.display()
        );
    }
}

#[cfg(target_os = "linux")]
pub(super) fn reclaim(state: &Path) {
    if let Err(error) = reclaim_unused(state) {
        eprintln!("cannot inspect previous generated configurations: {error}");
    }
}

#[cfg(not(target_os = "linux"))]
pub(super) fn reclaim(_state: &Path) {}

#[cfg(target_os = "linux")]
fn reclaim_unused(state: &Path) -> std::io::Result<()> {
    use std::{collections::BTreeSet, os::unix::ffi::OsStrExt, path::PathBuf};

    let mut candidates = BTreeSet::<PathBuf>::new();
    for entry in fs::read_dir(state)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(pid) = name
            .to_str()
            .and_then(|name| name.strip_prefix("config-"))
            .and_then(|suffix| suffix.parse::<libc::pid_t>().ok())
            .filter(|pid| *pid > 0 && name == format!("config-{pid}").as_str())
        else {
            continue;
        };
        if !entry.file_type()?.is_dir() {
            continue;
        }
        // The state-directory lock belongs to this new supervisor. Its PID may
        // have been reused from an earlier run, so inspect its old directory too.
        if u32::try_from(pid).ok() != Some(std::process::id()) {
            // SAFETY: a positive PID and signal zero only query process existence.
            let exists = unsafe { libc::kill(pid, 0) } == 0;
            if exists || std::io::Error::last_os_error().raw_os_error() != Some(libc::ESRCH) {
                continue;
            }
        }
        candidates.insert(fs::canonicalize(entry.path())?);
    }
    if candidates.is_empty() {
        return Ok(());
    }

    // A killed supervisor can leave children alive. They may have already closed
    // their config files, so inspect argv and environment rather than open FDs.
    // Finish the complete inspection before deleting any candidate.
    for process in fs::read_dir("/proc")? {
        let process = process?;
        if !process
            .file_name()
            .as_bytes()
            .iter()
            .all(u8::is_ascii_digit)
        {
            continue;
        }
        for field in ["cmdline", "environ"] {
            let data = match fs::read(process.path().join(field)) {
                Ok(data) => data,
                Err(error)
                    if error.kind() == std::io::ErrorKind::NotFound
                        || error.raw_os_error() == Some(libc::ESRCH) =>
                {
                    continue;
                }
                Err(error) => return Err(error),
            };
            for entry in data.split(|byte| *byte == 0) {
                let value = if entry.starts_with(b"/") {
                    entry
                } else {
                    entry
                        .iter()
                        .position(|byte| *byte == b'=')
                        .map_or(entry, |index| &entry[index + 1..])
                };
                let path = Path::new(std::ffi::OsStr::from_bytes(value));
                if path.is_absolute() {
                    let path = fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
                    for ancestor in path.ancestors() {
                        candidates.remove(ancestor);
                    }
                }
            }
        }
    }
    for directory in candidates {
        remove(&directory);
    }
    Ok(())
}
