//! Disk lists use the same observation loop and pressure gate as single paths.
use super::*;
use crate::managed_mounts::{mount_path, open_directory};
use std::{
    fs, io,
    os::unix::prelude::{AsRawFd, MetadataExt},
};

type Usage = (u8, u64);

fn mount_id(dir: &fs::File) -> Result<u64> {
    fs::read_to_string(format!("/proc/self/fdinfo/{}", dir.as_raw_fd()))
        .map_err(unavailable)?
        .lines()
        .find_map(|line| line.strip_prefix("mnt_id:")?.trim().parse().ok())
        .ok_or_else(|| unavailable("missing mnt_id"))
}

// Keep the read error for capacity reporting, but still check mount identity.
fn open_mount(path: &Path) -> Result<(fs::File, Option<io::Error>)> {
    match open_directory(path) {
        Ok(dir) => Ok((dir, None)),
        #[cfg(target_os = "linux")]
        Err(error) if error.kind() == io::ErrorKind::PermissionDenied => {
            use rustix::fs::{open, Mode, OFlags};
            let flags = OFlags::PATH | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
            open(path, flags, Mode::empty())
                .map(|dir| (dir.into(), Some(error)))
                .map_err(io::Error::from)
        }
        Err(error) => Err(error),
    }
    .map_err(|e| match e.kind() {
        io::ErrorKind::NotFound | io::ErrorKind::NotADirectory => invalid(e),
        _ => unavailable(e),
    })
}

#[derive(Default)]
struct MountChecks {
    devices: BTreeSet<u64>,
    ids: Vec<(usize, u64)>,
}

impl MountChecks {
    // Reopen paths after all disk and memory reads. Earlier mounts can disappear
    // while a later disk is slow, even if every capacity read succeeds.
    fn recheck(self, paths: &[PathBuf], disks: &mut [Result<Usage>]) {
        for (index, expected) in self.ids {
            match open_mount(&paths[index]).and_then(|(dir, _)| mount_id(&dir)) {
                Ok(id) if id == expected => {}
                Ok(id) => {
                    disks[index] = Err(invalid(format!("mount changed from {expected} to {id}")))
                }
                Err(error) => disks[index] = Err(error),
            }
        }
    }
}

fn sample_disk(
    path: &Path,
    mounts: Option<&[u8]>,
    checks: &mut MountChecks,
    index: usize,
) -> Result<Usage> {
    let (total, available) = if let Some(info) = mounts {
        // Check before opening: an unmounted directory may be unreadable.
        let ids: Vec<_> = info
            .split(|b| *b == b'\n')
            .filter_map(|line| {
                let mut fields = line.split(|b| *b == b' ');
                let id = fields.next()?;
                let point = std::str::from_utf8(fields.nth(3)?).ok()?;
                let decoded = point.contains('\\').then(|| mount_path(point));
                if Path::new(decoded.as_deref().unwrap_or(point)) != path {
                    return None;
                }
                std::str::from_utf8(id).ok()?.parse::<u64>().ok()
            })
            .collect();
        if ids.is_empty() {
            return Err(invalid("missing mount"));
        }
        let (dir, read_error) = open_mount(path)?;
        let id = mount_id(&dir)?;
        if !ids.contains(&id) {
            return Err(invalid(format!("hidden mount {id}")));
        }
        let dev = dir.metadata().map_err(unavailable)?.dev();
        if !checks.devices.insert(dev) {
            return Err(invalid(format!("duplicate filesystem {dev}")));
        }
        checks.ids.push((index, id));
        if let Some(error) = read_error {
            return Err(unavailable(error));
        }
        disk(Path::new(&format!("/proc/self/fd/{}", dir.as_raw_fd())))?
    } else {
        if !path.is_dir() {
            return Err(unavailable("expected a directory"));
        }
        disk(path)?
    };
    Ok((percent(total.saturating_sub(available), total), available))
}

#[derive(Debug)]
pub struct DiskSamples {
    started_at: Option<u64>,
    pub(crate) memory: Result<u8>,
    pub(crate) disks: Vec<Result<Usage>>,
}

impl DiskSamples {
    pub async fn collect(paths: Vec<PathBuf>, strict: bool, memory: bool) -> Self {
        tokio::task::spawn_blocking(move || {
            // A slow later disk must not make an earlier reading look fresh for Pause.
            let started_at = crate::checkpoint::now().ok();
            let mounts = strict.then(|| fs::read("/proc/self/mountinfo")).transpose();
            let mut checks = MountChecks::default();
            let mut disks: Vec<_> = paths
                .iter()
                .enumerate()
                .map(|(index, path)| {
                    let info = mounts.as_ref().map_err(unavailable)?.as_deref();
                    sample_disk(path, info, &mut checks, index)
                })
                .collect();
            let memory = if memory { memory_pressure() } else { Ok(0) };
            checks.recheck(&paths, &mut disks);
            Self {
                started_at,
                memory,
                disks,
            }
        })
        .await
        .unwrap_or_else(|error| Self {
            started_at: None,
            memory: Err(unavailable(error)),
            disks: Vec::new(),
        })
    }
}

impl PressureGate {
    pub(crate) fn record_disks(&mut self, samples: &DiskSamples) -> (PressureUpdate, [bool; 2]) {
        let disks = &samples.disks;
        let disk_percent = disks.iter().flatten().map(|d| d.0).max().unwrap_or(0);
        let memory_percent = *samples.memory.as_ref().unwrap_or(&0);
        let pressure = Pressure {
            memory_percent,
            disk_percent,
        };
        let failures = self.state.consecutive_failures;
        let was_open = self.accepting && self.state.observed_at_unix_seconds != 0;
        if samples.memory.is_ok() && !disks.is_empty() && disks.iter().all(Result::is_ok) {
            let update = self.apply(pressure, false, samples.started_at);
            if was_open != update.accepting || failures != 0 {
                let accepting = update.accepting;
                adx_observability::info!(?pressure, accepting, "pressure sample complete");
            }
            return (update, self.state.high_resources());
        }
        // Partial samples can only close admission. Preserve the last complete observation.
        let high = self.high(pressure);
        let mount_fault = disks.iter().any(|d| matches!(d, Err(Error::Invalid(_))));
        self.accepting &= !mount_fault && !high.contains(&true);
        let accepting = was_open && self.accepting;
        if failures == 0 || was_open != accepting {
            adx_observability::warn!(?samples, accepting, "incomplete pressure sample");
        }
        self.state.consecutive_failures = failures.saturating_add(1);
        let state = self.state.clone();
        (PressureUpdate { accepting, state }, high)
    }
}

#[test]
fn disk_maximum_and_partial_high_preserve_hysteresis() {
    let mut gate = PressureGate::new(Default::default()).unwrap();
    let disk = |percent| Ok((percent, 0));
    let mut round = |a, b| {
        gate.record_disks(&DiskSamples {
            started_at: Some(123),
            memory: Ok(10),
            disks: vec![a, b],
        })
        .0
    };
    for (a, b, open) in [
        (85, 50, true),
        (90, 50, false),
        (78, 85, false),
        (79, 80, true),
        (50, 96, false),
    ] {
        let update = round(disk(a), disk(b));
        assert_eq!(update.state.observed_at_unix_seconds, 123);
        assert_eq!(update.state.disk.percent, a.max(b));
        assert_eq!(update.accepting, open);
    }
    let fail = || Err(unavailable("unreadable"));
    for (a, b) in [(disk(98), fail()), (fail(), disk(98))] {
        let mut last = round(disk(20), disk(20));
        last.state.consecutive_failures = 1;
        let partial = round(a, b);
        assert!(!partial.accepting);
        assert_eq!(partial.state, last.state);
        assert!(!round(fail(), disk(10)).accepting);
        assert!(!round(disk(85), disk(10)).accepting);
        assert!(round(disk(80), disk(10)).accepting);
    }
}

#[cfg(target_os = "linux")]
#[test]
fn strict_sampling_checks_the_visible_mount_and_device() {
    use std::os::unix::fs::PermissionsExt;

    let root = tempfile::tempdir().unwrap();
    let path = root.path();
    let id = mount_id(&fs::File::open(path).unwrap()).unwrap();
    let info = |id| format!("{id} 1 0:1 / {} rw - tmpfs tmpfs rw", path.display());
    let mut checks = MountChecks::default();
    let link = path.join("loop");
    std::os::unix::fs::symlink(&link, &link).unwrap();
    assert!(matches!(
        sample_disk(&link, Some(b""), &mut checks, 0),
        Err(Error::Invalid(_))
    ));
    let mut read = |id| sample_disk(path, Some(info(id).as_bytes()), &mut checks, 0);
    assert!(read(id + 1).is_err(), "hidden mount accepted");
    assert!(read(id).is_ok());
    fs::set_permissions(path, fs::Permissions::from_mode(0o111)).unwrap();
    let duplicate = read(id);
    fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
    assert!(matches!(duplicate, Err(Error::Invalid(_))));
}

#[cfg(target_os = "linux")]
#[test]
fn changed_mount_cannot_reopen_a_closed_gate() {
    let paths = [PathBuf::from("/"), PathBuf::from("/proc")];
    let [a, b] = paths
        .each_ref()
        .map(|path| mount_id(&fs::File::open(path).unwrap()).unwrap());
    let mut gate = PressureGate::new(Default::default()).unwrap();
    let mut round = |percent, sampled_id| {
        let mut samples = DiskSamples {
            started_at: Some(123),
            memory: Ok(10),
            disks: vec![Ok((percent, 0)), Ok((20, 0))],
        };
        let checks = MountChecks {
            ids: vec![(0, sampled_id), (1, b)],
            ..Default::default()
        };
        checks.recheck(&paths, &mut samples.disks);
        assert!(samples.disks[1].is_ok());
        gate.record_disks(&samples).0
    };
    assert!(!round(95, a).accepting);
    // A was sampled low but its mount ID changed while B was being read.
    let changed = round(10, a + 1);
    assert!(!changed.accepting);
    assert_eq!(changed.state.consecutive_failures, 1);
    assert_eq!(changed.state.disk.percent, 95);
    assert!(round(10, a).accepting);
}
