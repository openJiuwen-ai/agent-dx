//! Reverse lookup from a host directory to the mounts recorded beneath it.
//!
//! The quota monitor samples a directory on the host and then asks which
//! Environments use it. Matching is shared with host path admission so "beneath"
//! means the same thing on both sides, and only Local mount sources carry a host
//! directory to compare.
use crate::{contract, host_path_policy::covers};
use adx_protocol::control as pb;
use serde_json::{json, Value};
use std::path::Path;
use tonic::Status;

/// How a queried directory relates to a mount source.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Match {
    /// The source equals the query or lies beneath it.
    Prefix,
    /// The source names the same directory.
    Exact,
}

impl Match {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Prefix => "prefix",
            Self::Exact => "exact",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Lookup {
    pub(crate) host_path: String,
    pub(crate) mode: Match,
}

impl Lookup {
    /// `None` when the request selects no lookup at all. `match` without
    /// `host_path` is a caller error rather than an ignored parameter: the two
    /// modes return different sets, so silently dropping one would answer a
    /// different question than the one asked.
    pub(crate) fn from_query(
        host_path: Option<&str>,
        mode: Option<&str>,
    ) -> Result<Option<Self>, Status> {
        let Some(host_path) = host_path else {
            if mode.is_some() {
                return Err(Status::invalid_argument("match requires host_path"));
            }
            return Ok(None);
        };
        if !contract::canonical_local_path(host_path) {
            return Err(Status::invalid_argument(
                "host_path must be an absolute path without traversal",
            ));
        }
        let mode = match mode {
            None | Some("prefix") => Match::Prefix,
            Some("exact") => Match::Exact,
            Some(_) => return Err(Status::invalid_argument("invalid host_path match")),
        };
        Ok(Some(Self {
            host_path: host_path.to_owned(),
            mode,
        }))
    }

    /// Whether any Local mount source of the record satisfies the lookup. The
    /// directory scan calls this per record, so it stops at the first match.
    pub(crate) fn matches(&self, record: &pb::EnvironmentRecord) -> bool {
        Self::mounts(record).any(|mount| self.matches_mount(mount))
    }

    /// Matched mounts as the monitor reads them: the source it queried for, not
    /// the instance's unrelated mounts.
    pub(crate) fn view(&self, record: &pb::EnvironmentRecord) -> Value {
        Value::Array(
            Self::mounts(record)
                .filter(|mount| self.matches_mount(mount))
                .filter_map(|mount| {
                    Some(json!({
                        "host_path": local_source(mount)?,
                        "target": mount.target,
                        "options": mount.options,
                        "create_if_missing": mount.create_if_missing,
                    }))
                })
                .collect(),
        )
    }

    fn matches_mount(&self, mount: &pb::MountSpec) -> bool {
        let Some(path) = local_source(mount) else {
            return false;
        };
        match self.mode {
            Match::Prefix => covers(&self.host_path, path),
            // Path equality ignores a trailing separator, so a mount registered
            // as `/dir/` still answers an exact query for `/dir` — the same
            // normalization `covers` applies in prefix mode.
            Match::Exact => Path::new(path) == Path::new(&self.host_path),
        }
    }

    fn mounts(record: &pb::EnvironmentRecord) -> impl Iterator<Item = &pb::MountSpec> {
        record
            .spec
            .iter()
            .filter_map(|spec| spec.execution.as_ref())
            .flat_map(|execution| execution.mounts.iter())
    }
}

/// The host directory of a Local mount source, mirroring the extraction in
/// `EnvironmentService::validate_host_mounts`.
fn local_source(mount: &pb::MountSpec) -> Option<&str> {
    let pb::mount_spec::MountSource::Source(source) = mount.mount_source.as_ref()? else {
        return None;
    };
    let pb::storage_source::Source::Local(path) = source.source.as_ref()? else {
        return None;
    };
    Some(path)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mount(source: pb::storage_source::Source, target: &str) -> pb::MountSpec {
        pb::MountSpec {
            r#type: "bind".into(),
            target: target.into(),
            options: vec!["rw".into()],
            mount_source: Some(pb::mount_spec::MountSource::Source(pb::StorageSource {
                source: Some(source),
            })),
            ..Default::default()
        }
    }

    fn record(mounts: Vec<pb::MountSpec>) -> pb::EnvironmentRecord {
        pb::EnvironmentRecord {
            spec: Some(pb::EnvironmentSpec {
                id: "environment-1".into(),
                tenant_id: "tenant".into(),
                execution: Some(pb::ExecutionOptions {
                    mounts,
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn local(path: &str) -> pb::storage_source::Source {
        pb::storage_source::Source::Local(path.into())
    }

    #[test]
    fn prefix_covers_the_query_and_descendants_but_not_siblings() {
        let lookup = Lookup::from_query(Some("/mnt/w"), None).unwrap().unwrap();
        for path in ["/mnt/w", "/mnt/w/tenant-a/user-1"] {
            assert!(
                lookup.matches(&record(vec![mount(local(path), "/workspace")])),
                "{path}"
            );
        }
        for path in ["/mnt", "/mnt/w2", "/mnt/workspace-x"] {
            assert!(
                !lookup.matches(&record(vec![mount(local(path), "/workspace")])),
                "{path}"
            );
        }
    }

    #[test]
    fn exact_compares_directories_and_ignores_a_trailing_separator() {
        let lookup = Lookup::from_query(Some("/mnt/w"), Some("exact"))
            .unwrap()
            .unwrap();
        assert!(lookup.matches(&record(vec![mount(local("/mnt/w"), "/workspace")])));
        assert!(lookup.matches(&record(vec![mount(local("/mnt/w/"), "/workspace")])));
        assert!(!lookup.matches(&record(vec![mount(local("/mnt/w/a"), "/workspace")])));
    }

    #[test]
    fn only_local_sources_are_compared_and_only_matches_are_reported() {
        let lookup = Lookup::from_query(Some("/mnt/w"), None).unwrap().unwrap();
        let record = record(vec![
            mount(local("/mnt/w/a"), "/first"),
            mount(
                pb::storage_source::Source::Image("repo/app:v1".into()),
                "/second",
            ),
            mount(local("/srv/b"), "/third"),
        ]);
        assert!(lookup.matches(&record));
        let view = lookup.view(&record);
        let mounts = view.as_array().unwrap();
        assert_eq!(mounts.len(), 1);
        assert_eq!(mounts[0]["host_path"], "/mnt/w/a");
        assert_eq!(mounts[0]["target"], "/first");
        assert_eq!(mounts[0]["create_if_missing"], false);
    }

    #[test]
    fn a_query_without_a_canonical_path_or_known_mode_is_rejected() {
        assert_eq!(Lookup::from_query(None, None).unwrap(), None);
        assert_eq!(
            Lookup::from_query(None, Some("exact")).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
        for path in ["", "relative", "/mnt/../etc", "/mnt/\nuser"] {
            assert_eq!(
                Lookup::from_query(Some(path), None).unwrap_err().code(),
                tonic::Code::InvalidArgument,
                "{path}"
            );
        }
        assert_eq!(
            Lookup::from_query(Some("/mnt/w"), Some("substring"))
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );
    }
}
