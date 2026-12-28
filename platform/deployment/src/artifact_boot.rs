//! Select configured executables once before normal supervisor startup.
use crate::{
    artifacts::{ArtifactError, ArtifactSource, Store},
    config::{Process, Role},
    Result,
};
use serde::Deserialize;
use std::{fs, path::Path};

#[derive(Deserialize)]
struct Entry {
    url: String,
    sha256: String,
}

#[derive(Default, Deserialize)]
struct Components {
    adxlet: Option<Entry>,
    relay: Option<Entry>,
}

#[derive(Default, Deserialize)]
struct Manifest {
    #[serde(default)]
    components: Components,
}

pub(crate) fn prepare(
    path: Option<&Path>,
    store: &Store,
    mut processes: Vec<Process>,
    committed_adxlet: Option<&str>,
) -> Result<Vec<Process>> {
    let manifest: Manifest = if let Some(path) = path {
        let bytes = fs::read(path).map_err(|_| ArtifactError {
            code: "ManifestRead",
            message: "artifact manifest unreadable",
        })?;
        serde_saphyr::from_slice::<adx_core::compat::Input<Manifest>>(&bytes)
            .map_err(|_| ArtifactError {
                code: "InvalidManifest",
                message: "artifact manifest requires component URL and SHA-256 strings",
            })?
            .0
    } else {
        Manifest::default()
    };
    for process in &mut processes {
        if let (Role::Adxlet, Some(sha)) = (process.role, committed_adxlet) {
            process.binary = store.resolve_cached(Role::Adxlet, sha)?;
            continue;
        }
        let entry = match process.role {
            Role::Adxlet => manifest.components.adxlet.as_ref(),
            Role::Relay => manifest.components.relay.as_ref(),
            _ => None,
        };
        if let Some(entry) = entry {
            process.binary = store.fetch(
                process.role,
                &ArtifactSource::Http(entry.url.clone()),
                &entry.sha256,
            )?;
        }
    }
    Ok(processes)
}

#[cfg(test)]
#[path = "artifact_boot_tests.rs"]
mod tests;
