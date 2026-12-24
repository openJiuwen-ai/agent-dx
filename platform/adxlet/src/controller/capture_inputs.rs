//! Execution inputs of a completed, still-running capture.
use super::Controller;
use crate::checkpoint::CheckpointAccess;
use adx_core::{CheckpointArtifact, Error, Result};
use std::path::Path;

#[derive(Clone)]
pub(super) enum CaptureInputs {
    Release,
    Keep,
    // The reservation already protects the in-place shared artifact.
    // Only a confirmed replacement may release the previous head.
    Shared {
        superseded: Option<CheckpointArtifact>,
    },
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Marker {
    scope: String,
    slot: String,
    origin: String,
    previous: String,
}

impl Marker {
    fn superseded(
        &self,
        reserved: &CheckpointArtifact,
        holds: &[CheckpointArtifact],
    ) -> Result<Option<CheckpointArtifact>> {
        if reserved.size_bytes != 0
            || reserved.scope != format!("fs:{}", self.scope)
            || reserved.location != self.slot
            || !holds.contains(reserved)
        {
            return Err(Error::Conflict);
        }
        let lookup = |name: &str| {
            if name == self.slot || uuid::Uuid::parse_str(name).is_err() {
                return Err(Error::Conflict);
            }
            holds
                .iter()
                .find(|a| {
                    a.size_bytes > 0
                        && a.storage == reserved.storage
                        && a.scope == reserved.scope
                        && a.location == name
                })
                .ok_or(Error::Conflict)
        };
        if !self.origin.is_empty() {
            lookup(&self.origin)?;
        }
        if self.previous.is_empty() || self.previous == self.origin {
            return Ok(None);
        }
        Ok(Some(lookup(&self.previous)?.clone()))
    }
}

impl Controller {
    pub(super) async fn capture_inputs(
        &self,
        store: &dyn CheckpointAccess,
        staged: &Path,
    ) -> Result<CaptureInputs> {
        let class = &self.record.spec.runtime_class;
        if class == "runsc" && store.shared_scope().is_some_and(|s| s.starts_with("fs:")) {
            let image = staged.join("runsc");
            // Full captures have no managed image directory. A managed
            // image with a missing or invalid marker cannot release its holds.
            if tokio::fs::try_exists(&image)
                .await
                .map_err(|e| Error::Unavailable(e.to_string()))?
            {
                let references = store.capture_references(staged)?;
                let [reserved] = references.as_slice() else {
                    return Err(Error::Conflict);
                };
                let file = image.join("reference.json");
                let meta = tokio::fs::symlink_metadata(&file)
                    .await
                    .map_err(|e| Error::Unavailable(e.to_string()))?;
                if !meta.is_file() || meta.len() > 65536 {
                    return Err(Error::Conflict);
                }
                let bytes = tokio::fs::read(file)
                    .await
                    .map_err(|e| Error::Unavailable(e.to_string()))?;
                let marker: Marker = serde_json::from_slice(&bytes).map_err(|_| Error::Conflict)?;
                return Ok(CaptureInputs::Shared {
                    superseded: marker.superseded(reserved, &self.record.execution_artifacts)?,
                });
            }
        }
        Ok(if self.services.runtime.retains_capture_files(class) {
            CaptureInputs::Keep
        } else {
            CaptureInputs::Release
        })
    }

    pub(super) fn rotate_inputs(&mut self, policy: &CaptureInputs) {
        if let CaptureInputs::Shared {
            superseded: Some(previous),
        } = policy
        {
            self.record.execution_artifacts.retain(|a| a != previous);
            self.execution_files
                .retain(|input| &input.artifact != previous);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn artifact(location: &str) -> CheckpointArtifact {
        CheckpointArtifact {
            storage: "shared".into(),
            scope: format!("fs:{SCOPE}"),
            location: location.into(),
            size_bytes: 512,
        }
    }
    const SCOPE: &str = "a6718340-43ac-421e-94a3-1753df70835f";
    const ORIGIN: &str = "85aed200-19ba-47d7-9812-180b7bca411d";
    const HEAD: &str = "59fe98f8-6244-478a-9a85-13fca7db06e8";
    const SLOT: &str = "6242d504-0524-4ceb-a8f8-7c46b21af510";

    #[test]
    fn replace_only_a_confirmed_head() {
        let mut reserved = artifact(SLOT);
        reserved.size_bytes = 0;
        let mut holds = vec![artifact(ORIGIN), artifact(HEAD), reserved.clone()];
        let mut marker = Marker {
            scope: SCOPE.into(),
            slot: SLOT.into(),
            origin: ORIGIN.into(),
            previous: HEAD.into(),
        };
        assert_eq!(
            marker.superseded(&reserved, &holds).unwrap(),
            Some(artifact(HEAD))
        );
        marker.previous = ORIGIN.into();
        assert_eq!(marker.superseded(&reserved, &holds).unwrap(), None);
        marker.previous = SLOT.into();
        assert!(marker.superseded(&reserved, &holds).is_err());
        marker.previous = HEAD.into();
        holds.remove(0);
        assert!(marker.superseded(&reserved, &holds).is_err());
        marker.origin.clear();
        marker.scope = ORIGIN.into();
        assert!(marker.superseded(&reserved, &holds).is_err());
        marker.scope = SCOPE.into();
        reserved.location = ORIGIN.into();
        assert!(marker.superseded(&reserved, &holds).is_err());
    }
}
