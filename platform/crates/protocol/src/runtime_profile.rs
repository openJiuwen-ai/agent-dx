use crate::control as pb;
use adx_core::{
    runtime_profile::{Bootstrap, Rootfs, RuntimeProfile},
    Error, Result,
};
impl pb::ExecdExecutionPolicy {
    pub fn check_execution(&self, digest: &str, restoring: bool) -> Result<()> {
        if self.denied.iter().any(|d| d == digest)
            || (!restoring && self.restore_only.iter().any(|d| d == digest))
        {
            return Err(Error::Invalid("Execd execution disabled by policy".into()));
        }
        Ok(())
    }
}

impl From<RuntimeProfile> for pb::RuntimeProfile {
    fn from(v: RuntimeProfile) -> Self {
        Self {
            rootfs: Some(pb::RuntimeRootfs {
                runtime_class: v.rootfs.runtime_class,
                r#type: v.rootfs.r#type,
                path: v.rootfs.path,
                readonly: v.rootfs.readonly,
                image: v.rootfs.image,
            }),
            bootstrap: Some(pb::RuntimeBootstrap {
                r#type: v.bootstrap.r#type,
                root: v.bootstrap.root,
                target: v.bootstrap.target,
                entrypoint: v.bootstrap.entrypoint,
                image: v.bootstrap.image,
                image_process_config: v.bootstrap.image_process_config,
            }),
            env: v.env.into_iter().collect(),
        }
    }
}
impl TryFrom<pb::RuntimeProfile> for RuntimeProfile {
    type Error = Error;
    fn try_from(v: pb::RuntimeProfile) -> Result<Self> {
        let r = v
            .rootfs
            .ok_or_else(|| Error::Invalid("runtime rootfs required".into()))?;
        let b = v
            .bootstrap
            .ok_or_else(|| Error::Invalid("runtime bootstrap required".into()))?;
        let value = Self {
            rootfs: Rootfs {
                runtime_class: r.runtime_class,
                r#type: r.r#type,
                path: r.path,
                image: r.image,
                readonly: r.readonly,
            },
            bootstrap: Bootstrap {
                r#type: b.r#type,
                root: b.root,
                image: b.image,
                target: b.target,
                entrypoint: b.entrypoint,
                image_process_config: if b.image_process_config.is_empty() {
                    adx_core::runtime_profile::DEFAULT_IMAGE_PROCESS_CONFIG.into()
                } else {
                    b.image_process_config
                },
            },
            env: v.env.into_iter().collect(),
        };
        value.validate()?;
        Ok(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bind_profile_round_trip() {
        let profile = RuntimeProfile {
            rootfs: Rootfs {
                runtime_class: "runsc".into(),
                r#type: "local".into(),
                path: "/root.img".into(),
                image: String::new(),
                readonly: false,
            },
            bootstrap: Bootstrap {
                r#type: "bind".into(),
                root: format!("/runtime/execd/{}", "a".repeat(64)),
                image: String::new(),
                target: "/__adx".into(),
                entrypoint: vec!["/__adx/usr/local/bin/adx-execd".into()],
                image_process_config: "/etc/custom.json".into(),
            },
            env: Default::default(),
        };
        let wire = pb::RuntimeProfile::from(profile.clone());
        assert_eq!(RuntimeProfile::try_from(wire).unwrap(), profile);
    }
}
