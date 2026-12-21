use std::collections::HashMap;
use std::ffi::{OsStr, OsString};
use std::process::Command;
use std::sync::{OnceLock, RwLock};

fn cache() -> &'static RwLock<Vec<(OsString, OsString)>> {
    static CACHE: OnceLock<RwLock<Vec<(OsString, OsString)>>> = OnceLock::new();
    CACHE.get_or_init(|| RwLock::new(filtered(std::env::vars_os())))
}

fn filtered<I>(environment: I) -> Vec<(OsString, OsString)>
where
    I: IntoIterator<Item = (OsString, OsString)>,
{
    environment
        .into_iter()
        .filter(|(key, _)| !is_reserved(key))
        .collect()
}

pub(crate) fn initialize() {
    replace(std::env::vars_os());
}

pub(crate) fn refresh_from_map(environment: &HashMap<String, String>) {
    replace(
        environment
            .iter()
            .map(|(key, value)| (OsString::from(key), OsString::from(value))),
    );
}

fn replace<I>(environment: I)
where
    I: IntoIterator<Item = (OsString, OsString)>,
{
    *cache().write().expect("child environment cache poisoned") = filtered(environment);
}

pub(crate) fn snapshot() -> Vec<(OsString, OsString)> {
    cache()
        .read()
        .expect("child environment cache poisoned")
        .clone()
}

pub(crate) fn apply(command: &mut Command) {
    command.env_clear();
    command.envs(snapshot());
}

pub(crate) fn apply_tokio(command: &mut tokio::process::Command) {
    command.env_clear();
    command.envs(snapshot());
}

pub(crate) fn apply_pty(command: &mut portable_pty::CommandBuilder) {
    command.env_clear();
    for (key, value) in snapshot() {
        command.env(key, value);
    }
}

pub(crate) fn is_reserved(key: &OsStr) -> bool {
    if key == "ADX_TOKEN" {
        return false;
    }
    let name = key.to_string_lossy();
    name.starts_with("ADX_") || name.starts_with("EXECD_") || name.starts_with("RRT_")
}

pub(crate) fn validate_override(key: &str) -> Result<(), String> {
    if is_reserved(OsStr::new(key)) {
        return Err(format!(
            "environment variable {key} uses the reserved ADX_ prefix"
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filters_reserved_environment() {
        let values = filtered([
            (OsString::from("PATH"), OsString::from("/bin")),
            (
                OsString::from("ADX_IMAGE_PROCESS_CONFIG"),
                OsString::from("/tmp/spec"),
            ),
            (OsString::from("USER_VALUE"), OsString::from("ok")),
            (
                OsString::from("ADX_TOKEN"),
                OsString::from("application-token"),
            ),
            (
                OsString::from("ADX_TOKEN_EXTRA"),
                OsString::from("reserved"),
            ),
            (
                OsString::from("EXECD_HTTP_TOKEN"),
                OsString::from("secret-execd-token"),
            ),
            (OsString::from("RRT_HTTP_PORT"), OsString::from("50090")),
        ]);
        assert_eq!(values.len(), 3);
        assert!(values.contains(&(
            OsString::from("ADX_TOKEN"),
            OsString::from("application-token")
        )));
        assert!(values.iter().all(|(key, _)| !is_reserved(key)));
    }

    #[test]
    fn rejects_reserved_user_override() {
        assert!(validate_override("ADX_INTERNAL").is_err());
        assert!(validate_override("ADX_TOKEN_EXTRA").is_err());
        assert!(validate_override("EXECD_HTTP_TOKEN").is_err());
        assert!(validate_override("RRT_HTTP_PORT").is_err());
        assert!(validate_override("ADX_TOKEN").is_ok());
        assert!(validate_override("USER_VALUE").is_ok());
    }
}
