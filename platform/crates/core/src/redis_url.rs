use std::fmt::Write as _;

/// Resolves a Redis URL, optionally percent-encoding a password from an environment variable.
pub fn resolve(redis_url: &str, password_env: Option<&str>) -> Result<String, String> {
    resolve_with(redis_url, password_env, |var| std::env::var(var))
}

/// Resolves a Redis URL using a supplied environment variable lookup function.
pub fn resolve_with<F>(
    redis_url: &str,
    password_env: Option<&str>,
    lookup: F,
) -> Result<String, String>
where
    F: FnOnce(&str) -> Result<String, std::env::VarError>,
{
    let Some(var) = password_env else {
        return Ok(redis_url.to_owned());
    };
    if !valid_env_name(var) {
        return Err(format!(
            "invalid Redis password environment variable: {var}"
        ));
    }
    let password = match lookup(var) {
        Ok(value) if !value.is_empty() => value,
        Ok(_) | Err(std::env::VarError::NotPresent) => {
            return Err(format!(
                "Redis password environment variable is not set: {var}"
            ));
        }
        Err(std::env::VarError::NotUnicode(_)) => {
            return Err(format!(
                "Redis password environment variable is not UTF-8: {var}"
            ));
        }
    };
    inject_password(redis_url, &password)
}

/// Injects a password into a credential-free `redis://` or `rediss://` URL.
pub fn inject_password(redis_url: &str, password: &str) -> Result<String, String> {
    if password.is_empty() {
        return Err("Redis password must be nonempty".into());
    }
    let (scheme, rest) = if let Some(rest) = redis_url.strip_prefix("redis://") {
        ("redis", rest)
    } else if let Some(rest) = redis_url.strip_prefix("rediss://") {
        ("rediss", rest)
    } else {
        return Err("redis_url must start with redis:// or rediss://".into());
    };
    let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let authority = &rest[..authority_end];
    if authority.is_empty() {
        return Err("redis_url must include a host".into());
    }
    if authority.contains('@') {
        return Err("redis_url must not include credentials when redis_password_env is set".into());
    }
    Ok(format!("{scheme}://:{}@{rest}", percent_encode(password)))
}

/// Encodes all bytes outside the RFC 3986 unreserved set (`A-Za-z0-9-._~`).
pub fn percent_encode(input: &str) -> String {
    let mut encoded = String::with_capacity(input.len());
    for byte in input.as_bytes() {
        if matches!(byte, b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~') {
            encoded.push(char::from(*byte));
        } else {
            let _ = write!(&mut encoded, "%{byte:02X}");
        }
    }
    encoded
}

fn valid_env_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    !bytes.is_empty()
        && (bytes[0].is_ascii_alphabetic() || bytes[0] == b'_')
        && bytes
            .iter()
            .all(|byte| byte.is_ascii_alphanumeric() || *byte == b'_')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_passes_through_without_password_env() {
        assert_eq!(
            resolve("redis://:secret@redis:6379/0", None).unwrap(),
            "redis://:secret@redis:6379/0"
        );
    }

    #[test]
    fn inject_password_encodes_reserved_bytes_and_keeps_ipv6_and_rediss() {
        let encoded = inject_password("redis://redis:6379/1", "p@ss#1/2?a=b&c+d%20 ").unwrap();
        assert_eq!(
            encoded,
            "redis://:p%40ss%231%2F2%3Fa%3Db%26c%2Bd%2520%20@redis:6379/1"
        );
        let ipv6 = inject_password("rediss://[::1]:6379/0", "a/b").unwrap();
        assert_eq!(ipv6, "rediss://:a%2Fb@[::1]:6379/0");
    }

    #[test]
    fn resolve_rejects_inline_credentials_missing_or_invalid_vars() {
        assert!(inject_password("redis://:inline@redis:6379/0", "secret").is_err());
        assert!(inject_password("http://redis:6379/0", "secret").is_err());
        assert!(inject_password("redis:///0", "secret").is_err());
        assert!(resolve("redis://redis:6379/0", Some("BAD-NAME")).is_err());
        assert!(resolve("redis://redis:6379/0", Some("1LEADING")).is_err());

        let var = "ADX_CORE_REDIS_URL_TEST_PASS";
        assert!(resolve_with("redis://redis:6379/0", Some(var), |_| {
            Err(std::env::VarError::NotPresent)
        })
        .is_err());
        assert!(resolve_with("redis://redis:6379/0", Some(var), |_| Ok(String::new())).is_err());
        assert_eq!(
            resolve_with("redis://redis:6379/0", Some(var), |k| {
                assert_eq!(k, var);
                Ok("p@ss:1".to_owned())
            })
            .unwrap(),
            "redis://:p%40ss%3A1@redis:6379/0"
        );
    }
}
