//! Hop-local control-plane requirements. Never copy a caller's metadata to another hop.
use adx_core::inline_access::INLINE_ACCESS_CAPABILITY_V1;
use tonic::{Request, Status};

pub const REQUIRED: &str = "x-adx-required-capabilities";

/// Protocol support is fixed per component version. Readiness belongs to placement and execution.
pub const COORDINATOR: &[&str] = &[INLINE_ACCESS_CAPABILITY_V1];
pub const ADXLET: &[&str] = &[INLINE_ACCESS_CAPABILITY_V1];

/// Encode a service's interceptor inventory for discovery or registration.
pub fn advertised(supported: &[&str]) -> Vec<String> {
    supported.iter().copied().map(String::from).collect()
}

/// Derive requirements again for each dispatch, including retries and queued creates.
pub fn execution_requirements(inline_access: bool) -> &'static [&'static str] {
    if inline_access {
        &[INLINE_ACCESS_CAPABILITY_V1]
    } else {
        &[]
    }
}

fn valid(name: &str) -> bool {
    name.as_bytes().first().is_some_and(u8::is_ascii_lowercase)
        && name
            .bytes()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'-')
}

/// Check every repeated header and comma-separated token. Invalid syntax wins over
/// unsupported names. Do not reflect arbitrary header contents in diagnostics.
#[allow(clippy::result_large_err)] // Keep tonic Status at the RPC boundary.
pub fn check<'a>(
    values: impl IntoIterator<Item = &'a [u8]>,
    supported: &[&str],
) -> Result<(), Status> {
    let invalid = || Status::invalid_argument("invalid required capabilities");
    let mut missing = false;
    for value in values {
        for raw in std::str::from_utf8(value)
            .map_err(|_| invalid())?
            .split(',')
        {
            let name = raw.trim_matches([' ', '\t']);
            if !valid(name) {
                return Err(invalid());
            }
            missing |= !supported.contains(&name);
        }
    }
    if missing {
        return Err(Status::unimplemented(
            "required capability is not supported",
        ));
    }
    Ok(())
}

/// Validate gRPC metadata before dispatch. Do not read the inventory on ordinary calls.
#[allow(clippy::result_large_err)] // tonic's interceptor contract requires Status.
pub fn interceptor(supported: &'static [&'static str]) -> impl tonic::service::Interceptor + Clone {
    move |request: Request<()>| {
        if request.metadata().contains_key(REQUIRED) {
            let values = request.metadata().get_all(REQUIRED);
            check(values.iter().map(|v| v.as_encoded_bytes()), supported)?;
        }
        Ok(request)
    }
}

/// Attach locally selected names to a fresh request, preserving trace and timeout metadata.
/// Invalid local declarations fail before transmission.
#[allow(clippy::result_large_err)] // Keep tonic Status at the RPC boundary.
pub fn require<T>(mut request: Request<T>, names: &[&str]) -> Result<Request<T>, Status> {
    for name in names {
        if !valid(name) {
            return Err(Status::internal("invalid local capability name"));
        }
        request.metadata_mut().append(
            REQUIRED,
            name.parse()
                .map_err(|_| Status::internal("invalid local capability metadata"))?,
        );
    }
    Ok(request)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tonic::{service::Interceptor, Code};

    #[test]
    fn validates_all_values_and_keeps_unrelated_metadata() {
        let mut plain = Request::new(());
        plain
            .metadata_mut()
            .insert("traceparent", "trace".parse().unwrap());
        let plain = require(plain, execution_requirements(false)).unwrap();
        assert!(!plain.metadata().contains_key(REQUIRED));
        assert_eq!(
            interceptor(&[])
                .call(plain)
                .unwrap()
                .metadata()
                .get("traceparent")
                .unwrap(),
            "trace"
        );
        let names: &'static [&str] = &["first-v1", "next-v2"];
        for supported in [names, &["first-v1"], &[]] {
            let request = require(Request::new(()), names).unwrap();
            let result = interceptor(supported).call(request);
            if supported == names {
                assert!(result.is_ok());
            } else {
                assert_eq!(result.unwrap_err().code(), Code::Unimplemented);
            }
        }
        let mut request = require(Request::new(()), execution_requirements(true)).unwrap();
        request
            .metadata_mut()
            .append(REQUIRED, "inline-access-v1, missing-v1".parse().unwrap());
        assert_eq!(
            interceptor(COORDINATOR).call(request).unwrap_err().code(),
            Code::Unimplemented
        );
    }

    #[test]
    fn malformed_names_never_become_an_empty_requirement() {
        for value in [
            "", " ", ",a", "a,", "a, ,b", "A", "a b", "a\nb", "a\u{b}", "a=b", "a,🔥",
        ] {
            assert_eq!(
                check([value.as_bytes()], &[]).unwrap_err().code(),
                Code::InvalidArgument
            );
        }
        assert_eq!(
            check([&[0xff][..]], &[]).unwrap_err().code(),
            Code::InvalidArgument
        );
        assert!(check([b" a\t, b,a".as_slice()], &["a", "b"]).is_ok());
        assert!(require(Request::new(()), &[""]).is_err());
    }
}
