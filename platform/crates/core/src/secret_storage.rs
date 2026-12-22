//! Public records and runtime metadata must not expose operator-set headers.
//! The authoritative environment spec is ordinary configuration, not a vault.
use crate::{Error, Result};
use serde_json::Value;

pub fn redact_access_headers_json(raw: &str) -> Result<String> {
    const FIELD: &str = "setRequestHeaders";
    fn redact(value: &mut Value) {
        match value {
            Value::Object(map) => {
                if let Some(Value::Object(headers)) = map.get_mut(FIELD) {
                    for entry in headers.values_mut() {
                        *entry = Value::String(String::new());
                    }
                }
                map.values_mut().for_each(redact);
            }
            Value::Array(items) => items.iter_mut().for_each(redact),
            _ => {}
        }
    }
    if !raw.contains(FIELD) {
        return Ok(raw.to_owned());
    }
    let invalid = |_| Error::Unavailable("invalid access header JSON".into());
    let mut value: Value = serde_json::from_str(raw).map_err(invalid)?;
    redact(&mut value);
    serde_json::to_string(&value).map_err(invalid)
}

#[test]
fn only_header_values_are_redacted() {
    let raw = r#"{"rules":[{"setRequestHeaders":{"X-Team":"build"}}]}"#;
    assert_eq!(
        redact_access_headers_json(raw).unwrap(),
        raw.replace("build", "")
    );
}
