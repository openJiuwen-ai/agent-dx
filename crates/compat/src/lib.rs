//! Unknown-field diagnostics for configuration and public requests.
//! Use native Serde on internal messages and persisted records. Tracking a
//! path copies map keys even when every field is known.
use serde::de::{value::MapAccessDeserializer, DeserializeOwned, MapAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_ignored::Path;
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant};

const INTERVAL: Duration = Duration::from_secs(60);
const MAX_WARNINGS: usize = 32;
const MAX_FIELDS: usize = 8;
const MAX_PATH: usize = 128;

#[derive(Default)]
struct Warnings {
    recent: Vec<(&'static str, String, Instant)>,
}

impl Warnings {
    fn admit(&mut self, context: &'static str, path: &str, now: Instant) -> bool {
        self.recent
            .retain(|(_, _, at)| now.duration_since(*at) < INTERVAL);
        if self.recent.len() >= MAX_WARNINGS
            || self
                .recent
                .iter()
                .any(|(ty, field, _)| *ty == context && field == path)
        {
            return false;
        }
        self.recent.push((context, path.to_owned(), now));
        true
    }
}

fn safe_field(key: &str) -> &str {
    if key.len() > 48
        || !key.starts_with(|c: char| c.is_ascii_alphabetic())
        || !key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
    {
        return "*";
    }
    let lower = key.to_ascii_lowercase();
    if [
        "secret",
        "token",
        "password",
        "passwd",
        "bearer",
        "private",
        "credential",
        "key",
        "auth",
        "cookie",
        "signature",
    ]
    .iter()
    .any(|s| lower.contains(s))
    {
        return "*";
    }
    key
}

// Only the leaf is an ignored field. Ancestors can be arbitrary map keys,
// so display only known structural names and collapse array indices.
fn field_path(path: &Path<'_>) -> String {
    let mut parts = Vec::new();
    let mut current = path;
    while !matches!(current, Path::Root) {
        if parts.len() >= 8 {
            return "*".into();
        }
        current = match current {
            Path::Map { parent, key } => {
                parts.push(if parts.is_empty() {
                    safe_field(key)
                } else {
                    match key.as_str() {
                        "pressure" | "metrics" | "discovery" | "workspace_affinity"
                        | "resource_source" | "runtime_profile" | "rootfs" | "bootstrap"
                        | "services" | "tracing" | "process" | "resources" | "spec"
                        | "lifecycle" | "service_pool" | "execution" | "template" | "pause"
                        | "retention" | "source" => key,
                        _ => "*",
                    }
                });
                parent
            }
            Path::Seq { parent, .. } => {
                parts.push("[]");
                parent
            }
            Path::Some { parent }
            | Path::NewtypeStruct { parent }
            | Path::NewtypeVariant { parent } => parent,
            Path::Root => break,
        };
    }
    parts.reverse();
    let field = parts.join(".");
    if field.is_empty() || field.len() > MAX_PATH {
        "*".into()
    } else {
        field
    }
}

fn report<T>(field: &str) {
    // Never wait behind another request or hold the diagnostic lock during I/O.
    static WARNINGS: LazyLock<Mutex<Warnings>> = LazyLock::new(Default::default);
    let context = std::any::type_name::<T>();
    let Ok(mut warnings) = WARNINGS.try_lock() else {
        return;
    };
    let admitted = warnings.admit(context, field, Instant::now());
    drop(warnings);
    if !admitted {
        return;
    }
    if !tracing::dispatcher::get_default(|d| d.is::<tracing::subscriber::NoSubscriber>()) {
        tracing::warn!(context, field, "ignored unknown field");
    } else {
        // Configuration can be read before tracing is initialized.
        use std::io::Write;
        let _ = writeln!(
            std::io::stderr(),
            "WARN ignored unknown field in {context}: {field}"
        );
    }
}

/// Observe only the first few ignored paths in a document, even if it has
/// thousands of keys. Known-field and explicit policy errors propagate.
pub fn deserialize<'de, T: serde::Deserialize<'de>, D: serde::Deserializer<'de>>(
    input: D,
) -> Result<T, D::Error> {
    let mut remaining = MAX_FIELDS;
    serde_ignored::deserialize(input, |path| {
        if remaining > 0 {
            remaining -= 1;
            report::<T>(&field_path(&path));
        }
    })
}

/// Adapter for framework extractors that invoke Serde directly.
#[derive(serde::Deserialize)]
#[serde(transparent, bound(deserialize = "T: serde::Deserialize<'de>"))]
pub struct Input<T>(#[serde(deserialize_with = "deserialize")] pub T);

/// Decode only object-shaped settings. Derived structs otherwise accept
/// positional arrays, which would bypass the field names of a tagged input.
pub fn object<'de, T: Deserialize<'de>, D: Deserializer<'de>>(input: D) -> Result<T, D::Error> {
    struct Object<T>(std::marker::PhantomData<T>);

    impl<'de, T: Deserialize<'de>> Visitor<'de> for Object<T> {
        type Value = T;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("an object")
        }
        fn visit_map<M: MapAccess<'de>>(self, map: M) -> Result<T, M::Error> {
            T::deserialize(MapAccessDeserializer::new(map))
        }
    }
    input.deserialize_map(Object(std::marker::PhantomData))
}

/// For one flattened struct, observe the remaining map before Serde filters
/// keys down to just the fields named by the inner struct.
pub fn flattened<'de, T: Deserialize<'de>, D: Deserializer<'de>>(input: D) -> Result<T, D::Error> {
    object(input).map(|Input(value)| value)
}

/// Decode a JSON value, reporting ignored extensions at bounded frequency.
/// Returns the original deserialization error on malformed known fields.
pub fn from_value<T: DeserializeOwned>(input: serde_json::Value) -> serde_json::Result<T> {
    deserialize(input)
}

/// Decode exactly one JSON document, rejecting malformed or trailing data.
pub fn from_slice<'a, T: serde::Deserialize<'a>>(input: &'a [u8]) -> serde_json::Result<T> {
    let mut decoder = serde_json::Deserializer::from_slice(input);
    let value = deserialize(&mut decoder)?;
    decoder.end()?;
    Ok(value)
}

/// Decode exactly one JSON document, rejecting malformed or trailing data.
pub fn from_str<'a, T: serde::Deserialize<'a>>(input: &'a str) -> serde_json::Result<T> {
    from_slice(input.as_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::{Deserialize, Serialize};
    use serde_json::json;

    #[test]
    fn only_known_fields_survive_a_rewrite() {
        #[derive(Deserialize, Serialize)]
        struct Record {
            generation: u64,
        }
        let wire = json!([{"generation": 7, "extension": {"value": "private"}}]);
        let records: Vec<Record> = from_value(wire).unwrap();
        assert_eq!(
            serde_json::to_value(records).unwrap(),
            json!([{"generation": 7}])
        );
        for invalid in [
            r#"{"generation":"7"}"#,
            "{}",
            r#"{"generation":7} 0"#,
            r#"{"generation":1,"generation":2}"#,
        ] {
            assert!(from_str::<Record>(invalid).is_err());
        }
    }

    #[test]
    fn per_field_limit_and_global_budget_expire_without_eviction_churn() {
        let mut warnings = Warnings::default();
        let now = Instant::now();
        assert!(warnings.admit("Config", "a", now));
        assert!(!warnings.admit("Config", "a", now));
        assert!(warnings.admit("Config", "b", now));
        assert!(warnings.admit("Request", "a", now));
        for i in 3..1000 {
            assert_eq!(
                warnings.admit("Config", &format!("f{i}"), now),
                i < MAX_WARNINGS
            );
        }
        assert_eq!(warnings.recent.len(), MAX_WARNINGS);
        assert!(!warnings.admit("Config", "a", now + INTERVAL - Duration::from_millis(1)));
        assert!(warnings.admit("Config", "a", now + INTERVAL));
    }

    #[test]
    fn paths_hide_dynamic_keys_indices_and_sensitive_names() {
        #[derive(Deserialize)]
        struct Entry {
            _known: Option<bool>,
        }
        let input = json!({"tenantSmith": [{"oversubscription_file": "private", "accessToken": "private", "bad\nname": 0}]});
        let mut paths = Vec::new();
        let _: std::collections::BTreeMap<String, Vec<Entry>> =
            serde_ignored::deserialize(input, |path| paths.push(field_path(&path))).unwrap();
        paths.sort();
        assert_eq!(paths, ["*.[].*", "*.[].*", "*.[].oversubscription_file"]);
        assert_eq!(safe_field(&"x".repeat(49)), "*");
    }
}
