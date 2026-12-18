//! Static declaration of the Agent v2 features offered by one Gateway deployment.
//! The set is fixed at build time; only Execd access depends on deployment configuration.

/// `POST .../bindings/{binding_id}/activate`: create or activate a Binding explicitly.
pub const BINDING_ACTIVATE: &str = "binding-activate";
/// `GET .../bindings/{binding_id}/status`: read the runtime phase without side effects.
pub const BINDING_STATUS: &str = "binding-status";
/// `POST .../bindings/{binding_id}/pause` and `POST .../bindings/{binding_id}/resume`.
pub const BINDING_PAUSE_RESUME: &str = "binding-pause-resume";
/// `/agent/files/*`: Binding-addressed access to the Execd file API.
pub const AGENT_FILES: &str = "agent-files";
/// `/agent/exec/*`: Binding-addressed access to the Execd command API.
pub const AGENT_EXEC: &str = "agent-exec";
/// `GET /api/agent/v2/templates`.
pub const TEMPLATE_LIST: &str = "template-list";
/// `GET /api/agent/v2/templates/{name}/versions`.
pub const TEMPLATE_VERSION_LIST: &str = "template-version-list";
/// `GET /api/agent/v2/templates/{name}/aliases`.
pub const ALIAS_LIST: &str = "alias-list";

/// The capabilities of one deployment, in a stable order.
///
/// `execd_access` reports whether the shared Ingress is configured to inject the Execd
/// token. Without it, the file and command proxies cannot authenticate and are not offered.
pub fn agent_v2_capabilities(execd_access: bool) -> Vec<&'static str> {
    let mut capabilities = vec![
        BINDING_ACTIVATE,
        BINDING_STATUS,
        BINDING_PAUSE_RESUME,
        TEMPLATE_LIST,
        TEMPLATE_VERSION_LIST,
        ALIAS_LIST,
    ];
    if execd_access {
        capabilities.extend([AGENT_FILES, AGENT_EXEC]);
    }
    capabilities
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn capabilities_omit_the_proxies_without_execd_access() {
        assert_eq!(
            agent_v2_capabilities(true),
            [
                BINDING_ACTIVATE,
                BINDING_STATUS,
                BINDING_PAUSE_RESUME,
                TEMPLATE_LIST,
                TEMPLATE_VERSION_LIST,
                ALIAS_LIST,
                AGENT_FILES,
                AGENT_EXEC,
            ]
        );
        assert_eq!(
            agent_v2_capabilities(false),
            [
                BINDING_ACTIVATE,
                BINDING_STATUS,
                BINDING_PAUSE_RESUME,
                TEMPLATE_LIST,
                TEMPLATE_VERSION_LIST,
                ALIAS_LIST,
            ]
        );
    }

    #[test]
    fn encoded_keys_round_trip_their_record_parts() {
        for parts in [
            vec!["tenant"],
            vec!["tenant", "a:b", "中文%2F"],
            vec!["x", "", "y"],
        ] {
            let encoded = crate::encode_key(&parts);
            assert_eq!(
                crate::decode_key(&encoded).unwrap(),
                parts
                    .iter()
                    .map(|part| (*part).to_owned())
                    .collect::<Vec<_>>()
            );
        }
        // Not hex, an odd length, or not a JSON array of strings.
        for invalid in ["", "a", "zz", "+1", "g1", "7b7d"] {
            assert!(crate::decode_key(invalid).is_err(), "{invalid}");
        }
    }
}
