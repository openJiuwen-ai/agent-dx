use adx_agent_core::TemplateDraft;
use adx_agent_store::{AgentState, PoolIntent};
use serde_json::json;

pub async fn read_pool(state: &AgentState, alias: &str) -> PoolIntent {
    state
        .service_pool("tenant", "chat", alias)
        .await
        .unwrap()
        .unwrap()
}

pub fn shared_draft(wait_ms: u32) -> TemplateDraft {
    let mut draft: TemplateDraft = serde_json::from_value(json!({
        "name":"chat", "image":"chat:1", "isolation_runtime":"runc",
        "resources":{"cpu_millis":1000,"memory_mib":512},
        "shared_service":true,"service":[{"protocol":"http","port":8080},{"protocol":"ws","port":8081}],
        "readiness_probe":{"http_get":{"port":8080,"path":"/ready"}}
    }))
    .unwrap();
    draft.admission_wait_timeout_ms = std::num::NonZeroU32::new(wait_ms);
    draft
}
