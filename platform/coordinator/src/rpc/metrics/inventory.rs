//! One short-retention scrape. Drop counts reset per scrape, byte budgets per Environment.
use crate::{metrics::EnvironmentMetricsConfig, storage::StoredEnvironment};
use adx_observability::metrics::escape_label_value;
use std::fmt::Write;

const MAX_VALUE_BYTES: usize = 128;

pub(super) struct Inventory {
    config: EnvironmentMetricsConfig,
    text: String,
    invalid_key: u64,
    size_limit: u64,
}

impl Inventory {
    pub(super) fn new(config: EnvironmentMetricsConfig) -> Self {
        Self {
            config,
            text: String::from(
                "# HELP adx_environment_info Current Environment inventory by tenant, node and state.\n\
                 # TYPE adx_environment_info gauge\n",
            ),
            invalid_key: 0,
            size_limit: 0,
        }
    }

    pub(super) fn push(&mut self, stored: &StoredEnvironment) {
        let spec = &stored.spec;
        write!(
            self.text,
            r#"adx_environment_info{{environment_id="{}",node_id="{}",state="{}",tenant_id="{}""#,
            escape_label_value(&spec.id),
            escape_label_value(&stored.assignment.node_id),
            stored.metric_state(),
            escape_label_value(&spec.tenant_id),
        )
        .expect("writing to a String cannot fail");

        if self.config.export_environment_labels {
            let mut remaining = self.config.environment_labels_max_bytes;
            // The scheduling map already orders keys. Only charge complete fields.
            for (key, value) in &spec.scheduling.labels {
                if key.is_empty() || !key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
                    self.invalid_key += 1;
                    continue;
                }
                // Escaping can only grow the value. Skip impossible fits before allocating.
                let overhead = ",label_=\"\"".len() + key.len();
                if value.len() > MAX_VALUE_BYTES || overhead + value.len() > remaining {
                    self.size_limit += 1;
                    continue;
                }
                let escaped = escape_label_value(value);
                let bytes = overhead + escaped.len();
                if bytes > remaining {
                    self.size_limit += 1;
                    continue;
                }
                remaining -= bytes;
                write!(self.text, r#",label_{key}="{escaped}""#)
                    .expect("writing to a String cannot fail");
            }
        }
        self.text.push_str("} 1\n");
    }

    pub(super) fn finish(mut self) -> String {
        if self.config.export_environment_labels {
            self.text.push_str(
                "# HELP adx_environment_labels_dropped Environment labels omitted in this scrape by reason.\n\
                 # TYPE adx_environment_labels_dropped gauge\n",
            );
            for (reason, count) in [
                ("invalid_key", self.invalid_key),
                ("size_limit", self.size_limit),
            ] {
                writeln!(
                    self.text,
                    "adx_environment_labels_dropped{{reason=\"{reason}\"}} {count}"
                )
                .expect("writing to a String cannot fail");
            }
        }
        self.text
    }
}
