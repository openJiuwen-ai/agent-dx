use super::super::observability_load_tests::environment;
use super::{EnvironmentMetricsConfig, Inventory};

fn enabled_inventory() -> Inventory {
    Inventory::new(EnvironmentMetricsConfig {
        export_environment_labels: true,
        ..Default::default()
    })
}

#[test]
fn inventory_separates_platform_identity_and_label_keys() {
    let mut env = environment(0);
    env.spec.scheduling.labels = [
        ("tenant_id".into(), "fake".into()),
        ("Job_id".into(), "a\"b\\c\nd".into()),
        ("123".into(), "digits".into()),
        ("job-id".into(), "bad".into()),
        ("job.id".into(), "bad".into()),
        ("中文".into(), "bad".into()),
        ("".into(), "bad".into()),
    ]
    .into();
    let mut inventory = enabled_inventory();
    inventory.push(&env);
    let text = inventory.finish();
    assert!(text.contains(r#",tenant_id="tenant",label_123="digits",label_Job_id="a\"b\\c\nd",label_tenant_id="fake"} 1"#));
    assert!(text.contains("adx_environment_labels_dropped{reason=\"invalid_key\"} 4\n"));
}

#[test]
fn inventory_counts_raw_values_and_escaped_fields_per_environment() {
    let mut env = environment(1);
    // A one-letter key adds 11 bytes. After b, c and d only 95 bytes remain.
    env.spec.scheduling.labels = [
        ("a".into(), "界".repeat(43)),        // 129 raw bytes: skip
        ("b".into(), "界".repeat(42) + "ab"), // 128 raw bytes: accept
        ("c".into(), "x".repeat(128)),
        ("d".into(), "x".repeat(128)),
        ("e".into(), "\"".repeat(42) + "a"), // 96 escaped bytes: skip
        ("f".into(), "\n".repeat(42)),       // 95 escaped bytes: exact fit
        ("g".into(), "\"".repeat(64)),       // no budget left
        ("h-".into(), "invalid".into()),
    ]
    .into();
    let mut inventory = enabled_inventory();
    for id in ["first", "second"] {
        env.spec.id = id.into();
        inventory.push(&env);
    }
    let text = inventory.finish();
    for label in ["label_b=", "label_c=", "label_d=", "label_f="] {
        assert_eq!(text.matches(label).count(), 2, "{label}");
    }
    for label in ["label_a=", "label_e=", "label_g="] {
        assert!(!text.contains(label), "{label}");
    }
    assert!(text.contains("adx_environment_labels_dropped{reason=\"size_limit\"} 6\n"));
    assert!(text.contains("adx_environment_labels_dropped{reason=\"invalid_key\"} 2\n"));
}
