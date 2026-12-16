use super::super::observability_load_tests::environment;
use super::Inventory;
use crate::metrics::EnvironmentMetricsConfig;

fn enabled() -> EnvironmentMetricsConfig {
    EnvironmentMetricsConfig {
        export_environment_labels: true,
        ..Default::default()
    }
}

#[test]
fn inventory_separates_platform_identity_and_label_keys() {
    let mut env = environment(0);
    env.spec.scheduling.labels = [
        ("tenant_id".into(), "fake".into()),
        ("state".into(), "custom".into()),
        ("Job_id".into(), "a\"b\\c\nd".into()),
        ("123".into(), "digits".into()),
        ("job-id".into(), "bad".into()),
        ("job.id".into(), "bad".into()),
        ("中文".into(), "bad".into()),
        ("".into(), "bad".into()),
    ]
    .into();
    let mut inventory = Inventory::new(Default::default());
    inventory.push(&env);
    let fixed = r#"adx_environment_info{environment_id="bench-000000",node_id="node-0",state="Reserved",tenant_id="tenant""#;
    let text = inventory.finish();
    assert!(text.ends_with(&format!("{fixed}}} 1\n")));
    assert!(!text.contains("adx_environment_labels_dropped"));

    let mut inventory = Inventory::new(enabled());
    inventory.push(&env);
    let labels = r#",label_123="digits",label_Job_id="a\"b\\c\nd",label_state="custom",label_tenant_id="fake""#;
    let text = inventory.finish();
    assert!(text.contains(&format!("{fixed}{labels}}} 1\n")), "{text}");
    assert!(text.contains("adx_environment_labels_dropped{reason=\"invalid_key\"} 4\n"));
    assert!(text.contains("adx_environment_labels_dropped{reason=\"size_limit\"} 0\n"));
}

#[test]
fn inventory_counts_raw_value_bytes_and_escaped_field_bytes_per_environment() {
    let mut env = environment(1);
    // Each one-letter key costs 11 bytes plus the escaped value.
    env.spec.scheduling.labels = [
        ("a".into(), "界".repeat(43)),        // 129 raw bytes: skipped
        ("b".into(), "界".repeat(42) + "ab"), // 128 + 11
        ("c".into(), "x".repeat(128)),        // 128 + 11
        ("d".into(), "x".repeat(128)),        // 128 + 11
        ("e".into(), "\"".repeat(42) + "a"),  // 85 + 11: total 513, skip
        ("f".into(), "\n".repeat(42)),        // 84 + 11: exactly 512
        ("g".into(), "x".into()),
    ]
    .into();
    let mut inventory = Inventory::new(enabled());
    inventory.push(&env);
    env.spec.tenant_id = "other".into();
    env.spec.id = "second".into();
    inventory.push(&env);
    let text = inventory.finish();
    assert_eq!(text.matches("label_f=").count(), 2);
    for row in text
        .lines()
        .filter(|line| line.starts_with("adx_environment_info{"))
    {
        let (_, suffix) = row.split_once(",label_b=").unwrap();
        assert_eq!(
            suffix.strip_suffix("} 1").unwrap().len() + ",label_b=".len(),
            512
        );
    }
    for omitted in ["label_a=", "label_e=", "label_g="] {
        assert!(!text.contains(omitted));
    }
    assert!(text.contains("adx_environment_labels_dropped{reason=\"size_limit\"} 6\n"));
}

#[test]
fn inventory_respects_key_order_and_skips_fields_that_do_not_fit() {
    let mut env = environment(2);
    env.spec.scheduling.labels = [
        ("a".into(), "1234".into()),
        ("b".into(), "123".into()),
        ("c".into(), "x".into()),
    ]
    .into();
    let mut inventory = Inventory::new(EnvironmentMetricsConfig {
        environment_labels_max_bytes: 27,
        ..enabled()
    });
    inventory.push(&env);
    let text = inventory.finish();
    assert!(text.contains(r#",label_a="1234",label_c="x"} 1"#));
    assert!(text.contains("adx_environment_labels_dropped{reason=\"size_limit\"} 1\n"));
}
