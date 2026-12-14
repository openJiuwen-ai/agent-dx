use adx_agent_core::alias::{AliasConfig, VersionWeight};

fn config(weights: &[(&str, u64)]) -> AliasConfig {
    AliasConfig {
        rules: Vec::new(),
        tenant: "tenant".into(),
        template: "agent".into(),
        alias: "production".into(),
        seed: "stable".into(),
        versions: weights
            .iter()
            .map(|(version, weight)| VersionWeight {
                version: (*version).into(),
                weight: *weight,
            })
            .collect(),
    }
}

#[test]
fn relative_weights_are_scale_and_order_independent() {
    let a = config(&[("1", 1), ("2", 3)]);
    let b = config(&[("2", 30), ("1", 10)]);
    for id in 0..1000 {
        let id = id.to_string();
        assert_eq!(a.select(&id).unwrap(), b.select(&id).unwrap());
    }
}

#[test]
fn expanding_second_version_keeps_previously_selected_bindings() {
    let before = config(&[("1", 95), ("2", 5)]);
    let after = config(&[("1", 9), ("2", 1)]);
    for id in 0..1000 {
        let id = id.to_string();
        if before.select(&id).unwrap() == "2" {
            assert_eq!(after.select(&id).unwrap(), "2");
        }
    }
}

#[test]
fn zero_weights_never_select_and_invalid_distributions_are_rejected() {
    let only = config(&[("1", 0), ("2", 7)]);
    for id in 0..100 {
        assert_eq!(only.select(&id.to_string()).unwrap(), "2");
    }
    for invalid in [
        config(&[]),
        config(&[("1", 0)]),
        config(&[("1", 1), ("1", 2)]),
        config(&[("1", u64::MAX), ("2", 1)]),
    ] {
        assert!(invalid.validate().is_err());
        assert!(invalid.select("binding").is_err());
    }
}

#[test]
fn selection_has_fixed_utf8_test_vectors() {
    let config = config(&[("1", 1), ("2", 3)]);
    for (id, version, bucket) in [
        ("0", "2", 252),
        ("1", "1", 38),
        ("2", "1", 139),
        ("workspace", "1", 99),
        ("用户A", "2", 763),
    ] {
        assert_eq!(config.bucket(id), bucket);
        assert_eq!(config.select(id).unwrap(), version);
    }
}

#[test]
fn aliases_and_published_versions_have_disjoint_namespaces() {
    let mut named = config(&[("1", 1)]);
    named.alias = "12".into();
    assert!(named.validate().is_err());
    for version in ["v1-workspace", "0", "01", "18446744073709551616"] {
        assert!(config(&[(version, 1)]).validate().is_err());
    }
    let a = config(&[("2", 1), ("10", 3)]);
    let b = config(&[("10", 30), ("2", 10)]);
    for id in 0..100 {
        assert_eq!(
            a.select(&id.to_string()).unwrap(),
            b.select(&id.to_string()).unwrap()
        );
    }
}

#[test]
fn targeted_rollout_precedes_weights_and_preserves_first_match() {
    let mut json = serde_json::to_value(config(&[("1", 1), ("2", 0)])).unwrap();
    json["rules"] = serde_json::json!([
        {"pattern":"^internal-admin$","version":"1"},
        {"pattern":"^(alice|bob|a\\.b)$","version":"2"},
        {"pattern":"^internal-.*$","version":"2"}
    ]);
    let policy: AliasConfig = serde_json::from_value(json).unwrap();
    for id in ["alice", "bob", "a.b", "internal-", "internal-用户"] {
        assert_eq!(policy.select(id).unwrap(), "2");
    }
    for id in ["internal-admin", "axb", "Alice", "other"] {
        assert_eq!(policy.select(id).unwrap(), "1");
    }
}

#[test]
fn rules_are_bounded_anchored_literals_only() {
    use adx_agent_core::alias::Rule;
    let mut policy = config(&[("1", 1)]);
    let rule = |pattern: &str| Rule {
        pattern: pattern.into(),
        version: "1".into(),
    };
    for invalid in [
        "alice",
        "^.*$",
        "^a.$",
        "^(a)$",
        "^(a|)$",
        "^[a]$",
        "^a+$",
        r"^\d$",
        "^(a|(b|c))$",
        "^$",
        "^x.*y$",
    ] {
        policy.rules = vec![rule(invalid)];
        assert!(policy.validate().is_err(), "{invalid}");
    }
    policy.rules = vec![rule("^ok$"); 100];
    policy.validate().unwrap();
    policy.rules.push(rule("^x$"));
    assert!(policy.validate().is_err());
    policy.rules = vec![Rule {
        pattern: "^ok$".into(),
        version: "99".into(),
    }];
    assert!(policy.validate().is_err());
}

#[test]
fn rounded_table_and_incremental_plan_share_bucket_boundaries() {
    use adx_agent_core::alias::{Rule, RuleChange};
    let a = config(&[("1", 90), ("2", 10)]).compile().unwrap();
    let b = config(&[("1", 88), ("2", 12)]).compile().unwrap();
    assert_eq!(
        a.changed_buckets(&b).collect::<Vec<_>>(),
        (880..900).collect::<Vec<_>>()
    );
    for (left, right, end) in [
        (1, 2, 333),
        (1, 1999, 1),
        (1999, 1, 1000),
        (u64::MAX - 1, 1, 1000),
    ] {
        let c = config(&[("1", left), ("2", right)]).compile().unwrap();
        assert_eq!(
            (0..1000)
                .filter(|i| c.bucket_version(*i) == Some("1"))
                .count(),
            end
        );
    }
    let mut c = config(&[("1", 90), ("2", 10)]);
    c.rules.push(Rule {
        pattern: "^team-.*$".into(),
        version: "2".into(),
    });
    let old = c.compile().unwrap();
    c.rules.insert(
        0,
        Rule {
            pattern: "^team-bob$".into(),
            version: "1".into(),
        },
    );
    let next = c.compile().unwrap();
    assert_eq!(
        old.rule_changes(&next),
        vec![RuleChange::Id("team-bob".into())]
    );
    assert_eq!(next.rule_changes(&old), old.rule_changes(&next));
}

#[test]
fn compiled_and_single_selections_agree_for_utf8_and_rounding() {
    let mut policy = config(&[("10", 2), ("2", 1), ("3", 0)]);
    policy.rules.push(adx_agent_core::alias::Rule {
        pattern: r"^项目\.表.*$".into(),
        version: "3".into(),
    });
    let compiled = policy.compile().unwrap();
    for id in (0..3000)
        .map(|i| i.to_string())
        .chain(["项目.表".into(), "项目.表一".into()])
    {
        assert_eq!(compiled.selection(&id).0, policy.select(&id).unwrap());
    }
}

#[test]
fn changed_intervals_cover_only_different_winning_targets() {
    use adx_agent_core::alias::{Rule, RuleChange};
    let mut policy = config(&[("1", 1), ("2", 1)]);
    let rule = |pattern: &str, version: &str| Rule {
        pattern: pattern.into(),
        version: version.into(),
    };
    policy.rules = vec![
        rule("^(用户a|用户b)$", "1"),
        rule("^用户.*$", "2"),
        rule(r#"^a"b.*$"#, "1"),
    ];
    let before = policy.compile().unwrap();
    policy.rules = vec![
        rule("^用户b.*$", "1"),
        rule("^用户.*$", "2"),
        rule(r#"^a"bc$"#, "1"),
    ];
    let after = policy.compile().unwrap();
    let changes = before.rule_changes(&after);
    for id in [
        "用户",
        "用户a",
        "用户b",
        "用户bb",
        "用户abc",
        "用户c",
        r#"a"b"#,
        r#"a"bc"#,
        r#"a"bcd"#,
        "unknown",
    ] {
        let key = format!(
            "binding:{}",
            adx_agent_core::encode_key(&["tenant", "agent", "alias", "production", id])
        );
        let covered = changes
            .iter()
            .filter(|c| match c {
                RuleChange::Id(value) => id == value,
                RuleChange::Range(a, b) => a <= &key && &key < b,
            })
            .count();
        let winner = |c: &adx_agent_core::alias::CompiledAlias| {
            let (version, rule) = c.selection(id);
            rule.map(|_| version.to_owned())
        };
        assert_eq!(
            covered,
            usize::from(winner(&before) != winner(&after)),
            "{id}"
        );
    }
}

#[test]
fn alias_rule_limits_count_utf8_bytes_and_all_explicit_ids() {
    use adx_agent_core::alias::Rule;
    let mut policy = config(&[("1", 1)]);
    let rule = |pattern: String| Rule {
        pattern,
        version: "1".into(),
    };
    // Eight literals, seven separators and four bytes of anchors/grouping.
    let mut items: Vec<_> = (0..8).map(|n| format!("{n}{}", "x".repeat(510))).collect();
    items[0] = format!("用{}", "x".repeat(505));
    let pattern = format!("^({})$", items.join("|"));
    assert_eq!(pattern.len(), 4096);
    policy.rules = vec![rule(pattern)];
    policy.compile().unwrap();
    items[0].push('x');
    policy.rules = vec![rule(format!("^({})$", items.join("|")))];
    assert!(policy.validate().is_err());
    policy.rules = (0..4)
        .map(|chunk| {
            let ids = (0..512)
                .map(|n| (chunk * 512 + n).to_string())
                .collect::<Vec<_>>();
            rule(format!("^({})$", ids.join("|")))
        })
        .collect();
    policy.rules.push(rule("^internal-.*$".into()));
    policy.compile().unwrap();
    let last = policy.rules[3].pattern.clone();
    policy.rules[3].pattern = last.replace(")$", "|other)$");
    assert!(policy.validate().is_err());
    policy.rules[3].pattern = last;
    policy.rules.push(rule("^other$".into()));
    assert!(policy.compile().is_err());
    assert!(policy.select("other").is_err());
}

#[test]
fn duplicate_alternatives_are_rejected_after_unescaping() {
    let mut policy = config(&[("1", 1)]);
    for pattern in ["^(alice|alice)$", "^(a|a|b)$", r"^(a\|b|x|a\|b)$"] {
        policy.rules = vec![adx_agent_core::alias::Rule {
            pattern: pattern.into(),
            version: "1".into(),
        }];
        assert!(policy.validate().is_err(), "{pattern}");
    }
}
