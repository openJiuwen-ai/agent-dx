//! Runs the real bridge with fake CANN and Fabric provider entrypoints and official SDK headers.
#![cfg(feature = "hixl")]

use std::{fs, path::PathBuf, process::Command};

fn sdk_path() -> PathBuf {
    let configured = PathBuf::from(std::env::var_os("ADX_CANN_PATH").expect("set ADX_CANN_PATH"));
    let target = configured.join(format!("{}-linux", std::env::consts::ARCH));
    if target.join("include").is_dir() {
        target
    } else {
        configured
    }
}

#[test]
#[ignore = "requires the CANN SDK headers and a Linux C++ compiler"]
fn probe_reports_package_versions_independently_of_optional_capabilities() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let scratch = tempfile::tempdir().unwrap();
    let executable = scratch.path().join("hixl-capabilities-test");
    let include = sdk_path().join("include");
    for flag in [
        None,
        Some("-DAFS_TEST_NO_OPTIONAL_SYMBOLS"),
        Some("-DAFS_TEST_NO_REGISTER_SYMBOL"),
        Some("-DAFS_TEST_NO_CAPABILITY_SYMBOL"),
    ] {
        let mut build = Command::new(std::env::var_os("CXX").unwrap_or_else(|| "c++".into()));
        build.args(["-std=c++17", "-Wall", "-Wextra", "-Werror", "-rdynamic"]);
        build.arg("-isystem").arg(&include).args(flag);
        let output = build
            .arg(root.join("tests/native/hixl_capabilities_test.cc"))
            .args(["-ldl", "-o"])
            .arg(&executable)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(Command::new(&executable).status().unwrap().success());
    }
}

#[test]
#[ignore = "requires the CANN SDK headers and C++ compiler"]
fn bridge_enforces_device_roce_direction_and_uncertain_submission_retention() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let sdk = sdk_path();
    let scratch = tempfile::tempdir().unwrap();
    let executable = scratch.path().join("hixl-bridge-test");
    let compiler = std::env::var_os("CXX").unwrap_or_else(|| "c++".into());
    let mut build = Command::new(compiler);
    build
        .arg("-std=c++17")
        .arg("-DAFS_HIXL_TEST_FAULT_INJECTION")
        .arg("-fno-builtin-memset")
        .arg("-Wl,--wrap=posix_memalign,--wrap=free,--wrap=memset")
        .arg(format!("-I{}", sdk.join("include").display()))
        // The fixture supplies Provider member definitions for this executable.
        .arg(root.join("tests/native/hixl_bridge_test.cc"))
        .arg(root.join("native/hixl.cc"))
        .arg(root.join("native/hixl_numa.cc"));
    for directory in [
        sdk.join("lib64"),
        sdk.join("devlib/linux").join(std::env::consts::ARCH),
        sdk.join("devlib/device"),
    ] {
        if directory.is_dir() {
            build
                .arg(format!("-L{}", directory.display()))
                .arg(format!("-Wl,-rpath-link,{}", directory.display()));
        }
    }
    let output = build
        .args(["-lgraph", "-lmetadef", "-ldl"])
        .arg("-o")
        .arg(&executable)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "native fake-boundary compile failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let run = |scenario: &str| {
        let output = Command::new(&executable).arg(scenario).output().unwrap();
        assert!(
            output.status.success(),
            "{scenario}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        output.stderr
    };
    for scenario in [
        "sdk-missing-init-unsupported",
        "sdk-missing-init-failed",
        "sdk-missing-with-old-runtime",
    ] {
        let stderr = run(scenario);
        let log = String::from_utf8_lossy(&stderr);
        for package in ["runtime", "hixl"] {
            let expected =
                usize::from(package == "hixl" || scenario != "sdk-missing-with-old-runtime");
            let warning =
                format!("AFS_HIXL_VERSION warning: device=3 package={package} version unavailable");
            assert_eq!(log.matches(&warning).count(), expected, "{scenario}: {log}");
        }
    }
    for case in [
        "listen-port",
        "invalid-listen-port",
        "completed",
        "timeout",
        "failed",
        "exception",
        "pre-submit-invalid",
        "pre-dispatch-bad-alloc",
        "pre-dispatch-deadline",
        "pinned-read",
        "batch-100mib",
        "write-success",
        "write-failed",
        "write-exception",
        "write-timeout",
    ] {
        for transport in ["roce", "hccs"] {
            run(&format!("{transport}-{case}"));
        }
    }
    for transport in ["roce-pool", "hccs"] {
        for case in ["completed", "write-success", "export-alloc"] {
            run(&format!("{transport}-shared-{case}"));
        }
    }
    for scenario in [
        "auto-invalid",
        "auto-unknown",
        "auto-a2",
        "auto-a2-reply",
        "auto-a3",
        "auto-a3-reply",
        "auto-a5",
        "auto-a5-lcr",
        "auto-a5-lcr-initialize",
        "auto-a5-lcr-known-package",
        "auto-a5-lcr-unverified",
        "auto-a5-lcr-other-driver",
        "auto-a5-lcr-other-runtime",
        "auto-a5-lcr-no-cs",
        "auto-a5-lcr-unknown-cs",
        "auto-a5-lcr-conflict",
        "auto-a5-lcr-unknown-driver",
        "auto-a5-lcr-unknown-runtime",
        "auto-a5-lcr-other-soc",
        "auto-a2-lcr",
        "auto-a3-lcr",
        "ub-lcr",
        "ub-lcr-p2p",
        "ub-lcr-net",
        "auto-a5-reply",
        "auto-a5-conflict",
        "auto-a5-domain",
        "auto-a5-reply-rollback",
        "auto-a5-register",
        "auto-a5-initialize",
        "auto-a3-initialize",
        "sdk-floor",
        "sdk-floor-cleanup-failure",
        "reply-sdk-floor",
        "reply-legacy",
        "reply-invalid",
        "reply-ub",
        "reply-ub-2m",
        "reply-ub-4m",
        "reply-roce-4m",
        "reply-roce",
        "reply-roce-alloc",
        "reply-export-alloc",
        "reply-register",
        "reply-deregister",
        "ub-invalid",
        "ub-unknown-domain",
        "ub-negative-domain",
        "ub-overflow-domain",
        "ub-initialize",
        "ub-net",
        "ub-p2p",
        "ub-register",
        "ub-connect-timeout",
        "ub-group-direct",
        "ub-group-shared",
        "ub-group-rollback",
        "ub-roundtrip",
        "ub-read-timeout",
        "ub-async-read-timeout",
        "ub-async-completed",
        "roce-async-read-timeout",
        "fabric-async",
        "fabric-async-submit-error",
        "fabric-async-submit-exception",
        "fabric-async-submit-timeout",
        "fabric-async-poll-error",
        "fabric-async-poll-exception",
        "fabric-async-transfer-failed",
        "fabric-async-sdk-timeout",
        "fabric-async-waiting-timeout",
        "ub-write-timeout",
        "ub-disconnect",
        "ub-disconnect-throw",
        "ub-disconnect-missing",
        "ub-deregister",
        "ub-allocate",
        "ub-null-handle",
        "roce",
        "roce-max-listen-port",
        "roce-unknown-cs",
        "roce-cs-zero",
        "roce-cs-zero-init-unsupported",
        "roce-initialize-failure",
        "roce-connect-failure",
        "roce-pool-initialize-failure",
        "roce-pool-connect-failure",
        "roce-pool-completed",
        "roce-pool-listen-port",
        "roce-pool-timeout",
        "roce-pool-write-success",
        "roce-pool-write-timeout",
        "roce-pool-write-exception",
        "roce-pool-missing-intra",
        "roce-pool-missing-inter",
        "roce-pool-pcie-conflict",
        "roce-pool-hccs-conflict",
        "roce-pool-partial",
        "hccs-direct",
        "hccs-partial-pool",
        "startup-cleanup-failed",
        "startup-acl-1",
        "startup-acl-2",
        "startup-acl-3",
        "startup-acl-4",
        "startup-acl-5",
        "startup-acl-6",
        "startup-acl-zero-cleanup",
        "shared-acl-second-failed",
        "shared-acl-device-leases",
        "shared-acl-same-device-leases",
        "external-acl-init",
        "acl-reset-retry",
        "acl-finalize-retry",
        "hccs-invalid-pool",
        "hccs-unsupported-soc",
        "hccs-null-soc",
        "hccs-roce-conflict",
        "hccs-inter-roce-conflict",
        "hccs-unknown-domain",
        "hccs-negative-domain",
        "reserve-export",
        "roce-default-slot-count",
        "fabric-capacity",
        "fabric-invalid-pool",
        "fabric-listen-port",
        "fabric-sdk-tuning",
        "fabric-backport",
        "fabric-vmm-backport",
        "fabric-unknown-versions",
        "fabric-sdk-partial",
        "fabric-sdk-invalid",
        "roce-rejects-fabric-sdk-options",
        "fabric-unsupported-soc",
        "fabric-unknown-domain",
        "fabric-provider-unavailable",
        "fabric-register-null-adxl-90",
        "fabric-register-null-adxl-unknown",
        "fabric-register-null-adxl-91",
        "fabric-start-quarantine",
        "fabric-register-timeout",
        "fabric-initialize-timeout",
        "fabric-connect-timeout",
        "fabric-connect-failure",
        "fabric-connect-exception",
        "fabric-pinned-drain",
        "fabric-deregister-retry",
        "fabric-disconnect-timeout",
        "fabric-peer-already-disconnected",
        "fabric-deregister-timeout",
        "fabric-free-retry",
        "fabric-free-exception",
        "fabric-free-unknown",
        "fabric-write-timeout",
        "roce-host-pool-limit",
        "large-host-pool-alloc-failure",
        "hccs-large-host-pool-alloc-failure",
        "hccs-host-slot-pool-limit",
    ] {
        run(scenario);
    }

    const PCI_KNOWN: &[(&str, &str)] = &[("0001:3a:0b.2", "3\n")];
    const PCI_UNKNOWN: &[(&str, &str)] = &[("0001:3a:0b.2", "-1\n")];
    const PCI_AMBIGUOUS: &[(&str, &str)] = &[("0000:3a:0b.2", "3\n"), ("0001:3a:0b.2", "4\n")];
    let mut failures = Vec::new();
    for (scenario, affinity_case) in [
        ("fabric-completed", "bind"),
        ("fabric-partial-allocate", "bind"),
        ("fabric-partial-register", "bind"),
        ("fabric-allocate-exception", "bind"),
        ("fabric-register-exception", "bind"),
        ("fabric-completed", "no-overlap"),
        ("fabric-completed", "unknown-pci"),
        ("fabric-completed", "unknown-cpu"),
        ("fabric-completed", "query-rejected"),
        ("fabric-completed", "set-rejected"),
        ("fabric-completed", "restore-rejected"),
        ("fabric-register-null-vmm", "vmm"),
    ] {
        let topology = scratch.path().join(format!("{scenario}-{affinity_case}"));
        let pci_root = topology.join("pci");
        let cpu_root = topology.join("cpu");
        let pci_devices = if affinity_case == "unknown-pci" {
            PCI_UNKNOWN
        } else {
            PCI_KNOWN
        };
        for (bdf, node) in pci_devices {
            let device = pci_root.join(bdf);
            fs::create_dir_all(&device).unwrap();
            fs::write(device.join("numa_node"), node).unwrap();
        }
        // 321 is on the device node but excluded by the owner mask.
        for (cpu, node) in [(320, 3), (321, 3), (324, 3), (359, 4)] {
            let cpu_dir = cpu_root.join(format!("cpu{cpu}"));
            fs::create_dir_all(&cpu_dir).unwrap();
            if affinity_case != "unknown-cpu" || node != 3 {
                fs::create_dir(cpu_dir.join(format!("node{node}"))).unwrap();
            }
        }
        let allowed: &[&str] = match affinity_case {
            "no-overlap" => &["359"],
            _ => &["320", "324", "359"],
        };
        let output = Command::new(&executable)
            .arg(scenario)
            .arg(pci_root)
            .arg(cpu_root)
            .arg(affinity_case)
            .args(allowed)
            .output()
            .unwrap();
        if !output.status.success() {
            failures.push(format!(
                "{scenario}/{affinity_case}: {}\n{}",
                output.status,
                String::from_utf8_lossy(&output.stderr)
            ));
        }
    }

    let worker = ("worker_cpu", 4, "preferred");
    let pci = ("pci", 3, "preferred");
    let unknown = ("unknown", -1, "inherited");
    for (scenario, pci_devices, (source, node, policy)) in [
        ("numa-worker", PCI_UNKNOWN, worker),
        ("numa-roce", PCI_KNOWN, pci),
        ("numa-relay", PCI_KNOWN, pci),
        ("numa-ambiguous", PCI_AMBIGUOUS, unknown),
        ("numa-unknown", PCI_UNKNOWN, unknown),
        ("numa-worker-multi", PCI_UNKNOWN, unknown),
        ("numa-worker-partial", PCI_UNKNOWN, unknown),
        ("numa-worker-ambiguous", PCI_UNKNOWN, unknown),
        ("numa-worker-empty", PCI_UNKNOWN, unknown),
        ("numa-worker-failed", PCI_UNKNOWN, unknown),
        (
            "numa-worker-non-default",
            PCI_UNKNOWN,
            ("worker_cpu", 4, "inherited"),
        ),
        ("numa-non-default", PCI_KNOWN, ("pci", 3, "inherited")),
        ("numa-set-rejected", PCI_KNOWN, ("pci", 3, "inherited")),
        ("numa-alloc-failure", PCI_KNOWN, pci),
    ] {
        let topology = scratch.path().join(scenario);
        let pci_root = topology.join("pci");
        let cpu_root = topology.join("cpu");
        fs::create_dir_all(&cpu_root).unwrap();
        for (bdf, node) in pci_devices {
            let device = pci_root.join(bdf);
            fs::create_dir_all(&device).unwrap();
            fs::write(device.join("numa_node"), node).unwrap();
        }

        let mut run = Command::new(&executable);
        run.arg(scenario).arg(pci_root).arg(&cpu_root);
        if matches!(
            scenario,
            "numa-ambiguous" | "numa-unknown" | "numa-worker-failed"
        ) {
            run.arg("failure");
        } else {
            run.arg("mask");
            if scenario != "numa-worker-empty" {
                // Reproduce the worker's CPU 320–359 affinity, with node 4
                // even when a known PCI device resolves to node 3.
                let linked_node = topology.join("node4");
                fs::create_dir(&linked_node).unwrap();
                for cpu in 320..=359 {
                    run.arg(cpu.to_string());
                    let cpu_dir = cpu_root.join(format!("cpu{cpu}"));
                    fs::create_dir(&cpu_dir).unwrap();
                    match (scenario, cpu) {
                        ("numa-worker-partial", 359) => {}
                        ("numa-worker-multi", 359) => {
                            fs::create_dir(cpu_dir.join("node5")).unwrap()
                        }
                        ("numa-worker-ambiguous", 359) => {
                            fs::create_dir(cpu_dir.join("node4")).unwrap();
                            fs::create_dir(cpu_dir.join("node5")).unwrap();
                        }
                        (_, 320) => {
                            std::os::unix::fs::symlink(&linked_node, cpu_dir.join("node4")).unwrap()
                        }
                        _ => fs::create_dir(cpu_dir.join("node4")).unwrap(),
                    }
                }
            }
        }

        let output = run.output().unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        if !output.status.success() {
            failures.push(format!("{scenario}: {}\n{stderr}", output.status));
            continue;
        }
        let expected = [
            "device=2".to_owned(),
            format!("source={source}"),
            format!("node={node}"),
            format!("policy={policy}"),
        ];
        if !stderr.lines().any(|line| {
            line.starts_with("AFS_HIXL_NUMA ")
                && expected
                    .iter()
                    .all(|field| line.split_ascii_whitespace().any(|actual| actual == field))
        }) {
            failures.push(format!(
                "{scenario}: expected startup log with {expected:?}\n{stderr}"
            ));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
