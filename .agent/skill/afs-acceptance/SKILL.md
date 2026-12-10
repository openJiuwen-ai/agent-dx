---
name: afs-acceptance
description: Plan and run ADX AFS acceptance for OwnerFs or DFS when a change needs real filesystem behavior, multiple roles, or validation of a fixed candidate. Select the test scope, qualify the environment, and collect evidence and cleanup results.
---

# AFS acceptance

Start with the [AFS test contract](../../../docs/testing/afs.md) and [ADX test strategy](../../../docs/testing/test-strategy.md). Select the smallest scope that exercises the changed behavior. Use [ADX build and test](../adx-build-test/SKILL.md) when build, lint, or unit coverage is sufficient.

## Choose the acceptance entry point

- Use the [component runner](../../../afs/tests/README.md) for real FUSE/bind, single Linux guest, and multi-role component cases. Use `local-basic` for the basic single-guest suite. Use the cluster suite that matches the selected cases and topology. Record whether roles are namespaces in one guest or separate guests.
- Use the [AFS E2E tools](../../../build/e2e/afs/README.md) and [ADX E2E guide](../../../build/e2e/README.md) for scenario-specific drivers, installation, or public SDK and deployment validation. For a fixed-package gate, use the documented path for that release and preserve the package identity.
- Use the [standard acceptance runner](../../../build/e2e/afs/acceptance/README.md) only for cases registered there. Running its scenarios requires a qualified Linux ARM64 root environment and an explicit run-specific `--lock`. The example lock describes the input shape. Check the [portability notes](../../../build/e2e/afs/acceptance/PORTABILITY.md) for the current Full qualification status.

## Qualify the inputs and run

1. Record the candidate source commit, any uncommitted source included in the build, enabled features, product binary or package hashes, and test source identity. For cases that use a Rust test ELF, provide the required same-architecture ELF and artifact identity manifest from the documented build procedure. Check the identity of the files that will actually run.
2. Use an isolated Linux environment that meets the selected case requirements. For component mount tests, read the runner's requirements for FUSE, mount namespaces, native storage, privileges, and free space. Supply the environment JSON and binary directory for this run. For multi-role tests, verify role identity, reachability, and isolation. Use fresh test paths, mounts, and output. Follow the environment owner's procedure when using a shared system.
3. Confirm the selected case IDs, run the environment check, and proceed only when it reports `READY`. Use the same selector and inputs for execution. The commands below illustrate the basic single-guest suite. Set `AFS_TEST_ENV` to the prepared environment JSON, `AFS_TEST_BINARIES` to the input directory, and `AFS_TEST_RESULTS` to a new absolute results directory before running them from the repository root.

```sh
python3 afs/tests/run.py list --suite local-basic
python3 afs/tests/run.py check-env --suite local-basic \
  --env "${AFS_TEST_ENV:?}" --binary-dir "${AFS_TEST_BINARIES:?}" &&
python3 afs/tests/run.py run --suite local-basic \
  --env "${AFS_TEST_ENV:?}" --binary-dir "${AFS_TEST_BINARIES:?}" \
  --work-root "${AFS_TEST_RESULTS:?}"
```

## Verify and close

- Check `result.json`, the selected cases, per-case assertions and logs, and `cleanup.json`. Report the topology, actual coverage, missing inputs or blocked cases, and cleanup status. `READY` covers the environment only. A targeted run covers the selected cases. A multi-namespace run covers the declared topology within a guest.
- Preserve the evidence needed to identify the candidate, reproduce the run, and inspect the original failure. Keep environment files, private keys, and large results outside version control. If a performance comparison is in scope, fix the workload, cache state, durability and replication semantics, and timing boundaries before comparing results.
- Verify that the run's processes and mounts are gone before removing its temporary data and returning any shared environment. If cleanup cannot be confirmed, report the remaining resources and preserve this run's evidence for follow-up.
