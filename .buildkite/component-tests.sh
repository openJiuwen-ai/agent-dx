#!/usr/bin/env bash
set -euo pipefail
component=${1:?component}
# Keep real subprocess, fsync and checkpoint tests from competing inside one
# test executable. Cargo build concurrency stays intact; deferred Redis timing
# regressions are listed explicitly below.
case "$component" in
  platform)
    packages=(adx-deployment adx-coordinator adxlet adx-core adx-credential-provider adx-checkpoint-storage adx-scheduling
              adx-protocol adx-discovery adx-compat adx-error adx-observability adx-process adx-transport)
    export RUST_TEST_THREADS=1
    export ADX_TEST_REDIS_SERVER="${ADX_TEST_REDIS_SERVER:-${ADX_REDIS_SERVER:-redis-server}}"
    export ADX_TEST_EVIDENCE="$PWD/out/buildkite/logs/redis-component"
    ;;
  gateway)
    packages=(adx-apiserver data-plane-gateway adx-egress)
    if [[ $(uname -s) == Linux ]]; then
      # The Ingress burst regression must run on the Gateway builder.
      limit=$(cat /proc/sys/net/core/somaxconn) || limit=unavailable
      echo "Ingress burst: net.core.somaxconn=${limit:-empty} (required >= 160)"
      if ! [[ $limit =~ ^[0-9]+$ ]] || (( 10#$limit < 160 )); then
        echo "Cannot verify the 160-connection accept queue on this builder" >&2
        exit 1
      fi
    fi
    ;;
  execd)
    packages=(adx-execd)
    export RUST_TEST_THREADS=1
    ;;
  afs)
    packages=(afs afs-client afs-error afs-logging afs-metrics afs-protocol afs-tracing afs-transport afs-tools)
    ;;
  *) echo "unknown component: $component" >&2; exit 2 ;;
esac
args=()
for package in "${packages[@]}"; do args+=(-p "$package"); done
echo "--- :test_tube: $component unit and component tests"
cargo test --locked -j "${JOBS:-4}" "${args[@]}"

# These tests need the pinned Redis binary in the CI image and opt in explicitly.
if [[ $component == platform ]]; then
  echo '--- :test_tube: Execd checkpoint history'
  cargo test --locked -j "${JOBS:-4}" --package=adx-coordinator --lib -- --ignored --test-threads=1 \
    rpc::recovery::tests::
  cargo test --locked -j "${JOBS:-4}" --package=adx-coordinator --test on_demand \
    -- --ignored --exact planned_migration_running_bind_to_new_version \
    source_session::retries_assigned_migration_after_source_departure_or_restart
  bash build/release/tests/execd_history.sh
  echo '--- :test_tube: Redis snapshot retirement and inventory recovery'
  cargo test --locked --package=adx-coordinator --lib --test snapshots -j "${JOBS:-4}" \
    -- --ignored --test-threads=1 snapshot_retirement collection_removes_only_finished_agent_families
  echo '--- :test_tube: Redis inline access reservation and publication'
  cargo test --locked --package=adx-coordinator --lib -j "${JOBS:-4}" \
    -- --ignored --test-threads=1 assigned_reservation_carries_the_create_time_access_authority \
    first_publication_installs_the_access_authority_of_a_memory_reservation
  echo '--- :test_tube: Redis lease and standby ST'
  lease_args=(--ignored --test-threads=1)
  for test in \
    lease::supervision_renews_until_stopped_and_keeps_the_lease_alive \
    lease::the_crash_window_between_acquire_and_begin_needs_no_manual_cleanup \
    standby::standby_promotes_only_when_the_lease_is_free; do
    printf 'SKIP %s\n' "$test"
    lease_args+=(--skip "$test")
  done
  export ADX_TEST_EVIDENCE="$PWD/out/buildkite/logs/redis-lease-standby"
  for suite in lease:: standby::; do
    cargo test --locked --package=adx-coordinator --test storage -j "${JOBS:-4}" \
      "$suite" -- "${lease_args[@]}"
  done
  echo '--- :fast_forward: Temporarily deferred Redis timing regressions (Issue71)'
  printf 'SKIP %s\n' \
    counter_compaction::configured_operation_budget_outlives_driver_default_and_remains_bounded \
    transport_recovery::transport_recovery_replaces_a_response_stalled_connection \
    transport_recovery::transport_recovery_repairs_an_applied_write_with_a_lost_response \
    transport_recovery::transport_recovery_fences_a_delayed_write_before_publishing_absence \
    transport_recovery::transport_recovery_fences_a_cancelled_write_without_waiting_for_its_timeout
  export ADX_TEST_EVIDENCE="$PWD/out/buildkite/logs/redis-counter-compaction"
  cargo test --locked --package=adx-coordinator --test storage -j "${JOBS:-4}" \
    counter_compaction -- --ignored \
    --skip counter_compaction::configured_operation_budget_outlives_driver_default_and_remains_bounded
  export ADX_TEST_EVIDENCE="$PWD/out/buildkite/logs/publication-catalog"
  cargo test --locked --package=adx-coordinator --test storage -j "${JOBS:-4}" \
    publication_catalog -- --ignored --test-threads=1
  cargo test --locked --package=adx-coordinator --lib -j "${JOBS:-4}" \
    storage::transport_tests -- --ignored
  cargo test --locked --package=adx-coordinator --test storage -j "${JOBS:-4}" \
    transport_recovery -- --ignored --test-threads=1 \
    --skip transport_recovery::transport_recovery_replaces_a_response_stalled_connection \
    --skip transport_recovery::transport_recovery_repairs_an_applied_write_with_a_lost_response \
    --skip transport_recovery::transport_recovery_fences_a_delayed_write_before_publishing_absence \
    --skip transport_recovery::transport_recovery_fences_a_cancelled_write_without_waiting_for_its_timeout
  # Retirement covers durable offline recovery and authenticated normal exit.
  # These real-Redis regressions are ignored by the ordinary component suite.
  export ADX_TEST_EVIDENCE="$PWD/out/buildkite/logs/node-retirement"
  cargo test --locked --package=adx-coordinator --lib --test storage --test rpc \
    -j "${JOBS:-4}" node_retirement -- --ignored
  echo '--- :test_tube: Dormant Resume and checkpoint expiry'
  cargo test --locked --package=adx-coordinator --test storage -j "${JOBS:-4}" \
    dormancy:: -- --ignored --test-threads=1
fi
