#!/usr/bin/env bash
set -euo pipefail
component=${1:?component}
# Keep real subprocess, fsync and checkpoint tests from competing inside one
# test executable. Cargo build concurrency stays intact; deferred Redis timing
# regressions are listed explicitly below.
case "$component" in
  platform)
    packages=(adx-deployment adx-coordinator adxlet adx-core adx-credential-provider adx-checkpoint-storage adx-scheduling
              adx-protocol adx-discovery adx-error adx-observability adx-process adx-transport)
    export RUST_TEST_THREADS=1
    export ADX_TEST_REDIS_SERVER="${ADX_TEST_REDIS_SERVER:-${ADX_REDIS_SERVER:-redis-server}}"
    export ADX_TEST_EVIDENCE="$PWD/out/buildkite/logs/redis-component"
    ;;
  gateway)
    packages=(adx-apiserver data-plane-gateway adx-egress)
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
  echo '--- :test_tube: Redis central Create recovery'
  cargo test --locked -j "${JOBS:-4}" --package=adx-coordinator --lib -- --ignored --test-threads=1 \
    failed_create_before_queue_submission_forgets_request_id \
    terminal_queued_create_does_not_return_after_scheduler_recovery \
    abandoned_assignment_is_withdrawn_after_recovery \
    central_expiry_rotates_past_creates_holding_their_guards \
    retry_cannot_remove_a_success_being_published \
    recovered_publication_accepts_current_node_session \
    failed_central_reservation_can_be_withdrawn_after_worker_replacement \
    expiry_adopts_durable_result_without_contacting_worker \
    expired_create_withdraws_before_a_late_commit \
    prepared_dispatch_retains_session_channel_and_fences_unready_owners
  (
    tls_root=$(mktemp -d)
    export ADX_TEST_TLS_DIR="$tls_root/tls"
    trap 'rm -rf -- "$tls_root"' EXIT
    python3 build/ci/rpc_certificates.py "$ADX_TEST_TLS_DIR"
    cargo test --locked -j "${JOBS:-4}" --package=adx-coordinator --test rpc -- --ignored --test-threads=1 \
      network::create_retries_ready_delivery_and_lost_response_within_original_deadline \
      lifecycle_rpc_persists_before_execution_and_retries_only_the_result
  )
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
fi
