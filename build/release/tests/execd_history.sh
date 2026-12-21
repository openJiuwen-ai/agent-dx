#!/usr/bin/env bash
# Run in a disposable Linux test container from the repository root.
set -euo pipefail
[[ $(id -u) == 0 && $(uname -s) == Linux ]]
ADX_EXECD_FIXTURE=$(mktemp -d)
export ADX_EXECD_FIXTURE
trap 'rm -rf "$ADX_EXECD_FIXTURE"' EXIT
(
cd "$ADX_EXECD_FIXTURE"
for id in A B C; do
 input=ADX_TEST_EXECD_$id
 if [[ $id == A && -z ${!input:-} ]]; then input=ADX_TEST_EXECD; fi
 if [[ -n ${!input:-} ]]; then
   cp "${!input}" "$id.elf"
 else
   cp /bin/true "$id.elf"
   echo "$id" >> "$id.elf"
 fi
 digest=$(sha256sum "$id.elf" | cut -d' ' -f1)
 mkdir -p "$id/execd/$digest/usr/local/bin"
 printf '%s %s\n' "$id" "$digest"
 printf %s "$digest" > "$id/digest"
 cp "$id.elf" "$id/execd/$digest/usr/local/bin/adx-execd"
 chmod -R 555 "$id/execd/$digest"
done
)
cargo test --locked --offline -j "${JOBS:-2}" -p adxlet --lib execd_history::tests::cold_restore_and_recapture -- --ignored --exact
cargo test --locked --offline -j "${JOBS:-2}" -p adxlet --lib sandboxd::recovery::tests::recovery_requires_the_pinned_envd_binary -- --ignored --exact
cargo test --locked --offline -j "${JOBS:-2}" -p adxlet --test sandboxd_rpc historical_execd_survives_restore_recapture_and_restart -- --ignored --exact
cargo test --locked --offline -j "${JOBS:-2}" -p adxlet --test sandboxd_rpc execd_bind_create_restore_and_session_measurements -- --ignored --exact
cargo test --locked --offline -j "${JOBS:-2}" -p adxlet --test jiuwenbox_runtime jiuwenbox_bind_mounts_the_deployed_tree_without_erofs_or_init -- --ignored --exact
