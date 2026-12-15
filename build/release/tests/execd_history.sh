#!/usr/bin/env bash
# Run in a disposable Linux test container from the repository root.
set -euo pipefail
[[ $(id -u) == 0 && $(uname -s) == Linux ]]
cargo build --locked --offline -j "${JOBS:-2}" -p adx-checkpoint-storage --example execd_archive
ADX_SIGNED_FIXTURE=$(mktemp -d)
export ADX_SIGNED_FIXTURE
trap 'rm -rf "$ADX_SIGNED_FIXTURE"' EXIT
tool=$(realpath "${CARGO_TARGET_DIR:-target}/debug/examples/execd_archive")
(
cd "$ADX_SIGNED_FIXTURE"
openssl genpkey -algorithm ED25519 -outform DER -out sign.der
pub=$(openssl pkey -inform DER -in sign.der -pubout -outform DER | tail -c 32 | od -An -tx1 | tr -d ' \n')
echo '{"domain":"ci","keys":{"test":"'$pub'"}}' > policy
mkdir shared
echo shared > shared/store-id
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
 mkdir -p "$id/execd-headers" "$id/execd/$digest/usr/local/bin"
 printf '%s %s\n' "$id" "$digest"
 printf %s "$digest" > "$id/digest"
 cp policy "$id/execd-history.json"
 cp "$id.elf" "$id/execd/$digest/usr/local/bin/adx-execd"
 chmod -R 555 "$id/execd/$digest"
 "$tool" sign policy "$digest" "$id.elf" "$id/execd-headers/$digest" test sign.der
 for action in preview backfill backfill; do "$tool" "$action" policy "$digest" "$id.elf" "$id/execd-headers/$digest" shared; done
done
)
cargo test --locked --offline -j "${JOBS:-2}" -p adxlet --lib execd_history::tests::cold_restore_and_recapture -- --ignored --exact
cargo test --locked --offline -j "${JOBS:-2}" -p adxlet --test sandboxd_rpc historical_execd_is_restore_only_and_recapture_measures_a -- --ignored --exact
