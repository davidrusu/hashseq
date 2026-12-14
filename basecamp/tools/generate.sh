#!/usr/bin/env bash
# Renders everything under rust-lib/src/generated/ from the contracts. Run it through the flake,
# which supplies the tools at the revisions flake.lock pins:
#
#   nix run .#generate            # rewrite the generated files
#   nix run .#generate -- --check # fail if they are stale (CI)
#
# Needs LCN_COMMON, SDK_GEN and DESC_TOOLS (paths to lcn-common, logos-sdk-gen, desc_tools) and
# SDK_REV (the logos-sdk-rust revision the tools come from).
set -euo pipefail

check=0
[ "${1:-}" = "--check" ] && check=1

root="$(cd "$(dirname "$0")/.." && pwd)"
contracts="$root/contracts"
out="$root/rust-lib/src/generated"
delivery_root=6d61598a06751a798889b886a81f63381720e5ee57a2b9a9a997212e3b49b89e

# The runtime the crate links must be the revision the renderer comes from.
manifest_rev="$(sed -n 's/^logos-sdk = .*rev = "\([0-9a-f]*\)".*/\1/p' "$root/rust-lib/Cargo.toml")"
if [ "$manifest_rev" != "$SDK_REV" ]; then
  echo "rust-lib/Cargo.toml pins logos-sdk $manifest_rev, but the flake's logos-sdk-rust is $SDK_REV" >&2
  echo "move both to one revision (Cargo.toml's rev, then 'nix flake update logos-sdk-rust')" >&2
  exit 1
fi

tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

# hashweb_module: the provider (types, dispatch, exported symbols, export lists).
"$LCN_COMMON" describe --out:"$tmp/hw-desc" --module:hashweb_module \
  "$contracts/hashweb_module.cddl" >/dev/null
"$SDK_GEN" render --out "$tmp/hw" "$tmp/hw-desc/hashweb_module.lcnbd"

# delivery_module v1: the consumer side (types and client), and the root and schema a route to it
# is opened with.
"$LCN_COMMON" describe --out:"$tmp/dl-desc" --module:delivery_module \
  --interface:"$contracts/deps/lcn_metrics_source.cddl" \
  "$contracts/deps/delivery_module.cddl" >/dev/null
"$SDK_GEN" render --out "$tmp/dl" "$tmp/dl-desc/delivery_module.lcnbd"
got_root="$("$DESC_TOOLS" contracts "$tmp/dl-desc/delivery_module.lcnbd" | sed -n 's/^primary //p')"
if [ "$got_root" != "$delivery_root" ]; then
  echo "contracts/deps/delivery_module.cddl has root $got_root, not frozen v1's $delivery_root" >&2
  exit 1
fi
schema_hex="$("$DESC_TOOLS" schema "$tmp/dl-desc/delivery_module.lcnbd")"

mkdir -p "$tmp/gen"
for f in hashweb_module_types.rs hashweb_module_provider.rs hashweb_module_module.rs \
  hashweb_module.exports hashweb_module.map; do
  cp "$tmp/hw/$f" "$tmp/gen/$f"
done
cp "$tmp/hw-desc/hashweb_module.lcnbd" "$tmp/gen/hashweb_module.lcnbd"
cp "$tmp/dl/delivery_module_types.rs" "$tmp/dl/delivery_module_client.rs" "$tmp/gen/"

python3 - "$delivery_root" "$schema_hex" >"$tmp/gen/delivery_route.rs" <<'PY'
import sys
root, schema = sys.argv[1], bytes.fromhex(sys.argv[2])
def arr(b):
    rows = [", ".join(f"0x{x:02x}" for x in b[i:i + 16]) for i in range(0, len(b), 16)]
    return "[\n    " + ",\n    ".join(rows) + ",\n]"
print("// delivery_route.rs: what a route to delivery_module v1 is opened with, rendered by")
print("// tools/generate.sh from contracts/deps/delivery_module.cddl. Do not edit.")
print()
print("/// The frozen v1 contract's schema root.")
print(f"pub const ROOT: [u8; 32] = {arr(bytes.fromhex(root))};")
print()
print("/// The contract's schema response (desc_tools schema): what `open_route` materializes with.")
print(f"pub static SCHEMA: [u8; {len(schema)}] = {arr(schema)};")
PY

if [ "$check" = 1 ]; then
  if ! diff -r "$tmp/gen" "$out" >/dev/null; then
    diff -r "$tmp/gen" "$out" | head -20 >&2
    echo "rust-lib/src/generated is stale: run 'nix run .#generate'" >&2
    exit 1
  fi
  echo "rust-lib/src/generated is current"
else
  rm -rf "$out"
  cp -R "$tmp/gen" "$out"
  echo "wrote rust-lib/src/generated"
fi
