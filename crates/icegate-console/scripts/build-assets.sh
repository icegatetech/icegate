#!/usr/bin/env bash
# Builds the console's static assets into `static/`: the stylesheet, by the standalone
# Tailwind binary over the Basecoat CSS (no Node), htmx, and the theme and copy scripts
# committed in `assets/`. The tools land in `bin/`; both directories are build output, ignored
# by git.
#
# Every download is an exact release checked against a pinned checksum before use, so the
# build only ever runs the bytes the pin names. Bump a version and its checksum together.
# Tailwind's SHA-256 sums are the digests GitHub publishes for the release assets; htmx's
# is that of its `dist/htmx.min.js`; Basecoat's SHA-512 is the npm registry's own
# published integrity for the tarball, converted to hex.
# Of Basecoat's JavaScript only the runtime and the scripts of the components the console
# uses are served; `crates/icegate-console/AGENTS.md` says which.
set -euo pipefail

TAILWIND_VERSION=v4.3.3
TAILWIND_SHA256_MACOS_ARM64=cdf646702987a743464dff4d9c60fd4480d1c1e73dd819a9a67f1078815dce9d
TAILWIND_SHA256_LINUX_X64=dc61b3ac6b8c9ca874c0cc4c57b2409791a64c5540404ca5f5367360babc313a
TAILWIND_SHA256_LINUX_ARM64=55fd0b241214eff3de1e8ee4f22796662f2d2e7a49bcfca7477cfd0bac398195
HTMX_VERSION=2.0.10
HTMX_SHA256=71ea67185bfa8c98c39d31717c6fce5d852370fcdfd129db4543774d3145c0de
BASECOAT_VERSION=1.3.0
BASECOAT_SHA512=37b458beea1a2aae7bc5016e9836173f66cc7fa24a532cc8df7b429b204091ec6bbbae31b62fa8604d4103f89460c556fbd3635927e13ba793dbb5a317fc4530

crate_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$crate_dir"

case "$(uname -s)-$(uname -m)" in
  Darwin-arm64)
    tailwind_asset=tailwindcss-macos-arm64
    tailwind_sha256=$TAILWIND_SHA256_MACOS_ARM64 ;;
  Linux-x86_64)
    tailwind_asset=tailwindcss-linux-x64
    tailwind_sha256=$TAILWIND_SHA256_LINUX_X64 ;;
  Linux-aarch64 | Linux-arm64)
    tailwind_asset=tailwindcss-linux-arm64
    tailwind_sha256=$TAILWIND_SHA256_LINUX_ARM64 ;;
  *)
    echo "no pinned Tailwind binary for $(uname -s)-$(uname -m)" >&2
    exit 1 ;;
esac

# `sha256sum -c`, or `shasum -a 256 -c` where only that exists (older macOS).
if command -v sha256sum > /dev/null; then
  sha256_check() { sha256sum -c "$@"; }
else
  sha256_check() { shasum -a 256 -c "$@"; }
fi
if command -v sha512sum > /dev/null; then
  sha512_check() { sha512sum -c "$@"; }
else
  sha512_check() { shasum -a 512 -c "$@"; }
fi

# Whether `$1` exists and has the checksum `$2`, compared with `$3` (a `*_check` function).
has_checksum() {
  [[ -f "$1" ]] && echo "$2  $1" | "$3" --status -
}

# Download `$2` to `$1` unless it is already there with checksum `$3`, and refuse the
# download unless it has that checksum. `$4` names the check function, `sha256_check` by
# default. Retried: a transient failure costs a slower run, and the checksum still decides
# what is kept.
fetch() {
  local target=$1 url=$2 checksum=$3 check=${4:-sha256_check}
  if has_checksum "$target" "$checksum" "$check"; then
    return
  fi
  curl --fail --silent --show-error --location \
    --retry 3 --retry-delay 2 --retry-connrefused \
    --output "$target.download" "$url"
  echo "$checksum  $target.download" | "$check" -
  mv "$target.download" "$target"
}

mkdir -p bin static
fetch bin/tailwindcss \
  "https://github.com/tailwindlabs/tailwindcss/releases/download/${TAILWIND_VERSION}/${tailwind_asset}" \
  "$tailwind_sha256"
chmod +x bin/tailwindcss
fetch static/htmx.min.js \
  "https://unpkg.com/htmx.org@${HTMX_VERSION}/dist/htmx.min.js" \
  "$HTMX_SHA256"
fetch bin/basecoat-css.tgz \
  "https://registry.npmjs.org/basecoat-css/-/basecoat-css-${BASECOAT_VERSION}.tgz" \
  "$BASECOAT_SHA512" sha512_check

# npm tarballs unpack to `package/`, which app.css imports from.
rm -rf bin/basecoat
mkdir -p bin/basecoat
tar -xzf bin/basecoat-css.tgz -C bin/basecoat

cp assets/theme.js static/theme.js
cp assets/copy.js static/copy.js
cp bin/basecoat/package/dist/js/basecoat.min.js static/basecoat.min.js
for component in sidebar tabs accordion; do
  cp "bin/basecoat/package/dist/js/${component}.min.js" "static/basecoat-${component}.min.js"
done
bin/tailwindcss --input assets/app.css --output static/app.css --minify
