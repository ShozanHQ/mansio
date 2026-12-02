#!/usr/bin/env bash
# Checks install.sh against archives served from a directory: it installs an
# archive that matches its .sha256, and refuses one that does not, installing
# nothing.
set -uo pipefail
here=$(cd "$(dirname "$0")" && pwd)
installer="$here/../../install.sh"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

sum() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | cut -d ' ' -f 1
  else
    shasum -a 256 "$1" | cut -d ' ' -f 1
  fi
}

mkdir -p "$work/release"
for target in aarch64-apple-darwin x86_64-apple-darwin x86_64-unknown-linux-gnu aarch64-unknown-linux-gnu; do
  mkdir -p "$work/stage/mansio-$target"
  printf '#!/bin/sh\necho mansio-install-test\n' >"$work/stage/mansio-$target/mansio"
  chmod +x "$work/stage/mansio-$target/mansio"
  tar -cJf "$work/release/mansio-$target.tar.xz" -C "$work/stage" "mansio-$target"
  printf '%s  %s\n' "$(sum "$work/release/mansio-$target.tar.xz")" "mansio-$target.tar.xz" \
    >"$work/release/mansio-$target.tar.xz.sha256"
done

out=$(MANSIO_DOWNLOAD_URL="file://$work/release" MANSIO_INSTALL_DIR="$work/good" sh "$installer" 2>&1)
status=$?
printf '%s\n' "$out"
[ "$status" -eq 0 ] || { echo "install-test: the installer failed on a good archive" >&2; exit 1; }
[ "$("$work/good/mansio")" = mansio-install-test ] || { echo "install-test: the installed mansio is not the archive's" >&2; exit 1; }

for f in "$work"/release/*.sha256; do
  printf '%064d  %s\n' 0 "$(basename "${f%.sha256}")" >"$f"
done
out=$(MANSIO_DOWNLOAD_URL="file://$work/release" MANSIO_INSTALL_DIR="$work/bad" sh "$installer" 2>&1)
status=$?
printf '%s\n' "$out"
[ "$status" -ne 0 ] || { echo "install-test: the installer accepted a bad checksum" >&2; exit 1; }
grep -qF checksum <<<"$out" || { echo "install-test: the refusal does not name the checksum" >&2; exit 1; }
[ ! -e "$work/bad/mansio" ] || { echo "install-test: an archive with a bad checksum was installed" >&2; exit 1; }
echo "install-test: ok"
