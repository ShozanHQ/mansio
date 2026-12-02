#!/bin/sh
# Installs the mansio command line from a release: picks the archive for this
# machine, checks it against its .sha256, and puts `mansio` in a directory.
#
#   curl -fsSL https://github.com/ShozanHQ/mansio/releases/latest/download/install.sh | sh
#
# MANSIO_VERSION       the release to install, such as 0.1.0; the latest if unset
# MANSIO_INSTALL_DIR   where mansio goes; $HOME/.local/bin if unset
# MANSIO_DOWNLOAD_URL  where the archives are; wins over MANSIO_VERSION
set -eu

fail() {
  echo "mansio install: $*" >&2
  exit 1
}

from_clone="build from a clone instead: cargo install --path crates/mansio --locked"
case "$(uname -s)" in
  Darwin) os=apple-darwin ;;
  Linux) os=unknown-linux-gnu ;;
  *) fail "there is no build for $(uname -s); $from_clone" ;;
esac
case "$(uname -m)" in
  x86_64 | amd64) arch=x86_64 ;;
  arm64 | aarch64) arch=aarch64 ;;
  *) fail "there is no build for $(uname -m); $from_clone" ;;
esac
target="$arch-$os"
archive="mansio-$target.tar.xz"

if [ -n "${MANSIO_DOWNLOAD_URL:-}" ]; then
  base=$MANSIO_DOWNLOAD_URL
elif [ -n "${MANSIO_VERSION:-}" ]; then
  base="https://github.com/ShozanHQ/mansio/releases/download/v${MANSIO_VERSION#v}"
else
  base="https://github.com/ShozanHQ/mansio/releases/latest/download"
fi
dir=${MANSIO_INSTALL_DIR:-$HOME/.local/bin}

command -v curl >/dev/null 2>&1 || fail "curl is needed"
if command -v sha256sum >/dev/null 2>&1; then
  sha256() { sha256sum "$1" | cut -d ' ' -f 1; }
elif command -v shasum >/dev/null 2>&1; then
  sha256() { shasum -a 256 "$1" | cut -d ' ' -f 1; }
else
  fail "sha256sum or shasum is needed to check the download"
fi

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

curl -fsSL "$base/$archive" -o "$tmp/$archive" || fail "could not download $base/$archive"
curl -fsSL "$base/$archive.sha256" -o "$tmp/$archive.sha256" || fail "could not download $base/$archive.sha256"
expected=$(cut -d ' ' -f 1 "$tmp/$archive.sha256")
actual=$(sha256 "$tmp/$archive")
if [ -z "$expected" ] || [ "$expected" != "$actual" ]; then
  fail "the checksum of $archive does not match its .sha256; nothing was installed"
fi

tar -xJf "$tmp/$archive" -C "$tmp" || fail "could not unpack $archive"
if [ -f "$tmp/mansio-$target/mansio" ]; then
  bin="$tmp/mansio-$target/mansio"
elif [ -f "$tmp/mansio" ]; then
  bin="$tmp/mansio"
else
  fail "$archive holds no mansio binary"
fi

mkdir -p "$dir"
cp "$bin" "$dir/mansio.new"
chmod 755 "$dir/mansio.new"
mv "$dir/mansio.new" "$dir/mansio"
echo "mansio installed to $dir/mansio"
case ":$PATH:" in
  *":$dir:"*) ;;
  *) echo "$dir is not on your PATH: add it, or run $dir/mansio" ;;
esac
