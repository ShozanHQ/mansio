#!/usr/bin/env bash
# Runs the how-to pages: every markdown file under docs/how-to/ but
# README.md, or just the files named, one after the other, each with
# demo-check.sh against a fresh mansio-server on the memory broker. Stops at
# the first page that fails, naming it, with demo-check.sh's status.
#
#   bash .github/scripts/how-to-check.sh
#   bash .github/scripts/how-to-check.sh docs/how-to/meet-on-a-topic.md
#
# Every page is written for a lease of 3 seconds and an alert that comes
# back after 2, so MANSIO_LEASE_SECONDS and MANSIO_ALERT_RESURFACE_SECONDS
# are set to those for the server demo-check.sh starts. demo-check.sh's own
# settings (MANSIO_SERVER_BIN, MANSIO_BIN, MANSIO_DEMO_PORT,
# MANSIO_DEMO_TIMEOUT_SECONDS) pass through.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)

export MANSIO_LEASE_SECONDS=3 MANSIO_ALERT_RESURFACE_SECONDS=2

check() {
  local status=0
  "$here/demo-check.sh" "$1" || status=$?
  if [ "$status" -ne 0 ]; then
    echo "how-to-check: FAIL: $1" >&2
    exit "$status"
  fi
  echo "how-to-check: $1 passed"
}

if [ "$#" -gt 0 ]; then
  for page in "$@"; do
    check "$page"
  done
  exit 0
fi

cd "$root"
found=0
for page in docs/how-to/*.md; do
  [ -f "$page" ] || continue
  case "$page" in
    docs/how-to/README.md) continue ;;
  esac
  found=$((found + 1))
  check "$page"
done
if [ "$found" -eq 0 ]; then
  echo "how-to-check: no page found in docs/how-to/" >&2
  exit 1
fi
