#!/usr/bin/env bash
# Checks that demo-check.sh fails on a failing block and names the block and
# the first failing command, that it fails on a reference to a file that is
# not tracked or on a chart github.com would not render, before it builds or
# starts anything, that a page that passes
# exits 0, that a page that hangs is ended at MANSIO_DEMO_TIMEOUT_SECONDS
# with status 124 and its server stopped, and that a bound that is not a
# number is refused before anything is built.
set -uo pipefail
here=$(cd "$(dirname "$0")" && pwd)
out=$("$here/demo-check.sh" "$here/fixtures/failing-demo.md" 2>&1)
status=$?
printf '%s\n' "$out"
[ "$status" -ne 0 ] || { echo "demo-check-test: expected a non-zero exit" >&2; exit 1; }
grep -qF "bash block 2 of" <<<"$out" || { echo "demo-check-test: block 2 not named" >&2; exit 1; }
grep -qF "false-command-for-the-check" <<<"$out" || { echo "demo-check-test: command not named" >&2; exit 1; }

# A reference to a file that is not tracked fails before anything is built:
# with no binaries and no cargo on PATH, a check that ran later would fail
# differently.
out=$(MANSIO_SERVER_BIN=/nonexistent/mansio-server MANSIO_BIN=/nonexistent/mansio PATH=/usr/bin:/bin \
  "$here/demo-check.sh" "$here/fixtures/bad-reference-demo.md" 2>&1)
status=$?
printf '%s\n' "$out"
[ "$status" -ne 0 ] || { echo "demo-check-test: expected a non-zero exit for a bad reference" >&2; exit 1; }
grep -qF "reference [[docs/nope.md]]" <<<"$out" || { echo "demo-check-test: bad reference not named" >&2; exit 1; }
! grep -qE 'cargo|Compiling|demo-check: the server' <<<"$out" || { echo "demo-check-test: the reference check ran after a build or a server start" >&2; exit 1; }

# A chart that would not render on github.com, a mermaid diff fence or a
# label too long for one line, fails before anything is built.
out=$(MANSIO_SERVER_BIN=/nonexistent/mansio-server MANSIO_BIN=/nonexistent/mansio PATH=/usr/bin:/bin \
  "$here/demo-check.sh" "$here/fixtures/bad-chart-demo.md" 2>&1)
status=$?
printf '%s\n' "$out"
[ "$status" -ne 0 ] || { echo "demo-check-test: expected a non-zero exit for a bad chart" >&2; exit 1; }
grep -qF "a mermaid diff fence does not render" <<<"$out" || { echo "demo-check-test: the diff fence was not named" >&2; exit 1; }
grep -qF "arrow label \"an arrow label" <<<"$out" || { echo "demo-check-test: the long arrow label was not named" >&2; exit 1; }
grep -qF "node label \"a node label" <<<"$out" || { echo "demo-check-test: the long node label was not named" >&2; exit 1; }
! grep -qE 'cargo|Compiling|demo-check: the server' <<<"$out" || { echo "demo-check-test: the chart check ran after a build or a server start" >&2; exit 1; }

# A page whose blocks all pass exits 0 and says so.
out=$("$here/demo-check.sh" "$here/fixtures/passing-demo.md" 2>&1)
status=$?
printf '%s\n' "$out"
[ "$status" -eq 0 ] || { echo "demo-check-test: expected exit 0 for a passing page, got $status" >&2; exit 1; }
grep -qF "passing-demo.md passed" <<<"$out" || { echo "demo-check-test: the pass was not reported" >&2; exit 1; }

# A page that hangs is ended at the bound with status 124, with every process
# it started: one left running would hold this capture open for ten minutes.
# The server it ran against is stopped.
url_file=$(mktemp "${TMPDIR:-/tmp}/demo-check-test.XXXXXX")
start=$SECONDS
out=$(MANSIO_DEMO_TIMEOUT_SECONDS=2 DEMO_CHECK_TEST_URL_FILE="$url_file" \
  "$here/demo-check.sh" "$here/fixtures/hanging-demo.md" 2>&1)
status=$?
elapsed=$((SECONDS - start))
printf '%s\n' "$out"
url=$(cat "$url_file")
rm -f "$url_file"
[ "$status" -eq 124 ] || { echo "demo-check-test: expected status 124 for a page that hangs, got $status" >&2; exit 1; }
grep -qF "hanging-demo.md did not finish within 2 s" <<<"$out" || { echo "demo-check-test: the page and the bound were not named" >&2; exit 1; }
[ "$elapsed" -lt 60 ] || { echo "demo-check-test: the page that hangs took $elapsed s to end" >&2; exit 1; }
[ -n "$url" ] || { echo "demo-check-test: the page that hangs never ran" >&2; exit 1; }
! curl -fsS "$url/healthz" >/dev/null 2>&1 || { echo "demo-check-test: the server still answers after the bound" >&2; exit 1; }

# A bound that is not a whole number of seconds is refused before anything
# is built.
out=$(MANSIO_DEMO_TIMEOUT_SECONDS=soon MANSIO_SERVER_BIN=/nonexistent/mansio-server MANSIO_BIN=/nonexistent/mansio PATH=/usr/bin:/bin \
  "$here/demo-check.sh" "$here/fixtures/passing-demo.md" 2>&1)
status=$?
printf '%s\n' "$out"
[ "$status" -eq 2 ] || { echo "demo-check-test: expected status 2 for a bad bound, got $status" >&2; exit 1; }
grep -qF "MANSIO_DEMO_TIMEOUT_SECONDS must be" <<<"$out" || { echo "demo-check-test: the bad bound was not named" >&2; exit 1; }
echo "demo-check-test: ok"
