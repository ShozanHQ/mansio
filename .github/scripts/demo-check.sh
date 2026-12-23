#!/usr/bin/env bash
# Runs a page of steps: every fenced `bash` block of a markdown file (a
# walkthrough under docs/demos/, a how-to under docs/how-to/), in order, in
# one shell, against a fresh mansio-server on the memory broker. Fails,
# naming the block and the first command that exits non-zero.
#
#   demo-check.sh docs/demos/2026-11-06.md
#
# Before it builds or starts anything it checks every `[[...]]` reference in
# the file outside its `bash`, `sh` and `text` fences (so a `[[ ]]` test in a
# step is not read as one): the part before the first `#` (and without a
# leading `<sha>:` or `<sha>..<sha>:`) must be a tracked file, by
# `git ls-files --error-unmatch` from the repository root. A failure prints the
# path and exits 1. Commits are not checked: CI's checkout is shallow.
# Then it checks that every mermaid chart renders on github.com (see below).
#
# Blocks fenced as anything but `bash` (the step that starts the server is
# `sh`, what a command prints is `text`) are not run. The shell the blocks run
# in has what a reader has after the start step:
#
#   MANSIO_URL, MANSIO_TOKEN  the server and its admin token
#   MANSIO_DEMO_DIR           an empty directory; the server's sink is
#                             $MANSIO_DEMO_DIR/sink.jsonl
#   PATH                      with the `mansio` command first
#
# MANSIO_SERVER_BIN and MANSIO_BIN say where the two binaries are; if they are
# not there, cargo builds them first. MANSIO_DEMO_PORT picks the port; by
# default a free one is found.
#
# MANSIO_DEMO_TIMEOUT_SECONDS (default 120) bounds the run of the blocks:
# past it the runner and every process it started are killed, and the
# script exits 124 naming the file and the bound. On every exit a process a
# block left running is killed and the server is stopped.
set -euo pipefail

if [ "$#" -ne 1 ] || [ ! -f "$1" ]; then
  echo "usage: $0 <demo.md>" >&2
  exit 2
fi
demo=$1
bound=${MANSIO_DEMO_TIMEOUT_SECONDS:-120}
case "$bound" in
  '' | *[!0-9]*) bound_ok= ;;
  *) bound_ok=1 ;;
esac
if [ -z "$bound_ok" ] || [ "$bound" -le 0 ]; then
  echo "demo-check: MANSIO_DEMO_TIMEOUT_SECONDS must be a whole number of seconds above 0, not '$bound'" >&2
  exit 2
fi

root=$(cd "$(dirname "$0")/../.." && pwd)

# Every reference names a tracked file. The `|| true` keeps a demo without
# references passing under pipefail.
missing=0
refs=$( { awk '
    /^[[:space:]]*```(bash|sh|text)[[:space:]]*$/ && !skip { skip = 1; next }
    /^[[:space:]]*```/ && skip { skip = 0; next }
    !skip' "$demo" | grep -o '\[\[[^]]*\]\]' || true; } \
  | sed -e 's/^\[\[//' -e 's/\]\]$//' -e 's/#.*$//' \
        -e 's/^[0-9a-fA-F]*\.\.[0-9a-fA-F]*://' -e 's/^[0-9a-fA-F]*://' \
  | sort -u)
while IFS= read -r ref; do
  [ -n "$ref" ] || continue
  if ! (cd "$root" && git ls-files --error-unmatch -- "$ref") >/dev/null 2>&1; then
    echo "demo-check: reference [[$ref]] in $demo is not a tracked file" >&2
    missing=1
  fi
done <<EOF_REFS
$refs
EOF_REFS
[ "$missing" -eq 0 ] || exit 1

# Every chart renders on github.com, where outsiders read a demo: no
# `mermaid diff` fence (GitHub cannot parse its `+` and `-` marks) and every
# label short enough for one line, since GitHub clips a long one. A node or
# state label is at most 20 characters, an arrow label at most 28.
charts=$(awk -v f="$demo" '
  function check(kind, text, max) {
    if (length(text) > max) printf "demo-check: %s:%d: %s label \"%s\" is over %d characters\n", f, NR, kind, text, max
  }
  /^[[:space:]]*```mermaid/ {
    if ($0 ~ /^[[:space:]]*```mermaid[[:space:]]+diff/)
      printf "demo-check: %s:%d: a mermaid diff fence does not render on github.com; use mermaid and mark what is new\n", f, NR
    chart = 1; next
  }
  chart && /^[[:space:]]*```/ { chart = 0; next }
  chart && !/^[[:space:]]*%%/ {
    rest = $0
    while (match(rest, /\|[^|]*\|/)) { check("arrow", substr(rest, RSTART + 1, RLENGTH - 2), 28); rest = substr(rest, RSTART + RLENGTH) }
    rest = $0
    if ($0 !~ /-->/) while (match(rest, /\[[^]]*\]/)) { check("node", substr(rest, RSTART + 1, RLENGTH - 2), 20); rest = substr(rest, RSTART + RLENGTH) }
    if (match($0, / : .*$/)) {
      if ($0 ~ /-->/) check("arrow", substr($0, RSTART + 3), 28); else check("state", substr($0, RSTART + 3), 20)
    } else if ($0 ~ /-->/) {
      rest = $0
      while (match(rest, /\[[^]]*\]/)) { check("node", substr(rest, RSTART + 1, RLENGTH - 2), 20); rest = substr(rest, RSTART + RLENGTH) }
    }
  }' "$demo")
if [ -n "$charts" ]; then
  printf '%s\n' "$charts" >&2
  exit 1
fi

server_bin=${MANSIO_SERVER_BIN:-$root/target/debug/mansio-server}
cli_bin=${MANSIO_BIN:-$root/target/debug/mansio}
if [ ! -x "$server_bin" ] || [ ! -x "$cli_bin" ]; then
  (cd "$root" && cargo build -p mansio -p mansio-server --locked)
fi

work=$(mktemp -d "${TMPDIR:-/tmp}/mansio-demo.XXXXXX")
server_pid=
runner_pid=
watchdog_pid=
# The runner and the watchdog lead process groups of their own (see the end),
# so a Ctrl-C or a SIGTERM to this script does not reach them: kill them here.
cleanup() {
  if [ -n "$runner_pid" ]; then
    kill -KILL -- "-$runner_pid" 2>/dev/null || true
  fi
  if [ -n "$watchdog_pid" ]; then
    kill -- "-$watchdog_pid" 2>/dev/null || true
  fi
  if [ -n "$server_pid" ]; then
    kill "$server_pid" 2>/dev/null || true
    wait "$server_pid" 2>/dev/null || true
  fi
  rm -rf "$work"
}
trap cleanup EXIT

# The blocks, with a marker before each so that a failure names its block.
awk '
  /^```bash[[:space:]]*$/ && !inside { inside = 1; n++; printf "__demo_block=%d\n", n; next }
  /^```/ && inside { inside = 0; next }
  inside { print }
  END { if (n == 0) exit 3 }
' "$demo" >"$work/blocks.sh" || {
  echo "demo-check: $demo has no bash block" >&2
  exit 1
}

port=${MANSIO_DEMO_PORT:-}
if [ -z "$port" ]; then
  for _ in $(seq 1 50); do
    candidate=$((20000 + RANDOM % 20000))
    if ! (exec 3<>"/dev/tcp/127.0.0.1/$candidate") 2>/dev/null; then
      port=$candidate
      break
    fi
  done
fi
[ -n "$port" ] || { echo "demo-check: no free port found" >&2; exit 1; }

mkdir -p "$work/demo"
(
  cd "$work"
  exec env MANSIO_LISTEN="127.0.0.1:$port" MANSIO_BROKER=memory MANSIO_TOKEN=demo-token \
    MANSIO_SINK_PATH="$work/demo/sink.jsonl" MANSIO_SNAPSHOT_DIR= \
    "$server_bin"
) >"$work/server.log" 2>&1 &
server_pid=$!

ready=
for _ in $(seq 1 100); do
  if curl -fsS "http://127.0.0.1:$port/healthz" >/dev/null 2>&1; then
    ready=1
    break
  fi
  if ! kill -0 "$server_pid" 2>/dev/null; then
    break
  fi
  sleep 0.1
done
if [ -z "$ready" ]; then
  echo "demo-check: the server did not become healthy; its log:" >&2
  cat "$work/server.log" >&2
  exit 1
fi

export MANSIO_URL="http://127.0.0.1:$port" MANSIO_TOKEN=demo-token
export MANSIO_DEMO_DIR="$work/demo"
export PATH
PATH="$(dirname "$cli_bin"):$PATH"

# One shell, so a variable set in one block is there in the next. The ERR trap
# names the block and the command; set -e then ends the run.
runner="$work/run.sh"
{
  echo '__demo_block=0'
  echo 'set -eEuo pipefail'
  printf '__demo_file=%s\n' "$(printf %q "$demo")"
  # Only the main shell reports, so a failure inside $(...) prints once.
  # shellcheck disable=SC2016
  echo 'trap '"'"'[ "$BASH_SUBSHELL" -eq 0 ] && echo "demo-check: FAIL in bash block $__demo_block of $__demo_file: $BASH_COMMAND" >&2'"'"' ERR'
  cat "$work/blocks.sh"
} >"$runner"

# The run is bounded. The runner and the watchdog each start as a job of
# their own (set -m), so each leads a process group that can be killed whole:
# past the bound the watchdog kills the runner and every process a block
# started.
set -m
bash "$runner" </dev/null &
runner_pid=$!
(
  sleep "$bound"
  : >"$work/timed-out"
  kill -KILL -- "-$runner_pid" 2>/dev/null || true
) </dev/null >/dev/null 2>&1 &
watchdog_pid=$!
set +m

status=0
# 2>/dev/null hides the shell's own "Killed" notice, not the runner's output.
wait "$runner_pid" 2>/dev/null || status=$?
kill -- "-$watchdog_pid" 2>/dev/null || true
wait "$watchdog_pid" 2>/dev/null || true

if [ -f "$work/timed-out" ]; then
  echo "demo-check: $demo did not finish within $bound s (MANSIO_DEMO_TIMEOUT_SECONDS); ended it" >&2
  echo "demo-check: server log, last lines:" >&2
  tail -n 20 "$work/server.log" >&2
  exit 124
fi
if [ "$status" -eq 0 ]; then
  echo "demo-check: $demo passed"
else
  echo "demo-check: server log, last lines:" >&2
  tail -n 20 "$work/server.log" >&2
  exit "$status"
fi
