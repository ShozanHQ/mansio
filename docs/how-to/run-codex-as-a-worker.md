# How to run Codex as a mansio worker, with every message recorded at a sink

`mansio work run -- CMD` claims one work item and runs your command for it with
the lease held. Here the command is a short wrapper that runs Codex
non-interactively on the item's task, in a scratch repository, and then
publishes Codex's result under the agent's own credential. The server is
pointed at a sink receiver ([the sink protocol](../sink.md)), so each durable
publish is recorded at the receiver before it is published. You want this when
you want Codex to take real work from a queue and keep a record of every
message outside the server.

Written against Codex CLI 0.174.0, the release `rust-v0.174.0`
(https://github.com/openai/codex/releases/tag/rust-v0.174.0), and its
non-interactive documentation
(https://learn.chatgpt.com/docs/non-interactive-mode), checked on 2026-12-04.
Other versions may take other flags. The wrapper uses `codex exec` with the
prompt read from standard input (`-`), `--sandbox workspace-write` (the
replacement for the removed `--full-auto`), `--ephemeral` (no session files),
`-C` (the working root) and `-o` (the final message, written to a file).

For running Codex with mansio as an MCP server instead, see
[mansio in Codex](../mcp-codex.md). The pattern with any other agent is in
[run with nothing else](run-with-nothing-else.md).

## Who takes part

| Principal | Kind | Scopes | Why |
|---|---|---|---|
| `dispatcher` | service | `work.*`: publish | Offers tasks. It cannot claim them. |
| `runner` | agent | `work.*`: claim | Runs `mansio work run`: claims an item, extends its lease, acks or fails it. |
| `codex` | agent | `facts.results`: publish | Codex's own credential. It reports the result, and can do nothing else. |
| `reader` | person | `facts.*`, `work.*`, `dead`: subscribe | You, looking at what happened. You may read and nothing more. |

The admin token mints these four and is never handed to any of them.

## Before you start

In a clone of mansio, start a server in a second terminal, as
[run with nothing else](run-with-nothing-else.md) does, and add the sink
settings. `MANSIO_SINK_PATH=` turns the sink file off and the other three turn
the HTTP sink on:

```sh
MANSIO_BROKER=memory MANSIO_TOKEN=change-me MANSIO_SNAPSHOT_DIR= \
  MANSIO_LEASE_SECONDS=3 MANSIO_ALERT_RESURFACE_SECONDS=2 \
  MANSIO_SINK_PATH= MANSIO_SINK_URL=http://127.0.0.1:7171/v1/sink \
  MANSIO_SINK_TOKEN_FILE=$HOME/.config/mansio/sink.token \
  cargo run -p mansio-server
```

The receiver is any program that speaks [the sink protocol](../sink.md). It
issues the token, which you keep in that file (made with `umask 077`, so mode
0600), and it must be running first: with the HTTP sink, a receiver that does
not answer refuses every durable publish (503). The connection in this version
is plain HTTP to loopback; TLS with the hybrid key exchange X25519MLKEM768 is a
later change.

Back in the first terminal, with `mansio` on your `PATH`
(`cargo install --path crates/mansio --locked`), `curl`, `jq`, `git` and
Codex installed. Codex keeps its own sign-in in its own store; sign in once:

```sh
export MANSIO_URL=http://127.0.0.1:7070 MANSIO_TOKEN=change-me
export MANSIO_DEMO_DIR=$(mktemp -d)
codex --version
codex login
```

This page is checked without Codex and with the file sink, so the steps below
run with a stand-in and read `$MANSIO_DEMO_DIR/sink.jsonl`, the file sink the
checker's server writes: the same bytes the HTTP sink sends.

## 1. Mint one credential for each principal

With the admin token. Each credential is printed once: mansio keeps only a
digest of it.

```bash
ADMIN=$MANSIO_TOKEN
T=howto
curl -fsS --max-time 5 "$MANSIO_URL/healthz" | jq -e '.status == "ok"' >/dev/null

mint() {
  mansio --token "$ADMIN" principals create --tenant "$T" --kind "$1" --name "$2" --scopes "$3" \
    | jq -er .credential
}
DISPATCHER=$(mint service dispatcher '[{"topic":"work.*","verbs":["publish"]}]')
RUNNER=$(mint agent runner '[{"topic":"work.*","verbs":["claim"]}]')
CODEX=$(mint agent codex '[{"topic":"facts.results","verbs":["publish"]}]')
READER=$(mint person reader \
  '[{"topic":"facts.*","verbs":["subscribe"]},{"topic":"work.*","verbs":["subscribe"]},{"topic":"dead","verbs":["subscribe"]}]')

mansio --token "$ADMIN" principals list --tenant "$T" \
  | jq -rs '[.[] | "\(.kind):\(.name)"] | sort | join(" ")' \
  | grep -qx 'agent:codex agent:runner person:reader service:dispatcher'
```

The admin sees four principals. The others hold a credential each and have seen
nothing yet.

## 2. A stand-in for Codex, unless you have it

Skip this block to run the real Codex. The stand-in takes exactly the
arguments the wrapper passes below, compared one by one, and exits 2 naming
them on any difference, so this page fails if the wrapper's flags drift from
the ones it names. It reads the prompt from standard input, writes
`CHANGES.md` holding the prompt in the working root and `done: <prompt>` to the
`-o` file, prints that line and exits 0.

```bash
mkdir -p "$MANSIO_DEMO_DIR/bin"
cat >"$MANSIO_DEMO_DIR/bin/codex" <<'EOF'
#!/bin/sh
bad() { echo "codex stand-in: unexpected arguments: $*" >&2; exit 2; }
[ "$#" -eq 9 ] || bad "$@"
[ "$1" = exec ] || bad "$@"
[ "$2" = --sandbox ] || bad "$@"
[ "$3" = workspace-write ] || bad "$@"
[ "$4" = --ephemeral ] || bad "$@"
[ "$5" = -C ] || bad "$@"
[ -d "$6" ] || bad "$@"
[ "$7" = -o ] || bad "$@"
[ "$8" = "$6/.codex-result.txt" ] || bad "$@"
[ "$9" = - ] || bad "$@"
prompt=$(cat)
printf '%s\n' "$prompt" >"$6/CHANGES.md"
printf 'done: %s\n' "$prompt" >"$8"
printf 'done: %s\n' "$prompt"
EOF
chmod +x "$MANSIO_DEMO_DIR/bin/codex"
export PATH="$MANSIO_DEMO_DIR/bin:$PATH"
```

Nobody has seen anything new: the stand-in is a file on your machine.

## 3. Write the agent's wrapper

`work run` gives the command the item as one JSON line on its standard input,
and `MANSIO_TENANT`, `MANSIO_QUEUE`, `MANSIO_ITEM_ID` and `MANSIO_ATTEMPT` in
its environment. It removes `MANSIO_TOKEN`, so Codex never holds the runner's
credential. The wrapper gets Codex's own credential for mansio as `CODEX_TOKEN`
and passes it with the global `--token` flag for the one publish. Codex's own
sign-in stays in Codex's store: nothing here writes it on a command line or in
a file.

```bash
cat >"$MANSIO_DEMO_DIR/codex-agent.sh" <<'EOF'
#!/bin/sh
set -eu
task=$(jq -r .data.task)
work=$CODEX_WORK_DIR/$MANSIO_ITEM_ID
mkdir -p "$work"
[ -d "$work/.git" ] || git init -q "$work"
printf '%s\n' "$task" \
  | codex exec --sandbox workspace-write --ephemeral -C "$work" -o "$work/.codex-result.txt" - >&2
echo "mansio_token=${MANSIO_TOKEN:+set} runner_token=${RUNNER_TOKEN:+set} codex_token=${CODEX_TOKEN:+set}" \
  >"$MANSIO_DEMO_DIR/env-$MANSIO_ITEM_ID.txt"
mansio --token "$CODEX_TOKEN" publish --tenant "$MANSIO_TENANT" --topic facts.results \
  --type task.done --source codex --subject "$MANSIO_ITEM_ID" \
  --idempotency-key "result-$MANSIO_ITEM_ID" \
  --data "$(jq -cn --arg task "$task" --rawfile result "$work/.codex-result.txt" \
    '{task: $task, result: $result}')" >/dev/null
EOF
chmod +x "$MANSIO_DEMO_DIR/codex-agent.sh"
test -x "$MANSIO_DEMO_DIR/codex-agent.sh"
```

A non-zero exit from Codex ends the wrapper non-zero (`set -e`, and the
pipeline's status is `codex`'s), so `work run` fails the item and it waits for
its retry. The scratch repository is per item, so a second attempt continues
where the first stopped. For real use, point `CODEX_WORK_DIR` at a clone of
your own repository; that is where real use differs from this page.

## 4. One item, one run

The dispatcher offers one task. The runner claims it, runs the wrapper with the
lease held, and acks it when the wrapper exits 0.

```bash
A=aaaaaaaa-0000-4000-8000-000000000982
mansio --token "$DISPATCHER" work publish --tenant "$T" --queue tasks --type task.requested \
  --source dispatcher --id "$A" --data '{"task":"add a --version flag to hello.py"}' \
  | jq -e --arg a "$A" '.id == $a' >/dev/null

CODEX_TOKEN=$CODEX CODEX_WORK_DIR=$MANSIO_DEMO_DIR/work MANSIO_TOKEN=$RUNNER \
  mansio work run --tenant "$T" --queue tasks --consumer codex-1 --wait 10 \
  -- "$MANSIO_DEMO_DIR/codex-agent.sh" \
  2>"$MANSIO_DEMO_DIR/run-1.log" >"$MANSIO_DEMO_DIR/run-1.jsonl"
jq -e --arg a "$A" '.type == "mansio.work.acked" and .itemid == $a
  and .principalkind == "agent" and .principalname == "runner"' "$MANSIO_DEMO_DIR/run-1.jsonl" >/dev/null
test -f "$MANSIO_DEMO_DIR/work/$A/CHANGES.md"
test -f "$MANSIO_DEMO_DIR/work/$A/.codex-result.txt"
grep -qx 'mansio_token= runner_token= codex_token=set' "$MANSIO_DEMO_DIR/env-$A.txt"
```

The dispatcher saw its item stored under the id it chose. The runner printed
the ack, stamped `agent:runner`; Codex's own output went to the runner's
standard error. The wrapper saw the item and Codex's mansio credential, and
never the runner's.

## 5. See what was recorded

The reader follows the item through `facts.work` and reads the result. Every
envelope of the item on `facts.work` (claimed, any extended, acked) and the
`task.done` result is found by its `id` as a line of the sink.

```bash
mansio --token "$READER" poll --tenant "$T" --topic facts.work \
  | jq -r --arg a "$A" 'select(.itemid == $a) | .id' >"$MANSIO_DEMO_DIR/work-ids.txt"
[ "$(wc -l <"$MANSIO_DEMO_DIR/work-ids.txt")" -ge 2 ]

mansio --token "$READER" poll --tenant "$T" --topic facts.results \
  | jq -s -e --arg a "$A" '[.[] | select(.subject == $a)]
      | length == 1 and all(.[]; .principalkind == "agent" and .principalname == "codex"
        and .data.task == "add a --version flag to hello.py")' >/dev/null
result=$(mansio --token "$READER" poll --tenant "$T" --topic facts.results \
  | jq -er --arg a "$A" 'select(.subject == $a) | .id')

jq -s '[.[].id]' "$MANSIO_DEMO_DIR/sink.jsonl" >"$MANSIO_DEMO_DIR/sink-ids.json"
while IFS= read -r id; do
  jq -e --arg id "$id" 'index($id) != null' "$MANSIO_DEMO_DIR/sink-ids.json" >/dev/null
done <"$MANSIO_DEMO_DIR/work-ids.txt"
jq -e --arg id "$result" 'index($id) != null' "$MANSIO_DEMO_DIR/sink-ids.json" >/dev/null
```

The reader saw the item claimed and acked by `agent:runner`, and one result
stamped `agent:codex`, and found each of those envelopes in the sink.

With the HTTP sink, the reader sees the receiver's record on each envelope:

```sh
mansio --token "$READER" poll --tenant "$T" --topic facts.work \
  | jq 'select(.itemid == "'"$A"'") | {type, principalname, recordid, recordhash}'
```

With a receiver that answers records, each envelope carries the receiver's
`recordid`, `recordprevhash` and `recordhash`, so every subscriber holds the
receiver's hash; with the file sink the three are absent.

## What mansio does not do here

- It does not sign in to Codex or choose its sandbox. The wrapper's
  `--sandbox workspace-write` and Codex's own sign-in are yours.
- It starts no machine and no process of its own: `work run` starts the wrapper
  on the machine you run it on, and only while it runs.
- It records what it was about to publish, so a lost answer can leave a record
  of an envelope never published ([the sink protocol](../sink.md)).
- Delivery is at least once. The idempotency key makes a second run for the
  same item publish nothing new, but Codex itself may run twice on one item.
- It does not hand a credential to the command it starts. It only removes
  `MANSIO_TOKEN`; the variables you set reach the wrapper.
- It does not secure the sink connection beyond loopback in this version.

## What is left to you

- Identity: minting each credential, keeping it where only its holder finds it,
  minting a new agent credential before it runs out, and revoking one you no
  longer trust. Codex's sign-in is `codex login`, or `CODEX_API_KEY` in its
  environment for one run.
- Governance: the scopes of each principal, which repository Codex may change
  (mansio's policy is topics and verbs), and whether a person reviews its work
  before it lands.
- The receiver: writing or choosing a program that speaks
  [the sink protocol](../sink.md), issuing and rotating its token, and keeping
  its log.
- Observability: Codex's own output goes to the runner's standard error and is
  gone unless you keep it.
