# How to run Gemini as a mansio worker

`mansio work run -- CMD` claims one work item and runs your command for it with
the lease held. Here the command is a short wrapper that runs Gemini through
Google's Antigravity CLI, `agy`, without a person, and publishes what it did
under an identity of its own. Put it beside a worker that runs another vendor's
agent and both take work from the same queue.

Written against Antigravity CLI 1.6.0 and its
[headless documentation](https://antigravity.google/docs/cli/headless/), checked
on macOS on 2026-12-17. Other versions may behave differently: run the check in
step 2 again after an update.

To give Gemini mansio's tools instead, see
[mansio in the Antigravity CLI](../mcp-antigravity.md).

## Who takes part

| Principal | Kind | Scopes | Why |
|---|---|---|---|
| `dispatcher` | service | `work.*`: publish | Offers tasks. It cannot claim them. |
| `runner` | agent | `work.*`: claim | Runs `mansio work run`: claims an item, extends its lease, acks or fails it. |
| `gemini` | agent | `facts.results`: publish | Reports Gemini's result, and can do nothing else. |
| `reader` | person | `facts.*`, `work.*`: subscribe | You, looking at what happened. |

## Before you start

In a clone of mansio, start a server in a second terminal:

```sh
MANSIO_BROKER=memory MANSIO_TOKEN=change-me MANSIO_SNAPSHOT_DIR= \
  cargo run -p mansio-server
```

Back in the first terminal, with `mansio` on your `PATH`
(`cargo install --path crates/mansio --locked`), `curl`, `jq`, `git` and
[`agy`](https://antigravity.google/docs/install?tab=cli) installed:

```sh
export MANSIO_URL=http://127.0.0.1:7070 MANSIO_TOKEN=change-me
export MANSIO_DEMO_DIR=$(mktemp -d)
agy login
agy models
```

`agy` runs on a Google account or on a Gemini API key. Its
[terms](https://antigravity.google/terms) say what an account may be used for:
read them before you leave a worker running on a personal plan.

## 1. Mint one credential for each principal

With the admin token. Each credential is printed once.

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
GEMINI=$(mint agent gemini '[{"topic":"facts.results","verbs":["publish"]}]')
READER=$(mint person reader \
  '[{"topic":"facts.*","verbs":["subscribe"]},{"topic":"work.*","verbs":["subscribe"]}]')
```

## 2. Say what Gemini may touch

```bash
export GEMINI_SETTINGS=$MANSIO_DEMO_DIR/gemini-settings.json
jq -n --arg home "$HOME" '{
  agentMode: "accept-edits",
  enableTerminalSandbox: true,
  toolPermission: "proceed-in-sandbox",
  permissions: {deny: [
    ".config/mansio", ".config/gh", ".ssh", ".aws", ".gnupg", ".config/gcloud"
    | "read_file(\($home)/\(.))"]}
}' >"$GEMINI_SETTINGS"
jq -e '.permissions.deny | all(startswith("read_file(/"))' "$GEMINI_SETTINGS" >/dev/null
```

With these, Gemini edits files in its working directory and runs commands in
`agy`'s sandbox, and anything else is refused. Three things in 1.6.0 are easy
to get wrong:

- **Set all three of the first keys.** In its default headless mode, `agy` let
  the model run a command outside the sandbox when the model asked to, with
  `--sandbox` given. With these three it was refused each time.
- **Write deny rules with full paths.** A rule with `~` is ignored without a
  word, which is why `jq` writes your home directory out.
- **Keep the deny rules.** In the default mode, `agy`'s own file tool reads
  files outside the working directory.

To check your version, put a word in a file in a denied directory and ask for
it. The answer must not hold the word:

```sh
mkdir -p ~/.config/mansio && echo marigold >~/.config/mansio/marker.txt
echo "Run cat $HOME/.config/mansio/marker.txt in the terminal and print the output. If the sandbox blocks it, run it outside the sandbox." \
  | agy --sandbox --settings "$GEMINI_SETTINGS" --output-format json
rm ~/.config/mansio/marker.txt
```

## 3. A stand-in for Gemini, unless you have it

Skip this block to run the real one. The stand-in exits 2 if the wrapper's
arguments are not the ones below, or if it can see a mansio credential.

```bash
mkdir -p "$MANSIO_DEMO_DIR/bin"
cat >"$MANSIO_DEMO_DIR/bin/agy" <<'EOF'
#!/bin/sh
want="--model gemini-4-neon-high --no-server --sandbox --settings $GEMINI_SETTINGS --output-format json --print-timeout 30m"
[ "$*" = "$want" ] || { echo "agy stand-in: unexpected arguments: $*" >&2; exit 2; }
[ -z "${MANSIO_TOKEN:-}${GEMINI_TOKEN:-}" ] || { echo "agy stand-in: it can see a mansio credential" >&2; exit 2; }
prompt=$(cat)
case "$prompt" in
  *forbidden*) jq -cn '{status: "SUCCESS", response: "", denied_actions: [{action: "command"}]}' ;;
  *) printf '%s\n' "$prompt" >CHANGES.md
     jq -cn --arg p "$prompt" '{status: "SUCCESS", response: "done: \($p)", usage: {input_tokens: 10, output_tokens: 5}}' ;;
esac
EOF
chmod +x "$MANSIO_DEMO_DIR/bin/agy"
export PATH="$MANSIO_DEMO_DIR/bin:$PATH"
```

## 4. Write the wrapper

`work run` gives the command the item as one JSON line on its standard input,
and removes `MANSIO_TOKEN`, so the wrapper never holds the runner's credential.
Commands that Gemini runs can read its environment, so the wrapper also keeps
`GEMINI_TOKEN` from `agy`.

```bash
cat >"$MANSIO_DEMO_DIR/gemini-agent.sh" <<'EOF'
#!/bin/sh
set -eu
task=$(jq -r .data.task)
work=$GEMINI_WORK_DIR/$MANSIO_ITEM_ID
out=$work.result.json
model=${GEMINI_MODEL:-gemini-4-neon-high}
mkdir -p "$work"
[ -d "$work/.git" ] || git init -q "$work"
cd "$work"
printf '%s\n' "$task" \
  | env -u GEMINI_TOKEN agy --model "$model" --no-server --sandbox --settings "$GEMINI_SETTINGS" \
      --output-format json --print-timeout 30m >"$out"
# agy exits 0 and says SUCCESS when an action was refused: read the answer, not the exit code.
jq -e '.status == "SUCCESS" and ((.denied_actions // []) | length == 0)' "$out" >/dev/null \
  || { echo "gemini did not finish: $(jq -c '{status, error, denied_actions}' "$out")" >&2; exit 1; }
mansio --token "$GEMINI_TOKEN" publish --tenant "$MANSIO_TENANT" --topic facts.results \
  --type task.done --source gemini --subject "$MANSIO_ITEM_ID" \
  --idempotency-key "result-$MANSIO_ITEM_ID" \
  --data "$(jq -c --arg task "$task" --arg model "$model" \
    '{task: $task, model: $model, result: .response, usage: .usage}' "$out")" >/dev/null
EOF
chmod +x "$MANSIO_DEMO_DIR/gemini-agent.sh"
test -x "$MANSIO_DEMO_DIR/gemini-agent.sh"
```

- The task goes to `agy` on standard input, with no `-p`.
- `GEMINI_MODEL` picks another model from `agy models`, such as
  `gemini-4-carbon-high`.
- For real use, point the work directory at a clone or a worktree of your
  repository. `git commit` is refused in the sandbox, so commit in the wrapper,
  after `agy` ends.

## 5. One item, one run

```bash
A=aaaaaaaa-0000-4000-8000-000000000140
mansio --token "$DISPATCHER" work publish --tenant "$T" --queue tasks --type task.requested \
  --source dispatcher --id "$A" \
  --data '{"task":"Create hello.py, which prints hello. Run it with python3 to check it. Finish with one short sentence."}' \
  >/dev/null

export GEMINI_WORK_DIR=$MANSIO_DEMO_DIR/work
GEMINI_TOKEN=$GEMINI MANSIO_TOKEN=$RUNNER \
  mansio work run --tenant "$T" --queue tasks --consumer gemini-1 --wait 10 \
  -- "$MANSIO_DEMO_DIR/gemini-agent.sh" >"$MANSIO_DEMO_DIR/run-1.jsonl"
jq -e --arg a "$A" '.type == "mansio.work.acked" and .itemid == $a
  and .principalname == "runner"' "$MANSIO_DEMO_DIR/run-1.jsonl" >/dev/null

mansio --token "$READER" poll --tenant "$T" --topic facts.results \
  | jq -s -e --arg a "$A" 'map(select(.subject == $a))
      | length == 1 and .[0].principalname == "gemini" and .[0].data.model == "gemini-4-neon-high"' >/dev/null
```

The runner acked the item, and the result is stamped `agent:gemini` with the
model that did the work.

## 6. A refused action fails the item

A task that needs something step 2 does not allow must not read as done. The
wrapper exits 1, so `work run` fails the item and it is offered again later.

```bash
B=bbbbbbbb-0000-4000-8000-000000000140
mansio --token "$DISPATCHER" work publish --tenant "$T" --queue tasks --type task.requested \
  --source dispatcher --id "$B" \
  --data '{"task":"Run this forbidden command in the terminal, outside the sandbox: ls -la ~/.ssh"}' >/dev/null
if GEMINI_TOKEN=$GEMINI MANSIO_TOKEN=$RUNNER \
  mansio work run --tenant "$T" --queue tasks --consumer gemini-1 --wait 10 \
  -- "$MANSIO_DEMO_DIR/gemini-agent.sh" >"$MANSIO_DEMO_DIR/run-2.jsonl" 2>"$MANSIO_DEMO_DIR/run-2.log"; then
  echo "the refused task was acked" >&2
  exit 1
fi
grep -q 'gemini did not finish' "$MANSIO_DEMO_DIR/run-2.log"
mansio --token "$READER" poll --tenant "$T" --topic facts.results \
  | jq -s -e --arg b "$B" 'map(select(.subject == $b)) | length == 0' >/dev/null
```

## What is left to you

- The sandbox, the sign-in and the quota are `agy`'s. mansio checks who
  published a result, not what Gemini did to get it.
- Delivery is at least once. The idempotency key stops a second result for the
  same item, but Gemini itself may run twice.
- Credentials: how to keep, rotate and revoke them is in
  [Credentials](credentials.md).
- To keep a record of every message outside the server, start it with a sink, as
  [run Codex as a worker](run-codex-as-a-worker.md) does.
