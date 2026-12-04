# How to run coding agents with nothing but mansio

You host one server. `mansio work run -- CMD` claims one work item, runs your
coding agent's headless command for it with the lease held, and acks or fails
the item by how the command ends. `mansio watch -- CMD` runs a command each
time a message lands on a topic, so a worker starts only when there is work.
Nothing else is installed: no client library, no scheduler, no other service.
You want this when you have a few agents on one or a few machines and do not
want to run anything but mansio to hand them work.

## Who takes part

| Principal | Kind | Scopes | Why |
|---|---|---|---|
| `dispatcher` | service | `work.*`: publish | Offers tasks and reviews. It cannot claim them. |
| `runner` | agent | `work.*`: claim | Runs `mansio work run`: claims an item, extends its lease, acks or fails it. |
| `starter` | service | `work.reviews`: subscribe | Runs `mansio watch` on the review queue and starts a worker for each review. |
| `coder` | agent | `facts.results`: publish | The coding agent itself. It reports what it did, and can do nothing else. |
| `reader` | person | `facts.*`, `work.*`, `dead`: subscribe | You, looking at what happened. You may read and nothing more. |

The admin token mints these five and is never handed to any of them.

## Before you start

In a clone of mansio, start a server in a second terminal. The memory broker
keeps nothing when the server stops, and the two empty settings turn off the
sink file and the snapshots. The two short settings make leases and
alerts quick, as they are when this page is checked:

```sh
MANSIO_BROKER=memory MANSIO_TOKEN=change-me MANSIO_SINK_PATH= MANSIO_SNAPSHOT_DIR= \
  MANSIO_LEASE_SECONDS=3 MANSIO_ALERT_RESURFACE_SECONDS=2 \
  cargo run -p mansio-server
```

Back in the first terminal, with `mansio` on your `PATH`
(`cargo install --path crates/mansio --locked`), `curl` and `jq`:

```sh
export MANSIO_URL=http://127.0.0.1:7070 MANSIO_TOKEN=change-me
export MANSIO_DEMO_DIR=$(mktemp -d)
```

A released install works the same way: the same server settings, the same
three variables.

## 1. Mint one credential for each principal

With the admin token. The health check needs no credential; the settings need
a valid one. Each credential is printed once: mansio keeps only a digest of it.

```bash
ADMIN=$MANSIO_TOKEN
T=howto
curl -fsS --max-time 5 "$MANSIO_URL/healthz" | jq -e '.status == "ok"' >/dev/null
curl -fsS --max-time 5 -H "Authorization: Bearer $ADMIN" "$MANSIO_URL/v1/settings" \
  | jq -e '.lease_seconds == 3' >/dev/null

mint() {
  mansio --token "$ADMIN" principals create --tenant "$T" --kind "$1" --name "$2" --scopes "$3" \
    | jq -er .credential
}
DISPATCHER=$(mint service dispatcher '[{"topic":"work.*","verbs":["publish"]}]')
RUNNER=$(mint agent runner '[{"topic":"work.*","verbs":["claim"]}]')
STARTER=$(mint service starter '[{"topic":"work.reviews","verbs":["subscribe"]}]')
CODER=$(mint agent coder '[{"topic":"facts.results","verbs":["publish"]}]')
READER=$(mint person reader \
  '[{"topic":"facts.*","verbs":["subscribe"]},{"topic":"work.*","verbs":["subscribe"]},{"topic":"dead","verbs":["subscribe"]}]')

mansio --token "$ADMIN" principals list --tenant "$T" \
  | jq -rs '[.[] | "\(.kind):\(.name)"] | sort | join(" ")' \
  | grep -qx 'agent:coder agent:runner person:reader service:dispatcher service:starter'

if mansio --token "$DISPATCHER" work pull --tenant "$T" --queue tasks --consumer x \
    2>"$MANSIO_DEMO_DIR/err"; then exit 1; fi
grep -q 'refused (403 Forbidden)' "$MANSIO_DEMO_DIR/err"
```

The admin sees five principals. The dispatcher sees its claim refused with a
403: its scopes let it offer work, not take it. The runner, the starter, the
coder and the reader hold a credential each and have seen nothing yet.

## 2. Write the agent's wrapper

`work run` gives the command the item as one JSON line on its standard input,
and `MANSIO_TENANT`, `MANSIO_QUEUE`, `MANSIO_ITEM_ID` and `MANSIO_ATTEMPT` in
its environment. It never gives the command the lease id, and it removes
`MANSIO_TOKEN`, so the command does not hold the runner's credential: only the
runner extends, acks or fails the item. An agent that should report what it
did gets its own credential under another name, here `CODER_TOKEN`, and passes
it with the global `--token` flag for that one publish.

The script below stands in for your coding agent, so that this page runs the
same everywhere. It writes down which credentials it was given, so you can see
that the runner's is not one of them.

```bash
cat >"$MANSIO_DEMO_DIR/agent.sh" <<'EOF'
#!/bin/sh
set -eu
task=$(jq -r .data.task)
echo "working on: $task" >&2
# Stand-in for the agent's headless command:
printf 'done: %s\n' "$task" >"$MANSIO_DEMO_DIR/done-$MANSIO_ITEM_ID.txt"
echo "mansio_token=${MANSIO_TOKEN:+set} runner_token=${RUNNER_TOKEN:+set} coder_token=${CODER_TOKEN:+set}" \
  >"$MANSIO_DEMO_DIR/env-$MANSIO_ITEM_ID.txt"
mansio --token "$CODER_TOKEN" publish --tenant "$MANSIO_TENANT" --topic facts.results \
  --type task.done --source coder --subject "$MANSIO_ITEM_ID" \
  --idempotency-key "result-$MANSIO_ITEM_ID" \
  --data "$(jq -cn --arg task "$task" --arg attempt "$MANSIO_ATTEMPT" \
    '{task: $task, attempt: ($attempt | tonumber)}')" >/dev/null
EOF
chmod +x "$MANSIO_DEMO_DIR/agent.sh"
test -x "$MANSIO_DEMO_DIR/agent.sh"
```

Nobody has seen anything new: the script is a file on your machine, and mansio
does not know it exists.

In real use, the stand-in line is your agent's headless command, given the
task. Two examples, for two coding agents that have a headless mode; check the
flags your version takes:

```sh
# Example: Claude Code, headless
claude -p "$task"
# Example: Codex, headless
codex exec "$task"
```

The idempotency key makes a second run for the same item publish nothing new,
which is what at-least-once delivery asks of the command.

## 3. One item, one run

The dispatcher offers one task. The runner claims it, runs the agent with the
lease held, and acks it when the agent exits 0. `--wait 10` bounds the wait for
an item.

```bash
A=aaaaaaaa-0000-4000-8000-000000000001
mansio --token "$DISPATCHER" work publish --tenant "$T" --queue tasks --type task.requested \
  --source dispatcher --id "$A" --data '{"task":"rename the config flag"}' \
  | jq -e --arg a "$A" '.id == $a' >/dev/null

CODER_TOKEN=$CODER MANSIO_TOKEN=$RUNNER mansio work run --tenant "$T" --queue tasks \
  --consumer worker-1 --wait 10 -- "$MANSIO_DEMO_DIR/agent.sh" \
  2>"$MANSIO_DEMO_DIR/run-1.log" >"$MANSIO_DEMO_DIR/run-1.jsonl"
jq -e --arg a "$A" '.type == "mansio.work.acked" and .itemid == $a
  and .principalkind == "agent" and .principalname == "runner"' "$MANSIO_DEMO_DIR/run-1.jsonl" >/dev/null
grep -qx 'done: rename the config flag' "$MANSIO_DEMO_DIR/done-$A.txt"
grep -qx 'mansio_token= runner_token= coder_token=set' "$MANSIO_DEMO_DIR/env-$A.txt"
grep -q 'working on: rename the config flag' "$MANSIO_DEMO_DIR/run-1.log"
```

The dispatcher saw its item stored under the id it chose. The runner printed
the ack, stamped `agent:runner`, and the agent's own output went to the
runner's standard error. The agent saw the item and the coder's credential, and
never the runner's.

## 4. A worker that keeps going

`work run` does one item. Run it again for the next; with nothing to do it
prints nothing and exits 0. Here two more tasks, and a loop that stops when the
queue is empty:

```bash
for n in 1 2; do
  mansio --token "$DISPATCHER" work publish --tenant "$T" --queue tasks --type task.requested \
    --source dispatcher --id "aaaaaaaa-0000-4000-8000-00000000001$n" \
    --data "{\"task\":\"task $n\"}" >/dev/null
done
runs=0
while :; do
  status=0
  out=$(CODER_TOKEN=$CODER MANSIO_TOKEN=$RUNNER mansio work run --tenant "$T" --queue tasks \
    --consumer worker-1 --wait 2 -- "$MANSIO_DEMO_DIR/agent.sh" 2>/dev/null) || status=$?
  [ "$status" -eq 0 ]
  [ -n "$out" ] || break
  printf '%s\n' "$out" | jq -e '.type == "mansio.work.acked"' >/dev/null
  runs=$((runs + 1))
  [ "$runs" -le 5 ] || exit 1
done
[ "$runs" -eq 2 ]
grep -qx 'done: task 1' "$MANSIO_DEMO_DIR/done-aaaaaaaa-0000-4000-8000-000000000011.txt"
grep -qx 'done: task 2' "$MANSIO_DEMO_DIR/done-aaaaaaaa-0000-4000-8000-000000000012.txt"
```

The dispatcher saw two more items stored. The runner ran the agent twice and
printed an ack each time, then found nothing for two seconds, printed nothing
and exited 0.

As a service, the loop never stops, and the exit status says what happened:
0 done or nothing to do, 3 the agent failed (the item waits for its retry),
4 the lease was lost, 1 an error worth a pause.

```sh
while :; do
  MANSIO_TOKEN=$RUNNER_TOKEN CODER_TOKEN=$CODER_TOKEN mansio work run --tenant howto --queue tasks --consumer worker-1 \
    --wait 30 -- ./agent.sh
  case $? in 0|3|4) ;; *) sleep 5 ;; esac
done
```

Run it under a service manager that stops the whole process group, so an agent
is never left running when the runner is killed.

## 5. Start a worker when work lands

`mansio watch -- CMD` runs a command for each envelope of a topic and moves its
named consumer's place only when the command exits 0. Watching a work queue's
topic, the command starts one worker. The watcher runs as the starter, and
mansio removes the starter's `MANSIO_TOKEN` from the command too. So the
command gets the runner's credential as `RUNNER_TOKEN`, unsets that variable,
and hands the credential to `work run` as `MANSIO_TOKEN`, so that the agent
never sees it:

```bash
cat >"$MANSIO_DEMO_DIR/start-worker.sh" <<'EOF'
#!/bin/sh
cat >/dev/null
runner_token=$RUNNER_TOKEN
unset RUNNER_TOKEN
MANSIO_TOKEN=$runner_token exec mansio work run --tenant "$MANSIO_TENANT" \
  --queue reviews --consumer worker-2 --wait 5 -- "$MANSIO_DEMO_DIR/agent.sh"
EOF
chmod +x "$MANSIO_DEMO_DIR/start-worker.sh"

if mansio --token "$READER" poll --tenant "$T" --topic work.reviews 2>"$MANSIO_DEMO_DIR/err"; then exit 1; fi
grep -q 'refused (404 Not Found)' "$MANSIO_DEMO_DIR/err"

B=bbbbbbbb-0000-4000-8000-000000000001
RUNNER_TOKEN=$RUNNER CODER_TOKEN=$CODER MANSIO_TOKEN=$STARTER MANSIO_WATCH_ATTEMPTS=3 \
  mansio watch --tenant "$T" --topic work.reviews --consumer starter --limit 1 --wait 30 \
  -- "$MANSIO_DEMO_DIR/start-worker.sh" >"$MANSIO_DEMO_DIR/started.jsonl" 2>"$MANSIO_DEMO_DIR/watch.log" &
watcher=$!

mansio --token "$DISPATCHER" work publish --tenant "$T" --queue reviews --type review.requested \
  --source dispatcher --id "$B" --data '{"task":"review the release notes"}' >/dev/null
status=0
wait "$watcher" || status=$?
[ "$status" -eq 0 ]
jq -e --arg b "$B" '.id == $b' "$MANSIO_DEMO_DIR/started.jsonl" >/dev/null
grep -qx 'done: review the release notes' "$MANSIO_DEMO_DIR/done-$B.txt"
grep -qx 'mansio_token= runner_token= coder_token=set' "$MANSIO_DEMO_DIR/env-$B.txt"
review=$(mansio --token "$READER" poll --tenant "$T" --topic work.reviews --offsets \
  | jq -e --arg b "$B" 'select(.envelope.id == $b) | .offset')
mansio --token "$STARTER" consumers get --tenant "$T" --topic work.reviews --consumer starter \
  | jq -e --argjson o "$review" '.offset == $o and .next == $o + 1' >/dev/null
```

The reader saw that nobody had published to `work.reviews` before the watcher
started: a watcher on such a topic waits for its first message, and its new
consumer starts at the topic's first offset, so it gets the review whichever
comes first. The watcher saw the review's envelope, started a worker, and
printed the envelope once the worker had exited 0; the starter sees its place
committed at the review's offset. The worker claimed the review as the runner,
ran the agent and acked it. The agent saw the coder's credential, and neither
the starter's nor the runner's.

`--wait 30` bounds the watcher here, and `MANSIO_WATCH_ATTEMPTS=3` stops it if
the worker fails three times for one envelope. As a service, leave both out:

```sh
MANSIO_TOKEN=$STARTER_TOKEN RUNNER_TOKEN=$RUNNER_TOKEN CODER_TOKEN=$CODER_TOKEN \
  mansio watch --tenant howto --topic work.reviews --consumer starter -- ./start-worker.sh
```

A retried item is published again to its queue, so the watcher starts a worker
once for each attempt. A worker that finds nothing to claim exits 0.

## 6. See what happened

Everything above left facts. The reader, who may only look, follows one item
through `facts.work`, reads every result with its offset, and checks that
nothing went to `dead`.

```bash
mansio --token "$READER" poll --tenant "$T" --topic facts.work \
  | jq -rs --arg a "$A" '[.[] | select(.itemid == $a)
      | select(.type == "mansio.work.claimed" or .type == "mansio.work.acked")
      | "\(.type) \(.principalkind):\(.principalname)"]' \
  | jq -e '. == ["mansio.work.claimed agent:runner", "mansio.work.acked agent:runner"]' >/dev/null

mansio --token "$READER" poll --tenant "$T" --topic facts.results --offsets \
  | jq -s '[.[] | {offset, by: "\(.envelope.principalkind):\(.envelope.principalname)",
      task: .envelope.data.task}]' \
  >"$MANSIO_DEMO_DIR/results.json"
jq -e '[.[].offset] as $o | ($o | length) == 4 and $o == ($o | unique) and all(.[]; .by == "agent:coder")
  and [.[].task] == ["rename the config flag", "task 1", "task 2", "review the release notes"]' \
  "$MANSIO_DEMO_DIR/results.json" >/dev/null

mansio --token "$READER" work show --tenant "$T" --queue tasks --item "$A" \
  | jq -e '.state == "finished"' >/dev/null
mansio --token "$READER" work list --tenant "$T" --queue tasks | jq -e '.items == []' >/dev/null

dead=$(mansio --token "$READER" watch --tenant "$T" --topic dead --until-caught-up | wc -l)
[ "$dead" -eq 0 ]

if mansio --token "$CODER" poll --tenant "$T" --topic facts.results 2>"$MANSIO_DEMO_DIR/err"; then exit 1; fi
grep -q 'refused (403 Forbidden)' "$MANSIO_DEMO_DIR/err"
```

The reader saw item A claimed and acked by `agent:runner` (a slow agent would
also show the runner's extensions between the two), four results in rising
offsets, all published by `agent:coder`, the first task finished, the
task queue empty and nothing on `dead`. The coder, which may only publish its
results, was refused when it tried to read them.

## The same over HTTP

Every step but `work run` and `watch` is one request with the principal's
credential as `Authorization: Bearer`. `work run` is a pull, then extends while
the command runs, then an ack or a fail. `watch` is a poll loop with a named
consumer and a commit after each envelope.

| Step | Method and path | Scope needed |
|---|---|---|
| Health | `GET /healthz` | none |
| Settings | `GET /v1/settings` | any valid credential |
| Mint, list principals | `POST /v1/principals`, `GET /v1/principals` | the admin token |
| Offer a task or review | `POST /v1/tenants/{tenant}/work/{queue}/items` | `work.<queue>`: publish |
| Claim (what `work run` does first) | `POST /v1/tenants/{tenant}/work/{queue}/pull` | `work.<queue>`: claim |
| Extend while the command runs | `POST /v1/tenants/{tenant}/work/{queue}/items/{item}/extend` | `work.<queue>`: claim |
| Ack or fail by the exit status | `POST /v1/tenants/{tenant}/work/{queue}/items/{item}/ack` or `/fail` | `work.<queue>`: claim |
| Report a result | `POST /v1/tenants/{tenant}/topics/facts.results/messages` | `facts.results`: publish |
| Watch a queue's topic | `GET /v1/tenants/{tenant}/topics/work.reviews/messages?offset=N` | `work.reviews`: subscribe |
| The watcher's place | `GET .../topics/work.reviews/consumers/{consumer}`, `POST .../consumers/{consumer}/commit` | `work.reviews`: subscribe |
| Follow the facts, the results, `dead` | `GET /v1/tenants/{tenant}/topics/{topic}/messages?offset=N` | that topic: subscribe |
| Show an item, list a queue | `GET /v1/tenants/{tenant}/work/{queue}/items/{item}`, `GET .../items` | `work.<queue>`: subscribe |

## What mansio does not do here

- It starts no machine and no process of its own. `work run` and `watch` start
  your command on the machine you run them on, and only while they run. If
  that machine is off, nothing runs.
- It carries no prompts, roles or plans. The item's `data` is yours; turning it
  into your agent's input is your wrapper's job.
- Delivery is at least once. A command can run twice for one item or one
  envelope, so its effect must be safe to repeat for one item id.
- It does not hand a credential to the command it starts. It only removes
  `MANSIO_TOKEN`; any other variable you set reaches the command, so you
  decide, in your wrapper, which credential the agent holds.
- It keeps none of the agent's output. What the agent prints goes to the
  runner's or the watcher's standard error, and is gone unless you keep it.
- It does not stop a runner from being killed mid-run without stopping its
  agent: a service manager that stops the whole process group does that.

## What is left to you

- Identity: deciding which principals exist, minting each credential, putting
  it where only its agent finds it, minting a new one before an agent's runs
  out (an agent credential always ends: after an hour unless you ask for
  another `--ttl-seconds`, or change `MANSIO_AGENT_CREDENTIAL_TTL_SECONDS`), and
  revoking one you no longer trust.
  The runner's credential must outlive at least one lease.
- Governance: choosing each principal's scopes, and keeping the admin token
  away from every agent. mansio's policy is topics and verbs: it cannot say
  which repository an agent may change, or that a person must approve its work
  before it lands.
- Observability: mansio keeps the facts of every claim, ack and fail, stamped
  with the principal that caused it, and every result your agents publish.
  Keeping the agents' own output, the server's request log, and any view
  across them is yours to build.
