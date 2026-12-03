# How to run a server yourself and see what happened

You host one mansio server, wait until it is healthy, and check that your
admin token is the one it runs with. Then, after agents have done some work,
you look back at what happened with only mansio: the state of a queue, the
facts topics, the sink file, the event stream, the request log and the
metrics. You want this before and after any other pattern: it is how you
start, and how you answer "what happened, and who did it" without asking the
agents.

## Who takes part

| Principal | Kind | Scopes | Why |
| --- | --- | --- | --- |
| admin token | the server's own | all | checks the server, mints the credentials and reads `/metrics`; used for no agent's step |
| `requester` | service | `publish` on `work.jobs` | puts two jobs on the queue |
| `worker` | agent | `claim` on `work.jobs` | runs `mansio work run`, which finishes one job and fails the other |
| `looker` | person | `subscribe` on `facts.work`, `facts.principal`, `work.jobs` and `dead` | you, looking back: may read these four topics and nothing more |

The sink file and the request log are not read through any credential: they
are files on the machine that runs the server.

## Before you start

The released way, once the first release is published: the `mansio` command
line from the release archive for your platform, and the server as an image.
The image runs as user 10001, so the directory you give it must be writable by
that user.

```sh
curl -fsSLO https://github.com/ShozanHQ/mansio/releases/download/v0.1.0/mansio-aarch64-apple-darwin.tar.xz
tar -xJf mansio-aarch64-apple-darwin.tar.xz   # then put mansio on your PATH

docker pull ghcr.io/shozanhq/mansio-server:0.1.0
W=$(mktemp -d); mkdir "$W/demo"; chmod 777 "$W/demo"
export MANSIO_DEMO_DIR=$W/demo
docker run --rm -p 127.0.0.1:7070:7070 -v "$MANSIO_DEMO_DIR:/data" \
  -e MANSIO_BROKER=memory -e MANSIO_TOKEN=howto-admin-token \
  -e MANSIO_LEASE_SECONDS=3 -e MANSIO_ALERT_RESURFACE_SECONDS=2 \
  -e MANSIO_SNAPSHOT_DIR= \
  ghcr.io/shozanhq/mansio-server:0.1.0 >"$W/server.log" 2>&1 &
export MANSIO_URL=http://127.0.0.1:7070 MANSIO_TOKEN=howto-admin-token
```

The source checkout way, which works today: in a clone of mansio, install the
command line with `cargo install --path crates/mansio --locked`, build the
server first (step 1 waits only ten seconds for it), then start it in the
background with its output in a file.

```sh
cargo build -p mansio-server --locked
W=$(mktemp -d); mkdir "$W/demo"
export MANSIO_DEMO_DIR=$W/demo
MANSIO_BROKER=memory MANSIO_TOKEN=howto-admin-token \
  MANSIO_LEASE_SECONDS=3 MANSIO_ALERT_RESURFACE_SECONDS=2 \
  MANSIO_SINK_PATH="$MANSIO_DEMO_DIR/sink.jsonl" MANSIO_SNAPSHOT_DIR= \
  cargo run -p mansio-server >"$W/server.log" 2>&1 &
export MANSIO_URL=http://127.0.0.1:7070 MANSIO_TOKEN=howto-admin-token
```

Either way the server's sink file is `$MANSIO_DEMO_DIR/sink.jsonl` and its
request log is `server.log` in the directory above it. `MANSIO_TOKEN` is the
one admin credential for every tenant; changing it means restarting the
server. The memory broker keeps nothing when the server stops. Every server
setting is an environment variable, listed under "Settings" in the README.

## 1. Wait until it is healthy, and check the token

`/healthz` needs no credential. Wait for it at most ten seconds. Then read the
settings with the admin token, and see a wrong token refused.

```bash
D=$MANSIO_DEMO_DIR
ADMIN=$MANSIO_TOKEN
T=lookback
mansio --version | grep -q '^mansio '
up=
for _ in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20; do
  if curl -fsS --max-time 2 "$MANSIO_URL/healthz" >"$D/health.json" 2>/dev/null; then up=1; break; fi
  sleep 0.5
done
test -n "$up"
jq -e '. == {"status":"ok"}' "$D/health.json"
curl -fsS --max-time 5 -H "Authorization: Bearer $ADMIN" "$MANSIO_URL/v1/settings" >"$D/settings.json"
jq -e '.lease_seconds == 3 and .alert_resurface_seconds == 2 and .max_attempts == 5 and .agent_credential_ttl_seconds == 3600' \
  "$D/settings.json"
code=$(curl -s --max-time 5 -o "$D/wrong.json" -w '%{http_code}' \
  -H "Authorization: Bearer not-the-token" "$MANSIO_URL/v1/settings")
test "$code" = 401
jq -e '.error.code == "unauthorized"' "$D/wrong.json"
mansio --token "$ADMIN" principals list --tenant "$T" >"$D/none.jsonl"
test ! -s "$D/none.jsonl"
```

The admin sees the server healthy, running with the short lease and resurface
settings, and the tenant `lookback` with no principals yet; listing principals
is for the admin only, so this also proves the token is the admin token. A
wrong token gets a 401.

## 2. Mint one credential per principal

The admin token mints three credentials and is not used for anyone's step.
Each credential is printed once: mansio keeps only a digest of it.

```bash
mint() { # kind, name, scopes
  mansio --token "$ADMIN" principals create --tenant "$T" --kind "$1" --name "$2" --scopes "$3" \
    >"$D/minted-$2.json"
  jq -er .credential "$D/minted-$2.json"
}
REQUESTER=$(mint service requester '[{"topic":"work.jobs","verbs":["publish"]}]')
WORKER=$(mint agent worker '[{"topic":"work.jobs","verbs":["claim"]}]')
LOOKER=$(mint person looker \
  '[{"topic":"facts.work","verbs":["subscribe"]},{"topic":"facts.principal","verbs":["subscribe"]},{"topic":"work.jobs","verbs":["subscribe"]},{"topic":"dead","verbs":["subscribe"]}]')
mansio --token "$ADMIN" principals list --tenant "$T" \
  | jq -s -e 'map("\(.kind):\(.name)") | sort == ["agent:worker","person:looker","service:requester"]'
jq -e '.principal.expires_at | type == "string"' "$D/minted-worker.json"
for cred in "$REQUESTER" "$WORKER" "$LOOKER"; do
  curl -fsS --max-time 5 -H "Authorization: Bearer $cred" "$MANSIO_URL/v1/settings" \
    | jq -e '.lease_seconds == 3' >/dev/null
done
```

The admin sees three principals. Each of them holds one credential and can
read the settings with it, which is how a principal checks that its own
credential works. The agent's credential carries an expiry, an hour by
default.

## 3. Something to look back on

`requester` puts two jobs on `work.jobs`. `worker` runs each through
`mansio work run`, with a command that succeeds only for the job that says
"say hello". The command's own output goes to the runner's standard error.

```bash
A=aaaaaaaa-0000-4000-8000-000000000001
B=bbbbbbbb-0000-4000-8000-000000000002
mansio --token "$REQUESTER" work publish --tenant "$T" --queue jobs --type job.requested \
  --source requester --id "$A" --data '{"task":"say hello"}' >/dev/null
mansio --token "$REQUESTER" work publish --tenant "$T" --queue jobs --type job.requested \
  --source requester --id "$B" --data '{"task":"say goodbye"}' >/dev/null
mansio --token "$WORKER" work run --tenant "$T" --queue jobs --consumer w1 --wait 5 \
  -- jq -e '.data.task == "say hello"' >"$D/run-a.json" 2>"$D/run-a.err"
jq -e --arg a "$A" '.type == "mansio.work.acked" and .subject == $a' "$D/run-a.json"
grep -qx true "$D/run-a.err"
rc=0
mansio --token "$WORKER" work run --tenant "$T" --queue jobs --consumer w1 --wait 5 \
  -- jq -e '.data.task == "say hello"' >"$D/run-b.json" 2>"$D/run-b.err" || rc=$?
test "$rc" -eq 3
jq -e --arg b "$B" '.type == "mansio.work.failed" and .subject == $b and .data.next == "retry"' "$D/run-b.json"
```

`requester` sees its two jobs stored. `worker` sees job A acked and job B
failed, to be tried again after a backoff. `work run` exits 0 after an ack
and 3 after a fail, so a script can tell a failed job from a refused request,
which exits 1. `looker` has looked at nothing yet.

## 4. See the state of the queue now

```bash
mansio --token "$LOOKER" work list --tenant "$T" --queue jobs >"$D/list.json"
jq -e --arg b "$B" '[.items[] | [.item_id, .state, .attempt, .publisher]] == [[$b, "backoff", 1, "service:requester"]]' \
  "$D/list.json"
mansio --token "$LOOKER" work show --tenant "$T" --queue jobs --item "$A" \
  | jq -e --arg a "$A" '. == {"item_id": $a, "state": "finished"}'
mansio --token "$LOOKER" work show --tenant "$T" --queue jobs --item "$B" \
  | jq -e '.state == "backoff" and .envelope.data.task == "say goodbye" and (.claimable_at | type) == "string"'
```

`looker` sees only job B left on the queue, waiting out its backoff after one
attempt, and who published it. Job A says only that it is finished: how it
ended, and who did it, is in the facts.

## 5. Wait for the retry

The first backoff is five seconds by default. When it ends, mansio publishes
job B again on `work.jobs` and writes a `retried` fact. Wait for that fact, at
most fifteen seconds, then look at job B again. From here on nothing changes
by itself, so every count below is settled.

```bash
mansio --token "$LOOKER" watch --tenant "$T" --topic facts.work --limit 5 --wait 15 >"$D/five.jsonl"
jq -s -e --arg b "$B" '.[4] | .type == "mansio.work.retried" and .subject == $b
  and .principalkind + ":" + .principalname == "service:mansio-engine" and .data.attempt == 2' "$D/five.jsonl"
mansio --token "$LOOKER" work show --tenant "$T" --queue jobs --item "$B" \
  | jq -e --arg b "$B" '.state == "claimable" and .attempt == 2 and .publisher == "service:mansio-engine"
      and .envelope.causationid == $b and .envelope.data.task == "say goodbye"'
```

`looker` sees the `retried` fact, written by `service:mansio-engine`, and job B
claimable again for its second attempt. The queue now names the engine as the
job's publisher: `requester` is named only on the first envelope, which step 8
finds in the sink file.

## 6. Read the facts

Every claim, ack, fail and retry is a fact on `facts.work`, and every credential
minted is a fact on `facts.principal`, each naming who did it. `poll --offsets`
reads from an offset and keeps no place; `watch --consumer --until-caught-up`
reads as a named consumer whose place mansio keeps, and stops when it has read
everything.

```bash
mansio --token "$LOOKER" poll --tenant "$T" --topic facts.work --offset 0 --offsets >"$D/work-facts.jsonl"
jq -s -e --arg a "$A" --arg b "$B" '[.[] | [.offset, .envelope.type, .envelope.subject, .envelope.principalname]] == [
  [0, "mansio.work.claimed", $a, "worker"],
  [1, "mansio.work.acked",   $a, "worker"],
  [2, "mansio.work.claimed", $b, "worker"],
  [3, "mansio.work.failed",  $b, "worker"],
  [4, "mansio.work.retried", $b, "mansio-engine"]]' "$D/work-facts.jsonl"
jq -s -e '.[3].envelope.data.reason == "the command exited with status 1"' "$D/work-facts.jsonl"
mansio --token "$LOOKER" poll --tenant "$T" --topic facts.principal --offset 0 >"$D/principal-facts.jsonl"
jq -s -e '[.[] | [.type, .principalkind + ":" + .principalname, .data.principal.name]] == [
  ["mansio.principal.created", "service:mansio", "requester"],
  ["mansio.principal.created", "service:mansio", "worker"],
  ["mansio.principal.created", "service:mansio", "looker"]]' "$D/principal-facts.jsonl"
mansio --token "$LOOKER" watch --tenant "$T" --topic facts.work --consumer desk --until-caught-up >"$D/desk-1.jsonl"
test "$(wc -l <"$D/desk-1.jsonl")" -eq 5
mansio --token "$LOOKER" consumers get --tenant "$T" --topic facts.work --consumer desk \
  | jq -e '.offset == 4 and .next == 5'
mansio --token "$LOOKER" watch --tenant "$T" --topic facts.work --consumer desk --until-caught-up >"$D/desk-2.jsonl"
test ! -s "$D/desk-2.jsonl"
```

`looker` sees the five work facts in order, with the reason job B failed, and
that the admin token, which acts as `service:mansio`, minted the three
credentials. Reading as `desk` prints the five facts once and leaves `desk` at
offset 4; reading again prints nothing.

Nothing has failed for good, so the `dead` topic has never been written to.
`watch --until-caught-up` reads it as empty; `poll` refuses it, because a
topic nobody has published to does not exist yet.

```bash
mansio --token "$LOOKER" watch --tenant "$T" --topic dead --until-caught-up >"$D/dead.jsonl"
test ! -s "$D/dead.jsonl"
if mansio --token "$LOOKER" poll --tenant "$T" --topic dead --offset 0 2>"$D/err"; then exit 1; fi
grep -q 'refused (404 Not Found)' "$D/err"
```

`looker` sees an empty `dead` from `watch`, and a 404 from `poll`.

## 7. Follow the facts as an event stream

`GET /v1/events` serves a topic as server-sent events, each with the offset as
its `id` and the fact's type as its `event`. The stream never ends by itself,
so `curl --max-time` bounds it; `curl` then exits 28.

```bash
rc=0
curl -sN --max-time 2 -H "Authorization: Bearer $LOOKER" \
  "$MANSIO_URL/v1/events?tenant=$T&topic=facts.work&from=0" >"$D/events.txt" || rc=$?
test "$rc" -eq 28
grep '^event: ' "$D/events.txt" | sed 's/^event: //' | jq -R -s -e 'split("\n") == [
  "mansio.work.claimed", "mansio.work.acked", "mansio.work.claimed", "mansio.work.failed", "mansio.work.retried", ""]'
grep '^id: ' "$D/events.txt" | sed 's/^id: //' | jq -s -e '. == [0,1,2,3,4]'
grep '^data: ' "$D/events.txt" | sed 's/^data: //' \
  | jq -s -e --slurpfile f "$D/work-facts.jsonl" 'map(.id) == ($f | map(.envelope.id))'
```

`looker` sees the same five facts, at offsets 0 to 4, as the stream sends
them.

## 8. Read the sink file

The sink file is every durable publish on the server, one envelope a line, on
the server's disk. Reading it means reading a file there, with no credential.

```bash
SINK=$MANSIO_DEMO_DIR/sink.jsonl
test -s "$SINK"
jq -s -e --arg t "$T" 'map(.tenant) | unique == [$t]' "$SINK"
jq -s -e 'group_by(.topic) | map([.[0].topic, length]) == [["facts.principal",3],["facts.work",5],["work.jobs",3]]' "$SINK"
jq -s -e --arg b "$B" 'map(select(.topic == "work.jobs") | [.principalname, .itemid // .id]) ==
  [["requester", "aaaaaaaa-0000-4000-8000-000000000001"], ["requester", $b], ["mansio-engine", $b]]' "$SINK"
test "$(jq -c 'select(.topic == "facts.work") | .id' "$SINK")" = "$(jq -c '.envelope.id' "$D/work-facts.jsonl")"
for cred in "$ADMIN" "$REQUESTER" "$WORKER" "$LOOKER"; do
  if grep -qF -- "$cred" "$SINK"; then echo "a credential is in the sink" >&2; exit 1; fi
done
```

You see the two jobs `requester` published and the copy of job B the engine
published for the retry, the five work facts with the same ids `looker` read,
and the three principal facts, all for tenant `lookback`. No credential is in
the sink: the `created` facts name the principals, not their credentials.

## 9. Read the metrics

`/metrics` is plain text, one counter or gauge a line, and names every tenant,
topic and queue, so only the admin may read it.

```bash
curl -fsS --max-time 5 -H "Authorization: Bearer $ADMIN" "$MANSIO_URL/metrics" >"$D/metrics.txt"
grep -qx 'mansio_published_messages_total{tenant="lookback",topic="work.jobs"} 3' "$D/metrics.txt"
grep -qx 'mansio_published_messages_total{tenant="lookback",topic="facts.work"} 5' "$D/metrics.txt"
grep -qx 'mansio_queue_retries_total{tenant="lookback",queue="jobs"} 1' "$D/metrics.txt"
grep -qx 'mansio_published_messages_total{tenant="lookback",topic="facts.principal"} 3' "$D/metrics.txt"
grep -qx 'mansio_queue_open_items{tenant="lookback",queue="jobs"} 1' "$D/metrics.txt"
grep -qx 'mansio_queue_active_leases{tenant="lookback",queue="jobs"} 0' "$D/metrics.txt"
grep -q '^mansio_http_requests_total{method="GET",route="/v1/settings",status="401"} ' "$D/metrics.txt"
code=$(curl -s --max-time 5 -o "$D/refused.json" -w '%{http_code}' \
  -H "Authorization: Bearer $LOOKER" "$MANSIO_URL/metrics")
test "$code" = 403
```

The admin sees what was published to each topic, the engine's retry
included, one retry, one job still open and none leased, and the refused
request of step 1 counted. `looker` is refused with a 403.

## 10. Read the request log

The server writes one line per request on its standard output: the method,
the route pattern, the tenant, the status, the duration, and the kind and name
of the principal. It holds no header, so no token.

```bash
LOG=${MANSIO_DEMO_DIR%/*}/server.log
grep -q 'route=/v1/tenants/{tenant}/work/{queue}/items/{item}/ack tenant=lookback status=200 .* principal_kind=agent principal_name=worker$' "$LOG"
grep -q 'route=/v1/tenants/{tenant}/work/{queue}/items/{item}/fail tenant=lookback status=200 .* principal_kind=agent principal_name=worker$' "$LOG"
grep -q 'route=/v1/settings tenant=- status=401 .* principal_kind=- principal_name=-$' "$LOG"
grep -q 'route=/metrics tenant=- status=403 .* principal_kind=person principal_name=looker$' "$LOG"
for cred in "$ADMIN" "$REQUESTER" "$WORKER" "$LOOKER"; do
  if grep -qF -- "$cred" "$LOG"; then echo "a credential is in the log" >&2; exit 1; fi
done
```

You see `worker` ack job A and fail job B, the wrong token of step 1 with no
principal, and `looker` refused the metrics; no credential appears anywhere in
the log.

## The same over HTTP

Every request but `/healthz` carries `Authorization: Bearer <credential>`.

| Step | Method and path | Scope needed |
| --- | --- | --- |
| 1. Health | `GET /healthz` | none |
| 1, 2. Settings | `GET /v1/settings` | any valid credential |
| 1, 2. List principals | `GET /v1/principals?tenant=lookback` | the admin token |
| 2. Mint a credential | `POST /v1/principals` | the admin token |
| 3. Publish a job | `POST /v1/tenants/lookback/work/jobs/items` | `publish` on `work.jobs` |
| 3. Claim | `POST /v1/tenants/lookback/work/jobs/pull` | `claim` on `work.jobs` |
| 3. Extend while the command runs | `POST /v1/tenants/lookback/work/jobs/items/{item}/extend` | `claim` on `work.jobs` |
| 3. Ack | `POST /v1/tenants/lookback/work/jobs/items/{item}/ack` | `claim` on `work.jobs` |
| 3. Fail | `POST /v1/tenants/lookback/work/jobs/items/{item}/fail` | `claim` on `work.jobs` |
| 4. The queue now | `GET /v1/tenants/lookback/work/jobs/items` | `subscribe` or `claim` on `work.jobs` |
| 4, 5. One job | `GET /v1/tenants/lookback/work/jobs/items/{item}` | `subscribe` or `claim` on `work.jobs` |
| 5, 6. Read facts from an offset | `GET /v1/tenants/lookback/topics/facts.work/messages?offset=N` | `subscribe` on `facts.work` |
| 6. Where `desk` stands | `GET /v1/tenants/lookback/topics/facts.work/consumers/desk` | `subscribe` on `facts.work` |
| 6. Move `desk` | `POST /v1/tenants/lookback/topics/facts.work/consumers/desk/commit` with `{"offset": N}` | `subscribe` on `facts.work` |
| 7. Event stream | `GET /v1/events?tenant=lookback&topic=facts.work&from=N` | `subscribe` on `facts.work` |
| 9. Metrics | `GET /metrics` | the admin token |

The sink file and the request log have no route: they are files on the
server's machine.

## What mansio does not do here

- It starts no machine or process: you start the server, and each worker is a
  process you run.
- It carries no prompts, roles or plans: a job is a `type`, a `source` and
  your `data`.
- Delivery is at least once: a reader that stops between printing a fact and
  committing it reads that fact again.
- It cannot list tenants, topics or queues: you look back only where you
  already know the names.
- It keeps no copy of what a command run by `work run` printed: that went to
  the runner's standard error, on the runner's machine.
- `work list` is one queue now. A finished job leaves it; its story is only on
  `facts.work`, read in order. A retried job is listed with
  `service:mansio-engine` as its publisher; who first published it is only on
  the first envelope.
- `/metrics` counts only since the server last started: the counters live in
  memory.
- It ships and keeps no log: the request log is the server's standard output,
  and the sink file grows on the server's disk until you deal with it.
- There is no query, search or dashboard: `/metrics` is counts, and history is
  the facts topics and the sink file.

## What is left to you

- Identity: decide each principal's kind, name and scopes, mint each
  credential with the admin token, hand it over, and rotate or revoke it
  yourself. An agent credential expires, so you mint a new one in time. The
  admin token is one secret for every tenant, and changing it means a
  restart.
- Governance: the only rules are topics and verbs. "May look but not touch" is
  the absence of `claim` and `publish`; who may hold the admin token, and who
  may read the server's disk, is up to you.
- Observability: collecting the request log, keeping and rotating the sink
  file, scraping `/metrics` into something that keeps it over time, and any
  dashboard, alert or report of who did what last week are programs and
  services you choose and run on top of what this page reads.
