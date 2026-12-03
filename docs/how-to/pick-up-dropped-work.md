# How to pick up work an agent dropped

An agent takes a job and dies holding it. Nobody has to notice: its lease
runs out, mansio puts the job back in the queue, and the next agent that asks
takes it and finishes it. If the dead agent comes back, it can no longer
finish what it dropped. Every step is a fact on `facts.work`, so someone who
may read nothing else can still tell what happened. You want this whenever
an agent can crash, lose its machine or hang, and the work must still get
done once.

## Who takes part

| Principal | Kind | Scopes | Why |
| --- | --- | --- | --- |
| `planner` | agent | `publish` on `work.jobs` | offers the jobs, and can do nothing else with them |
| `worker-a` | agent | `claim` on `work.jobs` | takes a job, then dies holding it |
| `worker-b` | agent | `claim` on `work.jobs` | takes the job once the lease runs out, and finishes it |
| `observer` | person | `subscribe` on `facts.work` and `facts.principal` | reads what happened to the jobs and to the credentials, and can take no job |

Revoking a credential in step 8 is done with the admin token, by you.

## Before you start

Start a server from a source checkout of mansio, with a short lease so the
steps finish in seconds, and point a second terminal at it:

```sh
MANSIO_BROKER=memory MANSIO_TOKEN=howto-admin-token \
  MANSIO_LEASE_SECONDS=3 MANSIO_ALERT_RESURFACE_SECONDS=2 \
  cargo run -p mansio-server

# in a second terminal, in the same checkout
cargo build -p mansio && export PATH="$PWD/target/debug:$PATH"
export MANSIO_URL=http://127.0.0.1:7070 MANSIO_TOKEN=howto-admin-token
export MANSIO_DEMO_DIR=$(mktemp -d)
```

A released install works the same way: run `mansio-server` with the same
variables, and `mansio` from your path. With the default lease of five
minutes the steps still work; step 5 just waits longer.

## 1. Mint one credential per principal

You mint each credential with the admin token, and keep each one in its own
file. `as NAME` runs `mansio` with that principal's credential, never the
admin token.

```bash
T=pickup
umask 077
mint() {
  mansio principals create --tenant "$T" --kind "$1" --name "$2" --scopes "$3" \
    >"$MANSIO_DEMO_DIR/$2.json"
  jq -er .credential "$MANSIO_DEMO_DIR/$2.json" >"$MANSIO_DEMO_DIR/$2.token"
}
as() {
  who=$1
  shift
  MANSIO_TOKEN="$(cat "$MANSIO_DEMO_DIR/$who.token")" mansio "$@"
}
mint agent planner '[{"topic":"work.jobs","verbs":["publish"]}]'
mint agent worker-a '[{"topic":"work.jobs","verbs":["claim"]}]'
mint agent worker-b '[{"topic":"work.jobs","verbs":["claim"]}]'
mint person observer \
  '[{"topic":"facts.work","verbs":["subscribe"]},{"topic":"facts.principal","verbs":["subscribe"]}]'
mansio principals list --tenant "$T" | jq -s -e \
  'map("\(.kind):\(.name)") | sort == ["agent:planner","agent:worker-a","agent:worker-b","person:observer"]' >/dev/null
for who in planner worker-a worker-b observer; do
  if as "$who" principals list --tenant "$T" 2>"$MANSIO_DEMO_DIR/err"; then exit 1; fi
  grep -q 'refused (403' "$MANSIO_DEMO_DIR/err"
done
```

You see four principals in the tenant. Each of the four is refused when it
asks for the list, so none of them can manage credentials.

## 2. Read how long worker-b may have to wait

Any valid credential may read the server's settings. The longest a dropped
job stays out of reach is the lease, then the first retry's wait, plus a few
turns of the server's timer.

```bash
settings=$(curl -fsS --max-time 10 \
  -H "Authorization: Bearer $(cat "$MANSIO_DEMO_DIR/worker-b.token")" \
  "$MANSIO_URL/v1/settings")
jq -e '.lease_seconds >= 1 and .backoff_base_seconds >= 1 and .tick_millis >= 1' \
  <<<"$settings" >/dev/null
lease=$(jq -er .lease_seconds <<<"$settings")
retry=$(jq -er .backoff_base_seconds <<<"$settings")
tick_ms=$(jq -er .tick_millis <<<"$settings")
bound=$((lease + retry + 2 * (tick_ms / 1000 + 1) + 5))
echo "lease ${lease} s, first retry after ${retry} s, worker-b waits at most ${bound} s"
```

worker-b sees how long a lease lasts, how long the first retry waits and how
often the timer turns, and adds five seconds of slack. With the settings from
"Before you start" that is 3, 5 and half a second, so it will wait at most 15
seconds.

## 3. The planner offers a job and worker-a takes it

```bash
ITEM=$(as planner work publish --tenant "$T" --queue jobs --type job.requested \
  --source planner --data '{"task":"resize the images"}' | jq -er .itemid)
CLAIM_A=$(as worker-a work pull --tenant "$T" --queue jobs --consumer a-1 --wait 10)
LEASE_A=$(jq -er .lease_id <<<"$CLAIM_A")
jq -e --arg item "$ITEM" \
  '.item.itemid == $item and .item.attempt == 1 and .item.data.task == "resize the images"' \
  <<<"$CLAIM_A" >/dev/null
```

The planner sees the job stored under its item id. worker-a sees the job at
attempt 1 and holds a lease id that only it knows.

Now worker-a dies: its process is killed, or its machine loses power. It
never extends the lease, never acks and never fails the job. Nothing tells
mansio, and nothing needs to.

## 4. worker-b sees the job held and cannot take it yet

```bash
as worker-b work list --tenant "$T" --queue jobs --state leased | jq -e --arg item "$ITEM" \
  '.items | length == 1 and .[0].item_id == $item and .[0].holder == "agent:worker-a" and .[0].attempt == 1' >/dev/null
NOTHING=$(as worker-b work pull --tenant "$T" --queue jobs --consumer b-1)
[ -z "$NOTHING" ]
if as planner work list --tenant "$T" --queue jobs 2>"$MANSIO_DEMO_DIR/err"; then exit 1; fi
grep -q 'refused (403' "$MANSIO_DEMO_DIR/err"
as observer watch --tenant "$T" --topic facts.work --from 0 --until-caught-up --wait 10 \
  | jq -s -e --arg item "$ITEM" \
    'map(select(.itemid == $item)) | map(.type) == ["mansio.work.claimed"]' >/dev/null
```

worker-b sees that worker-a holds the job at attempt 1, and a pull gives it
nothing. The planner, with only `publish`, is refused a look at the queue.
The observer sees one fact for the job: worker-a claimed it.

## 5. The lease runs out and worker-b takes the job

worker-b asks for a job and waits, at most the bound from step 2.

```bash
CLAIM_B=$(as worker-b work pull --tenant "$T" --queue jobs --consumer b-1 --wait "$bound")
LEASE_B=$(jq -er .lease_id <<<"$CLAIM_B")
jq -e --arg item "$ITEM" '.item.itemid == $item and .item.attempt == 2' <<<"$CLAIM_B" >/dev/null
[ "$LEASE_B" != "$LEASE_A" ]
```

worker-b sees the same job, under the same item id, at attempt 2: the
attempt number tells it someone tried before. It holds a new lease.

## 6. worker-a comes back too late

worker-a still has its old lease id, and tries to finish the job it dropped.

```bash
if as worker-a work ack --tenant "$T" --queue jobs --item "$ITEM" --consumer a-1 \
  --lease-id "$LEASE_A" 2>"$MANSIO_DEMO_DIR/err"; then
  exit 1
fi
grep -q 'refused (403' "$MANSIO_DEMO_DIR/err"
as worker-b work list --tenant "$T" --queue jobs --state leased | jq -e \
  '.items | length == 1 and .[0].holder == "agent:worker-b"' >/dev/null
```

worker-a is refused, and learns the job is no longer its own. worker-b still
holds it: the refused ack changed nothing.

## 7. worker-b finishes the job, and the facts say what happened

```bash
as worker-b work ack --tenant "$T" --queue jobs --item "$ITEM" --consumer b-1 \
  --lease-id "$LEASE_B" | jq -e '.type == "mansio.work.acked"' >/dev/null
as observer watch --tenant "$T" --topic facts.work --from 0 --until-caught-up --wait 10 \
  | jq -c --arg item "$ITEM" 'select(.itemid == $item)
      | {type, attempt: .data.attempt, by: "\(.principalkind):\(.principalname)", holder: .data.holder}' \
  >"$MANSIO_DEMO_DIR/story.jsonl"
jq -s -e '
  map([.type, .attempt, .by, .holder]) == [
    ["mansio.work.claimed", 1, "agent:worker-a", "agent:worker-a"],
    ["mansio.work.expired", 1, "service:mansio-engine", "agent:worker-a"],
    ["mansio.work.retried", 2, "service:mansio-engine", null],
    ["mansio.work.claimed", 2, "agent:worker-b", "agent:worker-b"],
    ["mansio.work.acked",   2, "agent:worker-b", "agent:worker-b"]
  ]' "$MANSIO_DEMO_DIR/story.jsonl" >/dev/null
if as observer work pull --tenant "$T" --queue jobs --consumer o-1 2>"$MANSIO_DEMO_DIR/err"; then exit 1; fi
grep -q 'refused (403' "$MANSIO_DEMO_DIR/err"
```

worker-b sees its ack stored. The observer sees five facts for the job: who
held it, that the lease ran out with nobody acting (`service:mansio-engine`),
that the job was offered again at attempt 2, who took it next, and who
finished it. worker-a's refused ack is not a fact, because a refusal changes
nothing. The observer is refused when it tries to take a job.

## 8. Free a dead agent's work at once

Waiting out a lease is the default. If you know an agent is gone, revoke its
credential: that ends every lease it holds now, without waiting.

```bash
ITEM2=$(as planner work publish --tenant "$T" --queue jobs --type job.requested \
  --source planner --data '{"task":"rebuild the index"}' | jq -er .itemid)
as worker-a work pull --tenant "$T" --queue jobs --consumer a-1 --wait 10 \
  | jq -e --arg item "$ITEM2" '.item.itemid == $item' >/dev/null
mansio principals revoke --id "$(jq -er .principal.id "$MANSIO_DEMO_DIR/worker-a.json")" \
  | jq -e '.name == "worker-a"' >/dev/null
if as worker-a work list --tenant "$T" --queue jobs 2>"$MANSIO_DEMO_DIR/err"; then exit 1; fi
grep -q 'refused (401' "$MANSIO_DEMO_DIR/err"
CLAIM_B2=$(as worker-b work pull --tenant "$T" --queue jobs --consumer b-1 --wait "$((retry + 5))")
jq -e --arg item "$ITEM2" '.item.itemid == $item and .item.attempt == 2' <<<"$CLAIM_B2" >/dev/null
as worker-b work ack --tenant "$T" --queue jobs --item "$ITEM2" --consumer b-1 \
  --lease-id "$(jq -er .lease_id <<<"$CLAIM_B2")" >/dev/null
as observer watch --tenant "$T" --topic facts.work --from 0 --until-caught-up --wait 10 \
  | jq -s -e --arg item "$ITEM2" \
    'map(select(.itemid == $item and .type == "mansio.work.expired")) | length == 1 and .[0].data.reason == "revoked"' \
  >/dev/null
as observer watch --tenant "$T" --topic facts.principal --from 0 --until-caught-up --wait 10 \
  | jq -s -e 'map(select(.type == "mansio.principal.revoked"))
      | length == 1 and .[0].data.principal.name == "worker-a" and .[0].data.reason == "requested"
        and .[0].principalkind == "service" and .[0].principalname == "mansio"' >/dev/null
```

worker-a's credential stops working at once. worker-b takes the job after
only the retry wait, at attempt 2, and finishes it. The observer sees the
lease end with the reason `revoked`, not a lease that ran out, and on
`facts.principal` it sees that worker-a's credential was revoked on request
by `service:mansio`: the admin token, not the person who used it.

## The same over HTTP

Every request sends `Authorization: Bearer <credential>`.

| Step | Method and path | Scope needed |
| --- | --- | --- |
| 1. Mint a credential | `POST /v1/principals` | the admin token |
| 1. List the principals | `GET /v1/principals?tenant={tenant}` | the admin token |
| 2. Read the settings | `GET /v1/settings` | any valid credential |
| 3, 8. Offer a job | `POST /v1/tenants/{tenant}/work/{queue}/items` | `publish` on `work.jobs` |
| 3, 4, 5, 8. Take a job | `POST /v1/tenants/{tenant}/work/{queue}/pull` | `claim` on `work.jobs` |
| 4, 6. List held jobs | `GET /v1/tenants/{tenant}/work/{queue}/items?state=leased` | `claim` or `subscribe` on `work.jobs` |
| 6, 7, 8. Finish a job | `POST /v1/tenants/{tenant}/work/{queue}/items/{item}/ack` | `claim` on `work.jobs` |
| 4, 7, 8. Read the job facts | `GET /v1/tenants/{tenant}/topics/facts.work/messages?offset=0` | `subscribe` on `facts.work` |
| 8. Revoke a credential | `DELETE /v1/principals/{id}` | the admin token |
| 8. Read the credential facts | `GET /v1/tenants/{tenant}/topics/facts.principal/messages?offset=0` | `subscribe` on `facts.principal` |

The pull route does not wait: the CLI's `--wait` asks again until a job comes
or the time is up, and over HTTP you do the same.

## What mansio does not do here

- It starts no machine and no process. worker-b is whatever runs `work pull`
  or `work run` next; if nothing does, the job waits.
- It carries no prompt, role or plan, and it does not undo what worker-a did
  before it died.
- Delivery is at least once. worker-b may redo part of what worker-a did, so
  make the work safe to repeat for one item id; `attempt` says how many tries
  came before.
- It does not know an agent died. It knows only that a lease ran out or a
  credential was revoked. A lease shorter than one step of your agent hands
  live work to a second agent; extend the lease between steps, as `work run`
  does for you.
- It does not stop worker-a. An agent that was only slow, not dead, keeps
  working after its lease ran out, and hears no only when it next extends,
  acks or fails. Until then two agents work on the same job.
- A job dropped or failed `MANSIO_MAX_ATTEMPTS` times (5 by default) goes to
  the `dead` topic, and nothing takes it from there unless you do.

## What is left to you

- Identity: you mint each worker's credential, keep it out of the others'
  reach, and mint a new one when it expires (an agent credential lasts an
  hour by default). There is no rotate: you mint the new one, hand it over,
  then revoke the old one. Telling that an agent is gone, so you can revoke
  it, is your job.
- Governance: you choose how long a lease lasts and how many tries a job
  gets, server wide. Who may take which queue is the scopes you mint; there
  is no rule that keeps worker-a from taking the job again after it comes
  back, other than revoking it. Anyone with the admin token may revoke any
  credential, with no approval step.
- Observability: the facts are the history. Turning them into a view of
  stuck or retried jobs, and alerting someone when a job reaches `dead`, is
  yours to build on top of `facts.work`. A revocation names the admin token,
  not the person who used it, so who revoked worker-a, and why, you record
  yourself.
