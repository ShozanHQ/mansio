# How to hand off work from one agent to another

One agent, the planner, offers a job on a work queue. Another, the builder,
takes it under a lease, keeps the lease while it works, reports a result and
finishes the job. The planner learns the outcome without asking the builder.
A third agent, the spare, pulls from the same queue and gets nothing while the
builder holds the job. You want this when the agent that knows what to do is
not the agent that does it, and only one agent may do each job.

## Who takes part

| Principal | Kind | Scopes | Why |
|---|---|---|---|
| `planner` | agent | `work.jobs`: publish, subscribe; `facts.jobs`: subscribe | It offers jobs, looks at their state and reads results. |
| `builder` | agent | `work.jobs`: claim; `facts.jobs`: publish | It takes jobs and reports results. |
| `spare` | agent | `work.jobs`: claim | It competes for jobs, and may not report a result. |
| admin | the server's token | every tenant | You use it only to mint the three credentials. |

## Before you start

Start a server from a source checkout in one terminal, and run the steps in
another, with `mansio` on your PATH (`cargo install --path crates/mansio
--locked`). A released install works the same way.

```sh
# terminal 1
MANSIO_BROKER=memory MANSIO_TOKEN=howto-admin-token \
  MANSIO_LEASE_SECONDS=3 MANSIO_ALERT_RESURFACE_SECONDS=2 cargo run -p mansio-server

# terminal 2
export MANSIO_URL=http://127.0.0.1:7070 MANSIO_TOKEN=howto-admin-token
export MANSIO_DEMO_DIR=$(mktemp -d)
```

A lease of 3 seconds keeps the steps short. The server writes every fact it
records to `mansio-sink.jsonl` in the directory you start it from.
`MANSIO_TOKEN` is the admin token: it mints the credentials in step 1 and is
used for nothing else.

## 1. Mint one credential for each agent

Each credential goes into a file only you can read. `as NAME` runs one
`mansio` command with that agent's credential and no other.

```bash
T=handoff
umask 077
mint() {
  mansio principals create --tenant "$T" --kind agent --name "$1" --scopes "$2" \
    | jq -er .credential >"$MANSIO_DEMO_DIR/$1.token"
}
as() {
  local who=$1
  shift
  MANSIO_TOKEN=$(cat "$MANSIO_DEMO_DIR/$who.token") mansio "$@"
}
mint planner '[{"topic":"work.jobs","verbs":["publish","subscribe"]},{"topic":"facts.jobs","verbs":["subscribe"]}]'
mint builder '[{"topic":"work.jobs","verbs":["claim"]},{"topic":"facts.jobs","verbs":["publish"]}]'
mint spare '[{"topic":"work.jobs","verbs":["claim"]}]'
mansio principals list --tenant "$T" >"$MANSIO_DEMO_DIR/principals.jsonl"
jq -se 'def t: sub("\\.[0-9]+Z$"; "Z") | fromdate;
  length == 3 and all(.kind == "agent" and (.expires_at | t) - (.created_at | t) == 3600)' \
  "$MANSIO_DEMO_DIR/principals.jsonl" >/dev/null
jq -se 'map(select(.name == "spare"))[0].scopes == [{"topic":"work.jobs","verbs":["claim"]}]' \
  "$MANSIO_DEMO_DIR/principals.jsonl" >/dev/null
NOTHING=$(as builder work pull --tenant "$T" --queue jobs --consumer builder-1 --wait 1)
[ -z "$NOTHING" ]
```

You see three agents, each with its own scopes and an end one hour after it
was minted: an agent credential always ends, after an hour unless you mint it
with `--ttl-seconds`. The builder finds nothing to take, because no job has
been offered yet.

## 2. The planner starts waiting for a result

The planner waits on `facts.jobs` before anyone has published there, with its
own named consumer, for one result or 30 seconds, whichever comes first.

```bash
as planner watch --tenant "$T" --topic facts.jobs --consumer planner --limit 1 --wait 30 \
  >"$MANSIO_DEMO_DIR/planner.jsonl" 2>"$MANSIO_DEMO_DIR/planner.err" &
planner_waiting=$!
sleep 1
kill -0 "$planner_waiting"
[ ! -s "$MANSIO_DEMO_DIR/planner.jsonl" ]
[ ! -s "$MANSIO_DEMO_DIR/planner.err" ]
if as spare poll --tenant "$T" --topic facts.jobs 2>"$MANSIO_DEMO_DIR/err"; then exit 1; fi
grep -q 'refused (403 Forbidden)' "$MANSIO_DEMO_DIR/err"
```

A second later, after two reads, the planner has seen nothing, said nothing
and is still waiting: a topic nobody has published to is read as empty. The
spare may not read
results at all: the server refuses it.

## 3. The planner offers a job

```bash
ITEM=$(as planner work publish --tenant "$T" --queue jobs --type job.requested \
  --source planner --data '{"task":"write the changelog"}' | jq -er .itemid)
as planner work show --tenant "$T" --queue jobs --item "$ITEM" \
  | jq -e '.state == "claimable" and .attempt == 1 and .publisher == "agent:planner"' >/dev/null
as builder work list --tenant "$T" --queue jobs --state claimable \
  | jq -e --arg item "$ITEM" '[.items[].item_id] == [$item]' >/dev/null
as spare work show --tenant "$T" --queue jobs --item "$ITEM" | jq -e '.state == "claimable"' >/dev/null
```

The planner sees its job waiting, attempt 1, published under its own name,
which the server stamps and the planner cannot forge. The builder and the
spare see the same job, because `claim` lets them read the queue.

## 4. The builder takes the job and extends its lease

A lease here lasts 3 seconds. A job that takes longer is extended: the builder
asks for 20 seconds as soon as it holds the job.

```bash
CLAIM=$(as builder work pull --tenant "$T" --queue jobs --consumer builder-1 --wait 5)
LEASE=$(printf '%s' "$CLAIM" | jq -er .lease_id)
OLD_END=$(printf '%s' "$CLAIM" | jq -er .expires_at)
NEW_END=$(as builder work extend --tenant "$T" --queue jobs --item "$ITEM" --consumer builder-1 \
  --lease-id "$LEASE" --seconds 20 | jq -er 'select(.type == "mansio.work.extended") | .data.expires_at')
printf '%s' "$CLAIM" | jq -e --arg item "$ITEM" \
  '.consumer == "builder-1" and .item.itemid == $item and .item.data.task == "write the changelog"' >/dev/null
jq -ne --arg old "$OLD_END" --arg new "$NEW_END" \
  'def t: sub("\\.[0-9]+Z$"; "Z") | fromdate; ($new | t) - ($old | t) > 10' >/dev/null
OTHER=$(as spare work pull --tenant "$T" --queue jobs --consumer spare-1)
[ -z "$OTHER" ]
as planner work show --tenant "$T" --queue jobs --item "$ITEM" \
  | jq -e --arg end "$NEW_END" '.state == "leased" and .holder == "agent:builder" and .consumer == "builder-1"
    and .expires_at == $end and (has("lease_id") | not)' >/dev/null
```

The builder holds the job and a lease id that nobody else is shown, and its
lease now ends about 20 seconds out instead of 3. The spare asks for a job
and gets nothing: `work pull` prints nothing and exits 0 when there is nothing
to take. The planner sees who holds its job and the new end.

## 5. The spare cannot finish what it does not hold

Even with the lease id in hand, which it would never be shown, the spare may
not finish the builder's job.

```bash
if as spare work ack --tenant "$T" --queue jobs --item "$ITEM" --consumer builder-1 \
  --lease-id "$LEASE" 2>"$MANSIO_DEMO_DIR/err"; then exit 1; fi
grep -q 'refused (403 Forbidden).*not yours' "$MANSIO_DEMO_DIR/err"
if as spare publish --tenant "$T" --topic facts.jobs --type job.done --source spare \
  --data '{}' 2>"$MANSIO_DEMO_DIR/err"; then exit 1; fi
grep -q 'refused (403 Forbidden)' "$MANSIO_DEMO_DIR/err"
as planner work show --tenant "$T" --queue jobs --item "$ITEM" \
  | jq -e '.state == "leased" and .holder == "agent:builder" and .attempt == 1' >/dev/null
[ ! -s "$MANSIO_DEMO_DIR/planner.jsonl" ]
```

The spare is refused twice: the lease belongs to another principal, and it
may not publish results. The planner sees its job still held by the builder,
and no result.

## 6. The builder works past the old end

```bash
sleep 3
as planner work show --tenant "$T" --queue jobs --item "$ITEM" \
  | jq -e --arg end "$NEW_END" '.state == "leased" and .holder == "agent:builder" and .attempt == 1 and .expires_at == $end' >/dev/null
OTHER=$(as spare work pull --tenant "$T" --queue jobs --consumer spare-1)
[ -z "$OTHER" ]
```

The first lease has ended by now, but the builder still holds the job. The
planner sees the same attempt and the new end. The spare still gets nothing.

## 7. The builder reports the result and finishes the job

The result is a fact the builder publishes, naming the job as its cause. The
ack comes after it, so a planner that sees the job finished can find the
result.

```bash
as builder publish --tenant "$T" --topic facts.jobs --type job.done --source builder \
  --subject "$ITEM" --causation-id "$ITEM" --data '{"result":"changelog written"}' >/dev/null
as builder work ack --tenant "$T" --queue jobs --item "$ITEM" --consumer builder-1 \
  --lease-id "$LEASE" | jq -e '.type == "mansio.work.acked"' >/dev/null
as spare work show --tenant "$T" --queue jobs --item "$ITEM" \
  | jq -e --arg item "$ITEM" '. == {"item_id": $item, "state": "finished"}' >/dev/null
OTHER=$(as spare work pull --tenant "$T" --queue jobs --consumer spare-1)
[ -z "$OTHER" ]
```

The builder's ack is accepted. The spare sees the job finished and nothing
left to take.

## 8. The planner learns the outcome

```bash
wait "$planner_waiting"
jq -se --arg item "$ITEM" 'length == 1 and (.[0] | .type == "job.done" and .causationid == $item
  and .principalkind == "agent" and .principalname == "builder" and .data.result == "changelog written")' \
  "$MANSIO_DEMO_DIR/planner.jsonl" >/dev/null
as planner work show --tenant "$T" --queue jobs --item "$ITEM" \
  | jq -e --arg item "$ITEM" '. == {"item_id": $item, "state": "finished"}' >/dev/null
if as planner poll --tenant "$T" --topic facts.work 2>"$MANSIO_DEMO_DIR/err"; then exit 1; fi
grep -q 'refused (403 Forbidden)' "$MANSIO_DEMO_DIR/err"
```

The planner's wait ends with exactly one result: for its job, stamped by the
server as the builder's, which the builder cannot forge. `work show` says
only that the job is finished: it does not say whether it was acked or ran
out of attempts. The server's own record of that is on `facts.work`, which
holds every queue in the tenant, and the planner may not read it.

## 9. The same, with one command for the builder

`mansio work run` does the builder's side of steps 4, 6 and 7, apart from the result for one job: it claims,
runs your command with the job on its standard input, extends the lease while
the command runs, and acks when it exits 0 (or fails the job when it does
not). It removes `MANSIO_TOKEN` from the command's environment, so a command
that must publish its own result is given the builder's credential under
another name, here `BUILDER_TOKEN`.

```bash
ITEM2=$(as planner work publish --tenant "$T" --queue jobs --type job.requested \
  --source planner --data '{"task":"tag the release"}' | jq -er .itemid)
cat >"$MANSIO_DEMO_DIR/do-job.sh" <<'EOF'
#!/bin/sh
task=$(jq -r .data.task)
MANSIO_TOKEN=$BUILDER_TOKEN mansio publish --tenant "$MANSIO_TENANT" --topic facts.jobs \
  --type job.done --source builder --subject "$MANSIO_ITEM_ID" --causation-id "$MANSIO_ITEM_ID" \
  --data "$(jq -cn --arg t "$task" '{result: ("done: " + $t)}')" >/dev/null
EOF
chmod +x "$MANSIO_DEMO_DIR/do-job.sh"
(
  BUILDER_TOKEN=$(cat "$MANSIO_DEMO_DIR/builder.token")
  export BUILDER_TOKEN
  as builder work run --tenant "$T" --queue jobs --consumer builder-1 --wait 5 -- "$MANSIO_DEMO_DIR/do-job.sh"
) | jq -e --arg item "$ITEM2" '.type == "mansio.work.acked" and .subject == $item' >/dev/null
as planner watch --tenant "$T" --topic facts.jobs --consumer planner --limit 1 --wait 10 \
  | jq -e --arg item "$ITEM2" '.causationid == $item and .data.result == "done: tag the release"' >/dev/null
as planner work show --tenant "$T" --queue jobs --item "$ITEM2" \
  | jq -e --arg item "$ITEM2" '. == {"item_id": $item, "state": "finished"}' >/dev/null
```

The builder sees its job acked. The planner's named consumer `planner` picks
up after the result it read in step 8, so it sees only the new one, for its
second job, and that job is finished. `work run` exits 0 when the job is acked, 3 when the command
failed, 4 when the lease was lost; a shell loop or a service manager runs it
again for the next job.

## The same over HTTP

Each request sends `Authorization: Bearer <credential>` of the principal that
takes the step.

| Step | Method and path | Scope needed |
|---|---|---|
| 1. Mint a credential | `POST /v1/principals` | admin |
| 2. Wait for a result | `GET /v1/tenants/handoff/topics/facts.jobs/consumers/planner`, then `GET /v1/tenants/handoff/topics/facts.jobs/messages?offset=N`; or `GET /v1/events?tenant=handoff&topic=facts.jobs` | subscribe on `facts.jobs` |
| 3. Offer a job | `POST /v1/tenants/handoff/work/jobs/items` | publish on `work.jobs` |
| 3. Look at a job | `GET /v1/tenants/handoff/work/jobs/items/{item}` | subscribe or claim on `work.jobs` |
| 3. List the queue | `GET /v1/tenants/handoff/work/jobs/items?state=claimable` | subscribe or claim on `work.jobs` |
| 4. Take a job | `POST /v1/tenants/handoff/work/jobs/pull` | claim on `work.jobs` |
| 4. Extend the lease | `POST /v1/tenants/handoff/work/jobs/items/{item}/extend` | claim on `work.jobs` |
| 7. Report a result | `POST /v1/tenants/handoff/topics/facts.jobs/messages` | publish on `facts.jobs` |
| 7. Finish the job | `POST /v1/tenants/handoff/work/jobs/items/{item}/ack` | claim on `work.jobs` |
| 8. Keep the planner's place | `POST /v1/tenants/handoff/topics/facts.jobs/consumers/planner/commit` | subscribe on `facts.jobs` |

Over HTTP nothing waits for you. `pull` answers 204 when there is nothing to
take, and you ask again. The consumer, messages and events routes answer 404
on a topic nobody has published to yet, so a client that starts waiting
before the first result asks again too. `work run` has no HTTP form: it is
the steps above, done by the command line.

## What mansio does not do here

- It starts no machine and no process: the builder is whatever runs
  `work pull` or `work run`.
- It carries no prompts, roles or plans: the job's `data` is yours, and
  mansio does not read it.
- Delivery is at least once: a builder whose ack is lost, or whose lease
  ends, may see the same job again with a higher `attempt`, and the planner
  may then see two results for one item id. Make the work, and the
  planner's reading of results, safe to repeat for one item id.
- It does not tie the result to the ack. The builder could ack without a
  result, or publish a result for a job it never held; a result names its job
  only because the builder put the item id in `causationid`.
- It does not pick a builder. Whichever agent with `claim` on the queue
  pulls first gets the job; to send a job to one agent, give it a queue of
  its own.
- It does not tell the planner whether a finished job was acked or went to
  `dead`, except through `facts.work` and `dead`, which cover the whole
  tenant.
- It does not tell the planner when a builder gives up. A job that fails or
  whose lease ends goes back to the queue, or to `dead` once its attempts
  are used; the planner sees that only by looking with `work show`.

## What is left to you

- Mint each agent's credential with the admin token, hand it over yourself,
  and keep the admin token away from every agent. mansio shows a credential
  once and keeps no copy.
- Mint a new credential before the old one ends, an hour by default. There is
  no rotate: to keep the planner's place on `facts.jobs`, the new one needs
  the same kind and name, and mansio refuses that name while the old one is
  live, so you revoke the old one first. A revoke ends any lease it holds, so
  swap a builder's credential between jobs.
- Revoke each credential when its agent is done; it otherwise works until it
  ends.
- Decide who may offer, take and report, by choosing scopes. Scopes are the
  only rule here: nobody approves a job before it is taken or after it is
  finished, and nothing limits how many jobs one agent takes at once.
- Agree on what a result looks like, its type and its `causationid`, and
  check it yourself; mansio checks only who published it.
- Decide whether the planner may see the whole tenant's `facts.work`, or
  learn outcomes only from results, as here.
- Keep your own view of who did what. The facts on `facts.jobs` and
  `facts.work`, the server's sink file and its one log line per request are
  the record; there is no search and no dashboard.
