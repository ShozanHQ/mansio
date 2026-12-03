# How to give each agent and person a credential of its own

Every other pattern starts here. You host the server, so you hold its one
admin credential. With it you mint a credential for each agent and each
person, scoped to what that principal does and nothing more. Then each
publish is stamped with who sent it, a refusal names what was not allowed,
and you can rotate or revoke one credential without touching the others.
You want this as soon as more than one agent or person uses the bus.

## Who takes part

| Principal | Kind | Scopes | Why |
| --- | --- | --- | --- |
| `service:mansio` | the admin | everything, in every tenant | The server's own token. Only it mints, lists and revokes credentials. |
| `agent:planner` | agent | `publish` on `work.jobs` and `facts.news` | Hands out work and posts news. |
| `agent:worker` | agent | `claim` on `work.jobs`, `subscribe` on `facts.news` | Takes work and reads the news. This is the credential you rotate. |
| `agent:probe` | agent | `subscribe` on `facts.news`, for 2 seconds | Shows a credential that runs out. |
| `person:dana` | person | `subscribe` on `facts.principal` | Keeps an eye on which credentials were minted and revoked. |

## Before you start

Start a server from a source checkout, on the memory broker, which forgets
everything when it stops. Then, in another shell, point the command line at
it.

```sh
MANSIO_BROKER=memory MANSIO_TOKEN=change-me MANSIO_LEASE_SECONDS=3 \
  MANSIO_ALERT_RESURFACE_SECONDS=2 cargo run -p mansio-server

export MANSIO_URL=http://127.0.0.1:7070 MANSIO_TOKEN=change-me
export MANSIO_DEMO_DIR=$(mktemp -d)
```

A released install works the same way: start the `mansio-server` program with
the same variables, and use the `mansio` command line.

## 1. The first credential is the server's own

The admin credential is whatever you set as `MANSIO_TOKEN` when the server
starts. It acts as `service:mansio`, may do everything in every tenant, and is
the only credential that may mint, list or revoke others. To change it, you
restart the server with a new value.

```bash
T=acme
curl -fsS --max-time 5 "$MANSIO_URL/healthz" | jq -e '.status == "ok"'
[ "$(mansio principals list | wc -l | tr -d ' ')" -eq 0 ]
if MANSIO_TOKEN= mansio principals list 2>"$MANSIO_DEMO_DIR/err"; then exit 1; fi
grep -q 'there is no token' "$MANSIO_DEMO_DIR/err"
```

You see a healthy server and an empty list of principals: nobody else has a
credential yet. Without a token the command line sends nothing at all.

## 2. Mint a scoped credential per agent and per person

A principal is a kind and a name in one tenant, such as `agent:worker`. A
scope is a topic (or `facts.*`, `work.*`) and verbs: `publish`, `subscribe`,
`claim` (work topics only), `ack` (only `alerts`) and `approve` (only
`work.approvals`). The credential is printed this once, in `.credential`.

```bash
PLANNER=$(mansio principals create --kind agent --name planner --tenant "$T" \
  --scopes '[{"topic":"work.jobs","verbs":["publish"]},{"topic":"facts.news","verbs":["publish"]}]' \
  | jq -r .credential)
WORKER_SCOPES='[{"topic":"work.jobs","verbs":["claim"]},{"topic":"facts.news","verbs":["subscribe"]}]'
mansio principals create --kind agent --name worker --tenant "$T" --scopes "$WORKER_SCOPES" \
  >"$MANSIO_DEMO_DIR/worker.json"
WORKER=$(jq -r .credential "$MANSIO_DEMO_DIR/worker.json")
jq -e '.principal.kind == "agent" and .principal.expires_at != null' "$MANSIO_DEMO_DIR/worker.json"
mansio principals create --kind person --name dana --tenant "$T" \
  --scopes '[{"topic":"facts.principal","verbs":["subscribe"]}]' >"$MANSIO_DEMO_DIR/dana.json"
DANA=$(jq -r .credential "$MANSIO_DEMO_DIR/dana.json")
jq -e '.principal.expires_at == null' "$MANSIO_DEMO_DIR/dana.json"
[ -n "$PLANNER" ] && [ -n "$WORKER" ] && [ -n "$DANA" ]
if mansio principals create --kind agent --name worker --tenant "$T" --scopes "$WORKER_SCOPES" \
  2>"$MANSIO_DEMO_DIR/err"; then exit 1; fi
grep -q 'refused (409 Conflict): conflict: agent:worker already has a credential in acme' "$MANSIO_DEMO_DIR/err"
if mansio principals create --kind agent --name bad --tenant "$T" \
  --scopes '[{"topic":"facts.news","verbs":["claim"]}]' 2>"$MANSIO_DEMO_DIR/err"; then exit 1; fi
grep -q 'claim applies to work topics' "$MANSIO_DEMO_DIR/err"
```

You hold three credentials, each reaching the tenant `acme` only. The worker's
expires, because an agent credential always does (after an hour unless you
pass `--ttl-seconds`); Dana's never does, unless you give it a ttl. A second
credential for the same kind and name is refused while the first lives, and a
scope that cannot apply is refused before anything is sent. The planner, the
worker and Dana see nothing yet: you still have to hand each its credential.

## 3. Check what a credential may do

You, as admin, read each principal's scopes and expiry from the list. The
holder of a credential cannot ask what it may do: it can only try, and read
the refusal.

```bash
mansio principals list --tenant "$T" \
  | jq -s -e 'map(select(.kind == "agent" and .name == "worker"))[0]
      | (.scopes | map(.topic)) == ["work.jobs", "facts.news"]'
if mansio --token "$WORKER" poll --tenant "$T" --topic alerts 2>"$MANSIO_DEMO_DIR/err"; then exit 1; fi
grep -q 'refused (403 Forbidden): forbidden: the credential may not read alerts in acme' "$MANSIO_DEMO_DIR/err"
if mansio --token "$WORKER" publish --tenant "$T" --topic facts.news --type news.posted \
  --source worker --data '{}' 2>"$MANSIO_DEMO_DIR/err"; then exit 1; fi
grep -q 'refused (403 Forbidden): forbidden: the credential may not send to facts.news in acme' "$MANSIO_DEMO_DIR/err"
if mansio --token "$WORKER" poll --tenant other --topic facts.news 2>"$MANSIO_DEMO_DIR/err"; then exit 1; fi
grep -q 'refused (403 Forbidden): forbidden: the credential may not read facts.news in other' "$MANSIO_DEMO_DIR/err"
if mansio --token "$WORKER" principals list 2>"$MANSIO_DEMO_DIR/err"; then exit 1; fi
grep -q 'refused (403 Forbidden): forbidden: only the admin credential may do this' "$MANSIO_DEMO_DIR/err"
if mansio --token "not-a-credential" poll --tenant "$T" --topic facts.news 2>"$MANSIO_DEMO_DIR/err"; then exit 1; fi
grep -q 'refused (401 Unauthorized): unauthorized: missing or invalid bearer token' "$MANSIO_DEMO_DIR/err"
```

You see the worker's two topics. The worker sees a 403 that names what it may
not do: read `alerts`, send to `facts.news`, reach another tenant, or list
principals. A token the server does not know gets a 401. The planner and Dana
are not involved.

## 4. Hand each credential over, and work with it

mansio keeps only a digest of a credential and the command line has no store:
each command reads `--token` or `MANSIO_TOKEN`. Put each credential where its
agent or person reads it, such as that agent's own environment. This page
passes `--token` on every step that is not yours.

The planner posts two pieces of news and one job. The worker reads the news
under a named consumer, so the server keeps its place, and claims the job.
Dana reads the credential history under a named consumer of her own.

```bash
for n in 1 2; do
  mansio --token "$PLANNER" publish --tenant "$T" --topic facts.news --type news.posted \
    --source planner --data "{\"n\":$n}" >/dev/null
done
mansio --token "$PLANNER" work publish --tenant "$T" --queue jobs --type job.requested \
  --source planner --data '{"job":1}' | jq -e '.principalkind == "agent" and .principalname == "planner"'
mansio --token "$WORKER" watch --tenant "$T" --topic facts.news --consumer reader --limit 2 --wait 5 \
  | jq -s -e 'map(.principalname) == ["planner", "planner"]'
rc=0
MANSIO_TOKEN="$WORKER" MANSIO_WATCH_ATTEMPTS=1 mansio watch --tenant "$T" --topic facts.news \
  --from 0 --limit 1 --wait 5 -- mansio poll --tenant "$T" --topic facts.news \
  >"$MANSIO_DEMO_DIR/out" 2>"$MANSIO_DEMO_DIR/err" || rc=$?
[ "$rc" -eq 3 ] && [ ! -s "$MANSIO_DEMO_DIR/out" ]
grep -q 'there is no token' "$MANSIO_DEMO_DIR/err"
grep -q 'the command failed 1 times for offset' "$MANSIO_DEMO_DIR/err"
mansio --token "$WORKER" work pull --tenant "$T" --queue jobs --consumer w1 --wait 5 \
  >"$MANSIO_DEMO_DIR/claim.json"
ITEM=$(jq -r .item.itemid "$MANSIO_DEMO_DIR/claim.json")
LEASE=$(jq -r .lease_id "$MANSIO_DEMO_DIR/claim.json")
[ -n "$ITEM" ] && [ "$ITEM" != null ] && [ "$LEASE" != null ]
mansio --token "$WORKER" work extend --tenant "$T" --queue jobs --item "$ITEM" --consumer w1 \
  --lease-id "$LEASE" --seconds 60 >/dev/null
mansio --token "$DANA" watch --tenant "$T" --topic facts.principal --consumer audit --until-caught-up \
  | jq -s -e 'length == 3
    and map(select(.type == "mansio.principal.created") | .data.principal.name)
      == ["planner", "worker", "dana"]
    and all(.[]; .principalname == "mansio")'
```

The planner's publishes carry `agent:planner`, stamped from its credential,
never from the body. The worker sees both pieces of news from the planner.
Then it runs a command for each piece of news with `mansio watch -- CMD`, its
credential in its own environment: the command it starts gets no
`MANSIO_TOKEN` (`mansio work run -- CMD` does the same), so it cannot call
mansio and no envelope is handled. `MANSIO_WATCH_ATTEMPTS=1` makes the watch
give up after one failed run, with status 3; by default it tries the same
envelope again without end, even past `--wait`. A command that should call
mansio needs its own credential under another name. The worker then holds the
job under a lease, which it extends to a minute. Dana sees exactly the three credentials
you minted, each recorded as made by `service:mansio`; the refused mints of
step 2 left no record.

## 5. Rotate a credential

There is no rotate command. You revoke the principal, then mint the same kind
and name again: the name is free once the old credential is gone. Named
consumer places belong to the kind and name, so they carry over. A lease the
old credential held ends at the revocation, and its item is tried again after
the backoff, as after a lease that ran out.

```bash
OLD=$WORKER
ID=$(mansio principals list --tenant "$T" | jq -r 'select(.kind == "agent" and .name == "worker") | .id')
mansio principals revoke --id "$ID" | jq -e '.name == "worker"'
if mansio --token "$OLD" poll --tenant "$T" --topic facts.news 2>"$MANSIO_DEMO_DIR/err"; then exit 1; fi
grep -q 'refused (401 Unauthorized)' "$MANSIO_DEMO_DIR/err"
mansio poll --tenant "$T" --topic facts.work | jq -s -e --arg i "$ITEM" \
  'any(.[]; .type == "mansio.work.expired" and .itemid == $i and .data.reason == "revoked")'
WORKER=$(mansio principals create --kind agent --name worker --tenant "$T" --scopes "$WORKER_SCOPES" \
  | jq -r .credential)
NEXT=$(mansio --token "$WORKER" poll --tenant "$T" --topic facts.news --offsets | jq -s 'last.offset + 1')
mansio --token "$WORKER" consumers get --tenant "$T" --topic facts.news --consumer reader \
  | jq -e --argjson n "$NEXT" '.next == $n'
mansio --token "$WORKER" work show --tenant "$T" --queue jobs --item "$ITEM" | jq -e '.state == "backoff"'
mansio --token "$WORKER" work pull --tenant "$T" --queue jobs --consumer w1 --wait 10 \
  >"$MANSIO_DEMO_DIR/claim.json"
jq -e --arg i "$ITEM" '.item.itemid == $i and .item.attempt == 2' "$MANSIO_DEMO_DIR/claim.json"
mansio --token "$WORKER" work ack --tenant "$T" --queue jobs --item "$ITEM" --consumer w1 \
  --lease-id "$(jq -r .lease_id "$MANSIO_DEMO_DIR/claim.json")" >/dev/null
mansio --token "$DANA" watch --tenant "$T" --topic facts.principal --consumer audit --until-caught-up \
  | jq -s -e 'map([.type, .data.principal.name, (.data.reason // "")])
      == [["mansio.principal.revoked", "worker", "requested"], ["mansio.principal.created", "worker", ""]]'
```

The old credential is refused at once with a 401. You see on `facts.work` that
the job the old credential held expired with reason `revoked`. The new worker
credential reads `facts.news` from where the old one stopped, finds the job in
backoff, claims it again as attempt 2 once the backoff ends, and finishes it.
Dana sees only what changed since she last looked: the old worker credential
revoked, and a new one minted. Between the revoke and the new mint the worker
has no working credential, so pick a moment when it holds no lease.

## 6. A credential that runs out

An agent credential always has an end. When it passes, the credential is
refused, but the principal stays in the list until the server's sweep revokes
it, every `credential_sweep_seconds` (a minute by default). Until then the same
kind and name cannot be minted again, so you revoke the expired one first.

```bash
PROBE=$(mansio principals create --kind agent --name probe --tenant "$T" --ttl-seconds 2 \
  --scopes '[{"topic":"facts.news","verbs":["subscribe"]}]' | jq -r .credential)
mansio --token "$PROBE" poll --tenant "$T" --topic facts.news | jq -s -e 'length == 2'
refused=
for _ in 1 2 3 4 5 6; do
  if ! mansio --token "$PROBE" poll --tenant "$T" --topic facts.news >/dev/null 2>"$MANSIO_DEMO_DIR/err"; then
    refused=1
    break
  fi
  sleep 1
done
[ -n "$refused" ]
grep -q 'refused (401 Unauthorized)' "$MANSIO_DEMO_DIR/err"
curl -fsS --max-time 5 -H "Authorization: Bearer $MANSIO_TOKEN" "$MANSIO_URL/v1/settings" \
  | jq -e '.credential_sweep_seconds == 60 and .agent_credential_ttl_seconds == 3600'
PROBE_SCOPES='[{"topic":"facts.news","verbs":["subscribe"]}]'
if ! mansio principals create --kind agent --name probe --tenant "$T" --scopes "$PROBE_SCOPES" \
    >/dev/null 2>"$MANSIO_DEMO_DIR/err"; then
  # The sweep has not run since the credential ran out.
  grep -q 'refused (409 Conflict): conflict: agent:probe already has a credential in acme' "$MANSIO_DEMO_DIR/err"
  ID=$(mansio principals list --tenant "$T" | jq -r 'select(.kind == "agent" and .name == "probe") | .id')
  mansio principals revoke --id "$ID" >/dev/null
  mansio principals create --kind agent --name probe --tenant "$T" --scopes "$PROBE_SCOPES" >/dev/null
else
  # The sweep ran first and revoked it with reason expired.
  mansio poll --tenant "$T" --topic facts.principal | jq -s -e 'any(.[];
    .type == "mansio.principal.revoked" and .data.principal.name == "probe" and .data.reason == "expired")'
fi
mansio principals list --tenant "$T" | jq -s -e 'map(select(.name == "probe")) | length == 1'
```

The probe read the two pieces of news, then was refused with a 401 within a
few seconds. You saw the sweep and agent ttl settings, then a 409 for the same
name until you revoked the expired principal (unless the sweep had already run),
and then a fresh `agent:probe`. To keep an agent working past its end, you mint
it again before then, or give it a longer `--ttl-seconds`.

## 7. Revoke a credential

When an agent is done, or its credential may have leaked, you revoke it.

```bash
ID=$(mansio principals list --tenant "$T" | jq -r 'select(.kind == "agent" and .name == "planner") | .id')
mansio principals revoke --id "$ID" | jq -e '.kind == "agent" and .name == "planner"'
if mansio --token "$PLANNER" publish --tenant "$T" --topic facts.news --type news.posted \
  --source planner --data '{"n":3}' 2>"$MANSIO_DEMO_DIR/err"; then exit 1; fi
grep -q 'refused (401 Unauthorized)' "$MANSIO_DEMO_DIR/err"
mansio --token "$WORKER" poll --tenant "$T" --topic facts.news | jq -s -e 'length == 2'
mansio --token "$DANA" watch --tenant "$T" --topic facts.principal --consumer audit --until-caught-up \
  | jq -s -e 'map(select(.data.principal.name == "planner"))
      | map([.type, .data.reason, .principalkind, .principalname])
        == [["mansio.principal.revoked", "requested", "service", "mansio"]]'
[ "$(mansio principals list --tenant "$T" | jq -s 'map(.name) | sort | join(",")')" = '"dana,probe,worker"' ]
```

The planner is refused at once and its third piece of news never lands. The
worker still reads, untouched. Dana sees the planner's credential revoked on
request, by you. The list now holds Dana, the probe and the worker.

## The same over HTTP

Every request carries `Authorization: Bearer <credential>`.

| Step | Method and path | Scope needed |
| --- | --- | --- |
| Is the server up | `GET /healthz` | none |
| Read the settings | `GET /v1/settings` | any credential |
| Mint a credential | `POST /v1/principals` with `{"kind","name","tenant","scopes","ttl_seconds"}` | admin |
| List principals | `GET /v1/principals?tenant=acme` | admin |
| Revoke a credential | `DELETE /v1/principals/{id}` | admin |
| Publish news | `POST /v1/tenants/acme/topics/facts.news/messages` | `publish` on the topic |
| Publish a job | `POST /v1/tenants/acme/work/jobs/items` | `publish` on `work.jobs` |
| Read a topic | `GET /v1/tenants/acme/topics/{topic}/messages?offset=0` | `subscribe` (or `claim` on a work topic) |
| Where a named consumer stands | `GET /v1/tenants/acme/topics/{topic}/consumers/{consumer}` | `subscribe` |
| Move a named consumer's place | `POST /v1/tenants/acme/topics/{topic}/consumers/{consumer}/commit` | `subscribe` |
| Claim a job | `POST /v1/tenants/acme/work/jobs/pull` | `claim` on `work.jobs` |
| Extend a lease | `POST /v1/tenants/acme/work/jobs/items/{item}/extend` | `claim` on `work.jobs` |
| Show a job | `GET /v1/tenants/acme/work/jobs/items/{item}` | `claim` or `subscribe` on `work.jobs` |
| Finish a job | `POST /v1/tenants/acme/work/jobs/items/{item}/ack` | `claim` on `work.jobs` |

## What mansio does not do here

- It starts no machine or process: each agent and person runs wherever you run
  them, with the credential you gave it.
- It carries no prompts, roles or plans. A scope says which topics and verbs a
  credential may use, not what the agent is for.
- Delivery is at least once: a job whose holder was revoked is handed out
  again, so its work may run twice.
- It has no rotate command and no overlap: between the revoke and the new mint
  the principal has no working credential, and its leases end.
- A credential cannot ask what it is: there is no command that tells its
  holder its principal, tenant, scopes or expiry.
- It keeps no copy of a credential to hand out again, and renews none before
  it runs out.
- An expired credential is refused at once, but its kind and name stay taken
  until the sweep revokes it, up to a minute later by default.
- The admin token is one static secret for every tenant, changed only by
  restarting the server.

## What is left to you

- Identity: decide each principal's kind, name, tenant and scopes; mint its
  credential with the admin token; deliver it to that agent or person and keep
  it safe, since mansio shows it once; mint agent credentials again before they
  run out; rotate at a moment the principal holds no lease; revoke a person's
  credential yourself when they leave, since it never runs out unless you gave
  it a ttl; keep principal ids, or look them up with `principals list`, to
  revoke them.
- Governance: mansio enforces scopes, nothing more. Who may have which scopes,
  who may ask you for a credential, and when one must be revoked are your
  rules, kept outside mansio. Anyone with the admin token can do all of it.
- Observability: `facts.principal` records each mint and revocation, and every
  publish carries the principal that sent it. Reading that history, keeping it,
  and turning it into a view of who did what is yours to build.
