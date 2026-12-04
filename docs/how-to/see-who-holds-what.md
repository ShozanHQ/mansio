# How to see who holds what, and catch up after being away

Workers take items from one queue under leases. A person on duty, with a
credential that can only read, sees which worker holds which item and until
when. The person then goes away, and on coming back reads only what happened
since, from a named consumer whose place mansio keeps. You want this when
several agents share a queue and someone has to answer "who has it, and what
changed while I was gone" without asking the agents.

## Who takes part

| Principal | Kind | Scopes | Why |
| --- | --- | --- | --- |
| `ci` | service | `publish` on `work.builds` | puts build requests on the queue |
| `worker-1` | agent | `claim` on `work.builds` | takes items, extends, acks and releases them |
| `worker-2` | agent | `claim` on `work.builds` | the same, as a second worker |
| `ops` | person | `subscribe` on `work.builds` and on `facts.work` | sees the queue and reads what happened, and can change nothing |

## Before you start

Start a server from a source checkout, in its own terminal, then point
`mansio` at it in the terminal you run the steps in. A released install works
the same way: start `mansio-server` with the same variables.

```sh
MANSIO_BROKER=memory MANSIO_TOKEN=howto-admin-token \
  MANSIO_LEASE_SECONDS=3 MANSIO_ALERT_RESURFACE_SECONDS=2 \
  cargo run -p mansio-server

export MANSIO_URL=http://127.0.0.1:7070 MANSIO_TOKEN=howto-admin-token
export MANSIO_DEMO_DIR=$(mktemp -d)
```

The short lease is there so that step 5 does not wait five minutes for a
lease to run out.

## 1. Mint one credential per principal

The admin token mints the four credentials and is not used again.

```bash
D=$MANSIO_DEMO_DIR
T=shop
mint() { # kind, name, scopes
  mansio principals create --kind "$1" --name "$2" --tenant "$T" --scopes "$3" | jq -r .credential
}
CI=$(mint service ci '[{"topic":"work.builds","verbs":["publish"]}]')
W1=$(mint agent worker-1 '[{"topic":"work.builds","verbs":["claim"]}]')
W2=$(mint agent worker-2 '[{"topic":"work.builds","verbs":["claim"]}]')
OPS=$(mint person ops '[{"topic":"work.builds","verbs":["subscribe"]},{"topic":"facts.work","verbs":["subscribe"]}]')
mansio principals list --tenant "$T" | jq -s -e \
  'map("\(.kind):\(.name)") | sort == ["agent:worker-1","agent:worker-2","person:ops","service:ci"]'
mansio --token "$OPS" watch --tenant "$T" --topic facts.work --consumer desk --until-caught-up >"$D/desk-0.jsonl"
test ! -s "$D/desk-0.jsonl"
```

Each principal holds only its own credential. `ops` reads the work facts
under its consumer `desk` before anything has happened, sees nothing, and the
read ends at once.

## 2. Two items, two workers

`ci` publishes items A and B. Each worker claims one, and extends its lease to
60 seconds, as a worker does before a long step.

```bash
A=11111111-1111-4111-8111-111111111111
B=22222222-2222-4222-8222-222222222222
for id in "$A" "$B"; do
  mansio --token "$CI" work publish --tenant "$T" --queue builds --type build.requested \
    --source ci --id "$id" --data '{"repo":"site"}' \
    | jq -e --arg id "$id" '.itemid == $id and .principalkind == "service" and .principalname == "ci"'
done
mansio --token "$W1" work pull --tenant "$T" --queue builds --consumer w1 --wait 5 >"$D/w1.json"
mansio --token "$W1" work extend --tenant "$T" --queue builds --item "$A" --consumer w1 \
  --lease-id "$(jq -r .lease_id "$D/w1.json")" --seconds 60 | jq -e '.type == "mansio.work.extended"'
mansio --token "$W2" work pull --tenant "$T" --queue builds --consumer w2 --wait 5 >"$D/w2.json"
mansio --token "$W2" work extend --tenant "$T" --queue builds --item "$B" --consumer w2 \
  --lease-id "$(jq -r .lease_id "$D/w2.json")" --seconds 60 | jq -e '.type == "mansio.work.extended"'
jq -e --arg a "$A" '.item.itemid == $a' "$D/w1.json"
jq -e --arg b "$B" '.item.itemid == $b' "$D/w2.json"
```

`ci` sees each item stored under its own name. `worker-1` holds A and
`worker-2` holds B, each under a lease id only it knows. `ops` has looked at
nothing yet.

## 3. See who holds what

```bash
mansio --token "$OPS" work list --tenant "$T" --queue builds --state leased >"$D/leased.json"
jq -e --arg a "$A" --arg b "$B" \
  '[.items[] | [.item_id, .holder, .consumer]] == [[$a,"agent:worker-1","w1"],[$b,"agent:worker-2","w2"]]' \
  "$D/leased.json"
jq -e '[.items[] | .expires_at | type] == ["string","string"]' "$D/leased.json"
jq -e '[.items[] | has("lease_id")] == [false,false]' "$D/leased.json"
mansio --token "$OPS" work show --tenant "$T" --queue builds --item "$A" \
  | jq -e '.state == "leased" and .holder == "agent:worker-1" and .publisher == "service:ci" and .envelope.data.repo == "site"'
mansio --token "$W2" work list --tenant "$T" --queue builds --state leased \
  | jq -e --slurpfile o "$D/leased.json" '.items == $o[0].items'
if mansio --token "$CI" work list --tenant "$T" --queue builds 2>"$D/err" >/dev/null; then
  echo "ci listed the queue" >&2; exit 1
fi
grep -q 'refused (403 Forbidden)' "$D/err"
```

`ops` sees that `worker-1` holds A and `worker-2` holds B, under which
consumer, until when, and who published each item. It never sees a lease id,
so it cannot act for a worker. `worker-2` sees the same list, because `claim`
lets a worker read the queue it works on. `ci` is refused: `publish` alone
does not let it read.

## 4. Read what has happened, as a named consumer

Every claim, extension, ack, release and expiry is a fact on `facts.work`,
written by mansio and naming who did it. `--until-caught-up` reads what is
waiting for `desk`, commits each fact after printing it, and stops.

```bash
mansio --token "$OPS" watch --tenant "$T" --topic facts.work --consumer desk --until-caught-up >"$D/desk-1.jsonl"
jq -s -e '[.[] | [.type, .principalname]] == [
  ["mansio.work.claimed","worker-1"], ["mansio.work.extended","worker-1"],
  ["mansio.work.claimed","worker-2"], ["mansio.work.extended","worker-2"]]' "$D/desk-1.jsonl"
mansio --token "$OPS" consumers get --tenant "$T" --topic facts.work --consumer desk \
  | jq -e '.offset == 3 and .next == 4'
```

`ops` has read the two claims and the two extensions, and `desk` now stands
after the fourth fact, at offset 3.

## 5. While ops is away

`worker-1` finishes A. `worker-2` gives B back. `worker-1` takes B, then stops
without extending, as a crashed worker would, and its 3 second lease runs out.

```bash
mansio --token "$W1" work ack --tenant "$T" --queue builds --item "$A" --consumer w1 \
  --lease-id "$(jq -r .lease_id "$D/w1.json")" | jq -e '.type == "mansio.work.acked"'
mansio --token "$W2" work release --tenant "$T" --queue builds --item "$B" --consumer w2 \
  --lease-id "$(jq -r .lease_id "$D/w2.json")" --reason "out of disk" \
  | jq -e '.type == "mansio.work.released"'
mansio --token "$W1" work pull --tenant "$T" --queue builds --consumer w1 --wait 5 >"$D/w1-b.json"
jq -e --arg b "$B" '.item.itemid == $b' "$D/w1-b.json"
state=leased
for _ in 1 2 3 4 5 6 7 8 9 10; do
  state=$(mansio --token "$OPS" work show --tenant "$T" --queue builds --item "$B" | jq -r .state)
  [ "$state" = backoff ] && break
  sleep 1
done
test "$state" = backoff
```

`worker-1` sees its ack, then holds B until its lease ends. `worker-2` holds
nothing. `ops` has read none of this: the loop that waits for the lease to
run out only stands in for time passing, and does not move `desk`.

## 6. Come back and catch up

First see where `desk` stands and what is waiting after it, with the offset of
each fact, without moving `desk`. Then read it as `desk`, which commits.

```bash
next=$(mansio --token "$OPS" consumers get --tenant "$T" --topic facts.work --consumer desk | jq .next)
test "$next" -eq 4
mansio --token "$OPS" poll --tenant "$T" --topic facts.work --offset "$next" --offsets >"$D/waiting.jsonl"
jq -s -e --arg a "$A" --arg b "$B" '[.[] | [.offset, .envelope.type, .envelope.subject, .envelope.principalname]] == [
  [4,"mansio.work.acked",$a,"worker-1"],
  [5,"mansio.work.released",$b,"worker-2"],
  [6,"mansio.work.claimed",$b,"worker-1"],
  [7,"mansio.work.expired",$b,"mansio-engine"]]' "$D/waiting.jsonl"
mansio --token "$OPS" watch --tenant "$T" --topic facts.work --consumer desk --until-caught-up >"$D/desk-2.jsonl"
jq -s -e --slurpfile d "$D/desk-2.jsonl" 'map(.envelope.id) == ($d | map(.id))' "$D/waiting.jsonl"
jq -s -e '.[1].data.reason == "out of disk" and .[3].data.holder == "agent:worker-1" and .[3].data.next == "retry"' "$D/desk-2.jsonl"
mansio --token "$OPS" consumers get --tenant "$T" --topic facts.work --consumer desk \
  | jq -e --slurpfile w "$D/waiting.jsonl" '.offset == $w[-1].offset and .next == $w[-1].offset + 1'
```

`ops` reads exactly the four facts that came while it was away: `worker-1`
acked A, `worker-2` released B and why, `worker-1` claimed B, and mansio's own
engine expired that lease. `desk` stands at the last of them.

Then who holds what now, and a second catch-up that finds nothing:

```bash
mansio --token "$OPS" work list --tenant "$T" --queue builds --state leased | jq -e '.items == []'
mansio --token "$OPS" work show --tenant "$T" --queue builds --item "$B" \
  | jq -e '.state == "backoff" and (has("holder") | not) and (.claimable_at | type) == "string"'
mansio --token "$OPS" work show --tenant "$T" --queue builds --item "$A" \
  | jq -e '. == {"item_id":"'"$A"'","state":"finished"}'
mansio --token "$OPS" watch --tenant "$T" --topic facts.work --consumer desk --until-caught-up >"$D/desk-3.jsonl"
test ! -s "$D/desk-3.jsonl"
```

`ops` sees that nobody holds anything, that B waits out its backoff before
anyone may claim it again, and that A is finished; reading again prints
nothing.

## 7. What ops and the workers cannot do

```bash
if mansio --token "$OPS" work pull --tenant "$T" --queue builds --consumer ops 2>"$D/err"; then
  echo "ops claimed an item" >&2; exit 1
fi
grep -q 'refused (403 Forbidden)' "$D/err"
if mansio --token "$W2" poll --tenant "$T" --topic facts.work --offset 0 2>"$D/err"; then
  echo "worker-2 read the facts" >&2; exit 1
fi
grep -q 'refused (403 Forbidden)' "$D/err"
```

`ops` is refused a claim, so it can look without taking work. `worker-2` is
refused the facts: it can list the queue it works on, but not read the record
of who did what.

## The same over HTTP

Every request carries `Authorization: Bearer <credential>`.

| Step | Method and path | Scope needed |
| --- | --- | --- |
| 1. Mint a credential | `POST /v1/principals` | the admin token |
| 1. List principals | `GET /v1/principals?tenant=shop` | the admin token |
| 2. Publish an item | `POST /v1/tenants/shop/work/builds/items` | `publish` on `work.builds` |
| 2. Claim | `POST /v1/tenants/shop/work/builds/pull` | `claim` on `work.builds` |
| 2. Extend | `POST /v1/tenants/shop/work/builds/items/{item}/extend` | `claim` on `work.builds` |
| 3. Who holds what | `GET /v1/tenants/shop/work/builds/items?state=leased` | `subscribe` or `claim` on `work.builds` |
| 3. One item | `GET /v1/tenants/shop/work/builds/items/{item}` | `subscribe` or `claim` on `work.builds` |
| 4, 6. Where desk stands | `GET /v1/tenants/shop/topics/facts.work/consumers/desk` | `subscribe` on `facts.work` |
| 4, 6. Read facts with offsets | `GET /v1/tenants/shop/topics/facts.work/messages?offset=N&count=M` | `subscribe` on `facts.work` |
| 4, 6. Move desk | `POST /v1/tenants/shop/topics/facts.work/consumers/desk/commit` with `{"offset": N}` | `subscribe` on `facts.work` |
| 4, 6. Follow as a stream | `GET /v1/events?tenant=shop&topic=facts.work&from=N` | `subscribe` on `facts.work` |
| 5. Ack | `POST /v1/tenants/shop/work/builds/items/{item}/ack` | `claim` on `work.builds` |
| 5. Release | `POST /v1/tenants/shop/work/builds/items/{item}/release` | `claim` on `work.builds` |

`watch --consumer` is a read of messages from `next` and a commit of each
offset handled. The stream keeps no place of its own: a client that
reconnects sends the last `id` it saw as `Last-Event-ID`.

## What mansio does not do here

- It starts no machine or process: each worker is a process you run.
- It carries no prompts, roles or plans: an item is a `type`, a `source` and
  your `data`.
- Delivery is at least once: a reader that stops between printing a fact and
  committing it reads that fact again.
- It cannot list a tenant's queues or topics, so `ops` sees who holds what
  only on a queue whose name it already knows.
- `work list` is the state of one queue now. Finished items leave it; their
  story is only on `facts.work`, which you read yourself.
- It does not tell you that a worker died. It tells you, as a fact, that a
  lease ran out, and who held it.

## What is left to you

- Identity: decide each principal's kind, name and scopes, mint each
  credential with the admin token, hand it over, and rotate or revoke it
  yourself. An agent credential expires, so you mint a new one in time.
  There is no rotate: you revoke and mint again, and `desk` belongs to the
  principal, so a person minted under a new name starts reading from the
  first fact.
- Governance: the only rules are topics and verbs. "Ops may look but not
  touch" is the absence of `claim`, and there are no roles or groups to put a
  second person on duty except another credential with the same scopes.
- Observability: there is no dashboard and no history search. A view of who
  holds what over time, an alert when a lease runs out, or a report of who
  did what last week is a program you write on `work list` and `facts.work`.
