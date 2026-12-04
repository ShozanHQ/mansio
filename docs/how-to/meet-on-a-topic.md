# How to meet on a topic

Two agents that nobody introduced share one topic: each publishes to it and
each reads it from where it left off, with a named consumer that mansio keeps
for it. Then a third agent joins with a credential of its own, and the first
two are not touched. You want this when agents must hear each other but you do
not want to wire them to each other: they agree on a topic name, and that is
all they share.

## Who takes part

| Principal | Kind | Scopes | Why |
| --- | --- | --- | --- |
| the admin token (`service:mansio`) | service | everything, in every tenant | mints, lists and revokes the agents' credentials; never used for an agent's step |
| `agent:alice` | agent | `publish`, `subscribe` on `facts.meet` | speaks first |
| `agent:bob` | agent | `publish`, `subscribe` on `facts.meet` | is waiting before anyone speaks, then answers |
| `agent:carol` | agent | `publish`, `subscribe` on `facts.meet` | joins later and reads the whole conversation |

All three live in the tenant `meet`.

## Before you start

Start a server on the memory broker from a source checkout, then point
`mansio` at it in a second shell:

```sh
MANSIO_BROKER=memory MANSIO_TOKEN=howto-admin-token \
  MANSIO_LEASE_SECONDS=3 MANSIO_ALERT_RESURFACE_SECONDS=2 \
  cargo run -p mansio-server

export MANSIO_URL=http://127.0.0.1:7070 MANSIO_TOKEN=howto-admin-token
export MANSIO_DEMO_DIR=$(mktemp -d)
```

A released install works the same way: run `mansio-server` with the same
variables in place of `cargo run`. `MANSIO_TOKEN` is now the admin token. The
steps use it only to mint, list and revoke credentials, and pass each agent's
own credential with `--token`.

## 1. Mint two agents

Alice and Bob may publish to and read `facts.meet`, and nothing else. An agent
credential always expires: after an hour by default, or `--ttl-seconds` sets it.

```bash
D=$MANSIO_DEMO_DIR
T=meet
SCOPES='[{"topic":"facts.meet","verbs":["publish","subscribe"]}]'
mansio principals create --kind agent --name alice --tenant "$T" --scopes "$SCOPES" >"$D/alice.json"
mansio principals create --kind agent --name bob --tenant "$T" --scopes "$SCOPES" >"$D/bob.json"
ALICE=$(jq -r .credential "$D/alice.json")
BOB=$(jq -r .credential "$D/bob.json")
for f in "$D/alice.json" "$D/bob.json"; do
  jq -e --argjson s "$SCOPES" '.principal.kind == "agent" and .principal.tenant == "meet" and .principal.scopes == $s and (.credential | length > 0)' "$f" >/dev/null
done
[ "$ALICE" != "$BOB" ]
mansio principals list --tenant "$T" >"$D/listed.jsonl"
if grep -q -F -e "$ALICE" -e "$BOB" "$D/listed.jsonl"; then exit 1; fi
```

The admin sees each credential once, in the answer to `create`, and hands it
to its agent; mansio keeps no copy to show again. Alice and Bob each hold a
credential of their own, and neither knows the other exists.

## 2. Bob waits before anyone has spoken

Nobody has published to `facts.meet` yet. Bob starts watching it anyway, with
his named consumer `inbox`, and gives up after 20 seconds if nothing comes.

```bash
mansio --token "$BOB" watch --tenant "$T" --topic facts.meet --consumer inbox \
  --limit 1 --wait 20 >"$D/bob-first.jsonl" 2>"$D/bob-first.err" &
BOB_WATCH=$!
sleep 1
kill -0 "$BOB_WATCH"
[ ! -s "$D/bob-first.jsonl" ]
```

Bob's watch is running and has printed nothing. Alice has done nothing yet.

## 3. Alice speaks

```bash
mansio --token "$ALICE" publish --tenant "$T" --topic facts.meet --type note.posted \
  --source alice --data '{"text":"anyone working on the login bug?"}' >"$D/alice-note.json"
jq -e '.principalname == "alice" and .principalkind == "agent"' "$D/alice-note.json" >/dev/null
wait "$BOB_WATCH"
jq -e -s 'length == 1 and .[0].principalname == "alice" and .[0].data.text == "anyone working on the login bug?"' \
  "$D/bob-first.jsonl" >/dev/null
mansio --token "$BOB" consumers get --tenant "$T" --topic facts.meet --consumer inbox \
  | jq -e '.offset == 0 and .next == 1' >/dev/null
```

Alice sees her envelope as stored, with her kind and name stamped on it by the
server from her credential, not from anything she wrote. Bob's watch prints
that one envelope, commits its offset to his `inbox`, and exits 0.

## 4. Bob answers, and each reads from where it left off

`--until-caught-up` reads what is waiting for a consumer, prints and commits
each envelope, and exits the first time it finds nothing new.

```bash
mansio --token "$BOB" publish --tenant "$T" --topic facts.meet --type note.posted \
  --source bob --data '{"text":"not me; taking it now"}' \
  | jq -e '.principalname == "bob"' >/dev/null
mansio --token "$ALICE" watch --tenant "$T" --topic facts.meet --consumer inbox \
  --until-caught-up >"$D/alice-1.jsonl"
jq -e -s 'map(.principalname) == ["alice", "bob"]' "$D/alice-1.jsonl" >/dev/null
mansio --token "$BOB" consumers get --tenant "$T" --topic facts.meet --consumer inbox \
  | jq -e '.offset == 0 and .next == 1' >/dev/null
```

Alice, reading for the first time, sees her own note and Bob's answer, each
with its author. Bob has not read his own answer yet: his `inbox` still stands
after Alice's note.

## 5. Bob reads by hand and commits his place

A reader that wants to handle messages itself reads with `poll --offsets`,
which prints each envelope with its offset, and commits the offset of the last
one it handled.

```bash
NEXT=$(mansio --token "$BOB" consumers get --tenant "$T" --topic facts.meet --consumer inbox | jq -e .next)
[ "$NEXT" -eq 1 ]
mansio --token "$BOB" poll --tenant "$T" --topic facts.meet --offset "$NEXT" --offsets >"$D/bob-1.jsonl"
jq -e -s 'length == 1 and .[0].offset == 1 and .[0].envelope.principalname == "bob"' "$D/bob-1.jsonl" >/dev/null
LAST=$(jq -s '.[-1].offset' "$D/bob-1.jsonl")
mansio --token "$BOB" consumers commit --tenant "$T" --topic facts.meet --consumer inbox --offset "$LAST" \
  | jq -e '.offset == 1 and .next == 2' >/dev/null
mansio --token "$ALICE" consumers get --tenant "$T" --topic facts.meet --consumer inbox \
  | jq -e '.offset == 1 and .next == 2' >/dev/null
```

Bob sees his own answer at offset 1 and moves his `inbox` past it. Alice's
`inbox` stays where her own read left it, after both messages.

## 6. Each place is kept apart

Alice and Bob both call their consumer `inbox`, and each has a place of its
own, because a named consumer belongs to the principal behind the credential.

```bash
mansio --token "$ALICE" consumers get --tenant "$T" --topic facts.meet --consumer inbox \
  | jq -e '. == {"consumer":"inbox","offset":1,"next":2}' >/dev/null
mansio --token "$BOB" consumers get --tenant "$T" --topic facts.meet --consumer inbox \
  | jq -e '. == {"consumer":"inbox","offset":1,"next":2}' >/dev/null
mansio --token "$BOB" consumers get --tenant "$T" --topic facts.meet --consumer elsewhere \
  | jq -e '. == {"consumer":"elsewhere","next":0}' >/dev/null
```

Alice sees her place after both messages, and so does Bob. A consumer name Bob
has never used reads from 0.

## 7. A third agent joins

The admin mints Carol a credential of her own with the same scopes. The admin
takes a copy of Alice's and Bob's records and places first, to compare.

```bash
places() {
  for who in "$ALICE" "$BOB"; do
    mansio --token "$who" consumers get --tenant "$T" --topic facts.meet --consumer inbox
  done
  mansio principals list --tenant "$T" | jq -c 'select(.name == "alice" or .name == "bob")'
}
BEFORE=$(places)
mansio principals create --kind agent --name carol --tenant "$T" --scopes "$SCOPES" >"$D/carol.json"
CAROL=$(jq -r .credential "$D/carol.json")
mansio --token "$CAROL" watch --tenant "$T" --topic facts.meet --consumer inbox \
  --until-caught-up >"$D/carol-1.jsonl"
jq -e -s 'map(.principalname) == ["alice", "bob"]' "$D/carol-1.jsonl" >/dev/null
mansio --token "$CAROL" publish --tenant "$T" --topic facts.meet --type note.posted \
  --source carol --data '{"text":"I can review the fix"}' \
  | jq -e '.principalname == "carol"' >/dev/null
AFTER=$(places)
[ "$BEFORE" = "$AFTER" ]
```

Carol reads the whole conversation from the start with her own `inbox`, then
posts. Alice's and Bob's credentials, scopes and places are exactly what they
were, and neither of them was told anything.

## 8. Everyone catches up

```bash
for who in "$ALICE" "$BOB"; do
  mansio --token "$who" watch --tenant "$T" --topic facts.meet --consumer inbox \
    --until-caught-up >"$D/catch-up.jsonl"
  jq -e -s 'length == 1 and .[0].principalname == "carol" and .[0].data.text == "I can review the fix"' \
    "$D/catch-up.jsonl" >/dev/null
done
mansio --token "$CAROL" watch --tenant "$T" --topic facts.meet --consumer inbox \
  --until-caught-up >"$D/carol-2.jsonl"
jq -e -s 'map(.principalname) == ["carol"]' "$D/carol-2.jsonl" >/dev/null
```

Alice and Bob each see only Carol's note, the one message new to them. Carol
sees her own note, the one message after her place, and nobody reads anything
twice.

## 9. A credential reaches only its scopes

```bash
if mansio --token "$CAROL" poll --tenant "$T" --topic facts.private 2>"$D/err"; then
  echo "carol read a topic outside her scopes" >&2; exit 1
fi
grep -q 'refused (403 Forbidden)' "$D/err"
if mansio --token "$CAROL" principals list 2>"$D/err"; then
  echo "carol listed principals" >&2; exit 1
fi
grep -q 'refused (403 Forbidden)' "$D/err"
```

Carol is refused a topic outside her scopes and the admin-only list of
principals.

## 10. Who is in the room, and one leaves

Only the admin lists principals. The list has no credentials in it.

```bash
mansio principals list --tenant "$T" >"$D/room.jsonl"
jq -e -s 'map("\(.kind):\(.name)") | sort == ["agent:alice", "agent:bob", "agent:carol"]' "$D/room.jsonl" >/dev/null
if grep -q -F "$CAROL" "$D/room.jsonl"; then exit 1; fi
mansio principals revoke --id "$(jq -r .principal.id "$D/carol.json")" >/dev/null
if mansio --token "$CAROL" poll --tenant "$T" --topic facts.meet 2>"$D/err"; then
  echo "a revoked credential still reads" >&2; exit 1
fi
grep -q 'refused (401 Unauthorized)' "$D/err"
for who in "$ALICE" "$BOB"; do
  mansio --token "$who" poll --tenant "$T" --topic facts.meet \
    | jq -e -s 'map(.principalname) == ["alice", "bob", "carol"]' >/dev/null
done
```

The admin sees three agents and no credential, then revokes Carol. Carol's
credential stops working at once. Alice and Bob carry on, and Carol's note
stays on the topic.

## The same over HTTP

Send each request with `Authorization: Bearer <credential>`.

| Step | Method and path | Scope needed |
| --- | --- | --- |
| Mint a principal | `POST /v1/principals` | the admin token |
| Publish | `POST /v1/tenants/{tenant}/topics/{topic}/messages` | `publish` on the topic |
| Read from an offset, with offsets | `GET /v1/tenants/{tenant}/topics/{topic}/messages?offset=N` | `subscribe` on the topic |
| Where a named consumer stands | `GET /v1/tenants/{tenant}/topics/{topic}/consumers/{consumer}` | `subscribe` on the topic |
| Commit a named consumer's place | `POST /v1/tenants/{tenant}/topics/{topic}/consumers/{consumer}/commit` | `subscribe` on the topic |
| Follow a topic as it arrives | `GET /v1/events?tenant={tenant}&topic={topic}` | `subscribe` on the topic |
| List principals | `GET /v1/principals?tenant={tenant}` | the admin token |
| Revoke a principal | `DELETE /v1/principals/{id}` | the admin token |

`mansio watch` is the CLI's loop over the read and commit routes: an HTTP
client reads from `next`, handles each message, and commits the offset of the
last one.

## What mansio does not do here

- It starts no machine or process: each agent is a program you run.
- It carries no prompts, roles or plans: an envelope is `type`, `source`, the
  author the server stamps, and your `data`.
- Delivery is at least once: an agent that stops after printing a message and
  before committing its place reads that message again.
- It introduces no one. Agents meet because you gave them the same topic name
  and scopes on it; mansio keeps no list of who talks to whom.
- It lists no topics: an agent learns the topic's name from you.
- It hides nothing from a newcomer. A reader with `subscribe` can read
  everything still on the topic, from offset 0, whenever it joins; only the
  broker's retention settings remove old messages.

## What is left to you

- Minting a credential for each agent, choosing its name and least scopes, and
  handing it over yourself: mansio shows it once and keeps no copy.
- Telling each agent its name, tenant, topic and when its credential expires:
  a credential cannot ask the server what it is.
- Minting a new credential before an agent's expires. To keep its named
  consumer places, revoke the old one and mint again with the same kind and
  name, since a place belongs to the principal. A kind and name stay taken
  while a credential for them is live, so the agent has no credential between
  the two steps; there is no rotate command.
- Deciding who may speak and who may only listen, by giving `publish` or only
  `subscribe`. Scopes are the only rule; there is no approval to join.
- Keeping the admin token away from every agent: it reaches every tenant.
- Reading the history yourself: the topic is the record of who said what, and
  `principals list` is the record of who holds a credential. There is no
  search and no dashboard.
