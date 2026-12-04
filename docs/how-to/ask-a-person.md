# How to ask a person

An agent raises an alert, and the alert keeps coming back until a person
answers it. Only a credential with `ack` on `alerts` may answer, so an agent
that can read the alert cannot make it go away. You want this when an agent
hits something it must not decide alone, such as a full disk or a failed
payment run, and a person has to say they have seen it.

## Who takes part

| Principal | Kind | Scopes | Why |
|---|---|---|---|
| you | the admin token | everything | you mint the other three credentials |
| `agent:monitor` | agent | `publish` on `alerts` | it raises the alert |
| `person:dana` | person | `subscribe` and `ack` on `alerts`, `subscribe` on `facts.alert` | she is paged and answers |
| `agent:helper` | agent | `subscribe` on `alerts` | it reads alerts but must not answer them |

## Before you start

Start a server from a source checkout in a second terminal. The short
resurface interval makes an open alert come back every two seconds; the
default is an hour.

```sh
MANSIO_BROKER=memory MANSIO_TOKEN=change-me-admin-token \
  MANSIO_LEASE_SECONDS=3 MANSIO_ALERT_RESURFACE_SECONDS=2 \
  cargo run -p mansio-server
```

Then, in the terminal where you run the steps:

```sh
export MANSIO_URL=http://127.0.0.1:7070 MANSIO_TOKEN=change-me-admin-token
export MANSIO_DEMO_DIR=$(mktemp -d)
```

A released install works the same way: run `mansio-server` with the same
variables in place of `cargo run -p mansio-server`.

## 1. Mint one credential per principal

Each credential is printed once, in `.credential`; mansio keeps no copy.

```bash
T=ops
MONITOR=$(mansio principals create --kind agent --name monitor --tenant "$T" \
  --scopes '[{"topic":"alerts","verbs":["publish"]}]' | jq -r .credential)
DANA=$(mansio principals create --kind person --name dana --tenant "$T" \
  --scopes '[{"topic":"alerts","verbs":["subscribe","ack"]},{"topic":"facts.alert","verbs":["subscribe"]}]' \
  | jq -r .credential)
HELPER=$(mansio principals create --kind agent --name helper --tenant "$T" \
  --scopes '[{"topic":"alerts","verbs":["subscribe"]}]' | jq -r .credential)
mansio principals list --tenant "$T" \
  | jq -s -e 'map({(.kind + ":" + .name): [.scopes[] | .topic + "=" + (.verbs | join(","))]}) | add
      == {"agent:monitor": ["alerts=publish"],
          "person:dana": ["alerts=subscribe,ack", "facts.alert=subscribe"],
          "agent:helper": ["alerts=subscribe"]}'
EVERY=$(curl -fsS --max-time 5 -H "Authorization: Bearer $DANA" "$MANSIO_URL/v1/settings" \
  | jq -r .alert_resurface_seconds)
[ "$EVERY" -gt 0 ]
```

You see three principals, each with only its own scopes. The monitor, Dana and
the helper each hold one credential and have seen nothing yet; Dana has read
the server's resurface interval, which any credential may read.

## 2. Dana starts her pager

A pager is a `watch` on `facts.alert` with a command of Dana's own. Here the
command writes a line to a file; in real use it would reach Dana however you
choose. Its named consumer keeps its place on the server, so after a restart
it carries on after the last fact it handled. Nobody has written to
`facts.alert` yet, and `watch` waits for it. This one stops after two facts or
after 20 seconds, whichever comes first. A failed command is run again after
a wait that doubles, and `--wait` does not cut that wait short, so
`MANSIO_WATCH_ATTEMPTS=3` makes a broken command end the pager instead.

```bash
MANSIO_WATCH_ATTEMPTS=3 mansio --token "$DANA" watch --tenant "$T" --topic facts.alert \
  --consumer dana-pager --limit 2 --wait 20 -- \
  sh -c 'jq -r ".type + \" \" + .subject" >>"$MANSIO_DEMO_DIR/pager.log"' \
  >/dev/null 2>"$MANSIO_DEMO_DIR/pager.err" &
PAGER=$!
trap 'kill "$PAGER" 2>/dev/null || true' EXIT
kill -0 "$PAGER"
```

Dana's pager is running and has paged nobody. The monitor and the helper see
nothing.

## 3. The agent raises an alert

```bash
ALERT=$(mansio --token "$MONITOR" alerts publish --tenant "$T" --type disk.full \
  --source monitor --subject db-1 --data '{"host":"db-1","free_percent":3}' | jq -r .id)
mansio --token "$DANA" poll --tenant "$T" --topic alerts \
  | jq -s -e --arg a "$ALERT" 'length == 1 and .[0].id == $a
      and .[0].principalkind == "agent" and .[0].principalname == "monitor"'
mansio --token "$HELPER" poll --tenant "$T" --topic alerts \
  | jq -s -e --arg a "$ALERT" 'length == 1 and .[0].id == $a'
if mansio --token "$MONITOR" poll --tenant "$T" --topic alerts 2>"$MANSIO_DEMO_DIR/err"; then exit 1; fi
grep -q 'refused (403' "$MANSIO_DEMO_DIR/err"
```

The monitor gets the alert back as stored, and is refused when it tries to
read `alerts`. Dana sees one alert, stamped `agent:monitor` by the server. The
helper sees the same one alert.

## 4. Nobody answers, so it comes back

Each interval without an answer adds a `mansio.alert.resurfaced` fact on
`facts.alert`, written by `service:mansio-engine`, with the alert id as its
subject. The alert itself is not sent again on `alerts`. Dana's pager runs
once per fact.

```bash
if ! wait "$PAGER"; then cat "$MANSIO_DEMO_DIR/pager.err" >&2; exit 1; fi
[ "$(grep -c "^mansio.alert.resurfaced $ALERT\$" "$MANSIO_DEMO_DIR/pager.log")" -eq 2 ]
mansio --token "$DANA" consumers get --tenant "$T" --topic facts.alert --consumer dana-pager \
  | jq -e '.offset == 1 and .next == 2'
mansio --token "$DANA" poll --tenant "$T" --topic facts.alert --count 1 \
  | jq -e '.principalkind == "service" and .principalname == "mansio-engine"'
mansio --token "$DANA" poll --tenant "$T" --topic alerts | jq -s -e 'length == 1'
if mansio --token "$HELPER" poll --tenant "$T" --topic facts.alert 2>"$MANSIO_DEMO_DIR/err"; then exit 1; fi
grep -q 'refused (403' "$MANSIO_DEMO_DIR/err"
```

Dana's pager has run twice for the alert, and her consumer stands after the
second fact. The facts are by `service:mansio-engine`, and `alerts` still holds
one alert. The helper is refused on `facts.alert`, so it cannot tell that the
alert came back. The monitor sees nothing.

## 5. Find the alerts still open

An alert is open while `alerts` holds it and `facts.alert` holds no
`mansio.alert.acknowledged` for its id. No command lists open alerts, so you
join the two topics yourself. `poll` reads at most the server's
`poll_default_count` (100) a call; past that, page with `--offset`.

```bash
open_alerts() {
  mansio --token "$DANA" poll --tenant "$T" --topic alerts >"$MANSIO_DEMO_DIR/alerts.jsonl"
  mansio --token "$DANA" poll --tenant "$T" --topic facts.alert >"$MANSIO_DEMO_DIR/facts.jsonl"
  jq -n -c --slurpfile a "$MANSIO_DEMO_DIR/alerts.jsonl" --slurpfile f "$MANSIO_DEMO_DIR/facts.jsonl" \
    '($f | map(select(.type == "mansio.alert.acknowledged") | .subject)) as $done
     | [$a[] | .id as $id | select($done | index($id) | not) | $id]'
}
open_alerts | jq -e --arg a "$ALERT" '. == [$a]'
```

Dana sees one open alert, the monitor's. Nobody else's view changed.

## 6. An agent without the scope tries to answer

```bash
RC=0
mansio --token "$HELPER" alerts ack --tenant "$T" --alert "$ALERT" 2>"$MANSIO_DEMO_DIR/err" || RC=$?
[ "$RC" -eq 1 ]
grep -q 'refused (403 Forbidden)' "$MANSIO_DEMO_DIR/err"
grep -q 'may not acknowledge on alerts' "$MANSIO_DEMO_DIR/err"
open_alerts | jq -e --arg a "$ALERT" '. == [$a]'
```

The helper is refused with status 1 and a 403, and nothing is recorded. Dana
still sees the alert open. The monitor sees nothing.

## 7. The person answers

```bash
mansio --token "$DANA" alerts ack --tenant "$T" --alert "$ALERT" \
  | jq -e --arg a "$ALERT" '.type == "mansio.alert.acknowledged" and .topic == "facts.alert"
      and .subject == $a and .data.acknowledged_by == "person:dana"
      and (.data.acknowledged_at | length > 0)
      and .principalkind == "person" and .principalname == "dana"'
open_alerts | jq -e '. == []'
if mansio --token "$MONITOR" poll --tenant "$T" --topic facts.alert 2>"$MANSIO_DEMO_DIR/err"; then exit 1; fi
grep -q 'refused (403' "$MANSIO_DEMO_DIR/err"
```

Dana sees the acknowledgement she made, with her name and the time, and no
open alert. The helper is not told: it may not read `facts.alert`. The monitor
is not told either, and is refused when it tries to read `facts.alert`; an
agent that should hear the answer needs `subscribe` on `facts.alert`.

## 8. It stops coming back, and only the first answer counts

Read where `facts.alert` ends now, then watch from there for two intervals and
one second more.

```bash
LAST=$(mansio --token "$DANA" poll --tenant "$T" --topic facts.alert --offsets \
  | jq -s -e 'last | .offset')
mansio --token "$DANA" watch --tenant "$T" --topic facts.alert --from $(( LAST + 1 )) \
  --wait $(( EVERY * 2 + 1 )) >"$MANSIO_DEMO_DIR/after.jsonl"
[ ! -s "$MANSIO_DEMO_DIR/after.jsonl" ]
RC=0
mansio --token "$DANA" alerts ack --tenant "$T" --alert "$ALERT" 2>"$MANSIO_DEMO_DIR/err" || RC=$?
[ "$RC" -eq 1 ]
grep -q 'refused (409 Conflict)' "$MANSIO_DEMO_DIR/err"
grep -q 'already acknowledged' "$MANSIO_DEMO_DIR/err"
if mansio --token "$MONITOR" alerts publish --tenant "$T" --id "$ALERT" --type disk.full \
  --source monitor --subject db-1 2>"$MANSIO_DEMO_DIR/err"; then exit 1; fi
grep -q 'refused (409 Conflict)' "$MANSIO_DEMO_DIR/err"
grep -q 'already exists' "$MANSIO_DEMO_DIR/err"
open_alerts | jq -e '. == []'
mansio --token "$HELPER" poll --tenant "$T" --topic alerts \
  | jq -s -e --arg a "$ALERT" 'length == 1 and .[0].id == $a'
```

Dana sees no new fact after her answer, and a second answer from her is
refused with status 1 and a 409. The monitor is refused with 409 when it sends
the same alert id again, so a retry cannot reopen an answered alert. The
helper sees the one alert it saw before.

## The same over HTTP

Every step above is one call over HTTP, with the principal's credential as a
bearer token.

| Step | Method and path | Scope needed |
|---|---|---|
| Mint a credential | `POST /v1/principals` | the admin token |
| List principals | `GET /v1/principals` | the admin token |
| Read the resurface interval | `GET /v1/settings` | any credential |
| Raise an alert | `POST /v1/tenants/{tenant}/alerts` | `publish` on `alerts` |
| Read alerts or facts | `GET /v1/tenants/{tenant}/topics/{topic}/messages` | `subscribe` on the topic |
| Where a consumer stands | `GET /v1/tenants/{tenant}/topics/{topic}/consumers/{consumer}` | `subscribe` on the topic |
| Move a consumer | `POST /v1/tenants/{tenant}/topics/{topic}/consumers/{consumer}/commit` | `subscribe` on the topic |
| Answer an alert | `POST /v1/tenants/{tenant}/alerts/{alert}/ack` | `ack` on `alerts` |

## What mansio does not do here

- It starts no machine or process. Dana's pager runs because she started it.
- It carries no prompts, roles or plans. The alert's `data` is whatever the
  monitor put there.
- Delivery is at least once. A pager may run its command twice for one fact,
  so the command must be safe to repeat.
- It reaches nobody. There is no mail, chat or phone call; the pager command
  does that.
- A resurfaced fact carries the alert id, not the alert. A pager that should
  say what the alert was about must also read `alerts`, which needs
  `subscribe` on `alerts`.
- An alert is not addressed to anyone. Any credential with `ack` on `alerts`
  in the tenant may answer any alert there, and the first answer wins.
- It does not list open alerts or show one alert's state. You join `alerts`
  and `facts.alert` yourself, as in step 5.
- The resurface interval is one setting for the whole server,
  `MANSIO_ALERT_RESURFACE_SECONDS`. There is no interval per alert, no
  escalation to a second person, and no limit on how often it comes back.
- An answer is a plain acknowledgement. There is no "approve" or "reject" and
  no comment on an alert.
- Every refusal ends the command with status 1. A script tells a 403 from a
  409 only by the text on stderr.

## What is left to you

- Identity: decide who may answer alerts, and mint each person their own
  credential. Store it somewhere safe, since it is shown once. An agent
  credential expires after `agent_credential_ttl_seconds` (an hour by
  default), so the monitor needs a new one before then. A name holds one
  credential at a time, so to rotate one you revoke it with
  `mansio principals revoke` and mint a new one, and whatever used the old
  one stops in between. Revoke a person's credential when they leave.
- Governance: decide which agents may raise alerts and which may only read
  them, and keep `ack` on `alerts` for people. Nothing stops you giving `ack`
  to an agent; mansio enforces the scopes you choose, not a rule about who
  should hold them.
- Observability: run each pager under a service manager so it restarts, with
  a stable consumer name so it resumes where it stopped. The record of alerts
  and answers is `alerts`, `facts.alert` and the server's sink file; keep them
  as long as you need, and build any view of open alerts yourself.
