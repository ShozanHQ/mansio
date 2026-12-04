# How to fan out work to many workers and one fact to every reader

Fan out comes in two shapes, and mansio has one primitive for each. A work
queue hands each item to exactly one of the workers that compete for it, so
you add workers to get more done at once. A facts topic hands the same fact
to every reader, each at its own place, so you add readers without anyone
missing anything. You want the first when a job must be done once, and the
second when everyone needs to know something.

## Who takes part

| Principal | Kind | Scopes | Why |
|---|---|---|---|
| `agent:dispatcher` | agent | `publish` on `work.jobs` and `facts.release`, `subscribe` on `facts.work` | Offers the jobs, publishes the fact, reads what became of the jobs. |
| `agent:worker-1`, `agent:worker-2`, `agent:worker-3` | agent | `claim` on `work.jobs` | Take jobs, finish them, read the queue. Nothing else. |
| `agent:reader-1`, `agent:reader-2`, `agent:reader-3` | agent | `subscribe` on `facts.release` | Read the fact. Nothing else. |

## Before you start

Start a server from a source checkout of mansio, on the memory broker, with a
short lease so that a lost job comes back quickly. Then, in the terminal you
run the steps from:

```sh
MANSIO_BROKER=memory MANSIO_TOKEN=howto-admin-token \
  MANSIO_LEASE_SECONDS=3 MANSIO_ALERT_RESURFACE_SECONDS=2 \
  cargo run -p mansio-server &
export MANSIO_URL=http://127.0.0.1:7070 MANSIO_TOKEN=howto-admin-token
export MANSIO_DEMO_DIR=$(mktemp -d)
```

A released install of `mansio` and the server image work the same way. You
also need `curl` and `jq`. `MANSIO_TOKEN` is the admin token: the steps use
it only to mint credentials.

## 1. Mint one credential per agent

```bash
T=fanout
umask 077
mint() {
  mansio principals create --tenant "$T" --kind agent --name "$1" --scopes "$2" \
    | jq -er .credential >"$MANSIO_DEMO_DIR/$1.token"
}
# Run mansio as one agent, with that agent's credential and never the admin token.
act() {
  local who=$1
  shift
  mansio --token "$(cat "$MANSIO_DEMO_DIR/$who.token")" "$@"
}
mint dispatcher '[{"topic":"work.jobs","verbs":["publish"]},{"topic":"facts.release","verbs":["publish"]},{"topic":"facts.work","verbs":["subscribe"]}]'
for w in worker-1 worker-2 worker-3; do
  mint "$w" '[{"topic":"work.jobs","verbs":["claim"]}]'
done
for r in reader-1 reader-2; do
  mint "$r" '[{"topic":"facts.release","verbs":["subscribe"]}]'
done
mansio principals list --tenant "$T" \
  | jq -se 'map("\(.kind):\(.name)") | sort == ["agent:dispatcher","agent:reader-1","agent:reader-2","agent:worker-1","agent:worker-2","agent:worker-3"]'
```

Each agent now holds a credential of its own, printed once and kept in a file
only you can read. reader-3 comes later, in step 6.

## 2. The dispatcher puts six jobs on the queue

```bash
for n in 1 2 3 4 5 6; do
  act dispatcher work publish --tenant "$T" --queue jobs --type job.requested \
    --source dispatcher --data "{\"n\":$n}" | jq -er .itemid
done >"$MANSIO_DEMO_DIR/items.txt"
jq -Rse 'split("\n") | map(select(length > 0)) | (length == 6) and (unique | length == 6)' "$MANSIO_DEMO_DIR/items.txt"
act worker-1 work list --tenant "$T" --queue jobs --state claimable | jq -e '.items | length == 6'
if act reader-1 work list --tenant "$T" --queue jobs 2>"$MANSIO_DEMO_DIR/err"; then exit 1; fi
grep -q 'refused (403 Forbidden): forbidden: the credential may not read work.jobs' "$MANSIO_DEMO_DIR/err"
```

The dispatcher gets back six different item ids. A worker sees six jobs
waiting. A reader is refused: its credential does not cover the queue.

## 3. Three workers compete, and each job goes to one of them

```bash
for w in worker-1 worker-2 worker-3; do
  act "$w" work pull --tenant "$T" --queue jobs --consumer "$w" --wait 5 >"$MANSIO_DEMO_DIR/$w.claim"
done
jq -se 'map(.item.data.n) == [1,2,3]' "$MANSIO_DEMO_DIR/worker-1.claim" "$MANSIO_DEMO_DIR/worker-2.claim" "$MANSIO_DEMO_DIR/worker-3.claim"
act worker-1 work list --tenant "$T" --queue jobs --state leased \
  | jq -e '[.items[].holder] | sort == ["agent:worker-1","agent:worker-2","agent:worker-3"]'
# Asked again while it holds a lease, a worker gets the same job back, not a second one.
act worker-1 work pull --tenant "$T" --queue jobs --consumer worker-1 --wait 5 \
  | jq -e --slurpfile first "$MANSIO_DEMO_DIR/worker-1.claim" '.item.itemid == $first[0].item.itemid'
for w in worker-1 worker-2; do
  claim=$MANSIO_DEMO_DIR/$w.claim
  act "$w" work ack --tenant "$T" --queue jobs --item "$(jq -er .item.itemid "$claim")" \
    --consumer "$w" --lease-id "$(jq -er .lease_id "$claim")" | jq -e '.type == "mansio.work.acked"'
done
# worker-1 cannot finish a job that worker-3 holds: it has no lease for it.
if act worker-1 work ack --tenant "$T" --queue jobs --item "$(jq -er .item.itemid "$MANSIO_DEMO_DIR/worker-3.claim")" \
  --consumer worker-1 --lease-id "$(jq -er .lease_id "$MANSIO_DEMO_DIR/worker-1.claim")" 2>"$MANSIO_DEMO_DIR/err"; then exit 1; fi
grep -q 'refused (403 Forbidden).*lease that is not yours' "$MANSIO_DEMO_DIR/err"
```

worker-1, worker-2 and worker-3 each get a different job, the oldest nobody
holds, and `work list` shows who holds which. worker-1 and worker-2 finish
theirs. worker-1 is refused when it tries to finish the job worker-3 holds.

## 4. A worker that stops loses its job to another

worker-3 stops without finishing job 3. When its lease runs out, the job
goes back on the queue for its next attempt, after a short backoff.

```bash
job3=$(jq -er .item.itemid "$MANSIO_DEMO_DIR/worker-3.claim")
act worker-1 work show --tenant "$T" --queue jobs --item "$job3" | jq -e '.holder == "agent:worker-3"'
# Jobs 4 to 6 are older than job 3's second attempt, so worker-1 takes them first and finishes them.
for n in 4 5 6; do
  act worker-1 work run --tenant "$T" --queue jobs --consumer worker-1 --wait 5 -- sh -c 'cat >/dev/null' \
    | jq -e --arg job "$(sed -n "${n}p" "$MANSIO_DEMO_DIR/items.txt")" '.type == "mansio.work.acked" and .itemid == $job'
done
act worker-2 work pull --tenant "$T" --queue jobs --consumer worker-2 --wait 20 >"$MANSIO_DEMO_DIR/retry.claim"
jq -e --arg job "$job3" '.item.itemid == $job and .item.attempt == 2' "$MANSIO_DEMO_DIR/retry.claim"
# worker-3 comes back and tries to finish job 3 with its old lease.
if act worker-3 work ack --tenant "$T" --queue jobs --item "$job3" --consumer worker-3 \
  --lease-id "$(jq -er .lease_id "$MANSIO_DEMO_DIR/worker-3.claim")" 2>"$MANSIO_DEMO_DIR/err"; then exit 1; fi
grep -q 'refused (403 Forbidden).*lease that is not yours' "$MANSIO_DEMO_DIR/err"
act worker-2 work ack --tenant "$T" --queue jobs --item "$job3" --consumer worker-2 \
  --lease-id "$(jq -er .lease_id "$MANSIO_DEMO_DIR/retry.claim")" | jq -e '.type == "mansio.work.acked"'
act worker-1 work list --tenant "$T" --queue jobs | jq -e '.items | length == 0'
```

worker-1 runs jobs 4 to 6 with `work run`, which acks each one when the
command exits 0. worker-2 waits until job 3 comes back, takes it as attempt 2
and finishes it. worker-3, back with its old lease, is refused: the job is no
longer its own. The queue is empty.

## 5. What the facts say about the jobs

```bash
act dispatcher poll --tenant "$T" --topic facts.work --count 1000 >"$MANSIO_DEMO_DIR/facts-work.jsonl"
jq -se --rawfile items "$MANSIO_DEMO_DIR/items.txt" \
  '[.[] | select(.type == "mansio.work.acked") | .itemid] | (length == 6) and (sort == ($items | split("\n") | map(select(length > 0)) | sort))' \
  "$MANSIO_DEMO_DIR/facts-work.jsonl"
jq -se --arg job "$job3" '[.[] | select(.type == "mansio.work.expired") | .itemid] == [$job]' "$MANSIO_DEMO_DIR/facts-work.jsonl"
if act worker-1 poll --tenant "$T" --topic facts.work 2>"$MANSIO_DEMO_DIR/err"; then exit 1; fi
grep -q 'refused (403 Forbidden): forbidden: the credential may not read facts.work' "$MANSIO_DEMO_DIR/err"
```

The dispatcher sees one ack for each of the six jobs it offered, and one expired lease,
on job 3: no job was finished twice and none was dropped. A worker may not
read `facts.work`.

## 6. One fact to every reader, including one that comes later

Nothing has been published to `facts.release` yet. A reader that watches it
now waits instead of failing. reader-1 shows that first with a one-second
watch that ends with status 5: it asked for one fact and none came. Then
reader-1 and reader-2 each watch under a consumer name of its own, for at
most 20 seconds, and the dispatcher publishes one fact.

```bash
status=0
act reader-1 watch --tenant "$T" --topic facts.release --limit 1 --wait 1 \
  >"$MANSIO_DEMO_DIR/early.jsonl" 2>"$MANSIO_DEMO_DIR/err" || status=$?
test "$status" -eq 5
test ! -s "$MANSIO_DEMO_DIR/early.jsonl"
grep -q 'wait ran out after 0 of 1 envelopes' "$MANSIO_DEMO_DIR/err"
readers=
for r in reader-1 reader-2; do
  act "$r" watch --tenant "$T" --topic facts.release --consumer "$r" --limit 1 --wait 20 \
    >"$MANSIO_DEMO_DIR/$r.jsonl" &
  readers="$readers $!"
done
act dispatcher publish --tenant "$T" --topic facts.release --type release.published \
  --source dispatcher --data '{"version":"1.4.0"}' | jq -e '.type == "release.published"'
for pid in $readers; do
  wait "$pid"
done
act reader-1 poll --tenant "$T" --topic facts.release --offsets >"$MANSIO_DEMO_DIR/release.jsonl"
jq -se 'length == 1 and .[0].envelope.type == "release.published"' "$MANSIO_DEMO_DIR/release.jsonl"
fact=$(jq -er .offset "$MANSIO_DEMO_DIR/release.jsonl")
for r in reader-1 reader-2; do
  jq -se '(length == 1) and (.[0].data.version == "1.4.0") and (.[0].principalkind == "agent") and (.[0].principalname == "dispatcher")' "$MANSIO_DEMO_DIR/$r.jsonl"
  act "$r" consumers get --tenant "$T" --topic facts.release --consumer "$r" \
    | jq -e --argjson fact "$fact" '.offset == $fact and .next == $fact + 1'
done
mint reader-3 '[{"topic":"facts.release","verbs":["subscribe"]}]'
act reader-3 watch --tenant "$T" --topic facts.release --consumer reader-3 --until-caught-up --wait 10 \
  | jq -se 'length == 1 and .[0].data.version == "1.4.0"'
if act worker-1 poll --tenant "$T" --topic facts.release 2>"$MANSIO_DEMO_DIR/err"; then exit 1; fi
grep -q 'refused (403 Forbidden): forbidden: the credential may not read facts.release' "$MANSIO_DEMO_DIR/err"
```

reader-1 and reader-2 each get the same fact, stamped as published by
`agent:dispatcher`. It does not matter whether a watch starts just before or
just after the publish: a consumer that has committed nothing reads from the
first message. Each reader has its own place: it committed the fact's offset,
which `poll --offsets` prints, and reads the next one. reader-3, minted after
the fact was published, reads it from the start and stops once it has caught
up. A worker is refused: its credential does not
cover the topic.

## The same over HTTP

Every request carries `Authorization: Bearer <credential>`. `{t}` is the
tenant, `fanout` here.

| Step | Method and path | Scope needed |
|---|---|---|
| Mint a credential | `POST /v1/principals` | the admin token |
| List the principals | `GET /v1/principals?tenant={t}` | the admin token |
| Offer a job | `POST /v1/tenants/{t}/work/jobs/items` | `publish` on `work.jobs` |
| List the queue | `GET /v1/tenants/{t}/work/jobs/items?state=claimable` | `claim` or `subscribe` on `work.jobs` |
| Show one job | `GET /v1/tenants/{t}/work/jobs/items/{item}` | `claim` or `subscribe` on `work.jobs` |
| Take a job | `POST /v1/tenants/{t}/work/jobs/pull` with `{"consumer"}` | `claim` on `work.jobs` |
| Finish a job | `POST /v1/tenants/{t}/work/jobs/items/{item}/ack` with `{"lease_id","consumer"}` | `claim` on `work.jobs` |
| Read the job facts | `GET /v1/tenants/{t}/topics/facts.work/messages?offset=0&count=1000` | `subscribe` on `facts.work` |
| Publish the fact | `POST /v1/tenants/{t}/topics/facts.release/messages` | `publish` on `facts.release` |
| Follow the fact as a stream | `GET /v1/events?tenant={t}&topic=facts.release` | `subscribe` on `facts.release` |
| A reader's place | `GET /v1/tenants/{t}/topics/facts.release/consumers/{consumer}` | `subscribe` on `facts.release` |
| Move a reader's place | `POST /v1/tenants/{t}/topics/facts.release/consumers/{consumer}/commit` with `{"offset"}` | `subscribe` on `facts.release` |

`work run` and `watch` are client loops over these routes: the first over
pull, extend, ack and fail, the second over reading messages and committing
a place. The event stream answers 404 until the first fact is published.

## What mansio does not do here

- It starts no machine and no process. A worker is whatever runs `work pull`
  or `work run`, under a shell loop, a service manager or an agent's harness.
- It carries no prompts, roles or plans. The jobs' and the fact's `data` are
  yours to shape.
- Delivery is at least once. A job whose lease runs out, as job 3's did, is
  done again by someone else, and a reader stopped between reading a fact and
  moving its place reads that fact again. Make both safe to repeat.
- It does not balance the work. A worker that asks more often gets more jobs,
  as worker-1 did. Run as many workers as you want jobs done at once.
- It does not interrupt a worker whose lease ran out while it was busy. The
  expiry is a fact on `facts.work`, which a worker here may not read, so it
  learns it lost the job from a refused ack. Extend the lease for long work,
  as `work run` does for you.
- A fact lasts as long as the broker keeps the topic. A reader that comes
  back after it is gone does not get it.

## What is left to you

- Identity. You decide each agent's name and scopes and mint its credential
  with the admin token. Agent credentials expire, after an hour unless you
  set another time with `--ttl-seconds`. There is no rotate: you revoke and
  mint again, since a name is taken while its old credential lives. Revoking ends every lease
  the agent holds, so its jobs go back on the queue. A reader's place belongs
  to its principal, so a reader minted under a new name starts from the first
  fact again.
- Governance. Who may offer jobs, who may take them and who may read a fact
  is a list of topics and verbs per credential, nothing more. There are no
  groups and no per-tenant admins, and nobody approves a job before a worker
  takes it unless you build that step.
- Observability. `facts.work` is the record of who took and finished which
  job, and every published message carries who published it. Counting jobs
  per worker, watching the queue's depth over time or alerting on a job that
  keeps failing is yours to build on those facts and on the server's
  `/metrics`, which only the admin token may read.
