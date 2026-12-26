# Changelog

All notable changes to mansio are listed here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]
## [0.1.0] - 2026-12-26
### Added

- A lease is held by an issuer and subject, not by a name: `work_pull` (which gives a consumer the lease it holds), `work_extend`, `work_ack`, `work_fail`, `work_release` and the ending of a principal's leases on a revoke or a block compare the pair, so two principals that read as the same `kind:name` under two issuers do not share a lease. Every `facts.work` fact that has a holder, `work_list` and `work_show` carry `holder_issuer` and `holder_subject` beside `holder`; every envelope the server stamps from a credential carries `principalissuer` and `principalsubject` beside `principalkind` and `principalname`, and a request body that sets either is refused; an acknowledged alert carries `acknowledged_by_issuer` and `acknowledged_by_subject`, and a block or unblock `by_issuer` and `by_subject`. The bootstrap token is the issuer `local` and the subject `admin`. What was written before has only the name and still reads, and a lease held at the upgrade keeps its holder. See [docs/principals.md](docs/principals.md). Upgrading: a server or `mansio` binary from before refuses an envelope that carries the pair, so upgrade every server that shares a broker together, with the clients that read envelopes; going back is not supported once a newer server has published.
- A principal is its issuer and its subject: every principal carries `issuer` (`local`, the same for the whole server, for every principal `principals_create` makes) and `subject` (opaque, made at random, never given to another principal, so a name removed and created again gets a new one), and the registry is keyed by the two together. A principal made by an earlier version is kept under `local`, with its id as its subject. The registry is listed for the admin on `GET /v1/registry`, as `mansio registry list` and as the MCP tool `registry_list`: each issuer and its principals with `display_name`, `claims` (empty for a local principal), `scopes`, `first_seen`, `last_seen`, and who blocked or unblocked it and when (`blocked` while it is blocked, `last_blocked` and `unblocked` kept after). `registry_block` and `registry_unblock` (`POST /v1/registry/issuers/{issuer}/subjects/{subject}/block` and `.../unblock`, `mansio registry block` and `unblock`) refuse a principal's requests with a 403 that says it is blocked, take away what its broker user may read and end its leases (`expired` with the reason `blocked`), and let it in again; both are facts on `facts.principal`. When servers share a broker, each one that reads a block or an unblock from the log gives the principal's broker user its scopes as they now stand, within a sweep, so a topic it makes later does not give a blocked principal its reads back. A principal's first request is written once to a new system log, `first_seen`, which is kept forever; later ones go to another new system log, `seen`, which Iggy expires after `MANSIO_LAST_SEEN_RETENTION_SECONDS` (default 30 days, `last_seen_retention_seconds`) and whose segment size is `MANSIO_IGGY_SEEN_SEGMENT_SIZE_BYTES` (default 16 MiB), so activity never grows the principals log, which is kept forever and read on every start. `MANSIO_LAST_SEEN_RECORD_SECONDS` (default 600, `last_seen_record_seconds`) is how often a principal's last request is written there, and the sweep writes an idle principal's last seen again before the window drops it. See [docs/principals.md](docs/principals.md). Upgrading: requests write only to `first_seen` and `seen`, which a server from before issuers does not read, so servers that share a broker can be upgraded one at a time while they serve traffic. A server from before issuers cannot read the new `blocked` and `unblocked` records and refuses every credential with a 503 once one is in the principals log: upgrade every server that shares a broker before anyone blocks or unblocks a principal, and once one has, going back to an earlier version is not supported.
- The how-to [run Gemini as a worker](docs/how-to/run-gemini-as-a-worker.md), checked in CI with a stand-in for Google's Antigravity CLI, and the guide [mansio in the Antigravity CLI](docs/mcp-antigravity.md).
- The how-to [run Codex as a worker](docs/how-to/run-codex-as-a-worker.md): `work run` starts a wrapper that runs `codex exec` on each item and publishes the result under Codex's own credential, with every durable publish recorded at a sink receiver, checked in CI with a stand-in for Codex.
- The HTTP sink: with `MANSIO_SINK_URL` set, mansio-server POSTs each durable publish to a receiver, with the bearer token from `MANSIO_SINK_TOKEN_FILE`, and publishes it with the record the receiver answers, or refuses it with a 503 when the receiver does not answer a record within `MANSIO_SINK_TIMEOUT_MILLIS` and `MANSIO_SINK_ANSWER_MAX_BYTES`; this version speaks plain HTTP to loopback unless `MANSIO_SINK_ALLOW_CLEARTEXT=true`, and docs/sink.md is the protocol a receiver is written from.
- `work_release`: the holder of a work item gives it back without using an attempt, on `POST /v1/tenants/{tenant}/work/{queue}/items/{item}/release`, as `mansio work release` and as the MCP tool `work_release`; the item keeps its place in the queue, `seconds` delays the next claim up to `MANSIO_RELEASE_DELAY_MAX_SECONDS`, the release is recorded as a `mansio.work.released` fact, and past `MANSIO_RELEASE_MAX_IN_A_ROW` releases of one attempt a release counts as a fail.
- `poll --offsets`, and `offsets` on the MCP tool `poll`: each message is printed as `{"offset":N,"envelope":{...}}`, so a reader that keeps its place with `consumers commit` is given the offset of the last message it handled instead of counting lines; without it `poll` prints what it printed before.
- `mansio work run ... -- CMD`: claims one work item, runs a command with the item on its standard input, extends the lease at `MANSIO_RUN_EXTEND_AT_PERCENT` of what is left while it runs, and acks the item when the command exits 0 or fails it when it does not; a lease that is lost or can grow no further ends the command and exits 4, and a signal lets the command end for `MANSIO_RUN_STOP_GRACE_SECONDS` before it is killed.
- `mansio watch ... -- CMD`: runs a command for each envelope, with the envelope on its standard input, and prints and commits the envelope only when the command exits 0; a failed command is run again after `MANSIO_WATCH_RETRY_BASE_MILLIS` doubling to `MANSIO_WATCH_RETRY_CAP_MILLIS`, and after `MANSIO_WATCH_ATTEMPTS` runs the watch exits 3.
- `mansio watch --wait SECONDS` and `mansio watch --until-caught-up`: a watch ends once the seconds have passed (exit 0, or 5 when `--limit` envelopes did not all come) or the first time a read finds nothing new (exit 0), so a script can wait for a message or drain a topic without hanging; and a watch of a topic nobody has published to yet waits for its first message instead of exiting 1 with a 404.
- `work_list` and `work_show`: a queue's live work items can be listed, one
  page at a time in publish order with each item's state, attempt, holder and
  lease expiry or retry time, and one item shown with its envelope, on
  `GET /v1/tenants/{tenant}/work/{queue}/items` and `.../items/{item}`, as
  `mansio work list` and `mansio work show`, and as the MCP tools `work_list`
  and `work_show`. A finished item shows only that it is finished. The page
  size is set by `MANSIO_WORK_LIST_DEFAULT_COUNT` and
  `MANSIO_WORK_LIST_MAX_COUNT`, which `GET /v1/settings` shows.
- `MANSIO_EXPECT_PEERS`: a server with it `true` and no
  `MANSIO_OWNER_TTL_SECONDS` refuses to start. The `ha` profile's second server
  sets it, so the two-server command is now
  `MANSIO_OWNER_TTL_SECONDS=30 docker compose --profile ha up --build --wait`.
- A startup warning for each development default from `compose.yaml` in use:
  mansio-server names `MANSIO_TOKEN` and `MANSIO_IGGY_PASSWORD`, and
  `provision-admin` names `IGGY_ROOT_PASSWORD`. The warning never shows the
  value.
- A release pipeline: release-plz opens the release pull request, takes the
  version from the `vX.Y.Z` tags and writes the version's heading over the
  notes under "Unreleased"; merging it creates a signed `vX.Y.Z` tag. The
  release carries `mansio` archives for macOS and Linux, an `install.sh` that
  picks the archive for the machine and checks its checksum, and a multi-arch
  `ghcr.io/shozanhq/mansio-server` image. No crate is published to crates.io
  and there is no Windows build. Every archive and the image have a build
  provenance attestation; the image is signed with cosign and carries a
  CycloneDX SBOM. See "Install" and "Verify a release" in the README, and
  `docs/quickstart.md` for a first worker.

### Changed

- The README and ARCHITECTURE.md state the guarantee as at-least-once delivery
  with each item acknowledged at most once, and the README's Install says to
  build from a clone until a release is published.
- `work publish` and the `work_publish` tool no longer take an idempotency key, which they accepted and ignored: a body with `idempotencykey` is refused with 400 that names `id`, and a work item is sent again safely by choosing its `id` first (a repeat answers 409). The `publish` help now points at `idempotency_key` instead of the id.
- `cargo deny check` passes again: the unmaintained advisories for `chrono`
  (RUSTSEC-2026-0543) and `humantime` (RUSTSEC-2026-0542), both pulled in by
  `iggy` with no safe upgrade, are acknowledged by id in `deny.toml` until
  2026-12-18.

- mansio moves to the `iggy` SDK 0.12.0 and Iggy server 0.10.0 (`compose.yaml`
  pins `apache/iggy:0.10.0` by digest), the released pair for binary protocol
  0.12. mansio no longer works with Iggy server 0.9: an SDK only talks to
  servers of its own protocol version, so upgrade the Iggy server with it.

- The timer finds due leases, retries, owed facts and resurfacing alerts
  through a due-time index instead of scanning every open item and alert, so
  a tick with nothing due does constant work and holds the tenant lock for
  the same short time at any queue depth. Mean time per tick with nothing
  due, one tenant, release build, from `tick_benchmark`
  (`cargo test -p mansio-server --release -- --ignored --nocapture tick_benchmark`);
  the lock hold is the tenant lock held across the tick's pass:

  | Open items | Tick before | Tick after | Lock hold before | Lock hold after |
  | ---------- | ----------- | ---------- | ---------------- | --------------- |
  | 1k         | 1.4 µs      | 0.17 µs    | 1.3 µs           | 0.07 µs         |
  | 10k        | 26 µs       | 0.5 µs     | 13 µs            | 0.07 µs         |
  | 100k       | 1120 µs     | 0.09 µs    | 1025 µs          | 0.05 µs         |

  "Before" is origin/main with the same benchmark; "after" is this change on the tree merged with main, snapshot
  checks and pruning included.

### Added

- One structured log line per request (method, route pattern, tenant,
  status, duration, principal kind and name, never a token), and
  `GET /metrics` in Prometheus text format for the admin token: requests
  and latency by method, route and status, published messages by tenant and
  topic, and open items, active leases, lease expiries, retries and dead
  letters per queue. `MANSIO_METRICS` (default `true`) turns the endpoint and
  its counting off.
- Webhooks have a start position, a destination policy, secret rotation and
  lifecycle facts.
  - `webhooks_create` takes an optional `start`, `first` (the default, as
    before) or `next`, which delivers only what is published after the webhook
    is made. The CLI flag is `--start`.
  - `webhooks_rotate` (`POST /v1/webhooks/{id}/rotate`, `mansio webhooks
    rotate`, the MCP tool of that name) returns a new signing secret once.
    For `MANSIO_WEBHOOK_ROTATION_GRACE_SECONDS` (default a day) deliveries are
    signed with the new secret and the old, two `v1` values in
    `mansio-signature`, then with the new one only. `mansio_core::webhook::sign_many`
    makes such a header, and `verify` already accepted one.
  - `mansio.webhook.created`, `.rotated` and `.deleted` are recorded in the
    sink and on `facts.webhook`. They carry the webhook, the topic and the
    origin of the address, and never a secret or the user name, path or query
    of the address.
  - A delivery to a loopback, link-local or private address is refused, judged
    on the address the host name resolves to when the delivery is made.
    `MANSIO_WEBHOOK_ALLOW_PRIVATE_DESTINATIONS=true` allows them.

  Upgrading: a receiver on a private address stops receiving until
  `MANSIO_WEBHOOK_ALLOW_PRIVATE_DESTINATIONS=true` is set. `/v1/settings` gains
  `webhook_allow_private_destinations` and `webhook_rotation_grace_seconds`. A
  server older than this change cannot read a `rotated` record of the webhooks'
  log and keeps the registry unloaded, so do not roll back after a rotation.

- More than one mansio-server can share a broker without leasing an item twice.
  With `MANSIO_OWNER_TTL_SECONDS` (default 0, which keeps one server per
  broker; `owner_ttl_seconds` in `GET /v1/settings`) set to the same value on
  each, a tenant has one owner at a time, decided in a new `owners` log in the
  broker's system stream: a claim made against the owner's last renewal, so the
  first in the log wins and a stale one is refused. The other servers answer
  `503` for that tenant. When the owner stops, another takes its tenants within
  the ttl and a quarter more, or at once if it stops in order, and rebuilds
  their state from the broker, so no item is lost. `docker compose --profile ha`
  adds a second server, and CI runs two containers on one Iggy. The ownership
  times are measured on a monotonic clock. Each server tails the principals log
  (at every sweep, and when shown a token it does not know, at most once per
  `MANSIO_CREDENTIAL_FOLLOW_MILLIS`, default 1000, `credential_follow_millis`
  in `GET /v1/settings`), so a credential issued through one works on the
  other, also after the first dies. Only a tenant's owner revokes its
  principals: a revoke asked of another server answers `503`, and its sweep
  leaves them to the owner. Webhooks and consumer positions are still per
  server.
- The engine writes a snapshot of each tenant's state (open items, leases,
  items owed a fact, ids of finished items, unacknowledged alerts, and the
  ids of acknowledged ones) with the offset of each topic it covers, and a
  start replays only the messages after those offsets instead of every topic
  from offset 0. `MANSIO_SNAPSHOT_INTERVAL_SECONDS` (default 300, 0 for none;
  `snapshot_interval_seconds` in `GET /v1/settings`) says how often a
  tenant whose state changed is written, and `MANSIO_SNAPSHOT_DIR` (default
  `mansio-snapshots`, `/data/snapshots` in the image, empty for none) where.
  A snapshot that cannot be read, or does not fit the topics, is ignored with
  a warning and the start replays from offset 0. The server also logs a
  warning at start when `MANSIO_RETENTION_FACTS_SECONDS` is shorter than
  `MANSIO_RETENTION_WORK_SECONDS`.
- Credential sessions on Iggy are bounded. `MANSIO_IGGY_SESSION_IDLE_SECONDS`
  (default 300) closes the clients of a credential that has gone unused, and
  the next request signs in again. `MANSIO_IGGY_SESSION_CLIENTS` (default 2)
  keeps up to that many clients per credential, so an open event stream and a
  pull by the same credential do not wait for each other. A recheck of a
  credential keeps its new client in the pool instead of closing it.
  `MANSIO_IGGY_SIGNIN_TIMEOUT_SECONDS` (default 10) bounds signing a
  credential in, in place of the 60 s connect timeout.
- `MANSIO_SSE_MAX_PER_CREDENTIAL` (default 10) and `MANSIO_SSE_MAX` (default
  1000) limit open event streams: the next `GET /v1/events` gets 429 for a
  credential at its limit and 503 when the server is at its own. Both are in
  `GET /v1/settings` as `sse_max_per_credential` and `sse_max`.
- `MANSIO_IGGY_PRESENCE_SEGMENT_SIZE_BYTES` (default 1 MiB): `presence` topics
  get a small segment, so their retention holds on a quiet server. The README
  says retention is a minimum, bounded by segment size, for every kind of
  topic. A CI e2e checks that a heartbeat is gone after retention and a roll.
  A segment size applies when a topic is created, so existing
  `presence` topics keep their 1 GiB segments until they are recreated.
- Repository setup: the actions in the workflows are pinned to commits;
  Dependabot updates crates, actions and images weekly, with a minor update of
  the `iggy` SDK in its own pull request; OpenSSF Scorecard runs on every push
  to main and weekly; scheduled runs check `cargo deny` daily and the
  end-to-end suite against Iggy's edge build weekly; and `SECURITY.md` and
  `CONTRIBUTING.md` say how to report a vulnerability and how to contribute.
- `MANSIO_RECOVERY_LOG_SECONDS` (default 60) is a setting, served by
  `GET /v1/settings`. A start in which the broker will not list its tenants
  asks again after a wait that doubles from one tick up to it, and logs the
  failure at most once per interval, where it asked and logged every tick.
- `MANSIO_SINK_SYNC` (default `true`) is a setting. The file sink calls `sync_data` after every record before
  `record` returns; `false` skips it, for development only.
- A publish with an `idempotencykey` that the tenant's topic has already seen
  inside a window answers 200 with the first envelope and offset and publishes
  nothing (a first publish is still 201). The window
  (`MANSIO_IDEMPOTENCY_WINDOW_SECONDS`, default 86400) and the most keys a
  tenant remembers (`MANSIO_IDEMPOTENCY_MAX_KEYS`, default 10000, the oldest
  forgotten first) are settings, served by `GET /v1/settings`. The keys are kept
  in a new log of the server's own state, so they survive a restart; a key holds
  only where the first publish landed and a repeat reads the envelope back from
  the topic, so memory does not grow with message size. Applies to
  the messages route and `alerts_publish`; `presence` and `work_publish` are not
  deduplicated.
- Revoking a principal, or the sweep removing an expired agent credential, ends
  every live lease the principal holds: each is recorded as `expired` with the
  reason `revoked` and the item is retried after its backoff. A credential can
  no longer extend a lease past its own expiry.
- `mansio-models`: a Stateright model of one work item (two consumers, claim,
  extend, ack and fail by the holder, lease expiry, retry as a new message,
  the attempt cap and `dead`, a restart that rebuilds from the topics, and a
  publish that answers 503 having stored the message), whose rules run as
  `cargo test` and fail with the shortest path to a break, and its chart in
  `crates/mansio-models/charts/work-item.md`.
- The Cargo workspace: `mansio-core`, `mansio-iggy`, `mansio-server`, `mansio`
  (the CLI) and `mansio-e2e`, on a pinned Rust 1.99.0 toolchain with
  `cargo-deny` and a lint profile that denies `unwrap`, `expect` and `panic`
  outside tests.
- The envelope (CloudEvents 1.0 JSON plus tenant, principal, topic,
  correlation, causation, idempotency key, scope, budget, approval state, an
  optional ledger record, and work item id and attempt) and the topic types
  `facts.<kind>`, `work.<queue>`, `alerts`, `presence` and `dead`, parsed once
  at the edge.
- The `Broker` and `Sink` traits, `MemoryBroker`, and `IggyBroker` over
  Apache Iggy (one stream per tenant, one partition per topic).
- `mansio-server`: `GET /healthz`, publish and poll under
  `/v1/tenants/{tenant}/topics/{topic}/messages`, a bearer token mapped to a
  principal, and a JSON Lines file sink. It runs in-process for a host
  application.
- `mansio publish` and `mansio poll`.
- `compose.yaml` and a `Dockerfile` that start Iggy 0.9.0 and mansio-server.
- CI: format, clippy, test, `cargo-deny`, licence and naming checks, and an
  end-to-end run through Iggy.
- `MANSIO_IGGY_DURABILITY` and `MANSIO_IGGY_PRESENCE_DURABILITY`, choosing
  `persisted` or `replicated` for the durable topics and for `presence`.
- The publish answer's `offset` is optional: left out when Iggy does not say
  where the message landed and it is not among the recent ones.
- Work items over the HTTP API (`work_publish`, `work_pull`, `work_ack`,
  `work_fail`): a claim is a lease, a fail or an expired lease republishes the
  item one attempt on after a doubling backoff, and past the attempt cap it goes
  to `dead` and nowhere else. Alerts (`alerts_publish`, `alerts_ack`) are
  acknowledged once and surfaced again each interval until they are. Every
  transition is an envelope on `facts.work` or `facts.alert`, recorded in the
  sink first. A restarted server rebuilds its state from the topics.
- `GET /v1/settings`, and the settings `MANSIO_LEASE_SECONDS`,
  `MANSIO_MAX_ATTEMPTS`, `MANSIO_BACKOFF_BASE_SECONDS`,
  `MANSIO_BACKOFF_CAP_SECONDS`, `MANSIO_ALERT_RESURFACE_SECONDS` and
  `MANSIO_TICK_MILLIS`.
- `Broker::tenants` and `Broker::topics`, so a server can find what to take up
  again on start.
- `MANSIO_IGGY_SEGMENT_SIZE_BYTES`, the segment size of the topics mansio
  creates. Iggy applies retention to whole segments that have filled and
  rolled.
- Two-pass end-to-end tests that restart mansio-server between the passes, run
  by the CI `e2e` job against Iggy: a queue longer than a page with a claimed
  item, and an `alerts` topic that retention has trimmed.
- The offline-consumer test, `tests/offline/run.sh`, run by the CI `offline`
  job against compose: a consumer killed while idle, one killed holding a
  lease and replaced by another, and one killed holding a lease and restarted
  under its name, and in each every one of N items is done exactly once. The consumer,
  `tests/offline/consumer.sh`, is a plain shell loop of `mansio work pull
  --wait` and `mansio work ack`. The settings `MANSIO_BIN` and
  `MANSIO_OFFLINE_*` are listed in the README.
- Credentials. The admin API (`principals_create`, `principals_list`,
  `principals_revoke`: `POST /v1/principals`, `GET /v1/principals?tenant=`,
  `DELETE /v1/principals/{id}`) issues a credential to a principal with scopes
  (topic patterns and the verbs `publish`, `subscribe`, `claim`, `ack`,
  `approve`). The credential is a personal access token of an Iggy user that
  may read exactly the topics of its tenant that its scopes cover and send to
  nothing: every write goes through the server, which checks the `publish`
  scope, stamps the principal from the credential and writes as its own admin
  identity. A scope may not grant `publish` on a topic only mansio writes
  (`facts.work`, `facts.alert`, `facts.principal`, `dead`). The credential
  expires (an agent's always does), a revocation deletes the user, and a sweep
  revokes the expired. Each issue and revoke is recorded on `facts.principal`
  and in the sink first, and the principals are kept in a log in the broker
  that no credential can read, each record with the version of its format. On
  start, once the whole log is read, the server deletes every broker user it
  made for a principal that no record owns. A record that cannot be read stops
  the registry loading and deletes nothing: every credential gets 503, the
  cause is logged at `error`, and `GET /healthz` answers 503
  `{"status":"degraded","credentials":"unavailable"}` until it loads.
- `MemoryBroker` holds users, scopes and expiring credentials as Iggy does, so
  credentials are tested without Iggy.
- `mansio-server provision-admin`, which makes the Iggy user the server acts
  as. `compose.yaml` runs it as `iggy-admin`.
- The settings `MANSIO_AGENT_CREDENTIAL_TTL_SECONDS`,
  `MANSIO_CREDENTIAL_RECHECK_SECONDS` and `MANSIO_CREDENTIAL_SWEEP_SECONDS`,
  and `MANSIO_E2E_IGGY_ADDRESS` for the tests that ask Iggy itself.
- The CLI has a command for every operation, named as the operation with `_`
  as a space (`publish`, `poll`, `watch`, `work publish | pull | ack | fail`,
  `alerts publish | ack`, `principals create | list | revoke`,
  `webhooks create | list | delete`, `consumers get | commit`), `--url` and
  `--token`, JSON out one object to a line, and no request without a token.
  `work pull --wait` looks until an item can be claimed. `mansio watch`
  streams a topic and, with `--consumer`, resumes where it stopped with
  nothing missed and nothing twice.
- `mansio mcp`, an MCP server on stdio that offers every command but `watch`
  as a tool with the same name and the same parameters, and docs for Claude
  Code and Codex. The CLI and MCP retry a request that failed on the network.
- Named durable consumers: `consumers_get` and `consumers_commit`, an offset
  per tenant, topic, principal and name that mansio keeps in a log of its own
  stream in the broker, never in Iggy's consumer offsets. A commit past the
  last message of the topic is a 409.
- `GET /v1/events`, a topic as server-sent events: `id` is the offset, `event`
  the envelope's type, `data` the envelope. It resumes after `Last-Event-ID`,
  and a shutdown ends every stream and waits at most
  `MANSIO_SHUTDOWN_GRACE_SECONDS` for the rest.
- Webhooks (`webhooks_create`, `webhooks_list`, `webhooks_delete`, admin only):
  each envelope of a topic is POSTed in order as CloudEvents JSON with a
  `mansio-signature` HMAC-SHA256 header, from a position the server keeps, retried with
  a backoff, and recorded as `mansio.webhook.failed` on `facts.webhook` when
  given up on. Secrets are kept on the server's own `webhooks` log.
- The registry of webhooks fails loud as the principals' does (records carry a
  version in `v`; an unreadable one keeps it unloaded, with 503 on the admin
  API, `"webhooks":"unavailable"` on `/healthz` and no delivery), and a webhook
  that cannot reach the broker backs off and logs a run of failures once.
- The settings `MANSIO_WEBHOOK_URL_MAX_BYTES`, `MANSIO_STREAM_POLL_MILLIS`, `MANSIO_SSE_KEEPALIVE_SECONDS`,
  `MANSIO_WEBHOOK_BACKOFF_BASE_SECONDS`, `MANSIO_WEBHOOK_BACKOFF_CAP_SECONDS`,
  `MANSIO_WEBHOOK_MAX_ATTEMPTS`, `MANSIO_WEBHOOK_TIMEOUT_SECONDS` and
  `MANSIO_SHUTDOWN_GRACE_SECONDS` for the server, and `MANSIO_RETRIES`,
  `MANSIO_RETRY_BACKOFF_MILLIS` and `MANSIO_POLL_INTERVAL_MILLIS` for the CLI.
- `work_extend` (`POST /v1/tenants/{tenant}/work/{queue}/items/{itemid}/extend`,
  `mansio work extend`, the MCP tool `work_extend`): the holder of a lease
  moves its end later, so work that takes longer than `MANSIO_LEASE_SECONDS`
  keeps its item. A lease runs at most `MANSIO_LEASE_MAX_SECONDS` from the
  claim; an extension past that is capped. Each is a `mansio.work.extended` fact
  that a restarted server replays. `GET /v1/settings` reports
  `lease_max_seconds`.

### Changed

- A wrong `MANSIO_IGGY_PASSWORD` at startup ends the server with a message that
  names `MANSIO_IGGY_PASSWORD` and `MANSIO_IGGY_USERNAME`, not `broker
  unavailable: Invalid credentials`.
- Iggy's `InvalidMessagePayloadLength` is a refusal (502), like
  `TooBigMessagePayload`, so a client does not retry a payload Iggy cannot
  take. The e2e job raises `MANSIO_MAX_BODY_BYTES` and checks a payload over
  Iggy's cap is answered 502.
- An envelope's `data` comes back exactly as published: an integer wider than
  64 bits, `1e2` and a long decimal keep their digits, through the HTTP API, the
  CLI and the MCP tools, on the memory and Iggy backends. Only the whitespace
  outside strings is removed, so a record stays on one line.

- The file sink writes each record as one whole line and syncs it to disk
  before `record` returns (set `MANSIO_SINK_SYNC=false` to skip the sync). A
  failed write is cut back to the last whole line; if that fails, the sink
  refuses every record until a restart. The server now refuses to start when
  the sink file ends in a torn line (no final newline), naming the file and the
  byte offset; repair or truncate the file to that offset and start again.
- A `work_pull` by a consumer that holds a live lease on the queue returns that
  lease again instead of claiming another item, so a claim whose answer was
  lost can be asked for again. A server restarted since the claim cannot say
  the lease id again, and gives a new one for the same item and expiry.
- A broker error is a 502 only when it is a refusal the broker named before it
  stores anything (not found, unauthorized, an invalid identifier, a message
  count or payload size it refuses). Every other Iggy error is a 503, because
  the Iggy client writes a request before it reads the reply, and a reply it
  cannot read says nothing about whether the write was applied. A 503 is
  resent with the same id, and the engine rebuilds the tenant's state after
  one.
- Every durable publish holds a per-tenant lock across the sink record and the
  broker publish, so the sink sees a tenant's messages in the order its topics
  hold them.
- The generic messages route refuses `work.<queue>`, `facts.work`,
  `facts.alert` and `dead`.
- An item id and an alert id are used once: resending one the queue or tenant
  has had is a 409.
- After a publish fails, which may still have stored the message, the engine
  rebuilds the tenant's state from its topics.
- `Server::with_work_settings` checks the settings and returns an error.
- `compose.yaml` passes the work settings through, and keeps the sink file in
  `MANSIO_SINK_DIR` when it is set. The health check of mansio-server has a
  start period of `MANSIO_HEALTH_START_PERIOD` (60s), because a start replays
  every tenant's topics before `/healthz` answers.
- Every request is authenticated by its bearer credential; the bootstrap
  `MANSIO_TOKEN` is the admin's. Reads go through the broker as that
  credential. `Broker::publish` and `Broker::poll` take a `Caller`, and a
  credential's publish is refused by the broker. `Server::build` returns the
  routes, the engine and the credentials as `Parts`.
- The `facts.work` facts record a fingerprint of a lease (`lease`), never its
  id, which is the holder's proof and was readable by every subscriber of
  `facts.*`. The holder is the principal, the consumer name and the lease id:
  `work_ack` and `work_fail` name the `consumer`, and `work_pull` answers with
  it.
- A read no longer makes a stream or a topic: a topic nobody has published to is
  a 404. The generic messages route also refuses `facts.principal` and `dead`.
- mansio-server no longer acts as Iggy's root user. `MANSIO_IGGY_USERNAME`
  defaults to `mansio`, the user `iggy-admin` makes; the root password is given
  to Iggy and `iggy-admin` only. `compose.yaml` publishes Iggy's TCP port on
  loopback.
