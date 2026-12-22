# The HTTP sink protocol, version 1

mansio records every durable publish in a sink before it publishes it. With
`MANSIO_SINK_URL` set, the sink is a receiver over HTTP: mansio POSTs each
envelope to it, and sets the record the receiver answers on the envelope before
it is published, so every subscriber sees it. This page is the whole contract
between the sender (mansio-server) and a receiver; write a receiver from it.
The end-to-end tests carry a reference receiver,
`crates/mansio-e2e/tests/e2e/sink_receiver.rs`.

## Connection

In this version the sink connection is plain HTTP, for a test on one machine,
bound to loopback by default. TLS with a hybrid post-quantum key exchange
(X25519MLKEM768 offered first) is a later change. Until then neither end goes
beyond loopback unless the operator turns on a named setting that allows
cleartext: the sender refuses to start with a URL whose host is not loopback,
and the receiver refuses to listen on an address that is not loopback.

## Request

- Before every durable publish, in the tenant's publish order, with the
  tenant's lock held, the sender sends one request per envelope: `POST` to
  exactly the URL in `MANSIO_SINK_URL`. It follows no redirect and takes no
  proxy from the environment.
- Headers: `Content-Type: application/cloudevents+json` and
  `Authorization: Bearer <token>`. The token is the content of the file named
  by `MANSIO_SINK_TOKEN_FILE`, read once at start, with trailing spaces, tabs,
  carriage returns and line feeds removed. The receiver issues it: a random
  secret of at least 256 bits (32 bytes from the operating system's CSPRNG), a
  symmetric secret, so there is no post-quantum key pair to add to it. Neither
  end ever logs it, puts it in a URL or takes it on a command line.
- Body: the envelope in CloudEvents 1.0 structured JSON, UTF-8, exactly the
  bytes the file sink writes for it, without the trailing newline. It always
  carries `specversion`, `id`, `source`, `type`, `tenant`, `topic`,
  `principalkind` and `principalname`, and may carry `principalissuer` and
  `principalsubject`, `subject`, `time`, `data`,
  `itemid`, `attempt` and the other envelope attributes, `recordid`,
  `recordprevhash` and `recordhash` among them when a producer set them.
  Envelopes of ephemeral topics (`presence`) are never sent.

## Answer

- Recorded: status 200, `Content-Type: application/json`, and one JSON
  object, either
  - `{"recordid": "...", "recordprevhash": "...", "recordhash": "..."}`:
    `recordid` is 1 to 256 characters with no control character;
    `recordprevhash` and `recordhash` are 64 lowercase hex digits each.
    `recordhash` is the SHA-256 the receiver's log holds for this envelope's
    record, `recordprevhash` that of the record before it in the same tenant's
    log, 64 zeros for the first. The sender sets the three attributes on the
    envelope, replacing any a producer set, then publishes it; or
  - `{}`: recorded, with no record to give; the sender publishes the envelope
    as it is.

  Members other than those three are ignored. The three come all together or
  not at all.
- Anything else refuses the publish: a status other than 200; a body that is
  not a JSON object; an object with one or two of the three members, or a
  member of the wrong form; a body longer than `MANSIO_SINK_ANSWER_MAX_BYTES`;
  a connection that fails; no complete answer within
  `MANSIO_SINK_TIMEOUT_MILLIS`. The sender then publishes nothing and answers
  its caller 503, as a failing file sink does.

## Statuses

The statuses a receiver answers, checked in this order:

| Status | When |
|---|---|
| 415 | the media type is not `application/cloudevents+json` (parameters such as `charset` are allowed) |
| 413 | the body is longer than the receiver's limit |
| 401 | there is no bearer token, or one the receiver does not know, has revoked or has seen expire |
| 400 | the body is not a JSON object with string members `id`, `type`, `tenant` and `topic` |
| 403 | the token may not record for the envelope's `tenant` |
| 409 | the same `(tenant, topic, id)` was recorded before with a different body |
| 200 | recorded, the first time or again |
| 503 | it cannot record now |

Error bodies are free text and the sender does not read them.

## Idempotency and retries

- The receiver is idempotent on `(tenant, topic, id)`: the byte-for-byte same
  body again answers 200 with the record it answered the first time and
  records nothing new.
- The sender makes one attempt per record and never retries inside the sink,
  because it holds the tenant's lock while it waits. The caller's own retry, or
  the engine's next tick for a fact it owes, sends the envelope again. A fact
  the sender owes when it restarts is sent again with the same `id` and the
  same bytes, so it gets the same record.

## A record without a publish

An answer that was lost (a timeout, a dropped connection) can leave a record at
the receiver for an envelope that was never published. A receiver records what
the sender was about to publish, not what reached a topic, and its
documentation says so.

## The sender's settings

Each is read once at start.

| Variable | Default | Meaning |
|---|---|---|
| `MANSIO_SINK_URL` | unset | Unset or empty, no HTTP sink. Set, an `http://` URL with a host and no user information; every envelope is sent there. Set together with a non-empty `MANSIO_SINK_PATH`, the server refuses to start, naming both; with `MANSIO_SINK_PATH` unset or empty, the file sink is not opened. A URL with the scheme `https` refuses the start in this version. |
| `MANSIO_SINK_TOKEN_FILE` | unset | Required with `MANSIO_SINK_URL`. A missing, unreadable or empty (after trimming) file refuses the start, naming the file and never its content. |
| `MANSIO_SINK_TIMEOUT_MILLIS` | `5000` | From 1 to 600000; the whole request, connect included. |
| `MANSIO_SINK_ANSWER_MAX_BYTES` | `4096` | At least 2; the longest answer body read. |
| `MANSIO_SINK_ALLOW_CLEARTEXT` | `false` | With `false`, a URL whose host is not loopback (an address in 127.0.0.0/8, `::1`, or `localhost`) refuses the start. With `true`, plain HTTP goes to any host, for a network the operator trusts. |

The container image sets `MANSIO_SINK_PATH=/data/sink.jsonl`, so set
`MANSIO_SINK_PATH=` (empty) beside `MANSIO_SINK_URL` there.

## The receiver's settings

A receiver listens on loopback by default, refuses to start on an address that
is not loopback unless a setting of its own allows cleartext, and caps the
request body with a setting of its own at no less than 2097152 bytes (twice
mansio's largest request body, `MANSIO_MAX_BODY_BYTES` 1048576, so every
envelope fits). Their names are the receiver's.

## The reference receiver

`sink_receiver.rs` keeps one chain per tenant in memory: `recordid` is the
record's position from 1, as text, and `recordhash` is the SHA-256 of
`recordprevhash` as its 64 hex characters followed by the body bytes. It knows
one token, which may record for every tenant, so it never answers 403, and it
never answers 503. It is a test fixture, not a log to keep.
