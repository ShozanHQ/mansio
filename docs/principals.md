# Principals: issuer and subject

A principal is whoever makes a request: a person, an agent, a connector or a
service. mansio knows a principal by two things together.

- **The issuer** is who vouches for it. Today that is always `local`: mansio
  itself, for every principal made with `mansio principals create`. It is the
  same for the whole server. Later an outside identity provider can be an
  issuer too, registered once for all the agents it vouches for.
- **The subject** is the issuer's name for that one principal. mansio makes it
  at random when the principal is created and never gives it to anyone else:
  remove a principal and create one with the same name, and the new one has a
  new subject. Treat it as an opaque string; it means nothing on its own.

The pair is the principal. The same subject under two issuers is two
principals, so a subject is never looked up without its issuer.

The name a principal was created with (`builder-1`) stays as its display name,
and `kind:name` (`agent:builder-1`) is what people read. It identifies nobody:
under an outside issuer two principals may read as the same name. A principal
made before mansio had issuers is kept, under the issuer `local`, with its id
as its subject.

## What a lease and an envelope carry

Everything a principal does carries its issuer and subject beside its name.
The pair decides; the name is only for reading.

| Where | The name | The pair |
|---|---|---|
| An envelope the server stamps from a credential | `principalkind`, `principalname` | `principalissuer`, `principalsubject` |
| A lease, on every `facts.work` fact that has a holder, and in `work_list` and `work_show` | `holder` | `holder_issuer`, `holder_subject` |
| An acknowledged alert, on `facts.alert` | `acknowledged_by` | `acknowledged_by_issuer`, `acknowledged_by_subject` |
| A block or an unblock, in `registry_list` | `by` | `by_issuer`, `by_subject` |

They are the `issuer` and `subject` that `registry_list` shows for that
principal, byte for byte.

- **A lease is held by an issuer and subject.** `work_pull` gives a consumer
  the lease it already holds, and `work_extend`, `work_ack`, `work_fail` and
  `work_release` are let through, only when the pair behind the credential is
  the lease's. A principal that reads as the same `kind:name` under another
  issuer is another holder, and is refused with 403. A revoke or a block ends
  the leases of that pair and no other.
- **An envelope names its publisher by the pair.** The server sets
  `principalissuer` and `principalsubject` from the credential, as it sets the
  kind and the name, and refuses a request body that carries either. They come
  together or not at all.
- **The bootstrap token** (`MANSIO_TOKEN`) is the issuer `local` and the
  subject `admin`. Every subject mansio gives a principal is a random id, so
  none is ever that word.
- **The server itself**, when nobody asked (an expired lease, a retry, an
  alert surfaced again), publishes as `service:mansio-engine` with no pair.
  The `expired` fact still names the holder's pair in its `data`.

A `claimed` fact's `data`, and the attributes of its envelope:

```json
{
  "type": "mansio.work.claimed",
  "principalkind": "agent",
  "principalname": "builder-1",
  "principalissuer": "local",
  "principalsubject": "0192f1c2-7d3e-4a4b-8c5d-6e7f8091a2b0",
  "data": {
    "queue": "builds",
    "message_id": "0192f1c2-7d3e-7a4b-8c5d-6e7f8091a2b1",
    "attempt": 1,
    "lease": "0123456789abcdef0123456789abcdef",
    "holder": "agent:builder-1",
    "holder_issuer": "local",
    "holder_subject": "0192f1c2-7d3e-4a4b-8c5d-6e7f8091a2b0",
    "consumer": "worker-1",
    "expires_at": "2026-12-10T09:01:00Z"
  }
}
```

**Written before.** An envelope, a fact or a lease from before they carried
the pair has only the name, and still reads. A lease held when the server is
upgraded keeps its holder: every principal was the local issuer's then and no
two shared a name, so the local principal of that name holds it, and a
principal of any other issuer never does. The lease carries the pair from the
holder's next `work_pull` or `work_extend`, and its `acked`, `failed` and
`released` facts carry it too. If the server ends it first, its `expired` fact
has the name alone.

Upgrading: a server or a `mansio` binary from before envelopes carried the
pair refuses an envelope that has it, as it refuses any attribute it does not
know. Upgrade every server that shares a broker together, and the clients that
read envelopes with them. Going back to an earlier version is not supported
once a newer server has published.

## The registry

The admin credential sees every issuer and its principals, and can block and
unblock a principal. Nothing else can.

| Operation | HTTP | CLI | MCP tool |
|---|---|---|---|
| List | `GET /v1/registry` | `mansio registry list` | `registry_list` |
| Block | `POST /v1/registry/issuers/{issuer}/subjects/{subject}/block` | `mansio registry block --issuer I --subject S` | `registry_block` |
| Unblock | `POST /v1/registry/issuers/{issuer}/subjects/{subject}/unblock` | `mansio registry unblock --issuer I --subject S` | `registry_unblock` |

A blocked principal's next request is refused with 403 and a message that says
it is blocked, it can read nothing from the broker, and its leases end. An
unblock lets it in again with the scopes it had. Who blocked or unblocked it
and when are in its record, and on `facts.principal`.

`first_seen` is its first request with its credential and `last_seen` its
latest; both are `null` until it makes one. The server that served the request
shows it at once; another server, or this one after a restart, shows it within
`MANSIO_LAST_SEEN_RECORD_SECONDS`. mansio keeps the first for good and the
latest for `MANSIO_LAST_SEEN_RETENTION_SECONDS`, writing an idle principal's
latest again before that window ends, so neither is lost.

Upgrading: requests write first and last seen to logs of their own, so servers
that share a broker can be upgraded one at a time while they serve traffic. A
block or an unblock is a record a server from before issuers cannot read: it
refuses every credential with 503 from then on, so upgrade every server before
anyone blocks or unblocks a principal.

A `registry_list` answer:

```json
{
  "issuers": [
    {
      "issuer": "local",
      "principals": [
        {
          "issuer": "local",
          "subject": "0192f1c2-7d3e-4a4b-8c5d-6e7f8091a2b0",
          "display_name": "builder-1",
          "kind": "agent",
          "tenant": "acme",
          "id": "0192f1c2-7d3e-4a4b-8c5d-6e7f8091a2b0",
          "claims": {},
          "scopes": [{"topic": "work.builds", "verbs": ["claim"]}],
          "created_at": "2026-12-10T09:00:00Z",
          "expires_at": "2026-12-10T10:00:00Z",
          "first_seen": "2026-12-10T09:00:05.125Z",
          "last_seen": "2026-12-10T09:41:17.004Z",
          "blocked": {"by": "service:mansio", "by_issuer": "local", "by_subject": "admin", "at": "2026-12-10T09:42:00Z"},
          "last_blocked": {"by": "service:mansio", "by_issuer": "local", "by_subject": "admin", "at": "2026-12-10T09:42:00Z"},
          "unblocked": null
        }
      ]
    }
  ]
}
```

`claims` is what an issuer said about the principal, and always empty for a
local one. `blocked` is set while the principal is blocked and `null` once it
is unblocked; `last_blocked` is the last block, and stays after an unblock;
`unblocked` is the last unblock. `by_issuer` and `by_subject` are `null` on a
change made before changes carried them. `registry_block` and `registry_unblock` answer with the
principal in the same shape.
