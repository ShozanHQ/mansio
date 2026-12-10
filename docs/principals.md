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
and `kind:name` (`agent:builder-1`) is still what its envelopes and leases
carry. A principal made before mansio had issuers is kept, under the issuer
`local`, with its id as its subject.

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
          "blocked": {"by": "service:mansio", "at": "2026-12-10T09:42:00Z"},
          "last_blocked": {"by": "service:mansio", "at": "2026-12-10T09:42:00Z"},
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
`unblocked` is the last unblock. `registry_block` and `registry_unblock` answer with the
principal in the same shape.
