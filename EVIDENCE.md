# Evidence: principals keyed by issuer and subject

For the next consumer of this API: the exact names this change adds. Every
operation is admin only. A credential without the admin scope gets 403 on HTTP,
the same refusal through the CLI and an error result from the MCP tool.

## Operations

| Operation | HTTP method and path | CLI command | MCP tool | MCP arguments |
|---|---|---|---|---|
| Registry list | `GET /v1/registry` | `mansio registry list` | `registry_list` | none |
| Block | `POST /v1/registry/issuers/{issuer}/subjects/{subject}/block` | `mansio registry block --issuer <ISSUER> --subject <SUBJECT>` | `registry_block` | `issuer`, `subject` |
| Unblock | `POST /v1/registry/issuers/{issuer}/subjects/{subject}/unblock` | `mansio registry unblock --issuer <ISSUER> --subject <SUBJECT>` | `registry_unblock` | `issuer`, `subject` |

Block and unblock have no request body. Each answers 200 with the principal in
the shape of one entry of `principals` below. A request from a blocked
principal is answered 403 with the message
`the principal <issuer> <subject> is blocked`.

Facts on `facts.principal`: `mansio.principal.blocked` and
`mansio.principal.unblocked`, beside the existing `mansio.principal.created`
and `mansio.principal.revoked`. A lease that a block ends is recorded as
`expired` with `reason` `blocked`.

Settings: `MANSIO_LAST_SEEN_RECORD_SECONDS` (default 600, shown on
`GET /v1/settings` as `last_seen_record_seconds`) and
`MANSIO_LAST_SEEN_RETENTION_SECONDS` (default 2592000, shown as
`last_seen_retention_seconds`).

System log: `seen` (`SystemLog::Seen`, Iggy topic `seen` of `mansio.system`),
which holds every last seen after the first for the retention window. The
principals log, kept forever, gets one `seen` record per principal, its first.

## The registry list's answer

Top level:

- `issuers`: an array, one entry per issuer. Today the only issuer is `local`.

Each entry of `issuers`:

- `issuer`: string, the issuer's value.
- `principals`: an array of the principals under that issuer.

Each entry of `principals` (15 fields):

| Field | Type | Meaning |
|---|---|---|
| `issuer` | string | Who vouches for the principal. `local` for every principal made with `principals create`. |
| `subject` | string | Opaque, made by the server, never given to another principal. |
| `display_name` | string | The name it was created with. |
| `kind` | string | `person`, `agent`, `connector`, `service`, or another lowercase token. |
| `tenant` | string | Its tenant. |
| `id` | string | Its principal id, as `principals list` and `principals revoke` use it. |
| `claims` | object | What the issuer said about it. Always `{}` for a local principal. |
| `scopes` | array of `{topic, verbs}` | Its grants. |
| `created_at` | RFC 3339 string | When its credential was issued. |
| `expires_at` | RFC 3339 string or `null` | When its credential expires. |
| `first_seen` | RFC 3339 string or `null` | Its first authenticated request. `null` until it makes one. |
| `last_seen` | RFC 3339 string or `null` | Its latest authenticated request. `null` until it makes one. |
| `blocked` | `{by, at}` or `null` | Set while it is blocked: who blocked it (`kind:name`) and when. `null` once unblocked. |
| `last_blocked` | `{by, at}` or `null` | The last block: who and when. Kept after an unblock. |
| `unblocked` | `{by, at}` or `null` | The last unblock: who and when. |

The pair `issuer` plus `subject` is the key. Never look a principal up by
`subject` alone.

## One example answer

`GET /v1/registry`, `mansio registry list` and `registry_list` all return:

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

## Upgrading

A server from before issuers cannot read the new `seen`, `blocked` and
`unblocked` records of the principals log. Upgrade every server that shares a
broker before any of them serves traffic. Once one has served a request, going
back to an earlier version is not supported.
