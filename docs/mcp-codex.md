# mansio in Codex

`mansio mcp` is an MCP server on stdio. Codex runs it from the
`[mcp_servers.mansio]` table of its configuration, `~/.codex/config.toml`.
To run Codex headless as a worker instead, rather than with mansio's tools, see
[run Codex as a worker](how-to/run-codex-as-a-worker.md).

## Configure

Give the agent a credential of its own and not the admin token. With the admin
token:

```sh
export MANSIO_URL=http://127.0.0.1:7070
export MANSIO_TOKEN=...   # the admin token
mansio principals create --kind agent --name codex-1 --tenant acme \
  --scopes '[{"topic":"work.builds","verbs":["claim","publish"]},{"topic":"facts.build","verbs":["publish","subscribe"]}]' \
  --ttl-seconds 28800
```

It prints the credential once. Export it as `MANSIO_TOKEN` in the shell Codex
is started from, together with `MANSIO_URL`, and add this to
`~/.codex/config.toml`:

```toml
[mcp_servers.mansio]
command = "mansio"
args = ["mcp"]
# Passed on from the environment Codex runs in. The token is never written here.
env_vars = ["MANSIO_URL", "MANSIO_TOKEN"]
# A work_pull with a wait of up to this long is fine.
tool_timeout_sec = 120
```

`mansio` has to be on the `PATH` (`cargo install --path crates/mansio`), or
`command` has to be its full path. Codex starts a stdio server with a small
default environment plus what the table names, so a variable the server needs
has to be named: `env_vars` passes it on from the environment Codex runs in,
and `env` sets one to a value written in the file, which is fine for the
address and not for the token. If your version of Codex has no `env_vars`, set
the token in the file instead, in a configuration that only you can read:

```toml
[mcp_servers.mansio.env]
MANSIO_URL = "http://127.0.0.1:7070"
MANSIO_TOKEN = "..."
```

The tools are the commands of `mansio`, with the same names and parameters:
`publish`, `poll`, `work_publish`, `work_pull`, `work_extend`, `work_ack`,
`work_fail`, `work_release`, `work_list`, `work_show`, `alerts_publish`,
`alerts_ack`, `consumers_get`, `consumers_commit`,
`principals_create`, `principals_list`, `principals_revoke`, `registry_list`,
`registry_block`, `registry_unblock`, `webhooks_create`,
`webhooks_list`, `webhooks_delete` and `webhooks_rotate`. The last ten need the admin token and
are refused to a credential like the one above.

## A first `work_pull` and `work_ack`

Publish a job for it, from a shell:

```sh
mansio work publish --tenant acme --queue builds --type build.requested \
  --source ci --data '{"sha":"abc123"}'
```

Then ask Codex: "Pull a job from the builds queue of acme as consumer codex-1,
do it, and acknowledge it." It calls `work_pull`:

```json
{"tenant": "acme", "queue": "builds", "consumer": "codex-1"}
```

and gets one line of JSON back: the lease and the item.

```json
{"lease_id":"5b0c0b51-4a53-4a3c-9d3a-0d6e0e2f7a11","consumer":"codex-1","expires_at":"2026-10-26T12:05:00.000Z","item":{"specversion":"1.0","id":"0192f1c2-7d3e-7a4b-8c5d-6e7f8091a2b3","itemid":"0192f1c2-7d3e-7a4b-8c5d-6e7f8091a2b3","attempt":1,"type":"build.requested","data":{"sha":"abc123"},"...":"..."}}
```

The item is leased to `codex-1` until `expires_at`. When the work is done it
calls `work_ack` with the item's `itemid`, the `consumer` and the `lease_id` it
was given:

```json
{"tenant": "acme", "queue": "builds", "item": "0192f1c2-7d3e-7a4b-8c5d-6e7f8091a2b3", "consumer": "codex-1", "lease_id": "5b0c0b51-4a53-4a3c-9d3a-0d6e0e2f7a11"}
```

Work that takes longer than the lease calls `work_extend` with the same
arguments (and `seconds`, if it wants a lease of a length of its own), before
`expires_at` and again and again. The `data.expires_at` of the answer is the new
end. A lease runs for `MANSIO_LEASE_MAX_SECONDS` (a day by default) at most from
the claim.

An agent works in tool calls and cannot call `work_extend` while one of them is
still running. So before a step that may outlast the lease (a build, a test
run, a long command), call `work_extend` with `seconds` at least as long as the
step is expected to take, up to `MANSIO_LEASE_MAX_SECONDS`, and extend again
between steps. A lease that ends during a step gives the item to another
consumer while the step is still running.

If it cannot do the work it calls `work_fail` with the same and a `reason`, and
the item is offered again after a backoff. If it cannot do it now, it calls
`work_release` with the same, a `reason` and, if the item should wait,
`seconds`: the item is offered again without using an attempt. A `work_pull`
that finds nothing returns `no output`.

If the answer to a `work_pull` is lost, asking again under the same consumer
name returns the same lease, not another item. To work on several items at
once, use several consumer names.
