# Quickstart

From nothing to a worker that has done one job. You need `curl`, `jq` and
Docker, on macOS or Linux. You do not need Rust.

## 1. Install the command line

```sh
curl -fsSL https://github.com/ShozanHQ/mansio/releases/latest/download/install.sh | sh
```

The script picks the archive for your machine, checks it against its
checksum, and puts `mansio` in `~/.local/bin`. Its settings are in the
README, "Settings", "install.sh".

## 2. Start a server

In a second terminal:

```sh
docker run --rm -p 127.0.0.1:7070:7070 -e MANSIO_BROKER=memory \
  -e MANSIO_TOKEN=quickstart-token ghcr.io/shozanhq/mansio-server:latest
```

The memory broker needs nothing else, and keeps nothing when the server
stops. For a server that keeps its data, see "Run it" in the README.

Back in the first terminal, point `mansio` at it:

```sh
export MANSIO_URL=http://127.0.0.1:7070 MANSIO_TOKEN=quickstart-token
```

Each step below prints `true` when it did what it says.

## 3. Publish one work item

```bash
mansio work publish --tenant quickstart --queue jobs --type job.requested \
  --source quickstart --data '{"task":"say hello"}' | jq -e '.type == "job.requested"'
```

## 4. Run a worker

`mansio work run` claims one item, runs your command with the item on its
standard input, holds the lease while the command runs, and acks the item
when the command exits 0. Here the command is `cat`, so the item shows on
your terminal; what `work run` prints is the ack.

```bash
mansio work run --tenant quickstart --queue jobs --consumer worker-1 -- cat \
  | jq -e '.type == "mansio.work.acked"'
```

## 5. Read what happened

Every step of a work item is a fact on `facts.work`: here the claim and the
ack.

```bash
mansio poll --tenant quickstart --topic facts.work \
  | jq -s -e 'map(.type) == ["mansio.work.claimed", "mansio.work.acked"]'
```

## Next

The README has the rest: a worker that runs as a service, a command for each
event with `mansio watch`, credentials for agents, and the MCP server.
