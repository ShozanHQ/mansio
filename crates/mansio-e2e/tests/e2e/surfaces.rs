//! The command line and the MCP server, as an agent or a person runs them:
//! the `mansio` binary against a server.

use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::process::{Child, ChildStdin, Command, Output, Stdio};
use std::sync::mpsc::{self, Receiver as Lines};
use std::time::Duration;

use anyhow::{Context, anyhow, ensure};
use serde_json::{Value, json};

use crate::harness::{SLACK, Target, job, millis};
use crate::receiver::{Receiver, Reply};

/// A command line for the binary against this target, with the token given
/// (or none: the environment has no `MANSIO_TOKEN` then).
fn command(target: &Target, token: Option<&str>, args: &[&str]) -> anyhow::Result<Command> {
    command_at(&target.base, token, args)
}

/// The same against any address.
pub(crate) fn command_at(
    base: &str,
    token: Option<&str>,
    args: &[&str],
) -> anyhow::Result<Command> {
    let mut command = Command::new(crate::cli_binary()?);
    command
        .args(args)
        .env_remove("MANSIO_TOKEN")
        .env("MANSIO_URL", base)
        // The binary looks again every 50 ms, and tries a failed request again
        // after 20 ms.
        .env("MANSIO_POLL_INTERVAL_MILLIS", "50")
        .env("MANSIO_RETRY_BACKOFF_MILLIS", "20");
    if let Some(token) = token {
        command.env("MANSIO_TOKEN", token);
    }
    Ok(command)
}

/// Run the binary to its end.
async fn run(target: &Target, token: Option<&str>, args: &[&str]) -> anyhow::Result<Output> {
    run_at(&target.base, token, args).await
}

/// The same against any address.
async fn run_at(base: &str, token: Option<&str>, args: &[&str]) -> anyhow::Result<Output> {
    let mut command = command_at(base, token, args)?;
    tokio::task::spawn_blocking(move || command.output())
        .await?
        .context("running the mansio binary")
}

/// What the binary printed, a JSON value to a line, if it succeeded.
fn printed(output: &Output) -> anyhow::Result<Vec<Value>> {
    ensure!(
        output.status.success(),
        "mansio failed ({}): {}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout.clone())?
        .lines()
        .map(|line| serde_json::from_str(line).with_context(|| format!("not JSON: {line}")))
        .collect()
}

/// A run that must have printed one line.
async fn one(target: &Target, token: &str, args: &[&str]) -> anyhow::Result<Value> {
    let mut lines = printed(&run(target, Some(token), args).await?)?;
    ensure!(lines.len() == 1, "{args:?} printed {} lines", lines.len());
    Ok(lines.remove(0))
}

/// A run that must have been refused: no success, nothing on stdout, and a
/// reason that says `why`.
async fn refused(
    target: &Target,
    token: Option<&str>,
    args: &[&str],
    why: &str,
) -> anyhow::Result<()> {
    refused_at(&target.base, token, args, why).await
}

/// The same against any address.
async fn refused_at(
    base: &str,
    token: Option<&str>,
    args: &[&str],
    why: &str,
) -> anyhow::Result<()> {
    let output = run_at(base, token, args).await?;
    ensure!(!output.status.success(), "{args:?} was not refused");
    ensure!(
        output.stdout.is_empty(),
        "{args:?} printed {}",
        String::from_utf8_lossy(&output.stdout)
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    ensure!(
        stderr.contains(why),
        "{args:?}: {stderr:?} does not say {why:?}"
    );
    Ok(())
}

/// Done criterion 2: the commands refuse without a credential, and call
/// nothing.
#[tokio::test]
async fn every_command_refuses_without_a_token_and_calls_nothing() -> anyhow::Result<()> {
    let target = Target::start().await?;
    // A server of our own that would see any call.
    let listener = TcpListener::bind("127.0.0.1:0")?;
    listener.set_nonblocking(true)?;
    let elsewhere = format!("http://{}", listener.local_addr()?);

    let t = target.tenant.clone();
    let id = "0192f1c2-7d3e-7a4b-8c5d-6e7f8091a2b3";
    let commands: Vec<Vec<&str>> = vec![
        vec![
            "publish",
            "--tenant",
            &t,
            "--topic",
            "facts.build",
            "--type",
            "t",
            "--source",
            "s",
        ],
        vec!["poll", "--tenant", &t, "--topic", "facts.build"],
        vec!["watch", "--tenant", &t, "--topic", "facts.build"],
        vec![
            "work", "publish", "--tenant", &t, "--queue", "builds", "--type", "t", "--source", "s",
        ],
        vec![
            "work",
            "pull",
            "--tenant",
            &t,
            "--queue",
            "builds",
            "--consumer",
            "w",
        ],
        vec![
            "work",
            "ack",
            "--tenant",
            &t,
            "--queue",
            "builds",
            "--item",
            "i",
            "--consumer",
            "w",
            "--lease-id",
            id,
        ],
        vec![
            "work",
            "fail",
            "--tenant",
            &t,
            "--queue",
            "builds",
            "--item",
            "i",
            "--consumer",
            "w",
            "--lease-id",
            id,
            "--reason",
            "r",
        ],
        vec![
            "alerts", "publish", "--tenant", &t, "--type", "t", "--source", "s",
        ],
        vec!["alerts", "ack", "--tenant", &t, "--alert", id],
        vec![
            "principals",
            "create",
            "--kind",
            "agent",
            "--name",
            "a",
            "--tenant",
            &t,
            "--scopes",
            r#"[{"topic":"alerts","verbs":["ack"]}]"#,
        ],
        vec!["principals", "list"],
        vec!["principals", "revoke", "--id", id],
        vec!["registry", "list"],
        vec!["registry", "block", "--issuer", "local", "--subject", id],
        vec!["registry", "unblock", "--issuer", "local", "--subject", id],
        vec![
            "webhooks",
            "create",
            "--tenant",
            &t,
            "--topic",
            "facts.build",
            "--endpoint",
            "http://127.0.0.1:1/",
        ],
        vec!["webhooks", "list"],
        vec!["webhooks", "rotate", "--id", id],
        vec!["webhooks", "delete", "--id", id],
        vec![
            "consumers",
            "get",
            "--tenant",
            &t,
            "--topic",
            "facts.build",
            "--consumer",
            "c",
        ],
        vec![
            "consumers",
            "commit",
            "--tenant",
            &t,
            "--topic",
            "facts.build",
            "--consumer",
            "c",
            "--offset",
            "1",
        ],
        vec!["work", "list", "--tenant", &t, "--queue", "builds"],
        vec![
            "work", "show", "--tenant", &t, "--queue", "builds", "--item", "i",
        ],
        vec![
            "work",
            "release",
            "--tenant",
            &t,
            "--queue",
            "builds",
            "--item",
            "i",
            "--consumer",
            "w",
            "--lease-id",
            id,
            "--reason",
            "r",
        ],
        vec!["mcp"],
        vec![
            "watch",
            "--tenant",
            &t,
            "--topic",
            "facts.build",
            "--",
            "true",
        ],
        vec![
            "work",
            "run",
            "--tenant",
            &t,
            "--queue",
            "builds",
            "--consumer",
            "w",
            "--",
            "true",
        ],
    ];
    for args in &commands {
        refused_at(&elsewhere, None, args, "MANSIO_TOKEN").await?;
        // An empty token is none.
        let mut with_empty = args.clone();
        with_empty.extend(["--token", ""]);
        refused_at(&elsewhere, None, &with_empty, "MANSIO_TOKEN").await?;
    }
    assert!(
        matches!(listener.accept(), Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock),
        "something connected to the server"
    );

    // Help needs no token.
    for args in [
        &["--help"][..],
        &["work", "pull", "--help"][..],
        &["webhooks", "--help"][..],
    ] {
        let output = run_at(&elsewhere, None, args).await?;
        assert!(output.status.success(), "{args:?}");
        assert!(String::from_utf8_lossy(&output.stdout).contains("Usage"));
    }

    // A token the server does not know is refused by the server.
    refused(&target, Some("not-a-token"), &commands[4], "401").await?;
    refused(&target, Some("not-a-token"), &commands[8], "unauthorized").await?;
    Ok(())
}

/// Done criterion 1: `watch` streams from a cursor, and resumes after a
/// restart with nothing missed and nothing twice.
#[tokio::test]
async fn watch_resumes_with_the_same_consumer_with_nothing_missed_and_nothing_twice()
-> anyhow::Result<()> {
    let target = Target::start().await?;
    let t = target.tenant.clone();
    let mut sent = Vec::new();
    for n in 0..5 {
        let body = json!({"source": "e2e", "type": format!("e2e.n{n}")});
        sent.push(target.publish("facts.build", &body).await?.envelope);
    }
    let watch = |limit: &str| {
        vec![
            "watch",
            "--tenant",
            &t,
            "--topic",
            "facts.build",
            "--consumer",
            "dash",
            "--limit",
            limit,
        ]
        .into_iter()
        .map(str::to_owned)
        .collect::<Vec<_>>()
    };
    let go = |args: Vec<String>| {
        let target = &target;
        async move {
            let args: Vec<&str> = args.iter().map(String::as_str).collect();
            printed(&run(target, Some(&target.token), &args).await?)
        }
    };

    // Stopped after two.
    let first = go(watch("2")).await?;
    assert_eq!(first.len(), 2);
    let state = one(
        &target,
        &target.token,
        &[
            "consumers",
            "get",
            "--tenant",
            &t,
            "--topic",
            "facts.build",
            "--consumer",
            "dash",
        ],
    )
    .await?;
    assert_eq!(state, json!({"consumer": "dash", "offset": 1, "next": 2}));

    // Three more, and started again: the remaining six, in order.
    for n in 5..8 {
        let body = json!({"source": "e2e", "type": format!("e2e.n{n}")});
        sent.push(target.publish("facts.build", &body).await?.envelope);
    }
    let rest = go(watch("6")).await?;
    assert_eq!(rest.len(), 6);
    let seen: Vec<Value> = first.into_iter().chain(rest).collect();
    let expected: Vec<Value> = sent
        .iter()
        .map(serde_json::to_value)
        .collect::<Result<_, _>>()?;
    assert_eq!(seen, expected, "every envelope, once, in order");

    // A consumer that is caught up waits for what comes.
    let child = command(
        &target,
        Some(&target.token),
        &[
            "watch",
            "--tenant",
            &t,
            "--topic",
            "facts.build",
            "--consumer",
            "dash",
            "--limit",
            "1",
        ],
    )?
    .stdout(Stdio::piped())
    .stderr(Stdio::piped())
    .spawn()?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let late = target
        .publish("facts.build", &json!({"source": "e2e", "type": "e2e.late"}))
        .await?
        .envelope;
    let output = tokio::task::spawn_blocking(move || child.wait_with_output()).await??;
    assert_eq!(printed(&output)?, vec![serde_json::to_value(&late)?]);

    // Without a consumer it reads from the offset given and keeps no place.
    let plain = printed(
        &run(
            &target,
            Some(&target.token),
            &[
                "watch",
                "--tenant",
                &t,
                "--topic",
                "facts.build",
                "--from",
                "6",
                "--limit",
                "2",
            ],
        )
        .await?,
    )?;
    assert_eq!(plain, expected[6..8].to_vec());
    // A consumer and a start together are refused.
    refused(
        &target,
        Some(&target.token),
        &[
            "watch",
            "--tenant",
            &t,
            "--topic",
            "facts.build",
            "--consumer",
            "x",
            "--from",
            "1",
        ],
        "cannot be used together",
    )
    .await?;
    // A topic nobody has published to is read as empty: caught up at once.
    assert!(
        printed(
            &run(
                &target,
                Some(&target.token),
                &[
                    "watch",
                    "--tenant",
                    &t,
                    "--topic",
                    "facts.nobody",
                    "--until-caught-up"
                ],
            )
            .await?
        )?
        .is_empty()
    );
    Ok(())
}

/// The lines a child prints, as they come.
pub(crate) fn lines_of(child: &mut Child) -> anyhow::Result<Lines<String>> {
    let stdout = child.stdout.take().context("piped stdout")?;
    let (sender, lines) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            let Ok(line) = line else { return };
            if sender.send(line).is_err() {
                return;
            }
        }
    });
    Ok(lines)
}

/// A server that answers `watch` with one message and never answers the commit
/// of it, so that `watch` is stuck finishing its line.
async fn server_that_never_answers_a_commit() -> anyhow::Result<String> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let base = format!("http://{}", listener.local_addr()?);
    tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            tokio::spawn(async move {
                let mut head = Vec::new();
                let mut chunk = [0_u8; 1024];
                while !head.windows(4).any(|window| window == b"\r\n\r\n") {
                    match socket.read(&mut chunk).await {
                        Ok(n) if n > 0 => head.extend_from_slice(&chunk[..n]),
                        _ => return,
                    }
                }
                let head = String::from_utf8_lossy(&head).into_owned();
                let line = head.lines().next().unwrap_or_default().to_owned();
                let body = if line.starts_with("GET /v1/tenants/t/topics/facts.build/consumers/") {
                    r#"{"consumer":"c","next":0}"#
                } else if line.starts_with("GET /v1/tenants/t/topics/facts.build/messages") {
                    r#"{"messages":[{"offset":0,"envelope":{"id":"first"}}]}"#
                } else {
                    // The commit: read, and say nothing.
                    tokio::time::sleep(Duration::from_secs(3600)).await;
                    return;
                };
                let reply = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = socket.write_all(reply.as_bytes()).await;
            });
        }
    });
    Ok(base)
}

/// A second signal while `watch` finishes its line ends it at once, without the
/// commit it was waiting for, and not with a success.
#[cfg(unix)]
#[tokio::test]
async fn a_second_signal_ends_a_watch_that_is_stuck_finishing_its_line() -> anyhow::Result<()> {
    let base = server_that_never_answers_a_commit().await?;
    let mut child = command_at(
        &base,
        Some("a-token"),
        &[
            "watch",
            "--tenant",
            "t",
            "--topic",
            "facts.build",
            "--consumer",
            "c",
        ],
    )?
    .stdout(Stdio::piped())
    .stderr(Stdio::piped())
    .spawn()?;
    let lines = lines_of(&mut child)?;
    let pid = child.id();
    let status = tokio::task::spawn_blocking(move || -> anyhow::Result<_> {
        let kill = |signal: &str| -> anyhow::Result<()> {
            let sent = Command::new("kill")
                .args([signal, &pid.to_string()])
                .status()?;
            ensure!(sent.success(), "kill failed");
            Ok(())
        };
        // It printed the line, and is waiting for the commit to be answered.
        let first = lines.recv_timeout(SLACK).context("the line")?;
        ensure!(first.contains("first"), "{first}");
        std::thread::sleep(Duration::from_millis(300));

        // One signal asks it to finish, which it cannot: it does not exit.
        kill("-TERM")?;
        std::thread::sleep(Duration::from_millis(700));
        ensure!(
            child.try_wait()?.is_none(),
            "it ended on the first signal, with the commit not done"
        );

        // The second ends it, at once.
        kill("-TERM")?;
        let started = std::time::Instant::now();
        loop {
            if let Some(status) = child.try_wait()? {
                return Ok((status, started.elapsed()));
            }
            ensure!(
                started.elapsed() < Duration::from_secs(5),
                "it did not end on the second signal"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    })
    .await??;
    assert!(!status.0.success(), "a second signal is not a success");
    assert_eq!(status.0.code(), Some(130));
    assert!(status.1 < Duration::from_secs(5));
    Ok(())
}

/// On SIGTERM, `watch` finishes the line it is on, commits it and exits 0; a
/// restart with the same consumer prints the rest.
#[cfg(unix)]
#[tokio::test]
async fn watch_finishes_its_line_commits_and_exits_zero_on_sigterm() -> anyhow::Result<()> {
    let target = Target::start().await?;
    let t = target.tenant.clone();
    let mut sent = Vec::new();
    for n in 0..5 {
        let body = json!({"source": "e2e", "type": format!("e2e.n{n}")});
        sent.push(serde_json::to_value(
            target.publish("facts.build", &body).await?.envelope,
        )?);
    }
    let args = [
        "watch",
        "--tenant",
        &t,
        "--topic",
        "facts.build",
        "--consumer",
        "term",
    ];
    let mut child = command(&target, Some(&target.token), &args)?
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let lines = lines_of(&mut child)?;
    let pid = child.id();
    let (printed_before, status) = tokio::task::spawn_blocking(move || -> anyhow::Result<_> {
        let mut seen = Vec::new();
        while seen.len() < 2 {
            seen.push(lines.recv_timeout(SLACK).context("a line from watch")?);
        }
        let signalled = Command::new("kill")
            .args(["-TERM", &pid.to_string()])
            .status()?;
        ensure!(signalled.success(), "kill failed");
        // What it printed before it noticed, and nothing after it exited.
        while let Ok(line) = lines.recv_timeout(SLACK) {
            seen.push(line);
        }
        Ok((seen, child.wait()?))
    })
    .await??;
    assert!(status.success(), "exit {status}");
    let count = printed_before.len();
    assert!((2..=5).contains(&count), "{count} lines");

    // The broker has exactly what was printed.
    let state = one(
        &target,
        &target.token,
        &[
            "consumers",
            "get",
            "--tenant",
            &t,
            "--topic",
            "facts.build",
            "--consumer",
            "term",
        ],
    )
    .await?;
    assert_eq!(state["next"], count);

    // The rest, once.
    let rest = if count < 5 {
        let remaining = (5 - count).to_string();
        printed(
            &run(
                &target,
                Some(&target.token),
                &[
                    "watch",
                    "--tenant",
                    &t,
                    "--topic",
                    "facts.build",
                    "--consumer",
                    "term",
                    "--limit",
                    &remaining,
                ],
            )
            .await?,
        )?
    } else {
        Vec::new()
    };
    let seen: Vec<Value> = printed_before
        .iter()
        .map(|line| serde_json::from_str(line))
        .collect::<Result<Vec<Value>, _>>()?
        .into_iter()
        .chain(rest)
        .collect();
    assert_eq!(seen, sent, "nothing missed and nothing twice");
    Ok(())
}

/// Done criterion 2: `work pull | ack | fail` and `alerts ack` work with a
/// credential, and the rest of the operations with the admin's.
#[tokio::test]
async fn the_commands_do_what_their_operations_do() -> anyhow::Result<()> {
    let target = Target::start().await?;
    let t = target.tenant.clone();
    let admin = target.token.clone();
    // The first delivery is refused, so that the listing has an error to show.
    let receiver = Receiver::start(&target, [Reply::Status(500)]).await?;

    // principals create | list
    let scopes = json!([
        {"topic": "work.builds", "verbs": ["publish", "claim"]},
        {"topic": "alerts", "verbs": ["publish", "ack"]},
        {"topic": "facts.build", "verbs": ["publish", "subscribe"]},
    ])
    .to_string();
    let issued = one(
        &target,
        &admin,
        &[
            "principals",
            "create",
            "--kind",
            "agent",
            "--name",
            "builder-1",
            "--tenant",
            &t,
            "--scopes",
            &scopes,
            "--ttl-seconds",
            "600",
        ],
    )
    .await?;
    let agent = issued["credential"]
        .as_str()
        .context("a credential")?
        .to_owned();
    let agent_id = issued["principal"]["id"]
        .as_str()
        .context("an id")?
        .to_owned();
    assert_eq!(issued["principal"]["name"], "builder-1");
    let listed = printed(
        &run(
            &target,
            Some(&admin),
            &["principals", "list", "--tenant", &t],
        )
        .await?,
    )?;
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0]["id"], json!(agent_id));
    assert!(
        !listed[0].to_string().contains(&agent),
        "no credential in a listing"
    );

    // publish | poll with the credential.
    let published = one(
        &target,
        &agent,
        &[
            "publish",
            "--tenant",
            &t,
            "--topic",
            "facts.build",
            "--type",
            "build.done",
            "--source",
            "cli",
            "--data",
            r#"{"ok":true}"#,
            "--subject",
            "s1",
        ],
    )
    .await?;
    assert_eq!(published["principalname"], "builder-1");
    let polled = printed(
        &run(
            &target,
            Some(&agent),
            &[
                "poll",
                "--tenant",
                &t,
                "--topic",
                "facts.build",
                "--count",
                "5",
            ],
        )
        .await?,
    )?;
    assert_eq!(polled, vec![published]);

    // work publish | pull | fail | ack
    let item = one(
        &target,
        &agent,
        &[
            "work",
            "publish",
            "--tenant",
            &t,
            "--queue",
            "builds",
            "--type",
            "job.requested",
            "--source",
            "cli",
            "--data",
            &job(1)["data"].to_string(),
        ],
    )
    .await?;
    let item_id = item["itemid"].as_str().context("an item id")?.to_owned();
    assert_eq!(item["attempt"], 1);
    let pull = [
        "work",
        "pull",
        "--tenant",
        &t,
        "--queue",
        "builds",
        "--consumer",
        "w1",
    ];
    let claim = one(&target, &agent, &pull).await?;
    let lease = claim["lease_id"].as_str().context("a lease")?.to_owned();
    assert_eq!(claim["item"]["itemid"], json!(item_id));
    // A pull again by the same consumer is the same lease.
    assert_eq!(one(&target, &agent, &pull).await?, claim);

    let failed = one(
        &target,
        &agent,
        &[
            "work",
            "fail",
            "--tenant",
            &t,
            "--queue",
            "builds",
            "--item",
            &item_id,
            "--consumer",
            "w1",
            "--lease-id",
            &lease,
            "--reason",
            "it broke",
        ],
    )
    .await?;
    assert_eq!(failed["type"], "mansio.work.failed");
    assert_eq!(failed["data"]["reason"], "it broke");
    // --wait looks until the retry is claimable.
    let wait = (target.backoff(1) + SLACK).as_secs().to_string();
    let again = one(
        &target,
        &agent,
        &[
            "work",
            "pull",
            "--tenant",
            &t,
            "--queue",
            "builds",
            "--consumer",
            "w1",
            "--wait",
            &wait,
        ],
    )
    .await?;
    assert_eq!(again["item"]["attempt"], 2);
    let acked = one(
        &target,
        &agent,
        &[
            "work",
            "ack",
            "--tenant",
            &t,
            "--queue",
            "builds",
            "--item",
            &item_id,
            "--consumer",
            again["consumer"].as_str().context("a consumer")?,
            "--lease-id",
            again["lease_id"].as_str().context("a lease")?,
        ],
    )
    .await?;
    assert_eq!(acked["type"], "mansio.work.acked");
    // Nothing left: nothing printed, and it is not a failure.
    assert!(printed(&run(&target, Some(&agent), &pull).await?)?.is_empty());

    // alerts publish | ack
    let alert = one(
        &target,
        &agent,
        &[
            "alerts",
            "publish",
            "--tenant",
            &t,
            "--type",
            "disk.full",
            "--source",
            "cli",
        ],
    )
    .await?;
    let alert_id = alert["id"].as_str().context("an id")?.to_owned();
    let ack = ["alerts", "ack", "--tenant", &t, "--alert", &alert_id];
    assert_eq!(
        one(&target, &agent, &ack).await?["type"],
        "mansio.alert.acknowledged"
    );
    refused(&target, Some(&agent), &ack, "409").await?;

    // consumers commit | get
    let committed = one(
        &target,
        &agent,
        &[
            "consumers",
            "commit",
            "--tenant",
            &t,
            "--topic",
            "facts.build",
            "--consumer",
            "c",
            "--offset",
            "0",
        ],
    )
    .await?;
    assert_eq!(committed, json!({"consumer": "c", "offset": 0, "next": 1}));
    // Only a message that exists can be committed.
    refused(
        &target,
        Some(&agent),
        &[
            "consumers",
            "commit",
            "--tenant",
            &t,
            "--topic",
            "facts.build",
            "--consumer",
            "c",
            "--offset",
            "5",
        ],
        "409",
    )
    .await?;
    let state = one(
        &target,
        &agent,
        &[
            "consumers",
            "get",
            "--tenant",
            &t,
            "--topic",
            "facts.build",
            "--consumer",
            "c",
        ],
    )
    .await?;
    assert_eq!(state, committed);

    // What a credential may not do is refused.
    refused(
        &target,
        Some(&agent),
        &[
            "work",
            "pull",
            "--tenant",
            &t,
            "--queue",
            "reviews",
            "--consumer",
            "w",
        ],
        "403",
    )
    .await?;
    refused(&target, Some(&agent), &["principals", "list"], "403").await?;
    refused(
        &target,
        Some(&agent),
        &[
            "webhooks",
            "create",
            "--tenant",
            &t,
            "--topic",
            "facts.build",
            "--endpoint",
            &receiver.url,
        ],
        "403",
    )
    .await?;

    // webhooks create | list | delete
    let made = one(
        &target,
        &admin,
        &[
            "webhooks",
            "create",
            "--tenant",
            &t,
            "--topic",
            "facts.build",
            "--endpoint",
            &receiver.url,
        ],
    )
    .await?;
    let webhook_id = made["webhook"]["id"].as_str().context("an id")?.to_owned();
    assert!(
        made["secret"]
            .as_str()
            .is_some_and(|s| s.starts_with("whsec_"))
    );
    let hooks = printed(&run(&target, Some(&admin), &["webhooks", "list", "--tenant", &t]).await?)?;
    assert_eq!(hooks.len(), 1);
    assert_eq!(hooks[0]["id"], json!(webhook_id));
    assert!(hooks[0].get("secret").is_none());
    // It delivers the one message of facts.build, after one refusal, and the
    // listing says so: the offset it delivered, and the error before it.
    let wait = target.webhook_give_up() + target.webhook_backoff(1) + SLACK;
    let delivered = target
        .until("the delivery to be listed", wait, || async {
            let hooks =
                printed(&run(&target, Some(&admin), &["webhooks", "list", "--tenant", &t]).await?)?;
            Ok(hooks
                .into_iter()
                .find(|hook| hook["last_delivered_offset"] == 0))
        })
        .await?;
    assert_eq!(delivered["last_error"]["offset"], 0);
    assert_eq!(delivered["last_error"]["message"], "HTTP 500");
    // webhooks rotate: a new secret, shown once, and when the old one stops.
    let rotated = one(
        &target,
        &admin,
        &["webhooks", "rotate", "--id", &webhook_id],
    )
    .await?;
    assert_eq!(rotated["webhook"]["id"], json!(webhook_id));
    assert!(
        rotated["secret"]
            .as_str()
            .is_some_and(|s| s.starts_with("whsec_"))
    );
    assert!(
        rotated["secret"] != made["secret"],
        "the rotated secret is the same as the old one"
    );
    assert!(rotated["previous_secret_valid_until"].is_string());
    // A start position is first or next.
    refused(
        &target,
        Some(&admin),
        &[
            "webhooks",
            "create",
            "--tenant",
            &t,
            "--topic",
            "facts.build",
            "--endpoint",
            &receiver.url,
            "--start",
            "last",
        ],
        "first or next",
    )
    .await?;
    let deleted = one(
        &target,
        &admin,
        &["webhooks", "delete", "--id", &webhook_id],
    )
    .await?;
    assert_eq!(deleted["id"], json!(webhook_id));

    // principals revoke: the credential stops working.
    let revoked = one(
        &target,
        &admin,
        &["principals", "revoke", "--id", &agent_id],
    )
    .await?;
    assert_eq!(revoked["id"], json!(agent_id));
    refused(&target, Some(&agent), &pull, "401").await?;
    Ok(())
}

/// `work pull --wait` keeps looking, and returns as soon as there is an item.
#[tokio::test]
async fn work_pull_waits_for_an_item_to_arrive() -> anyhow::Result<()> {
    let target = Target::start().await?;
    let t = target.tenant.clone();
    let child = command(
        &target,
        Some(&target.token),
        &[
            "work",
            "pull",
            "--tenant",
            &t,
            "--queue",
            "builds",
            "--consumer",
            "w",
            "--wait",
            "20",
        ],
    )?
    .stdout(Stdio::piped())
    .stderr(Stdio::piped())
    .spawn()?;
    tokio::time::sleep(Duration::from_millis(600)).await;
    let item = target.work_publish("builds", &job(1)).await?.envelope;
    let output = tokio::task::spawn_blocking(move || child.wait_with_output()).await??;
    let lines = printed(&output)?;
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0]["item"]["id"], json!(item.id.to_string()));

    // And with nothing arriving it returns, quietly, when the wait ends.
    let started = std::time::Instant::now();
    let output = run(
        &target,
        Some(&target.token),
        &[
            "work",
            "pull",
            "--tenant",
            &t,
            "--queue",
            "empty",
            "--consumer",
            "w",
            "--wait",
            "1",
        ],
    )
    .await?;
    assert!(printed(&output)?.is_empty());
    assert!(started.elapsed() >= Duration::from_secs(1));
    assert!(started.elapsed() < Duration::from_secs(20));
    Ok(())
}

/// An MCP server that is running, spoken to over its stdin and stdout.
struct Mcp {
    child: Child,
    stdin: Option<ChildStdin>,
    lines: Lines<String>,
}

impl Mcp {
    fn start(binary: &std::path::Path, base: &str, token: &str) -> anyhow::Result<Self> {
        let mut child = Command::new(binary)
            .arg("mcp")
            .env("MANSIO_URL", base)
            .env("MANSIO_TOKEN", token)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()?;
        let lines = lines_of(&mut child)?;
        let stdin = child.stdin.take();
        Ok(Self {
            child,
            stdin,
            lines,
        })
    }

    fn send(&mut self, message: &Value) -> anyhow::Result<()> {
        let stdin = self.stdin.as_mut().context("stdin is closed")?;
        writeln!(stdin, "{message}")?;
        stdin.flush()?;
        Ok(())
    }

    fn receive(&mut self) -> anyhow::Result<Value> {
        let line = self
            .lines
            .recv_timeout(SLACK)
            .map_err(|_| anyhow!("no message from the MCP server within {SLACK:?}"))?;
        Ok(serde_json::from_str(&line)?)
    }

    /// A request and its answer.
    fn request(&mut self, id: u64, method: &str, params: Value) -> anyhow::Result<Value> {
        self.send(&json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}))?;
        let answer = self.receive()?;
        ensure!(
            answer["id"] == json!(id),
            "answer to another request: {answer}"
        );
        Ok(answer)
    }

    /// A tool call whose arguments are JSON text sent as written, so the
    /// numbers in it are not rewritten on the way.
    fn call_text(&mut self, id: u64, tool: &str, arguments: &str) -> anyhow::Result<String> {
        let line = format!(
            r#"{{"jsonrpc":"2.0","id":{id},"method":"tools/call","params":{{"name":"{tool}","arguments":{arguments}}}}}"#
        );
        let stdin = self.stdin.as_mut().context("stdin is closed")?;
        writeln!(stdin, "{line}")?;
        stdin.flush()?;
        let answer = self.receive()?;
        let result = answer.get("result").with_context(|| format!("{answer}"))?;
        ensure!(result["isError"] != json!(true), "{answer}");
        Ok(result["content"][0]["text"]
            .as_str()
            .context("a text result")?
            .to_owned())
    }

    /// A tool call, which must have been answered with a result.
    fn call(&mut self, id: u64, tool: &str, arguments: Value) -> anyhow::Result<(bool, String)> {
        let answer = self.request(
            id,
            "tools/call",
            json!({"name": tool, "arguments": arguments}),
        )?;
        let result = answer.get("result").with_context(|| format!("{answer}"))?;
        let text = result["content"][0]["text"]
            .as_str()
            .context("a text result")?
            .to_owned();
        Ok((result["isError"].as_bool().unwrap_or(false), text))
    }

    /// Close stdin, as a harness that is done with the server does, and wait
    /// for it to exit.
    fn finish(mut self) -> anyhow::Result<std::process::ExitStatus> {
        drop(self.stdin.take());
        Ok(self.child.wait()?)
    }
}

/// Done criterion 3: the MCP server speaks over stdio: initialize, list the
/// tools, call `work_pull` and `work_ack`.
#[tokio::test]
async fn the_mcp_server_lists_the_tools_and_pulls_and_acks_work_over_stdio() -> anyhow::Result<()> {
    let target = Target::start().await?;
    let t = target.tenant.clone();
    let agent = target
        .issue(
            "agent",
            "mcp-agent",
            &json!([
                {"topic": "work.builds", "verbs": ["claim"]},
                {"topic": "facts.numbers", "verbs": ["publish", "subscribe"]}
            ]),
            None,
        )
        .await?;
    let item = target.work_publish("builds", &job(1)).await?.envelope;
    let (base, token) = (target.base.clone(), agent.token.clone());
    let binary = crate::cli_binary()?;

    let talked = tokio::task::spawn_blocking(move || -> anyhow::Result<_> {
        let mut mcp = Mcp::start(&binary, &base, &token)?;
        let init = mcp.request(
            1,
            "initialize",
            json!({
                "protocolVersion": "2025-06-18",
                "capabilities": {},
                "clientInfo": {"name": "e2e", "version": "1"}
            }),
        )?;
        mcp.send(&json!({"jsonrpc": "2.0", "method": "notifications/initialized"}))?;
        let listed = mcp.request(2, "tools/list", json!({}))?;
        let args = json!({"tenant": t, "queue": "builds", "consumer": "claude-1"});
        let pulled = mcp.call(3, "work_pull", args.clone())?;
        // The answer to a pull may be lost: asking again gives the same lease.
        let again = mcp.call(4, "work_pull", args.clone())?;
        let claim: Value = serde_json::from_str(&pulled.1)?;
        let ack_args = json!({
            "tenant": t, "queue": "builds",
            "item": claim["item"]["itemid"], "consumer": claim["consumer"],
            "lease_id": claim["lease_id"]
        });
        // Work that takes longer than the lease extends it first.
        let mut extend_args = ack_args.clone();
        extend_args["seconds"] = json!(60);
        let extended = mcp.call(9, "work_extend", extend_args)?;
        let acked = mcp.call(5, "work_ack", ack_args.clone())?;
        let empty = mcp.call(6, "work_pull", args)?;
        let twice = mcp.call(7, "work_ack", ack_args)?;
        let bad = mcp.call(8, "work_pull", json!({"tenant": t}))?;
        // Numbers in `data` go in and come out as written.
        const DATA: &str = r#"{"big":123456789012345678901234567890,"exp":1e2,"long":0.1234567890123456789012345678901234567890}"#;
        mcp.call_text(
            10,
            "publish",
            &format!(
                r#"{{"tenant":"{t}","topic":"facts.numbers","type":"e2e.numbers","source":"e2e","data":{DATA}}}"#
            ),
        )?;
        let polled = mcp.call_text(
            11,
            "poll",
            &format!(r#"{{"tenant":"{t}","topic":"facts.numbers","offset":0,"count":10}}"#),
        )?;
        ensure!(
            polled.contains(&format!(r#""data":{DATA}"#)),
            "numbers changed over MCP: {polled}"
        );
        let status = mcp.finish()?;
        Ok((
            init, listed, pulled, again, extended, acked, empty, twice, bad, status,
        ))
    })
    .await??;
    let (init, listed, pulled, again, extended, acked, empty, twice, bad, status) = talked;

    assert_eq!(init["result"]["protocolVersion"], "2025-06-18");
    assert_eq!(init["result"]["serverInfo"]["name"], "mansio");
    let mut names: Vec<&str> = listed["result"]["tools"]
        .as_array()
        .context("tools")?
        .iter()
        .filter_map(|tool| tool["name"].as_str())
        .collect();
    names.sort_unstable();
    let mut expected = vec![
        "alerts_ack",
        "alerts_publish",
        "consumers_commit",
        "consumers_get",
        "poll",
        "principals_create",
        "principals_list",
        "principals_revoke",
        "publish",
        "registry_block",
        "registry_list",
        "registry_unblock",
        "webhooks_create",
        "webhooks_delete",
        "webhooks_list",
        "webhooks_rotate",
        "work_ack",
        "work_extend",
        "work_fail",
        "work_list",
        "work_publish",
        "work_pull",
        "work_release",
        "work_show",
    ];
    expected.sort_unstable();
    assert_eq!(
        names, expected,
        "every operation but watch, by the CLI's names"
    );

    assert!(!pulled.0, "{}", pulled.1);
    let claim: Value = serde_json::from_str(&pulled.1)?;
    assert_eq!(claim["item"]["id"], json!(item.id.to_string()));
    assert_eq!(again, pulled, "the same lease again");
    assert!(!extended.0, "{}", extended.1);
    let extended: Value = serde_json::from_str(&extended.1)?;
    assert_eq!(extended["type"], "mansio.work.extended");
    assert_eq!(extended["itemid"], claim["item"]["itemid"]);
    let ends = extended["data"]["expires_at"].clone();
    let ends = millis(&serde_json::from_value(ends)?)?;
    assert!(
        ends > millis(&serde_json::from_value(claim["expires_at"].clone())?)?,
        "the lease now ends later than the claim said"
    );
    assert!(!acked.0, "{}", acked.1);
    let acked: Value = serde_json::from_str(&acked.1)?;
    assert_eq!(acked["type"], "mansio.work.acked");
    assert_eq!(empty, (false, "no output".to_owned()));
    // A mistake is an answer the model can read, not a broken server.
    assert!(twice.0, "a second ack is refused: {}", twice.1);
    assert!(twice.1.contains("404"), "{}", twice.1);
    assert!(bad.0 && bad.1.contains("queue is required"), "{}", bad.1);
    assert!(status.success(), "exit {status}");

    assert_eq!(
        target.work_transitions().await?,
        ["claimed", "extended", "acked"]
    );
    Ok(())
}

/// The MCP tool `poll` prints each message's offset beside its envelope with
/// `offsets` true, and what it printed before without it.
#[tokio::test]
async fn the_mcp_poll_tool_prints_offsets_only_when_asked() -> anyhow::Result<()> {
    let target = Target::start().await?;
    let t = target.tenant.clone();
    let mut offsets = Vec::new();
    for n in 0..2 {
        let body = json!({"source": "e2e", "type": format!("e2e.n{n}")});
        offsets.push(crate::offset_of(
            &target.publish("facts.build", &body).await?,
        )?);
    }
    let (base, token) = (target.base.clone(), target.token.clone());
    let binary = crate::cli_binary()?;
    let from = offsets[0];

    let talked = tokio::task::spawn_blocking(move || -> anyhow::Result<_> {
        let mut mcp = Mcp::start(&binary, &base, &token)?;
        mcp.request(
            1,
            "initialize",
            json!({
                "protocolVersion": "2025-06-18",
                "capabilities": {},
                "clientInfo": {"name": "e2e", "version": "1"}
            }),
        )?;
        mcp.send(&json!({"jsonrpc": "2.0", "method": "notifications/initialized"}))?;
        let args = json!({"tenant": t, "topic": "facts.build", "offset": from, "count": 10});
        let plain = mcp.call(2, "poll", args.clone())?;
        let mut on = args.clone();
        on["offsets"] = json!(true);
        let located = mcp.call(3, "poll", on)?;
        let mut off = args.clone();
        off["offsets"] = json!(false);
        let off = mcp.call(4, "poll", off)?;
        let mut bad = args;
        bad["offsets"] = json!("yes");
        let bad = mcp.call(5, "poll", bad)?;
        let last: Value = serde_json::from_str(
            located
                .1
                .lines()
                .last()
                .context("poll with offsets printed nothing")?,
        )?;
        let committed = mcp.call(
            6,
            "consumers_commit",
            json!({
                "tenant": t, "topic": "facts.build",
                "consumer": "mcp-reader", "offset": last["offset"]
            }),
        )?;
        let status = mcp.finish()?;
        Ok((plain, located, off, bad, committed, status))
    })
    .await??;
    let (plain, located, off, bad, committed, status) = talked;

    assert!(!plain.0, "{}", plain.1);
    let lines: Vec<&str> = plain.1.lines().collect();
    assert_eq!(lines.len(), 2, "{}", plain.1);
    assert!(!located.0, "{}", located.1);
    let with: Vec<&str> = located.1.lines().collect();
    assert_eq!(with.len(), 2, "{}", located.1);
    for (i, line) in with.iter().enumerate() {
        assert_eq!(
            *line,
            format!(r#"{{"offset":{},"envelope":{}}}"#, offsets[i], lines[i])
        );
    }
    assert_eq!(off, plain, "offsets false prints what no offsets prints");
    assert!(
        bad.0 && bad.1.contains("offsets must be true or false"),
        "{}",
        bad.1
    );
    assert!(!committed.0, "{}", committed.1);
    let committed: Value = serde_json::from_str(&committed.1)?;
    assert_eq!(
        committed,
        json!({"consumer": "mcp-reader", "offset": offsets[1], "next": offsets[1] + 1})
    );
    assert!(status.success(), "exit {status}");
    Ok(())
}

/// `mansio work list`, `mansio work show` and the MCP tools print what the
/// routes return.
#[tokio::test]
async fn work_list_and_work_show_print_what_the_routes_return() -> anyhow::Result<()> {
    let target = Target::start().await?;
    let (t, queue) = (target.tenant.clone(), "listing");
    let first = target.work_publish(queue, &job(1)).await?.envelope;
    let second = target.work_publish(queue, &job(2)).await?.envelope;
    let claim = target.claim(queue, "w1", SLACK).await?;
    target.extend_claim(queue, &claim, Some(30)).await?;
    let acked = target.claim(queue, "w2", SLACK).await?;
    target.ack_claim(queue, &acked).await?;
    let third = target.work_publish(queue, &job(3)).await?.envelope;
    let (live, done) = (first.id.to_string(), second.id.to_string());
    assert_eq!(claim.item.id, first.id);
    assert_eq!(acked.item.id, second.id);

    let route = |rest: String| {
        let target = &target;
        async move {
            let (status, body) = target
                .authed(
                    reqwest::Method::GET,
                    &target.tenant_uri(&format!("work/{queue}/items{rest}")),
                    None,
                )
                .await?;
            ensure!(status == reqwest::StatusCode::OK, "{status}: {body}");
            anyhow::Ok(body)
        }
    };
    let listed = route(String::new()).await?;
    assert_eq!(listed["items"].as_array().map(Vec::len), Some(2));
    let filtered = route("?state=claimable&count=1".to_owned()).await?;
    let shown_live = route(format!("/{live}")).await?;
    let shown_done = route(format!("/{done}")).await?;
    assert_eq!(shown_done["state"], "finished");
    assert_eq!(shown_live["envelope"]["id"], json!(live));
    assert_eq!(listed["items"][1]["item_id"], json!(third.id.to_string()));

    let token = &target.token;
    let base = ["work", "list", "--tenant", &t, "--queue", queue];
    assert_eq!(one(&target, token, &base).await?, listed);
    let mut with_filter = base.to_vec();
    with_filter.extend(["--state", "claimable", "--count", "1"]);
    assert_eq!(one(&target, token, &with_filter).await?, filtered);
    for (item, expected) in [(&live, &shown_live), (&done, &shown_done)] {
        let args = [
            "work", "show", "--tenant", &t, "--queue", queue, "--item", item,
        ];
        assert_eq!(&one(&target, token, &args).await?, expected);
    }

    let (base_url, token_owned) = (target.base.clone(), token.clone());
    let binary = crate::cli_binary()?;
    let (list_args, live_id, done_id) = (json!({"tenant": t, "queue": queue}), live, done);
    let (tools, via_list, via_filter, via_live, via_done) =
        tokio::task::spawn_blocking(move || -> anyhow::Result<_> {
            let mut mcp = Mcp::start(&binary, &base_url, &token_owned)?;
            mcp.request(
                1,
                "initialize",
                json!({
                    "protocolVersion": "2025-06-18",
                    "capabilities": {},
                    "clientInfo": {"name": "e2e", "version": "1"}
                }),
            )?;
            mcp.send(&json!({"jsonrpc": "2.0", "method": "notifications/initialized"}))?;
            let tools = mcp.request(2, "tools/list", json!({}))?;
            let via_list = mcp.call(3, "work_list", list_args.clone())?;
            let mut filter = list_args.clone();
            filter["state"] = json!("claimable");
            filter["count"] = json!(1);
            let via_filter = mcp.call(4, "work_list", filter)?;
            let mut show = list_args.clone();
            show["item"] = json!(live_id);
            let via_live = mcp.call(5, "work_show", show.clone())?;
            show["item"] = json!(done_id);
            let via_done = mcp.call(6, "work_show", show)?;
            mcp.finish()?;
            Ok((tools, via_list, via_filter, via_live, via_done))
        })
        .await??;
    let names: Vec<&str> = tools["result"]["tools"]
        .as_array()
        .context("tools")?
        .iter()
        .filter_map(|tool| tool["name"].as_str())
        .collect();
    assert!(names.contains(&"work_list") && names.contains(&"work_show"));
    for (called, expected) in [
        (via_list, &listed),
        (via_filter, &filtered),
        (via_live, &shown_live),
        (via_done, &shown_done),
    ] {
        assert!(!called.0, "{}", called.1);
        assert_eq!(&serde_json::from_str::<Value>(&called.1)?, expected);
    }
    Ok(())
}

/// The MCP server without a token does not start.
#[tokio::test]
async fn the_mcp_server_does_not_start_without_a_token() -> anyhow::Result<()> {
    let target = Target::start().await?;
    let output = run(&target, None, &["mcp"]).await?;
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    assert!(String::from_utf8_lossy(&output.stderr).contains("MANSIO_TOKEN"));
    Ok(())
}

/// The principal with this subject in a `registry_list` answer, under the
/// local issuer.
fn registered(list: &Value, subject: &str) -> anyhow::Result<Value> {
    let local = list["issuers"]
        .as_array()
        .context("issuers")?
        .iter()
        .find(|issuer| issuer["issuer"] == "local")
        .context("the local issuer is listed")?;
    local["principals"]
        .as_array()
        .context("principals")?
        .iter()
        .find(|principal| principal["subject"] == subject)
        .cloned()
        .with_context(|| format!("{subject} is not listed: {list}"))
}

/// The registry is listed, and a principal blocked and unblocked, with the
/// same names and the same answers on HTTP, the CLI and MCP, and only by the
/// admin.
#[tokio::test]
async fn the_registry_is_the_same_on_http_the_cli_and_mcp_and_only_the_admins() -> anyhow::Result<()>
{
    let target = Target::start().await?;
    target.seed(&target.tenant, "facts.build").await?;
    let agent = target
        .issue(
            "agent",
            "registry-agent",
            &json!([{"topic": "facts.build", "verbs": ["publish"]}]),
            None,
        )
        .await?;
    let subject = agent.principal["subject"]
        .as_str()
        .context("the principal has a subject")?
        .to_owned();
    assert_eq!(agent.principal["issuer"], "local");

    let uri = format!("{}/v1/registry", target.base);
    let (status, over_http) = target.authed(reqwest::Method::GET, &uri, None).await?;
    assert_eq!(status, reqwest::StatusCode::OK, "{over_http}");
    let over_cli = one(&target, &target.token, &["registry", "list"]).await?;

    let (base, admin, agent_token) = (
        target.base.clone(),
        target.token.clone(),
        agent.token.clone(),
    );
    let binary = crate::cli_binary()?;
    let block_args = json!({"issuer": "local", "subject": subject});
    // The admin's MCP server is kept, to unblock with once the CLI has
    // blocked.
    let (over_mcp, mut mcp, refused_mcp) =
        tokio::task::spawn_blocking(move || -> anyhow::Result<_> {
            let mut mcp = Mcp::start(&binary, &base, &admin)?;
            let listed = mcp.call(1, "registry_list", json!({}))?;
            let mut as_agent = Mcp::start(&binary, &base, &agent_token)?;
            let refused = as_agent.call(1, "registry_list", json!({}))?;
            as_agent.finish()?;
            Ok((listed, mcp, refused))
        })
        .await??;
    assert!(!over_mcp.0, "{}", over_mcp.1);
    let over_mcp: Value = serde_json::from_str(&over_mcp.1)?;

    let principal = registered(&over_http, &subject)?;
    assert_eq!(registered(&over_cli, &subject)?, principal);
    assert_eq!(registered(&over_mcp, &subject)?, principal);
    let mut fields: Vec<&str> = principal
        .as_object()
        .context("an object")?
        .keys()
        .map(String::as_str)
        .collect();
    fields.sort_unstable();
    assert_eq!(
        fields,
        [
            "blocked",
            "claims",
            "created_at",
            "display_name",
            "expires_at",
            "first_seen",
            "id",
            "issuer",
            "kind",
            "last_blocked",
            "last_seen",
            "scopes",
            "subject",
            "tenant",
            "unblocked",
        ]
    );
    assert_eq!(principal["issuer"], "local");
    assert_eq!(principal["display_name"], "registry-agent");
    assert_eq!(principal["claims"], json!({}));
    assert_eq!(principal["blocked"], Value::Null);

    // Only the admin.
    let (status, body) = target
        .call(reqwest::Method::GET, &uri, Some(&agent.token), None)
        .await?;
    assert_eq!(status, reqwest::StatusCode::FORBIDDEN, "{body}");
    refused(&target, Some(&agent.token), &["registry", "list"], "403").await?;
    let block_cli = [
        "registry",
        "block",
        "--issuer",
        "local",
        "--subject",
        &subject,
    ];
    refused(&target, Some(&agent.token), &block_cli, "403").await?;
    assert!(refused_mcp.0, "{}", refused_mcp.1);
    assert!(refused_mcp.1.contains("403"), "{}", refused_mcp.1);

    // Blocked over the CLI: the next request is refused as blocked.
    let blocked = one(&target, &target.token, &block_cli).await?;
    assert_eq!(blocked["subject"], json!(subject));
    assert_eq!(blocked["blocked"]["by"], "service:mansio");
    assert!(blocked["blocked"]["at"].is_string());
    let (status, body) = agent.publish("facts.build").await?;
    assert_eq!(status, reqwest::StatusCode::FORBIDDEN, "{body}");
    assert!(
        body["error"]["message"]
            .as_str()
            .is_some_and(|why| why.contains("blocked")),
        "{body}"
    );

    // Unblocked over MCP: it works again.
    let (again, status) = tokio::task::spawn_blocking(move || -> anyhow::Result<_> {
        let again = mcp.call(2, "registry_unblock", block_args)?;
        Ok((again, mcp.finish()?))
    })
    .await??;
    assert!(status.success());
    assert!(!again.0, "{}", again.1);
    let again: Value = serde_json::from_str(&again.1)?;
    assert_eq!(again["blocked"], Value::Null);
    // The block stays in the record after the unblock.
    assert_eq!(again["last_blocked"], blocked["blocked"]);
    assert_eq!(again["unblocked"]["by"], "service:mansio");
    assert_eq!(
        agent.publish("facts.build").await?.0,
        reqwest::StatusCode::CREATED
    );
    Ok(())
}

/// Every `facts.work` fact that has a holder, and `work_show` of a leased
/// item, name the holder's issuer and subject, the ones `registry_list` gives
/// that principal, with the same names on HTTP, the CLI and MCP.
#[tokio::test]
async fn a_lease_names_its_holders_issuer_and_subject_on_http_the_cli_and_mcp() -> anyhow::Result<()>
{
    let target = Target::start().await?;
    let (t, queue) = (target.tenant.clone(), "held");
    target.seed_queue(queue).await?;
    let agent = target
        .issue(
            "agent",
            "pair-agent",
            &json!([{"topic": "work.held", "verbs": ["claim"]}]),
            None,
        )
        .await?;
    let post = |item: String, what: &'static str, body: Value| {
        let (target, token) = (&target, &agent.token);
        async move {
            let uri = target.tenant_uri(&format!("work/{queue}/items/{item}/{what}"));
            let (status, answer) = target
                .call(reqwest::Method::POST, &uri, Some(token), Some(&body))
                .await?;
            ensure!(
                status == reqwest::StatusCode::OK,
                "{what}: {status}: {answer}"
            );
            anyhow::Ok(())
        }
    };
    let pull = || async {
        let (status, claim) = agent.pull(queue).await?;
        ensure!(status == reqwest::StatusCode::OK, "{status}: {claim}");
        let item = claim["item"]["itemid"].as_str().context("itemid")?;
        let held = json!({"lease_id": claim["lease_id"], "consumer": claim["consumer"]});
        anyhow::Ok((item.to_owned(), held, claim))
    };
    let with_reason = |mut held: Value| {
        held["reason"] = json!("not now");
        held
    };

    // One item claimed, extended, released, claimed again and acked; one
    // claimed and failed; one claimed and held.
    let (first, held, claim) = pull().await?;
    agent.extend(queue, &claim).await?;
    post(first.clone(), "release", with_reason(held)).await?;
    let (again, _, claim) = pull().await?;
    assert_eq!(again, first);
    agent.ack(queue, &claim).await?;
    target.work_publish(queue, &job(1)).await?;
    let (second, held, _) = pull().await?;
    post(second, "fail", with_reason(held)).await?;
    target.work_publish(queue, &job(2)).await?;
    let (leased, _, _) = pull().await?;

    // The registry says who the agent is.
    let uri = format!("{}/v1/registry", target.base);
    let (_, registry) = target.authed(reqwest::Method::GET, &uri, None).await?;
    let subject = agent.principal["subject"].as_str().context("subject")?;
    let known = registered(&registry, subject)?;
    let (issuer, subject) = (known["issuer"].clone(), known["subject"].clone());
    assert_eq!(issuer, "local");

    // work_show and the facts, over HTTP.
    let show_uri = target.tenant_uri(&format!("work/{queue}/items/{leased}"));
    let (_, shown) = target.authed(reqwest::Method::GET, &show_uri, None).await?;
    let polled = target.poll("facts.work", "offset=0&count=50").await?;
    let over_http: Vec<Value> = polled
        .messages
        .iter()
        .map(|message| serde_json::to_value(&message.envelope))
        .collect::<Result<_, _>>()?;

    // The same over the CLI.
    let token = &target.token;
    let show_args = [
        "work", "show", "--tenant", &t, "--queue", queue, "--item", &leased,
    ];
    let shown_cli = one(&target, token, &show_args).await?;
    let poll_args = [
        "poll",
        "--tenant",
        &t,
        "--topic",
        "facts.work",
        "--offset",
        "0",
        "--count",
        "50",
    ];
    let over_cli = printed(&run(&target, Some(token), &poll_args).await?)?;

    // And over MCP.
    let (base, token_owned, binary) = (target.base.clone(), token.clone(), crate::cli_binary()?);
    let show = json!({"tenant": t, "queue": queue, "item": leased});
    let poll = json!({"tenant": t, "topic": "facts.work", "offset": 0, "count": 50});
    let (shown_mcp, over_mcp) = tokio::task::spawn_blocking(move || -> anyhow::Result<_> {
        let mut mcp = Mcp::start(&binary, &base, &token_owned)?;
        let shown = mcp.call(1, "work_show", show)?;
        let polled = mcp.call(2, "poll", poll)?;
        mcp.finish()?;
        Ok((shown, polled))
    })
    .await??;
    assert!(
        !shown_mcp.0 && !over_mcp.0,
        "{} {}",
        shown_mcp.1,
        over_mcp.1
    );
    let shown_mcp: Value = serde_json::from_str(&shown_mcp.1)?;
    let over_mcp: Vec<Value> = over_mcp
        .1
        .lines()
        .map(serde_json::from_str)
        .collect::<Result<_, _>>()?;

    for shown in [&shown, &shown_cli, &shown_mcp] {
        assert_eq!(shown["state"], "leased");
        assert_eq!(shown["holder"], "agent:pair-agent");
        assert_eq!(shown["holder_issuer"], issuer);
        assert_eq!(shown["holder_subject"], subject);
    }
    assert_eq!(over_cli, over_http);
    assert_eq!(over_mcp, over_http);
    let mut seen = Vec::new();
    for fact in &over_http {
        let data = &fact["data"];
        if data.get("holder").is_none() {
            continue;
        }
        assert_eq!(data["holder"], "agent:pair-agent", "{fact}");
        assert_eq!(data["holder_issuer"], issuer, "{fact}");
        assert_eq!(data["holder_subject"], subject, "{fact}");
        // The agent's own facts are stamped with the same pair.
        assert_eq!(fact["principalissuer"], issuer, "{fact}");
        assert_eq!(fact["principalsubject"], subject, "{fact}");
        seen.push(
            fact["type"]
                .as_str()
                .context("type")?
                .replace("mansio.work.", ""),
        );
    }
    assert_eq!(
        seen,
        [
            "claimed", "extended", "released", "claimed", "acked", "claimed", "failed", "claimed"
        ]
    );

    // A lease the server ends names its holder too: the engine's fact has no
    // publisher pair, and the holder's is in its data.
    let block = format!(
        "{}/v1/registry/issuers/local/subjects/{}/block",
        target.base,
        subject.as_str().context("subject")?
    );
    let (status, blocked) = target.authed(reqwest::Method::POST, &block, None).await?;
    assert_eq!(status, reqwest::StatusCode::OK, "{blocked}");
    assert_eq!(blocked["blocked"]["by"], "service:mansio");
    assert_eq!(blocked["blocked"]["by_issuer"], "local");
    assert_eq!(blocked["blocked"]["by_subject"], "admin");
    let polled = target.poll("facts.work", "offset=0&count=50").await?;
    let expired = polled
        .messages
        .iter()
        .map(|message| serde_json::to_value(&message.envelope))
        .collect::<Result<Vec<Value>, _>>()?
        .into_iter()
        .find(|fact| fact["type"] == "mansio.work.expired")
        .context("the lease was ended")?;
    assert_eq!(expired["data"]["reason"], "blocked");
    assert_eq!(expired["data"]["holder_issuer"], issuer);
    assert_eq!(expired["data"]["holder_subject"], subject);
    assert!(expired.get("principalissuer").is_none());
    Ok(())
}
