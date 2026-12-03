//! When `mansio watch` ends: a topic's first message, `--wait` and `--until-caught-up`.

use std::process::{Output, Stdio};
use std::time::{Duration, Instant};

use anyhow::{Context, ensure};
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};

use crate::harness::{SLACK, Target};
use crate::surfaces::command_at;

/// The topic the tests watch unless they name another.
const TOPIC: &str = "facts.build";

/// The seconds given to `--wait` in the bounded tests.
const WAIT: u64 = 2;

/// Run the binary to its end, and answer what it did and how long it took.
async fn timed(target: &Target, token: &str, args: &[&str]) -> anyhow::Result<(Output, Duration)> {
    let mut command = command_at(&target.base, Some(token), args)?;
    let started = Instant::now();
    let output = tokio::task::spawn_blocking(move || command.output())
        .await?
        .context("running the mansio binary")?;
    Ok((output, started.elapsed()))
}

/// What the binary printed, one JSON value a line.
fn lines(output: &Output) -> anyhow::Result<Vec<Value>> {
    String::from_utf8(output.stdout.clone())?
        .lines()
        .map(|line| serde_json::from_str(line).with_context(|| format!("not JSON: {line}")))
        .collect()
}

/// The place a named consumer has on a topic.
async fn next_of(target: &Target, topic: &str, consumer: &str) -> anyhow::Result<u64> {
    let (status, body) = target
        .authed(Method::GET, &target.consumer_uri(topic, consumer), None)
        .await?;
    ensure!(
        status == StatusCode::OK,
        "the consumer answered {status}: {body}"
    );
    body["next"]
        .as_u64()
        .with_context(|| format!("no next in {body}"))
}

/// Publish one envelope, and answer it as the watch prints it.
async fn publish(target: &Target, topic: &str, n: u32) -> anyhow::Result<Value> {
    let body = json!({"source": "e2e", "type": format!("e2e.n{n}")});
    let published = target.publish(topic, &body).await?;
    Ok(serde_json::to_value(published.envelope)?)
}

/// The exit status, the stderr and the lines of a run, for a failed check.
fn shown(output: &Output) -> String {
    format!(
        "{}: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    )
}

#[tokio::test]
async fn a_watch_started_before_the_first_publish_prints_the_first_message() -> anyhow::Result<()> {
    let target = Target::start().await?;
    let t = target.tenant.clone();
    let slack = SLACK.as_secs().to_string();
    let mut children = Vec::new();
    for start in [["--consumer", "early"], ["--from", "0"]] {
        let child = command_at(
            &target.base,
            Some(&target.token),
            &[
                "watch",
                "--tenant",
                &t,
                "--topic",
                "facts.first",
                start[0],
                start[1],
                "--limit",
                "1",
                "--wait",
                &slack,
            ],
        )?
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
        children.push(child);
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    for child in &mut children {
        ensure!(
            child.try_wait()?.is_none(),
            "a watch of a topic nobody has published to exited at once"
        );
    }
    let first = publish(&target, "facts.first", 0).await?;
    for child in children {
        let output = tokio::task::spawn_blocking(move || child.wait_with_output()).await??;
        ensure!(output.status.success(), "{}", shown(&output));
        assert_eq!(lines(&output)?, vec![first.clone()]);
    }
    assert_eq!(next_of(&target, "facts.first", "early").await?, 1);
    Ok(())
}

#[tokio::test]
async fn a_watch_whose_wait_runs_out_before_its_limit_exits_5() -> anyhow::Result<()> {
    let target = Target::start().await?;
    let t = target.tenant.clone();
    let wait = WAIT.to_string();
    let only = publish(&target, TOPIC, 0).await?;

    let (output, took) = timed(
        &target,
        &target.token,
        &[
            "watch",
            "--tenant",
            &t,
            "--topic",
            TOPIC,
            "--consumer",
            "bounded",
            "--limit",
            "2",
            "--wait",
            &wait,
        ],
    )
    .await?;
    assert_eq!(output.status.code(), Some(5), "{}", shown(&output));
    assert_eq!(lines(&output)?, vec![only]);
    let stderr = String::from_utf8_lossy(&output.stderr);
    ensure!(
        stderr.contains("ran out after 1 of 2 envelopes"),
        "{stderr:?}"
    );
    ensure!(took >= Duration::from_secs(WAIT), "it took {took:?}");
    ensure!(took < Duration::from_secs(WAIT) + SLACK, "it took {took:?}");
    assert_eq!(next_of(&target, TOPIC, "bounded").await?, 1);

    let (output, _) = timed(
        &target,
        &target.token,
        &[
            "watch",
            "--tenant",
            &t,
            "--topic",
            "facts.nobody",
            "--from",
            "0",
            "--limit",
            "1",
            "--wait",
            &wait,
        ],
    )
    .await?;
    assert_eq!(output.status.code(), Some(5), "{}", shown(&output));
    assert!(lines(&output)?.is_empty());
    Ok(())
}

#[tokio::test]
async fn a_watch_with_a_wait_and_no_limit_exits_0_when_it_runs_out() -> anyhow::Result<()> {
    let target = Target::start().await?;
    let t = target.tenant.clone();
    let wait = WAIT.to_string();
    let expected = vec![
        publish(&target, TOPIC, 0).await?,
        publish(&target, TOPIC, 1).await?,
    ];

    let (output, took) = timed(
        &target,
        &target.token,
        &[
            "watch",
            "--tenant",
            &t,
            "--topic",
            TOPIC,
            "--consumer",
            "open",
            "--wait",
            &wait,
        ],
    )
    .await?;
    ensure!(output.status.success(), "{}", shown(&output));
    assert_eq!(lines(&output)?, expected);
    ensure!(took >= Duration::from_secs(WAIT), "it took {took:?}");
    ensure!(took < Duration::from_secs(WAIT) + SLACK, "it took {took:?}");
    assert_eq!(next_of(&target, TOPIC, "open").await?, 2);
    Ok(())
}

#[tokio::test]
async fn a_watch_until_caught_up_prints_what_is_waiting_commits_and_exits_0() -> anyhow::Result<()>
{
    let target = Target::start().await?;
    let t = target.tenant.clone();
    let mut expected = Vec::new();
    for n in 0..3 {
        expected.push(publish(&target, TOPIC, n).await?);
    }
    let catcher = [
        "watch",
        "--tenant",
        &t,
        "--topic",
        TOPIC,
        "--consumer",
        "catcher",
        "--until-caught-up",
        "--limit",
        "5",
    ];

    let (output, took) = timed(&target, &target.token, &catcher).await?;
    ensure!(output.status.success(), "{}", shown(&output));
    assert_eq!(lines(&output)?, expected);
    ensure!(took < SLACK, "it took {took:?}");
    assert_eq!(next_of(&target, TOPIC, "catcher").await?, 3);

    // Again: nothing is waiting, and the place stays.
    let (output, _) = timed(&target, &target.token, &catcher).await?;
    ensure!(output.status.success(), "{}", shown(&output));
    assert!(lines(&output)?.is_empty());
    assert_eq!(next_of(&target, TOPIC, "catcher").await?, 3);

    // With a wait too, the first to come ends it.
    let (output, took) = timed(
        &target,
        &target.token,
        &[
            "watch",
            "--tenant",
            &t,
            "--topic",
            TOPIC,
            "--consumer",
            "catcher",
            "--until-caught-up",
            "--wait",
            "60",
        ],
    )
    .await?;
    ensure!(output.status.success(), "{}", shown(&output));
    assert!(lines(&output)?.is_empty());
    ensure!(took < SLACK, "it took {took:?}");

    // A topic nobody has published to is caught up at once.
    let (output, took) = timed(
        &target,
        &target.token,
        &[
            "watch",
            "--tenant",
            &t,
            "--topic",
            "facts.nobody",
            "--consumer",
            "catcher",
            "--until-caught-up",
        ],
    )
    .await?;
    ensure!(output.status.success(), "{}", shown(&output));
    assert!(lines(&output)?.is_empty());
    ensure!(took < SLACK, "it took {took:?}");
    Ok(())
}

#[tokio::test]
async fn a_watch_of_a_topic_it_may_not_read_still_exits_1() -> anyhow::Result<()> {
    let target = Target::start().await?;
    let t = target.tenant.clone();
    let reader = target
        .issue(
            "person",
            "reader",
            &json!([{"topic": "facts.build", "verbs": ["subscribe"]}]),
            None,
        )
        .await?;
    for start in [["--consumer", "w"], ["--from", "0"]] {
        let (output, took) = timed(
            &target,
            &reader.token,
            &[
                "watch",
                "--tenant",
                &t,
                "--topic",
                "facts.other",
                start[0],
                start[1],
                "--until-caught-up",
                "--wait",
                "60",
            ],
        )
        .await?;
        assert_eq!(output.status.code(), Some(1), "{}", shown(&output));
        assert!(lines(&output)?.is_empty());
        let stderr = String::from_utf8_lossy(&output.stderr);
        ensure!(stderr.contains("403"), "{stderr:?}");
        ensure!(took < SLACK, "it took {took:?}");
    }
    Ok(())
}
