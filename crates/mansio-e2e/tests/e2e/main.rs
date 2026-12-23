//! End-to-end tests: publish and poll through the HTTP API, and through the
//! CLI binary; work items with claim, lease, ack, fail, retry and a dead
//! topic; alerts; the order of the sink; and credentials, which the broker
//! holds to their scopes.
//!
//! With `MANSIO_E2E_URL` unset, each test starts a server in this process on
//! a `MemoryBroker`. With it set, the tests use that server (CI runs them
//! against `docker compose` and Iggy), and `MANSIO_TOKEN` must be the token
//! it accepts. See `e2e/harness.rs`.

mod alerts;
mod compose;
mod consumers;
mod credentials;
mod events;
mod ha;
mod harness;
mod idempotency;
mod metrics;
mod ordering;
mod oversized;
mod passes;
mod receiver;
mod registry;
mod restart;
#[cfg(unix)]
mod runner;
mod sink;
mod sink_receiver;
mod surfaces;
mod watch_until;
#[cfg(unix)]
mod watcher;
mod webhooks;
mod work;
mod work_list;

use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::OnceLock;

use anyhow::{Context, anyhow, bail, ensure};
use harness::Target;
use mansio_core::api::Published;
use mansio_core::{Envelope, EventId};
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};

/// Where the server said a message landed. These tests publish one message at
/// a time and expect to be told.
fn offset_of(published: &Published) -> anyhow::Result<u64> {
    published
        .offset
        .context("the server stored the message but reported no offset")
}

/// An envelope body with every attribute a client may set.
fn full_body(id: &str) -> Value {
    json!({
        "specversion": "1.0",
        "id": id,
        "source": "https://example.com/builder",
        "type": "build.finished",
        "subject": "build/42",
        "time": "2026-10-26T12:00:00.123456789Z",
        "datacontenttype": "application/json",
        "data": {"ok": true, "n": [1, 2, {"deep": null}], "s": "é"},
        "correlationid": "corr-1",
        "causationid": "0192f1c2-7d3e-7a4b-8c5d-6e7f8091a2b0",
        "idempotencykey": "key-1",
        "scope": "work.builds:claim",
        "budget": "30.50 usd",
        "approvalstate": "requested",
        "recordid": "rec-9",
        "recordprevhash": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "recordhash": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        "itemid": "item-7",
        "attempt": 2
    })
}

#[tokio::test]
async fn a_published_envelope_is_polled_back_with_every_field_intact() -> anyhow::Result<()> {
    let target = Target::start().await?;
    let id = EventId::generate().to_string();
    let sent = full_body(&id);

    let published = target.publish("facts.builds", &sent).await?;

    // What the server was told, plus what it sets from the path and the token.
    let mut expected = sent;
    expected["tenant"] = json!(target.tenant);
    expected["topic"] = json!("facts.builds");
    expected["principalkind"] = json!("service");
    expected["principalname"] = json!("mansio");
    expected["principalissuer"] = json!("local");
    expected["principalsubject"] = json!("admin");
    assert_eq!(serde_json::to_value(&published.envelope)?, expected);

    let offset = offset_of(&published)?;
    let polled = target
        .poll("facts.builds", &format!("offset={offset}"))
        .await?;
    ensure!(
        polled.messages.len() == 1,
        "expected one message, got {}",
        polled.messages.len()
    );
    let message = &polled.messages[0];
    assert_eq!(message.offset, offset);
    assert_eq!(message.envelope.id.to_string(), id);
    assert_eq!(message.envelope, published.envelope);
    assert_eq!(serde_json::to_value(&message.envelope)?, expected);
    Ok(())
}

/// The raw text of the first `data` member in a JSON document, an object read
/// to its matching closing brace (braces inside strings do not count).
fn raw_data(text: &str) -> anyhow::Result<&str> {
    let start = text.find("\"data\":").context("the document has no data")? + "\"data\":".len();
    let rest = &text[start..];
    ensure!(rest.starts_with('{'), "data is not an object");
    let (mut depth, mut in_string, mut escaped) = (0_u32, false, false);
    for (at, c) in rest.char_indices() {
        match (in_string, escaped, c) {
            (true, true, _) => escaped = false,
            (true, false, '\\') => escaped = true,
            (true, false, '"') => in_string = false,
            (true, false, _) => {}
            (false, _, '"') => in_string = true,
            (false, _, '{') => depth += 1,
            (false, _, '}') => {
                depth -= 1;
                if depth == 0 {
                    return Ok(&rest[..=at]);
                }
            }
            _ => {}
        }
    }
    bail!("data is not closed")
}

#[tokio::test]
async fn numbers_in_data_come_back_exactly_as_published() -> anyhow::Result<()> {
    const DATA: &str = r#"{"big":123456789012345678901234567890,"exp":1e2,"long":0.1234567890123456789012345678901234567890}"#;
    let target = Target::start().await?;
    let id = EventId::generate().to_string();
    let body = format!(
        r#"{{"id":"{id}","source":"e2e","type":"e2e.numbers","datacontenttype":"application/json","data":{DATA}}}"#
    );

    let response = target
        .http
        .post(target.messages_uri("facts.numbers"))
        .bearer_auth(&target.token)
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(body)
        .send()
        .await?;
    ensure!(
        response.status() == StatusCode::CREATED,
        "publish answered {}",
        response.status()
    );
    let published = response.text().await?;
    assert_eq!(raw_data(&published)?, DATA);

    let response = target
        .http
        .get(format!("{}?offset=0", target.messages_uri("facts.numbers")))
        .bearer_auth(&target.token)
        .send()
        .await?;
    ensure!(
        response.status() == StatusCode::OK,
        "poll answered {}",
        response.status()
    );
    let polled = response.text().await?;
    assert_eq!(raw_data(&polled)?, DATA);
    Ok(())
}

#[tokio::test]
async fn omitted_id_and_time_are_filled_in_and_kept() -> anyhow::Result<()> {
    let target = Target::start().await?;
    let published = target
        .publish(
            "facts.build",
            &json!({"source": "e2e", "type": "e2e.minimal"}),
        )
        .await?;
    assert!(published.envelope.time.is_some());

    let polled = target.poll("facts.build", "offset=0").await?;
    let envelopes: Vec<&Envelope> = polled.messages.iter().map(|m| &m.envelope).collect();
    assert_eq!(envelopes, vec![&published.envelope]);
    Ok(())
}

#[tokio::test]
async fn polling_continues_from_an_offset_in_publish_order() -> anyhow::Result<()> {
    let target = Target::start().await?;
    let mut offsets = Vec::new();
    for n in 0..4 {
        let body = json!({"source": "e2e", "type": format!("e2e.n{n}")});
        offsets.push(offset_of(&target.publish("alerts", &body).await?)?);
    }
    ensure!(
        offsets.windows(2).all(|w| w[1] == w[0] + 1),
        "offsets {offsets:?} are not consecutive"
    );

    let page = target
        .poll("alerts", &format!("offset={}&count=2", offsets[1]))
        .await?;
    let types: Vec<&str> = page
        .messages
        .iter()
        .map(|m| m.envelope.event_type.as_str())
        .collect();
    assert_eq!(types, ["e2e.n1", "e2e.n2"]);

    let past_end = target
        .poll("alerts", &format!("offset={}", offsets[3] + 1))
        .await?;
    assert!(past_end.messages.is_empty());
    Ok(())
}

#[tokio::test]
async fn a_body_carrying_a_server_set_attribute_is_refused() -> anyhow::Result<()> {
    let target = Target::start().await?;
    for name in ["principalkind", "principalname", "tenant", "topic"] {
        let mut body = json!({"source": "e2e", "type": "e2e.forged"});
        body[name] = json!("agent");
        let (status, response) = target
            .call(
                Method::POST,
                &target.messages_uri("facts.build"),
                Some(&target.token),
                Some(&body),
            )
            .await?;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{name}: {response}");
        assert_eq!(response["error"]["code"], "bad_request");
    }
    // Nothing was stored, and so there is no topic.
    assert!(target.read("facts.build").await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn a_bad_topic_name_is_refused() -> anyhow::Result<()> {
    let target = Target::start().await?;
    let body = json!({"source": "e2e", "type": "e2e.bad"});
    for topic in ["facts", "facts.Build", "queue.builds", "work.", "alerts.x"] {
        let (status, response) = target
            .call(
                Method::POST,
                &target.messages_uri(topic),
                Some(&target.token),
                Some(&body),
            )
            .await?;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "publish to {topic}: {response}"
        );
        let (status, _) = target
            .call(
                Method::GET,
                &target.messages_uri(topic),
                Some(&target.token),
                None,
            )
            .await?;
        assert_eq!(status, StatusCode::BAD_REQUEST, "poll of {topic}");
    }
    Ok(())
}

#[tokio::test]
async fn a_request_without_the_token_is_refused() -> anyhow::Result<()> {
    let target = Target::start().await?;
    let body = json!({"source": "e2e", "type": "e2e.anonymous"});
    for token in [None, Some("not-the-token")] {
        let (status, response) = target
            .call(
                Method::POST,
                &target.messages_uri("alerts"),
                token,
                Some(&body),
            )
            .await?;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "publish with {token:?}");
        assert_eq!(response["error"]["code"], "unauthorized");
        let (status, _) = target
            .call(Method::GET, &target.messages_uri("alerts"), token, None)
            .await?;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "poll with {token:?}");
    }
    // The health check is the one open route.
    let (status, _) = target
        .call(Method::GET, &format!("{}/healthz", target.base), None, None)
        .await?;
    assert_eq!(status, StatusCode::OK);
    Ok(())
}

#[tokio::test]
async fn a_wrong_method_is_refused_in_the_error_shape() -> anyhow::Result<()> {
    let target = Target::start().await?;
    let messages = target.messages_uri("alerts");
    let routes = [
        (Method::DELETE, messages),
        (Method::GET, format!("{}/v1/principals/x", target.base)),
        (Method::POST, format!("{}/healthz", target.base)),
        (Method::PUT, format!("{}/v1/settings", target.base)),
        (Method::POST, format!("{}/v1/events", target.base)),
        (Method::GET, format!("{}/v1/webhooks/x", target.base)),
    ];
    for (method, uri) in routes {
        for token in [Some(target.token.as_str()), None] {
            let (status, response) = target.call(method.clone(), &uri, token, None).await?;
            assert_eq!(
                status,
                StatusCode::METHOD_NOT_ALLOWED,
                "{method} {uri}: {response}"
            );
            assert_eq!(response["error"]["code"], "method_not_allowed");
            assert!(response["error"]["message"].is_string(), "{response}");
        }
    }
    Ok(())
}

/// The `mansio` binary, built once per test run so it is never stale.
fn cli_binary() -> anyhow::Result<PathBuf> {
    static BINARY: OnceLock<Result<PathBuf, String>> = OnceLock::new();
    BINARY
        .get_or_init(|| build_cli().map_err(|e| format!("{e:#}")))
        .clone()
        .map_err(|e| anyhow!(e))
}

fn build_cli() -> anyhow::Result<PathBuf> {
    let mut dir = std::env::current_exe()?;
    dir.pop();
    if dir.ends_with("deps") {
        dir.pop();
    }
    let profile = match dir.file_name().and_then(|name| name.to_str()) {
        Some("debug") | None => "dev".to_owned(),
        Some(other) => other.to_owned(),
    };
    let cargo = std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into());
    let build = Command::new(cargo)
        .args([
            "build",
            "--locked",
            "--quiet",
            "--package",
            "mansio",
            "--profile",
            &profile,
        ])
        .output()
        .context("running cargo build for the mansio binary")?;
    if !build.status.success() {
        bail!(
            "building mansio failed: {}",
            String::from_utf8_lossy(&build.stderr)
        );
    }
    let binary = dir.join(format!("mansio{}", std::env::consts::EXE_SUFFIX));
    ensure!(binary.exists(), "{} was not built", binary.display());
    Ok(binary)
}

async fn run_cli(target: &Target, args: Vec<String>) -> anyhow::Result<Output> {
    let binary = cli_binary()?;
    let (url, token) = (target.base.clone(), target.token.clone());
    tokio::task::spawn_blocking(move || {
        Command::new(binary)
            .args(args)
            .env("MANSIO_URL", url)
            .env("MANSIO_TOKEN", token)
            .output()
    })
    .await?
    .context("running the mansio binary")
}

fn only_line(output: &Output) -> anyhow::Result<Value> {
    ensure!(
        output.status.success(),
        "mansio failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout.clone())?;
    let mut lines = stdout.lines();
    let line = lines
        .next()
        .ok_or_else(|| anyhow!("mansio printed nothing"))?;
    ensure!(
        lines.next().is_none(),
        "mansio printed more than one line: {stdout}"
    );
    Ok(serde_json::from_str(line)?)
}

#[tokio::test]
async fn the_cli_publishes_then_polls() -> anyhow::Result<()> {
    let target = Target::start().await?;
    let args = |words: &[&str]| words.iter().map(|w| (*w).to_owned()).collect::<Vec<_>>();

    let published = run_cli(
        &target,
        args(&[
            "publish",
            "--tenant",
            &target.tenant,
            "--topic",
            "facts.build",
            "--type",
            "e2e.cli",
            "--source",
            "e2e",
            "--subject",
            "s1",
            "--data",
            r#"{"n":1}"#,
            "--correlation-id",
            "c1",
            "--causation-id",
            "k1",
            "--idempotency-key",
            "i1",
        ]),
    )
    .await?;
    let published = only_line(&published)?;
    assert_eq!(published["type"], "e2e.cli");
    assert_eq!(published["tenant"], json!(target.tenant));
    assert_eq!(published["principalkind"], "service");
    assert_eq!(published["data"], json!({"n": 1}));
    assert_eq!(published["correlationid"], "c1");
    assert_eq!(published["causationid"], "k1");
    assert_eq!(published["idempotencykey"], "i1");
    assert_eq!(published["subject"], "s1");

    let polled = run_cli(
        &target,
        args(&[
            "poll",
            "--tenant",
            &target.tenant,
            "--topic",
            "facts.build",
            "--offset",
            "0",
            "--count",
            "10",
        ]),
    )
    .await?;
    assert_eq!(only_line(&polled)?, published);
    Ok(())
}

#[tokio::test]
async fn the_cli_keeps_numbers_in_data_exactly_as_published() -> anyhow::Result<()> {
    const DATA: &str = r#"{"big":123456789012345678901234567890,"exp":1e2,"long":0.1234567890123456789012345678901234567890}"#;
    let target = Target::start().await?;
    let args = |words: &[&str]| words.iter().map(|w| (*w).to_owned()).collect::<Vec<_>>();

    let published = run_cli(
        &target,
        args(&[
            "publish",
            "--tenant",
            &target.tenant,
            "--topic",
            "facts.numbers",
            "--type",
            "e2e.numbers",
            "--source",
            "e2e",
            "--data",
            DATA,
        ]),
    )
    .await?;
    ensure!(
        published.status.success(),
        "mansio failed: {}",
        String::from_utf8_lossy(&published.stderr)
    );
    assert_eq!(raw_data(&String::from_utf8(published.stdout)?)?, DATA);

    let polled = run_cli(
        &target,
        args(&[
            "poll",
            "--tenant",
            &target.tenant,
            "--topic",
            "facts.numbers",
            "--offset",
            "0",
            "--count",
            "10",
        ]),
    )
    .await?;
    ensure!(
        polled.status.success(),
        "mansio failed: {}",
        String::from_utf8_lossy(&polled.stderr)
    );
    assert_eq!(raw_data(&String::from_utf8(polled.stdout)?)?, DATA);
    Ok(())
}

#[tokio::test]
async fn the_cli_prints_offsets_with_the_envelopes_only_when_asked() -> anyhow::Result<()> {
    let target = Target::start().await?;
    let mut offsets = Vec::new();
    for n in 0..3 {
        let body = json!({"source": "e2e", "type": format!("e2e.n{n}")});
        offsets.push(offset_of(&target.publish("facts.build", &body).await?)?);
    }
    let from = offsets[0].to_string();
    let poll = |with_offsets: bool| {
        let mut words = vec![
            "poll".to_owned(),
            "--tenant".to_owned(),
            target.tenant.clone(),
            "--topic".to_owned(),
            "facts.build".to_owned(),
            "--offset".to_owned(),
            from.clone(),
            "--count".to_owned(),
            "10".to_owned(),
        ];
        if with_offsets {
            words.push("--offsets".to_owned());
        }
        words
    };
    let lines = |output: &Output| -> anyhow::Result<Vec<String>> {
        ensure!(
            output.status.success(),
            "mansio failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        Ok(String::from_utf8(output.stdout.clone())?
            .lines()
            .map(str::to_owned)
            .collect())
    };

    let plain = lines(&run_cli(&target, poll(false)).await?)?;
    assert_eq!(plain.len(), 3, "{plain:?}");
    for (n, line) in plain.iter().enumerate() {
        let envelope: Value = serde_json::from_str(line)?;
        assert_eq!(envelope["type"], format!("e2e.n{n}"));
    }

    let located = lines(&run_cli(&target, poll(true)).await?)?;
    assert_eq!(located.len(), 3, "{located:?}");
    for (i, line) in located.iter().enumerate() {
        assert_eq!(
            *line,
            format!(r#"{{"offset":{},"envelope":{}}}"#, offsets[i], plain[i])
        );
    }
    Ok(())
}

#[tokio::test]
async fn a_reader_keeps_its_place_by_committing_the_offsets_poll_prints() -> anyhow::Result<()> {
    let target = Target::start().await?;
    let mut offsets = Vec::new();
    for n in 0..3 {
        let body = json!({"source": "e2e", "type": format!("e2e.n{n}")});
        offsets.push(offset_of(&target.publish("facts.build", &body).await?)?);
    }
    let poll = |from: u64, count: Option<u64>| {
        let mut words = vec![
            "poll".to_owned(),
            "--tenant".to_owned(),
            target.tenant.clone(),
            "--topic".to_owned(),
            "facts.build".to_owned(),
            "--offset".to_owned(),
            from.to_string(),
        ];
        if let Some(count) = count {
            words.extend(["--count".to_owned(), count.to_string()]);
        }
        words.push("--offsets".to_owned());
        words
    };
    let consumers = |verb: &str, offset: Option<u64>| {
        let mut words = vec![
            "consumers".to_owned(),
            verb.to_owned(),
            "--tenant".to_owned(),
            target.tenant.clone(),
            "--topic".to_owned(),
            "facts.build".to_owned(),
            "--consumer".to_owned(),
            "reader".to_owned(),
        ];
        if let Some(offset) = offset {
            words.extend(["--offset".to_owned(), offset.to_string()]);
        }
        words
    };

    let first = run_cli(&target, poll(offsets[0], Some(2))).await?;
    ensure!(
        first.status.success(),
        "mansio failed: {}",
        String::from_utf8_lossy(&first.stderr)
    );
    let stdout = String::from_utf8(first.stdout)?;
    let lines: Vec<Value> = stdout
        .lines()
        .map(serde_json::from_str)
        .collect::<Result<_, _>>()?;
    assert_eq!(lines.len(), 2, "{stdout}");
    let handled = lines[1]["offset"]
        .as_u64()
        .context("the last line has no offset")?;
    assert_eq!(handled, offsets[1]);

    let committed = only_line(&run_cli(&target, consumers("commit", Some(handled))).await?)?;
    assert_eq!(
        committed,
        json!({"consumer": "reader", "offset": offsets[1], "next": offsets[1] + 1})
    );
    let got = only_line(&run_cli(&target, consumers("get", None)).await?)?;
    assert_eq!(got, committed);
    let next = got["next"].as_u64().context("get answered no next")?;

    let second = only_line(&run_cli(&target, poll(next, None)).await?)?;
    assert_eq!(second["offset"], json!(offsets[2]));
    assert_eq!(second["envelope"]["type"], "e2e.n2");

    let committed = only_line(&run_cli(&target, consumers("commit", Some(offsets[2]))).await?)?;
    assert_eq!(committed["next"], json!(offsets[2] + 1));
    let next = committed["next"]
        .as_u64()
        .context("commit answered no next")?;
    let last = run_cli(&target, poll(next, None)).await?;
    ensure!(
        last.status.success(),
        "mansio failed: {}",
        String::from_utf8_lossy(&last.stderr)
    );
    assert!(
        last.stdout.is_empty(),
        "{}",
        String::from_utf8_lossy(&last.stdout)
    );
    Ok(())
}

#[tokio::test]
async fn multi_line_data_is_kept_on_one_line_with_its_numbers() -> anyhow::Result<()> {
    const COMPACT: &str = r#"{"big":123456789012345678901234567890,"exp":1e2,"s":"a b"}"#;
    let target = Target::start().await?;
    let id = EventId::generate().to_string();
    let body = format!(
        "{{\"id\":\"{id}\",\"source\":\"e2e\",\"type\":\"e2e.numbers\",\"data\":{{\n  \"big\": 123456789012345678901234567890,\n  \"exp\": 1e2,\n  \"s\": \"a b\"\n}}}}"
    );
    let response = target
        .http
        .post(target.messages_uri("facts.numbers"))
        .bearer_auth(&target.token)
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(body)
        .send()
        .await?;
    ensure!(response.status() == StatusCode::CREATED, "publish refused");
    assert_eq!(raw_data(&response.text().await?)?, COMPACT);

    // The sink is JSON Lines: a record that spanned lines would not parse.
    if let Some(records) = target.sink_records()? {
        assert_eq!(records.len(), 1);
    }

    // The CLI prints one object per line.
    let words = [
        "poll",
        "--tenant",
        &target.tenant,
        "--topic",
        "facts.numbers",
        "--offset",
        "0",
        "--count",
        "10",
    ];
    let polled = run_cli(&target, words.iter().map(|w| (*w).to_owned()).collect()).await?;
    ensure!(polled.status.success(), "mansio poll failed");
    let out = String::from_utf8(polled.stdout)?;
    assert_eq!(out.trim_end().lines().count(), 1, "{out}");
    assert_eq!(raw_data(&out)?, COMPACT);
    Ok(())
}

#[tokio::test]
async fn the_cli_exits_non_zero_with_a_message_on_refusal() -> anyhow::Result<()> {
    let target = Target::start().await?;

    // The server refuses a count of zero.
    let output = run_cli(
        &target,
        [
            "poll",
            "--tenant",
            &target.tenant,
            "--topic",
            "alerts",
            "--count",
            "0",
        ]
        .map(str::to_owned)
        .to_vec(),
    )
    .await?;
    assert!(!output.status.success());
    let stderr = String::from_utf8(output.stderr)?;
    assert!(
        stderr.contains("refused") && stderr.contains("count must be"),
        "{stderr}"
    );
    assert!(output.stdout.is_empty());

    // The CLI refuses a bad topic before sending anything.
    let output = run_cli(
        &target,
        ["poll", "--tenant", &target.tenant, "--topic", "nope"]
            .map(str::to_owned)
            .to_vec(),
    )
    .await?;
    assert!(!output.status.success());
    Ok(())
}
