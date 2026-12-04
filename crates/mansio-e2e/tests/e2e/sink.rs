//! The HTTP sink against the reference receiver: an in-process server whose
//! sink is an `HttpSink` pointed at a `SinkReceiver`.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, ensure};
use mansio_core::{Envelope, Sink};
use mansio_server::{HttpSink, HttpSinkSettings};
use reqwest::{Method, StatusCode};
use secrecy::SecretString;
use serde_json::{Value, json};

use crate::full_body;
use crate::harness::{SLACK, Target, job};
use crate::sink_receiver::{Answered, Entry, Mode, SinkReceiver, ZEROS};

const TOKEN: &str = "3b1f0c9e8d7a6b5c4d3e2f1a0b9c8d7e6f5a4b3c2d1e0f9a8b7c6d5e4f3a2b1c";
const TIMEOUT: Duration = Duration::from_millis(1000);
const ANSWER_MAX_BYTES: usize = 4096;

/// A receiver, and a server in this process that records there.
async fn start() -> anyhow::Result<(SinkReceiver, Target)> {
    let receiver = SinkReceiver::start(TOKEN).await?;
    let sink: Arc<dyn Sink> = Arc::new(HttpSink::new(&HttpSinkSettings {
        url: receiver.url.parse()?,
        token_file: PathBuf::from("sink-token"),
        token: SecretString::from(TOKEN.to_owned()),
        timeout: TIMEOUT,
        answer_max_bytes: ANSWER_MAX_BYTES,
        allow_cleartext: false,
    })?);
    let target = Target::start_with_sink(sink).await?;
    Ok((receiver, target))
}

fn message(n: u32) -> Value {
    json!({"source": "e2e", "type": "build.finished", "data": {"n": n}})
}

fn answered(envelope: &Envelope) -> Option<Answered> {
    envelope.record.as_ref().map(|record| Answered {
        id: record.id.as_str().to_owned(),
        prev_hash: record.prev_hash.as_str().to_owned(),
        hash: record.event_hash.as_str().to_owned(),
    })
}

/// The envelope as the receiver was sent it: as published, without the
/// receiver's record.
fn without_record(envelope: &Envelope) -> Envelope {
    let mut sent = envelope.clone();
    sent.record = None;
    sent
}

/// Each record links to the one before, the first to 64 zeros.
fn check_chain(chain: &[Entry]) -> anyhow::Result<()> {
    let mut prev = ZEROS.to_owned();
    for (n, entry) in chain.iter().enumerate() {
        ensure!(entry.record.id == (n + 1).to_string(), "{entry:?}");
        ensure!(
            entry.record.prev_hash == prev,
            "{entry:?} does not follow {prev}"
        );
        prev.clone_from(&entry.record.hash);
    }
    Ok(())
}

/// A publish the server must refuse with 503, leaving the topic as it was.
async fn refused(target: &Target, topic: &str, n: u32) -> anyhow::Result<()> {
    let before = target.read(topic).await?.len();
    let (status, body) = target
        .authed(Method::POST, &target.messages_uri(topic), Some(&message(n)))
        .await?;
    ensure!(
        status == StatusCode::SERVICE_UNAVAILABLE,
        "publish answered {status}: {body}"
    );
    let after = target.read(topic).await?.len();
    ensure!(after == before, "the topic went from {before} to {after}");
    Ok(())
}

#[tokio::test]
async fn every_durable_publish_is_recorded_in_order_and_published_with_its_record()
-> anyhow::Result<()> {
    let (receiver, target) = start().await?;
    target.publish("facts.build", &message(1)).await?;
    target.work_publish("builds", &job(1)).await?;
    let claim = target
        .pull("builds", "worker-1")
        .await?
        .context("an item to claim")?;
    target.extend_claim("builds", &claim, Some(30)).await?;
    target.ack_claim("builds", &claim).await?;
    let (status, created) = target
        .create_principal(&json!({
            "kind": "agent", "name": "recorded", "tenant": target.tenant,
            "scopes": [{"topic": "facts.build", "verbs": ["publish"]}],
        }))
        .await?;
    ensure!(status == StatusCode::CREATED, "{status}: {created}");

    let chain = receiver.chain(&target.tenant);
    let types: Vec<&str> = chain.iter().map(|e| e.event_type.as_str()).collect();
    assert_eq!(
        types,
        [
            "build.finished",
            "job.requested",
            "mansio.work.claimed",
            "mansio.work.extended",
            "mansio.work.acked",
            "mansio.principal.created",
        ]
    );
    check_chain(&chain)?;

    let mut published: HashMap<(String, String), Envelope> = HashMap::new();
    for topic in [
        "facts.build",
        "work.builds",
        "facts.work",
        "facts.principal",
    ] {
        for envelope in target.read(topic).await? {
            published.insert((topic.to_owned(), envelope.id.to_string()), envelope);
        }
    }
    assert_eq!(
        published.len(),
        chain.len(),
        "every durable publish is recorded"
    );
    for entry in &chain {
        let envelope = published
            .get(&(entry.topic.clone(), entry.id.clone()))
            .with_context(|| format!("{} {} was not published", entry.topic, entry.id))?;
        assert_eq!(answered(envelope).as_ref(), Some(&entry.record));
        assert_eq!(
            Envelope::from_json_slice(&entry.body)?,
            without_record(envelope)
        );
    }

    let requests = receiver.requests();
    assert_eq!(requests.len(), chain.len());
    for request in &requests {
        assert_eq!(
            request.content_type.as_deref(),
            Some("application/cloudevents+json")
        );
        assert_eq!(
            request.authorization.as_deref(),
            Some(format!("Bearer {TOKEN}").as_str())
        );
    }
    Ok(())
}

#[tokio::test]
async fn an_empty_answer_keeps_what_the_envelope_had_and_a_record_replaces_a_producers()
-> anyhow::Result<()> {
    let (receiver, target) = start().await?;
    let producers = full_body("0192f1c2-7d3e-7a4b-8c5d-6e7f8091a2b1");
    receiver.answer(Mode::Empty);
    let plain = target.publish("facts.build", &message(1)).await?;
    let kept = target.publish("facts.build", &producers).await?;
    let read = target.read("facts.build").await?;
    assert_eq!(read[0].id, plain.envelope.id);
    assert_eq!(read[0].record, None);
    assert_eq!(read[1].id, kept.envelope.id);
    assert_eq!(answered(&read[1]).map(|r| r.id), Some("rec-9".to_owned()));
    assert!(receiver.chain(&target.tenant).is_empty());

    receiver.answer(Mode::Record);
    let mut replaced = producers.clone();
    replaced["id"] = json!("0192f1c2-7d3e-7a4b-8c5d-6e7f8091a2b2");
    replaced["idempotencykey"] = json!("key-2");
    target.publish("facts.build", &replaced).await?;
    let read = target.read("facts.build").await?;
    let chain = receiver.chain(&target.tenant);
    assert_eq!(chain.len(), 1);
    assert_eq!(answered(&read[2]).as_ref(), Some(&chain[0].record));
    // The receiver was sent the producer's record, and replaced it.
    let sent = Envelope::from_json_slice(&chain[0].body)?;
    assert_eq!(answered(&sent).map(|r| r.id), Some("rec-9".to_owned()));
    Ok(())
}

#[tokio::test]
async fn a_stopped_receiver_refuses_the_publish_until_it_listens_again() -> anyhow::Result<()> {
    let (mut receiver, target) = start().await?;
    target.publish("facts.build", &message(0)).await?;
    receiver.stop().await;
    refused(&target, "facts.build", 1).await?;
    receiver.resume().await?;
    let published = target.publish("facts.build", &message(2)).await?;
    let chain = receiver.chain(&target.tenant);
    assert_eq!(chain.len(), 2);
    assert_eq!(
        answered(&published.envelope).as_ref(),
        Some(&chain[1].record)
    );
    assert_eq!(target.read("facts.build").await?.len(), 2);
    Ok(())
}

#[tokio::test]
async fn a_malformed_or_refusing_or_hanging_receiver_publishes_nothing() -> anyhow::Result<()> {
    let (receiver, target) = start().await?;
    target.publish("facts.build", &message(0)).await?;
    for mode in [
        Mode::MissingMember,
        Mode::ShortHash,
        Mode::TooLong(ANSWER_MAX_BYTES),
        Mode::Status(500),
        Mode::Status(409),
        Mode::Hang,
    ] {
        receiver.answer(mode.clone());
        refused(&target, "facts.build", 1)
            .await
            .with_context(|| format!("{mode:?}"))?;
    }
    receiver.answer(Mode::Record);
    target.publish("facts.build", &message(2)).await?;
    assert_eq!(target.read("facts.build").await?.len(), 2);
    Ok(())
}

#[tokio::test]
async fn a_fact_the_server_owes_is_recorded_once_across_a_restart() -> anyhow::Result<()> {
    let (receiver, mut target) = start().await?;
    receiver.answer(Mode::DropAfterRecording("mansio.work.retried".to_owned()));
    target.work_publish("builds", &job(1)).await?;
    let claim = target
        .pull("builds", "worker-1")
        .await?
        .context("an item to claim")?;
    target.fail_claim("builds", &claim, "try again").await?;

    let retried = |chain: Vec<Entry>| -> Vec<Entry> {
        chain
            .into_iter()
            .filter(|e| e.event_type == "mansio.work.retried")
            .collect()
    };
    let first = target
        .until("the receiver records the retried fact", SLACK, || async {
            Ok(retried(receiver.chain(&target.tenant)).into_iter().next())
        })
        .await?;
    // The server sends it again on its ticks, and the receiver drops each.
    tokio::time::sleep(TIMEOUT).await;
    let transitions = target.work_transitions().await?;
    assert!(
        !transitions.contains(&"retried".to_owned()),
        "published before the restart: {transitions:?}"
    );
    target.stop_server().await?;
    receiver.answer(Mode::Record);
    target.start_server().await?;

    let fact = target
        .until("the retried fact on facts.work", SLACK, || async {
            Ok(target
                .read("facts.work")
                .await?
                .into_iter()
                .find(|e| e.event_type.as_str() == "mansio.work.retried"))
        })
        .await?;
    assert_eq!(fact.id.to_string(), first.id);
    assert_eq!(answered(&fact).as_ref(), Some(&first.record));
    let chain = receiver.chain(&target.tenant);
    assert_eq!(chain.iter().filter(|e| e.id == first.id).count(), 1);
    check_chain(&chain)?;
    Ok(())
}

#[tokio::test]
async fn an_envelope_on_presence_never_reaches_the_receiver() -> anyhow::Result<()> {
    let (receiver, target) = start().await?;
    let heartbeat = json!({"source": "e2e", "type": "presence.heartbeat", "data": {"n": 1}});
    let published = target.publish("presence", &heartbeat).await?;
    assert_eq!(published.envelope.record, None);
    target.publish("facts.build", &message(1)).await?;
    let requests = receiver.requests();
    assert_eq!(requests.len(), 1);
    for request in requests {
        let body: Value = serde_json::from_slice(&request.body)?;
        assert_eq!(body["topic"], "facts.build");
    }
    Ok(())
}

/// The reference receiver itself, as a receiver written from docs/sink.md
/// must behave.
#[tokio::test]
async fn the_reference_receiver_answers_the_statuses_the_protocol_lists() -> anyhow::Result<()> {
    let receiver = SinkReceiver::start(TOKEN).await?;
    let http = reqwest::Client::new();
    let post = |content_type: &'static str, token: &'static str, body: Vec<u8>| {
        http.post(&receiver.url)
            .header("content-type", content_type)
            .bearer_auth(token)
            .body(body)
            .send()
    };
    let body = br#"{"specversion":"1.0","id":"a","type":"t","tenant":"acme","topic":"facts.x"}"#;
    let other = br#"{"specversion":"1.0","id":"a","type":"u","tenant":"acme","topic":"facts.x"}"#;
    let ce = "application/cloudevents+json; charset=utf-8";

    let status = |r: reqwest::Response| r.status().as_u16();
    assert_eq!(
        status(post("application/json", TOKEN, body.to_vec()).await?),
        415
    );
    let huge = vec![b' '; crate::sink_receiver::MAX_BODY_BYTES + 1];
    assert_eq!(status(post(ce, TOKEN, huge).await?), 413);
    assert_eq!(status(post(ce, "wrong", body.to_vec()).await?), 401);
    assert_eq!(status(post(ce, TOKEN, b"[1]".to_vec()).await?), 400);
    assert_eq!(
        status(post(ce, TOKEN, br#"{"id":"a"}"#.to_vec()).await?),
        400
    );

    let first: Value = post(ce, TOKEN, body.to_vec()).await?.json().await?;
    let again = post(ce, TOKEN, body.to_vec()).await?;
    assert_eq!(again.status().as_u16(), 200);
    assert_eq!(
        again.headers()["content-type"].to_str()?,
        "application/json"
    );
    assert_eq!(again.json::<Value>().await?, first);
    assert_eq!(first["recordid"], "1");
    assert_eq!(first["recordprevhash"], ZEROS);
    assert_eq!(status(post(ce, TOKEN, other.to_vec()).await?), 409);
    assert_eq!(receiver.chain("acme").len(), 1);
    Ok(())
}
