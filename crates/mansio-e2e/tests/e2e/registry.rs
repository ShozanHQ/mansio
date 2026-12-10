//! The registry: a principal is its issuer and its subject, is seen when it
//! makes a request, and can be blocked and unblocked by the admin.

use anyhow::Context;
use mansio_core::Timestamp;
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};

use crate::harness::{DataValue, Issued, Outcome, Target, job, millis};

/// The principal in `registry_list`, found by its subject under the local
/// issuer.
async fn registered(target: &Target, agent: &Issued) -> anyhow::Result<Value> {
    let (status, list) = target
        .authed(Method::GET, &format!("{}/v1/registry", target.base), None)
        .await?;
    anyhow::ensure!(status == StatusCode::OK, "registry_list answered {status}");
    let subject = &agent.principal["subject"];
    list["issuers"]
        .as_array()
        .context("issuers")?
        .iter()
        .filter(|issuer| issuer["issuer"] == "local")
        .flat_map(|issuer| issuer["principals"].as_array().into_iter().flatten())
        .find(|principal| principal["subject"] == *subject)
        .cloned()
        .with_context(|| format!("{subject} is not listed: {list}"))
}

fn change_uri(target: &Target, issuer: &str, subject: &str, change: &str) -> String {
    format!(
        "{}/v1/registry/issuers/{issuer}/subjects/{subject}/{change}",
        target.base
    )
}

fn at(value: &Value) -> anyhow::Result<i64> {
    millis(&serde_json::from_value::<Timestamp>(value.clone())?)
}

#[tokio::test]
async fn a_principal_is_its_issuer_and_subject_and_a_name_made_again_is_a_new_subject()
-> anyhow::Result<()> {
    let target = Target::start().await?;
    let scopes = json!([{"topic": "facts.build", "verbs": ["publish"]}]);
    let first = target.issue("agent", "again", &scopes, None).await?;
    assert_eq!(first.principal["issuer"], "local");
    let subject = first.principal["subject"]
        .as_str()
        .context("a subject")?
        .to_owned();
    let listed = target.principals().await?;
    assert_eq!(listed[0]["issuer"], "local");
    assert_eq!(listed[0]["subject"], json!(subject));

    assert_eq!(target.revoke(&first.id).await?.0, StatusCode::OK);
    let second = target.issue("agent", "again", &scopes, None).await?;
    assert_eq!(second.principal["name"], "again");
    assert_ne!(second.principal["subject"], json!(subject));
    // The old subject names nobody now.
    let (status, body) = target
        .authed(
            Method::POST,
            &change_uri(&target, "local", &subject, "block"),
            None,
        )
        .await?;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    Ok(())
}

#[tokio::test]
async fn first_and_last_seen_are_recorded_and_last_seen_moves_on_a_request() -> anyhow::Result<()> {
    let target = Target::start().await?;
    target.seed(&target.tenant, "facts.build").await?;
    let agent = target
        .issue(
            "agent",
            "seen",
            &json!([{"topic": "facts.build", "verbs": ["publish"]}]),
            None,
        )
        .await?;
    let before = registered(&target, &agent).await?;
    assert_eq!(before["first_seen"], Value::Null);
    assert_eq!(before["last_seen"], Value::Null);

    assert_eq!(agent.publish("facts.build").await?.0, StatusCode::CREATED);
    let once = registered(&target, &agent).await?;
    let first = at(&once["first_seen"])?;
    assert_eq!(at(&once["last_seen"])?, first);

    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    assert_eq!(agent.publish("facts.build").await?.0, StatusCode::CREATED);
    let twice = registered(&target, &agent).await?;
    assert_eq!(at(&twice["first_seen"])?, first);
    assert!(at(&twice["last_seen"])? > first, "{twice}");
    Ok(())
}

#[tokio::test]
async fn blocking_refuses_and_ends_leases_and_unblocking_restores_with_who_and_when()
-> anyhow::Result<()> {
    let target = Target::start().await?;
    target.seed(&target.tenant, "facts.build").await?;
    let agent = target
        .issue(
            "agent",
            "blocked-agent",
            &json!([
                {"topic": "facts.build", "verbs": ["publish", "subscribe"]},
                {"topic": "work.builds", "verbs": ["claim"]},
            ]),
            None,
        )
        .await?;
    target.work_publish("builds", &job(1)).await?;
    let (status, claim) = agent.pull("builds").await?;
    assert_eq!(status, StatusCode::OK, "{claim}");
    let issuer = agent.principal["issuer"].as_str().context("issuer")?;
    let subject = agent.principal["subject"].as_str().context("subject")?;

    // Only the admin blocks.
    let block = change_uri(&target, issuer, subject, "block");
    let (status, _) = target
        .call(Method::POST, &block, Some(&agent.token), None)
        .await?;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // A broker session signed in before the block, which must lose its reads
    // too: against a live server this is Iggy's own session.
    let session = target
        .broker_session(&agent.token)
        .await?
        .context("the broker signs the agent in")?;
    assert_eq!(
        session.poll(&target.tenant, "facts.build").await?,
        Outcome::Accepted
    );

    let (status, blocked) = target.authed(Method::POST, &block, None).await?;
    assert_eq!(status, StatusCode::OK, "{blocked}");
    assert_eq!(blocked["blocked"]["by"], "service:mansio");
    let blocked_at = at(&blocked["blocked"]["at"])?;
    assert_eq!(registered(&target, &agent).await?, blocked);

    // Its next request is refused, and says why.
    let (status, body) = agent.publish("facts.build").await?;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    let why = body["error"]["message"].as_str().context("a message")?;
    assert!(why.contains("blocked"), "{why}");
    // The broker lets its credential read nothing.
    assert_eq!(
        target
            .broker_poll(&agent.token, &target.tenant, "facts.build")
            .await?,
        Outcome::Forbidden
    );
    assert_eq!(
        session.poll(&target.tenant, "facts.build").await?,
        Outcome::Forbidden,
        "a session signed in before the block reads nothing after it"
    );
    session.close().await;
    // Its lease ended.
    let ended: Vec<Value> = target
        .read("facts.work")
        .await?
        .iter()
        .filter(|fact| fact.event_type.as_str() == "mansio.work.expired")
        .filter_map(|fact| fact.data.as_ref().map(|data| data.value().clone()))
        .collect();
    assert_eq!(ended.len(), 1, "{ended:?}");
    assert_eq!(ended[0]["reason"], "blocked");
    assert_eq!(ended[0]["holder"], "agent:blocked-agent");
    // A second block changes nothing.
    assert_eq!(
        target.authed(Method::POST, &block, None).await?.0,
        StatusCode::CONFLICT
    );

    let unblock = change_uri(&target, issuer, subject, "unblock");
    let (status, unblocked) = target.authed(Method::POST, &unblock, None).await?;
    assert_eq!(status, StatusCode::OK, "{unblocked}");
    assert_eq!(unblocked["blocked"], Value::Null);
    // Who blocked it and when stay in its record after the unblock.
    assert_eq!(unblocked["last_blocked"], blocked["blocked"]);
    assert_eq!(unblocked["unblocked"]["by"], "service:mansio");
    assert!(at(&unblocked["unblocked"]["at"])? >= blocked_at);
    assert_eq!(agent.publish("facts.build").await?.0, StatusCode::CREATED);
    assert_eq!(
        target
            .broker_poll(&agent.token, &target.tenant, "facts.build")
            .await?,
        Outcome::Accepted
    );
    assert_eq!(
        target.authed(Method::POST, &unblock, None).await?.0,
        StatusCode::CONFLICT
    );

    // Both are facts, by the admin.
    let facts = target.read("facts.principal").await?;
    let changes: Vec<(&str, String)> = facts
        .iter()
        .map(|fact| (fact.event_type.as_str(), fact.principal.to_string()))
        .collect();
    assert_eq!(
        changes,
        [
            ("mansio.principal.created", "service:mansio".to_owned()),
            ("mansio.principal.blocked", "service:mansio".to_owned()),
            ("mansio.principal.unblocked", "service:mansio".to_owned()),
        ]
    );

    // Another issuer's subject of the same text is not this principal.
    let (status, _) = target
        .authed(
            Method::POST,
            &change_uri(&target, "elsewhere", subject, "block"),
            None,
        )
        .await?;
    assert_eq!(status, StatusCode::NOT_FOUND);
    Ok(())
}
