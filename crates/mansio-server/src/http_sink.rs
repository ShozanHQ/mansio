//! An HTTP sink: each envelope is POSTed to a receiver, which answers the
//! record it made. The protocol is in docs/sink.md.

use std::fmt;
use std::time::Duration;

use async_trait::async_trait;
use mansio_core::{Envelope, Hash, Record, RecordId, Sink, SinkError};
use reqwest::header::CONTENT_TYPE;
use reqwest::{StatusCode, Url};
use secrecy::{ExposeSecret, SecretString};
use serde_json::{Map, Value};
use thiserror::Error;
use tracing::warn;

use crate::settings::HttpSinkSettings;

/// Records each envelope at a receiver over HTTP, one request per envelope,
/// and sets the record the receiver answers. One attempt each: the caller
/// holds the tenant's lock while it waits, so a retry is the caller's.
pub struct HttpSink {
    client: reqwest::Client,
    url: Url,
    /// The URL without its query, for logs and errors.
    shown: String,
    token: SecretString,
    timeout: Duration,
    answer_max_bytes: usize,
}

impl fmt::Debug for HttpSink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpSink")
            .field("url", &self.shown)
            .field("token", &"[REDACTED]")
            .field("timeout", &self.timeout)
            .field("answer_max_bytes", &self.answer_max_bytes)
            .finish_non_exhaustive()
    }
}

impl HttpSink {
    /// A sink for the receiver the settings name, with a client that follows
    /// no redirect, takes no proxy and gives each request the timeout.
    ///
    /// # Errors
    ///
    /// Returns an error if the HTTP client cannot be built.
    pub fn new(settings: &HttpSinkSettings) -> Result<Self, reqwest::Error> {
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .timeout(settings.timeout)
            .build()?;
        Ok(Self {
            client,
            url: settings.url.clone(),
            shown: shown(&settings.url),
            token: settings.token.clone(),
            timeout: settings.timeout,
            answer_max_bytes: settings.answer_max_bytes,
        })
    }

    async fn exchange(&self, body: Vec<u8>) -> Result<Option<Record>, String> {
        let mut response = self
            .client
            .post(self.url.clone())
            .header(CONTENT_TYPE, "application/cloudevents+json")
            .bearer_auth(self.token.expose_secret())
            .body(body)
            .send()
            .await
            .map_err(|e| self.transport(e))?;
        let status = response.status();
        if status != StatusCode::OK {
            return Err(format!("the receiver answered {status}"));
        }
        let json = response
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.split(';').next())
            .is_some_and(|media| media.trim().eq_ignore_ascii_case("application/json"));
        if !json {
            return Err("the receiver answered 200 without Content-Type application/json".into());
        }
        let too_long = || {
            format!(
                "the receiver's answer is longer than MANSIO_SINK_ANSWER_MAX_BYTES ({})",
                self.answer_max_bytes
            )
        };
        if response
            .content_length()
            .is_some_and(|length| length > self.answer_max_bytes as u64)
        {
            return Err(too_long());
        }
        let mut answer = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|e| self.transport(e))? {
            if answer.len() + chunk.len() > self.answer_max_bytes {
                return Err(too_long());
            }
            answer.extend_from_slice(&chunk);
        }
        decode_answer(&answer).map_err(|e| format!("the receiver answered 200 with {e}"))
    }

    fn transport(&self, error: reqwest::Error) -> String {
        if error.is_timeout() {
            return self.timed_out();
        }
        // Without the URL, which may hold a query; the sources say why.
        let error = error.without_url();
        let mut text = error.to_string();
        let mut source = std::error::Error::source(&error);
        while let Some(cause) = source {
            text.push_str(": ");
            text.push_str(&cause.to_string());
            source = cause.source();
        }
        text
    }

    fn timed_out(&self) -> String {
        format!(
            "no complete answer within MANSIO_SINK_TIMEOUT_MILLIS ({} ms)",
            self.timeout.as_millis()
        )
    }
}

#[async_trait]
impl Sink for HttpSink {
    async fn record(&self, envelope: &Envelope) -> Result<Option<Record>, SinkError> {
        let body = envelope
            .to_json_vec()
            .map_err(|e| SinkError::Failed(e.to_string()))?;
        let answered = tokio::time::timeout(self.timeout, self.exchange(body))
            .await
            .unwrap_or_else(|_| Err(self.timed_out()));
        answered.map_err(|reason| {
            warn!(
                sink = %self.shown,
                tenant = %envelope.tenant,
                topic = %envelope.topic,
                id = %envelope.id,
                %reason,
                "the HTTP sink did not record the envelope, so it is not published"
            );
            SinkError::Failed(format!("{}: {reason}", self.shown))
        })
    }
}

/// The URL without its query or fragment.
fn shown(url: &Url) -> String {
    let mut url = url.clone();
    url.set_query(None);
    url.set_fragment(None);
    url.to_string()
}

/// Why a receiver's answer is not one the protocol allows. The text never
/// quotes the answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub(crate) enum AnswerError {
    /// The body is not one JSON object.
    #[error("a body that is not a JSON object")]
    NotAnObject,
    /// One or two of the three members.
    #[error("only some of recordid, recordprevhash and recordhash")]
    Partial,
    /// `recordid` is not a string of 1 to 256 characters without a control
    /// character.
    #[error("a recordid that is not 1 to 256 characters without a control character")]
    Id,
    /// A hash is not 64 lowercase hex digits.
    #[error("a {0} that is not 64 lowercase hex digits")]
    Hash(&'static str),
}

/// Read a receiver's answer: the three record members together, or none of
/// them for no record. Other members are ignored.
pub(crate) fn decode_answer(bytes: &[u8]) -> Result<Option<Record>, AnswerError> {
    let object: Map<String, Value> =
        serde_json::from_slice(bytes).map_err(|_| AnswerError::NotAnObject)?;
    match (
        object.get("recordid"),
        object.get("recordprevhash"),
        object.get("recordhash"),
    ) {
        (None, None, None) => Ok(None),
        (Some(id), Some(prev), Some(hash)) => {
            let id = id
                .as_str()
                .and_then(|id| id.parse::<RecordId>().ok())
                .ok_or(AnswerError::Id)?;
            let hash_of = |value: &Value, name| {
                value
                    .as_str()
                    .and_then(|hash| hash.parse::<Hash>().ok())
                    .ok_or(AnswerError::Hash(name))
            };
            Ok(Some(Record {
                id,
                prev_hash: hash_of(prev, "recordprevhash")?,
                event_hash: hash_of(hash, "recordhash")?,
            }))
        }
        _ => Err(AnswerError::Partial),
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use mansio_core::EventId;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;
    use crate::testing::Logs;

    const TOKEN: &str = "sink-token-0123456789abcdef0123456789abcdef";
    const HASH: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    fn envelope() -> Envelope {
        Envelope::new(
            EventId::generate(),
            "test".parse().unwrap(),
            "build.finished".parse().unwrap(),
            "acme".parse().unwrap(),
            "facts.build".parse().unwrap(),
            "service:test".parse().unwrap(),
        )
    }

    fn sink(url: &str, timeout: Duration) -> HttpSink {
        HttpSink::new(&HttpSinkSettings {
            url: url.parse().unwrap(),
            token_file: PathBuf::from("/run/secrets/sink-token"),
            token: SecretString::from(TOKEN.to_owned()),
            timeout,
            answer_max_bytes: 4096,
            allow_cleartext: false,
        })
        .unwrap()
    }

    /// A receiver that reads one request head and answers `answer` raw, or
    /// never answers when it is `None`.
    async fn receiver(answer: Option<&'static str>) -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/v1/sink?k=v", listener.local_addr().unwrap());
        let task = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                tokio::spawn(async move {
                    let mut buffer = [0_u8; 8192];
                    let _ = socket.read(&mut buffer).await;
                    match answer {
                        Some(answer) => {
                            let _ = socket.write_all(answer.as_bytes()).await;
                        }
                        None => tokio::time::sleep(Duration::from_secs(60)).await,
                    }
                });
            }
        });
        (url, task)
    }

    fn ok(body: &str) -> String {
        format!(
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        )
    }

    #[tokio::test]
    async fn the_token_is_in_no_log_line_error_or_debug_output() {
        let (logs, _guard) = Logs::capture().await;
        let record = format!(
            "{{\"recordid\":\"1\",\"recordprevhash\":\"{HASH}\",\"recordhash\":\"{HASH}\"}}"
        );
        let success: &'static str = Box::leak(ok(&record).into_boxed_str());
        let (url, _task) = receiver(Some(success)).await;
        let recorded = sink(&url, Duration::from_secs(5))
            .record(&envelope())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(recorded.id.as_str(), "1");
        assert_eq!(recorded.event_hash.as_str(), HASH);

        let mut errors = Vec::new();
        let (url, _task) = receiver(Some(
            "HTTP/1.1 401 Unauthorized\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
        ))
        .await;
        let refused = sink(&url, Duration::from_secs(5));
        errors.push(refused.record(&envelope()).await.unwrap_err());
        assert!(errors[0].to_string().contains("401"), "{}", errors[0]);
        assert!(!errors[0].to_string().contains("k=v"), "{}", errors[0]);

        let closed = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = closed.local_addr().unwrap().port();
        drop(closed);
        let unreachable = sink(&format!("http://127.0.0.1:{port}/"), Duration::from_secs(5));
        errors.push(unreachable.record(&envelope()).await.unwrap_err());

        let (url, _task) = receiver(None).await;
        let slow = sink(&url, Duration::from_millis(200));
        errors.push(slow.record(&envelope()).await.unwrap_err());
        assert!(errors[2].to_string().contains("200 ms"), "{}", errors[2]);

        let text = logs.text();
        assert_eq!(text.matches("WARN").count(), 3, "{text:?} {errors:?}");
        assert!(!text.contains(TOKEN), "{text}");
        for error in &errors {
            assert!(!error.to_string().contains(TOKEN), "{error}");
        }
        for sink in [&refused, &unreachable, &slow] {
            let debug = format!("{sink:?}");
            assert!(!debug.contains(TOKEN), "{debug}");
        }
    }

    #[tokio::test]
    async fn an_answer_longer_than_the_limit_is_refused() {
        // It reaches the warning the capture above looks for.
        let _serial = crate::testing::serial().await;
        let long: &'static str =
            Box::leak(ok(&format!("{{\"x\":\"{}\"}}", "a".repeat(5000))).into_boxed_str());
        let (url, _task) = receiver(Some(long)).await;
        let error = sink(&url, Duration::from_secs(5))
            .record(&envelope())
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("MANSIO_SINK_ANSWER_MAX_BYTES"),
            "{error}"
        );
    }

    #[test]
    fn an_answer_is_a_whole_record_or_none() {
        let record = format!(
            "{{\"recordid\":\"r-1\",\"recordprevhash\":\"{HASH}\",\"recordhash\":\"{HASH}\",\"other\":1}}"
        );
        assert_eq!(
            decode_answer(record.as_bytes())
                .unwrap()
                .unwrap()
                .id
                .as_str(),
            "r-1"
        );
        assert_eq!(decode_answer(b"{}"), Ok(None));
        assert_eq!(decode_answer(b"{\"other\":[1]}"), Ok(None));
        assert_eq!(decode_answer(b"[]"), Err(AnswerError::NotAnObject));
        assert_eq!(decode_answer(b"null"), Err(AnswerError::NotAnObject));
        assert_eq!(decode_answer(b""), Err(AnswerError::NotAnObject));
        let partial = format!("{{\"recordid\":\"r-1\",\"recordhash\":\"{HASH}\"}}");
        assert_eq!(decode_answer(partial.as_bytes()), Err(AnswerError::Partial));
        let short = format!(
            "{{\"recordid\":\"r-1\",\"recordprevhash\":\"{HASH}\",\"recordhash\":\"{}\"}}",
            &HASH[1..]
        );
        assert_eq!(
            decode_answer(short.as_bytes()),
            Err(AnswerError::Hash("recordhash"))
        );
        let upper = format!(
            "{{\"recordid\":\"r-1\",\"recordprevhash\":\"{}\",\"recordhash\":\"{HASH}\"}}",
            HASH.to_uppercase()
        );
        assert_eq!(
            decode_answer(upper.as_bytes()),
            Err(AnswerError::Hash("recordprevhash"))
        );
        for id in ["\"\"", "\"a\\nb\"", "1", "null"] {
            let bad = format!(
                "{{\"recordid\":{id},\"recordprevhash\":\"{HASH}\",\"recordhash\":\"{HASH}\"}}"
            );
            assert_eq!(decode_answer(bad.as_bytes()), Err(AnswerError::Id), "{id}");
        }
        let long = format!(
            "{{\"recordid\":\"{}\",\"recordprevhash\":\"{HASH}\",\"recordhash\":\"{HASH}\"}}",
            "a".repeat(257)
        );
        assert_eq!(decode_answer(long.as_bytes()), Err(AnswerError::Id));
    }
}
