//! A reference receiver for the HTTP sink (docs/sink.md): a loopback HTTP
//! server that records each envelope for one token in a per-tenant chain held
//! in memory, and answers the record.
//!
//! `recordid` is the record's position in its tenant's chain, from 1, as text;
//! `recordhash` is SHA-256 over `recordprevhash` as its 64 hex characters
//! followed by the body; `recordprevhash` is 64 zeros for the first record. It
//! is idempotent on `(tenant, topic, id)`: the same body again answers the
//! first record, and another body answers 409.
//!
//! A test can tell it to stop listening and start again, and to misbehave:
//! answer `{}`, a malformed record or a status, hang past any timeout, or
//! record an envelope of a type and then drop the connection unanswered.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use anyhow::{Context, ensure};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

/// The largest request body the receiver takes: twice mansio's largest
/// request body, so every envelope fits.
pub const MAX_BODY_BYTES: usize = 2 * 1_048_576;
/// `recordprevhash` of a tenant's first record.
pub const ZEROS: &str = "0000000000000000000000000000000000000000000000000000000000000000";

/// How the receiver answers a request that passes its checks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Mode {
    /// Record, and answer the record.
    Record,
    /// Answer `{}`: recorded, with no record to give. Nothing is chained.
    Empty,
    /// A record with `recordhash` left out.
    MissingMember,
    /// A record whose `recordhash` is 63 hex digits.
    ShortHash,
    /// A valid record padded past `bytes` long.
    TooLong(usize),
    /// This status, with a free-text body.
    Status(u16),
    /// Read the request and never answer.
    Hang,
    /// Record as usual, but for an envelope of this type close the connection
    /// without answering, every time it comes.
    DropAfterRecording(String),
}

/// A record the receiver answered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Answered {
    pub id: String,
    pub prev_hash: String,
    pub hash: String,
}

/// One record in a tenant's chain.
#[derive(Debug, Clone)]
pub struct Entry {
    pub topic: String,
    pub id: String,
    pub event_type: String,
    pub body: Vec<u8>,
    pub record: Answered,
}

/// One request that reached the receiver, before any check.
#[derive(Debug, Clone)]
pub struct Request {
    pub content_type: Option<String>,
    pub authorization: Option<String>,
    /// The body was longer than the receiver takes, and was not read.
    pub too_long: bool,
    pub body: Vec<u8>,
}

#[derive(Default)]
struct State {
    chains: HashMap<String, Vec<Entry>>,
    /// `(tenant, topic, id)` to the index of its entry in the tenant's chain.
    keys: HashMap<(String, String, String), usize>,
    requests: Vec<Request>,
    mode: Option<Mode>,
}

/// The receiver. It stops listening when dropped.
pub struct SinkReceiver {
    /// The URL to point the sink at.
    pub url: String,
    addr: SocketAddr,
    token: String,
    state: Arc<Mutex<State>>,
    task: Option<JoinHandle<()>>,
}

impl Drop for SinkReceiver {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

impl SinkReceiver {
    /// Listen on a free loopback port, for `token`.
    pub async fn start(token: &str) -> anyhow::Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let mut receiver = Self {
            url: format!("http://{addr}/v1/sink"),
            addr,
            token: token.to_owned(),
            state: Arc::default(),
            task: None,
        };
        receiver.serve(listener);
        Ok(receiver)
    }

    fn serve(&mut self, listener: TcpListener) {
        let (state, token) = (Arc::clone(&self.state), self.token.clone());
        self.task = Some(tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                tokio::spawn(handle(socket, Arc::clone(&state), token.clone()));
            }
        }));
    }

    /// Stop listening: a connection is then refused.
    pub async fn stop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
            let _ = task.await;
        }
    }

    /// Listen again, on the same address.
    pub async fn resume(&mut self) -> anyhow::Result<()> {
        ensure!(self.task.is_none(), "the receiver is listening");
        let listener = TcpListener::bind(self.addr)
            .await
            .with_context(|| format!("listening on {} again", self.addr))?;
        self.serve(listener);
        Ok(())
    }

    /// Answer from now on as `mode` says.
    pub fn answer(&self, mode: Mode) {
        locked(&self.state).mode = Some(mode);
    }

    /// The tenant's chain, in the order it was recorded.
    pub fn chain(&self, tenant: &str) -> Vec<Entry> {
        locked(&self.state)
            .chains
            .get(tenant)
            .cloned()
            .unwrap_or_default()
    }

    /// Every request that reached the receiver, in order.
    pub fn requests(&self) -> Vec<Request> {
        locked(&self.state).requests.clone()
    }
}

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// One answer: a status and a body, or none at all.
enum Reply {
    Answer(u16, &'static str, Vec<u8>),
    Hang,
    Drop,
}

fn text(status: u16, why: &str) -> Reply {
    Reply::Answer(status, "text/plain", why.as_bytes().to_vec())
}

fn record_json(record: &Answered) -> Value {
    json!({
        "recordid": record.id,
        "recordprevhash": record.prev_hash,
        "recordhash": record.hash,
    })
}

async fn handle(mut socket: TcpStream, state: Arc<Mutex<State>>, token: String) {
    let Ok(request) = read_request(&mut socket).await else {
        return;
    };
    let reply = decide(&state, &token, request);
    match reply {
        Reply::Answer(status, content_type, body) => {
            let head = format!(
                "HTTP/1.1 {status} Answer\r\ncontent-type: {content_type}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                body.len()
            );
            let _ = socket.write_all(head.as_bytes()).await;
            let _ = socket.write_all(&body).await;
            let _ = socket.shutdown().await;
        }
        Reply::Hang => tokio::time::sleep(Duration::from_secs(3600)).await,
        Reply::Drop => drop(socket),
    }
}

/// The receiver's side of the protocol, its checks in the order it lists.
fn decide(state: &Mutex<State>, token: &str, request: Request) -> Reply {
    let mut state = locked(state);
    state.requests.push(request.clone());
    let media = request
        .content_type
        .as_deref()
        .and_then(|value| value.split(';').next())
        .map(str::trim);
    if !media.is_some_and(|media| media.eq_ignore_ascii_case("application/cloudevents+json")) {
        return text(415, "send application/cloudevents+json");
    }
    if request.too_long {
        return text(413, "the body is longer than this receiver takes");
    }
    let bearer = request
        .authorization
        .as_deref()
        .and_then(|value| value.strip_prefix("Bearer "));
    if bearer != Some(token) {
        return text(401, "no known bearer token");
    }
    let Ok(object) = serde_json::from_slice::<Map<String, Value>>(&request.body) else {
        return text(400, "the body is not a JSON object");
    };
    let member = |name: &str| object.get(name).and_then(Value::as_str).map(str::to_owned);
    let (Some(id), Some(event_type), Some(tenant), Some(topic)) = (
        member("id"),
        member("type"),
        member("tenant"),
        member("topic"),
    ) else {
        return text(400, "id, type, tenant and topic must be strings");
    };
    let mode = state.mode.clone().unwrap_or(Mode::Record);
    let record = match mode {
        Mode::Empty => return Reply::Answer(200, "application/json", b"{}".to_vec()),
        Mode::Status(status) => return text(status, "told to"),
        Mode::Hang => return Reply::Hang,
        Mode::MissingMember => {
            let body = json!({"recordid": "1", "recordprevhash": ZEROS});
            return Reply::Answer(200, "application/json", body.to_string().into_bytes());
        }
        Mode::ShortHash => {
            let body = json!({"recordid": "1", "recordprevhash": ZEROS, "recordhash": &ZEROS[1..]});
            return Reply::Answer(200, "application/json", body.to_string().into_bytes());
        }
        Mode::TooLong(bytes) => {
            let mut body = json!({"recordid": "1", "recordprevhash": ZEROS, "recordhash": ZEROS});
            body["padding"] = Value::String("x".repeat(bytes));
            return Reply::Answer(200, "application/json", body.to_string().into_bytes());
        }
        Mode::Record | Mode::DropAfterRecording(_) => {
            match record(
                &mut state,
                tenant,
                topic,
                id,
                event_type.clone(),
                request.body,
            ) {
                Ok(record) => record,
                Err(reply) => return reply,
            }
        }
    };
    if mode == Mode::DropAfterRecording(event_type) {
        return Reply::Drop;
    }
    Reply::Answer(
        200,
        "application/json",
        record_json(&record).to_string().into_bytes(),
    )
}

/// Chain the body, or answer the record it got the first time.
fn record(
    state: &mut State,
    tenant: String,
    topic: String,
    id: String,
    event_type: String,
    body: Vec<u8>,
) -> Result<Answered, Reply> {
    let key = (tenant.clone(), topic.clone(), id.clone());
    if let Some(&index) = state.keys.get(&key) {
        let entry = &state.chains[&tenant][index];
        if entry.body == body {
            return Ok(entry.record.clone());
        }
        return Err(text(409, "recorded before with another body"));
    }
    let chain = state.chains.entry(tenant).or_default();
    let prev_hash = chain
        .last()
        .map_or_else(|| ZEROS.to_owned(), |entry| entry.record.hash.clone());
    let mut hasher = Sha256::new();
    hasher.update(prev_hash.as_bytes());
    hasher.update(&body);
    let hash = hasher
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    let record = Answered {
        id: (chain.len() + 1).to_string(),
        prev_hash,
        hash,
    };
    chain.push(Entry {
        topic,
        id,
        event_type,
        body,
        record: record.clone(),
    });
    let index = chain.len() - 1;
    state.keys.insert(key, index);
    Ok(record)
}

/// Read one request; a body longer than the receiver takes is not read.
async fn read_request(socket: &mut TcpStream) -> anyhow::Result<Request> {
    let mut buffer = Vec::new();
    let mut chunk = [0_u8; 8192];
    let end = loop {
        if let Some(at) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
            break at + 4;
        }
        ensure!(buffer.len() < 65_536, "the request head is too long");
        let n = socket.read(&mut chunk).await?;
        ensure!(n > 0, "the connection closed before the head was complete");
        buffer.extend_from_slice(&chunk[..n]);
    };
    let head = String::from_utf8_lossy(&buffer[..end]).into_owned();
    let headers: HashMap<String, String> = head
        .lines()
        .skip(1)
        .filter_map(|line| line.split_once(':'))
        .map(|(name, value)| (name.trim().to_ascii_lowercase(), value.trim().to_owned()))
        .collect();
    let length: usize = headers
        .get("content-length")
        .map_or(Ok(0), |value| value.parse())
        .context("content-length")?;
    let too_long = length > MAX_BODY_BYTES;
    while !too_long && buffer.len() < end + length {
        let n = socket.read(&mut chunk).await?;
        ensure!(n > 0, "the connection closed before the body was complete");
        buffer.extend_from_slice(&chunk[..n]);
    }
    Ok(Request {
        content_type: headers.get("content-type").cloned(),
        authorization: headers.get("authorization").cloned(),
        too_long,
        body: if too_long {
            Vec::new()
        } else {
            buffer[end..end + length].to_vec()
        },
    })
}
