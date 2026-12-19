//! The HTTP application: routes, handlers, and the `Server` builder a host
//! application uses to run it in-process.

use std::future::{Future, IntoFuture};
use std::io;
use std::str::FromStr;
use std::sync::Arc;

use axum::extract::rejection::{BytesRejection, PathRejection, QueryRejection};
use axum::extract::{DefaultBodyLimit, Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use bytes::Bytes;
use mansio_core::api::{EffectiveSettings, Polled, Published};
use mansio_core::{
    Action, Broker, Data, Envelope, EventId, NoSink, ParseError, Sink, TenantId, Timestamp, Topic,
};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value, json};
use tokio::net::TcpListener;
use tokio::sync::{Notify, watch};
use tokio::task::JoinHandle;
use tracing::warn;

use crate::auth::{Auth, Authenticated, Who};
use crate::clock::{Clock, SystemClock};
use crate::consumers_api;
use crate::credentials::Credentials;
use crate::cursors::Cursors;
use crate::engine::Engine;
use crate::error::ApiError;
use crate::events_api;
use crate::metrics::{self, Metrics};
use crate::principals_api;
use crate::request_log;
use crate::settings::{
    CredentialSettings, DEFAULT_METRICS, Limits, SettingsError, StreamSettings, WebhookSettings,
    WorkSettings,
};
use crate::stream_limits::StreamLimiter;
use crate::webhooks::Webhooks;
use crate::webhooks_api;
use crate::work_api;

/// Attributes the server sets itself, from the path and the credential. A
/// body that carries one is refused.
const SERVER_SET: [&str; 6] = [
    "tenant",
    "topic",
    "principalkind",
    "principalname",
    "principalissuer",
    "principalsubject",
];

/// Attributes `work_publish` sets itself: the item is named by the id of its
/// first message, and starts at attempt 1.
const WORK_SET: [&str; 2] = ["itemid", "attempt"];

/// Everything a handler needs.
pub struct AppState {
    pub(crate) broker: Arc<dyn Broker>,
    pub(crate) engine: Arc<Engine>,
    pub(crate) credentials: Arc<Credentials>,
    pub(crate) webhooks: Arc<Webhooks>,
    pub(crate) cursors: Arc<Cursors>,
    pub(crate) auth: Auth,
    pub(crate) limits: Limits,
    pub(crate) streams: StreamSettings,
    pub(crate) metrics: Arc<Metrics>,
    /// The open event streams, counted against the limits in `streams`.
    pub(crate) stream_limiter: Arc<StreamLimiter>,
    /// Becomes true when the server is shutting down, which ends every event
    /// stream.
    pub(crate) ending: watch::Receiver<bool>,
}

/// Ends every event stream of a server that is shutting down, so that a
/// client that is connected to one does not hold the shutdown up.
/// [`Server::serve`] does it when its shutdown signal comes; a host that
/// mounts the routes itself calls [`Ender::end`] when it begins to stop.
#[derive(Debug)]
pub struct Ender(watch::Sender<bool>);

impl Ender {
    /// End every event stream.
    pub fn end(&self) {
        self.0.send_replace(true);
    }
}

/// What [`Server::build`] makes: the routes, and the things that have to be
/// run alongside them.
pub struct Parts {
    /// The routes.
    pub router: Router,
    /// The work and alert engine. Run [`Engine::run`] alongside the routes.
    pub engine: Arc<Engine>,
    /// Credentials. Run [`Credentials::run`] alongside the routes.
    pub credentials: Arc<Credentials>,
    /// Webhooks. Run [`Webhooks::run`] alongside the routes.
    pub webhooks: Arc<Webhooks>,
    /// Ends the event streams. Call [`Ender::end`] before the host stops
    /// serving, or its graceful shutdown waits for them for ever.
    pub ender: Ender,
}

/// The mansio HTTP server, ready to run.
///
/// A host application builds one with its own [`Broker`] and [`Sink`] and
/// calls [`Server::serve`], which also runs the timer that expires leases,
/// republishes items and surfaces alerts again, the sweep that revokes
/// expired credentials, and the tasks that deliver webhooks. A host that
/// mounts the [`Router`] itself takes it from [`Server::build`] together with
/// the [`Engine`], [`Credentials`] and [`Webhooks`], and runs
/// [`Engine::run`], [`Credentials::run`] and [`Webhooks::run`] alongside.
pub struct Server {
    broker: Arc<dyn Broker>,
    sink: Arc<dyn Sink>,
    clock: Arc<dyn Clock>,
    auth: Auth,
    limits: Limits,
    work: WorkSettings,
    credentials: CredentialSettings,
    streams: StreamSettings,
    webhooks: WebhookSettings,
    metrics: bool,
    snapshot_dir: Option<std::path::PathBuf>,
}

/// The server's timers, running as tasks: the engine's, the credential sweep
/// and the webhooks'. Dropping it aborts them, so a server that is dropped
/// does not leave them running; [`Timer::stop`] also waits until they are
/// gone, the webhooks' delivery tasks too.
struct Timer {
    tasks: Vec<JoinHandle<()>>,
    webhooks: Arc<Webhooks>,
}

impl Timer {
    fn start(engine: Arc<Engine>, credentials: Arc<Credentials>, webhooks: Arc<Webhooks>) -> Self {
        Self {
            tasks: vec![
                tokio::spawn(engine.run()),
                tokio::spawn(credentials.run()),
                tokio::spawn(Arc::clone(&webhooks).run()),
            ],
            webhooks,
        }
    }

    async fn stop(mut self) {
        for mut task in self.tasks.drain(..) {
            task.abort();
            let _ = (&mut task).await;
        }
        self.webhooks.shutdown().await;
    }
}

impl Drop for Timer {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

impl Server {
    /// A server over `broker` that accepts `auth`, records nothing in a sink,
    /// reads the system clock and uses the default limits and work settings.
    #[must_use]
    pub fn new(broker: Arc<dyn Broker>, auth: Auth) -> Self {
        Self {
            broker,
            sink: Arc::new(NoSink),
            clock: Arc::new(SystemClock),
            auth,
            limits: Limits::default(),
            work: WorkSettings::default(),
            credentials: CredentialSettings::default(),
            streams: StreamSettings::default(),
            webhooks: WebhookSettings::default(),
            metrics: DEFAULT_METRICS,
            snapshot_dir: None,
        }
    }

    /// Keep a snapshot of each tenant's engine state in files in `dir`, and
    /// start from them instead of replaying every topic from offset 0. How
    /// often one is written is `MANSIO_SNAPSHOT_INTERVAL_SECONDS`.
    #[must_use]
    pub fn with_snapshot_dir(mut self, dir: impl Into<std::path::PathBuf>) -> Self {
        self.snapshot_dir = Some(dir.into());
        self
    }

    /// Record every durable publish in `sink` first.
    #[must_use]
    pub fn with_sink(mut self, sink: Arc<dyn Sink>) -> Self {
        self.sink = sink;
        self
    }

    /// Use these limits instead of the defaults.
    #[must_use]
    pub fn with_limits(mut self, limits: Limits) -> Self {
        self.limits = limits;
        self
    }

    /// Use these work and alert settings instead of the defaults.
    ///
    /// # Errors
    ///
    /// Returns an error naming the setting if the settings do not fit
    /// together, for example a tick of zero, which would stop the timer.
    pub fn with_work_settings(mut self, work: WorkSettings) -> Result<Self, SettingsError> {
        work.validate()?;
        self.work = work;
        Ok(self)
    }

    /// Use these credential settings instead of the defaults.
    #[must_use]
    pub fn with_credential_settings(mut self, credentials: CredentialSettings) -> Self {
        self.credentials = credentials;
        self
    }

    /// Use these event stream settings instead of the defaults.
    ///
    /// # Errors
    ///
    /// Returns an error naming the setting if the settings cannot work, for
    /// example a poll of zero.
    pub fn with_stream_settings(mut self, streams: StreamSettings) -> Result<Self, SettingsError> {
        streams.validate()?;
        self.streams = streams;
        Ok(self)
    }

    /// Use these webhook settings instead of the defaults.
    ///
    /// # Errors
    ///
    /// Returns an error naming the setting if the settings do not fit
    /// together, for example a cap below the base.
    pub fn with_webhook_settings(
        mut self,
        webhooks: WebhookSettings,
    ) -> Result<Self, SettingsError> {
        webhooks.validate()?;
        self.webhooks = webhooks;
        Ok(self)
    }

    /// Serve `GET /metrics` and count what it reports, or not
    /// (`MANSIO_METRICS`, on by default). With metrics off the route is a 404
    /// and nothing is counted; the request log is written either way.
    #[must_use]
    pub fn with_metrics(mut self, on: bool) -> Self {
        self.metrics = on;
        self
    }

    /// Read time from `clock` instead of the system clock.
    #[must_use]
    pub fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = clock;
        self
    }

    /// The routes, and the engine, credentials and webhooks behind them.
    /// Nothing drives the engine's timer, the credential sweep or the
    /// delivery of webhooks until [`Engine::run`], [`Credentials::run`] and
    /// [`Webhooks::run`] are, or [`Engine::tick`] and [`Credentials::sweep`]
    /// are called.
    pub fn build(self) -> Parts {
        let max_body = self.limits.max_body_bytes;
        let metrics = Arc::new(Metrics::new(self.metrics));
        let mut engine = Engine::new(
            Arc::clone(&self.broker),
            self.sink,
            Arc::clone(&self.clock),
            self.work,
            self.limits.poll_max_count,
        )
        .with_metrics(Arc::clone(&metrics));
        if let Some(dir) = self.snapshot_dir {
            engine = engine.with_snapshot_dir(dir);
        }
        let engine = Arc::new(engine);
        let credentials = Arc::new(Credentials::new(
            Arc::clone(&self.broker),
            Arc::clone(&engine),
            Arc::clone(&self.clock),
            self.credentials,
            self.auth.who().clone(),
            self.limits.poll_max_count,
        ));
        let cursors = Arc::new(Cursors::new(
            Arc::clone(&self.broker),
            self.limits.poll_max_count,
        ));
        let (ender, ending) = watch::channel(false);
        let webhooks = Arc::new(Webhooks::new(
            Arc::clone(&self.broker),
            Arc::clone(&engine),
            Arc::clone(&cursors),
            self.clock,
            self.webhooks,
            self.streams,
            self.limits.poll_default_count,
        ));
        let state = AppState {
            broker: self.broker,
            engine: Arc::clone(&engine),
            credentials: Arc::clone(&credentials),
            webhooks: Arc::clone(&webhooks),
            cursors,
            auth: self.auth,
            limits: self.limits,
            streams: self.streams,
            metrics,
            stream_limiter: StreamLimiter::new(
                self.streams.sse_max_per_credential,
                self.streams.sse_max,
            ),
            ending,
        };
        let metrics_on = state.metrics.enabled();
        let state = Arc::new(state);
        let mut router = Router::new()
            .route("/healthz", get(healthz))
            .route("/v1/settings", get(settings))
            .route(
                "/v1/tenants/{tenant}/topics/{topic}/messages",
                get(poll).post(publish),
            )
            .route(
                "/v1/tenants/{tenant}/topics/{topic}/consumers/{consumer}",
                get(consumers_api::consumers_get),
            )
            .route(
                "/v1/tenants/{tenant}/topics/{topic}/consumers/{consumer}/commit",
                post(consumers_api::consumers_commit),
            )
            .route("/v1/events", get(events_api::events_stream))
            .route(
                "/v1/tenants/{tenant}/work/{queue}/items",
                post(work_api::work_publish).get(work_api::work_list),
            )
            .route(
                "/v1/tenants/{tenant}/work/{queue}/items/{item}",
                get(work_api::work_show),
            )
            .route(
                "/v1/tenants/{tenant}/work/{queue}/pull",
                post(work_api::work_pull),
            )
            .route(
                "/v1/tenants/{tenant}/work/{queue}/items/{item}/extend",
                post(work_api::work_extend),
            )
            .route(
                "/v1/tenants/{tenant}/work/{queue}/items/{item}/ack",
                post(work_api::work_ack),
            )
            .route(
                "/v1/tenants/{tenant}/work/{queue}/items/{item}/fail",
                post(work_api::work_fail),
            )
            .route(
                "/v1/tenants/{tenant}/work/{queue}/items/{item}/release",
                post(work_api::work_release),
            )
            .route(
                "/v1/tenants/{tenant}/alerts",
                post(work_api::alerts_publish),
            )
            .route(
                "/v1/tenants/{tenant}/alerts/{alert}/ack",
                post(work_api::alerts_ack),
            )
            .route(
                "/v1/principals",
                post(principals_api::principals_create).get(principals_api::principals_list),
            )
            .route(
                "/v1/principals/{id}",
                delete(principals_api::principals_revoke),
            )
            .route("/v1/registry", get(principals_api::registry_list))
            .route(
                "/v1/registry/issuers/{issuer}/subjects/{subject}/block",
                post(principals_api::registry_block),
            )
            .route(
                "/v1/registry/issuers/{issuer}/subjects/{subject}/unblock",
                post(principals_api::registry_unblock),
            )
            .route(
                "/v1/webhooks",
                post(webhooks_api::webhooks_create).get(webhooks_api::webhooks_list),
            )
            .route("/v1/webhooks/{id}", delete(webhooks_api::webhooks_delete))
            .route(
                "/v1/webhooks/{id}/rotate",
                post(webhooks_api::webhooks_rotate),
            );
        if metrics_on {
            router = router.route("/metrics", get(metrics_text));
        }
        let router = router
            .fallback(not_found)
            .method_not_allowed_fallback(method_not_allowed)
            .layer(DefaultBodyLimit::max(max_body))
            .layer(axum::middleware::from_fn_with_state(
                Arc::clone(&state),
                request_log::observe,
            ))
            .with_state(state);
        Parts {
            router,
            engine,
            credentials,
            webhooks,
            ender: Ender(ender),
        }
    }

    /// The routes. The engine's timer and the credential sweep do not run;
    /// see [`Server::build`].
    pub fn router(self) -> Router {
        self.build().router
    }

    /// Serve on `listener` until `shutdown` completes, then end the event
    /// streams and wait up to `MANSIO_SHUTDOWN_GRACE_SECONDS` for the requests
    /// still being served. Before it accepts a
    /// request the engine takes up what the broker holds and the registries of
    /// principals and webhooks are loaded, and while it runs the timer drives
    /// expiries, republishes and alerts, the sweep revokes expired
    /// credentials, and each webhook is delivered. Dropping the future stops
    /// all of them.
    ///
    /// # Errors
    ///
    /// Returns an error if the listener fails.
    pub async fn serve(
        self,
        listener: TcpListener,
        shutdown: impl Future<Output = ()> + Send + 'static,
    ) -> io::Result<()> {
        let grace = self.streams.shutdown_grace;
        let Parts {
            router,
            engine,
            credentials,
            webhooks,
            ender,
        } = self.build();
        if let Err(error) = engine.recover().await {
            warn!(
                ?error,
                "the tenants could not be listed; the timer will try again"
            );
        }
        // If this fails it has logged why at error. Credentials are refused and
        // `/healthz` says so until a later attempt succeeds.
        credentials.load().await.ok();
        if let Err(error) = webhooks.load().await {
            warn!(
                ?error,
                "the registry of webhooks could not be loaded; the next request will try again"
            );
        }
        let stopped_engine = Arc::clone(&engine);
        let timer = Timer::start(engine, credentials, webhooks);
        // The signal ends the event streams, which would otherwise never let
        // the graceful shutdown finish, and starts the clock on what is left.
        let stopping = Arc::new(Notify::new());
        let signal = {
            let stopping = Arc::clone(&stopping);
            async move {
                shutdown.await;
                ender.end();
                stopping.notify_one();
            }
        };
        let served = axum::serve(listener, router)
            .with_graceful_shutdown(signal)
            .into_future();
        let out_of_time = async {
            stopping.notified().await;
            tokio::time::sleep(grace).await;
        };
        let served = tokio::select! {
            served = served => served,
            () = out_of_time => {
                warn!(
                    grace_seconds = grace.as_secs(),
                    "requests were still being served when the grace for shutdown ran out; stopping anyway"
                );
                Ok(())
            }
        };
        timer.stop().await;
        // Nothing is served now: another server may take the tenants at once.
        stopped_engine.release_ownership().await;
        served
    }
}

/// `200 {"status":"ok"}`, or `503 {"status":"degraded",..}` with
/// `"credentials":"unavailable"` while the registry of principals is not
/// loaded, and `"webhooks":"unavailable"` while the registry of webhooks is
/// not: the server is up, and in the first case no credential is accepted, in
/// the second no webhook is delivered. Asking for it tries each load again
/// when its time is up, which is what a health check that keeps asking wants.
async fn healthz(State(state): State<Arc<AppState>>) -> Response {
    let credentials = state.credentials.load().await.is_err() || !state.credentials.whole().await;
    let webhooks = state.webhooks.load().await.is_err();
    if !credentials && !webhooks {
        return Json(json!({ "status": "ok" })).into_response();
    }
    let mut body = Map::new();
    body.insert("status".to_owned(), json!("degraded"));
    let mut messages = Vec::new();
    if credentials {
        body.insert("credentials".to_owned(), json!("unavailable"));
        messages.push("the registry of principals is not loaded, so no credential is accepted");
    }
    if webhooks {
        body.insert("webhooks".to_owned(), json!("unavailable"));
        messages.push("the registry of webhooks is not loaded, so no webhook is delivered");
    }
    body.insert(
        "message".to_owned(),
        json!(format!("{}; see the server log", messages.join("; "))),
    );
    (StatusCode::SERVICE_UNAVAILABLE, Json(Value::Object(body))).into_response()
}

/// The metrics in the Prometheus text format. Only the admin may read them:
/// they name every tenant, topic and queue.
async fn metrics_text(
    State(state): State<Arc<AppState>>,
    Authenticated(actor): Authenticated,
) -> Result<Response, ApiError> {
    actor.require_admin()?;
    let gauges = state.engine.queue_gauges().await;
    Ok((
        [(axum::http::header::CONTENT_TYPE, metrics::CONTENT_TYPE)],
        state.metrics.render(&gauges),
    )
        .into_response())
}

async fn settings(
    State(state): State<Arc<AppState>>,
    _auth: Authenticated,
) -> Json<EffectiveSettings> {
    let work = state.engine.settings();
    let credentials = state.credentials.settings();
    let webhooks = state.webhooks.settings();
    let limits = &state.limits;
    let seconds = |d: std::time::Duration| d.as_secs();
    Json(EffectiveSettings {
        lease_seconds: seconds(work.lease),
        lease_max_seconds: seconds(work.lease_max),
        max_attempts: work.max_attempts,
        backoff_base_seconds: seconds(work.backoff_base),
        backoff_cap_seconds: seconds(work.backoff_cap),
        alert_resurface_seconds: seconds(work.alert_resurface),
        tick_millis: u64::try_from(work.tick.as_millis()).unwrap_or(u64::MAX),
        idempotency_window_seconds: seconds(work.idempotency_window),
        idempotency_max_keys: u64::try_from(work.idempotency_max_keys).unwrap_or(u64::MAX),
        recovery_log_seconds: seconds(work.recovery_log),
        snapshot_interval_seconds: seconds(work.snapshot_interval),
        owner_ttl_seconds: seconds(work.owner_ttl),
        release_max_in_a_row: work.release_max_in_a_row,
        release_delay_max_seconds: seconds(work.release_delay_max),
        max_body_bytes: u64::try_from(limits.max_body_bytes).unwrap_or(u64::MAX),
        poll_default_count: limits.poll_default_count,
        poll_max_count: limits.poll_max_count,
        work_list_default_count: limits.work_list_default_count,
        work_list_max_count: limits.work_list_max_count,
        agent_credential_ttl_seconds: seconds(credentials.agent_ttl),
        credential_recheck_seconds: seconds(credentials.recheck),
        credential_sweep_seconds: seconds(credentials.sweep),
        credential_follow_millis: u64::try_from(credentials.follow.as_millis()).unwrap_or(u64::MAX),
        last_seen_record_seconds: seconds(credentials.last_seen_record),
        last_seen_retention_seconds: seconds(credentials.last_seen_retention),
        stream_poll_millis: u64::try_from(state.streams.poll.as_millis()).unwrap_or(u64::MAX),
        sse_keepalive_seconds: seconds(state.streams.sse_keepalive),
        shutdown_grace_seconds: seconds(state.streams.shutdown_grace),
        sse_max_per_credential: u64::try_from(state.streams.sse_max_per_credential)
            .unwrap_or(u64::MAX),
        sse_max: u64::try_from(state.streams.sse_max).unwrap_or(u64::MAX),
        webhook_backoff_base_seconds: seconds(webhooks.backoff_base),
        webhook_backoff_cap_seconds: seconds(webhooks.backoff_cap),
        webhook_max_attempts: webhooks.max_attempts,
        webhook_timeout_seconds: seconds(webhooks.timeout),
        webhook_url_max_bytes: u64::try_from(webhooks.url_max_bytes).unwrap_or(u64::MAX),
        webhook_allow_private_destinations: webhooks.allow_private_destinations,
        webhook_rotation_grace_seconds: seconds(webhooks.rotation_grace),
    })
}

async fn method_not_allowed() -> ApiError {
    ApiError::MethodNotAllowed
}

async fn not_found() -> ApiError {
    ApiError::NotFound("no such route".to_owned())
}

/// Parse a piece of the path.
pub(crate) fn parse_part<T: FromStr<Err = ParseError>>(text: &str) -> Result<T, ApiError> {
    text.parse()
        .map_err(|e: ParseError| ApiError::BadRequest(e.to_string()))
}

fn parse_target(
    path: Result<Path<(String, String)>, PathRejection>,
) -> Result<(TenantId, Topic), ApiError> {
    let Path((tenant, topic)) = path.map_err(|e| ApiError::BadRequest(e.body_text()))?;
    Ok((parse_part(&tenant)?, parse_part(&topic)?))
}

/// The request body, or the refusal for a body that is too large or cannot be
/// read.
pub(crate) fn read_body(
    state: &AppState,
    body: Result<Bytes, BytesRejection>,
) -> Result<Bytes, ApiError> {
    body.map_err(|e| match e.status() {
        StatusCode::PAYLOAD_TOO_LARGE => ApiError::PayloadTooLarge(format!(
            "body is larger than {} bytes",
            state.limits.max_body_bytes
        )),
        _ => ApiError::BadRequest(e.body_text()),
    })
}

/// A request body that is a JSON object of a known shape.
pub(crate) fn parse_body<T: DeserializeOwned>(body: &[u8]) -> Result<T, ApiError> {
    serde_json::from_slice(body).map_err(|e| ApiError::BadRequest(format!("body: {e}")))
}

/// What the envelope being built is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Origin {
    /// A message to any topic.
    Message,
    /// A work item: the server names it and sets its attempt.
    WorkItem,
}

/// Make the envelope to store from a request body.
///
/// The body is an envelope without the attributes the server sets. `id`,
/// `time` and `specversion` are filled in when absent. Everything else is
/// checked by the envelope's own rules. A work item is named by its `id`
/// (`itemid`) and starts at `attempt` 1, and a body that sets either is
/// refused.
pub(crate) fn build_envelope(
    body: &[u8],
    tenant: &TenantId,
    topic: &Topic,
    by: &Who,
    now: &Timestamp,
    origin: Origin,
) -> Result<Envelope, ApiError> {
    let bad = |message: String| ApiError::BadRequest(message);
    let Value::Object(mut attributes) =
        serde_json::from_slice::<Value>(body).map_err(|e| bad(format!("body is not JSON: {e}")))?
    else {
        return Err(bad("body must be a JSON object".to_owned()));
    };

    let refused: Vec<&str> = match origin {
        Origin::Message => SERVER_SET.to_vec(),
        Origin::WorkItem => SERVER_SET.into_iter().chain(WORK_SET).collect(),
    };
    let present: Vec<&str> = refused
        .into_iter()
        .filter(|name| attributes.contains_key(*name))
        .collect();
    if !present.is_empty() {
        return Err(bad(format!(
            "{} are set by the server and must not be in the body",
            present.join(", ")
        )));
    }

    if origin == Origin::WorkItem && attributes.contains_key("idempotencykey") {
        return Err(bad("idempotencykey is not taken by work_publish: a work item is made safe to send again by its id, and a repeated id answers 409".to_owned()));
    }

    attributes
        .entry("specversion")
        .or_insert_with(|| "1.0".into());
    attributes
        .entry("id")
        .or_insert_with(|| EventId::generate().to_string().into());
    if !attributes.contains_key("time") {
        attributes.insert("time".to_owned(), now.to_string().into());
    }
    if origin == Origin::WorkItem
        && let Some(Value::String(id)) = attributes.get("id").cloned()
    {
        attributes.insert("itemid".to_owned(), id.into());
        attributes.insert("attempt".to_owned(), 1.into());
    }
    attributes.insert("tenant".to_owned(), tenant.to_string().into());
    attributes.insert("topic".to_owned(), topic.to_string().into());
    attributes.insert(
        "principalkind".to_owned(),
        by.principal.kind.to_string().into(),
    );
    attributes.insert(
        "principalname".to_owned(),
        by.principal.name.to_string().into(),
    );
    if let Some(identity) = &by.identity {
        attributes.insert(
            "principalissuer".to_owned(),
            identity.issuer.to_string().into(),
        );
        attributes.insert(
            "principalsubject".to_owned(),
            identity.subject.to_string().into(),
        );
    }

    // `data` is read again from the body as text, so its numbers are kept
    // exactly as sent; the attributes above have already turned them into
    // numbers.
    #[derive(Deserialize)]
    struct DataOnly {
        data: Option<Data>,
    }
    let DataOnly { data } = serde_json::from_slice(body).map_err(|e| bad(e.to_string()))?;
    attributes.remove("data");

    let mut envelope =
        Envelope::from_json_value(Value::Object(attributes)).map_err(|e| bad(e.to_string()))?;
    envelope.data = data;
    Ok(envelope)
}

async fn publish(
    State(state): State<Arc<AppState>>,
    Authenticated(actor): Authenticated,
    path: Result<Path<(String, String)>, PathRejection>,
    body: Result<Bytes, BytesRejection>,
) -> Result<(StatusCode, Json<Published>), ApiError> {
    let (tenant, topic) = parse_target(path)?;
    actor.authorize(Action::Send, &tenant, &topic)?;
    let body = read_body(&state, body)?;
    let now = state.engine.now()?;
    let envelope = build_envelope(&body, &tenant, &topic, actor.who(), &now, Origin::Message)?;
    let (published, repeat) = state
        .engine
        .publish_once(envelope)
        .await
        .map_err(|error| error.logged(&tenant, &topic))?;
    // A repeat of a key is answered with the first publish and stores nothing.
    let status = if repeat {
        StatusCode::OK
    } else {
        StatusCode::CREATED
    };
    Ok((status, Json(published)))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct PollQuery {
    offset: Option<u64>,
    count: Option<u32>,
}

async fn poll(
    State(state): State<Arc<AppState>>,
    Authenticated(actor): Authenticated,
    path: Result<Path<(String, String)>, PathRejection>,
    query: Result<Query<PollQuery>, QueryRejection>,
) -> Result<Json<Polled>, ApiError> {
    let (tenant, topic) = parse_target(path)?;
    actor.authorize(Action::Poll, &tenant, &topic)?;
    let Query(query) = query.map_err(|e| ApiError::BadRequest(e.body_text()))?;
    let limits = &state.limits;
    let count = query
        .count
        .unwrap_or_else(|| limits.poll_default_count.min(limits.poll_max_count));
    if count == 0 || count > limits.poll_max_count {
        return Err(ApiError::BadRequest(format!(
            "count must be between 1 and {}",
            limits.poll_max_count
        )));
    }

    // A read never makes a stream or a topic: a topic nobody has published
    // to is not found.
    let messages = state
        .broker
        .poll(
            &actor.caller(),
            &tenant,
            &topic,
            query.offset.unwrap_or(0),
            count,
        )
        .await
        .map_err(|error| ApiError::from(error).logged(&tenant, &topic))?;
    Ok(Json(Polled { messages }))
}

#[cfg(test)]
mod tests {
    use axum::body::Body;
    use axum::http::{Method, Request, header};
    use http_body_util::BodyExt;
    use mansio_core::api::ErrorBody;
    use mansio_core::{MemoryBroker, SystemLog};
    use secrecy::SecretString;
    use tower::ServiceExt;

    use super::*;
    use crate::testing::{Logs, serial};

    const TOKEN: &str = "test-token";

    #[test]
    fn a_built_envelope_keeps_the_numbers_in_data_as_sent() {
        let data = r#"{"big":123456789012345678901234567890,"exp":1e2,"long":0.1234567890123456789012345678901234567890}"#;
        let body = format!(r#"{{"source":"s","type":"t","data":{data}}}"#);
        let envelope = build_envelope(
            body.as_bytes(),
            &"acme".parse().unwrap(),
            &"facts.build".parse().unwrap(),
            &"service:mansio".parse().unwrap(),
            &Timestamp::from_unix_millis(1_792_000_000_000).unwrap(),
            Origin::Message,
        )
        .unwrap();
        assert_eq!(envelope.data.as_ref().unwrap().as_str(), data);
        let stored = String::from_utf8(envelope.to_json_vec().unwrap()).unwrap();
        assert!(stored.contains(&format!(r#""data":{data}"#)), "{stored}");
    }

    fn router() -> Router {
        let auth = Auth::new(
            SecretString::from(TOKEN.to_owned()),
            "service:mansio".parse().unwrap(),
        );
        Server::new(Arc::new(MemoryBroker::new()), auth)
            .with_limits(Limits {
                max_body_bytes: 2048,
                poll_default_count: 3,
                poll_max_count: 5,
                ..Limits::default()
            })
            .router()
    }

    async fn send(
        router: &Router,
        method: Method,
        uri: &str,
        token: Option<&str>,
        body: &str,
    ) -> (StatusCode, Value) {
        let mut request = Request::builder().method(method).uri(uri);
        if let Some(token) = token {
            request = request.header(header::AUTHORIZATION, format!("Bearer {token}"));
        }
        let request = request.body(Body::from(body.to_owned())).unwrap();
        let response = router.clone().oneshot(request).await.unwrap();
        let status = response.status();
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        )
    }

    const URI: &str = "/v1/tenants/acme/topics/facts.build/messages";
    const MINIMAL: &str = r#"{"source":"s","type":"t"}"#;

    fn error_code(body: &Value) -> String {
        serde_json::from_value::<ErrorBody>(body.clone())
            .unwrap()
            .error
            .code
    }

    #[tokio::test]
    async fn a_wrong_method_is_a_405_in_the_error_shape() {
        let _serial = serial().await;
        let router = router();
        for (method, uri) in [
            (Method::DELETE, URI),
            (Method::POST, "/healthz"),
            (Method::PUT, "/v1/settings"),
            (Method::GET, "/v1/webhooks/x"),
        ] {
            for token in [Some(TOKEN), None] {
                let (status, body) = send(&router, method.clone(), uri, token, "").await;
                assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED, "{method} {uri}");
                assert_eq!(error_code(&body), "method_not_allowed");
            }
        }
    }

    #[tokio::test]
    async fn healthz_needs_no_token() {
        let _serial = serial().await;
        let (status, body) = send(&router(), Method::GET, "/healthz", None, "").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, json!({"status": "ok"}));
    }

    #[tokio::test]
    async fn a_repeated_idempotency_key_is_a_200_with_the_first_and_publishes_nothing() {
        let _serial = serial().await;
        let router = router();
        let keyed = r#"{"source":"s","type":"build.finished","idempotencykey":"k1"}"#;
        let (status, body) = send(&router, Method::POST, URI, Some(TOKEN), keyed).await;
        assert_eq!(status, StatusCode::CREATED);
        let first: Published = serde_json::from_value(body).unwrap();

        let again = r#"{"source":"s","type":"build.finished","idempotencykey":"k1","subject":"x"}"#;
        let (status, body) = send(&router, Method::POST, URI, Some(TOKEN), again).await;
        assert_eq!(status, StatusCode::OK);
        let second: Published = serde_json::from_value(body).unwrap();
        assert_eq!(second, first);

        let (_, body) = send(&router, Method::GET, URI, Some(TOKEN), "").await;
        let polled: Polled = serde_json::from_value(body).unwrap();
        assert_eq!(polled.messages.len(), 1);

        // A key is the topic's: the next key publishes.
        let other = r#"{"source":"s","type":"build.finished","idempotencykey":"k2"}"#;
        let (status, _) = send(&router, Method::POST, URI, Some(TOKEN), other).await;
        assert_eq!(status, StatusCode::CREATED);
    }

    #[tokio::test]
    async fn the_api_needs_the_token() {
        let _serial = serial().await;
        let router = router();
        for token in [None, Some("wrong"), Some("")] {
            let (status, body) = send(&router, Method::POST, URI, token, MINIMAL).await;
            assert_eq!(status, StatusCode::UNAUTHORIZED, "{token:?}");
            assert_eq!(error_code(&body), "unauthorized");
            let (status, _) = send(&router, Method::GET, URI, token, "").await;
            assert_eq!(status, StatusCode::UNAUTHORIZED);
        }
    }

    #[tokio::test]
    async fn publish_fills_in_and_poll_returns_it() {
        let _serial = serial().await;
        let router = router();
        let (status, body) = send(&router, Method::POST, URI, Some(TOKEN), MINIMAL).await;
        assert_eq!(status, StatusCode::CREATED);
        let published: Published = serde_json::from_value(body).unwrap();
        assert_eq!(published.offset, Some(0));
        assert_eq!(published.envelope.principal.to_string(), "service:mansio");
        assert_eq!(published.envelope.tenant.as_str(), "acme");
        assert_eq!(published.envelope.topic.to_string(), "facts.build");
        assert!(published.envelope.time.is_some());

        let (status, body) = send(&router, Method::GET, URI, Some(TOKEN), "").await;
        assert_eq!(status, StatusCode::OK);
        let polled: Polled = serde_json::from_value(body).unwrap();
        assert_eq!(polled.messages.len(), 1);
        assert_eq!(polled.messages[0].envelope, published.envelope);
    }

    #[tokio::test]
    async fn a_body_with_server_set_attributes_is_refused() {
        let _serial = serial().await;
        let router = router();
        for name in SERVER_SET {
            let body = format!(r#"{{"source":"s","type":"t","{name}":"x"}}"#);
            let (status, body) = send(&router, Method::POST, URI, Some(TOKEN), &body).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{name}");
            assert!(body["error"]["message"].as_str().unwrap().contains(name));
        }
    }

    #[tokio::test]
    async fn malformed_requests_are_refused() {
        let _serial = serial().await;
        let router = router();
        let cases = [
            (Method::POST, URI, "not json"),
            (Method::POST, URI, "[1]"),
            (Method::POST, URI, r#"{"source":"s"}"#),
            (Method::POST, URI, r#"{"source":"s","type":"t","extra":1}"#),
            (
                Method::POST,
                URI,
                r#"{"source":"s","type":"t","id":"nope"}"#,
            ),
            (
                Method::POST,
                "/v1/tenants/acme/topics/nope/messages",
                MINIMAL,
            ),
            (
                Method::POST,
                "/v1/tenants/ACME/topics/alerts/messages",
                MINIMAL,
            ),
            (Method::GET, "/v1/tenants/acme/topics/facts./messages", ""),
            (
                Method::GET,
                "/v1/tenants/acme/topics/alerts/messages?count=0",
                "",
            ),
            (
                Method::GET,
                "/v1/tenants/acme/topics/alerts/messages?count=6",
                "",
            ),
            (
                Method::GET,
                "/v1/tenants/acme/topics/alerts/messages?count=x",
                "",
            ),
            (
                Method::GET,
                "/v1/tenants/acme/topics/alerts/messages?offset=-1",
                "",
            ),
            (
                Method::GET,
                "/v1/tenants/acme/topics/alerts/messages?other=1",
                "",
            ),
        ];
        for (method, uri, body) in cases {
            let (status, response) = send(&router, method.clone(), uri, Some(TOKEN), body).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{method} {uri} {body}");
            assert_eq!(error_code(&response), "bad_request");
        }
    }

    #[tokio::test]
    async fn an_oversized_body_is_refused() {
        let _serial = serial().await;
        let body = format!(
            r#"{{"source":"s","type":"t","data":"{}"}}"#,
            "x".repeat(4096)
        );
        let (status, response) = send(&router(), Method::POST, URI, Some(TOKEN), &body).await;
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(error_code(&response), "payload_too_large");
    }

    #[tokio::test]
    async fn unknown_routes_answer_in_json() {
        let _serial = serial().await;
        let (status, body) = send(&router(), Method::GET, "/nope", Some(TOKEN), "").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(error_code(&body), "not_found");
    }

    #[tokio::test]
    async fn polling_a_topic_nobody_published_to_is_a_404_and_makes_nothing() {
        let _serial = serial().await;
        let broker = Arc::new(MemoryBroker::new());
        let auth = Auth::new(
            SecretString::from(TOKEN.to_owned()),
            "service:mansio".parse().unwrap(),
        );
        let router = Server::new(broker.clone(), auth).router();
        let uri = "/v1/tenants/acme/topics/alerts/messages";
        for _ in 0..2 {
            let (status, body) = send(&router, Method::GET, uri, Some(TOKEN), "").await;
            assert_eq!(status, StatusCode::NOT_FOUND);
            assert_eq!(error_code(&body), "not_found");
        }
        // The read made no stream and no topic.
        assert!(broker.tenants().await.unwrap().is_empty());

        // Once something is published the topic is there, and a read of it
        // before any message beyond the end is empty.
        let (status, _) = send(&router, Method::POST, URI, Some(TOKEN), MINIMAL).await;
        assert_eq!(status, StatusCode::CREATED);
        let (status, body) = send(
            &router,
            Method::GET,
            &format!("{URI}?offset=1"),
            Some(TOKEN),
            "",
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, json!({"messages": []}));
    }

    #[tokio::test]
    async fn the_work_and_alert_routes_need_the_token() {
        let _serial = serial().await;
        let router = router();
        let routes = [
            (Method::GET, "/v1/settings"),
            (Method::POST, "/v1/tenants/acme/work/builds/items"),
            (Method::POST, "/v1/tenants/acme/work/builds/pull"),
            (Method::POST, "/v1/tenants/acme/work/builds/items/i/extend"),
            (Method::POST, "/v1/tenants/acme/work/builds/items/i/ack"),
            (Method::POST, "/v1/tenants/acme/work/builds/items/i/fail"),
            (Method::POST, "/v1/tenants/acme/work/builds/items/i/release"),
            (Method::POST, "/v1/tenants/acme/alerts"),
            (
                Method::POST,
                "/v1/tenants/acme/alerts/0192f1c2-7d3e-7a4b-8c5d-6e7f8091a2b3/ack",
            ),
            (Method::GET, "/v1/events?tenant=acme&topic=alerts"),
            (Method::GET, "/v1/tenants/acme/topics/alerts/consumers/dash"),
            (
                Method::POST,
                "/v1/tenants/acme/topics/alerts/consumers/dash/commit",
            ),
            (Method::POST, "/v1/webhooks"),
            (Method::GET, "/v1/webhooks"),
            (
                Method::DELETE,
                "/v1/webhooks/0192f1c2-7d3e-7a4b-8c5d-6e7f8091a2b3",
            ),
            (
                Method::POST,
                "/v1/webhooks/0192f1c2-7d3e-7a4b-8c5d-6e7f8091a2b3/rotate",
            ),
        ];
        for (method, uri) in routes {
            let (status, body) = send(&router, method.clone(), uri, None, "{}").await;
            assert_eq!(status, StatusCode::UNAUTHORIZED, "{method} {uri}");
            assert_eq!(error_code(&body), "unauthorized");
        }
    }

    #[tokio::test]
    async fn work_requests_are_checked_before_anything_happens() {
        let _serial = serial().await;
        let router = router();
        let item = "/v1/tenants/acme/work/builds/items";
        let lease = "0192f1c2-7d3e-7a4b-8c5d-6e7f8091a2b3";
        let cases = [
            // Work goes through work_publish.
            (
                Method::POST,
                URI.replace("facts.build", "work.builds"),
                MINIMAL.to_owned(),
            ),
            // The topics the engine writes are not published to: a copy on
            // `dead` would end an open item.
            (
                Method::POST,
                URI.replace("facts.build", "dead"),
                MINIMAL.to_owned(),
            ),
            (
                Method::POST,
                URI.replace("facts.build", "facts.work"),
                MINIMAL.to_owned(),
            ),
            (
                Method::POST,
                URI.replace("facts.build", "facts.alert"),
                MINIMAL.to_owned(),
            ),
            (
                Method::POST,
                item.to_owned(),
                r#"{"source":"s","type":"t","itemid":"x"}"#.to_owned(),
            ),
            (
                Method::POST,
                item.to_owned(),
                r#"{"source":"s","type":"t","attempt":2}"#.to_owned(),
            ),
            (
                Method::POST,
                item.to_owned(),
                r#"{"source":"s","type":"t","topic":"alerts"}"#.to_owned(),
            ),
            (
                Method::POST,
                "/v1/tenants/acme/work/Bad/items".to_owned(),
                MINIMAL.to_owned(),
            ),
            // A pull names its consumer, and nothing else.
            (
                Method::POST,
                "/v1/tenants/acme/work/builds/pull".to_owned(),
                "{}".to_owned(),
            ),
            (
                Method::POST,
                "/v1/tenants/acme/work/builds/pull".to_owned(),
                r#"{"consumer":"a b"}"#.to_owned(),
            ),
            (
                Method::POST,
                "/v1/tenants/acme/work/builds/pull".to_owned(),
                r#"{"consumer":"w","x":1}"#.to_owned(),
            ),
            // An extension carries a consumer and a lease id, and may carry a
            // number of seconds of at least 1.
            (Method::POST, format!("{item}/i/extend"), "{}".to_owned()),
            (
                Method::POST,
                format!("{item}/i/extend"),
                r#"{"lease_id":"nope","consumer":"w"}"#.to_owned(),
            ),
            (
                Method::POST,
                format!("{item}/i/extend"),
                format!(r#"{{"lease_id":"{lease}"}}"#),
            ),
            (
                Method::POST,
                format!("{item}/i/extend"),
                format!(r#"{{"lease_id":"{lease}","consumer":"a b"}}"#),
            ),
            (
                Method::POST,
                format!("{item}/i/extend"),
                format!(r#"{{"lease_id":"{lease}","consumer":"w","seconds":0}}"#),
            ),
            (
                Method::POST,
                format!("{item}/i/extend"),
                format!(r#"{{"lease_id":"{lease}","consumer":"w","seconds":-1}}"#),
            ),
            (
                Method::POST,
                format!("{item}/i/extend"),
                format!(r#"{{"lease_id":"{lease}","consumer":"w","seconds":"soon"}}"#),
            ),
            (
                Method::POST,
                format!("{item}/i/extend"),
                format!(r#"{{"lease_id":"{lease}","consumer":"w","until":"noon"}}"#),
            ),
            // An ack and a fail carry a consumer and a lease id, and a fail a
            // reason.
            (Method::POST, format!("{item}/i/ack"), "{}".to_owned()),
            (
                Method::POST,
                format!("{item}/i/ack"),
                r#"{"lease_id":"nope","consumer":"w"}"#.to_owned(),
            ),
            (
                Method::POST,
                format!("{item}/i/ack"),
                format!(r#"{{"lease_id":"{lease}"}}"#),
            ),
            (
                Method::POST,
                format!("{item}/i/ack"),
                format!(r#"{{"lease_id":"{lease}","consumer":"a b"}}"#),
            ),
            (
                Method::POST,
                format!("{item}/i/fail"),
                format!(r#"{{"lease_id":"{lease}","consumer":"w"}}"#),
            ),
            (
                Method::POST,
                format!("{item}/i/fail"),
                format!(r#"{{"lease_id":"{lease}","reason":"x"}}"#),
            ),
            (
                Method::POST,
                format!("{item}/i/fail"),
                format!(r#"{{"lease_id":"{lease}","consumer":"w","reason":" "}}"#),
            ),
            // A release carries a reason too, and may carry a number of
            // seconds.
            (
                Method::POST,
                format!("{item}/i/release"),
                format!(r#"{{"lease_id":"{lease}","consumer":"w"}}"#),
            ),
            (
                Method::POST,
                format!("{item}/i/release"),
                format!(r#"{{"lease_id":"{lease}","consumer":"w","reason":" "}}"#),
            ),
            (
                Method::POST,
                format!("{item}/i/release"),
                format!(r#"{{"lease_id":"{lease}","consumer":"w","reason":"x","seconds":"soon"}}"#),
            ),
            (
                Method::POST,
                format!("{item}/i/release"),
                format!(r#"{{"lease_id":"{lease}","consumer":"w","reason":"x","until":"noon"}}"#),
            ),
            (
                Method::POST,
                "/v1/tenants/acme/alerts/nope/ack".to_owned(),
                String::new(),
            ),
        ];
        for (method, uri, body) in cases {
            let (status, response) = send(&router, method.clone(), &uri, Some(TOKEN), &body).await;
            assert_eq!(
                status,
                StatusCode::BAD_REQUEST,
                "{method} {uri} {body}: {response}"
            );
            assert_eq!(error_code(&response), "bad_request");
        }
    }

    #[tokio::test]
    async fn an_empty_queue_answers_204_and_an_unknown_item_404() {
        let _serial = serial().await;
        let router = router();
        let (status, _) = send(
            &router,
            Method::POST,
            "/v1/tenants/acme/work/builds/pull",
            Some(TOKEN),
            r#"{"consumer":"w"}"#,
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        let (status, body) = send(
            &router,
            Method::POST,
            "/v1/tenants/acme/work/builds/items/i/ack",
            Some(TOKEN),
            r#"{"lease_id":"0192f1c2-7d3e-7a4b-8c5d-6e7f8091a2b3","consumer":"w"}"#,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(error_code(&body), "not_found");
    }

    #[tokio::test]
    async fn the_settings_route_reports_what_the_server_runs_with() {
        let _serial = serial().await;
        let (status, body) = send(&router(), Method::GET, "/v1/settings", Some(TOKEN), "").await;
        assert_eq!(status, StatusCode::OK);
        let settings: mansio_core::api::EffectiveSettings = serde_json::from_value(body).unwrap();
        assert_eq!(settings.lease_seconds, 300);
        assert_eq!(settings.lease_max_seconds, 86_400);
        assert_eq!(settings.max_attempts, 5);
        assert_eq!(settings.backoff_base_seconds, 5);
        assert_eq!(settings.backoff_cap_seconds, 300);
        assert_eq!(settings.alert_resurface_seconds, 3600);
        assert_eq!(settings.tick_millis, 500);
        assert_eq!(settings.idempotency_window_seconds, 86_400);
        assert_eq!(settings.idempotency_max_keys, 10_000);
        assert_eq!(settings.recovery_log_seconds, 60);
        assert_eq!(settings.release_max_in_a_row, 10);
        assert_eq!(settings.release_delay_max_seconds, 86_400);
        assert_eq!(settings.max_body_bytes, 2048);
        assert_eq!(settings.poll_default_count, 3);
        assert_eq!(settings.poll_max_count, 5);
        assert_eq!(settings.stream_poll_millis, 500);
        assert_eq!(settings.sse_keepalive_seconds, 15);
        assert_eq!(settings.sse_max_per_credential, 10);
        assert_eq!(settings.sse_max, 1000);
        assert_eq!(settings.webhook_backoff_base_seconds, 5);
        assert_eq!(settings.webhook_backoff_cap_seconds, 300);
        assert_eq!(settings.webhook_max_attempts, 8);
        assert_eq!(settings.webhook_timeout_seconds, 10);
        assert_eq!(settings.webhook_url_max_bytes, 2048);
        assert!(!settings.webhook_allow_private_destinations);
        assert_eq!(settings.webhook_rotation_grace_seconds, 86_400);
    }

    #[tokio::test]
    async fn stream_and_webhook_settings_that_cannot_work_are_refused() {
        let _serial = serial().await;
        let auth = || {
            Auth::new(
                SecretString::from(TOKEN.to_owned()),
                "service:mansio".parse().unwrap(),
            )
        };
        let refused = Server::new(Arc::new(MemoryBroker::new()), auth())
            .with_stream_settings(StreamSettings {
                poll: std::time::Duration::ZERO,
                ..StreamSettings::default()
            })
            .err();
        assert!(matches!(
            refused,
            Some(SettingsError::Invalid {
                name: "MANSIO_STREAM_POLL_MILLIS",
                ..
            })
        ));
        let refused = Server::new(Arc::new(MemoryBroker::new()), auth())
            .with_webhook_settings(WebhookSettings {
                max_attempts: 0,
                ..WebhookSettings::default()
            })
            .err();
        assert!(matches!(
            refused,
            Some(SettingsError::Invalid {
                name: "MANSIO_WEBHOOK_MAX_ATTEMPTS",
                ..
            })
        ));
        assert!(
            Server::new(Arc::new(MemoryBroker::new()), auth())
                .with_stream_settings(StreamSettings::default())
                .and_then(|server| server.with_webhook_settings(WebhookSettings::default()))
                .is_ok()
        );
    }

    #[tokio::test]
    async fn work_settings_that_would_stop_the_timer_are_refused() {
        let _serial = serial().await;
        let auth = || {
            Auth::new(
                SecretString::from(TOKEN.to_owned()),
                "service:mansio".parse().unwrap(),
            )
        };
        let zero_tick = WorkSettings {
            tick: std::time::Duration::ZERO,
            ..WorkSettings::default()
        };
        let refused = Server::new(Arc::new(MemoryBroker::new()), auth())
            .with_work_settings(zero_tick)
            .err();
        assert!(matches!(
            refused,
            Some(SettingsError::Invalid {
                name: "MANSIO_TICK_MILLIS",
                ..
            })
        ));
        let fine = Server::new(Arc::new(MemoryBroker::new()), auth())
            .with_work_settings(WorkSettings::default());
        assert!(fine.is_ok());
    }

    #[tokio::test]
    async fn the_timer_of_an_engine_with_a_zero_tick_does_not_panic() {
        let _serial = serial().await;
        let engine = Arc::new(Engine::new(
            Arc::new(MemoryBroker::new()),
            Arc::new(NoSink),
            Arc::new(SystemClock),
            WorkSettings {
                tick: std::time::Duration::ZERO,
                ..WorkSettings::default()
            },
            10,
        ));
        let timer = tokio::spawn(engine.run());
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(!timer.is_finished(), "the timer is still running");
        timer.abort();
    }

    #[tokio::test]
    async fn a_client_chosen_id_is_kept() {
        let _serial = serial().await;
        let id = "0192f1c2-7d3e-7a4b-8c5d-6e7f8091a2b3";
        let body =
            format!(r#"{{"id":"{id}","source":"s","type":"t","time":"2026-10-26T12:00:00Z"}}"#);
        let (status, response) = send(&router(), Method::POST, URI, Some(TOKEN), &body).await;
        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(response["envelope"]["id"], id);
        assert_eq!(response["envelope"]["time"], "2026-10-26T12:00:00Z");
    }

    /// A sink that notes what it was given and answers as told.
    struct ScriptedSink {
        seen: std::sync::Mutex<Vec<String>>,
        answer: Result<Option<mansio_core::Record>, ()>,
    }

    #[async_trait::async_trait]
    impl Sink for ScriptedSink {
        async fn record(
            &self,
            envelope: &Envelope,
        ) -> Result<Option<mansio_core::Record>, mansio_core::SinkError> {
            self.seen.lock().unwrap().push(envelope.topic.to_string());
            self.answer
                .clone()
                .map_err(|()| mansio_core::SinkError::Failed("disk full".to_owned()))
        }
    }

    fn router_with(sink: Arc<ScriptedSink>) -> Router {
        let auth = Auth::new(
            SecretString::from(TOKEN.to_owned()),
            "service:mansio".parse().unwrap(),
        );
        Server::new(Arc::new(MemoryBroker::new()), auth)
            .with_sink(sink)
            .router()
    }

    #[tokio::test]
    async fn durable_publishes_pass_through_the_sink_and_take_its_record() {
        let _serial = serial().await;
        let record = mansio_core::Record {
            id: "rec-1".parse().unwrap(),
            prev_hash: "a".repeat(64).parse().unwrap(),
            event_hash: "b".repeat(64).parse().unwrap(),
        };
        let sink = Arc::new(ScriptedSink {
            seen: Default::default(),
            answer: Ok(Some(record.clone())),
        });
        let router = router_with(sink.clone());

        let (status, body) = send(&router, Method::POST, URI, Some(TOKEN), MINIMAL).await;
        assert_eq!(status, StatusCode::CREATED);
        let published: Published = serde_json::from_value(body).unwrap();
        assert_eq!(published.envelope.record, Some(record));

        // Presence is ephemeral and never reaches the sink.
        let presence = "/v1/tenants/acme/topics/presence/messages";
        let (status, _) = send(&router, Method::POST, presence, Some(TOKEN), MINIMAL).await;
        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(*sink.seen.lock().unwrap(), ["facts.build"]);
    }

    #[tokio::test]
    async fn a_failing_sink_stops_the_publish() {
        let _serial = serial().await;
        let sink = Arc::new(ScriptedSink {
            seen: Default::default(),
            answer: Err(()),
        });
        let router = router_with(sink);
        let (status, body) = send(&router, Method::POST, URI, Some(TOKEN), MINIMAL).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(error_code(&body), "unavailable");

        let (_, body) = send(&router, Method::GET, URI, Some(TOKEN), "").await;
        assert_eq!(body, json!({"messages": []}));
    }

    /// A broker over [`MemoryBroker`] whose publish answers as told.
    struct ScriptedBroker {
        inner: MemoryBroker,
        publish: fn() -> Result<Option<u64>, mansio_core::BrokerError>,
    }

    #[async_trait::async_trait]
    impl Broker for ScriptedBroker {
        async fn tenants(&self) -> Result<Vec<TenantId>, mansio_core::BrokerError> {
            self.inner.tenants().await
        }

        async fn topics(&self, tenant: &TenantId) -> Result<Vec<Topic>, mansio_core::BrokerError> {
            self.inner.topics(tenant).await
        }

        async fn ensure_tenant(&self, tenant: &TenantId) -> Result<(), mansio_core::BrokerError> {
            self.inner.ensure_tenant(tenant).await
        }

        async fn ensure_topic(
            &self,
            tenant: &TenantId,
            topic: &Topic,
        ) -> Result<(), mansio_core::BrokerError> {
            self.inner.ensure_topic(tenant, topic).await
        }

        async fn publish(
            &self,
            _caller: &mansio_core::Caller<'_>,
            _envelope: &Envelope,
        ) -> Result<Option<u64>, mansio_core::BrokerError> {
            (self.publish)()
        }

        async fn poll(
            &self,
            caller: &mansio_core::Caller<'_>,
            tenant: &TenantId,
            topic: &Topic,
            offset: u64,
            max: u32,
        ) -> Result<Vec<mansio_core::Stored>, mansio_core::BrokerError> {
            self.inner.poll(caller, tenant, topic, offset, max).await
        }
    }

    fn router_over(publish: fn() -> Result<Option<u64>, mansio_core::BrokerError>) -> Router {
        let auth = Auth::new(
            SecretString::from(TOKEN.to_owned()),
            "service:mansio".parse().unwrap(),
        );
        let broker = ScriptedBroker {
            inner: MemoryBroker::new(),
            publish,
        };
        Server::new(Arc::new(broker), auth).router()
    }

    #[tokio::test]
    async fn a_stored_message_without_an_offset_is_still_a_201() {
        let _serial = serial().await;
        let router = router_over(|| Ok(None));
        let (status, body) = send(&router, Method::POST, URI, Some(TOKEN), MINIMAL).await;
        assert_eq!(status, StatusCode::CREATED);
        assert!(body.get("offset").is_none(), "{body}");
        let published: Published = serde_json::from_value(body).unwrap();
        assert_eq!(published.offset, None);
        assert_eq!(published.envelope.tenant.as_str(), "acme");
    }

    #[tokio::test]
    async fn a_refusal_by_the_broker_is_a_502_and_is_logged_with_where_and_why() {
        let (logs, _guard) = Logs::capture().await;
        let router = router_over(|| Err(mansio_core::BrokerError::Rejected("no room".to_owned())));
        let (status, body) = send(&router, Method::POST, URI, Some(TOKEN), MINIMAL).await;
        assert_eq!(status, StatusCode::BAD_GATEWAY);
        assert_eq!(error_code(&body), "broker_refused");
        let logged = logs.text();
        for expected in [
            "WARN",
            "tenant=acme",
            "topic=facts.build",
            "status=502",
            "no room",
        ] {
            assert!(logged.contains(expected), "{expected} is not in {logged}");
        }
    }

    #[tokio::test]
    async fn a_refusal_by_the_brokers_permissions_is_a_403_and_a_bad_credential_a_401() {
        let (logs, _guard) = Logs::capture().await;
        let router = router_over(|| {
            Err(mansio_core::BrokerError::Forbidden(
                "the credential may not send to facts.build".to_owned(),
            ))
        });
        let (status, body) = send(&router, Method::POST, URI, Some(TOKEN), MINIMAL).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(error_code(&body), "forbidden");

        let router = router_over(|| {
            Err(mansio_core::BrokerError::Unauthenticated(
                "revoked".to_owned(),
            ))
        });
        let (status, body) = send(&router, Method::POST, URI, Some(TOKEN), MINIMAL).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert_eq!(error_code(&body), "unauthorized");
        assert!(!logs.text().contains("WARN"), "a refusal is not a failure");
    }

    #[tokio::test]
    async fn an_unavailable_broker_is_a_503_and_is_logged() {
        let (logs, _guard) = Logs::capture().await;
        let router = router_over(|| {
            Err(mansio_core::BrokerError::Unavailable(
                "no answer".to_owned(),
            ))
        });
        let (status, _) = send(&router, Method::POST, URI, Some(TOKEN), MINIMAL).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        let logged = logs.text();
        for expected in ["WARN", "status=503", "no answer"] {
            assert!(logged.contains(expected), "{expected} is not in {logged}");
        }
    }

    #[tokio::test]
    async fn a_failing_sink_is_logged_without_the_envelope() {
        let (logs, _guard) = Logs::capture().await;
        let sink = Arc::new(ScriptedSink {
            seen: Default::default(),
            answer: Err(()),
        });
        let router = router_with(sink);
        let body = r#"{"source":"s","type":"t","data":"private-payload"}"#;
        let (status, _) = send(&router, Method::POST, URI, Some(TOKEN), body).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        let logged = logs.text();
        for expected in ["WARN", "tenant=acme", "topic=facts.build", "disk full"] {
            assert!(logged.contains(expected), "{expected} is not in {logged}");
        }
        assert!(!logged.contains("private-payload"), "{logged}");
    }

    #[tokio::test]
    async fn a_registry_that_cannot_be_loaded_is_logged_with_its_cause_and_healthz_says_so() {
        let (logs, _guard) = Logs::capture().await;
        let broker = Arc::new(MemoryBroker::new());
        broker
            .system_append(SystemLog::Principals, b"not a record")
            .await
            .unwrap();
        let clock = Arc::new(crate::clock::manual::ManualClock::new(1_792_000_000_000));
        let router = Server::new(
            broker,
            Auth::new(
                SecretString::from(TOKEN.to_owned()),
                "service:mansio".parse().unwrap(),
            ),
        )
        .with_clock(clock.clone())
        .with_credential_settings(CredentialSettings {
            agent_ttl: std::time::Duration::from_secs(60),
            recheck: std::time::Duration::from_secs(30),
            sweep: std::time::Duration::from_secs(10),
            follow: std::time::Duration::from_millis(1000),
            last_seen_record: std::time::Duration::from_secs(600),
            last_seen_retention: std::time::Duration::from_secs(30 * 86_400),
        })
        .router();

        // The server is up and says it is not well, in a status a health
        // check fails on. It does not say why: it answers anyone.
        let (status, body) = send(&router, Method::GET, "/healthz", None, "").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body["status"], "degraded");
        assert_eq!(body["credentials"], "unavailable");
        assert!(!body.to_string().contains("offset"), "{body}");

        // A credential is refused with a 503, not a 401, however many times it
        // is shown. The bootstrap token is not a credential and still works.
        for _ in 0..3 {
            let (status, body) = send(&router, Method::GET, URI, Some("a-credential"), "").await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(error_code(&body), "unavailable");
        }
        let (status, _) = send(&router, Method::POST, URI, Some(TOKEN), MINIMAL).await;
        assert_eq!(status, StatusCode::CREATED);

        // One line at error, with the cause, for all of that.
        let logged = logs.text();
        let lines = |text: &str| text.matches("could not be loaded").count();
        assert_eq!(lines(&logged), 1, "{logged}");
        for expected in ["ERROR", "offset 0", "retry_seconds=30"] {
            assert!(logged.contains(expected), "{expected} is not in {logged}");
        }

        // Once the interval has passed the next request tries, and says so.
        clock.advance(std::time::Duration::from_secs(30));
        let (status, _) = send(&router, Method::GET, "/healthz", None, "").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(lines(&logs.text()), 2, "{}", logs.text());
    }

    #[tokio::test]
    async fn a_registry_of_webhooks_that_cannot_be_loaded_is_logged_once_and_healthz_says_so() {
        let (logs, _guard) = Logs::capture().await;
        let broker = Arc::new(MemoryBroker::new());
        // A deletion written by a newer version: skipping it would revive the
        // webhook it deleted.
        broker
            .system_append(
                SystemLog::Webhooks,
                br#"{"op":"deleted","v":2,"id":"0192f1c2-7d3e-7a4b-8c5d-6e7f8091a2b3","at":"2026-10-26T12:00:00Z"}"#,
            )
            .await
            .unwrap();
        let clock = Arc::new(crate::clock::manual::ManualClock::new(1_792_000_000_000));
        let router = Server::new(
            broker,
            Auth::new(
                SecretString::from(TOKEN.to_owned()),
                "service:mansio".parse().unwrap(),
            ),
        )
        .with_clock(clock.clone())
        .router();

        // Up, and not well, and only the webhooks are not: the principals
        // loaded, and a credential that is not one is a plain 401.
        let (status, body) = send(&router, Method::GET, "/healthz", None, "").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body["status"], "degraded");
        assert_eq!(body["webhooks"], "unavailable");
        assert!(body.get("credentials").is_none(), "{body}");
        assert!(!body.to_string().contains("offset"), "{body}");
        let (status, _) = send(&router, Method::GET, URI, Some("a-credential"), "").await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);

        // The admin API of webhooks says 503, whatever is asked, and the rest
        // of the server goes on.
        let hooks = [
            (Method::GET, "/v1/webhooks"),
            (Method::POST, "/v1/webhooks"),
            (
                Method::DELETE,
                "/v1/webhooks/0192f1c2-7d3e-7a4b-8c5d-6e7f8091a2b3",
            ),
        ];
        let create = r#"{"tenant":"acme","topic":"facts.build","url":"https://example.com/hook"}"#;
        for (method, uri) in hooks {
            let (status, body) = send(&router, method.clone(), uri, Some(TOKEN), create).await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{method} {uri}");
            assert_eq!(error_code(&body), "unavailable");
        }
        let (status, _) = send(&router, Method::POST, URI, Some(TOKEN), MINIMAL).await;
        assert_eq!(status, StatusCode::CREATED);

        // One line at error, with the cause, for all of that.
        let logged = logs.text();
        assert_eq!(
            logged.matches("webhooks could not be loaded").count(),
            1,
            "{logged}"
        );
        for expected in ["ERROR", "offset 0", "version 2"] {
            assert!(logged.contains(expected), "{expected} is not in {logged}");
        }
    }

    #[tokio::test]
    async fn healthz_names_every_registry_that_is_not_loaded() {
        let _serial = serial().await;
        let broker = Arc::new(MemoryBroker::new());
        broker
            .system_append(SystemLog::Principals, b"not a record")
            .await
            .unwrap();
        broker
            .system_append(SystemLog::Webhooks, b"not a record")
            .await
            .unwrap();
        let router = Server::new(
            broker,
            Auth::new(
                SecretString::from(TOKEN.to_owned()),
                "service:mansio".parse().unwrap(),
            ),
        )
        .router();
        let (status, body) = send(&router, Method::GET, "/healthz", None, "").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body["credentials"], "unavailable");
        assert_eq!(body["webhooks"], "unavailable");
    }

    #[tokio::test]
    async fn a_registry_that_loaded_leaves_healthz_ok() {
        let _serial = serial().await;
        let router = router();
        let (status, _) = send(&router, Method::GET, URI, Some("a-credential"), "").await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        let (status, body) = send(&router, Method::GET, "/healthz", None, "").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, json!({"status": "ok"}));
    }

    #[tokio::test]
    async fn a_missing_topic_is_a_404_and_is_not_logged_as_a_failure() {
        let (logs, _guard) = Logs::capture().await;
        let router = router_over(|| Err(mansio_core::BrokerError::NotFound("topic".to_owned())));
        let (status, _) = send(&router, Method::POST, URI, Some(TOKEN), MINIMAL).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert!(!logs.text().contains("WARN"), "{}", logs.text());
    }

    /// A credential for one tenant asking for another's, on every route that
    /// names a tenant, is refused before the engine is reached: no state is
    /// made for a tenant name a request merely carries.
    #[tokio::test]
    async fn a_credential_asking_for_another_tenant_makes_no_state_for_it() {
        let _serial = serial().await;
        let auth = Auth::new(
            SecretString::from(TOKEN.to_owned()),
            "service:mansio".parse().unwrap(),
        );
        let parts = Server::new(Arc::new(MemoryBroker::new()), auth).build();
        let body = serde_json::from_value(json!({
            "kind": "agent",
            "name": "worker",
            "tenant": "acme",
            "scopes": [
                {"topic": "facts.*", "verbs": ["publish", "subscribe"]},
                {"topic": "work.*", "verbs": ["publish", "claim"]},
                {"topic": "alerts", "verbs": ["publish", "ack"]},
            ],
        }))
        .unwrap();
        let issued = parts
            .credentials
            .create(&"service:mansio".parse().unwrap(), body)
            .await
            .unwrap();
        let token = issued.credential.expose().to_owned();
        let router = parts.router.clone();
        let tracked = || parts.engine.tracked_tenants();
        assert_eq!(tracked(), ["acme".parse::<TenantId>().unwrap()]);

        let lease = "0192f1c2-7d3e-7a4b-8c5d-6e7f8091a2b3";
        let alert = "0192f1c2-7d3e-7a4b-8c5d-6e7f8091a2b4";
        for tenant in ["other", "a-tenant-nobody-has-heard-of"] {
            let base = format!("/v1/tenants/{tenant}");
            let requests = [
                (
                    Method::POST,
                    format!("{base}/topics/facts.build/messages"),
                    MINIMAL.to_owned(),
                ),
                (
                    Method::GET,
                    format!("{base}/topics/facts.build/messages"),
                    String::new(),
                ),
                (
                    Method::POST,
                    format!("{base}/work/builds/items"),
                    MINIMAL.to_owned(),
                ),
                (
                    Method::POST,
                    format!("{base}/work/builds/pull"),
                    r#"{"consumer":"w"}"#.to_owned(),
                ),
                (
                    Method::POST,
                    format!("{base}/work/builds/items/i/extend"),
                    format!(r#"{{"lease_id":"{lease}","consumer":"w"}}"#),
                ),
                (
                    Method::POST,
                    format!("{base}/work/builds/items/i/ack"),
                    format!(r#"{{"lease_id":"{lease}","consumer":"w"}}"#),
                ),
                (
                    Method::POST,
                    format!("{base}/work/builds/items/i/fail"),
                    format!(r#"{{"lease_id":"{lease}","consumer":"w","reason":"x"}}"#),
                ),
                (
                    Method::POST,
                    format!("{base}/work/builds/items/i/release"),
                    format!(r#"{{"lease_id":"{lease}","consumer":"w","reason":"x"}}"#),
                ),
                (Method::POST, format!("{base}/alerts"), MINIMAL.to_owned()),
                (
                    Method::POST,
                    format!("{base}/alerts/{alert}/ack"),
                    String::new(),
                ),
            ];
            for (method, uri, body) in requests {
                let (status, response) =
                    send(&router, method.clone(), &uri, Some(&token), &body).await;
                assert_eq!(status, StatusCode::FORBIDDEN, "{method} {uri}: {response}");
            }
        }
        assert_eq!(
            tracked(),
            ["acme".parse::<TenantId>().unwrap()],
            "the refused requests made no state"
        );
    }

    async fn get_text(router: &Router, uri: &str, token: Option<&str>) -> (StatusCode, String) {
        let mut request = Request::builder().method(Method::GET).uri(uri);
        if let Some(token) = token {
            request = request.header(header::AUTHORIZATION, format!("Bearer {token}"));
        }
        let response = router
            .clone()
            .oneshot(request.body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        (status, String::from_utf8(bytes.to_vec()).unwrap())
    }

    #[tokio::test]
    async fn a_request_is_logged_with_its_route_tenant_status_and_principal_and_no_token() {
        let (logs, _guard) = Logs::capture().await;
        let router = router();
        let (status, _) = send(&router, Method::POST, URI, Some(TOKEN), MINIMAL).await;
        assert_eq!(status, StatusCode::CREATED);
        let (status, _) = send(&router, Method::GET, URI, None, "").await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        let (status, _) = send(&router, Method::GET, "/no/such/route/secret-id", None, "").await;
        assert_eq!(status, StatusCode::NOT_FOUND);

        let logged = logs.text();
        let lines: Vec<&str> = logged.lines().filter(|l| l.contains("request")).collect();
        assert_eq!(lines.len(), 3, "one line per request: {logged}");
        for expected in [
            "method=POST",
            "route=/v1/tenants/{tenant}/topics/{topic}/messages",
            "tenant=acme",
            "status=201",
            "duration_ms=",
            "principal_kind=service",
            "principal_name=mansio",
        ] {
            assert!(
                lines[0].contains(expected),
                "{expected} is not in {}",
                lines[0]
            );
        }
        for expected in ["status=401", "principal_kind=-", "principal_name=-"] {
            assert!(
                lines[1].contains(expected),
                "{expected} is not in {}",
                lines[1]
            );
        }
        // The path of a request no route matched holds ids; only the label shows.
        assert!(lines[2].contains("route=unmatched"), "{}", lines[2]);
        assert!(!logged.contains("secret-id"), "{logged}");
        assert!(!logged.contains(TOKEN), "{logged}");
    }

    #[tokio::test]
    async fn metrics_report_requests_publishes_and_the_queues_to_the_admin() {
        let _serial = serial().await;
        let router = router();
        let (status, _) = send(&router, Method::POST, URI, Some(TOKEN), MINIMAL).await;
        assert_eq!(status, StatusCode::CREATED);
        let (status, _) = send(&router, Method::GET, "/healthz", None, "").await;
        assert_eq!(status, StatusCode::OK);
        let item = r#"{"source":"s","type":"t"}"#;
        let (status, _) = send(
            &router,
            Method::POST,
            "/v1/tenants/acme/work/builds/items",
            Some(TOKEN),
            item,
        )
        .await;
        assert_eq!(status, StatusCode::CREATED);

        let (status, text) = get_text(&router, "/metrics", Some(TOKEN)).await;
        assert_eq!(status, StatusCode::OK);
        for expected in [
            "mansio_http_requests_total{method=\"POST\",route=\"/v1/tenants/{tenant}/topics/{topic}/messages\",status=\"201\"} 1",
            "mansio_http_requests_total{method=\"GET\",route=\"/healthz\",status=\"200\"} 1",
            "mansio_http_request_duration_seconds_count{method=\"GET\",route=\"/healthz\",status=\"200\"} 1",
            "mansio_published_messages_total{tenant=\"acme\",topic=\"facts.build\"} 1",
            "mansio_published_messages_total{tenant=\"acme\",topic=\"work.builds\"} 1",
            "mansio_queue_open_items{tenant=\"acme\",queue=\"builds\"} 1",
            "mansio_queue_active_leases{tenant=\"acme\",queue=\"builds\"} 0",
            "# TYPE mansio_queue_dead_letters_total counter",
        ] {
            assert!(text.contains(expected), "{expected} is not in {text}");
        }
        let (status, _) = get_text(&router, "/metrics", None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn only_the_admin_reads_the_metrics_and_they_can_be_turned_off() {
        let _serial = serial().await;
        let auth = || {
            Auth::new(
                SecretString::from(TOKEN.to_owned()),
                "service:mansio".parse().unwrap(),
            )
        };
        let parts = Server::new(Arc::new(MemoryBroker::new()), auth()).build();
        let body = serde_json::from_value(json!({
            "kind": "agent",
            "name": "worker",
            "tenant": "acme",
            "scopes": [{"topic": "facts.*", "verbs": ["publish"]}],
        }))
        .unwrap();
        let issued = parts
            .credentials
            .create(&"service:mansio".parse().unwrap(), body)
            .await
            .unwrap();
        let (status, _) =
            get_text(&parts.router, "/metrics", Some(issued.credential.expose())).await;
        assert_eq!(status, StatusCode::FORBIDDEN);

        let off = Server::new(Arc::new(MemoryBroker::new()), auth())
            .with_metrics(false)
            .router();
        let (status, _) = get_text(&off, "/metrics", Some(TOKEN)).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        let (status, _) = send(&off, Method::POST, URI, Some(TOKEN), MINIMAL).await;
        assert_eq!(status, StatusCode::CREATED);
    }
}
