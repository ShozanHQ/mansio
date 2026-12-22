//! The mansio HTTP server.
//!
//! A host application embeds it by building a [`Server`] over its own
//! [`Broker`](mansio_core::Broker) and [`Sink`](mansio_core::Sink) and
//! calling [`Server::serve`]. The `mansio-server` binary does that with the
//! settings in [`Settings`] and a JSON Lines [`FileSink`], or an
//! [`HttpSink`] that records at a receiver (docs/sink.md).
//!
//! Besides publishing and polling, the server runs the [`Engine`]: work items
//! with claim, lease, acknowledgement, retry with backoff and a dead topic,
//! and alerts with acknowledgement. Every transition is recorded in the sink
//! and published to `facts.work` or `facts.alert`.
//!
//! [`Webhooks`] deliver the envelopes of a topic, signed, to the addresses
//! the admin API registered, and `GET /v1/events` serves a topic as
//! server-sent events.
//!
//! [`Credentials`] issue and withdraw the credentials of principals, each a
//! user of the broker with permissions on its tenant's stream and the topics its
//! scopes cover, and say who a bearer token is. The admin API for them is in
//! the routes of [`Server`].

mod app;
mod auth;
mod clock;
mod consumers_api;
mod credentials;
mod cursors;
mod destination;
mod engine;
mod error;
mod events_api;
mod facts;
#[cfg(feature = "fuzzing")]
pub mod fuzz;
mod http_sink;
mod idempotency;
mod metrics;
mod ownership;
mod principals_api;
mod records;
mod recover;
mod registry;
mod request_log;
mod settings;
mod sink;
mod snapshot;
mod state;
mod stream_limits;
mod tail;
#[cfg(test)]
mod testing;
mod webhooks;
mod webhooks_api;
mod work_api;

pub use app::{AppState, Parts, Server};
pub use auth::{ADMIN_SUBJECT, Actor, Auth, Authenticated, Who};
pub use clock::{Clock, SystemClock};
pub use credentials::Credentials;
pub use cursors::Cursors;
pub use engine::{Engine, Holder};
pub use error::ApiError;
pub use http_sink::HttpSink;
pub use settings::{
    Backend, CredentialSettings, DEFAULT_LISTEN, DEFAULT_METRICS, DEFAULT_SINK_ALLOW_CLEARTEXT,
    DEFAULT_SINK_ANSWER_MAX_BYTES, DEFAULT_SINK_PATH, DEFAULT_SINK_SYNC,
    DEFAULT_SINK_TIMEOUT_MILLIS, DEFAULT_SNAPSHOT_DIR, DEFAULT_SNAPSHOT_INTERVAL_SECONDS,
    DEFAULT_TOKEN_PRINCIPAL, HttpSinkSettings, Limits, MAX_SINK_TIMEOUT_MILLIS, Settings,
    SettingsError, StreamSettings, WebhookSettings, WorkSettings, development_defaults,
    provision_development_defaults, retention_warning,
};
pub use sink::{FileSink, SinkOpenError};
pub use webhooks::Webhooks;
