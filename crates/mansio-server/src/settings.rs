//! The binary's settings, read from the environment.
//!
//! Every limit, interval and switch is a named variable with a default. The
//! README lists them. Values live outside the repository; configuration names
//! variables, never values.

use std::fmt::Display;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::str::FromStr;
use std::time::Duration;

use mansio_core::Principal;
use mansio_iggy::{
    DEFAULT_ADDRESS, DEFAULT_CONNECT_TIMEOUT, DEFAULT_LOCATE_WINDOW, DEFAULT_PRESENCE_RETENTION,
    DEFAULT_PRESENCE_SEGMENT_SIZE_BYTES, DEFAULT_SEEN_SEGMENT_SIZE_BYTES, DEFAULT_SESSION_CLIENTS,
    DEFAULT_SESSION_IDLE, DEFAULT_SIGNIN_TIMEOUT, DEFAULT_USERNAME, DurabilityPolicy, IggyConfig,
    ProvisionConfig, Retention, check_segment_size,
};
use secrecy::{ExposeSecret, SecretString};
use thiserror::Error;

/// Default listen address: loopback only. The container image listens on all
/// interfaces.
pub const DEFAULT_LISTEN: &str = "127.0.0.1:7070";
/// Default principal for the bearer token.
pub const DEFAULT_TOKEN_PRINCIPAL: &str = "service:mansio";
/// Default file for the JSON Lines sink.
pub const DEFAULT_SINK_PATH: &str = "mansio-sink.jsonl";
/// Whether the file sink syncs each record to disk by default.
pub const DEFAULT_SINK_SYNC: bool = true;
/// Default time the HTTP sink gives one request, connect included, in
/// milliseconds (`MANSIO_SINK_TIMEOUT_MILLIS`).
pub const DEFAULT_SINK_TIMEOUT_MILLIS: u64 = 5000;
/// The longest `MANSIO_SINK_TIMEOUT_MILLIS` may be.
pub const MAX_SINK_TIMEOUT_MILLIS: u64 = 600_000;
/// Default longest answer body the HTTP sink reads
/// (`MANSIO_SINK_ANSWER_MAX_BYTES`).
pub const DEFAULT_SINK_ANSWER_MAX_BYTES: usize = 4096;
/// Whether the HTTP sink may send plain HTTP beyond loopback by default
/// (`MANSIO_SINK_ALLOW_CLEARTEXT`).
pub const DEFAULT_SINK_ALLOW_CLEARTEXT: bool = false;
/// Whether `GET /metrics` is served and counted by default (`MANSIO_METRICS`).
pub const DEFAULT_METRICS: bool = true;

/// Whether the server is told another server shares its broker, so it refuses
/// to start with ownership off (`MANSIO_EXPECT_PEERS`).
pub const DEFAULT_EXPECT_PEERS: bool = false;
/// Default directory of the snapshots (`MANSIO_SNAPSHOT_DIR`).
pub const DEFAULT_SNAPSHOT_DIR: &str = "mansio-snapshots";
/// Default interval between snapshots, in seconds
/// (`MANSIO_SNAPSHOT_INTERVAL_SECONDS`).
pub const DEFAULT_SNAPSHOT_INTERVAL_SECONDS: u64 = 300;
/// Most Iggy clients one credential may keep (`MANSIO_IGGY_SESSION_CLIENTS`).
pub const MAX_SESSION_CLIENTS: usize = 64;

/// Limits on what the API accepts and returns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// Largest request body, in bytes (`MANSIO_MAX_BODY_BYTES`).
    pub max_body_bytes: usize,
    /// How many envelopes a poll returns when `count` is not given
    /// (`MANSIO_POLL_DEFAULT_COUNT`).
    pub poll_default_count: u32,
    /// The most a poll may ask for (`MANSIO_POLL_MAX_COUNT`).
    pub poll_max_count: u32,
    /// How many items a work list returns when `count` is not given
    /// (`MANSIO_WORK_LIST_DEFAULT_COUNT`).
    pub work_list_default_count: u32,
    /// The most a work list may ask for (`MANSIO_WORK_LIST_MAX_COUNT`).
    pub work_list_max_count: u32,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_body_bytes: 1024 * 1024,
            poll_default_count: 100,
            poll_max_count: 1000,
            work_list_default_count: 100,
            work_list_max_count: 1000,
        }
    }
}

/// The longest a lease, or the longest a lease may be extended to, can be set
/// to: ten years. A lease is an absolute time in the facts, and one far enough
/// away would pass the range of an RFC 3339 timestamp, which a restart could
/// not read back as it was.
pub const MAX_LEASE: Duration = Duration::from_secs(10 * 365 * 24 * 60 * 60);

/// The longest an idempotency window can be set to: ten years, so that a time
/// plus a window stays in range of a timestamp.
pub const MAX_IDEMPOTENCY_WINDOW: Duration = Duration::from_secs(10 * 365 * 24 * 60 * 60);

/// How the work and alert engine behaves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkSettings {
    /// How long a claim holds (`MANSIO_LEASE_SECONDS`).
    pub lease: Duration,
    /// The longest a lease may be extended to, counted from the claim
    /// (`MANSIO_LEASE_MAX_SECONDS`).
    pub lease_max: Duration,
    /// Attempts an item gets before it goes to `dead`
    /// (`MANSIO_MAX_ATTEMPTS`).
    pub max_attempts: u32,
    /// The wait after a first failure; it doubles with each attempt
    /// (`MANSIO_BACKOFF_BASE_SECONDS`).
    pub backoff_base: Duration,
    /// The longest wait (`MANSIO_BACKOFF_CAP_SECONDS`).
    pub backoff_cap: Duration,
    /// How long an alert may go unacknowledged before it is surfaced again,
    /// and again after each further interval
    /// (`MANSIO_ALERT_RESURFACE_SECONDS`).
    pub alert_resurface: Duration,
    /// How often the timer looks for expiries, republishes and alerts to
    /// surface (`MANSIO_TICK_MILLIS`).
    pub tick: Duration,
    /// How long a publish's idempotency key is remembered: a second publish
    /// to the same tenant and topic with the same key inside this window is
    /// answered with the first and publishes nothing
    /// (`MANSIO_IDEMPOTENCY_WINDOW_SECONDS`).
    pub idempotency_window: Duration,
    /// The most keys a tenant remembers; past it the one remembered longest
    /// ago is forgotten, even inside its window
    /// (`MANSIO_IDEMPOTENCY_MAX_KEYS`).
    pub idempotency_max_keys: usize,
    /// How often a recovery that keeps failing is logged, and the longest wait
    /// between its attempts, which back off from one tick to this
    /// (`MANSIO_RECOVERY_LOG_SECONDS`).
    pub recovery_log: Duration,
    /// How often the state of a tenant that has changed is written to a
    /// snapshot, which a start reads instead of replaying every topic from
    /// offset 0 (`MANSIO_SNAPSHOT_INTERVAL_SECONDS`). Zero turns snapshots
    /// off.
    pub snapshot_interval: Duration,
    /// How long a server may go without renewing a tenant before another
    /// server takes the tenant over (`MANSIO_OWNER_TTL_SECONDS`). Zero, the
    /// default, means no ownership: the server serves every tenant, and it
    /// must be the only one on its broker. Set it on every server that shares
    /// a broker.
    pub owner_ttl: Duration,
    /// How many times one attempt of an item may be released before a
    /// release counts as a fail (`MANSIO_RELEASE_MAX_IN_A_ROW`).
    pub release_max_in_a_row: u32,
    /// The longest wait a release may ask for; a longer one is capped here
    /// (`MANSIO_RELEASE_DELAY_MAX_SECONDS`).
    pub release_delay_max: Duration,
}

impl Default for WorkSettings {
    fn default() -> Self {
        Self {
            lease: Duration::from_secs(300),
            lease_max: Duration::from_secs(86_400),
            max_attempts: 5,
            backoff_base: Duration::from_secs(5),
            backoff_cap: Duration::from_secs(300),
            alert_resurface: Duration::from_secs(3600),
            tick: Duration::from_millis(500),
            idempotency_window: Duration::from_secs(86_400),
            idempotency_max_keys: 10_000,
            recovery_log: Duration::from_secs(60),
            snapshot_interval: Duration::from_secs(DEFAULT_SNAPSHOT_INTERVAL_SECONDS),
            owner_ttl: Duration::ZERO,
            release_max_in_a_row: 10,
            release_delay_max: Duration::from_secs(86_400),
        }
    }
}

impl WorkSettings {
    /// Check the settings fit together.
    ///
    /// # Errors
    ///
    /// Returns an error naming the variable that is out of range.
    pub fn validate(&self) -> Result<(), SettingsError> {
        let invalid = |name: &'static str, reason: &str| SettingsError::Invalid {
            name,
            reason: reason.to_owned(),
        };
        if self.lease < Duration::from_secs(1) {
            return Err(invalid("MANSIO_LEASE_SECONDS", "must be at least 1"));
        }
        if self.lease > MAX_LEASE {
            return Err(invalid(
                "MANSIO_LEASE_SECONDS",
                "must be at most 315360000 (ten years)",
            ));
        }
        if self.lease_max > MAX_LEASE {
            return Err(invalid(
                "MANSIO_LEASE_MAX_SECONDS",
                "must be at most 315360000 (ten years)",
            ));
        }
        if self.lease_max < self.lease {
            return Err(invalid(
                "MANSIO_LEASE_MAX_SECONDS",
                "must be at least MANSIO_LEASE_SECONDS",
            ));
        }
        if self.max_attempts == 0 {
            return Err(invalid("MANSIO_MAX_ATTEMPTS", "must be at least 1"));
        }
        if self.release_max_in_a_row == 0 {
            return Err(invalid("MANSIO_RELEASE_MAX_IN_A_ROW", "must be at least 1"));
        }
        if self.release_delay_max > MAX_LEASE {
            return Err(invalid(
                "MANSIO_RELEASE_DELAY_MAX_SECONDS",
                "must be at most 315360000 (ten years)",
            ));
        }
        if !self.owner_ttl.is_zero() && self.owner_ttl < Duration::from_secs(3) {
            return Err(invalid(
                "MANSIO_OWNER_TTL_SECONDS",
                "must be 0 (no ownership) or at least 3",
            ));
        }
        if self.backoff_base < Duration::from_secs(1) {
            return Err(invalid("MANSIO_BACKOFF_BASE_SECONDS", "must be at least 1"));
        }
        if self.backoff_cap < self.backoff_base {
            return Err(invalid(
                "MANSIO_BACKOFF_CAP_SECONDS",
                "must be at least MANSIO_BACKOFF_BASE_SECONDS",
            ));
        }
        if self.alert_resurface < Duration::from_secs(1) {
            return Err(invalid(
                "MANSIO_ALERT_RESURFACE_SECONDS",
                "must be at least 1",
            ));
        }
        if self.tick.is_zero() {
            return Err(invalid("MANSIO_TICK_MILLIS", "must be at least 1"));
        }
        if self.idempotency_window < Duration::from_secs(1) {
            return Err(invalid(
                "MANSIO_IDEMPOTENCY_WINDOW_SECONDS",
                "must be at least 1",
            ));
        }
        if self.idempotency_window > MAX_IDEMPOTENCY_WINDOW {
            return Err(invalid(
                "MANSIO_IDEMPOTENCY_WINDOW_SECONDS",
                "must be at most 315360000 (ten years)",
            ));
        }
        if self.idempotency_max_keys == 0 {
            return Err(invalid("MANSIO_IDEMPOTENCY_MAX_KEYS", "must be at least 1"));
        }
        if self.recovery_log < Duration::from_secs(1) {
            return Err(invalid("MANSIO_RECOVERY_LOG_SECONDS", "must be at least 1"));
        }
        Ok(())
    }
}

/// How credentials are issued and kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CredentialSettings {
    /// How long an agent credential lasts when the request does not say
    /// (`MANSIO_AGENT_CREDENTIAL_TTL_SECONDS`).
    pub agent_ttl: Duration,
    /// The longest a credential is trusted without asking the broker again
    /// (`MANSIO_CREDENTIAL_RECHECK_SECONDS`). A revocation or an expiry that
    /// happened out of this server's sight takes effect within it.
    pub recheck: Duration,
    /// How often expired principals are revoked
    /// (`MANSIO_CREDENTIAL_SWEEP_SECONDS`).
    pub sweep: Duration,
    /// The soonest the principals log is read again for a token the registry
    /// does not know (`MANSIO_CREDENTIAL_FOLLOW_MILLIS`).
    pub follow: Duration,
    /// How often a principal's last request is written to the `seen` log
    /// (`MANSIO_LAST_SEEN_RECORD_SECONDS`). The server shows it at once; the
    /// log, which another server and a restart read, is at most this far
    /// behind.
    pub last_seen_record: Duration,
    /// How long the `seen` log keeps a record
    /// (`MANSIO_LAST_SEEN_RETENTION_SECONDS`). A principal's last seen is
    /// written again once half of it has passed, so the log holds every
    /// principal's last seen and stays about this long.
    pub last_seen_retention: Duration,
}

impl Default for CredentialSettings {
    fn default() -> Self {
        Self {
            agent_ttl: Duration::from_secs(3600),
            recheck: Duration::from_secs(30),
            sweep: Duration::from_secs(60),
            follow: Duration::from_millis(1000),
            last_seen_record: Duration::from_secs(600),
            last_seen_retention: Duration::from_secs(30 * 86_400),
        }
    }
}

impl CredentialSettings {
    /// Check the settings are usable.
    ///
    /// # Errors
    ///
    /// Returns an error naming the variable that is out of range.
    pub fn validate(&self) -> Result<(), SettingsError> {
        let invalid = |name: &'static str| SettingsError::Invalid {
            name,
            reason: "must be at least 1".to_owned(),
        };
        let one = Duration::from_secs(1);
        if self.agent_ttl < one {
            return Err(invalid("MANSIO_AGENT_CREDENTIAL_TTL_SECONDS"));
        }
        if self.recheck < one {
            return Err(invalid("MANSIO_CREDENTIAL_RECHECK_SECONDS"));
        }
        if self.sweep < one {
            return Err(invalid("MANSIO_CREDENTIAL_SWEEP_SECONDS"));
        }
        if self.follow.is_zero() {
            return Err(invalid("MANSIO_CREDENTIAL_FOLLOW_MILLIS"));
        }
        if self.last_seen_record < one {
            return Err(invalid("MANSIO_LAST_SEEN_RECORD_SECONDS"));
        }
        // Written again at half the window, by a sweep that may come up to a
        // sweep late, and never sooner than the record interval.
        let shortest = self.last_seen_record.max(self.sweep).saturating_mul(4);
        if self.last_seen_retention < shortest {
            return Err(SettingsError::Invalid {
                name: "MANSIO_LAST_SEEN_RETENTION_SECONDS",
                reason: "must be at least four times MANSIO_LAST_SEEN_RECORD_SECONDS and MANSIO_CREDENTIAL_SWEEP_SECONDS".to_owned(),
            });
        }
        Ok(())
    }
}

/// How event streams and webhooks follow a topic.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamSettings {
    /// How often a stream or a webhook looks for new messages once it has
    /// caught up (`MANSIO_STREAM_POLL_MILLIS`).
    pub poll: Duration,
    /// How often an event stream that has nothing to send sends a comment,
    /// so that the connection is not taken for dead
    /// (`MANSIO_SSE_KEEPALIVE_SECONDS`).
    pub sse_keepalive: Duration,
    /// How long a shutdown waits, once it has ended every event stream, for
    /// the requests still being served to finish before the server stops
    /// anyway (`MANSIO_SHUTDOWN_GRACE_SECONDS`).
    pub shutdown_grace: Duration,
    /// The most event streams one credential may hold open; the next gets
    /// 429 (`MANSIO_SSE_MAX_PER_CREDENTIAL`).
    pub sse_max_per_credential: usize,
    /// The most event streams open on the server in all; the next gets 503
    /// (`MANSIO_SSE_MAX`).
    pub sse_max: usize,
}

impl Default for StreamSettings {
    fn default() -> Self {
        Self {
            poll: Duration::from_millis(500),
            sse_keepalive: Duration::from_secs(15),
            shutdown_grace: Duration::from_secs(10),
            sse_max_per_credential: 10,
            sse_max: 1000,
        }
    }
}

impl StreamSettings {
    /// Check the settings are usable.
    ///
    /// # Errors
    ///
    /// Returns an error naming the variable that is out of range.
    pub fn validate(&self) -> Result<(), SettingsError> {
        let invalid = |name: &'static str| SettingsError::Invalid {
            name,
            reason: "must be at least 1".to_owned(),
        };
        if self.poll.is_zero() {
            return Err(invalid("MANSIO_STREAM_POLL_MILLIS"));
        }
        if self.sse_keepalive < Duration::from_secs(1) {
            return Err(invalid("MANSIO_SSE_KEEPALIVE_SECONDS"));
        }
        if self.shutdown_grace < Duration::from_secs(1) {
            return Err(invalid("MANSIO_SHUTDOWN_GRACE_SECONDS"));
        }
        if self.sse_max_per_credential == 0 {
            return Err(invalid("MANSIO_SSE_MAX_PER_CREDENTIAL"));
        }
        if self.sse_max == 0 {
            return Err(invalid("MANSIO_SSE_MAX"));
        }
        Ok(())
    }
}

/// How webhooks deliver.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WebhookSettings {
    /// The wait after the first failed attempt at a delivery; it doubles with
    /// each attempt (`MANSIO_WEBHOOK_BACKOFF_BASE_SECONDS`).
    pub backoff_base: Duration,
    /// The longest wait (`MANSIO_WEBHOOK_BACKOFF_CAP_SECONDS`).
    pub backoff_cap: Duration,
    /// Attempts at one delivery before it is recorded as failed and the
    /// webhook moves on (`MANSIO_WEBHOOK_MAX_ATTEMPTS`).
    pub max_attempts: u32,
    /// How long one attempt may take (`MANSIO_WEBHOOK_TIMEOUT_SECONDS`).
    pub timeout: Duration,
    /// The longest address a webhook may have, in bytes
    /// (`MANSIO_WEBHOOK_URL_MAX_BYTES`).
    pub url_max_bytes: usize,
    /// Whether a delivery may go to a loopback, link-local or private
    /// address (`MANSIO_WEBHOOK_ALLOW_PRIVATE_DESTINATIONS`). Off by default:
    /// a webhook is a request the server makes on the admin's behalf, and an
    /// address that names an internal service is how it would be misused.
    pub allow_private_destinations: bool,
    /// How long after a rotation deliveries are signed with the old secret as
    /// well as the new (`MANSIO_WEBHOOK_ROTATION_GRACE_SECONDS`).
    pub rotation_grace: Duration,
}

impl Default for WebhookSettings {
    fn default() -> Self {
        Self {
            backoff_base: Duration::from_secs(5),
            backoff_cap: Duration::from_secs(300),
            max_attempts: 8,
            timeout: Duration::from_secs(10),
            url_max_bytes: 2048,
            allow_private_destinations: false,
            rotation_grace: Duration::from_secs(24 * 60 * 60),
        }
    }
}

impl WebhookSettings {
    /// Check the settings fit together.
    ///
    /// # Errors
    ///
    /// Returns an error naming the variable that is out of range.
    pub fn validate(&self) -> Result<(), SettingsError> {
        let invalid = |name: &'static str, reason: &str| SettingsError::Invalid {
            name,
            reason: reason.to_owned(),
        };
        let one = Duration::from_secs(1);
        if self.backoff_base < one {
            return Err(invalid(
                "MANSIO_WEBHOOK_BACKOFF_BASE_SECONDS",
                "must be at least 1",
            ));
        }
        if self.backoff_cap < self.backoff_base {
            return Err(invalid(
                "MANSIO_WEBHOOK_BACKOFF_CAP_SECONDS",
                "must be at least MANSIO_WEBHOOK_BACKOFF_BASE_SECONDS",
            ));
        }
        if self.max_attempts == 0 {
            return Err(invalid("MANSIO_WEBHOOK_MAX_ATTEMPTS", "must be at least 1"));
        }
        if self.timeout < one {
            return Err(invalid(
                "MANSIO_WEBHOOK_TIMEOUT_SECONDS",
                "must be at least 1",
            ));
        }
        if self.url_max_bytes == 0 {
            return Err(invalid(
                "MANSIO_WEBHOOK_URL_MAX_BYTES",
                "must be at least 1",
            ));
        }
        // The end of a grace is written as an RFC 3339 time (year 9999 at the
        // latest), so a grace of a century is the most that can be kept.
        if self.rotation_grace > Duration::from_secs(100 * 365 * 24 * 60 * 60) {
            return Err(invalid(
                "MANSIO_WEBHOOK_ROTATION_GRACE_SECONDS",
                "must be at most 3153600000 (100 years)",
            ));
        }
        Ok(())
    }
}

/// Which broker to run on (`MANSIO_BROKER`), with what it needs.
#[derive(Debug)]
#[expect(
    clippy::large_enum_variant,
    reason = "one value is built at startup; boxing would change a public field"
)]
pub enum Backend {
    /// Apache Iggy.
    Iggy(IggyConfig),
    /// In memory, forgotten on exit.
    Memory,
}

impl Backend {
    /// The name `MANSIO_BROKER` gives it.
    #[must_use]
    pub fn name(&self) -> &'static str {
        match self {
            Backend::Iggy(_) => "iggy",
            Backend::Memory => "memory",
        }
    }
}

/// A setting that is missing or wrong.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum SettingsError {
    /// A required variable is not set.
    #[error("{name} must be set")]
    Missing {
        /// The variable.
        name: &'static str,
    },
    /// A variable has a value that cannot be used. Secrets are never parsed,
    /// so they never appear here.
    #[error("{name} is not valid: {reason}")]
    Invalid {
        /// The variable.
        name: &'static str,
        /// What is wrong with it.
        reason: String,
    },
}

/// What is wrong with a `facts` retention shorter than that of `work`, or
/// `None` if nothing is.
///
/// The engine rebuilds a work item from its message on `work.<queue>` and the
/// transitions recorded on `facts.work`. When Iggy has deleted the facts of an
/// item and kept its message, a rebuild finds an item nobody has touched and
/// offers it again, though it was finished; a snapshot reads the facts after
/// its offsets and can do nothing for the ones that are gone.
#[must_use]
pub fn retention_warning(retention: &Retention) -> Option<String> {
    let facts = retention.facts?;
    match retention.work {
        Some(work) if facts >= work => None,
        work => Some(format!(
            "MANSIO_RETENTION_FACTS_SECONDS ({}) is shorter than MANSIO_RETENTION_WORK_SECONDS ({}), so facts.work can lose the transitions of an item whose message work.<queue> still holds; \
             a start then offers a finished item again. Keep facts at least as long as work",
            facts.as_secs(),
            work.map_or_else(|| "forever".to_owned(), |work| work.as_secs().to_string()),
        )),
    }
}

/// The token `compose.yaml` ships for `MANSIO_TOKEN`.
const DEVELOPMENT_TOKEN: &str = "mansio-dev-token";
/// The password `compose.yaml` ships for `MANSIO_IGGY_PASSWORD`.
const DEVELOPMENT_IGGY_PASSWORD: &str = "mansio-dev-admin";
/// The password `compose.yaml` ships for `IGGY_ROOT_PASSWORD`.
const DEVELOPMENT_ROOT_PASSWORD: &str = "iggy";

fn development_default_warning(name: &str) -> String {
    format!(
        "{name} is the development default from compose.yaml, which is public; \
         set it before the server is reachable from another machine"
    )
}

/// One warning for each of `MANSIO_TOKEN` and `MANSIO_IGGY_PASSWORD` that is
/// the development default from `compose.yaml`. The text names the setting,
/// never the value.
#[must_use]
pub fn development_defaults(settings: &Settings) -> Vec<String> {
    let mut warnings = Vec::new();
    if settings.token.expose_secret() == DEVELOPMENT_TOKEN {
        warnings.push(development_default_warning("MANSIO_TOKEN"));
    }
    if let Backend::Iggy(iggy) = &settings.broker
        && iggy.password.expose_secret() == DEVELOPMENT_IGGY_PASSWORD
    {
        warnings.push(development_default_warning("MANSIO_IGGY_PASSWORD"));
    }
    warnings
}

/// One warning if `IGGY_ROOT_PASSWORD` is the development default from
/// `compose.yaml`. The text names the setting, never the value.
#[must_use]
pub fn provision_development_defaults(config: &ProvisionConfig) -> Vec<String> {
    let mut warnings = Vec::new();
    if config.root_password.expose_secret() == DEVELOPMENT_ROOT_PASSWORD {
        warnings.push(development_default_warning("IGGY_ROOT_PASSWORD"));
    }
    warnings
}

/// The HTTP sink: where each envelope is recorded before it is published
/// (docs/sink.md).
#[derive(Debug, Clone)]
pub struct HttpSinkSettings {
    /// The receiver (`MANSIO_SINK_URL`): plain `http://`, with no user
    /// information, to a loopback host unless cleartext is allowed.
    pub url: reqwest::Url,
    /// The file the token was read from (`MANSIO_SINK_TOKEN_FILE`).
    pub token_file: PathBuf,
    /// The bearer token, read once from the file, trailing whitespace removed.
    pub token: SecretString,
    /// The whole request, connect included (`MANSIO_SINK_TIMEOUT_MILLIS`).
    pub timeout: Duration,
    /// The longest answer body read (`MANSIO_SINK_ANSWER_MAX_BYTES`).
    pub answer_max_bytes: usize,
    /// Whether plain HTTP may go beyond loopback
    /// (`MANSIO_SINK_ALLOW_CLEARTEXT`).
    pub allow_cleartext: bool,
}

/// Whether a URL's host is loopback: an address in 127.0.0.0/8, `::1`, or
/// `localhost`.
fn is_loopback(url: &reqwest::Url) -> bool {
    url.host_str().is_some_and(|host| {
        let host = host.trim_start_matches('[').trim_end_matches(']');
        host.eq_ignore_ascii_case("localhost")
            || host
                .parse::<std::net::IpAddr>()
                .is_ok_and(|ip| ip.is_loopback())
    })
}

/// Everything the binary is configured with.
#[derive(Debug)]
pub struct Settings {
    /// Where to listen (`MANSIO_LISTEN`).
    pub listen: SocketAddr,
    /// Which broker (`MANSIO_BROKER`).
    pub broker: Backend,
    /// The bearer token clients present (`MANSIO_TOKEN`).
    pub token: SecretString,
    /// Who the token stands for (`MANSIO_TOKEN_PRINCIPAL`).
    pub token_principal: Principal,
    /// The JSON Lines sink file (`MANSIO_SINK_PATH`); `None` records nothing.
    pub sink_path: Option<PathBuf>,
    /// Whether the sink syncs each record to disk before the publish goes on
    /// (`MANSIO_SINK_SYNC`, default `true`). Turn it off for development only.
    pub sink_sync: bool,
    /// The HTTP sink (`MANSIO_SINK_URL` and the settings beside it); when it
    /// is set, `sink_path` is `None`.
    pub http_sink: Option<HttpSinkSettings>,
    /// Whether `GET /metrics` is served and what it reports is counted
    /// (`MANSIO_METRICS`, default `true`).
    pub metrics: bool,
    /// Whether another server shares this broker (`MANSIO_EXPECT_PEERS`,
    /// default `false`). With it `true` and `MANSIO_OWNER_TTL_SECONDS` zero,
    /// the server refuses to start. Read at start only.
    pub expect_peers: bool,
    /// The directory of the snapshots of each tenant's state
    /// (`MANSIO_SNAPSHOT_DIR`); `None` keeps none, and every start replays
    /// every topic from offset 0.
    pub snapshot_dir: Option<PathBuf>,
    /// API limits.
    pub limits: Limits,
    /// The work and alert engine.
    pub work: WorkSettings,
    /// Credentials.
    pub credentials: CredentialSettings,
    /// Event streams.
    pub stream: StreamSettings,
    /// Webhook delivery.
    pub webhooks: WebhookSettings,
}

impl Settings {
    /// Read the settings from the process environment.
    ///
    /// # Errors
    ///
    /// Returns an error naming the first variable that is missing or wrong.
    pub fn from_env() -> Result<Self, SettingsError> {
        Self::from_lookup(|name| std::env::var(name).ok())
    }

    /// Read the settings through `lookup`, which returns the value of a
    /// variable if it is set. An empty value counts as not set, except for
    /// `MANSIO_SINK_PATH`, where it turns the sink off.
    ///
    /// # Errors
    ///
    /// Returns an error naming the first variable that is missing or wrong.
    pub fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Result<Self, SettingsError> {
        let env = Env(lookup);
        let defaults = Limits::default();
        let limits = Limits {
            max_body_bytes: env.parse("MANSIO_MAX_BODY_BYTES", defaults.max_body_bytes)?,
            poll_default_count: env
                .parse("MANSIO_POLL_DEFAULT_COUNT", defaults.poll_default_count)?,
            poll_max_count: env.parse("MANSIO_POLL_MAX_COUNT", defaults.poll_max_count)?,
            work_list_default_count: env.parse(
                "MANSIO_WORK_LIST_DEFAULT_COUNT",
                defaults.work_list_default_count,
            )?,
            work_list_max_count: env
                .parse("MANSIO_WORK_LIST_MAX_COUNT", defaults.work_list_max_count)?,
        };
        if limits.poll_default_count == 0 || limits.poll_default_count > limits.poll_max_count {
            return Err(SettingsError::Invalid {
                name: "MANSIO_POLL_DEFAULT_COUNT",
                reason: "must be at least 1 and at most MANSIO_POLL_MAX_COUNT".to_owned(),
            });
        }
        if limits.work_list_default_count == 0
            || limits.work_list_default_count > limits.work_list_max_count
        {
            return Err(SettingsError::Invalid {
                name: "MANSIO_WORK_LIST_DEFAULT_COUNT",
                reason: "must be at least 1 and at most MANSIO_WORK_LIST_MAX_COUNT".to_owned(),
            });
        }

        let work_defaults = WorkSettings::default();
        let work = WorkSettings {
            lease: env.seconds("MANSIO_LEASE_SECONDS", work_defaults.lease)?,
            lease_max: env.seconds("MANSIO_LEASE_MAX_SECONDS", work_defaults.lease_max)?,
            max_attempts: env.parse("MANSIO_MAX_ATTEMPTS", work_defaults.max_attempts)?,
            backoff_base: env.seconds("MANSIO_BACKOFF_BASE_SECONDS", work_defaults.backoff_base)?,
            backoff_cap: env.seconds("MANSIO_BACKOFF_CAP_SECONDS", work_defaults.backoff_cap)?,
            alert_resurface: env.seconds(
                "MANSIO_ALERT_RESURFACE_SECONDS",
                work_defaults.alert_resurface,
            )?,
            tick: Duration::from_millis(env.parse(
                "MANSIO_TICK_MILLIS",
                u64::try_from(work_defaults.tick.as_millis()).unwrap_or(u64::MAX),
            )?),
            idempotency_window: env.seconds(
                "MANSIO_IDEMPOTENCY_WINDOW_SECONDS",
                work_defaults.idempotency_window,
            )?,
            idempotency_max_keys: env.parse(
                "MANSIO_IDEMPOTENCY_MAX_KEYS",
                work_defaults.idempotency_max_keys,
            )?,
            recovery_log: env.seconds("MANSIO_RECOVERY_LOG_SECONDS", work_defaults.recovery_log)?,
            snapshot_interval: env.seconds(
                "MANSIO_SNAPSHOT_INTERVAL_SECONDS",
                work_defaults.snapshot_interval,
            )?,
            owner_ttl: env.seconds("MANSIO_OWNER_TTL_SECONDS", work_defaults.owner_ttl)?,
            release_max_in_a_row: env.parse(
                "MANSIO_RELEASE_MAX_IN_A_ROW",
                work_defaults.release_max_in_a_row,
            )?,
            release_delay_max: env.seconds(
                "MANSIO_RELEASE_DELAY_MAX_SECONDS",
                work_defaults.release_delay_max,
            )?,
        };
        work.validate()?;
        let expect_peers = env.parse("MANSIO_EXPECT_PEERS", DEFAULT_EXPECT_PEERS)?;
        if expect_peers && work.owner_ttl.is_zero() {
            return Err(SettingsError::Invalid {
                name: "MANSIO_EXPECT_PEERS",
                reason: "true needs MANSIO_OWNER_TTL_SECONDS set, to the same value (3 or \
                         more) on every server, or two servers could lease the same item"
                    .to_owned(),
            });
        }

        let credential_defaults = CredentialSettings::default();
        let credentials = CredentialSettings {
            agent_ttl: env.seconds(
                "MANSIO_AGENT_CREDENTIAL_TTL_SECONDS",
                credential_defaults.agent_ttl,
            )?,
            recheck: env.seconds(
                "MANSIO_CREDENTIAL_RECHECK_SECONDS",
                credential_defaults.recheck,
            )?,
            sweep: env.seconds("MANSIO_CREDENTIAL_SWEEP_SECONDS", credential_defaults.sweep)?,
            follow: Duration::from_millis(env.parse(
                "MANSIO_CREDENTIAL_FOLLOW_MILLIS",
                u64::try_from(credential_defaults.follow.as_millis()).unwrap_or(u64::MAX),
            )?),
            last_seen_record: env.seconds(
                "MANSIO_LAST_SEEN_RECORD_SECONDS",
                credential_defaults.last_seen_record,
            )?,
            last_seen_retention: env.seconds(
                "MANSIO_LAST_SEEN_RETENTION_SECONDS",
                credential_defaults.last_seen_retention,
            )?,
        };
        credentials.validate()?;

        let stream_defaults = StreamSettings::default();
        let stream = StreamSettings {
            poll: Duration::from_millis(env.parse(
                "MANSIO_STREAM_POLL_MILLIS",
                u64::try_from(stream_defaults.poll.as_millis()).unwrap_or(u64::MAX),
            )?),
            sse_keepalive: env.seconds(
                "MANSIO_SSE_KEEPALIVE_SECONDS",
                stream_defaults.sse_keepalive,
            )?,
            shutdown_grace: env.seconds(
                "MANSIO_SHUTDOWN_GRACE_SECONDS",
                stream_defaults.shutdown_grace,
            )?,
            sse_max_per_credential: env.parse(
                "MANSIO_SSE_MAX_PER_CREDENTIAL",
                stream_defaults.sse_max_per_credential,
            )?,
            sse_max: env.parse("MANSIO_SSE_MAX", stream_defaults.sse_max)?,
        };
        stream.validate()?;

        let webhook_defaults = WebhookSettings::default();
        let webhooks = WebhookSettings {
            backoff_base: env.seconds(
                "MANSIO_WEBHOOK_BACKOFF_BASE_SECONDS",
                webhook_defaults.backoff_base,
            )?,
            backoff_cap: env.seconds(
                "MANSIO_WEBHOOK_BACKOFF_CAP_SECONDS",
                webhook_defaults.backoff_cap,
            )?,
            max_attempts: env
                .parse("MANSIO_WEBHOOK_MAX_ATTEMPTS", webhook_defaults.max_attempts)?,
            timeout: env.seconds("MANSIO_WEBHOOK_TIMEOUT_SECONDS", webhook_defaults.timeout)?,
            url_max_bytes: env.parse(
                "MANSIO_WEBHOOK_URL_MAX_BYTES",
                webhook_defaults.url_max_bytes,
            )?,
            allow_private_destinations: env.parse(
                "MANSIO_WEBHOOK_ALLOW_PRIVATE_DESTINATIONS",
                webhook_defaults.allow_private_destinations,
            )?,
            rotation_grace: env.seconds(
                "MANSIO_WEBHOOK_ROTATION_GRACE_SECONDS",
                webhook_defaults.rotation_grace,
            )?,
        };
        webhooks.validate()?;

        let broker = match env.string("MANSIO_BROKER", "iggy").as_str() {
            "iggy" => Backend::Iggy(Self::iggy_config(
                &env,
                work.idempotency_window,
                credentials.last_seen_retention,
            )?),
            "memory" => Backend::Memory,
            _ => {
                return Err(SettingsError::Invalid {
                    name: "MANSIO_BROKER",
                    reason: "must be iggy or memory".to_owned(),
                });
            }
        };

        let http_sink = Self::http_sink(&env)?;
        let sink_path = match (env.raw("MANSIO_SINK_PATH"), &http_sink) {
            (Some(path), _) if path.is_empty() => None,
            (Some(_), Some(_)) => {
                return Err(SettingsError::Invalid {
                    name: "MANSIO_SINK_URL",
                    reason: "is set together with MANSIO_SINK_PATH; one sink at a time, so set \
                             MANSIO_SINK_PATH empty to use the HTTP sink"
                        .to_owned(),
                });
            }
            (None, Some(_)) => None,
            (None, None) => Some(PathBuf::from(DEFAULT_SINK_PATH)),
            (Some(path), None) => Some(PathBuf::from(path)),
        };

        Ok(Self {
            listen: env.parse("MANSIO_LISTEN", DEFAULT_LISTEN)?,
            broker,
            token: env.required_secret("MANSIO_TOKEN")?,
            token_principal: env.parse("MANSIO_TOKEN_PRINCIPAL", DEFAULT_TOKEN_PRINCIPAL)?,
            sink_path,
            sink_sync: env.parse("MANSIO_SINK_SYNC", DEFAULT_SINK_SYNC)?,
            http_sink,
            metrics: env.parse("MANSIO_METRICS", DEFAULT_METRICS)?,
            expect_peers,
            snapshot_dir: match env.raw("MANSIO_SNAPSHOT_DIR") {
                None => Some(PathBuf::from(DEFAULT_SNAPSHOT_DIR)),
                Some(dir) if dir.is_empty() => None,
                Some(dir) => Some(PathBuf::from(dir)),
            },
            limits,
            work,
            credentials,
            stream,
            webhooks,
        })
    }

    /// The HTTP sink, if `MANSIO_SINK_URL` is set. The token file is read
    /// here, once; an error names the file and never what it holds.
    fn http_sink<F: Fn(&str) -> Option<String>>(
        env: &Env<F>,
    ) -> Result<Option<HttpSinkSettings>, SettingsError> {
        let Some(text) = env.set("MANSIO_SINK_URL") else {
            return Ok(None);
        };
        let invalid = |name: &'static str, reason: String| SettingsError::Invalid { name, reason };
        let url: reqwest::Url = text
            .parse()
            .map_err(|e| invalid("MANSIO_SINK_URL", format!("is not a URL: {e}")))?;
        match url.scheme() {
            "http" => {}
            "https" => {
                return Err(invalid(
                    "MANSIO_SINK_URL",
                    "https is not supported in this version: TLS on the sink comes in a later \
                     version, so use http:// to a loopback address"
                        .to_owned(),
                ));
            }
            _ => {
                return Err(invalid(
                    "MANSIO_SINK_URL",
                    "must be an http:// URL".to_owned(),
                ));
            }
        }
        if url.host_str().is_none_or(str::is_empty) {
            return Err(invalid("MANSIO_SINK_URL", "must name a host".to_owned()));
        }
        if !url.username().is_empty() || url.password().is_some() {
            return Err(invalid(
                "MANSIO_SINK_URL",
                "must not carry user information; the token is read from \
                 MANSIO_SINK_TOKEN_FILE"
                    .to_owned(),
            ));
        }
        let allow_cleartext: bool =
            env.parse("MANSIO_SINK_ALLOW_CLEARTEXT", DEFAULT_SINK_ALLOW_CLEARTEXT)?;
        if !allow_cleartext && !is_loopback(&url) {
            return Err(invalid(
                "MANSIO_SINK_URL",
                "names a host that is not loopback (127.0.0.0/8, ::1 or localhost), and the \
                 sink speaks plain HTTP; set MANSIO_SINK_ALLOW_CLEARTEXT=true only on a network \
                 you trust"
                    .to_owned(),
            ));
        }

        let timeout_millis: u64 =
            env.parse("MANSIO_SINK_TIMEOUT_MILLIS", DEFAULT_SINK_TIMEOUT_MILLIS)?;
        if !(1..=MAX_SINK_TIMEOUT_MILLIS).contains(&timeout_millis) {
            return Err(invalid(
                "MANSIO_SINK_TIMEOUT_MILLIS",
                format!("must be from 1 to {MAX_SINK_TIMEOUT_MILLIS}"),
            ));
        }
        let answer_max_bytes: usize = env.parse(
            "MANSIO_SINK_ANSWER_MAX_BYTES",
            DEFAULT_SINK_ANSWER_MAX_BYTES,
        )?;
        if answer_max_bytes < 2 {
            return Err(invalid(
                "MANSIO_SINK_ANSWER_MAX_BYTES",
                "must be at least 2".to_owned(),
            ));
        }

        let token_file = PathBuf::from(env.set("MANSIO_SINK_TOKEN_FILE").ok_or(
            SettingsError::Missing {
                name: "MANSIO_SINK_TOKEN_FILE",
            },
        )?);
        let content = std::fs::read_to_string(&token_file).map_err(|e| {
            invalid(
                "MANSIO_SINK_TOKEN_FILE",
                format!("{} cannot be read: {e}", token_file.display()),
            )
        })?;
        let token = content.trim_end_matches([' ', '\t', '\r', '\n']);
        if token.is_empty() {
            return Err(invalid(
                "MANSIO_SINK_TOKEN_FILE",
                format!("{} is empty", token_file.display()),
            ));
        }
        Ok(Some(HttpSinkSettings {
            url,
            token: SecretString::from(token.to_owned()),
            token_file,
            timeout: Duration::from_millis(timeout_millis),
            answer_max_bytes,
            allow_cleartext,
        }))
    }

    /// Read what `mansio-server provision-admin` needs from the process
    /// environment.
    ///
    /// # Errors
    ///
    /// Returns an error naming the first variable that is missing or wrong.
    pub fn provision_from_env() -> Result<ProvisionConfig, SettingsError> {
        Self::provision_from_lookup(|name| std::env::var(name).ok())
    }

    /// Read what `provision-admin` needs through `lookup`.
    ///
    /// # Errors
    ///
    /// Returns an error naming the first variable that is missing or wrong.
    pub fn provision_from_lookup(
        lookup: impl Fn(&str) -> Option<String>,
    ) -> Result<ProvisionConfig, SettingsError> {
        let env = Env(lookup);
        Ok(ProvisionConfig {
            address: env.string("MANSIO_IGGY_ADDRESS", DEFAULT_ADDRESS),
            root_username: env.string("IGGY_ROOT_USERNAME", "iggy"),
            root_password: env.required_secret("IGGY_ROOT_PASSWORD")?,
            admin_username: env.string("MANSIO_IGGY_USERNAME", DEFAULT_USERNAME),
            admin_password: env.required_secret("MANSIO_IGGY_PASSWORD")?,
            connect_timeout: Duration::from_secs(env.parse(
                "MANSIO_IGGY_CONNECT_TIMEOUT_SECONDS",
                DEFAULT_CONNECT_TIMEOUT.as_secs(),
            )?),
        })
    }

    fn iggy_config<F: Fn(&str) -> Option<String>>(
        env: &Env<F>,
        idempotency_window: Duration,
        last_seen_retention: Duration,
    ) -> Result<IggyConfig, SettingsError> {
        let retention = |name: &'static str,
                         default: Option<Duration>|
         -> Result<Option<Duration>, SettingsError> {
            let seconds = env.parse(name, default.map_or(0, |d| d.as_secs()))?;
            Ok((seconds > 0).then(|| Duration::from_secs(seconds)))
        };
        let mut config = IggyConfig::new(
            env.string("MANSIO_IGGY_ADDRESS", DEFAULT_ADDRESS),
            env.string("MANSIO_IGGY_USERNAME", DEFAULT_USERNAME),
            env.required_secret("MANSIO_IGGY_PASSWORD")?,
        );
        config.connect_timeout = Duration::from_secs(env.parse(
            "MANSIO_IGGY_CONNECT_TIMEOUT_SECONDS",
            DEFAULT_CONNECT_TIMEOUT.as_secs(),
        )?);
        let invalid = |name: &'static str, reason: &str| SettingsError::Invalid {
            name,
            reason: reason.to_owned(),
        };
        let signin_seconds = env.parse(
            "MANSIO_IGGY_SIGNIN_TIMEOUT_SECONDS",
            DEFAULT_SIGNIN_TIMEOUT.as_secs(),
        )?;
        if signin_seconds == 0 {
            return Err(invalid(
                "MANSIO_IGGY_SIGNIN_TIMEOUT_SECONDS",
                "must be at least 1",
            ));
        }
        config.signin_timeout = Duration::from_secs(signin_seconds);
        let idle_seconds = env.parse(
            "MANSIO_IGGY_SESSION_IDLE_SECONDS",
            DEFAULT_SESSION_IDLE.as_secs(),
        )?;
        if idle_seconds == 0 {
            return Err(invalid(
                "MANSIO_IGGY_SESSION_IDLE_SECONDS",
                "must be at least 1",
            ));
        }
        config.session_idle = Duration::from_secs(idle_seconds);
        let clients = env.parse("MANSIO_IGGY_SESSION_CLIENTS", DEFAULT_SESSION_CLIENTS)?;
        if !(1..=MAX_SESSION_CLIENTS).contains(&clients) {
            return Err(invalid(
                "MANSIO_IGGY_SESSION_CLIENTS",
                "must be between 1 and 64",
            ));
        }
        config.session_clients = clients;
        config.idempotency_expiry = idempotency_window;
        config.seen_expiry = last_seen_retention;
        config.locate_window = env.parse("MANSIO_IGGY_LOCATE_WINDOW", DEFAULT_LOCATE_WINDOW)?;
        config.segment_size_bytes = env.parse("MANSIO_IGGY_SEGMENT_SIZE_BYTES", 0_u64)?;
        check_segment_size(config.segment_size_bytes).map_err(|reason| SettingsError::Invalid {
            name: "MANSIO_IGGY_SEGMENT_SIZE_BYTES",
            reason: reason.to_owned(),
        })?;
        config.presence_segment_size_bytes = env.parse(
            "MANSIO_IGGY_PRESENCE_SEGMENT_SIZE_BYTES",
            DEFAULT_PRESENCE_SEGMENT_SIZE_BYTES,
        )?;
        check_segment_size(config.presence_segment_size_bytes).map_err(|reason| {
            SettingsError::Invalid {
                name: "MANSIO_IGGY_PRESENCE_SEGMENT_SIZE_BYTES",
                reason: reason.to_owned(),
            }
        })?;
        config.seen_segment_size_bytes = env.parse(
            "MANSIO_IGGY_SEEN_SEGMENT_SIZE_BYTES",
            DEFAULT_SEEN_SEGMENT_SIZE_BYTES,
        )?;
        check_segment_size(config.seen_segment_size_bytes).map_err(|reason| {
            SettingsError::Invalid {
                name: "MANSIO_IGGY_SEEN_SEGMENT_SIZE_BYTES",
                reason: reason.to_owned(),
            }
        })?;
        let durability = DurabilityPolicy::default();
        config.durability = DurabilityPolicy {
            durable: env.parse("MANSIO_IGGY_DURABILITY", durability.durable)?,
            presence: env.parse("MANSIO_IGGY_PRESENCE_DURABILITY", durability.presence)?,
        };
        config.retention = Retention {
            facts: retention("MANSIO_RETENTION_FACTS_SECONDS", None)?,
            work: retention("MANSIO_RETENTION_WORK_SECONDS", None)?,
            alerts: retention("MANSIO_RETENTION_ALERTS_SECONDS", None)?,
            dead: retention("MANSIO_RETENTION_DEAD_SECONDS", None)?,
            presence: retention(
                "MANSIO_RETENTION_PRESENCE_SECONDS",
                Some(DEFAULT_PRESENCE_RETENTION),
            )?,
        };
        Ok(config)
    }
}

struct Env<F>(F);

impl<F: Fn(&str) -> Option<String>> Env<F> {
    fn raw(&self, name: &str) -> Option<String> {
        (self.0)(name)
    }

    fn set(&self, name: &str) -> Option<String> {
        self.raw(name).filter(|value| !value.is_empty())
    }

    fn string(&self, name: &str, default: &str) -> String {
        self.set(name).unwrap_or_else(|| default.to_owned())
    }

    fn required_secret(&self, name: &'static str) -> Result<SecretString, SettingsError> {
        self.set(name)
            .map(SecretString::from)
            .ok_or(SettingsError::Missing { name })
    }

    /// A whole number of seconds, or `default` if it is not set.
    fn seconds(&self, name: &'static str, default: Duration) -> Result<Duration, SettingsError> {
        self.parse(name, default.as_secs()).map(Duration::from_secs)
    }

    /// The parsed value of `name`, or of `default` if it is not set.
    fn parse<T>(&self, name: &'static str, default: impl ToString) -> Result<T, SettingsError>
    where
        T: FromStr,
        T::Err: Display,
    {
        let text = self.set(name).unwrap_or_else(|| default.to_string());
        text.parse().map_err(|e: T::Err| SettingsError::Invalid {
            name,
            reason: e.to_string(),
        })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use mansio_iggy::Durability;

    use super::*;

    fn settings(pairs: &[(&str, &str)]) -> Result<Settings, SettingsError> {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        Settings::from_lookup(|name| map.get(name).cloned())
    }

    #[test]
    fn defaults_apply_when_only_the_required_variables_are_set() {
        let settings = settings(&[("MANSIO_TOKEN", "t"), ("MANSIO_IGGY_PASSWORD", "p")]).unwrap();
        assert_eq!(settings.listen, "127.0.0.1:7070".parse().unwrap());
        assert_eq!(settings.token_principal.to_string(), "service:mansio");
        assert_eq!(settings.sink_path, Some(PathBuf::from("mansio-sink.jsonl")));
        assert_eq!(settings.limits, Limits::default());
        assert_eq!(settings.work, WorkSettings::default());
        assert_eq!(settings.credentials, CredentialSettings::default());
        assert_eq!(settings.stream, StreamSettings::default());
        assert_eq!(settings.webhooks, WebhookSettings::default());
        let Backend::Iggy(iggy) = settings.broker else {
            panic!("expected the Iggy broker");
        };
        assert_eq!(iggy.address, "127.0.0.1:8090");
        assert_eq!(iggy.username, "mansio");
        assert_eq!(iggy.password.expose_secret(), "p");
        assert_eq!(iggy.connect_timeout, Duration::from_secs(60));
        assert_eq!(iggy.signin_timeout, Duration::from_secs(10));
        assert_eq!(iggy.session_idle, Duration::from_secs(300));
        assert_eq!(iggy.session_clients, 2);
        assert_eq!(iggy.locate_window, 100);
        assert_eq!(iggy.segment_size_bytes, 0);
        assert_eq!(iggy.presence_segment_size_bytes, 1_048_576);
        assert_eq!(iggy.seen_segment_size_bytes, 16_777_216);
        assert_eq!(iggy.retention, Retention::default());
        assert_eq!(iggy.durability.durable, Durability::Persisted);
        assert_eq!(iggy.durability.presence, Durability::Replicated);
    }

    #[test]
    fn the_token_is_required() {
        let error = settings(&[("MANSIO_BROKER", "memory")]).unwrap_err();
        assert_eq!(
            error,
            SettingsError::Missing {
                name: "MANSIO_TOKEN"
            }
        );
        let error = settings(&[("MANSIO_BROKER", "memory"), ("MANSIO_TOKEN", "")]).unwrap_err();
        assert_eq!(
            error,
            SettingsError::Missing {
                name: "MANSIO_TOKEN"
            }
        );
    }

    #[test]
    fn iggy_needs_its_password_and_memory_does_not() {
        let error = settings(&[("MANSIO_TOKEN", "t")]).unwrap_err();
        assert_eq!(
            error,
            SettingsError::Missing {
                name: "MANSIO_IGGY_PASSWORD"
            }
        );
        let settings = settings(&[("MANSIO_TOKEN", "t"), ("MANSIO_BROKER", "memory")]).unwrap();
        assert!(matches!(settings.broker, Backend::Memory));
    }

    #[test]
    fn values_override_defaults() {
        let settings = settings(&[
            ("MANSIO_TOKEN", "t"),
            ("MANSIO_BROKER", "memory"),
            ("MANSIO_LISTEN", "0.0.0.0:9000"),
            ("MANSIO_TOKEN_PRINCIPAL", "agent:builder"),
            ("MANSIO_SINK_PATH", "/data/sink.jsonl"),
            ("MANSIO_MAX_BODY_BYTES", "2048"),
            ("MANSIO_POLL_DEFAULT_COUNT", "10"),
            ("MANSIO_POLL_MAX_COUNT", "50"),
            ("MANSIO_WORK_LIST_DEFAULT_COUNT", "20"),
            ("MANSIO_WORK_LIST_MAX_COUNT", "300"),
        ])
        .unwrap();
        assert_eq!(settings.listen.port(), 9000);
        assert_eq!(settings.token_principal.to_string(), "agent:builder");
        assert_eq!(settings.sink_path, Some(PathBuf::from("/data/sink.jsonl")));
        assert_eq!(
            settings.limits,
            Limits {
                max_body_bytes: 2048,
                poll_default_count: 10,
                poll_max_count: 50,
                work_list_default_count: 20,
                work_list_max_count: 300,
            }
        );
    }

    #[test]
    fn the_defaults_for_work_are_the_documented_ones() {
        let work = WorkSettings::default();
        assert_eq!(work.lease, Duration::from_secs(300));
        assert_eq!(work.lease_max, Duration::from_secs(86_400));
        assert_eq!(work.max_attempts, 5);
        assert_eq!(work.backoff_base, Duration::from_secs(5));
        assert_eq!(work.backoff_cap, Duration::from_secs(300));
        assert_eq!(work.alert_resurface, Duration::from_secs(3600));
        assert_eq!(work.tick, Duration::from_millis(500));
        assert_eq!(work.recovery_log, Duration::from_secs(60));
        assert_eq!(work.snapshot_interval, Duration::from_secs(300));
        assert_eq!(work.release_max_in_a_row, 10);
        assert_eq!(work.release_delay_max, Duration::from_secs(86_400));
        assert_eq!(work.validate(), Ok(()));
    }

    #[test]
    fn work_settings_are_read_from_the_environment() {
        let settings = settings(&[
            ("MANSIO_TOKEN", "t"),
            ("MANSIO_BROKER", "memory"),
            ("MANSIO_LEASE_SECONDS", "2"),
            ("MANSIO_LEASE_MAX_SECONDS", "60"),
            ("MANSIO_MAX_ATTEMPTS", "3"),
            ("MANSIO_BACKOFF_BASE_SECONDS", "1"),
            ("MANSIO_BACKOFF_CAP_SECONDS", "4"),
            ("MANSIO_ALERT_RESURFACE_SECONDS", "7"),
            ("MANSIO_TICK_MILLIS", "100"),
            ("MANSIO_IDEMPOTENCY_WINDOW_SECONDS", "90"),
            ("MANSIO_IDEMPOTENCY_MAX_KEYS", "50"),
            ("MANSIO_RECOVERY_LOG_SECONDS", "9"),
            ("MANSIO_RELEASE_MAX_IN_A_ROW", "4"),
            ("MANSIO_RELEASE_DELAY_MAX_SECONDS", "120"),
        ])
        .unwrap();
        assert_eq!(
            settings.work,
            WorkSettings {
                lease: Duration::from_secs(2),
                lease_max: Duration::from_secs(60),
                max_attempts: 3,
                backoff_base: Duration::from_secs(1),
                backoff_cap: Duration::from_secs(4),
                alert_resurface: Duration::from_secs(7),
                tick: Duration::from_millis(100),
                idempotency_window: Duration::from_secs(90),
                idempotency_max_keys: 50,
                recovery_log: Duration::from_secs(9),
                snapshot_interval: Duration::from_secs(300),
                owner_ttl: Duration::ZERO,
                release_max_in_a_row: 4,
                release_delay_max: Duration::from_secs(120),
            }
        );
    }

    #[test]
    fn the_snapshot_interval_and_directory_are_settings() {
        let defaults = settings(&[("MANSIO_TOKEN", "t"), ("MANSIO_BROKER", "memory")]).unwrap();
        assert_eq!(defaults.work.snapshot_interval, Duration::from_secs(300));
        assert_eq!(
            defaults.snapshot_dir,
            Some(PathBuf::from("mansio-snapshots"))
        );

        let set = settings(&[
            ("MANSIO_TOKEN", "t"),
            ("MANSIO_BROKER", "memory"),
            ("MANSIO_SNAPSHOT_INTERVAL_SECONDS", "0"),
            ("MANSIO_SNAPSHOT_DIR", "/data/snapshots"),
        ])
        .unwrap();
        assert_eq!(set.work.snapshot_interval, Duration::ZERO);
        assert_eq!(set.snapshot_dir, Some(PathBuf::from("/data/snapshots")));

        let off = settings(&[
            ("MANSIO_TOKEN", "t"),
            ("MANSIO_BROKER", "memory"),
            ("MANSIO_SNAPSHOT_DIR", ""),
        ])
        .unwrap();
        assert_eq!(off.snapshot_dir, None);
    }

    #[test]
    fn servers_share_a_broker_only_when_an_owner_ttl_is_set() {
        let base = [("MANSIO_TOKEN", "t"), ("MANSIO_BROKER", "memory")];
        let defaults = settings(&base).unwrap();
        assert_eq!(defaults.work.owner_ttl, Duration::ZERO);

        let with =
            |ttl: &'static str| settings(&[base[0], base[1], ("MANSIO_OWNER_TTL_SECONDS", ttl)]);
        assert_eq!(with("15").unwrap().work.owner_ttl, Duration::from_secs(15));
        assert_eq!(with("0").unwrap().work.owner_ttl, Duration::ZERO);
        // Too short to renew inside: renewals are a quarter of it apart.
        assert!(with("2").is_err());
    }

    #[test]
    fn a_server_that_expects_peers_needs_an_owner_ttl() {
        let base = [("MANSIO_TOKEN", "t"), ("MANSIO_BROKER", "memory")];
        let with = |peers: &'static str, ttl: Option<&'static str>| {
            let mut pairs = base.to_vec();
            pairs.push(("MANSIO_EXPECT_PEERS", peers));
            if let Some(ttl) = ttl {
                pairs.push(("MANSIO_OWNER_TTL_SECONDS", ttl));
            }
            settings(&pairs)
        };

        for ttl in [None, Some("0"), Some("")] {
            let err = with("true", ttl).unwrap_err();
            assert!(
                matches!(
                    err,
                    SettingsError::Invalid {
                        name: "MANSIO_EXPECT_PEERS",
                        ..
                    }
                ),
                "{err:?}"
            );
            assert!(err.to_string().contains("MANSIO_OWNER_TTL_SECONDS"));
        }
        assert!(with("true", Some("30")).unwrap().expect_peers);

        assert!(!settings(&base).unwrap().expect_peers);
        assert!(!with("false", None).unwrap().expect_peers);
        assert!(!with("false", Some("0")).unwrap().expect_peers);
        assert!(!with("", None).unwrap().expect_peers);

        let err = with("1", Some("30")).unwrap_err();
        assert!(matches!(
            err,
            SettingsError::Invalid {
                name: "MANSIO_EXPECT_PEERS",
                ..
            }
        ));
    }

    #[test]
    fn a_facts_retention_shorter_than_work_is_a_warning() {
        let hours = |n: u64| Some(Duration::from_secs(n * 3600));
        let with = |facts, work| Retention {
            facts,
            work,
            ..Retention::default()
        };
        assert!(retention_warning(&with(None, None)).is_none());
        assert!(retention_warning(&with(None, hours(1))).is_none());
        assert!(retention_warning(&with(hours(2), hours(1))).is_none());
        assert!(retention_warning(&with(hours(1), hours(1))).is_none());
        assert!(retention_warning(&with(hours(1), hours(2))).is_some());
        assert!(retention_warning(&with(hours(1), None)).is_some());
    }

    #[test]
    fn work_settings_that_do_not_fit_are_refused_by_name() {
        for (name, value) in [
            ("MANSIO_LEASE_SECONDS", "0"),
            ("MANSIO_LEASE_MAX_SECONDS", "soon"),
            // Past ten years, where a lease would pass the range of a time.
            ("MANSIO_LEASE_SECONDS", "315360001"),
            ("MANSIO_LEASE_MAX_SECONDS", "315360001"),
            ("MANSIO_LEASE_MAX_SECONDS", "18446744073709551615"),
            ("MANSIO_LEASE_SECONDS", "18446744073709551615"),
            ("MANSIO_MAX_ATTEMPTS", "0"),
            ("MANSIO_BACKOFF_BASE_SECONDS", "0"),
            ("MANSIO_ALERT_RESURFACE_SECONDS", "0"),
            ("MANSIO_RECOVERY_LOG_SECONDS", "0"),
            ("MANSIO_TICK_MILLIS", "0"),
            ("MANSIO_LEASE_SECONDS", "soon"),
            ("MANSIO_TICK_MILLIS", "-5"),
            ("MANSIO_RELEASE_MAX_IN_A_ROW", "0"),
            ("MANSIO_RELEASE_DELAY_MAX_SECONDS", "315360001"),
        ] {
            let error = settings(&[
                ("MANSIO_TOKEN", "t"),
                ("MANSIO_BROKER", "memory"),
                (name, value),
            ])
            .unwrap_err();
            assert!(
                matches!(&error, SettingsError::Invalid { name: reported, .. } if *reported == name),
                "{name}={value}: {error:?}"
            );
        }
        // The longest lease may not be below the lease.
        let error = settings(&[
            ("MANSIO_TOKEN", "t"),
            ("MANSIO_BROKER", "memory"),
            ("MANSIO_LEASE_SECONDS", "30"),
            ("MANSIO_LEASE_MAX_SECONDS", "29"),
        ])
        .unwrap_err();
        assert!(matches!(
            error,
            SettingsError::Invalid {
                name: "MANSIO_LEASE_MAX_SECONDS",
                ..
            }
        ));
        // The cap may not be below the base.
        let error = settings(&[
            ("MANSIO_TOKEN", "t"),
            ("MANSIO_BROKER", "memory"),
            ("MANSIO_BACKOFF_BASE_SECONDS", "10"),
            ("MANSIO_BACKOFF_CAP_SECONDS", "5"),
        ])
        .unwrap_err();
        assert!(matches!(
            error,
            SettingsError::Invalid {
                name: "MANSIO_BACKOFF_CAP_SECONDS",
                ..
            }
        ));
    }

    #[test]
    fn a_lease_of_ten_years_is_accepted_and_its_end_is_still_a_time() {
        let settings = settings(&[
            ("MANSIO_TOKEN", "t"),
            ("MANSIO_BROKER", "memory"),
            ("MANSIO_LEASE_SECONDS", "315360000"),
            ("MANSIO_LEASE_MAX_SECONDS", "315360000"),
        ])
        .unwrap();
        assert_eq!(settings.work.lease, MAX_LEASE);
        assert_eq!(settings.work.lease_max, MAX_LEASE);
        // Ten years from a date well after now still reads back from a fact.
        let ceiling = i64::try_from(MAX_LEASE.as_millis()).unwrap();
        assert!(mansio_core::Timestamp::from_unix_millis(4_000_000_000_000 + ceiling).is_ok());
        // One second more is refused, naming the variable.
        let error = self::settings(&[
            ("MANSIO_TOKEN", "t"),
            ("MANSIO_BROKER", "memory"),
            ("MANSIO_LEASE_MAX_SECONDS", "315360001"),
        ])
        .unwrap_err();
        assert!(
            error.to_string().contains("MANSIO_LEASE_MAX_SECONDS"),
            "{error}"
        );
        assert!(error.to_string().contains("ten years"), "{error}");
    }

    #[test]
    fn the_credential_defaults_are_the_documented_ones() {
        let credentials = CredentialSettings::default();
        assert_eq!(credentials.agent_ttl, Duration::from_secs(3600));
        assert_eq!(credentials.recheck, Duration::from_secs(30));
        assert_eq!(credentials.sweep, Duration::from_secs(60));
        assert_eq!(credentials.follow, Duration::from_millis(1000));
        assert_eq!(credentials.last_seen_record, Duration::from_secs(600));
        assert_eq!(
            credentials.last_seen_retention,
            Duration::from_secs(30 * 86_400)
        );
        assert_eq!(
            credentials.last_seen_retention,
            mansio_iggy::DEFAULT_SEEN_EXPIRY
        );
        assert_eq!(credentials.validate(), Ok(()));
    }

    #[test]
    fn credential_settings_are_read_from_the_environment() {
        let settings = settings(&[
            ("MANSIO_TOKEN", "t"),
            ("MANSIO_BROKER", "memory"),
            ("MANSIO_AGENT_CREDENTIAL_TTL_SECONDS", "120"),
            ("MANSIO_CREDENTIAL_RECHECK_SECONDS", "5"),
            ("MANSIO_CREDENTIAL_SWEEP_SECONDS", "7"),
            ("MANSIO_CREDENTIAL_FOLLOW_MILLIS", "250"),
            ("MANSIO_LAST_SEEN_RECORD_SECONDS", "9"),
            ("MANSIO_LAST_SEEN_RETENTION_SECONDS", "3600"),
        ])
        .unwrap();
        assert_eq!(
            settings.credentials,
            CredentialSettings {
                agent_ttl: Duration::from_secs(120),
                recheck: Duration::from_secs(5),
                sweep: Duration::from_secs(7),
                follow: Duration::from_millis(250),
                last_seen_record: Duration::from_secs(9),
                last_seen_retention: Duration::from_secs(3600),
            }
        );
    }

    #[test]
    fn the_last_seen_retention_is_given_to_the_iggy_seen_log() {
        let settings = settings(&[
            ("MANSIO_TOKEN", "t"),
            ("MANSIO_IGGY_PASSWORD", "p"),
            ("MANSIO_LAST_SEEN_RETENTION_SECONDS", "7200"),
        ])
        .unwrap();
        let Backend::Iggy(config) = settings.broker else {
            panic!("the default broker is Iggy");
        };
        assert_eq!(config.seen_expiry, Duration::from_secs(7200));
    }

    #[test]
    fn credential_settings_that_cannot_work_are_refused_by_name() {
        for (name, value) in [
            ("MANSIO_AGENT_CREDENTIAL_TTL_SECONDS", "0"),
            ("MANSIO_CREDENTIAL_RECHECK_SECONDS", "0"),
            ("MANSIO_CREDENTIAL_SWEEP_SECONDS", "0"),
            ("MANSIO_CREDENTIAL_FOLLOW_MILLIS", "0"),
            ("MANSIO_LAST_SEEN_RECORD_SECONDS", "0"),
            ("MANSIO_LAST_SEEN_RETENTION_SECONDS", "2399"),
            ("MANSIO_CREDENTIAL_SWEEP_SECONDS", "often"),
        ] {
            let error = settings(&[
                ("MANSIO_TOKEN", "t"),
                ("MANSIO_BROKER", "memory"),
                (name, value),
            ])
            .unwrap_err();
            assert!(
                matches!(&error, SettingsError::Invalid { name: reported, .. } if *reported == name),
                "{name}={value}: {error:?}"
            );
        }
    }

    #[test]
    fn the_defaults_for_streams_and_webhooks_are_the_documented_ones() {
        let stream = StreamSettings::default();
        assert_eq!(stream.poll, Duration::from_millis(500));
        assert_eq!(stream.sse_keepalive, Duration::from_secs(15));
        assert_eq!(stream.shutdown_grace, Duration::from_secs(10));
        assert_eq!(stream.sse_max_per_credential, 10);
        assert_eq!(stream.sse_max, 1000);
        assert_eq!(stream.validate(), Ok(()));
        let mut webhooks = WebhookSettings::default();
        assert_eq!(webhooks.backoff_base, Duration::from_secs(5));
        assert_eq!(webhooks.backoff_cap, Duration::from_secs(300));
        assert_eq!(webhooks.max_attempts, 8);
        assert_eq!(webhooks.timeout, Duration::from_secs(10));
        assert_eq!(webhooks.url_max_bytes, 2048);
        assert!(!webhooks.allow_private_destinations);
        assert_eq!(webhooks.rotation_grace, Duration::from_secs(86_400));
        assert_eq!(webhooks.validate(), Ok(()));
        webhooks.rotation_grace = Duration::from_secs(u64::MAX / 2);
        assert!(matches!(
            webhooks.validate(),
            Err(SettingsError::Invalid {
                name: "MANSIO_WEBHOOK_ROTATION_GRACE_SECONDS",
                ..
            })
        ));
    }

    #[test]
    fn stream_and_webhook_settings_are_read_from_the_environment() {
        let settings = settings(&[
            ("MANSIO_TOKEN", "t"),
            ("MANSIO_BROKER", "memory"),
            ("MANSIO_STREAM_POLL_MILLIS", "50"),
            ("MANSIO_SSE_KEEPALIVE_SECONDS", "3"),
            ("MANSIO_SHUTDOWN_GRACE_SECONDS", "4"),
            ("MANSIO_SSE_MAX_PER_CREDENTIAL", "2"),
            ("MANSIO_SSE_MAX", "7"),
            ("MANSIO_WEBHOOK_BACKOFF_BASE_SECONDS", "1"),
            ("MANSIO_WEBHOOK_BACKOFF_CAP_SECONDS", "4"),
            ("MANSIO_WEBHOOK_MAX_ATTEMPTS", "5"),
            ("MANSIO_WEBHOOK_TIMEOUT_SECONDS", "2"),
            ("MANSIO_WEBHOOK_URL_MAX_BYTES", "512"),
            ("MANSIO_WEBHOOK_ALLOW_PRIVATE_DESTINATIONS", "true"),
            ("MANSIO_WEBHOOK_ROTATION_GRACE_SECONDS", "60"),
        ])
        .unwrap();
        assert_eq!(
            settings.stream,
            StreamSettings {
                poll: Duration::from_millis(50),
                sse_keepalive: Duration::from_secs(3),
                shutdown_grace: Duration::from_secs(4),
                sse_max_per_credential: 2,
                sse_max: 7,
            }
        );
        assert_eq!(
            settings.webhooks,
            WebhookSettings {
                backoff_base: Duration::from_secs(1),
                backoff_cap: Duration::from_secs(4),
                max_attempts: 5,
                timeout: Duration::from_secs(2),
                url_max_bytes: 512,
                allow_private_destinations: true,
                rotation_grace: Duration::from_secs(60),
            }
        );
    }

    #[test]
    fn stream_and_webhook_settings_that_cannot_work_are_refused_by_name() {
        for (name, value) in [
            ("MANSIO_STREAM_POLL_MILLIS", "0"),
            ("MANSIO_STREAM_POLL_MILLIS", "often"),
            ("MANSIO_SSE_KEEPALIVE_SECONDS", "0"),
            ("MANSIO_SHUTDOWN_GRACE_SECONDS", "0"),
            ("MANSIO_SSE_MAX_PER_CREDENTIAL", "0"),
            ("MANSIO_SSE_MAX", "0"),
            ("MANSIO_SSE_MAX", "many"),
            ("MANSIO_WEBHOOK_BACKOFF_BASE_SECONDS", "0"),
            ("MANSIO_WEBHOOK_MAX_ATTEMPTS", "0"),
            ("MANSIO_WEBHOOK_TIMEOUT_SECONDS", "0"),
            ("MANSIO_WEBHOOK_TIMEOUT_SECONDS", "-1"),
            ("MANSIO_WEBHOOK_URL_MAX_BYTES", "0"),
            ("MANSIO_WEBHOOK_URL_MAX_BYTES", "long"),
        ] {
            let error = settings(&[
                ("MANSIO_TOKEN", "t"),
                ("MANSIO_BROKER", "memory"),
                (name, value),
            ])
            .unwrap_err();
            assert!(
                matches!(&error, SettingsError::Invalid { name: reported, .. } if *reported == name),
                "{name}={value}: {error:?}"
            );
        }
        // The cap may not be below the base.
        let error = settings(&[
            ("MANSIO_TOKEN", "t"),
            ("MANSIO_BROKER", "memory"),
            ("MANSIO_WEBHOOK_BACKOFF_BASE_SECONDS", "10"),
            ("MANSIO_WEBHOOK_BACKOFF_CAP_SECONDS", "5"),
        ])
        .unwrap_err();
        assert!(matches!(
            error,
            SettingsError::Invalid {
                name: "MANSIO_WEBHOOK_BACKOFF_CAP_SECONDS",
                ..
            }
        ));
    }

    #[test]
    fn development_defaults_are_named_and_never_shown() {
        let both = settings(&[
            ("MANSIO_TOKEN", "mansio-dev-token"),
            ("MANSIO_IGGY_PASSWORD", "mansio-dev-admin"),
        ])
        .unwrap();
        let warnings = development_defaults(&both);
        assert_eq!(warnings.len(), 2);
        assert!(warnings[0].contains("MANSIO_TOKEN"));
        assert!(warnings[1].contains("MANSIO_IGGY_PASSWORD"));

        let other = settings(&[("MANSIO_TOKEN", "t"), ("MANSIO_IGGY_PASSWORD", "p")]).unwrap();
        assert!(development_defaults(&other).is_empty());

        let token_only = settings(&[
            ("MANSIO_TOKEN", "mansio-dev-token"),
            ("MANSIO_IGGY_PASSWORD", "p"),
        ])
        .unwrap();
        let only = development_defaults(&token_only);
        assert_eq!(only.len(), 1);
        assert!(only[0].contains("MANSIO_TOKEN"));

        let memory = settings(&[
            ("MANSIO_BROKER", "memory"),
            ("MANSIO_TOKEN", "mansio-dev-token"),
            ("MANSIO_IGGY_PASSWORD", "mansio-dev-admin"),
        ])
        .unwrap();
        let only = development_defaults(&memory);
        assert_eq!(only.len(), 1);
        assert!(only[0].contains("MANSIO_TOKEN"));

        for warning in warnings.iter().chain(&only) {
            assert!(!warning.contains("mansio-dev-token"));
            assert!(!warning.contains("mansio-dev-admin"));
        }
    }

    #[test]
    fn the_root_password_default_is_named_and_never_shown() {
        let config = |root: &str| {
            let map: HashMap<String, String> = [
                ("IGGY_ROOT_PASSWORD", root),
                ("MANSIO_IGGY_PASSWORD", "admin-secret"),
            ]
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
            Settings::provision_from_lookup(|name| map.get(name).cloned()).unwrap()
        };
        let warnings = provision_development_defaults(&config("iggy"));
        assert_eq!(warnings.len(), 1);
        assert!(warnings[0].contains("IGGY_ROOT_PASSWORD"));
        assert!(!warnings[0].contains("iggy"));
        assert!(provision_development_defaults(&config("root-secret")).is_empty());
    }

    #[test]
    fn provisioning_reads_the_root_and_the_admin_credentials_from_named_variables() {
        let pairs = [
            ("IGGY_ROOT_PASSWORD", "root-secret"),
            ("MANSIO_IGGY_PASSWORD", "admin-secret"),
        ];
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        let config = Settings::provision_from_lookup(|name| map.get(name).cloned()).unwrap();
        assert_eq!(config.root_username, "iggy");
        assert_eq!(config.admin_username, "mansio");
        assert_eq!(config.address, "127.0.0.1:8090");
        assert_eq!(config.root_password.expose_secret(), "root-secret");
        assert_eq!(config.admin_password.expose_secret(), "admin-secret");
        let shown = format!("{config:?}");
        assert!(!shown.contains("root-secret") && !shown.contains("admin-secret"));

        for missing in ["IGGY_ROOT_PASSWORD", "MANSIO_IGGY_PASSWORD"] {
            let error = Settings::provision_from_lookup(|name| {
                (name != missing).then(|| map.get(name).cloned()).flatten()
            })
            .unwrap_err();
            assert_eq!(error, SettingsError::Missing { name: missing });
        }
    }

    /// A token file with trailing whitespace, in a directory of its own.
    fn token_file(content: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("mansio-sink-token-{}", rand_suffix()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("token");
        std::fs::write(&path, content).unwrap();
        path
    }

    fn rand_suffix() -> String {
        mansio_core::EventId::generate().to_string()
    }

    fn with_sink(extra: &[(&str, &str)]) -> Result<Settings, SettingsError> {
        let file = token_file("sink-secret-value \t\r\n");
        let file = file.to_str().unwrap().to_owned();
        let mut pairs = vec![
            ("MANSIO_TOKEN", "t"),
            ("MANSIO_IGGY_PASSWORD", "p"),
            ("MANSIO_SINK_TOKEN_FILE", file.as_str()),
        ];
        pairs.extend_from_slice(extra);
        settings(&pairs)
    }

    fn refused_naming(result: Result<Settings, SettingsError>, name: &str) -> String {
        let error = result.unwrap_err();
        let message = error.to_string();
        assert!(message.contains(name), "{message}");
        message
    }

    #[test]
    fn the_http_sink_has_its_defaults_and_turns_the_file_sink_off() {
        let settings = with_sink(&[("MANSIO_SINK_URL", "http://127.0.0.1:7171/v1/sink")]).unwrap();
        let http = settings.http_sink.as_ref().unwrap();
        assert_eq!(http.url.as_str(), "http://127.0.0.1:7171/v1/sink");
        assert_eq!(http.token.expose_secret(), "sink-secret-value");
        assert_eq!(http.timeout, Duration::from_millis(5000));
        assert_eq!(http.answer_max_bytes, 4096);
        assert!(!http.allow_cleartext);
        assert_eq!(settings.sink_path, None);
        assert!(!format!("{settings:?}").contains("sink-secret-value"));

        let empty_path = with_sink(&[
            ("MANSIO_SINK_URL", "http://127.0.0.1:7171/"),
            ("MANSIO_SINK_PATH", ""),
        ])
        .unwrap();
        assert_eq!(empty_path.sink_path, None);
        assert!(empty_path.http_sink.is_some());

        let none = settings_without_sink();
        assert!(none.http_sink.is_none());
        assert_eq!(none.sink_path, Some(PathBuf::from(DEFAULT_SINK_PATH)));
    }

    fn settings_without_sink() -> Settings {
        settings(&[("MANSIO_TOKEN", "t"), ("MANSIO_IGGY_PASSWORD", "p")]).unwrap()
    }

    #[test]
    fn the_sink_url_with_a_sink_path_is_refused_naming_both() {
        let message = refused_naming(
            with_sink(&[
                ("MANSIO_SINK_URL", "http://127.0.0.1:7171/"),
                ("MANSIO_SINK_PATH", "/data/sink.jsonl"),
            ]),
            "MANSIO_SINK_URL",
        );
        assert!(message.contains("MANSIO_SINK_PATH"), "{message}");
    }

    #[test]
    fn the_sink_url_must_be_plain_http_to_loopback_without_user_information() {
        let https = refused_naming(
            with_sink(&[("MANSIO_SINK_URL", "https://127.0.0.1:7171/")]),
            "MANSIO_SINK_URL",
        );
        assert!(https.contains("TLS"), "{https}");
        let user = refused_naming(
            with_sink(&[("MANSIO_SINK_URL", "http://me:pw@127.0.0.1:7171/")]),
            "MANSIO_SINK_URL",
        );
        assert!(!user.contains("pw"), "{user}");
        for url in ["http://10.0.0.5:7171/", "http://example.com/"] {
            refused_naming(with_sink(&[("MANSIO_SINK_URL", url)]), "MANSIO_SINK_URL");
        }
        let allowed = with_sink(&[
            ("MANSIO_SINK_URL", "http://example.com/"),
            ("MANSIO_SINK_ALLOW_CLEARTEXT", "true"),
        ])
        .unwrap();
        assert!(allowed.http_sink.unwrap().allow_cleartext);
        for url in [
            "http://127.0.0.1:7171/v1/sink",
            "http://[::1]:7171/",
            "http://localhost:7171/",
        ] {
            let accepted = with_sink(&[("MANSIO_SINK_URL", url)]).unwrap();
            assert_eq!(accepted.http_sink.unwrap().url.as_str(), url);
        }
    }

    #[test]
    fn a_missing_or_empty_token_file_is_refused_naming_the_file() {
        let base = [
            ("MANSIO_TOKEN", "t"),
            ("MANSIO_IGGY_PASSWORD", "p"),
            ("MANSIO_SINK_URL", "http://127.0.0.1:7171/"),
        ];
        assert_eq!(
            settings(&base).unwrap_err(),
            SettingsError::Missing {
                name: "MANSIO_SINK_TOKEN_FILE"
            }
        );
        let gone = std::env::temp_dir().join(format!("mansio-no-token-{}", rand_suffix()));
        let gone = gone.to_str().unwrap().to_owned();
        let mut pairs = base.to_vec();
        pairs.push(("MANSIO_SINK_TOKEN_FILE", gone.as_str()));
        let message = refused_naming(settings(&pairs), "MANSIO_SINK_TOKEN_FILE");
        assert!(message.contains(&gone), "{message}");

        let empty = token_file(" \r\n\t\n");
        let empty = empty.to_str().unwrap().to_owned();
        let mut pairs = base.to_vec();
        pairs.push(("MANSIO_SINK_TOKEN_FILE", empty.as_str()));
        let message = refused_naming(settings(&pairs), "MANSIO_SINK_TOKEN_FILE");
        assert!(message.contains(&empty), "{message}");
    }

    #[test]
    fn the_sink_timeout_and_answer_limit_are_bounded() {
        for millis in ["0", "600001"] {
            refused_naming(
                with_sink(&[
                    ("MANSIO_SINK_URL", "http://127.0.0.1:7171/"),
                    ("MANSIO_SINK_TIMEOUT_MILLIS", millis),
                ]),
                "MANSIO_SINK_TIMEOUT_MILLIS",
            );
        }
        let longest = with_sink(&[
            ("MANSIO_SINK_URL", "http://127.0.0.1:7171/"),
            ("MANSIO_SINK_TIMEOUT_MILLIS", "600000"),
        ])
        .unwrap();
        assert_eq!(
            longest.http_sink.unwrap().timeout,
            Duration::from_millis(600_000)
        );
        refused_naming(
            with_sink(&[
                ("MANSIO_SINK_URL", "http://127.0.0.1:7171/"),
                ("MANSIO_SINK_ANSWER_MAX_BYTES", "1"),
            ]),
            "MANSIO_SINK_ANSWER_MAX_BYTES",
        );
    }

    #[test]
    fn an_empty_sink_path_turns_the_sink_off() {
        let settings = settings(&[
            ("MANSIO_TOKEN", "t"),
            ("MANSIO_BROKER", "memory"),
            ("MANSIO_SINK_PATH", ""),
        ])
        .unwrap();
        assert_eq!(settings.sink_path, None);
    }

    #[test]
    fn the_sink_syncs_unless_told_not_to() {
        let base = [("MANSIO_TOKEN", "t"), ("MANSIO_BROKER", "memory")];
        assert!(settings(&base).unwrap().sink_sync);
        let mut off = base.to_vec();
        off.push(("MANSIO_SINK_SYNC", "false"));
        assert!(!settings(&off).unwrap().sink_sync);
        let mut bad = base.to_vec();
        bad.push(("MANSIO_SINK_SYNC", "maybe"));
        assert!(matches!(
            settings(&bad).unwrap_err(),
            SettingsError::Invalid {
                name: "MANSIO_SINK_SYNC",
                ..
            }
        ));
    }

    #[test]
    fn metrics_are_on_unless_told_not_to() {
        let base = [("MANSIO_TOKEN", "t"), ("MANSIO_BROKER", "memory")];
        assert!(settings(&base).unwrap().metrics);
        let mut off = base.to_vec();
        off.push(("MANSIO_METRICS", "false"));
        assert!(!settings(&off).unwrap().metrics);
        let mut bad = base.to_vec();
        bad.push(("MANSIO_METRICS", "maybe"));
        assert!(matches!(
            settings(&bad).unwrap_err(),
            SettingsError::Invalid {
                name: "MANSIO_METRICS",
                ..
            }
        ));
    }

    #[test]
    fn retention_zero_means_forever() {
        let settings = settings(&[
            ("MANSIO_TOKEN", "t"),
            ("MANSIO_IGGY_PASSWORD", "p"),
            ("MANSIO_RETENTION_FACTS_SECONDS", "86400"),
            ("MANSIO_RETENTION_PRESENCE_SECONDS", "0"),
        ])
        .unwrap();
        let Backend::Iggy(iggy) = settings.broker else {
            panic!("expected the Iggy broker");
        };
        let retention = iggy.retention;
        assert_eq!(retention.facts, Some(Duration::from_secs(86400)));
        assert_eq!(retention.presence, None);
        assert_eq!(retention.work, None);
    }

    #[test]
    fn the_segment_size_is_read_and_checked_against_what_iggy_admits() {
        let read = |value: &str| {
            settings(&[
                ("MANSIO_TOKEN", "t"),
                ("MANSIO_IGGY_PASSWORD", "p"),
                ("MANSIO_IGGY_SEGMENT_SIZE_BYTES", value),
            ])
        };
        let Backend::Iggy(iggy) = read("1048576").unwrap().broker else {
            panic!("expected the Iggy broker");
        };
        assert_eq!(iggy.segment_size_bytes, 1_048_576);
        for bad in ["1024", "1048577", "2147483648", "big"] {
            let error = read(bad).unwrap_err();
            assert!(
                matches!(
                    error,
                    SettingsError::Invalid {
                        name: "MANSIO_IGGY_SEGMENT_SIZE_BYTES",
                        ..
                    }
                ),
                "{bad}: {error:?}"
            );
        }
    }

    #[test]
    fn the_presence_segment_size_has_its_own_setting_and_checks() {
        let read = |value: &str| {
            settings(&[
                ("MANSIO_TOKEN", "t"),
                ("MANSIO_IGGY_PASSWORD", "p"),
                ("MANSIO_IGGY_PRESENCE_SEGMENT_SIZE_BYTES", value),
            ])
        };
        let Backend::Iggy(iggy) = read("2097152").unwrap().broker else {
            panic!("expected the Iggy broker");
        };
        assert_eq!(iggy.presence_segment_size_bytes, 2_097_152);
        assert_eq!(iggy.segment_size_bytes, 0);
        for bad in ["1024", "1048577", "big"] {
            assert!(
                matches!(
                    read(bad).unwrap_err(),
                    SettingsError::Invalid {
                        name: "MANSIO_IGGY_PRESENCE_SEGMENT_SIZE_BYTES",
                        ..
                    }
                ),
                "{bad}"
            );
        }
    }

    #[test]
    fn the_seen_segment_size_has_its_own_setting_and_checks() {
        let read = |value: &str| {
            settings(&[
                ("MANSIO_TOKEN", "t"),
                ("MANSIO_IGGY_PASSWORD", "p"),
                ("MANSIO_IGGY_SEEN_SEGMENT_SIZE_BYTES", value),
            ])
        };
        let Backend::Iggy(iggy) = read("2097152").unwrap().broker else {
            panic!("expected the Iggy broker");
        };
        assert_eq!(iggy.seen_segment_size_bytes, 2_097_152);
        assert_eq!(iggy.presence_segment_size_bytes, 1_048_576);
        assert_eq!(iggy.segment_size_bytes, 0);
        let Backend::Iggy(iggy) = read("0").unwrap().broker else {
            panic!("expected the Iggy broker");
        };
        assert_eq!(iggy.seen_segment_size_bytes, 0);
        for bad in ["1024", "1048577", "big"] {
            assert!(
                matches!(
                    read(bad).unwrap_err(),
                    SettingsError::Invalid {
                        name: "MANSIO_IGGY_SEEN_SEGMENT_SIZE_BYTES",
                        ..
                    }
                ),
                "{bad}"
            );
        }
    }

    #[test]
    fn durability_is_set_for_durable_topics_and_for_presence() {
        let settings = settings(&[
            ("MANSIO_TOKEN", "t"),
            ("MANSIO_IGGY_PASSWORD", "p"),
            ("MANSIO_IGGY_DURABILITY", "replicated"),
            ("MANSIO_IGGY_PRESENCE_DURABILITY", "Persisted"),
        ])
        .unwrap();
        let Backend::Iggy(iggy) = settings.broker else {
            panic!("expected the Iggy broker");
        };
        assert_eq!(iggy.durability.durable, Durability::Replicated);
        assert_eq!(iggy.durability.presence, Durability::Persisted);
    }

    #[test]
    fn bad_values_name_the_variable() {
        for (name, value) in [
            ("MANSIO_BROKER", "kafka"),
            ("MANSIO_LISTEN", "nowhere"),
            ("MANSIO_TOKEN_PRINCIPAL", "nobody"),
            ("MANSIO_MAX_BODY_BYTES", "-1"),
            ("MANSIO_POLL_MAX_COUNT", "many"),
            ("MANSIO_POLL_DEFAULT_COUNT", "0"),
            ("MANSIO_POLL_DEFAULT_COUNT", "2000"),
            ("MANSIO_WORK_LIST_DEFAULT_COUNT", "0"),
            ("MANSIO_WORK_LIST_DEFAULT_COUNT", "2000"),
            ("MANSIO_WORK_LIST_MAX_COUNT", "many"),
            ("MANSIO_IGGY_CONNECT_TIMEOUT_SECONDS", "soon"),
            ("MANSIO_IGGY_SIGNIN_TIMEOUT_SECONDS", "0"),
            ("MANSIO_IGGY_SESSION_IDLE_SECONDS", "0"),
            ("MANSIO_IGGY_SESSION_CLIENTS", "0"),
            ("MANSIO_IGGY_SESSION_CLIENTS", "65"),
            ("MANSIO_IGGY_DURABILITY", "fsync"),
            ("MANSIO_IGGY_PRESENCE_DURABILITY", "never"),
        ] {
            let error = settings(&[
                ("MANSIO_TOKEN", "t"),
                ("MANSIO_IGGY_PASSWORD", "p"),
                (name, value),
            ])
            .unwrap_err();
            let SettingsError::Invalid {
                name: reported,
                reason,
            } = &error
            else {
                panic!("{name}={value}: {error:?}");
            };
            assert_eq!(*reported, name);
            assert!(!reason.is_empty());
        }
    }

    #[test]
    fn debug_does_not_show_secrets() {
        let settings = settings(&[
            ("MANSIO_TOKEN", "tok3n-value"),
            ("MANSIO_IGGY_PASSWORD", "p4ss-value"),
        ])
        .unwrap();
        let shown = format!("{settings:?}");
        assert!(!shown.contains("tok3n-value") && !shown.contains("p4ss-value"));
    }
}
