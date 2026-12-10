//! How to reach Iggy and how to shape the topics mansio creates there.

use std::fmt;
use std::str::FromStr;
use std::time::Duration;

use mansio_core::TopicKind;
use secrecy::SecretString;

/// Default Iggy TCP address.
pub const DEFAULT_ADDRESS: &str = "127.0.0.1:8090";
/// Default Iggy user: the admin user made for mansio, not the root user.
pub const DEFAULT_USERNAME: &str = "mansio";
/// Default time to wait for Iggy at startup.
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(60);
/// Default time to wait for Iggy to sign a credential in: shorter than the
/// connect timeout, so that a hung Iggy does not hold a request for a minute.
pub const DEFAULT_SIGNIN_TIMEOUT: Duration = Duration::from_secs(10);
/// Default time a credential may go unused before its clients are closed.
pub const DEFAULT_SESSION_IDLE: Duration = Duration::from_secs(300);
/// Default most clients kept open for one credential.
pub const DEFAULT_SESSION_CLIENTS: usize = 2;
/// Default number of recent messages searched for a publish that Iggy
/// accepted without reporting an offset.
pub const DEFAULT_LOCATE_WINDOW: u32 = 100;
/// Default retention of `presence`, which is ephemeral.
pub const DEFAULT_PRESENCE_RETENTION: Duration = Duration::from_secs(60 * 60);
/// Default segment size of `presence` topics: the smallest Iggy admits, so
/// that a heartbeat is deleted soon after its retention instead of waiting
/// for a 1 GiB segment to fill.
pub const DEFAULT_PRESENCE_SEGMENT_SIZE_BYTES: u64 = MIN_SEGMENT_SIZE_BYTES;
/// Smallest segment size Iggy admits for a topic.
pub const MIN_SEGMENT_SIZE_BYTES: u64 = 1024 * 1024;
/// Largest segment size Iggy admits for a topic, and what it uses when none
/// is given.
pub const MAX_SEGMENT_SIZE_BYTES: u64 = 1024 * 1024 * 1024;

/// Whether `bytes` is a segment size to give Iggy: 0, which leaves it to Iggy,
/// or a multiple of 512 from [`MIN_SEGMENT_SIZE_BYTES`] to
/// [`MAX_SEGMENT_SIZE_BYTES`].
///
/// # Errors
///
/// Returns what is wrong with it.
pub fn check_segment_size(bytes: u64) -> Result<(), &'static str> {
    if bytes == 0 {
        Ok(())
    } else if !(MIN_SEGMENT_SIZE_BYTES..=MAX_SEGMENT_SIZE_BYTES).contains(&bytes) {
        Err("must be 0, or from 1048576 (1 MiB) to 1073741824 (1 GiB)")
    } else if !bytes.is_multiple_of(512) {
        Err("must be a multiple of 512")
    } else {
        Ok(())
    }
}

/// The default expiry of the idempotency log: one day, the default window.
pub const DEFAULT_IDEMPOTENCY_EXPIRY: Duration = Duration::from_secs(86_400);

/// The default expiry of the log of when principals were last seen: thirty
/// days, the server's default `MANSIO_LAST_SEEN_RETENTION_SECONDS`.
pub const DEFAULT_SEEN_EXPIRY: Duration = Duration::from_secs(30 * 86_400);

/// Default segment size of the log of when principals were last seen: Iggy
/// trims a topic a whole rolled segment at a time, so a small one keeps the
/// log close to its expiry. 16 MiB is about a hundred thousand records.
pub const DEFAULT_SEEN_SEGMENT_SIZE_BYTES: u64 = 16 * 1024 * 1024;

/// How long Iggy keeps messages, per kind of topic. `None` keeps them
/// forever.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Retention {
    /// `facts.<kind>`
    pub facts: Option<Duration>,
    /// `work.<queue>`
    pub work: Option<Duration>,
    /// `alerts`
    pub alerts: Option<Duration>,
    /// `dead`
    pub dead: Option<Duration>,
    /// `presence`
    pub presence: Option<Duration>,
}

impl Retention {
    /// The retention for a kind of topic.
    #[must_use]
    pub fn for_kind(&self, kind: TopicKind) -> Option<Duration> {
        match kind {
            TopicKind::Facts => self.facts,
            TopicKind::Work => self.work,
            TopicKind::Alerts => self.alerts,
            TopicKind::Dead => self.dead,
            TopicKind::Presence => self.presence,
        }
    }
}

impl Default for Retention {
    fn default() -> Self {
        Self {
            facts: None,
            work: None,
            alerts: None,
            dead: None,
            presence: Some(DEFAULT_PRESENCE_RETENTION),
        }
    }
}

/// When Iggy answers that a write is done.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Durability {
    /// After a quorum commit, with no stable-storage barrier. On one node that
    /// is a write to the operating system, so a crash of the host can lose
    /// the acknowledged tail.
    Replicated,
    /// After the data is on stable storage as well. Slower, and what a
    /// durable topic needs.
    Persisted,
}

impl fmt::Display for Durability {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Durability::Replicated => "replicated",
            Durability::Persisted => "persisted",
        })
    }
}

impl FromStr for Durability {
    type Err = &'static str;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        if s.eq_ignore_ascii_case("replicated") {
            Ok(Durability::Replicated)
        } else if s.eq_ignore_ascii_case("persisted") {
            Ok(Durability::Persisted)
        } else {
            Err("must be replicated or persisted")
        }
    }
}

/// The durability of the topics mansio creates, per kind of topic.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DurabilityPolicy {
    /// `facts.<kind>`, `work.<queue>`, `alerts` and `dead`: everything that
    /// goes through the sink.
    pub durable: Durability,
    /// `presence`, which is ephemeral.
    pub presence: Durability,
}

impl DurabilityPolicy {
    /// The durability for a kind of topic.
    #[must_use]
    pub fn for_kind(&self, kind: TopicKind) -> Durability {
        match kind {
            TopicKind::Presence => self.presence,
            TopicKind::Facts | TopicKind::Work | TopicKind::Alerts | TopicKind::Dead => {
                self.durable
            }
        }
    }
}

impl Default for DurabilityPolicy {
    fn default() -> Self {
        Self {
            durable: Durability::Persisted,
            presence: Durability::Replicated,
        }
    }
}

/// Everything [`IggyBroker::connect`](crate::IggyBroker::connect) needs.
#[derive(Debug, Clone)]
pub struct IggyConfig {
    /// `host:port` of Iggy's TCP listener.
    pub address: String,
    /// The admin user mansio acts as. It manages users and streams and
    /// reads and writes every topic, and is not the root user.
    pub username: String,
    /// Its password.
    pub password: SecretString,
    /// How long to keep trying to reach Iggy at startup.
    pub connect_timeout: Duration,
    /// How long to wait for Iggy to connect and sign in a credential's client.
    pub signin_timeout: Duration,
    /// How long a credential may go unused before its clients are closed. The
    /// next request signs in again.
    pub session_idle: Duration,
    /// The most clients kept open for one credential; at least 1. A client
    /// answers one request at a time, so more let a credential's requests
    /// run side by side.
    pub session_clients: usize,
    /// How many recent messages to search when Iggy accepts a publish
    /// without reporting where it landed. Zero turns the search off.
    pub locate_window: u32,
    /// Message retention per kind of topic.
    pub retention: Retention,
    /// When Iggy confirms a write, per kind of topic.
    pub durability: DurabilityPolicy,
    /// The segment size of the topics mansio creates, in bytes; see
    /// [`check_segment_size`]. Zero leaves it to Iggy, which uses 1 GiB. Iggy
    /// applies retention to whole segments that have filled and rolled, never
    /// to the one it is writing, so this is also how coarsely retention
    /// trims a topic.
    pub segment_size_bytes: u64,
    /// The segment size of `presence` topics, in bytes, with the same rules
    /// as `segment_size_bytes`. Presence is ephemeral, so it defaults to
    /// [`DEFAULT_PRESENCE_SEGMENT_SIZE_BYTES`]; zero leaves it to Iggy.
    pub presence_segment_size_bytes: u64,
    /// The segment size of the log of when principals were last seen, in
    /// bytes, with the same rules as `segment_size_bytes`. The log expires
    /// after `seen_expiry` a whole rolled segment at a time, so it defaults to
    /// [`DEFAULT_SEEN_SEGMENT_SIZE_BYTES`]; zero leaves it to Iggy.
    pub seen_segment_size_bytes: u64,
    /// How long the log of idempotency keys keeps a record. Set it to the
    /// server's idempotency window: Iggy then drops records the server would
    /// skip anyway.
    pub idempotency_expiry: Duration,
    /// How long the log of when principals were last seen keeps a record. Set
    /// it to the server's `MANSIO_LAST_SEEN_RETENTION_SECONDS`.
    pub seen_expiry: Duration,
}

impl IggyConfig {
    /// A configuration with the default timeout, search window, retention,
    /// durability and segment size.
    #[must_use]
    pub fn new(
        address: impl Into<String>,
        username: impl Into<String>,
        password: SecretString,
    ) -> Self {
        Self {
            address: address.into(),
            username: username.into(),
            password,
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            signin_timeout: DEFAULT_SIGNIN_TIMEOUT,
            session_idle: DEFAULT_SESSION_IDLE,
            session_clients: DEFAULT_SESSION_CLIENTS,
            locate_window: DEFAULT_LOCATE_WINDOW,
            retention: Retention::default(),
            durability: DurabilityPolicy::default(),
            segment_size_bytes: 0,
            presence_segment_size_bytes: DEFAULT_PRESENCE_SEGMENT_SIZE_BYTES,
            seen_segment_size_bytes: DEFAULT_SEEN_SEGMENT_SIZE_BYTES,
            idempotency_expiry: DEFAULT_IDEMPOTENCY_EXPIRY,
            seen_expiry: DEFAULT_SEEN_EXPIRY,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retention_is_looked_up_by_kind() {
        let retention = Retention::default();
        assert_eq!(
            retention.for_kind(TopicKind::Presence),
            Some(DEFAULT_PRESENCE_RETENTION)
        );
        for kind in [
            TopicKind::Facts,
            TopicKind::Work,
            TopicKind::Alerts,
            TopicKind::Dead,
        ] {
            assert_eq!(retention.for_kind(kind), None);
        }
    }

    #[test]
    fn presence_gets_a_small_segment_by_default() {
        let config = IggyConfig::new("a", "u", SecretString::from(String::new()));
        assert_eq!(config.presence_segment_size_bytes, MIN_SEGMENT_SIZE_BYTES);
        assert_eq!(config.segment_size_bytes, 0);
        assert_eq!(
            check_segment_size(config.presence_segment_size_bytes),
            Ok(())
        );
        assert_eq!(config.seen_segment_size_bytes, 16 * 1024 * 1024);
        assert_eq!(check_segment_size(config.seen_segment_size_bytes), Ok(()));
    }

    #[test]
    fn durability_parses_and_prints_its_names() {
        for (text, durability) in [
            ("persisted", Durability::Persisted),
            ("replicated", Durability::Replicated),
            ("Persisted", Durability::Persisted),
            ("REPLICATED", Durability::Replicated),
        ] {
            assert_eq!(text.parse::<Durability>(), Ok(durability));
            assert_eq!(durability.to_string().parse::<Durability>(), Ok(durability));
        }
        for text in ["", "fsync", "persist", " persisted"] {
            assert!(text.parse::<Durability>().is_err(), "{text:?}");
        }
    }

    #[test]
    fn everything_but_presence_is_persisted_by_default() {
        let policy = DurabilityPolicy::default();
        assert_eq!(policy.for_kind(TopicKind::Presence), Durability::Replicated);
        for kind in [
            TopicKind::Facts,
            TopicKind::Work,
            TopicKind::Alerts,
            TopicKind::Dead,
        ] {
            assert_eq!(policy.for_kind(kind), Durability::Persisted);
        }
    }

    #[test]
    fn a_segment_size_is_zero_or_a_multiple_of_512_within_iggys_bounds() {
        for bytes in [
            0,
            MIN_SEGMENT_SIZE_BYTES,
            3 * 1024 * 1024,
            MAX_SEGMENT_SIZE_BYTES,
        ] {
            assert_eq!(check_segment_size(bytes), Ok(()), "{bytes}");
        }
        for bytes in [
            1,
            MIN_SEGMENT_SIZE_BYTES - 512,
            MIN_SEGMENT_SIZE_BYTES + 1,
            MAX_SEGMENT_SIZE_BYTES + 512,
        ] {
            assert!(check_segment_size(bytes).is_err(), "{bytes}");
        }
        assert_eq!(
            IggyConfig::new("h:1", "u", SecretString::from("p".to_owned())).segment_size_bytes,
            0
        );
    }

    #[test]
    fn sign_in_has_its_own_shorter_timeout_and_a_credential_gets_a_pool() {
        let config = IggyConfig::new("a", "u", SecretString::from(String::new()));
        assert!(config.signin_timeout < config.connect_timeout);
        assert!(config.session_clients >= 2);
    }

    #[test]
    fn debug_does_not_show_the_password() {
        let config = IggyConfig::new("host:1", "user", SecretString::from("hunter2".to_owned()));
        assert!(!format!("{config:?}").contains("hunter2"));
    }
}
