//! The principals that have a credential.
//!
//! The registry is a projection of a log the server keeps in the broker where
//! no credential can reach it ([`mansio_core::Broker::system_append`]): a `created` record
//! for each credential issued and a `revoked` record for each withdrawn, and
//! `blocked` and `unblocked` for each block and unblock. On start the log is
//! read from the beginning and the registry rebuilt. That log is kept forever,
//! so it grows with the principals and their changes and never with their
//! activity: a request is a `seen` record in a log of its own, the first in
//! [`mansio_core::SystemLog::FirstSeen`], which is kept forever and holds one
//! per principal, and a later one in [`mansio_core::SystemLog::Seen`], which
//! keeps a record for a window. Nothing secret is in it: not the credential, only a
//! digest of it that finds the principal a presented credential belongs to
//! without asking the broker, and not the password of the broker user, which
//! nobody knows.
//!
//! A principal is keyed by its issuer and subject together, never by its
//! subject alone.

use std::collections::{HashMap, HashSet};
use std::sync::{Mutex, MutexGuard, PoisonError};

use mansio_core::{
    BrokerUser, ChangedBy, CredentialDigest, Grant, Issuer, Principal, PrincipalId, PrincipalInfo,
    PrincipalKind, PrincipalName, PrincipalSubject, RegisteredPrincipal, RegistryIssuer, TenantId,
    Timestamp, TopicPattern, Verb,
};
use serde::de::Error as _;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::ApiError;

/// The version of the record format written now. A record says which it is in
/// `v`; one without is version 1, which was written before the field was.
///
/// A later version that changes what a record means adds a number here and
/// keeps reading the earlier ones: a record that was valid when it was written
/// is a principal for as long as the log is kept. A record that only adds a
/// field an earlier server ignores keeps the version. A new kind of record
/// does not: `blocked` and `unblocked` are version 1 too, and a server from
/// before issuers fails its load on the first of them. Only an admin's block
/// or unblock writes one; a request writes `seen` records to logs of their
/// own, which an earlier server does not read, so serving traffic during a
/// rolling upgrade leaves the servers not yet upgraded working.
const VERSION: u64 = 1;

/// One record of the log.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub(crate) enum Entry {
    /// A credential was issued for the principal, as the broker's user.
    Created {
        principal: PrincipalInfo,
        user: BrokerUser,
        digest: CredentialDigest,
    },
    /// The principal's credential was withdrawn.
    Revoked { id: PrincipalId, at: Timestamp },
    /// The principal was blocked.
    Blocked {
        issuer: Issuer,
        subject: PrincipalSubject,
        by: Principal,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        by_issuer: Option<Issuer>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        by_subject: Option<PrincipalSubject>,
        at: Timestamp,
    },
    /// The principal was unblocked.
    Unblocked {
        issuer: Issuer,
        subject: PrincipalSubject,
        by: Principal,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        by_issuer: Option<Issuer>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        by_subject: Option<PrincipalSubject>,
        at: Timestamp,
    },
    /// The principal made a request with its credential: in the `first_seen`
    /// log its first, in the `seen` log a later one. None is written to the
    /// principals log.
    Seen {
        issuer: Issuer,
        subject: PrincipalSubject,
        at: Timestamp,
    },
}

/// A record as it is read: the shape of the version it was written in, with
/// fields it does not know ignored, and a scope not checked again.
#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum StoredEntry {
    Created {
        principal: StoredPrincipal,
        user: BrokerUser,
        digest: CredentialDigest,
    },
    Revoked {
        id: PrincipalId,
        at: Timestamp,
    },
    Blocked {
        issuer: Issuer,
        subject: PrincipalSubject,
        by: Principal,
        #[serde(default)]
        by_issuer: Option<Issuer>,
        #[serde(default)]
        by_subject: Option<PrincipalSubject>,
        at: Timestamp,
    },
    Unblocked {
        issuer: Issuer,
        subject: PrincipalSubject,
        by: Principal,
        #[serde(default)]
        by_issuer: Option<Issuer>,
        #[serde(default)]
        by_subject: Option<PrincipalSubject>,
        at: Timestamp,
    },
    Seen {
        issuer: Issuer,
        subject: PrincipalSubject,
        at: Timestamp,
    },
}

#[derive(Deserialize)]
struct StoredPrincipal {
    id: PrincipalId,
    /// Absent from a record written before principals had an issuer: every
    /// one of those is the local issuer's.
    #[serde(default)]
    issuer: Option<Issuer>,
    /// Absent from a record written before principals had a subject: the
    /// local issuer's subject is the id.
    #[serde(default)]
    subject: Option<PrincipalSubject>,
    kind: PrincipalKind,
    name: PrincipalName,
    tenant: TenantId,
    scopes: Vec<StoredGrant>,
    created_at: Timestamp,
    #[serde(default)]
    expires_at: Option<Timestamp>,
}

#[derive(Deserialize)]
struct StoredGrant {
    topic: TopicPattern,
    verbs: Vec<Verb>,
}

impl From<StoredEntry> for Entry {
    fn from(stored: StoredEntry) -> Self {
        match stored {
            StoredEntry::Created {
                principal,
                user,
                digest,
            } => Entry::Created {
                principal: PrincipalInfo {
                    id: principal.id,
                    issuer: principal.issuer.unwrap_or_else(Issuer::local),
                    subject: principal
                        .subject
                        .unwrap_or_else(|| PrincipalSubject::from(principal.id)),
                    kind: principal.kind,
                    name: principal.name,
                    tenant: principal.tenant,
                    scopes: principal
                        .scopes
                        .into_iter()
                        .map(|grant| Grant::from_stored(grant.topic, grant.verbs))
                        .collect(),
                    created_at: principal.created_at,
                    expires_at: principal.expires_at,
                },
                user,
                digest,
            },
            StoredEntry::Revoked { id, at } => Entry::Revoked { id, at },
            StoredEntry::Blocked {
                issuer,
                subject,
                by,
                by_issuer,
                by_subject,
                at,
            } => Entry::Blocked {
                issuer,
                subject,
                by,
                by_issuer,
                by_subject,
                at,
            },
            StoredEntry::Unblocked {
                issuer,
                subject,
                by,
                by_issuer,
                by_subject,
                at,
            } => Entry::Unblocked {
                issuer,
                subject,
                by,
                by_issuer,
                by_subject,
                at,
            },
            StoredEntry::Seen {
                issuer,
                subject,
                at,
            } => Entry::Seen {
                issuer,
                subject,
                at,
            },
        }
    }
}

impl Entry {
    pub(crate) fn encode(&self) -> Result<Vec<u8>, ApiError> {
        let mut value = serde_json::to_value(self).map_err(|reason| {
            tracing::error!(%reason, "a registry record did not serialize");
            ApiError::Internal
        })?;
        let Some(fields) = value.as_object_mut() else {
            tracing::error!("a registry record did not serialize to an object");
            return Err(ApiError::Internal);
        };
        fields.insert("v".to_owned(), VERSION.into());
        serde_json::to_vec(&value).map_err(|reason| {
            tracing::error!(%reason, "a registry record did not serialize");
            ApiError::Internal
        })
    }

    /// Read a record of any version up to this one. A scope in it is taken as
    /// it was stored, whatever the rules for a new one are now.
    ///
    /// # Errors
    ///
    /// Returns an error for a record that is not one, or was written by a
    /// version newer than this one.
    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, serde_json::Error> {
        let value: Value = serde_json::from_slice(bytes)?;
        let version = match value.get("v") {
            None => 1,
            Some(v) => v
                .as_u64()
                .ok_or_else(|| serde_json::Error::custom("the version `v` is not a number"))?,
        };
        if version == 0 || version > VERSION {
            return Err(serde_json::Error::custom(format!(
                "version {version} of the record format; this server reads up to {VERSION}"
            )));
        }
        Ok(serde_json::from_value::<StoredEntry>(value)?.into())
    }
}

/// What the registry knows of a principal beyond its credential: when it was
/// seen and whether it is blocked.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct Status {
    /// When it first made a request, in milliseconds since the Unix epoch.
    pub(crate) first_seen: Option<i64>,
    /// When it last made a request.
    pub(crate) last_seen: Option<i64>,
    /// Whether its first seen is in the `first_seen` log, or claimed for
    /// writing there.
    pub(crate) first_saved: bool,
    /// When a `seen` record was last written for it, or claimed for writing:
    /// read back from the logs, the latest time a record names, which is no
    /// later than when it was written.
    pub(crate) saved_seen: Option<i64>,
    /// Who blocked it and when, while it is blocked.
    pub(crate) blocked: Option<ChangedBy>,
    /// Who last blocked it and when, kept after it is unblocked.
    pub(crate) last_blocked: Option<ChangedBy>,
    /// Who last unblocked it and when.
    pub(crate) unblocked: Option<ChangedBy>,
}

/// A principal and the broker's user behind its credential.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Record {
    pub(crate) info: PrincipalInfo,
    pub(crate) user: BrokerUser,
    /// Of the credential, to find this principal by.
    pub(crate) digest: CredentialDigest,
    pub(crate) status: Status,
}

impl Record {
    /// A principal that has not been seen and is not blocked.
    pub(crate) fn new(info: PrincipalInfo, user: BrokerUser, digest: CredentialDigest) -> Self {
        Self {
            info,
            user,
            digest,
            status: Status::default(),
        }
    }

    /// Whether the credential has stopped working at `now`, in milliseconds
    /// since the Unix epoch.
    pub(crate) fn expired(&self, now: i64) -> bool {
        self.info
            .expires_at
            .as_ref()
            .and_then(Timestamp::unix_millis)
            .is_some_and(|expires| expires <= now)
    }

    /// What the broker lets the principal do: nothing while it is blocked,
    /// its scopes otherwise.
    pub(crate) fn effective_grants(&self) -> &[Grant] {
        if self.status.blocked.is_some() {
            &[]
        } else {
            &self.info.scopes
        }
    }

    /// The issuer and the subject: what the principal is.
    pub(crate) fn key(&self) -> Key {
        key_of(&self.info)
    }

    /// The principal as the registry lists it.
    pub(crate) fn registered(&self) -> RegisteredPrincipal {
        let at = |millis: Option<i64>| millis.and_then(|at| Timestamp::from_unix_millis(at).ok());
        RegisteredPrincipal {
            issuer: self.info.issuer.clone(),
            subject: self.info.subject.clone(),
            display_name: self.info.name.clone(),
            kind: self.info.kind.clone(),
            tenant: self.info.tenant.clone(),
            id: self.info.id,
            claims: serde_json::Map::new(),
            scopes: self.info.scopes.clone(),
            created_at: self.info.created_at.clone(),
            expires_at: self.info.expires_at.clone(),
            first_seen: at(self.status.first_seen),
            last_seen: at(self.status.last_seen),
            blocked: self.status.blocked.clone(),
            last_blocked: self.status.last_blocked.clone(),
            unblocked: self.status.unblocked.clone(),
        }
    }
}

/// A principal is its issuer and its subject.
pub(crate) type Key = (Issuer, PrincipalSubject);

/// A `seen` record to write, claimed so that no other request writes it too.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Claim {
    /// The first seen, for the `first_seen` log; otherwise a later one, for
    /// the `seen` log.
    pub(crate) first: bool,
    /// The time the record names, in milliseconds since the Unix epoch.
    pub(crate) at: i64,
    /// When it was claimed.
    claimed: i64,
    /// When a record was last written before it, to go back to if the write
    /// fails.
    previous: Option<i64>,
}

fn key_of(info: &PrincipalInfo) -> Key {
    (info.issuer.clone(), info.subject.clone())
}

/// A principal's credential is also named by its kind and name within its
/// tenant, which no two current principals share.
type Name = (TenantId, Principal);

#[derive(Debug, Default)]
struct Inner {
    by_key: HashMap<Key, Record>,
    by_id: HashMap<PrincipalId, Key>,
    by_digest: HashMap<CredentialDigest, Key>,
    /// Names in use, including those of principals being issued, so that two
    /// requests for one name do not both succeed.
    names: HashSet<Name>,
}

/// The principals that have a credential now.
#[derive(Debug, Default)]
pub(crate) struct Registry {
    inner: Mutex<Inner>,
}

fn name_of(info: &PrincipalInfo) -> Name {
    (info.tenant.clone(), info.principal())
}

impl Registry {
    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Forget everything, before the log is read again.
    pub(crate) fn clear(&self) {
        *self.lock() = Inner::default();
    }

    /// Take a record of the log into account.
    pub(crate) fn apply(&self, entry: Entry) {
        match entry {
            Entry::Created {
                principal,
                user,
                digest,
            } => self.insert(Record::new(principal, user, digest)),
            Entry::Revoked { id, .. } => {
                self.remove(id);
            }
            Entry::Blocked {
                issuer,
                subject,
                by,
                by_issuer,
                by_subject,
                at,
            } => self.update(&(issuer, subject), |status| {
                let change = ChangedBy {
                    by,
                    by_issuer,
                    by_subject,
                    at,
                };
                status.last_blocked = Some(change.clone());
                status.blocked = Some(change);
            }),
            Entry::Unblocked {
                issuer,
                subject,
                by,
                by_issuer,
                by_subject,
                at,
            } => self.update(&(issuer, subject), |status| {
                status.blocked = None;
                status.unblocked = Some(ChangedBy {
                    by,
                    by_issuer,
                    by_subject,
                    at,
                });
            }),
            // Not written to this log: one found here is read as a first seen.
            Entry::Seen {
                issuer,
                subject,
                at,
            } => self.seen(&(issuer, subject), &at, true),
        }
    }

    /// Take a record of the `first_seen` log (`first`) or of the `seen` log
    /// into account. Only `seen` records are written there; anything else is
    /// ignored.
    pub(crate) fn apply_seen(&self, entry: Entry, first: bool) {
        if let Entry::Seen {
            issuer,
            subject,
            at,
        } = entry
        {
            self.seen(&(issuer, subject), &at, first);
        }
    }

    /// A `seen` record: from the `first_seen` log it is the first seen, kept
    /// for good; from the `seen` log a later one.
    fn seen(&self, key: &Key, at: &Timestamp, first: bool) {
        let Some(at) = at.unix_millis() else { return };
        self.update(key, |status| {
            status.first_seen = Some(status.first_seen.map_or(at, |old| old.min(at)));
            status.last_seen = Some(status.last_seen.map_or(at, |old| old.max(at)));
            status.saved_seen = Some(status.saved_seen.map_or(at, |old| old.max(at)));
            status.first_saved |= first;
        });
    }

    /// Change the status of a principal, if there is one by that key.
    fn update(&self, key: &Key, change: impl FnOnce(&mut Status)) {
        if let Some(record) = self.lock().by_key.get_mut(key) {
            change(&mut record.status);
        }
    }

    /// Claim the name for a principal about to be issued: a conflict if it is
    /// taken.
    pub(crate) fn reserve(&self, tenant: &TenantId, principal: &Principal) -> Result<(), ApiError> {
        if self
            .lock()
            .names
            .insert((tenant.clone(), principal.clone()))
        {
            Ok(())
        } else {
            Err(ApiError::Conflict(format!(
                "{principal} already has a credential in {tenant}"
            )))
        }
    }

    /// Give up a name that was reserved and never used.
    pub(crate) fn release(&self, tenant: &TenantId, principal: &Principal) {
        self.lock()
            .names
            .remove(&(tenant.clone(), principal.clone()));
    }

    /// Add a principal. Its name is reserved from now on. A principal that is
    /// already there, read again from the log, keeps its status.
    pub(crate) fn insert(&self, mut record: Record) {
        let mut inner = self.lock();
        let key = record.key();
        if let Some(old) = inner.by_key.remove(&key) {
            inner.by_digest.remove(&old.digest);
            inner.by_id.remove(&old.info.id);
            record.status = old.status;
        }
        if let Some(old_key) = inner.by_id.remove(&record.info.id)
            && let Some(old) = inner.by_key.remove(&old_key)
        {
            inner.by_digest.remove(&old.digest);
        }
        inner.names.insert(name_of(&record.info));
        inner.by_digest.insert(record.digest, key.clone());
        inner.by_id.insert(record.info.id, key.clone());
        inner.by_key.insert(key, record);
    }

    /// Take a principal out, and free its name.
    pub(crate) fn remove(&self, id: PrincipalId) -> Option<Record> {
        let mut inner = self.lock();
        let key = inner.by_id.remove(&id)?;
        let record = inner.by_key.remove(&key)?;
        inner.by_digest.remove(&record.digest);
        inner.names.remove(&name_of(&record.info));
        Some(record)
    }

    pub(crate) fn get(&self, id: PrincipalId) -> Option<Record> {
        let inner = self.lock();
        inner.by_key.get(inner.by_id.get(&id)?).cloned()
    }

    /// The principal an issuer and a subject name.
    pub(crate) fn by_key(&self, key: &Key) -> Option<Record> {
        self.lock().by_key.get(key).cloned()
    }

    /// The principal a credential was issued to, found by its digest.
    pub(crate) fn by_digest(&self, digest: &CredentialDigest) -> Option<Record> {
        let inner = self.lock();
        inner.by_key.get(inner.by_digest.get(digest)?).cloned()
    }

    /// Note that the principal made a request at `now`. Says which `seen`
    /// record should be written, if any: the first seen to the `first_seen`
    /// log, once; then to the `seen` log, once `every` milliseconds have
    /// passed since the last record. Saying so claims it, so that requests at
    /// the same moment write one record and not one each; a write that fails
    /// gives the claim back with [`Registry::unclaim`].
    pub(crate) fn saw(&self, key: &Key, now: i64, every: i64) -> Option<Claim> {
        let mut inner = self.lock();
        let status = &mut inner.by_key.get_mut(key)?.status;
        let first = *status.first_seen.get_or_insert(now);
        status.last_seen = Some(status.last_seen.map_or(now, |last| last.max(now)));
        let previous = status.saved_seen;
        let soon = previous.is_some_and(|saved| now.saturating_sub(saved) < every);
        if !status.first_saved {
            // A first seen whose write failed is tried again an interval
            // later, not at every request.
            if soon {
                return None;
            }
            status.first_saved = true;
            status.saved_seen = Some(previous.map_or(now, |saved| saved.max(now)));
            return Some(Claim {
                first: true,
                at: first,
                claimed: now,
                previous,
            });
        }
        if soon {
            return None;
        }
        status.saved_seen = Some(now);
        Some(Claim {
            first: false,
            at: now,
            claimed: now,
            previous,
        })
    }

    /// Give back a claim whose record could not be written. A first seen is
    /// claimed again by a request an interval later, and written with the
    /// time it names, not the later one; any other is claimed again at once,
    /// for the next sweep.
    pub(crate) fn unclaim(&self, key: &Key, claim: &Claim) {
        self.update(key, |status| {
            if claim.first {
                status.first_saved = false;
            } else if status.saved_seen == Some(claim.claimed) {
                status.saved_seen = claim.previous;
            }
        });
    }

    /// The principals whose last seen is only in the `seen` log and was last
    /// written there `older_than` milliseconds or more before `now`, to be
    /// written again before the log drops it. Each is claimed, as by
    /// [`Registry::saw`]. One whose last seen is its first seen is left: the
    /// `first_seen` log keeps that for good.
    pub(crate) fn stale(&self, now: i64, older_than: i64) -> Vec<(Record, Claim)> {
        let mut inner = self.lock();
        let mut stale = Vec::new();
        for record in inner.by_key.values_mut() {
            let status = &mut record.status;
            let Some(last) = status.last_seen else {
                continue;
            };
            if !status.first_saved
                || status.first_seen == Some(last)
                || status
                    .saved_seen
                    .is_some_and(|saved| now.saturating_sub(saved) < older_than)
            {
                continue;
            }
            let previous = status.saved_seen;
            status.saved_seen = Some(now);
            stale.push((
                record.clone(),
                Claim {
                    first: false,
                    at: last,
                    claimed: now,
                    previous,
                },
            ));
        }
        stale
    }

    /// Every principal, oldest first.
    pub(crate) fn all(&self) -> Vec<Record> {
        let mut records: Vec<Record> = self.lock().by_key.values().cloned().collect();
        records.sort_by(|a, b| {
            let issued = |record: &Record| record.info.created_at.unix_millis();
            issued(a)
                .cmp(&issued(b))
                .then_with(|| a.info.id.cmp(&b.info.id))
        });
        records
    }

    /// The principals of the tenant, or of every tenant, oldest first.
    pub(crate) fn list(&self, tenant: Option<&TenantId>) -> Vec<PrincipalInfo> {
        self.all()
            .into_iter()
            .filter(|record| tenant.is_none_or(|tenant| record.info.tenant == *tenant))
            .map(|record| record.info)
            .collect()
    }

    /// Every issuer, the local one first and always there, each with its
    /// principals oldest first.
    pub(crate) fn issuers(&self) -> Vec<RegistryIssuer> {
        let mut issuers = vec![RegistryIssuer {
            issuer: Issuer::local(),
            principals: Vec::new(),
        }];
        for record in self.all() {
            let principal = record.registered();
            match issuers
                .iter_mut()
                .find(|issuer| issuer.issuer == principal.issuer)
            {
                Some(issuer) => issuer.principals.push(principal),
                None => issuers.push(RegistryIssuer {
                    issuer: principal.issuer.clone(),
                    principals: vec![principal],
                }),
            }
        }
        issuers
    }

    /// The principals whose credential has expired at `now`.
    pub(crate) fn expired(&self, now: i64) -> Vec<PrincipalId> {
        self.all()
            .into_iter()
            .filter(|record| record.expired(now))
            .map(|record| record.info.id)
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use mansio_core::{Credential, Grant, Verb};
    use serde_json::json;

    use super::*;

    fn digest(token: &str) -> CredentialDigest {
        Credential::new(token).digest()
    }

    fn info(name: &str, tenant: &str, created: &str, expires: Option<&str>) -> PrincipalInfo {
        let id = PrincipalId::generate();
        PrincipalInfo {
            id,
            issuer: Issuer::local(),
            subject: id.into(),
            kind: "agent".parse().unwrap(),
            name: name.parse().unwrap(),
            tenant: tenant.parse().unwrap(),
            scopes: vec![Grant::new("alerts".parse().unwrap(), [Verb::Subscribe]).unwrap()],
            created_at: created.parse().unwrap(),
            expires_at: expires.map(|at| at.parse().unwrap()),
        }
    }

    fn created(info: &PrincipalInfo, user: u32) -> Entry {
        Entry::Created {
            principal: info.clone(),
            user: BrokerUser(user),
            digest: digest(&format!("token-{user}")),
        }
    }

    fn record(info: &PrincipalInfo, user: u32) -> Record {
        Record::new(
            info.clone(),
            BrokerUser(user),
            digest(&format!("token-{user}")),
        )
    }

    fn admin() -> Principal {
        "service:mansio".parse().unwrap()
    }

    #[test]
    fn a_record_of_the_log_round_trips_and_names_no_secret() {
        let principal = info("a", "acme", "2026-10-26T12:00:00Z", None);
        let at: Timestamp = "2026-10-26T13:00:00Z".parse().unwrap();
        for entry in [
            created(&principal, 7),
            Entry::Revoked {
                id: principal.id,
                at: at.clone(),
            },
            Entry::Blocked {
                issuer: principal.issuer.clone(),
                subject: principal.subject.clone(),
                by: admin(),
                by_issuer: None,
                by_subject: None,
                at: at.clone(),
            },
            Entry::Unblocked {
                issuer: principal.issuer.clone(),
                subject: principal.subject.clone(),
                by: admin(),
                by_issuer: None,
                by_subject: None,
                at: at.clone(),
            },
            Entry::Seen {
                issuer: principal.issuer.clone(),
                subject: principal.subject.clone(),
                at,
            },
        ] {
            let bytes = entry.encode().unwrap();
            assert_eq!(Entry::decode(&bytes).unwrap(), entry);
        }
        let text = String::from_utf8(created(&principal, 7).encode().unwrap()).unwrap();
        assert!(text.contains(r#""op":"created""#), "{text}");
        assert!(text.contains(r#""issuer":"local""#), "{text}");
        assert!(text.contains(&digest("token-7").to_string()), "{text}");
        assert!(!text.contains("token-7"), "{text}");
        assert!(Entry::decode(b"not json").is_err());
        assert!(Entry::decode(br#"{"op":"other"}"#).is_err());
    }

    #[test]
    fn a_record_says_which_version_of_the_format_it_is() {
        let principal = info("a", "acme", "2026-10-26T12:00:00Z", None);
        let text = String::from_utf8(created(&principal, 7).encode().unwrap()).unwrap();
        let written: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(written["v"], 1, "{text}");
        let revoked = Entry::Revoked {
            id: principal.id,
            at: "2026-10-26T13:00:00Z".parse().unwrap(),
        };
        let written: serde_json::Value =
            serde_json::from_slice(&revoked.encode().unwrap()).unwrap();
        assert_eq!(written["v"], 1);
    }

    /// A `created` record as an earlier version wrote it, with the fields and
    /// the scopes the test gives.
    fn old_record(version: Option<serde_json::Value>, scopes: serde_json::Value) -> Vec<u8> {
        let mut record = json!({
            "op": "created",
            "principal": {
                "id": PrincipalId::generate().to_string(),
                "kind": "agent",
                "name": "builder",
                "tenant": "acme",
                "scopes": scopes,
                "created_at": "2026-10-26T12:00:00Z",
                "a_field_a_later_version_added": true,
            },
            "user": 4,
            "digest": digest("token-4").to_string(),
            "another_field": [1, 2],
        });
        if let Some(version) = version {
            record["v"] = version;
        }
        serde_json::to_vec(&record).unwrap()
    }

    #[test]
    fn a_record_of_an_earlier_version_is_read_whatever_has_been_added_to_the_format() {
        let scopes = json!([{"topic": "alerts", "verbs": ["subscribe"], "note": "ignored"}]);
        // No `v` is version 1; fields it does not know are ignored.
        for version in [None, Some(json!(1))] {
            let entry = Entry::decode(&old_record(version, scopes.clone())).unwrap();
            let Entry::Created {
                principal, user, ..
            } = entry
            else {
                panic!("a created record");
            };
            assert_eq!(user, BrokerUser(4));
            assert_eq!(principal.name.to_string(), "builder");
            assert_eq!(principal.scopes.len(), 1);
        }
    }

    #[test]
    fn a_principal_recorded_before_issuers_is_the_local_issuers_with_its_id_as_subject() {
        let scopes = json!([{"topic": "alerts", "verbs": ["subscribe"]}]);
        let Entry::Created { principal, .. } = Entry::decode(&old_record(None, scopes)).unwrap()
        else {
            panic!("a created record");
        };
        assert_eq!(principal.issuer, Issuer::local());
        assert_eq!(principal.issuer.as_str(), "local");
        assert_eq!(principal.subject.as_str(), principal.id.to_string());
    }

    #[test]
    fn a_scope_that_todays_rules_would_refuse_is_still_the_principals_scope() {
        // Neither would be made now: only mansio publishes to `facts.work`,
        // and `claim` applies to work topics. Both were valid once.
        let scopes = json!([
            {"topic": "facts.work", "verbs": ["publish", "subscribe"]},
            {"topic": "alerts", "verbs": ["claim"]},
        ]);
        let Entry::Created { principal, .. } = Entry::decode(&old_record(None, scopes)).unwrap()
        else {
            panic!("a created record");
        };
        assert_eq!(principal.scopes.len(), 2);
        let facts_work: mansio_core::Topic = "facts.work".parse().unwrap();
        assert!(!mansio_core::allows(
            &principal.scopes,
            mansio_core::Action::Send,
            &facts_work
        ));
        assert!(mansio_core::allows(
            &principal.scopes,
            mansio_core::Action::Poll,
            &facts_work
        ));
    }

    #[test]
    fn a_record_of_a_later_version_or_without_a_meaning_is_not_read() {
        let scopes = json!([{"topic": "alerts", "verbs": ["subscribe"]}]);
        for version in [json!(2), json!(0), json!("1"), json!(null)] {
            let error = Entry::decode(&old_record(Some(version.clone()), scopes.clone()))
                .unwrap_err()
                .to_string();
            assert!(error.contains("version"), "{version}: {error}");
        }
        // And what is not a record of any version.
        assert!(Entry::decode(br#"{"op":"created","principal":"x"}"#).is_err());
        assert!(Entry::decode(b"").is_err());
    }

    #[test]
    fn replaying_the_log_leaves_the_principals_not_revoked() {
        let registry = Registry::default();
        let a = info("a", "acme", "2026-10-26T12:00:00Z", None);
        let b = info("b", "acme", "2026-10-26T12:01:00Z", None);
        let c = info("c", "other", "2026-10-26T12:02:00Z", None);
        for entry in [
            created(&a, 1),
            created(&b, 2),
            Entry::Revoked {
                id: a.id,
                at: "2026-10-26T12:30:00Z".parse().unwrap(),
            },
            created(&c, 3),
        ] {
            registry.apply(entry);
        }
        assert!(registry.get(a.id).is_none());
        assert_eq!(registry.get(b.id).unwrap().user, BrokerUser(2));
        assert_eq!(registry.by_digest(&digest("token-3")).unwrap().info, c);
        assert!(registry.by_digest(&digest("token-1")).is_none(), "revoked");
        assert!(registry.by_digest(&digest("token-9")).is_none(), "unknown");
        let names: Vec<String> = registry
            .list(None)
            .iter()
            .map(|p| p.name.to_string())
            .collect();
        assert_eq!(names, ["b", "c"]);
        let acme = registry.list(Some(&"acme".parse().unwrap()));
        assert_eq!(acme, vec![b]);
    }

    #[test]
    fn the_same_subject_under_two_issuers_is_two_principals() {
        let registry = Registry::default();
        let local = info("a", "acme", "2026-10-26T12:00:00Z", None);
        let mut outside = info("b", "acme", "2026-10-26T12:01:00Z", None);
        outside.issuer = "https://idp.example.com".parse().unwrap();
        outside.subject = local.subject.clone();
        registry.apply(created(&local, 1));
        registry.apply(created(&outside, 2));

        assert_eq!(registry.all().len(), 2);
        let found = |issuer: &Issuer| {
            registry
                .by_key(&(issuer.clone(), local.subject.clone()))
                .unwrap()
                .info
        };
        assert_eq!(found(&local.issuer), local);
        assert_eq!(found(&outside.issuer), outside);
        // A block names one of them.
        registry.apply(Entry::Blocked {
            issuer: outside.issuer.clone(),
            subject: outside.subject.clone(),
            by: admin(),
            by_issuer: None,
            by_subject: None,
            at: "2026-10-26T12:02:00Z".parse().unwrap(),
        });
        assert!(registry.get(outside.id).unwrap().status.blocked.is_some());
        assert!(registry.get(local.id).unwrap().status.blocked.is_none());
        // The list shows each under its issuer, the local one first.
        let issuers = registry.issuers();
        let shape: Vec<(&str, Vec<&str>)> = issuers
            .iter()
            .map(|issuer| {
                (
                    issuer.issuer.as_str(),
                    issuer
                        .principals
                        .iter()
                        .map(|p| p.display_name.as_str())
                        .collect(),
                )
            })
            .collect();
        assert_eq!(
            shape,
            [("local", vec!["a"]), ("https://idp.example.com", vec!["b"])]
        );
        // Revoking one leaves the other.
        registry.remove(local.id).unwrap();
        assert_eq!(found(&outside.issuer), outside);
    }

    #[test]
    fn block_unblock_and_seen_replay_and_survive_reading_the_creation_again() {
        let registry = Registry::default();
        let a = info("a", "acme", "2026-10-26T12:00:00Z", None);
        let key = (a.issuer.clone(), a.subject.clone());
        let at = |text: &str| text.parse::<Timestamp>().unwrap();
        let millis = |text: &str| at(text).unix_millis().unwrap();
        for entry in [
            created(&a, 1),
            Entry::Seen {
                issuer: a.issuer.clone(),
                subject: a.subject.clone(),
                at: at("2026-10-26T12:05:00Z"),
            },
            Entry::Blocked {
                issuer: a.issuer.clone(),
                subject: a.subject.clone(),
                by: admin(),
                by_issuer: None,
                by_subject: None,
                at: at("2026-10-26T12:10:00Z"),
            },
            Entry::Seen {
                issuer: a.issuer.clone(),
                subject: a.subject.clone(),
                at: at("2026-10-26T12:07:00Z"),
            },
        ] {
            registry.apply(entry);
        }
        let status = registry.by_key(&key).unwrap().status;
        assert_eq!(status.first_seen, Some(millis("2026-10-26T12:05:00Z")));
        assert_eq!(status.last_seen, Some(millis("2026-10-26T12:07:00Z")));
        assert_eq!(
            status.blocked,
            Some(ChangedBy {
                by: admin(),
                by_issuer: None,
                by_subject: None,
                at: at("2026-10-26T12:10:00Z")
            })
        );
        // The server that wrote the creation reads it again from the log.
        registry.apply(created(&a, 1));
        assert_eq!(registry.by_key(&key).unwrap().status, status);

        registry.apply(Entry::Unblocked {
            issuer: a.issuer.clone(),
            subject: a.subject.clone(),
            by: admin(),
            by_issuer: None,
            by_subject: None,
            at: at("2026-10-26T12:20:00Z"),
        });
        let listed = registry.by_key(&key).unwrap().registered();
        assert_eq!(listed.blocked, None);
        assert_eq!(
            listed.last_blocked,
            Some(ChangedBy {
                by: admin(),
                by_issuer: None,
                by_subject: None,
                at: at("2026-10-26T12:10:00Z")
            })
        );
        assert_eq!(listed.unblocked.unwrap().at, at("2026-10-26T12:20:00Z"));
        assert_eq!(listed.first_seen, Some(at("2026-10-26T12:05:00Z")));
        assert!(listed.claims.is_empty());
    }

    #[test]
    fn a_request_moves_last_seen_and_asks_for_a_record_once_an_interval() {
        let registry = Registry::default();
        let a = info("a", "acme", "2026-10-26T12:00:00Z", None);
        let key = (a.issuer.clone(), a.subject.clone());
        registry.insert(record(&a, 1));
        let first = registry.saw(&key, 1_000, 60_000).unwrap();
        assert!(first.first, "the first goes to the first_seen log");
        assert_eq!(first.at, 1_000);
        assert_eq!(registry.saw(&key, 2_000, 60_000), None);
        assert_eq!(registry.saw(&key, 60_999, 60_000), None);
        let later = registry.saw(&key, 61_000, 60_000).unwrap();
        assert!(!later.first, "a later one goes to the seen log");
        assert_eq!(later.at, 61_000);
        let status = registry.by_key(&key).unwrap().status;
        assert_eq!(status.first_seen, Some(1_000));
        assert_eq!(status.last_seen, Some(61_000));
        let unknown = (
            Issuer::local(),
            PrincipalSubject::from(PrincipalId::generate()),
        );
        assert_eq!(registry.saw(&unknown, 1_000, 60_000), None);
    }

    #[test]
    fn a_record_that_could_not_be_written_is_claimed_again_by_the_next_request() {
        let registry = Registry::default();
        let a = info("a", "acme", "2026-10-26T12:00:00Z", None);
        let key = (a.issuer.clone(), a.subject.clone());
        registry.insert(record(&a, 1));
        let first = registry.saw(&key, 1_000, 60_000).unwrap();
        registry.unclaim(&key, &first);
        // Not at every request: an interval later.
        assert_eq!(registry.saw(&key, 2_000, 60_000), None);
        let again = registry.saw(&key, 61_000, 60_000).unwrap();
        assert!(again.first);
        assert_eq!(again.at, 1_000, "the first seen is when it first asked");
        let later = registry.saw(&key, 130_000, 60_000).unwrap();
        assert!(!later.first);
        registry.unclaim(&key, &later);
        let retried = registry.saw(&key, 131_000, 60_000).unwrap();
        assert!(!retried.first);
        assert_eq!(retried.at, 131_000);
    }

    #[test]
    fn an_idle_principals_last_seen_is_written_again_before_the_seen_log_drops_it() {
        let registry = Registry::default();
        let a = info("a", "acme", "2026-10-26T12:00:00Z", None);
        let b = info("b", "acme", "2026-10-26T12:00:00Z", None);
        let key = (a.issuer.clone(), a.subject.clone());
        let only_once = (b.issuer.clone(), b.subject.clone());
        registry.insert(record(&a, 1));
        registry.insert(record(&b, 2));
        registry.saw(&key, 1_000, 60_000).unwrap();
        registry.saw(&key, 61_000, 60_000).unwrap();
        // b asked once: the first_seen log keeps that for good.
        registry.saw(&only_once, 1_000, 60_000).unwrap();
        assert!(registry.stale(100_000, 50_000).is_empty(), "too soon");
        let stale = registry.stale(111_000, 50_000);
        assert_eq!(stale.len(), 1);
        let (found, claim) = &stale[0];
        assert_eq!(found.info, a);
        assert!(!claim.first);
        assert_eq!(claim.at, 61_000, "the last seen, as it was");
        assert!(registry.stale(111_000, 50_000).is_empty(), "claimed");
        registry.unclaim(&key, claim);
        assert_eq!(registry.stale(111_000, 50_000).len(), 1, "given back");
    }

    #[test]
    fn the_seen_log_moves_last_seen_and_the_first_seen_log_keeps_the_first() {
        let registry = Registry::default();
        let a = info("a", "acme", "2026-10-26T12:00:00Z", None);
        let key = (a.issuer.clone(), a.subject.clone());
        let at = |text: &str| text.parse::<Timestamp>().unwrap();
        let seen = |text: &str| Entry::Seen {
            issuer: a.issuer.clone(),
            subject: a.subject.clone(),
            at: at(text),
        };
        registry.apply(created(&a, 1));
        registry.apply_seen(seen("2026-10-26T12:05:00Z"), true);
        registry.apply_seen(seen("2026-10-27T09:00:00Z"), false);
        // Only `seen` counts in the seen logs.
        registry.apply_seen(
            Entry::Revoked {
                id: a.id,
                at: at("2026-10-27T10:00:00Z"),
            },
            false,
        );
        let status = registry.by_key(&key).unwrap().status;
        assert_eq!(status.first_seen, at("2026-10-26T12:05:00Z").unix_millis());
        assert_eq!(status.last_seen, at("2026-10-27T09:00:00Z").unix_millis());
        assert!(status.first_saved);
        assert!(registry.get(a.id).is_some());
        // Read back, the first is not written again.
        let now = at("2026-10-27T09:30:00Z").unix_millis().unwrap();
        assert_eq!(registry.saw(&key, now, 3_600_000), None);
    }

    #[test]
    fn a_name_is_taken_by_a_principal_in_its_tenant_until_it_is_revoked() {
        let registry = Registry::default();
        let a = info("a", "acme", "2026-10-26T12:00:00Z", None);
        registry.insert(record(&a, 1));
        let tenant: TenantId = "acme".parse().unwrap();
        assert!(matches!(
            registry.reserve(&tenant, &a.principal()),
            Err(ApiError::Conflict(_))
        ));
        // The same name in another tenant is another principal.
        registry
            .reserve(&"other".parse().unwrap(), &a.principal())
            .unwrap();
        registry.remove(a.id).unwrap();
        registry.reserve(&tenant, &a.principal()).unwrap();
        assert!(matches!(
            registry.reserve(&tenant, &a.principal()),
            Err(ApiError::Conflict(_))
        ));
        registry.release(&tenant, &a.principal());
        registry.reserve(&tenant, &a.principal()).unwrap();
    }

    #[test]
    fn expiry_is_judged_against_the_time_given() {
        let registry = Registry::default();
        let forever = info("forever", "acme", "2026-10-26T12:00:00Z", None);
        let short = info(
            "short",
            "acme",
            "2026-10-26T12:00:00Z",
            Some("2026-10-26T12:00:10Z"),
        );
        registry.insert(record(&forever, 1));
        registry.insert(record(&short, 2));
        let at = |text: &str| text.parse::<Timestamp>().unwrap().unix_millis().unwrap();
        assert!(registry.expired(at("2026-10-26T12:00:09Z")).is_empty());
        assert_eq!(registry.expired(at("2026-10-26T12:00:10Z")), [short.id]);
        assert_eq!(registry.expired(at("2030-01-01T00:00:00Z")), [short.id]);
        assert!(!registry.get(forever.id).unwrap().expired(i64::MAX));
    }

    #[test]
    fn clearing_forgets_everything_including_names() {
        let registry = Registry::default();
        let a = info("a", "acme", "2026-10-26T12:00:00Z", None);
        registry.apply(created(&a, 1));
        registry.clear();
        assert!(registry.all().is_empty());
        registry.reserve(&a.tenant, &a.principal()).unwrap();
    }
}
