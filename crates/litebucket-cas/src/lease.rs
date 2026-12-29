use std::sync::Arc;

use chrono::Utc;
use serde::{Deserialize, Serialize};

use crate::client::{S3Client, S3Error};
use crate::store::BlockingObjectStore;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LeaseState {
    Active,
    Draining,
    Released,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LeaseRecord {
    pub holder_id: String,
    pub epoch: u64,
    pub state: LeaseState,
    pub yield_requested_by: Option<String>,
    pub final_txid: Option<String>,
    pub expires_at_ms: i64,
    pub updated_at_ms: i64,
}

impl LeaseRecord {
    pub fn is_expired(&self, now_ms: i64) -> bool {
        now_ms > self.expires_at_ms
    }

    pub fn can_be_claimed(&self, now_ms: i64) -> bool {
        self.state == LeaseState::Released || self.is_expired(now_ms)
    }

    /// `PreconditionFailed`: somebody else was faster, or is just writing it (409). Whoever hears that reads the lease again, and its holder and
    /// epoch say whose turn it is. So nobody gives up because of a 409, or takes somebody else's turn for theirs.
    fn written(self, key: &str, etag: Result<String, S3Error>) -> Result<LeaseSnapshot, S3Error> {
        match etag {
            Ok(etag) => Ok(LeaseSnapshot { record: self, etag }),
            Err(e) if e.is_refused_for_now() => Err(S3Error::PreconditionFailed(key.into())),
            Err(e) => Err(e),
        }
    }
}

#[derive(Debug, Clone)]
pub struct LeaseSnapshot {
    pub record: LeaseRecord,
    pub etag: String,
}

#[derive(Clone)]
pub struct FencedLease {
    s3: S3Client,
    key: String,
    ttl_ms: i64,
}

impl FencedLease {
    pub fn new(s3: S3Client, key: impl Into<String>, ttl_ms: i64) -> Self {
        Self {
            s3,
            key: key.into(),
            ttl_ms,
        }
    }

    pub fn key(&self) -> &str {
        &self.key
    }

    pub fn ttl_ms(&self) -> i64 {
        self.ttl_ms
    }

    pub fn now_ms() -> i64 {
        Utc::now().timestamp_millis()
    }

    pub async fn read(&self) -> Result<Option<LeaseSnapshot>, S3Error> {
        match self.s3.get_object(&self.key).await {
            Ok(obj) => {
                let record: LeaseRecord = serde_json::from_slice(&obj.body)?;
                Ok(Some(LeaseSnapshot {
                    record,
                    etag: obj.etag,
                }))
            }
            Err(S3Error::NotFound(_)) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Only if it's still as `etag` says, or if there's none yet (`None`).
    async fn write(&self, record: LeaseRecord, etag: Option<&str>) -> Result<LeaseSnapshot, S3Error> {
        let body = serde_json::to_vec(&record)?;
        let etag = match etag {
            Some(etag) => self.s3.put_if_match(&self.key, body, etag).await,
            None => self.s3.put_if_none_match(&self.key, body).await,
        };
        record.written(&self.key, etag)
    }

    /// Create the very first lease (`If-None-Match: *`). Fails with `PreconditionFailed` if another node created it first.
    pub async fn try_acquire_fresh(&self, holder_id: &str) -> Result<LeaseSnapshot, S3Error> {
        if self.ttl_ms <= 0 {
            return Err(S3Error::Config("lease ttl_ms must be > 0".into()));
        }
        let now = Self::now_ms();
        let record = LeaseRecord {
            holder_id: holder_id.to_string(),
            epoch: 1,
            state: LeaseState::Active,
            yield_requested_by: None,
            final_txid: None,
            expires_at_ms: now.saturating_add(self.ttl_ms),
            updated_at_ms: now,
        };
        self.write(record, None).await
    }

    /// Renew an active lease held by `holder_id` via `If-Match`.
    /// Also checks if a standby node wrote `yield_requested_by` into the lease!
    pub async fn renew(&self, current: &LeaseSnapshot) -> Result<LeaseSnapshot, S3Error> {
        if self.ttl_ms <= 0 {
            return Err(S3Error::Config("lease ttl_ms must be > 0".into()));
        }
        let now = Self::now_ms();
        let mut next = current.record.clone();
        next.expires_at_ms = now.saturating_add(self.ttl_ms);
        next.updated_at_ms = now;
        self.write(next, Some(&current.etag)).await
    }

    /// Standby node signals active primary to drain & yield cleanly (via `If-Match` CAS).
    pub async fn request_yield(
        &self,
        current: &LeaseSnapshot,
        requester_id: &str,
    ) -> Result<LeaseSnapshot, S3Error> {
        if current.record.yield_requested_by.as_deref() == Some(requester_id)
            || current.record.state != LeaseState::Active
        {
            return Ok(current.clone());
        }
        let mut next = current.record.clone();
        next.yield_requested_by = Some(requester_id.to_string());
        next.updated_at_ms = Self::now_ms();
        self.write(next, Some(&current.etag)).await
    }

    /// Active primary transitions to `Draining` before final sync, extending TTL for drain safety.
    pub async fn mark_draining(&self, current: &LeaseSnapshot) -> Result<LeaseSnapshot, S3Error> {
        if self.ttl_ms <= 0 {
            return Err(S3Error::Config("lease ttl_ms must be > 0".into()));
        }
        let now = Self::now_ms();
        let mut next = current.record.clone();
        next.state = LeaseState::Draining;
        next.expires_at_ms = now.saturating_add(self.ttl_ms);
        next.updated_at_ms = now;
        self.write(next, Some(&current.etag)).await
    }

    /// Active primary releases lease after final LTX sync, publishing exact `final_txid`.
    pub async fn release(
        &self,
        current: &LeaseSnapshot,
        final_txid: Option<String>,
    ) -> Result<LeaseSnapshot, S3Error> {
        let mut next = current.record.clone();
        next.state = LeaseState::Released;
        next.final_txid = final_txid;
        next.updated_at_ms = Self::now_ms();
        self.write(next, Some(&current.etag)).await
    }

    /// Standby node promotes itself atomically (`epoch + 1`) via `If-Match`,
    /// succeeding ONLY if the previous holder released or its TTL expired and nobody else claimed it first.
    pub async fn try_promote(
        &self,
        previous: &LeaseSnapshot,
        new_holder_id: &str,
    ) -> Result<LeaseSnapshot, S3Error> {
        if self.ttl_ms <= 0 {
            return Err(S3Error::Config("lease ttl_ms must be > 0".into()));
        }
        let now = Self::now_ms();
        if !previous.record.can_be_claimed(now) {
            return Err(S3Error::PreconditionFailed(self.key.clone()));
        }
        let next_epoch = previous
            .record
            .epoch
            .checked_add(1)
            .ok_or_else(|| S3Error::Config("lease epoch overflow".into()))?;
        let next = LeaseRecord {
            holder_id: new_holder_id.to_string(),
            epoch: next_epoch,
            state: LeaseState::Active,
            yield_requested_by: None,
            final_txid: previous.record.final_txid.clone(),
            expires_at_ms: now.saturating_add(self.ttl_ms),
            updated_at_ms: now,
        };
        self.write(next, Some(&previous.etag)).await
    }
}

/// Synchronous, clock-injectable `FencedLease` backed by any `BlockingObjectStore`.
/// Used by deterministic simulation to exercise the exact same CAS lease state machine
/// under per-node clock skew, drift, `SIGSTOP` freezes, and S3 fault injection.
#[derive(Clone)]
pub struct BlockingFencedLease {
    store: Arc<dyn BlockingObjectStore>,
    key: String,
    ttl_ms: i64,
    /// Mutation-testing hook (always `false` in production): when `true`, skips the
    /// `can_be_claimed` guard on `try_promote` so the DST mutant suite can verify detection.
    pub mutant_ignore_expiry: bool,
}

impl BlockingFencedLease {
    pub fn new(store: Arc<dyn BlockingObjectStore>, key: impl Into<String>, ttl_ms: i64) -> Self {
        Self {
            store,
            key: key.into(),
            ttl_ms,
            mutant_ignore_expiry: false,
        }
    }

    pub fn read(&self) -> Result<Option<LeaseSnapshot>, S3Error> {
        match self.store.get_object(&self.key) {
            Ok(obj) => {
                let record: LeaseRecord = serde_json::from_slice(&obj.body)?;
                Ok(Some(LeaseSnapshot {
                    record,
                    etag: obj.etag,
                }))
            }
            Err(S3Error::NotFound(_)) => Ok(None),
            Err(e) => Err(e),
        }
    }

    fn write(&self, record: LeaseRecord, etag: Option<&str>) -> Result<LeaseSnapshot, S3Error> {
        let body = serde_json::to_vec(&record)?;
        let etag = match etag {
            Some(etag) => self.store.put_if_match(&self.key, body, etag),
            None => self.store.put_if_none_match(&self.key, body),
        };
        record.written(&self.key, etag)
    }

    pub fn try_acquire_fresh(
        &self,
        holder_id: &str,
        now_ms: i64,
    ) -> Result<LeaseSnapshot, S3Error> {
        if self.ttl_ms <= 0 {
            return Err(S3Error::Config("lease ttl_ms must be > 0".into()));
        }
        let record = LeaseRecord {
            holder_id: holder_id.to_string(),
            epoch: 1,
            state: LeaseState::Active,
            yield_requested_by: None,
            final_txid: None,
            expires_at_ms: now_ms.saturating_add(self.ttl_ms),
            updated_at_ms: now_ms,
        };
        self.write(record, None)
    }

    pub fn renew(&self, current: &LeaseSnapshot, now_ms: i64) -> Result<LeaseSnapshot, S3Error> {
        if self.ttl_ms <= 0 {
            return Err(S3Error::Config("lease ttl_ms must be > 0".into()));
        }
        let mut next = current.record.clone();
        next.expires_at_ms = now_ms.saturating_add(self.ttl_ms);
        next.updated_at_ms = now_ms;
        self.write(next, Some(&current.etag))
    }

    pub fn request_yield(
        &self,
        current: &LeaseSnapshot,
        requester_id: &str,
        now_ms: i64,
    ) -> Result<LeaseSnapshot, S3Error> {
        if current.record.yield_requested_by.as_deref() == Some(requester_id)
            || current.record.state != LeaseState::Active
        {
            return Ok(current.clone());
        }
        let mut next = current.record.clone();
        next.yield_requested_by = Some(requester_id.to_string());
        next.updated_at_ms = now_ms;
        self.write(next, Some(&current.etag))
    }

    pub fn release(
        &self,
        current: &LeaseSnapshot,
        final_txid: Option<String>,
        now_ms: i64,
    ) -> Result<LeaseSnapshot, S3Error> {
        let mut next = current.record.clone();
        next.state = LeaseState::Released;
        next.final_txid = final_txid;
        next.updated_at_ms = now_ms;
        self.write(next, Some(&current.etag))
    }

    pub fn try_promote(
        &self,
        previous: &LeaseSnapshot,
        new_holder_id: &str,
        now_ms: i64,
    ) -> Result<LeaseSnapshot, S3Error> {
        if self.ttl_ms <= 0 {
            return Err(S3Error::Config("lease ttl_ms must be > 0".into()));
        }
        if !self.mutant_ignore_expiry && !previous.record.can_be_claimed(now_ms) {
            return Err(S3Error::PreconditionFailed(self.key.clone()));
        }
        let next_epoch = previous
            .record
            .epoch
            .checked_add(1)
            .ok_or_else(|| S3Error::Config("lease epoch overflow".into()))?;
        let next = LeaseRecord {
            holder_id: new_holder_id.to_string(),
            epoch: next_epoch,
            state: LeaseState::Active,
            yield_requested_by: None,
            final_txid: previous.record.final_txid.clone(),
            expires_at_ms: now_ms.saturating_add(self.ttl_ms),
            updated_at_ms: now_ms,
        };
        self.write(next, Some(&previous.etag))
    }
}
