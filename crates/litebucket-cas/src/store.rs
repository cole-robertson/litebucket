use std::time::Instant;

use bytes::Bytes;

use crate::client::{BlockingS3Client, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use crate::on_the_way::StillOnTheWay;

/// Storage-backend trait for S3/R2 conditional writes and Range reads.
/// Production uses `BlockingS3Client` (real HTTP/SigV4); deterministic simulation uses
/// an in-memory fault-injecting `SimulatedS3` so the exact same VFS, LTX codec, and lease
/// state machine run under seeded DST without mocks or rewrites.
pub trait BlockingObjectStore: Send + Sync {
    /// The stopwatch of this server, for everything about the write lease. In the simulator, each server has a stopwatch and a clock of its own.
    fn now(&self) -> Instant {
        Instant::now()
    }
    /// The clock of this server, in milliseconds since 1970.
    fn unix_ms(&self) -> i64 {
        chrono::Utc::now().timestamp_millis()
    }
    fn ensure_bucket(&self) -> Result<(), S3Error>;
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error>;
    /// Conditional GET with `If-None-Match: <etag>`. Returns `Ok(None)` when the object's ETag
    /// still matches (`304 Not Modified`, zero bytes downloaded). Defaults to unconditional `get_object`.
    fn get_object_if_none_match(
        &self,
        key: &str,
        etag: &str,
    ) -> Result<Option<ObjectData>, S3Error> {
        let obj = self.get_object(key)?;
        if !etag.is_empty() && obj.etag == etag {
            Ok(None)
        } else {
            Ok(Some(obj))
        }
    }
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error>;
    /// `get_range`, and the ETag that came with the answer: empty if it had none. LiteBucket uses it to notice that
    /// another file is under the same name by now. `None`, the default: this store can't tell, and nothing is compared.
    fn get_range_with_etag(
        &self,
        key: &str,
        start: u64,
        end_inclusive: u64,
    ) -> Result<(Bytes, Option<String>), S3Error> {
        Ok((self.get_range(key, start, end_inclusive)?, None))
    }
    /// `get_range_with_etag` as a single request, which gives up after `timeout`. The default has no limit, for backends in memory.
    fn get_range_once(
        &self,
        key: &str,
        start: u64,
        end_inclusive: u64,
        _timeout: std::time::Duration,
    ) -> Result<(Bytes, Option<String>), S3Error> {
        self.get_range_with_etag(key, start, end_inclusive)
    }
    /// `get_object`, `get_object_if_none_match` or `get_range_with_etag`, but if there's no answer within `limit`, that's an error (`TooSlow`, or `Http` with
    /// `is_timeout`). An answer that has begun goes on until `until`. It asks again after an error, too. The default has no limits.
    fn get_within(
        &self,
        key: &str,
        range: Option<(u64, u64)>,
        if_none_match: Option<&str>,
        _limit: std::time::Duration,
        _until: std::time::Instant,
    ) -> Result<Option<ObjectData>, S3Error> {
        match (range, if_none_match) {
            (Some((start, end)), _) => {
                let (body, etag) = self.get_range_with_etag(key, start, end)?;
                Ok(Some(ObjectData { body, etag: etag.unwrap_or_default() }))
            }
            (None, Some(etag)) => self.get_object_if_none_match(key, etag),
            (None, None) => self.get_object(key).map(Some),
        }
    }
    /// How long the bucket took for its last answer. Zero if nobody knows.
    fn answers_in(&self) -> std::time::Duration {
        std::time::Duration::ZERO
    }
    /// How long somebody has waited since then without an answer.
    fn waited_in_vain(&self) -> std::time::Duration {
        std::time::Duration::ZERO
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error>;
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error>;
    /// `put_if_none_match` bounded by a per-request `timeout` that overrides the client-wide
    /// request timeout. Defaults to plain `put_if_none_match` for in-memory/test backends.
    fn put_if_none_match_with_timeout(
        &self,
        key: &str,
        body: Vec<u8>,
        _timeout: std::time::Duration,
    ) -> Result<String, S3Error> {
        self.put_if_none_match(key, body)
    }
    /// `put_if_none_match` for whoever sends the same file again if its time runs out, see [`StillOnTheWay`]. `timeout`: if it isn't the usual one.
    fn put_if_none_match_again(
        &self,
        key: &str,
        body: Vec<u8>,
        timeout: Option<std::time::Duration>,
        _on_the_way: &mut StillOnTheWay,
    ) -> Result<String, S3Error> {
        match timeout {
            Some(timeout) => self.put_if_none_match_with_timeout(key, body, timeout),
            None => self.put_if_none_match(key, body),
        }
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error>;
    fn delete_object(&self, key: &str) -> Result<(), S3Error>;
    /// Delete multiple keys in batches (up to 1,000 per S3 `POST /?delete` request on real S3/R2).
    /// Defaults to sequential `delete_object` calls so deterministic simulators preserve exact
    /// per-key fault injection and ordering.
    fn delete_objects(&self, keys: &[String]) -> Result<(), S3Error> {
        for key in keys {
            self.delete_object(key)?;
        }
        Ok(())
    }
    /// For what can also stay: asks once, and gives up after `timeout`. Test backends have no time limits.
    fn delete_objects_once(&self, keys: &[String], _timeout: std::time::Duration) -> Result<(), S3Error> {
        self.delete_objects(keys)
    }
    /// Server-side S3 `CopyObject` (`PUT` + `x-amz-copy-source`) for zero-download cloning.
    /// Defaults to get+put for simple in-memory/test backends; `BlockingS3Client` overrides with
    /// native zero-download server-side S3/R2 `CopyObject`.
    fn copy_object(&self, src_key: &str, dst_key: &str) -> Result<String, S3Error> {
        let obj = self.get_object(src_key)?;
        self.put_object(dst_key, obj.body.to_vec())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error>;
    /// List objects under `prefix` strictly after `start_after` (uses S3 `start-after` server-side
    /// when available so incremental catch-up skips retained historical LTX keys).
    fn list_prefix_after(
        &self,
        prefix: &str,
        start_after: Option<&str>,
    ) -> Result<Vec<ListedObject>, S3Error> {
        let mut items = self.list_prefix(prefix)?;
        if let Some(sa) = start_after {
            items.retain(|o| o.key.as_str() > sa);
        }
        Ok(items)
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot;
    fn reset_metrics(&self);
    /// Whether callers may fan out independent read requests concurrently across OS threads.
    /// Production S3/R2 clients return `true`; single-threaded deterministic simulators return `false`.
    fn supports_parallel_io(&self) -> bool {
        true
    }
    /// Optional bucket/endpoint scope string for isolating persistent L2 disk caches across buckets.
    fn bucket_scope(&self) -> Option<String> {
        None
    }
    /// The names of the folders directly below `prefix`. Real buckets answer it with one request, and have at most 1,000 in it. It gives up
    /// after `timeout`. The default has no limit, for backends in memory.
    fn folders(&self, prefix: &str, _timeout: std::time::Duration) -> Result<Vec<String>, S3Error> {
        let below = self.list_prefix(prefix)?;
        let names = below.iter().filter_map(|object| Some(object.key.strip_prefix(prefix)?.split_once('/')?.0.to_string()));
        Ok(names.collect::<std::collections::BTreeSet<_>>().into_iter().collect())
    }
}

impl BlockingObjectStore for BlockingS3Client {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        BlockingS3Client::ensure_bucket(self)
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        BlockingS3Client::get_object(self, key)
    }
    fn get_object_if_none_match(
        &self,
        key: &str,
        etag: &str,
    ) -> Result<Option<ObjectData>, S3Error> {
        BlockingS3Client::get_object_if_none_match(self, key, etag)
    }
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        BlockingS3Client::get_range(self, key, start, end_inclusive)
    }
    fn get_range_with_etag(
        &self,
        key: &str,
        start: u64,
        end_inclusive: u64,
    ) -> Result<(Bytes, Option<String>), S3Error> {
        let (bytes, etag) = BlockingS3Client::get_range_with_etag(self, key, start, end_inclusive)?;
        Ok((bytes, Some(etag)))
    }
    fn get_range_once(
        &self,
        key: &str,
        start: u64,
        end_inclusive: u64,
        timeout: std::time::Duration,
    ) -> Result<(Bytes, Option<String>), S3Error> {
        let (bytes, etag) = BlockingS3Client::get_range_once(self, key, start, end_inclusive, timeout)?;
        Ok((bytes, Some(etag)))
    }
    fn get_within(
        &self,
        key: &str,
        range: Option<(u64, u64)>,
        if_none_match: Option<&str>,
        limit: std::time::Duration,
        until: std::time::Instant,
    ) -> Result<Option<ObjectData>, S3Error> {
        BlockingS3Client::get_within(self, key, range, if_none_match, limit, until)
    }
    fn answers_in(&self) -> std::time::Duration {
        BlockingS3Client::answers_in(self)
    }
    fn waited_in_vain(&self) -> std::time::Duration {
        BlockingS3Client::waited_in_vain(self)
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        BlockingS3Client::put_object(self, key, body)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        BlockingS3Client::put_if_none_match(self, key, body)
    }
    fn put_if_none_match_with_timeout(
        &self,
        key: &str,
        body: Vec<u8>,
        timeout: std::time::Duration,
    ) -> Result<String, S3Error> {
        BlockingS3Client::put_if_none_match_with_timeout(self, key, body, timeout)
    }
    fn put_if_none_match_again(
        &self,
        key: &str,
        body: Vec<u8>,
        timeout: Option<std::time::Duration>,
        on_the_way: &mut StillOnTheWay,
    ) -> Result<String, S3Error> {
        BlockingS3Client::put_if_none_match_again(self, key, body, timeout, on_the_way)
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        BlockingS3Client::put_if_match(self, key, body, etag)
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        BlockingS3Client::delete_object(self, key)
    }
    fn delete_objects(&self, keys: &[String]) -> Result<(), S3Error> {
        BlockingS3Client::delete_objects(self, keys)
    }
    fn delete_objects_once(&self, keys: &[String], timeout: std::time::Duration) -> Result<(), S3Error> {
        BlockingS3Client::delete_objects_once(self, keys, timeout)
    }
    fn copy_object(&self, src_key: &str, dst_key: &str) -> Result<String, S3Error> {
        BlockingS3Client::copy_object(self, src_key, dst_key)
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        BlockingS3Client::list_prefix(self, prefix)
    }
    fn list_prefix_after(
        &self,
        prefix: &str,
        start_after: Option<&str>,
    ) -> Result<Vec<ListedObject>, S3Error> {
        BlockingS3Client::list_prefix_after(self, prefix, start_after)
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        self.metrics().snapshot()
    }
    fn reset_metrics(&self) {
        self.metrics().reset()
    }
    fn bucket_scope(&self) -> Option<String> {
        Some(self.bucket_scope_id())
    }
    fn folders(&self, prefix: &str, timeout: std::time::Duration) -> Result<Vec<String>, S3Error> {
        BlockingS3Client::folders(self, prefix, timeout)
    }
}
