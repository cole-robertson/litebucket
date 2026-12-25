use bytes::Bytes;

use crate::client::{BlockingS3Client, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};

/// The "directory" directly below `prefix` that each object is in, if it is in one.
pub(crate) fn child_prefixes(prefix: &str, objects: &[ListedObject]) -> impl Iterator<Item = String> {
    objects.iter().filter_map(move |o| {
        let (dir, _) = o.key.strip_prefix(prefix)?.split_once('/')?;
        Some(format!("{prefix}{dir}/"))
    })
}

/// Storage-backend trait for S3/R2 conditional writes and Range reads.
/// Production uses `BlockingS3Client` (real HTTP/SigV4); deterministic simulation uses
/// an in-memory fault-injecting `SimulatedS3` so the exact same VFS, LTX codec, and lease
/// state machine run under seeded DST without mocks or rewrites.
pub trait BlockingObjectStore: Send + Sync {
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
    /// The "directories" directly below `prefix` (which ends in `/`), each with its trailing `/`.
    /// Defaults to listing every object; `BlockingS3Client` lets S3 group them.
    fn list_child_prefixes(&self, prefix: &str) -> Result<Vec<String>, S3Error> {
        let mut children: Vec<String> = child_prefixes(prefix, &self.list_prefix(prefix)?).collect();
        children.sort();
        children.dedup();
        Ok(children)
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
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        BlockingS3Client::put_if_match(self, key, body, etag)
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        BlockingS3Client::delete_object(self, key)
    }
    fn delete_objects(&self, keys: &[String]) -> Result<(), S3Error> {
        BlockingS3Client::delete_objects(self, keys)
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
    fn list_child_prefixes(&self, prefix: &str) -> Result<Vec<String>, S3Error> {
        BlockingS3Client::list_child_prefixes(self, prefix)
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
}
