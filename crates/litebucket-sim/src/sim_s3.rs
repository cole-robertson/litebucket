use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use bytes::Bytes;
use parking_lot::{Condvar, Mutex};
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use sha2::{Digest, Sha256};

use crate::rng::SimRng;

#[derive(Debug, Clone, Copy, Default)]
pub struct SimFaultConfig {
    /// Probability (out of 1000) of returning a transient S3 503 SlowDown on read/list/put.
    pub error_503_per_mille: u64,
    /// Probability (out of 1000) of an ambiguous-outcome PUT: S3 commits the object,
    /// then drops the response so the caller gets HTTP 503!
    pub ambiguous_put_per_mille: u64,
    /// Probability (out of 1000) of a conditional PUT that the client gives up on while it is still
    /// on its way. It lands, or is refused, during one of the next requests from any node.
    pub late_put_per_mille: u64,
    /// Mutant: disable `If-None-Match: *` enforcement (blindly overwrite).
    pub mutant_disable_if_none_match: bool,
    /// Mutant: disable `If-Match` enforcement (blindly overwrite).
    pub mutant_disable_if_match: bool,
}

#[derive(Debug, Clone, Default)]
pub struct SimS3Stats {
    pub get_requests: u64,
    pub range_requests: u64,
    pub put_requests: u64,
    pub delete_requests: u64,
    pub precondition_failures: u64,
    pub bytes_downloaded: u64,
    pub bytes_uploaded: u64,
    pub injected_503s: u64,
    pub injected_ambiguous_puts: u64,
    pub injected_late_puts: u64,
    /// Late PUTs whose condition still held when they arrived.
    pub late_puts_landed: u64,
    pub injected_partition_blocks: u64,
}

/// A PUT whose client stopped waiting. `if_match: None` stands for `If-None-Match: *`.
struct LatePut {
    key: String,
    body: Vec<u8>,
    if_match: Option<String>,
}

struct Inner {
    objects: BTreeMap<String, (Vec<u8>, String)>,
    late: Vec<LatePut>,
    partitioned_nodes: HashSet<String>,
    /// How often each node was left without the answer that tells it whether its upload is good.
    doubts: BTreeMap<String, u64>,
    faults: SimFaultConfig,
    rng: SimRng,
    stats: SimS3Stats,
}

struct PutPauseGate {
    armed: bool,
    entered: bool,
    epoch: u64,
    released_epoch: u64,
}

/// Deterministic, fault-injecting in-memory S3/R2 object store shared by all simulated nodes.
/// Supports strong S3 conditional writes (`If-None-Match: *`, `If-Match: <etag>`),
/// exact HTTP Range reads, per-node network partitions, transient 503s, ambiguous PUTs,
/// and deterministic in-flight PUT pausing for concurrent flush overlap testing.
pub struct SimulatedS3 {
    /// Each bucket has a name of its own, or a run would find what the one before it has left in this process.
    scope: String,
    inner: Mutex<Inner>,
    put_gate: Mutex<PutPauseGate>,
    put_gate_cv: Condvar,
    meanwhile: Mutex<Option<Meanwhile>>,
    clocks: Mutex<Option<Clocks>>,
}

/// Time only passes when the world says so, and while a request is on its way. Each server has a stopwatch that is a little too fast or too
/// slow, and a clock that can show another time than those of the others.
struct Clocks {
    began: Instant,
    passed_us: i64,
    /// For each server: how much too fast its stopwatch is, in millionths, and how far its clock is ahead.
    servers: BTreeMap<String, (i64, i64)>,
}

impl Clocks {
    fn stopwatch_us(&self, server: &str) -> i64 {
        let too_fast = self.servers.get(server).map_or(0, |(too_fast, _)| *too_fast);
        self.passed_us + self.passed_us * too_fast / 1_000_000
    }
}

/// What somebody else does while a request is on its way.
type Meanwhile = Box<dyn FnMut() + Send>;

static BUCKETS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

impl SimulatedS3 {
    pub fn new(seed: u64, faults: SimFaultConfig) -> Arc<Self> {
        Arc::new(Self {
            scope: format!("sim-{}", BUCKETS.fetch_add(1, std::sync::atomic::Ordering::Relaxed)),
            inner: Mutex::new(Inner {
                objects: BTreeMap::new(),
                late: Vec::new(),
                partitioned_nodes: HashSet::new(),
                doubts: BTreeMap::new(),
                faults,
                rng: SimRng::new(seed ^ 0x5333_F00D_CAFE_BEEF),
                stats: SimS3Stats::default(),
            }),
            put_gate: Mutex::new(PutPauseGate {
                armed: false,
                entered: false,
                epoch: 0,
                released_epoch: 0,
            }),
            put_gate_cv: Condvar::new(),
            meanwhile: Mutex::new(None),
            clocks: Mutex::new(None),
        })
    }

    /// Arm a one-shot deterministic pause on the next `/ltx/` `put_if_none_match` call.
    pub fn arm_ltx_put_pause(&self) {
        let mut g = self.put_gate.lock();
        g.epoch += 1;
        g.armed = true;
        g.entered = false;
    }

    /// Wait until a worker thread has entered the armed `/ltx/` `put_if_none_match` call
    /// (or until disarmed by `release_ltx_put_pause`).
    pub fn wait_ltx_put_entered(&self) {
        let mut g = self.put_gate.lock();
        while !g.entered && g.armed {
            self.put_gate_cv.wait(&mut g);
        }
    }

    /// Atomically release the currently paused PUT AND arm a pause for the very next PUT!
    pub fn release_and_rearm_ltx_put_pause(&self) {
        let mut g = self.put_gate.lock();
        g.released_epoch = g.epoch;
        g.epoch += 1;
        g.armed = true;
        g.entered = false;
        self.put_gate_cv.notify_all();
    }

    /// Release the paused `/ltx/` `put_if_none_match` call (and disarm if not yet entered).
    pub fn release_ltx_put_pause(&self) {
        let mut g = self.put_gate.lock();
        g.armed = false;
        g.released_epoch = g.epoch;
        self.put_gate_cv.notify_all();
    }

    fn maybe_pause_ltx_put(&self, key: &str) {
        if !key.contains("/ltx/") {
            return;
        }
        let mut g = self.put_gate.lock();
        if !g.armed {
            return;
        }
        let my_epoch = g.epoch;
        g.armed = false;
        g.entered = true;
        self.put_gate_cv.notify_all();
        while g.released_epoch < my_epoch {
            self.put_gate_cv.wait(&mut g);
        }
    }

    /// Runs at each request, in the same thread: so the seed decides when, and not the clock.
    pub fn meanwhile(&self, does: Option<Meanwhile>) {
        *self.meanwhile.lock() = does;
    }

    /// From now on, time is simulated for this server, too: see [`Clocks`].
    pub fn set_clock(&self, server: &str, too_fast_ppm: i64, ahead_ms: i64) {
        let mut clocks = self.clocks.lock();
        let clocks = clocks.get_or_insert_with(|| Clocks { began: Instant::now(), passed_us: 0, servers: BTreeMap::new() });
        clocks.servers.insert(server.to_string(), (too_fast_ppm, ahead_ms));
    }

    pub fn pass(&self, ms: i64) {
        if let Some(clocks) = self.clocks.lock().as_mut() {
            clocks.passed_us += ms * 1_000;
        }
    }

    pub fn node_view(self: &Arc<Self>, node_id: impl Into<String>, fault_enabled: bool) -> Arc<NodeS3View> {
        Arc::new(NodeS3View {
            s3: Arc::clone(self),
            node_id: node_id.into(),
            fault_enabled,
        })
    }

    /// Clean (fault-free) oracle view used by invariant checkers & cold-boot verifiers.
    pub fn oracle_view(self: &Arc<Self>) -> Arc<NodeS3View> {
        self.node_view("__oracle__", false)
    }

    /// Whether a commit that got no answer is still on its way, and its txid still free.
    pub fn commit_on_its_way(&self) -> bool {
        let g = self.inner.lock();
        g.late.iter().any(|put| put.key.contains("/ltx/") && !g.objects.contains_key(&put.key))
    }

    pub fn doubts(&self, node_id: &str) -> u64 {
        self.inner.lock().doubts.get(node_id).copied().unwrap_or(0)
    }

    /// The bucket as it is now, for a look that changes nothing: what is still on its way stays there.
    pub fn quiet_copy(&self) -> Arc<Self> {
        let copy = Self::new(0, SimFaultConfig::default());
        copy.inner.lock().objects = self.inner.lock().objects.clone();
        copy
    }

    pub fn set_partitioned(&self, node_id: &str, partitioned: bool) {
        let mut g = self.inner.lock();
        if partitioned {
            g.partitioned_nodes.insert(node_id.to_string());
        } else {
            g.partitioned_nodes.remove(node_id);
        }
    }

    pub fn clear_all_partitions(&self) {
        self.inner.lock().partitioned_nodes.clear();
    }

    /// Without late PUTs, what is still on its way arrives now: a quiet network holds nothing back.
    /// A mutant stays one: otherwise a step without faults proves nothing about it.
    pub fn set_faults(&self, faults: SimFaultConfig) {
        let mut g = self.inner.lock();
        let before = g.faults;
        g.faults = SimFaultConfig {
            mutant_disable_if_none_match: before.mutant_disable_if_none_match || faults.mutant_disable_if_none_match,
            mutant_disable_if_match: before.mutant_disable_if_match || faults.mutant_disable_if_match,
            ..faults
        };
        while faults.late_put_per_mille == 0 && !g.late.is_empty() {
            g.deliver_late_puts();
        }
    }

    pub fn stats(&self) -> SimS3Stats {
        self.inner.lock().stats.clone()
    }

    #[allow(dead_code)]
    pub fn object_count(&self) -> usize {
        self.inner.lock().objects.len()
    }

    fn compute_etag(body: &[u8]) -> String {
        let hash = Sha256::digest(body);
        format!("\"{}\"", hex::encode(&hash[..16]))
    }
}

pub struct NodeS3View {
    s3: Arc<SimulatedS3>,
    node_id: String,
    fault_enabled: bool,
}

impl Inner {
    /// Each PUT still on its way arrives now with a chance of one in eight.
    fn deliver_late_puts(&mut self) {
        let mut i = 0;
        while i < self.late.len() {
            if !self.rng.chance(1, 8) {
                i += 1;
                continue;
            }
            let put = self.late.remove(i);
            let there = self.objects.get(&put.key).map(|(_, etag)| etag);
            if there == put.if_match.as_ref() {
                let etag = SimulatedS3::compute_etag(&put.body);
                self.objects.insert(put.key, (put.body, etag));
                self.stats.late_puts_landed += 1;
            } else {
                self.stats.precondition_failures += 1;
            }
        }
    }
}

impl NodeS3View {
    /// Whether the client gives up on this conditional PUT before it has arrived.
    fn maybe_late_put(
        &self,
        g: &mut Inner,
        key: &str,
        body: &[u8],
        if_match: Option<&str>,
    ) -> Result<(), S3Error> {
        let rate = g.faults.late_put_per_mille;
        if rate == 0 || !self.fault_enabled || !g.rng.chance(rate, 1000) {
            return Ok(());
        }
        g.stats.injected_late_puts += 1;
        if key.contains("/ltx/") {
            *g.doubts.entry(self.node_id.clone()).or_default() += 1;
        }
        g.late.push(LatePut {
            key: key.to_string(),
            body: body.to_vec(),
            if_match: if_match.map(str::to_string),
        });
        Err(S3Error::Status { status: 503, key: key.to_string(), body: "simulated: no answer yet".into() })
    }

    fn check_pre_fault(&self, g: &mut Inner, key: &str) -> Result<(), S3Error> {
        g.deliver_late_puts();
        if !self.fault_enabled {
            return Ok(());
        }
        if let Some(does) = self.s3.meanwhile.lock().as_mut() {
            does();
        }
        if self.s3.clocks.lock().is_some() {
            let slow = g.rng.chance(1, 100);
            self.s3.pass(if slow { g.rng.gen_range_i64(500, 1_500) } else { g.rng.gen_range_i64(1, 40) });
        }
        if g.partitioned_nodes.contains(&self.node_id) {
            g.stats.injected_partition_blocks += 1;
            return Err(S3Error::Status {
                status: 599,
                key: key.to_string(),
                body: format!("network partition on {}", self.node_id),
            });
        }
        if g.rng.chance(g.faults.error_503_per_mille, 1000) {
            g.stats.injected_503s += 1;
            if key.ends_with("manifest.json") {
                *g.doubts.entry(self.node_id.clone()).or_default() += 1;
            }
            return Err(S3Error::Status {
                status: 503,
                key: key.to_string(),
                body: "injected S3 503 SlowDown".to_string(),
            });
        }
        Ok(())
    }

    fn maybe_ambiguous_post_put(&self, g: &mut Inner, key: &str) -> Result<(), S3Error> {
        if self.fault_enabled && g.rng.chance(g.faults.ambiguous_put_per_mille, 1000) {
            g.stats.injected_ambiguous_puts += 1;
            if key.contains("/ltx/") {
                *g.doubts.entry(self.node_id.clone()).or_default() += 1;
            }
            return Err(S3Error::Status {
                status: 503,
                key: key.to_string(),
                body: "injected ambiguous-outcome PUT (committed in S3, response dropped)".into(),
            });
        }
        Ok(())
    }
}

impl BlockingObjectStore for NodeS3View {
    fn now(&self) -> Instant {
        let clocks = self.s3.clocks.lock();
        clocks.as_ref().map_or_else(Instant::now, |c| c.began + Duration::from_micros(c.stopwatch_us(&self.node_id) as u64))
    }

    fn unix_ms(&self) -> i64 {
        let clocks = self.s3.clocks.lock();
        clocks.as_ref().map_or_else(
            || SystemTime::UNIX_EPOCH.elapsed().map_or(0, |since| since.as_millis() as i64),
            |c| 1_800_000_000_000 + c.stopwatch_us(&self.node_id) / 1_000 + c.servers.get(&self.node_id).map_or(0, |(_, ahead)| *ahead),
        )
    }

    fn bucket_scope(&self) -> Option<String> {
        Some(self.s3.scope.clone())
    }

    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }

    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        let mut g = self.s3.inner.lock();
        self.check_pre_fault(&mut g, key)?;
        g.stats.get_requests += 1;
        match g.objects.get(key) {
            Some((body, etag)) => {
                let b = Bytes::copy_from_slice(body);
                let e = etag.clone();
                g.stats.bytes_downloaded += b.len() as u64;
                Ok(ObjectData { body: b, etag: e })
            }
            None => Err(S3Error::NotFound(key.to_string())),
        }
    }

    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        self.get_range_with_etag(key, start, end_inclusive).map(|(bytes, _)| bytes)
    }

    fn get_range_with_etag(
        &self,
        key: &str,
        start: u64,
        end_inclusive: u64,
    ) -> Result<(Bytes, Option<String>), S3Error> {
        let mut g = self.s3.inner.lock();
        self.check_pre_fault(&mut g, key)?;
        g.stats.range_requests += 1;
        match g.objects.get(key) {
            Some((body, etag)) => {
                let etag = etag.clone();
                let s = (start as usize).min(body.len());
                let e = ((end_inclusive as usize) + 1).min(body.len());
                let slice = if s <= e { &body[s..e] } else { &[] };
                let b = Bytes::copy_from_slice(slice);
                g.stats.bytes_downloaded += b.len() as u64;
                Ok((b, Some(etag)))
            }
            None => Err(S3Error::NotFound(key.to_string())),
        }
    }

    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        let mut g = self.s3.inner.lock();
        self.check_pre_fault(&mut g, key)?;
        g.stats.put_requests += 1;
        let len = body.len() as u64;
        let etag = SimulatedS3::compute_etag(&body);
        g.objects.insert(key.to_string(), (body, etag.clone()));
        g.stats.bytes_uploaded += len;
        self.maybe_ambiguous_post_put(&mut g, key)?;
        Ok(etag)
    }

    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        if self.fault_enabled {
            self.s3.maybe_pause_ltx_put(key);
        }
        let mut g = self.s3.inner.lock();
        self.check_pre_fault(&mut g, key)?;
        g.stats.put_requests += 1;
        self.maybe_late_put(&mut g, key, &body, None)?;
        if !g.faults.mutant_disable_if_none_match && g.objects.contains_key(key) {
            g.stats.precondition_failures += 1;
            return Err(S3Error::PreconditionFailed(key.to_string()));
        }
        let len = body.len() as u64;
        let etag = SimulatedS3::compute_etag(&body);
        g.objects.insert(key.to_string(), (body, etag.clone()));
        g.stats.bytes_uploaded += len;
        self.maybe_ambiguous_post_put(&mut g, key)?;
        Ok(etag)
    }

    fn put_if_match(&self, key: &str, body: Vec<u8>, expected_etag: &str) -> Result<String, S3Error> {
        let mut g = self.s3.inner.lock();
        self.check_pre_fault(&mut g, key)?;
        g.stats.put_requests += 1;
        self.maybe_late_put(&mut g, key, &body, Some(expected_etag))?;
        if !g.faults.mutant_disable_if_match {
            match g.objects.get(key) {
                Some((_, cur_etag)) if cur_etag == expected_etag => {}
                _ => {
                    g.stats.precondition_failures += 1;
                    return Err(S3Error::PreconditionFailed(key.to_string()));
                }
            }
        }
        let len = body.len() as u64;
        let etag = SimulatedS3::compute_etag(&body);
        g.objects.insert(key.to_string(), (body, etag.clone()));
        g.stats.bytes_uploaded += len;
        self.maybe_ambiguous_post_put(&mut g, key)?;
        Ok(etag)
    }

    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        let mut g = self.s3.inner.lock();
        self.check_pre_fault(&mut g, key)?;
        g.stats.delete_requests += 1;
        g.objects.remove(key);
        Ok(())
    }

    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        let mut g = self.s3.inner.lock();
        self.check_pre_fault(&mut g, prefix)?;
        let items = g
            .objects
            .range(prefix.to_string()..)
            .take_while(|(k, _)| k.starts_with(prefix))
            .map(|(k, (body, etag))| ListedObject {
                key: k.clone(),
                size: body.len() as u64,
                etag: etag.clone(),
            })
            .collect();
        Ok(items)
    }

    fn supports_parallel_io(&self) -> bool {
        false
    }

    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        let g = self.s3.inner.lock();
        S3MetricsSnapshot {
            bytes_downloaded: g.stats.bytes_downloaded,
            bytes_uploaded: g.stats.bytes_uploaded,
            get_requests: g.stats.get_requests,
            range_requests: g.stats.range_requests,
            put_requests: g.stats.put_requests,
            delete_requests: g.stats.delete_requests,
            retries: 0,
            precondition_failures: g.stats.precondition_failures,
        }
    }

    fn reset_metrics(&self) {
        let mut g = self.s3.inner.lock();
        g.stats = SimS3Stats::default();
    }
}
