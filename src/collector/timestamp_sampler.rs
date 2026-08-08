//! Time-lag estimation.
//!
//! Two modes:
//!
//! 1. **`Message`** — read the actual message at the committed offset via a
//!    pooled `BaseConsumer` and use its produce timestamp. Exact, but the
//!    pool is a heavyweight native-memory consumer on large clusters
//!    (each `BaseConsumer` is a full librdkafka client with its own
//!    metadata cache and background threads).
//! 2. **`Rate`** — estimate time lag from the observed rate of change of
//!    high watermarks. No consumer pool, no FFI, pure CPU. Default since
//!    Tier 3; see [`crate::collector::rate_sampler`] for the math.
//!
//! Both modes present the same interface to `ClusterManager`:
//! [`TimestampSampler::compute_time_lags`] takes an `OffsetsSnapshot` and
//! returns `HashMap<(group_id, TopicPartition), TimestampData>` — a synthetic
//! `timestamp_ms` is produced for rate mode (`now_ms - estimated_lag_secs *
//! 1000`) so the downstream `LagCalculator` doesn't need to care which
//! backend produced the number.

use crate::collector::lag_calculator::TimestampData;
use crate::collector::offset_collector::OffsetsSnapshot;
use crate::collector::rate_sampler::RateSampler;
use crate::error::Result;
use crate::kafka::client::TopicPartition;
use crate::kafka::TimestampConsumer;
use dashmap::DashMap;
use futures::future::join_all;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tracing::{debug, warn};

#[derive(Debug, Clone)]
struct CachedTimestamp {
    timestamp_ms: i64,
    offset: i64,
    cached_at: Instant,
}

/// Message-mode internal state.
struct MessageSamplerInner {
    consumer: TimestampConsumer,
    cache: DashMap<(String, TopicPartition), CachedTimestamp>,
    cache_ttl: Duration,
}

/// Whether a cached entry may answer a read of `offset`.
///
/// Both conditions are required. The offset check is what stops a consumer that
/// has moved on from being served the previous offset's timestamp, which would
/// hold its reported time lag at a stale value.
fn cache_entry_serves(cached: &CachedTimestamp, offset: i64, ttl: Duration) -> bool {
    cached.cached_at.elapsed() < ttl && cached.offset == offset
}

pub struct MessageSampler {
    inner: Arc<MessageSamplerInner>,
}

impl Clone for MessageSampler {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl MessageSampler {
    fn new(consumer: TimestampConsumer, cache_ttl: Duration) -> Self {
        Self {
            inner: Arc::new(MessageSamplerInner {
                consumer,
                cache: DashMap::new(),
                cache_ttl,
            }),
        }
    }

    /// Returns the timestamp and whether a read was issued to Kafka to get it,
    /// so the caller can count physical reads rather than requests. A cache hit
    /// reports `false`, which is what keeps `timestamp_fetches` comparable with
    /// the batched path, where the cache is consulted before batches are formed.
    fn get_timestamp(
        &self,
        group_id: &str,
        tp: &TopicPartition,
        offset: i64,
    ) -> Result<(Option<i64>, bool)> {
        let key = (group_id.to_string(), tp.clone());

        if let Some(cached) = self.inner.cache.get(&key) {
            if cache_entry_serves(&cached, offset, self.inner.cache_ttl) {
                return Ok((Some(cached.timestamp_ms), false));
            }
        }

        let fetch_result = self.inner.consumer.fetch_timestamp(tp, offset)?;
        if let Some(ref ts) = fetch_result {
            self.inner.cache.insert(
                key,
                CachedTimestamp {
                    timestamp_ms: ts.timestamp_ms,
                    offset,
                    cached_at: Instant::now(),
                },
            );
        }
        Ok((fetch_result.map(|r| r.timestamp_ms), true))
    }

    /// Cached timestamp for this group's read, if still valid.
    ///
    /// Split out of `get_timestamp` so the batched path applies the same
    /// cache policy without going through the single-partition fetch.
    fn cached_timestamp(&self, group_id: &str, tp: &TopicPartition, offset: i64) -> Option<i64> {
        let key = (group_id.to_string(), tp.clone());
        self.inner.cache.get(&key).and_then(|cached| {
            cache_entry_serves(&cached, offset, self.inner.cache_ttl).then_some(cached.timestamp_ms)
        })
    }

    fn store_timestamp(&self, group_id: &str, tp: &TopicPartition, offset: i64, timestamp_ms: i64) {
        self.inner.cache.insert(
            (group_id.to_string(), tp.clone()),
            CachedTimestamp {
                timestamp_ms,
                offset,
                cached_at: Instant::now(),
            },
        );
    }

    fn fetch_batch(
        &self,
        requests: &[(TopicPartition, i64)],
    ) -> Result<Vec<(TopicPartition, Option<i64>)>> {
        Ok(self
            .inner
            .consumer
            .fetch_timestamps_batch(requests)?
            .into_iter()
            .map(|(tp, r)| (tp, r.map(|t| t.timestamp_ms)))
            .collect())
    }

    fn recycle_pool(&self) -> Result<()> {
        self.inner.consumer.recycle_pool()
    }

    fn clear_stale_entries(&self) {
        let now = Instant::now();
        let ttl = self.inner.cache_ttl;
        self.inner
            .cache
            .retain(|_, v| now.duration_since(v.cached_at) < ttl);
    }

    fn cache_size(&self) -> usize {
        self.inner.cache.len()
    }
}

/// What one sampling pass did, alongside the timestamps it produced.
///
/// The counts describe the work issued rather than the result, so a change to
/// how reads are grouped is visible as a change in round trips and not only as
/// a change in wall time.
pub struct SamplingOutcome {
    pub timestamps: HashMap<(String, TopicPartition), TimestampData>,
    /// Partition reads issued. Cache hits are not counted: no read happened.
    pub fetches: u64,
    /// Consumer assignments issued. Equal to `fetches` when batching is off.
    pub batches: u64,
}

impl SamplingOutcome {
    /// An empty result: nothing to sample, so no work was issued.
    pub fn none() -> Self {
        Self {
            timestamps: HashMap::new(),
            fetches: 0,
            batches: 0,
        }
    }
}

/// Unified sampler handle. Cheap to `clone()` (Arc bump inside).
#[derive(Clone)]
pub enum TimestampSampler {
    Message(MessageSampler),
    Rate(Arc<RateSampler>),
}

impl TimestampSampler {
    /// Build a message-mode sampler. Takes ownership of the
    /// `TimestampConsumer` pool (which is only constructed in message
    /// mode, so we don't pay for the pool's memory in rate mode).
    pub fn new_message(consumer: TimestampConsumer, cache_ttl: Duration) -> Self {
        Self::Message(MessageSampler::new(consumer, cache_ttl))
    }

    /// Build a rate-mode sampler.
    pub fn new_rate(sampler: RateSampler) -> Self {
        Self::Rate(Arc::new(sampler))
    }

    /// Only meaningful in message mode; no-op for rate mode.
    pub fn recycle_pool(&self) -> Result<()> {
        match self {
            Self::Message(s) => s.recycle_pool(),
            Self::Rate(_) => Ok(()),
        }
    }

    /// Only meaningful in message mode; no-op for rate mode.
    pub fn clear_stale_entries(&self) {
        if let Self::Message(s) = self {
            s.clear_stale_entries();
        }
    }

    /// Diagnostic count: message-mode cache entries or rate-mode tracked
    /// partitions.
    pub fn cache_size(&self) -> usize {
        match self {
            Self::Message(s) => s.cache_size(),
            Self::Rate(s) => s.tracked_partitions(),
        }
    }

    /// Compute per-(group, partition) timestamps for everything in `snapshot`
    /// with `lag > 0`. Returns a map shaped for direct consumption by
    /// `LagCalculator::calculate`.
    ///
    /// - Message mode: read up to `max_concurrent_fetches` partitions at a
    ///   time through the consumer pool. With `partitions_per_batch > 1` each
    ///   read covers a whole assignment rather than one partition, and
    ///   `max_concurrent_fetches` bounds concurrent batches instead of
    ///   concurrent partitions.
    /// - Rate mode: record this cycle's watermarks into the history ring
    ///   buffer, then synthesize `timestamp_ms = now_ms - estimate_secs *
    ///   1000` for each laggy partition where a reliable rate is available.
    ///   `max_concurrent_fetches` is ignored.
    pub async fn compute_time_lags(
        &self,
        snapshot: &OffsetsSnapshot,
        now_ms: i64,
        max_concurrent_fetches: usize,
        skip_data_loss_partitions: bool,
        partitions_per_batch: usize,
    ) -> SamplingOutcome {
        match self {
            Self::Message(s) => {
                compute_time_lags_message(
                    s,
                    snapshot,
                    max_concurrent_fetches,
                    skip_data_loss_partitions,
                    partitions_per_batch,
                )
                .await
            }
            Self::Rate(s) => SamplingOutcome {
                timestamps: compute_time_lags_rate(s, snapshot, now_ms),
                fetches: 0,
                batches: 0,
            },
        }
    }
}

fn compute_time_lags_rate(
    sampler: &RateSampler,
    snapshot: &OffsetsSnapshot,
    now_ms: i64,
) -> HashMap<(String, TopicPartition), TimestampData> {
    // First: add this cycle's watermarks to history (and prune stale
    // partitions). Only after that can we compute rate for the current
    // cycle reliably.
    sampler.record_watermarks(&snapshot.watermarks);

    // Take the history lock once and materialize per-partition rates —
    // avoids O(groups × partitions) lock acquisitions on large clusters.
    let rates = sampler.rates_snapshot();

    let mut out = HashMap::new();
    for group in &snapshot.groups {
        for (tp, committed_offset) in &group.offsets {
            let high = snapshot
                .get_watermark(tp)
                .map_or(*committed_offset, |(_, h)| h);
            let lag = high - *committed_offset;
            if lag <= 0 {
                // 0 lag → 0 seconds. Downstream builds Some(0.0) naturally;
                // don't need to populate.
                continue;
            }
            if let Some(&rate) = rates.get(tp) {
                let secs = lag as f64 / rate;
                let synthetic_ts_ms = now_ms - (secs * 1000.0) as i64;
                out.insert(
                    (group.group_id.clone(), tp.clone()),
                    TimestampData {
                        timestamp_ms: synthetic_ts_ms,
                    },
                );
            }
            // Partitions absent from `rates` have no reliable estimate
            // (insufficient history / idle / retention rewind). Leave the
            // entry out; LagCalculator emits the metric as None.
        }
    }
    debug!(
        tracked_partitions = sampler.tracked_partitions(),
        rates_available = rates.len(),
        emitted = out.len(),
        "Rate-mode time-lag computation complete"
    );
    out
}

/// One physical read: the message at `offset` on `tp`.
///
/// The timestamp stored at an offset is a property of the log, not of any
/// consumer group, so a single read answers every group committed there.
#[derive(Debug, Clone, PartialEq, Eq)]
struct FetchRequest {
    tp: TopicPartition,
    offset: i64,
    /// Groups awaiting this read. Never empty.
    groups: Vec<String>,
}

/// Select the partitions worth fetching a message timestamp for this cycle.
///
/// Only lagging partitions need a fetch. When `skip_data_loss_partitions` is
/// set, partitions whose committed offset has already fallen below the low
/// watermark are left out as well. Performs no I/O.
fn build_fetch_requests(
    snapshot: &OffsetsSnapshot,
    skip_data_loss_partitions: bool,
) -> Vec<(String, TopicPartition, i64)> {
    let mut requests: Vec<(String, TopicPartition, i64)> = Vec::new();
    for group in &snapshot.groups {
        for (tp, committed_offset) in &group.offsets {
            let (low, high) = snapshot
                .get_watermark(tp)
                .unwrap_or((*committed_offset, *committed_offset));
            // The committed message was deleted by retention when the committed
            // offset is below the low watermark; a fetch there seeks out of range
            // and, on an idle/drained partition, blocks for the full fetch timeout
            // waiting for a message that never arrives. Skip it when asked. The
            // lag calculator still reports the partition — offset lag, a time lag
            // of 0, and data_loss_detected.
            if skip_data_loss_partitions && *committed_offset < low {
                continue;
            }
            if high - *committed_offset > 0 {
                requests.push((group.group_id.clone(), tp.clone(), *committed_offset));
            }
        }
    }
    requests
}

/// Collapse requests that name the same partition and offset into one read.
///
/// Ordered by topic, partition and offset so batching is deterministic.
/// Performs no I/O.
fn dedup_fetch_requests(requests: Vec<(String, TopicPartition, i64)>) -> Vec<FetchRequest> {
    let mut by_read: BTreeMap<(Arc<str>, i32, i64), Vec<String>> = BTreeMap::new();
    for (group_id, tp, offset) in requests {
        by_read
            .entry((tp.topic, tp.partition, offset))
            .or_default()
            .push(group_id);
    }
    by_read
        .into_iter()
        .map(|((topic, partition, offset), groups)| FetchRequest {
            tp: TopicPartition::new(topic, partition),
            offset,
            groups,
        })
        .collect()
}

/// Split reads into rounds, each holding at most one read per partition.
///
/// An assignment carries a single offset per partition, so two groups sitting
/// at different offsets on the same partition cannot be read together. The
/// number of rounds is therefore the largest number of distinct offsets wanted
/// on any one partition — two in the environments measured so far, but nothing
/// here assumes that. Performs no I/O.
fn split_into_generations(requests: Vec<FetchRequest>) -> Vec<Vec<FetchRequest>> {
    let mut generations: Vec<Vec<FetchRequest>> = Vec::new();
    let mut claimed: Vec<HashSet<TopicPartition>> = Vec::new();

    for request in requests {
        let slot = claimed
            .iter()
            .position(|seen| !seen.contains(&request.tp))
            .unwrap_or_else(|| {
                generations.push(Vec::new());
                claimed.push(HashSet::new());
                generations.len() - 1
            });
        claimed[slot].insert(request.tp.clone());
        generations[slot].push(request);
    }
    generations
}

/// Turn deduplicated reads into the assignments the consumer layer will issue.
///
/// Splitting into rounds has to happen before chunking, not after: chunking a
/// flat list can place two reads of one partition in the same assignment, which
/// carries one offset per partition. Such a batch can never see a message for
/// every read it holds, so it runs to its deadline and attributes the one
/// message it does get to every group that asked. Performs no I/O.
fn plan_batches(
    requests: Vec<FetchRequest>,
    partitions_per_batch: usize,
) -> Vec<Vec<FetchRequest>> {
    split_into_generations(requests)
        .into_iter()
        .flat_map(|generation| {
            generation
                .chunks(partitions_per_batch.max(1))
                .map(<[FetchRequest]>::to_vec)
                .collect::<Vec<_>>()
        })
        .collect()
}

/// Read timestamps a batch of partitions at a time.
///
/// Reads are collapsed by partition and offset, then split into rounds that
/// hold at most one read per partition, then chunked. Each chunk is one
/// assignment, so librdkafka coalesces it into roughly one fetch request per
/// broker instead of one round trip per partition.
async fn compute_time_lags_batched(
    sampler: &MessageSampler,
    requests: Vec<(String, TopicPartition, i64)>,
    max_concurrent_batches: usize,
    partitions_per_batch: usize,
) -> SamplingOutcome {
    let mut out: HashMap<(String, TopicPartition), TimestampData> = HashMap::new();

    // Serve what the cache already answers, so only genuine misses are batched
    // and the batched path applies the same cache policy as the single path.
    let mut misses: Vec<FetchRequest> = Vec::new();
    for request in dedup_fetch_requests(requests) {
        let mut unresolved = Vec::new();
        for group_id in request.groups {
            match sampler.cached_timestamp(&group_id, &request.tp, request.offset) {
                Some(ts) => {
                    out.insert(
                        (group_id, request.tp.clone()),
                        TimestampData { timestamp_ms: ts },
                    );
                }
                None => unresolved.push(group_id),
            }
        }
        if !unresolved.is_empty() {
            misses.push(FetchRequest {
                tp: request.tp,
                offset: request.offset,
                groups: unresolved,
            });
        }
    }

    let batches = plan_batches(misses, partitions_per_batch);

    let fetches = batches.iter().map(Vec::len).sum::<usize>() as u64;
    let batch_count = batches.len() as u64;

    debug!(
        batch_count = batch_count,
        fetch_count = fetches,
        partitions_per_batch = partitions_per_batch,
        max_concurrent = max_concurrent_batches,
        "Fetching batched message timestamps (message mode)"
    );

    let semaphore = Arc::new(Semaphore::new(max_concurrent_batches.max(1)));
    let mut handles = Vec::with_capacity(batches.len());
    for batch in batches {
        let permit = Arc::clone(&semaphore);
        let sampler = sampler.clone();
        handles.push(tokio::spawn(async move {
            let permit_guard: OwnedSemaphorePermit =
                permit.acquire_owned().await.expect("semaphore closed");
            tokio::task::spawn_blocking(move || {
                let _p = permit_guard;
                let reads: Vec<(TopicPartition, i64)> =
                    batch.iter().map(|r| (r.tp.clone(), r.offset)).collect();
                (batch, sampler.fetch_batch(&reads))
            })
            .await
        }));
    }

    for joined in join_all(handles).await {
        let (batch, result) = match joined {
            Ok(Ok(pair)) => pair,
            Ok(Err(e)) => {
                warn!(error = %e, "Batched timestamp task panicked");
                continue;
            }
            Err(e) => {
                warn!(error = %e, "Batched timestamp task panicked");
                continue;
            }
        };
        let fetched = match result {
            Ok(fetched) => fetched,
            Err(e) => {
                warn!(error = %e, "Batched timestamp fetch failed");
                continue;
            }
        };
        // Results come back one per request, in request order, so they pair up
        // positionally without hashing them by partition first.
        debug_assert_eq!(batch.len(), fetched.len());
        for (request, (tp, timestamp)) in batch.into_iter().zip(fetched) {
            debug_assert_eq!(request.tp, tp);
            let Some(ts) = timestamp else {
                continue;
            };
            for group_id in request.groups {
                sampler.store_timestamp(&group_id, &request.tp, request.offset, ts);
                out.insert(
                    (group_id, request.tp.clone()),
                    TimestampData { timestamp_ms: ts },
                );
            }
        }
    }
    SamplingOutcome {
        timestamps: out,
        fetches,
        batches: batch_count,
    }
}

async fn compute_time_lags_message(
    sampler: &MessageSampler,
    snapshot: &OffsetsSnapshot,
    max_concurrent_fetches: usize,
    skip_data_loss_partitions: bool,
    partitions_per_batch: usize,
) -> SamplingOutcome {
    let requests = build_fetch_requests(snapshot, skip_data_loss_partitions);
    if requests.is_empty() {
        return SamplingOutcome::none();
    }

    if partitions_per_batch > 1 {
        return compute_time_lags_batched(
            sampler,
            requests,
            max_concurrent_fetches,
            partitions_per_batch,
        )
        .await;
    }

    debug!(
        request_count = requests.len(),
        max_concurrent = max_concurrent_fetches,
        "Fetching per-partition message timestamps (message mode)"
    );

    let semaphore = Arc::new(Semaphore::new(max_concurrent_fetches.max(1)));
    let mut handles = Vec::with_capacity(requests.len());
    for (group_id, tp, offset) in requests {
        let permit = Arc::clone(&semaphore);
        let sampler = sampler.clone();
        handles.push(tokio::spawn(async move {
            let permit_guard: OwnedSemaphorePermit =
                permit.acquire_owned().await.expect("semaphore closed");
            let result = tokio::task::spawn_blocking(move || {
                let _p = permit_guard;
                let result = sampler.get_timestamp(&group_id, &tp, offset);
                ((group_id, tp), result)
            })
            .await;
            result
        }));
    }

    let results = join_all(handles).await;
    let mut out = HashMap::new();
    let mut fetches: u64 = 0;
    for result in results {
        match result {
            Ok(Ok(((group_id, tp), Ok((Some(ts), did_fetch))))) => {
                fetches += u64::from(did_fetch);
                out.insert((group_id, tp), TimestampData { timestamp_ms: ts });
            }
            Ok(Ok(((_group_id, _tp), Ok((None, did_fetch))))) => {
                // No message available at offset; skip.
                fetches += u64::from(did_fetch);
            }
            Ok(Ok(((group_id, tp), Err(e)))) => {
                // Not counted: a read can fail before reaching a broker — taking
                // a consumer from the pool, building the assignment, or the
                // assignment itself — and counting those would report reads that
                // never happened.
                warn!(
                    group = %group_id,
                    topic = %tp.topic,
                    partition = tp.partition,
                    error = %e,
                    "Message timestamp fetch failed"
                );
            }
            Ok(Err(e)) => {
                warn!(error = %e, "Message timestamp blocking task panicked");
            }
            Err(e) => {
                warn!(error = %e, "Message timestamp task panicked");
            }
        }
    }
    SamplingOutcome {
        timestamps: out,
        fetches,
        // Every read is its own assignment on this path.
        batches: fetches,
    }
}

impl std::fmt::Debug for TimestampSampler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Message(s) => f
                .debug_struct("TimestampSampler::Message")
                .field("cache_size", &s.cache_size())
                .finish(),
            Self::Rate(s) => f
                .debug_struct("TimestampSampler::Rate")
                .field("tracked_partitions", &s.tracked_partitions())
                .finish(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Build the `(group, tp, offset)` triples that `build_fetch_requests`
    /// produces, without needing a snapshot.
    fn read(
        group: &str,
        topic: &str,
        partition: i32,
        offset: i64,
    ) -> (String, TopicPartition, i64) {
        (
            group.to_string(),
            TopicPartition::new(topic, partition),
            offset,
        )
    }

    #[test]
    fn dedup_collapses_groups_sharing_one_offset() {
        let deduped = dedup_fetch_requests(vec![read("g1", "t", 0, 100), read("g2", "t", 0, 100)]);

        assert_eq!(deduped.len(), 1, "one offset on one partition is one read");
        assert_eq!(deduped[0].offset, 100);
        let mut groups = deduped[0].groups.clone();
        groups.sort();
        assert_eq!(
            groups,
            vec!["g1".to_string(), "g2".to_string()],
            "both groups must be attributed to the single read"
        );
    }

    #[test]
    fn dedup_keeps_distinct_offsets_on_one_partition_separate() {
        let deduped = dedup_fetch_requests(vec![read("g1", "t", 0, 100), read("g2", "t", 0, 500)]);

        assert_eq!(
            deduped.len(),
            2,
            "different offsets are different messages and cannot share a read"
        );
        assert_eq!(deduped[0].offset, 100);
        assert_eq!(deduped[1].offset, 500);
    }

    #[test]
    fn dedup_keeps_same_offset_on_different_partitions_separate() {
        let deduped = dedup_fetch_requests(vec![
            read("g1", "t", 0, 100),
            read("g1", "t", 1, 100),
            read("g1", "other", 0, 100),
        ]);

        assert_eq!(
            deduped.len(),
            3,
            "offset only identifies a read within one partition"
        );
    }

    /// The invariant the whole batching design rests on: an assignment holds
    /// one offset per partition, so a partition must never appear twice in a
    /// generation.
    fn assert_no_duplicate_partitions(generations: &[Vec<FetchRequest>]) {
        for (i, generation) in generations.iter().enumerate() {
            let mut seen = HashSet::new();
            for request in generation {
                assert!(
                    seen.insert(request.tp.clone()),
                    "generation {i} assigns {}/{} twice",
                    request.tp.topic,
                    request.tp.partition
                );
            }
        }
    }

    #[test]
    fn two_offsets_on_one_partition_split_into_two_generations() {
        let generations = split_into_generations(dedup_fetch_requests(vec![
            read("g1", "t", 0, 100),
            read("g2", "t", 0, 500),
        ]));

        assert_eq!(generations.len(), 2);
        assert_no_duplicate_partitions(&generations);
    }

    #[test]
    fn generation_count_follows_the_busiest_partition() {
        // Three groups at three offsets on one partition, and an unrelated
        // partition that should ride along in the first generation.
        let generations = split_into_generations(dedup_fetch_requests(vec![
            read("g1", "t", 0, 100),
            read("g2", "t", 0, 200),
            read("g3", "t", 0, 300),
            read("g1", "t", 1, 100),
        ]));

        assert_eq!(
            generations.len(),
            3,
            "three distinct offsets on one partition need three rounds"
        );
        assert_no_duplicate_partitions(&generations);
        let total: usize = generations.iter().map(Vec::len).sum();
        assert_eq!(total, 4, "no read may be dropped while splitting");
    }

    #[test]
    fn distinct_partitions_all_fit_one_generation() {
        let reads: Vec<_> = (0..50).map(|p| read("g1", "t", p, 10)).collect();
        let generations = split_into_generations(dedup_fetch_requests(reads));

        assert_eq!(
            generations.len(),
            1,
            "no partition repeats, so one round suffices"
        );
        assert_eq!(generations[0].len(), 50);
        assert_no_duplicate_partitions(&generations);
    }

    #[test]
    fn batching_preserves_every_read() {
        // Whatever the batch size, the set of (partition, offset, group) reads
        // must survive dedup, splitting and chunking unchanged.
        let reads = vec![
            read("g1", "t", 0, 100),
            read("g2", "t", 0, 100),
            read("g2", "t", 0, 900),
            read("g1", "t", 1, 100),
            read("g3", "other", 7, 42),
        ];
        let expected: HashSet<(String, String, i32, i64)> = reads
            .iter()
            .map(|(g, tp, o)| (g.clone(), tp.topic.to_string(), tp.partition, *o))
            .collect();

        // Drives the same planner production uses, so a change to how batches
        // are composed is caught here rather than only in a live cluster.
        for batch_size in [2usize, 3, 100] {
            let mut seen: HashSet<(String, String, i32, i64)> = HashSet::new();
            for batch in plan_batches(dedup_fetch_requests(reads.clone()), batch_size) {
                assert!(
                    batch.len() <= batch_size,
                    "batch exceeded partitions_per_batch"
                );
                let mut partitions_in_batch: HashSet<TopicPartition> = HashSet::new();
                for request in &batch {
                    assert!(
                        partitions_in_batch.insert(request.tp.clone()),
                        "batch holds {} twice at batch size {batch_size}; an assignment \
                         carries one offset per partition, so this batch could never \
                         complete",
                        request.tp.topic
                    );
                    for group in &request.groups {
                        assert!(
                            seen.insert((
                                group.clone(),
                                request.tp.topic.to_string(),
                                request.tp.partition,
                                request.offset
                            )),
                            "read emitted twice at batch size {batch_size}"
                        );
                    }
                }
            }
            assert_eq!(
                seen, expected,
                "read set changed at batch size {batch_size}"
            );
        }
    }

    /// Chunking a flat list instead of splitting first would put both reads of
    /// `t/0` in one batch. That batch can never complete, and would attribute
    /// one message to both groups.
    #[test]
    fn plan_batches_never_repeats_a_partition_within_a_batch() {
        let reads = vec![read("g1", "t", 0, 100), read("g2", "t", 0, 900)];
        let batches = plan_batches(dedup_fetch_requests(reads), 2);

        assert_eq!(
            batches.len(),
            2,
            "the two offsets must go in separate batches"
        );
        for batch in &batches {
            assert_eq!(batch.len(), 1);
        }
    }

    /// Both cache conditions have to hold: within TTL *and* at the same offset.
    /// A consumer that moved on must not be served the old offset's timestamp,
    /// which would freeze its reported time lag at a stale value.
    #[test]
    fn cache_entry_serves_only_when_fresh_and_at_the_same_offset() {
        let ttl = Duration::from_secs(60);
        let fresh = CachedTimestamp {
            timestamp_ms: 5_000,
            offset: 100,
            cached_at: Instant::now(),
        };

        assert!(cache_entry_serves(&fresh, 100, ttl));
        // Consumer advanced past the cached offset.
        assert!(!cache_entry_serves(&fresh, 400, ttl));
        // And moved backwards, after a reset.
        assert!(!cache_entry_serves(&fresh, 40, ttl));

        let stale = CachedTimestamp {
            cached_at: Instant::now() - Duration::from_secs(120),
            ..fresh
        };
        assert!(!cache_entry_serves(&stale, 100, ttl));
        // Expiry and offset mismatch together still refuse.
        assert!(!cache_entry_serves(&stale, 400, ttl));
    }

    #[test]
    fn rate_mode_synthesizes_timestamp_from_lag_estimate() {
        use crate::collector::offset_collector::{GroupSnapshot, MemberSnapshot, PhaseTimings};
        use std::collections::HashSet;

        let sampler =
            TimestampSampler::new_rate(RateSampler::new(5, Duration::from_secs(600), 0.01));

        // Prime the rate sampler's history: two watermark observations
        // separated by a small sleep so the rate is well-defined.
        let tp_key = TopicPartition::new("t", 0);

        let mut watermarks = HashMap::new();
        watermarks.insert(tp_key.clone(), (0i64, 100i64));
        let snap1 = OffsetsSnapshot {
            timings: PhaseTimings::default(),
            cluster_name: "c".into(),
            groups: vec![],
            watermarks: watermarks.clone(),
            compacted_topics: HashSet::new(),
            timestamp_ms: 0,
        };
        let _ = tokio::runtime::Runtime::new()
            .unwrap()
            .block_on(sampler.compute_time_lags(&snap1, 0, 1, false, 1))
            .timestamps;

        std::thread::sleep(Duration::from_millis(100));

        // New cycle: hwm moved by 1000 → ~10k msg/sec. Consumer committed
        // at 500 → lag 600. Expected estimated secs: 600 / 10000 = 0.06s.
        let mut watermarks2 = HashMap::new();
        watermarks2.insert(tp_key.clone(), (0i64, 1100i64));
        let mut offsets = HashMap::new();
        offsets.insert(tp_key.clone(), 500i64);
        let snap2 = OffsetsSnapshot {
            timings: PhaseTimings::default(),
            cluster_name: "c".into(),
            groups: vec![GroupSnapshot {
                group_id: "g".into(),
                state: "Stable".into(),
                members: vec![] as Vec<MemberSnapshot>,
                offsets,
            }],
            watermarks: watermarks2,
            compacted_topics: HashSet::new(),
            timestamp_ms: 0,
        };
        let now_ms = 1_000_000_000i64;
        let out = tokio::runtime::Runtime::new()
            .unwrap()
            .block_on(sampler.compute_time_lags(&snap2, now_ms, 1, false, 1))
            .timestamps;

        let ts = out
            .get(&("g".to_string(), tp_key))
            .expect("should produce a synthetic timestamp");
        // Synthesized ts = now_ms - estimated_secs*1000. The exact value
        // depends on how long the OS scheduler actually delayed the
        // thread, which is unstable under CI contention. Only assert
        // sign/order-of-magnitude, not a tight window.
        let lag_ms = now_ms - ts.timestamp_ms;
        assert!(
            lag_ms > 0 && lag_ms < 60_000,
            "synthetic lag_ms out of sanity range: {lag_ms}"
        );
    }
}
