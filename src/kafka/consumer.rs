use crate::config::ClusterConfig;
use crate::error::{KlagError, Result};
use crate::kafka::client::TopicPartition;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::KafkaError;
use rdkafka::message::Message;
use rdkafka::Offset;
use rdkafka::TopicPartitionList;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};
use tracing::{debug, instrument, warn};

/// Returns a borrowed consumer to the pool on drop, including on panic.
struct PoolGuard<'a> {
    consumer: Option<BaseConsumer>,
    pool: &'a TimestampConsumer,
}

impl Drop for PoolGuard<'_> {
    fn drop(&mut self) {
        if let Some(consumer) = self.consumer.take() {
            self.pool.release(consumer);
        }
    }
}

/// Result of fetching a timestamp from Kafka
#[derive(Debug, Clone)]
pub struct TimestampFetchResult {
    /// The timestamp in milliseconds
    pub timestamp_ms: i64,
}

/// Pool-based timestamp consumer. Maintains a pool of reusable `BaseConsumers`
/// to avoid connection churn (TCP/TLS/SASL handshake per fetch).
pub struct TimestampConsumer {
    config: ClusterConfig,
    cluster_name: String,
    fetch_timeout: Duration,
    consumer_counter: AtomicU64,
    pool: Mutex<Vec<BaseConsumer>>,
    pool_size: usize,
}

impl TimestampConsumer {
    pub fn with_pool_size(
        config: &ClusterConfig,
        pool_size: usize,
        fetch_timeout: Duration,
    ) -> Result<Self> {
        let mut consumer = Self {
            config: config.clone(),
            cluster_name: config.name.clone(),
            fetch_timeout,
            consumer_counter: AtomicU64::new(0),
            pool: Mutex::new(Vec::with_capacity(pool_size)),
            pool_size,
        };

        // Pre-populate the pool
        for _ in 0..pool_size {
            let c = consumer.create_consumer()?;
            consumer.pool.get_mut().unwrap().push(c);
        }

        debug!(
            cluster = %consumer.cluster_name,
            pool_size = pool_size,
            "Created timestamp consumer pool"
        );

        Ok(consumer)
    }

    /// Create a consumer for the pool.
    fn create_consumer(&self) -> Result<BaseConsumer> {
        let counter = self.consumer_counter.fetch_add(1, Ordering::Relaxed);

        let mut client_config = ClientConfig::new();
        client_config
            .set("bootstrap.servers", &self.config.bootstrap_servers)
            .set(
                "client.id",
                format!("klag-exporter-ts-{}-{}", self.config.name, counter),
            )
            .set(
                "group.id",
                format!("klag-exporter-ts-internal-{}", self.config.name),
            )
            .set("enable.auto.commit", "false")
            .set("auto.offset.reset", "earliest")
            // Small fetch size for timestamp sampling
            .set("fetch.max.bytes", "1048576")
            .set("max.partition.fetch.bytes", "262144")
            // Memory tuning: minimize internal buffers and background metadata refresh
            .set("queued.min.messages", "100")
            .set("queued.max.messages.kbytes", "1024")
            .set("topic.metadata.refresh.interval.ms", "-1")
            // Report reaching the end of a partition as an event. Without this a
            // partition holding no message at the requested offset is silent, and
            // the poll below can only conclude "nothing here" by waiting out
            // `fetch_timeout`; with it the answer arrives immediately.
            .set("enable.partition.eof", "true");

        for (key, value) in &self.config.consumer_properties {
            client_config.set(key, value);
        }

        client_config.create().map_err(KlagError::Kafka)
    }

    /// Take a consumer from the pool, or create a new one if the pool is empty.
    fn acquire(&self) -> Result<BaseConsumer> {
        let mut pool = self
            .pool
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        pool.pop().map_or_else(|| self.create_consumer(), Ok)
    }

    /// Return a consumer to the pool. If the pool is full, the consumer is dropped.
    fn release(&self, consumer: BaseConsumer) {
        // Lift any pauses first. Assigning does not clear them: librdkafka
        // resets only RD_KAFKA_TOPPAR_F_LIB_PAUSE when an assignment changes,
        // while pausing from the application sets RD_KAFKA_TOPPAR_F_APP_PAUSE.
        // A consumer returned to the pool still paused would never yield a
        // message on its next borrow.
        if let Some(assignment) = consumer.assignment().ok().filter(|a| a.count() > 0) {
            if let Err(e) = consumer.resume(&assignment) {
                warn!(error = %e, "Failed to resume partitions before returning consumer to pool");
                return;
            }
        }

        // Unassign before returning to pool to clear any partition state
        let empty = rdkafka::TopicPartitionList::new();
        if let Err(e) = consumer.assign(&empty) {
            warn!(error = %e, "Failed to unassign consumer before returning to pool");
            // Don't return a broken consumer to the pool
            return;
        }

        let mut pool = self
            .pool
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if pool.len() < self.pool_size {
            pool.push(consumer);
        }
        // else: pool is full, consumer is dropped
    }

    #[instrument(skip(self), fields(cluster = %self.cluster_name, topic = %tp.topic, partition = tp.partition, offset = offset))]
    pub fn fetch_timestamp(
        &self,
        tp: &TopicPartition,
        offset: i64,
    ) -> Result<Option<TimestampFetchResult>> {
        let consumer = self.acquire()?;

        let guard = PoolGuard {
            consumer: Some(consumer),
            pool: self,
        };
        let consumer = guard.consumer.as_ref().unwrap();

        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset(&tp.topic, tp.partition, Offset::Offset(offset))
            .map_err(KlagError::Kafka)?;

        consumer.assign(&tpl).map_err(KlagError::Kafka)?;

        let result = consumer.poll(self.fetch_timeout).map_or_else(
            || {
                debug!(
                    topic = %tp.topic,
                    partition = tp.partition,
                    offset = offset,
                    "No message available at offset (may be beyond high watermark)"
                );
                Ok(None)
            },
            |result| match result {
                Ok(msg) => {
                    let timestamp = msg.timestamp().to_millis();

                    debug!(
                        topic = %tp.topic,
                        partition = tp.partition,
                        requested_offset = offset,
                        actual_offset = msg.offset(),
                        timestamp = ?timestamp,
                        "Fetched message timestamp"
                    );

                    Ok(timestamp.map(|ts| TimestampFetchResult { timestamp_ms: ts }))
                }
                // End of partition is not a failure: it is the definitive answer
                // that no message exists at the requested offset. librdkafka
                // delivers it as an error, so it has to be matched before the
                // general arm or it would be logged and propagated as one.
                Err(KafkaError::PartitionEOF(_)) => {
                    debug!(
                        topic = %tp.topic,
                        partition = tp.partition,
                        offset = offset,
                        "Reached end of partition; no message at offset"
                    );
                    Ok(None)
                }
                Err(e) => {
                    warn!(
                        topic = %tp.topic,
                        partition = tp.partition,
                        error = %e,
                        "Failed to fetch message"
                    );
                    Err(KlagError::Kafka(e))
                }
            },
        );
        // Take consumer out of guard so drop still returns it to pool
        // (guard.drop() handles the release)
        result
    }

    /// Recycle all pooled consumers to release accumulated librdkafka metadata.
    /// Builds the new pool first — if any consumer creation fails, the old pool is kept.
    pub fn recycle_pool(&self) -> Result<()> {
        let mut new_consumers = Vec::with_capacity(self.pool_size);
        for _ in 0..self.pool_size {
            new_consumers.push(self.create_consumer()?);
        }

        let mut pool = self
            .pool
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *pool = new_consumers;
        drop(pool);

        debug!(
            cluster = %self.cluster_name,
            pool_size = self.pool_size,
            "Recycled timestamp consumer pool"
        );
        Ok(())
    }

    /// Read the message at each requested offset using a single consumer.
    ///
    /// All partitions are assigned at once so librdkafka can coalesce them into
    /// roughly one fetch request per broker, rather than one round trip per
    /// partition. Every request must name a distinct `TopicPartition`: an
    /// assignment holds one offset per partition, so two reads of the same
    /// partition have to go in separate batches. Each partition is paused as
    /// soon as it yields, so the batch costs one message per partition rather
    /// than a read to the end of every log.
    ///
    /// Returns one entry per request, in the order given. A partition that
    /// yields no message reports `None`, the same outcome a single-partition
    /// fetch gives on timeout.
    ///
    /// The batch runs until every partition has answered or `fetch_timeout`
    /// expires, so one unresponsive partition holds the whole batch until the
    /// deadline. A poll error also ends the batch, leaving every partition that
    /// had not yet answered reporting `None`.
    ///
    /// Failing to acquire a consumer or to assign fails the whole batch, since
    /// neither is attributable to one partition.
    pub fn fetch_timestamps_batch(
        &self,
        requests: &[(TopicPartition, i64)],
    ) -> Result<Vec<(TopicPartition, Option<TimestampFetchResult>)>> {
        if requests.is_empty() {
            return Ok(Vec::new());
        }

        let consumer = self.acquire()?;
        let guard = PoolGuard {
            consumer: Some(consumer),
            pool: self,
        };
        let consumer = guard.consumer.as_ref().unwrap();

        let mut tpl = TopicPartitionList::new();
        for (tp, offset) in requests {
            tpl.add_partition_offset(&tp.topic, tp.partition, Offset::Offset(*offset))
                .map_err(KlagError::Kafka)?;
        }
        consumer.assign(&tpl).map_err(KlagError::Kafka)?;

        let mut found: HashMap<TopicPartition, i64> = HashMap::new();
        let deadline = Instant::now() + self.fetch_timeout;

        // `found` is keyed by partition, so a repeated partition would leave the
        // loop below unable to reach `requests.len()` and the batch would run to
        // its deadline every time. Callers split such reads across batches.
        debug_assert_eq!(
            requests
                .iter()
                .map(|(tp, _)| tp)
                .collect::<std::collections::HashSet<_>>()
                .len(),
            requests.len(),
            "a batch must name each partition once"
        );

        while found.len() < requests.len() {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }
            match consumer.poll(remaining) {
                None => break,
                Some(Ok(msg)) => {
                    let tp = TopicPartition::new(msg.topic(), msg.partition());
                    if found.contains_key(&tp) {
                        continue;
                    }
                    // A message with no timestamp is as unusable as none at
                    // all; record it so the batch does not wait on it.
                    let ts = msg.timestamp().to_millis().unwrap_or(i64::MIN);
                    found.insert(tp.clone(), ts);

                    debug!(
                        topic = %tp.topic,
                        partition = tp.partition,
                        actual_offset = msg.offset(),
                        timestamp = ?ts,
                        "Read message timestamp in batch"
                    );

                    // Only the first message of each partition is wanted. Left
                    // running, librdkafka reads the partition on to the end of
                    // the log: it fills the shared queue with records that are
                    // discarded, delaying the first message of partitions that
                    // have not answered yet, and raises an end-of-partition
                    // event once it gets there. Pausing stops the fetch and
                    // drops what is already queued for this partition.
                    let mut one = TopicPartitionList::new();
                    one.add_partition(&tp.topic, tp.partition);
                    if let Err(e) = consumer.pause(&one) {
                        warn!(
                            cluster = %self.cluster_name,
                            topic = %tp.topic,
                            partition = tp.partition,
                            error = %e,
                            "Failed to pause partition after reading its timestamp"
                        );
                    }
                }
                // End of partition means that partition has nothing to give.
                // It cannot be used to decide the batch is finished:
                // rust-rdkafka discards the topic when it builds
                // KafkaError::PartitionEOF, so the event carries only an index,
                // and across a multi-topic batch two partitions share one. The
                // deadline is what ends the batch. Matched ahead of the general
                // arm because reaching the end of a log is not a failure.
                Some(Err(KafkaError::PartitionEOF(_))) => {}
                Some(Err(e)) => {
                    warn!(
                        cluster = %self.cluster_name,
                        error = %e,
                        "Batched timestamp fetch failed"
                    );
                    break;
                }
            }
        }

        // Pauses are lifted by `release()` when the guard drops, so they are
        // cleared even if this function unwinds partway through the batch.

        Ok(requests
            .iter()
            .map(|(tp, _)| {
                let result = match found.get(tp) {
                    Some(&ts) if ts != i64::MIN => Some(TimestampFetchResult { timestamp_ms: ts }),
                    _ => None,
                };
                (tp.clone(), result)
            })
            .collect())
    }
}

impl std::fmt::Debug for TimestampConsumer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TimestampConsumer")
            .field("cluster", &self.cluster_name)
            .field("pool_size", &self.pool_size)
            .finish()
    }
}
