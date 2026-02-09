# Stream Attribution Processor

A real-time stream processor that joins page view and ad click events to produce attributed page views.

## Prerequisites

- Java 21
- Maven 3.8+
- Docker & Docker Compose
- Python 3.x (for data generator)

## Setup

### 1. Start Infrastructure

```bash
docker compose up -d zookeeper kafka
```

### 2. Build the Processor

```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 21)
mvn clean package -DskipTests
```

### 3. Install Python Dependencies (for data generator)

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install kafka-python
```

## Running the Processor

### 1. Start the Stream Processor

```bash
mvn spring-boot:run
```

### 2. Generate Test Data

In a separate terminal:

```bash
source .venv/bin/activate
python3 data_generator.py
```

## Verify Results

### Query the Output Database

```bash
sqlite3 ./output/attributed_page_views.db "SELECT page_view_id, user_id, attributed_campaign_id, attributed_click_id FROM attributed_page_views ORDER BY page_view_id"
```

### Expected Results

| page_view_id | user_id | attributed_campaign_id | attributed_click_id |
|--------------|---------|------------------------|---------------------|
| pv_1 | user_1 | campaign_A | click_1 |
| pv_2 | user_2 | campaign_B | click_2 |
| pv_3 | user_3 | campaign_D | click_3b |
| pv_4 | user_4 | NULL | NULL |
| pv_5 | user_5 | campaign_F | click_5 |
| pv_6 | user_6 | NULL | NULL |

## Configuration

Edit `src/main/resources/application.yml`:

| Property | Default | Description |
|----------|---------|-------------|
| `watermark.allowed-lateness-minutes` | 2 | Max lateness for out-of-order events |
| `kafka.consumer.concurrency` | 3 | Consumer threads per topic |

## Clean Up

```bash
# Stop processor (Ctrl+C)
# Remove output database
rm -f ./output/attributed_page_views.db

# Reset Kafka offsets
docker exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 \
  --group stream-processor-group --reset-offsets --to-earliest --all-topics --execute

# Stop infrastructure
docker compose down
```

## Architecture

See [CHALLENGE.md](CHALLENGE.md) for detailed requirements and design documentation.

---

## Technical Documentation

### Watermark Logic

Watermarks track the progress of event-time across the stream, enabling correct handling of out-of-order events.

**Per-Stream Frontiers:**
- `clickFrontier[partition]`: Highest event_time seen in ad_clicks for each partition
- `pvFrontier[partition]`: Highest event_time seen in page_views for each partition

**Lateness Check:**
```
isLate(event) = event.eventTime < frontier[partition] - allowedLateness
```

Events arriving with event_time more than `allowedLateness` behind their stream's frontier are dropped.

**Flush Decision:**
```
globalWatermark = min(min(clickFrontiers), min(pvFrontiers))
flush(pageView) when globalWatermark > pageView.eventTime + allowedLateness
```

Page views are flushed only when both streams have advanced past the lateness window, ensuring late-arriving clicks can still be attributed.

---

### Write Semantics

**Emit-Once with Idempotent Writes:**

- Each page view is emitted exactly once when its watermark window closes
- Output uses `INSERT OR REPLACE` on `page_view_id` primary key
- If the same page view is reprocessed (after crash), it overwrites the existing record with identical data
- No update/retraction mechanism - attribution is final once emitted

**Why not emit-and-update?**
- Simpler implementation
- Lower write amplification
- Downstream consumers don't need to handle retractions
- Tradeoff: Must wait for watermark before emitting (adds latency equal to `allowedLateness`)

---

### Delivery Guarantees & Failure Modes

**Guarantee: At-Least-Once with Idempotent Sink**

| Component | Guarantee | Mechanism |
|-----------|-----------|----------|
| Kafka Consumer (clicks) | At-least-once | Offset commit after storing in state |
| Kafka Consumer (page views) | At-least-once | **Deferred offset commit after flush** |
| Output Sink | Idempotent | `INSERT OR REPLACE` on primary key |
| End-to-end | Effectively once | Duplicates are deduplicated by sink |

**Deferred Offset Commit for Page Views:**

Page view offsets are NOT committed immediately upon consumption. Instead:
1. Page view is buffered with its Kafka `Acknowledgment`
2. When watermark passes and page view is flushed to sink
3. Only then is the offset committed

This ensures that if a crash occurs while page views are buffered, they will be redelivered on restart.

**Failure Scenarios:**

| Failure Point | Data Impact | Recovery Behavior |
|---------------|-------------|-------------------|
| Crash after Kafka read, before buffering | None | Event redelivered, processed normally |
| Crash with buffered page views | None | **Page views redelivered (offset not committed)** |
| Crash after flush, before offset commit | Duplicate processing | Idempotent write overwrites identical data |
| Crash after offset commit | None | Processing continues from committed offset |

**Known Limitation:**

In-memory click state is lost on crash. On restart:
- Click offsets were already committed (clicks are state, not output)
- Click events before the restart point are NOT replayed
- Page views will be redelivered but may get null attribution if their matching click was processed before crash

**Mitigation:** For production use, consider:
- State checkpointing to persistent storage
- Or accept that crash recovery may result in some null attributions for clicks processed before crash

---

### Concurrency Model

**Thread Architecture:**

```
┌─────────────────────────────────────────────────────────┐
│                    Spring Kafka                          │
├─────────────────────────────────────────────────────────┤
│  ad_clicks topic        │  page_views topic             │
│  ┌─────────────────┐    │  ┌─────────────────┐          │
│  │ Consumer Thread │    │  │ Consumer Thread │          │
│  │   (per partition)│   │  │   (per partition)│         │
│  └────────┬────────┘    │  └────────┬────────┘          │
└───────────┼─────────────┴───────────┼───────────────────┘
            │                         │
            ▼                         ▼
┌─────────────────────────────────────────────────────────┐
│                     JoinEngine                           │
│  ┌─────────────────┐    ┌─────────────────┐             │
│  │ ClickStateStore │    │  PendingBuffer  │             │
│  │ (ConcurrentHash │    │ (ConcurrentHash │             │
│  │  + SkipListSet) │    │  + COWArrayList)│             │
│  └─────────────────┘    └─────────────────┘             │
└─────────────────────────────────────────────────────────┘
            │
            ▼ (scheduled task, single thread)
┌─────────────────────────────────────────────────────────┐
│                    OutputSink                            │
│              (synchronized writes)                       │
└─────────────────────────────────────────────────────────┘
```

**Thread Safety:**
- `ClickStateStore`: `ConcurrentHashMap` + `ConcurrentSkipListSet` for lock-free reads
- `PendingBuffer`: `ConcurrentHashMap` + `CopyOnWriteArrayList` for safe iteration during flush
- `OutputSink`: `synchronized` write method (SQLite is single-writer)
- `WatermarkTracker`: `ConcurrentHashMap.compute()` for atomic updates

**Concurrency Configuration:**
- `kafka.consumer.concurrency=3`: 3 consumer threads per topic
- Partitions are distributed across threads (1 partition = 1 thread)

---

### Capacity Planning & Scaling

**State Size Estimation:**

| State | Size per Entry | Retention | Formula |
|-------|---------------|-----------|--------|
| Click Store | ~200 bytes | 30 min + lateness | `clicks_per_sec × 32 min × 200 bytes` |
| Pending Buffer | ~150 bytes | Until watermark passes | `page_views_per_sec × lateness × 150 bytes` |
| Watermarks | ~50 bytes | Per partition | `num_partitions × 50 bytes` |

**Example (1000 events/sec, 2 min lateness):**
- Click Store: 1000 × 1920 sec × 200 bytes = ~384 MB
- Pending Buffer: 1000 × 120 sec × 150 bytes = ~18 MB
- Total: ~400 MB heap for state

**Scaling Strategies:**

| Dimension | Strategy |
|-----------|----------|
| **Throughput** | Add Kafka partitions + increase consumer concurrency |
| **State size** | Partition by user_id to distribute state across instances |
| **Latency** | Reduce `allowedLateness` (tradeoff: more late event drops) |
| **Availability** | Run multiple instances with different consumer groups (duplicate processing) |

**Horizontal Scaling:**

To scale beyond single instance:
1. Partition Kafka topics by `user_id`
2. Run N instances, each consuming a subset of partitions
3. State is naturally partitioned (user's clicks and page views go to same instance)

**Bottlenecks:**
- SQLite sink is single-threaded (consider PostgreSQL/MySQL for higher write throughput)
- In-memory state limits vertical scaling (consider RocksDB for larger state)

---

## Design Decisions & Tradeoffs

### Watermark-Based Lateness

The processor uses **per-stream watermarks** to determine if an event is "too late":
- A click is late if its event_time is behind the **click stream's frontier** by more than `allowedLateness`
- A page view is late if its event_time is behind the **page view stream's frontier** by more than `allowedLateness`

### Why pv_5 Gets Attributed to campaign_F

In the test data, user_5 has:
- `pv_5`: event_time 12:45, arrives at processing_time 12:45
- `click_5`: event_time 12:40, arrives at processing_time 12:50 ("late" in wall-clock terms)

**Why click_5 is NOT dropped:**

Watermark-based lateness compares an event against **other events in the same stream**, not wall-clock time. When click_5 arrives:
- Click frontier is at 12:40 (from click_4)
- click_5's event_time (12:40) is NOT behind frontier - 2min = 12:38
- Therefore, click_5 is accepted

**Alternative approach (not taken):** Use a combined partition frontier across both streams. This would drop click_5 because the page view frontier would be at 12:45, making click_5 late. However, this creates a problem: in concurrent consumption, one stream can race ahead and incorrectly drop valid events from the slower stream.

### Tradeoffs

| Approach | Pros | Cons |
|----------|------|------|
| **Per-stream frontier (chosen)** | Deterministic, no race conditions between streams | Late clicks relative to page views may still be accepted |
| **Combined partition frontier** | Stricter lateness enforcement | Non-deterministic under concurrent consumption |
| **Wall-clock based lateness** | Simple to understand | Not reproducible, depends on processing speed |

### Flush Strategy

Page views are buffered and flushed when:
1. **Watermark passes**: Global min watermark > event_time + allowedLateness (deterministic)
2. **Stream idle**: No watermark progress for `allowedLateness` duration (handles end-of-stream)

This ensures:
- Out-of-order clicks arriving within lateness window are correctly attributed
- Buffered events eventually flush even when no new events arrive

### Delivery Guarantees

- **At-least-once delivery**: Page view offsets committed only after flush to sink
- **Idempotent writes**: SQLite uses `INSERT OR REPLACE` on page_view_id
- **Crash recovery**: Buffered page views are redelivered on restart

---

### Metrics & Monitoring

The processor exposes metrics via Spring Boot Actuator at `http://localhost:8081/actuator/metrics`.

**Available Metrics:**

| Metric | Type | Description |
|--------|------|-------------|
| `stream.clicks.processed` | Counter | Total clicks processed |
| `stream.clicks.dropped.late` | Counter | Clicks dropped due to lateness |
| `stream.pageviews.processed` | Counter | Total page views processed |
| `stream.pageviews.dropped.late` | Counter | Page views dropped due to lateness |
| `stream.attributions.with_click` | Counter | Attributions with a matching click |
| `stream.attributions.without_click` | Counter | Attributions with null (no click) |
| `stream.flush.duration` | Timer | Time spent in flush operations |
| `stream.state.pending_buffer.size` | Gauge | Current pending page views count |
| `stream.state.click_store.size` | Gauge | Current clicks in state store |

**Query Examples:**

```bash
# Get all metrics
curl http://localhost:8080/actuator/metrics

# Get specific metric
curl http://localhost:8081/actuator/metrics/stream.clicks.processed

# Health check
curl http://localhost:8081/actuator/health
```

**Dashboard:**

Open `http://localhost:8081/` in your browser to view the live metrics dashboard.
![Dashboard Screenshot](docs/dashboard.png)
