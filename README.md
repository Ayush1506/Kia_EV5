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

- **At-least-once delivery**: Offsets committed after processing
- **Idempotent writes**: SQLite uses `INSERT OR REPLACE` on page_view_id
- **Crash recovery**: On restart, uncommitted events are reprocessed
