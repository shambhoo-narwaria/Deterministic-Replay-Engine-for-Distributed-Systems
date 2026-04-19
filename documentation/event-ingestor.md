# Event Ingestor

## What is the Event Ingestor?

Think of it as a **silent recorder** that sits behind the scenes. It has one single job:

> **Listen to everything happening on Kafka and save a permanent copy to PostgreSQL.**

The Order Service and Payment Service emit events to Kafka — but Kafka is **not a database**. It stores events temporarily and consumers can only read them in real-time as they stream through. Once a consumer processes an event and moves its offset forward, that event is essentially "gone" from the perspective of queries.

The Event Ingestor solves this by being a **dedicated, persistent listener** that writes every event into PostgreSQL, where it can be queried, searched, and filtered forever.

---

## How it Flows Internally

```
Kafka (orders-events topic)   ──┐
                                 ├──▶  Event Ingestor  ──▶  PostgreSQL (events table)
Kafka (payments-events topic)  ──┘
```

The ingestor subscribes to **both** Kafka topics simultaneously using two consumer instances. For every message it receives, it performs the following steps:

1. **Deserializes** the raw JSON bytes from Kafka back into a structured event object.
2. **Validates** that the event conforms to the expected schema (has `event_id`, `event_type`, `correlation_id`, etc.).
3. **Performs an upsert** into the PostgreSQL `events` table using `event_id` as the unique key.

### The Upsert Query

```sql
INSERT INTO events (event_id, correlation_id, event_type, service, timestamp, payload, metadata)
VALUES ($1, $2, $3, $4, $5, $6, $7)
ON CONFLICT (event_id) DO NOTHING;
```

Step 3 is the most critical part — the `ON CONFLICT DO NOTHING` clause means if the **same event arrives twice** (which can happen because of Kafka's *at-least-once* delivery guarantee), the database simply ignores the duplicate. This is exactly what makes the Ingestor **idempotent**.

---

## Why not let each service write to the database directly?

If every service wrote its own events directly to PostgreSQL:

- **Database credentials in every service** — a security and operational nightmare to manage at scale.
- **Fragmented schema** — each service owning its own tables, making cross-service queries complex.
- **Impossible unified timelines** — you couldn't reconstruct what happened across the Order Service and the Payment Service without expensive `JOIN`s across separate schemas.

By having one centralized ingestor, the entire event log lives in **one table, one schema, one place**, making cross-service timeline queries trivial.

---

## Architectural Role

```
                          ┌────────────────────────────┐
  Order Service  ────────▶│                             │
                          │       Apache Kafka          │
  Payment Service ───────▶│  (Temporary, Streaming Log) │
                          │                             │
                          └──────────┬──────────────────┘
                                     │ (subscribed to both topics)
                                     ▼
                         ┌───────────────────────────┐
                         │      Event Ingestor        │
                         │  - Validates event schema  │
                         │  - Idempotent upsert       │
                         │  - No business logic       │
                         └──────────┬────────────────┘
                                    │
                                    ▼
                         ┌───────────────────────────┐
                         │    PostgreSQL (events)     │
                         │  - Permanent storage       │
                         │  - Queryable by any service│
                         │  - Source of truth for     │
                         │    replay and debugging    │
                         └───────────────────────────┘
```

---

## Key Design Principles

### 1. No Business Logic
The Ingestor is intentionally "dumb". It does **not** make decisions about events. It does not filter, transform, or react to specific event types. Its only concern is storage. Business logic stays in the Order Service and Payment Service.

### 2. At-Least-Once Safety
Kafka guarantees that every event will be delivered **at least once** — but may occasionally deliver the same event twice during consumer group rebalancing or network retries. The idempotent upsert (`ON CONFLICT DO NOTHING`) makes this completely safe.

### 3. Decoupled from Consumers
The Event Ingestor is a completely **separate Kafka consumer group** (`event-ingestor-group`). This means it has its own position (offset) in the Kafka log. Even if every other service is offline, the Ingestor independently keeps consuming and storing events. Conversely, even if the Ingestor crashes, the Order and Payment services continue operating normally.

### 4. The Foundation of Replay
The Replay Engine and the Debug API both depend entirely on the data the Ingestor has written. Without the Ingestor, there would be nothing to query or replay. It is the **silent foundation** the entire debugging infrastructure is built on.

---

## What the `events` Table Looks Like

| Column | Type | Description |
|---|---|---|
| `event_id` | `UUID` | Globally unique event identifier (PRIMARY KEY) |
| `correlation_id` | `VARCHAR` | Ties all events from one request together |
| `event_type` | `VARCHAR` | e.g., `ORDER_CREATED`, `PAYMENT_FAILED` |
| `service` | `VARCHAR` | Which service emitted this event |
| `timestamp` | `BIGINT` | Unix epoch milliseconds when the event occurred |
| `payload` | `JSONB` | The full event data (order details, payment info, etc.) |
| `metadata` | `JSONB` | Kafka metadata (topic, partition, offset, ingestion time) |
| `created_at` | `TIMESTAMPTZ` | When the Ingestor wrote this row |

---

## Interview Answer

> *"The Event Ingestor is a dedicated micro-consumer that acts as an audit-log bridge between Kafka and PostgreSQL. Services emit events to Kafka for real-time processing, but the Ingestor gives those ephemeral events a permanent, queryable home. Because it uses idempotent upserts keyed on `event_id`, it handles Kafka's at-least-once delivery semantics safely with no duplicate records. It intentionally contains no business logic — it is a pure persistence layer that forms the foundation of the entire Replay and Debug infrastructure."*
