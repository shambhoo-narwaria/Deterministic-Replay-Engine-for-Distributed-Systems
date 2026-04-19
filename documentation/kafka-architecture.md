# Kafka Architecture

## Overview

Apache Kafka is the **central nervous system** of this distributed system. It acts as the sole communication channel between all services. No service ever makes a direct HTTP call to another service — they communicate exclusively by publishing and subscribing to Kafka topics.

This architecture pattern is called **Event-Driven Choreography**.

---

## Why Kafka, Not HTTP?

| | Direct HTTP (REST) | Kafka (Event-Driven) |
|---|---|---|
| **Coupling** | Tight — Service A must know Service B's URL | Loose — services only know the topic name |
| **Resilience** | If B crashes, A's request fails | If B crashes, events queue safely in Kafka |
| **Scalability** | A must wait for B to respond | A fires and continues; B processes when ready |
| **Observability** | Hard to trace across service boundaries | Every event is captured and ordered in the log |
| **Replay** | Impossible — HTTP calls are ephemeral | Events are replayable by design |

---

## Topics in This Project

This system uses two Kafka topics:

### `orders-events`
Published by the **Order Service**. Contains all order lifecycle events.

| Event Type | Emitted When |
|---|---|
| `ORDER_CREATED` | A new order is submitted via `POST /orders` |
| `ORDER_UPDATED` | An order status changes (e.g., to `PAID`) |
| `ORDER_CANCELLED` | An order is cancelled (manually or due to payment failure) |
| `ORDER_COMPLETED` | An order reaches its final completed state |

### `payments-events`
Published by the **Payment Service**. Contains all payment lifecycle events.

| Event Type | Emitted When |
|---|---|
| `PAYMENT_INITIATED` | The Payment Service begins processing a charge |
| `PAYMENT_SUCCESS` | The bank/gateway approves the charge |
| `PAYMENT_FAILED` | The bank/gateway rejects the charge |
| `PAYMENT_REFUNDED` | A payment is reversed after an order cancellation |

---

## Consumer Groups

Kafka uses **Consumer Groups** to manage which service reads which messages, and to enable load balancing across multiple instances.

| Consumer Group | Subscribed To | Purpose |
|---|---|---|
| `payment-service-group` | `orders-events` | Payment Service processes new orders |
| `order-service-group` | `payments-events` | Order Service reacts to payment outcomes |
| `event-ingestor-group` | `orders-events`, `payments-events` | Ingestor saves all events to PostgreSQL |

Each group maintains its own **offset** — a pointer to the last message it has processed. Groups are completely independent. If the Ingestor crashes and restarts, it picks up exactly where it left off without affecting the Payment Service at all.

---

## The Complete Event Flow

```
User
  │
  │  POST /orders
  ▼
Order Service (:3001)
  │
  │  Emits ORDER_CREATED
  ▼
─── Kafka: orders-events topic ───────────────────────────────────
  │                          │
  │ (payment-service-group)  │  (event-ingestor-group)
  ▼                          ▼
Payment Service (:3002)    Event Ingestor (:3003)
  │                          │
  │ Processes payment         │ Writes to PostgreSQL
  │                          │
  │ Emits PAYMENT_SUCCESS     │
  │   or PAYMENT_FAILED       │
  ▼
─── Kafka: payments-events topic ─────────────────────────────────
  │                          │
  │ (order-service-group)    │  (event-ingestor-group)
  ▼                          ▼
Order Service (:3001)      Event Ingestor (:3003)
  │                          │
  │ Updates order status      │ Writes to PostgreSQL
  │ Emits ORDER_UPDATED       │
  ▼                          ▼
─── Kafka: orders-events topic ─── PostgreSQL (events table) ─────
                                          │
                                          ▼
                                    Debug API (:3005)
                                    Replay Engine (:3004)
```

---

## Kafka Partitioning Strategy

Events are partitioned by `correlation_id`. This guarantees that all events for a single request (the `ORDER_CREATED`, `PAYMENT_INITIATED`, and `PAYMENT_SUCCESS` for the same order) always land in the **same Kafka partition**.

This is critical because Kafka only guarantees ordering **within a single partition**. By partitioning on `correlation_id`, we guarantee that events for a single transaction are always processed in the correct sequence, even when running multiple consumer instances.

---

## The KafkaJS Library

This project uses **`kafkajs`** — the official, industry-standard Kafka client for Node.js. The `@replay-engine/core` package wraps it into two simple factory functions:

### `createProducer(serviceName)`
Returns an object with:
- `connect()` — Opens a persistent TCP connection to the Kafka broker on port `9092`.
- `emit(event)` — Serializes the event object to JSON and pushes it to the appropriate topic based on the event type.
- `disconnect()` — Gracefully closes the connection on service shutdown.

### `createConsumer(serviceName, groupId)`
Returns an object with:
- `subscribe(topics[])` — Registers interest in one or more topics.
- `start(handler)` — Begins the consumer loop. For every message received, it calls `handler(event, metadata)`.
- `disconnect()` — Gracefully closes the connection and commits final offsets.

---

## Interview Answer

> *"I used Apache Kafka as the message broker to fully decouple all microservices. No service ever directly calls another — they communicate exclusively through two Kafka topics: `orders-events` and `payments-events`. Each service has its own independent consumer group, so they process at their own pace and recover from crashes independently. I partitioned events by `correlation_id` to guarantee that all events within a single transaction are processed in order, which is the foundation for the deterministic replay capability."*
