# Deterministic Replay Engine for Distributed Systems

> A production-grade debugging framework for distributed microservices. Built on top of Apache Kafka and PostgreSQL, the engine captures every event in a distributed transaction, stores it in an ordered, queryable event log, and allows engineers to **deterministically replay** any failed production flow — with full **side-effect isolation** — to safely reproduce and verify fixes without touching live infrastructure.

---

## Why This Exists

In a distributed system, a single user action may touch 5+ services over several seconds. When something goes wrong, the traditional debugging process is:

1. Grep through fragmented logs across multiple machines.
2. Guess at the sequence of events.
3. Attempt to "reproduce" the bug locally — which often fails because the exact state is gone.

This engine solves that problem. It treats **the event log as the source of truth** and allows any past transaction to be re-run, step by step, in a controlled environment.

---

## System Architecture

```
                    ┌──────────────────────────┐
                    │     Client / Browser      │
                    └────────────┬─────────────┘
                                 │  HTTP POST /orders
                                 ▼
                    ┌────────────────────────────┐
                    │      Order Service          │
                    │  REST API  |  Event Producer│
                    │       :3001                 │
                    └──────────┬─────────────────┘
                               │ ORDER_CREATED
                               ▼
                    ┌────────────────────────────┐
                    │        Apache Kafka          │
                    │  Durable, Ordered Event Log  │
                    │   orders-events (topic)      │
                    │   payments-events (topic)    │
                    └───┬──────────────┬──────────┘
                        │              │
              EVENT_INGESTOR      PAYMENT_SERVICE
                        │              │
                        ▼              ▼
              ┌──────────────┐  ┌──────────────────┐
              │  PostgreSQL  │  │  Payment Service  │
              │  Event Store │  │  Event Consumer   │
              └──────┬───────┘  │       :3002       │
                     │          └────────┬──────────┘
                     │                   │ PAYMENT_SUCCESS / PAYMENT_FAILED
                     │                   ▼
                     │           (back into Kafka)
                     │                   │
                     │         Order Service consumes
                     │         → Updates order to PAID / CANCELLED
                     │
                     ▼
            ┌──────────────────┐     ┌──────────────────┐
            │    Debug API     │     │  Replay Engine    │
            │  Query + Proxy   │────▶│  Dry-Run + Rebuild│
            │     :3005        │     │      :3004        │
            └──────────────────┘     └──────────────────┘
                     │                        │
                     ▼                        ▼
            ┌──────────────────┐     ┌──────────────────┐
            │  Vanilla JS UI   │     │      Redis        │
            │  Debug Dashboard │     │  Idempotency Cache│
            └──────────────────┘     └──────────────────┘
```

---

## Key Engineering Concepts

### 1. Event-Driven Choreography
Services never call each other directly via HTTP. The `Order Service` publishes events to a Kafka topic and the `Payment Service` subscribes to it. This means:
- Services are **fully decoupled**. If one crashes, the other keeps running.
- Events safely queue up in Kafka and are processed the moment the service recovers.
- The entire flow is **observable** and **replayable** because every state change is captured as an immutable event.

### 2. Distributed Tracing via Correlation IDs
Every incoming HTTP request generates a unique `correlation_id` (e.g., `req-abc-123`). This ID is attached to every Kafka event emitted throughout the entire chain. The result:
- A **complete, ordered timeline** of every event tied to that single request.
- Any event from any service can be traced back to the original user action.
- The Debug UI uses this ID as the primary key for all timeline queries.

### 3. Deterministic Replay
The replay engine fetches all events for a given `correlation_id` from PostgreSQL, ordered exactly by timestamp. It then processes them one-by-one through registered **replay handlers**:
- `ORDER_CREATED` → `orderReplayHandler.handleOrderCreated()`
- `PAYMENT_FAILED` → `paymentReplayHandler.handlePaymentFailed()`

Because the data and the sequence are fixed, the replay is **deterministic** — the same events will always produce the same result.

### 4. Side-Effect Isolation
This is the most critical safety mechanism. During a replay, the engine blocks all real-world operations by injecting a `replayMode: true` flag via dependency injection:
- **Payment Gateway** calls (e.g., Stripe) are skipped — no double-charging.
- **Email notifications** are skipped — no duplicate emails to customers.
- **Webhooks** are skipped — no downstream trigger pollution.

This allows engineers to replay production data against new code changes with **zero real-world consequences**.

### 5. Idempotency (Dual-Layer Strategy)
To prevent duplicate processing during replay, the engine uses two layers:
- **Redis** — O(1) in-memory lookups for high-frequency hot-path checks.
- **PostgreSQL** — Persistent fallback, provides audit trail and survives Redis restarts.

```
Is this event already replayed?
    │
    ├─ Check Redis  → Cache HIT → Skip (fast path)
    │
    └─ Check Postgres → Row exists → Skip (persistent fallback)
                           │
                           └─ Not found → Process event → Mark as processed in both stores
```

---

## Quick Start

### Prerequisites
- Docker + Docker Compose
- Node.js 18+
- npm 9+

### 1. Start Infrastructure
```bash
npm run setup:infra
```
This brings up Apache Kafka, Zookeeper, PostgreSQL, Redis, and Adminer (DB browser), and automatically initializes Kafka topics and the database schema.

### 2. Install Dependencies
```bash
npm install
```

### 3. (Optional) Seed Demo Data
```bash
npm run seed
```
Seeds 20+ realistic event flows — order successes, failures, cancellations, and refunds — so the dashboard has data to explore immediately.

### 4. Start All Services
```bash
npm run dev
```
Starts all 5 services in parallel (Order, Payment, Ingestor, Replay Engine, Debug API).

### 5. Open the Debug Dashboard
Navigate to **[http://localhost:3005](http://localhost:3005)**

---

## Service Ports

| Service | Port | Role |
|---|---|---|
| Order Service | 3001 | REST API + ORDER event producer |
| Payment Service | 3002 | Kafka consumer + PAYMENT event producer |
| Event Ingestor | 3003 | Kafka → PostgreSQL pipeline |
| Replay Engine | 3004 | Dry-run and state rebuild core |
| Debug API + UI | 3005 | Query layer + browser dashboard |
| PostgreSQL | 5432 | Persistent event store |
| Redis | 6379 | Idempotency cache |
| Adminer (DB GUI) | 8080 | Direct database browser |

---

## API Reference

### Order Service (:3001)
| Method | Endpoint | Description |
|--------|----------|-------------|
| `POST` | `/orders` | Create a new order |
| `GET` | `/orders` | List all orders |
| `GET` | `/orders/:id` | Get order by ID |
| `PUT` | `/orders/:id` | Update an order |
| `DELETE` | `/orders/:id` | Cancel an order |
| `GET` | `/health` | Service health check |

### Debug API (:3005)
| Method | Endpoint | Description |
|--------|----------|-------------|
| `GET` | `/flows` | All request flows with failure status |
| `GET` | `/stats` | Aggregate dashboard statistics |
| `GET` | `/timeline/:id` | Formatted, step-by-step event timeline |
| `GET` | `/events/correlation/:id` | Raw events for a correlation ID |
| `GET` | `/events/failures` | All events flagged as failures |
| `GET` | `/events/recent` | Most recent events |
| `GET` | `/events/search?q=` | Full-text event search |
| `POST` | `/replay` | Trigger a replay (dry-run or state-rebuild) |

---

## Replay Modes

### Start Dry Run
Re-runs every event for a given flow through the replay handlers with **no state changes** and **no side effects**. Used to:
- **Verify a bug fix** using real production data before deploying.
- **Understand exactly what happened** during a failure without any risk.

### Start State Rebuild
Re-applies every event in sequence to reconstruct the final state in the database. Used to:
- **Recover from data loss** (e.g., after a database crash).
- **Migrate to a new database** by replaying the historical event log.
- **Backfill a new service** that needs historical state it wasn't alive to see.

---

## Live Demo Scenarios

### Scenario 1: Trigger a Successful Order
Open the dashboard, click **"Create Valid Order"**, and watch the following 4-event chain appear:
1.  `ORDER_CREATED` — Order Service accepts the request
2.  `PAYMENT_INITIATED` — Payment Service picks it up from Kafka
3.  `PAYMENT_SUCCESS` — Simulated bank approves the charge
4.  `ORDER_UPDATED` — Order Service receives the confirmation and marks the order `PAID`

### Scenario 2: Trigger a Payment Failure
Click **"Create Failing Order"**. The `customerId` is prefixed with `fail-`, which signals the payment simulator to trigger `INSUFFICIENT_FUNDS`. Watch:
1.  `ORDER_CREATED`
2.  `PAYMENT_INITIATED`
3.  `PAYMENT_FAILED`
4.  `ORDER_CANCELLED` — Order Service reacts to the failure and closes the order

### Scenario 3: Replay a Failure
1. Click on any failed flow in the dashboard.
2. Click **"Start Dry Run"**.
3. The engine fetches the exact events from the database, runs them through the handlers, and reports what the outcome would be — without touching any live system.

---

## Project Structure

```
├── docker-compose.yml               # Full infrastructure stack
├── package.json                     # npm workspaces root
├── scripts/
│   ├── init-db.sql                  # PostgreSQL schema
│   ├── init-db.js                   # Schema initializer
│   ├── init-kafka.js                # Kafka topic creator
│   ├── seed-events.js               # Demo data seeder
│   └── clear-db.js                  # Reset database
├── core/                            # Shared library (@replay-engine/core)
│   ├── event-schema.js              # EventTypes enum + event factory
│   ├── kafka-producer.js            # Kafkajs producer wrapper
│   ├── kafka-consumer.js            # Kafkajs consumer wrapper
│   ├── correlation-middleware.js    # Express req tracing middleware
│   └── logger.js                    # Structured Winston logger
├── services/
│   ├── order-service/
│   │   ├── src/handlers/order-handler.js   # State machine + event emission
│   │   ├── src/routes/orders.js            # REST route definitions
│   │   └── src/index.js                    # Express app + Kafka consumer
│   └── payment-service/
│       ├── src/handlers/payment-handler.js # Payment logic + side-effect isolation
│       └── src/index.js                    # Kafka consumer bootstrap
├── event-ingestor/
│   └── src/index.js                 # Kafka → PostgreSQL ingestion pipeline
├── replay-engine/
│   ├── src/replayer.js              # Core replay loop + session management
│   ├── src/idempotency.js           # Redis + Postgres dual-layer deduplication
│   ├── src/handlers/
│   │   ├── order-replay-handler.js  # Handles ORDER_* events during replay
│   │   └── payment-replay-handler.js# Handles PAYMENT_* events during replay
│   └── src/index.js                 # Express API for triggering replays
├── debug-api/
│   └── src/
│       ├── index.js                 # API entrypoint + static file serving
│       └── routes/
│           ├── events.js            # Event query routes
│           ├── replay.js            # Replay trigger proxy
│           └── timeline.js          # Human-readable timeline formatter
└── frontend/
    └── public/
        ├── index.html               # Dashboard layout
        ├── style.css                # Vanilla CSS design system
        └── app.js                   # All UI logic — flows, timelines, replays
```

---

## Database Access (Adminer)

To inspect or manipulate raw events directly:
1. Start infra: `npm run setup:infra`
2. Navigate to **[http://localhost:8080](http://localhost:8080)**
3. Login with:
   - **System:** PostgreSQL
   - **Server:** postgres
   - **Username:** replay_user
   - **Password:** replay_pass
   - **Database:** replay_engine
