# Deterministic Replay Engine for Distributed Systems

> **"A Kafka-based event-sourced debugging system that allows deterministic replay of distributed workflows, reducing debugging time by reconstructing exact system state from event history."**

## Architecture

```
                    ┌──────────────────────────┐
                    │        Client/API        │
                    └────────────┬─────────────┘
                                 │
        ┌────────────────────────┼────────────────────────┐
        ▼                        ▼                        │
┌───────────────┐     ┌───────────────┐                   │
│ Order Service │     │ Payment Svc   │                   │
│   (REST)      │     │  (Event-Driven)│                  │
│   :3001       │     │   :3002       │                   │
└──────┬────────┘     └──────┬────────┘                   │
       │ emit                │ emit                       │
       └──────────────┬──────┘                            │
                      ▼                                   │
              ┌────────────────────┐                      │
              │   Kafka (Events)   │                      │
              │  Ordered, Durable  │                      │
              │  Replayable Log    │                      │
              └──────────┬─────────┘                      │
                         │                                │
          ┌──────────────┼──────────────┐                 │
          ▼              │              ▼                 │
 ┌────────────────┐      │     ┌────────────────┐         │
 │ Event Ingestor │      │     │ Replay Engine  │         │
 │    :3003       │      │     │    :3004       │         │
 └──────┬─────────┘      │     └──────┬─────────┘         │
        │                │            │                   │
        ▼                │            ▼                   │
 ┌────────────┐          │     ┌────────────┐             │
 │ PostgreSQL │◄─────────┘     │   Redis    │             │
 │ Event Store│                │ Idempotency│             │
 └─────┬──────┘                └────────────┘             │
       │                                                  │
       ▼                                                  │
 ┌──────────────┐                                         │
 │ Debug API &  │◄────────────────────────────────────────┘
 │ Vanilla UI   │
 │    :3005     │
 └──────────────┘
```

## Quick Start

### Prerequisites
- Docker + Docker Compose
- Node.js 18+
- npm 9+

### 1. Start Infrastructure
```bash
npm run setup:infra
```
This starts Kafka, Zookeeper, PostgreSQL, Redis, Adminer (DB UI), and automatically initializes your topics and database schemas!

### 2. Install Dependencies
```bash
npm install
```

### 3. Seed Demo Data
```bash
npm run seed
```

### 4. Clear Database (Optional Reset)
```bash
npm run clear
```

### 5. Start Services
```bash
npm run dev
```

### 6. Open Debug UI
Navigate to **`http://localhost:3005`**

## API Reference

### Order Service (:3001)
| Method | Endpoint | Description |
|--------|----------|-------------|
| POST | `/orders` | Create a new order |
| GET | `/orders` | List all orders |
| GET | `/orders/:id` | Get order by ID |
| PUT | `/orders/:id` | Update an order |
| DELETE | `/orders/:id` | Cancel an order |

### Debug API (:3005)
| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/events/correlation/:id` | Full event timeline |
| GET | `/events/recent` | Recent events |
| GET | `/events/failures` | Failure events |
| GET | `/events/search?q=` | Search events |
| GET | `/timeline/:correlationId` | Formatted timeline |
| POST | `/replay` | Trigger replay |
| GET | `/flows` | List request flows |
| GET | `/stats` | Dashboard statistics |

## Key Design Decisions

### 1. Correlation ID
Every request gets a unique `correlation_id` (`req-xxxxx`) that follows it across ALL services. This is the foundation of debugging.

### 2. Kafka Partitioning
Events are partitioned by `correlation_id`, ensuring all events for a single request flow are ordered within the same partition.

### 3. Idempotency (Dual Strategy)
- **Redis**: O(1) hot-path checks during replay (100k+ ops/sec)
- **PostgreSQL**: Persistent backup for audit and recovery

### 4. Side-Effect Isolation
During replay, ALL external calls are blocked:
- Payment gateway calls
- Email notifications
- Webhook triggers
- SMS alerts

### 5. Replay Modes
- **Dry Run**: Safe simulation — no state changes
- **State Rebuild**: Recreates database state from events

## Database GUI & Data Manipulation
As an event-sourced system, viewing and manipulating raw records is critical for demonstrating debugging flows. 

### Web GUI (Adminer)
A lightweight web interface is included in the Docker infrastructure.
1. Start it via `docker-compose up -d adminer`
2. Navigate to **`http://localhost:8080`**
3. **Login Details:**
   - **System:** PostgreSQL
   - **Server:** postgres
   - **Username:** replay_user
   - **Password:** replay_pass
   - **Database:** replay_engine

### VS Code Extension (Recommended)
Install the `PostgreSQL` or `Database Client` extension in VS Code and connect using:
`localhost:5432` / `replay_user` / `replay_pass` / `replay_engine`

### Example Demo: Corrupting Data for Replay
To prove the power of the State Rebuilder and Idempotency logic to an interviewer:
1. Open the **`events`** table via Adminer or VS Code.
2. Locate a `PAYMENT_FAILED` event (e.g., due to "Insufficient funds").
3. Edit the JSON cell and manipulate the payload (e.g., change error to `"Fixed by bank"`). Save.
4. Click **Start Dry Run** in the Debug UI (`http://localhost:3005`) and show how the system immediately adapts to the real-time injected fix without code deployment!

## Project Structure

```
├── docker-compose.yml         # Infrastructure (Kafka, PostgreSQL, Redis)
├── scripts/
│   ├── init-db.sql            # Database schema
│   └── seed-events.js         # Demo data generator
├── core/                      # Shared utilities
│   ├── event-schema.js        # Event type definitions
│   ├── kafka-producer.js      # Centralized producer
│   ├── kafka-consumer.js      # Centralized consumer
│   ├── correlation-middleware.js # Request tracing
│   └── logger.js              # Structured logging
├── services/
│   ├── order-service/         # REST API + event producer
│   └── payment-service/       # Event consumer + producer
├── event-ingestor/            # Kafka → PostgreSQL pipeline
├── replay-engine/             # Deterministic replay core
│   ├── replayer.js            # Event replay logic
│   ├── idempotency.js         # Redis deduplication
│   └── handlers/              # Per-event-type replay handlers
├── debug-api/                 # Query + timeline API
│   └── routes/
│       ├── events.js          # Event queries
│       ├── replay.js          # Replay proxy
│       └── timeline.js        # Formatted timelines
└── frontend/                  # Lightweight Vanilla UI
    └── public/
        ├── index.html         # Main dashboard
        ├── style.css          # Vanilla CSS styling
        └── app.js             # API fetching & interaction
```
