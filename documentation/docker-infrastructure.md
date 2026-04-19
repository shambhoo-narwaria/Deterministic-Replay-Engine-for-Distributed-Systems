# Docker Infrastructure

## Overview

All infrastructure dependencies for this project are containerized using **Docker Compose**. This means you do not need to install Kafka, PostgreSQL, or Redis directly on your machine. A single command spins everything up in isolated containers that communicate over a private Docker network.

```bash
npm run setup:infra
# This runs: docker-compose up -d
```

---

## Why Docker for Infrastructure?

- **Zero local installation** — Kafka, PostgreSQL, and Redis are complex systems. Docker removes the need to install and configure them manually.
- **Reproducible environment** — Every developer gets an identical setup regardless of their operating system.
- **Easy reset** — Run `docker-compose down -v` to tear everything down and start fresh in seconds.
- **Network isolation** — All containers communicate over a private bridge network, exactly as they would in a real cloud deployment.

---

## Container Overview

| Container | Image | Port | Role |
|---|---|---|---|
| `replay-zookeeper` | `confluentinc/cp-zookeeper:7.5.0` | 2181 | Kafka coordination service |
| `replay-kafka` | `confluentinc/cp-kafka:7.5.0` | 9092, 29092 | Event streaming backbone |
| `replay-kafka-init` | `confluentinc/cp-kafka:7.5.0` | — | One-time topic creator |
| `replay-postgres` | `postgres:16-alpine` | 5432 | Persistent event store |
| `replay-db-gui` | `adminer` | 8080 | Web-based database browser |
| `replay-redis` | `redis:7-alpine` | 6379 | Idempotency cache |

---

## Container Deep Dives

### 1. Zookeeper (`replay-zookeeper`)

**What it is:** Zookeeper is a coordination service that Kafka depends on to manage its internal cluster state — things like which broker is the leader, where data is stored, and consumer group offsets.

**Why it's needed:** In the traditional Kafka setup (which this project uses), Kafka cannot start without Zookeeper. In modern Kafka (version 3.3+), there is a mode called **KRaft** that eliminates this dependency, but the Confluent Platform images used here rely on the classic Zookeeper approach, which is more widely understood.

**Port:** `2181` — Kafka connects to this port internally.

```yaml
zookeeper:
  image: confluentinc/cp-zookeeper:7.5.0
  environment:
    ZOOKEEPER_CLIENT_PORT: 2181
    ZOOKEEPER_TICK_TIME: 2000     # Heartbeat interval in milliseconds
```

---

### 2. Kafka (`replay-kafka`)

**What it is:** The event streaming broker that receives, stores, and delivers all events in the system.

**Why it's the most important container:** Every event in the system — `ORDER_CREATED`, `PAYMENT_SUCCESS`, `PAYMENT_FAILED` — flows through this container. Nothing in the distributed system works without it.

**Two Ports (Critical Detail):**

```
Port 9092  → HOST listener
             Used by Node.js services running on your local machine (npm run dev)
             Address: localhost:9092

Port 29092 → PLAINTEXT listener
             Used by other containers inside the Docker network
             Address: kafka:29092
```

This dual-listener configuration is one of the most common stumbling blocks when setting up Kafka with Docker. Services on your host machine connect to `localhost:9092`. Services inside Docker (like if the Node.js apps were containerized) would connect to `kafka:29092`.

**Key Configuration Decisions:**

```yaml
KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"
```
Topics are explicitly created by the `kafka-init` container. This prevents typos from silently creating wrong topics.

```yaml
KAFKA_LOG_RETENTION_HOURS: 168    # 7 days
```
Events are kept for 7 days. This is critical for replay — if events were deleted immediately after consumption (like a traditional message queue), there would be nothing to replay.

```yaml
KAFKA_NUM_PARTITIONS: 3
```
The default number of partitions per topic. 3 partitions allows three consumers to read in parallel.

---

### 3. Kafka Init (`replay-kafka-init`)

**What it is:** A one-time initialization container that runs a shell script to create the Kafka topics and then exits.

**Why it exists:** Kafka won't serve traffic on topics that don't exist (since `AUTO_CREATE_TOPICS_ENABLE` is `false`). This container waits for Kafka to become healthy, then creates the three topics:

| Topic | Partitions | Retention | Purpose |
|---|---|---|---|
| `orders-events` | 3 | 7 days | All order lifecycle events |
| `payments-events` | 3 | 7 days | All payment lifecycle events |
| `system-events` | 1 | 7 days | System-level events (low volume, strict order) |

`system-events` uses only 1 partition because it carries low-volume system signals that require strict global ordering.

---

### 4. PostgreSQL (`replay-postgres`)

**What it is:** A relational database that acts as the **permanent, queryable event store**.

**Why not just use Kafka for storage?**

Kafka is excellent for streaming but poor for ad-hoc queries. You cannot efficiently ask Kafka:
- *"Give me all events for `correlation_id = req-abc-123`"*
- *"Show me all `PAYMENT_FAILED` events from the last 24 hours"*
- *"Count events grouped by service name"*

PostgreSQL with JSONB columns handles all of these queries trivially with standard SQL.

**Automatic Schema Initialization:**

```yaml
volumes:
  - ./scripts/init-db.sql:/docker-entrypoint-initdb.d/init-db.sql
```

PostgreSQL automatically runs any SQL file placed in `/docker-entrypoint-initdb.d/` on first startup. This means the `events`, `replay_sessions`, and `processed_events` tables are created automatically the first time you run `docker-compose up`.

**Connection Details:**
- Host: `localhost`
- Port: `5432`
- Database: `replay_engine`
- Username: `replay_user`
- Password: `replay_pass`

---

### 5. Adminer (`replay-db-gui`)

**What it is:** A lightweight, single-PHP-file web application for browsing and editing PostgreSQL databases directly in your browser.

**Why it's included:** For a debugging project, being able to directly inspect the raw event data is essential. Adminer provides a clean table browser, query editor, and row editor without needing to install a separate desktop tool like DBeaver or TablePlus.

**Access:** Open `http://localhost:8080` in your browser.

**Login:**
- System: `PostgreSQL`
- Server: `postgres`
- Username: `replay_user`
- Password: `replay_pass`
- Database: `replay_engine`

---

### 6. Redis (`replay-redis`)

**What it is:** An in-memory key-value store used exclusively for **idempotency checking** during replay.

**Why Redis instead of PostgreSQL for this?**

During a replay, the engine must check for every single event: *"Has this event already been processed in this session?"*

At scale, this check must be extremely fast. Benchmarks:
- **PostgreSQL** — ~1ms per lookup (bound by disk I/O)
- **Redis** — ~0.1ms per lookup (entirely in-memory, 100k+ ops/sec)

For a replay processing thousands of events, a 10x speed difference is significant.

**Key Strategy:**
```
Key:   "processed:{event_id}:{session_id}"
Value: Unix timestamp of when it was processed
TTL:   24 hours (auto-cleanup of old replay sessions)
```

**Redis Configuration:**
```yaml
command: redis-server --appendonly yes --maxmemory 256mb --maxmemory-policy allkeys-lru
```

- `--appendonly yes` — Persists the Redis data to disk so idempotency records survive a Redis restart.
- `--maxmemory 256mb` — Caps Redis memory usage.
- `--maxmemory-policy allkeys-lru` — When memory is full, evicts the least recently used keys first.

---

## The Docker Network

All containers are connected to a single private bridge network called `replay-network`:

```yaml
networks:
  replay-network:
    driver: bridge
```

Inside this network, containers resolve each other by **service name** as a DNS hostname:
- `kafka:29092` instead of `172.18.0.3:29092`
- `postgres:5432` instead of `172.18.0.4:5432`
- `redis:6379` instead of `172.18.0.5:6379`

This is exactly how microservices communicate in production Kubernetes clusters (using service names as DNS entries), making this a realistic simulation of a real deployment environment.

---

## Persistent Volumes

All stateful containers use named Docker volumes to persist data across restarts:

```yaml
volumes:
  zookeeper-data:   # ZK metadata and snapshots
  zookeeper-log:    # ZK transaction logs
  kafka-data:       # Kafka partition data and offsets
  postgres-data:    # PostgreSQL database files
  redis-data:       # Redis AOF persistence file
```

This means stopping and restarting the containers with `docker-compose stop` / `docker-compose start` **preserves all your data**.

To wipe everything and start completely fresh:
```bash
docker-compose down -v
npm run setup:infra
```

---

## Startup Order & Health Checks

Docker Compose manages the startup order using `depends_on` with health checks:

```
Zookeeper starts
    │ (healthy)
    ▼
Kafka starts
    │ (healthy)
    ▼
kafka-init runs (creates topics) → exits
    │
    ▼
PostgreSQL starts (auto-runs init-db.sql)
    │
    ▼
Adminer + Redis start (independently)
```

Each container has a `healthcheck` command:
- **Zookeeper:** Sends `ruok` command on port 2181
- **Kafka:** Checks broker API versions
- **PostgreSQL:** Runs `pg_isready` command
- **Redis:** Runs `redis-cli ping`

This prevents race conditions where Node.js services try to connect to Kafka before it's ready to accept connections.

---

## Useful Commands

```bash
# Start the full infrastructure stack
docker-compose up -d

# Stop without losing data
docker-compose stop

# Stop and delete all data (fresh start)
docker-compose down -v

# View logs for a specific container
docker-compose logs -f kafka
docker-compose logs -f postgres

# Check which containers are running
docker-compose ps

# Open a shell inside a container
docker exec -it replay-postgres psql -U replay_user -d replay_engine
docker exec -it replay-redis redis-cli
```

---

## Interview Answer

> *"I containerized all infrastructure dependencies — Kafka, Zookeeper, PostgreSQL, Redis, and Adminer — using Docker Compose. This gives every developer a reproducible, zero-install environment identical to production. I configured Kafka with two listeners: port 9092 for host-based Node.js services and port 29092 for inter-container communication within the Docker bridge network. All state is persisted in named volumes, so data survives container restarts, but a single `docker-compose down -v` resets everything for clean testing. The startup order is managed through health checks and `depends_on` conditions to prevent race conditions during initialization."*
