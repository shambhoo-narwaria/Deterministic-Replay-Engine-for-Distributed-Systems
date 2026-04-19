# Replay Engine

## What is the Replay Engine?

The Replay Engine is the **core intellectual contribution** of this project. It is a dedicated service that can take any past distributed transaction — identified by its `correlation_id` — fetch every event that occurred during that transaction from PostgreSQL, and **re-execute them in the exact original sequence**.

It is deterministic: given the same events, it always produces the same result.

---

## The Problem it Solves

In a distributed system, a bug in production often looks like this:

1. An engineer gets an alert: *"Payment failed for order `ord-abc123`"*.
2. They look at fragmented logs across 3 services.
3. They try to reproduce the failure locally — but the exact in-memory state from that moment is **gone**.
4. They deploy a fix and *hope* it works.

The Replay Engine changes this entirely. Instead of guessing, the engineer can:
1. Open the Debug Dashboard.
2. Find the failed flow by `correlation_id`.
3. Click **Start Dry Run** and watch the engine re-execute every step of that exact failure — safely, in isolation, against their local code.

---

## How it Works — Step by Step

### Step 1: Fetch Events
```sql
SELECT * FROM events
WHERE correlation_id = $1
ORDER BY timestamp ASC;
```
All events for the transaction are fetched **in chronological order**. This is the foundation of determinism — the order is fixed.

### Step 2: Create a Replay Session
A session record is written to the `replay_sessions` table:
```json
{
  "session_id": "replay-a1b2c3d4",
  "correlation_id": "req-xyz-789",
  "mode": "dry-run",
  "status": "RUNNING",
  "triggered_by": "api"
}
```
This provides an audit trail of every replay ever triggered.

### Step 3: Process Events Sequentially (The Core Loop)
For each event, in strict timestamp order:

```
Event arrives
    │
    ▼
Idempotency Check (Redis → PostgreSQL)
    │
    ├─ Already processed? → SKIP → record "skipped" in session timeline
    │
    └─ Not processed?
            │
            ▼
        Find Handler in Registry
            │
            ├─ ORDER_CREATED   → orderReplayHandler.handleOrderCreated()
            ├─ PAYMENT_FAILED  → paymentReplayHandler.handlePaymentFailed()
            └─ (no handler)    → SKIP with warning
                    │
                    ▼
                Execute Handler (with replayMode: true)
                    │
                    ▼
                Record Result (PROCESSED / FAILED / SKIPPED)
```

### Step 4: Finalize Session
After all events are processed, the session is updated:
```json
{
  "status": "COMPLETED",
  "processed_count": 3,
  "skipped_count": 0,
  "failed_count": 0,
  "duration_ms": 47
}
```

---

## The Handler Registry

The engine uses a **registry pattern** to route events to the correct handler:

```javascript
const handlerRegistry = {
    ORDER_CREATED:      orderReplayHandler.handleOrderCreated,
    ORDER_UPDATED:      orderReplayHandler.handleOrderUpdated,
    ORDER_CANCELLED:    orderReplayHandler.handleOrderCancelled,
    PAYMENT_INITIATED:  paymentReplayHandler.handlePaymentInitiated,
    PAYMENT_SUCCESS:    paymentReplayHandler.handlePaymentSuccess,
    PAYMENT_FAILED:     paymentReplayHandler.handlePaymentFailed,
    PAYMENT_REFUNDED:   paymentReplayHandler.handlePaymentRefunded,
};
```

Adding support for a brand new event type only requires:
1. Creating a new handler file in `replay-engine/src/handlers/`.
2. Registering it in the registry above.
The replay loop itself never changes.

---

## The Two Replay Modes

### Dry Run (`mode: "dry-run"`)
- **Re-runs all event handlers** to simulate what would happen.
- **Does NOT persist any state changes** to the database.
- **Blocks all side effects** (payments, emails, webhooks).
- **Use case:** Debugging — verify a fix works using real production data before deploying.

### State Rebuild (`mode: "state-rebuild"`)
- **Re-runs all event handlers** and **applies real state changes** to the database.
- **Still blocks external side effects** (no double-charging).
- **Use case:** Recovery — reconstruct the database after data loss, or backfill a new service with historical state.

---

## Side-Effect Isolation

This is the most critical safety mechanism. Every handler receives a `replayMode` flag via dependency injection:

```javascript
// In the Payment Replay Handler:
if (!replayMode) {
    // Normal mode — call the real Stripe API
    await callPaymentGateway(details);
    await sendPaymentEmail(customerId, amount);
    await triggerWebhook(successEvent);
} else {
    // Replay mode — skip all of this entirely
    logger.info('[REPLAY MODE] Skipping payment gateway call');
}
```

This means an engineer can replay a real customer's failed payment 100 times to debug it without ever actually charging their card or sending them 100 emails.

---

## Idempotency Protection

The engine tracks every event it has processed using a **dual-layer idempotency store**:

- **Redis** — Checked first. O(1) speed, handles high-frequency replay loops.
- **PostgreSQL** — Persistent fallback. Survives Redis restarts and provides an audit trail.

This prevents the same event from being processed twice in a single replay session, which would corrupt aggregate state and counters.

---

## Interview Answer

> *"The Replay Engine is the core of the project. It fetches every event for a given correlation ID from PostgreSQL in strict timestamp order and routes each one through a handler registry. The key insight is side-effect isolation — by injecting a `replayMode` flag, every handler knows to skip external calls like payment gateways and email systems. Combined with dual-layer idempotency checks via Redis and PostgreSQL, this allows engineers to safely replay any production failure deterministically against new code, using real data, with zero real-world consequences."*
