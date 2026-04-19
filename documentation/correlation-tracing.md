# Correlation ID Tracing

## What is a Correlation ID?

A `correlation_id` is a **unique identifier** that is attached to every single event, log line, and database record produced by a single user request — across every service that request touches.

In this project, every incoming HTTP request to the Order Service generates a `correlation_id` that looks like this:

```
req-a3f2b1c9-7d4e-4f12-9abc-def012345678
```

This ID travels with the request through its entire lifetime:
- Into the Kafka event the Order Service emits.
- Into every downstream event the Payment Service emits in response.
- Into every row the Event Ingestor writes to PostgreSQL.
- Into every log line every service prints.

The result: a **single string** that gives you the complete picture of everything that happened across your entire distributed system for one user action.

---

## Why is This Necessary?

Without correlation IDs, debugging a distributed system looks like this:

```
Order Service Log:    "Payment failed" at 10:43:22.001
Payment Service Log:  "Gateway timeout" at 10:43:21.889
Database:             3 rows with no connection to each other
```

You are left manually guessing which log lines relate to which request. In a system handling 1,000 requests per second, this is practically impossible.

With correlation IDs, you simply query:
```sql
SELECT * FROM events WHERE correlation_id = 'req-a3f2b1c9' ORDER BY timestamp ASC;
```

And you get the complete, ordered story for that one request, from every service that touched it.

---

## How it is Generated

The `correlation-middleware.js` in `@replay-engine/core` is an Express middleware that runs on every incoming request to the Order Service:

```javascript
// Simplified logic:
function correlationMiddleware(serviceName) {
    return (req, res, next) => {
        // Check if an upstream caller already set a correlation ID
        const existingId = req.headers['x-correlation-id'];

        // If yes, reuse it. If no, generate a brand new one.
        const correlationId = existingId || `req-${uuidv4()}`;

        // Attach to the request object so all handlers can read it
        req.correlationId = correlationId;

        // Echo it back in the response headers (for client-side tracing)
        res.setHeader('x-correlation-id', correlationId);

        next();
    };
}
```

The middleware follows the **"generate or propagate"** pattern — if a `correlation_id` already exists in the incoming request headers, it is reused. This allows an API gateway or a frontend client to inject its own trace ID.

---

## How it Travels Through the System

```
1. Client sends:  POST /orders
                  (no correlation ID)

2. Order Service: Generates correlation_id = "req-abc-123"
                  Saves it to req.correlationId

3. Order Handler: Creates ORDER_CREATED event:
                  {
                    event_id: "evt-001",
                    correlation_id: "req-abc-123",  ← carried forward
                    event_type: "ORDER_CREATED",
                    ...
                  }

4. Kafka:         ORDER_CREATED event sits in orders-events topic
                  with correlation_id = "req-abc-123" in its payload

5. Payment Svc:   Reads the event, extracts correlation_id = "req-abc-123"
                  Creates PAYMENT_INITIATED event:
                  {
                    event_id: "evt-002",
                    correlation_id: "req-abc-123",  ← same ID
                    event_type: "PAYMENT_INITIATED",
                    ...
                  }

6. Payment Svc:   Creates PAYMENT_SUCCESS event:
                  {
                    event_id: "evt-003",
                    correlation_id: "req-abc-123",  ← same ID
                    event_type: "PAYMENT_SUCCESS",
                    ...
                  }

7. Event Ingest:  Writes evt-001, evt-002, evt-003 to PostgreSQL
                  All with correlation_id = "req-abc-123"

8. Debug API:     SELECT * FROM events WHERE correlation_id = 'req-abc-123'
                  → Returns all 3 events as a unified timeline
```

---

## How the Debug Dashboard Uses It

Every "flow" in the Debug Dashboard is grouped by `correlation_id`. When you click on a flow, the UI calls:

```
GET /timeline/req-abc-123
```

The Debug API runs the query above, fetches all events with that ID, and returns them formatted as a step-by-step timeline with time deltas and human-readable descriptions.

The Replay Engine also uses it as its primary key:

```
POST /replay
{ "correlationId": "req-abc-123", "mode": "dry-run" }
```

This tells the engine: *"Fetch all events with this ID from the database and replay them in order."*

---

## Response Headers

Every HTTP response from the Order Service includes the correlation ID in its headers:

```
HTTP/1.1 201 Created
x-correlation-id: req-abc-123
x-request-start: 1776609712973
x-source-service: order-service
```

A frontend application can read this header and store it, allowing it to later submit a direct debug query for that specific request.

---

## Correlation ID vs. Trace ID

You may have heard of distributed tracing tools like OpenTelemetry, Jaeger, or Zipkin. They also use a similar concept called a **Trace ID**.

The approach in this project is a **simplified, self-contained implementation** of the same core concept, built without external tracing infrastructure. For a portfolio project, this is the correct approach — it demonstrates you understand *why* distributed tracing exists and *how* it works, rather than just knowing how to plug in a library.

---

## Interview Answer

> *"I implemented distributed tracing by generating a unique `correlation_id` on every incoming request and propagating it through every Kafka event emitted downstream. This means a single SQL query on the `correlation_id` column reconstructs the complete, ordered event timeline across every service that touched that request — Order Service, Payment Service, and any future services. It's a simplified, self-contained implementation of the same principle behind OpenTelemetry Trace IDs, built without external dependencies to demonstrate I understand the concept from first principles."*
