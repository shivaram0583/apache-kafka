# Module 4: Kafka in System Design

**Duration:** ~3 hours  
**Prerequisites:** Modules 1–3  
**Key Question:** *How do you design real systems around Kafka, and when should you NOT use it?*

---

## 🎯 Learning Goals

By the end of this module, you will:

1. Design event-driven architectures using Kafka
2. Understand how Kafka enables service decoupling
3. Know the basics of CQRS and event sourcing
4. Make informed decisions about when Kafka is (and isn't) the right tool
5. Draw Kafka-based system designs for interviews
6. Evaluate trade-offs between REST, queues, databases, and Kafka

---

## 4.1 Event-Driven Architecture (EDA) (~40 min)

### What Is an Event?

An **event** is a record of something that happened. It is immutable — once it happened, it cannot "un-happen."

```
EVENTS vs COMMANDS vs QUERIES:

  EVENT (past tense — a fact):
    "OrderPlaced"       → Something happened
    "PaymentReceived"   → Can't undo the fact it was received
    "UserRegistered"    → Immutable record

  COMMAND (imperative — a request):
    "PlaceOrder"        → Someone wants something to happen
    "ProcessPayment"    → May succeed or fail
    "RegisterUser"      → Directed at a specific service

  QUERY (question — a read):
    "GetOrderStatus"    → No side effects
    "ListUserOrders"    → Synchronous, needs response
    "CheckInventory"    → Point-in-time read
```

### Traditional Architecture vs Event-Driven

```
TRADITIONAL (Orchestration — Command-driven):

  ┌──────────┐  1. PlaceOrder   ┌──────────┐  2. ProcessPayment  ┌──────────┐
  │  Order   │─────────────────►│ Payment  │────────────────────►│Inventory │
  │ Service  │◄─────────────────│ Service  │◄────────────────────│ Service  │
  │(orchestr)│  4. PaymentOK    │          │  3. Reserved        │          │
  └──────────┘                  └──────────┘                     └──────────┘
       │                                                              ▲
       │  5. SendConfirmation                                         │
       └──────────────────────►┌──────────┐                          │
                               │  Email   │                          │
                               │ Service  │──────────────────────────┘
                               └──────────┘   (tight coupling everywhere)

  Problems:
  • Order Service knows about ALL downstream services
  • Adding a new service = change Order Service code
  • If Email Service is slow, entire flow is slow
  • One failure can cascade to everything


EVENT-DRIVEN (Choreography — Event-driven):

  ┌──────────┐  OrderPlaced    ┌─────────┐
  │  Order   │────────────────►│  KAFKA  │
  │ Service  │  (fire & forget)│         │
  └──────────┘                 │  Topic: │
                               │  order- │
                               │  events │
                               └─────────┘
                                │  │  │  │
                    ┌───────────┘  │  │  └────────────┐
                    ▼              ▼  ▼                ▼
              ┌──────────┐ ┌──────────┐ ┌──────────┐ ┌──────────┐
              │ Payment  │ │Inventory │ │  Email   │ │Analytics │
              │ Service  │ │ Service  │ │ Service  │ │ Service  │
              └──────────┘ └──────────┘ └──────────┘ └──────────┘
              (each subscribes independently)

  Benefits:
  • Order Service knows NOTHING about downstream services
  • Adding a new service = just subscribe to the topic
  • Email Service being slow doesn't affect orders
  • Services are independently deployable and scalable
```

### Orchestration vs Choreography

```
┌──────────────────┬─────────────────────┬─────────────────────┐
│                  │  ORCHESTRATION       │  CHOREOGRAPHY        │
├──────────────────┼─────────────────────┼─────────────────────┤
│ Pattern          │ Central coordinator │ Decentralized events │
│ Communication    │ Commands (REST/gRPC)│ Events (Kafka)       │
│ Coupling         │ Tight (knows all)   │ Loose (knows none)   │
│ Visibility       │ One place to see    │ Distributed flow     │
│                  │ the full flow       │ (harder to trace)    │
│ Failure handling │ Orchestrator retries│ Each service handles │
│ Adding service   │ Change orchestrator │ Just subscribe       │
│ Best for         │ Simple workflows    │ Complex event flows  │
│ Kafka role       │ Not typical         │ Central event bus    │
│ Example          │ REST call chain     │ Pub/sub via topics   │
└──────────────────┴─────────────────────┴─────────────────────┘

REAL-WORLD: Most systems use BOTH.
  • Synchronous orchestration for queries and validation
  • Asynchronous choreography for side-effects and workflows
```

### Event Anatomy Best Practices

```json
{
  "eventId": "evt-550e8400-e29b",
  "eventType": "OrderPlaced",
  "eventVersion": "1.0",
  "timestamp": "2025-01-15T10:30:00Z",
  "source": "order-service",
  "correlationId": "req-abc-123",
  "payload": {
    "orderId": "ORD-12345",
    "userId": "USR-67890",
    "items": [
      {"productId": "PROD-001", "quantity": 2, "price": 29.99}
    ],
    "totalAmount": 59.98,
    "currency": "USD"
  }
}
```

```
EVENT DESIGN RULES:
┌──────────────────────────────────────────────────────────┐
│ 1. Past tense: "OrderPlaced" not "PlaceOrder"           │
│ 2. Self-contained: Include all data consumers need      │
│ 3. Immutable: Never modify a published event            │
│ 4. Versioned: eventVersion for schema evolution         │
│ 5. Identified: Unique eventId for deduplication         │
│ 6. Traceable: correlationId for distributed tracing     │
│ 7. Timestamped: When it happened (ISO 8601)             │
│ 8. Sourced: Which service produced it                   │
└──────────────────────────────────────────────────────────┘
```

---

## 4.2 Decoupling Services with Kafka (~30 min)

### Types of Coupling

```
TEMPORAL COUPLING:
  Service A must be running at the same time as Service B
  REST: ✗ Both must be up simultaneously
  Kafka: ✓ Producer writes even if consumer is down

DEPLOYMENT COUPLING:
  Changing Service A requires changing Service B
  REST: ✗ If A changes its API, B must update
  Kafka: ✓ Schema evolution via Avro/Protobuf

KNOWLEDGE COUPLING:
  Service A must know about Service B's existence
  REST: ✗ A has B's URL hardcoded
  Kafka: ✓ A publishes to a topic; doesn't know who reads

SCALING COUPLING:
  Service A and B must scale together
  REST: ✗ If A gets 10x traffic, B must handle it
  Kafka: ✓ B consumes at its own pace (buffered in Kafka)
```

### Decoupling Example: User Registration

```
COUPLED (REST):
  ┌──────────┐──► POST /email/welcome ──►┌──────────┐
  │  User    │──► POST /analytics/track──►│  3 REST  │
  │ Service  │──► POST /crm/create ─────►│  calls   │
  └──────────┘                           └──────────┘
  
  User Service KNOWS about Email, Analytics, CRM.
  If CRM is slow → user registration is slow.
  Adding a Loyalty Service → change User Service.

DECOUPLED (Kafka):
  ┌──────────┐──► Publish "UserRegistered" ──► ┌───────┐
  │  User    │                                 │ KAFKA │
  │ Service  │  (done! returns to user)        │       │
  └──────────┘                                 └───────┘
                                                │ │ │ │
                                Email Service ──┘ │ │ │
                                Analytics Svc ────┘ │ │
                                CRM Service ────────┘ │
                                Loyalty Service ──────┘ (NEW! No change to User Service)
  
  User Service knows NOTHING about consumers.
  Each consumer handles its own failures.
  Adding Loyalty Service = deploy + subscribe. Zero code changes elsewhere.
```

---

## 4.3 CQRS — Command Query Responsibility Segregation (~30 min)

### The Problem with One Database

```
TRADITIONAL:
  ┌──────────┐     ┌──────────────────┐
  │  Single  │────►│  Single Database  │
  │  Service │◄────│  (reads + writes) │
  └──────────┘     └──────────────────┘

  Problem: Reads and writes have different needs.
  • Writes need: validation, consistency, normalization
  • Reads need: speed, denormalization, aggregation
  • One schema can't optimize for both
  • Read-heavy traffic competes with write-heavy traffic
```

### CQRS with Kafka

```
CQRS PATTERN:

  WRITE SIDE                              READ SIDE
  ┌──────────┐  Commands   ┌─────────┐  Events   ┌──────────────┐
  │  Write   │────────────►│  KAFKA  │──────────►│  Read Model  │
  │  Service │             │  (event │           │  Builder     │
  │          │             │   log)  │           │              │
  └──────────┘             └─────────┘           └──────────────┘
       │                                               │
       ▼                                               ▼
  ┌──────────┐                                 ┌──────────────┐
  │  Write   │                                 │  Read-Optimized│
  │  DB      │                                 │  Store        │
  │(PostgreSQL│                                │ (Elasticsearch,│
  │ normalized)│                               │  Redis, Mongo) │
  └──────────┘                                 └──────────────┘
       │                                               │
  Handles:                                      Handles:
  • INSERT, UPDATE                              • Complex queries
  • Validation                                  • Full-text search
  • Consistency                                 • Aggregations
                                                • Denormalized views

  Kafka's role:
  • Carries events from write side to read side
  • Acts as the durable bridge between models
  • Enables multiple read models from the same event stream
```

### When CQRS Makes Sense

```
USE CQRS WHEN:
  ✓ Reads vastly outnumber writes (e.g., product catalog)
  ✓ Read and write models are fundamentally different
  ✓ You need multiple read representations (search, cache, reports)
  ✓ You want to scale reads and writes independently

DON'T USE CQRS WHEN:
  ✗ Simple CRUD application
  ✗ Strong consistency is required for reads after writes
  ✗ Team is small and can't handle the complexity
  ✗ Domain is simple (no complex queries or aggregations)

TRADE-OFF:
  Eventual consistency between write and read models
  (User updates profile → may take 100ms-1s before read model reflects it)
```

---

## 4.4 Event Sourcing (Intro) (~20 min)

### Traditional State Storage vs Event Sourcing

```
TRADITIONAL (State-based):
  Database stores CURRENT STATE only:
  ┌────────────────────────────┐
  │ accounts table             │
  │ id: 123                    │
  │ balance: $750              │  ← How did we get here?
  │ last_updated: 2025-01-15   │    We don't know!
  └────────────────────────────┘

EVENT SOURCING:
  Store ALL EVENTS. Derive state by replaying:
  ┌──────────────────────────────────────────┐
  │ Event 1: AccountCreated    balance: $0   │
  │ Event 2: Deposited $1000   balance: $1000│
  │ Event 3: Withdrew $200     balance: $800 │
  │ Event 4: Withdrew $50      balance: $750 │
  └──────────────────────────────────────────┘

  Current balance = replay all events = $750
  But now we have FULL HISTORY of how we got here.
```

### Kafka as an Event Store

```
┌──────────────────────────────────────────────────────┐
│  Kafka IS a natural event store because:             │
│                                                      │
│  ✓ Append-only log (events are immutable)            │
│  ✓ Ordered within a partition                        │
│  ✓ Durable (configurable retention, even infinite)   │
│  ✓ Replayable (consumers can re-read from offset 0)  │
│                                                      │
│  Kafka IS NOT a perfect event store because:         │
│                                                      │
│  ✗ No native "load all events for entity X" query    │
│    (must read entire partition or use a state store)  │
│  ✗ Retention is time/size-based (may need compaction) │
│  ✗ No transactions across topics (limited support)    │
│                                                      │
│  For full event sourcing, consider:                  │
│  • Kafka for the event transport/log                 │
│  • EventStoreDB or Axon for the event store          │
│  • Kafka + compaction as a lightweight event store    │
└──────────────────────────────────────────────────────┘
```

### Event Sourcing + CQRS + Kafka Together

```
                    COMMANDS
                       │
                       ▼
              ┌─────────────────┐
              │  Command Handler │
              │  (validates,     │
              │   generates      │
              │   events)        │
              └────────┬────────┘
                       │ Events
                       ▼
              ┌─────────────────┐
              │     KAFKA       │ ← Event log (source of truth)
              │  Topic: account │
              │  -events        │
              └─────────────────┘
                   │       │
          ┌────────┘       └────────┐
          ▼                         ▼
  ┌───────────────┐        ┌───────────────┐
  │ Read Model 1  │        │ Read Model 2  │
  │ (Account      │        │ (Transaction  │
  │  Balance View)│        │  History View)│
  │ → Redis       │        │ → PostgreSQL  │
  └───────────────┘        └───────────────┘
```

---

## 4.5 When NOT to Use Kafka (~30 min)

### The Anti-Patterns

```
┌──────────────────────────────────────────────────────────┐
│              WHEN KAFKA IS THE WRONG CHOICE               │
├──────────────────────────────────────────────────────────┤
│                                                          │
│  1. REQUEST-RESPONSE PATTERNS                            │
│     Need: "Is this user authenticated?" → Yes/No         │
│     Wrong: Publish "AuthRequest" → wait for "AuthResult" │
│     Right: REST/gRPC call to auth service                │
│     Why: Kafka adds latency and complexity for no benefit│
│                                                          │
│  2. LOW-LATENCY POINT-TO-POINT MESSAGING                 │
│     Need: Real-time chat between two users               │
│     Wrong: Topic per conversation or user                │
│     Right: WebSockets, or gRPC streaming                 │
│     Why: Kafka is not designed for fan-in/out per user   │
│                                                          │
│  3. SMALL DATA, SIMPLE SYSTEMS                           │
│     Need: CRUD app with 100 users                        │
│     Wrong: Kafka for "future scalability"                │
│     Right: PostgreSQL + REST APIs                        │
│     Why: Operational overhead not justified               │
│                                                          │
│  4. RANDOM ACCESS / QUERYING                             │
│     Need: "Get order #12345 details"                     │
│     Wrong: Search Kafka for that order                   │
│     Right: Query a database                              │
│     Why: Kafka is a log, not a database                  │
│                                                          │
│  5. STRICT GLOBAL ORDERING                               │
│     Need: Every event across all entities in strict order│
│     Wrong: Single-partition topic (no parallelism)       │
│     Right: Database with transactions                    │
│     Why: Kafka only orders within partitions             │
│                                                          │
│  6. TEMPORARY TASK QUEUES                                │
│     Need: "Run this background job once"                 │
│     Wrong: Kafka as a job queue                          │
│     Right: RabbitMQ, SQS, or Celery                     │
│     Why: Kafka retains messages; queues delete on ACK    │
│                                                          │
└──────────────────────────────────────────────────────────┘
```

### Decision Matrix

```
┌────────────────────────────┬──────┬──────────┬───────┬───────┐
│ Scenario                   │Kafka │ RabbitMQ │ REST  │  DB   │
├────────────────────────────┼──────┼──────────┼───────┼───────┤
│ Event streaming            │  ★   │          │       │       │
│ Service decoupling         │  ★   │    ✓     │       │       │
│ Log aggregation            │  ★   │          │       │       │
│ Data pipeline / ETL        │  ★   │          │       │       │
│ Request/response           │      │          │  ★    │       │
│ Task queue (run once)      │      │    ★     │       │       │
│ Real-time chat             │      │          │  ★*   │       │
│ CRUD operations            │      │          │  ★    │  ★    │
│ Complex queries            │      │          │       │  ★    │
│ Audit trail / event store  │  ★   │          │       │  ✓    │
│ Fan-out (1 event → N svc)  │  ★   │    ✓     │       │       │
│ Replay / reprocessing      │  ★   │          │       │       │
├────────────────────────────┴──────┴──────────┴───────┴───────┤
│ ★ = Best fit    ✓ = Works    * = WebSockets                  │
└──────────────────────────────────────────────────────────────┘
```

---

## 4.6 Kafka-Centric System Design Patterns (~30 min)

### Pattern 1: Event Notification

The simplest pattern — use events to notify other services something happened.

```
┌──────────┐  OrderPlaced   ┌───────┐     ┌─────────────┐
│  Order   │───────────────►│ Kafka │────►│ Notification│
│ Service  │                │       │     │ Service     │
└──────────┘                └───────┘     └─────────────┘

Event payload: THIN (just IDs and event type)
{
  "eventType": "OrderPlaced",
  "orderId": "ORD-123"
}

Consumer calls back to Order Service if it needs details.
Pro: Small messages, loose coupling
Con: Requires callback (temporal coupling for the callback)
```

### Pattern 2: Event-Carried State Transfer

Events carry ALL the data consumers need. No callbacks.

```
┌──────────┐  OrderPlaced (full data)  ┌───────┐     ┌────────────┐
│  Order   │──────────────────────────►│ Kafka │────►│ Shipping   │
│ Service  │                           │       │     │ Service    │
└──────────┘                           └───────┘     └────────────┘

Event payload: FAT (full entity data)
{
  "eventType": "OrderPlaced",
  "orderId": "ORD-123",
  "userId": "USR-456",
  "items": [...],
  "shippingAddress": {...},
  "totalAmount": 99.99
}

Shipping Service has everything it needs. No callback.
Pro: Full decoupling, consumer is self-sufficient
Con: Larger messages, potential data duplication
```

### Pattern 3: Saga Pattern (Distributed Transactions)

When a business process spans multiple services and you need all-or-nothing semantics.

```
CHOREOGRAPHY-BASED SAGA:

  ┌──────────┐ OrderPlaced  ┌───────┐  ┌───────────┐ PaymentOK  ┌───────┐
  │  Order   │─────────────►│ Kafka │─►│  Payment  │───────────►│ Kafka │──►...
  │ Service  │              │       │  │  Service  │            │       │
  └──────────┘              └───────┘  └───────────┘            └───────┘

  Happy Path:
    OrderPlaced → PaymentProcessed → InventoryReserved → OrderConfirmed

  Failure (Payment fails):
    OrderPlaced → PaymentFailed → (compensate) → OrderCancelled

  ┌────────────────────────────────────────────────────────────────┐
  │  SAGA: Sequence of local transactions + compensating actions   │
  │                                                                │
  │  Step 1: Create Order (pending)                                │
  │  Step 2: Process Payment                                       │
  │    → Success: Publish PaymentProcessed                         │
  │    → Failure: Publish PaymentFailed → Cancel Order             │
  │  Step 3: Reserve Inventory                                     │
  │    → Success: Publish InventoryReserved                        │
  │    → Failure: Publish InventoryFailed → Refund → Cancel Order  │
  │  Step 4: Confirm Order                                         │
  │                                                                │
  │  Each step is a LOCAL transaction (ACID within one service).   │
  │  The overall saga is eventually consistent.                    │
  └────────────────────────────────────────────────────────────────┘
```

### Pattern 4: Change Data Capture (CDC)

Stream database changes into Kafka automatically.

```
  ┌──────────────┐                    ┌──────────────┐
  │  PostgreSQL  │   Debezium CDC     │    KAFKA     │
  │              │                    │              │
  │  orders      │───────────────────►│ db.orders    │
  │  table       │  (reads WAL/binlog)│ topic        │
  │              │                    │              │
  │  INSERT →    │                    │ → Event      │
  │  UPDATE →    │                    │ → Event      │
  │  DELETE →    │                    │ → Event      │
  └──────────────┘                    └──────────────┘
                                           │
                              ┌─────────────┼────────────┐
                              ▼             ▼            ▼
                        ┌──────────┐ ┌──────────┐ ┌──────────┐
                        │Elastic-  │ │  Redis   │ │  Data    │
                        │search    │ │  Cache   │ │Warehouse │
                        │(search)  │ │(speed)   │ │(analytics│
                        └──────────┘ └──────────┘ └──────────┘

  Benefits:
  • No application code changes (Debezium reads DB transaction log)
  • Real-time synchronization
  • Multiple derived data stores from one source
  • Audit trail of all database changes
```

---

## 4.7 System Design Thinking 🧠

### The System Design Interview Template

When asked to design a system with Kafka in an interview:

```
STEP 1: CLARIFY REQUIREMENTS
  • What are the core use cases?
  • What are the scale requirements (messages/sec)?
  • What are the latency requirements?
  • Is data loss acceptable? (affects acks config)
  • Is ordering required? (affects partition strategy)

STEP 2: HIGH-LEVEL DESIGN
  • Draw producers, Kafka topics, consumers
  • Identify synchronous vs asynchronous flows
  • Show where Kafka fits vs REST/DB

STEP 3: TOPIC DESIGN
  • Name your topics (domain.entity.event)
  • Choose partition key (what needs ordering?)
  • Choose partition count (based on consumer parallelism)
  • Choose replication factor (3 for production)
  • Choose retention (7 days default, or compact)

STEP 4: DEEP DIVE
  • How do you handle failures?
  • How do you handle duplicates?
  • How do you scale?
  • How do you monitor?

STEP 5: TRADE-OFFS
  • Why Kafka over RabbitMQ/REST/DB?
  • What are the downsides?
  • What would you monitor in production?
```

### Example: Design a Notification System

```
REQUIREMENTS:
  • 10M users, 1M notifications/day
  • Channels: email, SMS, push notification
  • Priority levels: urgent, normal, low
  • Must not lose notifications
  • User preferences (channel, quiet hours)

ARCHITECTURE:
  ┌────────────┐   ┌───────────────┐   ┌───────────────────────────┐
  │ Any Service│──►│notification-  │──►│ Notification Router       │
  │ (producer) │   │requests topic │   │ (reads user preferences,  │
  └────────────┘   │ (3 partitions)│   │  routes to channel topic) │
                   └───────────────┘   └───────────────────────────┘
                                              │     │     │
                                              ▼     ▼     ▼
                                        ┌───────┐┌───────┐┌───────┐
                                        │email- ││sms-   ││push-  │
                                        │topic  ││topic  ││topic  │
                                        │(6 pt) ││(3 pt) ││(6 pt) │
                                        └───────┘└───────┘└───────┘
                                           │        │        │
                                           ▼        ▼        ▼
                                        ┌───────┐┌───────┐┌───────┐
                                        │Email  ││SMS    ││Push   │
                                        │Sender ││Sender ││Sender │
                                        │(6 inst││(3 inst││(6 inst│
                                        └───────┘└───────┘└───────┘
                                           │        │        │
                                           ▼        ▼        ▼
                                        ┌───────┐┌───────┐┌───────┐
                                        │SendGrid│Twilio ││FCM/   │
                                        │  API  ││  API  ││APNs   │
                                        └───────┘└───────┘└───────┘

  TOPIC: notification-requests
    Key: userId (all notifications for a user go to same partition → ordered)
    Retention: 7 days
    Partitions: 3

  PRIORITY: Separate topics or header-based filtering
    urgent → processed first (separate consumer group with more instances)
    normal → standard processing
    low    → batched, processed during off-peak

  FAILURE HANDLING:
    If SendGrid is down → retry with exponential backoff
    After N retries → DLQ (dead letter queue topic)
    DLQ → manual investigation or delayed retry

  DEDUPLICATION:
    Each notification has a unique ID
    Sender checks: "Have I sent this ID before?" (idempotency)
```

---

## 4.8 What Can Go Wrong in Production? ⚠️

| Problem | Description | Mitigation |
|---------|-------------|------------|
| Event schema breaks | Producer changes event format; consumers crash | Schema registry (Avro/Protobuf), versioned events |
| Event ordering violated | Related events on different partitions | Use entity ID as partition key consistently |
| Saga stuck in partial state | Payment succeeded, inventory step never fires | Saga timeout + compensation logic, dead letter queues |
| Consumer group rebalance storm | Frequent deploys cause constant rebalancing | Use static group membership, cooperative rebalancing |
| "God topic" anti-pattern | One topic for all events in the system | One topic per bounded context or event type |
| Event payload too large | Putting binary/files in events | Store files in S3/blob, put reference URL in event |
| Missing events in CQRS read model | Consumer crashed, read model is stale | Monitor consumer lag, rebuild read model from Kafka |
| Circular event dependencies | Service A → event → Service B → event → Service A | Careful domain modeling, break cycles with saga |

---

## 📝 Hands-On Exercise 4: Design an Event-Driven System

### Exercise 4.1: Event Storming (Pen & Paper)

For an **online food delivery platform** (like Uber Eats), identify:

1. **Events** (at least 15):
   - CustomerPlacedOrder, RestaurantAcceptedOrder, RestaurantRejectedOrder, ...

2. **Commands** that trigger these events:
   - PlaceOrder → CustomerPlacedOrder
   - AcceptOrder → RestaurantAcceptedOrder

3. **Services** that produce and consume each event

4. **Topics** needed (name them properly)

5. **Partition keys** for each topic

### Exercise 4.2: Design Comparison

Design the same food delivery system in TWO ways:

**Design A:** Pure REST (synchronous)
- Draw the sequence diagram
- Count the number of synchronous calls per order
- Identify single points of failure

**Design B:** Kafka-based (event-driven)
- Draw the event flow
- List the topics
- Identify what happens when each service goes down

Compare: latency, coupling, failure isolation, complexity.

### Exercise 4.3: CQRS Design

Design a CQRS system for a product catalog:

```
Write side:
  • Admin creates/updates/deletes products
  • Stored in PostgreSQL (normalized)
  
Read side consumers:
  • Website (needs product details + reviews + ratings)
  • Mobile app (needs product summary + images)
  • Search (needs full-text search with filters)
  • Analytics (needs aggregated sales data)

Questions:
  1. What events does the write side produce?
  2. What Kafka topics do you need?
  3. What read-side stores would you use for each consumer?
  4. How do you handle consistency between write and read models?
  5. How do you rebuild a read model from scratch?
```

---

## 🔨 Mini Project: Event-Driven Design Document

### Goal

Create a complete design document for a **banking transaction system**.

### Requirements

- Users can transfer money between accounts
- Each transfer involves: validation, debit, credit, notification
- Must not lose money (no partial transfers)
- Must handle concurrent transfers to the same account
- Must maintain an audit trail

### Deliverables

1. **System Architecture Diagram** (ASCII)
2. **Event Catalog** — all events with their schemas
3. **Topic Design** — names, partition keys, partition count, retention
4. **Saga Design** — happy path + all failure scenarios with compensation
5. **Data Flow** — step-by-step for a $100 transfer from Account A to Account B
6. **Failure Analysis** — what happens when each service is down

### Suggested Architecture

```
┌────────────┐  TransferRequested  ┌──────────────────────────────────────┐
│  Transfer  │────────────────────►│ KAFKA                                │
│  API       │                     │                                      │
│(validates, │                     │ Topics:                              │
│ publishes) │                     │  • transfer.requested (key=transferId)│
└────────────┘                     │  • account.debited    (key=accountId)│
                                   │  • account.credited   (key=accountId)│
                                   │  • transfer.completed (key=transferId)│
                                   │  • transfer.failed    (key=transferId)│
                                   │  • notification.send  (key=userId)   │
                                   └──────────────────────────────────────┘
                                       │         │          │
                              ┌────────┘         │          └──────────┐
                              ▼                  ▼                     ▼
                       ┌─────────────┐   ┌──────────────┐     ┌────────────┐
                       │ Debit       │   │ Credit       │     │Notification│
                       │ Service     │   │ Service      │     │ Service    │
                       │(debits from)│   │(credits to)  │     │(email/SMS) │
                       └─────────────┘   └──────────────┘     └────────────┘

  SAGA HAPPY PATH:
    1. TransferRequested
    2. AccountDebited (fromAccount - $100)
    3. AccountCredited (toAccount + $100)
    4. TransferCompleted
    5. NotificationSent (to both users)

  SAGA FAILURE (credit fails):
    1. TransferRequested
    2. AccountDebited (fromAccount - $100)
    3. CreditFailed
    4. DebitReversed (fromAccount + $100) ← COMPENSATION
    5. TransferFailed
    6. NotificationSent ("transfer failed")
```

---

## ❓ Interview Questions

### Conceptual

1. **Q:** What is event-driven architecture and how does Kafka enable it?
   **A:** EDA is an architecture where services communicate by producing and consuming events. Kafka enables it by providing a durable, scalable, ordered event log that decouples producers from consumers. Producers publish events without knowing who consumes them. Consumers subscribe independently, read at their own pace, and can replay events.

2. **Q:** Explain the difference between CQRS and a traditional architecture.
   **A:** Traditional: one model for reads and writes, one database. CQRS: separate models optimized for their purpose. Write model ensures consistency (normalized DB), read model is optimized for queries (denormalized, possibly different DB per view). Kafka bridges them by carrying events from write to read side. Trade-off: eventual consistency between write and read, more infrastructure.

3. **Q:** When would you NOT use Kafka?
   **A:** (1) Request-response patterns — use REST/gRPC. (2) Simple CRUD apps — Kafka adds unjustified complexity. (3) Real-time chat — use WebSockets. (4) Random data access — use a database. (5) Strict global ordering — single partition kills parallelism. (6) One-time job queues — use RabbitMQ/SQS.

4. **Q:** What is the Saga pattern and why is it needed with Kafka?
   **A:** Distributed transactions (2PC) don't work across microservices. Sagas break a distributed transaction into local transactions, each publishing events. If a step fails, compensating events undo previous steps. Kafka carries the saga events between services. Example: Order → Payment → Inventory. If inventory fails, publish "InventoryFailed," payment service refunds, order service cancels.

5. **Q:** How would you handle schema evolution in Kafka events?
   **A:** Use a Schema Registry with Avro or Protobuf. This ensures: (1) Backward compatibility — new consumers can read old events. (2) Forward compatibility — old consumers can read new events. Rules: You can add optional fields, you cannot remove or rename required fields, always version your schemas, test compatibility before deployment.

### Scenario-Based

6. **Q:** You're designing a ride-sharing platform. How would you use Kafka?
   **A:** Topics: ride-requested, ride-matched, ride-started, ride-completed, payment-events, driver-location-updates. Ride-requested → Matching service consumes (sync response to rider via WebSocket). ride-completed → triggers payment-events (Saga). driver-location-updates → high-throughput topic for GPS data, consumed by real-time map and ETA services. Partition key for ride topics: rideId. For location updates: driverId. High-volume location data: many partitions (50+), short retention (1 day).

7. **Q:** Your team argues about using Kafka vs REST for inter-service communication. How do you decide?
   **A:** I'd use the decision matrix: If the caller needs an immediate response (authentication, data validation) → REST. If the caller is triggering a side effect that doesn't need an immediate response (send email, update analytics, process payment) → Kafka. Most real systems use both: REST for queries/validation, Kafka for events/workflows. The key question is: "Does the caller need to wait for the result?"

---

## 📋 Summary

```
┌──────────────────────────────────────────────────────────────┐
│                    MODULE 4 KEY TAKEAWAYS                     │
├──────────────────────────────────────────────────────────────┤
│                                                              │
│  EVENT-DRIVEN ARCHITECTURE:                                  │
│  • Events are immutable facts (past tense)                   │
│  • Choreography (events) > Orchestration (commands)          │
│  • Producers know nothing about consumers                    │
│  • Adding new consumers = zero code changes to producers     │
│                                                              │
│  DECOUPLING:                                                 │
│  • Temporal: producer/consumer don't need to be up together  │
│  • Deployment: services deploy independently                 │
│  • Knowledge: producer doesn't know consumers exist          │
│  • Scaling: consumer scales independently                    │
│                                                              │
│  CQRS:                                                       │
│  • Separate write model (consistency) from read model (speed)│
│  • Kafka carries events between them                         │
│  • Enables multiple read models per write model              │
│                                                              │
│  WHEN NOT TO USE KAFKA:                                      │
│  • Request-response, simple CRUD, real-time chat,            │
│    random data access, strict global ordering, job queues    │
│                                                              │
│  PATTERNS:                                                   │
│  • Event notification (thin events)                          │
│  • Event-carried state transfer (fat events)                 │
│  • Saga (distributed transactions via compensation)          │
│  • CDC (database changes → Kafka → derived stores)           │
│                                                              │
│  NEXT: Module 5 — Kafka with Java (Core APIs)                │
└──────────────────────────────────────────────────────────────┘
```

---

**Previous:** [← Module 3: Kafka Internals](module-03-kafka-internals.md)  
**Next:** [Module 5: Kafka with Java →](module-05-kafka-java-core.md)
