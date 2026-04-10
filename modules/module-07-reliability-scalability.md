# Module 7: Reliability & Scalability

**Duration:** ~3 hours  
**Prerequisites:** Modules 1–6  
**Key Question:** *How do you build Kafka-based systems that are correct, resilient, and scalable in production?*

---

## 🎯 Learning Goals

By the end of this module, you will:

1. Understand exactly-once, at-least-once, and at-most-once delivery semantics
2. Implement idempotent producers and consumers
3. Design effective partition strategies for throughput and ordering
4. Understand consumer rebalancing and how to minimize its impact
5. Scale Kafka producers, consumers, and brokers
6. Make informed trade-off decisions for production deployments

---

## 7.1 Delivery Semantics (~40 min)

### The Three Guarantees

**Analogy:** Imagine sending a registered letter:
- **At-most-once:** You drop it in the mailbox. Maybe it arrives, maybe not. You don't check.
- **At-least-once:** You send it and wait for a delivery confirmation. If you don't get one, you send another copy. Recipient might get duplicates.
- **Exactly-once:** You send it with a tracking number. The postal system guarantees it arrives exactly once, deduplicating any accidental resends.

```
┌──────────────────────────────────────────────────────────────────┐
│               DELIVERY SEMANTICS COMPARISON                      │
├──────────────────┬──────────────────┬────────────────────────────┤
│  AT-MOST-ONCE    │  AT-LEAST-ONCE   │  EXACTLY-ONCE              │
├──────────────────┼──────────────────┼────────────────────────────┤
│                  │                  │                            │
│  Producer:       │  Producer:       │  Producer:                 │
│  acks=0          │  acks=all        │  acks=all                  │
│  No retries      │  retries=MAX     │  enable.idempotence=true   │
│                  │                  │  transactional.id=X        │
│  Consumer:       │  Consumer:       │                            │
│  Auto-commit     │  Commit AFTER    │  Consumer:                 │
│  before process  │  processing      │  read_committed isolation  │
│                  │                  │  + idempotent processing   │
│                  │                  │                            │
│  May LOSE msgs   │  May DUPLICATE   │  No loss, no duplicates   │
│                  │  msgs            │                            │
│                  │                  │                            │
│  Use for:        │  Use for:        │  Use for:                  │
│  Metrics, logs   │  Most use cases  │  Financial, critical       │
│  (loss OK)       │  (duplicates OK) │  (correctness required)    │
│                  │                  │                            │
│  Throughput: ★★★ │  Throughput: ★★  │  Throughput: ★             │
│  Complexity: ★   │  Complexity: ★★  │  Complexity: ★★★           │
│                  │                  │                            │
└──────────────────┴──────────────────┴────────────────────────────┘
```

### How Messages Get Duplicated

```
SCENARIO: At-least-once with retries

  Producer                    Broker                   Consumer
     │                          │                         │
     │── send(msg-A) ──────────►│                         │
     │                          │── write to log ─────►   │
     │                          │── ACK ──────────────►   │
     │     ✗ ACK LOST!          │                         │
     │                          │                         │
     │── retry send(msg-A) ───►│                         │
     │                          │── write to log ─────►   │  ← DUPLICATE!
     │                          │── ACK ──────────────►   │
     │◄── ACK received ────────│                         │
     │                          │                         │
     
  Log now contains: [msg-A] [msg-A]   ← TWO copies!
  
  This is WHY we need idempotent producers.
```

### How Messages Get Lost

```
SCENARIO: At-most-once with auto-commit

  Consumer                     Kafka
     │                           │
     │── poll() ────────────────►│
     │◄── [msg-1, msg-2, msg-3]─│
     │                           │
     │── auto-commit offset=3 ──►│  ← Committed BEFORE processing!
     │                           │
     │── process msg-1 ──► OK    │
     │── process msg-2 ──► CRASH │
     │                           │
     │   (consumer restarts)     │
     │── poll() ────────────────►│
     │◄── [msg-4, ...]  ────────│  ← msg-2, msg-3 LOST forever!
     │                           │     (offset already committed past them)
  
  This is WHY we disable auto-commit for critical data.
```

---

## 7.2 Idempotent Producer (~20 min)

### What Is an Idempotent Producer?

An operation is **idempotent** if performing it multiple times has the same effect as performing it once. Kafka's idempotent producer ensures that retried messages are not duplicated in the log.

### How It Works

```
┌──────────────────────────────────────────────────────────────┐
│            IDEMPOTENT PRODUCER MECHANISM                      │
├──────────────────────────────────────────────────────────────┤
│                                                              │
│  When enable.idempotence=true:                               │
│                                                              │
│  1. Producer gets a PRODUCER ID (PID) from the broker        │
│  2. Each message gets a SEQUENCE NUMBER (per partition)      │
│  3. Broker tracks: (PID, Partition) → last sequence number   │
│                                                              │
│  On retry:                                                   │
│  Producer resends msg with PID=5, seq=42, partition=3        │
│  Broker checks: "PID=5, partition=3, last seq=42"            │
│  → "Already have seq 42, this is a duplicate" → IGNORE       │
│                                                              │
│  Producer ──► [PID=5, seq=42, data="order-123"] ──► Broker   │
│                                                     │        │
│              (ACK lost, producer retries)            │        │
│                                                     ▼        │
│  Producer ──► [PID=5, seq=42, data="order-123"] ──► Broker   │
│                                                     │        │
│              "I already have PID=5, seq=42"         │        │
│              → Deduplicate, send ACK                ▼        │
│                                                              │
│  Log: [order-123]  ← Only ONE copy!                         │
│                                                              │
│  SCOPE: Per-partition, per-producer-session                  │
│  LIMITATION: If producer restarts, it gets a new PID         │
│    → Cannot deduplicate across producer restarts             │
│    → For that, use Kafka Transactions                        │
│                                                              │
└──────────────────────────────────────────────────────────────┘
```

### Configuration

```properties
# Enable idempotent producer (ALWAYS do this in production)
enable.idempotence=true

# These are automatically set when idempotence is enabled:
# acks=all
# retries=Integer.MAX_VALUE
# max.in.flight.requests.per.connection=5 (safe with idempotence)
```

---

## 7.3 Kafka Transactions (~30 min)

### Why Transactions?

Idempotent producers prevent duplicates within a single producer session. But what if you need:
- **Atomic writes to multiple partitions/topics**
- **Read-process-write atomicity** (consume → transform → produce)

### How Transactions Work

```
┌──────────────────────────────────────────────────────────────┐
│               KAFKA TRANSACTIONS                              │
├──────────────────────────────────────────────────────────────┤
│                                                              │
│  Producer with transactional.id:                             │
│                                                              │
│  1. producer.initTransactions()  ← one-time setup            │
│  2. producer.beginTransaction()  ← start                     │
│  3. producer.send(topicA, msg1)  ← buffered                  │
│  4. producer.send(topicB, msg2)  ← buffered                  │
│  5. producer.commitTransaction() ← atomic commit             │
│     OR                                                       │
│  5. producer.abortTransaction()  ← rollback                  │
│                                                              │
│  ATOMICITY:                                                  │
│  Either BOTH msg1 and msg2 are committed,                    │
│  or NEITHER is committed.                                    │
│                                                              │
│  Consumer must read with:                                    │
│  isolation.level=read_committed                              │
│  → Only sees committed (not aborted) messages                │
│                                                              │
└──────────────────────────────────────────────────────────────┘
```

### Transaction Code Example

```java
Properties props = new Properties();
props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
props.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "order-processor-tx-1"); // MUST be unique

KafkaProducer<String, String> producer = new KafkaProducer<>(props);
producer.initTransactions(); // Call once at startup

try {
    producer.beginTransaction();

    // Write to multiple topics atomically
    producer.send(new ProducerRecord<>("order-events", "ord-1", "OrderConfirmed"));
    producer.send(new ProducerRecord<>("payment-events", "ord-1", "PaymentCaptured"));
    producer.send(new ProducerRecord<>("inventory-events", "ord-1", "StockReserved"));

    producer.commitTransaction();
    log.info("Transaction committed: all 3 events written atomically");

} catch (ProducerFencedException | OutOfOrderSequenceException e) {
    // Fatal — cannot recover, must close producer
    producer.close();
} catch (KafkaException e) {
    // Abort and retry
    producer.abortTransaction();
    log.error("Transaction aborted: {}", e.getMessage());
}
```

### Exactly-Once Semantics (EOS) End-to-End

```
CONSUME-TRANSFORM-PRODUCE pattern with EOS:

  ┌─────────┐    consume     ┌──────────────┐    produce     ┌──────────┐
  │ Input   │───────────────►│  Processor   │───────────────►│ Output   │
  │ Topic   │                │  (transform) │                │ Topic    │
  └─────────┘                └──────────────┘                └──────────┘

  Within ONE transaction:
    1. Read from input topic
    2. Process/transform the message
    3. Write to output topic
    4. Commit consumer offsets
    → All 4 steps are ATOMIC

  If the processor crashes mid-transaction:
    → Transaction is aborted
    → Consumer offsets are NOT committed
    → Output messages are NOT visible
    → On restart, consumer re-reads from last committed offset
    → NO duplicates, NO loss = EXACTLY-ONCE

  COST: ~5-10% throughput reduction vs at-least-once
```

---

## 7.4 Idempotent Consumers (~30 min)

### Why Kafka Alone Can't Guarantee Exactly-Once to External Systems

```
Even with EOS within Kafka, the CONSUMER writing to an external
system (database, API) can still produce duplicates:

  Consumer                  Kafka              Database
     │                        │                    │
     │── poll() ─────────────►│                    │
     │◄── [msg-A] ───────────│                    │
     │                        │                    │
     │── INSERT into DB ──────────────────────────►│  ← Written!
     │                        │                    │
     │── commitSync() ───────►│                    │
     │     ✗ CRASH before commit!                  │
     │                        │                    │
     │   (consumer restarts)  │                    │
     │── poll() ─────────────►│                    │
     │◄── [msg-A] ───────────│  ← Re-delivered!   │
     │                        │                    │
     │── INSERT into DB ──────────────────────────►│  ← DUPLICATE!

  Kafka can't control what happens AFTER consumer receives the message.
  YOU must make the consumer idempotent.
```

### Strategies for Idempotent Consumers

```
STRATEGY 1: UNIQUE KEY / UPSERT
  Instead of INSERT, use INSERT ... ON CONFLICT DO NOTHING (PostgreSQL)
  or MERGE/UPSERT.

  ┌─────────────────────────────────────────────────────┐
  │  -- PostgreSQL                                      │
  │  INSERT INTO orders (order_id, status, amount)      │
  │  VALUES ('ORD-123', 'PLACED', 99.99)               │
  │  ON CONFLICT (order_id) DO NOTHING;                 │
  │                                                     │
  │  Second insert with same order_id → silently ignored│
  │  → Idempotent!                                      │
  └─────────────────────────────────────────────────────┘


STRATEGY 2: EVENT ID TRACKING TABLE
  Store processed event IDs in a deduplication table.

  ┌─────────────────────────────────────────────────────┐
  │  CREATE TABLE processed_events (                    │
  │    event_id VARCHAR(255) PRIMARY KEY,               │
  │    processed_at TIMESTAMP DEFAULT NOW()             │
  │  );                                                 │
  │                                                     │
  │  -- Before processing:                              │
  │  SELECT COUNT(*) FROM processed_events              │
  │  WHERE event_id = 'evt-550e8400';                   │
  │                                                     │
  │  -- If count > 0 → skip (already processed)         │
  │  -- If count = 0 → process + insert event_id        │
  │                                                     │
  │  -- Must be in same DB transaction as business logic│
  └─────────────────────────────────────────────────────┘


STRATEGY 3: CONDITIONAL UPDATES (OPTIMISTIC LOCKING)
  Only apply if current state matches expected state.

  ┌─────────────────────────────────────────────────────┐
  │  UPDATE orders SET status = 'PAID'                  │
  │  WHERE order_id = 'ORD-123' AND status = 'PLACED'; │
  │                                                     │
  │  If already 'PAID' → 0 rows affected → skip        │
  │  → Idempotent!                                      │
  └─────────────────────────────────────────────────────┘


STRATEGY 4: OFFSET TRACKING IN EXTERNAL STORE
  Store the Kafka offset alongside your data (same DB transaction).

  ┌─────────────────────────────────────────────────────┐
  │  BEGIN TRANSACTION;                                 │
  │    INSERT INTO orders (order_id, ...) VALUES (...); │
  │    INSERT INTO kafka_offsets (topic, partition,      │
  │      consumer_group, offset)                        │
  │    VALUES ('order-events', 2, 'order-svc', 347)    │
  │    ON CONFLICT DO UPDATE SET offset = 347;          │
  │  COMMIT;                                            │
  │                                                     │
  │  On restart: read last offset from DB,              │
  │  seek consumer to that offset.                      │
  │  → Business data + offset always in sync            │
  └─────────────────────────────────────────────────────┘
```

### Spring Boot Idempotent Consumer Example

```java
@Service
@RequiredArgsConstructor
@Slf4j
public class IdempotentPaymentConsumer {

    private final PaymentRepository paymentRepository;
    private final ProcessedEventRepository processedEventRepository;

    @KafkaListener(topics = "order-events", groupId = "payment-idempotent")
    @Transactional // DB transaction wraps both operations
    public void handleOrderEvent(ConsumerRecord<String, OrderEvent> record,
                                  Acknowledgment ack) {
        OrderEvent event = record.value();
        String eventId = event.getEventId();

        // Check if already processed
        if (processedEventRepository.existsById(eventId)) {
            log.info("Duplicate event detected, skipping: {}", eventId);
            ack.acknowledge();
            return;
        }

        // Process the event
        if ("OrderPlaced".equals(event.getEventType())) {
            Payment payment = Payment.builder()
                    .orderId(event.getOrderId())
                    .amount(event.getTotalAmount())
                    .status("PROCESSED")
                    .build();
            paymentRepository.save(payment);
        }

        // Record that we processed this event (same DB transaction)
        processedEventRepository.save(new ProcessedEvent(eventId, Instant.now()));

        ack.acknowledge();
        log.info("Processed event: {}", eventId);
    }
}
```

---

## 7.5 Partition Strategy (~20 min)

### Choosing the Right Partition Key

The partition key determines message distribution and ordering. This is one of the most critical design decisions.

```
┌──────────────────────────────────────────────────────────────┐
│              PARTITION KEY SELECTION GUIDE                    │
├──────────────────────────────────────────────────────────────┤
│                                                              │
│  GOAL: Balance THREE concerns:                               │
│  1. Ordering (related events must be in same partition)      │
│  2. Throughput (even distribution across partitions)          │
│  3. Locality (related data on same partition = efficient)     │
│                                                              │
│  ┌──────────────────┬────────────────┬─────────────────────┐ │
│  │ Domain           │ Partition Key  │ Why                 │ │
│  ├──────────────────┼────────────────┼─────────────────────┤ │
│  │ Orders           │ orderId        │ All events for an   │ │
│  │                  │                │ order stay ordered   │ │
│  │ User activity    │ userId         │ User's events ordered│ │
│  │ IoT sensors      │ deviceId       │ Device readings      │ │
│  │                  │                │ stay sequential      │ │
│  │ Multi-tenant     │ tenantId       │ Tenant isolation     │ │
│  │ Payments         │ accountId      │ Account balance      │ │
│  │                  │                │ updates ordered      │ │
│  │ Logs (no order)  │ null (or random│ Max throughput,      │ │
│  │                  │  round-robin)  │ no ordering needed   │ │
│  └──────────────────┴────────────────┴─────────────────────┘ │
│                                                              │
└──────────────────────────────────────────────────────────────┘
```

### The Hot Partition Problem

```
PROBLEM: Skewed key distribution

  If 80% of orders come from 5 "power users":
  key=userId → 80% of messages go to a few partitions

  Partition 0: [████████████████████████] 80%  ← HOT!
  Partition 1: [████]                     5%
  Partition 2: [████]                     5%
  Partition 3: [████]                     5%
  Partition 4: [████]                     5%

  Impact:
  • Consumer for Partition 0 is overwhelmed
  • Other consumers are idle
  • Throughput bottlenecked by one partition

SOLUTIONS:
  1. Use a more granular key (orderId instead of userId)
  2. Add a random suffix: userId + "-" + random(0,9)
     → Distributes one user's events across 10 partitions
     → BUT loses per-user ordering (trade-off!)
  3. Custom partitioner that handles known hot keys
  4. Accept the skew if ordering is more important than throughput
```

### Custom Partitioner

```java
public class OrderAwarePartitioner implements Partitioner {

    @Override
    public int partition(String topic, Object key, byte[] keyBytes,
                         Object value, byte[] valueBytes, Cluster cluster) {

        List<PartitionInfo> partitions = cluster.partitionsForTopic(topic);
        int numPartitions = partitions.size();

        if (key == null) {
            // No key: round-robin
            return ThreadLocalRandom.current().nextInt(numPartitions);
        }

        String keyStr = (String) key;

        // Priority orders go to dedicated partitions (0-1)
        if (keyStr.startsWith("PRIORITY-")) {
            return Math.abs(keyStr.hashCode()) % 2; // Partitions 0-1
        }

        // Normal orders distributed across remaining partitions (2+)
        return 2 + (Math.abs(keyStr.hashCode()) % (numPartitions - 2));
    }

    @Override
    public void close() {}

    @Override
    public void configure(Map<String, ?> configs) {}
}
```

---

## 7.6 Consumer Rebalancing (~30 min)

### What Is Rebalancing?

When consumers join or leave a group, Kafka redistributes partitions. This is **rebalancing**.

```
BEFORE: 3 consumers, 6 partitions
  Consumer A: P0, P1
  Consumer B: P2, P3
  Consumer C: P4, P5

Consumer C crashes!

REBALANCE:
  1. Broker detects C is gone (missed heartbeat)
  2. All consumers STOP processing (revoke partitions)
  3. Group coordinator reassigns:
     Consumer A: P0, P1, P4     ← picked up P4
     Consumer B: P2, P3, P5     ← picked up P5
  4. All consumers RESUME

  DOWNTIME: Time from stop → resume = seconds to minutes
```

### Rebalancing Strategies

```
┌──────────────────────────────────────────────────────────────┐
│          PARTITION ASSIGNMENT STRATEGIES                      │
├──────────────────────────────────────────────────────────────┤
│                                                              │
│  1. EAGER (Range / RoundRobin) — DEFAULT (legacy)            │
│     → ALL partitions revoked from ALL consumers              │
│     → Full stop-the-world                                    │
│     → Then reassign                                          │
│     → Maximum disruption                                     │
│                                                              │
│     Before: A:[P0,P1]  B:[P2,P3]  C:[P4,P5]                │
│     C dies                                                   │
│     Step 1: A:[] B:[] ← EVERYTHING revoked!                 │
│     Step 2: A:[P0,P1,P4] B:[P2,P3,P5] ← Reassigned         │
│                                                              │
│  2. COOPERATIVE STICKY — RECOMMENDED                         │
│     → Only affected partitions are revoked                   │
│     → Non-affected consumers keep processing                 │
│     → Minimal disruption                                     │
│                                                              │
│     Before: A:[P0,P1]  B:[P2,P3]  C:[P4,P5]                │
│     C dies                                                   │
│     Step 1: A:[P0,P1] B:[P2,P3] ← keep their partitions!   │
│     Step 2: P4→A, P5→B (only reassign orphaned partitions)  │
│     Result: A:[P0,P1,P4] B:[P2,P3,P5]                      │
│                                                              │
│  CONFIG:                                                     │
│  partition.assignment.strategy=                              │
│    org.apache.kafka.clients.consumer.CooperativeStickyAssignor│
│                                                              │
└──────────────────────────────────────────────────────────────┘
```

### Static Group Membership

Prevents rebalancing during rolling deployments:

```
PROBLEM: During deployment, containers restart one by one.
  Each restart triggers a rebalance.
  10 instances × rolling restart = 10 rebalances = minutes of disruption.

SOLUTION: Static group membership
  Each consumer gets a persistent group.instance.id.
  When a consumer disconnects, Kafka WAITS (session.timeout.ms)
  before triggering a rebalance.
  If the consumer reconnects within the timeout (same instance.id),
  it gets its old partitions back — NO rebalance.

CONFIG:
  group.instance.id = "payment-consumer-${HOSTNAME}"
  session.timeout.ms = 60000  (wait 60s before rebalancing)

  # In Spring Boot application.yml:
  spring:
    kafka:
      consumer:
        properties:
          group.instance.id: "payment-consumer-${HOSTNAME:default}"
          session.timeout.ms: 60000
```

---

## 7.7 Scaling Kafka (~20 min)

### Scaling Producers

```
PRODUCERS SCALE EASILY:
  • No coordination between producers
  • Just run more producer instances
  • Each producer can write to any partition
  • Kafka handles the load

  ┌──────────────┐
  │ Producer 1   │──┐
  ├──────────────┤  │      ┌───────────────┐
  │ Producer 2   │──┼─────►│ Kafka Cluster │
  ├──────────────┤  │      │ (auto-balances│
  │ Producer 3   │──┤      │  across       │
  ├──────────────┤  │      │  partitions)  │
  │ Producer N   │──┘      └───────────────┘
  └──────────────┘

  BOTTLENECK: Broker write throughput (not usually the issue)
```

### Scaling Consumers

```
CONSUMERS SCALE UP TO PARTITION COUNT:

  Partitions: 6
  Consumers:  3  → Each gets 2 partitions (good)
  Consumers:  6  → Each gets 1 partition  (ideal)
  Consumers:  9  → 3 are idle            (wasteful)

  TO SCALE BEYOND PARTITION COUNT:
  1. Increase partitions (can't decrease later!)
  2. Offload processing to a thread pool within each consumer

  ┌─────────────────────────────────────────────────────┐
  │  SCALING PATTERN: Consumer + Thread Pool            │
  │                                                     │
  │  @KafkaListener(concurrency = "6")                  │
  │  public void handle(ConsumerRecord record) {        │
  │      // Quick: deserialize, validate                │
  │      // Offload heavy work to thread pool           │
  │      executorService.submit(() -> {                 │
  │          processRecord(record); // slow work here   │
  │      });                                            │
  │  }                                                  │
  │                                                     │
  │  CAUTION: Must handle offset commit carefully!      │
  │  Don't commit until async processing finishes.      │
  └─────────────────────────────────────────────────────┘
```

### Scaling Brokers

```
ADDING BROKERS:
  1. Start a new broker with a unique broker.id
  2. Existing topics are NOT automatically rebalanced
  3. Must manually reassign partitions:

  kafka-reassign-partitions --bootstrap-server localhost:9092 \
    --reassignment-json-file reassignment.json \
    --execute

  NEW topics created AFTER the broker joins will use all brokers.

  ┌─────────────────────────────────────────────────────┐
  │  BEFORE (3 brokers, 6 partitions):                  │
  │  Broker 1: P0, P1                                   │
  │  Broker 2: P2, P3                                   │
  │  Broker 3: P4, P5                                   │
  │                                                     │
  │  Add Broker 4:                                      │
  │  Broker 1: P0, P1  ← unchanged!                    │
  │  Broker 2: P2, P3  ← unchanged!                    │
  │  Broker 3: P4, P5  ← unchanged!                    │
  │  Broker 4: (empty)  ← nothing assigned              │
  │                                                     │
  │  AFTER manual reassignment:                         │
  │  Broker 1: P0                                       │
  │  Broker 2: P2, P3                                   │
  │  Broker 3: P4                                       │
  │  Broker 4: P1, P5  ← now has partitions             │
  └─────────────────────────────────────────────────────┘
```

---

## 7.8 System Design Thinking 🧠

### Reliability Decision Matrix

```
┌──────────────────────────────────────────────────────────────────┐
│  CHOOSE YOUR RELIABILITY LEVEL                                   │
├──────────────────────────────────────────────────────────────────┤
│                                                                  │
│  QUESTION 1: Can you lose messages?                              │
│    YES → acks=1, at-most-once                                    │
│    NO  → acks=all, min.insync.replicas=2                        │
│                                                                  │
│  QUESTION 2: Can you process messages more than once?            │
│    YES → at-least-once (simplest)                                │
│    NO  → idempotent consumer or Kafka transactions               │
│                                                                  │
│  QUESTION 3: Do you write to external systems?                   │
│    YES → Consumer-side idempotency required (upsert, dedup)      │
│    NO  → Kafka EOS (transactions) may be sufficient              │
│                                                                  │
│  QUESTION 4: How fast must the system recover from failure?      │
│    Seconds  → Cooperative sticky rebalance + static membership   │
│    Minutes  → Default rebalancing is acceptable                  │
│                                                                  │
│  QUESTION 5: How much throughput do you need?                    │
│    < 10K/sec   → 3-6 partitions, single consumer                │
│    10K-100K/sec → 12-24 partitions, consumer group               │
│    > 100K/sec  → 50+ partitions, multiple brokers, compression  │
│                                                                  │
└──────────────────────────────────────────────────────────────────┘
```

---

## 7.9 What Can Go Wrong in Production? ⚠️

| Problem | Root Cause | Impact | Fix |
|---------|-----------|--------|-----|
| Duplicate payments | Consumer crash after DB write, before offset commit | Customer charged twice | Idempotent consumer (dedup table or upsert) |
| Lost orders | `acks=1`, leader crashed before replication | Orders permanently lost | `acks=all` + `min.insync.replicas=2` |
| Rebalancing storms | Frequent deploys or flapping consumers | Minutes of downtime | Static membership + cooperative sticky |
| Hot partition | Skewed key distribution | One consumer overwhelmed | Better key choice or custom partitioner |
| Transaction timeout | Slow processing in transaction | `ProducerFencedException` | Increase `transaction.timeout.ms` or optimize |
| Consumer group stuck | All consumers down, offset retention expired | Cannot resume, data loss | Monitor consumer lag, set offset retention > outage duration |
| Exactly-once overhead | Transactions slow throughput by 5-10% | Reduced throughput | Only use EOS where truly needed |

---

## 📝 Hands-On Exercise 7: Reliability Lab

### Exercise 7.1: Demonstrate Duplicate Messages

1. Configure producer with `acks=all`, `enable.idempotence=false`
2. Send a message
3. Simulate a retry by calling `producer.send()` twice with same data
4. Consume and observe: two identical messages
5. Enable `enable.idempotence=true`, repeat
6. Observe: only one message (broker deduplicates)

### Exercise 7.2: Build an Idempotent Consumer

1. Create a Spring Boot consumer that writes to an H2 database
2. Process `OrderPlaced` events → insert into `orders` table
3. Intentionally cause re-delivery (crash after DB write, before commit)
4. Observe: duplicate row in database
5. Implement deduplication (event ID tracking table)
6. Repeat crash scenario → observe: no duplicate

### Exercise 7.3: Cooperative Rebalancing

1. Start a 6-partition topic
2. Start 3 consumers with `CooperativeStickyAssignor`
3. Add a 4th consumer → observe: only 1-2 partitions move
4. Compare with eager rebalance (default) → observe: all partitions revoke

### Exercise 7.4: Partition Key Analysis

1. Create a topic with 6 partitions
2. Produce 10,000 messages with keys: `user-1` through `user-100`
3. Check partition distribution: `kafka-consumer-groups --describe`
4. Identify: are partitions evenly loaded?
5. Produce 10,000 more with keys: `user-1` through `user-5` (skewed)
6. Observe: hot partition problem

---

## 🔨 Mini Project: Reliable Order Processor

### Goal

Build an order processing pipeline that guarantees exactly-once processing with idempotent consumers.

### Requirements

1. **Producer:** Sends `OrderPlaced` events with idempotence enabled
2. **Consumer:** Processes orders into a database with deduplication
3. **Test scenario:** Kill the consumer mid-processing and restart
4. **Verify:** No duplicate or lost orders in the database
5. **Metrics:** Track duplicates detected, events processed, consumer lag

### Verification

```bash
# Send 1000 orders
# Kill consumer at random intervals (chaos testing)
# Restart consumer
# Count rows in database
# Expected: EXACTLY 1000 rows, no duplicates, no missing
```

---

## ❓ Interview Questions

### Conceptual

1. **Q:** Explain exactly-once semantics in Kafka. Is it truly exactly-once?
   **A:** Kafka provides exactly-once within its own system using idempotent producers (dedup retries) and transactions (atomic multi-partition writes). For the consume-transform-produce pattern, Kafka Transactions ensure consumer offsets and producer writes commit atomically. However, for external systems (databases, APIs), exactly-once requires the consumer to be idempotent — Kafka can't control what happens outside its boundary. So it's "effectively exactly-once" — Kafka guarantees at-least-once delivery, and the consumer ensures idempotent processing.

2. **Q:** How would you handle duplicate messages in a payment system?
   **A:** (1) Every payment event has a unique `eventId`. (2) Before processing, check a `processed_events` table for that ID. (3) If found, skip. (4) If not, process payment and insert `eventId` into `processed_events` — in the same database transaction. (5) Use `ON CONFLICT DO NOTHING` for extra safety. This ensures that even if Kafka delivers the same message twice, the payment is processed exactly once.

3. **Q:** What is consumer rebalancing and how do you minimize its impact?
   **A:** Rebalancing redistributes partitions among consumers when group membership changes. Impact: all consumers pause processing during rebalance. Minimize: (1) Use `CooperativeStickyAssignor` for incremental rebalancing. (2) Use static group membership (`group.instance.id`) to avoid rebalance during rolling deploys. (3) Tune `session.timeout.ms` and `heartbeat.interval.ms`. (4) Avoid frequent consumer restarts.

4. **Q:** How do you choose a partition key?
   **A:** The partition key should represent the entity whose events must be ordered. For orders: `orderId`. For user activity: `userId`. For IoT: `deviceId`. Avoid keys that cause hot partitions (e.g., `countryCode` where 80% of traffic is from one country). If no ordering is needed, use `null` for round-robin. Never change partition count if key-based ordering matters.

5. **Q:** Your Kafka consumer writes to PostgreSQL. How do you achieve exactly-once from Kafka to Postgres?
   **A:** Kafka guarantees at-least-once delivery. For exactly-once to Postgres: (1) Include a unique `eventId` in each message. (2) Create a `processed_events` table with `eventId` as primary key. (3) In a single Postgres transaction: check if `eventId` exists, process the business logic, insert `eventId`. (4) Use `INSERT ... ON CONFLICT DO NOTHING` as a safety net. (5) Commit the Kafka offset only after the Postgres transaction succeeds.

---

## 📋 Summary

```
┌──────────────────────────────────────────────────────────────┐
│                    MODULE 7 KEY TAKEAWAYS                     │
├──────────────────────────────────────────────────────────────┤
│                                                              │
│  DELIVERY SEMANTICS:                                         │
│  • At-most-once: fast, may lose messages                     │
│  • At-least-once: safe, may duplicate (MOST COMMON)          │
│  • Exactly-once: correct, more complex and slower            │
│                                                              │
│  IDEMPOTENT PRODUCER:                                        │
│  • enable.idempotence=true (ALWAYS)                          │
│  • Prevents duplicates from retries via sequence numbers     │
│  • Per-partition, per-producer-session scope                  │
│                                                              │
│  IDEMPOTENT CONSUMER:                                        │
│  • Kafka can't guarantee EOS to external systems             │
│  • Use: upsert, dedup table, conditional updates             │
│  • Business logic + dedup in same DB transaction             │
│                                                              │
│  KAFKA TRANSACTIONS:                                         │
│  • Atomic writes across partitions/topics                    │
│  • Consume-transform-produce atomicity                       │
│  • Consumer reads with isolation.level=read_committed        │
│                                                              │
│  PARTITION STRATEGY:                                         │
│  • Key = entity needing ordering (orderId, userId)           │
│  • Watch for hot partitions (skewed keys)                    │
│  • Partitions = max consumer parallelism                     │
│                                                              │
│  REBALANCING:                                                │
│  • Use CooperativeStickyAssignor (minimal disruption)        │
│  • Static membership for rolling deploys                     │
│  • Tune timeouts to balance detection speed vs stability     │
│                                                              │
│  NEXT: Module 8 — Real-World Patterns                        │
└──────────────────────────────────────────────────────────────┘
```

---

**Previous:** [← Module 6: Kafka with Spring Boot](module-06-kafka-spring-boot.md)  
**Next:** [Module 8: Real-World Patterns →](module-08-real-world-patterns.md)
