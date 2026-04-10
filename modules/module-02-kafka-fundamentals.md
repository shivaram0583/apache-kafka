# Module 2: Kafka Fundamentals

**Duration:** ~3.5 hours  
**Prerequisites:** Module 1 (Distributed Systems Foundations)  
**Key Question:** *How does Kafka actually work?*

---

## 🎯 Learning Goals

By the end of this module, you will:

1. Understand the core building blocks: topics, partitions, brokers
2. Know how producers send and consumers read messages
3. Understand offsets and why they matter
4. Grasp consumer groups and parallel consumption
5. Know message ordering guarantees (and their limits)
6. Be able to draw Kafka's architecture from memory

---

## 2.1 The Big Picture (~15 min)

### Kafka in One Sentence

> Kafka is a **distributed, append-only commit log** that lets producers write events and consumers read them independently, with durable storage and ordering guarantees.

### The Restaurant Analogy

Think of Kafka as a restaurant's order management system:

```
RESTAURANT ANALOGY                          KAFKA EQUIVALENT
─────────────────                          ────────────────
Waiters (take orders)                  →   Producers
Order tickets on a rail                →   Topics (partitioned log)
Different rails for food/drinks        →   Multiple topics
Ticket position on the rail            →   Offset
Kitchen stations (grill, salad, etc.)  →   Consumers
Kitchen teams (lunch team, dinner team)→   Consumer groups
The restaurant building                →   Broker
A chain of restaurants                 →   Kafka Cluster
```

### Architecture Overview

```
                        KAFKA CLUSTER
┌──────────────────────────────────────────────────────┐
│                                                      │
│   ┌──────────┐    ┌──────────┐    ┌──────────┐      │
│   │ Broker 1 │    │ Broker 2 │    │ Broker 3 │      │
│   │          │    │          │    │          │      │
│   │ Topic A  │    │ Topic A  │    │ Topic A  │      │
│   │  P0(L)   │    │  P1(L)   │    │  P2(L)   │      │
│   │  P1(R)   │    │  P2(R)   │    │  P0(R)   │      │
│   │          │    │          │    │          │      │
│   │ Topic B  │    │ Topic B  │    │ Topic B  │      │
│   │  P0(R)   │    │  P0(L)   │    │  P1(L)   │      │
│   │  P1(R)   │    │          │    │          │      │
│   └──────────┘    └──────────┘    └──────────┘      │
│                                                      │
│   L = Leader replica    R = Follower replica         │
│                                                      │
└──────────────────────────────────────────────────────┘
        ▲                                    │
        │                                    ▼
   ┌─────────┐                         ┌──────────┐
   │Producers│                         │Consumers │
   │ (write) │                         │ (read)   │
   └─────────┘                         └──────────┘
```

---

## 2.2 Topics (~20 min)

### What Is a Topic?

A **topic** is a named, ordered stream of events. It is the fundamental unit of organization in Kafka.

**Analogy:** A topic is like a **TV channel**. Channel "sports" always shows sports content; channel "news" always shows news. Producers broadcast to a channel; consumers tune in.

```
Topic: "order-events"
┌────────────────────────────────────────────────────┐
│ offset 0 │ offset 1 │ offset 2 │ offset 3 │ ...  │
│ OrderCrtd│ OrderPaid│ OrderShip│ OrderCrtd│       │
│ id:1001  │ id:1001  │ id:1001  │ id:1002  │       │
└────────────────────────────────────────────────────┘
  oldest ──────────────────────────────────► newest
                  (append-only)
```

### Key Properties of Topics

- **Named:** Each topic has a unique name (e.g., `order-events`, `user-signups`)
- **Append-only:** New messages are always added at the end, never inserted in the middle
- **Immutable:** Once written, messages cannot be modified or deleted (only expire via retention)
- **Durable:** Messages persist on disk for a configurable period (default: 7 days)
- **Multi-subscriber:** Many consumer groups can read from the same topic independently

### Topic Naming Conventions

```
GOOD NAMING:
  <domain>.<entity>.<event>
  
  order.created
  payment.processed  
  user.profile.updated
  inventory.stock.low

BAD NAMING:
  topic1               ← meaningless
  myTopic              ← not descriptive
  orders_and_payments  ← mixing concerns
  ORDER-CREATED        ← inconsistent casing
```

### Retention Policy

```
┌─────────────────────────────────────────────┐
│           TOPIC RETENTION                    │
├─────────────────────────────────────────────┤
│                                             │
│  TIME-BASED (default):                      │
│    retention.ms = 604800000 (7 days)        │
│    → Messages older than 7 days deleted     │
│                                             │
│  SIZE-BASED:                                │
│    retention.bytes = 1073741824 (1 GB)      │
│    → Oldest messages deleted when           │
│      topic exceeds 1 GB                     │
│                                             │
│  COMPACT:                                   │
│    cleanup.policy = compact                 │
│    → Keep only latest value per key         │
│    → Like a changelog / snapshot            │
│                                             │
│  Example use cases:                         │
│    7 days: Transactional events             │
│    30 days: Analytics / audit               │
│    Compact: User profile state              │
│    Infinite: Regulatory compliance          │
└─────────────────────────────────────────────┘
```

---

## 2.3 Partitions (~30 min)

### Why Partitions?

A single log can only be read by one consumer. To achieve **parallelism**, Kafka splits a topic into **partitions**.

**Analogy:** A topic is a highway. Partitions are **lanes**. More lanes = more cars can pass simultaneously. Each lane is ordered (cars in a lane don't overtake each other), but there's no ordering guarantee across lanes.

```
Topic: "order-events" (3 partitions)

Partition 0: [msg0] [msg3] [msg6] [msg9]  ──► Consumer A
Partition 1: [msg1] [msg4] [msg7] [msg10] ──► Consumer B  
Partition 2: [msg2] [msg5] [msg8] [msg11] ──► Consumer C

Each partition:
  • Is an ordered, immutable sequence
  • Lives on ONE broker (leader)
  • Has its OWN offset counter
  • Can be consumed in parallel
```

### How Messages Are Assigned to Partitions

```
PRODUCER sends message with:
  ┌──────────────┬───────────────┬──────────────────────────┐
  │   Key        │   Value       │   Partition Assignment    │
  ├──────────────┼───────────────┼──────────────────────────┤
  │   null       │  "hello"      │  Round-robin (random)    │
  │   "user-123" │  {event data} │  hash("user-123") % 3   │
  │   "user-123" │  {event data} │  hash("user-123") % 3   │ ← SAME partition!
  │   "user-456" │  {event data} │  hash("user-456") % 3   │ ← May differ
  └──────────────┴───────────────┴──────────────────────────┘

DEFAULT PARTITIONER:
  if (key == null)  → round-robin across partitions (sticky in newer versions)
  if (key != null)  → hash(key) % numPartitions
```

### The Ordering Guarantee

**Critical rule:** Kafka guarantees ordering **only within a single partition**, NOT across partitions.

```
WITHIN A PARTITION (ORDERED):
  Partition 0: [OrderCreated] → [OrderPaid] → [OrderShipped]
  ✓ Consumers ALWAYS see these in this order

ACROSS PARTITIONS (NO ORDER):
  Partition 0: [OrderCreated id:100]
  Partition 1: [OrderPaid id:100]      ← Could be consumed BEFORE OrderCreated!
  ✗ No guarantee of cross-partition order

SOLUTION: Use the same key for related events
  key = "order-100"
  → All events for order 100 go to the SAME partition
  → Order is preserved
```

### Choosing the Number of Partitions

```
FACTORS TO CONSIDER:
┌──────────────────────────────────────────────────┐
│ Factor              │ Guidance                    │
├──────────────────────────────────────────────────┤
│ Consumer parallelism│ partitions >= max consumers │
│ Throughput needed   │ More partitions = more      │
│                     │ throughput (up to a point)  │
│ Ordering needs      │ More partitions = less      │
│                     │ ordering control            │
│ Broker resources    │ Each partition uses memory   │
│                     │ and file handles            │
│ Rebalancing cost    │ More partitions = slower    │
│                     │ consumer rebalancing        │
└──────────────────────────────────────────────────┘

RULES OF THUMB:
  • Start with 6 partitions for a new topic
  • If max consumer instances = N, use at least N partitions
  • You can INCREASE partitions later (but not decrease!)
  • Increasing partitions BREAKS key-based ordering for existing keys
  • For high-throughput: 12–50 partitions
  • For low-throughput: 3–6 partitions
```

---

## 2.4 Brokers (~20 min)

### What Is a Broker?

A **broker** is a single Kafka server. A Kafka **cluster** is a group of brokers working together.

**Analogy:** A broker is a **post office**. It receives mail (messages), stores them in the right mailbox (partition), and lets recipients (consumers) pick them up. A cluster is a city's network of post offices.

```
KAFKA CLUSTER (3 brokers)
┌─────────────────────────────────────────────┐
│                                             │
│  ┌─────────┐  ┌─────────┐  ┌─────────┐    │
│  │Broker 0 │  │Broker 1 │  │Broker 2 │    │
│  │(id: 0)  │  │(id: 1)  │  │(id: 2)  │    │
│  │         │  │         │  │         │    │
│  │ P0(L)   │  │ P0(F)   │  │ P0(F)   │    │
│  │ P1(F)   │  │ P1(L)   │  │ P1(F)   │    │
│  │ P2(F)   │  │ P2(F)   │  │ P2(L)   │    │
│  └─────────┘  └─────────┘  └─────────┘    │
│                                             │
│  L = Leader    F = Follower                 │
│  Reads/Writes go to Leader                  │
│  Followers replicate from Leader            │
└─────────────────────────────────────────────┘
```

### Broker Responsibilities

- **Store data:** Each broker stores partition data on disk
- **Serve clients:** Handle produce and fetch requests
- **Replicate:** Follower partitions pull data from leaders
- **Coordinate:** One broker acts as the **controller** (manages partition leadership)

### Controller Broker

```
┌───────────────────────────────────────────┐
│        CONTROLLER BROKER                  │
├───────────────────────────────────────────┤
│ One broker in the cluster is elected as   │
│ the controller. It is responsible for:    │
│                                           │
│ • Electing partition leaders              │
│ • Detecting broker failures               │
│ • Reassigning partitions when brokers     │
│   join or leave the cluster               │
│                                           │
│ If the controller fails, ZooKeeper (or    │
│ KRaft) elects a new controller.           │
│                                           │
│ ZooKeeper mode: /controller znode         │
│ KRaft mode: Raft consensus among brokers  │
└───────────────────────────────────────────┘
```

### Bootstrap Servers

When a client connects to Kafka, it connects to one or more **bootstrap servers** (brokers). The broker returns metadata about the entire cluster, so the client knows which broker holds which partition.

```
Client ──► connect to broker-1:9092 (bootstrap)
       ◄── "Here's the full cluster metadata:
            Topic 'orders':
              Partition 0 leader = broker-2
              Partition 1 leader = broker-0
              Partition 2 leader = broker-1"

Client ──► now talks directly to the correct broker for each partition
```

---

## 2.5 Producers (~30 min)

### What Is a Producer?

A **producer** is a client application that writes (publishes) messages to Kafka topics.

### Anatomy of a Kafka Message

```
┌─────────────────────────────────────────────────┐
│              KAFKA MESSAGE (RECORD)              │
├─────────────────────────────────────────────────┤
│                                                  │
│  KEY (optional):    "order-12345"                │
│    → Determines partition assignment             │
│    → Messages with same key → same partition     │
│                                                  │
│  VALUE (required):  {"orderId": "12345",         │
│                      "item": "laptop",           │
│                      "amount": 999.99}           │
│    → The actual payload                          │
│                                                  │
│  HEADERS (optional): {"source": "order-svc",     │
│                       "correlation-id": "abc"}   │
│    → Metadata (like HTTP headers)                │
│                                                  │
│  TIMESTAMP:         1697234567890                │
│    → When the message was produced               │
│                                                  │
│  TOPIC:             "order-events"               │
│  PARTITION:         2                            │
│  OFFSET:            347                          │
│    → Assigned by broker after write              │
│                                                  │
└─────────────────────────────────────────────────┘
```

### Producer Workflow

```
STEP-BY-STEP: What happens when you call producer.send()

1. SERIALIZE
   Java object → byte[] (using configured serializer)
   Key   → StringSerializer / JsonSerializer
   Value → JsonSerializer / AvroSerializer

2. PARTITION
   Determine target partition:
   ├── Key is null?  → Sticky round-robin
   └── Key present?  → hash(key) % numPartitions

3. BATCH
   Message added to a batch (per partition)
   ┌──────────────────────────┐
   │ Batch for Partition 2    │
   │ [msg1] [msg2] [msg3]    │
   │ Size: 12KB / 16KB max   │
   │ Age: 3ms / 5ms linger   │
   └──────────────────────────┘
   Batch sent when: size full OR linger.ms elapsed

4. COMPRESS (optional)
   Batch compressed with: none / gzip / snappy / lz4 / zstd

5. SEND
   Batch sent to the partition leader broker via TCP

6. ACKNOWLEDGE
   Broker writes to log → sends ACK back to producer
   (based on 'acks' configuration)
```

### The `acks` Configuration (Critical!)

```
┌─────────────────────────────────────────────────────────┐
│                    PRODUCER ACKS                         │
├──────┬──────────────────────────────────────────────────┤
│      │                                                  │
│ acks │ Behavior                                         │
│ =0   │ Fire and forget. Don't wait for ANY ack.        │
│      │ Fastest. May lose messages.                      │
│      │ Use for: Metrics, logs where loss is OK          │
│      │                                                  │
│      │  Producer ──► Broker                             │
│      │  (doesn't wait)                                  │
│      │                                                  │
│ acks │ Wait for leader to write to its local log.      │
│ =1   │ Default. Message lost if leader crashes before   │
│      │ replication.                                     │
│      │ Use for: Most use cases (balanced)               │
│      │                                                  │
│      │  Producer ──► Broker(Leader) ──► ACK             │
│      │               └──► Follower (async, may lag)     │
│      │                                                  │
│ acks │ Wait for ALL in-sync replicas (ISR) to write.   │
│ =all │ Slowest. Strongest durability guarantee.         │
│      │ Use for: Financial, critical events              │
│      │                                                  │
│      │  Producer ──► Broker(Leader) ──► Followers ──► ACK│
│      │               (waits for ALL ISR members)         │
│      │                                                  │
└──────┴──────────────────────────────────────────────────┘
```

### Key Producer Configurations

```
# Reliability
acks = all                    # Wait for all replicas
retries = 2147483647          # Retry on transient errors (effectively infinite)
enable.idempotence = true     # Prevent duplicates on retry

# Performance (batching)
batch.size = 16384            # 16KB per batch
linger.ms = 5                 # Wait up to 5ms to fill batch
compression.type = snappy     # Compress batches

# Ordering
max.in.flight.requests.per.connection = 5  # With idempotence, ordering is maintained

# Serialization
key.serializer = org.apache.kafka.common.serialization.StringSerializer
value.serializer = org.apache.kafka.common.serialization.StringSerializer
```

---

## 2.6 Consumers (~30 min)

### What Is a Consumer?

A **consumer** is a client application that reads messages from Kafka topics. Unlike traditional queues, consuming a message does **not** delete it.

### How Consumers Read

```
Topic: "order-events", Partition 0

  [0] [1] [2] [3] [4] [5] [6] [7] [8] [9]
                    ▲              ▲
                    │              │
              current offset   last offset
              (consumer has    (latest msg)
               read up to 3)

Consumer polls in batches:
  poll() → returns [4, 5, 6]
  poll() → returns [7, 8, 9]
  poll() → returns [] (no new messages, waits)
```

### Consumer Poll Loop

The consumer uses a **pull model**: it calls `poll()` to fetch messages. This is a deliberate design choice:

```
WHY PULL (not push)?
┌──────────────────────────────────────────────────┐
│ PUSH (broker sends to consumer):                 │
│   • Broker must track who needs what             │
│   • If consumer is slow → overwhelmed            │
│   • Different consumers have different speeds    │
│                                                  │
│ PULL (consumer requests from broker):            │
│   • Consumer controls its own pace               │
│   • Slow consumer? No problem, it just lags      │
│   • Simple broker (just serve what's asked for)  │
│   • Batching: consumer can pull many at once     │
│                                                  │
│ DOWNSIDE OF PULL:                                │
│   • If no data, consumer busy-waits              │
│   • Solved by "long polling" (poll with timeout) │
└──────────────────────────────────────────────────┘
```

---

## 2.7 Offsets (~20 min)

### What Is an Offset?

An **offset** is a unique, sequential ID assigned to each message within a partition. Think of it as a **line number** in a file.

```
Partition 0:
  Offset:  0    1    2    3    4    5    6
  Data:  [msg] [msg] [msg] [msg] [msg] [msg] [msg]
                            ▲
                            │
                     Consumer's committed offset = 3
                     "I have processed up to offset 3"
                     Next poll starts at offset 4
```

### Three Important Offset Concepts

```
┌──────────────────────────────────────────────────────────┐
│                    OFFSET TYPES                           │
├──────────────────────────────────────────────────────────┤
│                                                          │
│  1. LOG-END OFFSET (LEO)                                 │
│     The offset of the next message to be written         │
│     Maintained by the broker                             │
│                                                          │
│  2. CURRENT OFFSET (position)                            │
│     The next offset the consumer will read               │
│     Maintained in-memory by the consumer                 │
│                                                          │
│  3. COMMITTED OFFSET                                     │
│     The last offset the consumer has confirmed processed │
│     Stored in Kafka's __consumer_offsets topic           │
│     Used for recovery after restart/rebalance            │
│                                                          │
│  Partition: [0] [1] [2] [3] [4] [5] [6] [7]            │
│                          ▲         ▲        ▲            │
│                committed     current      LEO            │
│                offset=3     position=5   offset=7        │
│                                                          │
│  Messages 4-5: Read but not yet committed                │
│  Messages 6-7: Not yet read                              │
│  If consumer crashes: restarts from committed offset (3) │
│  → Messages 4 and 5 will be re-processed!                │
└──────────────────────────────────────────────────────────┘
```

### Committing Offsets

```
AUTO-COMMIT (default):
  enable.auto.commit = true
  auto.commit.interval.ms = 5000
  
  → Kafka automatically commits the latest offset every 5 seconds
  → Risk: If consumer crashes AFTER reading but BEFORE auto-commit,
    messages will be re-delivered (at-least-once)

MANUAL COMMIT:
  enable.auto.commit = false
  
  Sync:   consumer.commitSync()    ← Blocks until committed
  Async:  consumer.commitAsync()   ← Non-blocking, may fail silently

  → More control, but more responsibility
  → You decide WHEN to commit (after processing succeeds)
```

### What Happens on Consumer Restart?

```
Scenario: Consumer crashes and restarts

  auto.offset.reset = "latest"   → Start from new messages only
                                    (miss everything during downtime)

  auto.offset.reset = "earliest" → Start from the beginning of the topic
                                    (re-process everything!)

  auto.offset.reset = "none"     → Throw an exception if no committed offset
                                    (explicit handling required)

TYPICAL PRODUCTION CONFIG:
  auto.offset.reset = earliest   ← For first-time consumers
  + committed offsets             ← For subsequent restarts
  = Consumer resumes from where it left off
```

---

## 2.8 Consumer Groups (~30 min)

### The Problem

You have a topic with 1 million messages/second. A single consumer can only process 100K/second. You need to scale.

### The Solution: Consumer Groups

A **consumer group** is a set of consumers that cooperate to consume a topic. Each partition is assigned to exactly one consumer in the group.

**Analogy:** A consumer group is a **team of workers** in a warehouse. Each worker (consumer) is assigned specific shelves (partitions). No two workers share a shelf. If a worker calls in sick, their shelves are reassigned to someone else.

```
Topic: "orders" (6 partitions)

Consumer Group: "order-processors"

SCENARIO 1: 3 consumers, 6 partitions
  Consumer A: P0, P1
  Consumer B: P2, P3
  Consumer C: P4, P5
  → Each consumer handles 2 partitions

SCENARIO 2: 6 consumers, 6 partitions  
  Consumer A: P0
  Consumer B: P1
  Consumer C: P2
  Consumer D: P3
  Consumer E: P4
  Consumer F: P5
  → Perfect 1:1 mapping (ideal)

SCENARIO 3: 8 consumers, 6 partitions
  Consumer A: P0
  Consumer B: P1
  Consumer C: P2
  Consumer D: P3
  Consumer E: P4
  Consumer F: P5
  Consumer G: (idle!)
  Consumer H: (idle!)
  → 2 consumers are WASTED (partitions < consumers)

RULE: Max useful consumers = number of partitions
```

### Multiple Consumer Groups

Different consumer groups read the **same topic independently**. This is the fan-out pattern.

```
Topic: "order-events" (3 partitions)

Consumer Group: "payment-service"
  Consumer P1: P0, P1
  Consumer P2: P2
  → Processes payments

Consumer Group: "notification-service"
  Consumer N1: P0, P1, P2
  → Sends email/SMS notifications

Consumer Group: "analytics-service"
  Consumer A1: P0
  Consumer A2: P1
  Consumer A3: P2
  → Updates dashboards

Each group has its OWN offsets.
Each group reads ALL messages.
Groups are completely independent.
```

### Rebalancing

When consumers join or leave a group, partitions are **rebalanced** (redistributed).

```
REBALANCE TRIGGERS:
  • New consumer joins the group
  • Consumer leaves (graceful shutdown)
  • Consumer crashes (missed heartbeat)
  • New partition added to the topic

REBALANCE PROCESS:
  1. All consumers stop processing          ← PAUSE!
  2. Group coordinator reassigns partitions
  3. Consumers resume from committed offsets

  Timeline:
  ──── processing ────[STOP]── rebalance ──[RESUME]── processing ────
                         │                    │
                         └── 10ms to 30sec ──┘
                             (downtime!)

PROBLEM: "Stop the world" rebalancing is disruptive
SOLUTION: Cooperative rebalancing (incremental, covered in Module 7)
```

---

## 2.9 Message Ordering (Deep Understanding) (~15 min)

### The Guarantee

```
┌──────────────────────────────────────────────────────────┐
│            KAFKA'S ORDERING CONTRACT                      │
├──────────────────────────────────────────────────────────┤
│                                                          │
│  ✓ Messages within a PARTITION are totally ordered       │
│  ✗ Messages across PARTITIONS have NO ordering           │
│                                                          │
│  This means:                                             │
│  • Same key → same partition → ordered                   │
│  • Different keys → possibly different partitions        │
│    → no ordering guarantee                               │
│                                                          │
│  Example:                                                │
│  key="order-1": [Created] → [Paid] → [Shipped] ✓        │
│  key="order-2": may be consumed before "order-1" ✗      │
│                                                          │
└──────────────────────────────────────────────────────────┘
```

### Common Ordering Mistakes

```
MISTAKE 1: Assuming global order
  Producer sends: A, B, C, D (to different partitions)
  Consumer may see: B, A, D, C
  FIX: Use same partition key for messages that must be ordered

MISTAKE 2: Null keys with ordering needs
  If key is null → round-robin → no ordering
  FIX: Always set a key when ordering matters

MISTAKE 3: Changing partition count
  hash("user-123") % 3 = partition 1
  hash("user-123") % 6 = partition 4  ← DIFFERENT!
  FIX: Don't change partition count if key-based ordering matters
       (or accept a transition period of broken ordering)

MISTAKE 4: Multiple producers, same key, retries
  Without idempotence, retried messages can arrive out of order
  FIX: enable.idempotence = true
```

---

## 2.10 System Design Thinking 🧠

### Designing a Topic Strategy

When designing a Kafka-based system, ask:

```
TOPIC DESIGN CHECKLIST:
┌──────────────────────────────────────────────────────────┐
│ 1. What events exist in my domain?                      │
│    → One topic per event type (order-created, order-paid)│
│    → Or one topic per entity (order-events)             │
│                                                          │
│ 2. Who produces these events?                            │
│    → One service per topic (ideal)                       │
│    → Multiple producers OK but manage schema carefully   │
│                                                          │
│ 3. Who consumes these events?                            │
│    → List all consumer groups                            │
│    → Each group gets all messages                        │
│                                                          │
│ 4. What's the ordering requirement?                      │
│    → What's the partition key?                           │
│    → All events for an entity must share a key           │
│                                                          │
│ 5. What's the throughput?                                │
│    → How many partitions do I need?                      │
│    → How many consumers per group?                       │
│                                                          │
│ 6. How long should data be retained?                     │
│    → 7 days? 30 days? Forever (compaction)?             │
│                                                          │
│ 7. What's the message size?                              │
│    → Keep under 1 MB                                     │
│    → Large payloads → store in S3/DB, send reference     │
└──────────────────────────────────────────────────────────┘
```

---

## 2.11 What Can Go Wrong in Production? ⚠️

| Problem | Cause | Impact | Fix |
|---------|-------|--------|-----|
| Messages out of order | Null keys or retries without idempotence | Business logic errors | Set partition key + `enable.idempotence=true` |
| Consumer lag growing | Consumer too slow | Data freshness degrades | Add consumers (up to partition count) or optimize processing |
| Idle consumers | More consumers than partitions | Wasted resources | Increase partitions or reduce consumers |
| Rebalancing storms | Consumers flapping (joining/leaving rapidly) | Processing halts | Tune `session.timeout.ms`, `heartbeat.interval.ms` |
| Data loss | `acks=0` or `acks=1` with broker crash | Lost messages | `acks=all` + `min.insync.replicas=2` |
| Duplicate processing | Consumer crashes after read, before commit | Double charges, double emails | Idempotent consumers (Module 7) |
| Offset reset surprise | New consumer group + `auto.offset.reset=latest` | Missed historical data | Set `auto.offset.reset=earliest` for new groups |

---

## 📝 Hands-On Exercise 2: Kafka CLI Exploration

### Prerequisites

Start Kafka locally using Docker:

```bash
cd docker
docker-compose up -d
```

Wait for all services to be healthy (~30 seconds).

### Exercise 2.1: Topic Operations

```bash
# Create a topic with 3 partitions and replication factor 3
docker exec kafka-broker-1 kafka-topics --create \
  --bootstrap-server localhost:29092 \
  --topic order-events \
  --partitions 3 \
  --replication-factor 3

# List all topics
docker exec kafka-broker-1 kafka-topics --list \
  --bootstrap-server localhost:29092

# Describe the topic (see partitions, replicas, leaders)
docker exec kafka-broker-1 kafka-topics --describe \
  --bootstrap-server localhost:29092 \
  --topic order-events

# Expected output:
# Topic: order-events  Partitions: 3  ReplicationFactor: 3
#   Partition: 0  Leader: 1  Replicas: 1,2,3  Isr: 1,2,3
#   Partition: 1  Leader: 2  Replicas: 2,3,1  Isr: 2,3,1
#   Partition: 2  Leader: 3  Replicas: 3,1,2  Isr: 3,1,2
```

### Exercise 2.2: Produce and Consume Messages

Open **two** terminal windows:

**Terminal 1 — Consumer:**
```bash
docker exec -it kafka-broker-1 kafka-console-consumer \
  --bootstrap-server localhost:29092 \
  --topic order-events \
  --from-beginning \
  --property print.key=true \
  --property print.partition=true \
  --property print.offset=true
```

**Terminal 2 — Producer (with keys):**
```bash
docker exec -it kafka-broker-1 kafka-console-producer \
  --bootstrap-server localhost:29092 \
  --topic order-events \
  --property parse.key=true \
  --property key.separator=:
```

Then type these messages (key:value):
```
order-100:{"event":"created","amount":99.99}
order-100:{"event":"paid","amount":99.99}
order-100:{"event":"shipped"}
order-200:{"event":"created","amount":49.99}
order-200:{"event":"paid","amount":49.99}
```

**Observe in the consumer terminal:**
- All `order-100` messages go to the same partition
- All `order-200` messages go to the same partition (may be same or different)
- Within each key, messages arrive in order

### Exercise 2.3: Consumer Groups

**Terminal 1 — Consumer group member 1:**
```bash
docker exec -it kafka-broker-1 kafka-console-consumer \
  --bootstrap-server localhost:29092 \
  --topic order-events \
  --group order-processors \
  --property print.key=true \
  --property print.partition=true
```

**Terminal 2 — Consumer group member 2:**
```bash
docker exec -it kafka-broker-1 kafka-console-consumer \
  --bootstrap-server localhost:29092 \
  --topic order-events \
  --group order-processors \
  --property print.key=true \
  --property print.partition=true
```

**Terminal 3 — Produce more messages:**
```bash
docker exec -it kafka-broker-1 kafka-console-producer \
  --bootstrap-server localhost:29092 \
  --topic order-events \
  --property parse.key=true \
  --property key.separator=:
```

Send messages and observe that each partition is consumed by only one member of the group.

### Exercise 2.4: Check Consumer Group Offsets

```bash
# View consumer group details
docker exec kafka-broker-1 kafka-consumer-groups \
  --bootstrap-server localhost:29092 \
  --group order-processors \
  --describe

# Expected output:
# GROUP              TOPIC         PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG
# order-processors   order-events  0          3               3               0
# order-processors   order-events  1          2               2               0
# order-processors   order-events  2          3               3               0
```

### Exercise 2.5: Observe Rebalancing

1. Start 3 consumers in the same group (3 terminals)
2. Kill one consumer (Ctrl+C)
3. Watch the remaining consumers pick up the orphaned partition
4. Start a new consumer — watch it take a partition from another

---

## 🔨 Mini Project: Multi-Topic Event System

### Goal

Build a CLI-based event system with multiple topics, producers, and consumer groups.

### Architecture

```
┌──────────────┐     ┌──────────────────────┐
│  Producer:   │────►│ Topic: user-events   │──► CG: user-analytics
│  User Actions│     │   (3 partitions)     │──► CG: user-notifications
└──────────────┘     └──────────────────────┘

┌──────────────┐     ┌──────────────────────┐
│  Producer:   │────►│ Topic: order-events  │──► CG: order-processors
│  Order Svc   │     │   (6 partitions)     │──► CG: order-analytics
└──────────────┘     └──────────────────────┘
```

### Steps

1. Create both topics with the CLI
2. Produce 50 messages to each topic (use keys: userId for user-events, orderId for order-events)
3. Start 2 consumer groups for each topic
4. Observe partition assignment and ordering
5. Kill a consumer and watch rebalancing
6. Use `--describe` to check lag

### Verification Checklist

- [ ] Messages with the same key always go to the same partition
- [ ] Each partition is consumed by exactly one consumer per group
- [ ] Different consumer groups each see ALL messages
- [ ] After killing a consumer, its partitions are reassigned
- [ ] Consumer lag is 0 after all messages are consumed

---

## ❓ Interview Questions

### Conceptual

1. **Q:** What is a Kafka topic, and how is it different from a queue?
   **A:** A topic is a named, append-only log. Unlike a queue: (1) consuming doesn't delete the message, (2) multiple consumer groups can read the same data independently, (3) messages are retained for a configurable period regardless of consumption, (4) ordering is guaranteed per partition.

2. **Q:** How does Kafka guarantee message ordering?
   **A:** Kafka guarantees ordering within a single partition only. Messages with the same key hash to the same partition, so all events for a given entity are ordered. Cross-partition ordering is not guaranteed. To maintain ordering, use a consistent partition key (e.g., orderId) and enable idempotence.

3. **Q:** What happens if you have more consumers than partitions in a group?
   **A:** The extra consumers sit idle. Kafka assigns each partition to exactly one consumer in a group. If you have 6 partitions and 8 consumers, 2 consumers will not receive any messages. This is wasteful. Max useful consumers = partition count.

4. **Q:** Explain the difference between `acks=1` and `acks=all`.
   **A:** `acks=1`: Producer waits for the leader broker to acknowledge the write. If the leader crashes before replication, the message is lost. `acks=all`: Producer waits for all in-sync replicas (ISR) to acknowledge. Provides the strongest durability guarantee but adds latency.

5. **Q:** What is a consumer group, and why is it important?
   **A:** A consumer group is a set of consumers that divide the work of consuming a topic's partitions. Each partition is read by only one consumer in the group, enabling horizontal scaling. Different groups consume the same data independently (fan-out pattern). This is how Kafka achieves both parallel processing and multi-subscriber semantics.

### Scenario-Based

6. **Q:** You notice that your consumer group has increasing lag on one partition but not others. What could be wrong?
   **A:** Likely causes: (1) The partition has a "hot key" — most traffic goes to one partition due to skewed key distribution. (2) The consumer assigned to that partition is slow (resource-constrained). (3) A specific message type on that partition triggers expensive processing. Fix: Improve key distribution, optimize consumer processing, or consider re-keying with a more uniform key.

7. **Q:** Your team wants to change a topic from 3 partitions to 6. What are the risks?
   **A:** Existing key-to-partition mappings will change. `hash(key) % 3` ≠ `hash(key) % 6`, so messages for the same key may land on a different partition than before. This breaks ordering for in-flight messages during the transition. Mitigation: (1) Accept temporary ordering disruption, (2) Create a new topic and migrate, or (3) Use a custom partitioner that handles the transition.

---

## 📋 Summary

```
┌──────────────────────────────────────────────────────────────┐
│                    MODULE 2 KEY TAKEAWAYS                     │
├──────────────────────────────────────────────────────────────┤
│                                                              │
│  TOPICS:                                                     │
│  • Named, append-only log of events                          │
│  • Split into partitions for parallelism                     │
│  • Retained for configurable period (default 7 days)         │
│                                                              │
│  PARTITIONS:                                                 │
│  • Unit of parallelism and ordering                          │
│  • Messages assigned by key hash (or round-robin if no key)  │
│  • Can increase count but not decrease                       │
│                                                              │
│  BROKERS:                                                    │
│  • Individual Kafka servers in a cluster                     │
│  • Each partition has one leader + N-1 followers             │
│  • One broker is the controller                              │
│                                                              │
│  PRODUCERS:                                                  │
│  • Write messages to topics                                  │
│  • Configure acks for durability vs speed tradeoff           │
│  • Batch and compress for throughput                         │
│                                                              │
│  CONSUMERS:                                                  │
│  • Read messages by polling (pull model)                     │
│  • Track position via offsets                                │
│  • Commit offsets to survive restarts                        │
│                                                              │
│  CONSUMER GROUPS:                                            │
│  • Set of consumers sharing work on a topic                  │
│  • Each partition → one consumer per group                   │
│  • Different groups read ALL messages independently          │
│  • Max useful consumers = partition count                    │
│                                                              │
│  ORDERING:                                                   │
│  • Guaranteed WITHIN a partition only                         │
│  • Same key → same partition → ordered                       │
│  • No cross-partition ordering                               │
│                                                              │
│  NEXT: Module 3 — Kafka Internals Deep Dive                  │
│  (Log storage, replication, ISR, leader election)            │
└──────────────────────────────────────────────────────────────┘
```

---

**Previous:** [← Module 1: Distributed Systems Foundations](module-01-distributed-systems-foundations.md)  
**Next:** [Module 3: Kafka Internals →](module-03-kafka-internals.md)
