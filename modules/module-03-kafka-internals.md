# Module 3: Kafka Internals (Deep Dive)

**Duration:** ~3.5 hours  
**Prerequisites:** Module 2 (Kafka Fundamentals)  
**Key Question:** *How does Kafka achieve high throughput, durability, and fault tolerance under the hood?*

---

## 🎯 Learning Goals

By the end of this module, you will:

1. Understand Kafka's log storage model and segment files
2. Know how replication works and what ISR (In-Sync Replicas) means
3. Understand leader election and what happens when brokers fail
4. Know how Kafka achieves millions of messages per second
5. Understand ZooKeeper's role and the KRaft migration
6. Be able to reason about data durability guarantees

---

## 3.1 The Log Storage Model (~40 min)

### The Append-Only Log

At its core, Kafka is an **append-only, immutable log**. Every partition is a log.

**Analogy:** Think of Kafka's log like an **accountant's ledger**. You never erase an entry — you only add new entries at the bottom. If you made a mistake, you add a correction entry. The full history is preserved forever (until retention policy cleans it up).

```
Partition 0 (a log):

  ┌────────┬────────┬────────┬────────┬────────┬────────┐
  │ Offset │ Offset │ Offset │ Offset │ Offset │ Offset │
  │   0    │   1    │   2    │   3    │   4    │   5    │
  │        │        │        │        │        │        │
  │ key:A  │ key:B  │ key:A  │ key:C  │ key:B  │ key:A  │
  │ val:x  │ val:y  │ val:z  │ val:w  │ val:v  │ val:u  │
  │ ts:100 │ ts:101 │ ts:102 │ ts:103 │ ts:104 │ ts:105 │
  └────────┴────────┴────────┴────────┴────────┴────────┘
  oldest ─────────────────────────────────────────► newest
                    (append only, never modify)
```

### Segments: How Logs Are Stored on Disk

A partition is not stored as a single file. It is split into **segments**.

```
Partition 0 directory on disk:
  /var/kafka-logs/order-events-0/

  ┌────────────────────────────────────────────────────────┐
  │  SEGMENT FILES                                         │
  │                                                        │
  │  00000000000000000000.log    ← Segment 1 (offsets 0-99)│
  │  00000000000000000000.index  ← Offset index            │
  │  00000000000000000000.timeindex ← Time index           │
  │                                                        │
  │  00000000000000000100.log    ← Segment 2 (offsets 100+)│
  │  00000000000000000100.index                            │
  │  00000000000000000100.timeindex                        │
  │                                                        │
  │  The filename = base offset of that segment            │
  │                                                        │
  │  ACTIVE SEGMENT: Only the LAST segment is writable     │
  │  CLOSED SEGMENTS: Read-only, eligible for cleanup      │
  └────────────────────────────────────────────────────────┘
```

### Segment Lifecycle

```
NEW MESSAGES ARRIVE:
  → Written to the ACTIVE segment

ACTIVE SEGMENT ROLLS when:
  → Size exceeds log.segment.bytes (default: 1 GB)
  → Time exceeds log.roll.ms / log.roll.hours (default: 7 days)

OLD SEGMENTS CLEANED UP when:
  → Retention time exceeded (log.retention.ms)
  → Total partition size exceeded (log.retention.bytes)
  → Or compacted (if cleanup.policy=compact)

Timeline:
  ┌─────────┐  ┌─────────┐  ┌─────────┐  ┌─────────┐
  │Segment 0│  │Segment 1│  │Segment 2│  │Segment 3│
  │ CLOSED  │  │ CLOSED  │  │ CLOSED  │  │ ACTIVE  │
  │(delete  │  │         │  │         │  │(writes  │
  │ soon)   │  │         │  │         │  │ go here)│
  └─────────┘  └─────────┘  └─────────┘  └─────────┘
  ◄─── old                              new ──►
       │
       └── Deleted when retention period expires
```

### The Index Files

Kafka uses **sparse indexes** to quickly locate messages by offset or timestamp.

```
HOW OFFSET LOOKUP WORKS:

Goal: Find message at offset 347

Step 1: Binary search segment files by filename
  00000000000000000000.log  (offsets 0-99)     ← No
  00000000000000000100.log  (offsets 100-299)  ← No
  00000000000000000300.log  (offsets 300-499)  ← YES, this segment

Step 2: Consult the .index file for segment 300
  .index (sparse, every N messages):
    Offset 300 → file position 0
    Offset 310 → file position 4096
    Offset 320 → file position 8192
    Offset 330 → file position 12288
    Offset 340 → file position 16384      ← closest ≤ 347
    Offset 350 → file position 20480

Step 3: Scan forward from file position 16384 to find offset 347
  → 7 messages to scan (340 → 347)
  → Very fast!

This is much faster than scanning the entire file.
```

### Log Compaction

For topics with `cleanup.policy=compact`, Kafka keeps only the **latest value** for each key.

```
BEFORE COMPACTION:
  Offset  Key    Value
  0       A      v1
  1       B      v1
  2       A      v2        ← A updated
  3       C      v1
  4       B      v2        ← B updated
  5       A      v3        ← A updated again
  6       B      null      ← B deleted (tombstone)

AFTER COMPACTION:
  Offset  Key    Value
  3       C      v1        ← Latest C
  5       A      v3        ← Latest A
  6       B      null      ← Tombstone (deleted after grace period)

USE CASES:
  • Changelog / CDC (database state)
  • User profile latest state
  • Configuration updates
  • Kafka Streams state stores (KTable)
```

---

## 3.2 Replication & ISR (~40 min)

### Why Replication?

If a broker's disk fails, all data on that broker is lost. **Replication** copies each partition to multiple brokers for fault tolerance.

**Analogy:** Replication is like having **backup copies of a critical document** stored in different safes. If one safe is broken into, the document is still safe in the others.

### How Replication Works

```
Topic: "orders", Partition 0, Replication Factor: 3

  ┌───────────────┐     ┌───────────────┐     ┌───────────────┐
  │   Broker 1    │     │   Broker 2    │     │   Broker 3    │
  │               │     │               │     │               │
  │  Partition 0  │     │  Partition 0  │     │  Partition 0  │
  │  ★ LEADER     │     │  FOLLOWER     │     │  FOLLOWER     │
  │               │     │               │     │               │
  │  [0][1][2][3] │────►│  [0][1][2][3] │     │               │
  │               │     │               │     │  [0][1][2]    │
  │               │────────────────────────►  │  (lagging!)   │
  └───────────────┘     └───────────────┘     └───────────────┘

  ALL reads and writes go to the LEADER.
  Followers PULL data from the leader (like consumers).
  Each follower is a replica.
```

### Leader vs Follower Responsibilities

```
┌───────────────────────────────────────────────────────┐
│  LEADER REPLICA                                       │
│  • Handles ALL produce requests (writes)              │
│  • Handles ALL consume requests (reads)               │
│  • Maintains the canonical copy of the log            │
│  • Tracks which followers are "in sync"               │
│                                                       │
│  FOLLOWER REPLICA                                     │
│  • Continuously fetches data from the leader          │
│  • Maintains a copy of the log                        │
│  • Does NOT serve client requests (by default)*       │
│  • Exists purely for fault tolerance                  │
│  • Becomes leader if the current leader fails         │
│                                                       │
│  *Kafka 2.4+ supports follower fetching for           │
│   rack-aware consumption, but this is not default     │
└───────────────────────────────────────────────────────┘
```

### In-Sync Replicas (ISR)

The **ISR** is the set of replicas that are "caught up" with the leader. This is one of Kafka's most important concepts.

```
ISR DEFINITION:
  A replica is "in sync" if:
  1. It has sent a fetch request within replica.lag.time.max.ms (default: 30s)
  2. It has replicated up to the leader's log end offset

EXAMPLE:

  Leader (Broker 1):    [0] [1] [2] [3] [4] [5] [6] [7]  (LEO=8)
  Follower (Broker 2):  [0] [1] [2] [3] [4] [5] [6] [7]  (caught up → IN ISR)
  Follower (Broker 3):  [0] [1] [2] [3] [4]               (lagging → OUT OF ISR)

  ISR = {Broker 1, Broker 2}
  Broker 3 was removed from ISR because it fell behind.

  What happened to Broker 3?
    • Network issue, disk I/O bottleneck, GC pause, etc.
    • It will rejoin ISR once it catches up to the leader's LEO
```

### High-Water Mark (HW)

The **high-water mark** is the offset up to which ALL ISR replicas have replicated. Consumers can only read up to the HW.

```
  Leader:    [0] [1] [2] [3] [4] [5] [6] [7]
  Follower1: [0] [1] [2] [3] [4] [5] [6] [7]
  Follower2: [0] [1] [2] [3] [4] [5]

  High-Water Mark = 5 (all ISR members have up to offset 5)

  Consumer can read:     offsets 0-5    ✓
  Consumer cannot read:  offsets 6-7    ✗ (not yet "committed")

  WHY? If the leader crashes before 6-7 are replicated,
  those messages would be lost. By only exposing committed
  messages, consumers never see data that could disappear.

  ┌──────────────────────────────────────────────┐
  │    [0] [1] [2] [3] [4] [5] │ [6] [7]        │
  │    ◄── committed ──────────►│◄── uncommitted ►│
  │    (visible to consumers)   │(not yet visible)│
  │                        HW ──┘                 │
  └──────────────────────────────────────────────┘
```

### acks=all + min.insync.replicas

These two configs work together for durability:

```
SCENARIO: replication.factor=3, min.insync.replicas=2, acks=all

  Producer sends message:
    1. Leader writes to its log
    2. Leader waits for ALL ISR members to replicate
    3. If ISR has at least 2 members → ACK to producer
    4. If ISR has < 2 members → REJECT write (NotEnoughReplicasException)

  ┌────────────────────────────────────────────────────┐
  │ Configuration              │ What it means          │
  ├────────────────────────────┼────────────────────────┤
  │ replication.factor=3       │ 3 copies of each       │
  │                            │ partition               │
  │ min.insync.replicas=2      │ At least 2 replicas    │
  │                            │ must ACK before write  │
  │                            │ is accepted            │
  │ acks=all                   │ Producer waits for ALL │
  │                            │ ISR members            │
  ├────────────────────────────┼────────────────────────┤
  │ Can tolerate:              │ 1 broker failure       │
  │ Cannot tolerate:           │ 2 broker failures      │
  │                            │ (writes rejected)      │
  └────────────────────────────┴────────────────────────┘

  FORMULA: Can tolerate (replication.factor - min.insync.replicas) failures
           = 3 - 2 = 1 failure
```

---

## 3.3 Leader Election (~30 min)

### When Does Leader Election Happen?

```
TRIGGERS:
  1. A broker holding a partition leader CRASHES
  2. A broker is SHUT DOWN gracefully (controlled shutdown)
  3. A partition is REASSIGNED by the admin (kafka-reassign-partitions)
  4. Preferred leader election (rebalancing leaders across brokers)
```

### How Leader Election Works

```
STEP-BY-STEP:

1. Broker 1 (leader of Partition 0) crashes
   ┌──────────┐   ┌──────────┐   ┌──────────┐
   │ Broker 1 │   │ Broker 2 │   │ Broker 3 │
   │  P0(L) ✗ │   │  P0(F)   │   │  P0(F)   │
   │ CRASHED   │   │ ISR ✓    │   │ ISR ✓    │
   └──────────┘   └──────────┘   └──────────┘

2. Controller detects failure (via ZooKeeper session timeout or KRaft heartbeat)

3. Controller selects NEW LEADER from ISR
   → Prefers the first replica in the ISR list
   → ONLY ISR members are eligible (by default)

4. Controller notifies all brokers of the new leader
   ┌──────────┐   ┌──────────┐   ┌──────────┐
   │ Broker 1 │   │ Broker 2 │   │ Broker 3 │
   │  (down)  │   │  P0(L) ★ │   │  P0(F)   │
   │          │   │ NEW LEADER│   │          │
   └──────────┘   └──────────┘   └──────────┘

5. Producers and consumers discover new leader via metadata refresh
   → Automatic, transparent to application code
   → Takes a few seconds (metadata.max.age.ms)
```

### Unclean Leader Election

```
SCENARIO: All ISR replicas are down. Only out-of-sync replicas remain.

  Leader (Broker 1): [0][1][2][3][4][5]  ← CRASHED
  ISR Follower (Broker 2):               ← ALSO CRASHED
  Non-ISR Follower (Broker 3): [0][1][2] ← 3 messages behind, but ALIVE

  CHOICE:
  ┌─────────────────────────────────────────────────────┐
  │ unclean.leader.election.enable = false (DEFAULT)    │
  │   → Partition stays OFFLINE until an ISR member     │
  │     comes back                                      │
  │   → NO data loss, but UNAVAILABLE                   │
  │   → CP behavior                                     │
  │                                                     │
  │ unclean.leader.election.enable = true               │
  │   → Broker 3 becomes leader with [0][1][2]          │
  │   → Messages [3][4][5] are LOST permanently         │
  │   → AVAILABLE, but INCONSISTENT                     │
  │   → AP behavior                                     │
  └─────────────────────────────────────────────────────┘

  RECOMMENDATION:
    false for financial/critical data (prefer consistency)
    true for logs/metrics where availability > consistency
```

### Preferred Leader Election

Over time, leader distribution can become unbalanced (e.g., after a broker restart). Kafka can rebalance leaders:

```
BEFORE (unbalanced after Broker 1 restart):
  Broker 1: 0 leaders
  Broker 2: 4 leaders   ← overloaded
  Broker 3: 2 leaders

AFTER preferred leader election:
  Broker 1: 2 leaders   ← rebalanced
  Broker 2: 2 leaders
  Broker 3: 2 leaders

CONFIG:
  auto.leader.rebalance.enable = true (default)
  leader.imbalance.check.interval.seconds = 300
  leader.imbalance.per.broker.percentage = 10
```

---

## 3.4 How Kafka Achieves High Throughput (~30 min)

### The Secret Sauce: Six Techniques

```
┌──────────────────────────────────────────────────────────┐
│          WHY KAFKA IS SO FAST                             │
├──────────────────────────────────────────────────────────┤
│                                                          │
│  1. SEQUENTIAL I/O                                       │
│  2. ZERO-COPY TRANSFER                                   │
│  3. BATCHING                                             │
│  4. COMPRESSION                                          │
│  5. PAGE CACHE                                           │
│  6. PARTITION PARALLELISM                                │
│                                                          │
└──────────────────────────────────────────────────────────┘
```

### 1. Sequential I/O

```
RANDOM I/O (traditional DB):
  Disk head moves to position A → read
  Disk head moves to position Z → write
  Disk head moves to position M → read
  → Lots of seeking, ~100 reads/sec on HDD

SEQUENTIAL I/O (Kafka):
  Write at position N → next write at N+1 → then N+2
  → No seeking, ~600 MB/sec on HDD
  → Even faster on SSD (but SSD not required!)

  ┌──────────────────────────────────────┐
  │         HDD Performance              │
  │  Random I/O:    ~100 IOPS            │
  │  Sequential I/O: ~600 MB/s           │
  │                                      │
  │  That's a ~6000x difference!         │
  │                                      │
  │  Kafka ONLY does sequential writes   │
  │  and sequential reads (by design).   │
  └──────────────────────────────────────┘
```

### 2. Zero-Copy Transfer

```
TRADITIONAL FILE TRANSFER (4 copies):
  Disk → OS page cache → Application buffer → Socket buffer → NIC
    copy 1         copy 2             copy 3          copy 4

  4 data copies + 4 context switches = SLOW

KAFKA'S ZERO-COPY (sendfile syscall):
  Disk → OS page cache → NIC
    copy 1         copy 2 (DMA, no CPU)

  2 copies + 2 context switches = FAST

  ┌─────────────────────────────────────────────────┐
  │  Traditional:                                   │
  │  Disk ──► Kernel ──► User Space ──► Kernel ──► NIC │
  │       copy1      copy2         copy3       copy4│
  │                                                 │
  │  Zero-copy:                                     │
  │  Disk ──► Kernel ──────────────────────────► NIC│
  │       copy1          (sendfile, no user space)  │
  │                                                 │
  │  The JVM never touches the data bytes!          │
  └─────────────────────────────────────────────────┘
```

### 3. Batching

```
WITHOUT BATCHING:
  Send msg1 → wait for network round trip → send msg2 → wait → ...
  1000 messages = 1000 round trips

WITH BATCHING (Kafka):
  Collect [msg1, msg2, ... msg100] into one batch
  Send batch → one round trip
  1000 messages = 10 round trips (batch size 100)

  Producer config:
    batch.size = 16384 (16 KB)
    linger.ms = 5 (wait up to 5ms to fill batch)

  ┌──────────────────────────────────────────────┐
  │  Messages arrive:  m1, m2, m3, m4, m5 ...    │
  │                                              │
  │  Batch fills up OR linger.ms expires:        │
  │  ┌──────────────────────────┐                │
  │  │ [m1][m2][m3][m4][m5]    │ → SEND          │
  │  │ compressed, one request │                 │
  │  └──────────────────────────┘                │
  │                                              │
  │  One network call instead of five.           │
  └──────────────────────────────────────────────┘
```

### 4. Compression

```
Supported algorithms:
  none    → No compression (fastest, largest)
  gzip    → Best compression ratio, slowest
  snappy  → Good balance of speed and compression (recommended)
  lz4     → Fastest compression, good ratio
  zstd    → Best overall (ratio + speed), newer

Compression happens at the BATCH level:
  Uncompressed batch: 16 KB
  Snappy compressed:  ~6 KB (60% reduction)
  → Less network bandwidth, less disk storage

  ┌────────────────────────────────────────────┐
  │ Algorithm │ Compression │ Speed    │ CPU   │
  ├───────────┼─────────────┼──────────┼───────┤
  │ none      │ 0%          │ fastest  │ none  │
  │ snappy    │ ~60%        │ fast     │ low   │
  │ lz4       │ ~55%        │ fastest* │ low   │
  │ zstd      │ ~70%        │ fast     │ medium│
  │ gzip      │ ~75%        │ slow     │ high  │
  └────────────────────────────────────────────┘
  * lz4 decompression is faster than snappy
```

### 5. Page Cache (OS-Level Caching)

```
Kafka delegates caching to the OS:

  Producer writes → Kafka appends to file → OS puts it in PAGE CACHE
  Consumer reads  → Kafka reads from file → OS serves from PAGE CACHE

  ┌────────────────────────────────────────────────┐
  │                                                │
  │   Producer                                     │
  │     │                                          │
  │     ▼                                          │
  │   Kafka broker ──► write() ──► Page Cache      │
  │                                   │            │
  │                            (async flush to disk)│
  │                                   │            │
  │   Consumer                        │            │
  │     ▲                             │            │
  │     │                             │            │
  │   Kafka broker ◄── read() ◄── Page Cache       │
  │                                                │
  │   If consumer is keeping up (reading recent    │
  │   data), it reads ENTIRELY from memory (cache).│
  │   No disk I/O at all!                          │
  │                                                │
  │   WHY Kafka doesn't use JVM heap for caching:  │
  │   • JVM GC pauses would disrupt I/O            │
  │   • OS page cache survives JVM restart          │
  │   • OS manages memory better than JVM for I/O  │
  └────────────────────────────────────────────────┘
```

### 6. Partition Parallelism

```
Single partition: 1 producer thread, 1 consumer → ~50 MB/s

6 partitions: 6 producer threads, 6 consumers → ~300 MB/s

24 partitions: 24 producer threads, 24 consumers → ~1.2 GB/s

Each partition is independent:
  • Separate log files on disk
  • Separate I/O threads on the broker
  • Separate consumer threads on the client

  Throughput scales LINEARLY with partitions (up to broker limits).
```

---

## 3.5 ZooKeeper & KRaft (~20 min)

### ZooKeeper's Role (Legacy)

```
┌─────────────────────────────────────────────────────┐
│              ZOOKEEPER IN KAFKA                      │
├─────────────────────────────────────────────────────┤
│                                                     │
│  What ZooKeeper stores:                             │
│  • Broker registration (which brokers are alive)    │
│  • Topic configuration (partitions, replicas)       │
│  • Controller election (which broker is controller) │
│  • ACLs (access control lists)                      │
│  • Consumer offsets (legacy, now in Kafka itself)    │
│                                                     │
│  What ZooKeeper does NOT store:                     │
│  • Actual message data (stored on broker disks)     │
│  • Consumer offsets (stored in __consumer_offsets)   │
│                                                     │
│  PROBLEMS WITH ZOOKEEPER:                           │
│  • Extra system to manage and monitor               │
│  • Bottleneck for large clusters (metadata updates) │
│  • Different scaling characteristics than Kafka     │
│  • Split-brain risks if ZK ensemble is misconfigured│
│                                                     │
└─────────────────────────────────────────────────────┘
```

### KRaft Mode (Kafka Raft — The Future)

```
┌─────────────────────────────────────────────────────┐
│              KRAFT MODE (Kafka 3.3+)                 │
├─────────────────────────────────────────────────────┤
│                                                     │
│  KRaft replaces ZooKeeper with a built-in Raft      │
│  consensus protocol inside Kafka itself.             │
│                                                     │
│  BEFORE (ZooKeeper mode):                           │
│  ┌──────────┐     ┌──────────────────┐              │
│  │ZooKeeper │◄───►│  Kafka Cluster   │              │
│  │ Ensemble │     │  (3+ brokers)    │              │
│  │(3+ nodes)│     └──────────────────┘              │
│  └──────────┘                                       │
│  Total nodes: 6+ (3 ZK + 3 Kafka)                  │
│                                                     │
│  AFTER (KRaft mode):                                │
│  ┌──────────────────────────────────────┐           │
│  │        Kafka Cluster (KRaft)         │           │
│  │  Broker 1 (controller)               │           │
│  │  Broker 2 (controller)               │           │
│  │  Broker 3 (controller)               │           │
│  │  Broker 4 (broker-only, optional)    │           │
│  └──────────────────────────────────────┘           │
│  Total nodes: 3-4 (no external dependency!)         │
│                                                     │
│  BENEFITS:                                          │
│  • Fewer moving parts (no ZK to manage)             │
│  • Faster controller failover (~ms vs ~seconds)     │
│  • Scales to millions of partitions                 │
│  • Simpler deployment and operations                │
│                                                     │
│  STATUS (2024+):                                    │
│  • KRaft is production-ready since Kafka 3.3        │
│  • ZooKeeper mode deprecated in Kafka 3.5           │
│  • ZooKeeper removal planned for Kafka 4.0          │
│                                                     │
└─────────────────────────────────────────────────────┘
```

> 📘 **Want to go deeper?** See [Appendix A: ZooKeeper Deep Dive](appendix-a-zookeeper-deep-dive.md) for a comprehensive ~2-hour exploration of ZooKeeper internals — znodes, sessions, watches, ZAB consensus, CLI debugging, failure scenarios, and the full KRaft migration story.

---

## 3.6 System Design Thinking 🧠

### Durability Checklist

When designing a Kafka deployment for production, use this checklist:

```
┌──────────────────────────────────────────────────────────────┐
│           DURABILITY CONFIGURATION MATRIX                     │
├──────────────────────────────────────────────────────────────┤
│                                                              │
│  LEVEL 1: "I don't care about some data loss"               │
│  (Logs, metrics, click events)                               │
│  ┌────────────────────────────────────────┐                  │
│  │ acks = 1                               │                  │
│  │ replication.factor = 2                 │                  │
│  │ min.insync.replicas = 1               │                  │
│  │ unclean.leader.election.enable = true │                  │
│  └────────────────────────────────────────┘                  │
│                                                              │
│  LEVEL 2: "Losing data is bad but survivable"               │
│  (Order events, notifications)                               │
│  ┌────────────────────────────────────────┐                  │
│  │ acks = all                             │                  │
│  │ replication.factor = 3                 │                  │
│  │ min.insync.replicas = 2               │                  │
│  │ unclean.leader.election.enable = false│                  │
│  └────────────────────────────────────────┘                  │
│                                                              │
│  LEVEL 3: "Data loss is unacceptable"                        │
│  (Financial transactions, audit trail)                       │
│  ┌────────────────────────────────────────┐                  │
│  │ acks = all                             │                  │
│  │ replication.factor = 3                 │                  │
│  │ min.insync.replicas = 2               │                  │
│  │ unclean.leader.election.enable = false│                  │
│  │ enable.idempotence = true             │                  │
│  │ transactional.id = <unique-id>        │                  │
│  │ flush.messages = 1 (controversial!)   │                  │
│  └────────────────────────────────────────┘                  │
│                                                              │
└──────────────────────────────────────────────────────────────┘
```

### Throughput Estimation

```
BACK-OF-ENVELOPE CALCULATION:

Given:
  • Average message size: 1 KB
  • Required throughput: 100,000 messages/sec
  • Replication factor: 3

Network bandwidth needed:
  Write: 100K × 1KB = 100 MB/s (producer → leader)
  Replication: 100 MB/s × 2 followers = 200 MB/s (internal)
  Read: 100 MB/s × N consumer groups

  Total broker network: ~400+ MB/s (need 1 Gbps+ NICs)

Disk throughput:
  Write: 100 MB/s per broker (sequential)
  → Standard HDD can handle this easily

Partition count:
  If one partition handles ~10 MB/s consumer throughput:
  → 100 MB/s ÷ 10 MB/s = 10 partitions minimum
  → Use 12-15 for headroom

Brokers needed:
  Each broker: ~50-100 MB/s sustained write throughput
  → 100 MB/s ÷ 75 MB/s = 2 brokers minimum
  → 3 brokers for replication factor 3
```

---

## 3.7 What Can Go Wrong in Production? ⚠️

| Problem | Root Cause | Impact | Fix |
|---------|-----------|--------|-----|
| Under-replicated partitions | Slow/dead follower | Data at risk | Check broker health, network, disk I/O |
| Leader skew | Multiple broker restarts | One broker overloaded | Run preferred leader election |
| ISR shrinkage | Followers can't keep up | Reduced durability | Increase `replica.lag.time.max.ms` or fix bottleneck |
| Log segment bloat | Small retention but large segments | Disk full | Decrease `log.segment.bytes` |
| Slow consumers reading from disk | Consumer lag > page cache | High disk I/O, affects all consumers | Add consumers, increase partitions, or optimize processing |
| Unclean leader election data loss | `unclean.leader.election.enable=true` | Permanent message loss | Set to `false` for critical topics |
| ZooKeeper session timeout | GC pause, network issue | Controller election storm | Tune GC, migrate to KRaft |
| Partition count too high | Over-provisioning | Slow rebalances, high metadata overhead | Right-size partitions (don't exceed 4000 per broker) |

---

## 📝 Hands-On Exercise 3: Exploring Internals

### Exercise 3.1: Examine Log Segments on Disk

```bash
# Create a topic
docker exec kafka-broker-1 kafka-topics --create \
  --bootstrap-server localhost:29092 \
  --topic internals-test \
  --partitions 1 \
  --replication-factor 3

# Produce 1000 messages
docker exec kafka-broker-1 bash -c '
  for i in $(seq 1 1000); do
    echo "key-$((i % 10)):message-$i"
  done | kafka-console-producer \
    --bootstrap-server localhost:29092 \
    --topic internals-test \
    --property parse.key=true \
    --property key.separator=:'

# Examine the log directory
docker exec kafka-broker-1 ls -la /var/lib/kafka/data/internals-test-0/

# You should see:
# 00000000000000000000.log         ← The segment file (message data)
# 00000000000000000000.index       ← Offset index
# 00000000000000000000.timeindex   ← Timestamp index
# leader-epoch-checkpoint           ← Leader epoch info
# partition.metadata               ← Partition metadata
```

### Exercise 3.2: Observe Replication

```bash
# Describe topic to see ISR
docker exec kafka-broker-1 kafka-topics --describe \
  --bootstrap-server localhost:29092 \
  --topic internals-test

# Stop a follower broker
docker stop kafka-broker-3

# Check ISR again (Broker 3 should drop out)
docker exec kafka-broker-1 kafka-topics --describe \
  --bootstrap-server localhost:29092 \
  --topic internals-test

# Produce more messages (should still work with 2 ISR members)
docker exec kafka-broker-1 bash -c '
  echo "key-test:message-after-failure" | kafka-console-producer \
    --bootstrap-server localhost:29092 \
    --topic internals-test \
    --property parse.key=true \
    --property key.separator=:'

# Restart the broker
docker start kafka-broker-3

# Wait 30 seconds, then check ISR (Broker 3 should rejoin)
docker exec kafka-broker-1 kafka-topics --describe \
  --bootstrap-server localhost:29092 \
  --topic internals-test
```

### Exercise 3.3: Observe Leader Election

```bash
# Find which broker is the leader for partition 0
docker exec kafka-broker-1 kafka-topics --describe \
  --bootstrap-server localhost:29092 \
  --topic internals-test

# Note the leader broker ID (e.g., Leader: 1)
# Stop that broker
docker stop kafka-broker-1

# From another broker, check the new leader
docker exec kafka-broker-2 kafka-topics --describe \
  --bootstrap-server localhost:29092 \
  --topic internals-test

# The leader should have changed!
# Produce and consume should still work

# Restart the original broker
docker start kafka-broker-1

# Check if preferred leader election restores the original leader
```

### Exercise 3.4: Dump Log Segments

```bash
# Use kafka-dump-log to inspect segment contents
docker exec kafka-broker-1 kafka-dump-log \
  --files /var/lib/kafka/data/internals-test-0/00000000000000000000.log \
  --print-data-log \
  | head -30

# Output shows:
# offset: 0 ... key: key-1 payload: message-1
# offset: 1 ... key: key-2 payload: message-2
# ...
```

---

## 🔨 Mini Project: Fault Tolerance Lab

### Goal

Prove that Kafka survives broker failures without data loss.

### Setup

1. Start 3-broker cluster (already running from docker-compose)
2. Create a topic with `replication.factor=3`, `min.insync.replicas=2`

### Test Plan

```
TEST 1: Single broker failure (should survive)
  1. Start producing messages continuously
  2. Kill one broker (docker stop)
  3. Verify: no messages lost, no producer errors
  4. Restart broker
  5. Verify: ISR fully restored

TEST 2: Two broker failures (writes should be rejected)
  1. Kill two brokers
  2. Verify: producer gets NotEnoughReplicasException
  3. Verify: existing consumed messages are intact
  4. Restart both brokers
  5. Verify: writes resume, no data lost

TEST 3: Leader failover
  1. Identify the leader broker for a partition
  2. Kill that specific broker
  3. Verify: new leader elected
  4. Verify: consumers resume from correct offset
  5. Verify: no duplicate or lost messages

TEST 4: Unclean leader election (demonstrate data loss)
  1. Create a topic with unclean.leader.election.enable=true
  2. Produce messages, let only leader have latest messages
  3. Kill the leader and all in-sync replicas
  4. Observe: out-of-sync replica becomes leader → data loss
```

### Verification Script

```bash
#!/bin/bash
# Produce 10000 messages with sequential IDs
for i in $(seq 1 10000); do
  echo "key-$((i % 100)):msg-$i"
done | docker exec -i kafka-broker-1 kafka-console-producer \
  --bootstrap-server localhost:29092 \
  --topic fault-test \
  --property parse.key=true \
  --property key.separator=:

# Consume all messages and count
docker exec kafka-broker-1 kafka-console-consumer \
  --bootstrap-server localhost:29092 \
  --topic fault-test \
  --from-beginning \
  --timeout-ms 10000 | wc -l

# Should output: 10000
```

---

## ❓ Interview Questions

### Conceptual

1. **Q:** How does Kafka store data on disk? Why is it fast despite being disk-based?
   **A:** Kafka stores data as append-only log segments on disk. It's fast because: (1) Sequential I/O — no random seeks; HDD sequential writes are ~600 MB/s. (2) Zero-copy — data goes from page cache directly to network socket, bypassing JVM. (3) Page cache — OS caches recently written data in memory; consumers reading recent data hit cache, not disk. (4) Batching — amortizes I/O overhead across many messages.

2. **Q:** What is the ISR and why does it matter?
   **A:** ISR (In-Sync Replicas) is the set of replicas that are fully caught up with the leader. It matters because: (1) Only ISR members can become the new leader during failover. (2) With `acks=all`, the producer waits for all ISR members to confirm — this determines durability. (3) If ISR shrinks to just the leader, a leader crash means data loss. Monitoring ISR size is critical for production.

3. **Q:** Explain zero-copy and why Kafka uses it.
   **A:** Normally, serving data from disk involves 4 copies: disk → kernel buffer → user buffer → socket buffer → NIC. Kafka uses the `sendfile()` syscall to go directly from kernel page cache to NIC — 2 copies, no user-space involvement. The JVM never touches the bytes. This dramatically reduces CPU usage and latency for consumer reads.

4. **Q:** What is the high-water mark?
   **A:** The high-water mark (HW) is the offset up to which all ISR replicas have replicated. Consumers can only read up to the HW. This prevents consumers from seeing messages that might be lost if the leader crashes before replication completes. It ensures consumers only see "committed" data.

5. **Q:** What is unclean leader election and when would you enable it?
   **A:** Unclean leader election allows an out-of-sync replica to become leader when no ISR member is available. This causes data loss (messages not yet replicated to that replica are lost permanently) but maintains availability. Enable it for non-critical data (logs, metrics) where availability > consistency. Never enable for financial or transactional data.

### Scenario-Based

6. **Q:** You see "under-replicated partitions" in your monitoring dashboard. What do you do?
   **A:** This means some partition followers haven't caught up to the leader (they fell out of ISR). Steps: (1) Check which brokers are affected. (2) Check broker health: CPU, disk I/O, network, GC pauses. (3) Check `replica.lag.time.max.ms` — maybe it's too tight. (4) Check if a broker is overloaded with too many leader partitions. (5) If a broker is dead, it will rejoin ISR once restarted and caught up. This is a high-priority alert in production.

7. **Q:** Your Kafka cluster handles 500K messages/sec. A consumer group falls behind by 2 hours. What happens to Kafka's performance?
   **A:** When a consumer lags significantly, it reads data that's no longer in the OS page cache (evicted to make room for new data). This causes disk reads, which are slower and compete with producer writes for disk I/O. Impact: (1) The lagging consumer's throughput drops further. (2) Other consumers may also slow down due to disk contention. Fix: Scale the consumer group, optimize consumer processing, or consider a separate read replica.

---

## 📋 Summary

```
┌──────────────────────────────────────────────────────────────┐
│                    MODULE 3 KEY TAKEAWAYS                     │
├──────────────────────────────────────────────────────────────┤
│                                                              │
│  LOG STORAGE:                                                │
│  • Append-only log split into segments                       │
│  • Segments: .log (data) + .index (offset) + .timeindex     │
│  • Only active segment is writable                           │
│  • Sparse index for fast offset lookup                       │
│  • Log compaction keeps latest value per key                 │
│                                                              │
│  REPLICATION:                                                │
│  • Every partition has 1 leader + N followers                │
│  • ISR = replicas caught up with leader                      │
│  • High-water mark = last offset replicated to ALL ISR       │
│  • Consumers only see data up to high-water mark             │
│  • acks=all + min.insync.replicas for durability             │
│                                                              │
│  LEADER ELECTION:                                            │
│  • Controller broker manages elections                       │
│  • Only ISR members can become leader (by default)           │
│  • Unclean election: AP (available, lose data)               │
│  • Clean election only: CP (may be unavailable)              │
│                                                              │
│  HIGH THROUGHPUT:                                            │
│  • Sequential I/O (no random disk seeks)                     │
│  • Zero-copy (sendfile syscall)                              │
│  • Batching (amortize network overhead)                      │
│  • Compression (reduce network/disk)                         │
│  • Page cache (OS-level memory caching)                      │
│  • Partition parallelism (scale linearly)                    │
│                                                              │
│  ZOOKEEPER → KRAFT:                                          │
│  • ZK managed metadata externally (being deprecated)         │
│  • KRaft: built-in Raft consensus, simpler, faster           │
│                                                              │
│  NEXT: Module 4 — Kafka in System Design                     │
└──────────────────────────────────────────────────────────────┘
```

---

**Previous:** [← Module 2: Kafka Fundamentals](module-02-kafka-fundamentals.md)  
**Next:** [Module 4: Kafka in System Design →](module-04-kafka-system-design.md)
