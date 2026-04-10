# Appendix A: Apache ZooKeeper Deep Dive

**Duration:** ~2 hours  
**Related:** Module 3 (Section 3.5)  
**Key Question:** *What is ZooKeeper, why does Kafka depend on it, how does it work internally, and why is it being replaced?*

---

## 🎯 Learning Goals

By the end of this appendix, you will:

1. Understand what ZooKeeper is and why distributed systems need it
2. Know ZooKeeper's internal architecture (znodes, sessions, watches, quorum)
3. Understand exactly how Kafka uses ZooKeeper for coordination
4. Know how to inspect Kafka's ZooKeeper data with CLI tools
5. Understand the ZAB consensus protocol at a conceptual level
6. Know why Kafka is migrating from ZooKeeper to KRaft
7. Be able to plan and reason about a ZooKeeper → KRaft migration

---

## A.1 What Is ZooKeeper? (~20 min)

### The Problem ZooKeeper Solves

**Analogy:** Imagine 50 chefs working in a massive restaurant kitchen with no head chef. Questions arise constantly:
- *"Who's making the soup today?"* (leader election)
- *"Is oven 3 still working?"* (service discovery)
- *"Did the menu change?"* (configuration management)
- *"Has the dessert station been notified about the allergy?"* (notifications)

Without a coordinator, chaos. ZooKeeper is that **head chef** — a centralized coordination service for distributed systems.

### Formal Definition

Apache ZooKeeper is a **distributed, open-source coordination service** for distributed applications. It provides:

1. **Configuration management** — store and distribute config to all nodes
2. **Leader election** — agree on which node is the leader
3. **Service discovery** — track which services are alive
4. **Distributed locking** — coordinate access to shared resources
5. **Group membership** — know which nodes belong to a cluster
6. **Barrier synchronization** — wait until all nodes are ready

### Who Uses ZooKeeper?

```
┌──────────────────────────────────────────────────────────────┐
│          SYSTEMS THAT USE/USED ZOOKEEPER                     │
├──────────────────────────────────────────────────────────────┤
│                                                              │
│  • Apache Kafka (metadata, controller election)              │
│    → Migrating to KRaft (built-in consensus)                 │
│                                                              │
│  • Apache HBase (region server coordination)                 │
│                                                              │
│  • Apache Solr / SolrCloud (shard management)                │
│                                                              │
│  • Apache Hadoop YARN (resource manager HA)                  │
│                                                              │
│  • Apache Storm (cluster coordination)                       │
│                                                              │
│  • Neo4j (causal clustering)                                 │
│                                                              │
│  • ClickHouse (replica coordination)                         │
│                                                              │
│  WHY SO POPULAR?                                             │
│  Coordination in distributed systems is HARD.                │
│  ZooKeeper solved it once, so others reuse it rather         │
│  than reinventing consensus from scratch.                    │
│                                                              │
└──────────────────────────────────────────────────────────────┘
```

---

## A.2 ZooKeeper Architecture (~25 min)

### The ZooKeeper Ensemble

ZooKeeper runs as a **cluster of servers** called an **ensemble**. An odd number of servers is required for quorum.

```
┌──────────────────────────────────────────────────────────────┐
│              ZOOKEEPER ENSEMBLE                               │
├──────────────────────────────────────────────────────────────┤
│                                                              │
│  Typical production setup: 3 or 5 nodes                      │
│                                                              │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐       │
│  │ ZK Server 1  │  │ ZK Server 2  │  │ ZK Server 3  │       │
│  │   (LEADER)   │  │  (FOLLOWER)  │  │  (FOLLOWER)  │       │
│  │              │  │              │  │              │       │
│  │ Votes: ✓     │  │ Votes: ✓     │  │ Votes: ✓     │       │
│  └──────┬───────┘  └──────┬───────┘  └──────┬───────┘       │
│         │                 │                 │                │
│         └────────────┬────┘─────────────────┘                │
│                      │                                       │
│              QUORUM = Majority                               │
│              3 nodes → need 2 to agree                       │
│              5 nodes → need 3 to agree                       │
│                                                              │
│  WHY ODD NUMBERS?                                            │
│  3 nodes: tolerate 1 failure (quorum = 2)                    │
│  4 nodes: tolerate 1 failure (quorum = 3) ← same as 3!      │
│  5 nodes: tolerate 2 failures (quorum = 3)                   │
│  6 nodes: tolerate 2 failures (quorum = 4) ← same as 5!     │
│                                                              │
│  Even numbers waste a server with no fault tolerance gain.   │
│                                                              │
│  ROLES:                                                      │
│  LEADER:   Handles all write requests. Only ONE leader.      │
│  FOLLOWER: Replicates from leader. Handles read requests.    │
│            Participates in leader election votes.            │
│  OBSERVER: (optional) Read-only replicas. No voting rights.  │
│            Used to scale reads without affecting elections.   │
│                                                              │
└──────────────────────────────────────────────────────────────┘
```

### Read and Write Paths

```
WRITE PATH (all writes go through the Leader):

  Client ──► Any ZK Server
                │
                │ (if follower, forwards to leader)
                ▼
           ┌──────────┐
           │  LEADER   │
           │           │
           │ 1. Create │
           │   proposal│
           └─────┬─────┘
                 │
        ┌────────┼────────┐
        ▼        ▼        ▼
   ┌─────────┐┌─────────┐┌─────────┐
   │Follower1││Follower2││ Leader  │
   │         ││         ││         │
   │ 2. ACK  ││ 2. ACK  ││ 2. ACK  │
   └────┬────┘└────┬────┘└────┬────┘
        │          │          │
        └──────────┼──────────┘
                   │
           3. Majority ACK'd?
              (quorum reached)
                   │
                   ▼ YES
           4. COMMIT to all
           5. Return success to client

  WRITES ARE LINEARIZABLE:
  Every write is ordered and seen by all nodes in the same order.
  This is why ZooKeeper is a CP system (Consistent + Partition-tolerant).


READ PATH (reads can go to ANY server):

  Client ──► Any ZK Server ──► Return local data

  READS ARE FAST but may be STALE:
  A follower might not have received the latest write yet.
  For strong consistency, clients can call sync() before read.

  Trade-off:
  • Fast reads (local) but potentially stale
  • Use sync() for guaranteed fresh reads (slower)
```

### ZooKeeper Data Model — ZNodes

ZooKeeper stores data in a **hierarchical namespace** (like a file system), but each node is called a **znode**.

```
THE ZNODE TREE:

  /                                    ← Root znode
  ├── /kafka                           ← Kafka's root
  │   ├── /brokers
  │   │   ├── /ids
  │   │   │   ├── /0                   ← Broker 0 registration
  │   │   │   ├── /1                   ← Broker 1 registration
  │   │   │   └── /2                   ← Broker 2 registration
  │   │   └── /topics
  │   │       ├── /order-events        ← Topic metadata
  │   │       │   └── /partitions
  │   │       │       ├── /0           ← Partition 0 info (leader, ISR)
  │   │       │       ├── /1
  │   │       │       └── /2
  │   │       └── /payment-events
  │   ├── /controller                  ← Current controller broker ID
  │   ├── /controller_epoch            ← Controller generation number
  │   ├── /admin
  │   │   └── /delete_topics           ← Topics marked for deletion
  │   ├── /isr_change_notification     ← ISR change alerts
  │   ├── /config
  │   │   ├── /topics                  ← Per-topic config overrides
  │   │   ├── /clients                 ← Client quotas
  │   │   └── /brokers                 ← Per-broker config overrides
  │   └── /cluster
  │       └── /id                      ← Unique cluster ID
  └── /zookeeper                       ← ZK internal data
      └── /quota
```

### Types of ZNodes

```
┌──────────────────────────────────────────────────────────────┐
│                  ZNODE TYPES                                  │
├──────────────────────────────────────────────────────────────┤
│                                                              │
│  1. PERSISTENT ZNODE                                         │
│     • Exists until explicitly deleted                        │
│     • Survives client disconnects and server restarts        │
│     • Kafka example: /brokers/topics/order-events            │
│       → Topic metadata persists even if creator disconnects  │
│                                                              │
│  2. EPHEMERAL ZNODE                                          │
│     • Automatically deleted when the creating client's       │
│       SESSION expires (disconnect + timeout)                 │
│     • Cannot have children                                   │
│     • Kafka example: /brokers/ids/0                          │
│       → When Broker 0 dies, its registration disappears      │
│       → This is how Kafka detects broker failures!           │
│                                                              │
│  3. PERSISTENT SEQUENTIAL ZNODE                              │
│     • Persistent + auto-incrementing suffix                  │
│     • Created as: /path/prefix-0000000001                    │
│     • Used for: distributed queues, barriers                 │
│                                                              │
│  4. EPHEMERAL SEQUENTIAL ZNODE                               │
│     • Ephemeral + auto-incrementing suffix                   │
│     • Used for: leader election, distributed locking         │
│     • Kafka example: controller election                     │
│       → Each broker creates /controller-0000000001, etc.     │
│       → Lowest sequence number wins = becomes controller     │
│                                                              │
│  EACH ZNODE STORES:                                          │
│  • Data (byte array, max 1MB — typically a few KB)           │
│  • Version number (incremented on each update)               │
│  • ACL (access control list)                                 │
│  • Timestamps (ctime, mtime)                                 │
│  • Children list                                             │
│  • Stat structure (metadata about the znode)                 │
│                                                              │
└──────────────────────────────────────────────────────────────┘
```

---

## A.3 ZooKeeper Sessions and Watches (~20 min)

### Sessions

```
┌──────────────────────────────────────────────────────────────┐
│                  ZOOKEEPER SESSIONS                           │
├──────────────────────────────────────────────────────────────┤
│                                                              │
│  When a client (e.g., Kafka broker) connects to ZooKeeper:   │
│                                                              │
│  1. Client connects to any ZK server                         │
│  2. ZK assigns a SESSION ID + negotiates a SESSION TIMEOUT   │
│  3. Client sends periodic HEARTBEATS to keep session alive   │
│  4. If no heartbeat within timeout → SESSION EXPIRES          │
│     → All ephemeral znodes created by this client are DELETED│
│                                                              │
│  LIFECYCLE:                                                  │
│                                                              │
│  Client ──[connect]──► ZK Server                             │
│         Session ID = 0x18f3a7b2c4d00001                      │
│         Timeout = 30 seconds                                 │
│                                                              │
│  Client ──[heartbeat]──► ZK Server  (every ~10 sec)          │
│  Client ──[heartbeat]──► ZK Server                           │
│  Client ──[heartbeat]──► ZK Server                           │
│                                                              │
│  Client ✗ CRASH                                              │
│         ... 30 seconds pass ...                              │
│  ZK Server: "Session 0x18f3a7b2c4d00001 expired"            │
│  → Delete all ephemeral znodes from this session             │
│  → Trigger watches on those znodes                           │
│                                                              │
│  RECONNECTION:                                               │
│  If client reconnects BEFORE timeout:                        │
│  → Session continues with same ID                            │
│  → Ephemeral znodes preserved                                │
│  → This is why Kafka brokers can briefly disconnect           │
│    without being marked as dead                              │
│                                                              │
│  KAFKA's DEFAULT SESSION TIMEOUT:                            │
│  zookeeper.session.timeout.ms = 18000 (18 seconds)           │
│                                                              │
└──────────────────────────────────────────────────────────────┘
```

### Watches — ZooKeeper's Event System

```
┌──────────────────────────────────────────────────────────────┐
│                  ZOOKEEPER WATCHES                            │
├──────────────────────────────────────────────────────────────┤
│                                                              │
│  A Watch is a one-time notification trigger.                 │
│  Client says: "Tell me when this znode changes."             │
│                                                              │
│  EXAMPLE: Kafka controller watching /brokers/ids             │
│                                                              │
│  Step 1: Controller sets a WATCH on /brokers/ids children    │
│                                                              │
│  Step 2: Broker 2 crashes                                    │
│          → Session expires → /brokers/ids/2 deleted          │
│                                                              │
│  Step 3: ZooKeeper sends a WATCH EVENT to controller:        │
│          "NodeChildrenChanged: /brokers/ids"                 │
│                                                              │
│  Step 4: Controller reacts:                                  │
│          "Broker 2 is gone! Reassign its partitions."        │
│          Controller re-sets the watch (watches are one-time!)│
│                                                              │
│  TYPES OF WATCHES:                                           │
│  ┌───────────────────────┬──────────────────────────────┐    │
│  │ Watch Type            │ Triggered By                 │    │
│  ├───────────────────────┼──────────────────────────────┤    │
│  │ getData() watch       │ Data changed, znode deleted  │    │
│  │ exists() watch        │ Znode created, deleted,      │    │
│  │                       │ data changed                 │    │
│  │ getChildren() watch   │ Child added/removed          │    │
│  └───────────────────────┴──────────────────────────────┘    │
│                                                              │
│  IMPORTANT PROPERTIES:                                       │
│  • ONE-TIME: Watch fires once, then removed.                 │
│    Client must re-register to keep watching.                 │
│  • ORDERED: Watch events delivered in same order as changes  │
│  • SESSION-BOUND: Watch is lost if session expires           │
│                                                              │
│  Kafka's use of watches is WHY broker failures are detected  │
│  within seconds — it's push-based, not polling.              │
│                                                              │
└──────────────────────────────────────────────────────────────┘
```

---

## A.4 How Kafka Uses ZooKeeper — In Detail (~25 min)

### 1. Broker Registration

```
WHEN A KAFKA BROKER STARTS:

  Broker 1 ──► ZooKeeper: "Create EPHEMERAL /brokers/ids/1"
               Data: {
                 "host": "broker1.kafka.internal",
                 "port": 9092,
                 "jmx_port": 9999,
                 "timestamp": "1705123456789",
                 "endpoints": ["PLAINTEXT://broker1:9092"],
                 "version": 5
               }

  ZooKeeper stores this. If Broker 1 crashes:
  → Session expires → /brokers/ids/1 is DELETED (ephemeral!)
  → Controller's watch fires → controller knows Broker 1 is dead

  This is the PRIMARY mechanism for failure detection in Kafka.
```

### 2. Controller Election

```
CONTROLLER ELECTION (who is the "master" broker?):

  When a Kafka cluster starts, ALL brokers race to create:
  /controller (EPHEMERAL znode)

  Broker 1 ──► create(/controller, "1") ──► SUCCESS! I'm the controller
  Broker 2 ──► create(/controller, "2") ──► FAIL! Node already exists
  Broker 3 ──► create(/controller, "3") ──► FAIL! Node already exists

  Broker 2 and 3 set a WATCH on /controller:
  "Tell me if the controller znode is deleted"

  IF Broker 1 (controller) crashes:
  → Session expires → /controller is deleted (ephemeral)
  → Watch fires on Broker 2 and Broker 3
  → Both race to create /controller again
  → Whoever wins becomes the new controller

  The /controller_epoch znode tracks the generation number
  to prevent "zombie controllers" (old controller that was
  partitioned but comes back thinking it's still controller).

  CONTROLLER RESPONSIBILITIES:
  • Detect broker failures (watches on /brokers/ids)
  • Reassign partition leaders when brokers die
  • Manage topic creation/deletion
  • Trigger partition reassignment
  • Maintain ISR lists
```

### 3. Topic and Partition Metadata

```
WHEN YOU CREATE A TOPIC:

  kafka-topics --create --topic order-events --partitions 3 --replication-factor 3

  ZooKeeper stores:

  /brokers/topics/order-events
    Data: {
      "version": 2,
      "partitions": {
        "0": [1, 2, 3],    ← Partition 0: replicas on brokers 1,2,3
        "1": [2, 3, 1],    ← Partition 1: replicas on brokers 2,3,1
        "2": [3, 1, 2]     ← Partition 2: replicas on brokers 3,1,2
      }
    }

  /brokers/topics/order-events/partitions/0/state
    Data: {
      "controller_epoch": 5,
      "leader": 1,           ← Broker 1 is the leader for P0
      "version": 1,
      "leader_epoch": 3,
      "isr": [1, 2, 3]      ← All 3 replicas are in-sync
    }

  When leader changes (e.g., Broker 1 dies):
  Controller updates /partitions/0/state:
    "leader": 2,             ← Broker 2 promoted to leader
    "isr": [2, 3]            ← Broker 1 removed from ISR
```

### 4. Topic Configuration Overrides

```
WHEN YOU CHANGE A TOPIC CONFIG:

  kafka-configs --alter --topic order-events \
    --add-config retention.ms=604800000

  ZooKeeper stores:

  /config/topics/order-events
    Data: {
      "version": 1,
      "config": {
        "retention.ms": "604800000"
      }
    }

  The controller sets a watch on /config/topics.
  When a config changes, the watch fires, and the controller
  propagates the new config to the relevant brokers.
```

### 5. Consumer Offsets (Legacy — Pre-Kafka 0.9)

```
┌──────────────────────────────────────────────────────────────┐
│  HISTORICAL: Consumer offsets in ZooKeeper (OLD WAY)         │
├──────────────────────────────────────────────────────────────┤
│                                                              │
│  BEFORE Kafka 0.9:                                           │
│  Consumer offsets were stored IN ZooKeeper:                   │
│  /consumers/{group}/offsets/{topic}/{partition}               │
│                                                              │
│  PROBLEM:                                                    │
│  Every consumer commit = ZooKeeper write                     │
│  High-throughput consumers → millions of writes/sec → ZK     │
│  couldn't handle it (ZK is optimized for reads, not writes)  │
│                                                              │
│  AFTER Kafka 0.9:                                            │
│  Offsets stored in special Kafka topic: __consumer_offsets    │
│  (50 partitions by default)                                  │
│  → Much higher write throughput                              │
│  → ZooKeeper load reduced significantly                      │
│                                                              │
│  This was the FIRST step in reducing Kafka's ZK dependency.  │
│                                                              │
└──────────────────────────────────────────────────────────────┘
```

### Complete Map: What Kafka Stores in ZooKeeper

```
┌──────────────────────────────────────────────────────────────┐
│     COMPLETE KAFKA ZOOKEEPER DATA MAP                        │
├──────────────────┬───────────────────────────────────────────┤
│ ZK Path          │ Purpose                                   │
├──────────────────┼───────────────────────────────────────────┤
│ /brokers/ids/N   │ Broker N registration (EPHEMERAL)         │
│ /brokers/topics  │ Topic → partition → replica assignments   │
│ /brokers/topics  │                                           │
│   /T/partitions  │                                           │
│   /P/state       │ Leader, ISR, epoch for each partition     │
│ /controller      │ Current controller broker ID (EPHEMERAL)  │
│ /controller_epoch│ Controller generation (prevents zombies)  │
│ /admin/delete_   │                                           │
│   topics         │ Topics queued for deletion                │
│ /isr_change_     │                                           │
│   notification   │ Signals ISR changes to controller         │
│ /config/topics   │ Per-topic config overrides                │
│ /config/clients  │ Client quotas (produce/consume rates)     │
│ /config/brokers  │ Per-broker config overrides               │
│ /cluster/id      │ Unique cluster identifier                 │
│ /log_dir_event_  │                                           │
│   notification   │ Log directory failure notifications       │
└──────────────────┴───────────────────────────────────────────┘
```

---

## A.5 ZAB Protocol — ZooKeeper's Consensus (~15 min)

### What Is ZAB?

ZAB (ZooKeeper Atomic Broadcast) is the consensus protocol that ZooKeeper uses to keep all servers in sync. It's similar to Paxos and Raft but tailored for ZooKeeper's primary-backup model.

```
┌──────────────────────────────────────────────────────────────┐
│               ZAB PROTOCOL OVERVIEW                          │
├──────────────────────────────────────────────────────────────┤
│                                                              │
│  ZAB has TWO phases:                                         │
│                                                              │
│  PHASE 1: LEADER ELECTION                                    │
│  • When cluster starts or leader fails                       │
│  • All servers vote for a leader                             │
│  • Server with the most up-to-date transaction log wins      │
│  • Requires QUORUM (majority) agreement                      │
│                                                              │
│  PHASE 2: ATOMIC BROADCAST (normal operation)                │
│  • Leader receives all write requests                        │
│  • Leader proposes transaction to all followers               │
│  • Followers ACK the proposal                                │
│  • Once QUORUM ACKs → Leader sends COMMIT                    │
│  • All servers apply the transaction                         │
│                                                              │
│  WRITE FLOW IN DETAIL:                                       │
│                                                              │
│  Client ──► Leader: "Set /kafka/controller = 1"              │
│                                                              │
│  Leader creates PROPOSAL:                                    │
│    zxid = 0x100000003  (epoch:counter)                       │
│    type = SET_DATA                                           │
│    path = /kafka/controller                                  │
│    data = "1"                                                │
│                                                              │
│  Leader ──► Follower A: PROPOSAL(zxid=0x100000003)           │
│  Leader ──► Follower B: PROPOSAL(zxid=0x100000003)           │
│                                                              │
│  Follower A ──► Leader: ACK                                  │
│  Follower B ──► Leader: ACK                                  │
│                                                              │
│  Leader: "2 ACKs + myself = 3/3 = quorum!"                   │
│                                                              │
│  Leader ──► Follower A: COMMIT(zxid=0x100000003)             │
│  Leader ──► Follower B: COMMIT(zxid=0x100000003)             │
│                                                              │
│  All apply → Client gets SUCCESS                             │
│                                                              │
│  THE ZXID (Transaction ID):                                  │
│  Format: [epoch (32 bits)][counter (32 bits)]                │
│  • Epoch: increments with each new leader election           │
│  • Counter: increments with each transaction                 │
│  • Higher zxid = more recent state                           │
│  • Used to determine who becomes leader (highest zxid wins)  │
│                                                              │
└──────────────────────────────────────────────────────────────┘
```

### ZAB vs Raft vs Paxos

```
┌──────────────────┬──────────────┬──────────────┬──────────────┐
│                  │ ZAB          │ Raft         │ Paxos        │
├──────────────────┼──────────────┼──────────────┼──────────────┤
│ Used by          │ ZooKeeper    │ etcd, KRaft, │ Chubby       │
│                  │              │ CockroachDB  │ (Google)     │
│ Leader election  │ Highest zxid │ Random timer │ Proposer     │
│ Ordering         │ Total order  │ Log index    │ Ballot number│
│ Complexity       │ Medium       │ Simple       │ Complex      │
│ Understandability│ Medium       │ High         │ Low          │
│ Recovery         │ Snap + txn   │ Snap + log   │ Varies       │
│                  │ log replay   │ replay       │              │
└──────────────────┴──────────────┴──────────────┴──────────────┘

All three guarantee the same thing:
  If a majority of nodes agree on a value, that value is COMMITTED
  and will never be lost, even if some nodes crash.
```

---

## A.6 Exploring ZooKeeper with CLI Tools (~15 min)

### Connecting to ZooKeeper Shell

```bash
# Connect to ZooKeeper (via Docker)
docker exec -it zookeeper kafka-zookeeper-shell localhost:2181

# Or with standalone ZooKeeper:
bin/zkCli.sh -server localhost:2181
```

### Essential ZooKeeper CLI Commands

```bash
# ═══════════════════════════════════════════════════
# BROWSE THE ZNODE TREE
# ═══════════════════════════════════════════════════

# List root znodes
ls /

# List Kafka's znodes
ls /kafka

# List registered brokers
ls /brokers/ids
# Output: [0, 1, 2]

# List all topics
ls /brokers/topics
# Output: [order-events, payment-events, __consumer_offsets]

# ═══════════════════════════════════════════════════
# READ ZNODE DATA
# ═══════════════════════════════════════════════════

# Read broker 0 registration
get /brokers/ids/0
# Output: {"listener_security_protocol_map":{"PLAINTEXT":"PLAINTEXT"},
#   "endpoints":["PLAINTEXT://broker1:29092"],"host":"broker1",
#   "port":29092,"timestamp":"1705123456789"}

# Read current controller
get /controller
# Output: {"version":1,"brokerid":0,"timestamp":"1705123456000"}

# Read topic partition state
get /brokers/topics/order-events/partitions/0/state
# Output: {"controller_epoch":1,"leader":1,"version":1,
#   "leader_epoch":0,"isr":[1,2,3]}

# Read topic config overrides
get /config/topics/order-events

# Read cluster ID
get /cluster/id

# ═══════════════════════════════════════════════════
# INSPECT ZNODE METADATA
# ═══════════════════════════════════════════════════

# Stat shows metadata about a znode
stat /brokers/ids/0
# Output:
#   cZxid = 0x100000005        ← Created at this transaction
#   ctime = Thu Jan 11 10:30:00 UTC 2025
#   mZxid = 0x100000005        ← Last modified at this transaction
#   mtime = Thu Jan 11 10:30:00 UTC 2025
#   pZxid = 0x100000005
#   cversion = 0
#   dataVersion = 0
#   aclVersion = 0
#   ephemeralOwner = 0x18f3a7b2c4d00001  ← Session ID (ephemeral!)
#   dataLength = 231
#   numChildren = 0

# If ephemeralOwner = 0x0 → Persistent znode
# If ephemeralOwner ≠ 0x0 → Ephemeral znode (belongs to that session)

# ═══════════════════════════════════════════════════
# WATCH OPERATIONS (for debugging)
# ═══════════════════════════════════════════════════

# Set a watch on broker list (see real-time changes)
ls -w /brokers/ids

# Now kill a broker in another terminal → you'll see:
# WATCHER::
# WatchedEvent state:SyncConnected type:NodeChildrenChanged path:/brokers/ids

# Set a watch on controller
get -w /controller

# ═══════════════════════════════════════════════════
# FOUR-LETTER COMMANDS (ZK server health)
# ═══════════════════════════════════════════════════

# From outside ZK shell:

# Server status
echo ruok | nc localhost 2181
# Output: imok

# Server stats
echo stat | nc localhost 2181
# Shows: connections, latency, mode (leader/follower)

# Configuration
echo conf | nc localhost 2181

# Monitor
echo mntr | nc localhost 2181
# Shows: zk_avg_latency, zk_max_latency, zk_packets_received, etc.
```

---

## A.7 ZooKeeper Failure Scenarios (~15 min)

### What Happens When ZooKeeper Nodes Fail?

```
SCENARIO 1: One ZK follower dies (3-node ensemble)
  Remaining: Leader + 1 Follower = 2/3 = QUORUM ✓
  Impact: NONE. Writes and reads continue.
  Kafka: Doesn't notice. Everything works.

SCENARIO 2: One ZK follower + one ZK leader die (3-node ensemble)
  Remaining: 1 Follower = 1/3 = NO QUORUM ✗
  Impact: ZooKeeper is DOWN. No reads or writes.
  Kafka impact:
    • Existing consumers and producers CONTINUE WORKING
      (they're connected to Kafka brokers, not directly to ZK)
    • BUT: No new topics, no partition reassignment,
      no controller election, no broker registration
    • If a Kafka broker dies now → no failover can happen!

SCENARIO 3: ZK leader dies (but followers survive)
  Remaining: 2 Followers = 2/3 = QUORUM ✓
  Impact: Brief pause (seconds) while new ZK leader is elected.
  Kafka: Brief metadata update delay. Usually unnoticeable.

SCENARIO 4: Network partition splits ZK 2+1
  Majority side (2 nodes): Continues working, elects leader
  Minority side (1 node): Stops accepting requests
  Kafka brokers on minority side: Session expires → marked as dead
  This is CORRECT behavior: prevents split-brain!
```

### ZooKeeper Session Timeout Impact on Kafka

```
┌──────────────────────────────────────────────────────────────┐
│  ZK SESSION TIMEOUT AND KAFKA FAILURE DETECTION              │
├──────────────────────────────────────────────────────────────┤
│                                                              │
│  zookeeper.session.timeout.ms = 18000 (default 18 seconds)   │
│                                                              │
│  TRADE-OFF:                                                  │
│                                                              │
│  SHORTER TIMEOUT (e.g., 6 seconds):                          │
│  ✓ Faster failure detection (dead broker detected in ~6s)    │
│  ✗ False positives: GC pause, network blip → broker marked   │
│    dead → unnecessary partition reassignment → disruption     │
│                                                              │
│  LONGER TIMEOUT (e.g., 30 seconds):                          │
│  ✓ Tolerates brief GC pauses and network issues              │
│  ✗ Slow failure detection (dead broker not detected for 30s) │
│  ✗ During that 30s, partitions led by dead broker are stuck  │
│                                                              │
│  RECOMMENDATION:                                             │
│  • Production: 18s (default) is a good balance               │
│  • High-availability critical: 12s with tuned GC             │
│  • Unreliable network: 30s to avoid false positives          │
│                                                              │
└──────────────────────────────────────────────────────────────┘
```

---

## A.8 Why Kafka Is Replacing ZooKeeper with KRaft (~15 min)

### Problems with ZooKeeper Dependency

```
┌──────────────────────────────────────────────────────────────┐
│  WHY REMOVE ZOOKEEPER?                                       │
├──────────────────────────────────────────────────────────────┤
│                                                              │
│  PROBLEM 1: OPERATIONAL COMPLEXITY                           │
│  • Must deploy and manage TWO distributed systems            │
│  • ZK has its own configuration, monitoring, upgrades        │
│  • Different scaling characteristics                         │
│  • Double the infrastructure (3 ZK + 3 Kafka = 6 servers)   │
│                                                              │
│  PROBLEM 2: METADATA BOTTLENECK                              │
│  • All metadata updates go through ZooKeeper                 │
│  • With thousands of partitions, metadata writes slow down   │
│  • ZK becomes the bottleneck, limiting cluster size          │
│  • Practical limit: ~200,000 partitions per cluster with ZK  │
│                                                              │
│  PROBLEM 3: CONTROLLER FAILOVER SPEED                        │
│  • When controller dies, new controller must load ALL         │
│    metadata from ZooKeeper                                   │
│  • With 100K+ partitions, this takes minutes                 │
│  • During failover, no partition leadership changes          │
│                                                              │
│  PROBLEM 4: SPLIT-BRAIN RISK                                │
│  • ZK session timeout can cause false positives              │
│  • Old controller may not know it's been replaced            │
│  • Controller epoch helps, but adds complexity               │
│                                                              │
│  PROBLEM 5: SECURITY                                         │
│  • Must secure both ZK and Kafka separately                  │
│  • ZK ACL model differs from Kafka's authorization model     │
│  • Two attack surfaces instead of one                        │
│                                                              │
└──────────────────────────────────────────────────────────────┘
```

### KRaft: The Replacement

```
┌──────────────────────────────────────────────────────────────┐
│  KRAFT MODE — KAFKA WITHOUT ZOOKEEPER                        │
├──────────────────────────────────────────────────────────────┤
│                                                              │
│  KRaft = Kafka Raft                                          │
│  Uses the Raft consensus protocol built INTO Kafka.          │
│                                                              │
│  BEFORE (ZooKeeper):              AFTER (KRaft):             │
│  ┌────────┐  ┌────────────┐       ┌────────────────────┐    │
│  │  ZK 1  │  │ Broker 1   │       │ Broker 1           │    │
│  │  ZK 2  │  │ Broker 2   │       │ (controller + data)│    │
│  │  ZK 3  │  │ Broker 3   │       │ Broker 2           │    │
│  └────────┘  └────────────┘       │ (controller + data)│    │
│  6 servers    Metadata in ZK      │ Broker 3           │    │
│                                   │ (controller + data)│    │
│                                   └────────────────────┘    │
│                                   3 servers                  │
│                                   Metadata IN Kafka itself   │
│                                                              │
│  HOW IT WORKS:                                               │
│  • Some brokers are designated as "controllers"              │
│  • Controllers form a Raft quorum among themselves           │
│  • One controller is the ACTIVE controller (Raft leader)     │
│  • Metadata stored in an internal topic: __cluster_metadata  │
│  • Raft consensus ensures metadata replication               │
│  • Non-controller brokers fetch metadata from active ctrl    │
│                                                              │
│  BENEFITS:                                                   │
│  • Simpler deployment (no ZK to manage)                      │
│  • Faster controller failover (seconds, not minutes)         │
│  • Scales to millions of partitions                          │
│  • Single security model                                     │
│  • Fewer moving parts = fewer things to break                │
│                                                              │
│  TIMELINE:                                                   │
│  Kafka 2.8  (2021): KRaft early access (experimental)        │
│  Kafka 3.3  (2022): KRaft production-ready                   │
│  Kafka 3.5  (2023): ZooKeeper mode deprecated                │
│  Kafka 4.0  (2024): ZooKeeper support removed                │
│                                                              │
└──────────────────────────────────────────────────────────────┘
```

### KRaft Controller Failover vs ZooKeeper

```
ZOOKEEPER MODE — Controller Failover:

  1. Controller broker dies
  2. ZK detects session expiry (~18 seconds)
  3. Other brokers race to create /controller znode
  4. New controller LOADS ALL METADATA from ZooKeeper
     → 10,000 partitions: ~5 seconds
     → 100,000 partitions: ~30 seconds
     → 500,000 partitions: ~2-5 minutes!
  5. Controller ready to serve

  Total downtime: 18s (detection) + loading time = 20s to minutes


KRAFT MODE — Controller Failover:

  1. Active controller dies
  2. Raft detects via missed heartbeats (~5-10 seconds)
  3. Remaining controllers run Raft election
  4. New active controller ALREADY HAS the metadata
     (it was being replicated via Raft in real-time!)
  5. Controller ready IMMEDIATELY after election

  Total downtime: 5-10 seconds regardless of partition count!

  This is the BIGGEST win of KRaft.
```

---

## A.9 ZooKeeper Configuration for Kafka (~10 min)

### ZooKeeper Server Configuration (zoo.cfg)

```properties
# zoo.cfg — ZooKeeper server configuration

# Basic settings
tickTime=2000                     # Base time unit in milliseconds
                                  # Heartbeat interval = tickTime
                                  # Session timeout = min 2*tickTime, max 20*tickTime

initLimit=10                      # Ticks for followers to connect to leader
                                  # (10 * 2000ms = 20 seconds)

syncLimit=5                       # Ticks for follower to sync with leader
                                  # If follower falls behind by 5 ticks → disconnected

# Data directories
dataDir=/var/lib/zookeeper/data   # Where snapshots are stored
dataLogDir=/var/lib/zookeeper/log # Where transaction logs are stored
                                  # IMPORTANT: Put this on a FAST disk (SSD)
                                  # Separate from dataDir for performance

# Client port
clientPort=2181

# Ensemble configuration (3-node cluster)
server.1=zk1.example.com:2888:3888
server.2=zk2.example.com:2888:3888
server.3=zk3.example.com:2888:3888
# Format: server.{myid}={host}:{follower-port}:{election-port}

# Maintenance
autopurge.snapRetainCount=3       # Keep last 3 snapshots
autopurge.purgeInterval=24        # Purge every 24 hours
maxClientCnxns=60                 # Max connections per client IP

# Performance tuning
maxSessionTimeout=40000           # Max session timeout (40s)
preAllocSize=65536                # Pre-allocate 64MB for transaction logs
```

### Kafka Broker ZooKeeper Configuration

```properties
# server.properties — Kafka broker's ZK connection settings

# ZooKeeper connection string (comma-separated for ensemble)
zookeeper.connect=zk1:2181,zk2:2181,zk3:2181/kafka
#                                                 ^^^^
#                        chroot path: isolates Kafka's znodes under /kafka
#                        Allows multiple Kafka clusters to share one ZK ensemble

# Session timeout
zookeeper.session.timeout.ms=18000

# Connection timeout
zookeeper.connection.timeout.ms=18000

# Max in-flight requests to ZK
zookeeper.max.in.flight.requests=10
```

---

## A.10 What Can Go Wrong in Production? ⚠️

| Problem | Root Cause | Impact | Fix |
|---------|-----------|--------|-----|
| ZK quorum lost | 2 of 3 ZK nodes down | No metadata changes, no failover | Run 5 nodes for 2-failure tolerance |
| ZK disk full | Transaction logs not purged | ZK crashes | Enable `autopurge`, monitor disk |
| Long GC pauses on ZK | Too much heap, default GC | Session expiry → false broker failures | Tune GC, use 4GB heap max |
| Slow ZK writes | dataLogDir on slow disk | Kafka metadata updates delayed | Use SSD for transaction log |
| ZK session timeout storm | Network glitch | All brokers disconnect → mass rebalance | Tune `session.timeout.ms`, fix network |
| ZK data corruption | Disk failure | Cluster metadata lost | Run ensemble on different physical hosts |
| Too many ZK connections | Many Kafka clusters on same ZK | ZK overloaded | Use chroot paths, separate ensembles |
| Split-brain controller | ZK partition + slow session timeout | Two controllers issue conflicting commands | Controller epoch prevents, but upgrade to KRaft |

---

## ❓ Interview Questions

1. **Q:** What is ZooKeeper and why does Kafka use it?
   **A:** ZooKeeper is a distributed coordination service that provides leader election, configuration management, and service discovery. Kafka uses ZooKeeper to: (1) track which brokers are alive (ephemeral znodes), (2) elect the controller broker, (3) store topic/partition metadata (leader, ISR, replicas), and (4) store topic configuration overrides. ZooKeeper's watch mechanism enables real-time failure detection — when a broker crashes, its ephemeral znode is deleted, firing a watch that triggers partition reassignment.

2. **Q:** What is an ephemeral znode and how does Kafka use it?
   **A:** An ephemeral znode is automatically deleted when the creating client's session expires. Kafka brokers create ephemeral znodes at `/brokers/ids/{broker-id}` when they start. If a broker crashes, its ZooKeeper session expires (after `session.timeout.ms`), and the ephemeral znode is deleted. The controller has a watch on `/brokers/ids` — when the znode is deleted, the watch fires, and the controller knows to reassign that broker's partition leaderships.

3. **Q:** How does Kafka controller election work with ZooKeeper?
   **A:** When a Kafka cluster starts, all brokers race to create an ephemeral znode at `/controller`. ZooKeeper's atomic create operation ensures only one broker succeeds — that broker becomes the controller. Other brokers set a watch on `/controller`. If the controller dies, its ephemeral znode is deleted, the watch fires, and all remaining brokers race to create `/controller` again. A `controller_epoch` counter prevents zombie controllers from issuing stale commands.

4. **Q:** Why is Kafka replacing ZooKeeper with KRaft?
   **A:** Five reasons: (1) Operational complexity — ZK is a separate distributed system to deploy, configure, monitor, and upgrade. (2) Metadata bottleneck — ZK struggles with 200K+ partitions. (3) Slow controller failover — new controller must load all metadata from ZK, taking minutes for large clusters. (4) Different scaling profile — ZK doesn't scale the same way as Kafka. (5) Security complexity — two separate security models. KRaft solves all of these by using a built-in Raft consensus protocol, storing metadata in an internal Kafka topic, and achieving instant controller failover.

5. **Q:** What happens to Kafka if ZooKeeper goes down entirely?
   **A:** Existing producers and consumers continue working because they connect to Kafka brokers, not ZooKeeper directly. However, no administrative operations are possible: no new topics, no partition reassignment, no controller election. If a Kafka broker dies while ZK is down, its partitions cannot fail over to a new leader — those partitions become unavailable until ZK recovers. This is one of the key motivations for KRaft — removing this external dependency.

---

## 📋 Summary

```
┌──────────────────────────────────────────────────────────────┐
│               ZOOKEEPER KEY TAKEAWAYS                        │
├──────────────────────────────────────────────────────────────┤
│                                                              │
│  WHAT:                                                       │
│  Distributed coordination service (leader election,          │
│  config management, service discovery, failure detection)    │
│                                                              │
│  ARCHITECTURE:                                               │
│  • Ensemble of 3 or 5 nodes (odd for quorum)                │
│  • One LEADER (all writes), FOLLOWERS (reads + replication)  │
│  • ZAB protocol for consensus                                │
│  • CP system (consistent + partition-tolerant)               │
│                                                              │
│  DATA MODEL:                                                 │
│  • ZNodes: hierarchical tree (like filesystem)               │
│  • Persistent vs Ephemeral (auto-delete on session expiry)   │
│  • Watches: one-time event notifications                     │
│                                                              │
│  KAFKA'S USE:                                                │
│  • Broker registration (ephemeral znodes)                    │
│  • Controller election (ephemeral + watches)                 │
│  • Topic/partition metadata (persistent znodes)              │
│  • Configuration overrides                                   │
│                                                              │
│  LIMITATIONS:                                                │
│  • Extra system to manage                                    │
│  • Metadata bottleneck at scale                              │
│  • Slow controller failover for large clusters               │
│                                                              │
│  FUTURE:                                                     │
│  • KRaft replaces ZooKeeper (production-ready since 3.3)     │
│  • ZooKeeper deprecated in 3.5, removed in 4.0              │
│  • KRaft: faster failover, simpler ops, more scalable        │
│                                                              │
└──────────────────────────────────────────────────────────────┘
```

---

**Back to:** [Module 3: Kafka Internals →](module-03-kafka-internals.md)  
**Back to:** [Course Overview →](../README.md)
