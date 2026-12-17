# Introducing Northguard and Xinfra: scalable log storage at LinkedIn

- **Company:** LinkedIn
- **Blog Index:** https://engineering.linkedin.com/
- **Primary Source Article:** [Introducing Northguard and Xinfra: scalable log storage at LinkedIn](https://www.linkedin.com/blog/engineering/infrastructure/introducing-northguard-and-xinfra)
- **Published:** 2025-06-25
- **Themes:** Storage, Streaming & Event Pipelines
- **Scale / Domain:** 1.2B+ LinkedIn members; legacy Kafka fleet at >32 trillion records/day, 17 PB/day, 400K topics, 10K+ machines across 150 clusters; migrated thousands of topics (trillions of records/day) via Xinfra (>90% app adoption)

---

## 1. The Problem & Trigger ("Why did they change?")

### Context & Scale
Fifteen years after LinkedIn built Apache Kafka to decouple producers and subscribers with a durable, replayable log, LinkedIn's member base grew from 90 million (2010) to over 1.2 billion. Kafka became the backbone for user activity events, logging, metrics, tracing, app-to-app messaging, stream processing, data lake import/export, AI features, and database replication—scaling to **32+ trillion records/day (17 PB/day)** across **400,000 topics**, **10,000+ machines**, and **150 clusters**.

### Bottlenecks & Failure Modes
1. **Control-Plane & Metadata Bottlenecks:** Classic Kafka relies on a single controller and a single replicated state machine per cluster, becoming stressed at millions of partition replicas. Growing traffic and topic counts forced LinkedIn to spin up 150 separate clusters just to contain metadata and cluster-size limits.
2. **Coarse-Grained Replication & Resource Skew:** Because an entire Kafka partition/log is the unit of replication, uneven partition traffic creates severe disk/CPU/network skew across brokers. Adding new brokers leaves them idle until operators manually move partitions onto them—requiring an entire external automation ecosystem (such as LinkedIn's **Cruise Control**) just to rebalance 100+ clusters.
3. **Availability vs. Consistency & Durability Weaknesses:** Heavyweight partition replication forced Kafka operators to trade consistency for availability, while lazy disk flushes (e.g., syncing every **10 seconds / 20k records**) provided insufficient durability guarantees for mission-critical applications.
4. **Tight Client-to-Cluster Coupling:** Standard Kafka clients connect directly to a single physical Kafka cluster, making cluster splits, merges, or cross-engine migrations impossible without disruptive application code/config changes and potential downtime.

### Trigger for Change
LinkedIn needed a next-generation log store that scales both data and metadata horizontally, balances load automatically by design ("lights-out" operations), guarantees strong data/metadata consistency with synchronous `fsync` durability, and could be adopted transparently across thousands of live services with zero downtime.

---

## 2. The Solution & Architecture ("What did they introduce?")

### Core Components & Patterns
LinkedIn introduced two complementary systems: **Northguard** (a distributed log storage engine) and **Xinfra** (a virtualized Pub/Sub abstraction layer over both Kafka and Northguard).

#### A. Northguard (Distributed Log Storage)
1. **Hierarchical Log-Striped Data Model (`Record -> Segment -> Range -> Topic`):**
   - **Record:** Key, value, and user-defined headers (raw byte sequences).
   - **Segment (Unit of Replication):** Ordered sequence of records with segment-relative offsets; either `active` (appendable) or `sealed` (immutable—triggered by hitting **1 GB**, staying active **>1 hour**, or replica failure). Because segments are fine-grained and frequently rotated, new brokers organically receive replicas of newly created segments—**self-balancing load without Cruise Control**.
   - **Range (Log Abstraction):** Contiguous keyspace sequence of segments (`active` or `sealed`). Topics dynamically **split** hot ranges into two child ranges or **merge** adjacent buddy ranges (like a buddy memory allocator), preserving strict `happens-before` ordering (`R1 -> R2, R3` or `R2, R3 -> R4`) and keeping keyspace boundaries naturally aligned across topics so stream-processing joins avoid expensive shuffles.
   - **Storage Policies & Broker Attributes:** Declarative policy expressions evaluated against administrator-assigned broker attributes encode rack/datacenter placement and constant-time safe config/build rollouts without hardcoding topology awareness into Northguard.
2. **Sharded Metadata Plane (`DS-RSM` + `Coordinators` + `SWIM`):**
   - **Dynamically-Sharded Replicated State Machine (DS-RSM):** Metadata is sharded across **N (128+) Raft-backed vnodes** on a consistent hash ring (topics hashed by topic name; ranges/segments hashed by range ID to avoid hotspots). Each vnode's Raft leader acts as a **Coordinator** managing topic/range splits and triggering self-healing replication for under-replicated sealed segments.
   - **SWIM Membership & Gossip:** Uses SWIM (random probing + infection-style broadcast) to disseminate minimal global cluster state (broker host/port/attributes and DS-RSM vnode boundaries, leaders, and terms) so *any* broker can proxy unary metadata RPCs (`CreateTopicRequest`, `TopicMetadataRequest`, etc.) to the right vnode leader.
3. **Sessionized Streaming Data Protocols & `fps store`:**
   - Produce, consume, and active replication use **sessionized, pipelined, windowed streaming protocols** (`Appends`/`Acks`, `Reads`/`Pushes`, `ReplicaAppends`).
   - Pluggable storage defaults to **`fps store`**: batches appends (e.g., **10 ms / 10 MB**), synchronously writes to a WAL, appends to file-per-segment files using **Direct I/O** (bypassing OS page cache to avoid double buffering and cache pollution on lagging/recovery reads, paired with an app-level stream-aware cache), **`fsync`s all replicas before sending a produce `Ack`**, and maintains a sparse index in **RocksDB**.
   - Verified via **deterministic simulation testing** (single-threaded cluster + clients simulating years of broker crashes, partitions, packet/disk corruption daily).

#### B. Xinfra (Virtualized Pub/Sub Layer)
1. **Virtual Topics & Epochs:** A Xinfra topic decouples logical identity from physical clusters via ordered **epochs** (each containing shards). One epoch can live on Kafka while the next epoch lives on Northguard, and a single virtual cluster can federate topics across multiple physical clusters.
2. **`Xinfra-metadata-service`:** Stores virtual/physical topic and shard mappings in **MySQL**, manages consumer group membership/rebalancing via **ZooKeeper**, and persists consumer checkpoints in **Vitess** (sharded MySQL) fronted by a **coalescing buffer** and **Couchbase** cache for low-latency checkpoint reads/writes.

### Data Flow & Lifecycle
1. **Northguard Write Path:** Producer initiates a produce stream handshake with the active segment leader (receiving an initial window), pipelines `Append` batches `(stream_id, seq_no, records)`, and the leader replicates via `ReplicaAppends`. Only after all active segment replicas flush WAL + segment file via Direct I/O and `fsync` (10 ms / 10 MB batching) does the leader send an `Ack` advancing the producer window.
2. **Northguard Range Split / Self-Healing:** When a range scales via split, the Coordinator seals `R1` and creates child ranges `R2` and `R3`; clients react to the range split barrier before producing new records, preserving total `happens-before` order. Under-replicated sealed segments are healed by Coordinators using the consume protocol between brokers.
3. **Xinfra Live Migration (Kafka -> Northguard):**
   - Create a new topic epoch in the target Northguard cluster.
   - Deliver updated Xinfra topic metadata to clients: **migrate producers first**, enabling **dual writes** for safe rollback while preserving ordering.
   - **Migrate consumers** to consume seamlessly across epochs (reading older Kafka epochs until retention expires, then continuing on Northguard).
   - Disable dual writes once validated.

### Before vs. After Comparison
| Dimension | Before (Legacy Kafka Fleet) | After (Northguard + Xinfra) |
|---|---|---|
| **Metadata Control Plane** | 1 controller + 1 replicated state machine per cluster (bottlenecked at millions of partition replicas) | **N (128+) DS-RSM Coordinators** (Raft vnodes) + SWIM gossip; handles millions of segment replicas |
| **Unit of Replication & Load Balance** | Coarse-grained partition/log; requires external **Cruise Control** rebalancing on skew/scale-out | Fine-grained **1 GB / 1h Segments** (log striping); new brokers auto-balance organically |
| **Scaling & Stream Joins** | Fixed/indexed partitions require stop-the-world resharding and shuffle stages for mismatched join keys | Buddy-style **keyspace Ranges** align across topics (shuffle-free joins) with localized range-split barriers |
| **Durability & Disk I/O** | Lazy OS page-cache syncs (e.g., 10s / 20k records); page-cache pollution on catch-up reads | **`fps store` Direct I/O** + WAL + RocksDB sparse index; **`fsync` on all replicas** (10 ms / 10 MB) before Ack |
| **Cluster Coupling & Migration** | Clients tied to 1 physical Kafka cluster; migrations risk downtime | **Xinfra epoch virtualization** enables zero-downtime dual-write migrations & multi-cluster federation |

### Architecture & Interaction Diagram

```mermaid
flowchart TD
    App["LinkedIn Services<br/>(Xinfra Producers & Consumers)"] -->|"Unified Pub/Sub API"| XMS["Xinfra-metadata-service<br/>(MySQL Maps, ZK Groups, Vitess+Couchbase Checkpoints)"]
    App -->|"Epoch 1 (Legacy / Dual-Write)"| Kafka["Physical Kafka Cluster"]
    App -->|"Epoch 2 (Target)"| NG

    subgraph NG["Northguard Cluster"]
        SWIM["SWIM Gossip Ring<br/>(Broker Attrs & DS-RSM Map)"] -.->|"Routes Metadata"| DSRSM["DS-RSM: N 128+ Raft Vnodes<br/>(Coordinators Manage Ranges/Segments)"]
        Leader["Active Segment Leader Broker<br/>(fps store: WAL + Direct I/O + RocksDB)"] -->|"ReplicaAppends + fsync All Replicas"| Followers["Segment Follower Replicas"]
    end
```

```mermaid
sequenceDiagram
    participant P as "Xinfra Producer"
    participant C as "Xinfra Consumer"
    participant XMS as "Xinfra-metadata-service"
    participant K as "Kafka (Epoch 1)"
    participant NG as "Northguard (Epoch 2)"

    Note over XMS,NG: "Zero-Downtime Migration via Epochs"
    XMS->>NG: "Create Epoch 2 in Target Northguard Cluster"
    XMS-->>P: "Metadata Update: Migrate Producers + Enable Dual-Write"
    P->>K: "Write records (Rollback Safety)"
    P->>NG: "Write records (Target Epoch 2)"
    XMS-->>C: "Metadata Update: Migrate Consumers"
    C->>K: "Drain remaining Epoch 1 records until retention"
    C->>NG: "Continue ordered consumption on Epoch 2"
    XMS-->>P: "Disable Dual-Write on Epoch 1"
```

---

## 3. Why This Choice & Trade-offs ("Why this over alternatives?")

### Alternatives Considered & Why Rejected
1. **Continuing to Scale Kafka + Cruise Control + Tiered Cluster Sprawl:**
   - *Why rejected:* Kafka's single-controller metadata bottleneck and coarse-grained partition replication meant LinkedIn was already managing 150 clusters and 10K+ machines with heavy operational tooling. Patching around partition-level skew could not deliver strong consistency, synchronous durability, or lights-out auto-balancing.
2. **Indexed Partitions for Striped Logs (Instead of Buddy Keyspace Ranges):**
   - *Why rejected:* Scaling throughput with indexed partitions forces a cluster-wide "stop-the-world" synchronization barrier for all producers whenever partition counts change, and mismatched partition counts across topics (e.g., 10 vs. 16 partitions) force expensive shuffle stages in stream-processing joins. Buddy-style keyspace ranges only pause writers to the splitting range and keep topics aligned.
3. **Direct Client Cutover Without a Virtualization Layer (No Xinfra):**
   - *Why rejected:* Migrating 400K topics and thousands of mission-critical services across incompatible protocols/data models directly in application code is unscalable and violates zero-downtime requirements.

### Downsides & Operational Costs Accepted
- **Infrastructure footprint of Xinfra control plane:** Virtualization requires operating `Xinfra-metadata-service` backed by **MySQL**, **ZooKeeper**, **Vitess**, and **Couchbase** (for checkpoint caching), plus dual-write bandwidth during active topic migrations.
- **Latency/cost of synchronous `fsync` replication:** Requiring `fsync` on all replicas (batched at 10 ms / 10 MB) trades raw unbuffered write latency for strong durability and consistency compared to Kafka's 10s/20k-record lazy page-cache flushes.
- **Custom storage engine & simulation investment:** Maintaining `fps store` (Direct I/O + application-level stream-aware cache + RocksDB index) and a deterministic simulation framework demands deep systems engineering investment.

### Industry & Cross-Company Comparison
- **LinkedIn (`Northguard + Xinfra`) vs. Confluent Kafka KRaft / Apache Pulsar:** Kafka KRaft removes ZooKeeper via a single Raft quorum for metadata, whereas Northguard shards metadata across **128+ independent Raft vnodes (DS-RSM)** to avoid any single-quorum bottleneck. Like Apache Pulsar's BookKeeper segments, Northguard breaks logs into fine-grained segments for self-balancing, but integrates storage inside brokers with Direct I/O + buddy keyspace ranges rather than a separate BookKeeper tier.
- **Cross-company migration parallel:** Xinfra's epoch-based virtualization and dual-write cutover mirror Stripe's `DocDB` Data Movement Platform and OpenAI's `Habitat` storage proxy—all three introduce a **virtualization/routing layer** so physical storage engines can be swapped underneath live applications without downtime.

---

## 4. Core Concepts Explained

### Concept 1: Log Striping (Segments vs. Partitions)
- **Mechanics:** Instead of tying an entire logical log/partition's historical and future bytes to a fixed replica set, log striping splits the log over time/size into immutable **segments** (e.g., 1 GB or 1 hour), each independently placed on a set of brokers.
- **Invariants:** Once sealed, a segment never changes; only the single active segment at the tail handles writes, while new brokers added to the cluster immediately win placement for newly created segments.
- **When to Use:** Large multi-tenant log/messaging clusters where partition rebalancing and hot-broker skew create chronic operational toil.

### Concept 2: Buddy Keyspace Ranges & Shuffle-Free Stream Joins
- **Mechanics:** Topics partition a contiguous key hash space using power-of-two splits and merges (identical to a buddy memory allocator). Splitting `R1 -> (R2, R3)` seals `R1` first so every record in `R1` strictly `happens-before` `R2` and `R3`.
- **Why It Matters:** When two independent topics split/merge along binary buddy boundaries, their key ranges remain aligned sub-intervals of the same keyspace—allowing stateful stream processors (like Flink/Samza) to co-locate and join matching keys without a network shuffle stage.

### Concept 3: Dynamically-Sharded Replicated State Machine (DS-RSM) + SWIM Gossip
- **Mechanics:** Rather than forcing one Raft consensus group to serialize every topic/segment metadata mutation in a giant cluster, DS-RSM slices the metadata hash ring into 128+ Raft vnodes. Meanwhile, lightweight SWIM gossip distributes only the tiny map of `(vnode_range -> leader)` and broker attributes.
- **Benefit:** Metadata throughput scales linearly with vnodes, while gossip payload size stays minimal and decoupled from topic/segment counts.

### Concept 4: Direct I/O vs. OS Page Cache Pollution
- **Mechanics:** Buffered writes/reads go through the Linux kernel page cache, which means a lagging consumer or broker healing an old sealed segment can evict hot tail data from RAM and mask `fsync` error semantics. `fps store` uses `O_DIRECT` (Direct I/O) plus an application-managed cache informed by active consume streams.
- **When to Use:** Storage engines serving mixed real-time tail reads and cold historical catch-up/replication scans where deterministic tail latency and strict `fsync` error handling matter.

---

## 5. Interview Angle & Study Material

### How to Frame This in a System Design Interview
- **When to bring it up:** Questions about *"Design a multi-tenant distributed log/Pub-Sub system beyond Kafka's limits"*, *"How do you eliminate broker hot spots and partition rebalancing?"*, or *"How do you migrate thousands of live services between incompatible messaging systems with zero downtime?"*
- **30-second pitch:** *"Classic Kafka hits two walls at LinkedIn scale—32 trillion records/day across 150 clusters: a single controller metadata bottleneck and coarse-grained partition replication that forces heavy Cruise Control rebalancing. LinkedIn built Northguard, which shards metadata across 128+ Raft vnodes (DS-RSM) discovered via SWIM gossip, stripes logs into 1 GB/1h segments so new brokers auto-balance organically, uses buddy-style keyspace ranges for shuffle-free joins, and commits with Direct I/O + all-replica `fsync`. To migrate 400K topics transparently, they put Xinfra in front—a virtual Pub/Sub layer using topic epochs and dual writes."*
- **Key metrics to cite:** 32T+ records/day, 17 PB/day, 400K topics, 10K+ machines, 150 Kafka clusters -> Northguard 128+ DS-RSM coordinators, 1 GB / 1h segments, 10 ms / 10 MB `fsync` batching, >90% Xinfra adoption.

### Common Interviewer Follow-Up Questions & Answers
1. **Q:** *How does Northguard eliminate Cruise Control-style partition rebalancing when new brokers join a cluster?*
   **A:** Northguard uses **log striping**: the unit of replication is a **segment** (sealed at 1 GB, 1 hour, or failure), not an entire log/partition. Because new active segments are created frequently and assigned replica sets via storage policies, newly added brokers automatically get assigned new segments right away—spreading I/O and storage organically without moving historical partitions.
2. **Q:** *Why did LinkedIn choose buddy-style keyspace ranges instead of indexed partitions (like `0..N-1`), and how is ordering preserved during a split?*
   **A:** Indexed partitions require a stop-the-world producer barrier to resize and cause mismatched partition counts (`10` vs. `16`) across topics, forcing expensive shuffle stages in stream joins. Buddy ranges only pause producers writing to the specific range being split, keep keyspaces aligned across topics to avoid shuffles, and seal `R1` before creating `R2` and `R3` so all `R1` records strictly `happens-before` `R2`/`R3`.
3. **Q:** *Why did LinkedIn put Xinfra on top of MySQL, ZooKeeper, Vitess, and Couchbase, and how does epoch migration prevent data loss or out-of-order reads?*
   **A:** Each layer matches the workload: MySQL persists virtual-to-physical topic/shard maps, ZooKeeper coordinates consumer group leadership/rebalancing, and Vitess + a coalescing buffer + Couchbase absorb high-rate consumer offset checkpoints. During migration, Xinfra creates Epoch 2 on Northguard, switches producers to dual-write (preserving rollback safety), migrates consumers to drain Epoch 1 before reading Epoch 2, and finally turns off dual writes.
4. **Q:** *Why does `fps store` bypass the Linux OS page cache using Direct I/O?*
   **A:** On replicas without active consumers, or when sealed-segment replication / lagging consumers read old segments, the OS page cache gets polluted and suffers double buffering, while `fsync` error state in kernel page caches can be inconsistent. Direct I/O gives Northguard strict `fsync` durability guarantees and lets an app-level cache prioritize active consume streams.

### Study Flashcards & Quiz Prompts
1. **Prompt / Front:** What are the four levels of Northguard's data hierarchy, and which level is the unit of replication?
   **Answer / Rubric:** `Record -> Segment -> Range -> Topic`. The **Segment** (active or sealed at 1 GB, 1 hour, or replica failure) is the unit of replication, enabling log striping and automatic load balancing.
2. **Prompt / Front:** How do DS-RSM and SWIM split responsibilities in Northguard's control plane?
   **Answer / Rubric:** **DS-RSM** shards all topic, range, and segment metadata across 128+ Raft vnodes (each led by a Coordinator) via consistent hashing; **SWIM** uses lightweight gossip only to distribute broker attributes/addresses and the compact DS-RSM hash ring map so any broker can route metadata requests to the right Coordinator.
3. **Prompt / Front:** Outline the 4-step Xinfra migration sequence from Kafka to Northguard.
   **Answer / Rubric:** (1) Create a new epoch in the target Northguard cluster; (2) Update topic metadata so producers migrate first and dual-write to both epochs; (3) Migrate consumers to drain Epoch 1 and seamlessly read Epoch 2 in order; (4) Turn off dual writes once validated.

### Small-Scale & Side-Project Adaptation
- **For a 1–3 person team:**
  - Never build a custom distributed log storage engine or Direct I/O WAL from scratch; use **Kafka (KRaft)**, **Redpanda**, or **managed cloud streaming (AWS MSK / Confluent Cloud / Pub/Sub)**.
  - Still borrow LinkedIn's **Xinfra virtualization principle**: wrap Kafka/PubSub behind an internal publisher/consumer SDK (or topic-naming abstraction) with a lightweight metadata/config table so your app code isn't hardcoded to one physical broker URL or topic topology—making future cluster splits or cloud migrations painless.
