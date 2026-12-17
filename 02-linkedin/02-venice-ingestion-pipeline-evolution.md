# The evolution of the Venice ingestion pipeline

- **Company:** LinkedIn
- **Blog Index:** https://engineering.linkedin.com/
- **Primary Source Article:** [The evolution of the Venice ingestion pipeline](https://www.linkedin.com/blog/engineering/infrastructure/evolution-of-the-venice-ingestion-pipeline)
- **Published:** 2025-11-20
- **Themes:** Streaming / Event Pipelines, Caching & Storage
- **Scale / Domain:** Open-source derived data storage platform for online AI serving (PYMK, feed, ads, videos, notifications, Lix A/B testing, LinkedIn Learning); 2,600+ production stores, >175 million key lookups/sec, >230 million writes/sec, <10-minute write latency SLA

---

## 1. The Problem & Trigger ("Why did they change?")

### Context & Scale
Venice is LinkedIn's open-source derived data storage platform and default serving store for online AI features and derived datasets. Launched in 2016 with a handful of simple bulk-loaded stores, Venice scaled to **over 2,600 production stores** serving **>175 million reads/sec** and **>230 million writes/sec** across products like People You May Know (PYMK), Feed, Ads, Notifications, Lix, and LinkedIn Learning. All writes—whether Spark bulk loads, Samza nearline streams, or online app writes—flow through an intermediate PubSub layer into **Venice Storage Nodes (VSN)** backed by **RocksDB** (one RocksDB instance per topic partition).

### Bottlenecks & Failure Modes
As Venice evolved from simple read-only bulk loads into Lambda-style hybrid stores and multi-datacenter active/active partial-update stores, four severe bottlenecks emerged:
1. **Bulk-Load Memory & I/O Saturation:** Naive Spark-to-RocksDB ingestion suffered PubSub per-broker throughput ceilings, unbounded per-store consumer connection costs, single-threaded SSD underutilization, and high RAM overhead from standard memtable/WAL ingestion when loading massive datasets.
2. **RocksDB Compaction Write Amplification in Hybrid Stores:** Transitioning stores from read-only bulk loads to read-write hybrid stores (merging Samza real-time updates) introduced duplicate key updates/deletes. For large-value multi-tenant workloads, leveled compaction rewrote values repeatedly—making **disk write throughput the primary bottleneck** and forcing expensive cluster scale-outs even when CPU and disk capacity were idle.
3. **CPU Serialization & Sequential Bottlenecks in Active/Active Partial Updates:** Multi-DC active/active replication relies on **Deterministic Conflict Resolution (DCR)** and field-level **partial updates** on the leader replica (decoding Avro payloads, looking up field timestamps, merging, re-encoding, and writing locally + to the Version Topic). Executing this sequentially per partition underutilized multi-core CPUs, while Apache Avro deserialization spiked p99 latency.
4. **Noisy-Neighbor Version Contention & Static Throttling:** A single VSN concurrently ingests `current` (read-serving), `backup`, and `future` store versions. Static throttling configurations had to size for worst-case spikes (wasting resources during normal hours), while unthrottled background/future bulk ingestion threatened **read latency SLAs** and **current-version write latency SLAs**.

### Trigger for Change
Supporting 2,600+ heterogeneous derived stores with active/active multi-DC replication, partial updates, >230M writes/sec, and a strict <10-minute write latency SLA—without sacrificing online read tail latency—required systematically re-engineering every stage of the VSN ingestion pipeline from PubSub polling down to RocksDB storage layout.

---

## 2. The Solution & Architecture ("What did they introduce?")

### Core Components & Patterns
Venice evolved its ingestion pipeline across four workload dimensions:

1. **High-Throughput Bulk Bootstrapping (`VPJ -> PubSub -> VSN`):**
   - **Venice Push Job (VPJ):** Spark MapReduce job writes a new `Version Topic` with one reducer per partition to guarantee strict per-partition key ordering.
   - **Shared Consumer Pools:** VSNs pool PubSub consumers across hosted stores—allowing hot store versions to open multiple parallel broker connections (similar to Download Manager) while capping total cluster consumer cost.
   - **Shared Writer Pool + `SSTFileWriter`:** VSNs use a shared SSD writer pool across RocksDB instances (enforcing 1 active writer per RocksDB instance to preserve ordering) and use **`RocksDB SSTFileWriter`** directly for pre-sorted bulk partitions, bypassing memtable/WAL memory overhead.
2. **Hybrid Store Compaction & Key-Value Separation:**
   - **Cluster-Specific `level0_file_num_compaction_trigger`:** Tuned low on **memory-serving clusters** (curbing space amplification to save RAM) and high on **disk-serving clusters** (reducing compaction frequency and disk write amplification).
   - **RocksDB `BlobDB` (WiscKey Key-Value Separation):** Stores large values in dedicated blob files and keeps only compact pointers in the LSM tree—eliminating repeated value copying during compaction and cutting disk write throughput by **>50%** on large-value multi-tenant clusters (in exchange for minor space amplification cleaned by blob GC).
3. **CPU-Efficient Active/Active DCR & Partial Updates:**
   - **Fast-Avro Adoption:** Replaced standard Apache Avro with LinkedIn-enhanced **Fast-Avro** (runtime code generation supporting multiple Avro schema versions simultaneously), cutting p99 application-side deserialization latency by **up to 90%**.
   - **Intra-Partition Parallel Processing:** Decodes, evaluates DCR timestamps, merges partial updates, and re-encodes multiple records concurrently across threads within a partition—while preserving **strict original ordering** in the final commit/produce step to the Version Topic.
4. **Priority Consumer Pooling & Adaptive Throttling:**
   - **Four-Tier Polling Priority:** Controls PubSub consumer polling rates across bounded pools:
     1. *Highest:* `current` version active/active & partial-update workloads on leader replicas.
     2. `current` version standard workloads.
     3. `backup`/`future` version active/active & partial-update workloads on leader replicas.
     4. *Lowest:* all other background workloads.
   - **Adaptive Throttling Loop:** Continuously monitors two hierarchical SLAs: **(1) Read Latency SLA** (never compromised—ingestion throttles immediately if reads degrade) and **(2) Current-Version Write Latency SLA** (proportionally tunes pool rates to maximize throughput while meeting `<10 min` SLA).

### Data Flow & Lifecycle
1. **Bulk + Nearline Hybrid Ingestion:** A VPJ Spark job populates a new `Version Topic` (`v2`) via PubSub while an online Samza pipeline streams real-time updates to a `Real-Time Topic` consumed by *both* active `v1` and bootstrapping `v2` topics. Once `v2` catches up completely, Venice atomically swaps read traffic to `v2`.
2. **Active/Active Partial-Update Leader Path:**
   - Nearline/online partial updates arrive at the leader replica for a partition.
   - Worker threads deserialize payloads via **Fast-Avro**, fetch existing row/field DCR timestamps from **RocksDB + BlobDB**, resolve field-level conflicts deterministically (CRDT-style), merge updates, and re-encode.
   - An ordered commit stage writes merged records locally (via the single-writer-per-RocksDB rule) and produces deterministic merged records to the **Version Topic**, which follower replicas consume identically without repeating conflict resolution.
3. **Adaptive SLA Protection:** As read traffic peaks, VSN's adaptive controller throttles lower-tier pools (`future`/`backup` versions) first so online AI inference lookups remain fast and `current` version writes stay under the 10-minute SLA.

### Before vs. After Comparison
| Dimension | Before (Early Venice Ingestion) | After (Evolved Venice Pipeline) |
|---|---|---|
| **Bulk Ingestion Path** | Per-store consumers; standard RocksDB memtable/WAL writes causing high RAM & SSD pressure | **Shared consumer & writer pools** + **`SSTFileWriter`** direct SST generation from ordered Spark partitions |
| **Large-Value Compaction** | Standard RocksDB LSM compaction rewrote full large values repeatedly (disk-write bottleneck) | **`BlobDB` key-value separation** (>50% disk write reduction) + cluster-tuned `level0_file_num_compaction_trigger` |
| **Partial Update & DCR CPU** | Sequential per-partition record processing + standard Apache Avro deserialization | **Intra-partition parallel processing** (with ordered final produce) + **Fast-Avro** (up to 90% p99 improvement) |
| **Multi-Version Contention** | Static throttling sized for worst case; background/future loads risked impacting live reads | **4-tier Priority Consumer Pools** + **Adaptive Throttling** protecting Read SLA first, then Current Write SLA |
| **Production Scale** | Handful of simple bulk-loaded derived stores | **2,600+ stores**, **>175M reads/sec**, **>230M writes/sec**, **<10 min write latency SLA** |

### Architecture & Interaction Diagram

```mermaid
flowchart TD
    Spark["Spark VPJ Bulk Load<br/>(1 Reducer per Partition)"] -->|"Ordered Records"| VT["PubSub Version Topic"]
    Samza["Samza / Online App<br/>(Nearline Real-Time Writes)"] -->|"Updates"| RT["PubSub Real-Time Topic"]
    RT -->|"Dual Feed to Current & Future Versions"| Leader

    subgraph VSN["Venice Storage Node (VSN)"]
        Pools["4-Tier Priority Consumer Pools<br/>+ Adaptive SLA Throttler"] -->|"Reads Current vs Future"| Leader["Leader Parallel Pipeline<br/>(Fast-Avro + DCR Timestamps + Ordered Commit)"]
        Leader -->|"Produces Merged Result"| VT
        VT -->|"SSTFileWriter (Bulk) / Writer Pool (Hybrid)"| RDB["RocksDB + BlobDB<br/>(1 Instance per Partition, WiscKey Blobs)"]
    end

    Adaptive["SLA Monitor<br/>(1. Read Latency SLA<br/>2. Current Write Latency SLA)"] -.->|"Throttles Lower Tiers"| Pools
```

```mermaid
sequenceDiagram
    participant Samza as "Nearline Producer (Samza)"
    participant Leader as "VSN Leader Replica"
    participant FastAvro as "Parallel Worker Pool (Fast-Avro + DCR)"
    participant RDB as "RocksDB + BlobDB"
    participant VT as "Version Topic (PubSub)"
    participant Fol as "VSN Follower Replicas"

    Samza->>Leader: "Partial Update (Real-Time Topic)"
    Leader->>FastAvro: "Dispatch batch concurrently (preserve sequence ID)"
    FastAvro->>RDB: "Lookup row/field DCR timestamps"
    FastAvro->>FastAvro: "Decode (Fast-Avro), resolve conflicts, merge & re-encode"
    FastAvro->>RDB: "Ordered local write (1 writer per RocksDB)"
    FastAvro->>VT: "Ordered produce of merged full record"
    VT->>Fol: "Replicate deterministic merged state"
```

---

## 3. Why This Choice & Trade-offs ("Why this over alternatives?")

### Alternatives Considered & Why Rejected
1. **Unbounded Partition Scaling + Dedicated Per-Store Consumer Threads:**
   - *Why rejected:* Simply adding partitions to boost PubSub throughput creates severe metadata/management overhead across both Venice and PubSub clusters, hits per-broker ceilings, and causes total consumer connection costs to explode across 2,600+ stores. Shared bounded consumer pools achieve high concurrency for active stores without unbounded connection bloat.
2. **Static Throttling & Single-Tier Ingestion Queues:**
   - *Why rejected:* Static rate limits tuned for peak read traffic leave hardware heavily underutilized during off-peak hours, yet still fail to protect read SLAs when unexpected workload spikes hit multi-tenant VSN hosts. Adaptive SLA-driven throttling dynamically maximizes throughput while strictly guarding read latency.
3. **Standard LSM Compaction Without Key-Value Separation (No `BlobDB`):**
   - *Why rejected:* On large-value AI embedding/feature stores, standard leveled compaction repeatedly copies multi-KB values across LSM levels, exhausting SSD write bandwidth long before CPU or disk space fills up.

### Downsides & Operational Costs Accepted
- **BlobDB space amplification & garbage collection:** Key-value separation cuts write amplification by >50%, but obsolete unreferenced blobs linger on disk until BlobDB's background garbage collector reclaims space—requiring extra disk headroom.
- **Complexity of per-cluster RocksDB tuning:** Memory-serving vs. disk-serving clusters require opposite settings for `level0_file_num_compaction_trigger` (low vs. high), increasing configuration management surface area.
- **Ordering-preservation complexity in parallel DCR:** Running Fast-Avro + DCR concurrently within a partition requires careful sequence tracking so the final write to RocksDB and the Version Topic still commits in strict partition order.
- **Cold-start replica rebuild cost (being addressed):** Currently, new VSN hosts must reconsume entire PubSub version topics to rebuild RocksDB replicas; LinkedIn is building **peer-to-peer blob transfer** so new hosts copy RocksDB snapshots directly from cluster peers.

### Industry & Cross-Company Comparison
- **LinkedIn (`Venice`) vs. Airbnb (`Chronon`):** Both power real-time ML/AI feature serving using Lambda architectures (offline Spark backfill + online streaming updates). Airbnb's Chronon focuses on feature-definition authoring and near-real-time Push Mode transforms, while LinkedIn's Venice engineering deep-dives into **storage-engine and ingestion mechanics** (`SSTFileWriter`, `BlobDB`, Fast-Avro, DCR, adaptive SLA throttling) to serve >230M writes/sec.
- **LinkedIn (`Venice`) vs. Meta (`AI Storage Blueprint`) & Netflix (`TimeSeries Tiered Storage`):** Netflix replaced dual Kafka/Flink cold writes by reading Cassandra SSTables directly from S3; similarly, Venice uses `SSTFileWriter` for zero-memtable bulk loads and is building **peer-to-peer RocksDB blob transfer** so new nodes avoid replaying PubSub logs from scratch.

---

## 4. Core Concepts Explained

### Concept 1: The RUM Conjecture (Read, Update/Write, and Memory/Space Amplification)
- **Mechanics:** Every storage engine trades off three costs: **Write Amplification** (bytes written to SSD vs. logical bytes written), **Read Amplification** (disk I/Os per lookup), and **Space Amplification** (on-disk bytes vs. logical dataset size).
- **Venice's Application:** Raising `level0_file_num_compaction_trigger` batches more L0 SSTs before compacting—cutting **write amplification** (ideal for SSD-bound disk clusters) at the expense of higher **read** and **space amplification**. Lowering it minimizes **space amplification** (ideal for RAM-bound memory-serving clusters).

### Concept 2: WiscKey Key-Value Separation (`RocksDB BlobDB`)
- **Mechanics:** Classic LSM trees sort and merge both keys and values across levels (`L0 -> L1 -> ... -> Ln`), rewriting large values 10x+ during compaction. `BlobDB` writes values directly to append-only `.blob` files once and compacts only `(key, blob_pointer)` pairs in the LSM tree.
- **Trade-off:** Dramatically slashes disk write throughput (>50% in Venice) and extends SSD lifespan, while introducing asynchronous blob garbage collection overhead and slightly higher point-lookup latency if extra disk seeks are needed.

### Concept 3: Deterministic Conflict Resolution (DCR) & Leader-Computed Partial Updates
- **Mechanics:** In active/active multi-datacenter replication, concurrent partial updates to the same key can arrive in different orders across datacenters. Venice attaches row/field-level timestamps (similar to CRDT LWW-Element-Set/Maps) so every leader deterministically resolves conflicts into the exact same merged state, then publishes the resolved state to a Version Topic for followers.
- **Why It Matters:** Applications get multi-region active/active writes and field-level partial updates without expensive distributed consensus locks (`Paxos`/`Raft`) per write.

### Concept 4: Adaptive Multi-Tenant SLA Throttling
- **Mechanics:** Instead of static rate caps, VSN categorizes ingestion into 4 priority tiers (`current` leader DCR > `current` standard > `future`/`backup` > other) and dynamically modulates PubSub poll rates via a feedback loop watching **Read Latency SLA** first and **Current Write Latency SLA** second.
- **When to Use:** Any multi-tenant stateful node serving latency-sensitive reads alongside heavy background batch/stream rebuilds (`current` vs. `future` versions).

---

## 5. Interview Angle & Study Material

### How to Frame This in a System Design Interview
- **When to bring it up:** Questions about *"Design a real-time ML feature store / derived data platform"*, *"How do you combine batch Spark backfills with streaming updates (Lambda architecture)?"*, or *"How do you protect online read latency during massive data ingestion?"*
- **30-second pitch:** *"At LinkedIn, Venice serves >175M reads/sec and >230M writes/sec across 2,600+ AI feature stores by unifying Spark bulk loads and Samza streams over PubSub into RocksDB. To scale without blowing up SSDs, CPUs, or read tail latency, Venice uses `SSTFileWriter` for zero-overhead bulk loads, `BlobDB` key-value separation (cutting disk writes by >50%), Fast-Avro + intra-partition parallel DCR processing (90% p99 speedup), and 4-tier adaptive consumer throttling that always protects online read latency first."*
- **Key metrics to cite:** 2,600+ stores, >175M reads/sec, >230M writes/sec, <10-min write latency SLA, >50% disk write reduction (`BlobDB`), up to 90% p99 deserialization improvement (`Fast-Avro`).

### Common Interviewer Follow-Up Questions & Answers
1. **Q:** *How does Venice merge a Spark offline bulk load with live Samza nearline updates without dropping updates or serving partial snapshots?*
   **A:** Each Spark bulk load (`VPJ`) creates a brand-new `Version Topic` (e.g., `v2`) alongside a new RocksDB instance. Nearline Samza updates go to a `Real-Time Topic` and are consumed by **both** the active `v1` and bootstrapping `v2` version topics concurrently. Only after `v2` has loaded the bulk snapshot *and* caught up to the real-time stream does Venice atomically switch read traffic from `v1` to `v2`.
2. **Q:** *Why did `BlobDB` help Venice reduce cluster scale-outs even when CPU and disk capacity weren't full?*
   **A:** For large-value stores in hybrid mode, RocksDB leveled compaction kept rewriting large values across LSM levels, saturating **SSD write IOPS/throughput** (high write amplification). Separating values into `BlobDB` files so the LSM tree only compacts small pointers cut disk write throughput by >50%, eliminating the artificial I/O bottleneck.
3. **Q:** *If Venice parallelizes DCR and partial updates across threads within a single partition, how does it avoid out-of-order writes?*
   **A:** Only the CPU-intensive stages—Fast-Avro decoding, DCR timestamp lookup, conflict resolution, merge, and re-encoding—run in parallel across worker threads. The final commit step (writing via the single-writer-per-RocksDB rule and producing to the Version Topic) preserves the original strict partition arrival order.
4. **Q:** *Why does Venice use adaptive throttling instead of static rate limits for `future` version bulk loads?*
   **A:** Read traffic and workload mixes fluctuate across clusters and hours of the day. Static limits either underutilize clusters off-peak or let heavy `future`-version ingestion degrade live reads during traffic surges. Adaptive throttling polls a 4-tier consumer hierarchy and immediately scales back lower-priority tiers if Read Latency SLA (Priority 1) or Current-Version Write Latency SLA (Priority 2) degrades.

### Study Flashcards & Quiz Prompts
1. **Prompt / Front:** Why can Venice use RocksDB's `SSTFileWriter` during Spark bulk loads (`VPJ`), and what benefit does it provide?
   **Answer / Rubric:** `VPJ` uses one MapReduce reducer per partition, guaranteeing strictly ordered keys in the Version Topic. Because records arrive pre-sorted, VSN bypasses RocksDB's memtable/WAL and writes SST files directly via `SSTFileWriter`, slashing memory overhead during massive bulk loads.
2. **Prompt / Front:** How should `level0_file_num_compaction_trigger` be tuned differently for memory-serving vs. disk-serving RocksDB clusters?
   **Answer / Rubric:** Set **lower** on memory-serving clusters to compact L0 frequently and minimize **space amplification** (saving scarce RAM); set **higher** on disk-serving clusters to compact less often and minimize **write amplification** (saving SSD I/O).
3. **Prompt / Front:** What is LinkedIn's planned optimization to eliminate reconsuming entire PubSub topics when adding a new Venice Storage Node?
   **Answer / Rubric:** **Peer-to-peer blob transfer** (replica-level checkpointing), allowing a newly joined VSN to copy RocksDB database files directly from peer replicas instead of replaying the full Version Topic from PubSub.

### Small-Scale & Side-Project Adaptation
- **For a 1–3 person team:**
  - Do **not** deploy Venice + Spark + Samza + custom RocksDB `BlobDB` tuning for modest feature/derived datasets. Use **PostgreSQL / DynamoDB / Redis** for online serving paired with a scheduled **CDC or batch upsert** job (e.g., dbt/DuckDB/Spark writing via `COPY` or batched upserts into a blue-green shadow table that swaps via a view or `ALTER TABLE RENAME`).
  - Still adopt Venice's **core operational invariants**: (1) **read-SLA-first throttling** on background backfills (sleep/throttle batch workers whenever DB CPU or p99 read latency rises), (2) **key-value separation** for large blobs (store large JSON/embeddings in S3/GCS and keep only metadata + pointers in your OLTP/KV store), and (3) **last-write-wins field timestamps** if merging async updates from multiple pipelines.
