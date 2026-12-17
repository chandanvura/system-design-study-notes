# How Stripe’s document databases supported 99.999% uptime with zero-downtime data migrations

- **Company:** Stripe
- **Blog Index:** https://stripe.dev/blog/topic/engineering
- **Primary Source Article:** [How Stripe’s document databases supported 99.999% uptime with zero-downtime data migrations](https://stripe.dev/blog/how-stripes-document-databases-supported-99.999-uptime-with-zero-downtime-data-migrations)
- **Published:** 2024-06-06
- **Themes:** Storage, Reliability / Resilience / Migrations
- **Scale / Domain:** $1 trillion total payments volume (2023) at 99.999% uptime; >5 million QPS across 10,000+ query shapes; petabytes of financial data in 5,000+ collections over 2,000+ DocDB shards; 1.5 PB migrated for ~75% shard consolidation.

## 1. The Problem & Trigger ("Why did they change?")

### Context & Scale
When Stripe launched in 2011 (before MongoDB Atlas existed), it adopted MongoDB for document-model developer productivity and built **DocDB**, a custom Database-as-a-Service (DBaaS) on top of MongoDB Community. DocDB serves over **5 million queries per second** across **10,000+ distinct query shapes**, storing **petabytes** of financial state across **5,000+ collections** and **2,000+ shards**. Applications access DocDB exclusively through an in-house **Go database proxy fleet** enforcing admission control, authorization, quotas, and shard routing via a **chunk metadata service**, while every write emits change events via the MongoDB **oplog** into a **Kafka + Amazon S3** Change Data Capture (CDC) pipeline.

### Bottlenecks & Failure Modes
1. **Vertical Scaling Ceiling on Giant Shards:** Early deployments ran a small number of shards holding tens of terabytes each, hitting single-shard compute, storage, and I/O limits.
2. **Prohibitive Downtime for Financial Workloads:** Traditional offline migrations or slow cutovers violate Stripe's **99.999%** availability target; any cutover pause longer than a planned primary failover (a few seconds within application retry budgets) fails live payments globally.
3. **Bulk-Load Write Bottlenecks & Source Shard Contention:** Naive bulk loading into MongoDB saturated target B-tree I/O even with write batching/engine tuning, while reading historical changes directly from a live source shard's oplog risked starving user queries and hitting fixed oplog retention limits.
4. **Inability to Consolidate, Isolate, or Upgrade Cleanly:** Stripe needed to split hot shards during surges, bin-pack thousands of underutilized databases, promote large tenants from multitenant to single-tenant shards, and upgrade MongoDB major versions without multi-hop in-place upgrades.

### Trigger for Change
To make DocDB genuinely elastic across 2,000+ shards without risking financial data consistency or availability, Stripe needed a general-purpose **Data Movement Platform** capable of arbitrary concurrent chunk migrations with **<2-second** client-transparent traffic cutovers and zero source-shard throughput degradation.

## 2. The Solution & Architecture ("What did they introduce?")

### Core Components & Patterns
1. **Go Database Proxy Fleet & Chunk Metadata Service:**
   - Proxies parse queries, enforce quotas/auth/admission control, query the chunk metadata service for `(chunk -> shard)` routes, scatter-gather across shards, and attach a **version token number** to every request.
2. **Data Movement Platform Coordinator:**
   - Orchestrates online migrations across arbitrary source and target shards with no fleet-wide concurrency caps, invoking dedicated bulk-import, CDC-replication, verification, and metadata services.
3. **Sorted Bulk-Import Engine (B-Tree Locality Optimization):**
   - Imports a consistent snapshot at time `T` filtered to target chunks. By **sorting records on the most common index attributes** prior to insertion—matching DocDB's underlying **B-tree** layout—write throughput jumped **10×** where batching and engine parameter tuning had failed.
4. **CDC-Backed Bidirectional Async Replication Service:**
   - Consumes oplog events from **Kafka and Amazon S3** (never reading the live source shard), preserving source query throughput and decoupling from local oplog size limits.
   - Supports checkpointed start/pause/resume and replication lag inspection.
   - Replicates **bidirectionally** (source <-> target) with **tagged writes** to suppress cyclical replication loops, enabling safe instant rollback if target issues arise post-cutover.
5. **Versioned Gating Traffic Switch (Custom MongoDB Patch):**
   - A custom patch to MongoDB Community checks each proxy request's version token against a stored shard token document and rejects stale tokens, guaranteeing split-brain-free cutover in **<2 seconds**.

### Data Flow & Lifecycle
1. **Step 1 — Chunk Migration Registration:** Coordinator registers migration intent in the chunk metadata service and pre-builds required indexes on target shards.
2. **Step 2 — Bulk Data Import:** Snapshot at time `T` is filtered, sorted by dominant index attributes for B-tree locality (10× faster ingestion), and loaded onto target shards.
3. **Step 3 — Async Replication:** Replication service streams mutations `>= T` from Kafka/S3 CDC into target shards (and vice versa once active, tagging replicated writes to avoid loops).
4. **Step 4 — Correctness Check:** Completeness and data integrity are verified by comparing **point-in-time snapshots** of source and target (avoiding live shard query overhead).
5. **Step 5 — Traffic Switch (<2 Seconds):**
   - Coordinator bumps the chunk's **version token** in a special collection on the source shard -> source immediately rejects reads/writes carrying the older token.
   - Coordinator waits for async replication to drain the final in-flight source mutations.
   - Coordinator updates the chunk route and new version token in the chunk metadata service.
   - Proxy servers refresh routes/tokens and route queries to the target shard; any client request rejected during the <2s window automatically succeeds on application retry.
6. **Step 6 — Deregistration:** Migration is marked complete in the chunk metadata service, and the migrated chunk is dropped from the source shard.

### Before vs. After Comparison
| Dimension | Before (Static Giant Shards & In-Place Upgrades) | After (DocDB + Data Movement Platform) |
|---|---|---|
| **Shard Topology & Utilization** | Small number of giant shards (tens of TB each); low elasticity and stranded capacity | 2,000+ right-sized shards; 1.5 PB bin-packed in 2023 cutting shard count by **~75%** |
| **Cutover Availability & Impact** | Risky maintenance windows or multi-hop in-place upgrades | **<2-second** version-gated cutover inside app retry budgets; **99.999%** uptime |
| **Replication Source & Safety** | Direct source-shard oplog tailing risks read contention and oplog overflow; one-way risk | **Kafka + S3 CDC** oplog consumption; **bidirectional tagged replication** for safe rollback |
| **Bulk Ingestion Throughput** | Unsorted snapshot writes hit B-tree random I/O walls | Pre-sorted insertion aligned with B-tree indexes -> **10× write throughput** |
| **Engine Version Upgrades** | Sequential in-place minor/major hops across live shards | One-step "fork-lift" migration directly onto target MongoDB major version shards |

### Architecture & Interaction Diagram
```mermaid
sequenceDiagram
    participant App as "Product Application"
    participant Proxy as "Go Database Proxy"
    participant Meta as "Chunk Metadata Service"
    participant Coord as "Migration Coordinator"
    participant Src as "Source DocDB Shard"
    participant CDC as "Kafka / S3 CDC + Async Replicator"
    participant Tgt as "Target DocDB Shard"

    Coord->>Meta: "1. Register chunk migration"
    Coord->>Tgt: "2. Pre-build indexes & sorted bulk import (at time T)"
    CDC->>Tgt: "3. Stream oplog mutations >= T (tagged writes)"
    Coord->>Tgt: "4. Verify point-in-time snapshot completeness"
    Note over Coord,Tgt: "5. Versioned Gating Traffic Switch (<2s)"
    Coord->>Src: "Bump version token (reject stale requests)"
    App->>Proxy: "Query (old route)"
    Proxy->>Src: "Request with old version token"
    Src-->>Proxy: "Reject stale token (app retries)"
    CDC->>Tgt: "Drain remaining in-flight writes"
    Coord->>Meta: "Update route -> Target Shard + new version token"
    Proxy->>Meta: "Fetch updated route & version token"
    Proxy->>Tgt: "Retry query with new token -> Success"
    Coord->>Src: "6. Deregister & drop old chunk"
```

## 3. Why This Choice & Trade-offs ("Why this over alternatives?")

### Alternatives Considered & Why Rejected
1. **Using Native MongoDB `mongos` / Built-in Sharding & In-Place Engine Upgrades:**
   - *Why rejected:* Native MongoDB lacked Stripe's strict tenant quota enforcement, query-shape restrictions (preventing self-inflicted bad queries), CDC-decoupled chunk movement without source read impact, and one-step major-version fork-lifting without intermediate version hops.
2. **Tailing the Source Shard's Local Oplog Directly During Migration:**
   - *Why rejected:* Reading the live primary/secondary oplog consumes read IOPS needed by user traffic and imposes a hard time ceiling based on the local oplog ring-buffer size; consuming from Kafka/S3 CDC decouples migration speed from source shard load.
3. **Live Row-by-Row Checksums Instead of Snapshot Correctness Checks:**
   - *Why rejected:* Running live verification queries across terabytes of data degrades production shard latency; comparing point-in-time snapshots performs verification completely out-of-band.

### Downsides & Operational Costs Accepted
- **Custom MongoDB Community Fork/Patch Maintenance:** Enforcing versioned gating inside the storage engine requires maintaining a custom patch on MongoDB Community across upgrades.
- **Bidirectional Replication Loop Complexity:** Supporting instant rollback via bidirectional replication requires careful write tagging in the replicator and idempotency guarantees to guarantee no infinite echo cycles.
- **Brief <2-Second Transient Rejection Window:** Clients must tolerate and retry brief stale-token rejections during Step 5 (which Stripe absorbs within standard product retry budgets).

### Industry & Cross-Company Comparison
- **GitHub MySQL 8.0 Upgrade (`01-github/01`):** GitHub upgraded its MySQL fleet via staged replica upgrades and controlled primary cutovers, whereas Stripe's Data Movement Platform fork-lifts chunks across *arbitrary* MongoDB versions in a single step by treating migrations and version upgrades as the exact same chunk-movement primitive.
- **Uber Shard Manager (`07-uber/02`) & OpenAI Habitat (`08-openai/01`):** Like Uber and OpenAI, Stripe separates routing/metadata control from data shards via a stateless proxy layer and metadata service, adding CDC-backed bidirectional replication and B-tree-sorted bulk loading tailored to MongoDB's storage engine.

## 4. Core Concepts Explained

### Concept 1: Versioned Gating (Fencing Tokens for Shard Cutover)
- **Mechanics:** Distributed cutovers risk **split-brain** if a slow proxy still sends writes to the source shard after migration logic believes traffic moved to the target. Versioned gating solves this with a monotonic version token stored on both the chunk metadata service and the shard itself. Once the source shard's token is bumped, it *synchronously rejects* any request carrying an older token—forcing stale proxies to refresh metadata and retry against the target.
- **Invariants:** A shard never serves a chunk request whose token is strictly older than its local chunk token; all writes admitted before the bump are drained before target traffic opens.
- **When to use:** Any live shard split, tenant move, or primary handoff where zero dual-write corruption is mandatory.

### Concept 2: B-Tree Insertion Order Optimization
- **Mechanics:** B-trees keep keys sorted across disk pages. Inserting random/UUID-ordered snapshot records scatters writes across the entire tree, triggering constant page reads, splits, and cache thrashing. Sorting bulk-import records by the primary/dominant index key makes insertions sequential along the rightmost/clustered leaf pages, keeping working pages hot in RAM.
- **Invariants:** Requires sorting capacity (memory/disk) upstream of the target shard, and is most effective when a dominant index order governs physical page layout.
- **When to use:** Large snapshot backfills (terabytes+) into B-tree engines (MongoDB WiredTiger, InnoDB, PostgreSQL).

### Concept 3: CDC-Decoupled Replication & Write Tagging
- **Mechanics:** Instead of coupling a migration replicator directly to the database primary, writes already captured in a durable CDC stream (Oplog -> Kafka -> S3) feed the target shard asynchronously. When bidirectional replication is enabled for rollback safety, each replicated mutation carries a metadata tag so the reverse replicator skips mutations it originated.
- **Failure Modes:** If tagging is stripped or misparsed, cyclical write loops rapidly duplicate load; lag monitoring is essential before bumping version tokens.

## 5. Interview Angle & Study Material

### How to Frame This in a System Design Interview
- **When to bring this up:** Designing multi-tenant sharded storage, zero-downtime database resharding/rebalancing, tenant isolation (noisy neighbor -> single-tenant promotion), or zero-downtime major DB upgrades.
- **30-Second Pitch:** *"To move terabytes across shards with zero downtime and zero source impact, use a 6-step Data Movement Platform: pre-build target indexes, bulk-load a snapshot sorted by B-tree key order (10× faster), tail mutations from an external Kafka/S3 CDC stream rather than the live source shard, verify via offline snapshots, and execute a <2-second version-token fencing cutover so stale proxies fail fast and retry safely on the target."*
- **Key Metrics to Cite:** 99.999% uptime at $1T volume; >5M QPS across 2,000+ shards; **10×** bulk-write speedup via B-tree sorting; **<2s** traffic switch; **1.5 PB** migrated reducing shards by **~75%**.

### Common Interviewer Follow-Up Questions & Answers
1. **Q:** *How do you prevent split-brain writes to the old shard from a proxy with stale routing cache during cutover?*
   **A:** Use **versioned gating (fencing tokens)**. Before updating the metadata service, the coordinator bumps the version token directly on the source shard. The source shard rejects any request with an older token, forcing the proxy to refresh its route from the chunk metadata service and retry on the target shard.
2. **Q:** *Why stream incremental changes from Kafka/S3 instead of tailing the source MongoDB oplog directly?*
   **A:** Tailing the live shard steals read IOPS from customer traffic and fails if bulk import takes longer than the source shard's local oplog retention window. Kafka + S3 provide virtually unbounded replay retention with zero read pressure on the live primary.
3. **Q:** *Why replicate bidirectionally after the bulk import, and how do you avoid infinite loops?*
   **A:** Bidirectional replication keeps the old source shard synced with post-cutover target writes so Stripe can immediately roll back traffic if regressions appear on the target. The replicator tags every mutation it writes so the opposite direction ignores already-replicated writes.

### Study Flashcards & Quiz Prompts
1. **Prompt / Front:** List the 6 steps of Stripe's Data Movement Platform migration lifecycle in order.
   **Answer / Rubric:** (1) Chunk migration registration + target index creation; (2) Sorted bulk snapshot import at time `T`; (3) Bidirectional CDC async replication (`>= T`); (4) Point-in-time snapshot correctness check; (5) Version-gated traffic switch (<2s); (6) Migration deregistration & source chunk drop.
2. **Prompt / Front:** Why did batching and engine tuning fail to speed up bulk data import, and what yielded the 10× breakthrough?
   **Answer / Rubric:** Unsorted records caused random B-tree page thrashing. Sorting snapshot data by the most common index attributes prior to insertion aligned writes with DocDB's B-tree structure, boosting write throughput 10×.
3. **Prompt / Front:** How did Stripe verify migration correctness without hurting live shard latency?
   **Answer / Rubric:** By comparing point-in-time snapshots between source and target shards out-of-band rather than executing live checksum scans against production primaries.

### Small-Scale & Side-Project Adaptation
- **1–3 Person Team Setup:** Do not build a custom database proxy or patch MongoDB/Postgres internals. For zero-downtime Postgres/Mongo upgrades or shard splits at smaller scale, use logical replication (Postgres `pg_logical` / AWS DMS / Debezium) with sorted initial `COPY` / `pg_restore`, validate row counts on read replicas, and execute cutover inside a brief connection-pooler pause (e.g., PgBouncer `PAUSE` / `RESUME` over <2 seconds) rather than custom fencing tokens.
