# Database Mirroring: How Stripe tests database changes with production traffic

- **Company:** Stripe
- **Blog Index:** https://stripe.dev/blog/topic/engineering
- **Primary Source Article:** [Database Mirroring: How Stripe tests database changes with production traffic](https://stripe.dev/blog/database-mirroring-how-stripe-tests-database-changes-with-production-traffic)
- **Published:** 2026-12-15
- **Themes:** Reliability / Resilience / Migrations, Storage
- **Scale / Domain:** DocDB multi-tenant MongoDB across 2,000+ shards supporting 99.999% API availability; ~20 TB shard bootstrapped and caught up in ~9 hours (down from days); ~4.5× higher node-copy throughput via chained chunk forwarding.

## 1. The Problem & Trigger ("Why did they change?")

### Context & Scale
Stripe's **DocDB** platform runs multi-tenant MongoDB databases across **2,000+ shards** while sustaining **99.999% API availability**. Multiple Stripe products frequently share a single shard, competing for WiredTiger cache, CPU, and storage I/O.

Before rolling out MongoDB major/minor upgrades, storage-engine tuning parameters, or instance downsizing, Stripe relied on synthetic load tests in staging followed by gradual canary rollouts on low-impact production shards.

### Bottlenecks & Failure Modes
1. **Synthetic Staging Blind Spots:** Staging workloads could not reproduce a specific shard's exact multi-tenant resource contention—such as bursty writes from one product slowing reads for another, hot-document updates vs. uniformly spread writes, or unique index/dataset memory footprints.
2. **Slow Multi-Terabyte Provisioning:** Bootstrapping a full mirror shard by copying records or transferring files from a single seed node to every replica simultaneously saturated outbound network bandwidth, taking **days** for large (~20 TB) shards.
3. **Stateful Protocol Dependencies in Traffic Shadowing:** Simple stateless HTTP/command cloning breaks on database traffic:
   - `getMore` batches reference a shard-specific **cursor ID** returned by an earlier `find` command.
   - Multi-statement **transactions** require strict per-session sequential ordering before `commit` or `abort`.
4. **Silent Side-Effect Leaks into CDC:** Mirrored writes generate real MongoDB oplog entries on the mirror shard; shared Change Data Capture (CDC) pipelines scanning collections across shards could mistake mirrored writes for duplicate business events.

### Trigger for Change
Staged production rollouts meant Stripe only discovered workload-specific regressions *after* live customer traffic hit a changed shard. Stripe needed an automated **Database Mirroring** system to validate upgrades, hardware downsizing, and storage-engine tuning under exact live production traffic with zero impact on customer responses.

## 2. The Solution & Architecture ("What did they introduce?")

### Core Components & Patterns
1. **Chained Seed-Node Bootstrapping & Offline Catalog Rewrite:**
   - Restores a point-in-time snapshot onto an initial **seed node**, stops MongoDB, and rewrites `_mdb_catalog` offline to assign distinct database names and a new shard identity (bypassing MongoDB's lack of an in-place rename-DB command—explicitly unsafe for live production DBs).
   - Populates remaining replica-set nodes using **chained file-chunk forwarding** (each node forwards chunks to the next before finishing its own download), increasing per-node copy throughput **~4.5×** vs. star copying from the seed.
2. **Oplog Catch-Up & Index Synchronization:**
   - Replays source oplog mutations since snapshot time `T` and syncs indexes (preventing skewed query plans or unique-index write divergence) until replication lag drops **under 2–3 seconds**, preparing an ~20 TB shard in **~9 hours** (down from days).
3. **Stateful Mirroring Inside the Database Proxy:**
   - The database proxy asynchronously shadows supported requests to the mirror (rewriting database names) and records mirror latency/errors out-of-band while returning *only* source shard responses to applications.
   - **Cursor Mapping (`find` / `getMore`):** Maps `source_cursor_id -> mirror_cursor_id` and rewrites `getMore` requests; if a client calls `getMore` before the mirror finishes its `find`, the shadow path waits briefly and skips/logs on timeout without delaying the source request.
   - **Dedicated Transaction Workers & Sessions:** Assigns each mirrored transaction its own mirror database session and dedicated worker that replays operations strictly in order before sending `commit` or `abort`, cleaning up on timeout.
4. **CDC Side-Effect Tagging:**
   - Mirrored writes are explicitly **tagged** so Stripe's shared CDC system filters them out and downstream subscribers never observe duplicate events.

### Data Flow & Lifecycle
1. **Bootstrap & Catch-Up (~9 Hours for ~20 TB):** Snapshot restores onto the seed node -> offline `_mdb_catalog` rewrite gives the mirror its own shard/DB identity -> chained chunk forwarding populates replica nodes (4.5× faster) -> oplog catch-up + index sync closes lag to `<2–3 seconds`.
2. **Cutover to Live Mirroring:** Operator enables asynchronous mirroring in the database proxy and stops oplog synchronization shortly afterward; live mirrored requests now drive the experiment independently.
3. **Live Request Execution:**
   - Application sends `insert` / `find` / `getMore` / transaction commands to the proxy.
   - Proxy forwards synchronously to the **source shard** and returns the source response immediately.
   - In parallel/background, the proxy rewrites DB names (and maps cursor IDs or dispatches ordered transaction workers) to execute on the **mirror shard**, recording latency, errors, CPU, cache, and storage telemetry.
4. **Observed Production Wins:**
   - *Instance Rightsizing:* Validated smaller instance sizes under live bursts before downsizing multiple production shards.
   - *Cache Eviction Tuning:* Lowered `eviction_dirty_target` (leaving `eviction_dirty_trigger` unchanged) on the mirror so background workers evicted dirty cache pages earlier during write bursts, avoiding application-thread eviction stalls.

### Before vs. After Comparison
| Dimension | Before (Staging Synthetic Tests + Canary Rollouts) | After (Production Database Mirroring) |
|---|---|---|
| **Workload Fidelity** | Synthetic staging traffic; missed multi-tenant burst and hot-key contention until canary rollout | Exact live production query mix, concurrency, index pressure, and multi-tenant contention |
| **Mirror Provisioning Speed** | Record-by-record or star copy from seed took **days** | Chained chunk forwarding (**4.5×** throughput) + oplog catch-up prepares **~20 TB in ~9 hours** |
| **Stateful Protocol Fidelity** | Naive cloning broke `getMore` cursors and out-of-order transaction commits | Proxy translates `source -> mirror` cursor IDs and serializes transactions on dedicated session workers |
| **Downstream Safety** | Risk of duplicate CDC side effects or customer-visible slowdowns | Asynchronous out-of-band execution; tagged mirror writes filtered by shared CDC |
| **Capacity & Engine Tuning** | Conservative overprovisioning; risky live `eviction_dirty_target` experiments | Data-backed shard downsizing and validated burst-eviction tuning before touching production |

### Architecture & Interaction Diagram
```mermaid
flowchart TD
    App["Product Application"] -->|"Query / Cursor / Txn"| Proxy["Go Database Proxy"]
    Proxy -->|"1. Synchronous Live Path<br/>(Returns Response to App)"| Source[("Source DocDB Shard<br/>(Production)")]

    subgraph Shadow["Asynchronous Mirroring Path (Out-of-Band)"]
        Proxy -->|"2a. Stateless Write/Read<br/>(Rewrite DB Name + Tag Write)"| Mirror[("Mirror DocDB Shard<br/>(Test Version / Smaller Instance / Tuned Cache)")]
        Proxy -->|"2b. find / getMore<br/>(Map Source -> Mirror Cursor ID)"| CursorMap["Cursor ID Mapping & Waiter"]
        CursorMap --> Mirror
        Proxy -->|"2c. Multi-Op Txn<br/>(Ordered Session Worker)"| TxnWorker["Dedicated Txn Worker"]
        TxnWorker --> Mirror
    end

    Source -->|"Oplog Catch-Up (<2-3s Lag)<br/>Before Proxy Enable"| Mirror
    Mirror -->|"Oplog (Tagged Writes Filtered Out)"| CDC["Shared CDC Pipeline<br/>(Drops Mirror Copies)"]
    Mirror -->|"Latency, Errors, Cache & CPU Metrics"| Obs["Experiment Telemetry"]
```

## 3. Why This Choice & Trade-offs ("Why this over alternatives?")

### Alternatives Considered & Why Rejected
1. **Synthetic Load Generation in Staging + Gradual Canary Shard Rollouts:**
   - *Why rejected:* Staging misses multi-tenant interference, real index cardinality, and hot-document lock/cache patterns. Even canarying on low-impact shards risks a real customer outage if a regression only triggers under high-throughput bursts.
2. **Offline Capture & Replay (Record Logs -> Replay Later):**
   - *Why rejected:* Capturing and storing petabyte-scale query logs for later replay adds heavy storage/pipeline overhead and still struggles to synchronize initial snapshot state vs. live mutations cleanly compared to real-time proxy shadowing after oplog catch-up. (Note: Airbnb's `09-airbnb/02` uses offline capture-and-replay for capacity/upgrade testing, illustrating the complementary trade-off.)
3. **Star-Topology Copying from Seed Node to Replica Members:**
   - *Why rejected:* Simultaneously copying a 20 TB snapshot from one seed node to multiple replicas saturates the seed's outbound NIC, stretching setup to days instead of hours.

### Downsides & Operational Costs Accepted
- **Duplicate Infrastructure Cost During Experiments:** Standing up an independent full-size (or candidate-size) multi-node mirror shard for ~20 TB datasets consumes significant compute and disk while an experiment runs.
- **Imperfect Divergence Over Time:** Because oplog sync stops once live proxy mirroring starts (and skipped/timed-out cursors or unsupported requests diverge), the mirror is *representative* for performance testing rather than an exact replica of source state indefinitely.
- **Offline `_mdb_catalog` Rewrite Fragility:** Renaming databases by editing MongoDB's internal `_mdb_catalog` offline is explicitly non-standard (Stripe warns never to use it on live production databases) and must be maintained across MongoDB storage format updates.
- **Shard-Wide Granularity (Currently):** Mirroring currently clones whole shards rather than individual collections (Stripe's next milestone is cross-shard **selective mirroring**).

### Industry & Cross-Company Comparison
- **Airbnb Real DB Workload Replay (`09-airbnb/02`):** Airbnb captures production database traffic and replays it offline against test clusters to validate upgrades and capacity; Stripe mirrors *live in-flight* requests directly from its Go database proxy, eliminating log-storage lag and testing real-time multi-tenant bursts.
- **Uber Failover Testing (`07-uber/03`):** Both Stripe and Uber reject trusting synthetic staging alone for 99.999% reliability—Stripe mirrors live DB traffic onto isolated candidate shards, while Uber injects controlled failover drills in production with Muttloader.

## 4. Core Concepts Explained

### Concept 1: Stateful Traffic Shadowing (Cursors & Transactions)
- **Mechanics:** Stateless HTTP mirroring simply duplicates requests. Stateful DB protocols carry cross-request dependencies: `find` allocates an ephemeral server-side cursor ID required by subsequent `getMore` calls, and transactions bind operations sequentially to a session until `commit`/`abort`. A mirroring proxy must maintain **ephemeral protocol-translation state** (`source_cursor -> mirror_cursor`, per-transaction ordered workers) while keeping failures/timeouts strictly isolated from the live path.
- **Invariants:** Shadow timeouts or missing cursor mappings drop *only* the mirrored operation and log telemetry—never blocking or failing the primary user request.

### Concept 2: Chained Pipelined Replication vs. Star Fan-Out
- **Mechanics:** When replicating `20 TB` from 1 seed node to `N` replicas over fixed NIC bandwidth `B`, star copying limits each node to `B / N` throughput. In **chained forwarding** (`Seed -> Node 1 -> Node 2 -> ...`), each node streams received file chunks onward *before* its own full copy completes, utilizing every node's outbound NIC concurrently and delivering **~4.5×** higher per-node throughput.
- **When to use:** Seeding large caches, container images, ML weights, or multi-terabyte database replicas across homogeneous datacenter links.

### Concept 3: WiredTiger Dirty Cache Eviction (`eviction_dirty_target` vs. `trigger`)
- **Mechanics:** In MongoDB's WiredTiger storage engine, writes modify in-memory cache pages ("dirty pages"). Background eviction threads flush dirty pages above `eviction_dirty_target`. If write bursts push dirty memory past the higher `eviction_dirty_trigger`, **application request threads are drafted to evict pages synchronously**, causing sudden write-latency spikes. Lowering `target` starts background flushing earlier to absorb bursts cleanly.

## 5. Interview Angle & Study Material

### How to Frame This in a System Design Interview
- **When to bring this up:** Designing safe database upgrade validation, instance rightsizing, storage-engine tuning, or "how do you test a stateful storage change without risking 99.999% availability?"
- **30-Second Pitch:** *"Synthetic staging tests miss multi-tenant burst contention and hot-key cache pressure. To test DB upgrades or smaller instances safely, bootstrap an isolated mirror shard from a snapshot using chained node-copying (4.5× faster) plus oplog catch-up, then shadow live production queries asynchronously from the DB proxy—translating cursor IDs, serializing transactions per session worker, and tagging mirrored writes so CDC filters them out."*
- **Key Metrics to Cite:** 2,000+ shards at 99.999% uptime; ~20 TB shard prepped in **~9 hours** (vs. days); **~4.5×** chained copy speedup; `<2–3s` lag handoff; validated shard downsizing & `eviction_dirty_target` burst tuning.

### Common Interviewer Follow-Up Questions & Answers
1. **Q:** *If you shadow a `find` followed by `getMore` to a mirror shard, why does naive request copying fail?*
   **A:** The source and mirror shards execute `find` independently and mint different internal cursor IDs. Sending the source's cursor ID in `getMore` to the mirror fails. The proxy must store a `source_cursor_id -> mirror_cursor_id` map, rewrite `getMore`, and wait/skip safely if `getMore` races ahead of the mirror's `find`.
2. **Q:** *How do you keep mirrored writes from triggering duplicate emails, webhooks, or billing events in downstream CDC pipelines?*
   **A:** Even though the proxy discards the mirror's response, the mirror still writes to its local oplog. Stripe tags every mirrored write so the shared CDC reader recognizes and drops mirror-originated oplog events before subscribers ever see them.
3. **Q:** *Why not just keep oplog replication running instead of mirroring requests through the proxy?*
   **A:** Oplog replication only replays *writes*—it does not test *read queries*, cursor scans, query planner behavior, lock/cache contention between concurrent reads and writes, or proxy-to-database latency under real request concurrency.

### Study Flashcards & Quiz Prompts
1. **Prompt / Front:** How did Stripe cut mirror shard bootstrapping time from days to ~9 hours for a ~20 TB shard?
   **Answer / Rubric:** Restored a snapshot onto a seed node, rewrote `_mdb_catalog` offline for a new shard identity, and distributed files to remaining replica nodes via **chained chunk forwarding** (~4.5× faster than star copy) before catching up via the oplog to `<2–3s` lag.
2. **Prompt / Front:** How does the proxy prevent transaction operations and `commit` from arriving out of order on the mirror?
   **Answer / Rubric:** It assigns each mirrored transaction an independent mirror database session and dedicated worker that executes operations sequentially one at a time before issuing `commit` or `abort` (with timeout cleanup).
3. **Prompt / Front:** Distinguish `eviction_dirty_target` from `eviction_dirty_trigger` in Stripe's cache-tuning case study.
   **Answer / Rubric:** `eviction_dirty_target` starts background cache eviction; `eviction_dirty_trigger` is the higher threshold where application request threads must synchronously help evict pages (spiking latency). Lowering `target` gave burst headroom without changing `trigger`.

### Small-Scale & Side-Project Adaptation
- **1–3 Person Team Setup:** Avoid building custom proxy cursor/transaction translators. Use managed read-only replicas or Postgres `pg_replay` / `goreplay` against a snapshot-restored staging instance for read/upgrade validation, or leverage cloud-native blue/green database clones (e.g., AWS RDS Blue/Green Deployments or Aurora Fast Clones) for zero-risk schema and engine testing.
