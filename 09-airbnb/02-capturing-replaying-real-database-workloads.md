# Beyond synthetic testing: capturing and replaying real database workloads at Airbnb

- **Company:** Airbnb
- **Blog Index:** https://airbnb.tech/
- **Primary Source Article:** [Beyond synthetic testing: capturing and replaying real database workloads at Airbnb](https://airbnb.tech/infrastructure/beyond-synthetic-testing-capturing-and-replaying-real-database-workloads-at-airbnb/)
- **Published:** 2026-10-06
- **Themes:** Reliability / Resilience / Migrations, Storage
- **Scale / Domain:** Fleet of hundreds of MySQL-compatible database clusters serving thousands of use cases at millions of QPS, de-risking MySQL 5.7 -> 8.0 upgrades and seasonal peak capacity planning.

---

## 1. The Problem & Trigger ("Why did they change?")

### Context & Scale
Airbnb's online persistence layer runs on hundreds of MySQL-compatible database clusters supporting thousands of product use cases at millions of queries per second (QPS). Operating at this scale requires validating major engine upgrades (such as MySQL 5.7 to 8.0), planning cluster capacity ahead of peak travel seasons, and reproducing subtle production latency or correctness incidents offline.

### Bottlenecks & Failure Modes
Airbnb's legacy approach—and standard database diagnostics—failed along three dimensions:

1. **Fragmented client-side capture:** Previously, each application language binding emitted query traces via its own logging framework into Kafka, followed by per-use-case processing and custom replayers. Maintaining capture across Airbnb's polyglot service-oriented architecture (SOA) had ambiguous ownership and scaled poorly.
2. **Incomplete transactional context:** The legacy observability-derived capture lacked sufficient session and ordering metadata to reconstruct full transactions faithfully. Without accurate transaction boundaries and statement ordering, replay could not verify query result equivalence across engine versions.
3. **Inadequacy of synthetic benchmarks & digests:**
   - Synthetic tools like `sysbench` only test imagined uniform workloads and miss real-world skew, joins, lock contention, and subtle engine behavior changes.
   - MySQL `performance_schema` digests abstract away literal values and parameters, making them insufficient to reproduce exact query plans or data-dependent latency spikes.

### Trigger for Change
Ahead of fleet-wide MySQL 5.7 -> 8.0 upgrades and peak-season capacity planning, Airbnb needed a **client-agnostic, zero-app-change** capture and replay platform capable of reproducing exact production concurrency, ordering, and results—and comparing outputs between two candidate engines—without ever leaking production PII into lower environments.

---

## 2. The Solution & Architecture ("What did they introduce?")

### Core Components & Patterns
All application-to-database traffic at Airbnb already passes through **ProxySQL** (a MySQL wire-protocol-aware proxy deployed as stateless Kubernetes pods). Airbnb built a three-stage in-house platform anchored on ProxySQL:

1. **Capture Plane — `ProxySQL` + `Log Mover` Sidecar:**
   - ProxySQL's built-in query rules selectively enable binary query logging for a single target cluster during a bounded test window with minimal overhead.
   - A **Log Mover** sidecar container inside each ProxySQL pod tails local binary query logs and ships them to encrypted cloud object storage, preventing local disk exhaustion.
2. **Offline ETL Plane — `Log Processor`:**
   - Because each stateless ProxySQL pod serves multiple backend clusters and interleaves concurrent connections, an offline batch job decodes binary logs and transforms them into clean per-cluster datasets:
     - **Demultiplexing & Transaction Reassembly:** Splits queries by backend cluster and reconstructs each transaction's statements in exact original execution order.
     - **5-Minute Timestamp Bucketing:** Groups queries per cluster and ProxySQL pod into 5-minute windows for fine-grained pacing control.
     - **Metadata Tagging:** Attaches cluster name, schema, username, and timestamp indexes.
     - **`last_insert_id` Query Rewriting:** Rewrites `INSERT` statements to inject the captured `last_insert_id` explicitly (e.g., `INSERT INTO users (name) VALUES ('bob')` -> `INSERT INTO users (id, name) VALUES (1, 'bob')`) so downstream reads relying on generated IDs do not diverge across engines with different auto-increment lock modes.
3. **Execution Plane — `Log Replayer` (`API Server` + `Replay Task Scheduler` + `Replay Task Workers`):**
   - **API Server:** Control plane backed by a persistent metadata DB and web UI where users configure source cluster, time range, target endpoints, and replay mode.
   - **Two Replay Modes:**
     - *Replay Only (Load Testing):* Targets one database at `1x`, `2x`, `3x` speed or a target QPS; tracks errors, per-digest latency histograms, and resource metrics.
     - *Replay and Compare (Compatibility Testing):* Executes identical traffic against two target databases (restored from the same snapshot) and diffs query result sets.
   - **Replay Task Scheduler:** Splits jobs into batches (1 task = 1 five-minute log file), pushes tasks to a managed queue with a shared future **"expected start time"**, and halts scheduling if cascading failures occur.
   - **Replay Task Workers:** Horizontally scalable up to **thousands of instances**. Workers pull tasks, download logs from object storage, wait for the shared barrier timestamp so all files start in lockstep, and pace queries by original relative timestamps scaled by the speed multiplier.

4. **Strict Data Governance & Security:**
   - Production traffic is treated as production PII: encrypted in transit/at rest, access restricted strictly to the database infrastructure team, logging enabled only for bounded test windows, and replays executed *only* inside production-equivalent environments (never copied to dev/staging).

### Data Flow & Lifecycle
1. An engineer enables ProxySQL query logging via query rules for a specific cluster and time window.
2. ProxySQL writes binary query logs to pod disk; the **Log Mover** sidecar streams them to encrypted cloud object storage.
3. The **Log Processor** decodes binary logs, demultiplexes by cluster, orders statements per transaction, rewrites `INSERT`s with captured `last_insert_id`, and writes 5-minute bucketed files + metadata back to object storage.
4. Through the **API Server** Web UI, an engineer launches a job (`Replay only` or `Replay and compare`) against production-equivalent targets restored from the same snapshot.
5. The **Replay Task Scheduler** enqueues batches of 5-minute file tasks stamped with a synchronized future `expected_start_time`.
6. Up to thousands of **Replay Task Workers** fetch their assigned files, synchronize on `expected_start_time`, and replay queries at `1x` or accelerated (`2x`/`3x`) inter-arrival spacing—logging latency histograms or result-set diffs.

### Before vs. After Comparison
| Dimension | Before (Legacy Architecture) | After (New Architecture) |
|---|---|---|
| **Capture Point** | Per-language client logging frameworks emitting to Kafka | Centralized **ProxySQL** layer (wire-protocol proxy) + **Log Mover** sidecar; zero application code changes |
| **Transaction Fidelity** | Incomplete trace context; could not reliably order or replay transactions | Full binary wire-level capture with per-transaction statement reassembly and 5-minute concurrency bucketing |
| **Auto-Increment Consistency** | Different engine `auto_increment` behaviors broke dependent reads during replay | **Log Processor** pins captured `last_insert_id` into rewritten `INSERT` statements to eliminate false positives |
| **Execution Modes & Scale** | Custom per-use-case replayers; no standardized multi-target diffing | Unified **Log Replayer** scaling to thousands of workers with `Replay only` (load/speedup) and `Replay and compare` (diffing) |
| **Governance & Blast Radius** | Ad-hoc Kafka pipelines with fragmented ownership | Encrypted object storage, DB-infra-only least privilege, bounded capture windows, and prod-equivalent-only replay |

### Architecture & Interaction Diagram
```mermaid
flowchart TD
    Apps["Application Services<br/>(Polyglot SOA)"] -->|"MySQL Wire Protocol"| ProxySQL["ProxySQL Pod<br/>(Stateless K8s Pool)"]
    ProxySQL -->|"Live Queries"| ProdDB[("Production MySQL<br/>Cluster")]
    ProxySQL -->|"Binary Query Logs<br/>(Cluster-Scoped Rule)"| LogMover["Log Mover Sidecar"]
    LogMover -->|"Encrypted Upload"| RawObj[("Cloud Object Storage<br/>Raw Binary Logs")]

    RawObj --> LogProc["Log Processor (Offline Job)<br/>1. Decode & Demux by Cluster<br/>2. Reorder Transactions<br/>3. Rewrite INSERT last_insert_id<br/>4. 5-Min Time Buckets"]
    LogProc --> CleanObj[("Cloud Object Storage<br/>5-Min Bucketed Datasets")]

    UI["Web UI / Engineer"] --> APISvr["Replay API Server<br/>(Control Plane + State DB)"]
    APISvr --> Sched["Replay Task Scheduler"]
    Sched -->|"Enqueue Tasks with<br/>Shared expected_start_time"| Queue[("Managed Message Queue")]

    Queue --> Workers["Replay Task Workers<br/>(Up to 1000s of Instances)"]
    CleanObj -->|"Fetch 5-Min Bucket"| Workers

    Workers -->|"Replay Only (1x / 2x / 3x)"| TargetA[("Candidate DB A<br/>(Prod-Equivalent Snapshot)")]
    Workers -->|"Replay & Compare (Diff Results)"| TargetB[("Candidate DB B<br/>(e.g., MySQL 8.0)")]
```

```mermaid
sequenceDiagram
    participant Sched as "Replay Task Scheduler"
    participant Q as "Message Queue"
    participant W1 as "Worker 1 (File t=0..5m)"
    participant W2 as "Worker 2 (File t=0..5m)"
    participant DB57 as "Target A (MySQL 5.7)"
    participant DB80 as "Target B (MySQL 8.0)"

    Sched->>Q: "Push Batch 1 tasks with expected_start_time = T0"
    W1->>Q: "Poll Task 1 (at T0 - 4s)"
    W2->>Q: "Poll Task 2 (at T0 - 1s)"
    Note over W1,W2: "Both workers fetch 5-min files from S3<br/>and sleep until barrier T0"
    par "Synchronized Replay at T0"
        W1->>DB57: "Execute query sequence (paced by delta_t / speed)"
        W1->>DB80: "Execute identical query sequence"
    and
        W2->>DB57: "Execute concurrent pod's queries"
        W2->>DB80: "Execute identical concurrent queries"
    end
    DB57-->>W1: "Result Set A"
    DB80-->>W1: "Result Set B"
    W1->>W1: "Compare results & record latency/diffs"
```

---

## 3. Why This Choice & Trade-offs ("Why this over alternatives?")

### Alternatives Considered & Why Rejected
1. **Synthetic Load Generators (`sysbench`) & `performance_schema` Digests:**
   - *Why rejected:* Synthetic tests cannot model real query distributions, skewed hot keys, complex joins, or duplicate cacheable queries. `performance_schema` digests strip literals and transaction order, making reproduction and correctness diffing impossible.
2. **Client-Side Application Logging to Kafka:**
   - *Why rejected:* Requires maintaining capture hooks across every programming language at Airbnb, fragments ownership between app and infra teams, and misses low-level transactional/wire context.
3. **Inline Live Production Mirroring (like Stripe's live DB mirroring):**
   - *Why rejected (implicitly via design choice):* Inline live mirroring couples production request paths/proxies to synchronous or async shadow fan-out and cannot easily accelerate traffic to `2x`/`3x` for capacity headroom testing. Offline bucketed replay lets Airbnb run repeatable experiments, bisect regressions (e.g., MySQL 5.7 with vs. without query cache), and multiply load (`+80%` writes) safely out-of-band.

### Downsides & Operational Costs Accepted
- **Not exercising native auto-increment generation:** By rewriting `INSERT` statements to pin `last_insert_id`, Airbnb explicitly sacrifices testing the target engine's native auto-increment ID generation during replay (to eliminate false-positive mismatches on subsequent reads).
- **Snapshot & production-equivalent environment overhead:** Accurate `Replay and compare` requires restoring two identical database snapshots in production-grade environments for every major test, plus managing sensitive PII governance.
- **Imperfect cross-bucket causality / state divergence on mutations:** Because non-idempotent writes mutate state over time, `Replay only` at `2x` speed or out-of-order edge cases across 5-minute boundaries can subtly diverge from exact production state unless starting from a fresh point-in-time snapshot.
- **Selective capture window discipline:** ProxySQL logging cannot run continuously across all clusters without storage and compliance cost; engineers must intentionally trigger bounded capture windows.

### Industry & Cross-Company Comparison
- **Airbnb (Offline ProxySQL Capture + Replay) vs. Stripe (Live Database Mirroring):** Stripe mirrors *live* production traffic asynchronously to shadow databases to continuously validate upgrades/schemas in real time; Airbnb captures at ProxySQL and replays *offline* from S3 buckets, sacrificing live continuous shadowing in exchange for **speed-scaling (`2x`/`3x` load testing)** and **deterministic bisection** (replaying the exact same 5-minute window multiple times across 5.7-cached, 5.7-uncached, and 8.0).
- **Airbnb vs. GitHub (MySQL 8.0 Upgrade):** GitHub relied heavily on staged replica upgrades, compatibility checks, and controlled primary cutovers; Airbnb paired MySQL 8.0 migration with wire-level `Replay and compare`, catching a **0.03s -> 2.6s** (5 MB -> 273 MB read) sorting regression in MySQL 8.0.20+ and implicit `LIMIT` ordering bugs without `ORDER BY` tiebreakers before touching production primaries.

---

## 4. Core Concepts Explained

### Concept 1: Wire-Protocol Proxy Capture vs. Application-Level Tracing
- **Mechanics:** Placing capture at a Layer-7 database proxy (ProxySQL) intercepts raw SQL statements, bind parameters, connection IDs, and transaction boundaries on the wire before they hit the DB—completely transparent to application code.
- **Invariants:** Every client connection must traverse the proxy; capture overhead must stay bounded (ring buffers / async local flush) so logging never stalls live DB queries.
- **Failure Modes:** If the proxy sits behind TLS termination or multiplexed connection pools without preserving session context, per-transaction ordering can scramble unless connection/thread IDs are logged accurately.
- **When to Use:** Polyglot microservice fleets where changing every app's DB driver is infeasible.

### Concept 2: Synchronized Distributed Replay (`expected_start_time` Barrier)
- **Mechanics:** Splitting logs into time-windowed files (5-minute buckets per proxy pod) allows thousands of stateless workers to replay in parallel. However, queue consumers pick up tasks with jitter. Assigning every task in a batch a future `expected_start_time` synchronizes all workers onto the same virtual clock before pacing queries by their original relative offsets (`delta_t / speed_factor`).
- **Invariants:** Workers must have synchronized wall clocks (NTP/chrony) and fetch their dataset from object storage *before* the `expected_start_time` arrives.
- **Failure Modes:** Clock skew across workers or slow S3 downloads past `expected_start_time` distort concurrency peaks; unthrottled retries during target saturation can cause cascading overload (prevented here by scheduler circuit-breaking).
- **When to Use:** Distributed load testing or traffic replay where preserving aggregate concurrency spikes matters as much as total QPS.

### Concept 3: Deterministic State Alignment (`last_insert_id` Pinning & Snapshot Equivalence)
- **Mechanics:** Replaying stateful write+read workloads requires both target databases to start from the **exact same snapshot** and produce **identical foreign keys**. Because MySQL 8.0's default `innodb_autoinc_lock_mode` (`2`, interleaved) assigns different auto-increment IDs than MySQL 5.7 (`1`, consecutive) under concurrency, rewriting `INSERT`s to inject the captured `last_insert_id` keeps subsequent `SELECT`/`UPDATE` queries aligned.
- **Invariants:** The target database must allow explicit insertion into `AUTO_INCREMENT` columns, and the initial DB snapshot must align with the start timestamp of the captured log window.
- **Failure Modes:** If production logs start *after* the snapshot timestamp, intervening mutations are missing (state drift); if non-deterministic queries lack `ORDER BY` + unique tiebreaker before `LIMIT`, result diffs will flag legitimate engine plan shifts (which is itself a valuable compatibility signal!).
- **When to Use:** Stateful database compatibility testing across major version upgrades or storage engine migrations.

---

## 5. Interview Angle & Study Material

### How to Frame This in a System Design Interview
- **When to bring it up:** Designing a **zero-downtime database upgrade pipeline**, **automated capacity planning / load-testing platform**, or **shadow traffic testing architecture**.
- **30-second pitch:** *"Synthetic tools like sysbench miss real query skew and subtle engine regressions. To de-risk upgrades and test capacity, we capture wire-level SQL at a stateless ProxySQL layer via a Log Mover sidecar, ETL the logs offline into transaction-ordered 5-minute buckets (pinning `last_insert_id` for determinism), and replay them across thousands of horizontally scaled workers synchronized via an `expected_start_time` barrier—supporting both `2x`/`3x` load tests and dual-target `Replay and compare` diffing."*
- **Key numbers to cite:** Hundreds of MySQL clusters, millions of QPS, 5-minute time buckets, up to thousands of replay workers. Real outcomes: caught a MySQL 8.0.20+ sorting regression jumping from **0.03s (5 MB)** to **2.6s (273 MB)**, surfaced non-deterministic `LIMIT` queries without unique `ORDER BY` tiebreakers, and found a cluster ceiling where **+80% write traffic** spiked commit latency **~500% (6 ms -> 34 ms)**.

### Common Interviewer Follow-Up Questions & Answers
1. **Q:** *Why not just replay captured queries directly against a staging database with anonymized data?*
   **A:** Anonymizing complex relational SQL payloads without breaking query plans, cardinality estimates, or foreign-key joins is extremely brittle, and copying production traffic into lower tiers widens PII exposure. Airbnb keeps captured logs encrypted with DB-infra-only least privilege, enables capture only for narrow test windows, and replays strictly inside production-equivalent isolated environments.
2. **Q:** *What happens if you replay a `2x` load test and `INSERT` statements conflict on primary keys or auto-increment IDs?*
   **A:** Each replay runs against an isolated database restored from a fresh snapshot matching the capture window. Because `Log Processor` pins `last_insert_id` from the original single production execution, each `INSERT` carries a unique primary key from that run. However, you cannot replay the *same* 5-minute write file twice against the *same* un-reset database without primary key collisions—and `2x` speed compresses inter-arrival gaps rather than duplicating rows.
3. **Q:** *How did replaying real traffic help debug the MySQL 5.7 -> 8.0 latency regression when multiple things changed at once?*
   **A:** Because MySQL 8.0 removed the query cache entirely, Airbnb used repeatable offline replay to bisect the regression: first replaying the exact 5-minute window against **5.7 with query cache**, then **5.7 without query cache** (exposing duplicate cacheable app queries), and finally **5.7-no-cache vs. 8.0** (isolating a MySQL 8.0.20+ row-sorting change from 5 MB to 273 MB per join).

### Study Flashcards & Quiz Prompts
1. **Prompt / Front:** Why did Airbnb choose ProxySQL + a Log Mover sidecar over application-level query logging to Kafka?
   **Answer / Rubric:** Application-level logging required maintaining hooks across multiple languages (poor ownership/scaling) and lacked complete wire-level transactional context. ProxySQL sits transparently on the MySQL wire path for all apps, supports per-cluster selective rules, and requires zero application code changes.
2. **Prompt / Front:** Why does the Log Processor rewrite `INSERT` statements to explicitly set `last_insert_id`, and what is the accepted trade-off?
   **Answer / Rubric:** Different engines or `innodb_autoinc_lock_mode` settings assign different auto-increment IDs under concurrency, causing subsequent reads referencing the captured ID to fail or return wrong rows. Pinning `last_insert_id` prevents false-positive comparison diffs, at the cost of not exercising the target DB's native auto-increment allocator.
3. **Prompt / Front:** How do thousands of stateless Replay Task Workers reproduce real-world concurrent load spikes without centralized lockstep coordination per query?
   **Answer / Rubric:** Logs are bucketed into 5-minute files per cluster and ProxySQL pod. The Scheduler stamps all tasks in a batch with a single future `expected_start_time`. Each worker downloads its file early, sleeps until `expected_start_time`, and then paces queries locally using original relative timestamps divided by the speed factor (`1x`, `2x`, `3x`).

### Small-Scale & Side-Project Adaptation
- **1–3 person team:** Skip building a distributed ProxySQL log pipeline and thousand-worker replayer. On PostgreSQL, use **pgReplay** or **pgBadger** over slow/sampled query logs; on MySQL/RDS, temporarily enable `general_log` (or RDS Performance Insights / MySQL Enterprise Audit / ProxySQL query log for 15 minutes) into a separate S3 bucket.
- **Lightweight replay:** For read-heavy compatibility checks (e.g., Postgres 14 -> 17 or MySQL 5.7 -> 8.0), take a cloud DB snapshot clone, run a simple Python `asyncio` or Go script reading captured SQL from object storage with `EXPLAIN ANALYZE` or row-hash comparisons—focusing first on your top 50 highest-QPS or slowest query digests.
