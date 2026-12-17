# Rapidly scaling online storage to serve over 1 billion ChatGPT users (Part II)

- **Company:** OpenAI
- **Blog Index:** https://openai.com/news/engineering/
- **Primary Source Article:** [Rapidly scaling online storage to serve over 1 billion ChatGPT users (Part II)](https://openai.com/index/scaling-storage-one-billion-users-part-two/)
- **Published:** October 23, 2026
- **Themes:** Caching, Storage, Reliability / Resilience / Migrations
- **Scale / Domain:** Habitat’s Azure Cosmos DB & caching layer serving >500 PB and >70M RPS (>20M QPS in largest Cosmos DB account, >90% reads) across 40 regions; global read p50 dropped 12x from ~120 ms to ~10 ms; CDC pipeline captures millions of changes/sec across >100 Kafka topics

## 1. The Problem & Trigger ("Why did they change?")

### Context & Scale
Part I covered how OpenAI pulled Habitat into a standalone proxy service (Python, then Rust). Part II tackles the storage, multi-tenancy, and global read-latency challenges beneath Habitat—primarily **Azure Cosmos DB**, where OpenAI’s largest single account stores **tens of petabytes** and serves **>20 million QPS** (within Habitat’s total footprint of **>500 PB**, **>70M RPS**, and **>90% read traffic** across **40 geographic regions**).

### Bottlenecks & Failure Modes
OpenAI went through a three-phase multi-tenancy journey and confronted severe global scale failures:
1. **Phase I Multi-Tenant Container Breakdowns:**
   - *Logical Partition Key Collisions:* Exposing partition-key choice (`user_id`, `workspace_id`) directly to callers meant unrelated product features collided on the same logical key, sharing Cosmos DB’s 10K RU/s logical-key cap.
   - *Physical Partition Noisy Neighbors:* Cosmos DB enforces throughput limits per *physical* partition, which hosts many colocated logical keys. A niche feature spike throttled unrelated keys on the same physical partition—disrupting core login and signup flows.
   - *Weak Partitions (Storage-Growth Throughput Shrinkage):* Cosmos DB splits a physical partition in two when storage exceeds its size limit while keeping total container RU/s fixed—halving per-partition RU/s (e.g., `10K RU/s -> 5K RU/s × 2`). Blob-like storage growth silently starved active workloads of throughput even when QPS never rose.
2. **Phase II Single-Tenant Container Sprawl Breakdowns:**
   - Moving every major feature to dedicated containers stopped site-wide noisy-neighbor outages, but destroyed **aggregate load smoothing**. A new feature jumping from `1K RU/s` in dogfooding to `1M RU/s` at launch represented a 10,000% spike on an isolated `10K RU/s` container (causing launch-day SEVs), whereas on a `100M RU/s` shared container it was only 5% of headroom. Every product team had to become a Cosmos DB capacity planner, which failed organizationally.
3. **Late-2024 Regional Outage & Failback Connection Stampede:**
   - When a power outage struck a primary Azure region, OpenAI discovered their largest accounts would take **several hours** to fail over—a scale neither OpenAI nor Azure had ever tested. A month later, failing back triggered a **second outage**: gateway-mode Cosmos DB clients immediately opened connections and routed traffic back to the original region even while only a subset of physical partitions had returned, stampeding the gateway.
4. **Global Cross-Region Read Latency (~120 ms p50):**
   - Compute and storage capacity often lived in different regions, forcing cross-region RTTs that pushed global read p50 to **~120 ms** and forced product teams into ad hoc client caching/batching workarounds.

### Trigger for Change
Neither naive shared containers nor per-feature single-tenant containers could scale organizationally or survive >20M QPS regional failovers and global user latency expectations. OpenAI needed **co-engineered multi-tenancy primitives with Azure**, a **multi-layered global read acceleration architecture** (selective replication + CDC-invalidated Valkey caching + Rust proxy), and **an autonomous multi-region CDC platform**—while beginning an in-house **RocksDB Cloud + Raft** successor for bulky data types.

## 2. The Solution & Architecture ("What did they introduce?")

### Core Components & Patterns
- **Phase III Co-Engineered Multi-Tenancy by Default (with Azure Cosmos DB):**
  - **Hot Key Throttling:** Throttles the hottest individual keys first so one runaway tenant cannot exhaust an entire physical partition’s RU/s.
  - **Request-Tiering QoS:** Assigns offline/bulk workloads (extracts, bulk inserts) lower priority so they are throttled before interactive end-user requests.
  - **Improved Cosmos DB Serverless Mode:** Azure and OpenAI co-built an enhanced serverless tier raising the physical-partition ceiling from `5K RU/s` back to **`10K RU/s`** and adding **RU-usage-based partition splits** alongside storage-based splits—eliminating weak partitions and manual RU provisioning so Habitat could safely return to **multi-tenant shared containers by default** with zero recent provisioning/noisy-neighbor incidents.
- **Co-Managed Cloud Operations Model:** Joint OpenAI–Azure engineering Channels/Teams, direct cross-org paging, shared telemetry down to physical storage layers, production-sized non-prod test accounts, gateway metadata caching/load protection, and VPC isolation between critical online traffic and offline workloads.
- **Three-Pillar Global Read Optimization (120 ms -> 10 ms p50):**
  1. **Geo-Colocation & Selective Global Replication:** Stores data near users when datacenter capacity/power allows (and for data residency), and broadly replicates only the smallest, most latency-critical datasets (e.g., authentication metadata) across **all 40 regions** (or one per continent), backed by Habitat’s transparent data-movement/routing layer.
  2. **CDC-Invalidated Lookaside Caching (Valkey):** Places **Valkey** caches near compute in each region for the small hot working set. Rather than relying solely on TTLs (staleness vs. hit-rate dilemma) or error-prone app-side write invalidations (race conditions with cross-region DB replication), a global CDC service reads Cosmos DB’s **change feed** and broadcasts cache invalidations to regional Valkey clusters within seconds—inspired by Meta’s **TAO**.
  3. **Rust Proxy Rewrite:** Cuts Habitat proxy serialization/CPU overhead (Part I). Together, these three pillars dropped global read p50 **12x**, from **~120 ms to ~10 ms**.
- **Managed Multi-Region CDC Platform:** Abstracts away Cosmos account discovery, container partition leases, and worker scaling behind a callback registration API. Captures **millions of changes/sec** across thousands of containers and millions of partitions into **>100 Kafka topics**. Uses lower-priority reads against replica regions to protect online latency, in-memory batched Cosmos SDK checkpointing, **dead-letter queues (DLQs)** to stop head-of-line blocking, and automatic region failover.
- **Next-Gen In-House Storage (Preview):** Building an exabyte-scale system combining **RocksDB Cloud** (from Rockset) + **Raft** with disaggregated storage and physical replication to slash flash capacity requirements for bulky Habitat data types (trading lower peak QPS for far better storage density).

### Data Flow & Lifecycle
1. **Read Path (90%+ of Traffic):** Product client -> Habitat (Rust) -> checks regional **Valkey** cache -> on hit, returns in single-digit ms. On miss, Habitat checks its routing/data-movement table for the nearest replica (40-region auth accounts or regional account), reads from Cosmos DB, and populates Valkey.
2. **Write & Multi-Tenant Enforcement Path:** Writes route to the authoritative Cosmos DB container (default multi-tenant container). Cosmos applies **hot-key throttling** and **QoS priority tiering** (protecting interactive requests over bulk jobs) and auto-splits physical partitions on *both* storage and RU pressure.
3. **CDC Invalidation & Downstream Fan-Out:** Cosmos DB writes emit to the **Change Feed** -> Habitat’s multi-region CDC workers (reading from secondary replicas at low priority, batching checkpoints in memory) push events to **>100 Kafka topics** and issue **Valkey cache invalidations** globally within seconds (routing permanent failures to DLQs).

### Before vs. After Comparison
| Dimension | Before (Phase I/II Cosmos + Uncached Cross-Region) | After (Phase III Co-Managed Multi-Tenancy + Layered Read Stack) |
|---|---|---|
| **Tenancy & Provisioning** | Shared container (noisy neighbors + weak partitions) -> single-tenant containers (10,000% launch spikes, SEVs) | Multi-tenant by default with **hot-key throttling**, **QoS tiers**, and **10K RU/s RU-splitting serverless** |
| **Cloud Provider Operations** | Standard managed-service ticket boundary; untested multi-hour failover & failback stampede | Co-managed ops: direct cross-org paging, prod-sized test accounts, gateway metadata caching, VPC split |
| **Global Read p50 Latency** | ~120 ms p50 across cross-region compute/storage topology | **~10 ms p50 (12x improvement)** via selective 40-region replication + regional Valkey + Rust proxy |
| **Cache Consistency Strategy** | App-level caches or simple TTLs (high staleness or low hit rate + race conditions) | TAO-style **CDC-driven invalidation** via Cosmos Change Feed propagating globally within seconds |
| **CDC Operations** | Per-team manual Cosmos account/region/lease plumbing; unbatched SDK checkpoints | Unified callback CDC platform (>100 Kafka topics, millions/sec, replica reads, DLQs, batched checkpoints) |

### Architecture & Interaction Diagram
```mermaid
flowchart TD
    subgraph Region["Serving Region (Compute-Local)"]
        Client["OpenAI Product Service"] --> Hab["Habitat Service (Rust)<br/>(Routing, ACL, Data-Movement Map)"]
        Hab -->|"1. Lookaside Read"| Valkey[("Valkey Regional Cache")]
        Hab -->|"2. Miss / Write (QoS Tiered)"| Cosmos[("Azure Cosmos DB<br/>(Shared Multi-Tenant Serverless:<br/>Hot-Key Throttle + 10K RU Splits)")]
    end

    subgraph Global["Multi-Region Replication & CDC Invalidation"]
        Cosmos -->|"Sync / Async Geo-Replication<br/>(40 Regions for Auth/Hot Metadata)"| RepCosmos[("Cosmos DB Replica Regions")]
        RepCosmos -->|"Low-Priority Change Feed<br/>(Batched Checkpoints)"| CDC["Managed CDC Worker Fleet<br/>(Control Plane + Lease Mgmt)"]
        CDC -->|"Invalidate Keys (Seconds)"| Valkey
        CDC -->|"Millions Changes/Sec"| Kafka["100+ Kafka Topics<br/>(Indexes, Rockset, Analytics)"]
        CDC -.->|"Poison Messages"| DLQ[("Dead Letter Queue")]
    end
```

## 3. Why This Choice & Trade-offs ("Why this over alternatives?")

### Alternatives Considered & Why Rejected
1. **Single-Tenant Containers per Feature/Service (Phase II):**
   - *Why considered:* Eliminated cross-feature noisy neighbors and partition-key collisions cleanly.
   - *Why rejected:* Destroyed statistical multiplexing—small dogfooding containers (`10K RU/s`) crashed on `1M RU/s` launch days, and delegating capacity planning to every product team failed organizationally.
2. **Existing Azure Cosmos DB Serverless Mode (Unmodified):**
   - *Why considered:* Automatically scaled storage without manual RU provisioning, fixing weak partitions.
   - *Why rejected:* Capped physical partitions at `5K RU/s` and only split on *storage* size, starving high-QPS/small-storage workloads until Azure co-engineered `10K RU/s` and RU-based splits.
3. **Pure TTL Caching or Synchronous App-Side Cache Invalidation:**
   - *Why considered:* Far simpler to implement than a global multi-region CDC invalidation pipeline.
   - *Why rejected:* Short TTLs tank hit rates; long TTLs serve stale data; app-side invalidations race with async database replication and leave permanent stale entries on partial write failures.
4. **Full Global Replication of All 500+ PB Across 40 Regions:**
   - *Why considered:* Gives local read latency for every dataset everywhere.
   - *Why rejected:* Physical datacenter space, power, and cooling constraints in serving regions make replicating 500+ PB everywhere impossible—requiring a deliberate split between compute-capacity allocation and selective small-dataset replication.

### Downsides & Operational Costs Accepted
- **Loss of Strict Managed-Service Abstraction ("Co-Managed" Burden):** At >20M QPS in one account, managed services exhibit unique failure modes; OpenAI and Azure had to maintain dedicated production-sized non-prod accounts, custom SDK patches (batched checkpoints), and direct cross-company paging.
- **Seconds of Cache Staleness Window:** CDC-driven invalidation is asynchronous, accepting a few seconds of eventual consistency for cached reads unless callers bypass cache.
- **Uncached Tail Reads Still Hit Cross-Region Storage:** While p50 dropped to ~10 ms, cache misses on non-replicated bulky data still pay cross-region network RTTs—motivating OpenAI’s upcoming disaggregated **RocksDB Cloud + Raft** system.
- **Lower Peak QPS Trade-off in Future Engine:** The in-development RocksDB Cloud + Raft backend explicitly trades peak QPS for disaggregated flash efficiency to handle bulky data types.

### Industry & Cross-Company Comparison
- **TAO-Style CDC Cache Invalidation (Meta TAO & LinkedIn Venice):** Like Meta’s TAO (using MySQL binlog/Wormhole invalidations) and LinkedIn’s Venice/Espresso change streams, OpenAI uses the database’s authoritative change feed to invalidate regional caches rather than trusting app-level dual-writes.
- **Co-Engineered Cloud Primitives (Spotify / Airbnb / Netflix):** Mirrors how hyperscale cloud consumers hit ceilings in managed services (e.g., OpenAI co-developing RU-based serverless splits and batched CDC checkpoints with Azure, much like Netflix’s deep AWS/Cassandra collaboration).
- **Workload Prioritization & Hot-Key Shedding:** Parallels DynamoDB adaptive capacity + global admission control and Stripe/Meta’s QoS tiering to ensure batch backfills never starve interactive logins.

## 4. Core Concepts Explained

### Concept 1: "Weak Partitions" in Partitioned Provisioned Databases
- **Mechanics:** Provisioned throughput (`R` RU/s) is divided roughly evenly across `P` physical partitions (`R / P` each). When a partition exceeds its storage cap (e.g., 50 GB), the engine splits it into two physical partitions (`P -> P + 1`), keeping `R` unchanged.
- **Failure Mode:** Each child partition now holds half the throughput (`10K -> 5K RU/s`). Simply storing *more cold blob data* silently degrades active read/write capacity until requests throttle—solved by RU-aware auto-splitting (serverless) or coupling throughput scaling to partition count.

### Concept 2: Statistical Multiplexing vs. Isolation (Aggregate Growth Smoothing)
- **Mechanics:** Pooling 100 workloads in one `100M RU/s` shared container lets random bursts and new launches average out (a `1M RU/s` launch uses just 5% of a 20% headroom buffer). Giving each workload its own `10K RU/s` container turns that same launch into a 100x overload.
- **Lesson:** Multi-tenancy is vastly cheaper and safer for unpredictable launches *if and only if* the engine provides **per-key throttling** and **QoS priority tiers** to contain noisy neighbors.

### Concept 3: CDC-Driven Cache Invalidation vs. App-Side Invalidation
- **Mechanics:** When Service A writes to Region 1 DB and simultaneously deletes a key in Region 2’s Valkey cache, the cache delete can arrive *before* Region 1->2 DB replication finishes—causing another reader in Region 2 to immediately refill Valkey with the *old* value!
- **Why CDC Wins:** Reading the Change Feed at the storage layer (or replica) triggers invalidation *after* the mutation is committed and replicated, converging regional caches within seconds without dual-write race conditions.

### Concept 4: "Managed Services Become Less Managed at Scale"
- **Mechanics:** Cloud SLAs and defaults are tuned for the 99th percentile of normal customers, not single accounts pushing >20M QPS and tens of petabytes. At that frontier, control-plane metadata caches, client SDK failover state machines, and checkpoint writes become primary outage vectors—requiring joint observability, custom SDK fixes, and production-scale failover drills with the vendor.

## 5. Interview Angle & Study Material

### How to Frame This in a System Design Interview
- **When to use:** Designing a globally distributed multi-tenant KV/document store, solving noisy-neighbor/hot-key throttling, cutting global read latency across 10s of regions, or designing cache invalidation at scale.
- **30-Second Pitch:** *"To serve >1B users globally without drowning in single-tenant capacity planning, default to multi-tenant shared containers protected by hot-key throttling, QoS request tiering, and RU-aware partition splits. Then cut global read p50 from ~120 ms to ~10 ms using a three-layer stack: 40-region replication for tiny hot metadata like auth, regional Valkey caches invalidated asynchronously via database CDC change feeds (avoiding TTL/dual-write races), and a low-overhead Rust proxy."*
- **Key Metrics to Cite:** **>20M QPS** in largest Cosmos DB account (**10s of PB**), **>90% reads**, global read p50 cut **12x (~120 ms -> ~10 ms)**, **40 regions**, **millions of CDC events/sec** across **>100 Kafka topics**, serverless partition cap raised **5K -> 10K RU/s**.

### Common Interviewer Follow-Up Questions & Answers
1. **Q:** *Why did OpenAI move FROM multi-tenant to single-tenant containers, and then move BACK to multi-tenant?*
   **A:** Phase I shared containers suffered from partition-key collisions, noisy neighbors, and weak partitions (storage splits halving RU/s). Phase II isolated containers fixed those, but lost statistical multiplexing—causing launch-day SEVs when a new feature jumped 1,000x and forcing every product team to manage RU capacity. Phase III returned to multi-tenancy by adding **hot-key throttling**, **QoS tiering**, and **RU-splitting 10K serverless partitions**.
2. **Q:** *Why not just have the application invalidate Valkey right after writing to Cosmos DB?*
   **A:** Across 40 regions, app-side invalidation suffers from partial failures (DB write succeeds, cache delete fails -> long stale window) and replication races (cache delete hits a remote region before Cosmos DB replication arrives, so a concurrent miss refills stale data). Consuming Cosmos’s Change Feed via CDC guarantees invalidations propagate reliably within seconds.
3. **Q:** *What failed during OpenAI’s late-2024 Cosmos DB regional failback, and what lesson applies broadly?*
   **A:** During failback, gateway-mode client SDKs immediately sent traffic and opened connections back to the recovering region even though only a subset of physical partitions had migrated back—causing a massive gateway connection stampede. The lesson: failover/failback must be tested at **production-equivalent scale**, and partition readiness must be gated before shifting client connection pools.

### Study Flashcards & Quiz Prompts
1. **Prompt / Front:** What is a **"weak partition"** in Azure Cosmos DB, and how does it break workloads even at constant QPS?
   **Answer / Rubric:** When a physical partition hits its storage limit, Cosmos splits it into two partitions while keeping total container RU/s fixed—cutting per-partition RU/s in half (`10K -> 5K`). Storage growth alone lowers throughput headroom below steady-state demand, causing throttling. Fixed by scaling RU/s proportionally or enabling RU-usage-based serverless splits.
2. **Prompt / Front:** Name the three layers that drove OpenAI’s **12x global read p50 reduction (~120 ms -> ~10 ms)**.
   **Answer / Rubric:** (1) Broadly replicating small, ultra-latency-sensitive metadata (like auth) across up to **40 regions**; (2) Regional **Valkey** lookaside caches invalidated in seconds via **Cosmos Change Feed CDC**; (3) Rewriting the Habitat proxy from Python to **Rust**.
3. **Prompt / Front:** How does OpenAI’s CDC platform protect online Habitat traffic and avoid head-of-line blocking?
   **Answer / Rubric:** CDC workers read from **replica regions** at **lower QoS priority** (isolating primary online latency), **batch checkpoints in memory** (patched in Azure’s SDK) to reduce checkpoint write load, and route permanent delivery failures to **dead-letter queues (DLQs)**.

### Small-Scale & Side-Project Adaptation
- **For a 1–3 person team building a global SaaS app on Postgres/DynamoDB + Redis/Valkey:**
  - Start with a **single multi-tenant database** with a `tenant_id` column and application-level rate limiting per `tenant_id` (preventing noisy neighbors without spinning up per-tenant DB instances).
  - For read speed across regions, put **Redis/Valkey** or **Cloudflare KV/Cache** near edge compute and use a lightweight **outbox / Postgres `LISTEN/NOTIFY` or Debezium** worker to invalidate keys on write, paired with a moderate safety TTL (e.g., 5–15 minutes).
  - Use **read replicas** for any analytics/CDC exports so heavy background scans never compete with user login/checkout queries.
