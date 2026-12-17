# Sitar-agent: building a reliable dynamic configuration sidecar at scale

- **Company:** Airbnb
- **Blog Index:** https://airbnb.tech/
- **Primary Source Article:** [Sitar-agent: building a reliable dynamic configuration sidecar at scale](https://airbnb.tech/infrastructure/sitar-agent-building-a-reliable-dynamic-configuration-sidecar-at-scale/)
- **Published:** 2026-06-04
- **Themes:** Reliability / Resilience / Migrations, Networking / Edge / Service Mesh
- **Scale / Domain:** Dynamic configuration delivery across thousands of microservices and tens of thousands of Kubernetes pods in a polyglot stack (Java, Python, Go, TypeScript, Ruby), handling config commits several times per minute with ~10-second propagation targets.

---

## 1. The Problem & Trigger ("Why did they change?")

### Context & Scale
Airbnb's dynamic configuration platform, **Sitar**, controls critical runtime behavior and feature flags across thousands of microservices running on tens of thousands of Kubernetes pods. Engineers commit configuration updates via Git workflows or a web UI several times every minute. To keep services agile without redeploying pods, each subscribed pod runs **sitar-agent**, a sidecar container that synchronizes configuration groups from the central Sitar Service onto a shared local disk, which the application container reads through a lightweight client library.

### Bottlenecks & Failure Modes
As Sitar adoption grew to nearly every service at Airbnb, the legacy Ruby-based `sitar-agent` and its local storage engine hit compounding reliability, concurrency, and polyglot scaling limits:

1. **Cold-start coupling and thundering herds:** On pod startup or fleet-wide restarts, every new pod previously had to fetch its full configuration history directly from the Sitar Service. During large deployments or control-plane brownouts, startup traffic spiked against the Sitar Service and slowed pod readiness.
2. **Legacy datastore mismatch (Sparkey):** The agent persisted configs locally in a **Sparkey**-backed key-value store. Sparkey was designed for *write-once, read-many* workloads and lacked native multi-thread read-write concurrency. As Sitar usage expanded, config updates arrived in almost every ~10-second poll cycle.
   - **Coarse file-level locking:** An external wrapper locked the entire Sparkey file on every write, creating read/write contention and latent concurrency bugs.
   - **Full-file re-indexing on writes:** Every Sparkey write required re-indexing the entire datastore, making frequent 10-second updates increasingly expensive.
   - **Poor polyglot bindings:** Sparkey lacked first-class, maintained implementations across Airbnb's five main languages (Java, Python, Go, TypeScript/Node.js, Ruby), complicating client library maintenance.
3. **Runtime & operational friction:** The legacy Ruby sidecar diverged from Airbnb's mainstream JVM infrastructure (Java), making performance tuning, shared-library tooling, and long-term maintenance harder.

### Trigger for Change
In 2024, Airbnb undertook a full rewrite of `sitar-agent` from Ruby to **Java**. Rather than a straight language port, the team used the rewrite to eliminate cold-start dependency on the Sitar Service, resolve Sparkey's write-amplification and lock contention, and systematically re-evaluate fundamental architectural boundaries (sidecar vs. in-process library, pull vs. push delivery, and SQLite vs. RocksDB).

---

## 2. The Solution & Architecture ("What did they introduce?")

### Core Components & Patterns
1. **Control & Snapshot Plane (`Sitar Service` + `Snapshot Service` + `AWS S3`):**
   - **Sitar Service:** Authoritative backend storing versioned configs, change logs, and ACLs from Git or the web UI. Exposes a stateless pull endpoint fronted by a short-TTL (**10-second**) server-side cache and supports **cursor/token-based incremental DB scans** (passing the last scanned DB row token on cache misses).
   - **Snapshot Service & S3:** Periodically (hourly) packages the full state of all configuration groups into compressed snapshots and uploads them to AWS S3.
2. **Isolated Java Sidecar (`sitar-agent`):**
   - Runs as a dedicated container inside every subscribed Kubernetes pod rather than an in-process library.
   - Shares an ephemeral local volume with the main application container and gates application startup via a readiness signal until initial sync completes.
3. **SQLite (WAL Mode) Local Datastore:**
   - Replaced Sparkey with **SQLite** in **Write-Ahead Logging (WAL)** mode, enabling concurrent reads during writes without external file-wide locks or full-file re-indexing.
   - Paired with officially maintained, native SQLite bindings across Java, TypeScript/Node.js, Python, Go, and Ruby.
4. **Sitar Client Library (in Main Container):**
   - Application code reads configurations via an in-memory cache inside the Sitar client library, which watches the shared SQLite file for changes and refreshes transparently.

### Data Flow & Lifecycle
1. **Step 1 — Config Creation / Update:** Developers commit changes via Git flow or the web UI to the Sitar Service (stored with versioning, audit logs, and ACL enforcement).
2. **Step 2 — Hourly Snapshot Upload:** The Snapshot Service packages full config group state every hour into compressed snapshots in AWS S3.
3. **Step 3.1 — Pod Startup S3 Preload:** When a pod starts, `sitar-agent` starts first, downloads the latest compressed S3 snapshot for its subscribed tenants to the shared disk, and bootstraps a known-good baseline even if the Sitar Service is degraded.
4. **Step 3.2 — Startup Catch-Up Sync:** `sitar-agent` queries the Sitar Service for deltas published since the snapshot timestamp. Once synced, it signals readiness, unblocking the main application container.
5. **Step 4 — Periodic Pull Loop:** Every ~10 seconds (with jitter), `sitar-agent` polls the Sitar Service for updates across subscribed groups. Most requests hit the 10-second server-side cache; cache misses use a `last_scanned_row` token to avoid scanning historical rows.
6. **Step 5 — Local Read:** The application container's Sitar client library serves reads from an in-memory cache backed by the local SQLite (WAL) file, refreshing whenever the sidecar commits updates.
7. **Safe Rollout (Sparkey -> SQLite Migration):** Services ran **shadow reads** (reading Sparkey live while reading/validating SQLite in parallel) and migrated via **feature-flag-gated incremental rollouts**, onboarding least-critical services first and Tier-0 services last.

### Before vs. After Comparison
| Dimension | Before (Legacy Architecture) | After (New Architecture) |
|---|---|---|
| **Sidecar Runtime** | Ruby-based `sitar-agent` outside Airbnb's mainstream JVM tooling | Java-based `sitar-agent` aligned with Airbnb's core JVM infrastructure |
| **Cold-Start Bootstrapping** | Pods fetched full config state directly from Sitar Service on startup, risking latency spikes and hard dependency on Sitar Service | Hourly S3 snapshots preloaded on boot + small delta catch-up; resilient to transient Sitar Service outages |
| **Local Datastore & Concurrency** | Sparkey (write-once/read-many) with custom external file locks and full-file re-indexing on every 10s write | SQLite in WAL mode supporting native concurrent reads during writes with zero re-indexing overhead |
| **Polyglot Client Support** | Sparkey lacked bindings across all 5 languages, requiring complex interop wrappers | Official, mature SQLite bindings in Java, Python, Go, TypeScript/Node.js, and Ruby |
| **Migration & Validation** | Big-bang or manual cutovers risked unreadable configs in production | Dual shadow-read validation + feature-flag-gated tier-by-tier rollout (Tier 0 last) |

### Architecture & Interaction Diagram
```mermaid
flowchart TD
    Dev["Developers<br/>(Git Flow / Web UI)"] -->|"Commit versioned configs + ACLs"| SitarSvc["Sitar Service<br/>(Stateless API + 10s Cache)"]
    SitarSvc -->|"Authoritative state"| ConfigDB[("Config Database<br/>(Cursor / Row Token)")]
    SnapSvc["Snapshot Service<br/>(Hourly Job)"] -->|"Packages compressed snapshots"| S3[("AWS S3<br/>Config Snapshots")]

    subgraph Pod["Kubernetes Service Pod"]
        Agent["sitar-agent Sidecar (Java)<br/>1. S3 Preload -> 2. Delta Sync -> 3. 10s Poll"]
        Disk[("Shared Pod Volume<br/>SQLite DB (WAL Mode)")]
        App["Main App Container<br/>(Java / Python / Go / TS / Ruby)"]
        Client["Sitar Client Library<br/>(In-Memory Cache + File Watcher)"]
        App --> Client
        Client -->|"Concurrent WAL reads"| Disk
        Agent -->|"Atomic WAL writes"| Disk
    end

    Agent -->|"Step 3.1: Preload hourly snapshot"| S3
    Agent -->|"Step 3.2 & 4: Delta sync / 10s poll with jitter"| SitarSvc
    SitarSvc -->|"Cache miss: incremental scan via row token"| ConfigDB
```

```mermaid
sequenceDiagram
    participant K8s as "Kubernetes Pod Startup"
    participant Agent as "sitar-agent (Java)"
    participant S3 as "AWS S3"
    participant Sitar as "Sitar Service (10s Cache)"
    participant DB as "Config DB"
    participant App as "Main Container + Client Lib"

    K8s->>Agent: "Start sidecar container first"
    Agent->>S3: "Step 3.1: Download latest hourly snapshot"
    S3-->>Agent: "Compressed snapshot -> write SQLite (WAL)"
    Agent->>Sitar: "Step 3.2: Fetch deltas since snapshot"
    alt "10s Server Cache Hit"
        Sitar-->>Agent: "Cached delta response"
    else "Cache Miss"
        Sitar->>DB: "SELECT changes WHERE row > last_token"
        DB-->>Sitar: "Incremental changes"
        Sitar-->>Agent: "Delta response + populate 10s cache"
    end
    Agent->>Agent: "Commit to SQLite + signal Readiness"
    Agent-->>App: "Unblock main container startup"
    App->>App: "Read local SQLite into in-memory cache"
    loop "Every ~10s (with jitter)"
        Agent->>Sitar: "Poll subscribed config groups"
        Sitar-->>Agent: "Changed keys (if any)"
        Agent->>App: "Update SQLite WAL -> client refreshes cache"
    end
```

---

## 3. Why This Choice & Trade-offs ("Why this over alternatives?")

### Alternatives Considered & Why Rejected
1. **Embedding Sitar into the Main Application Container (In-Process Library):**
   - *Why considered:* Eliminates per-pod JVM sidecar memory/CPU overhead and reduces container count.
   - *Why rejected:* Airbnb runs a polyglot fleet (Java, Python, Go, TypeScript, Ruby). Implementing and maintaining identical Sitar sync, caching, and S3-preload logic in five languages was prohibitively expensive. Furthermore, in-process execution removes fault and resource isolation (a config bug or GC pause could crash or starve the host app) and mixes Sitar logs/metrics with application telemetry.
2. **Push-Based Delivery (e.g., gRPC streams / Pub-Sub push to all pods):**
   - *Why considered:* Lower propagation latency and fewer redundant no-op requests when configs do not change.
   - *Why rejected:* Maintaining tens of thousands of stateful streaming connections, handling reconnect storms, and managing push fan-out state adds major control-plane complexity. Because configs are mostly human-edited and a ~10-second delay is acceptable, a **stateless pull model** optimized with a 10-second server cache and row-token DB queries captures most of the efficiency while staying simple to scale and debug.
3. **RocksDB as the Local Datastore:**
   - *Why considered:* Benchmarked up to 1,500 read ops/sec with minimal degradation and 2–3x lower read latency than SQLite at larger sizes.
   - *Why rejected:* `sitar-agent` did not need RocksDB's maximum raw throughput—configs are read via an in-memory client cache anyway. RocksDB requires tuning compaction, block caches, column families, and memory settings, and lacks uniformly maintained bindings across all five Airbnb languages compared to SQLite.

### Downsides & Operational Costs Accepted
- **Per-pod sidecar resource tax:** Running a separate Java sidecar per pod consumes dedicated CPU and JVM memory across tens of thousands of pods (an explicit trade-off for polyglot uniformity and fault isolation).
- **Eventual consistency (10s–20s propagation lag):** Combining a 10-second sidecar poll interval with a 10-second server-side cache TTL means a newly committed config can take up to tens of seconds to reach every pod. Sitar cannot be used for sub-second real-time signaling.
- **SQLite size-dependent latency:** SQLite read/write latency scales linearly with dataset size (unlike RocksDB's near-constant LSM behavior), so config payloads per pod must remain bounded.
- **Pod startup gating:** Waiting for S3 snapshot preload plus initial Sitar Service catch-up adds bounded startup delay before the main container becomes ready.

### Industry & Cross-Company Comparison
- **Sidecar + Shared Disk vs. Control Plane Proxy:** Similar to Envoy/Istio sidecars or Stripe's custom proxy, Airbnb uses a pod-local sidecar to decouple polyglot application runtimes from infrastructure logic. Unlike network proxies that sit on the request path, `sitar-agent` syncs out-of-band to local disk, keeping config reads strictly local (`0` network hops at read time).
- **S3 Snapshot + Delta Sync Pattern:** Mirrors standard distributed state bootstrapping (e.g., etcd/ZooKeeper snapshots + WAL tailing, or LinkedIn's Venice bootstrapping from batch snapshots before tailing streaming deltas).
- **Availability over Freshness (AP/Eventual):** Prioritizes local read availability even during control-plane outages—echoing DNS caching at Cloudflare or local L1/L2 caching in OpenAI's Habitat.

---

## 4. Core Concepts Explained

### Concept 1: Sidecar Pattern for Polyglot Isolation
- **Mechanics:** A sidecar is a helper container co-scheduled in the same Kubernetes pod as the primary application container, sharing network and/or filesystem namespaces (`emptyDir`). The sidecar handles cross-cutting infrastructure (config sync, mTLS, telemetry), exposing a simple local interface (files, SQLite, or localhost HTTP) to the main app.
- **Invariants:** The main container never talks directly to the remote control plane for reads; sidecar failures or restarts must not corrupt shared local state.
- **Failure Modes:** Per-pod memory/CPU overhead multiplies across large fleets; startup ordering bugs if the main container boots before the sidecar initializes shared state (solved here via pod readiness gating).
- **When to Use:** Ideal when your fleet spans multiple programming languages and you need strict blast-radius isolation between infrastructure agents and business logic.

### Concept 2: Pull-with-Cache + Incremental Cursor Token
- **Mechanics:** Clients poll a stateless server on a jittered interval (e.g., 10s ± jitter). The server caches the response for a short TTL (10s), collapsing thousands of identical pod polls into one backend read. On cache miss, the server uses a monotonic cursor (`last_scanned_row` token) so the database executes an indexed tail scan (`WHERE id > token`) rather than a full table scan.
- **Invariants:** Server cache TTL + poll interval defines the upper bound on staleness; monotonic row tokens must never skip concurrent uncommitted transactions (use commit-ordered versions/timestamps or snapshot isolation).
- **Failure Modes:** Without jitter, synchronized pod restarts align their poll timers into periodic thundering herds. Without a short TTL cache, O(N) pods polling every 10s overwhelm the config DB even when nothing changed.
- **When to Use:** When updates are human-paced (seconds of lag are fine) and operational simplicity outweighs sub-second push propagation.

### Concept 3: S3 Snapshot Bootstrapping + Delta Catch-Up
- **Mechanics:** Instead of replaying an entire changelog or querying the live control plane for full state on cold start, a worker/node downloads the most recent immutable checkpoint from durable object storage (S3) and then fetches only the small delta since that checkpoint's timestamp/version.
- **Invariants:** Snapshots must be consistent at a well-defined watermark/timestamp so the subsequent delta query neither misses nor double-applies mutations.
- **Failure Modes:** Stale or missing snapshots increase delta catch-up size; corrupt/partial S3 downloads can poison local state unless verified atomically (write-to-temp then rename).
- **When to Use:** Any stateful cache, agent, or replica fleet that experiences frequent pod restarts, autoscaling events, or simultaneous rolling deploys.

### Concept 4: SQLite Write-Ahead Logging (WAL) for Local IPC
- **Mechanics:** In classic rollback-journal mode, SQLite writers acquire an exclusive lock that blocks readers. In **WAL mode**, modifications are appended to a separate `-wal` file while readers continue reading a consistent snapshot from the main database file + earlier WAL frames concurrently. Periodically, a checkpoint merges WAL frames back into the main DB.
- **Invariants:** Readers and writers run on the same host filesystem (WAL relies on POSIX shared-memory/locking and does *not* work safely over network filesystems like NFS).
- **Failure Modes:** Long-lived open read transactions prevent WAL checkpointing, causing the `-wal` file to grow unboundedly; write throughput is single-writer serialized (though plenty fast for 10-second config batches).
- **When to Use:** Single-host local persistence shared across processes/languages (e.g., sidecar writer + polyglot app reader) where operational simplicity beats raw LSM write throughput.

---

## 5. Interview Angle & Study Material

### How to Frame This in a System Design Interview
- **When to bring it up:** Designing a **global feature flag / dynamic configuration system**, **distributed control plane**, or **polyglot service platform** serving 10,000+ instances.
- **30-second pitch:** *"To deliver dynamic configs to tens of thousands of polyglot pods with high availability, we separate the read path from the control plane using a Kubernetes sidecar (`sitar-agent`) writing to a local SQLite WAL file. Pods bootstrap from hourly S3 snapshots to survive control-plane outages and avoid cold-start thundering herds, then poll a stateless server every 10 seconds behind a 10-second TTL cache and cursor-based DB scans."*
- **Key numbers to cite:** Thousands of services, tens of thousands of pods, config commits multiple times per minute, ~10s poll loop + 10s server cache TTL, hourly S3 snapshots, RocksDB benchmarked up to 1,500 ops/s (2–3x faster reads than SQLite, but rejected for operational/binding complexity).

### Common Interviewer Follow-Up Questions & Answers
1. **Q:** *Why use a pull model instead of gRPC streaming or push notifications? Doesn't polling waste resources?*
   **A:** Push reduces propagation delay to milliseconds, but holding tens of thousands of persistent streams introduces connection management, fan-out state, and reconnect storms during deployments. Because config changes are mostly manual and tens-of-seconds latency is acceptable, Airbnb kept a stateless pull model and eliminated wasted DB work via a 10s server-side cache (collapsing most polls before hitting the DB) plus `last_scanned_row` cursor tokens on cache misses.
2. **Q:** *What happens if the central Sitar Service goes completely down during an outage? Can new pods still autoscale?*
   **A:** Yes for existing state, with a subtle catch: pods preload the latest hourly S3 snapshot on startup, so they already have a valid baseline on disk independent of the Sitar Service. Note that `sitar-agent` normally waits for a startup delta sync before signaling readiness—for true outage resilience, the agent must fall back to the S3 snapshot (tolerating <=1 hour staleness) or fail-open when the Sitar Service is unreachable, trading freshness for availability.
3. **Q:** *How did Airbnb migrate critical Tier-0 services off Sparkey onto SQLite without risking a broken config outage?*
   **A:** They used a two-step safety net: (1) **Shadow reads**, where applications continued serving from Sparkey while simultaneously reading from SQLite and comparing results to catch discrepancies offline; and (2) **Feature-flag-gated progressive rollout**, migrating low-risk services first and Tier-0 services last.

### Study Flashcards & Quiz Prompts
1. **Prompt / Front:** Why did Sparkey fail as Sitar's local config store, and why did Airbnb pick SQLite over RocksDB to replace it?
   **Answer / Rubric:** Sparkey is write-once/read-many: frequent 10s config updates forced full-file re-indexing, coarse external file locks, and lacked polyglot bindings. RocksDB was 2–3x faster on reads (1,500 ops/s), but SQLite (WAL mode) easily met Sitar's throughput envelope while offering zero compaction/tuning overhead and official bindings for Java, Python, Go, TS, and Ruby.
2. **Prompt / Front:** How do the 10s server-side cache and the `last_scanned_row` token work together on the Sitar Service?
   **Answer / Rubric:** Most 10s pod polls hit the in-memory 10s TTL cache and never touch the database. When the cache expires (miss), the server queries the DB using the last scanned row cursor so it only reads incremental mutations rather than scanning full config tables.
3. **Prompt / Front:** What are the main trade-offs of running `sitar-agent` as a sidecar vs. an in-process SDK?
   **Answer / Rubric:** Sidecar trades extra per-pod CPU/RAM for polyglot uniformity (write sync logic once in Java instead of 5 languages), fault/memory isolation, clean observability separation, and independent sidecar upgrades.

### Small-Scale & Side-Project Adaptation
- **1–3 person team / early-stage startup:** Do **not** build a custom Java sidecar or S3 snapshot service. Put versioned JSON/YAML config in a managed object store (S3/GCS) behind CloudFront/CDN (acting as your short-TTL cache), or use a managed service (AWS AppConfig, LaunchDarkly, or etcd/Consul if already running).
- **Single-node / containerized app:** Have your app background-poll an S3 object using HTTP `ETag` / `If-None-Match` every 15–30 seconds and write atomically to a local JSON or SQLite WAL file—you get 90% of Sitar's availability and zero-DB-load benefits in ~50 lines of code.
