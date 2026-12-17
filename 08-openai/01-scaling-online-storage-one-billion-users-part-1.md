# Rapidly scaling online storage to serve over 1 billion ChatGPT users

- **Company:** OpenAI
- **Blog Index:** https://openai.com/news/engineering/
- **Primary Source Article:** [Rapidly scaling online storage to serve over 1 billion ChatGPT users](https://openai.com/index/scaling-storage-one-billion-users-part-one/)
- **Published:** September 11, 2026
- **Themes:** Storage, Reliability / Resilience / Migrations, Caching
- **Scale / Domain:** Habitat online storage platform serving 1B+ weekly users across almost 40 geographic regions, >70 million RPS total (>20M RPS at Python service peak), >500 PB of data; Rust rewrite (Q2 2026) handling 95% of requests with 6x CPU efficiency and 15x memory efficiency

## 1. The Problem & Trigger ("Why did they change?")

### Context & Scale
Every OpenAI product—ChatGPT, Codex, the API platform, and internal services—depends on fast, reliable access to user, configuration, and conversation state. A single user action (logging in, checking Codex settings, starting a ChatGPT conversation) can trigger hundreds of separate database lookups before returning a response. **Habitat** was born at DevDay 2023 to support GPTs as a lightweight Python client-side library inside ChatGPT’s main server, abstracting Azure Cosmos DB behind simple storage operations (schema lookup, routing, authorization, encryption, serialization, request shaping, and connection pooling). Over three years, OpenAI experienced **>10x year-over-year growth**, scaling Habitat to **>500 petabytes** and **>70 million requests per second** for **>1 billion weekly users** across nearly **40 regions**.

### Bottlenecks & Failure Modes
Two major architectural boundaries broke down during hypergrowth:
1. **Client-Side Library Coordination Failure (By Mid-2025):**
   - As Habitat grew to handle multi-region routing, caching, compression, and encryption across dozens of microservices, backward-compatible client-library protocol changes became untenable.
   - During a critical migration to spread hot datasets across regionally distributed Azure Cosmos DB accounts, engineers had to add feature-flagged routing logic to the library, wait days for dozens of teams to deploy it, wait days again to deploy shadowing, and wait days again for bug fixes. Right before flipping the flag, one team rolled back an unrelated release to an older buggy client version—causing the exact outage the migration aimed to prevent.
   - Direct library-to-database access also scattered security/audit boundaries across every calling service.
2. **Tail Latency & Connection Amplification in the Python Service:**
   - Moving Habitat into a standalone Python (`asyncio`) service unlocked centralized control, but introduced Python GIL contention: CPU-heavy tasks (routing, compression, encryption, checksumming, health checks, shadowing, hedging) starved ready coroutines waiting on `asyncio` event-loop scheduling—creating **hundreds of milliseconds to several seconds** of tail jitter at high concurrency.
   - **Statsig Config Stampede:** Default Statsig polling parsed a huge global JSON feature-flag config every 60 seconds with **no jitter** across **up to 8 Python workers per pod**, stalling all workers in a pod simultaneously every minute.
   - **LIFO Connection Pool Metastable Failure:** Python’s `aiohttp` `TCPConnector` defaults to **LIFO** connection reuse. Under bursty load, slower/overloaded Habitat pods returned connections to the pool *last*, making them the *most recently returned* connections—so the client pool kept sending subsequent requests back to the already-degraded pods even after the burst ended, causing runaway degradation until restart.
   - **Downstream Connection Thundering Herd:** Keeping concurrency low per Python process forced massive horizontal process scale-out, which risked exhausting NAT gateways and downstream databases during rolling deploys or connection leaks.
3. **Unbounded SQL Cost Imbalance (Pre-Habitat Postgres Era):**
   - Before Habitat, services used Postgres directly; as teams grew, unreviewed SQL joins or missing indexes on hot paths caused single queries to take down entire databases because writing expensive SQL was too easy for callers.

### Trigger for Change
OpenAI could no longer safely coordinate multi-region storage changes, enforce uniform ACLs/audit logging, or protect databases from unbounded queries across dozens of client-library deployments. They needed a **centralized, security-enforcing storage proxy service** with a strictly bounded NoSQL graph API—initially launched in Python to preserve developer velocity during >10x YoY growth, then rewritten in Rust once APIs stabilized and Habitat became OpenAI’s second-largest service by core count.

## 2. The Solution & Architecture ("What did they introduce?")

### Core Components & Patterns
- **Standalone Habitat Proxy Service (`habitat-service`) + Envoy Mesh:** Decoupled storage logic from product binaries (`Habitat client SDK -> Envoy -> habitat-service -> habitat-envoy -> Azure Cosmos DB / Valkey / Blob / Nanobase`). Centralizes deployments, observability, ACL enforcement, audit logging, and data residency routing at a single chokepoint.
- **Tuned `asyncio` Concurrency & Jittered Config Polling:** Real-time event-loop scheduling lag instrumentation (measuring expected vs. actual scheduled background callback timestamps) drove OpenAI to cap per-process concurrency and scale out worker count, while trimming Statsig payloads to service-specific rules with longer intervals and randomized jitter.
- **FIFO Connection Pooling & Istio/Envoy Fan-In:** Replaced `aiohttp`’s LIFO connector reuse with **FIFO** reuse (later delegating pooling and load-aware balancing to **Istio / Envoy**), and used **Envoy** to upgrade Python’s HTTP/1.1 connections to **HTTP/2 multiplexed pools** with longer keep-alives, central rate limits, and circuit breakers.
- **Deliberately Constrained TAO-Inspired Object/Edge NoSQL API:** Clients predefine object types and edge types (colocating an object and its direct edges in the same storage partition), but cannot run arbitrary SQL joins or multi-hop graph traversals online—guaranteeing predictable, constant-work requests.
- **CDC Escape Hatch to Rockset (and Databricks/Kafka):** For teams needing complex queries or secondary views, Change Data Capture (CDC) streams updates near-real-time to isolated per-team **Rockset** instances (plus Databricks/Kafka), keeping analytical load off the OLTP store.
- **Strategic Technical Debt -> AI-Assisted Rust Rewrite:** Python scaled past **20M RPS**, buying a year to stabilize APIs and reliability. In **Q2 2026**, **2 engineers paired with Codex and GPT-5.5** rewrote `habitat-service` in **Rust**—serving **95% of production traffic** at publication with **6x CPU efficiency** and **15x memory efficiency**.

### Data Flow & Lifecycle
1. **Client Request & Mesh Ingress:** A product service (ChatGPT, Codex, API) calls the thin Habitat client SDK, which routes through Envoy to `habitat-service` (now predominantly Rust pods).
2. **Policy, Residency & Shaping:** `habitat-service` enforces ACL policies, resolves schema & regional data-residency routing, applies rate limits/hedging, and checks Valkey caches (covered deeply in Part II).
3. **Constrained Graph Lookup:** Habitat executes a bounded object or direct-edge operation against the colocated storage partition in Azure Cosmos DB (or Nanobase / Blob storage) via `habitat-envoy` HTTP/2 multiplexed connection pools.
4. **Async CDC Fan-Out:** Committed writes flow asynchronously through CDC services into Kafka, Databricks, and isolated team-managed Rockset instances for complex offline/secondary querying.

### Before vs. After Comparison
| Dimension | Before (Embedded Python Client Library) | After (Decoupled Habitat Service: Python -> Rust) |
|---|---|---|
| **Deployment & Rollout Control** | Days-long coordinated rollouts across dozens of services; rollback of one app could trigger an outage | Single centralized service chokepoint for instant routing, shadowing, and security updates |
| **Security & Access Boundary** | Direct DB credentials/routing scattered across client services | Centralized ACL enforcement, audit logging, encryption, and restricted DB network access |
| **Query Expressiveness vs. Safety** | Arbitrary SQL in Postgres risked hot-path table scans taking down databases | Constrained TAO-style object/edge NoSQL API (constant work) + CDC-to-Rockset escape hatch |
| **Connection & Tail-Latency Behavior** | LIFO `aiohttp` pooling caused metastable overload; unjittered Statsig JSON stalls; GIL jitter | FIFO pooling + Envoy HTTP/2 fan-in multiplexing + jittered config + low-concurrency workers |
| **Serving Efficiency & Language** | Python service peaked at >20M RPS (2nd largest service by core count at OpenAI) | Rust rewrite (Q2 2026, 2 engineers + Codex/GPT-5.5): **6x CPU**, **15x memory** efficiency, 95% traffic |

### Architecture & Interaction Diagram
```mermaid
flowchart LR
    subgraph Clients["Product Clients (1B+ Weekly Users)"]
        App["ChatGPT / API / Codex<br/>(Thin Habitat Client SDK)"]
    end

    subgraph Proxy["Habitat Service Plane (>70M RPS)"]
        InEnvoy["Ingress Envoy / Istio<br/>(Load-Aware Balancing)"]
        Svc["habitat-service (Rust / Python)<br/>(ACL, Routing, Residency, Rate Limit, Cache)"]
        OutEnvoy["habitat-envoy<br/>(HTTP/1 to HTTP/2 Fan-In & Circuit Breakers)"]
        InEnvoy --> Svc --> OutEnvoy
    end

    subgraph Storage["Online Storage & Caching (>500 PB)"]
        Valkey[("Valkey Caches")]
        Cosmos[("Azure Cosmos DB<br/>(US / EU / 40 Regions)")]
        Other[("Nanobase & Blob Storage")]
    end

    subgraph CDC["Async CDC Escape Hatch"]
        CDCSvc["CDC Services"]
        Rockset[("Isolated Rockset<br/>(Complex Queries)")]
        Kafka["Kafka / Databricks"]
        CDCSvc --> Rockset
        CDCSvc --> Kafka
    end

    App --> InEnvoy
    Svc <--> Valkey
    OutEnvoy --> Cosmos
    OutEnvoy --> Other
    Cosmos -->|"Change Feed"| CDCSvc
```

## 3. Why This Choice & Trade-offs ("Why this over alternatives?")

### Alternatives Considered & Why Rejected
1. **Continuing with the Embedded Client-Side Python Library:**
   - *Why considered:* Avoided an extra network hop and saved CPU/memory overhead of running a proxy fleet during hypergrowth.
   - *Why rejected:* Multi-service deployment fan-out made protocol upgrades, shadowing, and incident rollbacks brittle (causing a real outage), and prevented central enforcement of ACLs and audit policies against external/internal/agent actors.
2. **Rewriting Immediately in Rust/Go in Mid-2025 Instead of Launching a Python Service:**
   - *Why considered:* Python’s GIL and memory footprint were obviously suboptimal for a storage proxy.
   - *Why rejected:* Velocity to unblock product teams and stabilize core APIs mattered more than compute efficiency in 2025. OpenAI deliberately took on **strategic technical debt** in Python while betting that advancing coding models (Codex + GPT-5.5) would dramatically compress the eventual Rust rewrite—a bet that paid off in Q2 2026 with just 2 engineers.
3. **Supporting Arbitrary SQL or Cross-Partition Graph Traversals Online:**
   - *Why considered:* Gives product developers maximum query flexibility without provisioning secondary views.
   - *Why rejected:* "Cost imbalance"—it is trivial for callers to write cheap-looking SQL that causes catastrophic DB table scans. Separating OLTP (constant-work object/edge lookups) from complex queries (CDC -> team-scaled Rockset) isolates production stability.

### Downsides & Operational Costs Accepted
- **Extra Network Hop & Temporary Python Compute Tax:** Moving out-of-process added serialization/network latency and made Habitat OpenAI’s second-largest service by core count (fourth by Envoy footprint) until the Rust migration.
- **No Cross-Object Colocation or Multi-Hop Traversals:** Habitat colocates an object with its direct edges, but *not* with the remote target objects—meaning multi-hop graph walks may hit different Cosmos DB accounts across regions and must be orchestrated explicitly by callers.
- **Developer Friction for Complex Queries:** Product teams needing SQL, aggregations, or secondary indexes must provision and scale their own Rockset instances fed by eventual-consistency CDC rather than querying Habitat directly.

### Industry & Cross-Company Comparison
- **TAO-Style Graph Model (Meta TAO):** OpenAI explicitly modeled Habitat’s object/edge API on Meta’s **TAO**, prioritizing simple single-hop locality and read scalability over general-purpose relational joins.
- **Strategic Language Transition (Python -> Rust):** Mirrors **Cloudflare’s** investment in Rust for memory/tail-latency-sensitive data planes (Infire, 1.1.1.1 cache) and **Stripe’s** custom high-performance proxy—demonstrating that even at frontier AI scale, starting with Python to lock down API semantics before rewriting the hot proxy in Rust can be optimal.
- **Metastable Connection Pooling Failure (Brooker / AWS / Envoy Patterns):** The `aiohttp` LIFO connection-reuse bug is a textbook distributed systems **metastable failure** (documented in academic/AWS literature), resolved via FIFO pooling and Envoy’s load-aware L7 multiplexing.

## 4. Core Concepts Explained

### Concept 1: Metastable Failure via LIFO Connection Pooling
- **Mechanics:** A **metastable failure** occurs when a transient overload triggers a self-sustaining feedback loop that persists even after traffic returns to normal.
- **Why LIFO Triggered It:** Connection pools often use LIFO (Last-In, First-Out) so idle excess connections can close. However, healthy pods return connections *fast* (early), while struggling pods hold requests *longer* and return their connections *last*—putting the struggling pod’s connection right at the top of the LIFO stack for the next incoming request. Switching to **FIFO** distributes work evenly across healthy connections and breaks the loop.

### Concept 2: `asyncio` Concurrency vs. CPU Parallelism (GIL Tail Latency)
- **Mechanics:** Python `asyncio` interleaves I/O waits on a single OS thread per process. While a coroutine awaits a Cosmos DB socket read, other coroutines can run—*unless* a coroutine performs CPU-bound work (JSON config parsing, TLS/encryption, compression, checksumming).
- **Failure Mode:** Any CPU burst blocks the entire event loop, starving already-completed network responses waiting to be parsed. Measuring **event-loop scheduling lag** (delta between expected and actual timer firing) reveals hidden tail-latency bottlenecks that aggregate CPU% averages mask.

### Concept 3: Connection Fan-In via L7 Multiplexing (HTTP/1 -> HTTP/2)
- **Mechanics:** Scaling out thousands of single-threaded Python workers multiplies upstream TCP/TLS connections (`workers × downstreams`), risking NAT port exhaustion and thundering herds during rolling restarts.
- **Solution:** Sidecar/egress **Envoy** proxies accept numerous local HTTP/1.1 connections from Python workers and multiplex them over fewer, long-lived **HTTP/2** connections to Cosmos DB—dramatically cutting TCP handshake, TLS, and gateway overhead.

### Concept 4: API Constraint as a Scalability Primitive (Cost Symmetry)
- **Mechanics:** In SQL databases, a 3-line query change can jump cost from `O(1)` to `O(N)` table scans. By restricting the online API to predefined object + direct-edge lookups on colocated partition keys, Habitat makes request cost transparent and bounded on the client side, pushing expensive analytical/search queries onto isolated CDC replicas.

## 5. Interview Angle & Study Material

### How to Frame This in a System Design Interview
- **When to use:** Designing a multi-product online storage tier, migrating from an embedded DB library to a platform proxy, debugging tail latency / metastable failures, or justifying NoSQL vs. SQL constraints at hypergrowth scale.
- **30-Second Pitch:** *"At >10x YoY growth toward 1B+ users and 70M+ RPS, embedded DB libraries break down because rolling out multi-region routing or security policies across dozens of services causes version skew and outages. Pulling storage behind a centralized proxy with a constrained TAO-style object/edge API guarantees constant-work queries, while Envoy HTTP/2 fan-in, FIFO connection pooling, jittered config reloads, and an eventual Rust rewrite eliminate tail-latency cliffs."*
- **Key Metrics to Cite:** **>70M RPS** total (>20M RPS peak in Python), **>500 PB** stored, **>1B weekly users**, **almost 40 regions**, **>10x YoY growth** for 3 years; Rust rewrite by **2 engineers + Codex/GPT-5.5** handling **95% of traffic** with **6x CPU** and **15x memory** efficiency gains.

### Common Interviewer Follow-Up Questions & Answers
1. **Q:** *Why did OpenAI deliberately launch a high-throughput storage proxy in Python instead of Go or Rust from day one?*
   **A:** During >10x YoY hypergrowth, developer velocity and platform stability mattered more than core count. Launching in Python allowed rapid iteration on routing, ACLs, and APIs. Once the interface stabilized (and Python hit >20M RPS as OpenAI’s 2nd-largest core consumer), 2 engineers used Codex and GPT-5.5 to port the well-defined service to Rust for a 6x CPU and 15x memory win.
2. **Q:** *How can a client-side connection pool cause an outage to continue AFTER a traffic spike ends?*
   **A:** With LIFO connection reuse (such as `aiohttp`’s default), overloaded pods take longer to respond, so their connections are returned to the pool *last*—making them the *first* connections popped for new requests. That feedback loop pins traffic onto degraded pods until you switch to FIFO reuse or L7 load-aware Envoy balancing.
3. **Q:** *If Habitat forbids arbitrary SQL joins and multi-hop graph queries, how do product teams run complex queries?*
   **A:** Habitat acts as the strictly bounded OLTP source of truth (TAO-inspired colocated object + direct edges). For complex queries, Change Data Capture (CDC) streams updates in near-real-time to isolated, team-scaled **Rockset** instances (plus Kafka/Databricks), decoupling analytical read load from production latency.

### Study Flashcards & Quiz Prompts
1. **Prompt / Front:** What caused Habitat’s "every-minute tail latency spike" right after launching the Python service, and how was it fixed?
   **Answer / Rubric:** **Statsig** polled a giant global JSON feature-flag config every 60 seconds with **no jitter** across up to **8 Python workers per pod**, causing all workers in a pod to block their `asyncio` event loops parsing JSON simultaneously. Fixed by deploying smaller targeted configs, lengthening the refresh interval, and adding jitter.
2. **Prompt / Front:** Explain the **Cost Imbalance** problem OpenAI saw with Postgres and how Habitat’s API design solves it.
   **Answer / Rubric:** In SQL/Postgres, it is cheap and easy for developers to write queries (missing indexes, joins) that are catastrophically expensive to execute on hot paths. Habitat solves this by exposing a **constrained TAO-inspired object/edge NoSQL API** where objects and direct edges are colocated in one partition, making multi-hop/unbounded work impossible online and pushing complex queries to CDC -> Rockset.
3. **Prompt / Front:** How did OpenAI measure `asyncio` event-loop saturation when standard CPU% looked insufficient?
   **Answer / Rubric:** They scheduled periodic background tasks and measured **event-loop scheduling delay**—the delta between expected and actual execution timestamps—revealing scheduling jitter of hundreds of milliseconds to seconds even before aggregate host metrics looked critical.

### Small-Scale & Side-Project Adaptation
- **For a 1–3 person team building a fast-growing web/AI app:**
  - Start with a **clean repository/DAO module** inside your monolith or API service rather than prematurely deploying a standalone storage proxy—only extract a separate storage service once multiple independent services share the same data store and coordinated library rollouts become painful.
  - Keep **query discipline** early: forbid `SELECT *` / unbounded joins on user-facing endpoints, enforce query timeouts, and use **PgBouncer** (transaction pooling) or **Envoy** rather than letting dozens of app workers open raw database connections.
  - Always configure **FIFO/least-connections** pooling and **randomized jitter** on any background config/flag polling.
