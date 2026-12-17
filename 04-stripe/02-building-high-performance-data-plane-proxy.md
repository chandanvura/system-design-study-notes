# Building a data plane from scratch: Stripe’s own high-performance distributed proxy

- **Company:** Stripe
- **Blog Index:** https://stripe.dev/blog/topic/engineering
- **Primary Source Article:** [Building a data plane from scratch: Stripe’s own high-performance distributed proxy](https://stripe.dev/blog/building-a-data-plane-from-scratch-stripes-own-high-performance-distributed-proxy)
- **Published:** 2026-08-26
- **Themes:** Networking / Edge / Service Mesh, Reliability / Resilience / Migrations
- **Scale / Domain:** 99.9995% payment reliability target processing ~1.6% of global GDP; millions of internal RPS across thousands of services; ~50% CPU reduction under high load, ~50% latency reduction (~3,000 days of cumulative inter-service latency saved per day), and 15–20% extra burst headroom on Ruby backends.

## 1. The Problem & Trigger ("Why did they change?")

### Context & Scale
Stripe's internal service mesh handles **millions of requests per second** across **thousands of microservices** to power a target **99.9995% API reliability** (~1.6% of global GDP). Because a single public payment API call fans out into many internal service-to-service hops, even tiny regressions in data-plane latency, connection limits, or error rates threaten the annual reliability budget. For nearly 10 years, Stripe ran **Envoy** as its service mesh data-plane proxy.

### Bottlenecks & Failure Modes
1. **Connection Cardinality Explosion (`Clients × Client_Cores × Servers`):**
   - Envoy uses a worker-based threading model (default: **1 worker thread per CPU core**), where each worker maintains its own outbound connection to every upstream endpoint under sustained traffic.
   - Example: Two 8-core client machines talking to two servers create `2 × 8 × 2 = 32` total connections (**16 connections per server**). For fleetwide infrastructure services (e.g., distributed tracing collectors), every host core across the fleet opens a persistent connection—forcing servers to maintain **hundreds of thousands of connections**, driving up machine sizes and triggering connection-overload incidents.
2. **Third-Party Upgrade Risk & Hyrum's Law:**
   - Across thousands of unique services, subtle behavior shifts in Envoy dependencies caused dangerous surprises. In **2024**, an Envoy upgrade pulled in a new `nghttp2` release whose default HTTP/2 rapid-reset DDoS mitigation rejected legitimate production-shaped traffic on a Stripe service (caught narrowly in QA load testing). A single missed regression could breach the **99.9995%** yearly SLO.
3. **xDS Control-Plane Churn:**
   - Envoy's xDS synchronization triggered excessive configuration updates on certain services, burning disproportionate CPU and memory across fleet machines.
4. **Inability to Ship Custom Traffic Management:**
   - Extending Envoy with Stripe-specific logic—such as custom load balancing to protect expensive **Ruby** backend machines or overhauling priority-based routing—required prohibitively invasive C++/Envoy customization.

### Trigger for Change
Rising fleetwide connection overload incidents, xDS resource waste, dangerous upgrade regressions, and blocked Ruby reliability features pushed Stripe to test whether a clean-sheet proxy in **Go** could match or beat Envoy's C++ latency and CPU footprint.

## 2. The Solution & Architecture ("What did they introduce?")

### Core Components & Patterns
Stripe built **`mesh-proxy`**, a custom distributed data-plane proxy written in **Go**:

1. **Goroutine-Per-Connection Concurrency Model (Eliminating Connection Multiplication):**
   - Replaced Envoy's worker-per-core connection partitioning with **one read goroutine and one write goroutine per connection**, multiplexing all local client requests over **one shared connection per upstream host**.
   - In the 8-core two-client, two-server example, server connections drop from **16 per server to 2 per server** (`Clients × Servers` instead of `Clients × Cores × Servers`), collapsing fleetwide infrastructure connection counts by an order of magnitude.
2. **Custom HTTP/1.1 & HTTP/2 Implementation:**
   - Built dedicated HTTP/1.1 and HTTP/2 protocol handlers using **Go's official HTTP/2 framing library**, giving Stripe full deterministic control over flow control, DDoS settings, and upgrade safety.
3. **Direct Service Registry Discovery (Replacing xDS Churn):**
   - `mesh-proxy` connects directly to Stripe's internal **service registry** rather than consuming heavy Envoy xDS streams, eliminating noisy xDS CPU and memory spikes.
4. **Stripe-Specific Routing, Reliability & Ruby Headroom Features:**
   - Built-in retries, request hedging, rate limiting, and an overhauled **dynamic priority-based routing** system powering deployments, rate limiting, and traffic shifting.
   - Integrated custom **Ruby infrastructure load balancing** to distribute bursts evenly across Ruby replicas, unlocking **15–20% more burst headroom** and smaller Ruby host sizes.

### Data Flow & Lifecycle
1. **Service Discovery:** `mesh-proxy` subscribes directly to Stripe's service registry for endpoint health, topology, and priority metadata (no xDS translation layer).
2. **Outbound Multiplexing:** A local service sends requests to its co-located `mesh-proxy` over loopback. Rather than pinning requests to isolated per-core threads, `mesh-proxy` schedules across shared goroutines and multiplexes requests onto a **single persistent HTTP/2 connection per upstream host** (driven by dedicated read/write goroutines).
3. **Resilience & Priority Routing:** `mesh-proxy` enforces rate limits, priority routing, hedging, and retries; for Ruby backends, custom balancing logic prevents single-worker saturation.
4. **Verification Pipeline:** Every change to `mesh-proxy` undergoes unit tests, end-to-end tests, and synthetic traffic tests prior to fleet deployment.

### Before vs. After Comparison
| Dimension | Before (Envoy Data Plane) | After (`mesh-proxy` in Go) |
|---|---|---|
| **Concurrency & Connections** | 1 worker thread per CPU core -> 1 connection per client core per upstream host (`16` connections/server in 2×8-core example) | 1 read + 1 write goroutine per connection; multiplexed shared connection per host (`2` connections/server in same example) |
| **Latency & CPU Footprint** | Baseline C++ Envoy deployment | **~50% lower CPU** under high load; **~50% latency reduction** (**~3,000 days/day** saved fleetwide) |
| **Service Discovery** | xDS control-plane updates causing CPU/memory spikes on high-churn services | Direct connection to Stripe's **service registry**, eliminating xDS bloat |
| **Upgrade & Hyrum's Law Risk** | Opaque upstream dependency changes (e.g., 2024 `nghttp2` HTTP/2 rapid-reset false positives) | Full ownership of HTTP/1.1 & HTTP/2 framing in Go + targeted synthetic/E2E test suites |
| **Custom Routing Velocity** | Blocked by heavy C++/Envoy fork complexity | Custom **Ruby replica balancing (+15–20% headroom)** and priority-based routing shipped natively |

### Architecture & Interaction Diagram
```mermaid
flowchart LR
    subgraph ClientHost["Client Host (8 Cores)"]
        Svc["Local Service Workers<br/>(App Processes)"] -->|"Loopback Requests"| MP["mesh-proxy (Go)<br/>(Priority Routing, Retries, Hedging)"]
        MP ---|"Shared Request State"| RW["1 Read + 1 Write Goroutine<br/>Per Upstream Connection"]
    end

    Registry[("Stripe Service Registry")] -->|"Direct Endpoint & Priority Updates<br/>(Replaces xDS)"| MP

    RW -->|"1 Multiplexed HTTP/2 Connection<br/>(vs. 8 Connections in Envoy)"| Up1["Upstream Server 1<br/>(e.g., Fleet Tracing / Ruby Backend)"]
    RW -->|"1 Multiplexed HTTP/2 Connection"| Up2["Upstream Server 2"]
```

## 3. Why This Choice & Trade-offs ("Why this over alternatives?")

### Alternatives Considered & Why Rejected
1. **Continuing to Operate and Patch Upstream / Forked Envoy (C++):**
   - *Why rejected:* Maintaining deep C++ customizations for Stripe's Ruby load balancing and priority routing inside Envoy's threading architecture was prohibitively complex, while inheriting external dependency regressions (`nghttp2`) risked breaching the 99.9995% reliability target.
2. **Tuning Envoy Worker Counts or Adding Connection-Pooling Tiers:**
   - *Why rejected:* Reducing Envoy workers per machine trades away multi-core proxy throughput, and adding separate pooling tiers increases hop count and tail latency rather than solving connection cardinality and xDS churn at the source.

### Downsides & Operational Costs Accepted
- **Shared-State Synchronization Complexity in Go:** Moving from Envoy's thread-local share-nothing worker model to multiplexed goroutines required deliberate engineering to coordinate shared request state safely without lock contention or races.
- **Full Ownership of L7 Protocol Edge Cases:** Building custom HTTP/1.1 and HTTP/2 handling (even atop Go's HTTP/2 framing library) means Stripe's Service Mesh team owns security patches, protocol edge cases, and garbage-collection tuning rather than relying on the Envoy OSS community.
- **Initial Performance Uncertainty:** Before early load tests succeeded, betting that a Go proxy could match/beat C++ Envoy on latency and CPU was a major technical risk.

### Industry & Cross-Company Comparison
- **GitHub GLB Director (`01-github/03`) & Cloudflare:** GitHub built custom L4 load balancing (`GLB Director`) for bare-metal constraints, and Cloudflare built custom Rust proxies/engines (`Pingora`, `Infire`) to escape C/legacy proxy memory/threading bottlenecks. Stripe similarly replaced a general-purpose OSS proxy (Envoy) with a purpose-built **Go** data plane (`mesh-proxy`) because fleet scale (`millions RPS`, `thousands of services`, `99.9995%` SLO) inverted the "buy vs. build" risk equation.
- **Airbnb `sitar-agent` (`09-airbnb/01`):** While Airbnb focused on making dynamic configuration delivery reliable in a Kubernetes sidecar, Stripe eliminated Envoy's xDS configuration churn altogether by connecting `mesh-proxy` directly to its service registry.

## 4. Core Concepts Explained

### Concept 1: Thread-Per-Core (Share-Nothing) vs. Multiplexed Goroutine Pooling
- **Mechanics:** In Envoy's share-nothing worker-per-core model, each OS thread owns isolated sockets so workers never contend on shared socket locks. The hidden cost at `M` clients × `C` cores × `N` servers is `O(M × C × N)` TCP/TLS connections. In Go's `M:N` scheduler, cheap goroutines share synchronized connection pools (`1` read + `1` write goroutine per upstream host), multiplexing concurrent HTTP/2 streams onto `O(M × N)` connections.
- **Invariants:** HTTP/2 multiplexing (`MAX_CONCURRENT_STREAMS`) must be tuned alongside flow-control windows so head-of-line blocking at the TCP layer doesn't stall unrelated streams under packet loss.
- **When to use:** Large-scale mesh topologies with fan-in infrastructure services (telemetry, auth, storage proxies) where connection cardinality overwhelms server memory and file descriptors.

### Concept 2: Hyrum's Law in Infrastructure Upgrades
- **Mechanics:** *"With a sufficient number of users of an API, it does not matter what you promise in the contract: all observable behaviors of your system will be depended on by somebody."* Across thousands of microservices, an upstream proxy dependency patch (like `nghttp2`'s rapid-reset DDoS threshold) can break legitimate idiosyncratic traffic patterns that technically look like abuse.
- **When to use:** Recognize this whenever upgrading shared L7 proxies/runtimes across heterogeneous fleets; mitigate via production-shaped load tests or custom protocol ownership.

### Concept 3: xDS Control-Plane Amplification
- **Mechanics:** Envoy's xDS protocol pushes endpoint/cluster/route snapshots to every sidecar. At thousands of services with frequent pod/host churn, delta/full xDS propagation creates quadratic control-plane and sidecar CPU/RAM pressure—even for services whose traffic patterns don't need full mesh graphs. Connecting directly to a scoped service registry avoids xDS translation overhead.

## 5. Interview Angle & Study Material

### How to Frame This in a System Design Interview
- **When to bring this up:** Discussing service mesh overhead, connection explosions on central telemetry/auth/DB-proxy services, or "build vs. buy" infrastructure decisions at extreme reliability targets (`>99.999%`).
- **30-Second Pitch:** *"Off-the-shelf Envoy runs one worker thread per CPU core, each opening its own upstream connections—which explodes connection counts (`clients × cores × servers`) on fleetwide services and creates heavy xDS churn. By building `mesh-proxy` in Go with 1 read + 1 write goroutine per shared host connection and direct service-registry discovery, Stripe cut server connections dramatically, halved CPU and latency (~3,000 latency-days/day saved), and gained 15–20% headroom on Ruby backends."*
- **Key Metrics to Cite:** 99.9995% SLO (~1.6% global GDP); `2×8` cores -> `16` connections/server down to `2`; **~50%** CPU reduction, **~50%** latency reduction (**~3,000 days/day** saved), **15–20%** Ruby burst headroom.

### Common Interviewer Follow-Up Questions & Answers
1. **Q:** *How can a Go proxy with garbage collection achieve ~50% lower latency and CPU than C++ Envoy?*
   **A:** Real-world performance isn't just language microbenchmarks—it's architecture and workload fit. Eliminating excessive xDS config updates on every host, collapsing connection counts by `cores×` (reducing TLS/TCP overhead and kernel socket churn), and tailoring HTTP/2 + Ruby-aware routing directly to Stripe's traffic removed bottlenecks that C++ speed alone couldn't offset.
2. **Q:** *What is the downside of sharing a single multiplexed connection per host instead of per-core connections?*
   **A:** Shared connection pools require careful synchronization of shared request state across goroutines, and a single TCP connection shares congestion control / TCP head-of-line blocking if packet loss spikes (though at datacenter intra-mesh RTTs, connection reduction wins decisively).
3. **Q:** *Why is it normally risky to build your own L7 proxy, and why did Stripe's math flip?*
   **A:** Normally, OSS proxies like Envoy offer battle-tested protocol compliance for free. At Stripe's scale (thousands of unique services, 99.9995% SLO), Hyrum's Law meant opaque OSS upgrades (like `nghttp2`'s rapid-reset default) posed *higher* outage risk than owning clean, tightly tested Go proxy code tailored to Stripe's exact traffic.

### Study Flashcards & Quiz Prompts
1. **Prompt / Front:** Why did Envoy cause connection overload incidents on fleetwide Stripe services like tracing?
   **Answer / Rubric:** Envoy's worker-per-core model maintains one outbound connection per client CPU core to each upstream endpoint (`Clients × Cores × Servers`), forcing fleetwide receivers to hold hundreds of thousands of open connections.
2. **Prompt / Front:** How does `mesh-proxy`'s concurrency model solve Envoy's connection cardinality problem?
   **Answer / Rubric:** It runs one read goroutine and one write goroutine per connection, multiplexing requests across a single shared connection per upstream host (`Clients × Servers`), trading per-core isolation for shared-state coordination in Go.
3. **Prompt / Front:** Give one concrete reliability near-miss from 2024 that motivated Stripe to replace Envoy.
   **Answer / Rubric:** An Envoy upgrade pulled in a newer `nghttp2` with a default HTTP/2 rapid-reset DDoS mitigation that falsely rejected legitimate traffic for a Stripe service (caught in QA load testing before production).

### Small-Scale & Side-Project Adaptation
- **1–3 Person Team Setup:** **Do NOT build a custom proxy.** Use Envoy, Linkerd, or simple direct client-side load balancing (gRPC / DNS / ALB) because connection cardinality (`clients × cores × servers`) only hurts once you reach hundreds of multi-core nodes fanning into shared services. Only customize/replace your proxy if profiling proves xDS churn or socket count is exhausting server memory.
