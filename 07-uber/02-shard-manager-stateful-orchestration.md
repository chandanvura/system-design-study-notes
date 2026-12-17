# Introducing Shard Manager

- **Company:** Uber
- **Blog Index:** https://www.uber.com/in/en/blog/engineering/
- **Primary Source Article:** [Introducing Shard Manager](https://www.uber.com/in/en/blog/introducing-shard-manager/)
- **Published:** November 11, 2026
- **Themes:** Compute / Scheduling / Orchestration, Storage, Reliability / Resilience / Migrations
- **Scale / Domain:** General-purpose open-source stateful shard orchestration service (Go, gRPC, etcd) powering Cadence Matching at billion-requests/day scale; achieved 38% lower CPU on hottest host, reduced hottest-to-average utilization ratio from ~2.3x to ~1.4x, enabling ~40% fewer hosts

## 1. The Problem & Trigger ("Why did they change?")

### Context & Scale
Large stateful and partitioned services—such as **Cadence** (Uber’s distributed workflow orchestration engine processing **billions of requests every day**)—partition work into shards (for Cadence’s **Matching** service, shards are task lists that dispatch workflow and activity tasks to workers). Previously, Cadence relied on the Go implementation of **Ringpop**, a decentralized consistent-hashing library where each participating host independently derived shard ownership from its local view of cluster membership.

### Bottlenecks & Failure Modes
Consistent hashing / shard-count balancing broke down in three fundamental ways at Uber’s scale:
1. **Load Skew Blindness (Count != Load):** Distributing an equal *number* of shards per host ignores massive traffic skew between shards. A handful of hot task lists could saturate one host’s CPU while neighboring hosts sat largely idle.
2. **Cluster Sizing & Autoscaler Amplification:** Because a cluster must be provisioned so its *hottest* host survives peak load, skewed placement forced engineers either to manually add/remove hosts to reshuffle the hash ring, or watch autoscalers keep adding hosts until even the hottest host dropped below target CPU—leaving most of the fleet severely underutilized.
3. **Opaque Ownership & No Operator Steering:** Without a centralized authoritative assignment record, inconsistent gossip membership views made shard ownership hard to debug during incidents, and operators could not drain a specific host or move a hot shard without altering cluster membership.

### Trigger for Change
Operating billion-request/day Cadence clusters on Ringpop created an unsustainable choice between constant manual operational toil and ~40% wasted compute capacity. Uber needed an **explicit, load-aware, inspectable shard placement plane** decoupled from application business logic and kept completely outside the hot request data path.

## 2. The Solution & Architecture ("What did they introduce?")

### Core Components & Patterns
Uber built and open-sourced **Shard Manager** (in the `cadence-workflow` GitHub organization) using **Go**, **gRPC**, and **etcd**, structured into five main components:
- **Shard Manager Service (Control Plane):** Runs an elected leader per **namespace** (isolating configuration and rebalancing policies per sharded service/shard set). Continuously computes optimal shard-to-executor assignments based on reported shard loads and executes controlled rebalancing.
- **Executors:** Application hosts (e.g., Cadence **Matching** hosts) running the Shard Manager Go executor client. They process assigned shards, send periodic heartbeats, report per-shard load metrics, and execute lifecycle hooks when shards are assigned or revoked.
- **Spectators:** Callers/routers (e.g., Cadence **Frontend** hosts) running the spectator client. They subscribe to ownership update streams from Shard Manager, cache the shard-to-executor map locally, and route requests directly to the owning executor. (A single service can act as both Executor and Spectator when peers forward requests to each other.)
- **etcd:** Persists authoritative shard assignment state across controller failures and coordinates leader election per namespace. Applications communicate only with Shard Manager—never directly with `etcd`.
- **`smctl` CLI:** Operator interface allowing engineers to inspect shard owners, list executors, drain an entire executor host, or drain/restore individual shards during debugging or maintenance.

### Data Flow & Lifecycle
1. **Heartbeat & Load Reporting:** Executors periodically heartbeat to the Shard Manager leader for their namespace and report smoothed per-shard load measurements.
2. **Load-Aware Greedy Rebalancing:** Shard Manager evaluates host utilization against upper and lower acceptance thresholds. Rather than running an expensive global solver on every tick, a **greedy balancing algorithm** picks moves that bring source and destination host loads closer together (e.g., moving a 60-load shard rather than a 100-load shard from a 160-load host to a 40-load host so both land at 100), constrained by smoothed load metrics, a **movement budget**, and a **per-shard cooldown** to prevent thrashing on transient spikes.
3. **State Persistence & Ownership Update:** When an assignment changes, Shard Manager persists the new mapping in `etcd`, notifies affected Executors (via heartbeat/assignment response) to stop/start shard processors, and streams the updated shard map to Spectators.
4. **Data-Plane Routing (Zero Control-Plane Hop):** Spectators resolve shard IDs using their locally cached shard map and send application RPCs directly to the owning Executor. Shard Manager sits strictly off the request path.
5. **Safe Dual-System Migration:** To migrate live Cadence clusters from Ringpop to Shard Manager without split-brain ownership, Uber stored per-shard migration state in Cadence’s shared database-backed configuration store so all Frontend and Matching nodes observed a consistent source of truth during rollout.

### Before vs. After Comparison
| Dimension | Before (Ringpop Consistent Hashing) | After (Shard Manager Control Plane) |
|---|---|---|
| **Placement Signal** | Uniform shard *count* via consistent hashing on cluster membership | Application-reported *shard load* with greedy balancing within acceptance bands |
| **Ownership Truth** | Decentralized gossip membership views (prone to temporary divergence) | Authoritative assignment state persisted in `etcd` and streamed to Spectators |
| **Operator Controls** | Indirect only (add/kill nodes to perturb hash ring) | Explicit `smctl` commands to inspect owners, drain hosts, or drain/restore shards |
| **Hottest-to-Avg Utilization** | ~2.3x average host utilization on hottest host | Reduced to ~1.4x average; **38% CPU reduction** on hottest Matching host |
| **Fleet Efficiency** | Sized for worst-case hot host; autoscalers over-provision fleet | Same traffic served on **~40% fewer hosts**; within 5% of optimal solver in 23/24 snapshots |

### Architecture & Interaction Diagram
```mermaid
flowchart TD
    subgraph Control["Control Plane (Off Request Path)"]
        SM["Shard Manager Leader<br/>(Go / gRPC, Greedy Rebalancer)"]
        ETCD[("etcd<br/>(Assignment State & Leader Election)")]
        CLI["smctl CLI<br/>(Inspect, Drain Host, Drain Shard)"]
        SM <-->|"Persist Assignments & Leases"| ETCD
        CLI -->|"Admin RPCs"| SM
    end

    subgraph Data["Data Plane (Application Request Path)"]
        FE["Spectator: Cadence Frontend<br/>(Cached Shard Map)"]
        EX1["Executor 1: Cadence Matching<br/>(Holds Shards A, B)"]
        EX2["Executor 2: Cadence Matching<br/>(Holds Shard C)"]
        FE -->|"Direct App RPC (Hot Path)"| EX1
        FE -->|"Direct App RPC (Hot Path)"| EX2
    end

    SM -->|"Stream Shard Map Updates"| FE
    EX1 -->|"Heartbeats + Per-Shard Load"| SM
    EX2 -->|"Heartbeats + Per-Shard Load"| SM
    SM -->|"Assign / Revoke Shards"| EX1
    SM -->|"Assign / Revoke Shards"| EX2
```

## 3. Why This Choice & Trade-offs ("Why this over alternatives?")

### Alternatives Considered & Why Rejected
1. **Adopting Apache Helix (on ZooKeeper):**
   - *Why considered:* Proven open-source cluster/shard manager with rich state-machine transitions.
   - *Why rejected:* Helix’s primary interface is Java, whereas Uber’s Cadence stack is Go (Uber’s partial `go-helix` client was archived in 2020). Furthermore, Helix clients talk directly to Apache ZooKeeper and couple to Helix’s ZooKeeper data layout—forcing teams to provision ZooKeeper and leak storage internals into every service.
2. **Embedding the Placement Controller Directly Inside Each Sharded Service:**
   - *Why considered:* Avoids deploying and operating a standalone Shard Manager control-plane service.
   - *Why rejected:* Duplicates complex leader election, balancing algorithms, and assignment state management across every application codebase and burdens data-plane hosts with control-plane coordination.
3. **Running a Full Constraint / MIP Solver on Every Rebalance Cycle:**
   - *Why considered:* Could theoretically find the globally minimum load variance across all hosts.
   - *Why rejected:* A greedy algorithm with movement budgets and cooldowns achieved near-optimal quality (within **5% of a constraint solver in 23 of 24 workload snapshots**, and within **1% in 14**) with far lower compute cost, simpler invariants, and less disruptive shard churn.

### Downsides & Operational Costs Accepted
- **Additional Control-Plane Infrastructure (`Shard Manager` + `etcd`):** Teams must operate Shard Manager and `etcd` (though Uber plans to make `etcd` optional so Shard Manager can run purely in memory for simpler deployments).
- **Load-Metric Dependency:** Balancing quality is only as accurate as the application’s reported load metric; poorly chosen or noisy load signals can misguide placement.
- **Damped Convergence Speed:** Smoothed load windows, movement budgets, and post-move cooldowns deliberately sacrifice instantaneous reaction speed during sudden spikes to prevent destructive shard-flapping oscillations.
- **Migration Coordination Complexity:** Transitioning an existing live service from consistent hashing requires a shared configuration truth (e.g., Cadence’s DB-backed config) to prevent split-brain routing during rollout.

### Industry & Cross-Company Comparison
- **Precedent Family (Slicer, Facebook Shard Manager, Service Fabric):** Uber explicitly modeled Shard Manager on the decoupled control-plane pattern pioneered by **Google Slicer**, **Facebook (Meta) Shard Manager**, and **Azure Service Fabric**—keeping the coordinator off the request path while caching assignments on clients.
- **Contrast with Consistent Hashing (GitHub Redis / Ringpop):** Hash rings excel for stateless or uniform-key workloads (like GitHub’s sharded Redis rate limiter) where zero coordination overhead matters most, but fail when individual shards exhibit heavy power-law traffic skew as in Cadence task lists.
- **Contrast with Kubernetes Stateful Operators (LinkedIn / Netflix):** While Kubernetes StatefulSets and custom operators manage pod-level lifecycle and host maintenance, Shard Manager operates at the *sub-pod logical shard* level (thousands of dynamic task lists mapped onto a pool of Go processes).

## 4. Core Concepts Explained

### Concept 1: Control-Plane vs. Data-Plane Separation (Spectator / Executor Pattern)
- **Mechanics:** Shard Manager (control plane) never proxies application traffic. Instead, **Executors** report load and receive assignments, while **Spectators** receive streaming shard-map updates and cache them in memory to route requests directly to Executors.
- **Why It Matters:** If Shard Manager stalls or restarts for a few seconds, existing data-plane traffic continues flowing uninterrupted using cached mappings—preserving sub-millisecond RPC latency and blast-radius isolation.

### Concept 2: Count-Based Hashing vs. Load-Aware Placement
- **Mechanics:** Consistent hashing guarantees roughly `N / M` shards per host, assuming all shards cost the same. Real workloads follow Zipfian/power-law distributions where 1% of shards generate 30%+ of CPU/QPS.
- **Failure Mode:** Sizing clusters for the hottest host means a 2.3x hot-to-average ratio wastes over half the fleet’s compute. Explicit load-aware placement decouples shard ownership from host count so one hot shard can be isolated on an otherwise lightly loaded host without adding machines.

### Concept 3: Hysteresis, Movement Budgets, and Cooldowns in Rebalancing
- **Mechanics:** Naive rebalancing ("move shards whenever host A > host B") causes **oscillation (thrashing)**—moving a shard transfers its warm caches and initialization cost, causing temporary spikes that trigger another move.
- **Stabilizers:** Shard Manager uses (1) **exponentially/time-smoothed load** to filter transient blips, (2) **upper/lower acceptance bands** around the mean so "good enough" hosts aren't touched, (3) a **movement budget** capping churn per cycle, and (4) a **cooldown period** after any shard move.

### Concept 4: Split-Brain Prevention During Ownership Migrations
- **Mechanics:** When migrating from decentralized Ringpop to centralized Shard Manager, if Frontend Node 1 routes via Ringpop while Frontend Node 2 routes via Shard Manager, two different Matching hosts may think they own the same shard simultaneously.
- **Mitigation:** Coordinate the ownership mode transition through a strongly consistent shared source of truth (Cadence’s DB-backed configuration store) rather than slow eventual-consistency config propagation.

## 5. Interview Angle & Study Material

### How to Frame This in a System Design Interview
- **When to use:** Designing a distributed task queue, workflow engine, stateful stream processor, in-memory cache/index tier, or any multi-tenant partitioned service suffering from hot-shard skew.
- **30-Second Pitch:** *"Consistent hashing balances shard counts, not shard load—so one hot shard forces you to over-provision the whole cluster. To solve this without putting a coordinator in the request path, introduce a decoupled Shard Manager control plane backed by etcd: Executors heartbeat per-shard load, a greedy rebalancer with cooldowns and movement budgets shifts shards within acceptance bands, and Spectators cache the streamed shard map to route RPCs directly."*
- **Key Metrics to Cite:** **38% CPU reduction** on hottest host, hot-to-average ratio dropped from **~2.3x to ~1.4x**, **~40% fewer hosts** needed for the same billion-request/day workload, within **5% of optimal constraint solver in 23/24 snapshots**.

### Common Interviewer Follow-Up Questions & Answers
1. **Q:** *Doesn't putting a centralized Shard Manager in charge of routing create a single point of failure and latency bottleneck?*
   **A:** No, because Shard Manager is strictly off the data path. Spectators cache the shard map locally and route directly to Executors. If the Shard Manager leader crashes, `etcd` elects a new leader while existing traffic continues unharmed; only *rebalancing* and *new failovers* pause briefly during leader election.
2. **Q:** *How do you prevent Shard Manager from constantly shuffling shards around during bursty traffic?*
   **A:** Through four damping mechanisms: smoothed load measurements (ignoring brief spikes), acceptance bands around average load (no moves if already balanced enough), a strict movement budget per rebalance interval, and a per-shard cooldown after reassignment. Also, the greedy picker selects a shard whose load best closes the gap rather than blindly moving the biggest shard.
3. **Q:** *Why not just split hot shards into smaller shards instead of building a load-aware placement manager?*
   **A:** Splitting works for some key-range stores, but in systems like Cadence Matching, a shard corresponds to a logical *task list* with ordering/locality semantics, and workloads fluctuate dynamically over time. Even with sub-sharding, you still need operator controls (`smctl` drain host/shard) and load-aware bin-packing to avoid hot hosts and enable zero-downtime maintenance.

### Study Flashcards & Quiz Prompts
1. **Prompt / Front:** Distinguish the roles of **Executors**, **Spectators**, and **etcd** in Uber’s Shard Manager architecture.
   **Answer / Rubric:** **Executors** process assigned shards, run lifecycle hooks, and send heartbeats + per-shard load reports to Shard Manager. **Spectators** receive streamed shard-map updates and cache them to route client requests directly to owning Executors. **etcd** stores authoritative shard assignments and handles per-namespace leader election (never accessed directly by app clients).
2. **Prompt / Front:** Host A has load 160 (shards of load 100 and 60) and Host B has load 40 (mean = 100). Which shard does Shard Manager move and why?
   **Answer / Rubric:** It moves the **60-load shard**, resulting in Host A = 100 and Host B = 100 (perfectly balanced). Moving the largest shard (100) would invert the imbalance (A = 60, B = 140), illustrating why Shard Manager’s greedy algorithm evaluates gap reduction rather than always picking the heaviest shard.
3. **Prompt / Front:** Why did Uber reject Apache Helix and embedded placement controllers?
   **Answer / Rubric:** **Apache Helix** is Java-centric (poor fit for Uber’s Go ecosystem; `go-helix` was archived in 2020) and couples clients directly to ZooKeeper’s data layout. **Embedded controllers** duplicate complex state/coordination across every service codebase instead of providing a reusable shared infrastructure plane.

### Small-Scale & Side-Project Adaptation
- **For a 1–3 person team running a sharded Go/Rust/Python worker service:**
  - Start with static partitions (`N` shards, e.g., 64 or 256) stored in a single **Postgres advisory-lock / lease table** or **etcd** keyspace (`shard_id -> owner_pod_id, lease_expiry`).
  - Have workers renew leases every 5–10s and publish simple CPU/queue-depth metrics; add a tiny leader loop (using Postgres `pg_try_advisory_lock`) that only reassigns shards when a host exceeds 2x median load or misses heartbeats.
  - Only adopt a full standalone Shard Manager service when you have multiple distinct stateful microservices or thousands of dynamic shards causing measurable fleet over-provisioning (>20–30% wasted hosts).
