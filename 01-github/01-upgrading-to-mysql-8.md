# Upgrading GitHub.com to MySQL 8.0

- **Company:** GitHub
- **Blog Index:** https://blog.github.com/engineering/infrastructure/
- **Primary Source Article:** [Upgrading GitHub.com to MySQL 8.0](https://blog.github.com/engineering/infrastructure/upgrading-github-com-to-mysql-8-0/)
- **Published:** 2023-12-07 (Updated 2024-05-21)
- **Themes:** Storage, Reliability & Migrations
- **Scale / Domain:** 1,200+ MySQL hosts (Azure VMs and bare metal), 300+ TB of relational data, 5.5 million queries per second across 50+ database clusters (including Vitess horizontally sharded clusters)

---

## 1. The Problem & Trigger ("Why did they change?")

### Context & Scale
GitHub began over 15 years prior as a Ruby on Rails application backed by a single MySQL database. By 2023, MySQL remained GitHub's primary relational store, scaled across a heterogeneous fleet:
- **Fleet footprint:** 1,200+ MySQL hosts spanning both Azure Virtual Machines and bare-metal servers in GitHub's own datacenters.
- **Data & throughput:** 300+ TB of data serving 5.5 million QPS across 50+ database clusters.
- **Partitioning & HA:** Every cluster uses a primary-plus-replicas high-availability topology. Data is partitioned both vertically (product-domain-specific clusters) and horizontally (Vitess clusters for large domains that outgrew a single primary).
- **Operational ecosystem:** Relies on Percona Toolkit, `gh-ost` (online schema migrations), `orchestrator` (topology & failover management), `freno` (replication-lag-aware write throttling), Trilogy (GitHub's MySQL client library), and SolarWinds DPM / VividCortex (query observability).

### Bottlenecks & Failure Modes
Upgrading a fleet of 50+ clusters (compared to only 5 clusters during GitHub's previous major MySQL upgrade) introduced severe operational and correctness risks:
1. **End-of-life (EOL) risk on MySQL 5.7:** Staying on 5.7 meant losing security patches, upstream bug fixes, and performance features (Instant DDLs, invisible indexes, compressed binary logs).
2. **Mixed-version execution & rollback hazard:** Testing and CI could not catch 100% of production edge cases. If an upgraded MySQL 8.0 primary suffered a regression, rolling back required replicating data *backwards* from an 8.0 primary to 5.7 replicas—a configuration MySQL explicitly does not support.
3. **Backward-replication breakages in staging:**
   - **Collation incompatibility:** MySQL 8.0 defaults to `utf8mb4` with `utf8mb4_0900_ai_ci`, which MySQL 5.7 does not recognize (5.7 supports `utf8mb4_unicode_520_ci` / `utf8_unicode_ci`). Promoting an 8.0 primary immediately broke replication on 5.7 replicas.
   - **SQL role incompatibility:** MySQL 8.0 introduced SQL roles (`CREATE ROLE` / role-expansion statements). GitHub's configuration management expanded permission sets using role syntax that crashed downstream 5.7 replica appliers.
4. **Upstream 8.0 replication & query bugs:**
   - **Commit-order sequence ticket exhaustion:** Under GTID replication with `replica_preserve_commit_order = 1` and sustained heavy writes, MySQL versions prior to `8.0.28` suffered an upstream bug (Bug #32891221 / #103636) where commit-order sequence tickets did not wrap around, causing applier worker threads to hang indefinitely.
   - **Write-amplified replication delay:** Write-heavy clusters experienced higher replication lag under 8.0 during write bursts.
   - **Production-only query crashes:** Queries with huge `WHERE IN (...)` lists (tens of thousands of values) passed CI unit/integration tests but crashed MySQL 8.0 in production.
5. **Vitess version advertisement mismatch:** `VTGate` (Vitess's stateless proxy) advertises a MySQL server version to clients. Certain clients (e.g., Java drivers) issued legacy commands such as disabling the query cache on 5.7—which failed with blocking errors once the underlying MySQL server moved to 8.0 (where the query cache was removed) if `VTGate` still advertised 5.7.

### Trigger for Change
MySQL 5.7 was approaching End of Life, meaning GitHub could no longer defer the upgrade without accumulating unpatched security vulnerabilities and operational fragility. Because downtime was unacceptable under GitHub's SLOs/SLAs and the upgrade spanned over a year (starting preparation in July 2022) across 50+ diverse clusters, GitHub needed a repeatable, atomic, per-cluster zero-downtime migration strategy with verified rollback checkpoints at every stage.

---

## 2. The Solution & Architecture ("What did they introduce?")

### Core Components & Patterns
GitHub engineered a five-phase, atomic per-cluster upgrade workflow paired with pre-flight compatibility gates and reversible replication topologies:

1. **Dual-Version CI & Developer Pre-Prod Gates:**
   - Ran MySQL 5.7 and 8.0 side-by-side in CI for all MySQL-backed applications to catch deprecated syntax, unsupported configs, and newly reserved keywords.
   - Added prebuilt MySQL 8.0 containers in GitHub Codespaces and dedicated 8.0 dev clusters.
   - Coordinated schedules across database and application teams via GitHub Projects rolling calendars and issue-template checklists.
2. **Version Floor & Parameter Hardening:**
   - Enforced deploying MySQL `> 8.0.28` to avoid the `replica_preserve_commit_order` sequence-ticket hang.
   - Standardized default charset/collation to `utf8` / `utf8_unicode_ci` (matching the Rails monolith's Trilogy client configuration) and temporarily suppressed 8.0 role-expansion statements during upgrade windows so 8.0-to-5.7 replication remained intact.
3. **Dual-Chain Intermediate Replication Topology:**
   - Placed an upgraded 8.0 primary candidate directly beneath the 5.7 primary, fanning out into two isolated downstream chains: an active serving chain of 8.0 replicas and a warm standby (offline) chain of 5.7 replicas ready for instant rollback.
4. **Orchestrator-Controlled Graceful Failover + Blacklisting:**
   - Instead of in-place upgrading the primary host, `orchestrator` gracefully promoted the 8.0 candidate replica to primary.
   - Immediately blacklisted 5.7 hosts in `orchestrator` as failover candidates so an unplanned failover would never accidentally demote back to 5.7 once cut over (unless intentionally rolled back).
5. **Write Throttling & Query Observability:**
   - Used `freno` to throttle heavy write bursts based on replica lag.
   - Used SolarWinds DPM (VividCortex) query sampling to spot and rewrite crashing queries (e.g., giant `WHERE IN` clauses) during canary replica rollouts before primary promotion.
6. **Keyspace-Scoped Vitess Rollout:**
   - Upgraded Vitess shards one shard at a time and updated `VTGate` version advertisement to 8.0 as soon as the first MySQL host in a keyspace moved to 8.0.

### Data Flow & Lifecycle
1. **Preparation (July 2022 onward):** Benchmark MySQL 8.0 defaults, update fleet tooling (`gh-ost`, `orchestrator`, Percona Toolkit) for mixed-version awareness, and validate apps against dual 5.7/8.0 CI.
2. **Step 1 — Rolling Replica Upgrades (DC by DC):** Upgrade a single offline replica to 8.0, validate stability, then route production read traffic to it while monitoring latency and SolarWinds DPM. Gradually upgrade all serving replicas across each datacenter to 8.0 while keeping enough offline 5.7 replicas in reserve to absorb full read load if rollback is triggered.
3. **Step 2 — Update Replication Topology:** Position one 8.0 primary candidate directly under the 5.7 primary, with two downstream replication chains: (a) serving 8.0 replicas and (b) offline rollback-ready 5.7 replicas. Keep this state brief (hours at most).
4. **Step 3 — Graceful Primary Promotion:** Use `orchestrator` to promote the 8.0 candidate to primary. The 8.0 primary now replicates forward to 8.0 serving replicas *and* backward (with compatible charset/roles) to the offline 5.7 rollback chain. Blacklist 5.7 hosts from automatic failover.
5. **Step 4 — Ancillary Server Upgrades:** Upgrade backup and non-production/internal-facing replicas to 8.0 for fleet consistency.
6. **Step 5 — 24-Hour Soak & Cleanup:** Observe at least one full 24-hour peak traffic cycle. Once validated, decommission the standby 5.7 rollback servers.

### Before vs. After Comparison
| Dimension | Before (Legacy MySQL 5.7 Fleet) | After (MySQL 8.0 Upgrade Architecture) |
|---|---|---|
| **Database Engine & Features** | MySQL 5.7 (nearing EOL; lacked Instant DDLs, invisible indexes, compressed binlogs) | MySQL >8.0.28 across 1,200+ hosts (active security patches, Instant DDLs, invisible indexes, compressed binlogs) |
| **Upgrade Scope & Coordination** | Last major upgrade covered ~5 clusters with ad-hoc manual coordination | 50+ vertically/horizontally sharded clusters upgraded atomically over >1 year via GitHub Projects calendars & checklists |
| **CI & Compatibility Validation** | Single-version MySQL testing in CI | Dual-version (5.7 + 8.0) CI, Codespaces 8.0 containers, and query sampling via SolarWinds DPM |
| **Primary Cutover & Rollback** | Direct upgrades risk prolonged downtime on failure | Replica-first DC rollout, dual-chain topology, `orchestrator` graceful failover, and verified 8.0-to-5.7 backward replication rollback window |
| **Client & Proxy Consistency** | Mixed drivers assumed 5.7 behavior (e.g., `query_cache` toggles) | Standardized Trilogy client configs + synchronized `VTGate` 8.0 version advertisement per Vitess keyspace |

### Architecture & Interaction Diagram

```mermaid
flowchart TD
    App["GitHub Rails Monolith & Services<br/>(Trilogy / Vitess Clients)"] -->|"Writes & Reads"| VT["VTGate / Proxy Layer<br/>(Advertises MySQL 8.0)"]
    VT -->|"Writes"| P8["MySQL 8.0 Primary<br/>(Promoted via Orchestrator)"]
    P8 -->|"GTID Replication<br/>(utf8_unicode_ci, no 8.0 roles)"| R8["Serving MySQL 8.0 Replicas<br/>(DC-by-DC Read Traffic)"]
    P8 -->|"Backward Replication<br/>(24h Rollback Safety Window)"| R57["Offline MySQL 5.7 Replicas<br/>(Blacklisted in Orchestrator)"]
    VT -->|"Reads"| R8
    Freno["freno Write Throttler"] -->|"Monitors Lag & Throttles"| P8
    DPM["SolarWinds DPM / VividCortex"] -->|"Query Sampling & Crash Detection"| R8
    Orch["Orchestrator"] -->|"Graceful Failover & 5.7 Blacklist"| P8
```

```mermaid
sequenceDiagram
    participant App as "Application & Clients"
    participant Orch as "Orchestrator"
    participant P57 as "MySQL 5.7 Primary"
    participant C8 as "MySQL 8.0 Candidate"
    participant R8 as "Serving 8.0 Replicas"
    participant R57 as "Offline 5.7 Rollback Chain"

    Note over P57,R57: Step 1-2: Replicas upgraded DC-by-DC, dual chain formed under C8
    P57->>C8: "Replicate GTID stream (5.7 -> 8.0)"
    C8->>R8: "Forward replicate (8.0 -> 8.0 serving reads)"
    C8->>R57: "Backward replicate (8.0 -> 5.7 standby)"
    Note over Orch,C8: Step 3: Graceful Primary Cutover
    Orch->>C8: "Graceful failover / Promote to Primary"
    Orch->>R57: "Blacklist 5.7 hosts from auto-failover"
    App->>C8: "Route production writes to 8.0 Primary"
    App->>R8: "Route production reads to 8.0 Replicas"
    Note over C8,R57: Step 5: Soak >= 24h peak cycle, then decommission R57
```

---

## 3. Why This Choice & Trade-offs ("Why this over alternatives?")

### Alternatives Considered & Why Rejected
1. **In-Place Primary Upgrade:**
   - *Why rejected:* Upgrading binaries directly on the active primary forces primary downtime during restart/upgrade and leaves no warm fallback if an 8.0 regression manifests under production write load. Promoting an already-synced 8.0 replica via `orchestrator` preserves availability and keeps a 5.7 fallback path alive.
2. **Big-Bang Fleet Cutover (Upgrading All Clusters Together):**
   - *Why rejected:* GitHub's 50+ clusters serve vastly different product-domain workloads. A big-bang cutover would amplify blast radius—a single crashing query pattern (like giant `WHERE IN` clauses) could impact multiple domains simultaneously—and could not be scheduled cleanly around other major infrastructure changes.
3. **One-Way Cutover Without Backward Replication (Forward-Only Rollout):**
   - *Why rejected:* Because CI could not simulate 100% of production query shapes and concurrency patterns, losing the ability to roll back the primary without data loss would violate GitHub's strict availability SLOs.

### Downsides & Operational Costs Accepted
- **Multi-quarter duration & coordination tax:** Preparation and rollout took over a year, requiring dedicated project tracking (GitHub Projects), checklists, and cross-team coordination.
- **Temporary feature deferral during mixed-version windows:** To keep 8.0-to-5.7 backward replication working, GitHub had to hold back MySQL 8.0 defaults (`utf8mb4_0900_ai_ci` and SQL roles) until the 5.7 rollback window closed.
- **Fragile backward replication on heterogeneous-client clusters:** While the Rails monolith's uniform Trilogy configuration kept backward replication reliable, clusters accessed by diverse non-Rails clients/languages saw backward replication break within hours, shrinking the safe rollback window.
- **Manual intervention overhead:** Many steps still required human operator execution and verification across the 50+ clusters, highlighting a future need for deeper fleet self-healing and automation.

### Industry & Cross-Company Comparison
- **GitHub vs. Stripe (`Database Mirroring` / `DocDB`):** GitHub relied on dual-version CI, canary read replicas, and backward replication safety nets for MySQL; Stripe pairs live traffic mirroring against candidate database versions with an automated Data Movement Platform to validate queries and regressions before primary cutover.
- **GitHub vs. Airbnb (`Production Workload Replay`):** Airbnb captures and replays real production SQL workloads offline to catch query planner and crash regressions before touching production primaries; GitHub caught production-only query crashes (such as massive `WHERE IN` clauses) on canary 8.0 read replicas monitored by VividCortex/DPM before promoting an 8.0 primary.
- **Domain Partitioning Payoff:** Much like LinkedIn and Uber isolate stateful blast radii by domain/shard, GitHub's prior investment in vertical product-domain partitioning and Vitess sharding meant one bad query only blocked a single cluster's upgrade rather than stalling the entire company.

---

## 4. Core Concepts Explained

### Concept 1: Backward Replication & Mixed-Version Compatibility
- **Mechanics:** MySQL officially guarantees replication from version $N$ (primary) to $N+1$ (replica), but *not* from $N+1$ back to $N$. During a major upgrade, if you promote an 8.0 primary and want a zero-data-loss rollback to 5.7, the 8.0 primary's binary log events must remain parseable and executable by 5.7 replicas.
- **Invariants:** Any feature, character collation (`utf8mb4_0900_ai_ci`), SQL syntax (`CREATE ROLE`), or binlog format unique to 8.0 breaks the 5.7 SQL applier thread immediately upon replication.
- **Failure Modes & When to Use:** Heterogeneous clients with differing connection charsets can emit incompatible binlog metadata within hours. Use backward replication strictly as a short-lived (e.g., 24-hour) safety bridge with standardized client drivers (`Trilogy`), never as a permanent topology.

### Concept 2: Replica-First Staged Rollout & Dual Replication Chains
- **Mechanics:** Instead of upgrading the primary in place, operators upgrade read replicas one datacenter at a time, validate real read workloads, and then construct a tree where a single 8.0 candidate replica sits between the old 5.7 primary and two separate replica pools (serving 8.0 vs. standby 5.7).
- **Invariants:** Read capacity is always backed by a warm 5.7 fallback until 8.0 replicas prove stable; primary promotion (`orchestrator` graceful failover) only flips the write leader after 8.0 has already proven itself on read traffic.
- **When to Use:** Standard pattern for zero-downtime stateful datastore upgrades (MySQL, PostgreSQL, Redis) when binary/storage-engine changes prevent instant in-place restarts.

### Concept 3: GTID Commit-Order Preservation & Write Throttling
- **Mechanics:** Parallel replica appliers execute transactions concurrently for throughput, but `replica_preserve_commit_order = 1` forces them to commit in the exact order of the primary's binlog so GTID sets remain gap-free and consistent across failovers.
- **Failure Modes:** High write volume can amplify replication lag or trigger subtle applier queue bugs (such as MySQL `< 8.0.28` sequence-ticket exhaustion hanging all applier workers). Tools like `freno` continuously poll replica lag and proactively throttle non-critical background writes (like schema migrations or batch jobs) before lag breaches SLOs.

### Concept 4: Proxy Version Advertisement (`VTGate` in Vitess)
- **Mechanics:** In sharded systems fronted by a smart proxy like Vitess's `VTGate`, clients connect to the proxy speaking the MySQL wire protocol, and the proxy advertises a server version string during the initial handshake.
- **Invariants:** Client drivers (JDBC, Go, Ruby) change query-setup behavior based on that advertised version (e.g., issuing `SET query_cache_type = OFF` for 5.7). The proxy's advertised version must match the lowest/target capability of the underlying shards to prevent protocol/command errors during rolling upgrades.

---

## 5. Interview Angle & Study Material

### How to Frame This in a System Design Interview
- **When to bring it up:** Questions about *"How do you upgrade a critical relational database with zero downtime?"*, *"How do you safely migrate 300+ TB of stateful data?"*, or *"Design a deployment/migration strategy for a multi-cluster database fleet."*
- **30-second pitch:** *"At GitHub's scale—1,200+ MySQL hosts, 300+ TB, and 5.5M QPS across 50+ clusters—you never upgrade a primary in place. You run dual-version CI first, roll out 8.0 replicas DC-by-DC to catch production-only query crashes, build a dual replication chain with an 8.0 primary candidate feeding both serving 8.0 replicas and standby 5.7 replicas, gracefully fail over with Orchestrator, and enforce compatible charsets/privileges so 8.0-to-5.7 backward replication keeps a 24-hour zero-data-loss rollback window open."*
- **Key metrics to cite:** 1,200+ hosts, 300+ TB, 5.5M QPS, 50+ clusters (up from 5 in the prior major upgrade), >1 year total timeline, >=24-hour soak cycle before decommissioning 5.7 rollback replicas, MySQL `> 8.0.28` bug threshold.

### Common Interviewer Follow-Up Questions & Answers
1. **Q:** *If MySQL doesn't officially support replicating from 8.0 back to 5.7, how did GitHub keep rollback safe after promoting an 8.0 primary?*
   **A:** GitHub tested 8.0-to-5.7 replication in staging first, identified the two concrete breakers—MySQL 8.0's new default collation (`utf8mb4_0900_ai_ci`) and 8.0 SQL role statements—and temporarily pinned the default charset/collation to `utf8` / `utf8_unicode_ci` while suppressing role-expansion commands during the upgrade window. Uniform client settings in Rails/Trilogy kept binlog events 5.7-compatible through the 24-hour soak period.
2. **Q:** *Why couldn't CI testing alone guarantee a safe upgrade? Give a concrete failure mode.*
   **A:** CI uses synthetic datasets and limited query shapes. In production, GitHub hit queries with massive `WHERE IN` clauses containing tens of thousands of values that passed CI cleanly but crashed MySQL 8.0 under real data/memory conditions, plus an upstream GTID applier hang (`Bug #32891221`) triggered only under sustained heavy write load. Canarying read replicas first with SolarWinds DPM query sampling exposed these issues before any primary was promoted.
3. **Q:** *Why did GitHub blacklist 5.7 hosts in `orchestrator` immediately after promoting the 8.0 primary?*
   **A:** Once production writes hit the 8.0 primary, an unplanned automated failover back to a 5.7 replica could accidentally trigger an uncoordinated downgrade—potentially breaking clients expecting 8.0 behavior or losing compatibility if 8.0-only state had been introduced. Rollback had to be an explicit, operator-controlled decision, not an accidental side effect of a transient network blip.
4. **Q:** *How did horizontal sharding with Vitess complicate the upgrade compared to standalone primary-replica clusters?*
   **A:** Each Vitess keyspace had to be upgraded shard by shard, and `VTGate` (the proxy layer) advertises the MySQL version to clients during handshake. For instance, a Java client issued `query_cache` commands when `VTGate` advertised 5.7, causing errors against 8.0 shards where the query cache was removed—so GitHub had to synchronize updating `VTGate`'s advertised version to 8.0 as soon as the first host in a keyspace upgraded.

### Study Flashcards & Quiz Prompts
1. **Prompt / Front:** What are the 5 sequential steps of GitHub's per-cluster MySQL 8.0 upgrade plan, and what is the purpose of Step 2's dual replication chain?
   **Answer / Rubric:** (1) Rolling replica upgrades DC-by-DC while keeping 5.7 standby capacity; (2) Dual replication chain with an 8.0 primary candidate under the 5.7 primary feeding both serving 8.0 replicas and offline 5.7 rollback replicas; (3) Graceful primary promotion via `orchestrator` + blacklisting 5.7 hosts from auto-failover; (4) Upgrade ancillary/backup nodes; (5) 24-hour peak-cycle soak, then decommission 5.7 nodes. Step 2 isolates serving traffic onto 8.0 while minimizing the time spent in a mixed chain before cutover.
2. **Prompt / Front:** Which two specific MySQL 8.0 features broke backward replication to 5.7 replicas in GitHub's staging tests, and how were they mitigated?
   **Answer / Rubric:** (1) Default `utf8mb4_0900_ai_ci` collation (mitigated by pinning `utf8` / `utf8_unicode_ci` matching Rails/Trilogy); (2) MySQL 8.0 SQL `ROLE` management statements injected by config management (mitigated by temporarily adjusting permission definitions to avoid role statements during the upgrade window).
3. **Prompt / Front:** Why did GitHub insist on deploying a MySQL version strictly greater than `8.0.28`, and how did they manage write-heavy replication lag?
   **Answer / Rubric:** Versions `<= 8.0.28` had an upstream bug (`Bug #32891221`) under GTID + `replica_preserve_commit_order=1` + sustained heavy writes where commit-order sequence tickets overflowed instead of wrapping, hanging applier threads indefinitely. For write-induced replication lag, GitHub used `freno` to throttle write workloads based on replica lag.

### Small-Scale & Side-Project Adaptation
- **For a 1–3 person team on managed cloud DBs (RDS, Cloud SQL, PlanetScale):**
  - Skip building custom `orchestrator` + `freno` + dual-chain topology automation; instead use **managed blue/green deployments** (e.g., AWS RDS Blue/Green Deployments), which automate spinning up a logical/physical replica on the new major version, syncing it, letting you run read/smoke tests, and executing a sub-minute switchover.
  - Still adopt GitHub's **pre-flight hygiene**: run a matrix CI job testing both old and new MySQL versions, pin your application's `charset`/`collation` explicitly rather than relying on server defaults, and audit slow/giant `IN (...)` queries before flipping the switch.
  - Keep a tested backup/snapshot (or short-lived logical replica) for rollback, and validate over at least one full daily traffic peak before deleting the old instance.
