# How Uber Migrated 1.5 Million cores and 750 Petabytes of Datalake to the Cloud

- **Company:** Uber
- **Blog Index:** https://www.uber.com/in/en/blog/engineering/
- **Primary Source Article:** [How Uber Migrated 1.5 Million cores and 750 Petabytes of Datalake to the Cloud](https://www.uber.com/in/en/blog/uber-data-lake/)
- **Published:** December 14, 2026
- **Themes:** Storage, Reliability / Resilience / Migrations, Compute / Scheduling / Orchestration
- **Scale / Domain:** 750 PB batch data lake, 1.5 million compute cores across 7 on-prem zones migrated to GCP (GCS + cloud compute) over 3 years (reaching 100% completion in November 2026) with P90 cross-environment replication lag under 2 minutes and ~99% of pipelines migrated without owner code changes

## 1. The Problem & Trigger ("Why did they change?")

### Context & Scale
Uber’s batch data platform underpins mission-critical business operations ranging from near-real-time operational pipelines to large-scale analytical queries (running on Apache Spark and Presto). Prior to the **Cloudlake** migration program, this platform operated across **7 on-premises data center zones** using **Apache Hadoop (HDFS)** for storage and **Apache YARN queues / Kubernetes clusters** (organized as compute resource pools) for compute, totaling **750 petabytes of data** and **1.5 million cores of compute**.

Because Uber had to decommission each of the 7 on-prem zones on fixed deadlines while continuing to serve live production pipelines, the migration could not stop workloads or execute a single big-bang cutover. Instead, on-prem and Google Cloud Platform (GCP) had to operate simultaneously as a single logical hybrid data lake for three years.

### Bottlenecks & Failure Modes
Running a split on-prem and cloud data lake introduced severe architectural, operational, and correctness challenges:
- **Lineage vs. Capacity Unit Mismatch:** Compute capacity is allocated and decommissioned at the granularity of a **compute resource pool** (YARN queue or Kubernetes cluster) mapped to teams, whereas datasets follow **data lineage** (producer/consumer DAGs). Popular datasets have consumers in nearly every pool, so evacuating a zone’s pools inevitably splits producers and consumers across the on-prem/cloud boundary.
- **Peak-Sized Pools Prevent Partial Decommissioning:** Batch pools are sized for peak demand at varying times of day. Migrating half of a pool’s workloads along a dependency graph does not free half of its physical capacity—shrinking a partially evacuated pool risks capacity failures for remaining jobs, stalling zone decommissioning.
- **Constrained Inter-Environment Bandwidth & Cloud Budget:** On-prem and cloud sat in the same geographic region, yet the cross-provider network link had finite bandwidth, and an approved cloud capacity budget prohibited duplicating all 750 PB or over-provisioning parallel clusters.
- **Dual-Write Corruption Risk:** If pipelines in both environments could write to the same logical table during asynchronous replication, concurrent updates would diverge and corrupt datasets at scale.
- **HDFS-to-GCS Semantic & Path Gaps:** Years of Spark/Presto jobs and workflow configurations hardcoded `hdfs://namenode/path/to/data` URIs and relied on HDFS-specific atomic directory-tree renames for job commits—semantics that break on object storage like Google Cloud Storage (GCS).

### Trigger for Change
Hard on-prem zone decommission dates meant every dataset and compute resource pool inside a target zone had to be fully evacuated before power-down—without breaking production SLAs, blowing the cloud budget, or saturating the on-prem-to-GCP network link. Patching individual Spark/Presto pipelines across thousands of jobs was unscalable, forcing Uber to build **Cloudlake**, a unified hybrid platform with federated metadata, selective replication, workload-aware consistency, storage abstractions, and automated MILP-planned batch hand-overs.

## 2. The Solution & Architecture ("What did they introduce?")

### Core Components & Patterns
- **Federated Hive Metastore (HMS) Unified Namespace:** Two federated HMS instances—one on-prem and one in GCP—present a single logical table namespace to Spark and Presto. Jobs reference tables by logical name without knowing whether physical data resides on HDFS, GCS, or both.
- **HiveSync & Reconciliation Service (Selective Replication):** `HiveSync` incrementally and asynchronously replicates selected datasets across environments, backed by a reconciliation service to catch missed updates. Datasets fall into three placement states: **Replicated** (primary + async secondary), **On-prem only** (shrinking to 0% by Q4 2026), and **Cloud only** (growing to 100% end state; replicated peaked at 54% in early 2025 before cloud-only reached >85% by Q2 2026 and 100% by November 2026).
- **Single Write Primary Invariant:** Every dataset has exactly one authoritative writing environment at any point in time. Writes anywhere else are blocked at the platform level, eliminating distributed dual-write conflicts.
- **Workload-Differentiated Consistency Stack:**
  - **Routability Service:** Tracks replication lag per dataset across environments. For replicated tables, the compute scheduler routes interactive/ad hoc queries to any environment where all input datasets meet freshness bounds (balancing compute load rather than overloading the primary), displaying a freshness warning if no copy meets the threshold.
  - **Federated Remote Reads + Auto-Move:** For non-replicated tables, federated HMS resolves cross-environment reads seamlessly over the network link. Link utilization is monitored continuously, and the most I/O-heavy pipelines are automatically moved to the cloud to keep heavy reads local.
  - **Freshness-Based Scheduling:** Before launching scheduled ETL pipelines (which cannot tolerate stale reads because errors cascade downstream), the scheduler checks upstream dataset replication lag, holding and re-checking runs up to a bounded delay (with exemptions for very high-frequency pipelines).
- **HDFS-to-GCS Storage & Auth Abstractions:**
  - **Optimized Spark File Committer:** Replaces HDFS atomic directory-tree renames with a manifest-based commit protocol (and adopts Google’s native object move API to remove remaining copy overhead).
  - **Enhanced GCS Connector with PSC:** Routes GCS traffic over GCP **Private Service Connect (PSC)** private networking rather than public internet.
  - **Proxy FileSystem + Path Translation Service (PTS):** Intercepts hardcoded `hdfs://namenode/...` paths at runtime, looks up the mapped GCS URI from PTS, and rewrites paths transparently.
  - **Storage Access Service (SAS):** Bridges on-prem Kerberos credentials to scoped GCP IAM access tokens (referenced from Uber’s prior security post).
- **Moirai-Based MILP Planner & Batch Migration Orchestrator:** Formulates each zone’s migration as a **Mixed Integer Linear Programming (MILP)** optimization problem (building on the *Moirai* paper, SOSP '25) to choose placement for pools, workloads, and datasets subject to capacity targets, network bandwidth caps, and write-locality constraints while minimizing duplication. Actual execution uses a **connected-component batch orchestrator** (grouping all pipelines sharing output datasets, including symlink targets) that runs dry-run validation, pre-replicates data, pauses pipelines between runs, transfers write authority, reverses replication back to on-prem for remaining consumers, and supports full rollback.

### Data Flow & Lifecycle
1. **Zone Planning (MILP):** The Moirai-based solver ingests pool capacities, dataset sizes, read/write byte rates, lineage edges, and daily cross-link bandwidth limits to output a zone migration plan minimizing duplicated storage and compute pools.
2. **Batch Discovery & Dry-Run:** Starting from a candidate pipeline, the orchestrator recursively traverses shared output datasets (including symlinks) to form an atomic migration batch, then runs a dry-run check without mutating state.
3. **Pre-Replication & Drain:** `HiveSync` replicates the batch’s datasets from HDFS to GCS (achieving P90 replication lag under 2 minutes). On-prem pipelines in the batch are paused between scheduled runs and allowed to drain.
4. **Atomic Write-Authority Hand-Over:** Write authority flips from on-prem to cloud; pipelines resume execution on cloud compute writing to GCS.
5. **Reverse Replication & Seamless Consumption:** Replication direction reverses from GCS to HDFS so remaining on-prem consumers stay fresh via local replicas or federated remote reads; if any step fails, the orchestrator rolls back before partial state leaks.
6. **Runtime Execution:** Spark/Presto queries resolve table names via federated HMS, receive routing placement from the Routability Service (or hold briefly via freshness-based scheduling), translate legacy `hdfs://` URIs through the Proxy FileSystem + PTS, and commit outputs via the manifest-based GCS committer over PSC.

### Before vs. After Comparison
| Dimension | Before (Legacy On-Prem Hadoop) | After (Cloudlake Hybrid & GCP End State) |
|---|---|---|
| **Storage & Compute Stack** | 7 on-prem zones running HDFS and YARN / on-prem Kubernetes (750 PB, 1.5M cores) | Unified hybrid namespace transitioning 100% to GCS and GCP compute by Nov 2026 |
| **Migration Ordering Strategy** | Naive top-down or bottom-up lineage traversal (leaves pools partially empty) | Non-linear, pool- and team-aligned migration planned via Moirai MILP + atomic output batches |
| **Replication & Placement Policy** | Static local HDFS storage; full replication infeasible due to shrinking on-prem disk and budget | Per-dataset selective replication (Replicate vs. Remote Read) optimizing cross-link bytes read vs. bytes changed |
| **Consistency & Scheduling** | Single-environment read-after-write on local HDFS | Single write primary + Routability Service (bounded staleness) + Freshness-based ETL scheduling |
| **HDFS Compatibility** | Direct `hdfs://` paths and atomic directory renames in Spark/Presto jobs | Proxy FileSystem + PTS URI rewriting, manifest-based Spark committer, and PSC-backed GCS connector (~99% zero-change migrations) |

### Architecture & Interaction Diagram
```mermaid
flowchart TD
    subgraph Planning["Zone Planning & Batch Orchestration"]
        MILP["Moirai MILP Solver<br/>(Pool, Bandwidth & Capacity Constraints)"]
        Orch["Batch Migration Orchestrator<br/>(Dry-Run, Pause, Cutover, Rollback)"]
        MILP --> Orch
    end

    subgraph Control["Unified Control & Metadata Plane"]
        HMS["Federated Hive Metastore<br/>(On-Prem HMS + Cloud HMS)"]
        Route["Routability Service<br/>(Lag Tracking & Cluster Placement)"]
        Fresh["Freshness-Based Scheduler<br/>(Piper / uWorc Hold & Release)"]
        PTS["Path Translation Service (PTS)"]
    end

    subgraph OnPrem["On-Premises Zone (HDFS + YARN / K8s)"]
        OnJob["On-Prem Spark / Presto"]
        HDFS[("HDFS Storage")]
    end

    subgraph Cloud["GCP Cloud Zone (GCS + Cloud Compute)"]
        CloudJob["Cloud Spark / Presto<br/>(Manifest Committer + ProxyFS)"]
        GCS[("Google Cloud Storage (GCS)")]
    end

    Orch -->|"Flip Write Primary"| HMS
    Orch -->|"Pause & Resume Batches"| Fresh
    OnJob --> HMS
    CloudJob --> HMS
    Fresh --> Route
    Route -->|"Healthy Local Replica or Remote Read"| OnJob
    Route -->|"Healthy Local Replica or Remote Read"| CloudJob
    CloudJob -->|"Rewrite hdfs:// URIs"| PTS
    CloudJob -->|"Private Service Connect (PSC)"| GCS
    OnJob --> HDFS
    HDFS <-->|"HiveSync Async Replication<br/>(P90 Lag < 2 min) + Reconciler"| GCS
    OnJob -.->|"Federated Remote Read"| GCS
    CloudJob -.->|"Federated Remote Read"| HDFS
```

## 3. Why This Choice & Trade-offs ("Why this over alternatives?")

### Alternatives Considered & Why Rejected
1. **Linear Lineage-Ordered Migration (Top-Down or Bottom-Up DAG Traversal):**
   - *Why considered:* Moving strictly from source datasets downward (or leaf consumers upward) keeps cross-environment dependencies unidirectional.
   - *Why rejected:* Compute pools are sized for peak daily load and map to teams whose pipelines span scattered regions of the lineage graph. Traversing lineage leaves pools partially evacuated indefinitely, making it impossible to shrink or decommission a zone’s physical servers on schedule without risking capacity outages.
2. **Full Mirroring of All 750 PB Across On-Prem and Cloud:**
   - *Why considered:* Keeping every dataset replicated in both environments eliminates cross-provider remote reads and simplifies routing.
   - *Why rejected:* Shrinking on-prem HDFS capacity during zone decommissioning made full on-prem copies impossible, cloud budget caps prohibited 2x storage duplication, and frequently rewritten datasets (e.g., hourly rewrites read only a few times daily) would waste massive cross-link bandwidth replicating unused bytes.
3. **Requiring Application Teams to Rewrite Pipelines for GCS & Dual-Writes:**
   - *Why considered:* Pushes HDFS-to-GCS path and committer changes to individual pipeline owners and avoids building proxy abstractions.
   - *Why rejected:* Rewriting thousands of accumulated Spark/Presto jobs and scripts would stall migration velocity for years, and allowing multi-environment writes would create unresolvable concurrent update conflicts.

### Downsides & Operational Costs Accepted
- **Eventual Consistency & Bounded Scheduling Delays:** Asynchronous `HiveSync` replication removes global read-after-write semantics. Scheduled ETL pipelines must accept bounded wait times (4 out of 5 pipelines waiting on complete inputs started within 1 hour) while upstream replicas catch up, and ad hoc queries occasionally see freshness warnings.
- **Structural Cross-Provider Network Dependency:** Because non-replicated tables rely on federated remote reads, the on-prem-to-GCP link became critical runtime infrastructure requiring continuous monitoring and reactive auto-migration of I/O-heavy jobs.
- **Platform Abstraction Complexity:** Maintaining federated HMS, PTS, Proxy FileSystem, manifest committers, `HiveSync`, and reconciliation daemons introduced substantial temporary platform engineering overhead solely to keep the migration invisible (~99% of pipelines moved without owner edits).

### Industry & Cross-Company Comparison
- **Workload-Differentiated Consistency vs. Synchronous Replication:** Like Meta’s batch-to-streaming and storage migrations, Uber avoided expensive synchronous cross-provider writes by enforcing a **single write primary** and differentiating between interactive queries (bounded staleness) and downstream ETL (freshness gating).
- **MILP Placement vs. Heuristic Scheduling:** Most cloud lift-and-shift migrations rely on manual spreadsheet wave planning; Uber formalized placement via the **Moirai MILP model** (SOSP '25), analogous to how large-scale cluster managers like Borg or Google Slicer use mathematical optimization to balance capacity and network constraints.
- **Transparent Abstraction Layer vs. Schema/Endpoint Cutover:** Similar to Stripe’s DocDB Data Movement Platform and GitHub’s proxy/cutover tooling in OLTP systems, Uber invested in a runtime shim (Proxy FileSystem + PTS + Federated HMS) so product teams experienced a pause between scheduled runs rather than a rewrite.

## 4. Core Concepts Explained

### Concept 1: Selective Replication (Bytes Read vs. Bytes Changed)
In a hybrid cloud, every cross-environment dependency presents a bandwidth vs. storage trade-off:
- **Remote Read:** Pays network cost *per read*. Best for large datasets rewritten frequently (e.g., hourly) but read rarely.
- **Local Replica:** Pays network cost *per write/mutation* plus duplicate storage cost. Best for stable or slowly changing datasets read by hundreds of downstream jobs.
- **Invariant:** The optimal policy depends on the ratio of `bytes_read_across_boundary` to `bytes_mutated`, bounded by total network link capacity and storage budget. Replicating indiscriminately wastes both disk and bandwidth.

### Concept 2: Single Write Primary + Connected-Component Batch Cutover
- **Mechanism:** Every table has a single authoritative environment for writes; all other environments are read-only (either reading a synced replica or reading remotely).
- **Why Connected Components Matter:** If Pipeline A and Pipeline B both write partitions of Table X, migrating A without B would violate single-writer authority. Uber recursively grouped pipelines sharing output datasets (including symlinks) into atomic batches, paused them between scheduled runs, flipped write authority, and reversed replication—ensuring zero concurrent dual-writes.

### Concept 3: Workload-Differentiated Freshness (Routability vs. Freshness Gating)
- **Interactive / Ad Hoc Reads:** Can tolerate bounded replication lag (P90 < 2 minutes). The **Routability Service** distributes reads across any environment whose replica is within freshness bounds, preventing primary-side compute overload.
- **Scheduled ETL Pipelines:** Cannot tolerate stale inputs because a lagging read corrupts derived tables and cascades downstream. **Freshness-based scheduling** acts as a dynamic barrier, delaying job launch up to a bounded cap until all upstream replicas catch up.

### Concept 4: Storage Semantic Bridging (HDFS Rename vs. GCS Object Committer)
- **The Impedance Mismatch:** HDFS provides atomic `O(1)` directory renames (`mv tmp_output final_output`) that Spark’s legacy `FileOutputCommitter` assumes are cheap and atomic. Object stores like GCS treat directories as key prefixes—renaming a directory requires copying and deleting every object, which is slow and non-atomic.
- **The Fix:** Uber adopted a manifest-based GCS committer (recording committed object paths in metadata manifests rather than renaming directories, evolving toward GCS’s native object move API) combined with a Proxy FileSystem backed by PTS to rewrite `hdfs://` paths on the fly.

## 5. Interview Angle & Study Material

### How to Frame This in a System Design Interview
- **When to use:** Large-scale cloud migrations, multi-region/hybrid data lakes, or "how do you migrate petabytes of stateful storage and batch compute without downtime?"
- **30-Second Pitch:** *"When migrating a 750 PB / 1.5M-core data lake on-prem to GCP under hard zone-decommission deadlines, you can’t follow clean DAG order because compute pools span the entire dependency graph. Instead, you keep both environments behind a unified federated Hive Metastore, enforce a single write primary per dataset, use MILP optimization to decide selective replication vs. remote reads per dataset, gate ETL jobs on upstream freshness, and shim legacy `hdfs://` semantics at the platform layer so 99% of pipelines migrate untouched."*
- **Key Metrics to Cite:** **750 PB** data, **1.5 million** cores, **7** on-prem zones, **3-year** migration completing **100%** in Nov 2026, **P90 replication lag < 2 minutes**, **80% (4/5)** of delayed ETL jobs starting within 1 hour, **~99%** of pipelines migrated with zero owner changes.

### Common Interviewer Follow-Up Questions & Answers
1. **Q:** *Why not migrate datasets in strict topological order (sources first, then downstream consumers) so you never have bidirectional cross-cloud dependencies?*
   **A:** Because infrastructure capacity is reclaimed by **compute resource pool / physical zone**, not by lineage depth. A single YARN queue or Kubernetes pool runs jobs across all depths of the DAG. Topological migration leaves pools partially empty for months, and since pools are sized for peak load, you cannot shrink or decommission the zone until 100% of its pool workloads move.
2. **Q:** *How do you prevent an interactive Spark query from overloading the primary environment while avoiding stale data in ETL pipelines?*
   **A:** Separate the consistency guarantees by workload class. Interactive queries use the **Routability Service**, which considers any replica within an acceptable lag bound eligible and picks the environment with available compute capacity. Scheduled ETL pipelines use **freshness-based scheduling**, which holds execution until upstream replicas catch up (bounded by a max delay so pipelines never deadlock).
3. **Q:** *What happens if two pipelines in different compute pools write to the same output dataset?*
   **A:** They violate the single-write-primary invariant if migrated separately. The migration orchestrator builds the transitive closure of pipelines sharing output datasets (including symlinks) and migrates that entire **connected-component batch** atomically—pausing all writers, draining, flipping write authority, and reversing `HiveSync` replication.

### Study Flashcards & Quiz Prompts
1. **Prompt / Front:** What are the three dataset placement states in Cloudlake, and when should a dataset be replicated vs. read remotely?
   **Answer / Rubric:** States: *On-prem only*, *Replicated* (one primary, one async secondary), and *Cloud only*. Replicate when `bytes_read_across_boundary >> bytes_mutated` (hot read, low churn) and budget/disk permit; use federated remote read when the dataset is frequently rewritten (e.g., hourly) but rarely read, or when on-prem capacity is constrained.
2. **Prompt / Front:** Why did hardcoded `hdfs://` paths and Spark's default HDFS committer break on GCS, and how did Uber fix both without editing 99% of pipelines?
   **Answer / Rubric:** Hardcoded `hdfs://namenode/...` URIs fail on GCS, and HDFS atomic directory renames become slow, non-atomic copy+delete operations on object storage. Uber solved URI resolution using a **Proxy FileSystem + Path Translation Service (PTS)** and solved commits using an **optimized manifest-based Spark committer** (plus PSC private networking in the GCS connector).
3. **Prompt / Front:** What is the difference between the unit of *planning* and the unit of *migration execution* in Cloudlake?
   **Answer / Rubric:** The unit of planning is a **compute resource pool** (mapped to zone capacity/decommission deadlines via the Moirai MILP solver), whereas the unit of execution is an atomic **batch of pipelines** sharing output datasets (discovered via recursive output/symlink traversal) to preserve the single write primary invariant.

### Small-Scale & Side-Project Adaptation
- **For a 1–3 person team migrating from on-prem/VM Postgres or MinIO to cloud S3/GCS:**
  - Do not build a custom MILP solver or PTS service. Use a **logical catalog** (e.g., Iceberg REST catalog, DuckLake, or AWS Glue) as your unified namespace, and route legacy paths via environment-injected filesystem prefixes or DNS aliases.
  - Enforce **single-writer authority** per table/bucket prefix using IAM write policies (read-only IAM on the secondary side) and sync infrequently changing hot tables with `rclone` or cloud storage transfer jobs while letting ad hoc queries read remotely.
  - Put a simple **freshness check** (comparing `_SUCCESS` marker timestamps or Iceberg snapshot IDs) at the start of Airflow/Dagster DAGs instead of building a dedicated Routability Service.
