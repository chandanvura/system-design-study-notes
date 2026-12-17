# From Batch to Streaming: Reusing a Migration Methodology at Meta Scale

- **Company:** Meta
- **Blog Index:** https://engineering.fb.com/
- **Primary Source Article:** [From Batch to Streaming: Reusing a Migration Methodology at Meta Scale](https://engineering.fb.com/2026/12/14/data-infrastructure/from-batch-to-streaming-reusing-a-migration-methodology-at-meta-scale/)
- **Published:** 2026-12-14
- **Themes:** Streaming / Event Pipelines, Reliability / Resilience / Migrations
- **Scale / Domain:** Hundreds of stateful real-time ads-ranking pipelines on XStream migrating state from remote ZippyDB to local RocksDB + cloud backup; 1-week to 1-month state warmup windows; 99.8%–100% value agreement and >99.7% user coverage checks over 30-day validation windows

## 1. The Problem & Trigger ("Why did they change?")

### Context & Scale
Meta's ads ranking ML models rely on real-time user activity signals—such as how many times a person interacted with a particular ad category in the past hour, week, or month—computed continuously by stateful streaming pipelines on **XStream** (Meta's stream processing platform). Historically, these hundreds of stateful pipelines stored their memory/state remotely in **ZippyDB**, Meta's distributed key-value database.

### Bottlenecks & Failure Modes
1. **Remote State Network & Capacity Overhead:** Stream processing exhibits high key locality: pipelines repeatedly read and update the same keys. Storing state in remote ZippyDB forced a network round-trip on every lookup and update, and required reserving per-shard capacity for peak load—capacity that sat idle off-peak yet remained costly at scale.
2. **High Launch Cost for New Real-Time Signals:** Because every stateful pipeline consumed remote ZippyDB shards and network IOPS, launching new real-time ads-ranking signals became increasingly resource-intensive.
3. **Hard-to-Migrate Live Streaming Semantics:** Once XStream built a new local-state architecture (RocksDB on local disk with periodic cloud backups), migrating hundreds of live pipelines without downtime or silent data corruption posed five distinct challenges compared to Meta's earlier batch data-ingestion migration:
   - *No finish line:* Streaming pipelines run continuously with no daily/hourly table boundary for simple exact comparison.
   - *Natural temporal skew:* Two live pipelines reading the same stream sit a few seconds apart, so point-in-time outputs legitimately differ.
   - *Long warmup horizons:* Pipelines computing 7-day to 30-day windows start empty and must ingest a full history window before outputs are valid.
   - *Status != correctness:* A running job can silently drop records or emit corrupted counts while looking healthy.
   - *Heterogeneous pipeline families:* Pipelines vary in destination fan-out, wall-clock vs. logical event time, and output sparsity.

### Trigger for Change
The new local-state RocksDB engine was ready to eliminate remote ZippyDB network round-trips and reduce storage footprint, but migrating hundreds of revenue-critical ads-ranking pipelines by hand—or risking silent signal corruption—was impossible without a rigorous, automated migration methodology.

## 2. The Solution & Architecture ("What did they introduce?")

### Core Components & Patterns
Meta migrated the XStream pipelines by reusing the core structure of its batch data-ingestion migration methodology while rebuilding the time-dependent, correctness-verification, and rollback machinery for continuous streams:

1. **Local-Disk RocksDB State + Periodic Cloud Backup:** Moved pipeline state from remote ZippyDB to **RocksDB** on the worker's local disk, backed up periodically to cloud storage so failed machines restore state from the latest snapshot.
2. **Three-Phase Migration Lifecycle (`Shadow -> Reverse Shadow -> Cleanup`):**
   - **Phase 1 (Shadow):** A copy runs on the new RocksDB backend reading the same live stream while the original ZippyDB-backed pipeline serves production. After a full history warmup (e.g., 1 week to 1 month), automated checkers compare both outputs.
   - **Phase 2 (Reverse Shadow):** Roles flip at a clean event-time cutover. The new pipeline serves production writes while the original continues running as a live dry-run (updating its state and logging what it *would* have written) for at least a week.
   - **Phase 3 (Cleanup):** Only after a full week of clean solo production serving is the original pipeline retired—the sole irreversible step.
3. **Event-Time Boundary Cutover ("Postmark Principle"):** Instead of cutting over by wall-clock time, both pipelines receive a single **event-time cutover timestamp** (e.g., 12:00). The original drops results for windows ending *after* the cutover; the new pipeline drops results for windows ending *before* it; both deliberately write windows ending *exactly at* the cutover. Because the store keeps the last write and every update recomputes the user's entire time window from raw events, any minor boundary inversion self-heals on the next event.
4. **Statistical & Coverage Verification with a `"No Verdict"` State:**
   - **Near-Instant Value Match:** Compares values only when both pipelines wrote the same user at nearly the same instant, allowing at most **2%** of compared users to differ per hourly check (derived from 30-day baseline: 98.5% of healthy hourly checks stayed `<2%`, with 99.8%–100% exact value match).
   - **Presence/Coverage & Write-Volume Checks:** Verifies >99.7% of users written by the original also appear in the new pipeline per time slice, plus aggregate write-volume parity to catch silent drops.
   - **Explicit `"No Verdict"` State & Multi-Horizon Fallback:** Sparse pipelines with too few hourly events return `"No Verdict"` (never an accidental pass on empty datasets) and fall back to daily complete-log checks (since fast logs retain full detail for only ~90 minutes while complete logs arrive 2 days late).
5. **Pre-Staged Backup & Backfill-Assisted Rollback:** While the shadow copy warms up, the original mirrors every state change into a shared backup database pool (for at least one full history window). At cutover, backup saving pauses and timestamps the cutover. On rollback, a single CLI command restores production writes to the still-warm original immediately, launches a temporary **backfill job** from the paused backup to replay events since cutover and overwrite any bad new-pipeline writes, and restarts backup saving only once repair finishes.
6. **Declarative Record-Then-Confirm Control Plane + Batching:** A CLI tool + shared status dashboard executes stage transitions by recording desired state and letting a background reconciler apply and confirm changes safely (idempotent retries). Pipelines are batched by family and warmup duration (smallest first) to bound double-run compute/storage capacity.

### Data Flow & Lifecycle
1. **Batch Selection & Warmup:** Group pipelines by type and history window (1 week–1 month); launch shadow RocksDB copies for the smallest batch first while the original mirrors state changes to the shared backup pool.
2. **Shadow Verification Gate:** Once warmed up, hourly (90-min fast log) and daily (2-day complete log) checkers verify `<2%` near-instant value delta, `>99.7%` user presence, and write-volume parity over consecutive days.
3. **Event-Time Cutover (`Reverse Shadow`):** Migration tool sets an event-time cutover $T_c$ and pauses the state backup. Original writes windows $\le T_c$ then switches to dry-run logging; new RocksDB pipeline writes windows $\ge T_c$.
4. **Rollback (If Triggered) or Cleanup:** Single-command rollback immediately re-enables original writes (original stayed warm) and replays events $[T_c, T_{\text{now}}]$ from the backup store via backfill to repair tainted keys. Otherwise, after 1 week of clean Reverse Shadow, Cleanup retires the original.

### Before vs. After Comparison
| Dimension | Before (Legacy Architecture: Remote ZippyDB + Ad-Hoc Migration) | After (New Architecture: Local RocksDB + Reusable Streaming Migration) |
|---|---|---|
| **Pipeline State Storage** | Remote distributed **ZippyDB** (network request on every lookup/update; peak per-shard reservation) | Local **RocksDB** on worker disk + periodic cloud storage snapshots (high key locality) |
| **Cutover Mechanism** | Wall-clock or manual stop/start causing gaps or duplicate drift under pipeline lag | Deterministic **event-time cutover** (postmark model); lag-invariant ownership with self-healing boundary |
| **Correctness Validation** | Exact daily/hourly table match (impossible on live streams) or process-status health checks | Near-instant value match (`<2%` hourly delta threshold), `>99.7%` user coverage, volume checks, and explicit `"No Verdict"` |
| **Rollback Safety** | Rebuilding state from scratch or losing in-flight window consistency after cutover | Instant switchback to warm original + automated **backup-driven backfill** repairing post-cutover keys |
| **Control & Orchestration** | Manual spreadsheets or imperative one-off scripts | Batched rollout, shared dashboard, CLI + **record-then-confirm** background reconciliation |

### Architecture & Interaction Diagram
```mermaid
flowchart TD
    STR["Live Event Stream<br/>(Ads Interactions)"] --> ORIG["Original XStream Pipeline<br/>(ZippyDB Remote State)"]
    STR --> NEW["New XStream Pipeline<br/>(Local RocksDB + Cloud Backup)"]

    ORIG -->|"Warmup Phase: Mirror State"| BKP[("Shared Backup Pool<br/>(Paused at Cutover Tc)")]
    ORIG -->|"Before Tc: Production Writes<br/>After Tc: Dry-Run Log Only"| OUT[("Ranking Feature Store")]
    NEW -->|"After Tc: Production Writes<br/>(Event-Time >= Tc)"| OUT

    ORIG -->|"Fast Log (90m) / Complete Log (2d)"| CHK["Automated Correctness Checker<br/>(Value < 2% Delta, Coverage > 99.7%,<br/>Explicit 'No Verdict')"]
    NEW -->|"Fast Log (90m) / Complete Log (2d)"| CHK

    CHK -->|"Gate Passed"| CTRL["Migration Control Plane<br/>(Record-Then-Confirm Reconciler)"]
    CTRL -->|"1-Command Rollback"| BF["Temporary Backfill Job<br/>(Replays Events Since Tc)"]
    BKP --> BF
    BF -->|"Overwrite Tainted Keys"| OUT
```

```mermaid
sequenceDiagram
    participant Ctrl as "Migration CLI & Reconciler"
    participant Orig as "Original Pipeline (ZippyDB)"
    participant Bkp as "Shared Backup Store"
    participant New as "Shadow Pipeline (RocksDB)"
    participant Store as "Serving Feature Store"

    Note over Orig,New: "Phase 1: Shadow (1wk - 1mo Warmup)"
    Orig->>Store: "Write all window results"
    Orig->>Bkp: "Continuously mirror state changes"
    New->>New: "Warm up RocksDB state from live stream"
    Ctrl->>Ctrl: "Verify <2% hourly delta & >99.7% coverage"

    Note over Orig,New: "Phase 2: Reverse Shadow (Cutover at Event Time Tc)"
    Ctrl->>Bkp: "Pause backup & record Tc"
    Orig->>Store: "Write windows <= Tc, then switch to Dry-Run log"
    New->>Store: "Write windows >= Tc"

    alt "Regression Detected (1-Command Rollback)"
        Ctrl->>Orig: "Immediately re-enable writes (state is warm)"
        Ctrl->>New: "Stop writes"
        Ctrl->>Bkp: "Launch backfill from Tc to Tnow"
        Bkp->>Store: "Overwrite keys written by New after Tc"
    else "Clean for 1 Week"
        Ctrl->>Orig: "Phase 3: Cleanup (Retire Original)"
    end
```

## 3. Why This Choice & Trade-offs ("Why this over alternatives?")

### Alternatives Considered & Why Rejected
1. **Continuing to Scale Remote ZippyDB Shards for XStream State:** Rejected because stream processing repeatedly accesses hot local keys; paying network round-trip latency and peak-provisioned remote shard capacity per signal made every new ads-ranking feature expensive to launch and operate.
2. **Wall-Clock Cutover or Stop-the-World Pause & Migrate:** Rejected because two live streaming pipelines lag each other by seconds or minutes; cutting over by wall clock causes skipped windows or misaligned cutoffs, while pausing real-time ads-ranking signals degrades live revenue and user relevance.
3. **Reusing the Exact Batch 100%-Match Checker & Imperative Promotion Script:** Rejected because naive exact matching on live streams produces constant false positives from normal lag differences, empty/sparse hourly windows would falsely pass if not given a `"No Verdict"` state, and imperative scripts fail unsafely on partial transitions.

### Downsides & Operational Costs Accepted
- **2x+ Resource Footprint During Double-Running:** Each migrated batch temporarily consumes compute and storage for *both* the original ZippyDB pipeline and the shadow RocksDB pipeline (1 week to 1 month warmup + 1 week reverse shadow), plus capacity in the shared backup database pool.
- **Longer Rollback Repair Time Over Time:** Because the backfill job must replay every event from cutover $T_c$ to rollback time $T_{\text{rollback}}$, the longer a bad pipeline serves production before rollback is triggered, the longer key repair takes (though the original resumes correct live writes immediately).
- **Last-Write-Wins Boundary Transient Staleness:** At the exact cutover $T_c$, if a lagging original pipeline's pre-$T_c$ write arrives after the new pipeline's post-$T_c$ write, the feature store temporarily holds a slightly older (but valid-as-of-$T_c$) window until the user's next event triggers a full-window overwrite.
- **Per-Family Customization Remains Necessary:** A single rule could not fit every XStream pipeline family (differing in time semantics, multi-destination fan-out, and event sparsity); Meta still had to write system-specific promotion criteria, cutover hooks, and rollback logic atop the common framework.

### Industry & Cross-Company Comparison
- **Industry Standard (Flink Savepoints / Kafka Streams Local RocksDB):** Apache Flink and Kafka Streams popularized embedding **RocksDB** locally with asynchronous remote checkpointing to object storage (S3/HDFS) precisely to exploit key locality while retaining fault tolerance—Meta's move from remote ZippyDB to local RocksDB + cloud backup aligns XStream with this industry standard.
- **Peer Comparison in This Repo:** Compare with **Stripe's DocDB Zero-Downtime Migrations** ([`04-stripe/01-docdb-zero-downtime-data-migrations.md`](../04-stripe/01-docdb-zero-downtime-data-migrations.md)) and **Stripe's Database Mirroring** ([`04-stripe/03-database-mirroring-production-traffic.md`](../04-stripe/03-database-mirroring-production-traffic.md)) for dual-write/shadow correctness verification; **LinkedIn's Venice Ingestion Pipeline** ([`02-linkedin/02-venice-ingestion-pipeline-evolution.md`](../02-linkedin/02-venice-ingestion-pipeline-evolution.md)) for derived-data serving at 230M+ records/sec; and **Netflix's TimeSeries Tiered Storage** ([`10-netflix/01-timeseries-tiered-storage-cassandra-s3.md`](../10-netflix/01-timeseries-tiered-storage-cassandra-s3.md)) for migrating stateful/cold streaming topologies cleanly.

## 4. Core Concepts Explained

### Concept 1: Stateful Stream Locality (Remote KV Store vs. Local Embedded RocksDB)
- **Mechanics:** Stateful stream operators perform hundreds of thousands of reads/writes per second against sliding/tumbling window counters per key. Placing state in local embedded **RocksDB** (an LSM-tree key-value engine backed by local NVMe/SSD and OS page cache) turns network RPCs into local memory/disk reads, while asynchronous snapshots to cloud object storage provide durability.
- **Invariants:** Stream partitions must route keys deterministically (key-by partitioning) so a key's state resides on one owner task, and recovery from failure restores the latest snapshot plus replays offset logs from the checkpoint.
- **Failure Modes:** Local disk failure or task preemption requires downloading the cloud snapshot and replaying lagged events before catching up (recovery time scales with state size and checkpoint interval).
- **When to Use:** High-throughput stateful aggregations, window counters, and ML feature pipelines where per-event network RPCs to an external KV store dominate cost and latency.

### Concept 2: Event-Time vs. Processing-Time (Wall-Clock) Cutovers
- **Mechanics:** *Event time* is when the user action actually occurred (embedded in the record); *processing time* is the worker's wall clock when it processes the record. Splitting responsibility between old and new pipelines at a fixed **event-time** boundary guarantees every event/window belongs cleanly to one side regardless of pipeline lag.
- **Invariants:** Both pipelines must interpret the same event timestamp definition (or logical time) and emit idempotent full-window recomputations so boundary overlaps resolve deterministically.
- **Failure Modes:** If one pipeline uses wall-clock windowing while the other uses event time, or if pipelines emit incremental deltas (`+1`) instead of full-window recomputations, overlapping writes at $T_c$ will double-count or drift.
- **When to Use:** Zero-downtime live cutovers of streaming pipelines, CDC consumers, or dual-running microservices.

### Concept 3: Reverse Shadow & Warm-Standby Rollback
- **Mechanics:** Instead of shutting down the legacy system at cutover, *Reverse Shadow* shifts production writes to the new system while keeping the old system running live in dry-run mode (consuming the same stream, updating internal state, logging would-be writes). Paired with a paused pre-cutover backup, rollback requires zero state rebuild.
- **Invariants:** The legacy pipeline must remain warm and synchronized with the live stream for the entire reverse-shadow safety window, and every write must carry provenance metadata identifying which pipeline produced it.
- **Failure Modes:** If a regression corrupts external serving state *after* cutover, merely switching writes back to the old pipeline leaves stale/bad values on untouched keys—requiring an automated **backfill** from the paused backup to overwrite every tainted key.
- **When to Use:** High-stakes migrations (billing, ads ranking, ML features) where silent data corruption is worse than downtime and rollback must be instantaneous.

### Concept 4: Epistemic Verification (`"No Verdict"` & Statistical Tolerance)
- **Mechanics:** Comparing two asynchronous distributed streams requires distinguishing real bugs from benign lag skew (`<2%` hourly difference when comparing near-instant writes) and distinguishing insufficient sample size from success (`"No Verdict"`).
- **Invariants:** Never treat an empty or under-sampled comparison window as `"Pass"`; enforce minimum sample thresholds and fall back to longer complete-log windows (daily/multi-day) for sparse pipelines.
- **Failure Modes:** Without `"No Verdict"`, a silently broken pipeline emitting zero rows passes equality checks against an empty slice—shipping a silent outage straight through the gate.
- **When to Use:** Canary analysis, shadow traffic diffing, A/B data-pipeline validation, and automated CI/CD promotion gates.

## 5. Interview Angle & Study Material

### How to Frame This in a System Design Interview
- **When to Bring This Up:** Any interview asking *"How do you migrate a stateful streaming pipeline / real-time feature store / ads counter without downtime or data loss?"* or *"How do you verify correctness of a streaming rewrite?"*
- **30-Second Pitch:** *"Migrating live streaming pipelines is way harder than batch tables because streams never stop, two copies lag each other by seconds, and stateful windows take weeks to warm up. When Meta moved hundreds of XStream ads-ranking pipelines from remote ZippyDB to local RocksDB, they reused a 3-phase `Shadow -> Reverse Shadow -> Cleanup` lifecycle with three streaming-specific innovations: an event-time cutover ('postmark' rule) immune to lag, statistical near-instant diffing (`<2%` delta, `>99.7%` coverage) with an explicit `'No Verdict'` state for sparse data, and a paused state backup so one-command rollback switches back instantly while backfilling post-cutover keys."*
- **Key Metrics to Cite:** Hundreds of stateful pipelines; 1-week to 1-month warmup windows; `<2%` hourly comparison threshold (98.5% of healthy hourly checks pass); 99.8%–100% exact value match on aligned timestamps; >99.7% user coverage; ~90-minute fast log vs. 2-day complete log; 1-week Reverse Shadow safety window.

### Common Interviewer Follow-Up Questions & Answers
1. **Q:** *Why can't you just run `diff(old_output, new_output)` at midnight to validate a streaming migration?*
   **A:** Streaming pipelines have no finish line and never stay in exact lockstep—one copy naturally lags the other by seconds or minutes. A naive point-in-time diff flags normal temporal skew as errors everywhere, drowning real bugs in noise. Instead, Meta compares values *only* where both pipelines wrote the same user at nearly the same instant (`<2%` allowed hourly variance), checks user coverage (`>99.7%`) and aggregate write volume across slices, and marks sparse intervals as `"No Verdict"` instead of passing empty comparisons.
2. **Q:** *What happens if both pipelines write the same user right around the cutover timestamp and the old pipeline arrives late?*
   **A:** In Meta's design, every output write recomputes the user's *entire time window* from raw events (idempotent overwrite, not incremental `+1` deltas), and the store uses last-write-wins. If a lagging old pipeline overwrites a newer post-cutover write with its pre-cutover window, that value is merely slightly stale (missing only the events in the tiny lag gap) and automatically self-corrects on the user's very next update, which only the new pipeline emits.
3. **Q:** *Why isn't keeping the old pipeline running in dry-run mode enough for rollback? Why did Meta also need a separate backup pool and backfill job?*
   **A:** Keeping the old pipeline warm lets it resume *future* writes accurately the instant you flip back, **but** any keys already overwritten by the buggy new pipeline during Reverse Shadow would stay corrupted until those users happen to generate new events. By saving the original's state to a separate backup pool until cutover and pausing it at $T_c$, Meta can spin up a backfill job from that snapshot to replay $[T_c, T_{\text{now}}]$ and repair every tainted key.
4. **Q:** *Why did Meta move from a remote KV store (ZippyDB) to local RocksDB in the first place?*
   **A:** Stream processing has high key locality—pipelines repeatedly read and mutate the same user/ad keys. Paying a network round-trip and reserving peak shard capacity in a shared remote KV store for every lookup/update added massive latency and infrastructure overhead. Local RocksDB turns those into local disk/RAM operations while periodic cloud backups preserve fault tolerance.

### Study Flashcards & Quiz Prompts
1. **Prompt / Front:** Explain the "Mail Carrier / Postmark" analogy for Meta's streaming cutover.
   **Answer / Rubric:** Cutover is defined by **event time** ($T_c$), not wall-clock time. Each window carries its event-time "postmark": the original pipeline writes only windows $\le T_c$ and the new pipeline writes only windows $\ge T_c$, so processing lag never shifts ownership or skips windows.
2. **Prompt / Front:** Why is `"No Verdict"` a critical third state (alongside Pass/Fail) in streaming validation checkers?
   **Answer / Rubric:** Sparse pipelines may emit too few events in an hour to judge statistically. Without `"No Verdict"`, comparing two empty or near-empty datasets trivially shows 0% difference and falsely promotes a broken pipeline. `"No Verdict"` forces fallback to deeper 24-hour/multi-day complete-log checks.
3. **Prompt / Front:** Contrast what is reusable vs. system-specific in Meta's migration framework.
   **Answer / Rubric:** **Reusable:** batching, `Shadow -> Reverse Shadow -> Cleanup` stages, promotion gating, one-command rollback, dashboard tracking, dry-run/quarantine safety valves, and record-then-confirm reconciliation. **System-specific (3 plugins):** promotion correctness criteria, forward transition/cutover hook, and rollback/repair hook.

### Small-Scale & Side-Project Adaptation
- **Don't Build a Custom Orchestrator for 1–5 Pipelines:** If you run Kafka Streams, Flink, or a handful of workers on managed Postgres/Redis, skip building a bespoke record-then-confirm CLI and shared backup pool.
- **Practical Patterns You Can Adopt Immediately:**
  1. **Use Local RocksDB State Stores with Changelog Topics:** In Kafka Streams or Flink, enable local RocksDB state backed by compacted Kafka changelog topics or S3 checkpoints instead of hitting external Redis/Postgres per event.
  2. **Implement Event-Time Dual-Write / Shadow Topics:** Spin up the v2 consumer group on the same Kafka topic writing to a `shadow_` output table/topic, add an event-time `cutover_ts` feature flag to gate production writes cleanly, and keep v1 running in log-only mode for 24–72 hours after cutover.
  3. **Add a Minimum-Sample Gate to Your Canary Diff Script:** Never pass a shadow comparison script when `compared_keys < MIN_SAMPLE_THRESHOLD`—log `NO_VERDICT` and wait for more traffic.
