# TimeSeries Tiered Storage Journey: Kafka/Flink Streams to Native Cassandra Cold Reads

- **Company:** Netflix
- **Blog Index:** https://netflixtechblog.com/
- **Primary Source Article:** [TimeSeries Tiered Storage Journey: Kafka/Flink Streams to Native Cassandra Cold Reads](https://netflixtechblog.com/timeseries-tiered-storage-journey-kafka-flink-streams-to-native-cassandra-cold-reads-e59d597c9d60)
- **Published:** 2026-08-03
- **Themes:** Storage, Streaming / Event Pipelines
- **Scale / Domain:** Multi-petabyte temporal event storage (>15 PB compressed in Cassandra cold storage) serving thousands of cold reads/sec at p99 < ~500 ms while slashing attached EBS disk utilization from 80% down to 7%.

---

## 1. The Problem & Trigger ("Why did they change?")

### Context & Scale
Netflix's **TimeSeries Abstraction** is the operational backbone for its largest temporal event datasets, spanning multiple petabytes. It partitions each dataset into time-windowed tables called **Time Slices** tracked in a metadata table by a TimeSeries control plane. Once a Time Slice crosses its active write boundary, it becomes **immutable**, allowing safe downstream optimizations.

### Bottlenecks & Failure Modes
While hot Apache Cassandra clusters deliver low-millisecond latencies for recent data, retaining growing historical windows in hot attached storage (EBS) created severe scaling and cost issues:

1. **Prohibitive storage costs for cold data:** Users pushed for longer retention windows for audits and investigations, even though the vast majority of queries target recent ("hot") events and historical access is sparse.
2. **Operational strain on dense hot nodes:** High storage density on Cassandra nodes complicated cluster scaling, deployments, repairs, and stability—with clusters reaching **~80% disk usage**.
3. **Sub-second cold latency expectations:** Even infrequent historical lookups required sub-second latency under a unified TimeSeries query API.
4. **Why Solution 1 (Kafka + Flink + Parquet on S3) wasn't enough:** Netflix's initial cold tier streamed writes in parallel through Apache Kafka and Apache Flink into hourly Parquet files on S3, followed by a ~12-hour daily compaction job creating sorted daily Parquet files (4–8 MB row groups + EVCache-cached Bloom filters). Although it achieved ~150 ms p50 / ~500 ms p99 at up to 1,250 cold reads/sec, it forced Netflix to pay **dual-ingestion / S3 data transfer costs**, operate heavy Kafka/Flink/compaction pipelines, and widen on-call scope.

### Trigger for Change
Netflix already backed up Cassandra nodes to S3 at regular intervals for disaster recovery. Instead of paying compute and transfer overhead to stream a *second* copy of immutable data to S3 via Kafka/Flink, the team realized they could **read cold immutable Time Slices directly from native Cassandra backups in S3**—eliminating the entire streaming/Parquet tiering pipeline while keeping the client API unchanged.

---

## 2. The Solution & Architecture ("What did they introduce?")

### Core Components & Patterns
1. **`ReadOnlyCompactionStrategy` (ROCS):**
   - Once a Time Slice crosses the cold-tier boundary and becomes immutable, ROCS performs a single re-compaction aligning SSTables strictly with non-overlapping token ranges.
   - Eliminates SSTable key overlap (common in LCS/TWCS), driving down read fan-out and tail latency across *both* hot and cold tiers.
2. **Declarative S3 Backup Layout (`META_V2` + `SST_V2`):**
   - Cassandra node backups store JSON manifests (`META_V2/{snapshotInstantMs}.json`) cataloging every SSTable component (`Data.db`, `Index.db`, `Filter.db`, `Statistics.db`, `Summary.db`, `CompressionInfo.db`) in `SST_V2`.
3. **Pluggable `BackupMemtable` (Cassandra 4.1+):**
   - Cold Time Slice tables are configured via DDL with `AND memtable = 'backupmemtable:timestamp=<ts>'`.
   - On initialization (asynchronous, isolated thread pool, exponential backoff, `.timestamp` DDL marker, and size-check partial-download protection), the node downloads all *non-data* SSTable metadata/index/filter files locally (`Index.db`, `Filter.db`, `CompressionInfo.db`, etc.—tiny footprint) while leaving massive `Data.db` files on S3.
   - During reads, Cassandra checks local Bloom filters/indexes first, then performs parallel, deduplicated, prefetched S3 byte-range reads against `Data.db` using larger compression chunks (fewer S3 calls), with **read repair disabled** and **speculative retries disabled**.
4. **Safety Verification via Cassandra Virtual Tables:**
   - Before cutting a slice over to `BackupMemtable` and deleting local EBS data, the TimeSeries control plane verifies across the entire ring:
     - `system_views.sstable_tasks` shows zero active compactions (`[]` across all hosts—ROCS finished).
     - `netflix_views.complete_backups` confirms `uploaded = True` (`num_uploaded == num_tokens`).
5. **Optional Isolated Cold-Tier Cluster:**
   - Because S3 range reads and decompression are more CPU-intensive than local disk reads, sudden cold-read spikes could hurt hot queries. Netflix can point a separate, **storage-light / smaller-hardware Cassandra cluster** (matching ring topology) at the hot cluster's S3 backups to isolate blast radius.

### Data Flow & Lifecycle
1. **Hot Ingestion:** Recent Time Slices accept writes and low-millisecond reads on hot Cassandra clusters.
2. **Cross Immutable Boundary:** TimeSeries control plane stops writes to an expired Time Slice table.
3. **ROCS Re-Compaction:** `ReadOnlyCompactionStrategy` compacts SSTables into non-overlapping token-aligned ranges; control plane polls `sstable_tasks` virtual table until empty ring-wide.
4. **Backup Verification:** Cassandra uploads the immutable snapshot to S3 (`META_V2` + `SST_V2`); control plane verifies `uploaded = True` in `complete_backups`.
5. **Switch to Cold Storage:** Control plane alters table DDL to `memtable = 'backupmemtable:timestamp=...'`, `BackupMemtable` pulls compact index/filter components to local disk, and local `Data.db` on EBS is deleted.
6. **Cold Read Path:** Client queries hit the unchanged TimeSeries data plane -> Cassandra checks local Bloom filter & index -> fetches only needed compression chunks via parallel S3 byte-range reads (backed by Cassandra chunk cache), delivering **~30% better p90 latency** than the Parquet streaming tier and **p99 < ~500 ms**.

### Before vs. After Comparison
| Dimension | Before (Solution 1: Kafka/Flink -> Parquet on S3) | After (Solution 2: Native Cassandra Cold Reads) |
|---|---|---|
| **Ingestion & Data Transfer** | Dual path: writes go to Cassandra *and* stream via Kafka + Flink to S3 hourly Parquet files | Single write path to Cassandra; reuses existing disaster-recovery S3 backups (`META_V2` / `SST_V2`) |
| **Compaction & Prep Pipeline** | 12-hour daily Flink/batch compaction job rewriting sorted 4–8 MB row-group Parquet files + EVCache Bloom filters | Native in-place `ReadOnlyCompactionStrategy` (ROCS) aligning SSTables cleanly to token boundaries |
| **Query & Metadata Engine** | TimeSeries data plane fanned out queries across Cassandra (hot) + Parquet reader + EVCache metadata | Unified Cassandra query engine via Cassandra 4.1 pluggable `BackupMemtable` + local SSTable index/filter files |
| **Operational Surface** | Separate Kafka topics, Flink jobs, daily compaction jobs, EVCache Bloom caches, and on-call scope | Eliminates secondary streaming/compaction infra; automated state transitions via Cassandra Virtual Tables |
| **Cost & Latency Performance** | ~1,250 cold reads/s globally; p50 ~150 ms, p99 ~500 ms; reduced EBS, but high streaming/transfer cost | **>15 PB** compressed in cold tier; hot EBS disk dropped **80% -> 7%**; thousands of cold RPS; **~30% lower p90**, p99 **< ~500 ms** |

### Architecture & Interaction Diagram
```mermaid
flowchart TD
    Client["Client Services"] -->|"Unified TimeSeries API"| DP["TimeSeries Data Plane"]
    CP["TimeSeries Control Plane<br/>(Slice Lifecycle + Virtual Table Checks)"] -->|"Metadata & Routing"| DP
    CP -->|"1. Verify ROCS & Backup<br/>2. Alter Memtable DDL"| HotCass

    subgraph HotTier["Hot Cassandra Cluster (EBS)"]
        HotCass["Hot Time Slices<br/>(Active Writes + Low-ms Reads)"]
        ROCS["ROCS Compaction<br/>(Token-Aligned SSTables)"]
        HotCass -->|"Crosses Write Boundary"| ROCS
    end

    ROCS -->|"Upload DR Backup<br/>(META_V2 + SST_V2)"| S3[("AWS S3<br/>Native Cassandra Backups")]

    subgraph ColdTier["Cold Cassandra Node / Isolated Cold Cluster"]
        BM["BackupMemtable<br/>(Cassandra 4.1 Pluggable Memtable)"]
        LocalMeta[("Local Disk<br/>Index.db / Filter.db / Summary.db")]
        ChunkCache["Cassandra Chunk Cache<br/>(Deduplicate + Prefetch)"]
        BM -->|"1. Lookup Token & Bloom Filter"| LocalMeta
        BM -->|"2. Check Cache"| ChunkCache
        ChunkCache -->|"3. Parallel Byte-Range Reads<br/>(Data.db Only)"| S3
    end

    DP -->|"Recent Slices"| HotCass
    DP -->|"Immutable Cold Slices"| BM
```

```mermaid
sequenceDiagram
    participant CP as "TimeSeries Control Plane"
    participant Cass as "Cassandra Ring"
    participant VT as "Virtual Tables (sstable_tasks / complete_backups)"
    participant S3 as "AWS S3 Backups"
    participant BM as "BackupMemtable"

    CP->>Cass: "Freeze writes on Time Slice (Immutable)"
    Cass->>Cass: "Run ReadOnlyCompactionStrategy (ROCS)"
    CP->>VT: "Poll system_views.sstable_tasks"
    VT-->>CP: "All hosts report [] (compaction complete)"
    Cass->>S3: "Upload META_V2 manifest + SST_V2 SSTables"
    CP->>VT: "Poll netflix_views.complete_backups"
    VT-->>CP: "uploaded = True across all tokens"
    CP->>Cass: "ALTER TABLE memtable = 'backupmemtable:timestamp=T'"
    BM->>S3: "Async download Index.db, Filter.db, CompressionInfo.db"
    BM->>BM: "Verify sizes + write .timestamp marker"
    CP->>Cass: "Truncate/delete local Data.db on EBS (80% -> 7%)"
```

---

## 3. Why This Choice & Trade-offs ("Why this over alternatives?")

### Alternatives Considered & Why Rejected
1. **Keeping All History on Hot Cassandra (Dense NVMe/EBS Nodes):**
   - *Why rejected:* Prohibitively expensive at >15 PB scale; high storage density degrades compaction, node replacement, and operational stability (clusters hit 80% disk utilization).
2. **Parallel Kafka + Flink Streaming to Parquet on S3 (Solution 1):**
   - *Why rejected as final state:* Worked well initially (~1,250 RPS, ~500 ms p99), but required dual data ingestion, extra S3 transfer costs, a 12-hour daily compaction job, EVCache Bloom filter caching, and an entirely separate Flink/Parquet operational stack.
3. **External Query Engine (Presto/Trino/Athena over Iceberg/Parquet):**
   - *Why rejected for online TimeSeries cold path:* Designed for analytical scans rather than thousands of sub-second point/range lookups per second behind a unified TimeSeries API.

### Downsides & Operational Costs Accepted
- **S3 decompression over-fetch & CPU load:** Increasing Cassandra compression chunk sizes reduces S3 `GET` call counts per partition, at the cost of reading/decompressing more bytes per small point lookup and higher CPU usage on cold-serving nodes.
- **Cold-read blast radius risk (mitigated via isolated cold cluster):** Because S3 reads take hundreds of milliseconds and burn more CPU than local SSDs, heavy cold traffic must sometimes be routed to a dedicated topology-matched cold cluster on cheaper storage-light EC2 instances.
- **Strict immutability requirement:** `BackupMemtable` and ROCS only work because Time Slices stop accepting writes completely past their boundary; mutable general-purpose Cassandra tables cannot use this design safely.
- **Async initialization delay & partial-read blocking:** Opening a new `BackupMemtable` downloads index/filter files asynchronously; reads arriving mid-init block up to half the read RPC timeout.

### Industry & Cross-Company Comparison
- **Netflix (Native Cassandra S3 Backups) vs. Spotify (Indexing the Data Lake for Online Point Queries):** Spotify adds secondary indexes directly on data lake formats to serve online point lookups without duplicating into OLTP stores; Netflix flips the direction—keeping the OLTP engine's native SSTable/Bloom-filter query path (`BackupMemtable`) and pointing it at existing S3 DR backups so zero duplicate storage pipelines exist.
- **Netflix vs. Meta (AI Storage Blueprint) & Uber (Cloudlake):** All three exploit object storage (S3/cloud object stores) as the durable economic backbone while hiding tier boundaries behind metadata control planes and aggressive local/cache indexing.

---

## 4. Core Concepts Explained

### Concept 1: Immutable Time-Slice Partitioning
- **Mechanics:** Instead of storing all time-series history in one unbounded table (where old data and new data intermix in SSTables and compactions), data is sharded into discrete time-bounded tables ("Time Slices"). Once the write window closes, the slice becomes strictly read-only.
- **Invariants:** Late writes outside the slice's window are rejected or routed elsewhere; once frozen, SSTables and S3 backups never drift out of sync.
- **Failure Modes:** Clock skew or late-arriving backfill events that violate immutability can corrupt backup assumptions unless strictly fenced by the control plane.
- **When to Use:** Append-heavy time-series, logs, and telemetry with strong recency skew and aging retention policies.

### Concept 2: Token-Aligned Compaction (`ROCS`) & SSTable Fan-Out
- **Mechanics:** Standard Cassandra compaction (LCS/TWCS) leaves a single partition key or token range scattered across overlapping SSTables, forcing reads to inspect multiple files. Once data is immutable, `ROCS` compacts SSTables once into non-overlapping token ranges so point reads touch minimal SSTables.
- **Invariants:** No further writes occur after ROCS; SSTable boundaries align cleanly with ring token ownership.
- **Failure Modes:** Compaction failure mid-run leaves overlapping SSTables, which is why Netflix polls `system_views.sstable_tasks` ring-wide before allowing backup cutover.
- **When to Use:** Read-heavy immutable partitions where tail latency is dominated by SSTable read amplification.

### Concept 3: Metadata-Local / Data-Remote Tiering (`BackupMemtable`)
- **Mechanics:** Rather than keeping full SSTables locally or fetching entire files from S3, split an SSTable by role: keep tiny planning structures (`Filter.db` Bloom filters, `Index.db`, `Summary.db`, `CompressionInfo.db`) on local node disk, and keep the bulk `Data.db` exclusively on S3.
- **Invariants:** Local metadata files must match the exact `Data.db` manifest timestamp (`.timestamp` file + byte-size verification), and read-repair/speculative-retry must be turned off so S3 latency doesn't trigger amplification storms.
- **Failure Modes:** Missing or corrupt local index files or uncached S3 cold bursts exhausting node CPU/threads.
- **When to Use:** Tiered LSM-tree / SSTable storage engines seeking sub-second cold point lookups directly on object storage.

---

## 5. Interview Angle & Study Material

### How to Frame This in a System Design Interview
- **When to bring it up:** Designing a **petabyte-scale time-series database**, **cost-efficient observability/metrics store**, or **hot/cold tiered storage system** on cloud object storage.
- **30-second pitch:** *"To slash petabyte-scale time-series storage costs without running a parallel Kafka/Flink-to-Parquet pipeline, we partition data into immutable Time Slices. Once frozen, Cassandra runs a single token-aligned compaction (`ROCS`), uploads native S3 backups, and switches cold tables to a pluggable `BackupMemtable` that caches tiny Bloom/index files locally while fetching `Data.db` chunks via parallel S3 byte-range reads—cutting EBS disk usage from 80% to 7% at <500 ms p99."*
- **Key numbers to cite:** **>15 PB** compressed data in Cassandra cold storage; attached EBS usage dropped **80% -> 7%**; thousands of cold reads/sec; **~30% p90 latency improvement** over Flink/Parquet (`p99 < ~500 ms`); Solution 1 previously ran **1,250 cold RPS** with **12h** daily compaction and **4–8 MB** Parquet row groups.

### Common Interviewer Follow-Up Questions & Answers
1. **Q:** *Why not just use Kafka + Flink to write Parquet files to S3? Isn't Parquet the industry standard for cold storage?*
   **A:** Netflix actually built that first (Solution 1) and hit ~150 ms p50 / ~500 ms p99. However, it required paying for duplicate ingestion/S3 transfer, running a 12-hour daily compaction job, caching Bloom filters in EVCache, and maintaining a second query/on-call stack. Since Netflix *already* backed up Cassandra SSTables to S3 for DR, reading those backups natively via `BackupMemtable` eliminated the entire parallel pipeline.
2. **Q:** *How do you prevent a spike in cold historical queries from crashing or slowing down live hot writes/reads?*
   **A:** Because S3 reads and decompression burn far more CPU than local SSD reads, Netflix supports routing cold `BackupMemtable` slices onto a **separate isolated cold Cassandra cluster** with matching ring topology but much smaller, cheaper, storage-light instances—isolating CPU/thread-pool contention from the hot cluster.
3. **Q:** *What happens if you delete local EBS data before the S3 backup or compaction finishes?*
   **A:** That would cause silent data loss. Netflix prevents this via automated control-plane gates polling Cassandra Virtual Tables across the entire ring: `system_views.sstable_tasks` must report zero active compactions, and `netflix_views.complete_backups` must confirm `uploaded = True` for every token before switching the memtable and deleting local data.

### Study Flashcards & Quiz Prompts
1. **Prompt / Front:** Which SSTable components does `BackupMemtable` keep on local disk vs. leave in S3, and why?
   **Answer / Rubric:** It downloads compact planning/filtering components (`Index.db`, `Filter.db`, `Statistics.db`, `Summary.db`, `CompressionInfo.db`) to local disk to prune and locate offsets with zero S3 calls, while leaving the massive `Data.db` payload in S3 for parallel byte-range reads.
2. **Prompt / Front:** Name three Cassandra table/cluster settings Netflix tunes for S3 cold reads in `BackupMemtable`.
   **Answer / Rubric:** (1) Larger compression chunks (fewer S3 range requests per partition), (2) Read repair disabled (data is immutable & pre-repaired), and (3) Speculative retries disabled (prevents S3 latency from triggering redundant S3 fetches).
3. **Prompt / Front:** Why did Solution 1 (Flink/Parquet) deliberately use *small* (4–8 MB) Parquet row groups contrary to Parquet's normal guidance?
   **Answer / Rubric:** Normal Parquet defaults optimize for large analytical full-table scans. Cold TimeSeries reads are dominated by point/time-range lookups for specific IDs, so smaller sorted row groups + EVCache Bloom filters minimized S3 range-read amplification (<=3 sequential S3 reads per day).

### Small-Scale & Side-Project Adaptation
- **1–3 person team:** Do **not** write custom Cassandra plugins. Use **TimescaleDB** (built-in compression + S3/object tiering or PG tablespaces), **ClickHouse** (native S3 `StoragePolicy` / zero-copy S3 disks), or **InfluxDB 3 / DuckDB + Parquet on S3** partitioned by day (`YYYY-MM-DD`).
- **Low-budget architecture:** Write recent 7 days to local NVMe/RDS Postgres, run a nightly cron exporting immutable closed day partitions to sorted Parquet on S3, and query historical partitions on demand with DuckDB `httpfs` range requests (`WHERE event_time BETWEEN ...`).
