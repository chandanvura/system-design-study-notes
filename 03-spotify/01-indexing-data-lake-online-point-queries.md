# Indexing the Data Lake for Online Point Queries

- **Company:** Spotify
- **Blog Index:** https://engineering.atspotify.com/
- **Primary Source Article:** [Indexing the Data Lake for Online Point Queries](https://engineering.atspotify.com/2026/7/indexing-the-data-lake-for-online-point-queries)
- **Published:** 2026-07-27
- **Themes:** Storage, Caching
- **Scale / Domain:** Exabytes in Google Cloud Storage (GCS) data lake vs. petabytes in Bigtable; billions of users across thousands of daily Parquet files (e.g., 90,000 files per 90-day window); 30–100 ms GCS request latency (single-digit ms on GCS Rapid Storage / S3 Express One Zone).

## 1. The Problem & Trigger ("Why did they change?")

### Context & Scale
Spotify serves massive user-level datasets—such as long-term listening history—to both interactive product surfaces (portals and personalization views requiring fast key lookups and pagination) and emerging AI Agents answering questions like *"what was I listening to last summer?"* Both consumers share the same fundamental access pattern: low-latency **point queries by key** over datasets spanning billions of users and exabytes of historical records in Google Cloud Storage (GCS).

Historically, teams split storage into two tiers:
- **Online KV Tier (Bigtable / DynamoDB):** Petabytes of hot data kept resident for millisecond point lookups at high per-GB storage cost.
- **Data Lake Tier (Parquet on GCS):** Exabytes of shared analytical data consumed by BigQuery, Trino, ML pipelines, notebooks, and experimentation platforms.

### Bottlenecks & Failure Modes
1. **Query Engine Overhead:** While cloud object storage itself has become fast (30–100 ms on standard GCS; single-digit milliseconds on GCS Rapid Storage or S3 Express One Zone), distributed SQL engines like Trino and BigQuery add **seconds** of job scheduling and query planning overhead even for a single-row lookup.
2. **File Explosion Across Time Windows:** Querying 90 days of listening history at 1,000 Parquet files per day creates a candidate set of **90,000 files**. Key-based hash partitioning narrows this to 90 files (1 per day), and cached Bloom filters narrow it further to ~12 active days—but reading those 12 files still fails interactive latency budgets.
3. **Chain of Dependent Reads:** Finding one user's rows inside a single large Parquet file requires sequential, dependent I/O round-trips:
   - Fetch the Parquet footer -> parse row group metadata -> scan the key column to find matching row numbers -> consult column/page indexes -> issue ranged reads for each value column's pages.
   - Each step blocks on the previous round-trip (tens of milliseconds on cloud object storage) and consumes IOPS concurrently across many online callers.
4. **Unmodified Page Read Amplification:** Fetching a single 100-byte row inside a standard 4 MB Parquet page forces reading and decompressing the entire 4 MB page.
5. **Economic Infeasibility of Dual Storage:** Copying exabytes of long-tail or historical lake data into Bigtable solely for occasional online or AI-agent retrieval multiplies storage bills and ETL maintenance pipelines.

### Trigger for Change
The rise of AI agents needing deep historical context (months or years of user activity) made the "hot-only KV store vs. batch-only data lake" split untenable. Because object storage latency was no longer the primary bottleneck—dependent metadata discovery and SQL engine planning were—Spotify needed a way to turn existing Parquet files in the lake into an interactive point-query store ("store once, pay once").

## 2. The Solution & Architecture ("What did they introduce?")

### Core Components & Patterns
Spotify introduced **Random Access Parquet (RAP)**, an indexing and storage-layout framework that collapses the dependent read chain into an O(1) index lookup followed by parallel, byte-precise ranged reads directly against GCS Parquet files:

1. **External Multimap Index:**
   - Built out-of-band by scanning Parquet footers, page locations, and key columns without modifying source files.
   - Grows incrementally by **appending fragments** per pipeline run rather than mutating existing index state.
   - Hash-bucketed across nodes for horizontal scale (rule of thumb: indexing terabytes yields gigabytes of index; indexing petabytes yields terabytes).
   - Compact schema per entry: `key` (e.g., `user_id`, possibly compound), `file` (dictionary-encoded file ordinal), `row numbers` within that file, and optional `value count` for pagination.
   - Unlike probabilistic Bloom filters or Parquet `PageIndex` (which only narrow scans), the external index is **definitive**.
2. **Cached File Metadata Store:**
   - Caches Parquet footer and page-offset mappings in memory so the RAP reader resolves `(file, row_number)` to exact `(byte_offset, byte_length)` without fetching footers at query time.
3. **Write-Time Prepared Parquet Optimizations (Optional for Latency/Cost-Sensitive Workloads):**
   - **Concentrating Key Data:** Sorting by key / deterministic hash bucketing (Spark, Scio SMB, Iceberg bucket transforms); co-grouping (`ARRAY_AGG(STRUCT(...)) GROUP BY user_id`) to collapse to one row per key per file; coarser partitioning (e.g., weekly 52 files/year vs. daily 365 files/year).
   - **Reducing Bytes Read:** *One page per key* (flushing Parquet pages at key boundaries for ~20 bytes overhead/key); *ZSTD frame resets within pages* (compressing each key's rows as an independently addressable ZSTD frame using PLAIN or dictionary encoding while preserving valid concatenated ZSTD decompression); *Storage alignment* (padding between keys with ZSTD skippable frames to align to 4 KB or 16 KB block boundaries).
   - **Reducing Read Operations:** *Blobs / Parquet Variants / JSON / Protobuf* (collapsing N columns into 1 column read per file); *Interleaving columns* (physically placing column A and B adjacent per key using ZSTD skippable frames so standard batch readers skip the other column while RAP reads one contiguous byte range—especially effective for partially shredded Variant columns); *Covering indexes & hoisted values* (embedding small values or pre-computed aggregates directly in the index for zero storage reads and index-level predicate pushdown).
4. **Secondary Indexes & Locality:**
   - Multiple index access structures (hash tables for O(1) point lookups, sorted indexes for range queries) over the same index entries as a pure serving-layer decision, paired optionally with space-filling curves (Z-ordering, Hilbert curves) at the file layout level.

### Data Flow & Lifecycle
1. **Indexing (Write / Post-Pipeline Path):** A batch or streaming pipeline writes Parquet files to GCS (optionally using key sorting, ZSTD frame resets, interleaved columns, or Variant blobs). The RAP index builder scans footers and key columns and appends new `(key -> file_ordinal, row_numbers / byte_offsets, optional hoisted_values)` fragments to the hash-bucketed external index.
2. **Online Point Lookup (Read Path):**
   - An online service or AI agent queries RAP with `key` (and optional pagination offset/predicate).
   - RAP queries the external index (O(1) hash lookup) and receives exact target file ordinals, row numbers / byte offsets, or hoisted values (if covered, return immediately with **0 GCS reads**).
   - For uncovered columns, RAP resolves row numbers against cached file metadata (or directly uses stored ZSTD frame byte offsets) and issues **parallel HTTP ranged GETs** to GCS, coalescing adjacent byte ranges when beneficial.
   - RAP decompresses only the targeted page or ZSTD frame and returns the records in interactive latency.

### Before vs. After Comparison
| Dimension | Before (Distributed SQL / Unindexed Parquet + KV Copy) | After (Random Access Parquet — RAP) |
|---|---|---|
| **Lookup Mechanism** | Dependent read chain: footer -> row group -> key scan -> page index -> value pages; or SQL planner overhead (seconds) | Definitive O(1) external index lookup + parallel ranged reads directly to exact page/ZSTD frame offsets |
| **Storage Footprint & ETL** | Dual storage: exabytes in GCS lake + costly duplicated petabytes in Bigtable/DynamoDB | Single shared Parquet dataset in GCS ("store once, pay once") serving both BigQuery/ML and online readers |
| **Read Amplification** | Up to full 4 MB page read per column + footer/index round-trips across dozens of candidate files | Single few-KB contiguous ranged read (via ZSTD frames / interleaved columns) or 0 reads (covering index) |
| **Columnar vs. Document Access** | Separate reads per column (`N` parallel GCS requests per file) | Single-read Blobs/Variants or ZSTD skippable-frame interleaved columns without breaking Parquet readers |
| **Historical & Long-Tail Data** | Economically restricted to hot subset in KV store | Full multi-year data lake accessible interactively for AI agents and long-tail features |

### Architecture & Interaction Diagram
```mermaid
flowchart TD
    subgraph Ingestion["Write & Indexing Pipeline"]
        Writer["Parquet Writer<br/>(Sorted / ZSTD Frames / Interleaved)"] -->|"Writes Shared Files"| GCS[("GCS Data Lake<br/>(Parquet Files)")]
        GCS -->|"Scan Footers & Keys"| Builder["RAP Index Builder"]
        Builder -->|"Append Index Fragments"| ExtIdx[("External Multimap Index<br/>(Hash-Bucketed + Hoisted Values)")]
        Builder -->|"Populate Metadata"| MetaCache["Cached File Metadata<br/>(Footers & Page Offsets)"]
    end

    subgraph Serving["Online & AI Agent Read Path"]
        Client["Online Service / AI Agent"] -->|"1. Point Query (key)"| Reader["RAP Reader"]
        Reader -->|"2. O(1) Lookup"| ExtIdx
        ExtIdx -->|"3a. Covering Hit (0 Storage Reads)"| Reader
        Reader -->|"3b. Resolve Page / Frame Offsets"| MetaCache
        Reader -->|"4. Parallel Ranged GETs"| GCS
        GCS -->|"5. Exact Bytes / ZSTD Frames"| Reader
        Reader -->|"6. Deserialized Records"| Client
    end
```

## 3. Why This Choice & Trade-offs ("Why this over alternatives?")

### Alternatives Considered & Why Rejected
1. **Replicating All Queryable Datasets into Bigtable / DynamoDB:**
   - *Why rejected:* Per-GB cost of operational KV stores is prohibitive for exabyte-scale historical logs and long-tail entities. Teams would have to duplicate data, build/monitor continuous ingestion ETLs, and artificially truncate historical retention—blocking AI agents that need multi-year context.
2. **Using Trino / BigQuery with Partitioning and Parquet Bloom Filters / PageIndex:**
   - *Why rejected:* Distributed SQL engines impose multi-second scheduling and query-planning latency unsuitable for interactive services. Even with key partitioning and Bloom filters pruning 90,000 files down to 12, Parquet's native `PageIndex` and Bloom filters are still probabilistic/scan-narrowing structures that require sequential dependent I/Os per file and per column.

### Downsides & Operational Costs Accepted
- **External Index Storage & Lifecycle Management:** Although much smaller than the base data (GBs per TB, TBs per PB), the hash-bucketed external index must be built, served, compacted/garbage-collected as lake partitions expire, and kept consistent with newly appended Parquet files.
- **Analytics Trade-offs on Prepared Layouts:**
  - *Coarser partitioning* (weekly vs. daily) reduces batch partition-pruning granularity.
  - *ZSTD frame resets* disable delta and run-length encodings (requiring PLAIN or dictionary encoding), modestly increasing file size.
  - *Interleaved columns* force conventional single-column batch readers to read (and skip via ZSTD skip frames) sibling columns' bytes, multiplying I/O for single-column analytical scans unless reads are coalesced.
  - *Blobs/Variants* sacrifice per-field predicate pushdown inside batch engines unless partially shredded.
- **Write-Time Coupling for Maximum Performance:** Unmodified Parquet files work out of the box but still suffer page-level read amplification (e.g., 4 MB pages); achieving single-KB reads requires modifying upstream Scio/Spark writers.

### Industry & Cross-Company Comparison
- **Apache Iceberg / Delta Lake Deletion & Puffin Indexes:** Lakehouse table formats maintain file-level min/max stats and Bloom filters (e.g., Iceberg Puffin files) to accelerate *analytical scans*, whereas RAP maintains a *row-accurate* external multimap and exploits ZSTD frame/skippable-frame tricks inside Parquet to serve *online point lookups*.
- **Netflix TimeSeries Tiered Storage (`10-netflix/01`):** Netflix similarly eliminated a dual-write Parquet copy by reading immutable historical Cassandra SSTables directly from S3 for cold paths, keeping a single source of truth on object storage.
- **LinkedIn Venice (`02-linkedin/02`):** Whereas LinkedIn materializes derived ML features into a dedicated online serving store (Venice) for ultra-high QPS (>230M records/sec) with strict millisecond SLAs, Spotify's RAP targets high-cardinality, lower-QPS, massive-volume historical/long-tail and AI-agent lookups directly on the lake without paying for an online serving cluster.

## 4. Core Concepts Explained

### Concept 1: Breaking Dependent Read Chains
- **Mechanics:** A dependent read chain occurs when step `i+1` cannot issue its I/O until step `i` returns its bytes (footer -> row group metadata -> key column -> page index -> value page). Even if each I/O is 30 ms, five serial links cost 150 ms+ before data transfer.
- **Invariants:** Precomputing the mapping `key -> (file, byte_range)` out-of-band transforms serial dependent I/Os into a single lookup plus `k` *independent parallel* ranged reads.
- **When to use:** Any tiered storage system (cloud object store, NVMe SSD, even DRAM pointer-chasing) where round-trip latency dominates payload transfer time.

### Concept 2: Exploiting ZSTD Independent Frames & Skippable Frames Inside Parquet
- **Mechanics:** Standard Zstandard (ZSTD) decompressors treat concatenated frames as one continuous stream and silently ignore official **ZSTD skippable frames** (`0x184D2A50`–`0x184D2A5F`). RAP leverages both properties inside standard Parquet data pages:
  1. Compressing each key's values as its own ZSTD frame allows direct random decompression at `(byte_offset, frame_size)` without decompressing earlier rows in the page.
  2. Placing column B's bytes inside a skippable frame between column A's frames interleaves columns into a row-major contiguous slice for RAP while remaining 100% backwards-compatible with standard columnar Parquet readers.
- **Failure Modes / Constraints:** Because each ZSTD frame must be self-contained, encodings that depend on prior values across the page (delta encoding, RLE) cannot be used; PLAIN or per-frame dictionary encoding is required.

### Concept 3: Covering Indexes & Value Hoisting
- **Mechanics:** Because the index builder already scans every row at build time, small attributes or pre-computed aggregates (e.g., total play count, stream duration sums) can be stored ("hoisted") directly inside the index entry alongside the file pointer.
- **Invariants:** Index entries must be invalidated/appended atomically with new partitions so hoisted values match underlying Parquet files.
- **When to use:** When queries frequently request small summary attributes or filter on non-key columns; eliminates the object-store read entirely (`0` GCS GETs) at the cost of a slightly larger index.

## 5. Interview Angle & Study Material

### How to Frame This in a System Design Interview
- **When to bring this up:** Designing systems that need occasional/long-tail point lookups or AI-agent RAG/context retrieval over petabyte/exabyte historical datasets where keeping everything in DynamoDB/Bigtable/Redis is cost-prohibitive.
- **30-Second Pitch:** *"Instead of duplicating petabytes from our S3/GCS Parquet lake into Bigtable just for long-tail point queries or AI agent history lookups, we can keep a single copy in object storage and build an append-only external multimap index mapping keys to exact file and ZSTD-frame byte offsets. That collapses Parquet's multi-round-trip dependent read chain into one O(1) index lookup plus parallel ranged HTTP GETs, dropping query latency from seconds (Trino/BigQuery) to tens of milliseconds at object-storage cost."*
- **Key Metrics to Cite:** 30–100 ms GCS latency (single-digit ms on Rapid Storage); 90 days × 1,000 files/day = 90,000 files pruned to 90 (bucketing) -> 12 (Bloom filters) -> direct O(1) offset lookup; TB-to-GB / PB-to-TB index-to-data ratio.

### Common Interviewer Follow-Up Questions & Answers
1. **Q:** *Why not just use Parquet's built-in Bloom filters and PageIndex? Why build an external index?*
   **A:** Parquet Bloom filters and `PageIndex` live inside or alongside individual Parquet files and are probabilistic/scan-narrowing—you still have to open candidate files, read footers, and perform sequential dependent reads across metadata and key columns. An external index is definitive across all partitions, giving O(1) exact file and row/byte coordinates before touching GCS.
2. **Q:** *How do you handle updates, deletes, or late-arriving data in an immutable Parquet data lake?*
   **A:** Lake pipelines append new Parquet files rather than mutating existing ones. Because the RAP index is a multimap that grows by appending fragments, late-arriving rows for an existing key simply append a new `(file, rows)` entry under that key. For logical deletes or compaction, the index fragment for replaced files is swapped/rebuilt atomically alongside Iceberg/table-snapshot metadata.
3. **Q:** *How do you prevent an online reader from making 20 separate GCS ranged GETs if a user needs 20 columns?*
   **A:** At write time, either pack online-accessed fields into a single JSON/Protobuf/Parquet Variant column (1 read per file) or physically interleave those columns per key using ZSTD skippable frames so a single contiguous ranged GET fetches all needed columns at once while standard batch readers skip the interleaved bytes.

### Study Flashcards & Quiz Prompts
1. **Prompt / Front:** What is the "chain of dependent reads" when querying an unindexed Parquet file on GCS/S3, and how does RAP eliminate it?
   **Answer / Rubric:** Serial round-trips: (1) fetch footer -> (2) parse row group metadata -> (3) scan key column -> (4) read column/page indexes -> (5) fetch value pages. RAP eliminates it via an external multimap index (`key -> file, row/offset`) + cached file metadata so the reader issues parallel byte-ranged GETs immediately.
2. **Prompt / Front:** Explain the trade-off between "One Page Per Key" vs. "ZSTD Frame Resets Within Pages."
   **Answer / Rubric:** One page per key makes every decompressed page exact for a single key (~20 B header overhead/key) but inflates Parquet's `PageIndex` proportionally to key count. ZSTD frame resets keep normal page sizes (no PageIndex bloat) and store per-key frame byte offsets in the external index, trading away delta/RLE encodings in favor of PLAIN/dictionary encoding.
3. **Prompt / Front:** How does RAP support secondary lookup keys (e.g., `seller_id` in addition to `buyer_id`) without rewriting Parquet files?
   **Answer / Rubric:** Build a second serving-layer access structure (hash or sorted index) over the same index entries pointing to the existing file/row coordinates, optionally combined with Z-ordering/Hilbert curves at file layout time and byte-range coalescing in the reader.

### Small-Scale & Side-Project Adaptation
- **1–3 Person Team Setup:** Keep raw event/history logs as key-sorted Parquet files in S3/R2/GCS (partitioned weekly). Build a lightweight SQLite or DuckDB/RocksDB sidecar index mapping `user_id -> (object_key, byte_offset, byte_length)` during your nightly/hourly batch job, and serve point queries from a tiny Go/Python API using HTTP `Range: bytes=start-end` requests. No Trino cluster or managed DynamoDB bill required.
