# Meta’s AI Storage Blueprint at Scale

- **Company:** Meta
- **Blog Index:** https://engineering.fb.com/
- **Primary Source Article:** [Meta’s AI Storage Blueprint at Scale](https://engineering.fb.com/2026/07/01/data-infrastructure/metas-ai-storage-blueprint-at-scale/)
- **Published:** 2026-07-01
- **Themes:** Storage, AI Infrastructure / ML Platforms
- **Scale / Domain:** Hundreds of exabyte-scale storage clusters built on Tectonic serving Facebook, Instagram, Reality Labs, Meta AI, Ads, and Data Warehouse; hundreds of thousands of GPUs; ~80% average hit rate on distributed host-memory cache and 1–2 ms metadata access via distributed read-plan cache

## 1. The Problem & Trigger ("Why did they change?")

### Context & Scale
Meta operates hundreds of exabyte-scale storage clusters serving all internal and external products over object (BLOB), file, and block interfaces built atop **Tectonic**, Meta's regional, multi-tenant foundational block storage fabric (supporting erasure coding and HDD/flash tiering). While earlier Llama training jobs ran directly over an NFS-like filesystem interface on Tectonic, Meta's modern AI training stack migrated to the **BLOB-storage interface** for unified access to massive multi-tenant data lakes and high throughput.

### Bottlenecks & Failure Modes
1. **Multi-Hop Stateful Metadata Lookups:** Legacy BLOB storage evolved organically in layers (`namelayer`, `volumeslayer`, `containerlayer`), each maintaining separate stateful metadata stores. A single `getObject("/bucket/path")` traversed multiple lookups—some crossing regions—accumulating hundreds of milliseconds of latency. Because training synchronizes hundreds of thousands of GPUs periodically across batches/epochs, one slow storage fetch on a single GPU stalls the entire training fleet.
2. **Global-by-Default Replication & Dataplane Proxy Overhead:** Legacy BLOB storage replicated data and metadata globally by default (for cross-region durability) and routed bytes through stateless/stateful API dataplane proxies between Tectonic and the client. For flash-backed AI workloads, the proxy added CPU, power, and tail-latency overhead—and in modern AI data centers, power is severely constrained (every kilowatt spent on storage proxies is a kilowatt unavailable for GPUs).
3. **Hot Spots, Laggards, and Checkpoint Egress Spikes:** Hundreds of GPUs concurrently read shared hot datasets/model weights or restart simultaneously, causing metadata hot shards and sharp egress spikes that trigger timeouts, retries, and GPU stalls. A single slow storage node ("laggard") pushed `pMax` latency out of bounds.
4. **Manual Cross-Region Snapshot Ingestion Bottlenecks:** Because GPUs are scarce and geo-distributed, researchers had to pick a region, launch a snapshot-ingestion job to copy and reformat datasets onto local region storage, and wait **hours** before starting a training job—crushing research iteration velocity.

### Trigger for Change
AI compute performance had been roughly tripling every two years while storage and interconnect scaling lagged behind. Legacy HDD-oriented assumptions (global-by-default replication, multi-layer metadata hops, proxy-mediated data paths, and manual pre-job ingestion) caused unacceptable GPU stalls and multi-hour research turnaround times. Meta had to re-architect both the storage dataplane/metadata stack and the data-loading lifecycle.

## 2. The Solution & Architecture ("What did they introduce?")

### Core Components & Patterns
Meta rebuilt its BLOB-storage architecture around two pillars: **Maximizing GPU Utilization** (eliminating storage-induced GPU stalls) and **Maximizing Research Velocity** (ingest once, train anywhere in minutes).

1. **Unified Flat Metadata Schema (ZippyDB):** Collapsed the multi-layer metadata stores (`namelayer`, `volumeslayer`, `containerlayer`) into a single unified, flat schema backed by **ZippyDB**, turning path-to-`(blockId, offset, size)` resolution into an **$O(1)$ lookup per chunk**.
2. **Proxy-Free Fat Client SDK:** Removed the dataplane API proxy entirely. The BLOB-storage client SDK calls `getReadPlan("/bucket/path")` on the API server, receives a `ReadPlanResult` with `(blockId, offset, size)` tuples, and uses an embedded **Tectonic BlockClient** inside the SDK to stream bytes directly from Tectonic storage servers—cutting latency, increasing throughput, and saving datacenter power.
3. **Regional AI Deployment Colocated with GPUs:** Made the BLOB-storage stack lean and deployable per region, colocated directly with GPU clusters instead of forcing global replication on every AI dataset.
4. **Two-Tier Hot-Spot Caching (Owl + Read-Plan Cache):**
   - **Distributed Data Cache (Owl):** Reused Meta's **Owl** peer subsystem directly inside the BLOB-storage SDK to pool spare RAM on GPU hosts as a peer-to-peer distributed data cache—achieving an **~80% average cache hit rate** on hot weights/batches.
   - **Read-Plan Metadata Cache:** Cached `path -> ReadPlan` mappings in a memcache-like distributed memory store, delivering **1–2 ms** metadata resolution and absorbing metadata hot shards.
5. **Tail-Latency & Congestion Hardening:** Added **client-side hedged reads** to mask slow/laggard Tectonic nodes and **dynamic concurrency control** inside the client SDK to automatically tune parallelism from application-level congestion signals during checkpoint/restart egress spikes.
6. **OS-Inspired Multi-Tier Caching & Deep Prefetch (Research Velocity):** Treated global HDD-backed BLOB storage as "planet-scale disk" and transparently hydrated write-once, read-many training datasets on demand across:
   - **L1 Cache:** GPU host memory (RAM)
   - **L2 Cache:** GPU host local flash
   - **L3 Cache:** Regional disaggregated flash BLOB-storage fabric (with TTL, LRU, and capacity/quota-aware eviction across training epochs)
   - **Dataloader + Deep `prefetch()` API:** Standard batch prefetching overlaps compute and I/O, while an explicit `prefetch()` SDK API hydrates data needed in the next few minutes from remote global storage into the regional L3 flash tier and prewarms the metadata cache in the background.

### Data Flow & Lifecycle
1. **Control/Metadata Path (`getReadPlan`):** Dataloader requests an object via the BLOB SDK. The SDK checks the distributed Read-Plan cache (1–2 ms hit); on a miss, it queries the regional API server, which performs a single $O(1)$ ZippyDB lookup and returns the `ReadPlanResult` (`blockId`, `offset`, `size` tuples).
2. **Data Path (Zero-Proxy Streaming & Tiered Cache):** The SDK checks L1/L2 local host memory/flash and **Owl** peer GPU-host RAM cache (~80% hit rate). On miss, the embedded **Tectonic BlockClient** reads directly from regional L3 flash Tectonic nodes (using hedged reads for laggards and dynamic concurrency control to avoid egress collapse).
3. **On-Demand Cross-Region Hydration:** For geo-distributed jobs that skip manual snapshots, researchers ingest datasets once into global HDD-backed BLOB storage. As training starts in any region, the dataloader triggers `prefetch()` to asynchronously hydrate upcoming shards into the regional L3 flash tier while prewarming read-plan metadata, reducing job-start wait from hours to minutes.

### Before vs. After Comparison
| Dimension | Before (Legacy Architecture) | After (New Architecture) |
|---|---|---|
| **Metadata Resolution** | Multi-hop lookups across `namelayer`, `volumeslayer`, and `containerlayer` (100s of ms, cross-region) | Unified flat schema on **ZippyDB** ($O(1)$ lookup per chunk) + distributed Read-Plan cache (**1–2 ms**) |
| **Data Transfer Path** | API server acts as a dataplane proxy between Tectonic and client (extra CPU/power/latency) | Proxy eliminated; fat client SDK embeds **Tectonic BlockClient** and streams directly from storage |
| **Replication & Placement** | Global-by-default replication optimized for HDD cost-per-byte | Lean regional BLOB stack colocated with GPUs on flash, backed by global HDD source of truth |
| **Hot Spots & Tail Latency** | Concurrent weight/checkpoint reads overload metadata shards and suffer from slow nodes (`pMax` stalls) | **Owl** peer RAM cache on GPU hosts (**~80% hit rate**), hedged reads, and SDK dynamic concurrency control |
| **Research Workflow** | Manual per-region snapshot ingestion job taking **hours** before training can begin | Ingest once globally; transparent **L1/L2/L3 tiered caching** + `prefetch()` API lets jobs iterate in **minutes** |

### Architecture & Interaction Diagram
```mermaid
flowchart TD
    subgraph GPU["GPU Training Host (Compute Region)"]
        DL["Dataloader & Training Loop<br/>(Calls getObject / prefetch)"]
        SDK["BLOB Fat Client SDK<br/>(Hedged Reads + Dynamic Concurrency)"]
        L1L2["L1 Host RAM + L2 Local Flash<br/>(Owl Peer Data Cache ~80% Hit)"]
        TBC["Embedded Tectonic BlockClient"]
        DL --> SDK
        SDK -->|"1. Check Local / Peer RAM"| L1L2
        SDK -->|"Direct Block Stream on Miss"| TBC
    end

    subgraph REG["Regional AI Storage Stack (Colocated Flash)"]
        API["Regional BLOB API Server<br/>(Control Plane Only: getReadPlan)"]
        RPC["Read-Plan Cache<br/>(Memcache-like, 1-2 ms)"]
        ZDB[("ZippyDB Unified Metadata<br/>(O(1) Flat Schema)")]
        L3[("L3 Regional Flash Tectonic<br/>(TTL / LRU / Quota Eviction)")]
        API --> RPC
        RPC -->|"Cache Miss"| ZDB
    end

    subgraph GLOB["Global Source of Truth"]
        GHDD[("Global BLOB Storage Fabric<br/>(HDD + Erasure Coding)")]
    end

    SDK -->|"getReadPlan('/bucket/path')"| API
    TBC -->|"Direct Zero-Proxy Block Reads"| L3
    SDK -.->|"Deep prefetch() Background Hydration"| L3
    L3 <-->|"On-Demand Cross-Region Hydration"| GHDD
```

## 3. Why This Choice & Trade-offs ("Why this over alternatives?")

### Alternatives Considered & Why Rejected
1. **Running All Training on NFS-like Filesystems Directly Over Tectonic:** Meta previously used an NFS-like filesystem over Tectonic (for early Llama training) and still supports it for some workloads, but chose to evolve the BLOB-storage interface instead because modern AI stacks require unified access to massive multi-tenant data lakes already stored in BLOB storage.
2. **Keeping Manual Pre-Job Cross-Region Snapshot Replication Everywhere:** Pre-copying snapshots into regional flash maximizes steady-state I/O performance for multi-week/multi-month frontier runs, and Meta retains it as an option for those mega-runs. However, forcing every smaller research job to spend hours copying snapshots before running wasted huge amounts of researcher time—making on-demand tiered caching the better default for rapid iteration.
3. **Scaling Up Central Dataplane API Proxies & Global Replication:** Throwing more proxy servers and global flash replicas at the problem violates datacenter power budgets (stealing megawatts from GPUs) and keeps extra network hops on the critical `pMax` path.

### Downsides & Operational Costs Accepted
- **Fat Client SDK Complexity & Coupling:** Removing the dataplane proxy shifts significant logic—Tectonic block streaming, Owl peer caching, hedged reads, dynamic concurrency control, and `prefetch()` coordination—into the client SDK. Upgrading or debugging protocol behavior requires rolling out SDK updates across training jobs.
- **Dual Paradigms in Production:** Meta must maintain both explicit regional snapshot pre-staging (for massive weeks-long training runs where even occasional L3 miss latency is unacceptable) and on-demand tiered hydration (for fast-iterating research workloads).
- **L3 Cache Sizing & Eviction Sensitivity:** On-demand hydration relies on configured TTL/LRU and quota-aware eviction policies in the regional flash L3 tier; misconfigured quotas or uncoordinated `prefetch()` calls can cause cache thrashing across multi-epoch runs.
- **Hedged-Read Amplification:** Hedged reads cut `pMax` tail latency from laggard storage servers, but increase backend read IOPS under widespread storage contention unless carefully gated.

### Industry & Cross-Company Comparison
- **Industry Standard (Cloud Object Stores + Alluxio / JuiceFS / S3 Express One Zone):** The industry commonly pairs global object storage (S3/GCS) with a regional distributed caching layer (e.g., Alluxio or Lustre/FSx) to avoid GPU starvation. Meta achieves the same tiered hierarchy natively inside one stack: Owl (host RAM) + local NVMe (L2) + regional flash Tectonic (L3) + global HDD Tectonic.
- **Peer Comparison in This Repo:** Compare with **Spotify's Indexing the Data Lake** ([`03-spotify/01-indexing-data-lake-online-point-queries.md`](../03-spotify/01-indexing-data-lake-online-point-queries.md)), which avoids duplicating data lakes into OLTP stores by building direct indexes; **Netflix's TimeSeries Tiered Storage** ([`10-netflix/01-timeseries-tiered-storage-cassandra-s3.md`](../10-netflix/01-timeseries-tiered-storage-cassandra-s3.md)), which similarly collapses redundant pipelines to read cold tiers directly from S3; and **Meta's MetaRoCE** ([`./01-metaroce-rdma-transport-ai-ethernet.md`](./01-metaroce-rdma-transport-ai-ethernet.md)), which explicitly highlights storage read incast as a target for receiver-driven rate hints.

## 4. Core Concepts Explained

### Concept 1: Control-Plane / Data-Plane Separation (Read Plans + Fat Client)
- **Mechanics:** Instead of forcing every byte of a multi-gigabyte object through a stateless API proxy, the API server handles only lightweight metadata resolution (`getReadPlan`) and returns physical block coordinates `(blockId, offset, size)`. The client SDK talks directly to storage nodes.
- **Invariants:** Authorization, namespace resolution, and quota checks still happen at the API control plane when issuing the Read Plan, while bulk byte streaming stays zero-hop from storage server to GPU host.
- **Failure Modes:** If storage node placement changes rapidly (e.g., shard moves or node failures), cached Read Plans become stale and clients must invalidate and re-fetch them.
- **When to Use:** High-throughput object/blob systems (like GFS, HDFS, S3-like internal fabrics) where proxy network bandwidth and CPU/power would otherwise bottleneck clients.

### Concept 2: $p_{\text{Max}}$ Latency Sensitivity in Synchronous Training
- **Mechanics:** Distributed synchronous training groups hundreds of thousands of GPUs that execute barrier collectives (`all-reduce`) every step. Even if `p99` storage latency is fast, with $10^5$ workers fetching batches concurrently, the probability that *at least one* GPU experiences a `p99.99` (`pMax`) storage tail stall approaches 100%—halting the entire cluster.
- **Invariants:** Storage tail latency must be bounded tightly enough to fit inside the dataloader's compute/I/O prefetch overlap window.
- **Failure Modes:** Unbounded metadata lookups, unmitigated slow storage nodes (laggards), or synchronous checkpoint egress spikes violate the prefetch window and leave GPUs idle.
- **When to Use:** Any tightly coupled fan-out or barrier-synchronized distributed compute workload (AI training, BSP graph processing, scatter-gather search).

### Concept 3: Hedged Reads & Dynamic Concurrency Control
- **Mechanics:** *Hedged reads* issue a duplicate read request to a replica/erasure-coded peer if the primary storage server has not responded within a short tail threshold, taking whichever completes first. *Dynamic concurrency control* adjusts the number of in-flight client I/O requests based on observed congestion/timeouts.
- **Invariants:** Hedged reads only fire after a latency threshold (keeping normal-case extra load tiny, e.g., <5%), while concurrency throttling backs off before retries spiral into collapse.
- **Failure Modes:** Unbounded hedging during a cluster-wide overload doubles traffic and worsens congestion—hence pairing hedging with adaptive concurrency limits.
- **When to Use:** Multi-tenant storage clients exposed to occasional slow disks/nodes and bursty checkpoint or restart storms.

### Concept 4: OS-Style Tiered Caching & Deep Prefetching
- **Mechanics:** Just as an OS kernel hides disk latency using L1/L2 CPU caches and the page cache plus read-ahead, Meta layers GPU host RAM (L1/Owl), host flash (L2), and regional disaggregated flash (L3) in front of global HDD object storage, paired with an explicit `prefetch()` API for future training windows.
- **Invariants:** Training datasets are **write-once, read-many (WORM)** across multiple epochs, eliminating complex cache-coherency invalidations across regions.
- **Failure Modes:** If working sets exceed L3 flash capacity without epoch-aware retention or if jobs read truly random unprefetched shards globally, cross-region cache misses bottleneck the dataloader.
- **When to Use:** Write-once, read-many analytics or ML datasets accessed repeatedly across geo-distributed compute pools.

## 5. Interview Angle & Study Material

### How to Frame This in a System Design Interview
- **When to Bring This Up:** Designing an ML training data platform, a petabyte/exabyte object store, a distributed model-weight distribution system, or solving GPU underutilization / cross-region data locality problems.
- **30-Second Pitch:** *"In distributed AI training, `pMax` storage latency stalls hundreds of thousands of GPUs at synchronization barriers, while copying multi-terabyte datasets across regions wastes hours of researcher time. Meta solved both in its BLOB-storage architecture by flattening multi-hop metadata into an $O(1)$ ZippyDB schema with a 1–2 ms read-plan cache, removing the dataplane proxy via a fat SDK that streams directly from Tectonic, pooling spare GPU host RAM with Owl (~80% hit rate), and layering an OS-style L1/L2/L3 cache with a `prefetch()` API over global HDD storage so researchers ingest once and iterate in minutes."*
- **Key Metrics to Cite:** Hundreds of exabytes across storage clusters; ~80% hit rate on Owl distributed host cache; 1–2 ms read-plan metadata cache latency; $O(1)$ chunk metadata lookup; iteration time reduced from hours of snapshot ingestion to minutes.

### Common Interviewer Follow-Up Questions & Answers
1. **Q:** *Why did removing the dataplane API proxy matter so much for AI workloads specifically, beyond just saving a network hop?*
   **A:** Two reasons: tail latency (`pMax`) and datacenter power. In AI clusters, datacenters are power-constrained rather than space-constrained—every kilowatt burned by proxy servers moving bytes is a kilowatt taken away from GPUs. Passing only small `ReadPlanResult` coordinates from the API server and embedding the `Tectonic BlockClient` in the client SDK eliminates proxy CPU/network/power overhead while letting clients stream at line rate directly from storage nodes.
2. **Q:** *If you push data fetching directly to clients and add hedged reads, how do you stop 10,000 restarting GPUs from DDoSing your storage cluster?*
   **A:** Through three layers of protection: (1) the **Owl** peer data cache pools spare RAM across GPU hosts so ~80% of concurrent hot-weight/batch reads are served peer-to-peer without hitting storage; (2) the **Read-Plan cache** absorbs hot metadata shards in 1–2 ms; and (3) **dynamic concurrency control** inside the client SDK senses application-level congestion signals during egress spikes (like checkpoints) and throttles parallelism before timeouts and retry storms cascade.
3. **Q:** *Why can Meta use aggressive multi-tier caching (L1/L2/L3) across regions without complex cache invalidation protocols?*
   **A:** Training datasets are effectively **write-once, read-many (WORM)**. Once a dataset snapshot or object is written to global HDD BLOB storage, it is immutable and read repeatedly across multiple training epochs. That lets regional L3 flash and host L1/L2 caches use simple TTL, LRU, and quota-aware eviction policies without distributed write-invalidation overhead.
4. **Q:** *When would a team still choose explicit snapshot pre-staging over on-demand L3 hydration?*
   **A:** For massive frontier training runs lasting weeks or months where even small hydration misses during early steps are costly relative to a one-time ingestion window. Meta explicitly keeps both modes in production: pre-staged snapshots for mega-runs, and on-demand `prefetch()` hydration for the vast majority of smaller, fast-iterating research jobs.

### Study Flashcards & Quiz Prompts
1. **Prompt / Front:** What are the three legacy layers Meta collapsed into a unified ZippyDB metadata schema, and what algorithmic lookup complexity did that achieve?
   **Answer / Rubric:** Collapsed `namelayer`, `volumeslayer`, and `containerlayer` into a single flat ZippyDB schema achieving **$O(1)$ lookup per chunk** (further accelerated to **1–2 ms** via a memcache-like Read-Plan cache).
2. **Prompt / Front:** Map Meta's L1, L2, L3, and backing store tiers in its AI data-loading cache hierarchy.
   **Answer / Rubric:** **L1:** GPU host memory (including **Owl** peer RAM cache); **L2:** GPU host local flash; **L3:** Regional disaggregated flash BLOB-storage fabric (Tectonic flash with TTL/LRU/quota eviction); **Source of Truth:** Global HDD-backed erasure-coded BLOB storage.
3. **Prompt / Front:** How does Meta's `prefetch()` API differ from standard dataloader batch prefetching?
   **Answer / Rubric:** Standard dataloader prefetch overlaps fetching the *next batch* from regional storage with current GPU compute. The explicit **deep `prefetch()`** SDK API proactively hydrates data needed over the *next few minutes* from remote global storage into the regional **L3 flash tier** and prewarms the read-plan metadata cache.

### Small-Scale & Side-Project Adaptation
- **Use Cloud Object Storage + Local NVMe Cache Instead of Custom Tectonic/ZippyDB:** On AWS/GCP/Azure with 1–8 GPUs, store training datasets in **S3/GCS/R2** in sharded sequential formats (WebDataset, Parquet, MDS/LitData) so your dataloader reads large contiguous ranges instead of millions of tiny files (giving you $O(1)$ metadata overhead without custom databases).
- **Zero-Proxy Direct Pre-Signed Reads:** Have your control plane issue short-lived pre-signed S3 URLs (analogous to `ReadPlanResult`) so workers stream bytes directly from object storage rather than proxying training data through your backend API server.
- **Simple L2/L3 Tiering:** Use local instance NVMe SSDs as an LRU disk cache (`fsspec` / `StreamingDataset` / local cache daemon) with background async prefetch of the next 2–3 shards—eliminating repeated cross-region egress fees and GPU I/O stalls with under 100 lines of config/code.
