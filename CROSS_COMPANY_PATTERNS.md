# Cross-Company Architectural Patterns & Synthesis

This synthesis distills recurring distributed systems problems and architectural convergences across all **10 engineering blogs** and **30 primary-source case studies** in this repository. Rather than treating any design as universal dogma, each pattern highlights **when companies converge on the same architecture, when they deliberately diverge, and what concrete metrics and trade-offs drove the decision**.

- Navigation: **[Master Index](./README.md)** · **[Interview Drill Bank](./INTERVIEW_DRILL_BANK.md)**

---

## Visual Synthesis: Two Meta-Architectures Across the 10 Blogs

### 1. Decoupling the Control Plane From the Fast Data Path

Across storage, load balancing, service meshes, and stateful orchestration, top-scale teams consistently **strip coordination, topology math, and policy out of the hot request path**—leaving fast, zero-hop or single-hop data planes.

```mermaid
flowchart TD
    subgraph CP["Control Plane & Virtualization (Coordination, Placement, Fencing)"]
        XMS["LinkedIn Xinfra + Northguard DS-RSM<br/>(Topic Epochs + 128+ Raft Vnodes)"]
        SM["Uber Shard Manager + Muttloader<br/>(etcd Load Placement + PID Drain Control)"]
        DMP["Stripe DocDB Data Movement + Chunk Metadata<br/>(Less-Than-2s Version-Token Fencing)"]
        REG["Stripe Service Registry<br/>(Direct Endpoint & Priority Discovery)"]
        API["Meta getReadPlan + ZippyDB<br/>(O(1) Block Coordinates)"]
        RAP_CP["Spotify RAP Index + Cached File Metadata<br/>(External Multimap + Parquet Footers)"]
        NFLX_TS["Netflix TimeSeries Control Plane<br/>(Virtual Tables + TimeSlice Lifecycle)"]
        NFLX_ML["Netflix Unified ML Control Plane<br/>(Dual Artifacts + Service Mesh Routing)"]
    end

    subgraph DP["Fast Data Plane (Zero-Hop or Single-Hop Execution)"]
        GLB["GitHub GLB Director<br/>(512 KB Rendezvous Table + DPDK + DSR)"]
        DOC["Stripe DocDB Go Proxy + Patched Shards<br/>(Version-Token Enforced Routing)"]
        MP["Stripe mesh-proxy (Go)<br/>(1 Read+Write Goroutine/Host, No xDS)"]
        TBC["Meta Tectonic BlockClient + Owl<br/>(Direct Block Reads + 80% Host RAM Hit)"]
        RAP["Spotify RAP Reader<br/>(Parallel GCS Ranged Reads + ZSTD Frames)"]
        BM["Netflix BackupMemtable<br/>(Local Index/Filter + S3 Range Reads)"]
        INF["Netflix Inference Cluster<br/>(KServe V2 / Triton / vLLM)"]
        HAB["OpenAI Habitat (Rust) + Valkey<br/>(6x CPU / 15x RAM + 10 ms p50 Read)"]
    end

    XMS -.->|"Epoch Metadata Updates"| DP
    SM -.->|"Spectator Shard Maps"| DP
    DMP -.->|"Version-Token Fencing"| DOC
    REG -.->|"Direct Service Discovery"| MP
    API -.->|"ReadPlanResult (blockId, offset)"| TBC
    RAP_CP -.->|"O(1) File & Byte Offsets"| RAP
    NFLX_TS -.->|"TimeSlice Metadata & BackupMemtable DDL"| BM
    NFLX_ML -.->|"KServe V2 / Mesh Routing Rules"| INF
```

### 2. Closing the Gap Between Offline/Cold State and Real-Time Serving

Modern AI and personalization platforms repeatedly converge on **eliminating duplicate pipelines**—either reading cold analytical formats directly for online lookups, or pushing incremental streaming state close to inference.

```mermaid
flowchart LR
    subgraph Lake["Cold / Lake / Backup Truth (Store Once)"]
        GCS[("Spotify GCS Parquet<br/>(Exabytes)")]
        S3[("Netflix S3 Cassandra DR<br/>(META_V2 + SST_V2, >15 PB)")]
        GHDD[("Meta Global Tectonic HDD<br/>(Planet-Scale Source)")]
    end

    subgraph Bridge["Indexing, Tiering & Streaming Bridge"]
        RAP_I["Spotify RAP Index + ZSTD Frames<br/>(O(1) Byte Offsets)"]
        ROCS["Netflix ROCS + BackupMemtable<br/>(Local Index/Filter + S3 Range Reads)"]
        L3["Meta L1/L2/L3 + Deep prefetch()<br/>(Regional Flash Hydration)"]
        CHR["Airbnb Chronon Push + NRT Transform<br/>(10-30s Sequence Embeddings)"]
        VEN["LinkedIn Venice + SSTFileWriter<br/>(230M+ Writes/s, BlobDB)"]
    end

    subgraph Online["Interactive & AI Serving Surface"]
        AGENT["AI Agents & Online Lookups"]
        REC["Real-Time Recs & Inference<br/>(TRT-LLM / Infire / Triton-vLLM)"]
    end

    GCS --> RAP_I --> AGENT
    S3 --> ROCS --> AGENT
    GHDD --> L3 --> REC
    CHR --> REC
    VEN --> REC
```

---

## Pattern 1: Storage Engines, Tiering & Eliminating Duplication

### Convergence A: "Store Once, Serve Twice" (Collapsing Cold/Online Duplication)
Historically, teams kept an expensive OLTP store (Bigtable, dense EBS Cassandra, regional flash snapshots) alongside a cheap data lake or backup store—paying **twice** for storage, ingestion pipelines, and operational on-call. Three companies independently collapsed those dual tiers:

| Company & System | Legacy Dual-Stack Problem | Unified "Store Once" Architecture | Concrete Scale & Impact |
|---|---|---|---|
| **Spotify** — [RAP (Random Access Parquet)](./03-spotify/01-indexing-data-lake-online-point-queries.md) | Exabytes in GCS Parquet + duplicated PB in Bigtable; SQL engines (Trino/BigQuery) took seconds to plan single-row reads | Out-of-band hash-bucketed **external multimap index** + cached footers + optional **ZSTD frame resets** & skippable-frame interleaved columns for parallel HTTP ranged GETs | Turns 30–100 ms GCS (or single-digit ms Rapid Storage) into O(1) point queries with **0 GCS reads** for covering/hoisted indexes |
| **Netflix** — [TimeSeries Tiered Storage](./10-netflix/01-timeseries-tiered-storage-cassandra-s3.md) | Dual-write Kafka + Flink -> hourly/daily Parquet on S3 + EVCache Bloom filters (~1,250 cold RPS) | **`ReadOnlyCompactionStrategy` (ROCS)** aligns immutable Time Slices by token; Cassandra 4.1 **`BackupMemtable`** reads native DR S3 backups (`META_V2`/`SST_V2`) via local `Index.db`/`Filter.db` | **>15 PB** compressed cold tier; hot EBS dropped **80% -> 7%**; thousands of cold RPS at **~30% better p90** and **p99 < ~500 ms** |
| **Meta** — [AI Storage Blueprint](./05-meta/02-ai-storage-blueprint-at-scale.md) | Global-by-default replication + multi-hour manual regional snapshot copies before GPU jobs | Global HDD **Tectonic** source of truth + on-demand **L1 (Owl host RAM) / L2 (NVMe) / L3 (regional flash)** hydration + deep `prefetch()` + $O(1)$ **ZippyDB** flat metadata | Research job start cut from **hours to minutes**; **~80%** Owl host-RAM hit rate; **1–2 ms** Read-Plan metadata resolution |

**Key Trade-Off Insight:**
- **Immutability is the enabler:** Netflix's `BackupMemtable` only works because expired Time Slices are strictly immutable; Spotify's RAP appends immutable index fragments; Meta's AI datasets are write-once, read-many (WORM). Mutable OLTP records still require write-optimized engines (Stripe `DocDB`, OpenAI `Habitat`, GitHub `MySQL`).

### Convergence B: Re-Architecting Core Online & Log Storage Beyond Classical Limits
- **LinkedIn ([Northguard & Xinfra](./02-linkedin/01-northguard-and-xinfra-log-storage.md)):** Replaced Kafka's single-controller bottleneck and Cruise Control partition-skew treadmill by sharding metadata across **128+ Raft vnodes (DS-RSM)**, rotating **1 GB / 1h immutable segments** for organic self-balancing, aligning topics via buddy **keyspace ranges**, and using **`fps store` Direct I/O + synchronous `fsync`** across replicas (10 ms / 10 MB batches).
- **OpenAI ([Habitat Part I](./08-openai/01-scaling-online-storage-one-billion-users-part-1.md) & [Part II](./08-openai/02-scaling-online-storage-one-billion-users-part-2.md)):** Pulled storage logic out of a Python client library into `habitat-service` with a **TAO-constrained NoSQL object/edge API** (banning unbounded online SQL joins, using CDC -> Rockset as the escape hatch), then co-engineered **Azure Cosmos DB Phase III multi-tenancy** (hot-key throttling, QoS tiers, `10K RU/s` RU-based partition splits) to sustain **>70M RPS** and **>500 PB** across **40 regions**.

---

## Pattern 2: High-Scale Caching & Memory Engineering

Across the fleet, caching breakthroughs came less from adding larger Redis clusters and more from **fixing state ownership, invalidation races, and memory layout**.

| Company & System | Core Bottleneck | Engineering Fix | Measured Outcome |
|---|---|---|---|
| **Cloudflare** — [1.1.1.1 DNS Cache](./06-cloudflare/01-1111-dns-cache-memory-optimization.md) | `Vec`/`String` capacity waste, 144 B `RecordData` enum bloat, redundant `owner` strings, `jemalloc` fragmentation across >250B entries | 5 Rust steps: `Box<[T]>`/`Box<str>`, single list + `u16` offsets + bitflags, `Option<Box<Name>>` owner elision, contiguous wire `Box<[u8]>`, reusable insert scratchspace | Footprint cut **56%** (953 B -> 420 B); **~100 TB RAM freed** (~130 Gen 13 servers); **+43%** insert throughput; **-19%** lookup latency |
| **OpenAI** — [Habitat Global Reads](./08-openai/02-scaling-online-storage-one-billion-users-part-2.md) | Cross-region compute/storage RTT (~120 ms p50); TTL staleness vs. app-side invalidation race conditions | **3-pillar stack:** 40-region auth replication + regional **Valkey** invalidated globally within seconds by **Cosmos Change Feed CDC** (TAO pattern) + Rust proxy | Global read p50 dropped **12x (~120 ms -> ~10 ms)** across **>90% read** workload at **>70M RPS** |
| **GitHub** — [Redis Rate Limiter](./01-github/02-sharded-replicated-redis-rate-limiter.md) | Single Redis instance limits + replica TTL expiration lag vs. Ruby clock causing `Remaining: 5000` header wobble & false rejections | Dedicated client-sharded Redis clusters (1 primary + replicas) + **atomic Lua scripts** storing explicit **`:exp` application timestamps** as single source of truth | Eliminated replica-lag false resets and second-call rejections across multi-DC API fleet |
| **Meta** — [Owl & Read-Plan Cache](./05-meta/02-ai-storage-blueprint-at-scale.md) | Metadata hop storms and hot shared training weights starving 100k+ GPUs | Distributed memcache-like **Read-Plan cache** + **Owl** peer-to-peer cache pooling spare RAM across GPU hosts | **1–2 ms** metadata lookups; **~80%** data cache hit rate without extra cache hardware |
| **LinkedIn** — [Venice BlobDB + Pools](./02-linkedin/02-venice-ingestion-pipeline-evolution.md) | LSM write amplification on large AI values & heavy `future`-version pushes hurting live read SLAs | RocksDB **`BlobDB`** separates large values from LSM keys; **`SSTFileWriter`** bypasses memtable/WAL; **4-tier priority thread pools** throttle writes if read p99 degrades | **>50%** disk write reduction; sustains **>175M reads/s** and **>230M writes/s** (<10 min SLA) |

**Cross-Company Lesson on Cache Truth:** Never split expiration or invalidation truth across two asynchronous clocks. GitHub fixed Redis replica TTL lag by embedding explicit `:exp` inside Lua; OpenAI rejected app-side dual invalidations (which race with async DB replication) in favor of authoritative **CDC Change Feed invalidation** to Valkey.

---

## Pattern 3: Streaming / Event Pipelines & Batch-to-Streaming Convergence

| Company & System | Why Batch / Legacy Streaming Broke | New Streaming Architecture & Safety Controls | Quantified Impact |
|---|---|---|---|
| **LinkedIn** — [Venice Ingestion](./02-linkedin/02-venice-ingestion-pipeline-evolution.md) | Memtable/WAL CPU & disk thrashing on 2,600+ derived AI stores; slow Avro deserialization; single-threaded active-active DCR | **`SSTFileWriter`** bulk ingestion + **`BlobDB`** + **Fast-Avro** codegen + parallel **Data Center Replication (DCR)** + read-SLA adaptive throttling | **>175M reads/s**, **>230M writes/s**, **90% faster** Avro p99, **<10 min** write SLA |
| **Meta** — [XStream Batch-to-Streaming](./05-meta/03-batch-to-streaming-migration-methodology.md) | Hundreds of ads-ranking pipelines stuck on slow batch/remote ZippyDB state without a safe cutover playbook | Declarative 3-phase **`Shadow -> Reverse Shadow -> Cleanup`** state machine moving state to local **RocksDB + cloud backup**, event-time cutovers, and statistical checks with **`"No Verdict"`** + backfill rollback | Zero silent ads-ranking corruption across **30-day** validation windows (**99.8%–100%** value agreement, **>99.7%** user coverage) |
| **Airbnb** — [Chronon Sequence Recommender](./09-airbnb/03-realtime-sequence-recommender-chronon.md) | Daily batch Transformer embedding recomputation suffered **~2-day staleness**—missing live guest clicks within the same search session | **Chronon Push Mode** (streaming events -> online KV cache) + **NRT Model Transform** (async JourneyFormer / Transformer sequence-encoder inference off critical search path) | Staleness cut from **~2 days to 10–30s**; **+1.67% NDCG** and **~0.33%** more uncancelled bookings |
| **Spotify** — [Dataflow ML Podcasts](./03-spotify/02-ml-podcast-previews-google-dataflow.md) | Podz's custom K8s microservice DAG + hourly batch scaling blew up latency when catalog ingest jumped 100x+ | Managed streaming **Apache Beam / Klio** on **Google Dataflow** with **T4 GPU** workers and explicit **fusion breaks** between CPU I/O and GPU stages | Median generation latency cut **30x** (**111.7 min -> 3.7 min**) across millions of episodes |
| **Netflix** — [Retiring Streaming Cold Tier](./10-netflix/01-timeseries-tiered-storage-cassandra-s3.md) | Dual-write Kafka + Flink -> S3 Parquet + 12h compaction added redundant transfer cost & on-call burden | *Counter-example:* Removed the redundant streaming pipeline entirely and read native Cassandra DR backups on S3 | Eliminated entire Kafka/Flink/Parquet cold pipeline while improving cold p90 by **~30%** |

**Convergence vs. Divergence:** Meta, LinkedIn, Airbnb, and Spotify converged on streaming to crush staleness and unify batch/real-time compute—while **Netflix intentionally moved in the opposite direction** for immutable time-series cold data because Kafka/Flink was merely duplicating bytes already exported by Cassandra's DR backup!

---

## Pattern 4: Networking / Edge / Service Mesh — Proxies & RDMA Transport

### L4/L7 Proxies: Why Hyper-Scale Teams Escape Generic Defaults
- **GitHub ([GLB Director](./01-github/03-glb-director-load-balancer.md)):** Pure router ECMP drops `~1/N` flows on proxy changes, while stateful LVS duplicates connection tables across directors. GitHub built a **100% stateless L4 director** using **DPDK + SR-IOV flow bifurcation** (10G+ line rate), a **512 KB (65k-row) Rendezvous-hashed `(Primary, Secondary)` table**, **GUE UDP encapsulation** (avoiding `IPIP` IP-Options router slow paths), **Direct Server Return (DSR)**, and a backend Netfilter **"second-chance"** module that lets the proxy's own Linux TCP stack own connection truth.
- **Stripe ([`mesh-proxy` in Go](./04-stripe/02-building-high-performance-data-plane-proxy.md)):** Replaced Envoy because Envoy's worker-per-core threading caused `Clients × Client_Cores × Servers` connection explosions on fleetwide services, xDS control-plane churn burned CPU/RAM, and upstream `nghttp2` changes risked Hyrum's Law outages against a **99.9995% SLO**. Go `mesh-proxy` uses **1 read + 1 write goroutine per shared host connection** and direct service-registry discovery—achieving **~50% lower CPU & latency (~3,000 latency-days/day saved)** and **+15–20% Ruby headroom**.
- **Airbnb ([`sitar-agent`](./09-airbnb/01-sitar-agent-dynamic-configuration-sidecar.md)) & OpenAI ([`habitat-envoy`](./08-openai/01-scaling-online-storage-one-billion-users-part-1.md)):** Airbnb kept a resilient **Java sidecar + S3 snapshot preload + 10s-cached pull + SQLite WAL** (choosing simplicity over RocksDB and stateful push streams) to isolate polyglot services from central config failures; OpenAI used Envoy intentionally at the *boundary* (`habitat-envoy`) to upgrade Python HTTP/1.1 connections into HTTP/2 multiplexed database pools and fix `aiohttp`'s metastable **LIFO** pooling bug with **FIFO** pooling.

### Transport & Congestion Control at Scale
- **Meta ([MetaRoCE](./05-meta/01-metaroce-rdma-transport-ai-ethernet.md)):** Replaced fragile PFC lossless RoCEv2 (pause storms, single-path QP pinning, QP state bloat) with endpoint-driven RDMA over **commodity lossy Ethernet** (only ECMP + ECN needed on switches). Features direct out-of-order memory placement (zero reorder buffer), per-packet UDP source-port spraying, **per-path 256-bit SACK bitvectors**, and **ECN-AIMD + receiver fair-share rate hints** (1–2 RTT incast convergence; **~86% throughput even at 1% packet loss**).
- **Cloudflare ([QUIC Death Spiral Fix](./06-cloudflare/03-quic-death-spiral-congestion-control-fix.md)):** Exposed how a Linux TCP kernel optimization ported to `quiche` misclassified minimum-`cwnd` (2-packet) RTT drainage (`bytes_in_flight == 0`) as application idleness, triggering repeated CUBIC `cwnd` collapses (**999 oscillations in ~6.7s**, 61% test failure rate). Fixed by anchoring idle measurement to `max(last_ack_time, last_sent_time)`.

---

## Pattern 5: Compute / Scheduling / Orchestration — Stateful Isolation & OS Sandboxing

### Stateful Systems on Cluster Orchestrators (LinkedIn vs. Uber vs. Netflix)

| Dimension | LinkedIn — [Stateful Workload Operator](./02-linkedin/03-stateful-workload-operator-kubernetes.md) | Uber — [Shard Manager](./07-uber/02-shard-manager-stateful-orchestration.md) | Netflix — [Single-Tenant Titus](./10-netflix/02-single-tenant-titus-vm-isolation.md) |
|---|---|---|---|
| **Core Problem Solved** | Per-team K8s operator sprawl + deploy-vs-maintenance host races across 20 bare-metal zones for Kafka/ZK/Espresso | Count-based Ringpop consistent hashing caused **2.3x** hottest-to-avg CPU skew on Cadence Matching shards | Noisy-neighbor **LLC cache & HTB egress contention** on shared EC2 hosts causing Flink checkpoint cascades |
| **Control-Plane Abstraction** | **1 shared 5-CRD operator** handles K8s/PVC/IaaS mechanics + **gRPC Application Cluster Managers (ACMs)** enforce app shard health | **Go/gRPC/etcd** control plane solves constrained optimization over **application-reported load** + Spectators cache shard maps | **Titus Federation allowlist** routes sensitive jobs onto **dedicated single-tenant EC2 VMs** under the exact same K8s/Titus API |
| **Key Safety / Performance Win** | PVC-preserving OS reimages, replacement-first swaps, zero concurrent zone disruptions | **-38% hottest-host CPU**, skew cut **2.3x -> 1.4x**, **~40% fewer hosts** in Cadence Matching | Eliminated hardware contention for Flink without losing Titus patching, telemetry, or paved developer UX |

### Workload & Agent Sandboxing (OpenAI vs. Netflix)
- **Local Developer Host Isolation — OpenAI ([Inside the Codex Sandbox](./08-openai/03-inside-the-codex-sandbox.md)):** Containers/VMs break local host toolchains (e.g., macOS Xcode + iOS Simulator), so OpenAI compiles declarative TOML profiles (`:workspace` keeping `.git`/`.codex`/`.agents` read-only) into **OS-native process-tree sandboxes**: macOS **Seatbelt** (`sandbox-exec`), Linux **`bubblewrap` + `seccomp-bpf` + `no_new_privs`** (bridging `--unshare-net` to the host via **FD passing over a Unix socketpair**), and non-admin Windows **MXC**—paired with `codex-network-proxy` resolving **DNS only after domain rule approval** to block DNS exfiltration.
- **Cloud Multi-Tenant Compute Isolation — Netflix ([Single-Tenant Titus](./10-netflix/02-single-tenant-titus-vm-isolation.md)):** Uses EC2 VM boundaries selectively for noisy/latency-sensitive workloads while packing stateless/tolerant containers densely onto shared VMs (validated via **PSI-gated `havoc` differential benchmarks**).

---

## Pattern 6: Reliability / Resilience / Migrations — Zero-Downtime Cutovers & Production Validation

### Zero-Downtime Data Migration Playbook Comparison

| Company & System | Migration Scope | Cutover / Fencing Mechanism | Rollback & Safety Net |
|---|---|---|---|
| **GitHub** — [MySQL 8.0](./01-github/01-upgrading-to-mysql-8.md) | **1,200+ hosts, 300+ TB, 5.5M QPS** across 50+ clusters | DC-by-DC replica canary -> dual-chain intermediate topology -> **`orchestrator`** graceful primary promotion + 5.7 blacklist | **24h 8.0 -> 5.7 backward replication** (pinning `utf8_unicode_ci` & suppressing 8.0 SQL roles) |
| **Stripe** — [DocDB Migrations](./04-stripe/01-docdb-zero-downtime-data-migrations.md) | **1.5 PB** migrated, **~75%** shard consolidation at **99.999%** uptime | B-tree-sorted bulk load (**10x faster**) + Kafka/S3 CDC catch-up + **`<2s` Go proxy version-token fencing** | Dual-direction CDC + monotonic version tokens reject split-brain stale writes |
| **Uber** — [750 PB Cloudlake](./07-uber/01-migrating-750pb-datalake-to-cloud.md) | **750 PB & 1.5M cores** across 7 zones over 3 years | **MILP-optimized `HiveSync`** + Federated Hive Metastore + **single-write-primary** batch cutovers + **`hdfs://` runtime shims** | **~99%** of pipelines moved with zero owner code changes; dual-read/single-write reversibility |
| **LinkedIn** — [Xinfra Epochs](./02-linkedin/01-northguard-and-xinfra-log-storage.md) | Thousands of topics (trillions of records/day) Kafka -> Northguard | Logical topic **epochs** in `Xinfra-metadata-service` | Producer-first **dual-write** epoch transition before consumer cutover |
| **Meta** — [XStream Streaming](./05-meta/03-batch-to-streaming-migration-methodology.md) | Hundreds of ads-ranking pipelines (ZippyDB -> local RocksDB) | 3-phase **`Shadow -> Reverse Shadow -> Cleanup`** + event-time boundaries | Automated statistical checks with **`"No Verdict"`** + backup-driven backfill rollback |

### Testing With Real Production Reality (vs. Synthetic Benchmarks)
- **Stripe ([Database Mirroring](./04-stripe/03-database-mirroring-production-traffic.md)):** Chained snapshot seeding (**4.5x faster**, ~20 TB in ~9h) + stateful Go proxy traffic shadowing (mapping `find`/`getMore` cursor IDs, ordered transaction worker serialization, CDC write tagging) to validate hardware downsizing & WiredTiger cache tuning.
- **Airbnb ([ProxySQL DB Replay](./09-airbnb/02-capturing-replaying-real-database-workloads.md)):** Wire-level binary capture via **ProxySQL + `Log Mover`** sidecar -> offline `Log Processor` (5-min buckets, transaction reassembly, **`last_insert_id` SQL rewriting**) -> thousands of barrier-synchronized workers running `Replay only` (`1x–3x`) or **`Replay and compare`** result diffing.
- **Uber ([Muttloader](./07-uber/03-validating-production-failover-resilience.md)):** Runs **~2,000 live production failover load tests/month** across ~500 services using **PID-controlled Muttley traffic drains**, gated by pre-flight capacity checks, queue-latency aborts, and independent TTL expiration watchdogs—remediating **39** holiday-risk services, catching **75** library regressions, and reclaiming **125,000+ CPU cores**.

---

## Pattern 7: AI Infrastructure / ML Platforms — Serving Engines & Training Fabrics

### The Convergence on Specialized LLM Serving Topologies
1. **Standardizing the Model-to-Engine Seam — Netflix ([Unified Model Serving](./10-netflix/03-inference-model-serving-classical-to-llms.md)):** Deprecated brittle in-process JVM/JNI inference (which hit **89/120 RPS** saturation, **~7.9s p99**, and silent off-heap OOMs) in favor of a **single control plane**, dual-artifact single-identity publishing, and **Open Inference Protocol (KServe V2) + OpenAI API** fronting **NVIDIA Triton** and **vLLM** at **~1M RPS**—discovering that queueing, not the ~2 ms network hop, dominated remote latency.
2. **Co-Engineering GPU-Resident Primitives — Spotify ([TensorRT LLM Recs](./03-spotify/03-generative-recommendation-inference-tensorrt-llm.md)):** Unified separate vLLM (beam search + soft tokens) and SGLang (candidate scoring) stacks into **TensorRT LLM** by moving beam search into the GPU PyTorch sampler with overlap scheduling, adding `image_embeds` for single-soft-token user vector injection, and adding multi-item candidate scoring—cutting Qwen3 1.7B beam-search serving cost by **up to 54%**.
3. **Disaggregating Compute-Bound Prefill from Bandwidth-Bound Decode — Cloudflare ([Infire](./06-cloudflare/02-infire-rust-inference-engine.md)):** Separated **Prefill (`TP4/PP2`)** and **Decode (`TP8/PP1`)** on 8x H200 pools, transferring `fp8_e4m3` KV pages directly GPU-to-GPU over **Mooncake RDMA** (`PUT /prefills/<id>/destination` handshake with SHA-256 token digest), cutting Workers AI **p90 time-per-token ~3x** and beating SGLang 0.5.18 by **~44% prefill / ~14% decode**—before pragmatically **open-sourcing Infire** rather than endlessly chasing fast-moving model architectures (like Kimi K3.1 Pro's jump to 2.8T parameters).
4. **End-to-End AI Bottlenecks Are Storage & Network `pMax`:** Training fabrics fail at `pMax` (slowest of 100k+ GPUs). Meta paired **MetaRoCE** (no-PFC Ethernet RDMA) with **AI Storage Blueprint** (proxy-free `Tectonic BlockClient`, `Owl` RAM cache, `prefetch()`), while Airbnb closed the **online feature freshness gap** with **Chronon** Push Mode + NRT Model Transform (`2 days -> 10–30s`).
