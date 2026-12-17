# System Design Interview Drill Bank

A hands-on interview preparation workbook organized across all **7 distributed systems and infrastructure themes**, featuring **21 realistic senior/staff-level system design prompts** (3 per theme), **rapid-fire flashcards**, and **interview-day mental checklists**—every one anchored directly in the 30 verified company case studies in this repository.

- Navigation: **[Master Index](./README.md)** · **[Cross-Company Patterns](./CROSS_COMPANY_PATTERNS.md)**

---

## How to Run a 45-Minute Self-Drill
1. **Minutes 0–5:** Read only the **Prompt Statement** and **Key Design Requirements & Constraints**. State assumptions and non-functional targets aloud.
2. **Minutes 5–20:** Sketch the high-level architecture (control plane vs. data plane, partitioning, caching, failure isolation) on a whiteboard or scratchpad without peeking.
3. **Minutes 20–35:** Drill into bottlenecks (`pMax`, connection cardinality, hot partitions, rollback safety) and justify rejected alternatives.
4. **Minutes 35–45:** Reveal **Expected Architectural Trade-Offs** and click through the linked **Reference Case Studies** to verify what production engineers actually built and what numbers you can cite.

---

## Theme 1: Storage

### Prompt 1.1 — Hypergrowth Global Online User & Metadata Storage (>50M RPS, >500 PB)
- **Prompt Statement:** Design an online storage platform serving user state, permissions, and conversation/session metadata for 1B+ weekly users across 40 geographic regions at >70M RPS (>90% reads), supporting rapid product iteration without allowing bad queries or noisy tenants to take down the database.
- **Key Design Requirements & Constraints:**
  - Read p50 ~10 ms globally; strict tenant/feature isolation without fragmenting capacity into thousands of brittle micro-clusters.
  - Safe deployment of routing, ACLs, and encryption changes without waiting days for dozens of product teams to redeploy client libraries.
  - Escape hatch for complex secondary queries without overloading the primary OLTP store.
- **Expected Architectural Trade-Offs:**
  - Pull logic out of embedded client libraries into a **centralized storage proxy service** (`habitat-service`) with a deliberately constrained **TAO-style object/edge API** (banning arbitrary online SQL joins; using **CDC -> analytical store** as the escape hatch).
  - Avoid **single-tenant containers per feature** (destroys statistical multiplexing on `10K -> 1M RU/s` launches) *and* naive shared containers (noisy neighbors, weak partitions on storage splits); instead combine shared containers with **hot-key throttling, QoS request tiering, and RU-driven partition splits**.
  - Accept proxy hop overhead (mitigate via Rust rewrite for 6x CPU / 15x RAM efficiency over Python `asyncio`, plus FIFO pooling / Envoy HTTP/2 fan-in).
- **Reference Case Studies:**
  - [OpenAI: Scaling Online Storage (Part I)](./08-openai/01-scaling-online-storage-one-billion-users-part-1.md) (>70M total RPS, >20M Python peak, Rust 6x CPU / 15x RAM)
  - [OpenAI: Scaling Online Storage (Part II)](./08-openai/02-scaling-online-storage-one-billion-users-part-2.md) (Phase III Cosmos DB multi-tenancy, 40-region auth, 10 ms p50)
  - [Stripe: DocDB Zero-Downtime Migrations](./04-stripe/01-docdb-zero-downtime-data-migrations.md) (version-token fencing, 99.999% uptime)

### Prompt 1.2 — Unified Hot + Cold Storage Without Dual-Write Streaming Pipelines
- **Prompt Statement:** Design a multi-petabyte time-series or user-history query service that serves recent data in low milliseconds and multi-year historical point/range lookups in <500 ms p99—without paying twice to duplicate data into an expensive OLTP KV store or operate a secondary Kafka/Flink Parquet pipeline.
- **Key Design Requirements & Constraints:**
  - >15 PB historical data; thousands of cold reads/sec; single unified client query API.
  - Must drastically shrink attached SSD/EBS utilization on hot nodes while keeping cold reads isolated from hot write SLAs.
- **Expected Architectural Trade-Offs:**
  - Enforce strict **immutability** past the time-slice or partition boundary (or write-once data-lake Parquet files).
  - Either reuse native disaster-recovery S3 backups with non-overlapping token compaction (**`ROCS` + pluggable `BackupMemtable`** downloading only `Index.db`/`Filter.db` locally and issuing ranged S3 `Data.db` reads) OR build an **out-of-band external multimap index + ZSTD frame resets** directly over GCS/S3 Parquet (`RAP`).
  - Trade higher decompression CPU and occasional cold-cluster isolation (separate storage-light cluster for S3 reads) in exchange for deleting entire dual-ingestion ETL stacks.
- **Reference Case Studies:**
  - [Netflix: TimeSeries Tiered Storage (Cassandra S3)](./10-netflix/01-timeseries-tiered-storage-cassandra-s3.md) (>15 PB, EBS 80% -> 7%, p99 <500 ms)
  - [Spotify: Indexing the Data Lake for Online Point Queries (RAP)](./03-spotify/01-indexing-data-lake-online-point-queries.md) (O(1) external index, ZSTD frame resets, covering/hoisted values)

### Prompt 1.3 — Next-Generation Multi-Tenant Distributed Log Storage (Replacing Classic Partition-Bound Kafka)
- **Prompt Statement:** Design a multi-tenant Pub/Sub log storage system sustaining >30 trillion records/day (17+ PB/day) across hundreds of thousands of topics where adding new brokers rebalances load automatically, metadata scales horizontally without a single controller bottleneck, and existing clients can migrate with zero downtime.
- **Key Design Requirements & Constraints:**
  - Strong durability (`fsync` on replicas before Ack) without OS page-cache pollution from lagging consumers.
  - Zero stop-the-world resharding and shuffle-free keyspace joins across topics.
- **Expected Architectural Trade-Offs:**
  - Separate logical topic identity from physical clusters via an **epoch-based virtualization layer** (`Xinfra`) for producer-first dual-write migrations.
  - Replace coarse-grained partition replication with **log-striped immutable 1 GB / 1h segments** for organic broker self-balancing, **buddy keyspace ranges** for localized splits, **128+ Raft metadata vnodes (DS-RSM) + SWIM gossip**, and **Direct I/O + WAL + RocksDB sparse index** (`fps store`).
  - Accept the operational footprint of the virtualization metadata plane and higher synchronous `fsync` write cost over lazy page-cache flushes.
- **Reference Case Studies:**
  - [LinkedIn: Northguard and Xinfra](./02-linkedin/01-northguard-and-xinfra-log-storage.md) (128+ Raft DS-RSM, 1 GB segments, Direct I/O `fsync`, Xinfra epochs)
  - [Meta: AI Storage Blueprint](./05-meta/02-ai-storage-blueprint-at-scale.md) ($O(1)$ ZippyDB flat metadata + proxy-free `BlockClient`)

---

## Theme 2: Caching

### Prompt 2.1 — Fleetwide In-Memory Cache Layout Optimization (>250 Billion Entries)
- **Prompt Statement:** Your global edge service holds >250 billion immutable/TTL-bounded entries in RAM (where 1 wasted byte per entry costs >250 GB fleetwide). How do you halve memory consumption and improve lookup/insert throughput without changing hardware or relaxing record-level filtering (like DNSSEC `DO` flags)?
- **Key Design Requirements & Constraints:**
  - Mixed entry sizes (e.g., 80%+ small 4–16 byte records alongside rare 130+ byte variants); high insert and lookup churn.
  - Must avoid full-packet wire caching if metadata flags require per-record filtering.
- **Expected Architectural Trade-Offs:**
  - Replace growable `Vec<T>` / `String` with fixed **`Box<[T]>` / `Box<str>`** (eliminating 8-byte capacity + spare heap tail).
  - Collapse multiple slice headers into **one contiguous buffer indexed by `u16` offsets + bitflags**, **elide redundant fields** reconstructible from `CacheKey` (`Option<Box<Name>>`), and replace bloated Rust/sum-type enums (`144 B` max variant) with a **single wire-encoded `Box<[u8]>`** populated via a **reusable scratchspace buffer** (eliminating `jemalloc` bin-rounding waste and pointer-chasing cache misses).
  - Accept serialization/deserialization logic for the subset of compressed/complex records in exchange for -56% RAM and faster CPU-cache locality.
- **Reference Case Studies:**
  - [Cloudflare: 1.1.1.1 DNS Cache Memory Optimization](./06-cloudflare/01-1111-dns-cache-memory-optimization.md) (953 B -> 420 B, ~100 TB freed, +43% inserts, -19% lookup latency)

### Prompt 2.2 — Multi-Region Read-Through Cache With Bounded Staleness & Zero Dual-Write Races
- **Prompt Statement:** Design a caching architecture that cuts cross-region read p50 latency from ~120 ms to ~10 ms for a globally distributed 500+ PB database (>90% reads), while avoiding the hit-rate collapse of short TTLs and the permanent stale-cache bugs of application-side write invalidations.
- **Key Design Requirements & Constraints:**
  - Must support 40 serving regions, survive partial write failures and async cross-region replication races, and keep invalidation workers from saturating primary OLTP reads.
- **Expected Architectural Trade-Offs:**
  - Combine **selective global replication** for tiny ultra-hot metadata (e.g., auth across 40 regions), **regional lookaside Valkey caches**, and **authoritative CDC-driven invalidation** reading the database change feed (low-priority reads against secondary replicas + batched checkpoints + DLQs to prevent head-of-line blocking).
  - Reject application-side dual invalidations (race with async replication) and pure TTL caching (staleness vs. hit rate dilemma).
  - Accept seconds of eventual-consistency window across regions plus CDC worker operational complexity.
- **Reference Case Studies:**
  - [OpenAI: Scaling Online Storage (Part II)](./08-openai/02-scaling-online-storage-one-billion-users-part-2.md) (120 ms -> 10 ms p50, CDC-invalidated Valkey, 40-region auth)
  - [Meta: AI Storage Blueprint](./05-meta/02-ai-storage-blueprint-at-scale.md) (L1 `Owl` peer GPU RAM ~80% hit + Read-Plan cache 1–2 ms + `prefetch()`)

### Prompt 2.3 — High-Throughput Distributed API Rate Limiter Across Multiple Datacenters
- **Prompt Statement:** Design a distributed API rate limiter supporting 5,000-request sliding/fixed windows, conditional `304 Not Modified` exemptions, and consistent `X-RateLimit-Remaining` headers across a multi-DC API fleet without overloading a single Redis primary or returning false `429` rejections.
- **Key Design Requirements & Constraints:**
  - Must handle transient shard unavailability safely (fail-open vs. fail-closed decision) and avoid clock/expiration skew between primary and read replicas.
- **Expected Architectural Trade-Offs:**
  - **Client-side consistent sharding** across dedicated Redis clusters (1 primary + read replicas) with **atomic Lua scripts**.
  - Solve replica-TTL expiration drift (where replicas lag on passive `EXPIRE` eviction while the app clock advances, causing `Remaining: 5000` header wobble and false second-call rejections) by storing **explicit `:exp` timestamps inside the Redis value** and checking expiration atomically inside Lua as the single source of truth.
  - Trade strict cross-DC global counters (expensive coordination) for regional/sharded Redis with short connection timeouts and fail-open behavior on transient Redis errors.
- **Reference Case Studies:**
  - [GitHub: Sharded, Replicated Redis Rate Limiter](./01-github/02-sharded-replicated-redis-rate-limiter.md) (dedicated sharded Redis, atomic Lua `:exp` single source of truth)

---

## Theme 3: Streaming / Event Pipelines

### Prompt 3.1 — Derived-Data AI Serving Store Sustaining >200M Writes/Sec & Strict Read SLAs
- **Prompt Statement:** Design a derived-data storage and ingestion pipeline powering 2,500+ online ML/recommendation datasets at >175M reads/sec and >230M writes/sec (<10-minute end-to-end write SLA), handling both massive daily batch backfills and continuous streaming CDC updates without read tail-latency spikes.
- **Key Design Requirements & Constraints:**
  - Large feature/embedding values cause LSM compaction write amplification; bulk loads cannot stall online read threads.
  - Multi-region active-active replication must keep up with high-throughput writes.
- **Expected Architectural Trade-Offs:**
  - Separate large values from LSM keys via RocksDB **`BlobDB`** (>50% disk write cut), bypass memtable/WAL during batch pushes using **`SSTFileWriter`** direct SSTable generation, accelerate serialization with code-generated **Fast-Avro**, and scale active-active **parallel Data Center Replication (DCR)**.
  - Protect online reads using **4-tier priority thread pools** and **read-SLA-first adaptive write throttling** (slowing `future`-version ingestion whenever live read p99 degrades).
- **Reference Case Studies:**
  - [LinkedIn: Evolution of the Venice Ingestion Pipeline](./02-linkedin/02-venice-ingestion-pipeline-evolution.md) (>175M reads/s, >230M writes/s, `BlobDB`, `SSTFileWriter`, Fast-Avro)

### Prompt 3.2 — Zero-Corruption Migration of Stateful Batch Pipelines to Real-Time Streaming
- **Prompt Statement:** Design a reusable migration methodology and validation control plane to move hundreds of stateful ads-ranking or billing pipelines from slow batch/remote KV state to local RocksDB streaming state—with zero silent data corruption and safe rollback over multi-week warmup windows.
- **Key Design Requirements & Constraints:**
  - Stateful operators require 1-week to 1-month history warmup; silent value drift is far worse than a service crash.
  - Batch vs. streaming timestamps may legitimately differ near processing boundaries.
- **Expected Architectural Trade-Offs:**
  - Enforce a declarative 3-phase lifecycle: **`Shadow` (read old, warm & verify new) -> `Reverse Shadow` (serve new, keep old warm for instant rollback) -> `Cleanup`**.
  - Align cutovers on **event-time boundaries** (not processing time) so late data doesn't corrupt comparisons; apply automated statistical validation gates with an explicit **`"No Verdict"`** outcome on noisy samples and **cloud-backup-driven backfill rollbacks** to avoid cold-starting weeks of state.
- **Reference Case Studies:**
  - [Meta: From Batch to Streaming (XStream)](./05-meta/03-batch-to-streaming-migration-methodology.md) (`Shadow -> Reverse Shadow -> Cleanup`, `"No Verdict"`, 99.8%–100% agreement)
  - [Spotify: ML Podcast Previews on Google Dataflow](./03-spotify/02-ml-podcast-previews-google-dataflow.md) (streaming Beam/Klio + GPU fusion breaks, 111.7m -> 3.7m)

### Prompt 3.3 — Real-Time Sequence Feature Store Closing the Training/Serving Staleness Gap
- **Prompt Statement:** Your recommendation model currently consumes user interaction sequences refreshed via daily batch jobs (~2-day staleness), missing a user's live clicks within the active session. Design a real-time feature and embedding update pipeline that drops staleness to <30 seconds while avoiding running heavy Transformer inference on the synchronous search path.
- **Key Design Requirements & Constraints:**
  - Strict training-serving parity (zero offline/online skew); search latency budget cannot afford synchronous sequence Transformer encoding on every query.
- **Expected Architectural Trade-Offs:**
  - Use **Push Mode** streaming (e.g., Kafka -> Flink/Chronon) to maintain sliding user interaction windows in an online KV store, paired with an **asynchronous Near-Real-Time (NRT) Model Transform** (async JourneyFormer / Transformer sequence-encoder inference) triggered off-critical-path on new events to write updated dense sequence embeddings back into the KV cache.
  - Search serving remains a single O(1) KV lookup; accept 10–30s eventual freshness and async GPU/CPU transform sizing rather than blocking live search queries.
- **Reference Case Studies:**
  - [Airbnb: Realtime Sequence Recommender with Chronon](./09-airbnb/03-realtime-sequence-recommender-chronon.md) (staleness ~2 days -> 10–30s, +1.67% NDCG, ~0.33% uncancelled bookings)
  - [Spotify: ML Podcast Previews on Google Dataflow](./03-spotify/02-ml-podcast-previews-google-dataflow.md) (explicit fusion breaks separating CPU I/O from T4 GPU stages)

---

## Theme 4: Networking / Edge / Service Mesh

### Prompt 4.1 — Stateless L4 Load Balancer at 10G+ Line Rate With Graceful Proxy Drains
- **Prompt Statement:** Design a bare-metal Layer 4 load-balancing tier scaling a single public VIP across a fleet of L7 proxies (`haproxy`/`nginx`) at 10G+ NIC line rate—without dropping active long-lived TCP/Git connections when proxies are added, drained, or fail, and without duplicating per-connection flow tables on the L4 directors.
- **Key Design Requirements & Constraints:**
  - Commodity NICs/switches; pure router ECMP drops ~1/N flows on membership change; `IPIP` + IP Options hits router software slow paths.
- **Expected Architectural Trade-Offs:**
  - Run **DPDK userland + SR-IOV flow bifurcation** on directors (keeping host SSH/control on kernel PF and VIP traffic on DPDK VF).
  - Replace per-flow director state with a tiny **Rendezvous-hashed 65k-row `(Primary, Secondary)` forwarding table** (~512 KB), **GUE UDP encapsulation** (hiding hop lists in GUE private data while hashing outer UDP source ports for ECMP/NIC RSS), **Direct Server Return (DSR)**, and a **backend Netfilter "second-chance" module** that forwards unknown non-`SYN` packets to `Secondary`—making each proxy's own Linux TCP stack the single source of truth.
  - Accept the constraint of draining at most one proxy per pool at a time in a 2-hop table and maintaining custom Netfilter/`fou` kernel support on proxies.
- **Reference Case Studies:**
  - [GitHub: GLB Director Load Balancer](./01-github/03-glb-director-load-balancer.md) (512 KB Rendezvous table, DPDK+SR-IOV, GUE second-chance + DSR)

### Prompt 4.2 — Custom High-Performance Service Mesh Data Plane for 99.9995% Reliability
- **Prompt Statement:** Your service mesh runs thousands of services at millions of internal RPS, but off-the-shelf worker-per-core sidecar proxies (Envoy) are causing `Clients × Cores × Servers` connection explosions on central telemetry/DB services, burning CPU on xDS churn, and risking outages from opaque third-party C++ dependency upgrades. How do you redesign the data plane?
- **Key Design Requirements & Constraints:**
  - Must reduce fleet connection cardinality by an order of magnitude, cut proxy CPU/latency, and enable custom backend-aware load balancing (e.g., for single-threaded Ruby workers).
- **Expected Architectural Trade-Offs:**
  - Decide **build vs. buy** based on reliability budget: at 99.9995% SLOs, replace Envoy with a purpose-built **Go data-plane proxy (`mesh-proxy`)** using **1 read + 1 write goroutine per shared multiplexed HTTP/2 host connection** (collapsing connections from `Clients × Cores × Servers` to `Clients × Servers`) and **direct service-registry subscription** (eliminating xDS bloat).
  - Trade Envoy's share-nothing lockless model and OSS community maintenance for shared-goroutine synchronization engineering and owning HTTP/1.1 & HTTP/2 protocol patches directly.
- **Reference Case Studies:**
  - [Stripe: Building a High-Performance Data Plane Proxy](./04-stripe/02-building-high-performance-data-plane-proxy.md) (`mesh-proxy` in Go, ~50% lower CPU & latency, +15–20% Ruby headroom)
  - [OpenAI: Habitat Part I](./08-openai/01-scaling-online-storage-one-billion-users-part-1.md) (contrast: using `habitat-envoy` for HTTP/1->HTTP/2 fan-in & fixing `aiohttp` LIFO pooling)

### Prompt 4.3 — Lossy-Ethernet RDMA Transport for 100,000+ GPU AI Training Clusters
- **Prompt Statement:** Standard RoCEv2 requires lossless Ethernet (PFC pause frames) and strict in-order delivery—causing pause storms, single-path QP pinning, and NIC memory bloat at 100,000+ GPU scale. Design an RDMA transport that runs cleanly over commodity lossy Ethernet switches while maintaining collective throughput under packet loss and incast.
- **Key Design Requirements & Constraints:**
  - Commodity Ethernet switches supporting only standard ECMP and ECN (no proprietary InfiniBand, no packet trimming, no switch-side spraying).
  - Zero reorder-buffer SRAM bloat on NICs; fast convergence (1–2 RTTs) during storage/KV-cache/all-to-all incast.
- **Expected Architectural Trade-Offs:**
  - Push transport intelligence to the NIC/endpoints: embed destination memory placement in every packet for **native out-of-order DMA** (no reorder buffer), spray packets per-packet across **multiple UDP source ports** (ECMP entropy), track per-path loss unambiguously with **256-bit SACK bitvectors**, and combine **sender ECN-AIMD with receiver fair-share rate hints** inside ACKs.
  - Multiplex ordered logical streams over a **unified multi-path connection** to prevent linear QP state growth; accept higher programmable-NIC complexity and per-packet placement header overhead.
- **Reference Case Studies:**
  - [Meta: MetaRoCE RDMA Transport](./05-meta/01-metaroce-rdma-transport-ai-ethernet.md) (no PFC, out-of-order placement, 256-bit SACK, ~86% throughput at 1% loss)
  - [Cloudflare: QUIC Death Spiral Fix](./06-cloudflare/03-quic-death-spiral-congestion-control-fix.md) (debugging subtle transport state bugs: `cwnd` min-drain idle misclassification)

---

## Theme 5: Compute / Scheduling / Orchestration

### Prompt 5.1 — Safe Orchestration of Latency-Sensitive Stateful Systems on Kubernetes
- **Prompt Statement:** Migrate mission-critical stateful systems (Kafka, ZooKeeper, distributed DBs using local disks) onto Kubernetes across 20 datacenter maintenance zones—preventing per-team custom K8s operator sprawl and eliminating race conditions between automated host OS maintenance and application deployments.
- **Key Design Requirements & Constraints:**
  - Must preserve local PVCs across host OS reimages, enforce application-specific shard/quorum health before draining any node, and coordinate maintenance locks globally.
- **Expected Architectural Trade-Offs:**
  - Invert the 1-operator-per-app pattern: deploy **one shared platform operator** (managing generic K8s pod, PVC-preserving reimage, replacement-first swap, and zone-maintenance state machines) that delegates domain-specific shard/quorum safety checks over **gRPC to lightweight per-app Application Cluster Managers (ACMs)**.
  - Accept gRPC contract governance between platform and app teams in exchange for eliminating duplicated K8s boilerplate and deploy-vs-maintenance split-brain races.
- **Reference Case Studies:**
  - [LinkedIn: Stateful Workload Operator on Kubernetes](./02-linkedin/03-stateful-workload-operator-kubernetes.md) (1 shared 5-CRD operator + gRPC ACMs across 20 maintenance zones)
  - [Netflix: Single-Tenant Titus VM Isolation](./10-netflix/02-single-tenant-titus-vm-isolation.md) (selective dedicated EC2 scheduling inside K8s API for Flink noisy-neighbor elimination)

### Prompt 5.2 — Load-Aware Stateful Shard Placement & Rebalancing Platform
- **Prompt Statement:** Your sharded stateful service (e.g., workflow matching engine at billions of requests/day) relies on Ringpop/consistent hashing, which balances shard *counts* evenly but leaves the hottest host at 2.3x average CPU due to skewed shard traffic. Design a general-purpose stateful shard orchestration platform.
- **Key Design Requirements & Constraints:**
  - Sub-second routing on the hot data path (cannot proxy every RPC through the shard controller); safe zero-drop shard handoffs during scaling and node loss.
- **Expected Architectural Trade-Offs:**
  - Decouple a centralized **Go/gRPC/etcd control plane (`Shard Manager`)** from the data path: workers report real application load metrics (`CPU`, `RPS`, `memory`), an optimization solver computes balanced shard placements, and **Spectator** libraries inside callers cache the shard map locally for direct zero-hop RPC routing.
  - Trade the simplicity of stateless consistent hashing for operating an `etcd`-backed control plane and handling brief shard ownership handoff protocols.
- **Reference Case Studies:**
  - [Uber: Introducing Shard Manager](./07-uber/02-shard-manager-stateful-orchestration.md) (-38% hottest-host CPU, skew 2.3x -> 1.4x, ~40% fewer Cadence hosts)
  - [Netflix: Single-Tenant Titus](./10-netflix/02-single-tenant-titus-vm-isolation.md) (PSI-gated `havoc` differential packing benchmarks)

### Prompt 5.3 — Cross-Platform OS-Native Sandbox for Local Autonomous Coding Agents
- **Prompt Statement:** Design a local execution sandbox for an autonomous AI coding agent that runs compilers, tests, and package managers on macOS, Linux, and Windows developer laptops—without breaking native host toolchains (like Xcode/iOS Simulator), requiring Windows admin rights, or allowing prompt-injected commands to exfiltrate secrets via DNS.
- **Key Design Requirements & Constraints:**
  - Full child-process-tree inheritance; protect `.git`, `.codex`, `.vscode` from tampering; enterprise centrally enforced permission ceilings (`requirements.toml`).
- **Expected Architectural Trade-Offs:**
  - Reject Docker/VMs (break native host toolchains like Xcode Simulator) and legacy Windows admin/ACL mutation; compile declarative TOML `:workspace` profiles behind a unified `spawn_command_under_sandbox` API into **macOS Seatbelt (SBPL)**, **Linux `bubblewrap` + `seccomp-bpf` + `no_new_privs`**, and **non-admin Windows MXC**.
  - Isolate Linux networking (`--unshare-net`) while bridging to a host **`codex-network-proxy`** (HTTP/SOCKS5) via **SCM_RIGHTS FD passing over a Unix socketpair**, and enforce **post-authorization DNS resolution** so blocked domains never leak data in DNS lookups.
  - Acknowledge residual risks (broad system SDK reads, poisoned git-ignored `node_modules` executed later by an unsandboxed IDE) mitigated by model alignment + approval gates.
- **Reference Case Studies:**
  - [OpenAI: Inside the Codex Sandbox](./08-openai/03-inside-the-codex-sandbox.md) (Seatbelt, `bwrap`+`seccomp`+FD bridge, Windows MXC, `codex-network-proxy`)

---

## Theme 6: Reliability / Resilience / Migrations

### Prompt 6.1 — Zero-Downtime Petabyte Database Consolidation & Major Engine Upgrade
- **Prompt Statement:** Design a zero-downtime migration strategy to both (a) upgrade 1,200+ MySQL hosts (300+ TB, 5.5M QPS) from 5.7 to 8.0 with a verified rollback path, and (b) consolidate 2,000+ document database shards (migrating 1.5 PB) under a 99.999% uptime SLO.
- **Key Design Requirements & Constraints:**
  - Cannot take primary write downtime; CI cannot catch 100% of production query shapes or hardware regressions; split-brain writes during shard cutover are unacceptable.
- **Expected Architectural Trade-Offs:**
  - For **major version upgrades**: canary replicas DC-by-DC -> form a **dual-chain intermediate topology** -> promote 8.0 candidate via `orchestrator` + blacklist 5.7 from auto-failover -> maintain a **24-hour backward-replication rollback bridge** (pinning compatible charset `utf8_unicode_ci` and suppressing incompatible 8.0 SQL roles until soak completes).
  - For **shard splits/consolidation**: stream **B-tree-sorted bulk loads** (10x faster than random inserts), catch up via **CDC (Kafka/S3)**, and execute **<2s cutovers gated by monotonic version-token fencing** in the Go database proxy.
- **Reference Case Studies:**
  - [GitHub: Upgrading GitHub.com to MySQL 8.0](./01-github/01-upgrading-to-mysql-8.md) (1,200+ hosts, `orchestrator`, 24h backward-replication bridge)
  - [Stripe: DocDB Zero-Downtime Data Migrations](./04-stripe/01-docdb-zero-downtime-data-migrations.md) (1.5 PB migrated, ~75% shard consolidation, <2s version-token fencing)
  - [Uber: 750 PB Cloudlake Migration](./07-uber/01-migrating-750pb-datalake-to-cloud.md) (MILP-planned `HiveSync` + `hdfs://` shims, ~99% zero-code moves)

### Prompt 6.2 — Production Database Workload Capture, Shadowing & Result-Diff Replay
- **Prompt Statement:** Synthetic tools like `sysbench` miss skewed joins, lock contention, and data-dependent query plans. Design a zero-app-change platform to capture real production database traffic and replay/mirror it against candidate engines (e.g., MySQL 8.0 or downsized WiredTiger shards) to validate correctness and tail latency safely.
- **Key Design Requirements & Constraints:**
  - Zero application code changes across polyglot services; must preserve transaction boundaries, cursor state (`find`/`getMore`), and `last_insert_id` auto-increment dependencies; strict PII governance.
- **Expected Architectural Trade-Offs:**
  - **Offline Replay approach (Airbnb):** Capture binary wire logs at **ProxySQL + `Log Mover`** sidecar -> offline `Log Processor` demultiplexes clusters, reassembles transactions, **rewrites `INSERT`s with captured `last_insert_id`**, and buckets into 5-minute files -> thousands of barrier-synchronized workers run `Replay only` (`1x–3x`) or `Replay and compare` inside prod-equivalent environments.
  - **Live Proxy Mirroring approach (Stripe):** Use **chained snapshot seeding** (4.5x faster, ~20 TB in ~9h) + **stateful Go proxy shadowing** translating live `find`/`getMore` cursor IDs and serializing dependent transactions onto isolated mirror shards.
- **Reference Case Studies:**
  - [Airbnb: Capturing & Replaying Real DB Workloads](./09-airbnb/02-capturing-replaying-real-database-workloads.md) (`ProxySQL`, `last_insert_id` rewrite, `Replay and compare`)
  - [Stripe: Database Mirroring](./04-stripe/03-database-mirroring-production-traffic.md) (chained snapshot seeding, stateful cursor/tx proxy shadowing)

### Prompt 6.3 — Automated Live-Production Failover Testing & Resilient Dynamic Configuration
- **Prompt Statement:** How do you continuously prove in *live production* that every microservice can survive a full zone/region failover without over-provisioning 2x idle capacity—while also ensuring dynamic configuration updates reach tens of thousands of polyglot pods reliably even if the central config service crashes?
- **Key Design Requirements & Constraints:**
  - Live failover drills must never cause an actual outage; config delivery must avoid language-SDK sprawl and survive cold-start storms.
- **Expected Architectural Trade-Offs:**
  - **Continuous Live Failover (`Muttloader`):** Run automated **PID-controlled traffic drains** (`~2,000 tests/month`) guarded by pre-flight eligibility checks, **leading-indicator queue-latency abort signals** (aborting before user errors spike), and independent **TTL expiration watchdogs**—reclaiming conservative autoscaler buffers (`125,000+` cores).
  - **Dynamic Config Sidecar (`sitar-agent`):** Replace 5-language SDKs and fragile stateful push streams with a uniform **sidecar + S3 snapshot preloading + 10s-cached pull model + SQLite WAL** (preferring operational simplicity over RocksDB).
- **Reference Case Studies:**
  - [Uber: Validating Production Failover Resilience](./07-uber/03-validating-production-failover-resilience.md) (`Muttloader`, ~2,000 tests/mo, 125k+ cores reclaimed)
  - [Airbnb: Sitar-Agent Config Sidecar](./09-airbnb/01-sitar-agent-dynamic-configuration-sidecar.md) (Java sidecar, S3 preloading, SQLite WAL, 10s pull)

---

## Theme 7: AI Infrastructure / ML Platforms

### Prompt 7.1 — Disaggregated LLM Prefill/Decode Serving Engine Over RDMA
- **Prompt Statement:** Serving long-context Mixture-of-Experts / MLA LLMs (8k–256k context) on shared GPU pools causes bursty compute-bound prefills to stall memory-bandwidth-bound decode token streams. Design a disaggregated LLM inference architecture and explain when you should build vs. adopt an open-source engine.
- **Key Design Requirements & Constraints:**
  - Must transfer 4.5 GB–144 GB KV caches rapidly between prefill and decode pools without CPU DRAM staging; must keep GPU utilization high across heterogeneous parallelism (`TP4/PP2` vs. `TP8/PP1`).
- **Expected Architectural Trade-Offs:**
  - Split into **`infire-server-router`**, **Prefill pool (`TP4/PP2`, compute-bound)**, and **Decode pool (`TP8/PP1`, bandwidth-bound)**; pre-register GPU KV pages (`fp8_e4m3`) and coordinate via `PUT /prefills/<id>/destination` (SHA-256 prompt-token digest + layout metadata + RDMA addresses) so **Mooncake RDMA** transfers KV caches GPU-to-GPU with zero CPU staging.
  - Recognize the **strategic build-vs-adopt lesson**: custom Rust engines can win benchmarks (~44% prefill / ~14% decode over SGLang, ~3x p90 improvement in Workers AI), *but* rapid frontier model churn (new MoE/attention dtypes) makes maintaining a proprietary engine expensive—justifying open-sourcing and converging on community ecosystems when differentiation lies at the platform layer.
- **Reference Case Studies:**
  - [Cloudflare: Open-Sourcing Infire](./06-cloudflare/02-infire-rust-inference-engine.md) (disaggregated `TP4/PP2` vs. `TP8/PP1`, Mooncake RDMA, build-vs-adopt lesson)
  - [Spotify: Generative Recommendation Inference with TensorRT LLM](./03-spotify/03-generative-recommendation-inference-tensorrt-llm.md) (in-GPU beam search, `image_embeds` soft tokens, -54% beam-search cost)

### Prompt 7.2 — Unified Multi-Paradigm ML Serving Platform (Classical ML -> DNNs -> LLMs at ~1M RPS)
- **Prompt Statement:** Your ML platform started by running XGBoost and PyTorch models in-process inside Java/JVM microservice pods via JNI, which now causes silent off-heap native OOM kills, blocks GPU usage, and caps heavy batch throughput. Design a unified inference platform supporting classical GBDTs, deep neural networks, and LLMs at ~1M RPS.
- **Key Design Requirements & Constraints:**
  - Preserve existing model workflow DSL contracts; eliminate duplicate control planes and custom proto re-serialization; support remote GPU clusters, co-located sidecars, or embedded modes via config.
- **Expected Architectural Trade-Offs:**
  - Deprecate JNI; enforce a clean **3-contract seam** (`Feature->Score`, `Tensor->Tensor`, `OpenAI API`) behind **Open Inference Protocol (KServe V2)** over gRPC and **OpenAI API** fronting pluggable **NVIDIA Triton** and **vLLM** engines.
  - Build a **single unified control plane** using **dual-artifact single-identity publishing** (workflow + engine-ready inference artifact version-locked), service-mesh routing, and 3 safety gates (offline joint check -> shadow canary -> gated rollout). Prove via benchmarking that **queueing—not the ~2 ms network hop**—dominates remote inference tail latency.
- **Reference Case Studies:**
  - [Netflix: Inference in Model Serving (Classical ML to LLMs)](./10-netflix/03-inference-model-serving-classical-to-llms.md) (~1M RPS, deprecating JNI, KServe V2, Triton + vLLM)
  - [Spotify: Generative Recommendation Inference with TensorRT LLM](./03-spotify/03-generative-recommendation-inference-tensorrt-llm.md) (unifying vLLM + SGLang into TensorRT LLM)

### Prompt 7.3 — Exabyte AI Training Storage Blueprint Preventing `pMax` GPU Starvation
- **Prompt Statement:** You operate clusters of 100,000+ GPUs running synchronous `all-reduce` training jobs across multiple regions. Multi-hop object metadata lookups, dataplane API proxies, slow storage laggards (`pMax`), and multi-hour manual dataset snapshot copies leave expensive GPUs idle. Re-architect the AI storage stack.
- **Key Design Requirements & Constraints:**
  - Severe datacenter power constraints (every kW spent on storage proxies steals power from GPUs); researchers must start training in any region in minutes rather than hours.
- **Expected Architectural Trade-Offs:**
  - Collapse multi-layer metadata into **$O(1)$ flat KV lookups (`ZippyDB`)** + distributed Read-Plan cache (**1–2 ms**), **delete the dataplane proxy** by embedding `Tectonic BlockClient` into a fat client SDK (`getReadPlan`), and pool spare GPU-host RAM via **peer-to-peer `Owl` caching (~80% hit rate)** plus **hedged reads + dynamic concurrency control** to crush `pMax` tail stalls.
  - Treat global HDD BLOB storage as planet-scale truth and hydrate WORM datasets on demand across **L1 (RAM) / L2 (NVMe) / L3 (regional flash)** using an explicit **`prefetch()`** API—cutting job start time from hours to minutes while keeping manual snapshot pre-staging for multi-month mega-runs.
- **Reference Case Studies:**
  - [Meta: AI Storage Blueprint at Scale](./05-meta/02-ai-storage-blueprint-at-scale.md) ($O(1)$ ZippyDB, proxy-free `BlockClient`, `Owl` ~80% hit, L1/L2/L3 + `prefetch()`)
  - [Meta: MetaRoCE RDMA Transport](./05-meta/01-metaroce-rdma-transport-ai-ethernet.md) (paired network fabric eliminating `pMax` collective stalls)

---

## Rapid-Fire Flashcards (High-Yield Edge Cases & Failure Modes)

1. **Q:** *Why did OpenAI's Python `aiohttp` connection pool suffer metastable overload under traffic bursts, and what 1-word policy change fixed it?*
   **A:** `aiohttp`'s `TCPConnector` defaulted to **LIFO** reuse—meaning overloaded slow pods returned connections *last* and immediately received the *next* requests in an accelerating death spiral. Switching to **FIFO** pooling (and Envoy HTTP/2 multiplexing) fixed it. ([OpenAI #1](./08-openai/01-scaling-online-storage-one-billion-users-part-1.md))
2. **Q:** *Why did GitHub's Redis rate limiter show `Remaining: 5000` header wobble and false second-call rejections when reading from replicas?*
   **A:** Redis replicas rely on primary-driven passive `EXPIRE` propagation; under replication lag, replicas still held expired keys even after the Ruby app clock passed the reset window. Storing explicit **`:exp` timestamps** inside atomic Lua scripts made application time the single source of truth. ([GitHub #2](./01-github/02-sharded-replicated-redis-rate-limiter.md))
3. **Q:** *How does GitHub's stateless `GLB Director` preserve active TCP flows during proxy drains without storing per-connection flow tables?*
   **A:** It stores a 512 KB Rendezvous-hashed `(Primary, Secondary)` table, wraps packets in **GUE** with both hops, and runs a backend **Netfilter "second-chance" module**: if the new Primary doesn't own a local socket for a non-`SYN` packet, it forwards the GUE packet to `Secondary` (the draining proxy that owns the Linux TCP socket) and replies via DSR. ([GitHub #3](./01-github/03-glb-director-load-balancer.md))
4. **Q:** *Why did Stripe's Envoy sidecars trigger connection-overload incidents on fleetwide services, and how did Go `mesh-proxy` cut connections by `cores×`?*
   **A:** Envoy's worker-per-core threading opens 1 connection per client core per upstream host (`Clients × Cores × Servers`). Go `mesh-proxy` uses 1 read + 1 write goroutine per shared host connection (`Clients × Servers`) and direct service-registry lookups (eliminating xDS churn), halving CPU and latency. ([Stripe #2](./04-stripe/02-building-high-performance-data-plane-proxy.md))
5. **Q:** *What two MySQL 8.0 features broke GitHub's 8.0-to-5.7 backward-replication rollback bridge in staging?*
   **A:** MySQL 8.0's default collation **`utf8mb4_0900_ai_ci`** (unrecognized by 5.7) and **`CREATE ROLE` / SQL role-expansion statements**. GitHub pinned `utf8_unicode_ci` and suppressed role expansion during the 24-hour soak window. ([GitHub #1](./01-github/01-upgrading-to-mysql-8.md))
6. **Q:** *In Airbnb's ProxySQL database replay, why did `Replay and compare` report false divergences on `INSERT` -> `SELECT` sequences, and how was it fixed?*
   **A:** Different `auto_increment` lock modes between MySQL 5.7 and 8.0 generated different IDs. Airbnb's offline `Log Processor` rewrites captured `INSERT`s to explicitly inject the original **`last_insert_id`**. ([Airbnb #2](./09-airbnb/02-capturing-replaying-real-database-workloads.md))
7. **Q:** *How did Stripe solve `find` / `getMore` cursor replay and transaction ordering in live Database Mirroring?*
   **A:** Its stateful Go proxy maintains a per-session map translating production cursor IDs to mirror cursor IDs and routes dependent operations through ordered transaction workers, while tagging writes for CDC verification. ([Stripe #3](./04-stripe/03-database-mirroring-production-traffic.md))
8. **Q:** *What caused Cloudflare's 61%-failing QUIC CUBIC "death spiral" in `quiche`?*
   **A:** When `cwnd` shrank to its 2-packet minimum (`2,700 B`), packets drained completely within one RTT (`bytes_in_flight == 0`), fooling a Linux-ported check into thinking the *application* was idle and resetting `cwnd` repeatedly (999 oscillations in 6.7s). Anchoring idle time to `max(last_ack_time, last_sent_time)` fixed it. ([Cloudflare #3](./06-cloudflare/03-quic-death-spiral-congestion-control-fix.md))
9. **Q:** *How did Cloudflare save ~100 TB of DRAM in 1.1.1.1's `Big Pineapple` DNS cache?*
   **A:** Five Rust layout steps cut per-entry RAM 56% (953 B -> 420 B): `Box<[T]>`/`Box<str>`, single packed list + `u16` offsets + bitflags, eliding redundant `owner` (`Option<Box<Name>>`), replacing 144 B `RecordData` enums with contiguous wire `Box<[u8]>`, and serializing via a reusable scratchspace buffer. ([Cloudflare #1](./06-cloudflare/01-1111-dns-cache-memory-optimization.md))
10. **Q:** *Why did OpenAI hit "weak partitions" in shared Azure Cosmos DB containers, and how did Phase III serverless fix it?*
    **A:** Storage growth split physical partitions in half while keeping total container RU/s fixed, halving per-partition throughput (`10K -> 5K RU/s × 2`). Co-engineered Phase III added `10K RU/s` partitions, **RU-based splits**, hot-key throttling, and QoS request tiering. ([OpenAI #2](./08-openai/02-scaling-online-storage-one-billion-users-part-2.md))
11. **Q:** *How does LinkedIn's `Northguard` achieve organic load balancing and shuffle-free stream joins without Cruise Control?*
    **A:** It rotates immutable **1 GB / 1h segments** (so new brokers automatically win new segments) and dynamically splits/merges aligned **buddy keyspace ranges** across topics, backed by **128+ Raft DS-RSM vnodes** and Direct I/O `fps store`. ([LinkedIn #1](./02-linkedin/01-northguard-and-xinfra-log-storage.md))
12. **Q:** *Why did LinkedIn put 1 shared K8s operator + per-app gRPC `ACM`s in production instead of 1 full K8s operator per stateful system?*
    **A:** One shared 5-CRD operator centralizes pod, PVC-preserving reimage, and 20-zone maintenance locks once, while lightweight gRPC ACMs inject app-specific quorum/shard-health gates—preventing operator sprawl and deploy-vs-maintenance races. ([LinkedIn #3](./02-linkedin/03-stateful-workload-operator-kubernetes.md))
13. **Q:** *How did Netflix eliminate its Kafka/Flink Parquet cold pipeline while keeping <500 ms p99 cold reads across >15 PB?*
    **A:** Once a Time Slice is immutable, **`ReadOnlyCompactionStrategy` (ROCS)** aligns SSTables to non-overlapping tokens, Cassandra virtual tables (`sstable_tasks`, `complete_backups`) verify the S3 DR backup, and **`BackupMemtable`** keeps tiny `Index.db`/`Filter.db` local while reading `Data.db` chunks from S3—cutting EBS from 80% to 7%. ([Netflix #1](./10-netflix/01-timeseries-tiered-storage-cassandra-s3.md))
14. **Q:** *Why did Spotify's `RAP` add ZSTD frame resets and skippable-frame interleaved columns inside GCS Parquet?*
    **A:** Standard 4 MB Parquet pages force full-page decompression for one 100-byte row. Per-key **ZSTD frame resets** enable byte-precise decompression, and **skippable-frame interleaved columns** allow single-GET multi-column reads without breaking batch Parquet readers. ([Spotify #1](./03-spotify/01-indexing-data-lake-online-point-queries.md))
15. **Q:** *Why did Netflix find that moving inference out of JVM/JNI to remote Triton/vLLM over KServe V2 didn't lose to the 2 ms network hop?*
    **A:** In-process JVM/JNI suffered thread contention and silent off-heap native OOMs, capping 16 MB batches at 89/120 RPS (~7.9s p99); queueing dominated latency, whereas isolated remote CPU/GPU clusters with KServe V2 achieved 0% errors and clean horizontal scaling. ([Netflix #3](./10-netflix/03-inference-model-serving-classical-to-llms.md))
16. **Q:** *How did Spotify cut Qwen3 1.7B generative recommendation beam-search cost by up to 54% in TensorRT LLM?*
    **A:** By moving beam search off the CPU host into **TRT-LLM's GPU PyTorch sampler with overlap scheduling** (stopping KV-block recomputation), adding multi-item scoring, and injecting user taste vectors as **1 soft token via `image_embeds`**. ([Spotify #3](./03-spotify/03-generative-recommendation-inference-tensorrt-llm.md))
17. **Q:** *How does Cloudflare's `Infire` transfer 4.5–144 GB of KV cache between disaggregated Prefill and Decode GPUs without CPU staging?*
    **A:** Decode allocates `fp8_e4m3` KV pages and sends `PUT /prefills/<id>/destination` with a SHA-256 prompt digest and physical page addresses; Prefill validates and executes direct GPU-to-GPU RDMA via **Mooncake Transfer Engine**. ([Cloudflare #2](./06-cloudflare/02-infire-rust-inference-engine.md))
18. **Q:** *How does Meta's `MetaRoCE` handle packet reordering on ECMP-sprayed lossy Ethernet without huge NIC reorder SRAM?*
    **A:** Every packet carries direct memory placement metadata (Write address or Send match token) for immediate out-of-order DMA, while per-path **256-bit SACK bitvectors** pinpoint drops and ACK **receiver fair-share rate hints** converge incast in 1–2 RTTs. ([Meta #1](./05-meta/01-metaroce-rdma-transport-ai-ethernet.md))
19. **Q:** *How does OpenAI's Linux Codex sandbox reach the host `codex-network-proxy` when `--unshare-net` isolates all host network interfaces?*
    **A:** Before `bwrap` enters `--unshare-net`, `codex-linux-sandbox` forks a host bridge (`run_host_bridge()`); inside the netns, it binds a loopback TCP listener and passes that listener's **FD back over a Unix socketpair** via `SCM_RIGHTS` before applying `seccomp-bpf`—and the proxy resolves DNS **only after** domain allow/deny approval. ([OpenAI #3](./08-openai/03-inside-the-codex-sandbox.md))
20. **Q:** *In Uber's `Muttloader` live-production failover testing, what prevents a drill from turning into a real outage?*
    **A:** Pre-flight capacity/eligibility checks, **PID-controlled** gradual Muttley traffic shifts, leading-indicator **queue-latency abort triggers**, and independent **TTL watchdogs** that automatically expire drains if the controller crashes. ([Uber #3](./07-uber/03-validating-production-failover-resilience.md))
21. **Q:** *Why did Airbnb choose SQLite WAL mode over RocksDB inside `sitar-agent`, and a 10s-cached pull model over streaming push?*
    **A:** Across 5 polyglot languages (Java, Python, Go, TS, Ruby), SQLite offered battle-tested language bindings and tiny operational surface over JNI/RocksDB complexity, while S3 snapshot preloading + 10s-cached pulls avoided stateful push connection storms. ([Airbnb #1](./09-airbnb/01-sitar-agent-dynamic-configuration-sidecar.md))

---

## Interview-Day Mental Checklists

### 45-Minute Execution Playbook
1. **Clarify the Bottleneck Class First:** Is this workload **read-heavy (`>90%`)**, **write/ingestion-heavy**, **tail-latency (`pMax`) barrier-bound**, **connection-cardinality-bound**, or **migration-safety-bound**?
2. **Separate Control Plane From Data Plane Immediately:** Put placement, metadata routing, version fencing, and drain math in a small `etcd`/Raft/MySQL control plane; keep the hot data path zero-hop or single-hop (`Spectator`, `ReadPlanResult`, `GLB` 512 KB table).
3. **Name the Single Source of Truth:** Explicitly check if two clocks, two caches, or two replication streams can disagree (e.g., Redis replica TTL vs. app clock; dual-write split-brain; batch vs. streaming cutover time).
4. **Always Plan the Rollback & Verification Path:** Never propose a one-way cutover. Cite backward replication (GitHub), version-token fencing (Stripe), dual-write epochs (LinkedIn), `Shadow -> Reverse Shadow` + `"No Verdict"` (Meta), or wire-level `Replay and compare` (Airbnb).
5. **Know When to Simplify ("Boring Tech Wins"):** Explicitly state when *not* to build a custom Go proxy (`mesh-proxy`), custom Rust LLM engine (`Infire`), or custom OS sandbox—and what scale threshold flips the math.

### Scale & Latency Anchor Numbers Cheat Sheet (From Verified Repo Cases)
| System / Pattern | Scale / Throughput | Latency / Efficiency Anchor |
|---|---|---|
| **OpenAI Habitat** | >1B users, >500 PB, >70M total RPS (>20M Python peak), 40 regions | Global read p50 **120 ms -> 10 ms**; Rust rewrite **6x CPU / 15x RAM** |
| **Cloudflare 1.1.1.1** | >250B cached DNS entries (`1 B/entry > 250 GB`) | Per-entry **953 B -> 420 B (-56%)**; **~100 TB RAM freed**; **670 ns** lookup |
| **LinkedIn Northguard / Venice** | Northguard: **32T+ records/day (17 PB/day)**; Venice: **2,600+ stores** | Venice: **>175M reads/s**, **>230M writes/s (<10m SLA)**; BlobDB **>50%** fewer disk writes |
| **Stripe DocDB & `mesh-proxy`** | $1T+ payments/yr; 2,000+ shards; >5M QPS; **99.9995%** mesh SLO | **1.5 PB** migrated (**<2s** token fence); `mesh-proxy` **-50% CPU & latency** |
| **Uber Cloudlake / Shard Mgr / Muttloader** | **750 PB / 1.5M cores** lake; **~2,000** live failover drills/month | **-38%** hottest-host CPU; **~40%** fewer hosts; **125,000+ cores** reclaimed |
| **Netflix Cassandra Cold / Serving** | **>15 PB** cold TimeSeries; **~1M RPS** ML serving | Cold p99 **<500 ms**, EBS **80% -> 7%**; Unified Triton/vLLM remote hop **~2 ms** |
| **Spotify RAP / Dataflow / TRT-LLM** | Exabyte GCS lake; millions of podcast episodes; Qwen3 1.7B | Dataflow preview **111.7m -> 3.7m (30x)**; TRT-LLM beam search **up to -54% cost** |
| **Cloudflare Infire** | 8x H200 GPUs; 8k–256k context (4.5–144 GB KV cache in BF16) | Workers AI disaggregated PD **~3x lower p90**; **~44%** prefill / **~14%** decode gain |
| **Airbnb Chronon / `sitar-agent`** | Thousands of microservices, millions of MySQL QPS | Chronon staleness **~2d -> 10–30s** (**+1.67% NDCG**, **~0.33%** bookings) |
| **GitHub MySQL 8.0 / GLB** | **1,200+** MySQL hosts, **300+ TB**, **5.5M QPS**; 10G+ NIC line rate | **24h** 8.0->5.7 rollback window; GLB **512 KB** (65k-row) stateless table |

### Common Interview Trap-Avoidance Checklist
- [ ] Did I accidentally put a central proxy or coordinator *inside* every bulk data byte transfer? *(Avoid: Meta removed dataplane proxies with `getReadPlan` + `BlockClient`.)*
- [ ] Did I propose consistent hashing without checking for skewed shard load? *(Avoid: Uber Shard Manager needed application load metrics to cut 2.3x skew to 1.4x.)*
- [ ] Did I assume TTLs or app-side dual deletes keep caches consistent across regions? *(Avoid: OpenAI used CDC Change Feed -> Valkey.)*
- [ ] Did I assume synthetic `sysbench` proves database migration readiness? *(Avoid: GitHub used production read replicas + DPM; Airbnb & Stripe used wire/proxy replay.)*
- [ ] Did I ignore tail-of-tails (`pMax`) in fan-out or GPU collective workloads? *(Avoid: Meta `MetaRoCE` + hedged reads + `Owl`.)*
- [ ] Did I isolate network namespaces without thinking through DNS exfiltration or host proxy reachability? *(Avoid: OpenAI `codex-network-proxy` post-approval DNS + socketpair FD bridge.)*
