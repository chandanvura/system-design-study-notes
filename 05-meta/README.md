# Meta Engineering — System Design Study Notes

- **Blog URL:** https://engineering.fb.com/

Meta's infrastructure engineering is defined by **extreme horizontal scale across AI compute, exabyte storage, and real-time ads/data streaming**. Across clusters of hundreds of thousands of GPUs, hundreds of exabyte-scale Tectonic storage clusters, and continuous XStream feature pipelines, Meta repeatedly solves tail-latency (`pMax`) synchronization bottlenecks, datacenter power and network efficiency constraints, and zero-downtime migration safety where silent data corruption is far worse than a crash.

## Covered Articles

| # | Study Note | Primary Source | Themes | Key Study Takeaway |
|---|---|---|---|---|
| 1 | [MetaRoCE: A New RDMA Transport Built for AI-Scale Ethernet](./01-metaroce-rdma-transport-ai-ethernet.md) | [Meta Engineering](https://engineering.fb.com/2026/08/24/networking-traffic/metaroce-rdma-transport-ai-ethernet/) | **Networking / Edge / Service Mesh**, AI Infrastructure / ML Platforms | Replaces fragile PFC-based lossless RoCEv2 with endpoint-driven out-of-order placement, per-path 256-bit SACKs, ECMP spraying, and hybrid ECN + receiver rate hints over commodity lossy Ethernet. |
| 2 | [Meta’s AI Storage Blueprint at Scale](./02-ai-storage-blueprint-at-scale.md) | [Meta Engineering](https://engineering.fb.com/2026/07/01/data-infrastructure/metas-ai-storage-blueprint-at-scale/) | **Storage**, AI Infrastructure / ML Platforms | Eliminates GPU storage stalls and multi-hour cross-region dataset ingestion by flattening metadata into $O(1)$ ZippyDB lookups, removing dataplane proxies, and adding Owl + L1/L2/L3 tiered caching with deep `prefetch()`. |
| 3 | [From Batch to Streaming: Reusing a Migration Methodology at Meta Scale](./03-batch-to-streaming-migration-methodology.md) | [Meta Engineering](https://engineering.fb.com/2026/12/14/data-infrastructure/from-batch-to-streaming-reusing-a-migration-methodology-at-meta-scale/) | **Streaming / Event Pipelines**, Reliability / Resilience / Migrations | Migrates hundreds of live ads-ranking pipelines from remote ZippyDB to local RocksDB using a 3-phase `Shadow -> Reverse Shadow -> Cleanup` lifecycle, event-time cutovers, statistical checks with `"No Verdict"`, and backup-driven backfill rollbacks. |

## Cross-Cutting Architectural Insights

1. **Pushing Intelligence & Locality to the Endpoint:** Across all three systems, Meta eliminates centralized or remote bottlenecks in favor of endpoint intelligence and locality—moving transport ordering/congestion telemetry from Ethernet switches to the NIC (`MetaRoCE`), moving byte streaming and host RAM caching (`Owl` + `Tectonic BlockClient`) from API dataplane proxies into the GPU host SDK (`AI Storage Blueprint`), and moving streaming state from remote `ZippyDB` shards to local `RocksDB` disks (`XStream`).
2. **Eliminating `pMax` Tail Stalls Across Distributed Pipelines:** Whether synchronizing 100,000+ GPUs in `all-reduce` collectives or streaming ads-ranking signals, Meta optimizes for the slowest actor (`pMax`) rather than median throughput—using surgical per-path SACK retransmissions and 1–2 RTT receiver rate hints in `MetaRoCE`, hedged reads + dynamic concurrency control in storage, and event-time boundaries that tolerate lag without stalling cutovers in `XStream`.
3. **Disciplined Incremental Rollouts & Reusable Tooling:** Rather than big-bang hardware or software cutovers, Meta invests in behavioral reference stacks (`libsoftmetaroce` + OCP compliance suite), dual-mode coexistence (pre-staged snapshots alongside on-demand `prefetch()`), and declarative `record-then-confirm` migration state machines with automated data-level verification gates.
