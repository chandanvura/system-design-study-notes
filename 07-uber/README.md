# Uber Engineering — System Design Study Notes

- **Blog URL:** https://www.uber.com/in/en/blog/engineering/

## Architectural Identity

Uber’s infrastructure operates at extreme global operational scale—hundreds of petabytes of batch analytics data, millions of compute cores, and thousands of microservices serving real-time rides and deliveries across multiple regions and zones. Across its storage, orchestration, and reliability engineering, Uber consistently favors **decoupled control planes with strict runtime safety invariants**: keeping metadata, placement, and traffic-steering intelligence out of the hot data path while preserving compatibility for thousands of existing workloads. Whether migrating a 750 PB data lake without rewriting pipelines, replacing consistent hashing with load-aware shard orchestration, or validating failover limits directly in live production, Uber turns manual operational toil into closed-loop, self-protecting platform automation.

## Covered Articles

| # | Article Title | Primary Source | Themes | Key Study Takeaway |
|---|---|---|---|---|
| 1 | [How Uber Migrated 1.5 Million cores and 750 Petabytes of Datalake to the Cloud](./01-migrating-750pb-datalake-to-cloud.md) | [Uber Blog](https://www.uber.com/in/en/blog/uber-data-lake/) | Storage, Reliability & Migrations, Compute | Federated Hive Metastores, selective `HiveSync` replication planned via MILP, single-write-primary batch cutovers, and `hdfs://` runtime shims enabled a 3-year 750 PB migration with ~99% zero-code pipeline moves. |
| 2 | [Introducing Shard Manager](./02-shard-manager-stateful-orchestration.md) | [Uber Blog](https://www.uber.com/in/en/blog/introducing-shard-manager/) | Compute / Scheduling / Orchestration, Storage | Moving from count-based Ringpop hashing to a Go/gRPC/etcd control plane that balances shards by application-reported load cut hottest-host CPU by 38% and enabled ~40% fewer hosts in Cadence Matching. |
| 3 | [How Uber Validates Failover Resilience In Production](./03-validating-production-failover-resilience.md) | [Uber Blog](https://www.uber.com/in/en/blog/validating-production-failovers/) | Reliability / Resilience / Migrations, Networking & Service Mesh | Muttloader automates PID-controlled Muttley traffic drains in live production (~2,000 tests/month) with queue-latency abort signals and TTL watchdogs, fixing 39 holiday-risk services and reclaiming 125,000+ cores. |

## Cross-Cutting Insight

All three systems illustrate **control-plane centralization paired with data-plane autonomy and safety guards**. Cloudlake’s Routability Service and Batch Orchestrator coordinate placement and write authority while Spark/Presto execute directly against HDFS/GCS; Shard Manager computes load-aware shard assignments in `etcd` while Spectators cache shard maps for zero-hop RPC routing; and Muttloader runs PID-controlled traffic shifts via Muttley while delegating safety to pre-flight eligibility gates, leading-indicator health aborts, and independent TTL expiration watchdogs. Across Uber, reliability and efficiency come from replacing static heuristics (topological DAG order, uniform shard counts, conservative autoscaler buffers) with **feedback-driven, mathematically bounded control loops**.
