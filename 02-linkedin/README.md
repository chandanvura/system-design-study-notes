# LinkedIn Engineering — System Design Study Notes

- **Blog URL:** https://engineering.linkedin.com/

LinkedIn operates massive multi-tenant data and compute infrastructure serving over 1.2 billion members across bare-metal datacenters organized into 20 maintenance zones. Its engineering blog highlights pushing distributed systems past classical single-controller and partition-bound bottlenecks—rebuilding Pub/Sub log storage (`Northguard` & `Xinfra`), optimizing RocksDB derived-data pipelines (`Venice`) for 230M+ writes/sec, and unifying bare-metal stateful orchestration on Kubernetes (`Stateful Workload Operator`).

## Covered Articles

| # | Study Note | Primary Source Article | Themes | Key Study Takeaway |
|---|---|---|---|---|
| 1 | [Introducing Northguard and Xinfra: scalable log storage at LinkedIn](./01-northguard-and-xinfra-log-storage.md) | [Introducing Northguard and Xinfra: scalable log storage at LinkedIn](https://www.linkedin.com/blog/engineering/infrastructure/introducing-northguard-and-xinfra) | **Storage**, Streaming & Event Pipelines | Replace Kafka's single-controller & partition-skew limits with Northguard (128+ Raft vnodes, log-striped 1 GB segments, buddy keyspace ranges, Direct I/O `fsync`) and migrate transparently via Xinfra topic epochs. |
| 2 | [The evolution of the Venice ingestion pipeline](./02-venice-ingestion-pipeline-evolution.md) | [The evolution of the Venice ingestion pipeline](https://www.linkedin.com/blog/engineering/infrastructure/evolution-of-the-venice-ingestion-pipeline) | **Streaming / Event Pipelines**, Caching & Storage | Scale 2,600+ derived AI stores to >175M reads/sec and >230M writes/sec (<10 min SLA) via `SSTFileWriter`, `BlobDB` (>50% disk write cut), Fast-Avro (90% p99 speedup), parallel DCR, and read-SLA-first adaptive throttling. |
| 3 | [Stateful Workload Operator: Stateful Systems on Kubernetes at LinkedIn](./03-stateful-workload-operator-kubernetes.md) | [Stateful Workload Operator: Stateful Systems on Kubernetes at LinkedIn](https://www.linkedin.com/blog/engineering/infrastructure/stateful-workload-operator-stateful-systems-on-kubernetes-at-linkedin) | **Compute / Scheduling / Orchestration**, Storage | Invert the Kubernetes operator pattern with 1 shared 5-CRD operator + pluggable gRPC Application Cluster Managers (ACMs) for shard-safe deploys, PVC-preserving reimages, and replacement-first swaps across 20 maintenance zones. |

## Cross-Cutting Architectural Insight

A defining theme across LinkedIn's infrastructure evolution is **decoupling universal mechanics from domain-specific policy and physical topology**:
- **Virtualizing topology for zero-downtime evolution (`Xinfra`):** Decoupling logical topic identity (epochs) from physical Kafka/Northguard clusters let LinkedIn migrate thousands of live services without downtime.
- **Separating shared platform state machines from app-specific invariants (`Stateful Workload Operator` + `ACM`):** Putting generic pod/PVC/IaaS mechanics into one shared operator while delegating shard-health gating to per-app gRPC ACMs eliminated both per-team operator sprawl and deploy-vs-maintenance host races.
- **Separating values from LSM compaction & read SLAs from background writes (`Venice`):** `BlobDB` separated large values from LSM tree pointers to cut write amplification by >50%, while 4-tier priority consumer pools isolated live online AI read SLAs from heavy `future`-version ingestion.
