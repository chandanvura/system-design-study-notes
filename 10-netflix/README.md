# Netflix Engineering — System Design Study Notes

- **Blog URL:** https://netflixtechblog.com/

Netflix's infrastructure engineering demonstrates **pragmatic platform evolution under extreme scale**: cutting petabytes of storage overhead by reusing existing Cassandra DR backups, introducing selective VM-level isolation inside a multi-tenant Kubernetes container fleet without fracturing developer workflows, and unifying ~1 million RPS of ML inference (from classical GBDTs to LLMs) behind open standards. Across storage, compute, and AI platforms, Netflix excels at **preserving a single paved developer contract** while deeply re-engineering the underlying data and control planes.

---

## Covered Articles

| # | Study Note | Primary Source Article | Themes | Core Study Takeaway |
|---|---|---|---|---|
| 1 | [TimeSeries Tiered Storage Journey: Kafka/Flink Streams to Native Cassandra Cold Reads](./01-timeseries-tiered-storage-cassandra-s3.md) | [Netflix TechBlog](https://netflixtechblog.com/timeseries-tiered-storage-journey-kafka-flink-streams-to-native-cassandra-cold-reads-e59d597c9d60) (2026-08-03) | Storage, Streaming / Event Pipelines | Replaced dual-write Kafka/Flink-to-Parquet cold tiering with `ROCS` + Cassandra 4.1 `BackupMemtable` reading native S3 backups directly, cutting EBS usage from 80% to 7% across >15 PB at <500 ms p99. |
| 2 | [Single-tenant Titus: VM-level isolation on a multi-tenant container platform](./02-single-tenant-titus-vm-isolation.md) | [Netflix TechBlog](https://netflixtechblog.com/single-tenant-titus-vm-level-isolation-on-a-multi-tenant-container-platform-6d8b1909d163) (2026-10-22) | Compute / Scheduling / Orchestration, Reliability / Resilience / Migrations | Added allowlisted dedicated EC2 VM scheduling to Titus for noisy/sensitive streaming workloads (e.g., Flink), eliminating hardware/HTB contention while keeping the exact Titus API and platform patching. |
| 3 | [Inference in Netflix’s Model Serving: From Classical ML to LLMs](./03-inference-model-serving-classical-to-llms.md) | [Netflix TechBlog](https://netflixtechblog.com/inference-in-netflixs-model-serving-from-classical-ml-to-llms-28ba6b9b08f1) (2026-12-11) | AI Infrastructure / ML Platforms, Compute / Scheduling / Orchestration | Deprecated in-process JVM/JNI inference in favor of a unified control plane, KServe V2 / OpenAI protocols, and pluggable Triton/vLLM engines serving ~1M RPS across classical ML, DNNs, and LLMs. |

---

## Cross-Cutting Architectural Insights

1. **Preserve the Developer Contract While Replacing the Engine Underneath:** All three systems keep user-facing APIs intact—the TimeSeries query API hides hot Cassandra vs. S3 `BackupMemtable`; Single-Tenant Titus switches isolation via Federation allowlists without changing Titus APIs; and Netflix's Model Workflow DSL swaps JNI for remote Triton/vLLM over KServe V2 without rewriting model workflows.
2. **Isolate Heavy or Contended Workloads When Shared Pools Hit Physical Ceilings:** Netflix knows when *not* to co-locate: cold S3 Cassandra reads can run on a dedicated storage-light cold cluster so S3 decompression never starves hot writes; stateful Flink jobs get dedicated single-tenant VMs when LLC/HTB lock contention causes checkpoint cascades; and heavy DNN/LLM inference moves off JVM workflow pods onto dedicated GPU clusters.
3. **Measure With Production Reality Instead of Assumptions:** Netflix backed every shift with hard empirical checks—virtual table ring verification (`sstable_tasks` / `complete_backups`) before deleting hot EBS data, PSI-gated `havoc` differential benchmarks proving isolation & denser multi-tenant packing, and head-to-head 16 MB recommendation benchmarks revealing queueing (not the 2 ms network hop) drove remote latency gaps.
