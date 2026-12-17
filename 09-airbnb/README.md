# Airbnb Engineering — System Design Study Notes

- **Blog URL:** https://airbnb.tech/

Airbnb's infrastructure and ML platform engineering focuses on **polyglot operational simplicity**, **zero-regret production validation**, and **closing batch-to-real-time gaps** across thousands of microservices, hundreds of MySQL clusters (millions of QPS), and petabyte-scale data/ML pipelines. Rather than chasing theoretical peak performance with high operational complexity, Airbnb consistently optimizes for fault isolation, uniform multi-language support (Java, Python, Go, TypeScript, Ruby), and reusable platform primitives like **ProxySQL** and open-source **Chronon**.

---

## Covered Articles

| # | Study Note | Primary Source Article | Themes | Core Study Takeaway |
|---|---|---|---|---|
| 1 | [Sitar-agent: building a reliable dynamic configuration sidecar at scale](./01-sitar-agent-dynamic-configuration-sidecar.md) | [Airbnb Tech Blog](https://airbnb.tech/infrastructure/sitar-agent-building-a-reliable-dynamic-configuration-sidecar-at-scale/) (2026-06-04) | Reliability / Resilience / Migrations, Networking / Edge / Service Mesh | Rewriting Airbnb's config sidecar in Java with S3 snapshot preloading, a 10s-cached pull model, and SQLite WAL mode delivers polyglot reliability without RocksDB's operational burden. |
| 2 | [Beyond synthetic testing: capturing and replaying real database workloads at Airbnb](./02-capturing-replaying-real-database-workloads.md) | [Airbnb Tech Blog](https://airbnb.tech/infrastructure/beyond-synthetic-testing-capturing-and-replaying-real-database-workloads-at-airbnb/) (2026-10-06) | Reliability / Resilience / Migrations, Storage | Capturing wire-level SQL at ProxySQL, pinning `last_insert_id` in 5-minute offline buckets, and replaying via barrier-synchronized workers de-risked MySQL 5.7 -> 8.0 migrations and peak capacity planning. |
| 3 | [The guest journey, updated in real time: extending Airbnb’s sequence recommender with Chronon](./03-realtime-sequence-recommender-chronon.md) | [Airbnb Tech Blog](https://airbnb.tech/ai-ml/the-guest-journey-updated-in-real-time-extending-airbnbs-sequence-recommender-with-chronon/) (2026-09-23) | AI Infrastructure / ML Platforms, Streaming / Event Pipelines | Adding Push Mode and NRT Model Transform to Chronon cut Transformer sequence embedding staleness from ~2 days to 10–30 seconds, yielding +1.67% NDCG and ~0.33% more uncancelled bookings. |

---

## Cross-Cutting Architectural Insights

1. **Decouple the Synchronous Read Path from Heavy Control/Compute Planes:** Every system here protects live user latency by moving expensive work off the request path—`sitar-agent` serves app config reads from local SQLite/memory instead of calling the Sitar Service; Chronon's NRT Model Transform updates embeddings asynchronously in 10–30s so live search only performs a KV lookup; and ProxySQL log capture offloads processing and replay completely offline.
2. **Sidecars & Wire-Level Proxies Beat Polyglot SDK Sprawl:** Because Airbnb runs Java, Python, Go, TypeScript, and Ruby services, duplicating complex sync or capture logic in five language SDKs fails operationally. Both `sitar-agent` (sidecar + SQLite WAL bindings) and ProxySQL + Log Mover (wire-protocol proxy capture) solve infrastructure problems once at the pod/network boundary.
3. **Pragmatic Simplicity & Production Verification Over Theoretical Perfection:** Airbnb chose SQLite over faster RocksDB for maintainability, kept a 10s-cached pull model over stateful push streams, and used shadow reads (`sitar-agent`) and `Replay and compare` diffing (MySQL 8.0) to prove correctness against real production state before cutover.
