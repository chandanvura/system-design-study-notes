# Stripe Engineering — System Design Study Notes

- **Blog URL:** https://stripe.dev/blog/topic/engineering

Stripe engineers global financial infrastructure processing ~$1 trillion+ in annual payments volume (~1.6% of global GDP) under extreme availability SLOs (**99.999%** on DocDB and **99.9995%** across the service mesh). Across these three case studies, Stripe's infrastructure relies heavily on owning its **data-plane proxy layer in Go**—using that central control point to enforce version-gated zero-downtime shard migrations, eliminate Envoy connection explosions, and mirror stateful live traffic onto candidate database shards.

## Covered Articles

| # | Article Study Note | Primary Source | Themes | Key Study Takeaway |
|---|---|---|---|---|
| 1 | [How Stripe’s document databases supported 99.999% uptime with zero-downtime data migrations](./01-docdb-zero-downtime-data-migrations.md) | [Stripe Engineering (2024-06-06)](https://stripe.dev/blog/how-stripes-document-databases-supported-99.999-uptime-with-zero-downtime-data-migrations) | Storage, Reliability / Resilience / Migrations | DocDB's Data Movement Platform combines B-tree-sorted bulk loads (10× faster), Kafka/S3 CDC bidirectional replication, and <2s version-token fencing to migrate 1.5 PB and cut shards by ~75% at 99.999% uptime. |
| 2 | [Building a data plane from scratch: Stripe’s own high-performance distributed proxy](./02-building-high-performance-data-plane-proxy.md) | [Stripe Engineering (2026-08-26)](https://stripe.dev/blog/building-a-data-plane-from-scratch-stripes-own-high-performance-distributed-proxy) | Networking / Edge / Service Mesh, Reliability / Resilience / Migrations | Replacing Envoy with Go `mesh-proxy` (1 read/write goroutine per shared host connection + direct service registry lookup) halved CPU and latency (~3,000 latency-days/day saved) toward a 99.9995% SLO. |
| 3 | [Database Mirroring: How Stripe tests database changes with production traffic](./03-database-mirroring-production-traffic.md) | [Stripe Engineering (2026-12-15)](https://stripe.dev/blog/database-mirroring-how-stripe-tests-database-changes-with-production-traffic) | Reliability / Resilience / Migrations, Storage | Chained snapshot seeding (4.5× faster, ~20 TB in ~9h) + stateful proxy shadowing (cursor mapping, ordered transaction workers, CDC write tagging) validates DB downsizing and cache tuning under real production bursts. |

## Cross-Cutting Architectural Insight

Stripe turns **programmable Go proxies at the data-plane boundary** into a force multiplier for both reliability and velocity:
- In **DocDB Migrations**, the Go database proxy injects monotonic **version tokens** so shard splits and 1.5 PB bin-packing complete in <2 seconds without split-brain writes.
- In **Service Mesh (`mesh-proxy`)**, rewriting the data plane in Go eliminates Envoy's per-core connection explosion and xDS churn while unlocking custom Ruby load balancing (+15–20% headroom).
- In **Database Mirroring**, that same Go database proxy transparently translates `find`/`getMore` cursor IDs and serializes transactions onto isolated mirror shards—catching hardware and WiredTiger regressions before production traffic is ever at risk.
