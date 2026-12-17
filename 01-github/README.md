# GitHub Engineering — System Design Study Notes

- **Blog URL:** https://blog.github.com/engineering/infrastructure/

GitHub runs one of the world's largest developer platforms atop a hybrid infrastructure combining bare-metal datacenters ("metal cloud") and Azure VMs, handling millions of MySQL queries per second, high-volume API traffic, and tens of thousands of edge requests per second across web and Git workloads. Across its infrastructure engineering posts, GitHub emphasizes **zero-downtime evolutionary migrations**, **pushing state out of bottleneck tiers**, and **defense-in-depth observability and rollback safety nets**.

## Covered Articles

| # | Study Note | Primary Source Article | Themes | Key Study Takeaway |
|---|---|---|---|---|
| 1 | [Upgrading GitHub.com to MySQL 8.0](./01-upgrading-to-mysql-8.md) | [Upgrading GitHub.com to MySQL 8.0](https://blog.github.com/engineering/infrastructure/upgrading-github-com-to-mysql-8-0/) | **Storage**, Reliability & Migrations | Upgrade 1,200+ MySQL hosts (300+ TB, 5.5M QPS) with zero downtime by canarying replicas DC-by-DC, promoting via `orchestrator`, and preserving a 24-hour 8.0-to-5.7 backward-replication rollback bridge. |
| 2 | [How we scaled the GitHub API with a sharded, replicated rate limiter in Redis](./02-sharded-replicated-redis-rate-limiter.md) | [How we scaled the GitHub API with a sharded, replicated rate limiter in Redis](https://blog.github.com/engineering/infrastructure/how-we-scaled-github-api-sharded-replicated-rate-limiter-redis/) | **Caching**, Reliability & Resilience | Scale API rate limiting via dedicated client-sharded Redis clusters (1 primary + replicas) with atomic Lua scripts, explicit `:exp` keys to defeat replica expiration lag, and zero-second-call rejections. |
| 3 | [GLB: GitHub’s open source load balancer](./03-glb-director-load-balancer.md) | [GLB: GitHub’s open source load balancer](https://blog.github.com/engineering/infrastructure/glb-director-open-source-load-balancer/) | **Networking / Edge / Service Mesh**, Reliability | Eliminate L4 director flow state using a 512 KB Rendezvous-hashed `(Primary, Secondary)` table, DPDK + SR-IOV at 10G+ line rate, GUE UDP encapsulation, DSR, and Netfilter "second-chance" forwarding. |

## Cross-Cutting Architectural Insight

A unifying principle across all three GitHub case studies is **using the true owner of state as the single source of truth while avoiding unnecessary coordination in intermediate layers**:
- In **GLB Director**, GitHub stripped all TCP connection state out of the L4 director tier and relied on each backend proxy's Linux TCP stack—paired with GUE second-chance forwarding—to gracefully preserve active connections during drains and scaling.
- In the **Redis Rate Limiter**, GitHub discovered that splitting truth between Redis's background TTL mechanism on replicas and Ruby's wall clock caused header wobble and false `Remaining: 5000` rejections, and solved it by making explicit application timestamps (`:exp`) inside atomic Lua scripts the single source of truth.
- In the **MySQL 8.0 Upgrade**, GitHub recognized that CI simulations cannot fully represent production query shapes and relied on the real production read-replica tier (monitored by SolarWinds DPM) and `Trilogy` client uniformity to validate behavior and preserve an authentic rollback path.
