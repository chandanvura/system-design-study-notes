# OpenAI Engineering — System Design Study Notes

- **Blog URL:** https://openai.com/news/engineering/

## Architectural Identity

OpenAI’s infrastructure operates under rare hypergrowth (>10x year-over-year for three consecutive years), serving **1B+ weekly users**, **>70 million RPS**, and **>500 petabytes** across ~40 geographic regions while simultaneously building secure execution harnesses for autonomous coding agents. Their engineering playbook follows an explicit sequencing philosophy—**"make it work, make it fast, make it cheap"**—pairing deliberately constrained APIs and strategic technical debt (e.g., launching Habitat as a Python proxy before a Q2 2026 Rust rewrite) with deep vendor co-engineering and OS-native defense-in-depth security.

## Covered Articles

| # | Article Title | Primary Source | Themes | Key Study Takeaway |
|---|---|---|---|---|
| 1 | [Rapidly scaling online storage to serve over 1 billion ChatGPT users](./01-scaling-online-storage-one-billion-users-part-1.md) | [OpenAI Blog](https://openai.com/index/scaling-storage-one-billion-users-part-one/) | Storage, Reliability & Migrations, Caching | Pulling Habitat from a client library into a standalone proxy with a TAO-style constrained NoSQL API, FIFO pooling, Envoy HTTP/2 fan-in, and a Rust rewrite (6x CPU / 15x memory gains) scaled to >70M RPS. |
| 2 | [Rapidly scaling online storage to serve over 1 billion ChatGPT users (Part II)](./02-scaling-online-storage-one-billion-users-part-2.md) | [OpenAI Blog](https://openai.com/index/scaling-storage-one-billion-users-part-two/) | Caching, Storage, Reliability & Migrations | Co-engineering hot-key throttling, QoS tiers, and 10K RU/s serverless splits with Azure Cosmos DB enabled multi-tenancy by default, while 40-region auth replication + CDC-invalidated Valkey + Rust cut read p50 12x (~120 ms -> ~10 ms). |
| 3 | [Inside the Codex sandbox](./03-inside-the-codex-sandbox.md) | [OpenAI Blog](https://openai.com/index/inside-the-codex-sandbox/) | Compute / Scheduling / Orchestration, AI Infrastructure | Compiling declarative TOML permission profiles into OS-native process-tree sandboxes (macOS Seatbelt, Linux `bwrap`+`seccomp`+FD bridge, Windows MXC) plus a post-approval-DNS network proxy secures local agent execution without containers. |

## Cross-Cutting Insight

Across both Habitat and the Codex sandbox, OpenAI treats **constrained interfaces and layered boundaries** as the primary lever for scale and safety. In online storage, constraining Habitat’s API to single-hop object/edge lookups (with CDC -> Rockset as the escape hatch) prevented expensive SQL queries from crashing hot paths and allowed a Python proxy to scale past 20M RPS before a 2-engineer + Codex/GPT-5.5 Rust rewrite; similarly, constraining `codex-network-proxy` to resolve DNS only *after* domain rule approval and keeping `.git`/`.codex` read-only inside OS-native kernel sandboxes enables high-velocity agent execution without sacrificing defense-in-depth.
