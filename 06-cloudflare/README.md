# Cloudflare Engineering — System Design Study Notes

- **Blog URL:** https://blog.cloudflare.com/

Cloudflare operates a globally distributed edge network spanning 300+ cities where **every byte of RAM, every microsecond of lookup latency, and every packet on the wire multiplies across massive fleet scale**. Written predominantly in **Rust**, Cloudflare's systems engineering spans deep vertical memory-layout optimization (1.1.1.1 DNS caching), GPU-efficient edge AI inference (Workers AI and Infire), and open-source transport protocols (`quiche` HTTP/3 & QUIC) that sit directly on the Internet's critical path.

## Covered Articles

| # | Study Note | Primary Source | Themes | Key Study Takeaway |
|---|---|---|---|---|
| 1 | [How we saved 100 terabytes of memory by optimizing 1.1.1.1’s DNS cache](./01-1111-dns-cache-memory-optimization.md) | [Cloudflare Blog](https://blog.cloudflare.com/dns-cache-memory-optimization-1111/) | **Caching**, Networking / Edge / Service Mesh | Five Rust memory-layout optimizations (`Box<[T]>`, packed `u16` offsets, elided `owner`, contiguous wire `Box<[u8]>`, reusable scratchspace) cut per-entry RAM 56%, freed ~100 TB, and made lookups 19% faster. |
| 2 | [Open-sourcing Infire: Lessons from building an inference engine in Rust](./02-infire-rust-inference-engine.md) | [Cloudflare Blog](https://blog.cloudflare.com/open-sourcing-infire/) | **AI Infrastructure / ML Platforms**, Compute / Scheduling / Orchestration | Implements disaggregated prefill (`TP4/PP2`) and decode (`TP8/PP1`) in Rust with Mooncake GPU-to-GPU RDMA KV-cache transfer, while sharing a pragmatic build-vs-adopt lesson to open-source Infire and focus on platform value over chasing model churn. |
| 3 | [When "idle" isn't idle: how a Linux kernel optimization became a QUIC bug](./03-quic-death-spiral-congestion-control-fix.md) | [Cloudflare Blog](https://blog.cloudflare.com/quic-death-spiral-fix/) | **Networking / Edge / Service Mesh**, Reliability / Resilience / Migrations | Traces a 61%-failing HTTP/3 recovery test in `quiche` to misclassifying minimum-`cwnd` RTT drainage (`bytes_in_flight == 0`) as application idleness, and fixes the CUBIC recovery death spiral by anchoring idle measurement to `max(last_ack_time, last_sent_time)`. |

## Cross-Cutting Architectural Insights

1. **Systems-Level Mechanical Sympathy in Rust:** Cloudflare leverages Rust across DNS (`Big Pineapple`), AI inference (`Infire`), and QUIC (`quiche`) not just for memory safety, but for **predictable memory layout, zero-copy/zero-CPU-staging data paths, and explicit state ownership**—saving ~100 TB of DRAM via struct/enum packing in Big Pineapple and registering preallocated GPU buffers for RDMA in Infire.
2. **Observability Beyond Steady-State Averages:** Both the `Big Pineapple` custom allocator wrapper (tracking per-entry allocations alongside latency) and `quiche`'s `qlog` visualization (exposing 999 state transitions invisible in aggregate throughput dashboards) show that real breakthroughs come from instrumenting exact resource units and tail/collapse regimes.
3. **Pragmatic Engineering Trade-Offs (Build, Measure, Open-Source):** Whether testing interim boxed enums before moving to packed wire buffers in `1.1.1.1`, comparing CUBIC against Reno to isolate `quiche`'s state-machine bug, or deciding to open-source `Infire` rather than endlessly chasing fast-moving model architectures, Cloudflare pairs deep internal R&D with ruthless measurement and open-source collaboration.
