# MetaRoCE: A New RDMA Transport Built for AI-Scale Ethernet

- **Company:** Meta
- **Blog Index:** https://engineering.fb.com/
- **Primary Source Article:** [MetaRoCE: A New RDMA Transport Built for AI-Scale Ethernet](https://engineering.fb.com/2026/08/24/networking-traffic/metaroce-rdma-transport-ai-ethernet/)
- **Published:** 2026-08-24
- **Themes:** Networking / Edge / Service Mesh, AI Infrastructure / ML Platforms
- **Scale / Domain:** Clusters of hundreds of thousands of GPUs (targeting million-GPU scale) across multiple data centers and regions; validated on a 64-node AMD GPU cluster with AMD Pensando programmable NICs and 4-plane / 8-plane topologies with up to 4,000 concurrent connections

## 1. The Problem & Trigger ("Why did they change?")

### Context & Scale
Meta trains and serves frontier AI models across clusters of hundreds of thousands of GPUs spanning multiple data centers and regions, with designs targeting million-GPU scale. During distributed training, collective operations such as `all-reduce` and `all-to-all` synchronize thousands of accelerators simultaneously, meaning the slowest transfer dictates the pace of the entire job. During distributed inference, low-latency communication between sharded model workers directly governs end-user response times for hundreds of millions of users. Meta had previously demonstrated that standard RoCE (RDMA over Converged Ethernet, specifically RoCEv2) could power distributed AI training on Ethernet fabrics, but scaling toward hundreds of thousands and millions of GPUs exposed fundamental protocol mismatches.

### Bottlenecks & Failure Modes
1. **Strict In-Order Delivery & Reorder Sensitivity:** Standard RoCEv2 expects the network fabric to deliver every frame in order. This forces operators to discourage packet spraying—the very mechanism needed to balance traffic evenly across multiplane and large-scale Clos/fat-tree Ethernet networks—because spraying induces out-of-order arrivals that traditional RDMA cannot handle without stalling or dropping packets.
2. **Fragility of Lossless Ethernet (PFC):** Traditional RoCE relies on switches enforcing lossless delivery via Priority-based Flow Control (PFC) pause frames. At massive GPU scale, PFC pause propagation causes head-of-line blocking, victim flows, pause storms, and operational complexity in switch buffer tuning.
3. **Queue Pair (QP) State Explosion:** In traditional RDMA, a Queue Pair (QP) couples an ordered message stream with bandwidth/path allocation. Scaling parallelism or multipathing requires opening dozens of QPs per node pair—each maintaining its own NIC state and an independent congestion window blind to sibling QPs—causing NIC memory pressure and poor aggregate congestion coordination.
4. **Tail-Latency & Packet-Loss Collapse:** Under even modest packet loss or fabric faults (such as a degraded plane or hot link), standard RoCEv2 throughput degrades sharply and tail latency spikes, stranding expensive GPU compute cycles during collective barriers.

### Trigger for Change
As clusters grew toward hundreds of thousands of GPUs across multiplane topologies and longer inter-building/inter-DC distances, patching RoCEv2 with tighter PFC tuning or more QPs hit diminishing returns. Meta needed a clean-sheet RDMA transport purpose-built for commodity lossy Ethernet that keeps fabric switches simple while pushing transport intelligence to the endpoints.

## 2. The Solution & Architecture ("What did they introduce?")

### Core Components & Patterns
MetaRoCE is built on the thesis that **"the fabric sees packets, but the NIC sees intent."** Instead of asking switches to guarantee order and zero packet drops, MetaRoCE pushes intelligence to the NIC/endpoint and treats commodity Ethernet as lossy and out-of-order by design:

1. **Native Out-of-Order Delivery (Direct Placement):** Every packet carries its own memory destination metadata. RDMA **Writes** carry their target virtual/memory address in every packet, while **Sends** carry a match token to a pre-posted receive buffer—allowing a Send to land directly in memory even when preceding messages have not yet arrived, without an extra round-trip to resolve placement. This eliminates NIC reorder buffers and head-of-line blocking while preserving two-sided messaging for collective libraries like RCCL.
2. **Native Per-Packet Multipathing:** Each MetaRoCE connection exposes multiple first-class logical paths, each stamped with a distinct UDP source port for ECMP entropy. The NIC sprays packets across paths packet by packet and maintains per-path telemetry (RTT, ECN state, utilization, and congestion window). On multiplane fabrics, plane selection is controlled entirely by the NIC; if a link or plane degrades, the NIC shifts traffic off the bad UDP source port immediately.
3. **Loss Tolerance via 256-bit SACK Bitvectors:** MetaRoCE runs without PFC or pause frames. Because each individual logical path maintains its own ordered sequence space, a gap in a path's **256-bit selective acknowledgment (SACK) bitvector** unambiguously signals packet loss on that specific path (not cross-path reordering). The sender immediately retransmits only the exact missing packet on the path that lost it.
4. **Dual-Sided Congestion Control (Sender ECN-AIMD + Receiver Fair-Share Hints):** MetaRoCE pairs sender-driven ECN-based Additive Increase Multiplicative Decrease (AIMD) per-path and per-connection windows with **receiver-driven fair-share rate hints**. Every ACK carries the receiver's allocated inbound bandwidth share for that sender, allowing senders to jump straight to the right rate during incast events in 1–2 RTTs instead of slowly probing.
5. **Topology Independence:** The fabric only needs standard switch features already present in commodity Ethernet: **ECN marking** and **ECMP hashing**. It requires no packet trimming, no in-network telemetry (INT), no credit-based flow control, and no switch-side spraying.
6. **Unified Connections (Streams Decoupled from Paths):** A single MetaRoCE connection multiplexes many independent ordered message streams above (e.g., one per communicator or collective) over many physical/logical paths below under a unified congestion controller—stopping NIC connection state from growing linearly with workload parallelism, while remaining largely compatible with existing RDMA Verbs APIs (with extension APIs for multiplane features).
7. **Open Ecosystem Artifacts:** Meta contributed the spec to the **Open Compute Project (OCP)** alongside **libsoftmetaroce** (a Linux software reference implementation over standard UDP sockets, plus a DPDK-optimized implementation), a **production compliance test suite**, and hardware validation on **AMD Pensando** programmable NICs.

### Data Flow & Lifecycle
1. **Connection & Multi-Stream Setup:** Application/collective libraries (e.g., RCCL via RDMA Verbs) establish a unified MetaRoCE connection carrying multiple ordered logical streams mapped across multiple logical paths (distinct UDP source ports).
2. **Packet Spraying & Direct Placement:** The sender NIC sprays packets across healthy paths according to per-path windows and ECN/RTT telemetry. Each packet carries destination placement information (Write address or Send receive-buffer match).
3. **Switch Forwarding:** Commodity Ethernet switches perform standard ECMP hashing on the UDP 5-tuple and mark ECN bits when queues cross thresholds—no PFC pause frames are generated even under transient congestion.
4. **Out-of-Order Landing & Telemetry Feedback:** The receiver NIC places arriving packets directly into host/GPU memory without reordering buffers, updates the per-path 256-bit SACK bitvector, and embeds its computed inbound fair-share rate hint in returning ACKs.
5. **Congestion & Loss Response:** If an ECN mark arrives for path $k$, the sender trims path $k$'s window and steers subsequent packets to clear paths. If a gap appears in path $k$'s SACK bitvector, the sender immediately retransmits only the missing packet without halting other paths or streams.

### Before vs. After Comparison
| Dimension | Before (Legacy Architecture: Standard RoCEv2) | After (New Architecture: MetaRoCE) |
|---|---|---|
| **Fabric Losslessness** | Relies on PFC pause frames and carefully tuned switch buffers to prevent drops | Treats Ethernet as lossy by design; zero PFC or pause frames required |
| **Packet Ordering & Spraying** | Expects in-order delivery; discourages packet spraying across ECMP/multiplane paths | Native out-of-order delivery with direct memory placement; zero reorder buffer |
| **Multipath & Failure Recovery** | Traffic pinned to single path per QP; link/plane faults stall flows or require coarse rerouting | Per-packet spraying via distinct UDP source ports; NIC dynamically steers away from degraded planes |
| **Loss Detection & Retransmission** | Go-back-N or coarse retransmission; reordering looks like packet loss | Per-path ordered sequence + 256-bit SACK bitvector pinpoints exact lost packet immediately |
| **Congestion Control** | Sender-only ECN/DCQCN probing per QP; slow convergence under heavy incast | Hybrid sender ECN-AIMD (per-path + per-connection) + receiver fair-share rate hints (1–2 RTT incast convergence) |
| **NIC Connection Scaling** | Dozens of QPs per node pair; state and blind windows scale with parallelism | Single unified connection multiplexes many ordered streams over many paths under one controller |
| **Loss Resilience (64-node RCCL)** | Throughput collapses rapidly under packet loss | Maintains ~86% throughput at 1% loss and delivers useful bandwidth even at 10% packet loss |

### Architecture & Interaction Diagram
```mermaid
flowchart LR
    subgraph SND["Sender Host & NIC (Endpoint Intelligence)"]
        APP["AI Collective / Verbs API<br/>(RCCL Multi-Stream)"] -->|"Multiple Ordered Streams"| UC["Unified MetaRoCE Connection<br/>(Shared Congestion Controller)"]
        UC -->|"Per-Packet Spraying"| P1["Logical Path 1<br/>(UDP Src Port A)"]
        UC -->|"Per-Packet Spraying"| P2["Logical Path 2<br/>(UDP Src Port B)"]
        UC -->|"Per-Packet Spraying"| PN["Logical Path N<br/>(UDP Src Port N)"]
    end

    subgraph FAB["Commodity Lossy Ethernet Fabric (ECMP + ECN Only)"]
        PL1["Plane 1 / Spine Switches<br/>(No PFC, ECMP + ECN Marking)"]
        PL2["Plane 2 / Spine Switches<br/>(No PFC, ECMP + ECN Marking)"]
    end

    subgraph RCV["Receiver NIC & GPU Memory"]
        RX["Receiver MetaRoCE Engine<br/>(Direct Memory Placement,<br/>No Reorder Buffer)"]
        MEM[("GPU / Host Memory<br/>Posted Send & Write Buffers")]
        SACK["Per-Path 256-bit SACK +<br/>Fair-Share Rate Allocator"]
        RX -->|"Out-of-Order Direct Write"| MEM
        RX --> SACK
    end

    P1 -->|"Packet + Dest Addr / Match"| PL1
    P2 -->|"Packet + Dest Addr / Match"| PL2
    PN -->|"Packet + Dest Addr / Match"| PL2
    PL1 --> RX
    PL2 --> RX
    SACK -.->|"ACK: SACK Bitvector +<br/>Inbound Rate Hint + ECN Echo"| UC
```

```mermaid
sequenceDiagram
    participant App as "Collective Library (RCCL)"
    participant SNIC as "Sender MetaRoCE NIC"
    participant Fabric as "Commodity Ethernet (ECMP + ECN)"
    participant RNIC as "Receiver MetaRoCE NIC"
    participant GPU as "Receiver GPU Memory"

    App->>SNIC: "Post Write / Send across Streams"
    SNIC->>Fabric: "Spray Pkt 1 (Port A), Pkt 2 (Port B), Pkt 3 (Port C)"
    Note over Fabric: "Pkt 2 dropped on Plane 2, Pkt 3 marked ECN"
    Fabric-->>RNIC: "Deliver Pkt 3 (Out-of-Order)"
    RNIC->>GPU: "Direct placement via Pkt 3 dest metadata (no stall)"
    Fabric-->>RNIC: "Deliver Pkt 1"
    RNIC->>GPU: "Direct placement via Pkt 1 dest metadata"
    RNIC-->>SNIC: "ACK: Path B 256-bit SACK gap + ECN + Fair-Share Rate Hint"
    SNIC->>SNIC: "Trim Path B window and steer new traffic to clear paths"
    SNIC->>Fabric: "Immediately retransmit only missing Pkt 2"
```

## 3. Why This Choice & Trade-offs ("Why this over alternatives?")

### Alternatives Considered & Why Rejected
1. **Continuing with Lossless RoCEv2 + Switch-Level PFC Tuning:** Rejected because lossless Ethernet via PFC does not scale cleanly to hundreds of thousands of GPUs or multi-data-center fabrics. PFC pause frames propagate backpressure across switches, triggering head-of-line blocking, deadlocks, and severe tail-latency stalls, while forcing traffic onto single ECMP paths to preserve packet ordering.
2. **In-Network Fabric Intelligence (Packet Trimming, Credit-Based Flow Control, Switch Spraying, or Proprietary Fabrics like InfiniBand):** Rejected because requiring specialized switch ASIC features (packet trimming, INT, credit-based flow control, or proprietary interconnects) couples transport performance to expensive, single-vendor switch hardware and breaks portability across multi-vendor data centers and vendor clouds. MetaRoCE deliberately requires only ubiquitous ECMP and ECN.
3. **Opening Dozens of Parallel RoCEv2 QPs per Node Pair to Simulate Multipathing:** Rejected because each QP consumes NIC cache state and runs an independent congestion loop unaware of sibling QPs, causing NIC state bloat at scale and unfair/oscillatory congestion responses during incast.

### Downsides & Operational Costs Accepted
- **Higher Endpoint / NIC Complexity:** Pushing ordering, per-path telemetry (RTT, ECN, windows), 256-bit SACK tracking, and receiver rate allocation to the NIC requires programmable or updated fixed-function NIC silicon rather than off-the-shelf legacy RoCEv2 NICs.
- **Per-Packet Header Overhead:** Every packet must carry self-describing placement metadata (target address for Writes or buffer-match info for Sends) plus per-path sequence metadata so out-of-order packets can land without reorder buffers.
- **Ecosystem Adoption Lead Time:** Although `libsoftmetaroce` runs on commodity Linux UDP sockets and AMD Pensando hardware is validated, achieving fleet-wide multi-vendor interoperability requires industry adoption via OCP and running the compliance suite across multiple NIC vendors.
- **Long-Haul ("Scale-Across") Tuning Still Evolving:** While intra-DC scale-out is validated, sharing contended long-haul links over millisecond RTTs and keeping receiver rate hints accurate across mixed-speed networks and variable storage/KV-cache I/O sizes remains active engineering work.

### Industry & Cross-Company Comparison
- **Industry Standard (Ultra Ethernet Consortium / UEC & InfiniBand):** MetaRoCE shares philosophical DNA with Ultra Ethernet (packet spraying over lossy Ethernet, out-of-order placement, endpoint congestion telemetry), whereas NVIDIA InfiniBand relies on link-layer credit-based flow control in a homogeneous fabric. MetaRoCE differentiates itself by contributing a full open spec, `libsoftmetaroce` reference software, and compliance suite directly to OCP (complementing OCP's ESUN initiative) while preserving RDMA Verbs compatibility.
- **Peer Comparison in This Repo:** Compare with **Cloudflare's Infire** ([`06-cloudflare/02-infire-rust-inference-engine.md`](../06-cloudflare/02-infire-rust-inference-engine.md)), which transfers multi-gigabyte KV caches across disaggregated prefill/decode GPU nodes over RDMA (Mooncake over InfiniBand) where 8x 400 Gb/s links are the bottleneck; and **Meta's AI Storage Blueprint** ([`./02-ai-storage-blueprint-at-scale.md`](./02-ai-storage-blueprint-at-scale.md)), where receiver-driven rate hints in MetaRoCE are explicitly noted as a future solution for storage and KV-cache read incast.

## 4. Core Concepts Explained

### Concept 1: Native Out-of-Order Placement (Zero Reorder Buffer)
- **Mechanics:** Traditional transports assume a byte stream or ordered message stream; if packet 5 arrives before packet 4, the receiver holds packet 5 in a reorder buffer until packet 4 arrives. MetaRoCE embeds full destination placement info inside every packet (memory offset for RDMA Write, receive-buffer match key for RDMA Send) so the NIC DMA-writes each packet directly into its final GPU/host memory slot upon arrival.
- **Invariants:** Application completion notifications are only raised once all packets of a message/collective step have landed, even though physical memory writes happen out of order.
- **Failure Modes:** If a NIC fails to parse or validate destination match tokens, rogue/stale packets could corrupt memory—making hardware-enforced protection domains and strict sequence/key validation critical.
- **When to Use:** Multiplane or ECMP-sprayed fabrics where packet reordering is a feature, not a bug, and NIC buffer SRAM cannot afford megabytes of per-connection reorder memory.

### Concept 2: Per-Path Telemetry & ECMP Entropy Spraying
- **Mechanics:** Switches hash the 5-tuple (including UDP source port) to pick an ECMP link. MetaRoCE assigns a set of distinct UDP source ports to one connection, making each port a first-class logical path with its own RTT estimate, ECN counter, and congestion window.
- **Invariants:** Packets sharing the same logical path (UDP source port) generally traverse the same physical switch path and therefore stay ordered relative to one another—preserving the signal needed for loss detection.
- **Failure Modes:** If a switch hashes poorly (hash polarization) or rebalances ECMP mid-flight, a single path can temporarily reorder; MetaRoCE's direct placement absorbs that reordering safely while only retransmitting genuine gaps.
- **When to Use:** Large Clos and multiplane AI topologies where single-flow hashing causes severe link underutilization and "elephant flow" collisions.

### Concept 3: 256-Bit Selective Acknowledgment (SACK) Bitvectors
- **Mechanics:** Instead of acknowledging only a cumulative sequence number (which either hides which packets arrived or triggers redundant resends), each ACK carries a 256-bit bitmask representing the arrival status of up to 256 packets on that logical path.
- **Invariants:** Because packets on a single logical path follow one ECMP route, a `0` bit followed by `1` bits in that path's bitvector is high-confidence evidence of loss rather than cross-path skew.
- **Failure Modes:** Under extreme burst loss (>256 packets in flight on a single path), the bitvector window saturates and falls back to timeout/tail recovery.
- **When to Use:** High-bandwidth-delay-product transports running over lossy networks where fast, surgical single-packet retransmission prevents collective barrier stalls.

### Concept 4: Hybrid Sender ECN-AIMD + Receiver Fair-Share Rate Hints
- **Mechanics:** Pure sender-side congestion control (like TCP CUBIC or DCQCN) reacts slowly to sudden *incast* (many-to-one bursts common in all-to-all collectives and storage reads) because each sender must probe blindly. In MetaRoCE, the receiver knows its total inbound NIC bandwidth and how many senders are actively transmitting to it, so it stamps a computed fair-share rate hint into every returning ACK while senders still react to per-path ECN marks.
- **Invariants:** Aggregate inbound rate converges to link capacity within 1–2 RTTs while ECN trims specific congested intermediate fabric links.
- **Failure Modes:** If senders ignore hints or if network bottlenecks sit mid-fabric (not at the receiver NIC), sender-side ECN-AIMD must still throttle congested paths.
- **When to Use:** Collective communications (`all-to-all`), parameter-server/KV-cache fan-in, and distributed storage reads prone to many-to-one incast.

## 5. Interview Angle & Study Material

### How to Frame This in a System Design Interview
- **When to Bring This Up:** Any interview involving distributed ML training clusters, GPU networking fabrics, RDMA vs. TCP, multi-tenant high-throughput data centers, or mitigating tail latency in scatter-gather / collective operations (`all-reduce`, `all-to-all`, KV-cache transfer).
- **30-Second Pitch:** *"At Meta's scale—hundreds of thousands of GPUs—standard RoCEv2 breaks down because it forces commodity Ethernet to act lossless via PFC and demands in-order delivery, which disables packet spraying across multiplane fabrics. MetaRoCE fixes this by keeping switches dumb—only standard ECMP and ECN—and moving intelligence to the NIC: direct out-of-order memory placement with zero reorder buffer, per-packet spraying across UDP source ports, 256-bit per-path SACKs, and hybrid sender-ECN plus receiver fair-share hints. On a 64-node cluster, it keeps ~86% throughput even at 1% packet loss where standard RoCE collapses."*
- **Key Metrics to Cite:** Hundreds of thousands of GPUs (targeting 1M); ~86% throughput at 1% loss; useful bandwidth maintained at 10% loss; linear scaling on 4-plane and 8-plane topologies up to 4,000 concurrent connections; 1–2 RTT incast convergence; 256-bit SACK bitvector.

### Common Interviewer Follow-Up Questions & Answers
1. **Q:** *Why can't we just enable packet spraying in standard RoCEv2 to utilize multiplane fabrics?*
   **A:** Standard RoCEv2 expects in-order delivery. If you spray packets across paths with slightly different queue depths, packets arrive out of order, triggering spurious loss-recovery/retransmissions or requiring huge hardware reorder buffers on the NIC. MetaRoCE solves this by embedding destination placement metadata in every packet (both Writes and matched Sends) so packets land directly in target memory regardless of arrival order, while tracking sequence gaps *per logical path* via a 256-bit SACK bitvector.
2. **Q:** *How does MetaRoCE distinguish packet reordering from actual packet loss without a reorder buffer?*
   **A:** MetaRoCE separates a single connection into many logical paths, each using a distinct UDP source port for ECMP hashing. Because packets sharing the same UDP source port follow the same physical route, they stay ordered relative to one another. Therefore, a gap in *that specific path's* 256-bit SACK bitvector means a packet was genuinely dropped on that path, triggering immediate surgical retransmission without stalling sibling paths.
3. **Q:** *Why did Meta combine sender-driven ECN-AIMD with receiver-driven rate hints instead of choosing just one?*
   **A:** Each solves a different bottleneck. Receiver-driven fair-share hints eliminate incast slow-starts at the destination NIC—when 100 GPUs or storage servers burst to one receiver, the receiver tells each sender its exact bandwidth share in 1–2 RTTs. However, congestion can also occur inside the network fabric (e.g., an oversubscribed spine link shared by unrelated flows), which the receiver cannot directly measure; per-path sender ECN-AIMD detects fabric congestion and steers packets off hot paths.
4. **Q:** *Why did Meta decouple Queue Pairs into "streams above, paths below"?*
   **A:** Traditional RDMA ties ordering and congestion state to each QP, forcing collectives to open dozens of QPs per node pair. That bloats NIC memory and creates blind, uncoordinated congestion windows. MetaRoCE lets one unified connection carry many independent ordered streams for collectives while sharing one coordinated multi-path congestion controller underneath.

### Study Flashcards & Quiz Prompts
1. **Prompt / Front:** What two—and only two—features does MetaRoCE require from Ethernet fabric switches, and what legacy RoCE mechanism does it eliminate?
   **Answer / Rubric:** Requires only **ECMP** (multipath hashing) and **ECN marking** (congestion signaling). Eliminates **PFC (Priority-based Flow Control)** / lossless Ethernet pause frames, packet trimming, INT, and switch-side spraying.
2. **Prompt / Front:** How does MetaRoCE achieve 1–2 RTT convergence during severe incast without waiting for slow sender probing?
   **Answer / Rubric:** Every ACK carries a **receiver-driven fair-share rate hint** indicating the inbound bandwidth share allocated to that sender, allowing senders to jump straight to their fair rate rather than ramping blindly, while per-path ECN-AIMD handles mid-fabric hot spots.
3. **Prompt / Front:** Explain how MetaRoCE handles both RDMA Writes and two-sided RDMA Sends out of order.
   **Answer / Rubric:** RDMA Writes carry their memory destination address in every packet; RDMA Sends carry a match tag to a pre-posted receive buffer so they land directly in memory even if earlier messages have not arrived—avoiding extra round-trips and allowing collective libraries (like RCCL) to keep using two-sided semantics.
4. **Prompt / Front:** What is `libsoftmetaroce` and why did Meta build it alongside hardware validation on AMD Pensando NICs?
   **Answer / Rubric:** `libsoftmetaroce` is an open-source Linux software reference implementation running over standard UDP sockets (plus a DPDK-optimized variant). It serves as the authoritative behavioral model for silicon vendors and powers Meta's unified OCP compliance test suite.

### Small-Scale & Side-Project Adaptation
- **Don't Build Custom NIC Protocols for Small Clusters:** A 1–3 person team or small startup running 1–32 GPUs on a cloud provider or single rack should **not** implement custom RDMA transports. Use standard NCCL/RCCL over **EFA** (AWS, which similarly uses SRD—Scalable Reliable Datagram—for out-of-order multipathing), **RoCEv2** on managed provider fabrics, or plain **TCP/gRPC** for inference RPCs.
- **Actionable Patterns You Can Apply Today:**
  1. **Multi-Flow ECMP Striping in User Space:** When saturating multi-NIC or multi-path cloud links (e.g., object storage uploads or distributed KV transfers), open multiple parallel TCP/QUIC streams with distinct source ports so ECMP hashes traffic across links rather than saturating one path.
  2. **Receiver-Guided Pacing for Incast:** In scatter-gather services or worker pools where $N$ workers write back to 1 aggregator, have the aggregator return an explicit concurrency/rate lease or token-bucket budget in response headers—preventing fan-in collapse without kernel changes.
  3. **Use `libsoftmetaroce` / RDMA Verbs Emulation for Learning:** Experiment with `libsoftmetaroce` over standard UDP sockets on Linux VMs to study out-of-order SACK logic and per-path congestion telemetry without specialized SmartNIC hardware.
