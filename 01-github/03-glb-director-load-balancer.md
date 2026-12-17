# GLB: GitHub’s open source load balancer

- **Company:** GitHub
- **Blog Index:** https://blog.github.com/engineering/infrastructure/
- **Primary Source Article:** [GLB: GitHub’s open source load balancer](https://blog.github.com/engineering/infrastructure/glb-director-open-source-load-balancer/)
- **Published:** 2018-08-08
- **Themes:** Networking / Edge / Service Mesh, Reliability
- **Scale / Domain:** Tens of thousands of requests/sec at GitHub's bare-metal edge (web, git, and internal HA MySQL clusters); 10G+ NIC line-rate packet processing on commodity hardware; 65k-row (~512 KB) forwarding tables

---

## 1. The Problem & Trigger ("Why did they change?")

### Context & Scale
GitHub operates on bare-metal datacenters ("GitHub's metal cloud") serving tens of thousands of requests per second across public web traffic, Git traffic, and critical internal systems such as high-availability MySQL clusters. To scale a single public or internal IP address beyond what a single L7 proxy (`haproxy` or `nginx`) machine can handle, GitHub needs a Layer 4 load-balancing tier that fans traffic out across many proxy machines while minimizing connection drops during deploys, scaling events, or hardware failures.

### Bottlenecks & Failure Modes
1. **Pure Router ECMP Connection Drops:**
   - Announcing the same IP from $N$ proxy servers via BGP lets stateless routers spread connections with Equal-Cost Multi-Path (ECMP) consistent hashing.
   - *Failure mode:* Whenever a proxy server is added, removed, or a network path changes, the router's stateless consistent hash rebalances roughly $1/N$ of flows (e.g., $1/3$ when scaling from 2 to 3 servers). Because routers hold no TCP connection state, in-flight packets arrive at a new proxy that has no kernel TCP socket for them and reset/fail.
2. **Stateful LVS Director Scaling & Sync Overhead:**
   - Adding a stateful Linux Virtual Server (LVS) director tier tracks connection-to-backend mappings in memory so proxy changes don't break flows—but **adding or removing a director** causes the same ECMP problem on the director tier itself.
   - Workarounds like multicast connection-table synchronization add propagation lag and **duplicate connection state** across every director node as well as the backend proxies' Linux TCP stacks.
3. **IPIP Encapsulation & Router Slow Path:**
   - Traditional LVS uses IP-in-IP (`IPIP`) encapsulation. Encoding extra hop/fallback metadata in IP Options caused datacenter routers to kick packets off ASIC hardware into software ("Layer 2 slow path"), collapsing throughput from **millions to thousands of packets per second**.
   - Commodity datacenter NICs also cannot inspect inner headers inside `IPIP` packets, preventing per-flow RX-queue RSS spreading on backend proxies.
4. **Kernel Networking Overhead Under Floods/DDoS:**
   - Standard kernel packet paths struggle to sustain 10G+ line-rate forwarding on commodity CPUs during DDoS floods without turning the load balancer into a bottleneck.

### Trigger for Change
GitHub wanted a Layer 4 load balancer running on **commodity datacenter servers** (no specialized appliances or physical wiring) that eliminates *all* TCP flow state from the director tier, scales horizontally at 10G+ line rate, supports graceful proxy drains/failovers without dropping active TCP connections, and works cleanly with standard NIC hardware hashing.

---

## 2. The Solution & Architecture ("What did they introduce?")

### Core Components & Patterns
1. **Stateless `glb-director` (DPDK + SR-IOV Flow Bifurcation):**
   - Rewritten in userland using **DPDK (Data Plane Development Kit)** to bypass the Linux kernel and run at 10G+ NIC line rate across CPU cores via the **DPDK Packet Distributor** pattern.
   - Uses **SR-IOV flow bifurcation** on commodity bonded NICs: traffic destined to GLB VIPs is steered to a Virtual Function (VF) consumed by DPDK, while normal host management/control traffic stays on the Physical Function (PF) handled by the Linux kernel.
   - Inspects inner layers of inbound IPv4/IPv6 TCP packets—and inbound **ICMP Fragmentation Required** messages for Path MTU Discovery (PMTUD)—to hash flows consistently without storing per-connection state.
2. **Rendezvous-Hashing 65k-Row Binary Forwarding Table:**
   - Each director holds an identical, statically computed **65k-row flat binary array (~512 KB per table)** in RAM.
   - Each row stores a `(primary_proxy_ip, secondary_proxy_ip)` pair chosen via **Rendezvous Hashing** (hash server IP + row index, sort, take top two), guaranteeing: (a) relative ordering stability when servers are added/removed, (b) zero shared state beyond server IPs, (c) no duplicate server in any row, and (d) even primary/secondary distribution.
3. **Generic UDP Encapsulation (GUE) + Flow-Hashed Source Ports:**
   - Replaces `IPIP` + IP Options with **GUE** (standard layer atop Foo-over-UDP / FOU).
   - Encapsulates the client's IP packet inside a datacenter UDP packet and places the ordered hop list (`Hop 0`, `Hop 1`, ..., `Hop N`, `Next hop idx`) inside **GUE private data**.
   - Sets the outer **UDP source port** to a per-connection hash so datacenter ECMP switches and backend NIC RX queues spread packets evenly across links and CPU cores.
4. **"Second Chance" Netfilter / `iptables` Module on Proxies:**
   - Every backend proxy runs a custom Netfilter module (`iptables` target) plus Linux 4.x `fou` kernel GUE support.
   - On receiving a GUE packet, the proxy checks whether the inner TCP packet matches an established local Linux TCP socket (or is a `SYN` for a new connection). If valid locally, it strips GUE via `fou` and delivers it to `haproxy`/`nginx`; if unknown locally, it increments the GUE hop index and forwards the GUE packet to the **secondary** proxy—giving in-flight connections a "second chance" using the proxy's own TCP stack as the single source of truth.
5. **Direct Server Return (DSR):**
   - Outbound response packets go straight from the backend proxy to the client over the network—bypassing `glb-director` entirely.
6. **`glb-healthcheck` & State-Based Graceful Draining:**
   - `glb-healthcheck` continuously probes each proxy's GUE tunnel and HTTP health port.
   - Proxies transition across `active`, `draining`, and `filling` states (with **at most one proxy non-active at a time**). Draining or healthcheck failure simply **swaps primary and secondary** in the forwarding table, directing new `SYN`s to the new primary while giving existing connections a second-chance hop back to the draining/recovering host.
7. **Scapy + DPDK EAL Test Harness:**
   - Leverages DPDK's Environment Abstraction Layer (`EAL`) with a `libpcap`-backed Linux Virtual Ethernet (`veth`) pair so Python **Scapy** tests inject crafted IPv4/IPv6/ICMP packets and assert exact GUE output packets end-to-end in CI.

### Data Flow & Lifecycle
1. **Ingress at Router -> Director:** External client sends a TCP packet to the VIP. BGP/ECMP routers hash the packet and deliver it to any `glb-director` host.
2. **Stateless Table Lookup & GUE Encapsulation:** `glb-director` (via DPDK VF) hashes the packet's 5-tuple (or inner ICMP payload) into an index (`0..65,535`) of the 512 KB forwarding table, reads `(Primary, Secondary)`, wraps the packet in GUE with both hops in private data and a connection-hashed UDP source port, and sends it to `Primary`.
3. **Proxy "Second Chance" Evaluation:**
   - *Normal / New `SYN` case:* `Primary` sees either a `SYN` or an established local kernel TCP socket -> decapsulates GUE via kernel `fou` -> `haproxy`/`nginx` processes request -> sends response directly to client via **DSR**.
   - *Rebalance / Drain / Healthcheck Flake case:* Suppose `Primary` just changed (e.g., new proxy added or old proxy draining). `Primary` sees a non-`SYN` packet with no matching local socket, forwards the GUE packet to `Secondary` (`Hop 1`), which *does* own the established TCP socket -> processes and returns via DSR without dropping the connection.

### Before vs. After Comparison
| Dimension | Before (Pure ECMP / Stateful LVS + IPIP) | After (GLB Director + GUE + Proxy Second Chance) |
|---|---|---|
| **Director Flow State** | Stateful LVS tables duplicated across every director (with multicast sync lag) | **100% stateless** director tier; only a static 512 KB (65k-row) table in RAM |
| **Proxy Scaling & Drain** | Pure ECMP drops ~1/N active connections; LVS breaks on simultaneous director + proxy changes | Rendezvous hashing + `(Primary, Secondary)` swap routes new `SYN`s to new node while forwarding existing flows to old node |
| **Encapsulation Format** | `IPIP` + IP Options triggered router "Layer 2 slow path" (millions -> thousands pps) & blocked NIC RSS | **GUE (UDP)** hides hop list in private data; outer UDP src port enables ECMP + NIC RX queue hashing |
| **Packet Processing Speed** | Linux kernel path struggled under DDoS / high PPS | **DPDK userland** with SR-IOV flow bifurcation achieves **10G+ line rate** on commodity NICs |
| **Testing & Verification** | Hard to unit-test low-level NIC packet forwarding | DPDK EAL `libpcap` + `veth` + Python **Scapy** packet-level integration tests |

### Architecture & Interaction Diagram

```mermaid
flowchart LR
    Client["External Client<br/>(Web / Git / MySQL)"] -->|"1. TCP Packet to VIP"| Router["BGP / ECMP Router<br/>(Stateless L3 Hash)"]
    Router -->|"2. Any Healthy Director"| Dir["GLB Director<br/>(DPDK VF + SR-IOV Flow Bifurcation)"]
    Dir -->|"3. Lookup 65k-Row Table<br/>(512 KB Rendezvous Hash)"| Pri["Primary Proxy<br/>(Netfilter + fou GUE + HAProxy/Nginx)"]
    Pri -->|"4a. If Unknown Flow:<br/>Forward GUE to Secondary"| Sec["Secondary Proxy<br/>(Owns Established TCP Socket)"]
    Pri -->|"4b. Known Flow / SYN:<br/>Direct Server Return (DSR)"| Client
    Sec -->|"5. Decapsulate & Serve:<br/>Direct Server Return (DSR)"| Client
    HC["glb-healthcheck"] -.->|"Swaps Primary/Secondary<br/>on Failure or Drain"| Dir
```

```mermaid
sequenceDiagram
    participant C as "Client"
    participant D as "GLB Director (Stateless)"
    participant P_new as "New Primary (Draining/Filling)"
    participant P_old as "Old Primary (Now Secondary)"

    Note over D,P_old: "Proxy P_old transitions to draining: Director swaps (P_old, P_new) -> (P_new, P_old)"
    C->>D: "Packet for EXISTING TCP flow"
    D->>P_new: "GUE Encap [Hop0=P_new, Hop1=P_old]"
    P_new->>P_new: "Netfilter check: Not SYN & no local socket"
    P_new->>P_old: "Second-chance forward GUE to Hop1 (P_old)"
    P_old-->>C: "Decapsulates via fou, serves via DSR (zero drop!)"
    C->>D: "SYN packet for NEW TCP flow"
    D->>P_new: "GUE Encap [Hop0=P_new, Hop1=P_old]"
    P_new-->>C: "Accepts SYN locally, serves via DSR"
```

---

## 3. Why This Choice & Trade-offs ("Why this over alternatives?")

### Alternatives Considered & Why Rejected
1. **Pure Router ECMP Directly to Proxies:**
   - *Why rejected:* Any change to the proxy pool or network path immediately breaks ~1/N active TCP connections because stateless routers cannot preserve existing flows across backend membership changes.
2. **Stateful LVS Directors with Multicast State Sync:**
   - *Why rejected:* Duplicates per-connection flow tables across both directors and proxy kernels, suffers from multicast state-propagation races when directors and proxies scale simultaneously, and relies on `IPIP` encapsulation that lacks NIC RX-queue hashing and hits router slow paths when carrying extra metadata.
3. **Custom Hardware Load Balancers / IP Options Metadata:**
   - *Why rejected:* GitHub required running on commodity bare-metal servers without proprietary hardware, and IP Options forced datacenter routers onto software slow paths (dropping throughput from millions to thousands of packets per second).

### Downsides & Operational Costs Accepted
- **Single-draining-proxy constraint (in the 2-hop table):** Because each 65k-row entry stores only `(Primary, Secondary)`, at most **one** proxy host per pool can be in `draining` or `filling` state at a time (though the GUE private header already supports `Hop 0..Hop N` for future N-hop expansion).
- **Custom kernel/Netfilter dependency on proxies:** Backend proxy servers must run Linux 4.x+ `fou` GUE support and GitHub's custom Netfilter/`iptables` second-chance module.
- **DPDK operational complexity:** Running userland DPDK requires SR-IOV flow bifurcation setup on NICs and specialized testing harnesses (Scapy + `libpcap` EAL), plus careful CPU core partitioning (Packet Distributor).
- **Static table updates require synchronized distribution:** Directors stay stateless only if all directors share matching forwarding tables; while table changes are infrequent, rolling out table updates must remain consistent across directors.

### Industry & Cross-Company Comparison
- **GitHub (`GLB Director`) vs. Google (`Maglev`) / Facebook (`Katran`):** Google's Maglev and Meta's Katran (XDP/eBPF) solve the same L4 ECMP-resilience problem. Maglev uses consistent hashing with a ~65k lookup table (similar size to GLB's 65k rows) *plus* local connection tracking on Maglev servers; Katran uses eBPF/XDP with LRU connection maps. GLB goes even further on director statelessness by **storing zero per-flow state in the director** and delegating fallback state entirely to the backend proxies' own TCP stacks via GUE second-chance forwarding.
- **GitHub (`GLB`) vs. Stripe (`Custom Data Plane Proxy`):** Stripe built a custom high-performance distributed proxy targeting L7/service-mesh reliability (99.9995%), whereas GLB sits at L4 in front of L7 proxies (`haproxy`/`nginx`) to scale a single VIP across bare-metal servers.

---

## 4. Core Concepts Explained

### Concept 1: Rendezvous Hashing (Highest Random Weight) for Forwarding Tables
- **Mechanics:** Given a row index $r \in [0, 65535]$ and candidate server IPs $\{S_1, \dots, S_k\}$, compute $h(r, S_i)$ for each server, sort descending, and pick the top two as `(Primary, Secondary)`.
- **Invariants:** Adding or removing server $S_j$ never alters the relative order of remaining servers; every row contains distinct servers; distribution across servers is uniform. Precomputing 65k rows into a flat 512 KB array turns runtime packet routing into an $O(1)$ array index lookup.
- **When to Use:** Whenever you need minimal key/flow movement during membership changes without maintaining a distributed hash ring or per-flow state.

### Concept 2: Stateless Director + Stateful Backend ("Single Source of Truth")
- **Mechanics:** Rather than keeping a shadow connection table in the load balancer, let the backend server's own OS TCP stack determine whether an incoming packet belongs to an existing connection, and attach a fallback target (`Secondary`) inside the packet header.
- **Why It Matters:** Eliminates split-brain state, multicast sync lag, and memory exhaustion in the L4 tier—making the director tier trivially scale horizontally and immune to flow-table exhaustion during SYN floods.

### Concept 3: Generic UDP Encapsulation (GUE) & Direct Server Return (DSR)
- **Mechanics:** GUE wraps an IP packet inside a standard UDP packet (`IP -> UDP -> GUE -> Inner IP -> TCP`), storing GLB's fallback hop list in GUE's variable private-data header. On egress, the proxy replies directly to the client's IP using the VIP (`DSR`), skipping the director.
- **Benefits:** Routers and NICs treat encapsulated traffic as ordinary UDP flows—hashing the outer UDP source port across ECMP datacenter links and NIC RX queues—while DSR cuts director outbound bandwidth by orders of magnitude for read/egress-heavy workloads.

### Concept 4: DPDK Kernel Bypass & SR-IOV Flow Bifurcation
- **Mechanics:** Traditional kernel networking pays per-packet interrupt, `sk_buff` allocation, and context-switch overhead. DPDK polls NIC queues directly from userland memory. SR-IOV splits one physical NIC into a Physical Function (PF, still managed by Linux for SSH/control/healthchecks) and Virtual Functions (VFs, owned exclusively by DPDK for VIP traffic).
- **When to Use:** Edge L4 routers, firewalls, and DDoS mitigators needing 10G–100G+ line-rate packet forwarding on standard x86 servers.

---

## 5. Interview Angle & Study Material

### How to Frame This in a System Design Interview
- **When to bring it up:** Questions about *"Design a Layer 4 load balancer at global/datacenter scale"*, *"How do you scale a single VIP across multiple proxies without dropping TCP connections?"*, or *"Design edge ingress for high-throughput Git/Web traffic."*
- **30-second pitch:** *"Routers use stateless ECMP hashing, which drops 1/N active TCP connections whenever a proxy is added or removed. Traditional LVS fixes this by tracking flow state on directors, which duplicates state and breaks when directors scale. GitHub's GLB Director keeps the director 100% stateless using a 512 KB 65k-row Rendezvous-hashed table mapping each flow to a `(Primary, Secondary)` proxy pair, encapsulated in GUE (UDP) at 10G+ line rate via DPDK. If a packet hits a proxy that doesn't own the TCP socket, a Netfilter module forwards it to the Secondary—giving active connections a 'second chance' while outbound replies bypass the director via DSR."*
- **Key metrics & artifacts to cite:** 65k-row (~512 KB) forwarding table, GUE over UDP (fixing `IPIP` + IP Options router slow path), DPDK + SR-IOV flow bifurcation, DSR, Netfilter `iptables` second-chance module, Scapy + `veth` testing.

### Common Interviewer Follow-Up Questions & Answers
1. **Q:** *If `glb-director` is completely stateless, how do active TCP connections survive when a new proxy server is added or an old one is drained?*
   **A:** Every entry in the 65k-row Rendezvous-hashed table specifies both a `Primary` and a `Secondary` proxy. When adding a proxy (`filling`), it becomes `Primary` for ~1/N rows while the old `Primary` shifts to `Secondary`. When draining, `Primary` and `Secondary` are swapped. New `SYN` packets hit the new `Primary` and establish there; in-flight packets for existing flows arrive at the new `Primary`, fail the local TCP socket lookup in the proxy's Netfilter module, and are forwarded via GUE to the `Secondary` proxy that actually holds the TCP socket.
2. **Q:** *Why did GitHub choose GUE (UDP encapsulation) over standard IPIP tunneling?*
   **A:** Two reasons: (1) Encoding secondary-hop metadata in `IPIP` required IP Options, which caused datacenter routers to drop packets onto a software "Layer 2 slow path" (reducing speed from millions to thousands of packets/sec); (2) Commodity NICs cannot hash inside `IPIP` headers for RSS RX-queue spreading. With GUE, hop metadata sits cleanly in GUE private data inside standard UDP, and the outer UDP source port carries a per-flow hash for both datacenter ECMP and NIC RX queues.
3. **Q:** *How do Path MTU Discovery (PMTUD) / ICMP errors work when TCP packets are encapsulated and directors are stateless?*
   **A:** Inbound `ICMP Fragmentation Required` messages contain the original IP/TCP packet header inside their payload. `glb-director` peeks into the inner layers of the ICMP packet to hash on the original flow 5-tuple, ensuring the ICMP error reaches the exact proxy holding that TCP connection.
4. **Q:** *What is the limitation of GLB's `(Primary, Secondary)` design during operations?*
   **A:** Because each table row stores only two hops (`Primary` and `Secondary`), at most one proxy in a pool can safely be in `draining` or `filling` state at a time—though the GUE private header format already supports an arbitrary hop array (`Hop 0..Hop N`) for future multi-node drains.

### Study Flashcards & Quiz Prompts
1. **Prompt / Front:** What are the 4 invariants Rendezvous Hashing satisfies for GLB's 65k-row forwarding table?
   **Answer / Rubric:** (1) Relative order of existing servers is preserved on membership changes; (2) Ordering is computable purely from the server IP list with zero flow state; (3) Each server appears at most once per row (Primary != Secondary); (4) Every server appears approximately equally in both Primary and Secondary columns.
2. **Prompt / Front:** How do DPDK and the Linux kernel share a single physical NIC on a GLB Director host?
   **Answer / Rubric:** Via **SR-IOV flow bifurcation**: the NIC exposes a Physical Function (PF) to the Linux kernel for normal host traffic and Virtual Functions (VFs) to userland DPDK for VIP-destined load-balanced traffic.
3. **Prompt / Front:** Why is Direct Server Return (DSR) especially effective in GLB's architecture?
   **Answer / Rubric:** Inbound requests are typically small compared to outbound payloads (like Git clones or web assets). Returning packets directly from proxies to clients avoids traversing `glb-director` on egress, cutting director bandwidth and CPU load dramatically.

### Small-Scale & Side-Project Adaptation
- **For a 1–3 person team:**
  - Do **not** run bare-metal DPDK, custom Netfilter modules, or GUE encapsulation yourself. On cloud providers, use **NLB / Cloud Load Balancing / Cloudflare Spectrum**, which implement Maglev/GLB-style stateless L4 balancing behind the scenes.
  - On self-hosted VMs/Kubernetes bare metal, start with **MetalLB (BGP/ECMP mode)** or **Cilium eBPF LoadBalancer** (with DSR mode enabled when needed), and rely on **graceful `SO_LINGER` / readiness probe draining** at the L7 proxy (`nginx`/`Envoy`/`HAProxy`) to finish in-flight connections during deploys.
