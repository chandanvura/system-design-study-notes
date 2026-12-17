# Single-tenant Titus: VM-level isolation on a multi-tenant container platform

- **Company:** Netflix
- **Blog Index:** https://netflixtechblog.com/
- **Primary Source Article:** [Single-tenant Titus: VM-level isolation on a multi-tenant container platform](https://netflixtechblog.com/single-tenant-titus-vm-level-isolation-on-a-multi-tenant-container-platform-6d8b1909d163)
- **Published:** 2026-10-22
- **Themes:** Compute / Scheduling / Orchestration, Reliability / Resilience / Migrations
- **Scale / Domain:** Netflix's Kubernetes-based Titus platform launching millions of containers per week across tens of thousands of EC2 instances in multiple AWS regions, isolating noisy-neighbor-sensitive stateful streaming (e.g., Apache Flink) and edge services on dedicated VMs without changing developer APIs.

---

## 1. The Problem & Trigger ("Why did they change?")

### Context & Scale
**Titus** is Netflix's multi-tenant, Kubernetes-based container platform launching millions of containers weekly across tens of thousands of AWS EC2 instances. By packing multiple teams' containers onto large shared hosts, Titus achieves high fleet utilization while freeing application teams from managing hosts, kernels, or patching.

### Bottlenecks & Failure Modes
Shared Linux-kernel isolation (`cgroups`, namespaces, `seccomp`, AppArmor, CFS, `iocost`, HTB traffic shaping) fences software quotas—but **cannot partition shared physical hardware**:

1. **Unfenced hardware resources:** Co-located containers share the **Last-Level Cache (LLC)**, memory bus/bandwidth, NUMA interconnects, TLB shootdowns, disk device queues, and package thermal/power budgets. A noisy neighbor pulling heavy memory bandwidth evicts a victim's cache lines and spikes tail latency even while both stay strictly inside CPU/memory cgroup limits.
2. **Kernel lock & softirq amplification (worst culprit: networking):** Per-container network shaping uses **Hierarchical Token Bucket (HTB)**, which guards accounting under a global lock. A neighbor sending a flood of small packets exhausts cores' `softirq` budgets and triggers HTB lock contention, starving innocent co-tenants and causing TCP retransmits.
3. **Catastrophic recovery cost for stateful streaming jobs:** Real-time stateful pipelines (e.g., Managed Apache Flink, streaming connectors, logging/telemetry pipelines) hold large in-memory state. Even brief neighbor interference causes them to fall behind, triggering **minutes-long checkpoint recovery** and on-call pages.
4. **Limits of shared-kernel tuning & anti-affinity:** Despite prior investments (predictive CPU core pinning, eBPF run-queue latency detection, `Mount Mayhem` lock fixes), shared-kernel tuning only narrows the gap. Meanwhile, spreading sensitive pods via anti-affinity + strict disruption budgets left **stranded fragmentation** across large hosts and blocked cluster defragmentation/patching.

### Trigger for Change
Application teams moving sensitive Flink/streaming workloads back to raw EC2 faced a "one-way door" and had to re-assume host patching, instance selection, and scaling overhead. Netflix needed VM-level hardware isolation *inside* Titus—preserving the exact same API, deployment pipeline, and platform-owned host patching.

---

## 2. The Solution & Architecture ("What did they introduce?")

### Core Components & Patterns
**Single-tenant Titus** gives an eligible container task its own right-sized EC2 instance managed completely by the Titus platform team:

1. **Federation Allowlist & Placement Envelope:**
   - The **Titus Federation** layer (above individual regional cells) governs eligibility via a platform-controlled **allowlist** (teams opt in via a single-tenant workload group, *not* a free self-serve API boolean that would erode fleet density).
   - Federation tags eligible tasks as single-tenant and assigns an allowed list of EC2 instance families to guarantee consistent hardware profiles.
2. **Just-In-Time, Right-Sized Node Autoscaling:**
   - On a pending single-tenant pod, the autoscaler selects and launches the **smallest matching EC2 instance** from the task's allowed families that fits its requested CPU, memory, and GPU—minimizing unused slack.
   - Single-tenant node pools pin a platform-managed Titus host AMI (using **non-metal** instances for faster boot vs. multi-tenant bare-metal hosts) and support **drift-based patching** ("mutable" live patching without container disruption, plus "immutable" AMI updates for new launches).
3. **One-Task-Per-Node Scheduler Enforcement:**
   - **Pod anti-affinity** prevents colocation with any other workload pod.
   - **Node taints & tolerations** keep multi-tenant pods off dedicated nodes.
   - **Non-preemptible priority class** exempts single-tenant pods from eviction/preemption (and disabling Kubernetes preemption logic on single-tenant pools fixed a major autoscaling scheduling bottleneck!).
   - **Consolidation / repacking disabled:** Single-tenant nodes are never defragmented/relocated; vacated nodes use two-stage termination (allowing reuse by pending deploys before teardown).
4. **Launch-Latency Mitigations:**
   - Because every single-tenant task pays fresh EC2 boot + image pull (tens of seconds vs. few seconds on warm shared hosts) and heterogeneous instance shapes ruin warm-pool hit rates, Netflix pairs curated shape menus/targeted pre-warming with **lazy OCI image pulling (`stargz` / `SOCI`)**, **CRIU checkpoint/restore**, and disabling unnecessary preemption checks.
5. **Differential Noisy-Neighbor Benchmark (PSI-Grounded):**
   - Measures isolation quantitatively by co-locating a reference app against a `havoc` container (XDP UDP flood, pointer-chasing + `STREAM` cache/memory thrash, `fsync` storms, `stress-ng`, `GPU-burn`), gated on kernel **Pressure Stall Information (PSI)** (`cpu_some`/`mem_some`) to prove true contention, scoring weighted throughput + P99 latency efficiency.

### Data Flow & Lifecycle
1. An allowlisted team deploys a job targeting a single-tenant workload group using the **standard Titus API** (zero code/API changes).
2. **Titus Federation** intercepts placement, tags the task single-tenant, and binds its allowed EC2 instance-family list.
3. The **Autoscaler** finds the tightest-fit instance shape for the task's CPU/RAM/GPU request and provisions a fresh EC2 node pinned to the managed Titus host AMI.
4. The **Scheduler** binds the single pod onto that dedicated node using anti-affinity, node taints, and non-preemptible priority (with repacking disabled).
5. The workload runs completely isolated at the hardware boundary (dedicated LLC, memory bandwidth, NIC, kernel, and softirq budget). Meanwhile, removing "perpetrators" and anti-affinity spread rules lets remaining multi-tenant hosts pack **more densely** and patch more easily.

### Before vs. After Comparison
| Dimension | Before (Multi-Tenant Shared Host Only) | After (Single-Tenant Titus Mode) |
|---|---|---|
| **Isolation Boundary** | Shared Linux kernel (`cgroups`, HTB, namespaces); shared LLC, memory bus, NIC softirqs | Dedicated EC2 VM + dedicated Linux kernel & physical hardware slices per task |
| **Developer Experience & Ownership** | Escape hatch was raw EC2 (one-way door: team owns AMI patching, sizing, scaling) | Identical Titus API & deployment path; Platform team still owns host patching & scaling; reversible via config |
| **Fleet Packing & Fragmentation** | Anti-affinity spreading + tight disruption budgets left stranded holes on large hosts | Perpetrators/sensitive victims move to right-sized nodes; shared fleet removes spread gaps and packs denser |
| **Node Maintenance & Patching** | Draining packed multi-tenant hosts requires coordinating dozens of pod disruption budgets | Single-tenant host has 1 task (1 drain) + drift-based mutable patching |
| **Startup Latency** | Seconds (lands on pre-booted host with cached image layers) | Tens of seconds+ (EC2 boot + image pull), mitigated via `stargz`/`SOCI`, CRIU, non-metal shapes |

### Architecture & Interaction Diagram
```mermaid
flowchart TD
    Dev["Workload Team<br/>(Standard Titus API / Reversible Config)"] -->|"Submit Job"| Fed["Titus Federation Layer<br/>(Allowlist + Allowed EC2 Families)"]

    Fed -->|"Default Multi-Tenant"| MT["Multi-Tenant Scheduler<br/>(Dense Bin-Packing)"]
    Fed -->|"Allowlisted Single-Tenant"| ST["Single-Tenant Scheduler<br/>(Anti-Affinity + Taints + No Repack)"]

    MT --> SharedPool["Shared Large EC2 Hosts<br/>(Quieter & Denser Once Perpetrators Removed)"]

    ST -->|"Pending Pod"| AS["Right-Sizing Autoscaler<br/>(Tightest-Fit Instance Shape)"]
    AS -->|"Provision 1 VM per Task<br/>(Managed Titus Host AMI)"| DedicatedVM["Dedicated Single-Tenant EC2 VM<br/>(1 Workload Pod + Platform Sidecars)"]

    subgraph Isolation["Hardware & Kernel Boundary"]
        DedicatedVM --> Res["Dedicated LLC / Memory Bus<br/>Dedicated NIC & Softirq Budget<br/>Zero HTB Contention"]
    end
```

```mermaid
sequenceDiagram
    participant Team as "App Team (Flink / Edge)"
    participant Fed as "Titus Federation"
    participant AS as "Autoscaler"
    participant Sched as "K8s / Titus Scheduler"
    participant VM as "Dedicated EC2 Node"

    Team->>Fed: "Deploy workload (single-tenant group)"
    Fed->>Fed: "Verify allowlist + attach allowed EC2 families"
    Fed->>Sched: "Route pod with anti-affinity & single-tenant toleration"
    Sched-->>AS: "Pod pending (no untainted empty node)"
    AS->>VM: "Launch tightest-fit EC2 instance (managed AMI)"
    VM->>VM: "Boot OS + lazy-pull image (stargz / SOCI)"
    Sched->>VM: "Bind sole workload pod (repack/preemption disabled)"
    Note over VM: "Drains/patches managed by Platform team<br/>Reversible back to multi-tenant via label change"
```

---

## 3. Why This Choice & Trade-offs ("Why this over alternatives?")

### Alternatives Considered & Why Rejected
1. **MicroVMs (Firecracker, Kata Containers):**
   - *Why considered:* Fast ~150 ms boot and strong VM isolation.
   - *Why rejected:* Required bare-metal instances or nested virtualization (not ready on Netflix's EC2 shapes), lacked GPU support, added CPU/I/O virtualization overhead, and forced Netflix to operate and patch a custom hypervisor/device-emulation stack.
2. **gVisor (User-Space Kernel Sandbox):**
   - *Why considered:* Sandboxed syscalls without needing bare-metal virtualization.
   - *Why rejected:* Intercepting syscalls in user space taxes **I/O-heavy paths**—the exact streaming/network workloads suffering most—plus single-vendor maintenance/upstream lag.
3. **Moving Workloads Directly to Raw EC2:**
   - *Why rejected:* Pushes OS patching, AMI lifecycle, scaling, and capacity management back onto app teams—a painful one-way door out of Titus.
4. **Pure Shared-Kernel Tuning Only:**
   - *Why rejected as complete fix:* Useful for raising the floor across the shared fleet (Netflix continues investing in eBPF EDT shaping, Intel RDT / AMD PQoS, NVIDIA MIG), but fundamentally cannot eliminate all physical hardware contention.

### Downsides & Operational Costs Accepted
- **Fixed host-overhead tax on small instances:** Platform sidecars, `kubelet`, and host services consume a fixed slice of CPU + a few GB RAM. On large instances this is ~couple percent, but on small dedicated nodes it wastes tens of percent—making single-tenancy bad for small, bursty jobs.
- **Discrete shape remainder waste:** Any gap between pod request and the nearest EC2 instance size sits idle with no neighbors to fill it.
- **Launch-latency tax & weak warm-pool economics:** Cold EC2 boot + image pull takes tens of seconds+. Unlike homogeneous multi-tenant warm pools, single-tenant fleets span many `(family, size)` buckets (`r7i.2xlarge` can't serve `m7a.8xlarge`), destroying warm-pool hit rates during failover spikes.
- **Higher control-plane & EC2 launch-rate load:** More smaller VMs increase Kubernetes object counts and EC2 `RunInstances` API pressure during regional failovers (mitigated via Titus regional cells and scheduled scale stress tests).

### Industry & Cross-Company Comparison
- **Netflix (Dedicated EC2 VM for Performance Isolation) vs. OpenAI (Codex Sandbox for Security Isolation):** OpenAI isolates *untrusted AI-generated code* using OS sandboxes (`seccomp`/Seatbelt/namespaces + network proxy) to prevent malicious exfiltration/escapes; Netflix explicitly notes its tenants are **trusted internal teams**, so security sandboxes (microVMs/gVisor) overpay in I/O overhead—what Netflix needs is **hardware performance isolation** via a dedicated VM.
- **Netflix (Titus) vs. LinkedIn (Stateful Workload Operator on K8s):** Both tackle stateful workloads on Kubernetes. LinkedIn built a Kubernetes operator automating safe host maintenance/decommission for Kafka/ZooKeeper/Espresso; Netflix removes noisy neighbors *and* platform repacking disruptions from Flink/streaming jobs via single-tenant VM pools with drift-based patching.

---

## 4. Core Concepts Explained

### Concept 1: Hardware Noisy Neighbors Beyond `cgroups`
- **Mechanics:** Linux `cgroups` divide time slices (CPU) and byte limits (memory), while namespaces isolate visibility. However, modern multi-core CPUs share **L3/Last-Level Cache (LLC)**, memory controllers, and kernel `softirq` network queues. A memory-streaming neighbor continuously evicts another container's hot cache lines, inflating IPC and tail latency without violating any quota.
- **Invariants:** As long as two processes share physical silicon or a single kernel networking lock (like HTB's global queueing lock), software quotas offer *fairness ceilings*, not *deterministic hardware isolation*.
- **Failure Modes:** Tail latency (`p99`) spikes and TCP retransmissions even when host CPU utilization looks healthy (<50%).
- **When to Use Dedicated VMs:** Stateful streaming, real-time low-latency routing, or workloads where a 5-second stall triggers minutes of checkpoint recovery.

### Concept 2: Warm-Pool Fragmentation Paradox
- **Mechanics:** Pre-booted warm pools amortize instance startup latency when a few homogeneous instance shapes serve all jobs (high reuse rate). With right-sized single-tenant nodes, jobs span dozens of `(family, size)` combinations, splitting the warm pool into thin per-shape buckets that drain immediately on failover and sit idle otherwise.
- **Invariants:** Warm-pool hit rate drops inversely with the number of distinct supported instance shapes.
- **Failure Modes:** Over-provisioning warm pools across every shape destroys cost efficiency; under-provisioning exposes regional failovers to full cold-boot latency.
- **When to Use Warm Pools vs. Boot Optimization:** Restrict warm pools to a tiny curated menu of shapes for ultra-latency-sensitive tiers, and invest primarily in universal boot speedups (`SOCI`/`stargz` lazy image loading, CRIU snapshots).

### Concept 3: Security Isolation vs. Performance Isolation
- **Mechanics:** Security isolation (gVisor, Firecracker) defends against *hostile code* trying to exploit kernel syscalls or side channels, often adding syscall/virtualization taxes. Performance isolation defends *trusted workloads* against resource contention on LLC, memory bandwidth, disk IOPS, and NIC queues.
- **Invariants:** Choose the cheapest mechanism that matches your actual threat model.
- **Failure Modes:** Deploying a user-space syscall sandbox (gVisor) onto an I/O-intensive Flink pipeline solves the wrong threat model while hurting the exact throughput metric you wanted to protect.
- **When to Use:** Use gVisor/Firecracker for untrusted third-party/LLM-generated code; use dedicated VMs or hardware partitioning (Intel RDT, NVIDIA MIG) for trusted noisy/sensitive internal services.

---

## 5. Interview Angle & Study Material

### How to Frame This in a System Design Interview
- **When to bring it up:** Designing a **multi-tenant Kubernetes / container orchestration platform**, mitigating **noisy neighbors for stateful streaming (Flink/Kafka)**, or balancing **fleet utilization vs. tail-latency SLAs**.
- **30-second pitch:** *"Shared-kernel containers (`cgroups`) can't fence physical L3 cache, memory bandwidth, or HTB network locks—which devastates stateful streaming jobs like Flink where brief stalls cause minutes of checkpoint recovery. Instead of forcing teams onto raw EC2 or paying gVisor/Firecracker virtualization taxes, Netflix added Single-Tenant Titus: an allowlisted federation mode that provisions a tightest-fit dedicated EC2 VM per task via anti-affinity, taints, and disabled repacking—keeping the same API and platform patching while actually improving shared-fleet packing."*
- **Key metrics / mechanisms to cite:** Millions of containers/week across tens of thousands of EC2 instances; ~150 ms microVM boot (rejected due to bare-metal/GPU/hypervisor limits); **Pressure Stall Information (PSI)** (`cpu_some`/`mem_some`) differential benchmark with `havoc` attacks; `stargz`/`SOCI` + CRIU + disabling K8s preemption checks for launch latency.

### Common Interviewer Follow-Up Questions & Answers
1. **Q:** *Doesn't giving tasks dedicated VMs destroy fleet utilization compared to multi-tenant bin-packing?*
   **A:** Surprisingly, Netflix found fleet efficiency can stay flat or *improve* in practice. Before single tenancy, sensitive workloads relied on anti-affinity spread rules and tight disruption budgets that left unfillable holes across large shared hosts. Pulling the small set of noisy "perpetrators" and sensitive victims onto right-sized dedicated VMs eliminated spreading/fragmentation, allowing the remaining shared fleet to pack denser—and discrete right-sized shapes matched workloads tighter than coarse shared-host remainders.
2. **Q:** *Why not just let every developer toggle `single_tenant: true` in their Kubernetes/Titus YAML?*
   **A:** Every team would turn it on ("who wouldn't want a quieter host?"), eroding multi-tenant efficiency across the fleet—especially on small, bursty services where fixed host sidecar/kubelet overhead consumes tens of percent of the node. Netflix makes it **allowlisted at the Federation layer** and reserves it for large, long-running, disruption-sensitive workloads sized close to an EC2 shape.
3. **Q:** *How do you quantitatively prove single tenancy improves isolation rather than guessing?*
   **A:** Netflix built a differential **noisy-neighbor benchmark** pairing a reference app with a `havoc` container (XDP UDP flood, `STREAM`/pointer-chasing for LLC/RAM, `fsync` storms, `stress-ng`, `GPU-burn`), waiting until Linux **PSI** confirms genuine stalls, and scoring weighted throughput retention + P99 latency efficiency across bootstrapped runs.

### Study Flashcards & Quiz Prompts
1. **Prompt / Front:** Why did HTB network shaping paradoxically *cause* noisy-neighbor outages on multi-tenant Titus hosts?
   **Answer / Rubric:** HTB uses a global lock to account for per-container bytes/packets; a neighbor flooding small packets burns kernel CPU on `softirq` processing and HTB lock contention, starving co-located containers and causing TCP retransmits and P99 spikes.
2. **Prompt / Front:** Why did Netflix reject Firecracker/Kata microVMs and gVisor for this problem?
   **Answer / Rubric:** Both target *untrusted security isolation*, not trusted performance isolation. MicroVMs needed bare-metal/nested virtualization, lacked GPU support, and added hypervisor ops burden; gVisor taxed I/O-heavy syscalls and relied on a single vendor.
3. **Prompt / Front:** List the four Kubernetes/Titus scheduling & autoscaling rules that keep a single-tenant task alone on its dedicated node.
   **Answer / Rubric:** (1) Tightest-fit on-demand EC2 provisioning from allowlisted families, (2) Pod anti-affinity against all other workload pods, (3) Dedicated node taints/tolerations, and (4) Non-preemptible priority + repacking/defragmentation disabled.

### Small-Scale & Side-Project Adaptation
- **1–3 person team (AWS EKS / GKE):** You get 90% of Single-Tenant Titus out of the box using **Karpenter** (or GKE Autopilot / dedicated NodePools): define a tainted NodePool (`dedicated=streaming:NoSchedule`) with `consolidationPolicy: WhenEmpty` (disabling repacking) and apply `podAntiAffinity` + tolerations on your Flink/Kafka pods so Karpenter provisions a tightest-fit single VM per replica while keeping the rest of your apps on shared spot/on-demand nodes.
