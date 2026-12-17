# Stateful Workload Operator: Stateful Systems on Kubernetes at LinkedIn

- **Company:** LinkedIn
- **Blog Index:** https://engineering.linkedin.com/
- **Primary Source Article:** [Stateful Workload Operator: Stateful Systems on Kubernetes at LinkedIn](https://www.linkedin.com/blog/engineering/infrastructure/stateful-workload-operator-stateful-systems-on-kubernetes-at-linkedin)
- **Published:** 2024-11-12
- **Themes:** Compute / Scheduling / Orchestration, Storage
- **Scale / Domain:** Hundreds of thousands of bare-metal machines organized across 20 maintenance zones per datacenter; latency-sensitive stateful systems (Kafka, ZooKeeper, Liquid, Espresso) using locally attached disks

---

## 1. The Problem & Trigger ("Why did they change?")

### Context & Scale
For over a decade, LinkedIn operated latency-sensitive stateful systems—including **Kafka**, **ZooKeeper**, **Liquid**, and **Espresso**—across **hundreds of thousands of bare-metal machines** equipped with locally attached disks across datacenters divided into **20 maintenance zones**. Historically, an in-house scheduler allocated bare-metal servers into private pools for each stateful team.

### Bottlenecks & Failure Modes
1. **Linear Fleet-Size Toil on App Teams:** While private pools gave stateful teams predictability, teams had to independently manage hardware health, OS/firmware upgrades, hardware refreshes, node allocation, and maintenance-zone balancing—causing operational support effort to grow linearly with fleet size.
2. **Resource Races Across Competing Actors:** Separate automation actors responsible for application deployments, OS reimages, and reboots competed concurrently for control of the same host resources, creating race conditions and slow operations.
3. **Why Built-In Kubernetes `StatefulSet` Failed:** Moving to standard Kubernetes `StatefulSet` would not solve LinkedIn's requirements:
   - **Zero shard/replication awareness:** `StatefulSet` does not understand database partitions, replication factors, or leader election, risking data loss or outages if a single live partition replica is restarted.
   - **No host-maintenance primitives:** `StatefulSet` supports only deploy, scale-out, and scale-in—not temporary pod evacuation (keeping local data intact for an OS reimage) or identity-preserving node swaps on hardware failure.
   - **No multi-canary support:** `StatefulSet` could not run multiple canary versions simultaneously within the same pod set.
4. **Sprawl of Bespoke Per-App Operators:** Writing a separate custom Kubernetes Operator per stateful system (one for Kafka, one for Espresso, one for Liquid, etc.) would force every application team to rebuild complex deployment state machines, IaaS maintenance integrations, and storage plumbing.

### Trigger for Change
As LinkedIn transitioned off its decade-old custom scheduler onto Kubernetes, it needed a centralized, shard-safe orchestration platform that unifies application deployments and IaaS host maintenance under one state machine—without forcing every stateful team to become Kubernetes and IaaS experts.

---

## 2. The Solution & Architecture ("What did they introduce?")

### Core Components & Patterns
LinkedIn **inverted the traditional Kubernetes operator model**: instead of one bespoke operator per database, **all stateful applications share a single generic Stateful Workload Operator and unified CRD API**, while application-specific safety rules live in pluggable external policy engines called **Application Cluster Managers (ACMs)** via **cooperative scheduling**.

1. **Five-CRD Control Plane Architecture:**
   - **`LiStatefulSet`:** User-facing desired state API (container specs, pod count, volume/local-disk configs, health checks).
   - **`Revision`:** Tracks immutable `PodTemplateSpec` version history (analogous to `ControllerRevision`).
   - **`PodIndex`:** Staging object comparing live pod state against desired state (e.g., `running: [a, b, c, d]`) to compute needed transitions.
   - **`Operation`:** Explicit, deduplicated action records across five categories (`deployment`, `scale-out`, `scale-in`, `disruption`, `swap`) specifying exact target pod instances.
   - **`StatefulPod`:** Low-level resource managing individual Pods and their PersistentVolumeClaims (PVCs) across lifecycle changes.
2. **Application Cluster Manager (ACM) & Cooperative Scheduling (gRPC):**
   - Each stateful system (Kafka, Espresso, etc.) runs an **ACM** policy engine exposing a well-defined **gRPC** interface.
   - The operator submits four request types (`deployment`, `disruption`, `scaling`, `swap`) and continuously polls the ACM.
   - The ACM evaluates application-specific invariants—e.g., verifying sufficient shard replication, ordering evacuations across LinkedIn's **20 maintenance zones**, or preventing leader-election thrashing—and returns explicit per-pod acknowledgments (ACKs). **Without an ACM ACK, the operator takes zero action.**
3. **Auto-Remediation & Operation Deduplication:**
   - The reconciliation loop continuously diffs live cluster state against `LiStatefulSet`, generates operations, and deduplicates by pod + operation type so repeated reconciliation cycles never spawn conflicting duplicate operations.
4. **First-Class IaaS Node Maintenance Workflows:**
   - **Temporary Disruption (e.g., OS reimage/firmware upgrade):** Operator proxies the IaaS disruption signal to the ACM -> on ACK, deletes the pod while **retaining its PVCs** -> approves the IaaS maintenance -> once the node rejoins, recreates the pod on the same node attached to its preserved local data.
   - **Permanent Node Loss (decommission / critical hardware fault):** Operator generates `swap` operations and proxies to the ACM -> in the happy path, the ACM **ACKs creating the replacement pod first** and withholds ACK on deleting the old pod until the new replica is synced and serving -> operator tears down the old pod and approves node decommission to IaaS.

### Data Flow & Lifecycle
1. **Scale-Out / Deployment Flow:** Engineer applies `LiStatefulSet` YAML -> Operator creates an immutable `Revision` -> builds/updates `PodIndex` -> generates deduplicated `Operation` CRs (`scale-out` or `deployment`) -> sends operations to the app's **ACM over gRPC** -> polls until ACM ACKs safe pods -> creates `StatefulPod` / Pod + PVC -> `kube-scheduler` places pods across the 20 maintenance zones.
2. **Unified Maintenance Flow:** Both application rollouts and IaaS hardware events flow through the exact same `Operation` + ACM state machine in a single repository—eliminating races between deploys and host reboots.

### Before vs. After Comparison
| Dimension | Before (Legacy Scheduler + Private Pools) | After (Stateful Workload Operator + ACM) |
|---|---|---|
| **Infrastructure & OS Toil** | App teams managed hardware health, OS upgrades, node allocation, and zone balancing | Centralized IaaS + Kubernetes operator handles nodes, volumes, and evacuations |
| **Operator Model** | Bespoke per-app tooling (or standard K8s per-app CRD operators) | **Inverted model:** 1 shared generic Operator (5 CRDs) + pluggable per-app **ACM** policy engines |
| **Deploy vs. Maintenance Races** | Separate actors (deploys, reimages, reboots) raced for the same host resources | Deployments, `disruption`, `swap`, and scaling serialized in **one unified state machine** |
| **Shard & Canary Safety** | `StatefulSet` lacked shard awareness, multi-canary versions, and `disruption`/`swap` states | **Cooperative scheduling** via gRPC ACM ensures shard replication & multi-canary safety before any pod stops |
| **Node Failure / Reimage** | Manual host draining and replacement workflows | Automated PVC-preserving **temporary disruption** and replacement-first **permanent swap** |

### Architecture & Interaction Diagram

```mermaid
flowchart TD
    User["Platform / App Owner"] -->|"Applies YAML"| LSS["LiStatefulSet CRD<br/>(Desired State)"]
    IaaS["IaaS Maintenance Stack<br/>(Reimage / Decommission)"] -->|"Disruption / Eviction Events"| Op

    subgraph Op["Stateful Workload Operator (Single Shared Controller)"]
        Rev["Revision CRD<br/>(Immutable PodTemplate)"]
        PI["PodIndex CRD<br/>(Current vs Desired Diff)"]
        Oper["Operation CRD<br/>(Deploy, Scale, Disruption, Swap)"]
        SP["StatefulPod CRD<br/>(Pod + PVC Lifecycle)"]
        Rev --> PI --> Oper --> SP
    end

    Oper <-->|"gRPC Cooperative Scheduling<br/>(Poll & Per-Pod ACK)"| ACM["Application Cluster Manager (ACM)<br/>(Shard Health, 20 Maintenance Zones, Leader Safety)"]
    SP -->|"Create / Delete Pods & Retain PVCs"| K8s["Kubernetes API & kube-scheduler<br/>(20 Maintenance Zones + Local Disks)"]
```

```mermaid
sequenceDiagram
    participant IaaS as "IaaS Maintenance Layer"
    participant Op as "Stateful Workload Operator"
    participant ACM as "Application Cluster Manager (ACM)"
    participant K8s as "Kubernetes / Node"

    Note over IaaS,K8s: "Flow A: Temporary Disruption (OS Reimage)"
    IaaS->>Op: "Request temporary node disruption"
    Op->>ACM: "gRPC Disruption Request"
    ACM-->>Op: "ACK (Shard replication safe across 20 zones)"
    Op->>K8s: "Delete Pod (Retain PVCs / Local Data)"
    Op-->>IaaS: "Approve node reimage"
    IaaS-->>K8s: "Reimage complete, node rejoins cluster"
    Op->>K8s: "Recreate Pod attached to retained PVC"

    Note over IaaS,K8s: "Flow B: Permanent Node Loss (Swap)"
    IaaS->>Op: "Request permanent node decommission"
    Op->>ACM: "gRPC Swap Request"
    ACM-->>Op: "ACK Step 1: Bring up replacement Pod on healthy node"
    Op->>K8s: "Create replacement Pod (same identity)"
    ACM-->>Op: "ACK Step 2: New Pod synced & healthy -> approve old Pod removal"
    Op->>K8s: "Delete old Pod & resources"
    Op-->>IaaS: "Approve node decommission"
```

---

## 3. Why This Choice & Trade-offs ("Why this over alternatives?")

### Alternatives Considered & Why Rejected
1. **Using Kubernetes `StatefulSet` + Webhooks / Patches:**
   - *Why rejected:* `StatefulSet` lacks shard awareness, multi-canary support within a pod set, temporary data-preserving disruption, and node swaps. Building webhooks and wrapper layers around `StatefulSet` would feel like fragile patchwork and eliminate very little code complexity compared to building purpose-fit CRDs (`LiStatefulSet`, `PodIndex`, `Operation`, `StatefulPod`).
2. **One Bespoke Kubernetes Operator per Stateful System (Traditional Operator Pattern):**
   - *Why rejected:* Every stateful team (Kafka, ZooKeeper, Liquid, Espresso) would have to re-implement Kubernetes controller reconciliation, IaaS maintenance integration, volume management, and deployment state machines—duplicating effort and demanding deep Kubernetes/IaaS expertise across every team.

### Downsides & Operational Costs Accepted
- **Custom CRD & controller surface area:** Replacing `StatefulSet` with five custom CRDs (`LiStatefulSet`, `Revision`, `PodIndex`, `Operation`, `StatefulPod`) means LinkedIn owns and maintains core pod/PVC orchestration logic instead of delegating it to upstream `StatefulSet`.
- **Imperative-vs-declarative Kubernetes friction:** LinkedIn noted real engineering challenges expressing fundamentally imperative actions (such as triggering a pod restart via API) cleanly inside Kubernetes' declarative reconciliation model.
- **Custom `kube-scheduler` & observability tuning:** Teaching `kube-scheduler` to honor LinkedIn's 20-maintenance-zone spread constraints and achieving clear observability across multi-CRD reconciliation issues required extra platform engineering.
- **Polling overhead on ACM:** The operator relies on continuous gRPC polling to monitor when the ACM marks pods safe for execution.

### Industry & Cross-Company Comparison
- **LinkedIn (`Stateful Workload Operator + ACM`) vs. Uber (`Shard Manager`):** Both solve stateful shard-aware placement and lifecycle safety without forcing every team to build custom orchestration. Uber's Shard Manager acts as a centralized shard-assignment/placement brain across sharded services; LinkedIn embeds orchestration into Kubernetes CRDs while delegating shard-safety gating to pluggable per-app **ACM** microservices over gRPC.
- **LinkedIn vs. Netflix (`Single-Tenant Titus`):** Netflix solved noisy-neighbor isolation for stateful/streaming workloads on Kubernetes (Titus) by scheduling dedicated single-tenant EC2 VMs behind standard developer APIs; LinkedIn solved bare-metal stateful orchestration across 20 maintenance zones by inverting the operator model to unify IaaS maintenance and app deployments.

---

## 4. Core Concepts Explained

### Concept 1: The Inverted Kubernetes Operator Pattern
- **Mechanics:** Normally, Kubernetes operators follow a `1 app : 1 operator : N app-specific CRDs` model (e.g., `KafkaCluster`, `CassandraDatacenter`). LinkedIn inverts this to `N apps : 1 shared Operator (5 generic CRDs) : N lightweight ACM policy services`.
- **Why It Works:** The mechanics of rolling updates, PVC retention, operation deduplication, and IaaS host handshakes are universal across stateful systems—only the *safety predicate* ("can Pod 3 go offline right now?") is application-specific.

### Concept 2: Cooperative Scheduling & Two-Phase Swap Safety
- **Mechanics:** Instead of the orchestrator unilaterally evicting pods (or relying on static `PodDisruptionBudget` counts that ignore *which* shard/leader a pod holds), the operator sends typed intents (`deployment`, `disruption`, `scaling`, `swap`) to the ACM and waits for per-pod ACKs.
- **Happy-Path Swap Invariant:** During permanent node loss, the ACM first approves spinning up the replacement pod while keeping the failing-node pod alive if possible, and only ACKs deleting the old pod once the replacement has finished replica catch-up and is serving traffic—preserving quorum and availability.

### Concept 3: Separation of Temporary Disruption vs. Permanent Swap
- **Mechanics:** Treating OS/firmware reimages (`disruption`) differently from hardware decommissions (`swap`) is vital for systems on **locally attached disks**. A `disruption` deletes the compute Pod while retaining the PVC and local disk data so the Pod resumes immediately after reboot without petabyte-scale data re-replication; a `swap` relocates identity and triggers replica rebuild on a healthy host.

### Concept 4: Failure Domains / Maintenance Zones (20 Zones)
- **Mechanics:** Partitioning datacenters into **20 maintenance zones** means an entire zone represents ~5% of capacity. Because every stateful cluster spreads its replicas across maintenance zones, the IaaS team can evacuate and patch an entire zone simultaneously without violating quorum or losing any partition's last live replica.

---

## 5. Interview Angle & Study Material

### How to Frame This in a System Design Interview
- **When to bring it up:** Questions about *"How do you run stateful databases/Kafka safely on Kubernetes?"*, *"How do you coordinate zero-downtime OS patching across bare-metal database fleets?"*, or *"Design a platform-level cluster orchestrator for stateful services."*
- **30-second pitch:** *"Standard Kubernetes `StatefulSet` and `PodDisruptionBudget` aren't shard-aware—they don't know if restarting Pod 2 drops the last live replica of Partition 47 or triggers leader thrashing, and they don't distinguish temporary OS reimages (keep local PVC) from permanent hardware swaps. LinkedIn solved this by inverting the Kubernetes Operator pattern: one shared Stateful Workload Operator (5 CRDs) handles all pod, PVC, and IaaS maintenance lifecycles, while each database exposes a lightweight gRPC Application Cluster Manager (ACM) for cooperative scheduling—approving deployments, swaps, and zone-by-zone maintenance only when shards are healthy."*
- **Key numbers & primitives to cite:** 20 maintenance zones per datacenter, 5 CRDs (`LiStatefulSet`, `Revision`, `PodIndex`, `Operation`, `StatefulPod`), 4 ACM gRPC request types (`deployment`, `disruption`, `scaling`, `swap`), Kafka/ZooKeeper/Liquid/Espresso on local disks.

### Common Interviewer Follow-Up Questions & Answers
1. **Q:** *Why couldn't LinkedIn just use Kubernetes `StatefulSet` paired with `PodDisruptionBudget` (PDB)?*
   **A:** PDBs only enforce a blind numerical minimum of ready pods—they don't know *which* pod holds the sole active replica of a specific shard or an elected Raft/ZooKeeper leader. `StatefulSet` also lacks native support for multiple simultaneous canary versions within one pod set, temporary data-preserving node disruptions (reimages), and two-step replacement-first node swaps.
2. **Q:** *Why invert the operator model instead of letting the Kafka, Espresso, and ZooKeeper teams each write their own Kubernetes Operator?*
   **A:** Per-app operators duplicate complex deployment state machines, operation deduplication, PVC lifecycle handling, and IaaS maintenance protocols across every team—and separate deployment vs. IaaS actors race for the same host resources. Centralizing mechanics in one shared operator lets app teams write only their domain-specific safety checks inside an ACM behind a clean gRPC contract.
3. **Q:** *How does the operator handle a temporary OS reimage differently from a permanent hardware decommission?*
   **A:** For a temporary `disruption` (reimage), once the ACM ACKs, the operator deletes the Pod **while retaining its PVCs** on the locally attached disk, approves the IaaS reimage, and recreates the Pod on the same node once it rejoins—avoiding expensive data rebuilds. For permanent node loss (`swap`), the ACM typically ACKs creating the replacement Pod on a new node first and waits until it is healthy/serving before ACKing removal of the old Pod.
4. **Q:** *How does the operator prevent duplicate operations during continuous Kubernetes reconciliation loops?*
   **A:** The operator decouples desired state (`LiStatefulSet`), diff staging (`PodIndex`), and execution (`Operation` CRD), and deduplicates generated operations by `(pod, operation_type)` so repeated reconciliation ticks never enqueue redundant deployments, swaps, or disruptions.

### Study Flashcards & Quiz Prompts
1. **Prompt / Front:** Name the 5 CRDs in LinkedIn's Stateful Workload Operator and the role of each.
   **Answer / Rubric:** (1) `LiStatefulSet` (user-facing desired state); (2) `Revision` (immutable `PodTemplateSpec` history); (3) `PodIndex` (staging diff between current and desired pods); (4) `Operation` (deduplicated typed actions: deploy, scale-out/in, disruption, swap); (5) `StatefulPod` (manages Pod + PVC lifecycle).
2. **Prompt / Front:** What are the 4 request types sent from the Stateful Workload Operator to an Application Cluster Manager (ACM) over gRPC?
   **Answer / Rubric:** `deployment`, `disruption` (temporary node offline preserving PVCs), `scaling`, and `swap` (relocating pod identity & data to another node).
3. **Prompt / Front:** What three Kubernetes friction points did LinkedIn highlight even after successfully migrating stateful clusters?
   **Answer / Rubric:** (1) Mapping fundamentally imperative operations (e.g., restarting a pod via API) onto Kubernetes' declarative model; (2) Configuring `kube-scheduler` to enforce 20-maintenance-zone spread constraints; (3) Achieving full observability across multi-CRD reconciliation failures.

### Small-Scale & Side-Project Adaptation
- **For a 1–3 person team:**
  - Do **not** replace `StatefulSet` or build a 5-CRD custom operator + gRPC ACM. If running databases on Kubernetes, use **mature existing operators** (e.g., **CloudNativePG** for Postgres, **Strimzi** for Kafka) on cloud network-attached volumes (EBS/PD) where pods can reschedule freely across zones without local-disk affinity headaches.
  - Still apply LinkedIn's **cooperative-safety mindset**: never allow automated cluster autoscalers or OS node-upgrade tools (`kured`/GKE auto-upgrade) to drain nodes blindly—use operator-managed rolling drains or pre-stop health/replication checks (`pg_isready`, replica lag checks) before terminating stateful pods.
