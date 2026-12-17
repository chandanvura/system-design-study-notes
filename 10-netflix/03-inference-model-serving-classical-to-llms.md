# Inference in Netflix’s Model Serving: From Classical ML to LLMs

- **Company:** Netflix
- **Blog Index:** https://netflixtechblog.com/
- **Primary Source Article:** [Inference in Netflix’s Model Serving: From Classical ML to LLMs](https://netflixtechblog.com/inference-in-netflixs-model-serving-from-classical-ml-to-llms-28ba6b9b08f1)
- **Published:** 2026-12-11
- **Themes:** AI Infrastructure / ML Platforms, Compute / Scheduling / Orchestration
- **Scale / Domain:** Netflix's centralized ML serving platform handling ~1 million requests/sec across hundreds of model types and versions (classical ML, deep neural networks, and LLMs), unified behind NVIDIA Triton, vLLM, and the Open Inference Protocol (KServe V2).

---

## 1. The Problem & Trigger ("Why did they change?")

### Context & Scale
At Netflix, a "model" is an end-to-end versioned workflow built in an internal DSL: it fetches domain facts, computes features/tensors, executes the trained model (**the inference step**), and post-processes results (e.g., ranking the *Continue Watching* row or scoring payment fraud). As of 2026, Netflix's centralized ML serving platform supports hundreds of model types and versions at **~1 million requests per second**.

Because Netflix microservices run on a paved **Java/JVM** stack, model serving initially executed inference **in-process as a Java function call**—using Java libraries for XGBoost/CatBoost and **JNI bindings** (to LibTorch / TensorFlow) for deep neural networks.

### Bottlenecks & Failure Modes
As models evolved from lightweight regressions to deep neural networks and LLMs, both Generation 1 (**JVM via JNI**) and Generation 2 (**Model Scoring Service / MSS**, an intermediate remote gRPC service) hit structural ceilings:

1. **Generation 1 (In-Process JVM / JNI) Limits:**
   - **JVM-reachable runtimes only:** Maintaining JNI bindings for every framework upgrade was costly, and modern engines like **NVIDIA Triton** and **vLLM** could not run inside the JVM.
   - **Resource contention:** Request threads, workflow worker pools, and native inference threads fought for the same CPU cores; multi-model hosts could not tune settings per model.
   - **OOM kills from off-heap native memory:** Model weights and tensors lived off-heap behind tiny Java objects—so native memory grew silently while the JVM heap looked healthy, until the Linux OOM killer killed the process.
   - **Single scaling knob:** Scaling compute-heavy inference forced scaling the entire CPU-based Java workflow application (and prevented running inference on GPUs).
   - **Severe saturation under heavy batches:** In benchmarks (16 MB requests, 55,000 candidates at 120 RPS), JVM+JNI could only sustain **89 of 120 RPS**, hitting **~7.9 s p99 latency** and **~1.7% error rate**.
2. **Generation 2 (Standalone MSS) Limits:**
   - MSS moved inference behind gRPC + a Java frontend + Triton/vLLM, fixing GPU access and independent scaling, *but* introduced:
     - **Split control planes:** Teams had to coordinate deploys in strict order across two control planes using fixed cluster addresses, making rollbacks error-prone.
     - **Custom proto API overhead:** MSS used a custom protocol instead of KServe V2, forcing per-request payload re-serialization into Triton's format and locking out standard off-the-shelf clients.
     - **Dual maintenance burden:** Teams had to support both JNI and remote MSS paths simultaneously.

### Trigger for Change
Supporting classical ML, DNNs, and LLMs cleanly at ~1M RPS required **deprecating JNI altogether** and converging on a single, unified inference architecture with one control plane, a standard open protocol, and flexible placement topologies.

---

## 2. The Solution & Architecture ("What did they introduce?")

### Core Components & Patterns
Netflix designed a **Unified Inference Service** deeply integrated with its serving platform while preserving clean workflow-vs-inference separation:

1. **Three Standardized Inference Contracts (Workflow DSL Seam):**
   - Workflows interact with inference solely through three contracts:
     - `Feature vector -> numerical score` (classical learners: logistic regression, GBDTs)
     - `Tensor -> tensor` (DNNs: named, typed, shaped candidate batches)
     - `OpenAI API` (LLMs: chat/completions)
2. **Unified Control Plane + Service Mesh Routing:**
   - Single control plane orchestrates the entire serving lifecycle: deploys both the **model workflow cluster** and the **inference cluster** together as one logical unit, wires traffic via **service mesh routing rules** (replacing brittle fixed addresses), and coordinates atomic rollbacks.
3. **Dual-Artifact Single-Identity Publishing:**
   - One training pipeline run publishes two artifacts under the **same model identity and version**: (a) the **workflow artifact**, and (b) an engine-ready **inference artifact** formatted by a packaging library. Both clusters load their halves independently while staying version-locked.
4. **Open Protocols (`Open Inference Protocol / KServe V2` + `OpenAI API`):**
   - Replaces MSS's custom proto API with **KServe V2 over gRPC** for tensor workloads (eliminating re-serialization overhead and custom client SDK lock-in) and an **OpenAI-compatible API** for LLMs.
   - Enables **inference-only workloads** (Python services, batch jobs, LLM apps) to call the inference service directly without a workflow cluster in front.
5. **Thin Java Frontend + Pluggable Execution Engines:**
   - Thin Java frontend handles liveness/readiness, model readiness, version selection, metrics, and Netflix ecosystem integration.
   - Pluggable engines behind it: **NVIDIA Triton** (TensorFlow, TorchScript, AOT-compiled PyTorch on CPU/GPU with request batching), **Triton Python backend + vLLM** (LLM pre/post-processing), or **stock vLLM** on GPUs.
6. **Three Safety Gates & Configurable Deployment Topologies:**
   - *Safety Gates:* (1) Offline pre-publish joint contract validation, (2) Production shadow-traffic canarying, (3) Gated joint deployment with synchronized health checks & auto-rollback.
   - *Placement Topologies (config-only switch):* **Remote inference cluster** (default—independent scaling + GPU access), **Co-located sidecar over loopback** (for latency-critical/lightweight models), or **Embedded library**.

### Data Flow & Lifecycle
1. **Training & Packaging:** One training run emits both a version-matched workflow artifact and an engine-ready inference artifact under one `(model_id, version)`.
2. **Joint Validation & Rollout:** Offline validation runs both artifacts together to catch tensor contract mismatches -> shadow canary tests against live traffic -> unified control plane deploys workflow + inference clusters jointly and programs service mesh routing.
3. **Runtime Request Path:** Application sends member/candidate context -> Workflow cluster fetches facts and encodes candidate tensors -> Workflow's inference step sends KServe V2 gRPC tensor batch (or OpenAI request) via service mesh to the Inference cluster -> Thin Java frontend routes to Triton/vLLM -> Engine batches and computes scores/tokens -> Workflow filters/ranks candidates and returns response.

### Before vs. After Comparison
| Dimension | Before (JVM/JNI + Split MSS) | After (Unified Inference Service) |
|---|---|---|
| **Execution Path & Runtimes** | In-process JVM/JNI (no Triton/vLLM, no GPUs) alongside custom-API MSS | **One paved path** deprecating JNI; pluggable **Triton** (CPU/GPU) and **vLLM** engines |
| **API & Serialization** | Java function call / JNI memory copy, or MSS custom proto requiring per-request re-serialization | Industry-standard **Open Inference Protocol (KServe V2)** over gRPC + **OpenAI API** (zero re-serialization for Triton; open to standalone callers) |
| **Control Plane & Rollbacks** | Single monolith (JNI) OR two uncoordinated control planes with fixed addresses & hard rollbacks (MSS) | **Unified control plane** deploying workflow + inference clusters as one group via service mesh routing & gated rollbacks |
| **Memory & Scaling** | Off-heap native memory caused silent OOM kills; single scaling knob for CPU workflow + inference | Isolated memory domains; independent CPU/GPU horizontal scaling and engine-level tuning (chunk size, model instances) |
| **Benchmark (16 MB / 55k items)** | JVM+JNI @ 120 RPS offered: **89 RPS max**, **~7.9 s p99**, **~1.7% errors** | Tuned Remote (296 CPUs) @ 130 RPS: **0% errors**, **609 ms p50**, **2,345 ms p99** (network hop only **~2 ms**; Co-located 256 CPUs ~16–18% faster) |

### Architecture & Interaction Diagram
```mermaid
flowchart TD
    Train["Training Pipeline Run<br/>(Single Model ID & Version)"] -->|"1. Workflow Artifact"| WFArt[("Workflow Artifact")]
    Train -->|"2. Engine-Ready Layout"| InfArt[("Inference Artifact")]

    UCP["Unified Control Plane<br/>(Offline Gate + Canary + Joint Rollout)"] -->|"Deploy & Config"| WFCluster
    UCP -->|"Deploy & Config"| InfCluster
    UCP -->|"Program Routing Rules"| Mesh["Service Mesh Routing"]

    App["Netflix Application<br/>(e.g., Continue Watching)"] -->|"Request Context"| WFCluster

    subgraph WFCluster["Model Workflow Cluster (JVM)"]
        WF["Fetch Data + Encode Tensors<br/>+ Post-Process / Rank"]
    end

    WF -->|"KServe V2 (gRPC) / OpenAI API"| Mesh
    Mesh --> InfCluster

    subgraph InfCluster["Unified Inference Cluster (CPU / GPU)"]
        FE["Thin Java Frontend<br/>(Health / Metrics / Routing)"]
        Engine["Pluggable Engine<br/>(NVIDIA Triton / vLLM / Python Backend)"]
        FE --> Engine
    end

    Direct["Inference-Only Callers<br/>(Python / Batch / LLM Apps)"] -->|"KServe V2 / OpenAI API"| Mesh
```

```mermaid
sequenceDiagram
    participant App as "Application Caller"
    participant WF as "Model Workflow Service (JVM)"
    participant Mesh as "Service Mesh"
    participant FE as "Inference Java Frontend"
    participant Eng as "Triton / vLLM Engine"

    App->>WF: "Score Continue Watching (member + 55k candidates)"
    WF->>WF: "Fetch features & build typed input tensors (~16 MB)"
    WF->>Mesh: "KServe V2 ModelInfer (gRPC)"
    Mesh->>FE: "Route to version-aligned inference cluster"
    FE->>Eng: "Execute native batched inference (chunked)"
    Eng-->>FE: "Output score tensors"
    FE-->>WF: "KServe V2 response (~2 ms network hop)"
    WF->>WF: "Filter, rank, and log results"
    WF-->>App: "Ranked title list"
```

---

## 3. Why This Choice & Trade-offs ("Why this over alternatives?")

### Alternatives Considered & Why Rejected
1. **Continuing In-Process JVM + JNI Execution:**
   - *Why rejected:* Cannot run Triton/vLLM or GPUs, traps native memory off-heap causing silent OOM kills, mixes thread pools, and topped out at 89/120 RPS (~7.9s p99, 1.7% errors) in Netflix's recommendation benchmark.
2. **Keeping Split Standalone MSS with Custom Protobuf API:**
   - *Why rejected:* Two uncoordinated control planes made atomic rollbacks brittle, and a proprietary proto forced extra serialization overhead and prevented direct adoption by Python/LLM clients.
3. **Co-Located Sidecar Everywhere (Defaulting to Localhost Loopback):**
   - *Why considered & reserved as secondary option:* Co-located inference avoids the ~2 ms network hop and beat remote inference by ~16% at p50 and ~18% at p99 in Netflix's benchmark (due to lower queueing/thread contention rather than the network hop itself).
   - *Why not the default:* Re-couples workflow and inference into one CPU budget, one scaling unit, and one failure domain, and prevents independent GPU pool scaling. Reserved only for ultra-latency-critical or very lightweight models.

### Downsides & Operational Costs Accepted
- **Latency & CPU overhead on remote calls:** Remote inference trailed co-located by ~16% p50 (609 ms vs. co-located) and ~18% p99 (2,345 ms) even with +16% more CPUs (296 vs. 256) and engine tuning (chunk size 8,000 -> 6,000, model instances 24 -> 32)—driven primarily by queueing/serialization/thread contention on 16 MB candidate payloads rather than the ~2 ms network hop.
- **Distributed lifecycle complexity:** Splitting one logical model into two independently deployed clusters requires a three-gate deployment pipeline (offline contract test, shadow canary, synchronized health/rollback) to prevent workflow/tensor schema skew.
- **Migration cost of deprecating JNI:** Legacy models tightly coupled to JVM libraries must transition to dual-artifact packaging and remote/co-located service calls.

### Industry & Cross-Company Comparison
- **Netflix (Triton + KServe V2 + Java Frontend) vs. Cloudflare (Infire Rust LLM Engine):** Cloudflare built a custom Rust inference engine (`Infire`) with disaggregated prefill over RDMA to squeeze maximum hardware utilization at the edge; Netflix focuses on **enterprise platform unification** across 100s of classical, DNN, and LLM models—wrapping battle-tested OSS engines (Triton, vLLM) behind standardized KServe V2 / OpenAI protocols and a unified JVM control plane.
- **Netflix vs. Spotify (TensorRT-LLM for Generative Recommendations):** Both adopt NVIDIA's GPU serving stack (Triton / TensorRT-LLM) for low-latency recommendation inference at scale, shifting away from general-purpose CPU application runtimes.

---

## 4. Core Concepts Explained

### Concept 1: Open Inference Protocol (KServe V2) & Protocol Standardization
- **Mechanics:** Instead of every company inventing custom gRPC schemas for tensors, KServe V2 defines standard endpoints (`ServerReady`, `ModelReady`, `ModelInfer`) and standardized typed tensor layouts shared natively by Triton, TorchServe, vLLM, and KServe clients.
- **Invariants:** Every engine integration must map inputs/outputs cleanly to the standard tensor/OpenAI contract so upstream workflows stay engine-agnostic.
- **Failure Modes:** If payloads still require adapter translation or oversized tensor serialization (e.g., 16 MB batches), serialization CPU and queueing—not network wire latency—become the dominant bottleneck.
- **When to Use:** Multi-framework ML platforms serving classical, deep learning, and LLM models across heterogeneous teams.

### Concept 2: Dual-Artifact Version Alignment
- **Mechanics:** Feature-encoding code (in the workflow) and model weights (in the inference engine) form a tightly coupled contract: changing a feature index or tensor dtype breaks inference silently or loudly. Publishing both artifacts from a *single training run* under one `(model_id, version)` and validating them together offline guarantees contract compatibility before serving traffic.
- **Invariants:** A workflow cluster version `V` must only route to an inference cluster version `V` (enforced via control-plane service mesh rules and joint atomic rollbacks).
- **Failure Modes:** Independent partial rollbacks (rolling back the workflow without rolling back weights) cause tensor shape mismatches or silent accuracy degradation.
- **When to Use:** Any decoupled feature-pipeline + remote-model-server architecture.

### Concept 3: Disaggregated Scaling vs. Co-Located Failure Domains
- **Mechanics:** Co-locating workflow logic and model execution on one host removes network serialization and queueing hops, but forces both to share one CPU/memory ceiling and one scaling multiplier. Disaggregating onto a remote inference cluster lets CPU-bound feature fetching scale independently of GPU-bound tensor scoring, and allows swapping placements via config when the contract is identical.
- **Invariants:** The network hop itself (~2 ms) is rarely the culprit; queueing discipline, request chunking (splitting 55,000 candidates into 6,000-item chunks), and instance concurrency dominate tail latency.
- **Failure Modes:** Unbalanced pod CPU utilization (e.g., a few workflow pods hitting 100% CPU while cluster average is 24%) creates heavy `p99` tails that masquerade as "network overhead."
- **When to Use:** Default to remote disaggregation for GPU/heavy DNN/LLM workloads; use co-location only for tiny/ultra-low-latency CPU models.

---

## 5. Interview Angle & Study Material

### How to Frame This in a System Design Interview
- **When to bring it up:** Designing a **unified ML model serving platform**, migrating from **in-process ML to GPU/LLM inference**, or debugging **remote vs. co-located inference latency trade-offs**.
- **30-second pitch:** *"Running ML models in-process via JVM/JNI breaks down at scale due to off-heap native OOMs, lack of GPU/vLLM support, and coupled scaling. Netflix converged classical ML, DNNs, and LLMs onto a Unified Inference Service: one training run publishes version-locked workflow and inference artifacts, a unified control plane deploys both via service mesh routing with three validation gates, and workflows call Triton or vLLM over standard KServe V2 or OpenAI APIs—making co-located vs. remote placement a config-only choice."*
- **Key numbers to cite:** **~1 million RPS** across hundreds of model types; benchmark (16 MB / 55k candidates): JVM+JNI capped at **89/120 RPS** (**7.9 s p99**, **1.7% errors**), whereas tuned remote inference hit **0% errors** at 130 RPS (**609 ms p50**, **2,345 ms p99**) with only **~2 ms** network hop overhead.

### Common Interviewer Follow-Up Questions & Answers
1. **Q:** *Why did remote inference have ~161 ms higher p50 than co-located inference at equal CPU counts if the network hop was only ~2 ms?*
   **A:** Netflix's benchmark showed the ~2 ms network hop was tiny out of 681 ms. The gap came from **queueing and thread contention inside the separate inference cluster** (and uneven CPU load on workflow pods hitting 100% CPU while the cluster averaged 24%). Tuning chunk sizes (8,000 -> 6,000 candidates) and model instances per pod (24 -> 32) cut remote p50 from 681 to 609 ms and p99 from 3,464 to 2,345 ms.
2. **Q:** *How do you prevent feature-encoding drift when splitting the workflow and inference weights into two separate services?*
   **A:** Both artifacts are emitted from a **single training run** under one shared model identity and version, then gated through: (1) offline pre-publish joint contract validation, (2) shadow-traffic canarying against production, and (3) unified control-plane deployment + service mesh routing that promotes or rolls back both clusters together.
3. **Q:** *Why keep a thin Java frontend in front of NVIDIA Triton instead of letting callers hit Triton directly?*
   **A:** At Netflix, every production service needs standardized observability, health/readiness probes, service discovery, and traffic routing integration. A thin Java frontend adapts Triton/vLLM cleanly into Netflix's paved microservice ecosystem while keeping KServe V2 / OpenAI APIs intact so callers don't need custom SDKs.

### Study Flashcards & Quiz Prompts
1. **Prompt / Front:** Name the four ceilings Netflix hit with in-process JVM/JNI model inference.
   **Answer / Rubric:** (1) Limited to JVM-reachable runtimes (no Triton/vLLM, costly JNI upgrades), (2) Shared CPU/thread-pool contention across models & workflow threads, (3) Off-heap native memory causing invisible OOM kills, and (4) Single scaling knob (can't scale inference separately or use GPUs).
2. **Prompt / Front:** What three improvements moved Netflix from its intermediate Model Scoring Service (MSS) to the Unified Inference Service?
   **Answer / Rubric:** (1) A **unified control plane** deploying/routing both clusters together via service mesh, (2) Replacing custom protos with standard **KServe V2 (Open Inference Protocol)** & **OpenAI API**, and (3) Deprecating JNI for **one paved inference path**.
3. **Prompt / Front:** How do the three inference contracts keep model workflows decoupled from model implementations?
   **Answer / Rubric:** Workflows only speak `Feature vector -> score` (classical), `Tensor -> tensor` (DNNs), or `OpenAI API` (LLMs)—allowing teams to swap models or placement topologies (remote vs. co-located) via config without rewriting workflow logic.

### Small-Scale & Side-Project Adaptation
- **1–3 person team:** Never build a custom control plane or Java frontend wrapper. Use **NVIDIA Triton** or **vLLM** directly behind a standard Kubernetes `Service` / Envoy Gateway exposing **KServe V2** (for PyTorch/ONNX/XGBoost) and **OpenAI-compatible REST/gRPC** (for LLMs).
- **Lightweight workflow alignment:** Store your preprocessing + model version together in a single Docker/model registry tag (or BentoML/Ray Serve deployment) until inference compute truly diverges onto expensive GPUs—only then split CPU preprocessing from GPU serving.
