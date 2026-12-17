# Open-sourcing Infire: Lessons from building an inference engine in Rust

- **Company:** Cloudflare
- **Blog Index:** https://blog.cloudflare.com/
- **Primary Source Article:** [Open-sourcing Infire: Lessons from building an inference engine in Rust](https://blog.cloudflare.com/open-sourcing-infire/)
- **Published:** 2026-12-11
- **Themes:** AI Infrastructure / ML Platforms, Compute / Scheduling / Orchestration
- **Scale / Domain:** Workers AI GPU inference benchmarks on 8x H200 GPUs (Kimi K2.5, Kimi K2.7 Code, Llama 4 Scout, Llama 3.1-8B); up to ~44% faster prefill and ~14% faster decode than SGLang 0.5.18 at high concurrency; ~3x lower p90 time-per-token in Workers AI from disaggregated prefill/decode; Mooncake RDMA KV-cache transfer over 8x 400 Gb/s InfiniBand (4.50 GB at 8k tokens / 144 GB at 256k tokens in BF16, halved in FP8)

## 1. The Problem & Trigger ("Why did they change?")

### Context & Scale
Cloudflare runs **Workers AI**, serving LLMs at global edge/GPU scale (including Llama 3.1-8B, Llama 4 Scout on 4x H100s, and newer MoE/MLA models like **Kimi K2.5** and **Kimi K2.7 Code** on **8x H200 GPUs**). Because GPUs are expensive and AI inference demand was surging, Cloudflare initiated three efficiency research tracks: **Omni** (scheduling/colocation), **Unweight** (weight memory reduction), and **Infire**—a custom Rust LLM inference engine built to maximize tokens per GPU without sacrificing latency.

### Bottlenecks & Failure Modes
1. **Colocated Prefill/Decode Interference:** LLM inference comprises two fundamentally different phases: **prefill** (processing the input prompt, which is **compute-bound**) and **decode** (autoregressively generating output tokens, which is **memory-bandwidth-bound**). Sharing GPUs causes bursty long-prompt prefills to delay ongoing decode steps, starving latency-sensitive streaming responses and leaving GPU compute/bandwidth misaligned.
2. **Evolving Model Architectures (MoE + MLA):** Newer frontier models like Kimi K2.5/K2.7 Code diverged from Llama-style dense/GQA architectures: they combine **Mixture-of-Experts (MoE)** with multi-expert routing per token and **Multi-head Latent Attention (MLA)**, which caches compact latent KV vectors and positional keys rather than full per-head K/V tensors—requiring custom kernels, pipeline-parallel interleaving, and FP8 KV layouts.
3. **Cross-Node KV Cache Transfer Bottleneck:** Splitting prefill and decode onto separate GPU pools requires shipping gigabytes of prompt KV cache (`4.50 GB` for 8k tokens up to `144 GB` for 256k tokens in BF16; halved in `FP8`) between nodes without staging through CPU memory or HTTP serialization.
4. **Engineering Velocity vs. Custom Engine Maintenance:** Even with AI agents assisting GPU kernel tuning, keeping a bespoke inference engine up to date with fast-moving model releases (e.g., Kimi K3.1 Pro jumping from 1T to 2.8T parameters with new attention and weight/activation dtypes) consumes substantial human review, testing, and deployment time.

### Trigger for Change
Cloudflare originally built Infire in Rust to gain direct control over batching, memory lifetimes, and CUDA kernels (achieving production Llama 3.1-8B deployment and strong multi-GPU Kimi benchmarks), and added **disaggregated prefill/decode (PD)** via RDMA after Workers AI observed ~3x p90 time-per-token gains from disaggregation. Ultimately, Cloudflare also recognized that maintaining parity with community engines like **SGLang** and **vLLM** pulled effort away from higher-leverage agentic and platform innovations—prompting them to open-source Infire under Apache 2.0 as a memory-safe Rust reference engine.

## 2. The Solution & Architecture ("What did they introduce?")

### Core Components & Patterns
Infire is a Rust-based LLM inference engine (`infire-server`, `infire-server-router`, plus Python bindings with sync and streaming `poll()` APIs) featuring:

1. **Rust Executor & Tuned CUDA Kernels (CUDA 13.0+):** Written in Rust for memory safety, explicit lifetime/memory control, and tight batching/KV-cache management, paired with AI-agent-tuned GPU kernels and interleaved pipeline parallelism across prefill stages. On 8x H200 GPUs running Kimi K2.7 Code at high concurrency, Infire achieved up to **~44% faster prefill** and **~14% faster decode** than **SGLang 0.5.18**, lowering Time-To-First-Token (TTFT).
2. **Three-Component Disaggregated Prefill/Decode (PD) Topology:**
   - **`infire-server-router`:** Runs on any node, exposes an OpenAI-compatible HTTP `/v1/chat/completions` API, generates a `request_id` and deterministic sampling seed, and fans the request out to both prefill and decode servers.
   - **Prefill Server (`infire-server --execution-mode=prefill`):** Runs on 8x H200 GPUs configured with **TP4 / PP2** (Tensor Parallel 4, Pipeline Parallel 2) optimized for compute-bound prompt processing; populates the KV cache and samples the first output token $y_0$.
   - **Decode Server:** Runs on 8x H200 GPUs configured with **TP8 / PP1** (Tensor Parallel 8, Pipeline Parallel 1) optimized for memory-bandwidth-bound token generation (`y_1, y_2, ...`).
3. **Zero-CPU-Staging RDMA KV-Cache Transfer via Mooncake:** At startup, Infire preallocates GPU memory for KV-cache pages and registers those GPU buffers for RDMA. Using Rust bindings to **Mooncake's Transfer Engine**, the prefill GPU pool writes `fp8_e4m3` KV-cache pages directly into the decode GPUs' preallocated physical memory addresses over InfiniBand/RDMA—bypassing CPU DRAM.
4. **Two-Phase Coordination Protocol (`PUT /prefills/<request-id>/destination`):**
   - Both prefill and decode servers independently tokenize the prompt.
   - Decode calculates required KV pages and sends `PUT /prefills/<request-id>/destination` containing `prompt_token_count`, `prompt_token_digest` (SHA-256), `layout` metadata (`architecture`, `cache_dtype: fp8_e4m3`, `tokens_per_page: 64`, `layer_count`, `row_bytes`, `page_bytes`, TP/PP topology), and Mooncake rank/physical page memory addresses.
   - Prefill validates token count, digest, and layout compatibility, transfers the prompt KV cache via RDMA, releases its KV pages (or expires them after **300 seconds** if no destination arrives), and returns HTTP `200 OK` with `transferred_tokens`, `transferred_bytes`, and `first_token` ($y_0$).
   - Decode emits $y_0$ and streams $y_1 \dots y_n$ back through the router to the client.

### Data Flow & Lifecycle
1. **Startup:** Prefill (`TP4/PP2`) and Decode (`TP8/PP1`) servers preallocate GPU KV-cache pages, register them with RDMA, and advertise Mooncake `IP:port` endpoints on a private network (no app-layer auth on internal disaggregation endpoints).
2. **Request Fan-Out:** Client sends completion request -> `infire-server-router` assigns `request_id` + sampling seed and forwards prompt to both Prefill and Decode servers.
3. **Parallel Compute & Destination Registration:** Prefill computes prompt KV cache and samples $y_0$; concurrently, Decode tokenizes the prompt, allocates destination KV pages, and sends `PUT /prefills/<request-id>/destination` with SHA-256 token digest, layout schema, and per-rank RDMA page addresses.
4. **Validation & RDMA Transfer:** Prefill verifies digest/count/layout match -> Mooncake Transfer Engine executes GPU-to-GPU RDMA transfer -> Prefill frees prompt pages and returns receipt with $y_0$.
5. **Streaming Generation:** Decode emits $y_0$, begins autoregressive generation from $y_1$, and streams tokens back via the router.

### Before vs. After Comparison
| Dimension | Before (Monolithic Single-Pool / Early Engine) | After (Infire + Disaggregated PD over RDMA) |
|---|---|---|
| **Prefill & Decode Placement** | Colocated on the same GPUs (compute-bound prefill stalls memory-bound decode) | Physically separated onto **Prefill (`TP4/PP2`)** and **Decode (`TP8/PP1`)** GPU pools |
| **Model & Parallelism Scope** | Single-GPU Llama 3.1-8B | Multi-GPU 8x H200 MoE + **MLA** models (Kimi K2.5, Kimi K2.7 Code) with interleaved PP |
| **KV-Cache Movement** | N/A (local) or staged via CPU/HTTP | Direct GPU-to-GPU **RDMA** via **Mooncake** Rust bindings (`fp8_e4m3` KV pages, zero CPU staging) |
| **Prefill / Decode Throughput (8x H200)** | Baseline / SGLang 0.5.18 reference | Up to **~44% faster prefill** and **~14% faster decode** at high concurrency |
| **Production Workers AI Tail Latency** | Shared-GPU contention spikes | Disaggregation in Workers AI cut **p90 time-per-token by ~3x** |

### Architecture & Interaction Diagram
```mermaid
flowchart LR
    C["Client / Agent<br/>(OpenAI HTTP API)"] -->|"POST /v1/chat/completions"| R["infire-server-router<br/>(Assigns request_id + seed)"]

    subgraph PNODE["Prefill Pool (8x H200, TP4 / PP2 - Compute Bound)"]
        PS["infire-server<br/>(--execution-mode=prefill)"]
        PGPU[("Preallocated GPU KV Pages<br/>(fp8_e4m3, RDMA Registered)")]
        PS --- PGPU
    end

    subgraph DNODE["Decode Pool (8x H200, TP8 / PP1 - Bandwidth Bound)"]
        DS["infire-server<br/>(Decode Mode)"]
        DGPU[("Preallocated GPU KV Pages<br/>(Mooncake Rank/Phys Addrs)")]
        DS --- DGPU
    end

    R -->|"1a. Prompt + seed"| PS
    R -->|"1b. Prompt + seed"| DS
    DS -->|"2. PUT /prefills/id/destination<br/>(SHA-256 Digest, Layout, Page Addrs)"| PS
    PGPU -->|"3. Direct GPU-to-GPU RDMA<br/>(Mooncake Transfer Engine)"| DGPU
    PS -->|"4. 200 OK Receipt + y0"| DS
    DS -->|"5. Stream y0, y1..yn"| R
    R -->|"SSE Token Stream"| C
```

```mermaid
sequenceDiagram
    participant Client as "Client"
    participant Router as "infire-server-router"
    participant Prefill as "Prefill Server (TP4/PP2)"
    participant Decode as "Decode Server (TP8/PP1)"

    Client->>Router: "POST /v1/chat/completions"
    par "Concurrent Fan-out"
        Router->>Prefill: "Forward request_id + seed + prompt"
        Router->>Decode: "Forward request_id + seed + prompt"
    end
    Prefill->>Prefill: "Tokenize, compute prompt KV cache, sample y0"
    Decode->>Decode: "Tokenize prompt, allocate physical KV pages"
    Decode->>Prefill: "PUT /prefills/<id>/destination (digest, layout, Mooncake addrs)"
    Prefill->>Prefill: "Verify token count, SHA-256 digest & FP8 layout"
    Prefill->>Decode: "RDMA Transfer Engine: copy prompt KV pages directly to GPU"
    Prefill-->>Decode: "200 OK {transferred_bytes, first_token: y0} & release pages"
    Decode-->>Router: "Emit y0, generate & stream y1..yn"
    Router-->>Client: "Stream completion tokens"
```

## 3. Why This Choice & Trade-offs ("Why this over alternatives?")

### Alternatives Considered & Why Rejected
1. **Keeping Prefill & Decode Colocated on Shared GPUs:** Rejected for latency-sensitive production workloads because compute-bound prefill bursts interfere with memory-bandwidth-bound decode iterations—causing ~3x worse p90 time-per-token in Workers AI compared to disaggregated serving.
2. **Transferring KV Cache via CPU Memory / Standard TCP:** Rejected because a 256k-token prompt's KV cache on Kimi K2.7 Code is 144 GB in BF16 (72 GB in FP8). Staging through CPU memory and TCP would add prohibitive PCIe/DRAM hops and latency compared to 11.2 ms (8k BF16) / 360 ms (256k BF16) theoretical transfer over 8x 400 Gb/s InfiniBand RDMA (halved in FP8).
3. **Continuing Infire as Cloudflare's Primary Long-Term Engine for All New Models:** Rejected strategically after Infire served its research purpose! While Infire beat SGLang 0.5.18 on Kimi K2.7 Code benchmarks, supporting every rapid architectural shift (e.g., Kimi K3.1 Pro scaling 1T -> 2.8T with new attention/dtypes) required ongoing human verification and pulled engineers away from higher-value agent/platform work. Cloudflare chose to open-source Infire and leverage large open-source communities (SGLang, vLLM) for day-to-day model coverage.

### Downsides & Operational Costs Accepted
- **No Application-Layer Auth on Internal PD Endpoints:** Infire's disaggregated prefill/decode endpoints have zero application-layer authentication, requiring deployment strictly on an isolated private network.
- **FP8-Only Disaggregation & Topology Coupling:** Disaggregated KV transfer supports only `fp8_e4m3`, and both sides must match exact `layout_version`, `architecture`, `cache_dtype`, and `prompt_token_digest`—meaning mismatched tokenizers or cache formats fail transfer validation.
- **300-Second Orphaned Cache Timeout Risk:** If a decode server fails before sending `PUT /prefills/<id>/destination`, the prefill server holds the finished KV pages for up to 300 seconds, risking memory pressure under heavy decode failures.
- **Ecosystem Maintenance Burden (Build vs. Buy Lesson):** Maintaining a custom engine in Rust/CUDA against an entire ecosystem (vLLM/SGLang) proved unsustainable for tracking frontier model churn, leading Cloudflare to reclassify Infire as an open-source reference implementation rather than its main production path.

### Industry & Cross-Company Comparison
- **Industry Standard (SGLang + Mooncake, vLLM Disaggregated PD, NVIDIA Dynamo):** Disaggregated prefill/decode with Mooncake RDMA is the emerging industry blueprint for high-concurrency long-context LLM serving; Infire implements the exact same Mooncake Transfer Engine pattern in memory-safe Rust instead of Python/C++.
- **Peer Comparison in This Repo:** Compare with **Spotify's TensorRT-LLM Generative Inference** ([`03-spotify/03-generative-recommendation-inference-tensorrt-llm.md`](../03-spotify/03-generative-recommendation-inference-tensorrt-llm.md)) and **Netflix's Inference Model Serving** ([`10-netflix/03-inference-model-serving-classical-to-llms.md`](../10-netflix/03-inference-model-serving-classical-to-llms.md)), which adopt vendor/OSS serving stacks (TensorRT-LLM, Triton) rather than writing a full engine from scratch; and **Meta's MetaRoCE** ([`05-meta/01-metaroce-rdma-transport-ai-ethernet.md`](../05-meta/01-metaroce-rdma-transport-ai-ethernet.md)), which builds the underlying Ethernet RDMA transport that fabrics like Infire's KV transfer rely upon.

## 4. Core Concepts Explained

### Concept 1: Prefill vs. Decode Phase Characteristics & Disaggregation
- **Mechanics:** *Prefill* processes all prompt tokens in parallel using dense matrix multiplications (compute/FLOPs-bound, saturating Tensor Cores). *Decode* generates one token per step, loading the entire model weights and KV cache from HBM for a single vector-matrix operation (memory-bandwidth-bound).
- **Invariants:** Disaggregation assigns distinct parallelism topologies per phase—e.g., `TP4/PP2` for prefill (pipeline parallelism interleaves prompt chunks) and `TP8/PP1` for decode (maximum HBM bandwidth across 8 GPUs with zero pipeline bubble).
- **Failure Modes:** For very short prompts or low-bandwidth networks, RDMA KV-transfer time can exceed the latency saved by separating prefill and decode.
- **When to Use:** High-concurrency LLM serving with mixed long-prompt and streaming-decode SLAs where TTFT and time-per-token (ITL/TPOT) must scale independently.

### Concept 2: Multi-Head Latent Attention (MLA) & KV-Cache Compression
- **Mechanics:** Standard Multi-Head/Grouped-Query Attention caches large K and V tensors per attention head per token. **MLA** (used in DeepSeek/Kimi models) projects keys and values into a single compact low-rank latent KV vector (plus a decoupled positional key), shrinking KV memory footprint dramatically for long contexts.
- **Invariants:** Even with MLA, `256k` contexts still span gigabytes per request across layers (`row_bytes: 576`, `61` layers in Kimi K2), making FP8 quantization (`fp8_e4m3`) essential for network KV transfers.
- **Failure Modes:** Requires specialized fused kernels and layout-aware KV paging; naive attention kernels lose MLA's memory-bandwidth gains.
- **When to Use:** Long-context MoE models where KV-cache capacity and HBM bandwidth limit batch size.

### Concept 3: GPU-Direct RDMA KV-Cache Transfer (Mooncake)
- **Mechanics:** Rather than copying GPU VRAM -> CPU RAM -> NIC -> network -> CPU RAM -> GPU VRAM, preallocated GPU memory pages are pinned and registered with the RDMA NIC (`Mooncake Transfer Engine`). The sender NIC DMAs KV bytes directly out of prefill HBM and writes them straight into the receiver decode HBM physical addresses.
- **Invariants:** Both endpoints must agree on exact byte layouts (`tokens_per_page`, `layer_count`, `cache_dtype`, tensor-parallel rank mapping) and pre-verify prompt token identity (`SHA-256` digest of token IDs) before writing to raw GPU addresses.
- **Failure Modes:** Network congestion or missing RDMA fabrics bottleneck transfer; lack of app-layer auth on raw memory endpoints requires strict private VPC/VLAN isolation.
- **When to Use:** Multi-node disaggregated LLM serving over InfiniBand or RoCEv2/MetaRoCE fabrics.

### Concept 4: Build vs. Adopt Trade-Off in Fast-Moving Infrastructure
- **Mechanics:** Building a custom engine gives deep low-level control (Rust memory safety, zero Python GIL/overhead, custom kernel tuning) and organizational expertise—even informing adjacent wins like **Omni** and **Unweight**. However, when underlying abstractions (model architectures, attention variants, weight formats) churn monthly, community engines (`vLLM`, `SGLang`) amortize adaptation cost across hundreds of contributors.
- **Invariants:** Build custom core engines only when the underlying interfaces are stable or your differentiation justifies continuous porting cost; otherwise treat custom builds as focused R&D prototypes and contribute upstream.
- **Failure Modes:** Sunk-cost fallacy—keeping an internal engine in production after community engines catch up slows product velocity.
- **When to Use:** Strategic architecture reviews deciding between in-house systems and open-source foundations.

## 5. Interview Angle & Study Material

### How to Frame This in a System Design Interview
- **When to Bring This Up:** Designing a multi-tenant LLM serving platform (ChatGPT/Workers AI-style), optimizing TTFT vs. inter-token latency (TPOT), long-context RAG serving, or debating "build vs. buy/open-source" for fast-moving ML infra.
- **30-Second Pitch:** *"In LLM serving, prefill is compute-bound and decode is memory-bandwidth-bound, so running them on the same GPUs causes long prompts to stall token streaming—cutting Workers AI's p90 time-per-token by ~3x once separated. Infire implements disaggregated prefill/decode in Rust: a router sends requests to a `TP4/PP2` prefill pool and a `TP8/PP1` decode pool, prefill validates the prompt's SHA-256 token digest and `fp8_e4m3` layout, and Mooncake transfers KV-cache pages directly GPU-to-GPU over RDMA without CPU staging. Equally important is Cloudflare's engineering lesson: despite beating SGLang by up to 44% prefill on Kimi K2.7 Code, they open-sourced Infire rather than chasing every new model architecture in-house."*
- **Key Metrics to Cite:** ~3x p90 time-per-token reduction in Workers AI via disaggregation; up to ~44% faster prefill and ~14% faster decode vs. SGLang 0.5.18 on 8x H200 (Kimi K2.7 Code); 4.50 GB (8k) / 144 GB (256k) BF16 KV cache (halved in FP8), taking 11.2 ms / 360 ms theoretical over 8x 400 Gb/s InfiniBand; 300s orphaned KV cache TTL.

### Common Interviewer Follow-Up Questions & Answers
1. **Q:** *Why do the prefill and decode servers use different parallelism topologies (`TP4/PP2` vs. `TP8/PP1`) on identical 8x H200 machines?*
   **A:** Prefill is compute-bound and processes thousands of prompt tokens at once, so **Pipeline Parallelism (`PP2`)** lets Infire interleave multiple requests across GPU stages concurrently while `TP4` splits tensor compute cleanly. Decode is memory-bandwidth-bound generating one token per step, where pipeline bubbles hurt latency; **full Tensor Parallelism (`TP8/PP1`)** maximizes aggregate HBM bandwidth across all 8 H200s per step.
2. **Q:** *Why does the decode server send a SHA-256 `prompt_token_digest` and full layout JSON in `PUT /prefills/<id>/destination` before RDMA starts?*
   **A:** Because RDMA writes directly into raw physical GPU memory addresses (`0x1000000000` per rank). If decode and prefill tokenized differently, used different `tokens_per_page`, or expected different `cache_dtype` (`fp8_e4m3` vs BF16), writing raw bytes would silently corrupt model output or crash kernels. Checking token count, SHA-256 token digest, and layout compatibility prevents silent corruption.
3. **Q:** *If Infire was ~44% faster on prefill than SGLang on Kimi K2.7 Code, why did Cloudflare decide NOT to use it for all new Workers AI model deployments?*
   **A:** Model architectures churn too fast (e.g., Kimi K3.1 Pro growing 1T -> 2.8T parameters with new attention mechanisms and activation dtypes). Even when AI coding agents write initial model/kernel code, engineers still have to prompt, review, test, deploy, and monitor every new model—consuming time better spent on agent APIs and platform layers atop community engines like SGLang and vLLM.
4. **Q:** *How does Infire avoid transferring `y_0` separately or wasting a decode step after KV transfer?*
   **A:** The prefill server computes the prompt KV cache *and* samples the first output token $y_0$, returning `first_token` inside the HTTP `200 OK` receipt once the RDMA KV transfer completes—so decode immediately emits $y_0$ to the user and begins generating $y_1$.

### Study Flashcards & Quiz Prompts
1. **Prompt / Front:** Why does colocating prefill and decode hurt LLM serving p90 latency, and what hardware resource bottlenecks each phase?
   **Answer / Rubric:** **Prefill** is **compute-bound** (FLOPs); **decode** is **memory-bandwidth-bound** (HBM bandwidth loading weights + KV cache per token). When colocated, bursty prefills preempt or delay decode steps; separating them cut Workers AI's p90 time-per-token by **~3x**.
2. **Prompt / Front:** Walk through the 5 steps of a request in Infire's disaggregated prefill/decode architecture.
   **Answer / Rubric:** (1) `infire-server-router` sends prompt + `request_id` + seed to both Prefill and Decode; (2) Prefill computes KV cache + samples $y_0$ while Decode tokenizes + allocates GPU pages; (3) Decode sends `PUT /prefills/<id>/destination` with token digest, layout, and Mooncake RDMA addresses; (4) Prefill validates metadata, RDMA-transfers FP8 KV pages GPU-to-GPU, frees pages (300s timeout if orphaned), and returns $y_0$; (5) Decode emits $y_0$ and streams $y_1 \dots y_n$.
3. **Prompt / Front:** What is the difference between standard GQA KV caching (Llama 4 Scout) and MLA (Kimi K2.5 / K2.7 Code)?
   **Answer / Rubric:** GQA caches full key and value vectors per KV head; **Multi-head Latent Attention (MLA)** caches a compact compressed latent KV vector plus positional key per token, shrinking KV cache size for long contexts.

### Small-Scale & Side-Project Adaptation
- **Use vLLM or SGLang Instead of Writing a Custom Rust/CUDA Engine:** For 1–8 GPUs, deploy **vLLM** or **SGLang** directly via Docker/Modal/RunPod with OpenAI-compatible endpoints—you get continuous batching, PagedAttention, FP8 KV cache, and immediate day-1 support for new open-weight models.
- **When to Turn On Disaggregated PD:** Only split prefill and decode pools when you have >=2 multi-GPU nodes connected over RDMA (InfiniBand/RoCE) **and** long-context prompts (>8k–32k tokens) are visibly spiking decode inter-token latency. On a single node, **chunked prefill** inside vLLM/SGLang delivers 80% of the benefit with zero RDMA complexity.
- **Apply the Python-to-Rust / Streaming Poll Pattern:** If building local edge tools or custom schedulers, Infire's non-blocking `poll()` streaming iterator design is a clean pattern for driving native Rust/C++ async execution from a lightweight Python or HTTP wrapper without thread-pool deadlocks.
