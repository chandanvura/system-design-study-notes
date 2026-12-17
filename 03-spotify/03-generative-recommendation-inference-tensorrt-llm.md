# Advancing Generative Recommendation Inference: our collaboration with NVIDIA on TensorRT LLM

- **Company:** Spotify
- **Blog Index:** https://engineering.atspotify.com/
- **Primary Source Article:** [Advancing Generative Recommendation Inference: our collaboration with NVIDIA on TensorRT LLM](https://engineering.atspotify.com/2026/10/advancing-generative-recommendation-inference-our-collaboration-with-nvidia-on-tensorrt-llm)
- **Published:** 2026-10-16
- **Themes:** AI Infrastructure / ML Platforms, Compute / Scheduling / Orchestration
- **Scale / Domain:** Real-time personalized LLM recommendations across Spotify surfaces (podcasts, music, conversational discovery); Qwen3 1.7B benchmark achieving up to 54% cost reduction for beam search and up to 7% cost reduction for multi-item scoring.

## 1. The Problem & Trigger ("Why did they change?")

### Context & Scale
Traditional recommendation stacks rely on separate multi-stage candidate retrieval and ranking pipelines per product surface. In January 2026, Spotify launched generative podcast retrieval grounded in the **PLUM** paper and its own Semantic ID architecture (*"Deploying Semantic ID-based Generative Retrieval for Large-Scale Podcast Discovery at Spotify"*), replacing fragmented rankers with a **Large Personalized Language Model** serving real-time recommendations across surfaces.

This workload relies on two non-standard LLM inference patterns plus low-overhead user personalization:
1. **Beam Search Decoding:** Exploring multiple active token paths ("beams") simultaneously to generate top-scoring **Semantic IDs** that map to catalog items.
2. **Candidate Scoring:** Extracting log-probabilities (`logprobs`) over a set of candidate items to rank them.
3. **Dense User Personalization:** Injecting long-term user taste vectors into LLM prompts without blowing up context length.

### Bottlenecks & Failure Modes
1. **Split Inference Stack (vLLM + SGLang):** Spotify had to operate **two** separate inference engines because no single open-source engine supported all required primitives efficiently—**vLLM** for beam search + soft tokens, and **SGLang** for single-request multi-item candidate scoring (via candidate masking).
2. **vLLM Beam Search CPU Bottleneck & KV Recomputation:** vLLM implemented beam search *outside* the core GPU engine, creating CPU-side host scheduling bottlenecks and forcing additional GPU work to recompute partially filled KV cache blocks. Because high-end GPUs stayed underutilized, Spotify had to run lower-tier accelerators to stay at an economical load point.
3. **Prompt Bloat from Plain User Text:** Serializing full listening history as text tokens blew past strict real-time latency and GPU memory budgets (limiting text history to only the most recent real-time streams).
4. **Naive Candidate Scoring Fan-Out:** Running 1 inference request per candidate to extract `logprobs` multiplies network/framework/prefill overhead linearly with candidate count.

### Trigger for Change
As generative recommendations expanded beyond podcasts to multiple Spotify surfaces, maintaining dual inference engines (vLLM + SGLang) while leaving high-end GPU compute stranded behind CPU beam-search bottlenecks blocked cost-effective scaling. Spotify partnered with NVIDIA to achieve full feature parity and hardware efficiency inside **TensorRT LLM (TRT-LLM)**.

## 2. The Solution & Architecture ("What did they introduce?")

### Core Components & Patterns
1. **Unified TensorRT LLM Inference Engine (via Co-Engineered Upstream Contributions):**
   - **In-Sampler Beam Search (`v1.2.0rc3`):** Moved beam search directly into TRT-LLM's PyTorch-based sampler (replacing the rigid legacy C++ sampler) and paired it with **overlap scheduling** and multi-sequence return, eliminating CPU host bottlenecks and KV-block recomputation.
   - **Out-of-Tree Model Support in `trtllm-serve` (`v1.2.0rc4`):** Enabled custom model architectures without forking TRT-LLM core.
   - **Multi-Modal Embedding Injection (`v1.3.0rc0`):** Exposed `image_embeds` request parameters to pass dense non-text embeddings into the prompt pipeline.
   - **Multi-Item Candidate Scoring Python API (`v1.3.0rc20`):** Implemented SGLang-style candidate masking inside TRT-LLM so a single request scores `N` candidates with shared prefix compute (and compute scaling linearly with candidate count without per-candidate request overhead), fronted by a custom serving layer for efficient tokenization and batching.
2. **Soft-Token Personalization Plugin (*Embedding to Prefix*):**
   - Implemented as a customized **Qwen3 extension plugin** via TRT-LLM's out-of-tree model support.
   - Projects an existing dense user embedding vector (passed via `image_embeds`) into the LLM's token embedding space as a **single soft token**, replacing a placeholder in the prompt before the initial forward pass (with the LLM fine-tuned on a subset of weights to attend to this soft token).
3. **Evaluated Alternative Personalization Representations:**
   - Kept *Plain User Text* only for short real-time recent streams; continued R&D on *User Semantic IDs* (extending vocabulary with user ID tokens, not yet production-ready).

### Data Flow & Lifecycle
1. **Personalization & Prompt Assembly:** Online recommendation caller fetches the user's dense taste embedding (plus optional short real-time stream text) and sends a request to `trtllm-serve` with the user vector passed in `image_embeds`.
2. **Soft Token Projection:** Spotify's out-of-tree Qwen3 plugin intercepts `image_embeds`, projects the dense user vector into the LLM embedding dimension, and injects the resulting single soft token into the prompt embeddings before the first transformer layer.
3. **Workload Execution Mode:**
   - *Generative Retrieval (Beam Search):* TRT-LLM's PyTorch sampler + overlap scheduler maintains top-`k` beams entirely on GPU without host stalls or KV recomputation, returning multiple Semantic ID sequences mapped back to catalog items.
   - *Ranking (Multi-Item Scoring):* Custom serving layer tokenizes/batches the shared user prefix + masked candidates into one TRT-LLM Python API call (using prefill-only/candidate-masking execution) and aggregates `logprobs` to rank candidates.

### Before vs. After Comparison
| Dimension | Before (Split vLLM + SGLang Stack) | After (Unified TensorRT LLM + Qwen3 Plugin) |
|---|---|---|
| **Inference Engines** | Two separate stacks: vLLM (beam search + soft tokens) & SGLang (candidate scoring) | Single unified **TensorRT LLM** stack supporting all three capabilities |
| **Beam Search Execution** | Outside core GPU engine in vLLM -> CPU host bottleneck + partially filled KV-block recomputation | Inside PyTorch-based TRT-LLM sampler + overlap scheduling on GPU |
| **Hardware Utilization & Cost** | Forced onto lower-tier GPUs due to underutilization on high-end GPUs | High GPU utilization; **up to 54% cost reduction** for beam search (Qwen3 1.7B) |
| **Candidate Scoring** | SGLang candidate masking (separate stack from beam search) | TRT-LLM Python API multi-item scoring (`v1.3.0rc20`) with **up to 7% cost reduction** |
| **User Personalization** | Plain text history bloated prompts; soft tokens tied to custom vLLM fork | Standardized `image_embeds` + out-of-tree Qwen3 extension plugin projecting user vectors to 1 soft token |

### Architecture & Interaction Diagram
```mermaid
flowchart TD
    Caller["Recommendation Caller<br/>(Home / Podcast / Search)"] -->|"User Vector + Context"| Router{"Workload Mode"}
    Router -->|"Candidate Generation"| Serve["trtllm-serve + Custom Serving Layer<br/>(Tokenization & Request Batching)"]
    Router -->|"Candidate Ranking"| Serve

    subgraph TRT["Unified TensorRT LLM Engine (GPU)"]
        Plugin["Out-of-Tree Qwen3 Plugin<br/>(image_embeds -> 1 Soft Token)"] -->|"Prefill Shared Prefix"| Forward["Transformer Forward Pass<br/>& Paged KV Cache"]
        Forward -->|"Retrieval Path"| Beam["PyTorch In-Engine Beam Search<br/>+ Overlap Scheduling"]
        Forward -->|"Scoring Path"| Mask["Multi-Item Candidate Masking<br/>(Logprobs Extraction)"]
    end

    Serve -->|"Invoke TRT-LLM"| Plugin
    Beam -->|"Top-k Semantic IDs"| Map["Semantic ID -> Catalog Item Mapper"]
    Mask -->|"Ranked Candidates"| Caller
    Map -->|"Candidate List"| Caller
```

## 3. Why This Choice & Trade-offs ("Why this over alternatives?")

### Alternatives Considered & Why Rejected
1. **Staying on vLLM for Beam Search & Soft Tokens + SGLang for Scoring:**
   - *Why rejected:* Operating two distinct LLM serving stacks doubled engineering maintenance, deployment pipelines, and capacity fragmentation. Moreover, vLLM's CPU-side beam search and KV recomputation prevented utilizing high-end GPUs efficiently.
2. **Plain User Text Personalization:**
   - *Why rejected:* Encoding months/years of user listening history as text tokens creates huge prompt lengths that breach real-time latency budgets and consume excessive GPU prefill/KV memory.
3. **User Semantic IDs (Vocabulary Extension):**
   - *Why deferred:* Compact in prompts and requires no custom inference plugins, but extending vocabulary and fine-tuning user-level semantic IDs still required further research before production readiness compared to existing dense embeddings.

### Downsides & Operational Costs Accepted
- **Custom Serving Layer Still Required for Scoring:** While TRT-LLM added multi-item scoring to its Python API (`v1.3.0rc20`), Spotify still had to build and maintain a custom serving wrapper for efficient tokenization and request batching.
- **Custom Out-of-Tree Model Plugin Maintenance:** Injecting user vectors via `image_embeds` and a custom Qwen3 plugin ties inference deployments to upstream TRT-LLM plugin APIs and release candidates (`v1.2.0rc3`–`v1.3.0rc20`).
- **Modest Scoring Cost Gain vs. Beam Search:** While beam search saw a massive **54%** cost drop, multi-item scoring delivered a more modest **up to 7%** cost reduction over SGLang (the primary win for scoring was *stack unification*).

### Industry & Cross-Company Comparison
- **Netflix Model Serving (`10-netflix/03`) & Cloudflare Infire (`06-cloudflare/02`):** Netflix standardized classical-to-LLM inference on NVIDIA Triton + Open Inference Protocol, while Cloudflare built Infire in Rust with disaggregated prefill over RDMA. Spotify uniquely focuses on *recommendation-specific LLM primitives* (in-engine beam search over Semantic IDs, multi-item candidate masking, and soft-token embedding injection).
- **LinkedIn Candidate Masking in SGLang:** Spotify explicitly notes adopting SGLang's multi-item scoring technique pioneered with LinkedIn engineering, then porting that exact pattern into TensorRT LLM to unify its stack.

## 4. Core Concepts Explained

### Concept 1: Soft Tokens (*Embedding to Prefix*)
- **Mechanics:** Instead of converting a user's history into hundreds of discrete text tokens, a learned projection layer maps an existing dense user embedding vector (from collaborative filtering/two-tower models) directly into the LLM's token embedding dimension as a single synthetic "soft token" prepended before the first transformer layer.
- **Invariants:** The LLM must be fine-tuned (at least partially) alongside the projection head so self-attention layers know how to condition generation on the soft token; the projection version and LLM checkpoint must stay coupled.
- **When to use:** Whenever you already maintain rich dense user/item embeddings and need ultra-low-latency LLM personalization without paying for 1,000+ context tokens per request.

### Concept 2: In-Engine Beam Search & Overlap Scheduling
- **Mechanics:** Beam search keeps the top-`B` highest-probability token sequences active at each decoding step rather than greedily sampling 1 token. When executed outside the GPU engine (CPU-side), the host stalls between steps and partially filled KV blocks get recomputed. Moving beam search into the GPU sampler and overlapping host scheduling with GPU execution keeps TensorCores saturated.
- **Invariants:** Beam width `B` multiplies active KV cache branches until shared prefixes are deduplicated via tree/paged attention.
- **When to use:** Generative retrieval over structured Semantic IDs (where each item is a short sequence of 3–6 hierarchical tokens) or constrained structured decoding.

### Concept 3: Multi-Item Candidate Scoring via Candidate Masking
- **Mechanics:** To rank `N` items with an LLM, all `N` candidates share the same user prompt prefix. Instead of running `N` separate requests (recomputing the user prefix `N` times) or letting candidates attend to each other, **candidate masking** places the shared prefix followed by all `N` candidate token sequences in a single forward pass with a custom attention mask: every candidate attends to the shared prefix and itself, but *not* to sibling candidates.
- **Invariants:** Total compute scales linearly with `N` candidate tokens (not `N × prefix`), while preserving mathematical equivalence to `N` independent requests.

## 5. Interview Angle & Study Material

### How to Frame This in a System Design Interview
- **When to bring this up:** Designing next-gen generative recommendation or search ranking systems using LLMs where latency (<100 ms) and GPU cost prevent naive 2,000-token user-history prompts or per-item LLM fan-out.
- **30-Second Pitch:** *"Naive LLM recommenders blow latency and GPU budgets in two places: stuffing user history as text into every prompt, and fanning out one scoring request per candidate. Spotify solves both by projecting existing dense user vectors into a single 'soft token' (Embedding-to-Prefix), using multi-item candidate masking to share prefix prefill across all candidates in one pass, and running beam search inside TensorRT LLM's GPU sampler—cutting beam-search serving cost by up to 54%."*
- **Key Metrics to Cite:** Qwen3 1.7B: up to **54% cost reduction** on beam search and **7%** on scoring; unified vLLM + SGLang into single TensorRT LLM stack.

### Common Interviewer Follow-Up Questions & Answers
1. **Q:** *How do you personalize an LLM recommender without blowing up prompt length with 500 past tracks/podcasts?*
   **A:** Use **Soft Tokens** (*Embedding to Prefix*): reuse existing dense user embeddings, pass them through a lightweight learned projection into the LLM's embedding dimension, and inject a single soft token before the forward pass (keeping plain text only for a tiny window of ultra-recent real-time interactions).
2. **Q:** *Why was vLLM's beam search slow on high-end GPUs for Semantic ID generation?*
   **A:** vLLM ran beam search logic outside the core GPU engine, introducing CPU-side synchronization bottlenecks and forcing GPU recomputation of partially filled KV cache blocks. Moving beam search into TRT-LLM's PyTorch sampler with overlap scheduling eliminated those host stalls.
3. **Q:** *How does multi-item candidate scoring avoid paying `N×` prefix compute when ranking `N` candidates?*
   **A:** Using **candidate masking** in a single forward pass: the shared user prefix is computed once, and a structured attention mask lets each candidate attend only to the prefix and its own tokens (isolating candidates from one another) so `logprobs` are extracted in one batched pass.

### Study Flashcards & Quiz Prompts
1. **Prompt / Front:** Compare the three personalization methods Spotify tested for LLM recommendations (Plain Text, User Semantic IDs, Soft Tokens).
   **Answer / Rubric:** Plain text: simple but huge prompts -> high latency/GPU cost (used only for recent real-time streams). User Semantic IDs: compact vocab tokens, no custom inference plugin, but still in R&D. Soft Tokens: projects dense user embedding into 1 token via custom plugin + fine-tuning; production winner.
2. **Prompt / Front:** What four capabilities did Spotify and NVIDIA add to TensorRT LLM to replace vLLM + SGLang?
   **Answer / Rubric:** (1) Multi-sequence return in beam search (`v1.2.0rc3`); (2) out-of-tree model support in `trtllm-serve` (`v1.2.0rc4`); (3) multi-modal embedding injection via `image_embeds` (`v1.3.0rc0`); (4) multi-item scoring Python API (`v1.3.0rc20`).
3. **Prompt / Front:** How do Semantic IDs connect generative LLM output to an actual catalog recommendation?
   **Answer / Rubric:** Beam search decodes top-`k` probable token sequences representing discrete **Semantic IDs**, which are then deterministically mapped back to catalog items (podcasts/tracks) for serving.

### Small-Scale & Side-Project Adaptation
- **1–3 Person Team Setup:** Do not write custom C++/TensorRT-LLM out-of-tree plugins initially. Start with a standard open-source engine (vLLM or SGLang) for prototyping: use SGLang's native RadixAttention/prefix-caching for multi-item scoring and encode short user summaries (top-5 genres + last-5 items) as concise text. Only introduce soft-token projection plugins and TensorRT-LLM compilation once GPU inference spend becomes a top-3 infrastructure cost.
