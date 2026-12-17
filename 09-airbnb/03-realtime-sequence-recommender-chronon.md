# The guest journey, updated in real time: extending Airbnb’s sequence recommender with Chronon

- **Company:** Airbnb
- **Blog Index:** https://airbnb.tech/
- **Primary Source Article:** [The guest journey, updated in real time: extending Airbnb’s sequence recommender with Chronon](https://airbnb.tech/ai-ml/the-guest-journey-updated-in-real-time-extending-airbnbs-sequence-recommender-with-chronon/)
- **Published:** 2026-09-23
- **Themes:** AI Infrastructure / ML Platforms, Streaming / Event Pipelines
- **Scale / Domain:** Real-time guest sequence embedding generation for Airbnb search ranking via open-source Chronon, cutting staleness from ~2 days to <1 minute (10–30s typical) with +1.67% NDCG and ~0.33% gain in uncancelled bookings.

---

## 1. The Problem & Trigger ("Why did they change?")

### Context & Scale
Airbnb's search ranking pipeline personalizes results using a Transformer-based sequence encoder (*JourneyFormer*) that encodes a guest's historical bookings, reviews, and browsing activity into a dense guest embedding. To keep heavy multi-layer Transformer inference off the critical synchronous search path, Airbnb split inference into two stages:
1. **Offline (Daily Batch):** Each night, a batch job processed the previous day's guest activity and wrote updated embeddings to a low-latency online feature store.
2. **Online (Real-Time Lookup):** During a live search request, the ranking model fetched the precomputed guest embedding from the store and combined it with query context to score candidate listings.

### Bottlenecks & Failure Modes
While decoupling Transformer inference kept search latency low, the daily batch cadence created an unacceptable freshness gap for active trip planners:

1. **Multi-day effective staleness (~2 days):** Staleness stemmed from two sources—the 24-hour batch schedule itself plus the batch pipeline's processing lag. A guest browsing a dozen listings on Tuesday afternoon would not see those signals reflected in search rankings until Wednesday night or Thursday.
2. **Batch-coupled inference architecture:** The Transformer sequence encoder was built to run over a full day's offline snapshot rather than reacting incrementally to individual click/view events.
3. **Fragmented event streams vs. unified sequence state:** Guest actions (listing views, searches, other interactions) arrive on separate real-time streams. Reacting to a single raw event in isolation risks losing the guest's longer-term historical profile or introducing **training-serving skew** relative to the batch encoder.

### Trigger for Change
Running the daily batch job more frequently (e.g., hourly micro-batches) could not eliminate the structural lag of scheduled snapshots. Airbnb needed an event-driven architecture that reacted within seconds to in-session browsing, merged new clicks with long-term sequence history consistently, and reused the exact same model and feature platform (**Chronon**) without duplicating offline logic.

---

## 2. The Solution & Architecture ("What did they introduce?")

### Core Components & Patterns
Rather than building a bespoke streaming pipeline for search ranking, Airbnb added two general-purpose capabilities to **Chronon** (Airbnb's open-source ML feature platform):

1. **Chronon Streaming Aggregation (State Merge):**
   - Continuously ingests independent guest activity event streams (page views, searches) and merges them in real time with the guest's existing short-term and long-term sequence features, preserving feature parity with offline training data.
2. **Chronon Push Mode (Event-Driven Triggering):**
   - Extends Chronon's existing streaming feature jobs so that, immediately upon committing a new feature value for a guest, Chronon publishes a lightweight notification instead of waiting for downstream consumers to poll or run on a schedule.
   - Turns a passive feature update into an active event-driven trigger for downstream computation.
3. **Near-Real-Time (NRT) Model Transform:**
   - Allows Chronon to invoke an already-deployed ML model—here, the exact same Transformer sequence encoder used in the batch pipeline—directly inside the streaming execution flow, and write the resulting output embedding back as a servable feature.
4. **Shared Low-Latency Feature Store:**
   - NRT Model Transform writes freshly computed embeddings to the **exact same online key-value store** previously populated by the nightly batch job. The online search ranker requires zero retrieval changes.

### Data Flow & Lifecycle
1. **Guest Event Arrives:** A guest views a listing or runs a search; the interaction streams into Chronon's streaming ingestion pipeline.
2. **Sequence State Merge:** Chronon's streaming job combines the new activity event with the guest's existing long-term and short-term sequence state.
3. **Push Mode Notification:** As soon as Chronon commits the updated sequence feature, **Push Mode** emits a lightweight notification signaling that fresh sequence data is ready for that `guest_id`.
4. **In-Pipeline Inference (NRT Model Transform):** Triggered by Push Mode, **NRT Model Transform** invokes the deployed Transformer sequence encoder over the updated sequence to produce a new guest embedding.
5. **Online Store Write:** The fresh embedding is written back to the low-latency online feature store within **10–30 seconds** (well under 1 minute) of the triggering action.
6. **Synchronous Search Ranking:** On the guest's very next search, the online ranking model reads the updated embedding from the store and scores candidate listings with live session intent intact.

### Before vs. After Comparison
| Dimension | Before (Daily Batch Sequence Encoder) | After (Chronon Push Mode + NRT Model Transform) |
|---|---|---|
| **Embedding Freshness** | ~2 days effective lag (24h batch cadence + pipeline processing lag) | **< 1 minute** (typically **10–30 seconds** after guest click/search) |
| **Trigger Mechanism** | Cron-scheduled nightly batch scan across all active guests | **Push Mode**: event-driven notification emitted immediately on feature commit |
| **Inference Execution** | Scheduled offline batch job; logic coupled to daily snapshots | **NRT Model Transform**: invokes deployed Transformer encoder directly inside streaming pipeline |
| **State Consistency** | Separate offline sequence assembly; risked drift if replicated manually in app code | Unified Chronon streaming state merges live events with long-term sequence features before inference |
| **Search Quality & Business Impact** | Baseline (missed same-day browsing intent) | **+1.67% NDCG** offline; **~0.33% (+1/3 of 1%)** lift in uncancelled bookings in online A/B tests |

### Architecture & Interaction Diagram
```mermaid
flowchart LR
    Guest["Active Guest<br/>(Views / Searches)"] -->|"Real-Time Event Stream"| Ingest["Event Streams<br/>(Kafka / Streaming Ingestion)"]
    Ingest --> Merge["Chronon Streaming Job<br/>(Merge Live Events + Long-Term Sequence)"]
    LongTerm[("Long-Term & Short-Term<br/>Guest Sequence State")] --> Merge

    Merge -->|"Commit updated sequence<br/>+ Emit Push Mode signal"| Push["Chronon Push Mode<br/>(Event-Driven Trigger)"]
    Push -->|"Trigger inference"| NRT["Chronon NRT Model Transform"]
    NRT -->|"Invoke Transformer Encoder"| ModelSvc["Deployed JourneyFormer<br/>Sequence Encoder"]
    ModelSvc -->|"Fresh Guest Embedding<br/>(10-30s end-to-end)"| NRT

    NRT -->|"Write embedding"| KV[("Low-Latency Online<br/>Feature Store")]
    Search["Online Search Ranker<br/>(Synchronous Path)"] -->|"Read latest embedding"| KV
    Guest -->|"Next Search Query"| Search
```

```mermaid
sequenceDiagram
    participant G as "Guest Session"
    participant Stream as "Chronon Streaming Job"
    participant Push as "Chronon Push Mode"
    participant NRT as "NRT Model Transform + Encoder"
    participant Store as "Online Feature Store"
    participant Ranker as "Search Ranking Service"

    G->>Stream: "T=0s: Views 3 listings"
    Stream->>Stream: "Merge new views with historical sequence"
    Stream->>Push: "Commit feature + publish update notification"
    Push->>NRT: "Trigger Transformer inference for guest_id"
    NRT->>NRT: "Compute fresh guest embedding"
    NRT->>Store: "T=10..30s: Upsert embedding"
    G->>Ranker: "T=35s: Executes next search"
    Ranker->>Store: "Fetch guest_id embedding"
    Store-->>Ranker: "Returns session-fresh embedding"
    Ranker-->>G: "Personalized rankings reflecting recent views"
```

---

## 3. Why This Choice & Trade-offs ("Why this over alternatives?")

### Alternatives Considered & Why Rejected
1. **Synchronous Online Transformer Inference on the Search Path:**
   - *Why rejected:* Running a multi-layer Transformer sequence encoder synchronously on every search request adds unacceptable tail latency and compute cost on the critical path. Async precomputation into a KV store keeps search reads at single-digit-millisecond lookup cost.
2. **Running Scheduled Batch / Micro-Batch Jobs More Frequently (e.g., Hourly):**
   - *Why rejected:* Even hourly micro-batches fail an active user browsing multiple listings within a single 10-minute session, and waste compute scanning guests who have not interacted recently.
3. **Bespoke In-App Inference & Custom Streaming Glue Code:**
   - *Why rejected:* Embedding model logic directly in application code or building a one-off Flink/Kafka service duplicates feature definitions from offline training (causing training-serving skew) and isn't reusable by other ML teams. Building Push Mode and NRT Model Transform into open-source Chronon makes the pattern declarative and reusable across Airbnb.

### Downsides & Operational Costs Accepted
- **Higher compute per active guest:** Re-running a Transformer encoder within seconds of user activity fires inference far more frequently than once per night for active shoppers (requiring debouncing/throttling or efficient GPU/CPU serving capacity during peak browsing).
- **Streaming state & out-of-order complexity:** Merging real-time event streams with historical sequences requires careful event-time handling, late-arrival tolerance, and checkpointing compared to immutable daily snapshots.
- **Asynchronous eventual consistency:** Because inference runs asynchronously (10–30s), a rapid click-then-search within 2 seconds may still observe the previous embedding—acceptable for session recommendations, unsuitable for strict read-your-writes invariants.
- **Additional moving parts in Chronon:** Streaming triggers and remote model calls inside NRT pipelines mean model serving latency or backpressure can stall feature-pipeline throughput if not isolated or bounded.

### Industry & Cross-Company Comparison
- **Airbnb (Chronon Push Mode + NRT Transform) vs. LinkedIn (Venice Derived-Data Store):** Both treat derived ML features/embeddings as asynchronously materialized views served via a low-latency KV store. LinkedIn's Venice focuses on multi-DC active-active ingestion (>230M records/s) from batch + streaming sources; Airbnb extends Chronon to chain **feature-update -> event trigger -> model inference -> feature write** natively inside the feature platform.
- **Airbnb vs. Meta (Batch-to-Streaming Migration for Ads Ranking):** Like Meta moving ads-ranking pipelines onto XStream, Airbnb recognized that freshness itself (+1.67% NDCG) is a first-class ranking signal that cannot be unlocked by model architecture alone without streaming infrastructure.
- **Airbnb vs. Netflix (Model Serving):** Netflix decouples workflow orchestration from NVIDIA Triton/vLLM inference behind Open Inference Protocol; Airbnb decouples *heavy user-sequence encoding* completely off the synchronous ranking path via Chronon NRT Model Transform, leaving only lightweight scoring on the request path.

---

## 4. Core Concepts Explained

### Concept 1: Asynchronous Two-Stage Embedding Materialization
- **Mechanics:** Instead of running an expensive deep sequence model inside the synchronous request path (`O(candidates * sequence_length)`), split it: compute the user/guest embedding asynchronously whenever user state changes, store it in a fast KV store, and combine it with cheap dot-product/MLP scoring at request time.
- **Invariants:** The user embedding must depend only on user history (independent of the live search query), or else be cross-attended lightly at serving time.
- **Failure Modes:** If async materialization lags behind user actions (staleness), recommendations ignore current intent—even if the offline model is highly accurate.
- **When to Use:** Multi-layer Transformer/LLM encoders over long user histories where synchronous p99 latency budgets are tight (<100–200 ms).

### Concept 2: Push-Based Feature Triggering vs. Polling / Scheduled Batch
- **Mechanics:** Traditional feature pipelines either recompute on a timer (cron batch) or force downstream jobs to poll feature stores. In **Push Mode**, the streaming aggregator emits a compact change-notification event immediately upon committing a new feature state, triggering downstream transforms only for the specific entity keys (`guest_id`) that actually changed.
- **Invariants:** Notifications are at-least-once and idempotent per `(entity_id, version)`; downstream model transforms must tolerate duplicate triggers safely.
- **Failure Modes:** High-frequency clickstreams for one user can cause "trigger storms" unless coalesced/micro-batched per entity key over a short window (e.g., a few seconds).
- **When to Use:** Event-driven derived features or chained ML pipelines ("feature-of-a-feature" or "model-as-a-feature") where compute should scale with *active* entities rather than total dataset size.

### Concept 3: Training-Serving Parity in Feature Platforms
- **Mechanics:** A common ML production failure is computing features one way in offline Python/Spark training notebooks and another way in online Java/Flink services (causing silent accuracy collapse). Platforms like Chronon define transformations once and execute them identically across batch backfills, streaming merges, and NRT Model Transforms.
- **Invariants:** Historical sequence arrays fed into the Transformer during NRT streaming inference must match the exact truncation, ordering, and encoding semantics used during offline training.
- **Failure Modes:** Timestamp skew, missing late events, or different null-handling between batch and streaming joins.
- **When to Use:** Any production ML system where model quality depends on temporal aggregations, sliding windows, or ordered event sequences.

---

## 5. Interview Angle & Study Material

### How to Frame This in a System Design Interview
- **When to bring it up:** Designing a **real-time recommendation system**, **e-commerce/travel search personalization**, or **ML feature store supporting session-aware models**.
- **30-second pitch:** *"Heavy sequence Transformers can't run synchronously on every search request, but daily batch embeddings leave up to two days of staleness for active shoppers. Using an event-driven feature platform like Airbnb's Chronon, we merge live clicks with historical user state in a streaming job, emit a Push Mode trigger on commit, and run NRT Model Transform asynchronously to refresh the user embedding in the online KV store within 10–30 seconds—delivering +1.67% NDCG without adding latency to live search."*
- **Key numbers to cite:** Staleness reduced from **~2 days** to **< 1 minute (10–30s typical)**; **+1.67% NDCG** offline gain; **~0.33% (+1/3%)** lift in uncancelled bookings in online A/B tests.

### Common Interviewer Follow-Up Questions & Answers
1. **Q:** *Why not run the Transformer encoder synchronously on the live search request so staleness is 0 seconds instead of 10–30 seconds?*
   **A:** A multi-layer Transformer over years of guest bookings, reviews, and browsing history is too slow and expensive to execute synchronously inside a user-facing search latency budget, especially at high QPS. Async NRT computation keeps search reads as fast KV lookups while capturing ~95% of the freshness benefit within 10–30 seconds (ready before the user's next search query).
2. **Q:** *If a guest clicks 20 listings in 5 seconds, won't Push Mode trigger 20 redundant Transformer runs?*
   **A:** Yes, naive per-event triggering wastes GPU/CPU compute. In streaming pipelines, you pair Push Mode with per-key debouncing/coalescing or mini-windowed commits (committing the latest state every few seconds per active `guest_id`), and make the KV store write idempotent/ordered by sequence timestamp so out-of-order completions never overwrite newer embeddings.
3. **Q:** *How do you verify that an embedding change actually improved business metrics rather than just moving offline metrics?*
   **A:** Airbnb validated on both layers: offline evaluation against historical logs showed **+1.67% NDCG** (huge for a mature 10-year-old ranker), and online A/B testing proved **~0.33% lift in uncancelled bookings**, directly confirming that feature freshness alone creates measurable user value.

### Study Flashcards & Quiz Prompts
1. **Prompt / Front:** What are the two causes of the ~2-day staleness in Airbnb's legacy batch sequence recommender?
   **Answer / Rubric:** (1) The 24-hour scheduled daily batch cadence itself, and (2) pipeline processing lag within that batch job—pushing effective staleness closer to two days.
2. **Prompt / Front:** Explain the distinct roles of Chronon **Push Mode** and **NRT Model Transform**.
   **Answer / Rubric:** **Push Mode** emits an event-driven notification immediately when a streaming job commits an updated feature value (replacing polling/schedules). **NRT Model Transform** executes an already-deployed ML model directly inside the streaming pipeline and writes the output back as a servable feature.
3. **Prompt / Front:** Why did Airbnb build these capabilities into Chronon instead of writing a dedicated Flink service for JourneyFormer?
   **Answer / Rubric:** Putting Push Mode and NRT Model Transform into the shared open-source feature platform ensures training-serving parity, avoids duplicating feature-merge logic in application code, and gives every ML team at Airbnb a reusable NRT inference primitive.

### Small-Scale & Side-Project Adaptation
- **1–3 person team:** You don't need Chronon or Flink. Use **Kafka / Redis Streams / AWS SQS** to publish user click events, run a lightweight Python worker (`FastAPI` or worker consumer) that appends recent clicks to a Redis list (`LPUSH` + `LTRIM` last 50 items per `user_id`), debounces for 5–10 seconds, calls your embedding model (or OpenAI/ONNX encoder), and upserts the vector into **Redis / pgvector / DynamoDB**.
- **Low-budget heuristic shortcut:** Before training a Transformer encoder, approximate real-time session personalization by storing the last 10 viewed item embeddings in Redis and averaging them on the fly (`mean(item_embeddings)`) during search scoring—near-zero infra cost with immediate same-session lift.
